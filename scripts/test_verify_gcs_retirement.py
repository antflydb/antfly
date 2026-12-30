# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import hashlib
import json
from copy import deepcopy
from datetime import UTC, datetime, timedelta

import pytest
from recovery import gcp
import verify_gcs_retirement as gcs
import verify_key_retirement_evidence as verifier
from recovery import retirement as evidence

OLD = "projects/backup/locations/global/keyRings/keys/cryptoKeys/old"
NEXT = OLD.removesuffix("old") + "next"
VERSION = OLD + "/cryptoKeyVersions/4"
BUCKET = "/storage/v1/b/backup-data"
NAME = "tenant/retained.afe"


@pytest.fixture
def provider(monkeypatch):
    meta = {
        "name": "backup-data",
        "projectNumber": "12345",
        "timeCreated": "2026-05-01T09:00:00Z",
        "metageneration": "3",
        "encryption": {"defaultKmsKeyName": NEXT},
    }
    initial = {"bucket": "backup-data", "name": NAME}
    versions = [
        {
            **initial,
            "generation": "1",
            "timeDeleted": "2026-05-02T09:00:00Z",
            "kmsKeyName": NEXT,
        },
        {**initial, "generation": "2", "kmsKeyName": NEXT},
    ]
    soft = [
        {
            **initial,
            "generation": "3",
            "softDeleteTime": "2026-05-03T09:00:00Z",
            "restoreToken": "token",
            "kmsKeyName": VERSION,
        }
    ]
    recovery_buckets = []
    failed_modes = set()

    def request(path, params, *, timeout):
        if path == BUCKET:
            return meta.copy()
        if path == "/storage/v1/b":
            assert params["project"] == meta["projectNumber"]
            assert params["softDeleted"] == "true"
            return {"items": recovery_buckets}
        assert path == BUCKET + "/o"
        assert params["prefix"] == "tenant/"
        assert "customerEncryption" in params["fields"]
        assert ("versions" in params) != ("softDeleted" in params)
        if failed_modes.intersection(params):
            raise ValueError("listing unavailable")
        if params.get("softDeleted"):
            return {"items": soft}
        if "pageToken" not in params:
            return {"items": versions[:1], "nextPageToken": "second-page"}
        assert params["pageToken"] == "second-page"
        return {"items": versions[1:]}

    monkeypatch.setattr(gcp, "access_token", lambda *, timeout: "fixture")
    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: request)
    inventory = {
        "version": 1,
        "project_number": "12345",
        "bucket": "backup-data",
        "prefix": "tenant/",
        "copies": [
            {"name": NAME, "generation": "1", "state": "noncurrent"},
            {"name": NAME, "generation": "2", "state": "live"},
            {
                "name": NAME,
                "generation": "3",
                "state": "soft_deleted",
                "restore_token": "token",
            },
        ],
    }
    return inventory, versions, soft, recovery_buckets, failed_modes


@pytest.mark.parametrize("invalid", ["\0", "\ud800"])
@pytest.mark.parametrize("field", ["prefix", "name", "restore_token"])
def test_gcs_inventory_rejects_unusable_provider_identity(provider, field, invalid):
    inventory = provider[0]
    if field == "prefix":
        inventory.update(prefix="tenant/" + invalid, copies=[])
    else:
        inventory["copies"][-1][field] += invalid
    with pytest.raises(ValueError, match="invalid GCS"):
        gcs.inventory_copies(inventory)


def test_gcs_inventory_preserves_opaque_unicode_names_and_tokens(provider):
    inventory = provider[0]
    inventory["prefix"] = ""
    row = inventory["copies"][-1]
    row.update(name=" /tenant/a/../é", restore_token=" +/=")
    inventory["copies"].append(dict(row, name=" /tenant/a/../e\u0301"))
    identities = gcs.inventory_copies(inventory)
    for name in (" /tenant/a/../é", " /tenant/a/../e\u0301"):
        assert (name, "3", " +/=", "soft_deleted") in identities


def test_gcs_rejects_two_live_generations_for_one_name(provider):
    inventory = provider[0]
    inventory["copies"][0]["state"] = "live"
    with pytest.raises(ValueError, match="multiple live"):
        gcs.inventory_copies(inventory)
    inventory["copies"][0]["name"] = "tenant/other.afe"
    assert len(gcs.inventory_copies(inventory)) == 3


def run_audit(tmp_path, capsys, inventory, target):
    inventory_file = tmp_path / "inventory.json"
    inventory_file.write_text(json.dumps(inventory))
    status = gcs.main([str(inventory_file), "--retiring-key", target])
    report = json.loads(capsys.readouterr().out)
    assert (
        report["inventory_sha256"]
        == hashlib.sha256(inventory_file.read_bytes()).hexdigest()
    )
    return status, report


@pytest.mark.parametrize(
    "created",
    [True, " ", "2026-02-30T00:00:00Z", "9999-01-01T00:00:00Z", "2026-01-01"],
)
def test_invalid_bucket_incarnation_cannot_clear_retirement(
    tmp_path, capsys, monkeypatch, provider, created
):
    inventory, _, soft, *_ = provider
    soft[0]["kmsKeyName"] = NEXT
    request = gcp.metadata_client("fixture", compute=False)

    def get(path, params, *, timeout):
        response = request(path, params, timeout=timeout)
        if path == BUCKET:
            response["timeCreated"] = created
        return response

    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)
    status, report = run_audit(tmp_path, capsys, inventory, OLD)
    assert status == 2 and report["status"] == "unverified"
    assert report["incomplete_reasons"] == [
        "GCS bucket identity differs from inventory"
    ]
    assert "copies" not in report


@pytest.mark.parametrize("fault", ["credentials", "page", "replacement", "removed"])
def test_gcs_budget_spans_adc_and_listing_pages(
    provider, tmp_path, capsys, monkeypatch, fault
):
    inventory, versions, *_ = provider
    versions[0]["kmsKeyName"] = VERSION
    source = tmp_path / "inventory.json"
    source.write_text(json.dumps(inventory))
    now = 100
    budgets = []
    monkeypatch.setattr(gcp.time, "monotonic", lambda: now)
    request = gcp.metadata_client("fixture", compute=False)

    def token(*, timeout):
        nonlocal now
        budgets.append(timeout)
        now += 5 if fault == "credentials" else 1
        return "fixture"

    def get(path, params, *, timeout):
        nonlocal now
        budgets.append(timeout)
        response = request(path, params, timeout=timeout)
        now += 1
        if "pageToken" in params:
            if fault == "removed":
                source.unlink()
                raise OSError("failed provider request")
            if fault == "replacement":
                replacement = tmp_path / "replacement"
                replacement.write_bytes(source.read_bytes())
                replacement.replace(source)
            else:
                now += 1
        return response

    monkeypatch.setattr(gcp, "access_token", token)
    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)
    assert gcs.main([str(source), "--retiring-key", OLD, "--timeout-seconds", "5"]) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "unverified"
    assert report["incomplete_reasons"] == [
        "inventory changed during audit"
        if fault in {"replacement", "removed"}
        else "recovery deadline exceeded"
    ]
    if fault == "credentials":
        assert budgets == [5]
    else:
        assert budgets == [5, 4, 3, 2]
        assert [row["required_retiring_keys"] for row in report["copies"]] == [[OLD]]


@pytest.mark.parametrize("soft_deleted", [False, True])
def test_provider_deletion_must_belong_to_current_bucket(
    tmp_path, capsys, provider, soft_deleted
):
    inventory, versions, soft, *_ = provider
    soft[0]["kmsKeyName"] = NEXT
    row = soft[0] if soft_deleted else versions[0]
    field = "softDeleteTime" if soft_deleted else "timeDeleted"
    row[field] = "2026-05-01T08:59:59.999999999Z"
    status, report = run_audit(tmp_path, capsys, inventory, OLD)
    assert status == 2 and report["status"] == "unverified"
    failure = (
        "soft_deleted_listing_failed" if soft_deleted else "version_listing_failed"
    )
    assert failure in report["incomplete_reasons"]


@pytest.mark.parametrize("state", ["live", "noncurrent", "soft_deleted"])
@pytest.mark.parametrize("wrapper", ["omitted", "null", "customer", "conflicting"])
def test_gcs_object_encryption_inventory(tmp_path, capsys, provider, state, wrapper):
    inventory, versions, soft, *_ = provider
    soft[0]["kmsKeyName"] = NEXT
    item = {"live": versions[1], "noncurrent": versions[0], "soft_deleted": soft[0]}[
        state
    ]
    if wrapper != "conflicting":
        del item["kmsKeyName"]
    if wrapper == "null":
        item["kmsKeyName"] = None
    elif wrapper in ("customer", "conflicting"):
        item["customerEncryption"] = {"encryptionAlgorithm": "AES256"}

    status, report = run_audit(tmp_path, capsys, inventory, OLD)
    if wrapper == "omitted":
        assert status == 0 and report["status"] == "verified_clear"
        copy = next(row for row in report["copies"] if row["state"] == state)
        assert copy["kms_key_name"] is None
    else:
        assert status == 2 and report["status"] == "unverified"
        mode = "soft_deleted" if state == "soft_deleted" else "version"
        assert mode + "_listing_failed" in report["incomplete_reasons"]


@pytest.mark.parametrize("default", [None, "", False])
def test_gcs_rejects_malformed_default_key(
    tmp_path, capsys, provider, monkeypatch, default
):
    inventory, _, soft, *_ = provider
    soft[0]["kmsKeyName"] = NEXT
    request = gcp.metadata_client("fixture", compute=False)

    def read(path, params, *, timeout):
        row = request(path, params, timeout=timeout)
        if path == BUCKET:
            row["encryption"] = {"defaultKmsKeyName": default}
        return row

    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: read)
    status, report = run_audit(tmp_path, capsys, inventory, OLD)
    assert status == 2 and report["status"] == "unverified"


def test_paginated_versions_and_soft_delete_reconcile(tmp_path, capsys, provider):
    inventory, *_ = provider
    status, report = run_audit(tmp_path, capsys, inventory, OLD)
    assert status == 1
    assert [row["required_retiring_keys"] for row in report["copies"]] == [
        [],
        [],
        [OLD],
    ]
    assert report["copies"][2]["restore_token"] == "token"
    report_path = tmp_path / "audit.json"
    report_path.write_text(json.dumps(report))
    now = datetime.now(UTC)
    plan = {
        "version": 1,
        "not_before": (now - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "valid_until": (now + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "scopes": [
            {
                "id": "gcs",
                "audit": gcs.AUDIT,
                "scope": {field: inventory[field] for field in gcs.SCOPE},
                "report": report_path.name,
                "inventory_sha256": report["inventory_sha256"],
                "retiring_keys": [OLD],
                "retiring_archive_ciphers": [],
            }
        ],
    }
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps(plan))
    assert evidence.reconcile(plan_path, lambda: now)["status"] == evidence.DEPENDENCY
    report["copies"][2]["required_retiring_keys"] = []
    report["status"] = evidence.CLEAR
    report_path.write_text(json.dumps(report))
    assert evidence.reconcile(plan_path, lambda: now)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("missing", "generations_differ_from_inventory"),
        ("denied", "soft_deleted_listing_failed"),
        ("bucket", "soft_deleted_bucket_requires_separate_recovery"),
        ("version", "kms_key_version_unresolved"),
        ("project_alias", "kms_key_version_unresolved"),
    ],
)
def test_incomplete_coverage_blocks_retirement(
    tmp_path, capsys, provider, fault, reason
):
    inventory, versions, soft, recovery_buckets, failed_modes = provider
    versions[0]["kmsKeyName"] = VERSION
    if fault == "missing":
        soft.clear()
    elif fault == "denied":
        failed_modes.add("softDeleted")
    elif fault == "bucket":
        recovery_buckets.append(
            {"name": "backup-data", "projectNumber": "12345", "generation": "4"}
        )
    elif fault == "version":
        soft[0]["kmsKeyName"] = OLD
    else:
        soft[0]["kmsKeyName"] = VERSION.replace("projects/backup/", "projects/12345/")
    status, report = run_audit(tmp_path, capsys, inventory, VERSION)
    assert status == 2
    assert reason in report["incomplete_reasons"]
    assert report["copies"][0]["required_retiring_keys"] == [VERSION]


@pytest.mark.parametrize(
    "change",
    [
        "new",
        "removed",
        "duplicate",
        "key",
        "metadata",
        "soft_token",
        "soft_time",
        "noncurrent_time",
        "size",
        "deadline",
        "stable",
    ],
)
def test_second_listing_reconciles_generations_without_bucket_change(
    provider, tmp_path, capsys, monkeypatch, change
):
    inventory, versions, soft, *_ = provider
    versions[0].update(size="25", metageneration="2")
    request = gcp.metadata_client("fixture", compute=False)
    now = 100
    monkeypatch.setattr(gcp.time, "monotonic", lambda: now)
    listings = 0

    def get(path, params, *, timeout):
        nonlocal now, listings
        if path == BUCKET + "/o" and "versions" in params and "pageToken" not in params:
            listings += 1
            if listings == 2:
                if change == "new":
                    versions.append(dict(versions[-1], name=NAME + ".new"))
                elif change == "removed":
                    versions.pop()
                elif change == "duplicate":
                    versions.append(versions[0])
                elif change == "key":
                    versions[0]["kmsKeyName"] = VERSION
                elif change == "metadata":
                    versions[0]["metageneration"] = "3"
                elif change == "soft_token":
                    soft[0]["restoreToken"] = "different"
                elif change == "soft_time":
                    soft[0]["softDeleteTime"] = "2026-05-03T09:00:01.001Z"
                elif change == "noncurrent_time":
                    versions[0]["timeDeleted"] = "2026-05-02T09:00:00.001Z"
                elif change == "size":
                    versions[0]["size"] = "26"
                elif change == "deadline":
                    now += 301
                elif change == "stable":
                    versions.reverse()
        return request(path, params, timeout=timeout)

    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)
    status, report = run_audit(tmp_path, capsys, inventory, VERSION)
    assert listings == 2
    assert report["copies"][2]["required_retiring_keys"] == [VERSION]
    if change == "stable":
        assert status == 1
        assert report["status"] == "retirement_dependency"
    else:
        assert status == 2
        assert report["status"] == "unverified"
        assert report["incomplete_reasons"] == [
            "recovery deadline exceeded"
            if change == "deadline"
            else "generation_changed_during_audit"
        ]


def test_distinct_version_proves_no_dependency(tmp_path, capsys, provider):
    inventory, *_ = provider
    status, report = run_audit(
        tmp_path, capsys, inventory, OLD + "/cryptoKeyVersions/5"
    )
    assert status == 0
    assert report["status"] == "verified_clear"


def test_provider_requests_metadata_without_following_redirects(monkeypatch):
    calls = []

    def access_token(args, **kwargs):
        assert args == ["gcloud", "auth", "application-default", "print-access-token"]
        assert kwargs["capture_output"]
        return gcs.subprocess.CompletedProcess(args, 0, "temporary-token\n", "")

    class Response:
        status = 302

    class Connection:
        def __init__(self, host, timeout):
            assert host == "storage.googleapis.com"
            assert timeout > 0

        def request(self, method, path, headers):
            assert headers == {"Authorization": "Bearer temporary-token"}
            calls.append((method, path))

        def getresponse(self):
            return Response()

        def close(self):
            calls.append("closed")

    monkeypatch.setattr(gcs.subprocess, "run", access_token)
    monkeypatch.setattr(gcs.http.client, "HTTPSConnection", Connection)
    with pytest.raises(ValueError, match="HTTP 302"):
        gcp.GoogleReader(gcp.time.monotonic() + 30).get(
            BUCKET + "/o", {"softDeleted": "true", "prefix": "tenant/a"}
        )
    assert calls == [
        ("GET", BUCKET + "/o?softDeleted=true&prefix=tenant%2Fa"),
        "closed",
    ]


@pytest.fixture
def archive_plan(provider, tmp_path, capsys):
    inventory, versions, soft, *_ = provider
    soft.clear()
    inventory["copies"].pop()
    for version in versions:
        version.update(size="1024", metageneration="7")
    status, audit = run_audit(tmp_path, capsys, inventory, OLD)
    assert status == 0
    now = datetime.now(UTC)
    utc = "%Y-%m-%dT%H:%M:%SZ"
    pins, reports = [], []
    for index, copy in enumerate(audit["copies"]):
        generation = copy["generation"]
        pin = {
            "name": NAME,
            "generation": generation,
            "archive_sha256": f"{index + 1:02x}" * 32,
            "archive_size": 1024,
            "lite_probe_sha256": "ef" * 32,
            "report": f"restore-{generation}.json",
        }
        pins.append(pin)
        reports.append(
            {
                "audit": "gcs-restore",
                "status": "verified",
                "started_at": audit["completed_at"],
                "completed_at": audit["completed_at"],
                "project_number": audit["project_number"],
                "bucket": audit["bucket"],
                "bucket_created_at": audit["bucket_created_at"],
                "bucket_metageneration": audit["bucket_metageneration"],
                "credential_source": "google_application_default",
                "object": NAME,
                "generation": generation,
                "state": copy["state"],
                **({"deleted_at": versions[0]["timeDeleted"]} if index == 0 else {}),
                "metageneration": copy["metageneration"],
                "kms_key_name": NEXT,
                "archive": {
                    "size_bytes": 1024,
                    "sha256": pin["archive_sha256"],
                    "stream_id": f"{index + 1:02x}" * 16,
                    "cipher": "aes256-gcm",
                    "envelope_cipher": "aes256-gcm",
                    "payload_format": "other",
                    "wrapping_key_id": "prior" if index == 0 else "current",
                },
                "lite_restore": {
                    "file_key_required": True,
                    "file_protection": {
                        "sha256": f"{0xCD + index:02x}" * 32,
                        "file_id": f"{0x12 + index:02x}" * 16,
                        "cipher": "aes256-gcm",
                        "wrapping_key_id": "scratch",
                        "envelope_cipher": "aes256-gcm",
                        "documents": 257,
                    },
                    "lite_probe_sha256": pin["lite_probe_sha256"],
                },
            }
        )
    scope = {
        "id": "gcs",
        "audit": gcs.AUDIT,
        "scope": {field: inventory[field] for field in gcs.SCOPE},
        "report": "audit.json",
        "inventory": "inventory.json",
        "inventory_sha256": audit["inventory_sha256"],
        "retiring_keys": [OLD],
        "retiring_archive_keys": ["prior"],
        "retiring_archive_ciphers": [],
        "archive_recoveries": pins,
    }
    plan = {
        "version": 3,
        "fleet_retiring_keys": [OLD, "prior"],
        "not_before": (now - timedelta(minutes=1)).strftime(utc),
        "valid_until": (now + timedelta(minutes=1)).strftime(utc),
        "scopes": [scope],
    }

    def publish():
        (tmp_path / scope["report"]).write_text(json.dumps(audit))
        for pin, report in zip(pins, reports, strict=False):
            raw = json.dumps(report).encode()
            (tmp_path / pin["report"]).write_bytes(raw)
            pin["report_sha256"] = hashlib.sha256(raw).hexdigest()
        path = tmp_path / "plan.json"
        path.write_text(json.dumps(plan))
        return path

    return plan, audit, reports, publish, now


def test_gcs_archive_recovery_checks_noncurrent_wrapping_keys(archive_plan):
    plan, _, reports, publish, now = archive_plan
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.DEPENDENCY
    assert result["scopes"][0]["archive_recovery_count"] == 2
    keys = {r["key"]: r for r in result["fleet"]["keys"]}
    assert keys[OLD]["status"] == evidence.CLEAR
    assert keys["prior"]["dependencies"] == [
        {
            "scope_id": "gcs",
            "name": NAME,
            "generation": "1",
            "state": "noncurrent",
            "format": "afe",
        }
    ]
    reports[0]["archive"]["wrapping_key_id"] = "current"
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR
    plan["scopes"][0]["archive_recoveries"].pop()
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "malformed",
        "creation_after_audit",
        "deletion_after_audit",
        "before_creation",
    ],
)
def test_gcs_matching_receipts_must_fit_the_original_bucket_audit(archive_plan, fault):
    plan, audit, reports, publish, now = archive_plan
    reports[0]["archive"]["wrapping_key_id"] = "current"
    # Replay occurs later. Even matching observations must have been
    # possible when the provider audit finished, to the second recorded.
    second = (now - timedelta(seconds=15)).strftime("%Y-%m-%dT%H:%M:%S")
    later = (now - timedelta(seconds=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    audit["started_at"] = audit["completed_at"] = second + "Z"
    created, deleted = second + ".123456789Z", second + ".123456790Z"
    if fault == "malformed":
        created = "not-a-timestamp"
    elif fault == "creation_after_audit":
        created = deleted = later
    elif fault == "deletion_after_audit":
        deleted = later
    elif fault == "before_creation":
        deleted = second + ".123456788Z"
    for report in (audit, *reports):
        report["bucket_created_at"] = created
    audit["copies"][0]["deleted_at"] = reports[0]["deleted_at"] = deleted
    path = publish()
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    if fault is None:
        assert result["status"] == evidence.CLEAR
    else:
        assert result["status"] == evidence.UNVERIFIED
        assert "dependency_manifest" not in result
    if fault in ("malformed", "creation_after_audit"):
        pin = dict(plan["scopes"][0]["archive_recoveries"][0])
        pin["report"] = path.parent / pin["report"]
        with pytest.raises(ValueError, match="GCS recovery differs"):
            evidence.match_gcs_restore(pin, audit, audit["copies"][0], [], now)


@pytest.mark.parametrize(
    "fault", ["now_live", "different_time", "missing", "null", "malformed"]
)
def test_gcs_noncurrent_receipt_requires_the_audited_deletion(archive_plan, fault):
    _, audit, reports, publish, now = archive_plan
    receipt = reports[0]
    receipt["archive"]["wrapping_key_id"] = "current"
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR
    if fault == "now_live":
        receipt["state"] = "live"
        del receipt["deleted_at"]
    elif fault == "different_time":
        receipt["deleted_at"] = "2026-05-02T09:00:00.001Z"
    elif fault in ("missing", "null"):
        del receipt["deleted_at"]
        del audit["copies"][0]["deleted_at"]
        if fault == "null":
            receipt["deleted_at"] = None
    else:
        audit["copies"][0]["deleted_at"] = receipt["deleted_at"] = "bad-date"
    result = evidence.reconcile(publish(), lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert "dependency_manifest" not in result


def test_gcs_retiring_cipher_requires_recovery_of_each_generation(archive_plan):
    plan, _, reports, publish, now = archive_plan
    scope = plan["scopes"][0]
    reports[0]["archive"]["wrapping_key_id"] = "current"
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.CLEAR
    scope["retiring_archive_ciphers"] = ["aes256-gcm"]
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.DEPENDENCY
    assert all(row["status"] == evidence.CLEAR for row in result["fleet"]["keys"])
    dependencies = result["scopes"][0]["archive_cipher_dependencies"]
    assert [(row["generation"], row["cipher"]) for row in dependencies] == [
        ("1", "aes256-gcm"),
        ("2", "aes256-gcm"),
    ]
    scope["archive_recoveries"].pop()
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["scopes"][0]["archive_cipher_dependencies"] == dependencies[:1]


def test_gcs_provider_listing_cannot_clear_archive_cipher(archive_plan):
    _, _, _, publish, now = archive_plan
    path = publish()
    plan = json.loads(path.read_bytes())
    scope = plan["scopes"][0]
    scope.pop("archive_recoveries")
    scope.pop("retiring_archive_keys")
    scope["retiring_archive_ciphers"] = ["aes256-gcm"]
    plan["fleet_retiring_keys"] = [OLD]
    path.write_text(json.dumps(plan))
    with pytest.raises(ValueError, match="invalid retirement targets"):
        evidence.reconcile(path, lambda: now)


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.update(status="unverified"),
        lambda r: r.update(project_number="54321"),
        lambda r: r.update(bucket="another"),
        lambda r: r.update(bucket_created_at="2026-05-02T09:00:00Z"),
        lambda r: r.update(bucket_metageneration="5"),
        lambda r: r.update(generation="1"),
        lambda r: r.pop("state"),
        lambda r: r.update(state="noncurrent", deleted_at="2026-05-02T09:00:00Z"),
        lambda r: r.update(deleted_at="2026-05-02T09:00:00Z"),
        lambda r: r.update(metageneration="8"),
        lambda r: r.update(object="tenant/other"),
        lambda r: r.update(kms_key_name=OLD),
        lambda r: r.update(started_at="2001-01-01T00:00:00Z"),
        lambda r: r.update(completed_at="2999-01-01T00:00:00Z"),
        lambda r: r["archive"].update(wrappers=[{"wrapping_key_id": "prior"}]),
        lambda r: r["archive"].update(key_dependencies=[{"key_reference": "prior"}]),
        lambda r: r["lite_restore"]["file_protection"].update(archive_cipher="unknown"),
        lambda r: r["archive"].update(size_bytes=1025),
        lambda r: r["archive"].update(sha256="aa" * 32),
        lambda r: r["archive"].update(payload_format="managed_embedded"),
        lambda r: r["archive"].update(payload_format="unknown_embedded"),
        lambda r: r["archive"].update(stream_id="abc"),
        lambda r: r["archive"].update(wrapping_key_id=" "),
        lambda r: r["archive"].update(cipher="none"),
        lambda r: r["archive"].pop("cipher"),
        lambda r: r["archive"].update(envelope_cipher="none"),
        lambda r: r["archive"].pop("envelope_cipher"),
        lambda r: r["lite_restore"].pop("file_protection"),
        lambda r: r["lite_restore"]["file_protection"].update(documents=True),
        lambda r: r["lite_restore"]["file_protection"].update(documents=0),
        lambda r: r["lite_restore"]["file_protection"].update(file_id="abc"),
        lambda r: r["lite_restore"]["file_protection"].update(sha256="cd"),
        lambda r: r["lite_restore"]["file_protection"].update(cipher="none"),
        lambda r: r["lite_restore"]["file_protection"].pop("envelope_cipher"),
        lambda r: r["lite_restore"]["file_protection"].update(wrapping_key_id=" "),
        lambda r: r["lite_restore"].update(file_key_required=1),
        lambda r: r["lite_restore"].update(lite_probe_sha256="ab" * 32),
        lambda r: r["lite_restore"].pop("lite_probe_sha256"),
        lambda r: r["lite_restore"].update(document_sha256="ef" * 32),
    ],
)
def test_gcs_restore_mismatch_preserves_other_dependencies(archive_plan, change):
    _, _, reports, publish, now = archive_plan
    change(reports[1])
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["scopes"][0]["archive_recovery_count"] == 1
    assert result["fleet"]["unverified_scopes"] == ["gcs"]
    assert all(r["status"] == evidence.UNVERIFIED for r in result["fleet"]["keys"])
    assert any(
        r["dependencies"] for r in result["fleet"]["keys"] if r["key"] == "prior"
    )


@pytest.mark.parametrize("replaced", ["restore-1", "restore-2", "inventory", "audit"])
def test_replaced_gcs_receipt_preserves_independent_evidence(
    archive_plan, monkeypatch, replaced
):
    plan, audit, receipts, publish, now = archive_plan
    plan["fleet_retiring_archive_ciphers"] = ["aes256-gcm"]
    # Only the noncurrent generation has the retiring KMS and archive keys.
    old = audit["copies"][0]
    old.update(kms_key_name=VERSION, required_retiring_keys=[OLD])
    audit["status"] = evidence.DEPENDENCY
    receipts[0]["kms_key_name"] = VERSION
    path = publish()
    target = path.parent / (replaced + ".json")
    match = evidence.match_gcs_archives

    def withdraw(*args, **kwargs):
        monkeypatch.setattr(evidence, "match_gcs_archives", match)
        match(*args, **kwargs)
        replacement = path.parent / "replacement"
        replacement.write_bytes(target.read_bytes())
        replacement.replace(target)

    monkeypatch.setattr(evidence, "match_gcs_archives", withdraw)
    result = evidence.reconcile(path, lambda: now, dependency_manifest=True)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["gcs"]
    assert "dependency_manifest" not in result
    keys = {row["key"]: row for row in result["fleet"]["keys"]}
    assert all(row["status"] == evidence.UNVERIFIED for row in keys.values())
    provider_current = replaced.startswith("restore-")
    dependency = dict(scope_id="gcs", name=NAME, generation="1", state="noncurrent")
    assert keys[OLD]["dependencies"] == ([dependency] if provider_current else [])
    assert keys["prior"]["dependencies"] == (
        [dict(dependency, format="afe")] if replaced == "restore-2" else []
    )
    assert result["scopes"][0].get("archive_recovery_count", 0) == int(provider_current)
    if provider_current:
        (cipher,) = result["fleet"]["archive_ciphers"]
        assert cipher["status"] == evidence.UNVERIFIED
        assert [r["generation"] for r in cipher["unresolved"]] == [replaced[-1]]
        assert [r["generation"] for r in cipher["dependencies"]] == [
            "1" if replaced == "restore-2" else "2"
        ]


def test_gcs_restore_report_is_pinned_and_rechecked(archive_plan, monkeypatch):
    _, _, _, publish, now = archive_plan
    path = publish()
    report = path.parent / "restore-2.json"
    report.write_bytes(report.read_bytes() + b" ")
    assert evidence.reconcile(path, lambda: now)["status"] == evidence.UNVERIFIED
    original = evidence.fleet_status

    def replace(*args):
        result = original(*args)
        report.write_text("{}")
        return result

    monkeypatch.setattr(evidence, "fleet_status", replace)
    with pytest.raises(ValueError, match="evidence changed"):
        evidence.reconcile(publish(), lambda: now)


def test_gcs_soft_deleted_cannot_be_covered_by_a_readable_generation(archive_plan):
    plan, audit, _, publish, now = archive_plan
    path = publish().parent / "inventory.json"
    inventory = json.loads(path.read_bytes())
    inventory["copies"][1]["state"] = audit["copies"][1]["state"] = "soft_deleted"
    path.write_text(json.dumps(inventory))
    plan["scopes"][0]["inventory_sha256"] = audit["inventory_sha256"] = hashlib.sha256(
        path.read_bytes()
    ).hexdigest()
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert "soft-deleted" in result["scopes"][0]["reason"]


@pytest.mark.parametrize(
    "change",
    [
        {"wrapping_key_id": "replacement"},
        {"stream_id": "ef" * 16},
        {"cipher": "unsupported"},
        {"envelope_cipher": "unsupported"},
    ],
)
def test_gcs_copies_of_identical_ciphertext_must_agree(archive_plan, change):
    plan, _, reports, publish, now = archive_plan
    pins = plan["scopes"][0]["archive_recoveries"]
    pins[1]["archive_sha256"] = pins[0]["archive_sha256"]
    reports[1]["archive"] = dict(reports[0]["archive"])
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.DEPENDENCY
    reports[1]["archive"].update(change)
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    if "unsupported" not in change.values():
        assert "conflicting fleet" in result["scopes"][0]["reason"]


@pytest.mark.parametrize(
    "change",
    [
        {"file_id": "ff" * 16},
        {"wrapping_key_id": "replacement"},
        {"cipher": "unsupported"},
        {"documents": 256},
        {"envelope_cipher": "unsupported"},
    ],
)
def test_gcs_identical_lite_destinations_must_agree(archive_plan, change):
    plan, _, reports, publish, now = archive_plan
    pins = plan["scopes"][0]["archive_recoveries"]
    pins[1]["archive_sha256"] = pins[0]["archive_sha256"]
    reports[1]["archive"] = deepcopy(reports[0]["archive"])
    reports[1]["lite_restore"] = deepcopy(reports[0]["lite_restore"])
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.DEPENDENCY
    reports[1]["lite_restore"]["file_protection"].update(change)
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["gcs"]
    assert all(k["status"] == evidence.UNVERIFIED for k in result["fleet"]["keys"])
    assert any(k["dependencies"] for k in result["fleet"]["keys"])


def test_gcs_distinct_generations_cannot_share_one_restored_file(archive_plan):
    _, _, reports, publish, now = archive_plan
    assert reports[0]["archive"]["sha256"] != reports[1]["archive"]["sha256"]
    reports[1]["lite_restore"] = deepcopy(reports[0]["lite_restore"])
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert "conflicting fleet" in result["scopes"][0]["reason"]


def test_gcs_identical_archives_restore_same_count_under_fresh_keys(archive_plan):
    plan, audit, reports, publish, now = archive_plan
    pins = plan["scopes"][0]["archive_recoveries"]
    pins[1]["archive_sha256"] = pins[0]["archive_sha256"]
    reports[1]["archive"] = deepcopy(reports[0]["archive"])
    lite = reports[1]["lite_restore"]["file_protection"]
    lite.update(sha256="de" * 32, file_id="ab" * 16, wrapping_key_id="other-scratch")
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.DEPENDENCY
    lite["documents"] -= 1
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED
    lite["documents"] += 1
    audit["copies"][1]["size_bytes"] = pins[1]["archive_size"] = 1025
    reports[1]["archive"]["size_bytes"] = 1025
    assert evidence.reconcile(publish(), lambda: now)["status"] == evidence.UNVERIFIED


def test_overlapping_gcs_restores_require_one_digest_per_generation(
    archive_plan, tmp_path
):
    plan, audit, reports, publish, now = archive_plan
    publish()
    scope = deepcopy(plan["scopes"][0])
    plan["scopes"].append(scope)
    scope.update(id="overlap", inventory="overlap.inventory", report="overlap.json")
    inventory = json.loads((tmp_path / "inventory.json").read_bytes())
    other = deepcopy(audit)
    scope["scope"]["prefix"] = inventory["prefix"] = other["prefix"] = NAME
    raw = json.dumps(inventory).encode()
    (tmp_path / scope["inventory"]).write_bytes(raw)
    scope["inventory_sha256"] = other["inventory_sha256"] = hashlib.sha256(
        raw
    ).hexdigest()
    (tmp_path / scope["report"]).write_text(json.dumps(other))
    pin = scope["archive_recoveries"][0]
    restored = deepcopy(reports[0])
    pin["archive_sha256"] = restored["archive"]["sha256"] = "aa" * 32
    raw = json.dumps(restored).encode()
    pin.update(
        report="overlap-restore.json", report_sha256=hashlib.sha256(raw).hexdigest()
    )
    (tmp_path / pin["report"]).write_bytes(raw)
    result = evidence.reconcile(publish(), lambda: now)
    assert result["status"] == evidence.UNVERIFIED
    assert result["fleet"]["unverified_scopes"] == ["gcs", "overlap"]
    keys = {row["key"]: row for row in result["fleet"]["keys"]}
    assert keys[OLD]["status"] == evidence.UNVERIFIED
    assert len(keys["prior"]["dependencies"]) == 2


def test_archive_key_only_inventory_is_not_provider_clearance(
    archive_plan, tmp_path, capsys
):
    plan, audit, reports, publish, _ = archive_plan
    assert gcs.main([str(tmp_path / "inventory.json"), "--inventory-only"]) == 0
    audit.update(json.loads(capsys.readouterr().out))
    assert audit["status"] == "inventory_verified"
    assert audit["retiring_keys"] == []
    for report in reports:
        report.update(
            started_at=audit["completed_at"], completed_at=audit["completed_at"]
        )
    plan["fleet_retiring_keys"] = ["prior"]
    plan["scopes"][0]["retiring_keys"] = []
    assert verifier.main([str(publish())]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["fleet"]["keys"][0]["key"] == "prior"
    assert result["scopes"][0]["audit_status"] == "inventory_verified"
    audit["status"] = "verified_clear"
    assert verifier.main([str(publish())]) == 2


@pytest.mark.parametrize(
    "change",
    [
        lambda p: p["scopes"][0].pop("archive_recoveries"),
        lambda p: p["scopes"][0].update(archive_recoveries=[]),
        lambda p: p["scopes"][0]["archive_recoveries"][0].update(archive_size=True),
        lambda p: p["scopes"][0]["archive_recoveries"][0].update(archive_sha256="00"),
        lambda p: p["scopes"][0]["archive_recoveries"][0].update(report_sha256="00"),
        lambda p: p["scopes"][0]["archive_recoveries"][0].update(
            lite_probe_sha256="00"
        ),
        lambda p: p["scopes"][0]["archive_recoveries"][0].update(
            lite_probe_sha256="0" * 64
        ),
        lambda p: p["scopes"][0]["archive_recoveries"][0].update(generation=1),
        lambda p: p.update(fleet_retiring_keys=[OLD]),
    ],
)
def test_invalid_archive_plan_fails_before_clearance(archive_plan, change):
    _, _, _, publish, now = archive_plan
    path = publish()
    plan = json.loads(path.read_bytes())
    change(plan)
    path.write_text(json.dumps(plan))
    with pytest.raises(ValueError):
        evidence.reconcile(path, lambda: now)


def test_cloud_kms_versions_are_explicit_in_dependency_evidence():
    version = gcs.kms_dependency(VERSION)
    family = gcs.kms_dependency(OLD)
    assert version.key_reference == family.key_reference == OLD
    assert version.key_version == "4"
    assert family.key_version is None
    assert not family.ciphers and not version.ciphers
    assert gcs.key_dependencies(OLD, {VERSION}) == ([], [VERSION])
    assert gcs.key_dependencies(VERSION, {VERSION, OLD}) == (sorted([OLD, VERSION]), [])
    assert gcs.kms_dependency(OLD, bucket_default=True).role == "bucket_default"


def test_retirement_index_resolves_versions_defaults_and_possible_aliases():
    number = OLD.replace("backup", "123")
    alias = VERSION.replace("backup", "123")
    other = alias.removesuffix("4") + "5"
    targets = gcs.RetirementTargets({OLD, VERSION, number, alias, other, NEXT, "local"})
    assert targets.cloud(VERSION) == (sorted([OLD, VERSION]), sorted([number, alias]))
    assert targets.cloud(OLD) == ([OLD], sorted([VERSION, number, alias, other]))
    assert targets.cloud(OLD, bucket_default=True) == ([OLD], [number])
    assert targets.cloud(VERSION, bucket_default=True) == targets.cloud(VERSION)
    assert targets.cloud(number) == ([number], sorted([OLD, VERSION, alias, other]))
    assert targets.application([None, "local", VERSION, alias]) == (
        {OLD, VERSION, number, alias, "local"},
        set(),
    )


def test_resource_names_do_not_supply_a_key_version():
    family = OLD.replace("/keys/", "/cryptoKeyVersions/")
    version = family + "/cryptoKeyVersions/4"
    assert gcs.kms_dependency(family).key_version is None
    assert gcs.kms_dependency(version).key_reference == family
    assert gcs.key_dependencies(family, {version}) == ([], [version])


@pytest.mark.parametrize("change", ["retained", "denied", "malformed", "stable"])
def test_gcs_rechecks_paginated_deleted_buckets_before_clearance(
    provider, tmp_path, capsys, monkeypatch, change
):
    inventory, _, soft, *_ = provider
    soft[0]["kmsKeyName"] = NEXT
    request = gcp.metadata_client("fixture", compute=False)
    scans = 0

    def get(path, params, *, timeout):
        nonlocal scans
        if path != "/storage/v1/b":
            return request(path, params, timeout=timeout)
        if "pageToken" not in params:
            scans += 1
            return {"nextPageToken": "more"}
        assert params["pageToken"] == "more"
        if scans == 2:
            if change == "denied":
                raise OSError("listing denied")
            if change == "malformed":
                return []
            if change == "retained":
                return {
                    "items": [
                        dict(name="backup-data", projectNumber="12345", generation="4")
                    ]
                }
        return {"items": []}

    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)
    status, report = run_audit(tmp_path, capsys, inventory, VERSION)
    assert scans == 2
    assert len(report["copies"]) == 3
    if change == "stable":
        assert status == 0
        assert report["status"] == "verified_clear"
    else:
        assert status == 2
        assert report["status"] == "unverified"
        assert report["incomplete_reasons"] == [
            {
                "retained": "soft_deleted_bucket_requires_separate_recovery",
                "denied": "listing denied",
                "malformed": "invalid GCS inventory page",
            }[change]
        ]


@pytest.mark.parametrize("listing", ["versions", "softDeleted", "buckets"])
@pytest.mark.parametrize("unexpected", ["error", "prefixes", "next_page_token"])
def test_gcs_partial_response_cannot_clear_retained_keys(
    provider, tmp_path, capsys, monkeypatch, listing, unexpected
):
    inventory, _, soft, *_ = provider
    soft[0]["kmsKeyName"] = NEXT
    request = gcp.metadata_client("fixture", compute=False)
    scans = 0

    def get(path, params, *, timeout):
        nonlocal scans
        page = request(path, params, timeout=timeout)
        selected = (
            path == "/storage/v1/b"
            if listing == "buckets"
            else path == BUCKET + "/o" and listing in params
        )
        if selected and "nextPageToken" not in page:
            scans += 1
            if scans == 2:
                return {**page, unexpected: ["uninspected"]}
        return page

    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)
    status, report = run_audit(tmp_path, capsys, inventory, VERSION)
    assert scans == 2
    assert len(report["copies"]) == 3
    assert status == 2 and report["status"] == "unverified"
    assert "uninspected" not in json.dumps(report)


@pytest.mark.parametrize("compute", [False, True])
@pytest.mark.parametrize(
    "change",
    [
        "complete",
        "chunked",
        "truncated",
        "range",
        "duplicate_length",
        "ambiguous",
        "error",
    ],
)
def test_google_kms_metadata_requires_complete_response(monkeypatch, compute, change):
    import io
    from unittest.mock import Mock

    payload = {"kmsKeyName": VERSION}
    if change == "error":
        payload["error"] = {"code": 403}
    body = json.dumps(payload).encode()
    headers = {"Content-Length": str(len(body))}
    if change == "chunked":
        headers = {"Transfer-Encoding": "chunked"}
    if change == "ambiguous":
        headers["Transfer-Encoding"] = "chunked"
    if change == "truncated":
        headers["Content-Length"] = str(len(body) + 1)
    if change == "duplicate_length":
        headers["Content-Length"] += f", {len(body)}"
    if change == "range":
        headers["Content-Range"] = f"bytes 0-{len(body) - 1}/{len(body) + 1}"
    stream = io.BytesIO(body)
    stream.status = 200
    stream.getheader = headers.get
    connection = Mock()
    connection.getresponse.return_value = stream
    monkeypatch.setattr(gcp.http.client, "HTTPSConnection", lambda *a, **kw: connection)
    get = gcp.metadata_client("fixture", compute=compute)
    if change in ("complete", "chunked"):
        assert get("/fixture", {}, timeout=30) == payload
    else:
        with pytest.raises(ValueError, match="Google Cloud"):
            get("/fixture", {}, timeout=30)
    connection.close.assert_called_once()
