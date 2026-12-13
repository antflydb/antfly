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
from datetime import UTC, datetime, timedelta

import pytest
import verify_gcs_retirement as gcs
import verify_key_retirement_evidence as evidence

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

    def request(path, params):
        if path == BUCKET:
            return meta.copy()
        if path == "/storage/v1/b":
            assert params["project"] == meta["projectNumber"]
            assert params["softDeleted"] == "true"
            return {"items": recovery_buckets}
        assert path == BUCKET + "/o"
        assert params["prefix"] == "tenant/"
        assert ("versions" in params) != ("softDeleted" in params)
        if failed_modes.intersection(params):
            raise ValueError("listing unavailable")
        if params.get("softDeleted"):
            return {"items": soft}
        if "pageToken" not in params:
            return {"items": versions[:1], "nextPageToken": "second-page"}
        assert params["pageToken"] == "second-page"
        return {"items": versions[1:]}

    monkeypatch.setattr(gcs, "gcs_client", lambda: request)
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
        gcs.gcs_client()(BUCKET + "/o", {"softDeleted": "true", "prefix": "tenant/a"})
    assert calls == [
        ("GET", BUCKET + "/o?softDeleted=true&prefix=tenant%2Fa"),
        "closed",
    ]
