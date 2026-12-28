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

import pytest
from recovery import gcp

import verify_gcp_disk_retirement as disks
from recovery.key_dependency import KeyDependency

BASE = "/compute/v1/projects/tenant-a/"
ZONE = "zones/us-west1-b"
REGION = "regions/us-west1"
DISK = ZONE + "/disks/data"
REPLICA = REGION + "/disks/replica"
SNAPSHOT = "global/snapshots/archive"
REGIONAL = REGION + "/snapshots/backup"
FAMILY = "projects/123/locations/us/keyRings/r/cryptoKeys/key"
OLD = FAMILY + "/cryptoKeyVersions/1"
NEW = FAMILY + "/cryptoKeyVersions/2"


def item(resource, number):
    return dict(
        id=str(number),
        name=resource.rsplit("/", 1)[1],
        selfLink="https://www.googleapis.com" + BASE + resource,
        status="READY",
    )


@pytest.fixture
def provider(tmp_path, monkeypatch, capsys):
    inventory = dict(version=1, project="tenant-a", copies=[])
    data = {}

    def page(path, items, token="", **extra):
        data[path, token] = dict(
            kind=disks.LIST_KINDS[path.split("/")[-1]], items=items, **extra
        )

    for i, resource in enumerate((DISK, REPLICA, SNAPSHOT, REGIONAL), 1):
        row = item(resource, i)
        inventory["copies"].append(dict(resource=resource, id=row["id"]))
        field = "diskEncryptionKey" if i <= 2 else "snapshotEncryptionKey"
        row[field] = {"kmsKeyName": FAMILY}
        data[resource, None] = deepcopy(row)
        data[resource, None][field]["kmsKeyName"] = NEW
        if i == 1:
            page("aggregated/disks", {ZONE: dict(disks=[row])}, nextPageToken="disk2")
        elif i == 2:
            page("aggregated/disks", {REGION: dict(disks=[row])}, "disk2")
        else:
            path = resource.rsplit("/", 1)[0]
            page(path, [], nextPageToken="snap2")
            page(path, [row], "snap2")
    page("regions", [], nextPageToken="region2")
    page("regions", [item(REGION, 12)], "region2")
    page(
        "aggregated/instantSnapshots",
        {ZONE: dict(warning=dict(code="NO_RESULTS_ON_PAGE"))},
    )
    source = tmp_path / "project.json"

    def get(path, params, *, timeout):
        assert path.startswith(BASE)
        if "/aggregated/" in path:
            assert params["returnPartialSuccess"] == "false"
            assert params["includeAllScopes"] == "true"
        value = data[
            path[len(BASE) :],
            None if "fields" in params else params.get("pageToken", ""),
        ]
        if isinstance(value, Exception):
            raise value
        return value

    monkeypatch.setattr(gcp, "access_token", lambda *, timeout: "fixture")
    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)

    def run(status=2, target=OLD, *flags):
        source.write_text(json.dumps(inventory))
        code = disks.main([str(source), "--retiring-key", target, *flags])
        result = json.loads(capsys.readouterr().out)
        assert code == status, result
        assert (
            result["status"]
            == ["verified_clear", "retirement_dependency", "unverified"][status]
        )
        return result

    return inventory, data, source, run


def test_compute_inventory_budget_includes_per_disk_metadata(provider, monkeypatch):
    _, _, _, run = provider
    now = 0
    budgets = []
    monkeypatch.setattr(gcp.time, "monotonic", lambda: now)
    request = gcp.metadata_client("fixture", compute=True)

    def get(path, params, *, timeout):
        nonlocal now
        budgets.append(timeout)
        now += 1
        return request(path, params, timeout=timeout)

    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)
    result = run(2, FAMILY, "--timeout-seconds", "3")
    assert budgets == [3, 2, 1]
    assert "recovery deadline exceeded" in result["incomplete_reasons"]
    assert any(
        row.get("required_retiring_keys") == [FAMILY] for row in result["copies"]
    )


def test_paginated_disk_and_snapshot_audit(provider):
    inventory, data, source, run = provider
    report = run(0, OLD, "--require-cmek", "--require-key-versions")
    assert report["completed_snapshot_scopes"] == ["global", REGION]
    assert report["inventory_sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()
    assert [row["resource"] for row in report["copies"]] == sorted(
        [DISK, REPLICA, SNAPSHOT, REGIONAL]
    )
    assert all(row["kms_key_name"] == NEW for row in report["copies"])
    assert all(
        row["required_retiring_keys"] == [FAMILY] for row in run(1, FAMILY)["copies"]
    )
    assert all(row["required_retiring_keys"] == [NEW] for row in run(1, NEW)["copies"])


@pytest.mark.parametrize("resource", [DISK, REPLICA, SNAPSHOT, REGIONAL])
def test_single_retained_dependency(provider, resource):
    _, data, _, run = provider
    field = "diskEncryptionKey" if "/disks/" in resource else "snapshotEncryptionKey"
    data[resource, None][field]["kmsKeyName"] = OLD
    assert [
        row["resource"] for row in run(1)["copies"] if row["required_retiring_keys"]
    ] == [resource]
    data[resource, None][field]["kmsKeyName"] = FAMILY
    assert "kms_key_version_unresolved" in run()["incomplete_reasons"]
    run(0, FAMILY + "-other")
    run(2, FAMILY + "-other", "--require-key-versions")


@pytest.mark.parametrize("field", ["diskEncryptionKey", "snapshotEncryptionKey"])
def test_resource_key_can_refine_a_family_without_losing_version_identity(field):
    listed = dict(id="75", status="READY")
    detail = dict(listed, **{field: {"kmsKeyName": NEW}})
    assert disks.verified_key(listed, listed, field) == (None, None)
    expected = KeyDependency(disks.AUDIT, "kms", FAMILY, key_version="2")
    assert disks.verified_key(listed, detail, field) == (NEW, expected)
    listed[field] = {"kmsKeyName": FAMILY}
    assert disks.verified_key(listed, detail, field) == (NEW, expected)
    assert disks.verified_key(detail, detail, field) == (NEW, expected)


@pytest.mark.parametrize("field", ["diskEncryptionKey", "snapshotEncryptionKey"])
@pytest.mark.parametrize(
    "observed", [None, FAMILY, OLD, FAMILY + "-other/cryptoKeyVersions/2"]
)
def test_listing_version_must_survive_detail_read(field, observed):
    listed = dict(id="75", status="READY")
    detail = listed.copy()
    listed[field] = {"kmsKeyName": NEW}
    if observed is not None:
        detail[field] = {"kmsKeyName": observed}
    with pytest.raises(ValueError, match="unstable Compute Engine resource"):
        disks.verified_key(listed, detail, field)


def test_compute_report_preserves_sorted_target_names_and_wire_fields(provider):
    _, _, _, run = provider
    report = run(1, NEW, "--retiring-key", FAMILY)
    assert all(
        row
        == dict(
            resource=row["resource"],
            id=row["id"],
            kms_key_name=NEW,
            required_retiring_keys=[FAMILY, NEW],
            unresolved_retiring_keys=[],
        )
        for row in report["copies"]
    )


def test_uncertain_project_alias_and_google_managed_keys(provider):
    _, data, _, run = provider
    run(2, NEW.replace("/123/", "/other-id/"))
    run(0, OLD.replace("/123/", "/other-id/"))
    del data[DISK, None]["diskEncryptionKey"]
    run()
    del data["aggregated/disks", ""]["items"][ZONE]["disks"][0]["diskEncryptionKey"]
    run(0)
    assert "cmek_required" in run(2, OLD, "--require-cmek")["incomplete_reasons"]


@pytest.mark.parametrize(
    "change",
    [
        {"id": "5432"},
        {"status": "CREATING"},
        {"selfLink": "https://example.com"},
        {"name": "different"},
        {"diskEncryptionKey": {}},
        {"diskEncryptionKey": None},
        {"diskEncryptionKey": {"sha256": "unknown"}},
        {"diskEncryptionKey": {"kmsKeyName": "bogus"}},
        {"diskEncryptionKey": {"kmsKeyName": None}},
        {"diskEncryptionKey": {"kmsKeyName": FAMILY + "-other"}},
        {"error": {}},
    ],
)
def test_unstable_or_unknown_disk(provider, change):
    _, data, _, run = provider
    data[DISK, None].update(change)
    run()


@pytest.mark.parametrize(
    "change",
    [
        {"unreachables": ["zones/hidden"]},
        {"warning": {"code": "PARTIAL_SUCCESS"}},
        {"items": None},
        {"items": {ZONE: {"warning": {"code": "UNREACHABLE"}}}},
        {"kind": "compute#snapshotList"},
        {"items": {ZONE: {}}},
        {"nextPageToken": "disk2"},
        {"nextPageToken": False},
        {"error": {"code": 403}},
    ],
)
def test_incomplete_listing_preserves_other_dependencies(provider, change):
    _, data, _, run = provider
    data["aggregated/disks", "disk2"].update(change)
    result = run(2, NEW)
    assert "disks_listing_failed" in result["incomplete_reasons"]
    assert any(
        row["resource"] == REGIONAL and row["required_retiring_keys"] == [NEW]
        for row in result["copies"]
    )


@pytest.mark.parametrize(
    "key",
    [
        ("regions", "region2"),
        ("aggregated/instantSnapshots", ""),
        (REGION + "/snapshots", "snap2"),
        (DISK, None),
        ("global/snapshots", ""),
    ],
)
def test_provider_failure_blocks_even_when_no_missing_expected_rows(provider, key):
    inventory, data, _, run = provider
    data[key] = OSError("provider failed")
    run()


def test_regional_disk_requires_its_snapshot_scope_even_with_no_expected_snapshots(
    provider,
):
    inventory, data, _, run = provider
    # The disk and global snapshot inventories still match exactly. Only the
    # aggregate disk listing exposes the missing regional snapshot sweep.
    regional_snapshot = inventory["copies"].pop()
    assert regional_snapshot["resource"] == REGIONAL
    other = "regions/us-east1"
    data["regions", "region2"]["items"] = [item(other, 91)]
    data[other + "/snapshots", ""] = dict(kind=disks.LIST_KINDS["snapshots"], items=[])
    result = run(2, NEW)
    assert result["completed_snapshot_scopes"] == ["global", other]
    assert result["incomplete_reasons"] == ["missing_regional_snapshot_scope"]
    assert {row["resource"] for row in result["copies"]} == {DISK, REPLICA, SNAPSHOT}
    assert all(row["required_retiring_keys"] == [NEW] for row in result["copies"])
    data["regions", "region2"]["items"].append(item(REGION, 12))
    data[REGION + "/snapshots", "snap2"]["items"].clear()
    assert run(0)["completed_snapshot_scopes"] == ["global", other, REGION]


@pytest.mark.parametrize("collection", ["disks", "instantSnapshots"])
@pytest.mark.parametrize(
    "scope", ["regions/us-east1", "zones/us-east1-b", "zones/us-east1-ai2b"]
)
def test_empty_aggregate_group_still_identifies_a_snapshot_region(
    provider, collection, scope
):
    _, data, _, run = provider
    groups = data["aggregated/" + collection, ""]["items"]
    groups[scope] = dict(warning=dict(code="NO_RESULTS_ON_PAGE"))
    assert run()["incomplete_reasons"] == ["missing_regional_snapshot_scope"]
    region = "regions/us-east1"
    data["regions", "region2"]["items"].append(item(region, 91))
    data[region + "/snapshots", ""] = dict(kind=disks.LIST_KINDS["snapshots"], items=[])
    assert run(0)["completed_snapshot_scopes"] == ["global", region, REGION]


def test_instant_snapshot_needs_independent_evidence(provider):
    inventory, data, _, run = provider
    resource = ZONE + "/instantSnapshots/quick"
    inventory["copies"].append(dict(resource=resource, id="70"))
    data["aggregated/instantSnapshots", ""]["items"][ZONE] = dict(
        instantSnapshots=[item(resource, 70)]
    )
    assert (
        "instant_snapshot_requires_separate_verification" in run()["incomplete_reasons"]
    )


def test_reconcile_missing_extra_duplicate_and_replaced(provider):
    inventory, data, _, run = provider
    snapshot = inventory["copies"].pop()
    run()
    inventory["copies"].extend([snapshot, snapshot])
    run()
    inventory["copies"].pop()
    snapshot["id"] = "789"
    run()
    snapshot["id"] = "4"
    data["global/snapshots", "snap2"]["items"] *= 2
    run()


def test_inventory_generation_changes(provider, monkeypatch):
    _, _, _, run = provider
    monkeypatch.setattr(gcp, "current_generations", lambda sources: False)
    assert "inventory changed during audit" in run()["incomplete_reasons"]


@pytest.mark.parametrize(
    "change",
    [
        {"version": True},
        {"project": "../other"},
        {"copies": {}},
        {"copies": [dict(resource="global/images/a", id="1")]},
    ],
)
def test_malformed_inventory_before_adc(provider, monkeypatch, change):
    inventory, _, _, run = provider
    monkeypatch.setattr(gcp, "access_token", lambda **kw: pytest.fail("no ADC needed"))
    inventory.update(change)
    run()


@pytest.mark.parametrize(
    "status,body",
    [
        (200, b'{"kind":"example"}'),
        (200, b'{"kind":"a","kind":"b"}'),
        (403, b"denied"),
        (302, b"redirect"),
    ],
)
def test_compute_client_get_only_and_rejects_redirects(monkeypatch, status, body):
    calls = []

    class Connection:
        def __init__(self, host, timeout):
            assert host == "compute.googleapis.com"
            assert timeout > 0

        def request(self, method, path, headers):
            assert method == "GET"
            assert path == BASE + "regions?pageToken=a%2Fb"
            assert headers == {"Authorization": "Bearer example"}
            calls.append(method)

        def getresponse(self):
            self.status = status
            return self

        def getheader(self, name):
            return None

        def read1(self, limit):
            nonlocal body
            result, body = body[:limit], body[limit:]
            return result

        def close(self):
            calls.append("closed")

    monkeypatch.setattr(gcp, "access_token", lambda *, timeout: "example")
    monkeypatch.setattr(disks.http.client, "HTTPSConnection", Connection)
    get = gcp.GoogleReader(gcp.time.monotonic() + 30, compute=True).get
    args = (BASE + "regions", {"pageToken": "a/b"})
    if body == b'{"kind":"example"}':
        assert get(*args) == dict(kind="example")
    else:
        with pytest.raises(ValueError):
            get(*args)
    assert calls == ["GET", "closed"]


@pytest.mark.parametrize(
    "change",
    [
        "disk_key",
        "regional_key",
        "global_key",
        "disk_missing",
        "disk_replaced",
        "instant_snapshot",
        "duplicate",
        "new_region",
        "unlisted_aggregate_region",
        "unlisted_aggregate_zone",
        "detail_failure",
        "incomplete_page",
        "deadline",
    ],
)
def test_compute_rechecks_all_resources_under_original_deadline(
    provider, monkeypatch, change
):
    _, data, _, run = provider
    request = gcp.metadata_client("fixture", compute=True)
    passes = 0
    now = 0
    monkeypatch.setattr(gcp.time, "monotonic", lambda: now)

    def get(path, params, *, timeout):
        nonlocal passes, now
        if path == BASE + "aggregated/disks" and "pageToken" not in params:
            passes += 1
            if passes == 1:
                now = 20
            if passes == 2:
                assert timeout == 10
                # Keep the listed key family valid while the GET version changes.
                if change == "disk_key":
                    data[DISK, None]["diskEncryptionKey"]["kmsKeyName"] = OLD
                elif change in ("regional_key", "global_key"):
                    resource = REGIONAL if change == "regional_key" else SNAPSHOT
                    data[resource, None]["snapshotEncryptionKey"]["kmsKeyName"] = OLD
                elif change == "disk_missing":
                    data["aggregated/disks", "disk2"]["items"].clear()
                elif change == "disk_replaced":
                    data["aggregated/disks", ""]["items"][ZONE]["disks"][0]["id"] = "56"
                elif change == "instant_snapshot":
                    data["aggregated/instantSnapshots", ""]["items"][ZONE] = dict(
                        instantSnapshots=[item(ZONE + "/instantSnapshots/quick", 70)]
                    )
                elif change == "duplicate":
                    data["global/snapshots", "snap2"]["items"] *= 2
                elif change in ("unlisted_aggregate_region", "unlisted_aggregate_zone"):
                    groups = data["aggregated/disks", "disk2"]["items"]
                    scope = (
                        "zones/us-east1-b"
                        if change.endswith("zone")
                        else "regions/us-east1"
                    )
                    groups[scope] = dict(warning=dict(code="NO_RESULTS_ON_PAGE"))
                elif change == "new_region":
                    region = "regions/us-east1"
                    data["regions", "region2"]["items"].append(item(region, 75))
                    data[region + "/snapshots", ""] = dict(
                        kind=disks.LIST_KINDS["snapshots"], items=[]
                    )
                elif change == "detail_failure":
                    data[REPLICA, None] = OSError("unavailable disk")
                elif change == "incomplete_page":
                    data[REGION + "/snapshots", "snap2"]["unreachables"] = [REGION]
                elif change == "deadline":
                    now = 31
        return request(path, params, timeout=timeout)

    monkeypatch.setattr(gcp, "metadata_client", lambda token, *, compute: get)
    target = NEW if change == "deadline" else OLD
    result = run(2, target, "--timeout-seconds", "30")
    assert passes == 2
    expected = (
        "recovery deadline exceeded"
        if change == "deadline"
        else "resource_recheck_failed"
        if change in ("detail_failure", "incomplete_page")
        else "resources_changed_during_audit"
    )
    assert result["incomplete_reasons"] == [expected]
    # Retain the original dependencies when confirmation cannot complete.
    assert len(result["copies"]) == 4
    assert all(row["kms_key_name"] == NEW for row in result["copies"])
    if change == "deadline":
        assert all(row["required_retiring_keys"] == [NEW] for row in result["copies"])
