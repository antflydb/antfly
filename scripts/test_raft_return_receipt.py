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

"""Offline audit and rewrap checks for the authenticated Raft return floor."""

import hashlib
import json
from copy import deepcopy

import pytest
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as audit
from recovery import raft_rotation
from recovery.key_dependency import (
    RAFT_TRANSFER_FIELDS,
    raft_return_binding,
    require_descriptors,
    snapshot_identity,
    transfer_descriptors,
)
from recovery.retained_bindings import match_raft_snapshot, retention_conflict
from recovery.retained_inventory import inventory
from test_verify_retained_backup_keys import history_transfer


def snapshot(node=4, index=28, *, group=42):
    row = dict(
        **history_transfer(backend="raft", index=index, group=group),
        format="raft_snapshot",
        owner=f"antfly/data-raft/wal/v1/{node:032x}/{group}/{node}",
        term=3,
        size_bytes=4,
        digest=f"{index:064x}",
        ciphertext_digest=f"{node:064x}",
        changed=False,
        cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        wrapping_key_id="wal",
        native_return=dict(
            plan_sha256="bc" * 32,
            cut=28,
            receipt_set_sha256="df" * 32,
            receipt_count=0,
        ),
    )
    scope, member = snapshot_identity(row)
    row["key_dependency"] = dict(
        version=1,
        revision=1,
        role="raft_snapshot",
        scope=scope,
        member=member,
        key_reference="wal",
        key_version=None,
        cipher=row["envelope_cipher"],
        recovery="cold_reopen_and_read",
    )
    return row


@pytest.fixture
def local(tmp_path, monkeypatch, capsys):
    row = snapshot()
    path = tmp_path / "state-28-3.snap"
    path.write_bytes(b"test")
    row["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    item = {
        field: row[field]
        for field in ("format", "owner", "index", "term", "sha256", "transfer_scope")
    }
    item.update(ref="snapshot", path=path.name)
    manifest = tmp_path / "inventory.json"
    cli, wal, transfer = (tmp_path / name for name in ("cli", "wal", "transfer"))
    for file in (cli, wal, transfer):
        file.touch()
    args = [
        str(manifest),
        "--antfly",
        str(cli),
        "--directory-keyring",
        str(wal),
        "--snapshot-transfer-keyring",
        str(transfer),
        "--retiring-key",
        "retired",
        "--require-key-descriptors",
    ]

    def native(command, timeout):
        assert command[2] == "verify-raft-snapshot" and "--transfer-scope" in command
        return deepcopy(row)

    monkeypatch.setattr(audit, "native_report", native)

    def run():
        raw = json.dumps(dict(version=1, copies=[item])).encode()
        manifest.write_bytes(raw)
        code = audit.main(args)
        return code, raw, json.loads(capsys.readouterr().out)

    return item, row, run


@pytest.mark.parametrize("mode", ["missing", "null", "return", "pinned"])
def test_snapshot_audit_and_fleet_keep_return_identity(local, mode):
    item, native, run = local
    if mode == "missing":
        del native["native_return"]
    elif mode == "null":
        native["native_return"] = None
    elif mode == "pinned":
        item["native_return"] = native["native_return"]
    code, raw, report = run()
    assert code == 0
    (row,) = report["copies"]
    assert row.get("native_return") == native.get("native_return")
    require_descriptors(row)
    fleet.match_local_inventory(raw, report, require_voter_controls=True)
    if mode == "pinned":
        del row["native_return"]
        with pytest.raises(ValueError, match="differs from inventory"):
            fleet.match_local_inventory(raw, report, require_voter_controls=True)


@pytest.mark.parametrize(
    "field, value",
    [
        ("cut", 1),
        ("cut", 29),
        ("cut", 28.0),
        ("cut", True),
        ("receipt_count", -1),
        ("receipt_count", False),
        ("receipt_count", 1.0),
        ("receipt_count", 28),
        ("receipt_count", 2**64),
        ("plan_sha256", "a" * 63),
        ("plan_sha256", "AZ" * 32),
        ("receipt_set_sha256", "AB" * 32),
        ("receipt_set_sha256", None),
        ("receipt_set_sha256", 10),
        ("extra", 1),
    ],
)
def test_invalid_snapshot_guard_cannot_reach_a_verified_row(local, field, value):
    item, row, run = local
    row["native_return"][field] = value
    with pytest.raises(ValueError, match="native Raft return"):
        require_descriptors(row)
    assert run()[0] == 2
    item["native_return"] = row["native_return"]
    with pytest.raises(ValueError, match="native Raft return"):
        inventory(json.dumps(dict(version=1, copies=[item])))


def test_snapshot_guard_requires_authenticated_native_transfer(local):
    item, native, run = local
    for key in ("plan_sha256", "receipt_set_sha256", "cut", "receipt_count"):
        row = deepcopy(native)
        del row["native_return"][key]
        with pytest.raises(ValueError):
            match_raft_snapshot(item, row)
    for field in RAFT_TRANSFER_FIELDS:
        row = dict(native)
        del row[field]
        with pytest.raises(ValueError):
            transfer_descriptors(row)
        if field == "frozen_key_id":
            continue
        row = dict(native, **{field: None})
        with pytest.raises(ValueError):
            transfer_descriptors(row)
    legacy = dict(native)
    for key in ("key_dependency", "transfer_dependencies", "transfer_materialization"):
        del legacy[key]
    with pytest.raises(ValueError, match="required transfer"):
        transfer_descriptors(legacy)
    item["native_return"] = dict(native["native_return"], receipt_count=2)
    assert run()[0] == 2


@pytest.mark.parametrize("role", ["witness", "primary", "payload"])
def test_fleet_rechecks_the_transfer_identity_for_a_return(local, role):
    _, _, run = local
    code, raw, report = run()
    assert code == 0
    (row,) = report["copies"]
    row["transfer_dependencies"][role]["member"] += "-wrong"
    with pytest.raises(ValueError):
        fleet.match_local_inventory(raw, report, require_voter_controls=True)


def test_snapshot_return_boundary_and_optional_field_semantics():
    row = snapshot()
    row["native_return"].update(cut=2, receipt_count=1)
    assert raft_return_binding(row)["cut"] == 2
    row["index"] = 2**64 - 1
    row["native_return"].update(cut=row["index"], receipt_count=4096)
    assert raft_return_binding(row)["cut"] == row["index"]
    row["index"] += 1
    with pytest.raises(ValueError, match="native Raft return"):
        raft_return_binding(row)
    for binding in (False, 0, "other", [], {}):
        with pytest.raises(ValueError, match="native Raft return"):
            raft_return_binding(dict(snapshot(), native_return=binding))
    before = snapshot()
    del before["native_return"]
    after = dict(before, native_return=None)
    assert raft_rotation.snapshot_receipt(before) == raft_rotation.snapshot_receipt(
        after
    )
    assert raft_rotation.commitment(before) == raft_rotation.commitment(after)


@pytest.mark.parametrize("index", [4098, 2**64 - 1])
def test_protected_return_bounds_only_the_immutable_import(index):
    row = snapshot(index=index)
    row["native_return"].update(cut=4098, receipt_count=4096)
    assert raft_return_binding(row)["receipt_count"] == 4096
    require_descriptors(row)
    row["native_return"]["receipt_count"] = 4097
    with pytest.raises(ValueError, match="native Raft return"):
        require_descriptors(row)
    del row["native_return"]
    require_descriptors(row)


@pytest.mark.parametrize("add_null", [False, True])
def test_ordinary_outer_only_receipts_remain_valid(add_null):
    row = snapshot()
    for key in (
        *RAFT_TRANSFER_FIELDS,
        "transfer_ciphers",
        "transfer_dependencies",
        "transfer_materialization",
        "native_return",
    ):
        del row[key]
    if add_null:
        row["native_return"] = None
    require_descriptors(row)
    assert transfer_descriptors(row, required=True) == {}
    assert match_raft_snapshot(row, row) == ()


def test_snapshot_return_survives_rewrap_and_all_retained_cuts():
    before = snapshot()
    after = dict(
        before,
        wrapping_key_id="new",
        key_dependency=dict(before["key_dependency"], key_reference="new"),
    )
    require_descriptors(before)
    require_descriptors(after)
    assert raft_rotation.commitment(before) == raft_rotation.commitment(after)
    for mismatch in (None, dict(before["native_return"], receipt_count=1)):
        changed = dict(after, native_return=mismatch)
        assert raft_rotation.commitment(before) != raft_rotation.commitment(changed)
    later = snapshot(node=5, index=33)
    rows = [
        dict(row, expected_sha256=f"{i:064x}", status="verified_other_key")
        for i, row in enumerate((before, later), 20)
    ]
    assert retention_conflict(rows, rows) is None
    later["native_return"]["receipt_set_sha256"] = "ff" * 32
    assert retention_conflict(rows, rows) == "conflicting_retained_evidence"
