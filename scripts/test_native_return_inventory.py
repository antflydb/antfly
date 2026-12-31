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

"""Offline contract checks for separately retained QuePaxa to Raft transfers."""

import json
import sys
from copy import deepcopy

import collect_native_return_inventory as collector
import pytest
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as retention
from recovery.key_dependency import require_descriptors
from recovery.native_return import (
    RETURN_FIELDS,
    RETURN_FILES,
    approved_return,
    normalize_plan,
    pin_bundle,
    plan_digest,
)
from recovery.retained_bindings import retention_conflict
from recovery.retained_dependencies import retained_dependencies
from recovery.retained_inventory import inventory
from test_raft_return_receipt import snapshot
from test_verify_retained_backup_keys import history_transfer

# handoff.zig's "QuePaxa protected native return pins" vector.
PLAN = {
    "migration": 89,
    "source_group": 2,
    "source_epoch": 1,
    "source_application": 4,
    "source_incarnation": "1" * 32,
    "cut": 3,
    "prefix_hash": "p" * 32,
    "target_group": 2,
    "target_incarnation": "2" * 32,
    "source_voters": [3, 1, 2],
    "target_voters": [4, 5, 6],
    "image_source": 3,
    "identified_rows": True,
    "snapshot_sha256": [115] * 32,
    "receipts_sha256": "r" * 32,
    "scoped_outcomes_sha256": None,
    "protected_native": True,
    "capture_pin": list(
        bytes.fromhex(
            "3a62274ed13b1e8fc2f6d1dc47f483a21bcc7c90570d2970080514a0736fcb1c"
        )
    ),
}
APPROVED = "f5977e59b120bbd6333cf0e78def7983151b2573662b9a802436ae17e2abf44f"
SCOPE = "ab" * 16


@pytest.fixture
def donor(tmp_path):
    root = tmp_path.resolve() / "bundle"
    root.mkdir()
    for name in RETURN_FILES:
        (root / name).write_bytes(name.encode())
    approvals = root.parent / "approvals.json"
    approvals.write_text(json.dumps([{"plan": PLAN, "authorized": APPROVED}]))
    return root, approvals


def collect(donor, **options):
    return collector.collect(*donor, APPROVED, 2, SCOPE, "cold", **options)


def report(item, frozen=True):
    transfer = history_transfer(group=2, index=2, scope=SCOPE)
    if not frozen:
        transfer["frozen_key_id"] = None
        transfer["transfer_ciphers"]["frozen"] = None
        transfer["transfer_dependencies"]["frozen"] = None
    return {
        **{field: item[field] for field in ("format", *RETURN_FIELDS)},
        "transfer": transfer,
    }


def audit(
    donor, document, monkeypatch, capsys, *, target="unrelated", reply=None, extra=()
):
    root, _ = donor
    inventory_path = root.parent / "copies.json"
    inventory_path.write_text(json.dumps(document))
    ring = root.parent / "transfer.keyring"
    ring.write_text("{}")
    binary = root.parent / "antfly-fixture"
    binary.write_text("fixture")
    args = [
        str(inventory_path),
        "--antfly",
        str(binary),
        "--retiring-key",
        target,
        "--require-key-descriptors",
        *extra,
    ]
    (item,) = document["copies"]
    if "recovery_profile" in item:
        profiles = root.parent / "profiles.json"
        profiles.write_text(json.dumps({"cold": {"keyring": ring.name}}))
        args.extend(["--keyring-profiles", str(profiles)])
    else:
        args.extend(["--snapshot-transfer-keyring", str(ring)])

    def run(command, timeout):
        assert [str(arg) for arg in command] == [
            str(binary),
            "storage",
            "verify-native-return-bundle",
            str(root),
            str(ring),
            "2",
            "2",
            "1",
            SCOPE,
            (b"s" * 32).hex(),
        ]
        assert timeout > 0
        return report(item) if reply is None else reply(item)

    monkeypatch.setattr(retention, "native_report", run)
    code = retention.main(args)
    return code, json.loads(capsys.readouterr().out)


def test_scoped_outcomes_bind_protected_approval_and_retained_copy(donor):
    root, approvals = donor
    # The independent scoped vector lives beside the null vector in handoff.zig.
    plan = dict(
        PLAN,
        scoped_outcomes_sha256=[ord("o")] * 32,
        capture_pin=list(
            bytes.fromhex(
                "0391ae7b43ddfb4dc022e595a622b27f08fd025cd2022a7c7e5c1fa5934dfa28"
            )
        ),
    )
    digest = "7fcc4cad657d7f0ee17e43017d3a1e5efa0c8e3791de201148bf1274413d0ca8"
    assert plan_digest(plan) == digest
    approvals.write_text(json.dumps([dict(plan=plan, authorized=digest)]))
    normalized = approved_return(approvals, 2, digest)
    assert normalized["scoped_outcomes_sha256"] == (b"o" * 32).hex()
    assert plan_digest(normalized) == digest
    document = collector.collect(root, approvals, digest, 2, SCOPE, "cold")
    (item,) = document["copies"]
    assert item["plan"] == normalized
    inventory(json.dumps(document))
    for changed in (None, "af" * 32):
        item["plan"]["scoped_outcomes_sha256"] = changed
        with pytest.raises(ValueError, match="differs from approved plan"):
            inventory(json.dumps(document))
    del plan["scoped_outcomes_sha256"]
    with pytest.raises(ValueError, match="plan fields"):
        normalize_plan(plan)


def test_approved_digest_and_canonical_collection(donor, monkeypatch, capsys):
    root, approvals = donor
    plan = approved_return(approvals, 2, APPROVED)
    assert plan_digest(plan) == APPROVED
    assert plan == normalize_plan(plan) == normalize_plan(PLAN)
    assert plan["snapshot_sha256"] == (b"s" * 32).hex()
    output = root.parent / "inventory.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "collect",
            "--bundle",
            str(root),
            "--approvals",
            str(approvals),
            "--approved-digest",
            APPROVED,
            "--group",
            "2",
            "--ref",
            "cold",
            "--transfer-scope",
            SCOPE,
            "--output",
            str(output),
        ],
    )
    collector.main()
    assert capsys.readouterr().out == ""
    assert json.loads(output.read_text()) == collect(donor)
    assert collect(donor)["copies"][0]["plan"] == plan
    assert not output.stat().st_mode & 0o077
    with pytest.raises(SystemExit):
        collector.main()
    assert output.exists()


@pytest.mark.parametrize(
    "change",
    [
        {"source_epoch": True},
        {"source_epoch": 2},
        {"cut": 1},
        {"target_group": 9},
        {"source_application": 0},
        {"migration": 2**128},
        {"source_voters": [1, 2, 3]},
        {"source_voters": [1, 1, 3]},
        {"image_source": 8},
        {"target_voters": [6, 5, 4]},
        {"source_incarnation": "2" * 32},
        {"capture_pin": None},
        {"scoped_outcomes_sha256": "o" * 32},
        {"scoped_outcomes_sha256": "00" * 32},
        {"scoped_outcomes_sha256": [True] * 32},
        {"scoped_outcomes_sha256": [1] * 31},
        {"identified_rows": False},
        {"protected_native": False},
        {"receipts_sha256": "g" * 32},
        {"prefix_hash": [True] * 32},
    ],
)
def test_malformed_or_wrong_plan(donor, change):
    _, approvals = donor
    approvals.write_text(
        json.dumps([{"plan": {**PLAN, **change}, "authorized": APPROVED}])
    )
    with pytest.raises(ValueError):
        collect(donor)


@pytest.mark.parametrize(
    "voter, digest",
    [
        (3, "13d0106388c2c0b33862bf52f13270d2645f26985abd2053a7803cd8d95759e0"),
        (1, "b74f578dd5c14d938e85112ab9939156748d4ea822568c6680cc4fd1794861a3"),
    ],
    ids=["producer", "witness"],
)
def test_producer_and_witness_cannot_join_the_returning_roster(donor, voter, digest):
    # Both v4 digests match their modified rosters. Re-pinning cannot turn a
    # source voter into an independent destination.
    root, approvals = donor
    document = collect(donor)
    targets = [voter, 5, 6]
    invalid = dict(PLAN, target_voters=targets)
    approvals.write_text(json.dumps([dict(plan=invalid, authorized=digest)]))
    with pytest.raises(ValueError, match="disjoint"):
        collector.collect(root, approvals, digest, 2, SCOPE, "cold")
    (item,) = document["copies"]
    item["plan"]["target_voters"] = targets
    item["plan_sha256"] = digest
    with pytest.raises(ValueError, match="disjoint"):
        inventory(json.dumps(document))


def test_independent_plan_pin_and_unique_approval(donor):
    _, approvals = donor
    with pytest.raises(ValueError):
        approved_return(approvals, 2, "ab" * 32)
    with pytest.raises(ValueError):
        approved_return(approvals, 3, APPROVED)
    entries = json.loads(approvals.read_text())
    approvals.write_text(json.dumps(entries * 2))
    with pytest.raises(ValueError):
        collect(donor)
    approvals.write_text(json.dumps(entries).replace('"cut": 3', '"cut": 3, "cut": 3'))
    with pytest.raises(ValueError):
        collect(donor)


@pytest.mark.parametrize("key", ["payload", "primary", "witness", "frozen", "other"])
@pytest.mark.parametrize("frozen", [True, False])
def test_standalone_uses_every_authenticated_role(
    donor, monkeypatch, capsys, key, frozen
):
    document = collect(donor, recovery_profile="cold" if frozen else None)
    code, result = audit(
        donor,
        document,
        monkeypatch,
        capsys,
        target=key,
        reply=lambda item: report(item, frozen=frozen),
    )
    (row,) = result["copies"]
    keys = {"payload", "witness", "primary"}
    if frozen:
        keys.add("frozen")
    assert code == int(key in keys), result
    assert "wrapping_key_id" not in row and "wrappers" not in row
    assert "plan" not in row and "capture_pin" not in json.dumps(row)
    require_descriptors(row)
    dependencies = retained_dependencies(row, True)
    assert dependencies.keys == keys
    assert dependencies.ciphers == {"aes256-gcm"}
    assert dependencies.cipher_scope_complete
    bindings = fleet.match_local_inventory(
        json.dumps(document), result, require_voter_controls=True
    )
    assert (("native_return", 2, "1" * 32, 1), APPROVED) in bindings
    assert (
        fleet.local_status(
            result,
            {"repository_roots": [], "directory_envelope_roots": []},
            {key},
            set(),
            None,
        )
        == result["status"]
    )


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "extra",
        "nested",
        "empty",
        "symlink",
        "linked-root",
        "limit",
    ],
)
def test_pin_exact_physical_files_before_read(donor, fault):
    root, _ = donor
    stream = root / "snapshot.bin"
    if fault == "missing":
        stream.unlink()
    elif fault == "extra":
        (root / "unlisted").write_bytes(b"unlisted")
    elif fault == "nested":
        (root / "subdirectory").mkdir()
    elif fault == "empty":
        stream.write_bytes(b"")
    elif fault == "symlink":
        stream.unlink()
        stream.symlink_to("return.json")
    elif fault == "linked-root":
        alias = root.parent / "alias"
        alias.symlink_to(root)
        root = alias
    limit = sum(len(name) for name in RETURN_FILES) - 1 if fault == "limit" else None
    with pytest.raises(ValueError):
        pin_bundle(root, limit)


@pytest.mark.parametrize("name", sorted(RETURN_FILES))
@pytest.mark.parametrize("when", ["before", "after", "same-bytes"])
def test_changed_generation_is_not_verified(donor, monkeypatch, capsys, name, when):
    document = collect(donor)
    path = donor[0] / name
    if when == "before":
        path.write_bytes(b"unexpected")

    def changed(item):
        assert when != "before", "changed bytes reached native verification"
        value = name.encode() if when == "same-bytes" else b"changed"
        replacement = path.parent.parent / "replacement"
        replacement.write_bytes(value)
        replacement.replace(path)
        return report(item)

    code, result = audit(donor, document, monkeypatch, capsys, reply=changed)
    assert code == 2
    assert result["copies"][0]["status"] == "unverified"


@pytest.mark.parametrize(
    "fault",
    [
        *RETURN_FIELDS,
        "format",
        "unexpected-wal",
        "transfer-index",
        "scope",
        "no-witness",
        "frozen-missing",
        "no-payload",
        "descriptor",
        "cipher",
        "empty-transfer",
        "changed-materialization",
        "key-swap",
        "wrong-group",
        "boolean-epoch",
        "wrong-backend",
        "missing-cipher",
        "missing-role",
    ],
)
def test_reject_mismatched_or_incomplete_native_reports(
    donor, monkeypatch, capsys, fault
):
    document = collect(donor)

    def changed(item):
        data = report(item)
        t = data["transfer"]
        if fault in RETURN_FIELDS:
            value = data[fault]
            data[fault] = value + 1 if type(value) is int else "c" * len(value)
        elif fault == "format":
            data["format"] = "raft_snapshot"
        elif fault == "unexpected-wal":
            data["wrapping_key_id"] = "wal"
        elif fault == "transfer-index":
            t["index"] += 1
        elif fault == "scope":
            t["transfer_scope"] = "cc" * 16
        elif fault == "no-witness":
            t["witness_key_id"] = None
        elif fault == "frozen-missing":
            t["frozen_key_id"] = None
        elif fault == "no-payload":
            t["payload_key_id"] = None
        elif fault == "descriptor":
            del t["transfer_dependencies"]["primary"]
        elif fault == "cipher":
            t["transfer_ciphers"]["primary"]["runs"] = 2
        elif fault == "empty-transfer":
            del data["transfer"]
        elif fault == "changed-materialization":
            t["transfer_materialization"] = "11" * 16
        elif fault == "key-swap":
            t["witness_key_id"] = "payload"
        elif fault == "wrong-group":
            data["transfer"] = history_transfer(group=1, index=2, scope=SCOPE)
        elif fault == "boolean-epoch":
            data["source_epoch"] = True
        elif fault == "wrong-backend":
            data["transfer"] = history_transfer(
                backend="raft", group=2, index=2, scope=SCOPE
            )
        elif fault == "missing-cipher":
            del t["transfer_ciphers"]
        elif fault == "missing-role":
            del t["transfer_dependencies"]["frozen"]
        return data

    code, result = audit(donor, document, monkeypatch, capsys, reply=changed)
    assert code == 2 and result["status"] == "unverified"


def test_keyring_and_budget_rechecked(donor, monkeypatch, capsys):
    document = collect(donor, recovery_profile="cold")

    def changed_ring(item):
        (donor[0].parent / "transfer.keyring").write_bytes(b"changed")
        return report(item)

    code, _ = audit(donor, document, monkeypatch, capsys, reply=changed_ring)
    assert code == 2
    code, _ = audit(
        donor,
        document,
        monkeypatch,
        capsys,
        reply=lambda _: pytest.fail("exceeded budget before scan"),
        extra=["--max-input-bytes", "2"],
    )
    assert code == 2


@pytest.mark.parametrize(
    "fault",
    [
        "group",
        "boolean-epoch",
        "plan",
        "receipt",
        "image",
        "outer-key",
        "files",
        "unexpected-field",
        "no-identity",
        "no-descriptor",
        "no-transfer",
    ],
)
def test_fleet_requires_independently_bound_identity(donor, monkeypatch, capsys, fault):
    document = collect(donor)
    code, result = audit(donor, document, monkeypatch, capsys)
    assert code == 0
    (row,) = result["copies"]
    if fault == "group":
        row["group"] += 1
    elif fault == "boolean-epoch":
        row["source_epoch"] = True
    elif fault == "plan":
        row["plan_sha256"] = "aa" * 32
    elif fault == "receipt":
        row["receipts_sha256"] = "aa" * 32
    elif fault == "image":
        row["image_sha256"] = "aa" * 32
    elif fault == "outer-key":
        row["wrapping_key_id"] = "extra"
    elif fault == "files":
        row["files"]["return.json"]["size_bytes"] += 1
    elif fault == "unexpected-field":
        row["transfer"]["other"] = "hello"
    elif fault == "no-identity":
        del row["plan_sha256"]
    elif fault == "no-descriptor":
        del row["transfer"]["transfer_dependencies"]
    elif fault == "no-transfer":
        del row["transfer"]
    with pytest.raises((ValueError, KeyError)):
        fleet.match_local_inventory(
            json.dumps(document), result, require_voter_controls=True
        )
        retained_dependencies(row, False)


def test_fleet_requires_independent_inventory_and_pinned_audit(
    donor, monkeypatch, capsys
):
    from recovery.evidence import timestamp

    document = collect(donor)
    code, result = audit(donor, document, monkeypatch, capsys)
    assert code == 0
    entry = {
        "audit": fleet.LOCAL,
        "scope": {"repository_roots": [], "directory_envelope_roots": []},
        "inventory_sha256": result["inventory_sha256"],
        "retiring_keys": ["unrelated"],
        "retiring_archive_ciphers": [],
    }
    start, end = timestamp(result["started_at"]), timestamp(result["completed_at"])
    for extra in ({"inventory": "path"}, {"report_sha256": "ab" * 32}):
        with pytest.raises(ValueError, match="pinned inventory and audit"):
            fleet.match_report(dict(entry, **extra), result, start, end, end, None)
    entry.update(inventory="path", report_sha256="ab" * 32)
    assert fleet.match_report(entry, result, start, end, end, None) == fleet.CLEAR


@pytest.mark.parametrize("index", [3, 19])
def test_sealed_bundle_and_returned_checkpoint_share_receipts(
    donor, monkeypatch, capsys, index
):
    document = collect(donor)
    code, result = audit(donor, document, monkeypatch, capsys)
    assert code == 0
    (item,), (bundle,) = document["copies"], result["copies"]
    checkpoint = dict(
        snapshot(index=index, group=item["group"]),
        status="verified_other_key",
        expected_sha256="55" * 32,
        native_return=dict(
            plan_sha256=item["plan_sha256"],
            cut=item["index"] + 1,
            receipt_set_sha256=item["receipts_sha256"],
            receipt_count=1,
        ),
    )
    require_descriptors(checkpoint)

    def reconciled():
        reports = {
            name: (
                dict(audit=fleet.LOCAL, inventory=name),
                dict(copies=[row]),
                fleet.FleetEvidence(["old"]),
            )
            for name, row in (("bundle", bundle), ("raft", checkpoint))
        }
        results = {name: dict(status=fleet.CLEAR) for name in reports}
        fleet.fleet_status(["old"], reports, results)
        return {row["status"] for row in results.values()}

    copies, rows = [item, checkpoint], [bundle, checkpoint]
    assert retention_conflict(copies, rows) is None
    assert reconciled() == {fleet.CLEAR}
    checkpoint["native_return"]["receipt_set_sha256"] = "45" * 32
    assert retention_conflict(copies, rows) == "conflicting_retained_evidence"
    assert reconciled() == {fleet.UNVERIFIED}


def test_same_image_cannot_produce_conflicting_dependencies(donor, monkeypatch, capsys):
    document = collect(donor)
    code, result = audit(donor, document, monkeypatch, capsys)
    assert code == 0
    (row,) = result["copies"]
    other = deepcopy(row)
    assert retention_conflict(document["copies"] * 2, [row, other]) is None
    other["transfer"] = history_transfer(
        group=2, index=2, scope=SCOPE, native="different"
    )
    assert (
        retention_conflict(document["copies"] * 2, [row, other])
        == "conflicting_retained_evidence"
    )


@pytest.mark.parametrize(
    "fault", [None, "unlisted", "changed", "missing", "extra", "directory"]
)
def test_mounted_return_must_have_a_complete_inventory(donor, fault):
    root, _ = donor
    document = collect(donor)
    pins = fleet.SnapshotPaths()
    if fault != "unlisted":
        pins.register(root.parent, document["copies"][0], {})
    if fault == "changed":
        (root / "snapshot.bin").write_bytes(b"unexpected")
    if fault == "missing":
        (root / "snapshot.bin").unlink()
    if fault == "extra":
        (root / "extra").write_bytes(b"unexpected")
    if fault == "directory":
        (root / "unexpected").mkdir()
    if fault:
        with pytest.raises(ValueError, match="native return"):
            fleet.verify_mounted_files(
                {root: "fixture"}, {"fixture"}, {}, inventory=pins
            )
    else:
        result = fleet.verify_mounted_files(
            {root: "fixture"}, {"fixture"}, {}, inventory=pins
        )
        assert result["verified_native_return_bundles"] == 1


def test_cold_coverage_and_cipher_retirement(donor, monkeypatch, capsys):
    document = collect(donor)
    root, _ = donor
    generations = retention.directory_envelope_members(root.parent)[2]
    with pytest.raises(ValueError, match="unlisted native return"):
        retention.check_quepaxa_coverage(generations, [], root.parent)
    retention.check_quepaxa_coverage(generations, document["copies"], root.parent)
    code, result = audit(
        donor,
        document,
        monkeypatch,
        capsys,
        extra=["--retiring-archive-cipher", "aes256-gcm"],
    )
    assert code == 1
    assert result["copies"][0]["status"] == "uses_retiring_archive_cipher"
    assert result["copies"][0]["matched_archive_ciphers"] == ["aes256-gcm"]


@pytest.mark.parametrize(
    "fault",
    [
        "extra-member",
        "missing-member",
        "partial",
        "scope",
        "bool",
        "digest",
        "extra",
        "misplaced-key",
        "changed-plan",
        "noncanonical-plan",
        "changed-digest",
        "wrong-epoch",
    ],
)
def test_invalid_operator_inventory_rejected(donor, fault):
    document = collect(donor)
    (row,) = document["copies"]
    if fault == "extra-member":
        row["files"]["extra"] = row["files"]["snapshot.bin"]
    elif fault == "missing-member":
        del row["files"]["return.json"]
    elif fault == "partial":
        del row["receipts_sha256"]
    elif fault == "scope":
        row["transfer_scope"] = "0" * 32
    elif fault == "bool":
        row["index"] = True
    elif fault == "digest":
        row["sha256"] = "ff" * 32
    elif fault == "extra":
        row["transfer"] = {}
    elif fault == "misplaced-key":
        row["wrapping_key_id"] = "wal"
    elif fault == "changed-plan":
        row["plan"]["migration"] += 1
    elif fault == "noncanonical-plan":
        row["plan"] = PLAN
    elif fault == "changed-digest":
        row["plan_sha256"] = "ef" * 32
    elif fault == "wrong-epoch":
        row["source_epoch"] += 1
    with pytest.raises(ValueError):
        inventory(json.dumps(document))


def test_fleet_retains_each_role_for_one_shared_store_key(donor, monkeypatch, capsys):
    document = collect(donor)

    def shared(item):
        data = report(item)
        data["transfer"] = history_transfer(
            group=2, index=2, scope=SCOPE, native="shared-store"
        )
        return data

    code, result = audit(donor, document, monkeypatch, capsys, reply=shared)
    assert code == 0
    scan = fleet.FleetEvidence(
        {"shared-store"}, manifest=True, fleet_ciphers={"aes256-gcm"}
    )
    assert (
        fleet.local_status(
            result,
            {"repository_roots": [], "directory_envelope_roots": []},
            {"unrelated"},
            set(),
            scan,
        )
        == fleet.CLEAR
    )
    assert [target for target, _ in scan.matches] == ["shared-store"]
    assert not scan.cipher_unknown and not scan.unresolved
    (resource,) = scan.resources
    assert resource["sha256"] == document["copies"][0]["sha256"]
    assert {
        use["role"] for use in resource["components"] if use["matched_retiring_keys"]
    } == {
        "primary",
        "frozen",
    }
    assert all(
        use["recovery"] == "cold_reopen_and_read" and not use["recovery_checks"]
        for use in resource["components"]
    )
    (row,) = result["copies"]
    with pytest.raises(ValueError, match="outer"):
        require_descriptors({**row, "wrapping_key_id": "wal"})
