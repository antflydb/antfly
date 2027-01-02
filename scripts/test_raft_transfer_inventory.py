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

"""Offline producer, retained-key audit and retirement contracts for Raft transfers."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
import hashlib
import json
from pathlib import Path
import struct

import pytest

import collect_raft_transfer_inventory as collector
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as retention
from recovery.key_dependency import require_descriptors
from recovery.retained_bindings import retention_conflict
from recovery.retained_dependencies import retained_dependencies
from recovery.retained_inventory import RaftSnapshotIndex, inventory
from test_raft_return_receipt import snapshot
from test_verify_retained_backup_keys import history_transfer


SCOPE = "ab" * 16
FORMAT = "raft_snapshot_transfer"


@pytest.fixture
def checkpoint(tmp_path):
    path = tmp_path / "stopped.snap"
    witness = b"AFSE\x02\x00\x02\x00sealed witness"
    payload = b"ANTFLYE\n\x02\x00protected payload"
    # Opaque to the collector. The native verifier checks the logical digest.
    digest = bytes.fromhex("fe" * 32)
    header = struct.pack(
        "<8sIIQQQ32sQ32s",
        b"AFRSPAY\0",
        2,
        112,
        28,
        3,
        len(payload),
        digest,
        len(witness),
        hashlib.sha256(witness).digest(),
    )
    path.write_bytes(header + witness + payload)
    return [
        "cold",
        str(path),
        "42",
        "28",
        "3",
        SCOPE,
        digest.hex(),
        hashlib.sha256(path.read_bytes()).hexdigest(),
    ]


def audit(
    tmp_path,
    checkpoint,
    monkeypatch,
    capsys,
    *,
    key="other",
    profile=False,
    reply=None,
    extra=(),
    document=None,
):
    if document is None:
        document = collector.collect([checkpoint], "cold" if profile else None)
    items = {item["path"]: item for item in document["copies"]}
    manifest = tmp_path / "inventory.json"
    manifest.write_text(json.dumps(document))
    binary, ring = tmp_path / "antfly-fixture", tmp_path / "transfer.ring"
    binary.touch()
    ring.touch()
    args = [
        str(manifest),
        "--antfly",
        str(binary),
        "--retiring-key",
        key,
        "--require-key-descriptors",
        "--max-input-bytes",
        "10000",
        *extra,
    ]
    if profile:
        profiles = tmp_path / "profiles.json"
        profiles.write_text(json.dumps({"cold": {"keyring": ring.name}}))
        args.extend(["--keyring-profiles", str(profiles)])
    else:
        args.extend(["--snapshot-transfer-keyring", str(ring)])

    def run(command, timeout):
        item = items[str(command[4])]
        assert timeout > 0
        assert [str(arg) for arg in command] == [
            str(binary),
            "storage",
            "verify-raft-snapshot",
            "--inner-only",
            item["path"],
            "42",
            "28",
            "3",
            "--transfer-keyring",
            str(ring),
            "--transfer-scope",
            SCOPE,
            "--max-input-bytes",
            "10000",
        ]
        row = dict(
            history_transfer(backend="raft"),
            format=FORMAT,
            outer_protected=False,
            group=42,
            term=3,
            size_bytes=Path(item["path"]).stat().st_size,
            sha256=item["sha256"],
            digest=item["digest"],
        )
        if reply:
            reply(row)
        return row

    monkeypatch.setattr(retention, "native_report", run)
    code = retention.main(args)
    return code, manifest, json.loads(capsys.readouterr().out)


@pytest.mark.parametrize("key", ["payload", "primary", "frozen", "witness", "other"])
@pytest.mark.parametrize("frozen", [True, False])
def test_inner_transfer_audits_each_role(
    tmp_path, checkpoint, monkeypatch, capsys, key, frozen
):
    def reply(report):
        if not frozen:
            report["frozen_key_id"] = None
            report["transfer_dependencies"]["frozen"] = None
            report["transfer_ciphers"]["frozen"] = None

    code, manifest, result = audit(
        tmp_path, checkpoint, monkeypatch, capsys, key=key, profile=frozen, reply=reply
    )
    expected = {"payload", "primary", "witness"} | ({"frozen"} if frozen else set())
    assert code == int(key in expected), result
    (row,) = result["copies"]
    assert row["format"] == FORMAT and row["outer_protected"] is False
    assert not row.keys() & {
        "owner",
        "key_dependency",
        "wrapping_key_id",
        "cipher",
        "native_return",
    }
    require_descriptors(row)
    dependencies = retained_dependencies(row, True)
    assert dependencies.keys == expected
    assert dependencies.ciphers == {"aes256-gcm"} and dependencies.cipher_scope_complete
    fleet.match_local_inventory(
        manifest.read_bytes(), result, require_voter_controls=True
    )


def _plan(tmp_path, manifest, report, key):
    receipt = tmp_path / "audit.json"
    receipt.write_text(json.dumps(report))
    roots = {}
    for row in json.loads(manifest.read_bytes())["copies"]:
        path = Path(row["path"])
        if path.is_relative_to(tmp_path / "snapshots"):
            root = str(tmp_path / "snapshots")
            roots.setdefault(root, {"kind": "raft_transfers", "refs": []})[
                "refs"
            ].append(row["ref"])
        else:
            roots[str(path)] = {"kind": FORMAT, "refs": [row["ref"]]}
    entry = dict(
        id="retained",
        audit=fleet.LOCAL,
        retained_roots=roots,
        scope={"repository_roots": [], "directory_envelope_roots": []},
        inventory=manifest.name,
        inventory_sha256=report["inventory_sha256"],
        report=receipt.name,
        report_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest(),
        retiring_keys=[key],
        retiring_archive_ciphers=[],
        key_dependency_version=1,
        raft_snapshot_transfer_scopes=[SCOPE],
    )
    now = datetime.now(UTC)
    plan = dict(
        version=3,
        not_before=(now - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        valid_until=(now + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        require_audit_pins=True,
        fleet_retiring_keys=[key],
        scopes=[entry],
    )
    path = tmp_path / "plan.json"

    def reconcile():
        path.write_text(json.dumps(plan))
        return fleet.reconcile(path, lambda: now, dependency_manifest=True)

    return plan, entry, reconcile


@pytest.mark.parametrize("key", ["shared", "other"])
def test_full_fleet_keeps_distinct_roles_and_blocks_retirement(
    tmp_path, checkpoint, monkeypatch, capsys, key
):
    def shared(row):
        row.update(history_transfer(backend="raft", native="shared"))

    _, manifest, report = audit(
        tmp_path, checkpoint, monkeypatch, capsys, key=key, reply=shared
    )
    _, _, reconcile = _plan(tmp_path, manifest, report, key)
    result = reconcile()
    assert result["status"] == (fleet.DEPENDENCY if key == "shared" else fleet.CLEAR), (
        result
    )
    (scope,) = result["dependency_manifest"]["scopes"]
    (copy,) = scope["resources"]
    assert copy["sha256"] == checkpoint[-1]
    assert {c["role"] for c in copy["components"]} == {
        "payload",
        "witness",
        "primary",
        "frozen",
    }
    assert {c["role"] for c in copy["components"] if c["matched_retiring_keys"]} == (
        {"primary", "frozen"} if key == "shared" else set()
    )
    assert all(c["recovery"] == "cold_reopen_and_read" for c in copy["components"])


@pytest.mark.parametrize("position", [2, 3, 4])
def test_collector_rejects_boolean_positions(checkpoint, position):
    checkpoint[position] = True
    with pytest.raises(ValueError):
        collector.collect([checkpoint])


def test_producer_keeps_distinct_links_and_checks_all_pins(
    checkpoint, tmp_path, capsys
):
    link = tmp_path / "retained.snap"
    link.hardlink_to(checkpoint[1])
    alias = ["link", str(link), *checkpoint[2:]]
    collector.main(
        [
            "--checkpoint",
            *checkpoint,
            "--checkpoint",
            *alias,
            "--recovery-profile",
            "cold",
        ]
    )
    document = json.loads(capsys.readouterr().out)
    rows = inventory(json.dumps(document))
    assert [item["ref"] for item in rows] == ["cold", "link"]
    assert all(item["recovery_profile"] == "cold" for item in rows)
    assert rows[0]["sha256"] == rows[1]["sha256"] == checkpoint[-1]
    assert {row["path"] for row in rows} == {checkpoint[1], str(link)}
    with pytest.raises(ValueError, match="duplicate retention reference"):
        collector.collect([checkpoint, ["cold", *alias[1:]]])
    with pytest.raises(ValueError, match="duplicate Raft transfer path"):
        collector.collect([checkpoint, ["link", *checkpoint[1:]]])
    with pytest.raises(ValueError, match="duplicate Raft transfer path"):
        inventory(
            json.dumps(
                {
                    "version": 1,
                    "copies": [
                        rows[0],
                        {**rows[1], "path": f"{tmp_path}/sub/../stopped.snap"},
                    ],
                }
            )
        )


@pytest.mark.parametrize(
    ("position", "bad"),
    [
        (0, " "),
        (2, "0"),
        (3, "29"),
        (4, "4"),
        (5, "0" * 32),
        (6, "ab" * 32),
        (7, "ff" * 32),
    ],
)
def test_producer_rejects_invalid_pins_without_output(
    checkpoint, capsys, position, bad
):
    checkpoint[position] = bad
    with pytest.raises(SystemExit, match="2"):
        collector.main(["--checkpoint", *checkpoint])
    assert not capsys.readouterr().out


@pytest.mark.parametrize(
    "fault", ["wal", "witness", "payload", "partial", "link", "changed"]
)
def test_producer_requires_a_stable_regular_v2_transfer(
    tmp_path, checkpoint, monkeypatch, fault
):
    path = tmp_path / "stopped.snap"
    raw = bytearray(path.read_bytes())
    if fault == "link":
        symbolic = tmp_path / "symlink"
        symbolic.symlink_to(path)
        checkpoint[1] = str(symbolic)
    elif fault == "changed":
        original = collector.hash_generation

        def hash_and_change(*args, **kwargs):
            digest = original(*args, **kwargs)
            path.write_bytes(b"replaced")
            return digest

        monkeypatch.setattr(collector, "hash_generation", hash_and_change)
    else:
        if fault == "partial":
            raw = raw[:-1]
        else:
            raw[
                {"wal": 8, "witness": 118, "payload": raw.index(b"ANTFLYE")}[fault]
            ] ^= 1
        path.write_bytes(raw)
        checkpoint[-1] = hashlib.sha256(raw).hexdigest()
    with pytest.raises((ValueError, OSError)):
        collector.collect([checkpoint])


@pytest.mark.parametrize(
    "field", ["group", "index", "term", "digest", "transfer_scope", "sha256"]
)
def test_inventory_requires_cut_and_both_digests(checkpoint, field):
    document = collector.collect([checkpoint])
    (row,) = document["copies"]
    row.pop(field)
    with pytest.raises(ValueError):
        inventory(json.dumps(document))


@pytest.mark.parametrize(
    "fault",
    [
        "format",
        "owner",
        "wal",
        "return",
        "protected",
        "size",
        "term",
        "digest",
        "file",
        "scope",
        "group",
        "payload",
        "witness",
        "primary",
        "frozen",
        "projection",
        "seal",
        "cipher",
        "member",
        "materialization",
        "generation",
    ],
)
def test_rejects_incomplete_or_substituted_native_evidence(
    tmp_path, checkpoint, monkeypatch, capsys, fault
):
    def change(row):
        if fault in ("payload", "primary", "witness", "frozen"):
            del row[f"{fault}_key_id"]
        elif fault == "projection":
            for role in ("primary", "witness", "frozen"):
                row[f"{role}_key_id"] = None
                row["transfer_ciphers"][role] = row["transfer_dependencies"][role] = (
                    None
                )
        elif fault == "seal":
            row["transfer_dependencies"]["witness"] = None
        elif fault == "cipher":
            del row["transfer_ciphers"]["witness"]
        elif fault == "member":
            row.update(history_transfer(backend="quepaxa"))
        elif fault == "generation":
            (tmp_path / "transfer.ring").write_bytes(b"replacement")
        else:
            row.update(
                {
                    "format": {"format": "raft_snapshot"},
                    "owner": {"owner": "fake"},
                    "wal": {"wrapping_key_id": "wal"},
                    "return": {"native_return": None},
                    "protected": {"outer_protected": 0},
                    "size": {"size_bytes": 42},
                    "term": {"term": 4},
                    "digest": {"digest": "aa" * 32},
                    "file": {"sha256": "aa" * 32},
                    "scope": {"transfer_scope": "aa" * 16},
                    "group": {"group": True},
                    "materialization": {"transfer_materialization": "aa" * 16},
                }[fault]
            )

    code, _, report = audit(tmp_path, checkpoint, monkeypatch, capsys, reply=change)
    assert code == 2 and report["copies"][0]["status"] == "unverified"


def test_aes_cipher_and_missing_profile_fail_closed(
    tmp_path, checkpoint, monkeypatch, capsys
):
    code, manifest, report = audit(
        tmp_path,
        checkpoint,
        monkeypatch,
        capsys,
        profile=True,
        extra=["--retiring-archive-cipher", "aes256-gcm"],
    )
    assert code == 1
    assert report["copies"][0]["matched_archive_ciphers"] == ["aes256-gcm"]
    code = retention.main(
        [
            str(manifest),
            "--antfly",
            str(tmp_path / "antfly-fixture"),
            "--retiring-key",
            "other",
            "--snapshot-transfer-keyring",
            str(tmp_path / "transfer.ring"),
        ]
    )
    assert code == 2
    assert json.loads(capsys.readouterr().out)["copies"][0]["status"] == "unverified"


@pytest.mark.parametrize(
    "fault",
    [
        "unpinned",
        "scope",
        "wrong_scope",
        "wrong_file",
        "missing",
        "duplicate",
        "outer",
        "role",
    ],
)
def test_fleet_rejects_missing_substituted_or_duplicate_evidence(
    tmp_path, checkpoint, monkeypatch, capsys, fault
):
    _, manifest, report = audit(tmp_path, checkpoint, monkeypatch, capsys)
    (row,) = report["copies"]
    if fault == "missing":
        report["copies"].clear()
    elif fault == "duplicate":
        report["copies"].append(deepcopy(row))
    elif fault == "wrong_file":
        row["expected_sha256"] = "bc" * 32
    elif fault == "outer":
        row["wrapping_key_id"] = "wal"
    elif fault == "role":
        row["transfer_dependencies"]["primary"] = None
    plan, entry, reconcile = _plan(tmp_path, manifest, report, "other")
    if fault == "unpinned":
        del plan["require_audit_pins"]
        del entry["report_sha256"]
    elif fault == "scope":
        del entry["raft_snapshot_transfer_scopes"]
    elif fault == "wrong_scope":
        entry["raft_snapshot_transfer_scopes"] = ["bc" * 16]
    result = reconcile()
    assert result["status"] == fleet.UNVERIFIED
    assert "dependency_manifest" not in result


def test_inner_and_outer_mirrors_must_agree_without_covering_wal(
    tmp_path, checkpoint, monkeypatch, capsys
):
    _, manifest, report = audit(tmp_path, checkpoint, monkeypatch, capsys)
    (row,) = report["copies"]
    (item,) = json.loads(manifest.read_bytes())["copies"]
    outer = snapshot()
    del outer["native_return"]
    outer.update(
        ref="wal", status=row["status"], digest=row["digest"], expected_sha256="ab" * 32
    )
    voter = {
        k: outer[k]
        for k in ("ref", "format", "owner", "index", "term", "transfer_scope")
    }
    voter.update(path="state-28-3.snap", sha256=outer["expected_sha256"])
    assert retention_conflict([item, voter], [row, outer]) is None
    other = {**outer, "digest": "ba" * 32}
    assert (
        retention_conflict([item, voter], [row, other])
        == "conflicting_retained_evidence"
    )
    # Another sealed capture at that cut is legal under a fresh materialization.
    other = deepcopy(other)
    other["transfer_materialization"] = "bf" * 16
    witness = other["transfer_dependencies"]["witness"]
    witness["member"] = (
        witness["member"].rsplit("/", 1)[0] + "/" + other["transfer_materialization"]
    )
    require_descriptors(other)
    assert retention_conflict([item, voter], [row, other]) is None
    del voter["transfer_scope"]
    with pytest.raises(ValueError, match="transfer coverage"):
        inventory(json.dumps({"version": 1, "copies": [item, voter]}))


@pytest.mark.parametrize("fault", ["none", "missing", "changed"])
def test_mounted_transfer_rechecks_exact_physical_bytes(
    tmp_path, checkpoint, monkeypatch, capsys, fault
):
    _, manifest, result = audit(tmp_path, checkpoint, monkeypatch, capsys)
    members = fleet.SnapshotPaths()
    fleet.match_local_inventory(
        manifest.read_bytes(),
        result,
        inventory_dir=tmp_path,
        snapshot_paths=members,
        require_voter_controls=True,
    )
    source = tmp_path / "stopped.snap"
    assert members.payloads == {source: checkpoint[-1]}
    args = ({tmp_path: "restore"}, {"restore"}, {})
    if fault == "none":
        assert (
            fleet.verify_mounted_files(*args, inventory=members)["verified_payloads"]
            == 1
        )
        return
    if fault == "missing":
        source.rename(tmp_path / "renamed.snap")
    else:
        source.write_bytes(b"different")
    with pytest.raises(ValueError, match="mounted"):
        fleet.verify_mounted_files(*args, inventory=members)


def test_standalone_retention_cannot_cover_a_voter_wal(tmp_path, checkpoint):
    (item,) = collector.collect([checkpoint])["copies"]
    item["path"] = "snapshots/state-28-3.snap"
    paths = RaftSnapshotIndex()
    paths.register(tmp_path, item)
    assert not paths.active_refs and not paths.by_wal
    locations = {
        path: {("transfer", ref) for ref in refs}
        for path, refs in paths.locations.items()
    }
    with pytest.raises(ValueError, match="outside its voter WAL audit"):
        paths.validate(
            "voter", {"wal": "raft-log/state-wal/directory.key"}, tmp_path, locations
        )


@pytest.mark.parametrize(
    "item",
    [
        dict(format="afe", path="snapshots/state-28-3.snap.tmp-123"),
        dict(format="aflite", path="snapshots/retained/archive.aflite"),
        dict(format="afe", path="snapshots/retained/interrupted/backup.afe"),
        dict(
            format="directory_wal_segment",
            path="elsewhere/segment",
            envelope="snapshots/retained/directory.key",
        ),
    ],
)
def test_voter_recovery_checks_every_declared_location(tmp_path, item):
    index = RaftSnapshotIndex()
    index.register(tmp_path, dict(item, ref="detached"))
    locations = {
        path: {("offline", ref) for ref in refs}
        for path, refs in index.locations.items()
    }
    assert not index.active_refs
    wal = {"wal": "raft-log/state-wal/directory.key"}
    index.validate("live", wal, tmp_path / "independent-volume", locations)
    with pytest.raises(ValueError, match="outside its voter WAL audit"):
        index.validate("live", wal, tmp_path, locations)


@pytest.fixture
def tree(tmp_path, checkpoint):
    root = tmp_path / "snapshots"
    (root / "retained").mkdir(parents=True)
    active = root / "state-28-3.snap"
    retained = root / "retained" / ("cd" * 32 + ".snap")
    Path(checkpoint[1]).rename(active)
    retained.hardlink_to(active)
    return [
        ["active", str(active), *checkpoint[2:]],
        ["held", str(retained), *checkpoint[2:]],
    ]


def test_e2e_standalone_transfer_keeps_file_scope(
    tmp_path, checkpoint, monkeypatch, capsys
):
    # The packaged fixture retains this basename next to separate operator files.
    path = tmp_path / "state-28-3.snap"
    Path(checkpoint[1]).rename(path)
    checkpoint[:2] = ["held-checkpoint", str(path)]
    collector.main(["--checkpoint", *checkpoint])
    document = json.loads(capsys.readouterr().out)
    (tmp_path / "unrelated.snap").write_bytes(b"another file")
    code, manifest, report = audit(
        tmp_path, checkpoint, monkeypatch, capsys, document=document, key="witness"
    )
    assert code == 1 and report["copies"][0]["status"] == "requires_key"
    assert "raft_transfer_coverage" not in report
    _, _, reconcile = _plan(tmp_path, manifest, report, "witness")
    assert reconcile()["status"] == fleet.DEPENDENCY


@pytest.mark.parametrize("field", ["missing", "role", "root", "member", "cohort"])
def test_transfer_tree_requires_an_independent_root_even_with_valid_report(
    tmp_path, tree, monkeypatch, capsys, field
):
    document = collector.collect(tree)
    code, manifest, report = audit(
        tmp_path, tree[0], monkeypatch, capsys, document=document
    )
    assert code == 0
    _, entry, reconcile = _plan(tmp_path, manifest, report, "other")
    assert reconcile()["status"] == fleet.CLEAR
    approved = entry["retained_roots"]
    root = str(tmp_path / "snapshots")
    if field == "missing":
        del entry["retained_roots"]
    elif field == "role":
        approved[root]["kind"] = "capture"
    elif field == "root":
        approved[str(tmp_path / "also/snapshots")] = approved.pop(root)
    elif field == "member":
        approved[root]["refs"].remove("held")
    elif field == "cohort":
        # Both the active copy and its cold link use the same key scope.
        # Removing the link from both receipts must not erase its approval.
        document["copies"] = [row for row in document["copies"] if row["ref"] != "held"]
        Path(tree[1][1]).unlink()
        code, manifest, report = audit(
            tmp_path, tree[0], monkeypatch, capsys, document=document
        )
        assert code == 0
        _, entry, reconcile = _plan(tmp_path, manifest, report, "other")
        assert reconcile()["status"] == fleet.CLEAR
        entry["retained_roots"] = approved
    result = reconcile()
    assert result["status"] == fleet.UNVERIFIED
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("case", ["active", "held", "both"])
def test_transfer_tree_binds_every_remaining_name(
    tmp_path, tree, monkeypatch, capsys, case
):
    active, held = tree
    if case != "both":
        drop = held if case == "active" else active
        Path(drop[1]).unlink()
        tree.remove(drop)
    document = collector.collect(tree)
    code, manifest, report = audit(
        tmp_path, active, monkeypatch, capsys, document=document
    )
    assert code == 0
    assert report["raft_transfer_coverage"] == [
        {"refs": [row[0] for row in tree], "status": "verified"}
    ]
    _, _, reconcile = _plan(tmp_path, manifest, report, "other")
    result = reconcile()
    assert result["status"] == fleet.CLEAR
    (scope,) = result["dependency_manifest"]["scopes"]
    assert {row["resource"]["ref"] for row in scope["resources"]} == {
        row[0] for row in tree
    }


@pytest.mark.parametrize(
    "fault",
    [
        "omit_held",
        "omit_active",
        "fresh",
        "hardlink",
        "unfinished",
        "nested",
        "symlink",
        "directory",
    ],
)
def test_collection_and_cold_audit_reject_unlisted_names_but_keep_known_blockers(
    tmp_path, tree, monkeypatch, capsys, fault
):
    document = collector.collect(tree)
    active, held = tree
    root = tmp_path / "snapshots"
    if fault.startswith("omit"):
        position = int(fault == "omit_held")
        del tree[position]
        del document["copies"][position]
    elif fault == "fresh":
        (root / "state-29-4.snap").write_bytes(b"new cut")
    elif fault == "hardlink":
        (root / "retained" / ("ef" * 32 + ".snap")).hardlink_to(active[1])
    elif fault == "unfinished":
        (root / "state-29-4.snap.tmp-123").write_bytes(b"partial")
    elif fault == "nested":
        (root / "retained" / "retained").mkdir()
    elif fault == "symlink":
        (root / "retained" / ("ef" * 32 + ".snap")).symlink_to(held[1])
    elif fault == "directory":
        (root / "other").mkdir()
    with pytest.raises((ValueError, OSError)):
        collector.collect(tree)
    code, _, report = audit(
        tmp_path, active, monkeypatch, capsys, key="witness", document=document
    )
    assert code == 2 and report["status"] == fleet.UNVERIFIED
    assert report["raft_transfer_coverage"][0]["status"] == fleet.UNVERIFIED
    assert all(row["status"] == "requires_key" for row in report["copies"])


@pytest.mark.parametrize(
    "fault",
    [
        "wrong_name",
        "zero_link",
        "wrong_group",
        "linked_root",
        "linked_retained",
        "linked_member",
    ],
)
def test_canonical_transfers_require_physical_tree_and_exact_cut_names(
    tmp_path, tree, fault
):
    active, held = tree
    root = tmp_path / "snapshots"
    if fault == "wrong_name":
        active[1] = str(Path(active[1]).rename(root / "state-29-3.snap"))
    elif fault == "zero_link":
        held[1] = str(Path(held[1]).rename(root / "retained" / ("0" * 64 + ".snap")))
    elif fault == "wrong_group":
        held[2] = "43"
    else:
        target = {
            "linked_root": root,
            "linked_retained": root / "retained",
            "linked_member": Path(held[1]),
        }[fault]
        target.symlink_to(target.rename(tmp_path / "moved"))
    with pytest.raises((ValueError, OSError)):
        collector.collect(tree)


@pytest.mark.parametrize("where", ["collection", "audit"])
@pytest.mark.parametrize("retained", [False, True])
def test_transfer_coverage_rechecks_directory_names_without_relying_on_clocks(
    tmp_path, tree, monkeypatch, capsys, where, retained
):
    from recovery import raft_transfer

    root = tmp_path / "snapshots"
    if not retained:
        Path(tree.pop()[1]).unlink()
        (root / "retained").rmdir()

    # Simulate unchanged directory timestamps. Use the exact pinned listing
    # to catch a newly published sibling even if metadata alone cannot.
    real_generation = raft_transfer.file_generation
    generations = {
        path.stat().st_ino: real_generation(path.stat())
        for path in (root, *root.glob("retained"))
    }

    def generation(info):
        return generations.get(info.st_ino, real_generation(info))

    monkeypatch.setattr("recovery.generations.file_generation", generation)

    def publish():
        directory = root / "retained"
        directory.mkdir(exist_ok=True)
        (directory / ("ba" * 32 + ".snap")).write_bytes(b"new copy")

    if where == "collection":
        pin = collector._pin

        def changed(row):
            result = pin(row)
            publish()
            return result

        monkeypatch.setattr(collector, "_pin", changed)
        with pytest.raises(ValueError, match="changed during collection"):
            collector.collect(tree)
    else:
        document = collector.collect(tree)
        code, _, report = audit(
            tmp_path,
            tree[0],
            monkeypatch,
            capsys,
            document=document,
            reply=lambda row: publish(),
        )
        assert code == 2
        assert report["raft_transfer_coverage"][0]["status"] == fleet.UNVERIFIED


@pytest.mark.parametrize(
    "fault",
    ["missing", "empty", "partial", "duplicate", "extra", "failed", "omitted_copy"],
)
def test_fleet_requires_cold_transfer_roster_even_when_report_reapproved(
    tmp_path, tree, monkeypatch, capsys, fault
):
    code, manifest, report = audit(
        tmp_path, tree[0], monkeypatch, capsys, document=collector.collect(tree)
    )
    assert code == 0
    coverage = report["raft_transfer_coverage"]
    if fault == "missing":
        del report["raft_transfer_coverage"]
    elif fault == "empty":
        coverage.clear()
    elif fault == "partial":
        coverage[0]["refs"].pop()
    elif fault == "duplicate":
        coverage.append(deepcopy(coverage[0]))
    elif fault == "extra":
        coverage[0]["refs"].append("unlisted")
    elif fault == "failed":
        coverage[0]["status"] = fleet.UNVERIFIED
    elif fault == "omitted_copy":
        document = json.loads(manifest.read_text())
        document["copies"].pop()
        report["copies"].pop()
        manifest.write_text(json.dumps(document))
        report["inventory_sha256"] = hashlib.sha256(manifest.read_bytes()).hexdigest()
    _, _, reconcile = _plan(tmp_path, manifest, report, "other")
    result = reconcile()
    assert result["status"] == fleet.UNVERIFIED
    assert "dependency_manifest" not in result


@pytest.mark.parametrize("fault", ["active", "retained", "extra"])
def test_mounted_transfer_tree_rechecks_unlisted_files(
    tmp_path, tree, monkeypatch, capsys, fault
):
    code, manifest, report = audit(
        tmp_path, tree[0], monkeypatch, capsys, document=collector.collect(tree)
    )
    assert code == 0
    index = fleet.SnapshotPaths()
    fleet.match_local_inventory(
        manifest.read_bytes(), report, inventory_dir=tmp_path, snapshot_paths=index
    )
    args = ({tmp_path: "restore"}, {"restore"}, {})
    assert fleet.verify_mounted_files(*args, inventory=index)["verified_payloads"] == 2
    root = tmp_path / "snapshots"
    target = {
        "active": root / "state-31-4.snap",
        "retained": root / "retained" / ("ba" * 32 + ".snap"),
        "extra": root / "other",
    }[fault]
    target.write_bytes(b"unlisted")
    with pytest.raises(ValueError, match="unlisted mounted Raft snapshot"):
        fleet.verify_mounted_files(*args, inventory=index)


def test_mixed_transfer_tree_failures_preserve_unrelated_observations(
    tmp_path, tree, monkeypatch, capsys
):
    root = tmp_path / "another" / "snapshots"
    root.mkdir(parents=True)
    second = root / "state-28-3.snap"
    source = Path(tree[0][1])
    second.write_bytes(source.read_bytes())
    other = ["other", str(second), *tree[0][2:]]
    cold = tmp_path / "state-28-3.snap"
    cold.write_bytes(source.read_bytes())
    third = ["detached", str(cold), *tree[0][2:]]
    doc = collector.collect([other, third, *tree])
    (root / "state-33-4.snap").touch()
    code, _, report = audit(tmp_path, tree[0], monkeypatch, capsys, document=doc)
    assert code == 2 and len(report["copies"]) == 4
    assert report["raft_transfer_coverage"] == [
        {"refs": ["active", "held"], "status": "verified"},
        {"refs": ["other"], "status": "unverified"},
    ]


def test_canonical_snapshot_tree_checks_directory_group_with_no_wal(tmp_path, tree):
    voter = tmp_path / "group-43" / "node-11"
    voter.mkdir(parents=True)
    directory = (tmp_path / "snapshots").rename(voter / "snapshots")
    for row in tree:
        row[1] = str(directory / Path(row[1]).relative_to(tmp_path / "snapshots"))
    with pytest.raises(ValueError, match="voter group"):
        collector.collect(tree)


@pytest.mark.parametrize("keep_directories", [False, True])
def test_destroyed_tree_still_excludes_other_retained_links(
    tmp_path, tree, keep_directories
):
    from recovery import raft_transfer

    copies = collector.collect(tree)["copies"]
    for row in copies:
        for key in ("transfer_scope", "group", "index", "term", "digest"):
            del row[key]
        row["disposition"] = "destroyed"
        Path(row["path"]).unlink()
    retained = tmp_path / "snapshots" / "retained"
    if not keep_directories:
        retained.rmdir()
        retained.parent.rmdir()
    trees = raft_transfer.trees(copies, tmp_path)
    observations = raft_transfer.observe(trees)
    coverage = raft_transfer.coverage(trees, observations, set())
    assert coverage == [{"refs": ["active", "held"], "status": "verified"}]
    mounted = fleet.SnapshotPaths()
    list(
        raft_transfer.match(copies, tmp_path, {raft_transfer.FIELD: coverage}, mounted)
    )
    # A scope whose last file was reclaimed may have no live payload path.
    unrelated = tmp_path / "other"
    unrelated.mkdir()
    scan = fleet.MountedGenerations()
    fleet.verify_mounted_files(
        {unrelated: "cold"}, {"cold"}, {}, inventory=mounted, generations=scan
    )
    scan.check()
    # A valid destruction proof for two named files cannot clear an unlisted third.
    retained.mkdir(parents=True, exist_ok=True)
    (retained / ("ba" * 32 + ".snap")).touch()
    with pytest.raises(ValueError, match="mounted snapshot changed"):
        scan.check()
    for current in (observations, raft_transfer.observe(trees)):
        assert (
            raft_transfer.coverage(trees, current, set())[0]["status"] == "unverified"
        )


def test_standalone_cut_cannot_claim_a_sibling_inventory(
    tmp_path, checkpoint, monkeypatch, capsys
):
    code, manifest, report = audit(tmp_path, checkpoint, monkeypatch, capsys)
    assert code == 0
    report["raft_transfer_coverage"] = [{"refs": [checkpoint[0]], "status": "verified"}]
    _, _, reconcile = _plan(tmp_path, manifest, report, "other")
    assert reconcile()["status"] == fleet.UNVERIFIED


@pytest.mark.parametrize("held_only", [False, True])
@pytest.mark.parametrize("extra", ["new_cut", "retained", "staging"])
def test_fleet_mount_discovers_canonical_transfer_siblings(
    tmp_path, tree, monkeypatch, capsys, held_only, extra
):
    if held_only:
        Path(tree.pop(0)[1]).unlink()
    code, manifest, report = audit(
        tmp_path, tree[0], monkeypatch, capsys, document=collector.collect(tree)
    )
    assert code == 0
    scan = fleet.FleetEvidence({"other"})
    fleet.match_local_inventory(
        manifest.read_bytes(),
        report,
        inventory_dir=tmp_path,
        snapshot_paths=scan.snapshot_paths,
    )
    entry = {
        "audit": fleet.LOCAL,
        "scope": {"repository_roots": [], "directory_envelope_roots": []},
    }
    reports = {"cold": (entry, report, scan)}

    def replay():
        generations = fleet.MountedGenerations()
        result = {}
        fleet.check_local_mounts(reports, {"cold"}, result, generations, True)
        generations.check()
        return result["mounted_files"]["verified_payloads"]

    assert replay() == len(tree)
    root = tmp_path / "snapshots"
    unexpected = {
        "new_cut": root / "state-29-4.snap",
        "retained": root / "retained" / ("ef" * 32 + ".snap"),
        "staging": root / "state-29-4.snap.tmp-271",
    }[extra]
    # A new inode cannot be detected by counting the listed files' hard links.
    unexpected.write_bytes(Path(tree[0][1]).read_bytes())
    with pytest.raises(ValueError, match="unlisted mounted Raft snapshot"):
        replay()
