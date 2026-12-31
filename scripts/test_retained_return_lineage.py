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

"""Offline contracts for protected Raft returns after one QuePaxa repair."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import time
from types import SimpleNamespace

import pytest

import collect_quepaxa_data_inventory as collector
import test_retained_quepaxa_return as original
import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as audit
from recovery import retained_return, return_lineage
from recovery.generations import current_generations
from recovery.native import generation_digest
from recovery.native_return import RETURN_FILES, approved_identity, plan_digest
from recovery.quepaxa import Shard
from recovery.retained_inventory import directory_envelope_members
from test_retained_quepaxa_return import SCOPE, TRANSFER, approved_plan
from test_retained_return_predecessors import stopped
from test_verify_retained_backup_keys import history_transfer


recovery_case = original.recovery_case
PLAN = dict(approved_plan(Shard(12, 91, 2)), source_voters=[2, 3, 4])
DIGEST = plan_digest(PLAN)
SEALS = "036ba12b6948c25dc13e94e1d5477b88fdacfe7f70b73dfbda93f521c8b98457"
PINS = {
    "activation_sha256": hashlib.sha256(b"activation").hexdigest(),
    "cutover_sha256": hashlib.sha256(b"cutover").hexdigest(),
}
READY = dict(
    group=12,
    predecessor_epoch=1,
    plan_digest=[1] * 32,
    cut=dict(index=10, hash=[2] * 32),
)


def _receipt(item):
    *_, epoch, node = item["owner"].split("/")
    return dict(
        format="native_return_lineage",
        version=1,
        **PINS,
        plan_sha256=DIGEST,
        source_seals_sha256=SEALS,
        envelope_sha256=item["sha256"],
        manifest_sha256=item.get("quepaxa_history", {}).get("manifest_sha256"),
        source_incarnation=SCOPE,
        group=12,
        application=91,
        node=int(node),
        epoch=int(epoch),
        ready=deepcopy(READY),
        predecessor_voters=[2, 3, 1],
        roots=[dict(node=n, root=f"{n:02x}" * 16) for n in range(1, 7)],
        cut=PLAN["cut"],
        prefix_hash=PLAN["prefix_hash"],
        image_sha256=PLAN["snapshot_sha256"],
        receipts_sha256=PLAN["receipts_sha256"],
    )


def _mounted(tmp_path):
    # Two retained voters survive the repair. One also has an archive,
    # independently registered alongside a separately recovered original.
    args = stopped(
        tmp_path, [(1, "archive"), (2, "wal"), (3, "archive"), (2, "archive")]
    )
    return _collect(args)


def _collect(args):
    path, group, _ = args["approved_returns"][0]
    path.write_text(json.dumps([dict(plan=PLAN, authorized=DIGEST)]))
    args["approved_returns"] = [(path, group, DIGEST)]
    manifest = collector.collect(**args)
    return args, [r for r in manifest["copies"] if r["format"] == "directory_key"]


def _options(tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    first.write_bytes(b"activation")
    second.write_bytes(b"cutover")
    return [(DIGEST, first, PINS["activation_sha256"], second, PINS["cutover_sha256"])]


@pytest.mark.parametrize("which", ["original", "archive", "successor"])
def test_pinned_native_replay_inputs(tmp_path, which):
    _, copies = _mounted(tmp_path)
    owner = {
        "original": "/1/2",
        "archive": "/1/1",
        "successor": "/2/4",
    }[which]
    item = next(r for r in copies if r["owner"].endswith(owner))
    options = _options(tmp_path)
    args = SimpleNamespace(
        antfly="antfly",
        max_input_bytes=65536,
        successor_ceremonies=return_lineage.prepare(options, {DIGEST: PLAN}),
    )
    observed, calls = [], []
    path = Path(item["path"])

    def run(command, timeout):
        calls.append(command)
        assert 0 < timeout <= 1
        result = _receipt(item)
        result["ready"]["cut"]["hash"] = "\x02" * 32
        return result

    assert return_lineage.replay(
        item, args, path, "ring", observed, time.monotonic() + 1, run
    ) == _receipt(item)
    command = [
        "antfly",
        "storage",
        "verify-native-return-lineage",
        path.parent,
        "ring",
        item["sha256"],
        SCOPE.encode().hex(),
        *[str(n) for n in (_receipt(item)["node"], 12, _receipt(item)["epoch"])],
        *options[0][1:],
        DIGEST,
    ]
    if which == "archive":
        command.extend(
            ["--archive-manifest", item["quepaxa_history"]["manifest_sha256"]]
        )
    assert calls == [command]
    assert current_generations(observed)
    options[0][1].write_bytes(b"replacement")
    assert not current_generations(observed)
    with pytest.raises(ValueError, match="differs from approved pins"):
        return_lineage.prepare(options, {DIGEST: PLAN})


@pytest.mark.parametrize("changed", ["root", "wal", "record", "timeout", "selector"])
def test_native_replay_refuses_ambiguous_evidence(tmp_path, changed):
    _, copies = _mounted(tmp_path)
    item = next(r for r in copies if r["owner"].endswith("/2/4"))
    options = _options(tmp_path)
    args = SimpleNamespace(
        antfly="antfly",
        max_input_bytes=None,
        successor_ceremonies=return_lineage.prepare(options, {DIGEST: PLAN}),
    )
    path = Path(item["path"])

    def run(command, timeout):
        receipt = _receipt(item)
        if changed == "root":
            receipt["roots"][3]["root"] = "ff" * 16
        if changed == "wal":
            (path.parent / "wal/index").write_bytes(b"changed during replay")
        if changed == "record":
            options[0][3].write_bytes(b"substituted")
        if changed == "timeout":
            assert timeout <= 0
            raise ValueError("timeout")
        return receipt

    if changed == "selector":
        item["quepaxa_generation"] = {"id": "not-a-full-history-log"}
    with pytest.raises(ValueError):
        return_lineage.replay(
            item,
            args,
            path,
            "ring",
            [],
            time.monotonic() + (0 if changed == "timeout" else 3),
            run,
        )


def _bundle():
    files = {
        name: dict(size_bytes=5, sha256=hashlib.sha256(name.encode()).hexdigest())
        for name in RETURN_FILES
    }
    return dict(
        format="native_return_bundle",
        ref="approved-transfer",
        status="verified_other_key",
        **approved_identity(PLAN),
        source_seals_sha256=SEALS,
        transfer_scope=TRANSFER,
        transfer=history_transfer(group=12, index=PLAN["cut"] - 1, scope=TRANSFER),
        files=files,
        expected_sha256=generation_digest(files),
    )


@pytest.mark.parametrize("seals", [None, "", "0" * 64, "x" * 64, SEALS])
def test_epoch_two_bundle_reports_public_seal_commitment(tmp_path, monkeypatch, seals):
    root = tmp_path / "bundle"
    root.mkdir()
    ring = tmp_path / "keyring"
    ring.write_bytes(b"{}")
    for name in RETURN_FILES:
        (root / name).write_bytes(name.encode())
    files, _ = audit.pin_bundle(root)
    item = dict(
        ref="bundle",
        path=str(root),
        format="native_return_bundle",
        plan=PLAN,
        transfer_scope=TRANSFER,
        files=files,
        sha256=generation_digest(files),
        **approved_identity(PLAN),
    )
    args = SimpleNamespace(
        antfly="antfly",
        max_input_bytes=None,
        timeout=5,
        require_key_descriptors=True,
        retiring_keys=["retired"],
    )

    def run(command, timeout):
        assert command[2] == "verify-native-return-bundle" and timeout > 0
        report = dict(
            format=item["format"],
            transfer_scope=TRANSFER,
            transfer=_bundle()["transfer"],
            **approved_identity(PLAN),
        )
        if seals is not None:
            report["source_seals_sha256"] = seals
        return report

    monkeypatch.setattr(audit, "native_report", run)
    sources = {}
    result = audit.verify_native_return_bundle(
        item, args, root, str(ring), None, sources
    )
    if seals != SEALS:
        assert result["status"] == "unverified"
        assert not sources
        return
    assert result["source_seals_sha256"] == SEALS
    assert result["status"] == "verified_other_key"
    assert current_generations(sources["bundle"])


def test_identical_transfer_controls_cannot_report_two_seal_sets():
    one = _bundle()
    other = dict(one, source_seals_sha256="ee" * 32)
    item = dict(format=one["format"], plan=PLAN)
    assert audit.retention_conflict([item, item], [one, one]) is None
    assert (
        audit.retention_conflict([item, item], [one, other])
        == "conflicting_retained_evidence"
    )


@pytest.fixture(scope="module")
def registered_donors(tmp_path_factory):
    return _mounted(tmp_path_factory.mktemp("registered"))


@pytest.fixture
def repaired(registered_donors, recovery_case):
    return _recovered(registered_donors, recovery_case)


def _recovered(registered_donors, recovery_case):
    """Use real registered disk inventories and the full fleet voter join."""
    recovery, _, reports, verify = recovery_case
    args, copies = deepcopy(registered_donors)
    recovery[retained_return.FIELD]["old"] = [DIGEST]
    recovery[return_lineage.FIELD] = {DIGEST: PINS.copy()}
    entry, report, scan = reports["old"]
    report[retained_return.FIELD] = [DIGEST]
    entry["report_sha256"] = "77" * 32
    scan.retained_returns = {DIGEST: PLAN}
    scan.directory_paths.clear()
    scan.directory_owners.clear()
    report["copies"].clear()
    report["directory_envelope_coverage"] = [
        dict(
            path=str(root),
            envelope_count=sum(Path(c["path"]).is_relative_to(root) for c in copies),
        )
        for _, root, *_ in args["retained"]
    ]
    for i, copy in enumerate(copies, 1):
        ref = copy["ref"]
        scan.directory_paths[ref] = Path(copy["path"])
        scan.directory_owners[ref] = copy["owner"]
        row = dict(
            ref=ref,
            format="directory_key",
            status="verified_other_key",
            expected_sha256=copy["sha256"],
            wrapping_key_id="current",
            object_id=f"{i:032x}",
        )
        if "quepaxa_history" in copy:
            row["quepaxa_history"] = copy["quepaxa_history"]
        if copy["owner"].startswith("quepaxa-"):
            row[return_lineage.PROBE] = _receipt(copy)
        report["copies"].append(row)
    recovery["retained_directories"]["old"] = list(scan.directory_paths)
    for (row,) in reports["new"][2].raft_packages.by_wal.values():
        row["native_return"]["plan_sha256"] = DIGEST
    reports["bundle"] = (
        dict(entry, id="bundle"),
        dict(copies=[_bundle()]),
        fleet.FleetEvidence(["old-key"]),
    )
    return recovery, reports, verify


def _register(args, document):
    path, _ = args["replica_envelopes_pin"]
    data = json.dumps(document).encode()
    path.write_bytes(data)
    args["replica_envelopes_pin"] = path, hashlib.sha256(data).hexdigest()


def _overlapping(tmp_path):
    """Stop after publishing some archives but before releasing any WAL."""
    args = stopped(tmp_path, [(1, "archive")])
    catalog = SCOPE.encode().hex()
    roots = {int(node): root for node, root, *_ in args["retained"]}
    register = json.loads(args["replica_envelopes_pin"][0].read_bytes())
    old = Shard(12, 91)

    def enroll(path, owner):
        path.mkdir(parents=True, exist_ok=True)
        data = owner.encode()
        envelope = path / "directory.key"
        envelope.write_bytes(data)
        (path / "wal.protection").write_bytes(bytes(64))
        (path / "wal").mkdir()
        (path / "wal/index").write_bytes(bytes(16) + bytes([1]) + bytes(51))
        register["envelopes"][str(envelope)] = dict(
            use="retained", owner=owner, sha256=hashlib.sha256(data).hexdigest()
        )

    # Nodes 2 and 3 share their data and table stores between epochs.
    # Node 1 only owns its original epoch and the retained archive.
    for node in (1, 2, 3):
        root = roots[node]
        if node != 1:
            args["disk_shards"].append((root, old))
        enroll(root / old.wal_path(12, node, 1), old.wal_owner(node, catalog))
    archive = roots[2] / "quepaxa-history-archives" / catalog / "12-1"
    enroll(archive / "wal", old.history_owner(2, catalog))
    data = b"voter two archive"
    (archive / "archive.v1.json").write_bytes(data)
    pin = dict(
        args["histories"][0][3],
        node=2,
        manifest_sha256=hashlib.sha256(data).hexdigest(),
    )
    args["histories"].append((roots[2], 91, "history", pin))
    _register(args, register)
    return args, roots, archive


def test_two_epoch_recovery_counts_shared_stores_once(tmp_path, recovery_case):
    args, roots, _ = _overlapping(tmp_path)
    for root in roots.values():
        return_lineage.require_settled_wals(directory_envelope_members(root)[2])
    args["disk_shards"].reverse()
    inventory = _collect(args)
    copies = inventory[1]
    assert len(copies) == len({c["path"] for c in copies}) == 28
    for node, total in ((1, 7), (2, 8), (3, 7), (4, 6)):
        assert sum(Path(c["path"]).is_relative_to(roots[node]) for c in copies) == total
    _, reports, verify = _recovered(inventory, recovery_case)
    assert verify()["retained_directory_count"] == len(copies)
    original = roots[2] / Shard.wal_path(12, 2, 1) / "directory.key"
    _, report, scan = reports["old"]
    ref = next(ref for ref, path in scan.directory_paths.items() if path == original)
    del next(row for row in report["copies"] if row["ref"] == ref)[return_lineage.PROBE]
    with pytest.raises(ValueError, match="missing verified full-history donor"):
        verify()


@pytest.mark.parametrize(
    "change",
    [
        "deleted_key",
        "deleted_marker",
        "truncated_marker",
        "deleted_archive_marker",
        "deleted_archive_index",
        "partial_selector",
        "renamed",
        "partly_deleted",
        "pending",
        "reclaimed",
        "wrong_digest",
        "wrong_owner",
        "unregistered",
        "unlisted",
        "duplicate",
        "wrong_app",
        "third_epoch",
    ],
)
def test_two_epoch_intake_fails_closed(tmp_path, change):
    args, roots, archive = _overlapping(tmp_path)
    old = roots[2] / Shard.wal_path(12, 2, 1)
    if change == "deleted_key":
        (old / "directory.key").unlink()
    elif change == "deleted_marker":
        (old / "wal.protection").unlink()
    elif change == "truncated_marker":
        (old / "wal.protection").write_bytes(bytes(63))
    elif change == "deleted_archive_marker":
        (archive / "wal/wal.protection").unlink()
    elif change == "deleted_archive_index":
        (archive / "wal/wal/index").unlink()
    elif change == "partial_selector":
        (old.parent / "quepaxa-voter-wal.v1.partial").write_bytes(b"incomplete")
    elif change in ("renamed", "partly_deleted"):
        moved = old.rename(old.with_name("quepaxa-retired-wal-" + "02" * 32))
        if change == "partly_deleted":
            (moved / "directory.key").unlink()
    elif change in ("pending", "reclaimed"):
        archive.with_name(f".{change}-12-1").mkdir()
    elif change in ("wrong_digest", "wrong_owner", "unregistered"):
        register = json.loads(args["replica_envelopes_pin"][0].read_bytes())
        name = str(old / "directory.key")
        if change == "unregistered":
            del register["envelopes"][name]
        elif change == "wrong_digest":
            register["envelopes"][name]["sha256"] = "ff" * 32
        else:
            register["envelopes"][name]["owner"] = Shard(12, 91, 2).wal_owner(
                2, SCOPE.encode().hex()
            )
        _register(args, register)
    else:
        pair = (roots[2], Shard(12, 91))
        if change == "duplicate":
            args["disk_shards"].append(args["disk_shards"][0])
        else:
            args["disk_shards"].remove(pair)
            if change in ("wrong_app", "third_epoch"):
                bad = Shard(12, 90) if change == "wrong_app" else Shard(12, 91, 3)
                args["disk_shards"].append((roots[2], bad))
    with pytest.raises(ValueError):
        _collect(args)


def test_repaired_return_requires_all_seven_history_copies(repaired):
    recovery, reports, verify = repaired
    retained_return.validate_pins(recovery, [reports["old"][0]])
    assert verify() == dict(
        status="verified", voter_count=2, retained_directory_count=42, store_count=12
    )


def test_offline_roster_cannot_omit_an_entire_predecessor(repaired):
    recovery, reports, verify = repaired
    _, report, scan = reports["old"]
    retained = recovery["retained_directories"]["old"]
    for row in list(report["copies"]):
        ref = row["ref"]
        if "/node-1/" in ref:
            report["copies"].remove(row)
            retained.remove(ref)
            del scan.directory_paths[ref]
            del scan.directory_owners[ref]
    report["directory_envelope_coverage"] = [
        disk
        for disk in report["directory_envelope_coverage"]
        if not disk["path"].endswith("/disk-1")
    ]
    with pytest.raises(ValueError, match="incomplete original"):
        verify()


def test_record_pins_are_separate_from_return_approval(tmp_path):
    options = _options(tmp_path)
    with pytest.raises(ValueError, match="approved"):
        return_lineage.prepare(options, {})
    with pytest.raises(ValueError, match="duplicate"):
        return_lineage.prepare(options * 2, {DIGEST: PLAN})
    path = options[0][1]
    alternate = tmp_path / "alternate"
    path.rename(alternate)
    path.symlink_to(alternate)
    with pytest.raises(ValueError, match="physical"):
        return_lineage.prepare(options, {DIGEST: PLAN})


@pytest.mark.parametrize(
    "change",
    [
        "absent",
        "extra",
        "wrong_pin",
        "wrong_owner",
        "wrong_digest",
        "bool",
        "bad_root",
        "ready",
        "changed_members",
        "missing_probe",
        "archive",
        "wrong_epoch",
        "missing_bundle",
        "bad_bundle",
        "bad_report",
        "bad_target",
        "bad_source_root",
        "changed_bundle_scope",
        "incomplete_bundle",
        "missing_seal_set",
        "substituted_seal",
        "conflicting_replays",
        "malformed_seal",
    ],
)
def test_repaired_return_has_no_genesis_fallback(repaired, change):
    recovery, reports, verify = repaired
    rows = reports["old"][1]["copies"]
    proofs = [row[return_lineage.PROBE] for row in rows if return_lineage.PROBE in row]
    proof = proofs[0]
    bundle = reports["bundle"][1]["copies"][0]
    pins = recovery[return_lineage.FIELD]
    if change == "absent":
        del recovery[return_lineage.FIELD]
    elif change == "extra":
        pins["fb" * 32] = PINS
    elif change == "wrong_pin":
        pins[DIGEST]["activation_sha256"] = "da" * 32
    elif change == "wrong_owner":
        proof["node"] = 1
    elif change == "wrong_digest":
        proof["envelope_sha256"] = "dc" * 32
    elif change == "bool":
        proof["version"] = True
    elif change == "bad_root":
        proof["roots"][2]["root"] = proof["roots"][1]["root"]
    elif change == "ready":
        proof["ready"]["cut"]["index"] += 1
    elif change == "changed_members":
        proof["predecessor_voters"] = [3, 2, 1]
    elif change == "missing_probe":
        del next(row for row in reversed(rows) if return_lineage.PROBE in row)[
            return_lineage.PROBE
        ]
    elif change == "archive":
        next(row for row in rows if "quepaxa_history" in row)["quepaxa_history"][
            "compacted"
        ] = True
    elif change == "wrong_epoch":
        proof["epoch"] = 1
    elif change == "missing_bundle":
        del reports["bundle"]
    elif change == "bad_bundle":
        bundle["receipts_sha256"] = "8a" * 32
    elif change == "bad_report":
        del reports["bundle"][0]["report_sha256"]
    elif change in ("bad_target", "bad_source_root"):
        for record in proofs:
            record["roots"][4 if change == "bad_target" else 1]["root"] = "dd" * 16
    elif change == "changed_bundle_scope":
        bundle["transfer_scope"] = "dc" * 16
    elif change == "missing_seal_set":
        del bundle["source_seals_sha256"]
    elif change == "substituted_seal":
        bundle["source_seals_sha256"] = "fa" * 32
    elif change == "conflicting_replays":
        proof["source_seals_sha256"] = "dd" * 32
    elif change == "malformed_seal":
        for record in [*proofs, bundle]:
            record["source_seals_sha256"] = "00" * 32
    else:
        del bundle["files"]["return.json"]
    with pytest.raises(ValueError):
        verify()
