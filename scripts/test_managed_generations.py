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

"""Managed replacement inventory for stopped owners and mounted restores."""

import contextlib
import fcntl
import hashlib
import io
import json
import struct
import sys
import tempfile
import zlib
from pathlib import Path
from types import SimpleNamespace

if __name__ != "__main__":
    import pytest

import verify_key_retirement_evidence as fleet
import verify_retained_backup_keys as collector
from recovery import managed_generations as managed
from recovery.envelope_rotation import (
    standalone_control_inventory,
    voter_control_family,
)
from recovery.key_dependency import (
    MANAGED_PRIMARY_FORMAT,
    ORDINARY_STATE_FORMAT,
    PHYSICAL_FORMAT,
    RAFT_DIRECTORY_ROLES,
)
from recovery.replica_envelopes import EnvelopeRegister
from recovery.retained_inventory import directory_envelope_members
from recovery.snapshots import SnapshotPaths, verify_mounted_files


def _register_handoff(root, reports, path):
    """Pin the independently enrolled owners and the six physical envelopes before collection."""
    enrolled = {}
    for key in root.rglob("directory.key"):
        family, _, *name = key.relative_to(root).parts
        ref = {"managed-incoming": "incoming", "managed-successors": "pending"}[family]
        (member,) = (
            row["key_dependency"]["member"]
            for row in reports[ref]["wrappers"]
            if row["role"] in RAFT_DIRECTORY_ROLES and row["path"] == "/".join(name)
        )
        enrolled[str(key)] = dict(
            owner=member,
            sha256=hashlib.sha256(key.read_bytes()).hexdigest(),
            use="retained",
        )
    assert len(enrolled) == 6
    raw = json.dumps(dict(version=1, envelopes=enrolled)).encode()
    path.write_bytes(raw)
    return path, hashlib.sha256(raw).hexdigest()


def _handoff_inventory(root, reports):
    """Turn the linked owners' independently pinned reports into CLI inputs."""
    before = reports["incoming"]["descriptor"]
    after = reports["pending"]["descriptor"]
    for key in (
        "group",
        "wal_owner",
        "apply_scope",
        "primary_binding",
        "file_id",
        "kind",
        "scope",
    ):
        assert before[key] == after[key], key
    assert before["cohort"] != after["cohort"]
    assert before["base_cut"]["index"] < after["base_cut"]["index"]
    (pending,) = (p for p in (root / "managed-successors").iterdir() if p.is_dir())
    paths = {
        "incoming": root / f"managed-incoming/group-{before['group']}",
        "pending": pending,
    }
    for ref, report in reports.items():
        path = paths[ref]
        descriptor = report["descriptor"]
        assert report["format"] == PHYSICAL_FORMAT
        assert len(descriptor["snapshots"]) == 1
        assert descriptor["snapshots"][0]["cut"] == descriptor["base_cut"]
        yield dict(
            ref=ref,
            path=str(path),
            format=PHYSICAL_FORMAT,
            sha256=report["sha256"],
            descriptor=descriptor,
        )
        for row in report["wrappers"]:
            if row["role"] not in RAFT_DIRECTORY_ROLES:
                continue
            key = path / row["path"]
            envelope = dict(
                ref=f"{ref}/{row['role']}",
                path=str(key),
                format="directory_key",
                sha256=row["envelope_sha256"],
                owner=row["key_dependency"]["member"],
            )
            yield envelope
            yield from standalone_control_inventory(envelope)


def _qualify_stopped_handoff(cli, root, directory, field, transfer, incoming, pending):
    """Run before selector publication while both stopped generations exist."""
    root = Path(root)
    reports = {"incoming": json.loads(incoming), "pending": json.loads(pending)}
    with tempfile.TemporaryDirectory(dir=root.parent) as tmp:
        register = _register_handoff(root, reports, Path(tmp) / "envelopes.json")
        items = list(_handoff_inventory(root, reports))
        inventory = Path(tmp) / "inventory.json"
        inventory.write_text(json.dumps({"version": 1, "copies": items}))
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = collector.main(
                [
                    str(inventory),
                    "--antfly",
                    cli,
                    "--directory-envelope-root",
                    str(root),
                    "--directory-keyring",
                    directory,
                    "--field-keyring",
                    field,
                    "--snapshot-transfer-keyring",
                    transfer,
                    "--require-key-descriptors",
                    "--retiring-key",
                    "field",
                ]
            )
        result = json.loads(output.getvalue())
        rows = {row["ref"]: row for row in result["copies"]}
        coverage = result["directory_envelope_coverage"]
        if code != 1 or result["status"] != "retirement_dependency":
            failures = {
                ref: row.get("reason", row["status"]) for ref, row in rows.items()
            }
            raise AssertionError((code, result.get("reason"), coverage, failures))
        pins = SnapshotPaths()
        retained = set()
        fleet.match_local_inventory(
            inventory.read_bytes(),
            result,
            inventory_dir=inventory.parent,
            snapshot_paths=pins,
            retained_only_refs=retained,
            require_voter_controls=True,
        )
        envelopes = {
            Path(item["path"]): item["sha256"]
            for item in items
            if item["format"] == "directory_key"
        }
        assert retained == {
            item["ref"] for item in items if item["format"] == "directory_key"
        }
        EnvelopeRegister.load(register).audit(
            items, dict(id="handoff", inventory=inventory), None
        )
    assert len(coverage) == 1 and coverage[0]["status"] == "verified"
    assert coverage[0]["envelope_count"] == 6
    assert coverage[0]["replica_wal_refs"] == sorted(
        item["ref"] for item in items if item["format"] == "directory_manifest_artifact"
    )
    managed.require_coverage(root, items, coverage)
    for ref, native in reports.items():
        row = rows[ref]
        assert row["status"] == "requires_key"
        assert row["expected_sha256"] == native["sha256"]
        for key in ("format", "descriptor", "files", "wrappers"):
            assert row[key] == native[key], (ref, key)
        for key, status in (("k", "requires_key"), ("unrelated", "verified_other_key")):
            args = SimpleNamespace(require_key_descriptors=True, retiring_keys={key})
            assert collector.retirement_result(args, row, row)["status"] == status

        # All six directory receipts and their WAL controls still verify.
        # Omitting either physical owner must independently block retirement.
        remaining = [item for item in items if item["ref"] != ref]
        (partial,) = collector.reconcile_directory_envelopes(
            {root: directory_envelope_members(root)},
            remaining,
            [rows[item["ref"]] for item in remaining],
            root,
            require_voter_controls=True,
        )
        assert partial["reason"] == "unverified_managed_generation"

    mounted = verify_mounted_files(
        {root: "handoff"}, {"handoff"}, envelopes, inventory=pins
    )
    assert mounted["verified_raft_generations"] == 2
    assert mounted["verified_envelopes"] == 6


if __name__ == "__main__":
    # Called by the linked Zig test with ANTFLY_RETAINED_TEST_CLI set.
    _qualify_stopped_handoff(*sys.argv[1:])
    print("verified stopped managed handoff")
    raise SystemExit(0)


class Retained:
    def __init__(self, tmp_path):
        self.root = tmp_path.resolve()
        self.node = self.root / "group-73/node-5"
        self.items = []
        self.rows = {}
        self.envelopes = {}

    def register(self, path, fmt, digest, receipt, **identity):
        ref = str(len(self.items))
        self.items.append(
            dict(
                ref=ref,
                format=fmt,
                path=str(path.relative_to(self.root)),
                sha256=digest,
                **identity,
            )
        )
        self.rows[ref] = dict(status="verified", **receipt)
        return self.items[-1]

    def generation(self, role, index, cohort="ca" * 32, file_id="ab" * 16, *, term=2):
        manifest = f"sealed-{index}".encode()
        seal = hashlib.sha256(manifest).hexdigest()
        ordinary = role == "ordinary"
        if role == "incoming":
            root = self.root / "managed-incoming/group-73"
        elif role == "pending":
            root = self.root / f"managed-successors/group-73-{seal}-{file_id}"
        elif ordinary:
            root = self.node
        else:
            root = self.node / f"cohort-recovery/cut-{index}-{term}-5-{seal}"
        files = {
            "raft-log/state-wal/directory.key": b"wal",
            "managed-apply/data-apply-store/directory.key": b"sentinel",
            "managed-apply/data-apply-groups/group-73/directory.key": b"group",
        }
        (root / "snapshots").mkdir(parents=True)
        descriptor = dict(group=73)
        if not ordinary:
            files.update({"cohort.manifest": manifest, "primary.aflite": b"private"})
            descriptor.update(
                base_cut=dict(index=index, term=term, donor=5),
                cohort=cohort,
                file_id=file_id,
            )
        domain = b"ordinary-state" if ordinary else b"physical-generation"
        digest = hashlib.sha256(b"antfly/raft/retained-" + domain + b"/v1\0")
        for name, data in sorted(files.items()):
            member = root / name
            member.parent.mkdir(parents=True, exist_ok=True)
            member.write_bytes(data)
            hashed = hashlib.sha256(data).digest()
            if member.name == "directory.key":
                self.envelopes[member] = hashed.hex()
            digest.update(
                struct.pack(">IQ", len(name), len(data)) + name.encode() + hashed
            )
        item = self.register(
            root,
            ORDINARY_STATE_FORMAT if ordinary else PHYSICAL_FORMAT,
            digest.hexdigest(),
            dict(files=len(files)),
            descriptor=descriptor,
        )
        if role in ("previous", "current"):
            name = (
                "cohort-selection.afse"
                if role == "current"
                else f"cohort-previous-{cohort}.afse"
            )
            selector = self.node / name
            selector.write_bytes(b"selection" + manifest)
            self.register(
                selector,
                managed.SELECTOR,
                hashlib.sha256(selector.read_bytes()).hexdigest(),
                dict(
                    phase="selected",
                    index=index,
                    term=term,
                    manifest_sha256=seal,
                    rotation_sequence=None,
                ),
                group=73,
                cohort=cohort,
                file_id=file_id,
            )
        return root, item

    def verify(self, mounted, *, generations=None):
        if not mounted:
            snapshot = directory_envelope_members(self.root)
            return managed.check_directory(
                snapshot[2], self.root, self.items, self.rows
            )
        pins = SnapshotPaths()
        for item in self.items:
            pins.register(self.root, item, self.rows[item["ref"]])
        return verify_mounted_files(
            {self.root: "test"},
            {"test"},
            self.envelopes,
            inventory=pins,
            generations=generations,
        )


@pytest.mark.parametrize("mounted", [False, True])
@pytest.mark.parametrize(
    "role", ["incoming", "pending", "ordinary", "previous", "current"]
)
def test_managed_generation_demands_independent_receipt(tmp_path, mounted, role):
    retained = Retained(tmp_path)
    _, item = retained.generation(role, 5)
    if role == "previous":
        retained.generation("current", 9, cohort="de" * 32, file_id="af" * 16)
    if role == "ordinary":
        primary = retained.root / "managed-tables/group-73/primary.aflite"
        primary.parent.mkdir(parents=True)
        primary.write_bytes(b"ordinary primary")
        retained.register(
            primary,
            MANAGED_PRIMARY_FORMAT,
            hashlib.sha256(primary.read_bytes()).hexdigest(),
            {},
        )
    retained.verify(mounted)
    retained.items.remove(item)
    with pytest.raises(ValueError, match="unverified_managed"):
        retained.verify(mounted)


@pytest.mark.parametrize("mounted", [False, True])
@pytest.mark.parametrize("copy", ["retained/primary.aflite", "retained.aflite"])
def test_managed_primary_retained_copy_requires_own_receipt(tmp_path, mounted, copy):
    retained = Retained(tmp_path)
    retained.generation("ordinary", 5)
    folder = retained.root / "managed-tables/group-73"
    folder.mkdir(parents=True)
    primary = folder / "primary.aflite"
    data = b"managed primary"
    digest = hashlib.sha256(data).hexdigest()
    primary.write_bytes(data)
    retained.register(primary, MANAGED_PRIMARY_FORMAT, digest, {})
    retained.verify(mounted)

    # The serving receipt cannot cover a second path even if the bytes
    # still match. The next rotation can change either file independently.
    predecessor = folder / copy
    predecessor.parent.mkdir(exist_ok=True)
    predecessor.write_bytes(data)
    with pytest.raises(ValueError, match="unverified_managed_primary"):
        retained.verify(mounted)
    item = retained.register(predecessor, MANAGED_PRIMARY_FORMAT, digest, {})
    receipt = retained.rows[item["ref"]]
    for status in ("destruction_confirmed", "unverified", "pending", None):
        receipt["status"] = status
        with pytest.raises(ValueError, match="unverified_managed_primary"):
            retained.verify(mounted)
    receipt["status"] = "requires_key"
    retained.verify(mounted)


@pytest.mark.parametrize("mounted", [False, True])
@pytest.mark.parametrize(
    "fault,reason",
    [
        ("missing", "unverified_managed_selector"),
        ("fenced", "managed_selector_fenced"),
        ("changed", "missing_managed_selector_target"),
        ("incomplete", "managed_generation_staging_incomplete"),
        ("busy", "managed_generation_in_use"),
        ("binding", "managed_generation_identity_mismatch"),
    ],
)
def test_managed_generation_retained_selector_and_private_cutover(
    tmp_path, mounted, fault, reason
):
    retained = Retained(tmp_path)
    _, previous = retained.generation("previous", 4)
    old = retained.items[-1]
    retained.generation("current", 7, cohort="ef" * 32, file_id="ba" * 16)
    path, pending = retained.generation("pending", 8)
    retained.verify(mounted)
    with path.with_name(path.name + ".antfly-generation.lock").open("xb") as lock:
        if fault == "missing":
            retained.items.remove(old)
        elif fault == "fenced":
            retained.rows[old["ref"]]["phase"] = "fenced"
        elif fault == "changed":
            retained.rows[old["ref"]]["manifest_sha256"] = "0" * 64
        elif fault == "incomplete":
            path.with_name(path.name + ".restore-stage-0001").mkdir()
        elif fault == "busy":
            fcntl.flock(lock, fcntl.LOCK_SH)
        else:
            pending["descriptor"]["file_id"] = "ee" * 16
        with pytest.raises(ValueError, match=reason):
            retained.verify(mounted)


@pytest.mark.parametrize("role", ["ordinary", "current", "incoming", "pending"])
@pytest.mark.parametrize("mounted", [False, True])
def test_managed_replica_root_lock_must_be_empty_and_idle(tmp_path, role, mounted):
    retained = Retained(tmp_path)
    root, _ = retained.generation(role, 7)
    path = root / "quepaxa-replica.lock"

    def observe():
        return dict(collector.physical_generations(root, ordinary=role == "ordinary"))

    observe()
    assert not path.exists()
    with path.open("xb") as lock:
        assert path in observe()
        retained.verify(mounted)
        fcntl.flock(lock, fcntl.LOCK_EX)
        for probe in (observe, lambda: retained.verify(mounted)):
            with pytest.raises(ValueError, match="managed_generation_in_use"):
                probe()
    path.write_bytes(b"not operational state")
    for probe in (observe, lambda: retained.verify(mounted)):
        with pytest.raises(ValueError, match="invalid_managed_generation_lock"):
            probe()


@pytest.mark.parametrize("role", ["ordinary", "current", "incoming", "pending"])
def test_mounted_generation_rechecks_owner_before_fleet_decision(tmp_path, role):
    retained = Retained(tmp_path)
    root, _ = retained.generation(role, 7)
    with (root / "quepaxa-replica.lock").open("xb") as lock:
        generations = fleet.MountedGenerations()
        retained.verify(True, generations=generations)
        generations.check()
        fcntl.flock(lock, fcntl.LOCK_EX)
        with pytest.raises(ValueError, match="managed_generation_in_use"):
            generations.check()


def test_mounted_replica_lock_is_excluded_only_at_the_generation_root(tmp_path):
    retained = Retained(tmp_path)
    root, _ = retained.generation("current", 5)
    (root / "raft-log" / "quepaxa-replica.lock").touch()
    with pytest.raises(ValueError, match="unexpected mounted Raft member"):
        retained.verify(True)


def test_managed_generation_scope_and_live_owner_guards(tmp_path):
    retained = Retained(tmp_path)
    node, _ = retained.generation("ordinary", 1)
    private, _ = retained.generation("incoming", 1)
    with pytest.raises(ValueError, match="managed_physical_generation_required"):
        collector.physical_generations(private, ordinary=True)
    with (node / "raft-log/state-wal/writer.lock").open("xb") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        with pytest.raises(ValueError, match="managed_generation_in_use"):
            collector.physical_generations(node, ordinary=True)
    rows = [dict(path=str(node), status="verified")]
    managed.record_coverage(retained.root, retained.items, rows)
    assert rows[-1]["reason"] == "managed_generation_scope_required"
    with pytest.raises(ValueError, match="incomplete_managed_generation_coverage"):
        managed.require_coverage(retained.root, retained.items, rows)
    rows = [dict(path=str(retained.root), status="verified")]
    managed.record_coverage(retained.root, retained.items, rows)
    managed.require_coverage(retained.root, retained.items, rows)
    rows[0]["managed_generation_refs"].pop()
    with pytest.raises(ValueError, match="incomplete_managed_generation_coverage"):
        managed.require_coverage(retained.root, retained.items, rows)


def test_stopped_handoff_binds_the_replica_root_and_all_six_logged_owners(tmp_path):
    from recovery import retained_roots

    retained = Retained(tmp_path)
    reports = {}
    for role, index, cohort in (("incoming", 1, "ab"), ("pending", 7, "dc")):
        path, item = retained.generation(role, index, cohort=cohort * 32)
        desc = item["descriptor"]
        cut = desc["base_cut"]
        desc.update(
            wal_owner="ca" * 32,
            apply_scope="af" * 16,
            primary_binding="ba" * 32,
            kind="document",
            scope="bd" * 16,
            snapshots=[dict(path=f"snapshots/state-{index}-2.snap", cut=cut)],
        )
        wrappers = []
        for layer, name in collector.physical_wrapper_locations(desc):
            if layer not in RAFT_DIRECTORY_ROLES:
                continue
            key = path / name
            (key.parent / "wal").mkdir()
            (key.parent / "wal.protection").write_bytes(bytes(64))
            (key.parent / "wal/index").write_bytes(bytes(68))
            wrappers.append(
                dict(
                    role=layer,
                    path=name,
                    envelope_sha256=retained.envelopes[key],
                    key_dependency=dict(member=layer),
                )
            )
        reports[role] = dict(item, wrappers=wrappers)

    pin = _register_handoff(retained.root, reports, tmp_path / "envelopes.json")
    items = list(_handoff_inventory(retained.root, reports))
    scope = dict(id="replacement", inventory=tmp_path / "retained.json")
    refs = {item["ref"] for item in items if item["format"] == "directory_key"}
    EnvelopeRegister.load(pin).audit(items, scope, None)
    for phase in ("incoming", "pending"):
        wal = f"{phase}/consensus_wal"
        with pytest.raises(ValueError, match="missing from inventory"):
            EnvelopeRegister.load(pin).audit(
                [i for i in items if i["ref"] != wal], scope, None
            )
        recovery = dict(retained_directories={"replacement": sorted(refs - {wal})})
        with pytest.raises(ValueError, match="cannot represent a live voter"):
            EnvelopeRegister.load(pin).audit(items, scope, recovery)
    recovery = dict(retained_directories={"replacement": sorted(refs)})
    EnvelopeRegister.load(pin).audit(items, scope, recovery)
    envelopes = {Path(i["path"]) for i in items if i["format"] == "directory_key"}
    assert len(envelopes) == 6 and envelopes == retained.envelopes.keys()
    assert {Path(i["path"]) for i in items if "kind" in i} == {
        path.parent / name
        for path in envelopes
        for name in ("wal.protection", "wal/index")
    }
    coverage = [dict(path=str(retained.root), status="verified")]
    managed.record_coverage(retained.root, items, coverage)
    managed.require_coverage(retained.root, items, coverage)
    assert len(coverage[0]["managed_generation_refs"]) == 8
    # Physical generations belong to the approved stopped-replica walk.
    # They must never need a second, possibly inconsistent, path approval.
    entry = dict(
        scope=dict(directory_envelope_roots=[str(retained.root)], repository_roots=[]),
        retained_roots={},
    )
    audit = dict(directory_envelope_coverage=coverage)
    assert not list(retained_roots.match(entry, items, retained.root, audit, []))
    with pytest.raises(ValueError, match="retained roots differ"):
        list(
            retained_roots.match(
                entry, items, retained.root, dict(directory_envelope_coverage=[]), []
            )
        )
    reports["pending"]["descriptor"]["scope"] = desc["apply_scope"]
    with pytest.raises(AssertionError, match="scope"):
        list(_handoff_inventory(retained.root, reports))


@pytest.mark.parametrize("role", ["ordinary", "previous"])
def test_managed_generation_complete_root_cannot_clear_on_directory_keys_alone(
    tmp_path, role
):
    retained = Retained(tmp_path)
    retained.generation(role, 4)
    retained.generation("current", 7, cohort="ef" * 32, file_id="ba" * 16)
    _, private = retained.generation("incoming", 1)
    for path, digest in retained.envelopes.items():
        owner = (
            "antfly/data-raft/wal/v1/" + ("cd" * 16) + "/73/5"
            if "state-wal" in path.parts
            else "managed-owner"
        )
        retained.register(path, "directory_key", digest, {}, owner=owner)

    def reconcile():
        return collector.reconcile_directory_envelopes(
            {retained.root: directory_envelope_members(retained.root)},
            retained.items,
            [retained.rows[item["ref"]] for item in retained.items],
            retained.root,
        )[0]

    assert reconcile()["status"] == "verified"
    retained.items.remove(private)
    assert reconcile()["reason"] == "unverified_managed_generation"


def test_managed_generation_rotated_predecessor_and_active_target(tmp_path):
    retained = Retained(tmp_path)
    old, _ = retained.generation("previous", 4)
    selector = retained.rows[retained.items[-1]["ref"]]
    moved = retained.node / "cohort-rotation" / old.name.replace("cut-", "rotation-2-")
    moved.parent.mkdir()
    old.rename(moved)
    retained.items[0]["path"] = str(moved.relative_to(retained.root))
    retained.generation("current", 7, cohort="ef" * 32, file_id="ba" * 16)
    selector["rotation_sequence"] = 2
    capture = retained.node / "cohort-rotation-input/capture-2"
    capture.mkdir(parents=True)
    with pytest.raises(ValueError, match="unverified_managed_rotation_input"):
        retained.verify(False)
    retained.register(capture, managed.CAPTURE, "1" * 64, {}, group=73, sequence=2)
    retained.verify(False)
    selector["rotation_sequence"] = 1
    with pytest.raises(ValueError, match="missing_managed_selector_target"):
        retained.verify(False)


def _check_selector_recovery(retained, mode):
    if mode == "inventory":
        # Fleet replay has only the pinned inventory and CLI receipts. It
        # must reach the same decision without opening the stopped volume.
        return collector.raft_snapshot_members(
            retained.root, retained.items, retained.root, receipts=retained.rows
        )
    return retained.verify(mode == "mounted")


@pytest.mark.parametrize("mode", ["stopped", "mounted", "inventory"])
def test_interrupted_managed_selector_publication_blocks_retirement(tmp_path, mode):
    retained = Retained(tmp_path)
    retained.generation("previous", 4)
    previous = retained.items[-1]
    retained.generation("current", 7, cohort="ef" * 32, file_id="ba" * 16)
    current = retained.items[-1]
    path = retained.root / current["path"]
    successor = path.read_bytes(), current.copy(), retained.rows[current["ref"]]

    # retainSelector has durably saved the prior marker and both encrypted
    # generations exist. A crash precedes publication of the new selector.
    path.write_bytes((retained.root / previous["path"]).read_bytes())
    for key in ("sha256", "cohort", "file_id"):
        current[key] = previous[key]
    retained.rows[current["ref"]] = retained.rows[previous["ref"]].copy()
    with pytest.raises(ValueError, match="managed_selector_publication_incomplete"):
        _check_selector_recovery(retained, mode)

    # A retry must publish a distinct, later owner without discarding the
    # retained predecessor or prematurely crediting a staged generation.
    path.write_bytes(successor[0])
    current.update(successor[1])
    retained.rows[current["ref"]] = successor[2]
    _check_selector_recovery(retained, mode)


@pytest.mark.parametrize("mode", ["stopped", "mounted", "inventory"])
@pytest.mark.parametrize(
    "fault", ["older_cut", "older_term", "same_file", "same_cohort"]
)
def test_managed_selector_requires_successor_of_every_retained_cut(
    tmp_path, mode, fault
):
    retained = Retained(tmp_path)
    retained.generation("previous", 6)
    retained.generation("previous", 3, cohort="14" * 32, file_id="53" * 16)
    retained.generation(
        "current",
        5 if fault == "older_cut" else 7,
        cohort=("ca" if fault == "same_cohort" else "ef") * 32,
        file_id=("ab" if fault == "same_file" else "ba") * 16,
        term=1 if fault == "older_term" else 2,
    )
    with pytest.raises(ValueError, match="managed_selector_publication_incomplete"):
        _check_selector_recovery(retained, mode)


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("fenced", "managed_selector_fenced"),
        ("missing_sequence", "managed_selector_identity_mismatch"),
        ("rotated", "missing_managed_selector_target"),
        ("destroyed", "missing_managed_selector_target"),
        ("unverified", "unverified_managed_generation"),
    ],
)
def test_retirement_replays_the_selected_generation_offline(tmp_path, fault, reason):
    retained = Retained(tmp_path)
    _, item = retained.generation("current", 7)
    selector = retained.rows[retained.items[-1]["ref"]]
    # A different location's audit must be replayable without its mount.
    retained.node.rename(tmp_path / "offline")
    _check_selector_recovery(retained, "inventory")
    if fault == "fenced":
        selector["phase"] = "fenced"
    elif fault == "missing_sequence":
        del selector["rotation_sequence"]
    elif fault == "rotated":
        selector["rotation_sequence"] = 1
    elif fault == "destroyed":
        item["disposition"] = "destroyed"
        retained.rows[item["ref"]]["status"] = "destruction_confirmed"
    else:
        retained.rows[item["ref"]]["status"] = "unverified"
    with pytest.raises(ValueError, match=reason):
        _check_selector_recovery(retained, "inventory")


@pytest.mark.parametrize(
    "owner",
    [
        "managed-incoming/group-73",
        f"managed-successors/group-73-{'ab' * 32}-{'ef' * 16}",
        f"group-73/node-5/cohort-rotation/rotation-1-7-2-5-{'ab' * 32}",
        f"group-73/node-5/cohort-recovery/cut-7-2-5-{'ab' * 32}",
    ],
)
def test_opaque_managed_wal_requires_logged_controls_and_primary_policy(
    tmp_path, owner
):
    from recovery.key_dependency import EnvelopeDependency

    store = tmp_path / owner / "raft-log/state-wal"
    store.mkdir(parents=True)
    item = dict(
        ref="retained-wal",
        format="directory_key",
        path=str(store / "directory.key"),
        owner="ab" * 32,
        sha256="cd" * 32,
    )
    assert voter_control_family(tmp_path, item) == "replica"
    with pytest.raises(ValueError, match="missing active WAL enrollment"):
        list(standalone_control_inventory(item))
    policy = dict(index_format="primary", required_wal_cipher="aes256-gcm")
    EnvelopeDependency.check_replica_policy(policy, store, owner=item["owner"])
    with pytest.raises(ValueError, match="primary enrollment"):
        EnvelopeDependency.check_replica_policy(
            dict(policy, index_format="graph"), store, owner=item["owner"]
        )


def _managed_ordinary(tmp_path):
    """Fixed voter vector from common/primary_key_policy.zig, including byte order."""
    root = tmp_path.resolve()
    voter = root / "group-17/node-12"
    (voter / "snapshots").mkdir(parents=True)
    pin = dict(
        metadata_incarnation="00112233445566778899aabbccddeeff",
        metadata_group_id=1,
        primary_policy="00112233445566778899aabbccddeeff",
        root_id=(42).to_bytes(16, "little").hex(),
        table_id=23,
        shard_id=5,
        range_id=13,
    )
    prefix = b"AFROOTI1" + struct.pack("<I", 1) + bytes.fromhex(pin["root_id"])
    (root / "root_identity.checkpoint").write_bytes(
        prefix + struct.pack("<I", zlib.crc32(prefix))
    )
    desc = dict(
        group=17,
        wal_owner="75742a773a9b8054bd4ac9a8afc05bb5cc954b19e940f788b8d40172b873f24b",
        apply_scope="84b7009c2dad6201063a12b68613c7d7",
        scope=None,
        cohort=None,
        snapshots=[],
    )
    items = [
        dict(
            ref="state",
            format=ORDINARY_STATE_FORMAT,
            path=str(voter),
            sha256="ea" * 32,
            descriptor=desc,
            managed_raft_binding=pin,
        )
    ]
    rows = dict(
        state=dict(
            format=ORDINARY_STATE_FORMAT,
            expected_sha256=items[0]["sha256"],
            files=3,
            descriptor=desc,
            wrappers=[],
            status="requires_key",
        )
    )
    owners = {
        "consensus_wal": desc["wal_owner"],
        "apply_sentinel": f"antfly/data-raft/apply/v1/{desc['apply_scope']}/root",
        "apply_group": f"antfly/data-raft/apply/v1/{desc['apply_scope']}/group-17",
    }
    for role, name in collector.physical_wrapper_locations(desc, ordinary=True):
        key = voter / name
        key.parent.mkdir(parents=True)
        key.write_bytes(role.encode())
        digest = hashlib.sha256(key.read_bytes()).hexdigest()
        items.append(
            dict(
                ref=role,
                format="directory_key",
                path=str(key),
                owner=owners[role],
                sha256=digest,
            )
        )
        rows[role] = dict(status="requires_key")
        rows["state"]["wrappers"].append(
            dict(
                role=role,
                path=name,
                envelope_sha256=digest,
                store_id=digest[:32],
                wrapping_key_id="old",
                cipher="aes256-gcm",
                key_dependency=dict(
                    version=1,
                    role="directory",
                    scope="antfly/directory-primary-key/v1",
                    member=owners[role],
                    revision=1,
                    key_reference="old",
                    key_version=None,
                    cipher="aes256-gcm",
                    recovery="cold_reopen_and_read",
                ),
            )
        )
    return items, rows


@pytest.mark.parametrize("fault", ["destroyed", "wrong_format", "no_descriptors"])
def test_managed_ordinary_pin_requires_live_aggregate(tmp_path, fault):
    items, _ = _managed_ordinary(tmp_path)
    if fault == "destroyed":
        items[0]["disposition"] = "destroyed"
    elif fault == "wrong_format":
        items[1]["managed_raft_binding"] = items[0]["managed_raft_binding"]
    with pytest.raises(
        ValueError, match="managed_raft_binding|requires key descriptors"
    ):
        collector.inventory(
            json.dumps(dict(version=1, copies=items)),
            key_descriptors=fault != "no_descriptors",
        )


def test_managed_ordinary_requires_policy_bound_wal_and_checked_root(tmp_path):
    items, rows = _managed_ordinary(tmp_path)
    root = tmp_path.resolve()
    assert collector.inventory(json.dumps(dict(version=1, copies=items))) == items

    def reconcile():
        return collector.reconcile_directory_envelopes(
            {root: directory_envelope_members(root)},
            items,
            [rows[item["ref"]] for item in items],
            root,
        )[0]

    assert reconcile()["status"] == "verified"
    voter = Path(items[0]["path"])
    (voter / "snapshots/state-1-1.snap").write_bytes(b"unlisted")
    assert reconcile()["reason"] == "incomplete_raft_snapshots"
    (voter / "snapshots/state-1-1.snap").unlink()
    (root / "root_identity.checkpoint").write_bytes(bytes(32))
    assert reconcile()["status"] == "unverified"


@pytest.mark.parametrize(
    "fault",
    [
        "unbound",
        "missing",
        "failed",
        "owner",
        "envelope",
        "missing_apply",
        "apply_pin",
        "descriptor",
        "node",
        "root",
        "cluster",
        "policy",
        "namespace",
        "duplicate",
    ],
)
def test_managed_ordinary_cannot_exempt_opaque_or_misplaced_wal(tmp_path, fault):
    items, rows = _managed_ordinary(tmp_path)
    state = items[0]
    pin = state["managed_raft_binding"]
    wal = next(item for item in items if item["ref"] == "consensus_wal")
    if fault == "unbound":
        del state["managed_raft_binding"]
    elif fault == "missing":
        del rows["state"]
    elif fault == "failed":
        rows["state"]["status"] = "unverified"
    elif fault == "owner":
        wal["owner"] = "ab" * 32
    elif fault == "envelope":
        wal["sha256"] = "ab" * 32
    elif fault == "missing_apply":
        items.remove(next(item for item in items if item["ref"] == "apply_group"))
    elif fault == "apply_pin":
        key = next(item for item in items if item["ref"] == "apply_sentinel")
        key["sha256"] = "ab" * 32
    elif fault == "descriptor":
        del rows["state"]["wrappers"][0]["key_dependency"]
    elif fault == "node":
        for item in items:
            item["path"] = item["path"].replace("node-12", "node-13")
    elif fault == "namespace":
        pin["range_id"] += 1
    elif fault == "duplicate":
        items.append(dict(wal, ref="duplicate"))
    else:
        key = dict(
            root="root_id", cluster="metadata_incarnation", policy="primary_policy"
        )[fault]
        pin[key] = "cd" * 16
    with pytest.raises(ValueError):
        collector.raft_snapshot_members(
            tmp_path.resolve(), items, tmp_path, receipts=rows
        )


def test_managed_ordinary_transfer_scope_is_not_the_apply_scope(tmp_path):
    items, _ = _managed_ordinary(tmp_path)
    state = items[0]
    desc = state["descriptor"]
    desc.update(
        scope="a3a3a1c1410da2c97199d1ac1e1f4fb5",
        cohort="ec" * 32,
        snapshots=[
            dict(path="snapshots/state-3-1.snap", cut=dict(term=1, index=3, donor=12))
        ],
    )
    managed.check_voter_binding(state, Path(state["path"]))
    desc["scope"] = desc["apply_scope"]
    with pytest.raises(ValueError, match="transfer_scope"):
        managed.check_voter_binding(state, Path(state["path"]))


@pytest.mark.parametrize("mounted", [False, True])
@pytest.mark.parametrize(
    "member",
    [
        ".antfly-lite-restore-" + "12" * 16 + "/restore.aflite",
        ".aflite-compact-" + "13" * 16,
        ".lite-" + "14" * 16 + ".portable-restore-" + "15" * 16 + ".aflite",
        ".lite-" + "14" * 16 + ".portable-restore-" + "15" * 16 + ".aflite.resize",
    ],
)
def test_lite_staging_blocks_replica_retirement(tmp_path, mounted, member):
    retained = Retained(tmp_path)
    retained.generation("ordinary", 5)
    parent = retained.root / "managed-tables/group-73"
    parent.mkdir(parents=True, exist_ok=True)
    # Ordinary logs and documentation aren't staged database generations.
    (parent / ".aflite-compact-report").write_bytes(b"summary")
    retained.verify(mounted)
    staged = parent / member
    staged.parent.mkdir(exist_ok=True)
    staged.write_bytes(b"orphaned ciphertext")
    with pytest.raises(ValueError, match="managed_generation_staging_incomplete"):
        retained.verify(mounted)


@pytest.mark.parametrize("mounted", [False, True])
@pytest.mark.parametrize("filename", [None, "table.aflite", "table.aflite.lock"])
def test_private_table_stage_blocks_replica_retirement(tmp_path, mounted, filename):
    retained = Retained(tmp_path)
    retained.generation("ordinary", 5)
    parent = retained.root / "managed-tables/group-73"
    parent.mkdir(parents=True, exist_ok=True)
    retained.verify(mounted)
    stage = parent / (".antfly-protected-" + "ab" * 16)
    stage.mkdir()
    if filename:
        (stage / filename).write_bytes(b"private staging")
    with pytest.raises(ValueError, match="managed_generation_staging_incomplete"):
        retained.verify(mounted)


@pytest.mark.parametrize("mounted", [False, True])
@pytest.mark.parametrize(
    "member",
    [
        "source-" + "ab" * 32 + "/manifest",
        "converted-73-" + "cd" * 32 + "/receipt",
        "source-" + "ef" * 32 + ".partial/projection",
        "incoming.part",
    ],
)
def test_managed_checkpoint_staging_blocks_key_retirement(tmp_path, mounted, member):
    retained = Retained(tmp_path)
    retained.generation("incoming", 5)
    stage = retained.root / "managed-checkpoint-staging"
    stage.mkdir()
    retained.verify(mounted)
    path = stage / member
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(b"pending transfer")
    with pytest.raises(ValueError, match="managed_checkpoint_staging_incomplete"):
        retained.verify(mounted)
    path.unlink()
    if path.parent != stage:
        path.parent.rmdir()
    retained.verify(mounted)
