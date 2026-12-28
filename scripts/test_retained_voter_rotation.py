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

"""Detached proof of mixed live and retained rotation coverage."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sys

import pytest
import rewrap_stopped_voter as rotate
from recovery import voter_rotation
from recovery.envelope_rotation import keyring_ids
from recovery.replica_directories import table_owners
import test_rewrap_stopped_voter

voter = test_rewrap_stopped_voter.voter


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "historical_key",
        "mixed",
        "mixed_unlisted",
        "mixed_conflict",
        "mixed_receipt",
        "conflicting_ids",
        "unknown_group",
        "wrong_backend",
        "staging",
        "alias",
        "missing_journal",
        "missing_primary",
        "orphan_image",
        "other_import",
        "missing_controls",
        "changed_control",
        "empty_frozen_control",
        "empty_retained_ring",
        "removed_control",
        "extra_journal",
        "live",
        "owner",
        "receipt",
        "envelope",
        "ring",
        "missing_ring",
        "unplanned",
        "missing_root",
        "missing_envelope",
    ],
)
def test_fleet_distinguishes_frozen_cuts_from_live_stores(voter, fault):
    plan = json.loads(voter.plan.read_bytes())
    final = rotate.run([*voter.command, "--max-envelopes", "5"])
    copies = rotate.run(
        [*voter.command, "--antfly", sys.executable, "--inventory-profile", "live"]
    )["copies"]
    live = {c["ref"] for c in copies if c["format"] == "directory_key"}
    roots = [str(p) for p in voter.paths if p.name != "change_journal"]
    plan["retained_keyring"] = plan["current"].copy()
    if fault in ("historical_key", "conflicting_ids"):
        plan["retained_keyring"]["id"] = "historical"
        if fault == "historical_key":
            plan["retained_keyring"]["sha256"] = "a" * 64
    if fault and fault.startswith("mixed"):
        plan["retained_keyring"]["ids"] = ["historical", "old"]
        if fault != "mixed_conflict":
            plan["retained_keyring"]["sha256"] = "a" * 64
    retained = plan["retained_stores"] = {}
    pins = plan["retained_wal_controls"] = {}
    group = "group-51"
    frozen = group + "/table-db.frozen-import-" + "a" * 64
    image_parent = (
        group + "/table-db.frozen-import-" + "d" * 64
        if fault == "other_import"
        else frozen
    )
    image = image_parent + ".generation-images/" + "b" * 64
    archive = group + "/table-db/frozen-archive-" + "c" * 64
    archive = {
        "unknown_group": archive.replace(group, "group-50"),
        "staging": archive.replace("table-db", "table-db.restore-stage-2-ab"),
        "alias": group + "/../" + archive,
        "live": group + "/table-db",
        "extra_journal": archive + "/change_journal",
    }.get(fault, archive)
    backend = plan["backend"]
    if fault == "wrong_backend":
        backend = "quepaxa" if backend == "raft" else "raft"
    owners = table_owners(backend, plan["root_id"], 51, frozen=True)
    for name in (frozen, frozen + "/change_journal", image, archive):
        if fault == "orphan_image" and name in (frozen, frozen + "/change_journal"):
            continue
        journal = name.endswith("/change_journal")
        if (fault == "missing_journal" and journal) or (
            fault == "missing_primary" and name == frozen
        ):
            continue
        owner = owners[journal]
        # Immutable images and archives legitimately retain the source store ID.
        source = "group-51/table-db" + ("/change_journal" if journal else "")
        row = deepcopy(plan["stores"][source])
        row["key_dependency"]["member"] = owner
        key = plan["retained_keyring"]["id"]
        if "ids" in plan["retained_keyring"] and name in (image, archive):
            key = (
                "unlisted"
                if fault == "mixed_unlisted" and name == archive
                else "historical"
            )
        row["key_dependency"]["key_reference"] = row["wrapping_key_id"] = key
        row["sha256"] = hashlib.sha256(name.encode()).hexdigest()
        retained[name] = row
        copies.append(
            dict(
                ref=name,
                format="directory_key",
                path=str(voter.root / name / "directory.key"),
                owner=owner,
                sha256=row["sha256"],
                recovery_profile="history",
            )
        )
        if name in (frozen, frozen + "/change_journal"):
            pins[name] = {}
            for suffix, kind in (
                ("wal.protection", "wal_protection"),
                ("wal/index", "wal_current"),
            ):
                source_path = voter.root / source / suffix
                member = next(
                    item for item in copies if item["path"] == str(source_path)
                )
                pins[name][kind] = member["sha256"]
                if (
                    fault == "removed_control"
                    and name == frozen
                    and kind == "wal_current"
                ):
                    continue
                copies.append(
                    dict(
                        member,
                        ref=name + "/" + suffix,
                        path=str(voter.root / name / suffix),
                        owner=owner,
                        envelope=str(voter.root / name / "directory.key"),
                        envelope_sha256=row["sha256"],
                        recovery_profile="history",
                    )
                )
    if fault == "missing_controls":
        del plan["retained_wal_controls"]
    elif fault == "changed_control":
        pins[frozen]["wal_current"] = "f" * 64
    elif fault == "empty_frozen_control":
        control = next(c for c in copies if c["ref"] == frozen + "/wal/index")
        control["sha256"] = hashlib.sha256(b"").hexdigest()
        pins[frozen]["wal_current"] = control["sha256"]
    elif fault == "empty_retained_ring":
        plan["retained_keyring"]["sha256"] = "0" * 64
    if fault != "orphan_image":
        roots.append(str(voter.root / frozen))
    if fault != "missing_root":
        roots.append(str(voter.root / image))
    if fault == "missing_envelope":
        copies.pop()
    rows = []
    for item in copies:
        envelope = Path(item.get("envelope", item["path"]))
        store = (final["stores"] | retained)[
            str(envelope.parent.relative_to(voter.root))
        ]
        rows.append(
            dict(
                ref=item["ref"],
                object_id=store["store_id"],
                wrapping_key_id=store["wrapping_key_id"],
                key_dependency=store["key_dependency"],
            )
        )
    if fault == "receipt":
        rows[-1]["wrapping_key_id"] = "new"
    elif fault == "mixed_receipt":
        # A different approved ID cannot stand in for this particular cut.
        rows[-1]["wrapping_key_id"] = "old"
    elif fault == "owner":
        copies[-1]["owner"] = owners[1]
    elif fault == "envelope":
        copies[-1]["sha256"] = "d" * 64
    elif fault == "ring":
        plan["retained_keyring"] = plan["successor"]
    elif fault == "missing_ring":
        del plan["retained_keyring"]
    elif fault == "unplanned":
        del retained[archive]
    voter.plan.write_text(json.dumps(plan))
    final["plan_sha256"] = hashlib.sha256(voter.plan.read_bytes()).hexdigest()
    completed = voter.plan.with_name("completed.json")
    completed.write_text(json.dumps(final))
    pin = dict(
        root=str(voter.root),
        plan=voter.plan,
        plan_sha256=final["plan_sha256"],
        completion=completed,
        completion_sha256=hashlib.sha256(completed.read_bytes()).hexdigest(),
    )
    entry = dict(scope=dict(directory_envelope_roots=roots), voter_rotations=[pin])

    bindings = voter_rotation.RotationBindings()

    def replay():
        return voter_rotation.reconcile(
            entry, copies, dict(copies=rows), Path.read_bytes, bindings=bindings
        )

    if fault not in (None, "historical_key", "mixed"):
        with pytest.raises((ValueError, KeyError)):
            replay()
        assert bindings == voter_rotation.RotationBindings()
    else:
        (summary,), rotated = replay()
        assert bindings.roots == {plan["root_id"]}
        assert bindings.stores == {row["store_id"] for row in final["stores"].values()}
        assert bindings.keyrings == {
            ring["sha256"]: ring
            for ring in (plan["current"], plan["successor"], plan["retained_keyring"])
        }
        assert summary["retained_stores"] == 4
        voter_receipt = rotated[plan["root_id"]]
        assert voter_receipt.refs == live
        required = {row["wrapping_key_id"] for row in retained.values()}
        assert voter_receipt.history_keys == required
        member = dict(
            cluster="cluster",
            voter="4",
            data_root_id=plan["root_id"],
            stores=dict.fromkeys(live, "new"),
        )
        mounted = {"4": ["new", *sorted(required)]}
        rolling = {"cluster": {"keyrings": mounted}}
        voter_rotation.require_live_roster(rotated, [member], rolling=rolling)
        for missing in required:
            mounted["4"] = ["new", *sorted(required - {missing})]
            with pytest.raises(ValueError, match="frozen voter dependency"):
                voter_rotation.require_live_roster(rotated, [member], rolling=rolling)


@pytest.mark.parametrize(
    "ids",
    [
        None,
        "old",
        {},
        [],
        ["old"],
        ["old", "old"],
        ["old", "earlier"],
        ["earlier", "other"],
        ["", "old"],
        [" ", "old"],
        ["a" * 1025, "old"],
        ["a\x00", "old"],
        [[], "old"],
    ],
)
def test_reject_invalid_retained_key_roster(ids):
    with pytest.raises(ValueError):
        keyring_ids(dict(id="old", sha256="a" * 64, ids=ids), {}, retained=True)


def test_retained_key_roster_bound_across_voters():
    pins = {}
    ring = dict(id="old", sha256="a" * 64, ids=["earlier", "old"])
    assert keyring_ids(ring, pins, retained=True) == {"earlier", "old"}
    assert keyring_ids(ring.copy(), pins, retained=True) == {
        "earlier",
        "old",
    }
    with pytest.raises(ValueError):
        keyring_ids(ring, pins)
    for change in (dict(id="earlier"), dict(ids=["different", "old"])):
        with pytest.raises(ValueError):
            keyring_ids(ring | change, pins, retained=True)


@pytest.mark.parametrize(
    "fault", [None, "root", "store", "roster", "active", "raft_wal"]
)
@pytest.mark.parametrize("snapshot_only", [False, True])
def test_cross_scope_rotation_claims(fault, snapshot_only):
    import verify_key_retirement_evidence as evidence

    reports, results = {}, {}
    targets = ["prior"]
    for scope in ("alpha", "beta", "gamma", "other"):
        scan = evidence.FleetEvidence(targets)
        if snapshot_only:
            scan.snapshot_rotations = [dict(wal="wal")]
        else:
            scan.rotated_voters[scope] = object()
        binding = scan.rotation_bindings
        binding.roots.add("alpha" if scope == "beta" and fault == "root" else scope)
        binding.stores.add("alpha" if scope == "beta" and fault == "store" else scope)
        binding.raft_wals.add(
            "alpha" if scope == "beta" and fault == "raft_wal" else scope
        )
        digest = ("a" if scope != "other" else "b") * 64
        ring = dict(id="old", ids=["old", "prior"], sha256=digest)
        if scope == "beta":
            if fault == "roster":
                ring["ids"] = ["old", "other"]
            if fault == "active":
                ring["id"] = "prior"
        binding.keyrings[digest] = ring
        scan.matches.append(("prior", dict(ref=scope)))
        reports[scope] = (
            dict(audit=evidence.LOCAL, inventory=scope),
            dict(copies=[], status=evidence.DEPENDENCY),
            scan,
        )
        results[scope] = dict(status=evidence.DEPENDENCY)
    verdict = evidence.fleet_status(targets, reports, results)
    expected = {"alpha", "beta"} if fault else set()
    if fault in ("active", "roster"):
        expected.add("gamma")
    assert set(verdict["unverified_scopes"]) == expected
    (key,) = verdict["keys"]
    assert key["status"] == (evidence.UNVERIFIED if fault else evidence.DEPENDENCY)
    assert {row["scope_id"] for row in key["dependencies"]} == reports.keys()


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
@pytest.mark.parametrize("group", [True, 0, -1, 2**64, "17"])
def test_invalid_group_cannot_derive_live_or_retained_stores(backend, group):
    root = "ab" * 16
    with pytest.raises(ValueError, match="invalid apply group"):
        voter_rotation.store_owners(backend, root, [group])
    with pytest.raises(ValueError, match="invalid apply group"):
        table_owners(backend, root, group, frozen=True)


@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_repeated_group_cannot_collapse_rotation_roster(backend):
    with pytest.raises(ValueError, match="duplicate active voter group"):
        voter_rotation.store_owners(backend, "ab" * 16, [17, 17])


def test_reopened_envelopes_bind_rotation_and_physical_inventory(tmp_path):
    from recovery.retained_inventory import verify_reopened_envelopes

    root = tmp_path.resolve()
    table = root / "table-db"
    journal = table / "change_journal"
    journal.mkdir(parents=True)
    (root / "table-directory-key.enrolled").touch()
    pins = {}
    for store in (table, journal):
        key = store / "directory.key"
        key.write_bytes(store.name.encode())
        pins[key] = (store.name, hashlib.sha256(key.read_bytes()).hexdigest())
    primary, change = pins
    rotated = {primary: pins[primary]}
    verify_reopened_envelopes(root, pins, rotated)
    for wrong in ({change: pins[primary]}, {primary: ("other", pins[primary][1])}):
        with pytest.raises(ValueError, match="rotation completion"):
            verify_reopened_envelopes(root, pins, wrong)
    with pytest.raises(ValueError, match="incomplete"):
        verify_reopened_envelopes(root, rotated, rotated)
    change.unlink()
    with pytest.raises(ValueError, match="incomplete"):
        verify_reopened_envelopes(root, rotated, rotated)
    change.symlink_to(primary)
    with pytest.raises(ValueError, match="physical"):
        verify_reopened_envelopes(root, pins, rotated)
    change.unlink()
    change.write_bytes(b"replaced")
    with pytest.raises(ValueError, match="authenticated receipt"):
        verify_reopened_envelopes(root, pins, rotated)


@pytest.mark.parametrize(
    "fault",
    ["omit", "extra", "content", "scope", "checkpoint", "duplicate", "profile", "type"],
)
def test_same_cut_reconciles_all_rotated_files(fault):
    def inventory(profile):
        def row(name, **fields):
            return dict(
                ref=f"{profile}/{name}",
                path=f"/table-db/{name}",
                recovery_profile=profile,
                sha256="ab" * 32,
                **fields,
            )

        return [
            row("directory.key", format="directory_key"),
            row("CURRENT", format="directory_index_control"),
            row(
                "block-7-1.afvb",
                format="directory_index_artifact",
                control_ref=f"{profile}/CURRENT",
                artifact_id=7,
                shard=1,
            ),
        ]

    rotated = inventory("rotated")
    live = inventory("PRIMARY")
    live.append(dict(ref="wal", recovery_profile="WAL", path="/raft/directory.key"))

    def check():
        voter_rotation.require_rotated_primaries(
            rotated, list(reversed(live)), primary_profile="PRIMARY"
        )

    check()
    if fault == "omit":
        live.pop(2)
    elif fault == "extra":
        live.append(dict(live[2], ref="extra", path="/table-db/block-8-1.afvb"))
    elif fault == "content":
        live[2]["sha256"] = "cd" * 32
    elif fault == "scope":
        live[2]["control_ref"] = live[0]["ref"]
    elif fault == "checkpoint":
        live[2]["control_ref"] = rotated[1]["ref"]
    elif fault == "duplicate":
        live.append(dict(live[2], ref="other"))
    elif fault == "profile":
        live[2]["recovery_profile"] = "WAL"
    else:
        live[2]["shard"] = True
    with pytest.raises(ValueError, match="primary"):
        check()
