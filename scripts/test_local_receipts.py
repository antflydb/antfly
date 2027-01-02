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

"""Synthetic receipts for replay of independently observed local voter fleets."""

import json
import struct
from copy import deepcopy

import pytest
from blake3 import blake3
from recovery import local_cluster, local_fleet, local_rotation, local_volumes
from recovery.evidence import canonical_json_sha256 as digest
from recovery.local_receipts import (
    DataProgress,
    auth_receipt,
    data_roster,
    data_targets,
    verify_receipts,
    verify_reopened,
)
from recovery.local_wal import initial_wal_digest
from recovery.quepaxa import Shard, catalog_targets, data_directories
from recovery.replica_roster import placement_digest, voter_set_fingerprint

_BINARY = "ab" * 32
_AUDIT = {
    "catalog": "local-catalog-rotation",
    "data": "local-data-rotation",
    "volumes": "local-volume-recovery",
}
_CATALOG = (1, 2, 3)
_DATA = (4, 5, 6)
# Physical range order deliberately differs from group ID order.
_APPLICATIONS = {13: 17, 9: 18, 25: 19}


def data_cursor(group, application, index, prefix=b"h"):
    payload = b"QPC4" + struct.pack("<QQQ", group, application, index) + prefix * 32
    return (payload + blake3(payload).digest()).hex()


def _sample(nodes, index):
    return {
        str(n): {str(g): data_cursor(g, app, index) for g, app in _APPLICATIONS.items()}
        for n in nodes
    }


def _placements(offline=None):
    return {
        str(g): {
            str(n): dict(
                group_id=g,
                relocation_generation=1,
                local_voter=True,
                voter_set_known=True,
                voter_set_fingerprint=list(voter_set_fingerprint(list(_DATA))),
                joint_consensus=False,
                transition_pending=False,
                voter_count=3,
                raft_membership_index=0,
                raft_applied_index=0,
                raft_term=0,
                local_leader=False,
            )
            for n in _DATA
            if n != offline
        }
        for g in _APPLICATIONS
    }


def add_checkpoints(report, *, incarnation):
    roster = data_roster(report["groups"])
    placement = dict(
        backend="quepaxa",
        generations={g: {n: 1 for n in r["voters"]} for g, r in roster.items()},
    )
    report.update(
        data_placement=placement,
        placement_sha256=placement_digest(incarnation, roster, placement),
        post_recovery_placement=_placements(),
        post_recovery_checkpoints=_sample(_DATA, 17),
    )
    for i, check in enumerate(report["rolling_checks"]):
        node = check["voter"]
        if node in _CATALOG:
            check["placement_reports"] = _placements()
            continue
        check["placement_reports"] = dict(
            before=_placements(), during=_placements(node), after=_placements()
        )
        check["data_checkpoints"] = dict(
            before=_sample(_DATA, 10 + 2 * i),
            during=_sample(set(_DATA) - {node}, 11 + 2 * i),
            after=_sample(_DATA, 11 + 2 * i),
        )
    for row in report["isolated_reopens"]:
        row["data_checkpoints"] = _sample([row["voter"]], 16)
    if report["audit"] == _AUDIT["volumes"]:
        report.update(
            post_restore_placement=_placements(),
            restored_checkpoints=_sample(_DATA, 17),
            post_restore_checkpoints=_sample(_DATA, 18),
        )


def _enrollment(seed, node, store, owner, key):
    identity = digest(["store", seed, node, store])[:32]
    return dict(
        format="directory_key",
        store_id=identity,
        sha256=digest([identity, key]),
        index_format="graph" if "/table-db" in store else "primary",
        required_wal_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm",
        wrapping_key_id=key,
        key_dependency=dict(
            version=1,
            role="directory",
            scope="antfly/directory-primary-key/v1",
            member=owner,
            revision=1,
            key_reference=key,
            key_version=None,
            cipher="aes256-gcm",
            recovery="cold_reopen_and_read",
        ),
    )


def _rotation(node, targets, binary, seed):
    before, rows = {}, []
    for role, store, owner in targets:
        controls = {
            control: digest([seed, node, store, control])
            for control in ("wal_protection", "wal_current")
        }
        old, new = (
            _enrollment(seed, node, store, owner, f"{node}-{role}-{i}") for i in (1, 2)
        )
        before[store] = dict(key=old, wal_controls=controls.copy())
        rows.append(
            local_rotation._receipt(node, store, dict(key=new, wal_controls=controls))
        )
    progress = local_rotation._progress(
        binary, node, digest(["plan", seed, node]), before, rows
    )
    return rows, progress


def _volume_receipts(report, seed):
    bindings = local_fleet.archive_bindings(report)
    rotations = report["rotations"] + report["catalog_rotations"]
    report.update(volumes=[], volume_reopens={}, post_restore_writes=len(_APPLICATIONS))
    for restart in report["rotation_restarts"]:
        n = restart["voter"]
        row = dict(
            voter=n,
            source_sha256=restart["storage_sha256"],
            restored_sha256=digest(["new", seed, n]),
            archive_bytes=100 + n,
            sha256=digest(["archive", seed, n]),
        )
        row["capture_sha256"] = local_volumes._capture_digest(bindings[n], row)
        report["volumes"].append(row)
        report["volume_reopens"][str(n)] = local_fleet.reopened_evidence(
            n, rotations, restart["auth"]["sha256"]
        )
    report["restore_sha256"] = local_fleet.restore_digest(report)


def fleet_report(case, *, binary, seed=1, sources=None):
    """Build an unsigned raw case receipt. Give each independent fleet a new seed."""
    catalog = case == "catalog"
    voters = _CATALOG if catalog else _DATA + _CATALOG
    width = 1 if catalog else len(_APPLICATIONS)
    incarnation = digest(["incarnation", seed])[:32]
    encoded = incarnation.encode().hex()
    storage = {
        str(n): sources[n] if sources is not None else digest(["storage", seed, n])
        for n in voters
    }
    auth = {
        n: _enrollment(
            seed,
            n,
            "auth",
            "antfly/auth-store/v1/" + digest(["auth", seed, n])[:32],
            f"{n}-auth",
        )
        for n in voters
    }
    report = dict(
        audit=_AUDIT[case],
        binary_sha256=binary,
        offline_writes=3 * width,
        rolling_checks=[],
        rotations=[],
        rotation_restarts=[],
        cold_catalog=dict(
            tables=7 if catalog else 1,
            storage=[storage[str(n)] for n in _CATALOG],
            auth_sha256=[auth[n]["sha256"] for n in _CATALOG],
        ),
    )
    counts = (3, 5, 7) if catalog else (3, 5, 7, 7, 7, 7)
    for n, count in zip(voters, counts, strict=True):
        check = dict(voter=n, storage=storage.copy(), tables=count if catalog else 1)
        if not catalog:
            check.update(groups=list(_APPLICATIONS), local_rows_per_voter=count * width)
        report["rolling_checks"].append(check)
    if catalog:
        report.update(backend="quepaxa-catalog", catalog_writes=8)
    else:
        report.update(
            groups=list(_APPLICATIONS),
            catalog_rotations=[],
            writes=(9 if case == "volumes" else 8) * width,
            post_recovery_writes=width,
            isolated_reopens=[
                dict(
                    voter=n,
                    storage_sha256=storage[str(n)],
                    local_rows=7 * width,
                    auth_sha256=auth[n]["sha256"],
                )
                for n in _DATA
            ],
        )
        add_checkpoints(report, incarnation=incarnation)
    for check in report["rolling_checks"]:
        n = check["voter"]
        targets = (
            catalog_targets(n, encoded)
            if n in _CATALOG
            else data_targets(n, encoded, _APPLICATIONS, digest(["root", seed, n])[:32])
        )
        rows, progress = _rotation(n, targets, binary, seed)
        report["rotations" if catalog or n in _DATA else "catalog_rotations"].extend(
            rows
        )
        restart = dict(
            voter=n, progress=progress, storage_sha256=storage[str(n)], auth=auth[n]
        )
        if n in _DATA:
            restart["initial_wals_sha256"] = initial_wal_digest(
                check["data_checkpoints"]["before"][str(n)]
            )
        restart["restart_sha256"] = local_fleet.restart_digest(restart, binary)
        report["rotation_restarts"].append(restart)
    if case == "volumes":
        _volume_receipts(report, seed)
    return report


@pytest.fixture(scope="module")
def reports():
    return {
        case: fleet_report(case, binary=_BINARY, seed=i)
        for i, case in enumerate(_AUDIT, 1)
    }


def test_replay_independent_fleets(reports):
    receipts = json.loads(json.dumps(reports))
    for case, receipt in receipts.items():
        receipt["rotations"].reverse()
        local_cluster.verify(case, receipt)
    local_cluster.verify_set(receipts, _BINARY)
    with pytest.raises(ValueError, match="candidate changed"):
        local_cluster.verify_set(receipts, "ed" * 32)


@pytest.mark.parametrize("case", _AUDIT)
def test_every_directory_requires_its_own_successor(reports, case):
    report = deepcopy(reports[case])
    for field in ("rotations", "catalog_rotations"):
        if field not in report:
            continue
        rows = report[field]
        for i, row in enumerate(rows):
            with pytest.raises(ValueError):
                verify_receipts(dict(report, **{field: rows[:i] + rows[i + 1 :]}))
            dependency = row["key_dependency"]
            owner = dependency["member"]
            dependency["member"] += "/other"
            with pytest.raises(ValueError):
                verify_receipts(report)
            dependency["member"] = owner
        verify_receipts(report)


def test_auth_receipt_requires_observed_owner_and_keeps_only_public_fields(reports):
    first, other = reports["data"]["rotation_restarts"][:2]
    row = first["auth"]
    owner = row["key_dependency"]["member"]
    assert auth_receipt(4, owner, dict(row, extra="discard")) == row
    with pytest.raises(ValueError):
        auth_receipt(4, other["auth"]["key_dependency"]["member"], row)
    with pytest.raises(ValueError):
        auth_receipt(5, owner, row)


@pytest.mark.parametrize(
    "field, value",
    [
        ("old_key_rejected", 1),
        ("wal_controls", {"wal_current": "a" * 64}),
        ("voter", 4.0),
        ("store", "other"),
        ("store_id", "0" * 32),
        ("envelope_sha256", "0" * 64),
        ("wrapping_key_id", "4-primary-1"),
        ("envelope_cipher", "unsupported"),
        ("key_dependency", None),
        ("cipher", "other"),
        ("revision", True),
        ("recovery", "disposable"),
        ("key_reference", "1-wal-2"),
        ("key_version", "1"),
    ],
)
def test_wrong_successor_or_dependency(reports, field, value):
    report = deepcopy(reports["data"])
    row = report["rotations"][0]
    (row if field in row else row["key_dependency"])[field] = value
    with pytest.raises(ValueError):
        verify_receipts(report)


@pytest.mark.parametrize("suffix", ["", "/change_journal"])
def test_cold_reopen_rederives_owners_and_index_enrollment(reports, suffix):
    report = deepcopy(reports["data"])
    incarnation, applications = verify_receipts(report)
    rows = {row["store"]: row for row in report["rotations"] if row["voter"] == 6}
    assert len(rows) == 14
    root = rows["data-apply-store"]["key_dependency"]["member"].split("/")[-2]
    assert (
        rows["api-transaction-sessions"]["key_dependency"]["member"]
        == f"antfly/data-sessions/v1/{root}"
    )

    def verify(apps, identity):
        verify_reopened(
            list(rows.values()),
            6,
            data_targets(6, incarnation.encode().hex(), apps, identity),
        )

    verify(applications, root)
    with pytest.raises(ValueError):
        verify(applications, "ff" * 16)
    with pytest.raises(ValueError):
        verify({**applications, 9: 17}, root)
    rows["group-9/table-db" + suffix]["index_format"] = "primary"
    with pytest.raises(ValueError, match="graph enrollment"):
        verify_receipts(report)


@pytest.mark.parametrize("field", ["store_id", "envelope_sha256"])
@pytest.mark.parametrize("section", ["rotations", "catalog_rotations"])
def test_transposed_successors_fail_even_with_complete_inventory(
    reports, section, field
):
    report = deepcopy(reports["data"])
    first = report[section][0]
    other = next(row for row in report[section] if row["voter"] != first["voter"])
    first[field], other[field] = other[field], first[field]
    verify_receipts(report)
    with pytest.raises(ValueError):
        local_cluster.verify("data", report)


@pytest.mark.parametrize("case", ["catalog", "data"])
@pytest.mark.parametrize(
    "fault",
    [
        "auth",
        "owner",
        "grant",
        "stops",
        "checkpoint",
        "before",
        "plan",
        "controls",
        "binding",
        "initial-wal",
    ],
)
def test_rehashed_restart_requires_original_auth_and_rotation(reports, case, fault):
    report = deepcopy(reports[case])
    restart = report["rotation_restarts"][0]
    progress = restart["progress"]
    if fault == "auth":
        del restart["auth"]
    elif fault == "owner":
        restart["auth"]["key_dependency"]["member"] = "antfly/auth-store/v1/" + "0" * 32
    elif fault == "grant":
        restart["auth"]["key_dependency"]["key_reference"] = restart["auth"][
            "wrapping_key_id"
        ] = "2-auth"
    elif fault == "stops":
        progress["worker_stops"].reverse()
    elif fault == "before":
        progress["predecessors"].popitem()
    elif fault == "controls":
        report["rotations"][0]["wal_controls"]["wal_current"] = "c" * 64
    elif fault == "initial-wal":
        restart["initial_wals_sha256"] = "a" * 64
    else:
        field = "rotation_receipts" if fault == "binding" else fault
        progress[field + "_sha256"] = "e" * 64
    restart["restart_sha256"] = local_fleet.restart_digest(restart, _BINARY)
    with pytest.raises(ValueError):
        local_cluster.verify(case, report)


@pytest.mark.parametrize(
    "case,field",
    [
        ("catalog", "volumes"),
        ("catalog", "post_recovery_checkpoints"),
        ("data", "archive"),
        ("volumes", "original_archive"),
    ],
)
def test_recovery_cannot_claim_unverified_scopes(reports, case, field):
    with pytest.raises(ValueError):
        local_cluster.verify(case, dict(reports[case], **{field: []}))


@pytest.mark.parametrize(
    "field,value",
    [
        ("groups", [9, 13, 25]),
        ("groups", [13, 13, 25]),
        ("groups", [13, 9, True]),
        ("groups", [13, 9, 2**63]),
        ("groups", [13, 9]),
        ("group", 13),
        ("writes", 21),
        ("offline_writes", True),
        ("post_recovery_writes", 1),
        ("binary_sha256", "f" * 64),
        ("placement_sha256", "f" * 64),
        ("rotation_restarts", []),
        ("rolling_checks", []),
        ("isolated_reopens", []),
    ],
)
def test_exact_rolling_inventory(reports, field, value):
    with pytest.raises(ValueError):
        local_cluster.verify("data", dict(reports["data"], **{field: value}))


@pytest.mark.parametrize(
    "scope,field,value",
    [
        ("cold_catalog", "auth_sha256", []),
        ("cold_catalog", "storage", []),
        ("cold_catalog", "tables", True),
        ("isolated_reopens", "local_rows", 7),
        ("isolated_reopens", "storage_sha256", "7" * 64),
        ("isolated_reopens", "auth_sha256", "6" * 64),
        ("isolated_reopens", "data_checkpoints", _sample([4, 5], 16)),
        ("rolling_checks", "storage", {}),
        ("rolling_checks", "groups", [9, 13, 25]),
        ("rolling_checks", "local_rows_per_voter", 3),
        ("rolling_checks", "voter", 4.0),
    ],
)
def test_cold_and_rolling_reads_are_voter_specific(reports, scope, field, value):
    report = deepcopy(reports["data"])
    row = report[scope] if scope == "cold_catalog" else report[scope][0]
    row[field] = value
    with pytest.raises(ValueError):
        local_cluster.verify("data", report)


def test_successor_inventory_keeps_only_the_active_epoch_per_group():
    root = "01" * 16
    incarnation = "61" * 32
    parent = Shard(12, 91, 2)
    child = Shard(13, 92)
    stores = data_directories(103, incarnation, root, [parent, child])
    owners = {store.path: store.owner for store in stores}
    assert len(stores) == len(owners) == len(set(owners.values())) == 10
    assert (
        owners["group-12/node-103-quepaxa-epoch-2/wal"]
        == f"quepaxa-wal/{incarnation}/91/12/2/103"
    )
    assert owners["group-13/node-103/wal"] == f"quepaxa-wal/{incarnation}/92/13/1/103"
    assert owners["data-apply-store"] == f"antfly/data-raft/apply/v1/{root}/root"
    assert owners["api-transaction-sessions"] == f"antfly/data-sessions/v1/{root}"
    with pytest.raises(ValueError, match="duplicate"):
        data_directories(103, incarnation, root, [parent, Shard(12, 91)])
    with pytest.raises(ValueError):
        data_directories(103, incarnation, root, [])
    with pytest.raises(ValueError):
        data_directories(103, incarnation, "0" * 32, [child])


@pytest.mark.parametrize(
    "args",
    [
        (0, 1, 1),
        (2**63, 1, 1),
        (1, 0, 1),
        (1, 2**64, 1),
        (1, 2, True),
        (1, 1, 0),
        (1, 1, 2**64),
    ],
)
def test_active_inventory_rejects_invalid_shard_identity(args):
    with pytest.raises(ValueError):
        Shard(*args)


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "offline",
        "lost_peer",
        "shard",
        "checksum",
        "prefix",
        "app",
        "regressed",
        "no_write",
        "behind",
        "cold",
        "catalog",
    ],
)
def test_replays_data_checkpoints(fault):
    report = fleet_report("volumes", binary=_BINARY)
    check = report["rolling_checks"][1]
    cuts = check["data_checkpoints"]
    if fault == "missing":
        del check["data_checkpoints"]
    elif fault == "offline":
        cuts["during"]["5"] = cuts["before"]["5"]
    elif fault == "lost_peer":
        del cuts["during"]["4"]
    elif fault == "shard":
        del cuts["after"]["6"]["25"]
    elif fault == "checksum":
        cuts["during"]["4"]["13"] = data_cursor(13, 17, 13)[:-2] + "ff"
    elif fault == "prefix":
        cuts["after"]["5"]["13"] = data_cursor(13, 17, 13, b"x")
    elif fault == "app":
        cuts["after"]["5"]["13"] = data_cursor(13, 18, 13)
    elif fault == "regressed":
        cuts["before"]["4"]["13"] = data_cursor(13, 17, 10)
    elif fault == "no_write":
        cuts["during"]["4"]["13"] = cuts["before"]["4"]["13"]
    elif fault == "behind":
        cuts["after"]["5"]["13"] = cuts["before"]["5"]["13"]
    elif fault == "cold":
        report["isolated_reopens"][1]["data_checkpoints"]["5"]["9"] = data_cursor(
            9, 18, 14
        )
    elif fault == "catalog":
        report["rolling_checks"][3]["data_checkpoints"] = cuts
    with pytest.raises(ValueError):
        local_cluster.verify("volumes", report)


@pytest.mark.parametrize(
    "field",
    ["post_recovery_checkpoints", "restored_checkpoints", "post_restore_checkpoints"],
)
def test_every_volume_requires_checkpoint_progress(field):
    report = fleet_report("volumes", binary=_BINARY)
    report[field]["6"]["25"] = data_cursor(
        25, 19, 17 if field == "post_restore_checkpoints" else 16
    )
    with pytest.raises(ValueError, match="progress|advance"):
        local_cluster.verify("volumes", report)


@pytest.mark.parametrize(
    "fault",
    ["digest", "offline", "survivor", "changed", "catalog", "restored", "recovered"],
)
def test_replays_all_placement_boundaries(fault):
    report = fleet_report("volumes", binary=_BINARY)
    reports = report["rolling_checks"][1]["placement_reports"]
    if fault == "digest":
        report["placement_sha256"] = "f" * 64
    elif fault == "offline":
        reports["during"]["9"]["5"] = reports["before"]["9"]["5"]
    elif fault == "survivor":
        del reports["during"]["13"]["4"]
    elif fault == "changed":
        reports["after"]["9"]["5"]["relocation_generation"] += 1
    elif fault == "catalog":
        del report["rolling_checks"][-1]["placement_reports"]["25"]
    elif fault == "restored":
        report["post_restore_placement"]["13"]["6"]["voter_count"] = 2
    elif fault == "recovered":
        del report["post_recovery_placement"]["25"]
    with pytest.raises(ValueError):
        local_cluster.verify("volumes", report)


def test_write_freezes_pre_write_positions_across_polls():
    def reports(first, second):
        return {
            node: {"13": data_cursor(13, 17, first), "25": data_cursor(25, 29, second)}
            for node in ("4", "5", "6")
        }

    progress = DataProgress({13: 17, 25: 29})
    progress.sample(reports(4, 8), (4, 5, 6))
    observe = progress.write_observer()
    assert observe(reports(5, 8)) is None
    with pytest.raises(ValueError, match="progress"):
        observe(reports(4, 9))
    assert observe(reports(5, 9)) == reports(5, 9)


@pytest.mark.parametrize("phase", ["rejoined", "cold", "recovered", "restored"])
def test_write_requires_every_replica_past_the_prior_shard_maximum(phase):
    report = fleet_report("volumes", binary=_BINARY)
    isolated = report["isolated_reopens"]
    if phase == "rejoined":
        before = report["rolling_checks"][1]["data_checkpoints"]["before"]
        before["4"]["25"] = data_cursor(25, 19, 11)
    elif phase == "cold":
        # The last voter wrote once more after rejoining.
        isolated[0]["data_checkpoints"]["4"]["25"] = data_cursor(25, 19, 15)
    elif phase == "recovered":
        # A cold read on 6 already witnessed position 17. Peers reaching 17
        # from 16 have only caught up to that earlier write.
        isolated[2]["data_checkpoints"]["6"]["25"] = data_cursor(25, 19, 17)
        report["post_recovery_checkpoints"]["6"]["25"] = data_cursor(25, 19, 18)
        report["restored_checkpoints"]["6"]["25"] = data_cursor(25, 19, 18)
        for row in report["post_restore_checkpoints"].values():
            row["25"] = data_cursor(25, 19, 19)
    else:
        report["restored_checkpoints"]["6"]["25"] = data_cursor(25, 19, 18)
        report["post_restore_checkpoints"]["6"]["25"] = data_cursor(25, 19, 19)
    with pytest.raises(ValueError, match="advance"):
        local_cluster.verify("volumes", report)


def test_independent_cold_reads_are_not_membership_changes():
    report = fleet_report("volumes", binary=_BINARY)
    first = report["isolated_reopens"][0]
    first["data_checkpoints"]["4"]["25"] = data_cursor(25, 19, 17)
    for field, index in (
        ("post_recovery_checkpoints", 18),
        ("restored_checkpoints", 18),
        ("post_restore_checkpoints", 19),
    ):
        for row in report[field].values():
            row["25"] = data_cursor(25, 19, index)
    # Capture this valid later cut after adjusting the independent cold reads.
    _volume_receipts(report, 1)
    local_cluster.verify("volumes", report)
    first["data_checkpoints"]["5"] = first["data_checkpoints"]["4"]
    with pytest.raises(ValueError, match="isolated"):
        local_cluster.verify("volumes", report)


def replace_first_predecessor(report, envelope):
    """Recompute local progress so only cross-generation ownership can reject it."""
    restart = report["rotation_restarts"][0]
    voter = restart["voter"]
    progress = restart["progress"]
    before = progress["predecessors"]
    next(iter(before.values()))["key"]["sha256"] = envelope
    rows = [row for row in report["rotations"] if row["voter"] == voter]
    binary = report["binary_sha256"]
    restart["progress"] = local_rotation._progress(
        binary, voter, progress["plan_sha256"], before, rows
    )
    restart["restart_sha256"] = local_fleet.restart_digest(restart, binary)


@pytest.mark.parametrize("source", ["auth", "successor", "predecessor"])
def test_prior_envelopes_belong_to_one_voter(reports, source):
    data = deepcopy(reports["data"])
    second = data["rotation_restarts"][1]
    envelope = {
        "auth": second["auth"]["sha256"],
        "successor": data["catalog_rotations"][0]["envelope_sha256"],
        "predecessor": next(iter(second["progress"]["predecessors"].values()))["key"][
            "sha256"
        ],
    }[source]
    replace_first_predecessor(data, envelope)
    with pytest.raises(ValueError, match="reused envelope"):
        local_cluster.verify("data", data)


@pytest.mark.parametrize(
    "reused", ["incarnation", "storage", "auth root", "store", "envelope", "data root"]
)
def test_otherwise_valid_receipts_cannot_reuse_a_fleet_identity(reports, reused):
    volumes = reports["volumes"]
    data = deepcopy(reports["data"])
    if reused == "incarnation":
        # Re-labeling all the pre-restore steps of the volume case as a
        # separate data case must never qualify the same fleet twice.
        data = {key: volumes[key] for key in data}
        data.update(audit=_AUDIT["data"], writes=24)
    else:
        entry = data["rotation_restarts"][0]
        auth = entry["auth"]
        prior = volumes["rotation_restarts"][0]["auth"]
        cold = data["isolated_reopens"][0]
        if reused == "storage":
            pin = volumes["volumes"][0]["restored_sha256"]
            cold["storage_sha256"] = entry["storage_sha256"] = pin
            for check in data["rolling_checks"]:
                check["storage"]["4"] = pin
        elif reused == "auth root":
            auth["key_dependency"]["member"] = prior["key_dependency"]["member"]
        elif reused == "store":
            auth["store_id"] = prior["store_id"]
        elif reused == "envelope":
            cold["auth_sha256"] = auth["sha256"] = prior["sha256"]
        else:
            progress = entry["progress"]
            before = progress["predecessors"]
            rows = []
            for row, old in zip(data["rotations"], volumes["rotations"], strict=True):
                if row["voter"] != 4:
                    continue
                rows.append(row)
                member = old["key_dependency"]["member"]
                if not member.startswith("quepaxa-"):
                    row["key_dependency"]["member"] = member
                    before[row["store"]]["key"]["key_dependency"]["member"] = member
            entry["progress"] = local_rotation._progress(
                _BINARY, 4, progress["plan_sha256"], before, rows
            )
        entry["restart_sha256"] = local_fleet.restart_digest(entry, _BINARY)
    local_cluster.verify("data", data)
    with pytest.raises(ValueError, match="reused local recovery " + reused):
        local_cluster.verify_set({"data": data, "volumes": volumes}, _BINARY)


@pytest.mark.parametrize("voter", ["1", "4"])
@pytest.mark.parametrize(
    "change", ["reopen", "count", "missing", "capture", "restored"]
)
def test_volume_reopen_is_bound_to_both_rotations(reports, voter, change):
    report = deepcopy(reports["volumes"])
    reopens = report["volume_reopens"]
    if change == "missing":
        del reopens[voter]
    elif change == "reopen":
        reopens[voter] = reopens[str(int(voter) + 1)]
    elif change == "count":
        reopens[voter]["envelopes"] = float(reopens[voter]["envelopes"])
    else:
        row = next(r for r in report["volumes"] if str(r["voter"]) == voter)
        row[change + "_sha256"] = "e" * 64
    report["restore_sha256"] = local_fleet.restore_digest(report)
    with pytest.raises(ValueError):
        local_cluster.verify("volumes", report)


@pytest.mark.parametrize(
    "stage",
    ["post_recovery_checkpoints", "restored_checkpoints", "post_restore_checkpoints"],
)
def test_volume_receipt_requires_exact_observation_even_if_later_cut_is_valid(stage):
    report = fleet_report("volumes", binary=_BINARY)
    for i, field in enumerate(
        (
            "post_recovery_checkpoints",
            "restored_checkpoints",
            "post_restore_checkpoints",
        )
    ):
        report[field] = _sample(_DATA, 17 + 2 * i)
    _volume_receipts(report, 1)
    local_cluster.verify("volumes", report)
    # Leave a gap so a one-position change is still valid for every shard.
    index = {
        "post_recovery_checkpoints": 18,
        "restored_checkpoints": 20,
        "post_restore_checkpoints": 22,
    }[stage]
    report[stage]["4"]["13"] = data_cursor(13, 17, index)
    with pytest.raises(ValueError, match="capture|replacement"):
        local_cluster.verify("volumes", report)
