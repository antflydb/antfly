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

"""Require independently approved evidence for one full-history repair."""

from dataclasses import dataclass
import hashlib
from pathlib import Path
import re
import time

from .authority import pin_file, read_bytes
from .evidence import data_root_id
from .generations import current_generations
from .index_controls import WAL_RECEIPTS
from .key_dependency import (
    NATIVE_RETURN_BUNDLE_FORMAT,
    native_return_dependencies,
    valid_nonempty_pin,
)
from .managed_generations import VERIFIED_STATUSES
from .native_return import approved_identity, validate_members
from .quepaxa import (
    Shard,
    data_directories,
    native_ready_cut,
    parse_consensus_owner,
)
from .quepaxa_journals import SELECTOR_NAME
from .replica_directories import Directory, replica_wal_path
from .retained_inventory import directory_envelope_members

FIELD = "retained_quepaxa_successors"
PROBE = "native_return_lineage"
_ARCHIVE = "quepaxa-history-archive/"
_LIMIT = 128 * 1024
_PIN_FIELDS = {"activation_sha256", "cutover_sha256"}


def require_settled_wals(generations):
    """Never count a half-deleted journal or an unpublished archive as absent."""
    marker, marker_size = WAL_RECEIPTS["wal_protection"]
    current, index_size = WAL_RECEIPTS["wal_current"]
    for path in generations:
        archive = path.parent.parent.name == "quepaxa-history-archives"
        if (
            path.name.startswith("quepaxa-retired-wal-")
            or path.name == SELECTOR_NAME + ".partial"
            or (archive and path.name.startswith((".pending-", ".reclaimed-")))
        ):
            raise ValueError("unfinished QuePaxa history reclamation")
        if path.name != "wal":
            continue
        journal = replica_wal_path(path)
        if (
            journal is None
            and path.parent.parent.parent.name != "quepaxa-history-archives"
        ):
            continue
        envelope = generations.get(path / "directory.key")
        tag = generations.get(path / marker)
        index = generations.get(path / "wal" / current)
        if (
            not envelope
            or not envelope[2]
            or not tag
            or tag[2] != marker_size
            or not index
            or index[2] != index_size
        ):
            raise ValueError("incomplete retained QuePaxa journal enrollment")


def paired_placements(node, scope, shards, repairs):
    """Only the two WALs are distinct on a surviving physical table root."""
    placements, originals = {}, {}
    for shard in shards:
        group = shard.group
        if group not in placements:
            placements[group] = shard
            continue
        previous = placements[group]
        repair = repairs.get(group)
        if (
            not repair
            or group in originals
            or node not in repair["source_voters"]
            or {previous.epoch, shard.epoch} != {1, 2}
            or previous.application != shard.application
            or shard.application != repair["source_application"]
        ):
            raise ValueError("invalid retained QuePaxa epoch pair")
        old, placements[group] = sorted((previous, shard), key=lambda s: s.epoch)
        originals[group] = Directory(
            "wal", old.wal_path(group, node, 1), old.wal_owner(node, scope)
        )
    return placements.values(), originals.values()


def validate_pins(pins, approved):
    if not isinstance(pins, dict) or not pins or not pins.keys() <= approved:
        raise ValueError("expected separately approved successor pins")
    for digest, pin in pins.items():
        if (
            not valid_nonempty_pin(digest)
            or not isinstance(pin, dict)
            or pin.keys() != _PIN_FIELDS
            or not all(valid_nonempty_pin(value) for value in pin.values())
            or len(set(pin.values()) | {digest}) != 3
        ):
            raise ValueError("invalid successor ceremony pins")


def _record(path, digest, limit):
    path = Path(path).absolute()
    if path.resolve(strict=True) != path or ".." in path.parts:
        raise ValueError("expected a physical successor evidence file")
    observed = pin_file(path)
    if hashlib.sha256(read_bytes(observed, limit=limit)).hexdigest() != digest:
        raise ValueError("successor ceremony evidence differs from approved pins")
    return observed


@dataclass(frozen=True)
class Ceremony:
    digest: str
    plan: dict
    pins: dict
    activation: tuple
    cutover: tuple


def prepare(options, plans):
    """Bind each invocation to a separately registered pair of held files."""
    if not options:
        return {}
    expected = {d for d, plan in plans.items() if plan["source_epoch"] == 2}
    ceremonies = {}
    for digest, first, activation, second, cutover in options:
        pins = dict(activation_sha256=activation, cutover_sha256=cutover)
        validate_pins({digest: pins}, expected)
        plan = plans[digest]
        group = plan["source_group"]
        if group in ceremonies:
            raise ValueError("duplicate successor approval")
        ceremonies[group] = Ceremony(
            digest,
            plan,
            pins,
            _record(first, activation, 2 * _LIMIT),
            _record(second, cutover, 3 * 1024 * 1024 + _LIMIT),
        )
    if {ceremony.digest for ceremony in ceremonies.values()} != expected:
        raise ValueError("incomplete successor ceremony approvals")
    return ceremonies


def _location(owner, path):
    if not owner.startswith(("quepaxa-wal/", _ARCHIVE)):
        return None
    scope, app, group, epoch, node, _ = parse_consensus_owner(
        owner.replace(_ARCHIVE, "quepaxa-wal/", 1)
    )
    archive = owner.startswith(_ARCHIVE)
    relative = (
        f"quepaxa-history-archives/{scope}/{group}-{epoch}/wal"
        if archive
        else Shard.wal_path(group, node, epoch)
    )
    suffix = (*Path(relative).parts, "directory.key")
    if path.parts[-len(suffix) :] != suffix or ".." in path.parts:
        raise ValueError("expected full-history donor directory")
    return scope, app, group, epoch, node, archive, path.parents[len(suffix) - 1]


@dataclass(frozen=True)
class Lineage:
    ready: dict
    predecessor_voters: list
    roots: dict
    source_seals_sha256: str


def _match(probe, location, plan, digest, pins, envelope, history):
    scope, app, group, epoch, node, archive, _ = location
    expected = {
        "format": PROBE,
        "version": 1,
        "group": group,
        "application": app,
        "epoch": epoch,
        "node": node,
        "source_incarnation": plan["source_incarnation"],
        "plan_sha256": digest,
        "envelope_sha256": envelope,
        "manifest_sha256": history["manifest_sha256"] if archive else None,
        "cut": plan["cut"],
        "prefix_hash": plan["prefix_hash"],
        "image_sha256": plan["snapshot_sha256"],
        "receipts_sha256": plan["receipts_sha256"],
        **pins,
    }
    if (
        scope != plan["source_incarnation"].encode().hex()
        or app != plan["source_application"]
        or group != plan["source_group"]
        or epoch not in (1, 2)
        or archive != (history is not None)
        or not valid_nonempty_pin(envelope)
        or not isinstance(probe, dict)
        or probe.keys()
        != expected.keys()
        | {"ready", "predecessor_voters", "roots", "source_seals_sha256"}
        or not valid_nonempty_pin(probe["source_seals_sha256"])
        or any(
            type(probe[key]) is not type(value) or probe[key] != value
            for key, value in expected.items()
        )
    ):
        raise ValueError("successor replay differs from approved return")
    parent = native_ready_cut(probe["ready"])
    before = probe["predecessor_voters"]
    after = plan["source_voters"]
    targets = set(plan["target_voters"])
    if (
        not isinstance(before, list)
        or len(before) not in (3, 5)
        or len(before) != len(after)
        or any(type(n) is not int or not 0 < n < 2**64 for n in before)
        or len(set(before)) != len(before)
        or set(before) & targets
        or len(set(before) - set(after)) != 1
        or sum(x != y for x, y in zip(before, after)) != 1
        or node not in (before if epoch == 1 else after)
        or parent["predecessor_epoch"] != 1
        or parent["group"] != group
        or parent["cut"]["index"] >= plan["cut"]
        or (
            parent["cut"]["index"] == plan["cut"] - 1
            and bytes(parent["cut"]["hash"]).hex() != plan["prefix_hash"]
        )
    ):
        raise ValueError("invalid native return predecessor cut or roster")
    if archive and (
        epoch != 1
        or history["ready"] != parent
        or history["compacted"] is not False
        or history["node"] != node
        or history["voters"] != len(before)
        or not valid_nonempty_pin(history["manifest_sha256"])
    ):
        raise ValueError("successor differs from retained history")
    roots = {}
    if not isinstance(probe["roots"], list):
        raise ValueError("missing successor root identities")
    for row in probe["roots"]:
        if (
            not isinstance(row, dict)
            or row.keys() != {"node", "root"}
            or type(row["node"]) is not int
            or row["node"] in roots
            or not isinstance(row["root"], str)
            or not re.fullmatch(r"[0-9a-f]{32}", row["root"])
            or not int(row["root"], 16)
            or row["root"] in roots.values()
        ):
            raise ValueError("invalid native return root")
        roots[row["node"]] = row["root"]
    if list(roots) != sorted(set(before) | set(after) | targets):
        raise ValueError("incomplete native return root roster")
    return Lineage(parent, before, roots, probe["source_seals_sha256"])


def replay(copy, args, path, ring, observed, deadline, run):
    """Probe even duplicate original and archive copies on separate disks."""
    ceremonies = getattr(args, "successor_ceremonies", {})
    if not ceremonies or copy["format"] != "directory_key":
        return None
    owner = copy["owner"]
    if not owner.startswith(("quepaxa-wal/", _ARCHIVE)):
        return None
    group = parse_consensus_owner(owner.replace(_ARCHIVE, "quepaxa-wal/", 1))[2]
    ceremony = ceremonies.get(group)
    if ceremony is None:
        return None
    location = _location(owner, path)
    scope, _, group, epoch, node, archive, disk = location
    if path.resolve(strict=True) != path or "quepaxa_generation" in copy:
        raise ValueError("expected a physical full-history donor")
    observed.extend((*ceremony.activation, *ceremony.cutover))
    checkpoint = pin_file(disk / "root_identity.checkpoint")
    if len(checkpoint) != 1:
        raise ValueError("expected physical root identity")
    observed.extend(checkpoint)
    root = data_root_id(read_bytes(checkpoint, limit=32)).hex()
    # The ordinary archive verifier already observes all archive files.
    # Original journals additionally require the selected physical WAL.
    if not archive:
        envelopes, required, generations, snapshots = directory_envelope_members(
            path.parent, track_payloads=True
        )
        if envelopes != {path} or not required <= envelopes or snapshots:
            raise ValueError("unexpected successor journal dependencies")
        if (
            args.max_input_bytes is not None
            and sum(generation[2] for generation in generations.values())
            > args.max_input_bytes
        ):
            raise ValueError("successor WAL exceeds verification limit")
        observed.extend(generations.items())
    if not current_generations(observed):
        raise ValueError("source changed before successor replay")
    history = copy.get("quepaxa_history")
    if archive != (history is not None):
        raise ValueError("missing or unexpected history pin")
    command = [
        args.antfly,
        "storage",
        "verify-native-return-lineage",
        path.parent,
        ring,
        copy["sha256"],
        scope,
        str(node),
        str(group),
        str(epoch),
        ceremony.activation[-1][0],
        ceremony.pins["activation_sha256"],
        ceremony.cutover[-1][0],
        ceremony.pins["cutover_sha256"],
        ceremony.digest,
    ]
    if archive:
        command.extend(("--archive-manifest", history["manifest_sha256"]))
    probe = run(command, deadline - time.monotonic())
    lineage = _match(
        probe,
        location,
        ceremony.plan,
        ceremony.digest,
        ceremony.pins,
        copy["sha256"],
        history,
    )
    if lineage.roots[node] != root or not current_generations(observed):
        raise ValueError("wrong or changed retained voter root")
    return {**probe, "ready": lineage.ready}


def require_pins(recovery, donors):
    expected = {
        digest
        for plans in donors.values()
        for digest, plan in plans.items()
        if plan["source_epoch"] == 2
    }
    if not expected and FIELD not in recovery:
        return {}
    pins = recovery.get(FIELD)
    if not isinstance(pins, dict) or not pins or pins.keys() != expected:
        raise ValueError(
            "epoch 2 return requires authenticated successor history and "
            "signed readiness"
        )
    validate_pins(pins, expected)
    return pins


def require_donors(report, plans, pins):
    """Only independently inventoried, freshly probed WALs count as donors."""
    entry, receipt, scan = report
    paths = {
        ref: entry["inventory"].parent / path
        for ref, path in scan.directory_paths.items()
    }
    stores = {
        paths[ref]: owner
        for ref, owner in scan.directory_owners.items()
        if ref in paths
    }
    rows = {row["ref"]: row for row in receipt["copies"]}
    if len(rows) != len(receipt["copies"]) or len(stores) != len(paths):
        raise ValueError("duplicate stopped voter evidence")
    selected = {
        plan["source_group"]: (digest, plan)
        for digest, plan in plans.items()
        if digest in pins
    }
    bindings = {}
    verified = set()
    seen = set()
    for ref, path in paths.items():
        owner = scan.directory_owners[ref]
        if not owner.startswith(("quepaxa-wal/", _ARCHIVE)):
            continue
        key = parse_consensus_owner(owner.replace(_ARCHIVE, "quepaxa-wal/", 1))
        group = key[2]
        if group not in selected:
            continue
        digest, plan = selected[group]
        location = _location(owner, path)
        scope, app, _, epoch, node, _, disk = location
        row = rows.get(ref, {})
        if (
            row.get("status") not in VERIFIED_STATUSES
            or row.get("format") != "directory_key"
            or "quepaxa_generation" in row
            or PROBE not in row
        ):
            raise ValueError("missing verified full-history donor")
        evidence = _match(
            row[PROBE],
            location,
            plan,
            digest,
            pins[digest],
            row["expected_sha256"],
            row.get("quepaxa_history"),
        )
        if bindings.setdefault(digest, evidence) != evidence:
            raise ValueError("inconsistent successor lineage")
        for store in data_directories(
            node, scope, evidence.roots[node], [Shard(group, app, epoch)]
        ):
            if store.role == "wal":
                continue
            if stores.get(disk / store.path / "directory.key") != store.owner:
                raise ValueError("retained voter stores differ from enrolled root")
        verified.add(ref)
        seen.add((group, epoch, node))
    if verified != {ref for ref, row in rows.items() if PROBE in row}:
        raise ValueError("unmatched successor probe")
    for group, (digest, plan) in selected.items():
        if digest not in bindings:
            raise ValueError("missing successor lineage")
        before = bindings[digest].predecessor_voters
        for epoch, nodes in ((1, before), (2, plan["source_voters"])):
            if any((group, epoch, node) not in seen for node in nodes):
                raise ValueError("incomplete original or successor voter inventory")
    return bindings


def require_bundle(reports, digest, plan, transfer_scope, lineage):
    """The sealed commitment alone cannot recover the image or receipt set."""
    expected = dict(
        approved_identity(plan),
        transfer_scope=transfer_scope,
        source_seals_sha256=lineage.source_seals_sha256,
    )
    found = False
    for entry, report, _ in reports.values():
        for row in report.get("copies", ()):
            if (
                row.get("format") != NATIVE_RETURN_BUNDLE_FORMAT
                or row.get("plan_sha256") != digest
            ):
                continue
            if (
                entry.get("audit") != "retained-backup-keys"
                or entry.get("key_dependency_version") != 1
                or not valid_nonempty_pin(entry.get("report_sha256"))
                or not valid_nonempty_pin(entry.get("inventory_sha256"))
                or row.get("status") not in VERIFIED_STATUSES
                or any(row.get(k) != v for k, v in expected.items())
            ):
                raise ValueError("unverified or conflicting native return bundle")
            native_return_dependencies(row)
            validate_members(row["files"], row["expected_sha256"])
            found = True
    if not found:
        raise ValueError("missing authenticated native return bundle")
