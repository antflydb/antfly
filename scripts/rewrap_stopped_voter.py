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

"""Plan or resume offline table, journal and session rewrap on one data voter."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

from collect_vector_inventory import ReplicaIndexes
from recovery.authority import pin_executable, read_bytes
from recovery.drills import verify_denial_diagnostic
from recovery.evidence import (
    VerificationError,
    file_generation,
    pin_inventory_file,
    unique_fields,
    validate_data_root,
)
from recovery.generations import current_generations, recovery_generation
from recovery.index_controls import WAL_RECEIPTS
from recovery.key_dependency import EnvelopeDependency, valid_name
from recovery.native import verify_directory_control
from recovery.retained_inventory import (
    directory_envelope_members,
    inventory,
    retained_table_envelopes,
)
from recovery.voter_rotation import store_owners


class InvalidRotation(ValueError):
    """Diagnostics safe for operator logs."""


def require(test, message):
    if not test:
        raise InvalidRotation(message)


def read_ring(path, pins, *, historical=False):
    info = path.lstat()
    require(
        stat.S_ISREG(info.st_mode)
        and not info.st_mode & 0o077
        and info.st_size <= 65536,
        "expected a private local keyring",
    )
    pins[path] = file_generation(info)
    raw = read_bytes(((path, pins[path]),), limit=65536)
    ring = json.loads(raw, object_pairs_hook=unique_fields)
    entries = ring["keys"]
    active = ring["active"]
    require(
        isinstance(entries, list) and entries and (historical or len(entries) == 1),
        "expected one active local key for live rotation",
    )
    keys = {}
    for entry in entries:
        key_id = entry["id"]
        require(
            valid_name(key_id)
            and key_id not in keys
            and re.fullmatch("[0-9a-fA-F]{64}", entry["key"]),
            "invalid or repeated local key",
        )
        keys[key_id] = bytes.fromhex(entry["key"])
    require(
        valid_name(active) and active in keys and len(set(keys.values())) == len(keys),
        "invalid active key or repeated key material",
    )
    pin = dict(id=active, sha256=hashlib.sha256(raw).hexdigest())
    if len(keys) > 1:
        pin["ids"] = sorted(keys)
    return pin, keys


def generation_lock(member):
    # A completed exchange removes the stage but leaves its advisory lock.
    if not re.fullmatch(
        r"table-db(?:\.frozen-import-[0-9a-f]{64})?"
        r"(?:\.restore-stage-[0-9a-fA-F]+-[0-9a-fA-F]+)?"
        r"\.antfly-generation(?:-prepare)?\.lock",
        member.name,
    ):
        return False
    info = member.lstat()
    return stat.S_ISREG(info.st_mode) and info.st_size == 0


def frozen_sibling(member):
    match = re.fullmatch(
        r"(table-db\.frozen-import-[0-9a-f]{64})(\.generation-images|\.enrolled|\.lease)?",
        member.name,
    )
    if not match:
        return False
    kind = stat.S_ISDIR if match[2] in (None, ".generation-images") else stat.S_ISREG
    return kind(member.lstat().st_mode) and stat.S_ISDIR(
        member.with_name(match[1]).lstat().st_mode
    )


def voter_roster(root, groups, *, allow_history=False):
    # Enumerate explicitly so a failed directory read cannot silently
    # remove a group from the inventory. A publication lock is metadata,
    # while other table siblings may be independent retained generations.
    generations = {root: file_generation(root.lstat())}
    tables_expected = {root / f"group-{group}" for group in groups}
    enrolled = set()
    tables = set()
    for directory in root.iterdir():
        if not directory.name.startswith("group-"):
            continue
        info = directory.lstat()
        require(stat.S_ISDIR(info.st_mode), "expected a physical group")
        generations[directory] = file_generation(info)
        for member in directory.iterdir():
            if member.name == "table-directory-key.enrolled":
                require(
                    stat.S_ISREG(member.lstat().st_mode), "invalid table enrollment"
                )
                enrolled.add(directory)
            elif member.name == "table-db":
                tables.add(directory)
            elif member.name == "table-db.antfly-generation-cleanup-v1":
                # Native cleanup removes acknowledged intents and fsyncs
                # the directory, leaving it in place after an exchange.
                info = member.lstat()
                require(
                    stat.S_ISDIR(info.st_mode) and not any(member.iterdir()),
                    "unresolved generation cleanup",
                )
                generations[member] = file_generation(info)
            elif member.name.startswith("table-db"):
                if (
                    allow_history
                    and directory in tables_expected
                    and frozen_sibling(member)
                ):
                    continue
                require(
                    generation_lock(member),
                    "separate staged or frozen table generation",
                )
    require(
        enrolled == tables == tables_expected,
        "table enrollment differs from group roster",
    )
    require(roster_current(generations), "voter roster changed during discovery")
    return generations


def roster_current(generations):
    return all(
        file_generation(path.lstat()) == pin for path, pin in generations.items()
    )


def targets(
    root,
    backend,
    identity,
    groups,
    *,
    snapshots=None,
    roster=None,
    history=None,
    history_pins=None,
):
    require(
        backend in ("raft", "quepaxa")
        and re.fullmatch("[0-9a-f]{32}", identity)
        and int(identity, 16)
        and groups
        and all(type(g) is int and 0 < g < 2**64 for g in groups)
        and len(set(groups)) == len(groups),
        "invalid voter membership",
    )
    require(root.resolve(strict=True) == root, "expected a physical voter root")
    checkpoint = root / "root_identity.checkpoint"
    require(stat.S_ISREG(checkpoint.lstat().st_mode), "expected a physical identity")
    validate_data_root(
        root, {checkpoint: file_generation(checkpoint.stat())}, {}, identity
    )
    session = root / "api-transaction-sessions"
    selected = {
        root / name: owner
        for name, owner in store_owners(backend, identity, sorted(groups)).items()
    }
    observed = voter_roster(root, groups, allow_history=history is not None)
    if roster is not None:
        roster.update(observed)
    for directory in selected:
        if directory.name == "change_journal":
            continue
        expected = {directory / "directory.key"}
        scope = directory
        if directory != session:
            expected.add(directory / "change_journal" / "directory.key")
            scope = directory.parent
            snapshot = directory_envelope_members(
                scope, track_payloads=True, table_group=True
            )
            if roster is not None:
                roster[directory] = snapshot[2][directory]
            if history is not None:
                generations = snapshot[2]
                held = retained_table_envelopes(backend, identity, {scope}, generations)
                expected.update(held)
                history.update({path.parent: owner for path, owner in held.items()})
                if history_pins is not None:
                    for path, generation in generations.items():
                        if path == scope:
                            continue
                        relative = path.relative_to(scope)
                        if relative.parts[0] != "table-db" or (
                            len(relative.parts) > 1
                            and relative.parts[1].startswith("frozen-archive-")
                        ):
                            history_pins[path] = generation
        else:
            snapshot = directory_envelope_members(directory)
        if snapshots is not None:
            snapshots[scope] = snapshot
        envelopes, required, _, _ = snapshot
        require(
            required <= envelopes and envelopes == expected,
            "unexpected directory envelope coverage",
        )
    return selected


def verify(binary, path, owner, keyring, allowed_ids):
    result = subprocess.run(
        [
            binary,
            "storage",
            "verify-directory-key",
            path / "directory.key",
            owner,
            keyring,
        ],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=30,
        check=True,
    )
    row = json.loads(result.stdout, object_pairs_hook=unique_fields)
    receipt = EnvelopeDependency.directory_receipt(row, owner=owner, path=path)
    require(receipt.key_reference in allowed_ids, "unexpected wrapping key")
    return row


def storage_controls(path, pins):
    # The authenticated mode is invariant under rewrap. A missing index can
    # select the UNLOGGED verifier but cannot establish the mode on its own.
    wal = path / "wal"
    try:
        info = wal.lstat()
    except FileNotFoundError:
        pins[wal] = None
        logged = False
    else:
        require(stat.S_ISDIR(info.st_mode), "invalid WAL directory")
        pins[wal] = file_generation(info)
        with os.scandir(wal) as entries:
            logged = next(entries, None) is not None
    if not logged:
        require(path.name != "api-transaction-sessions", "missing session WAL")
        pins[path / "wal.log"] = None
    marker = "wal_protection" if logged else "unlogged_protection"
    controls = {marker: path / "wal.protection"}
    if logged:
        current = wal / "index"
        try:
            pins[current] = recovery_generation(current)[1]
        except FileNotFoundError:
            raise InvalidRotation("unexpected WAL without current index") from None
        require(
            pins[current][2] == WAL_RECEIPTS["wal_current"][1],
            "invalid current WAL control",
        )
        controls["wal_current"] = current
    return {
        kind: (source, pin_inventory_file(source, pins[source], {})[1])
        for kind, source in controls.items()
    }


def primary_inventory(args, root, selected, entries, snapshots, controls, retained):
    """Export rotated stores and their pinned history with separate recovery profiles."""
    indexes = ReplicaIndexes.for_keyring(
        args.antfly,
        args.inventory_profile,
        args.successor,
        args.retained_vector_wal,
        args.retained_index_checkpoint,
    )
    if retained:
        indexes.add_keyring(args.retained_profile, args.retained_keyring)
    copies = []
    rows = {}

    def add_store(directory, owner, receipt, profile):
        name = str(directory.relative_to(root))
        row = dict(
            ref=f"{args.root_id}/{name}/directory.key",
            format="directory_key",
            path=str(directory / "directory.key"),
            owner=owner,
            sha256=receipt["sha256"],
            recovery_profile=profile,
        )
        copies.append(row)
        rows[directory] = row
        # Secondary discovery exports journal controls and both UNLOGGED
        # markers. Replay the other authenticated controls for mutable stores.
        mode = controls.get(directory, {})
        if directory.name != "change_journal" and "wal_current" in mode:
            for kind, (source, digest) in mode.items():
                copies.append(
                    dict(
                        ref=row["ref"] + "/" + str(source.relative_to(directory)),
                        format="directory_manifest_artifact",
                        path=str(source),
                        sha256=digest,
                        owner=owner,
                        recovery_profile=profile,
                        envelope=row["path"],
                        envelope_sha256=row["sha256"],
                        kind=kind,
                        manifest_id=0,
                        sequence=0,
                    )
                )

    for directory, owner in selected.items():
        receipt = entries[str(directory.relative_to(root))]
        add_store(directory, owner, receipt, args.inventory_profile)
    for directory, receipt in retained.items():
        add_store(
            directory,
            receipt["key_dependency"]["member"],
            receipt,
            args.retained_profile,
        )
    for envelopes, _, generations, _ in snapshots.values():
        # Partition by the physical walk. Nested archives have their own
        # keys and must take precedence over the enclosing live table.
        stores = {path.parent: rows.pop(path.parent) for path in sorted(envelopes)}
        primaries = {
            path: row
            for path, row in stores.items()
            if path.name not in ("change_journal", "api-transaction-sessions")
        }
        indexes.extend(copies, generations, primaries, envelopes=stores.values())
    require(not rows, "missing inventory snapshot for voter store")
    indexes.finish()
    manifest = dict(version=1, copies=copies)
    inventory(json.dumps(manifest))
    return manifest


def reconcile(args, root, fd):
    cli = pin_executable(args.antfly)
    args.antfly = cli[-1][0]
    pins = {}
    old, prior = read_ring(args.current, pins)
    new, successor = read_ring(args.successor, pins)
    require(
        old["id"] != new["id"] and prior[old["id"]] != successor[new["id"]],
        "expected distinct wrapping keys",
    )
    history = {} if args.retained_keyring else None
    history_pins = {}
    if history is not None:
        retained_ring, materials = read_ring(
            args.retained_keyring, pins, historical=True
        )
        # An identifier must mean the same key in every profile. Also reject
        # the inverse alias, which would make a retirement check ambiguous.
        live = prior | successor
        for key_id, material in materials.items():
            require(
                (key_id in live and live[key_id] == material)
                or (key_id not in live and material not in live.values()),
                "inconsistent retained key identity",
            )
        retained_ids = frozenset(materials)
        del materials, material, live
    del prior, successor
    # Reuse the coverage walk for index discovery. It pins all directory
    # entries, envelopes, enrollment markers and secondary index members.
    snapshots = {} if args.inventory_profile is not None else None
    # Pin the authority before targets validates it. A long index walk
    # must not silently adopt a different checkpoint after validation.
    checkpoint = root / "root_identity.checkpoint"
    pins[checkpoint] = recovery_generation(checkpoint)[1]
    roster = {}
    selected = targets(
        root,
        args.backend,
        args.root_id,
        args.group,
        snapshots=snapshots,
        roster=roster,
        history=history,
        history_pins=history_pins,
    )
    paths = {str(path.relative_to(root)): path for path in selected}
    for group in args.group:
        marker = root / f"group-{group}" / "table-directory-key.enrolled"
        pins[marker] = recovery_generation(marker)[1]
    for path in selected:
        marker = path / "wal.protection"
        pins[marker] = recovery_generation(marker)[1]
        require(pins[marker][2] == 64, "missing active WAL enrollment")
    controls = {path: storage_controls(path, pins) for path in selected}
    # The marker is stable across envelope replacement and WAL advancement.
    # Pin its authenticated mode across separate bounded invocations.
    storage_modes = {}
    for name, path in paths.items():
        marker = (
            "wal_protection"
            if "wal_current" in controls[path]
            else "unlogged_protection"
        )
        storage_modes[name] = dict(kind=marker, sha256=controls[path][marker][1])
    spec = dict(
        version=2,
        storage_modes=storage_modes,
        backend=args.backend,
        root_id=args.root_id,
        groups=sorted(args.group),
        current=old,
        successor=new,
    )
    retained = {}
    if history is not None:
        require(history, "no retained voter stores")
        for path, owner in history.items():
            envelope = path / "directory.key"
            _, digest = pin_inventory_file(envelope, history_pins[envelope], {})
            row = verify(args.antfly, path, owner, args.retained_keyring, retained_ids)
            require(row["sha256"] == digest, "retained receipt differs from disk")
            retained[path] = row
        spec.update(
            retained_keyring=retained_ring,
            retained_stores={
                str(path.relative_to(root)): row for path, row in retained.items()
            },
        )
    before = {}
    plan_digest = None
    if args.plan is not None:
        pins[args.plan] = recovery_generation(args.plan)[1]
        raw = args.plan.read_bytes()
        plan_digest = hashlib.sha256(raw).hexdigest()
        require(plan_digest == args.expect_plan_sha256, "unapproved voter plan")
        plan = json.loads(raw, object_pairs_hook=unique_fields)
        before = plan.pop("stores")
        require(
            plan == spec
            and type(plan["version"]) is int
            and before.keys() == paths.keys(),
            "changed voter plan",
        )

    def check():
        require(current_generations(cli), "rotation executable changed")
        # Native writers can create a generation lock on first use. Recheck
        # the roster on directory changes without walking every index file
        # for each envelope. Include groups with no enrolled table yet.
        if not roster_current(roster):
            fresh = {} if history is not None else None
            require(
                targets(
                    root,
                    args.backend,
                    args.root_id,
                    args.group,
                    roster=roster,
                    history=fresh,
                )
                == selected
                and fresh == history,
                "voter roster changed",
            )
        require(
            os.path.samestat(os.fstat(fd), root.lstat())
            and current_generations(pins.items())
            and roster_current(history_pins),
            "voter or rotation inputs changed",
        )

    def verified_successor(name):
        path = paths[name]
        owner = selected[path]
        row = verify(args.antfly, path, owner, args.successor, (new["id"],))
        EnvelopeDependency.directory_rotation(
            before[name],
            row,
            owner=owner,
            path=path,
            predecessor=old["id"],
            successor=new["id"],
        )
        denied = subprocess.run(
            [
                args.antfly,
                "storage",
                "verify-directory-key",
                path / "directory.key",
                owner,
                args.current,
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=30,
            check=False,
        )
        require(denied.returncode == 1, "predecessor rejection unverified")
        verify_denial_diagnostic(denied.stdout, denied.stderr, "storage", "Unavailable")
        return row

    entries = {}
    pending = []
    identities = set()

    def authenticate_controls(path, ring, envelope_digest):
        for kind, (source, digest) in controls[path].items():
            verify_directory_control(
                args.antfly,
                source,
                path / "directory.key",
                selected[path],
                ring,
                kind,
                digest,
                envelope_digest,
            )

    check()
    for name, path in paths.items():
        envelope = path / "directory.key"
        pins[envelope] = recovery_generation(envelope)[1]
        owner = selected[path]
        _, physical_digest = pin_inventory_file(envelope, pins[envelope], {})
        if args.plan is None or before[name]["sha256"] == physical_digest:
            row = verify(args.antfly, path, owner, args.current, (old["id"],))
            if args.plan is not None:
                require(row == before[name], "predecessor receipt changed")
            pending.append(name)
            ring = args.current
        else:
            row = verified_successor(name)
            ring = args.successor
        authenticate_controls(path, ring, physical_digest)
        require(row["sha256"] == physical_digest, "directory receipt differs from disk")
        require(row["store_id"] not in identities, "duplicate voter store")
        identities.add(row["store_id"])
        entries[name] = row
    for path in controls:
        if path.name == "change_journal":
            require(
                controls[path.parent].keys() == controls[path].keys(),
                "inconsistent table and journal WAL modes",
            )
    check()
    if args.plan is None:
        return dict(spec, stores=entries)
    # The approved predecessor receipts and the atomically replaced
    # envelopes are the recovery cursor. Never infer success from an
    # unavailable predecessor alone.
    for name in pending[: args.max_envelopes]:
        path = paths[name]
        owner = selected[path]
        check()
        subprocess.run(
            [
                args.antfly,
                "storage",
                "rewrap-directory-primary",
                path,
                owner,
                args.current,
                args.successor,
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=60,
            check=True,
        )
        # The replacement changes the primary directory timestamp. Check
        # its archive membership before accepting that one expected change.
        if path.name == "table-db":
            pin = file_generation(path.lstat())
            archives = {
                child
                for child in path.iterdir()
                if child.name.startswith("frozen-archive-") and child.is_dir()
            }
            require(
                archives == {store for store in retained if store.parent == path},
                "changed archive roster",
            )
            roster[path] = pin
        envelope = path / "directory.key"
        require(current_generations(cli), "rotation executable changed")
        pins[envelope] = recovery_generation(envelope)[1]
        row = verified_successor(name)
        _, physical_digest = pin_inventory_file(envelope, pins[envelope], {})
        require(row["sha256"] == physical_digest, "directory receipt differs from disk")
        authenticate_controls(path, args.successor, physical_digest)
        entries[name] = row
    remaining = pending[args.max_envelopes :]
    if snapshots is not None:
        require(not remaining, "unfinished primary rotation")
        manifest = primary_inventory(
            args, root, selected, entries, snapshots, controls, retained
        )
    current = {} if snapshots is not None else None
    fresh = {} if history is not None else None
    require(
        targets(
            root,
            args.backend,
            args.root_id,
            args.group,
            snapshots=current,
            history=fresh,
        )
        == selected
        and fresh == history,
        "voter layout changed",
    )
    check()
    if snapshots is not None:
        require(current == snapshots, "rotated directory changed during inventory")
        return manifest
    return dict(
        version=1,
        plan_sha256=plan_digest,
        stores=entries,
        pending=remaining,
        phase="rewrapping" if remaining else "rewrapped",
    )


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--antfly", default="antfly")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--backend", choices=("raft", "quepaxa"), required=True)
    parser.add_argument("--root-id", required=True)
    parser.add_argument("--group", action="append", type=int, required=True)
    parser.add_argument("--current", type=Path, required=True)
    parser.add_argument("--successor", type=Path, required=True)
    parser.add_argument(
        "--retained-keyring",
        type=Path,
        help="authenticate and preserve frozen history with this local read keyring",
    )
    parser.add_argument(
        "--retained-profile", help="inventory profile for frozen history"
    )
    parser.add_argument("--plan", type=Path)
    parser.add_argument(
        "--inventory-profile",
        help="inspect completed rotation and emit a retained-key inventory using this named profile",
    )
    ReplicaIndexes.add_retained_arguments(parser)
    parser.add_argument("--expect-plan-sha256")
    parser.add_argument(
        "--max-envelopes",
        type=int,
        default=0,
        help="maximum writes, default 0 for inspection only",
    )
    args = parser.parse_args(argv)
    require(
        (args.plan is None) == (args.expect_plan_sha256 is None)
        and 0 <= args.max_envelopes <= 128
        and (not args.max_envelopes or args.plan is not None),
        "expected a pinned plan for bounded execution",
    )
    require(
        (
            args.inventory_profile is None
            and not args.retained_vector_wal
            and not args.retained_index_checkpoint
        )
        or (
            args.inventory_profile and args.plan is not None and not args.max_envelopes
        ),
        "inventory requires read-only inspection of a pinned plan",
    )
    if args.retained_keyring and args.inventory_profile:
        require(
            args.retained_profile
            and args.retained_profile.strip()
            and args.retained_profile != args.inventory_profile,
            "expected distinct retained profile",
        )
    else:
        require(args.retained_profile is None, "unexpected retained profile")
    root = args.root.absolute()
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return reconcile(args, root, fd)
    finally:
        os.close(fd)


if __name__ == "__main__":
    try:
        print(json.dumps(run(), sort_keys=True, allow_nan=False))
    except (
        OSError,
        VerificationError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        subprocess.SubprocessError,
    ) as exc:
        reason = str(exc) if isinstance(exc, InvalidRotation) else type(exc).__name__
        if type(exc) is ValueError:
            for diagnostic in (
                "active vector WAL needs writer recovery",
                "retained WAL needs independent commit evidence",
                "missing vector checkpoint member",
            ):
                if str(exc).startswith(diagnostic + ":"):
                    reason = diagnostic
                    break
        if isinstance(exc, OSError):
            reason += f" errno={exc.errno}"
        print(f"Rotation check failed ({reason}).", file=sys.stderr)
        print(
            "Stopped voter rewrap unverified. Recheck the pinned plan and disk before resuming.",
            file=sys.stderr,
        )
        raise SystemExit(2)
