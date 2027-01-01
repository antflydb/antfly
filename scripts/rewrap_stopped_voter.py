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
import os
import json
import re
import stat
import subprocess
import sys
from itertools import islice
from pathlib import Path

from collect_vector_inventory import ReplicaIndexes
from recovery.authority import pin_executable
from recovery.managed_generations import require_idle
from recovery import lifecycle, operation_control
from recovery.lifecycle import check_deadline
from recovery.replica_directories import DATA_JOBS, jobs_present
from recovery.metadata_auth import AuthMount, collect_mount, declared_data_auth
from recovery.stopped_rotation import (
    add_execution_limits,
    check_rotation_size,
    approved_plan,
    check_rotation_inputs,
    with_voter_root,
)
from recovery.envelope_rotation import (
    InvalidRotation,
    authenticate_controls,
    replica_table_store,
    require_paired_wal_modes,
    inspect_rotation,
    standalone_control_inventory,
    storage_controls,
    read_ring,
    require,
    verify,
    rewrap,
)
from recovery.evidence import (
    VerificationError,
    file_generation,
    pin_inventory_file,
    validate_data_root,
)
from recovery.generations import current_generations, recovery_generation
from recovery.index_controls import require_settled_index_publication
from recovery.retained_inventory import (
    RESTORE_SOURCE,
    directory_envelope_members,
    inventory,
    retained_table_envelopes,
)
from recovery.voter_rotation import store_owners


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


def pin_restore_release(member, generations):
    # releaseSourceAt publishes only a scope tombstone at each of the
    # decoder and materialization paths. Old trees must have finished GC.
    name, sep, suffix = member.name.partition(".antfly-generation")
    match = RESTORE_SOURCE.fullmatch(name)
    require(match, "separate staged or invalid restore generation")
    info = member.lstat()
    generations[member] = file_generation(info)
    if not sep:
        marker = member / "restore-source.released"
        require(
            stat.S_ISDIR(info.st_mode)
            and list(islice(member.iterdir(), 2)) == [marker],
            "unreleased restore source",
        )
        info = marker.lstat()
        generations[marker] = file_generation(info)
        require(
            stat.S_ISREG(info.st_mode)
            and info.st_size == 32
            and pin_inventory_file(marker, generations[marker], {})[0]
            == bytes.fromhex(match[1]),
            "invalid restore release scope",
        )
    elif suffix == "-cleanup-v1":
        require(
            stat.S_ISDIR(info.st_mode) and not any(member.iterdir()),
            "unresolved restore generation cleanup",
        )
    else:
        require(
            suffix in (".lock", "-prepare.lock")
            and stat.S_ISREG(info.st_mode)
            and info.st_size == 0,
            "invalid restore generation control",
        )
    return member.with_name(name.removesuffix(".materializing"))


def voter_roster(root, groups, *, allow_history=False):
    # Enumerate explicitly so a failed directory read cannot silently
    # remove a group from the inventory. A publication lock is metadata,
    # while other table siblings may be independent retained generations.
    generations = {root: file_generation(root.lstat())}
    tables_expected = {root / f"group-{group}" for group in groups}
    enrolled = set()
    tables = set()
    releases = set()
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
            elif member.name.startswith("table-db.restore-source-"):
                require(directory in tables_expected, "unexpected restore group")
                releases.add(pin_restore_release(member, generations))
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
    for source in releases:
        require(
            source in generations
            and source.with_name(source.name + ".materializing") in generations,
            "incomplete restore release",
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
    observed = voter_roster(root, groups, allow_history=history is not None)
    selected = {
        root / name: owner
        for name, owner in store_owners(
            backend,
            identity,
            sorted(groups),
            include_jobs=jobs_present(root, DATA_JOBS),
        ).items()
    }
    if roster is not None:
        roster.update(observed)
    for directory in selected:
        if directory.name == "change_journal":
            continue
        expected = {directory / "directory.key"}
        scope = directory
        table_group = directory.name not in ("api-transaction-sessions", DATA_JOBS)
        if table_group:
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
        envelopes, required, generations, _ = snapshot
        require(
            required <= envelopes and envelopes == expected,
            "unexpected directory envelope coverage",
        )
        if table_group:
            # Reuse this group's pinned walk before planning or resuming any
            # writes. Full inventory still requires the verified successor.
            primaries = {
                key.parent for key in envelopes if key.parent.name != "change_journal"
            }
            for path in generations:
                require_settled_index_publication(path, primaries)
    return selected


def primary_inventory(
    args,
    root,
    selected,
    entries,
    snapshots,
    controls,
    retained,
    auth=None,
    independent=None,
):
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
        copies.extend(standalone_control_inventory(row, controls))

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
            if path.name
            not in ("change_journal", "api-transaction-sessions", DATA_JOBS)
        }
        indexes.extend(
            copies,
            generations,
            primaries,
            envelopes=stores.values(),
            authenticated_controls=controls,
        )
    require(not rows, "missing inventory snapshot for voter store")
    if auth is not None:
        receipt = independent if independent is not None else entries["auth"]
        account = dict(
            ref=f"{args.root_id}/auth/directory.key",
            format="directory_key",
            path=str(auth.root / "directory.key"),
            owner=auth.owner,
            sha256=receipt["sha256"],
            recovery_profile=args.auth_profile
            if independent is not None
            else args.inventory_profile,
        )
        copies.append(account)
        copies.extend(standalone_control_inventory(account, controls))
    indexes.finish()
    manifest = dict(version=1, copies=copies)
    inventory(json.dumps(manifest))
    return manifest


def reconcile(args, root, fd):
    pins = {}
    selected = declared_data_auth(root, args, pins)
    if selected is None:
        return rotate_locked(args, root, fd, pins)

    def with_auth(_, account, handle):
        mount = AuthMount.capture(
            account,
            os.fstat(handle),
            "auth" if args.independent_auth_root else "primary",
        )
        mount.check_publication(pins)
        mount.validate(pins)
        # Rewrap replaces directory.key. Hold the root inode with the second
        # lock, and pin the identity and parent independently across each step.
        pins.pop(account)
        return rotate_locked(args, root, fd, pins, mount)

    return with_voter_root(argparse.Namespace(root=selected), with_auth)


def rotate_locked(args, root, fd, pins, auth=None):
    # The operation controller owns the quorum lease. Check it under the
    # same root lock as discovery, each replacement and the final receipt.
    check_current = getattr(args, "check_current", None)
    deadline = getattr(args, "deadline", None)
    memory_bytes = getattr(args, "memory_bytes", None)
    if check_current is not None:
        check_current()
    cli = pin_executable(args.antfly)
    args.antfly = cli[-1][0]
    authority = {}
    old, prior = read_ring(args.current, authority)
    new, successor = read_ring(args.successor, authority)
    require(
        old["id"] != new["id"] and prior[old["id"]] != successor[new["id"]],
        "expected distinct wrapping keys",
    )
    auth_keys = {}
    separate = auth is not None and auth.role == "auth"
    if separate:
        auth_ring, auth_keys = read_ring(args.auth_keyring, authority)
        require(
            not auth_keys.keys() & (prior | successor).keys()
            and not set(auth_keys.values()) & set((prior | successor).values()),
            "independent auth must use a separate key",
        )
    history = {} if args.retained_keyring else None
    history_pins = {}
    if history is not None:
        retained_ring, materials = read_ring(
            args.retained_keyring, authority, historical=True
        )
        # An identifier must mean the same key in every profile. Also reject
        # the inverse alias, which would make a retirement check ambiguous.
        live = prior | successor | auth_keys
        for key_id, material in materials.items():
            require(
                (key_id in live and live[key_id] == material)
                or (key_id not in live and material not in live.values()),
                "inconsistent retained key identity",
            )
        retained_ids = frozenset(materials)
        del materials, material, live
    del prior, successor, auth_keys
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
    controls = {
        path: storage_controls(
            path,
            pins,
            require_logged=path.name in ("api-transaction-sessions", DATA_JOBS),
        )
        for path in selected
    }
    if auth is not None:
        _, snapshot = collect_mount(auth.root)
        auth.validate(snapshot[2])
        writer = auth.root / "writer.lock"
        if writer in snapshot[2]:
            require_idle(writer, snapshot[2][writer])
        # The stopped account database has no index sidecars. Hold its
        # complete file set during this batch, excluding the envelope and
        # the parent timestamp changed by an authorized atomic rename.
        for file, generation in snapshot[2].items():
            if file not in (auth.root, auth.root / "directory.key"):
                require(
                    pins.setdefault(file, generation) == generation, "data auth changed"
                )
        controls[auth.root] = storage_controls(auth.root, pins, require_logged=True)
        if not separate:
            paths["auth"] = auth.root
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
    independent = None
    if auth is not None:
        spec["auth"] = auth.document()
        if separate:
            # Failed primary probes cannot attest a readable account database.
            digest = auth.verify_independent(
                args.antfly,
                (args.current, args.successor),
                pins,
                family="data",
                deadline=deadline,
                memory_bytes=memory_bytes,
            )
            independent = verify(
                args.antfly,
                auth.root,
                auth.owner,
                args.auth_keyring,
                (auth_ring["id"],),
                deadline=deadline,
                memory_bytes=memory_bytes,
            )
            require(
                independent["sha256"] == digest, "changed independent auth envelope"
            )
            authenticate_controls(
                args.antfly,
                auth.root,
                auth.owner,
                args.auth_keyring,
                digest,
                controls[auth.root],
                deadline=deadline,
                memory_bytes=memory_bytes,
            )
            auth.verify(
                args.antfly,
                args.auth_keyring,
                independent,
                deadline=deadline,
                memory_bytes=memory_bytes,
            )
            spec["independent_auth"] = dict(
                keyring=auth_ring,
                profile=args.auth_profile,
                receipt=independent,
                wal_protection=controls[auth.root]["wal_protection"][1],
            )
    retained = {}
    if history is not None:
        require(history, "no retained voter stores")
        retained_controls = {}
        for path, owner in history.items():
            check_deadline(deadline)
            envelope = path / "directory.key"
            _, digest = pin_inventory_file(envelope, history_pins[envelope], {})
            row = verify(
                args.antfly,
                path,
                owner,
                args.retained_keyring,
                retained_ids,
                deadline=deadline,
                memory_bytes=memory_bytes,
            )
            require(row["sha256"] == digest, "retained receipt differs from disk")
            retained[path] = row
            if replica_table_store(path) or path.name == "change_journal":
                # Frozen imports still own a primary WAL and separate journal.
                # Unlike active heads, these must stay fixed between batches.
                controls[path] = storage_controls(path, pins)
                authenticate_controls(
                    args.antfly,
                    path,
                    owner,
                    args.retained_keyring,
                    digest,
                    controls[path],
                    deadline=deadline,
                    memory_bytes=memory_bytes,
                )
                retained_controls[str(path.relative_to(root))] = {
                    kind: pin for kind, (_, pin) in controls[path].items()
                }
        spec.update(
            retained_wal_controls=retained_controls,
            retained_keyring=retained_ring,
            retained_stores={
                str(path.relative_to(root)): row for path, row in retained.items()
            },
        )
    before = {}
    if args.plan is not None:
        # The standalone tool accepts arbitrarily large retained inventories.
        # A managed turn is bounded by its approved metadata budget.
        plan = approved_plan(
            args, authority, "voter", limit=getattr(args, "plan_limit", None)
        )
        before = plan.pop("stores")
        require(
            plan == spec
            and type(plan["version"]) is int
            and before.keys() == paths.keys()
            and all(isinstance(receipt, dict) for receipt in before.values()),
            "changed voter plan",
        )

    if auth is not None:
        require(
            all(
                not p.resolve(strict=True).is_relative_to(auth.root)
                for p in (*authority, *(file for file, _ in cli))
            ),
            "keep rotation inputs outside data auth",
        )

    def check():
        if check_current is not None:
            check_current()
        if auth is not None:
            current_mount = {}
            auth.check_publication(current_mount)
            auth.validate(current_mount)
            require(
                declared_data_auth(root, args, {}) == auth.root,
                "data auth mount changed",
            )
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
            current_generations(pins.items()) and roster_current(history_pins),
            "voter or rotation inputs changed",
        )
        require(current_generations(cli), "rotation executable changed")
        check_rotation_inputs(root, fd, authority)
        check_deadline(deadline)

    entries = {}
    pending = []
    identities = {independent["store_id"]} if independent else set()

    def inspect(name, *, after_write=False):
        check_deadline(deadline)
        path = paths[name]
        envelope = path / "directory.key"
        if after_write:
            pins[envelope] = recovery_generation(envelope)[1]
        row, needs_rewrap = inspect_rotation(
            args.antfly,
            path,
            auth.owner if name == "auth" else selected[path],
            pins[envelope],
            controls[path],
            args.current,
            args.successor,
            old,
            new,
            before[name] if args.plan is not None else None,
            after_write=after_write,
            deadline=deadline,
            memory_bytes=memory_bytes,
        )
        if name == "auth":
            auth.verify(
                args.antfly,
                args.current if needs_rewrap else args.successor,
                row,
                deadline=deadline,
                memory_bytes=memory_bytes,
            )
        if needs_rewrap:
            pending.append(name)
        return row

    for path in paths.values():
        envelope = path / "directory.key"
        pins[envelope] = recovery_generation(envelope)[1]
    check_rotation_size(pins[path / "directory.key"] for path in paths.values())
    check()
    for name in paths:
        row = inspect(name)
        require(row["store_id"] not in identities, "duplicate voter store")
        identities.add(row["store_id"])
        entries[name] = row
    require_paired_wal_modes(controls)
    check_rotation_size(
        (pins[p / "directory.key"] for p in paths.values()),
        growth=max(0, len(new["id"].encode()) - len(old["id"].encode())) * len(pending),
    )
    check()
    if args.plan is None:
        return dict(spec, stores=entries)
    if admit_batch := getattr(args, "admit_batch", None):
        # A committed batch may have lost its acknowledgement. Let the
        # controller reconcile that prefix without writing the next one.
        limit = admit_batch(entries, pending)
        require(
            type(limit) is int and 0 <= limit <= args.max_envelopes,
            "unexpected voter batch size",
        )
        args.max_envelopes = limit
    # The approved predecessor receipts and the atomically replaced
    # envelopes are the recovery cursor. Never infer success from an
    # unavailable predecessor alone.
    for name in pending[: args.max_envelopes]:
        path = paths[name]
        owner = auth.owner if name == "auth" else selected[path]
        check()
        # The roster or keyring walk may have exhausted the observation
        # taken at the start of check(). Never renew it inside this batch.
        if before_rewrap := getattr(args, "before_rewrap", None):
            before_rewrap()
        rewrap(
            args.antfly, path, owner, args.current, args.successor, deadline=deadline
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
        require(current_generations(cli), "rotation executable changed")
        entries[name] = inspect(name, after_write=True)
    if args.max_envelopes:
        check_rotation_size(pins[p / "directory.key"] for p in paths.values())
    remaining = pending[args.max_envelopes :]
    if snapshots is not None:
        require(not remaining, "unfinished primary rotation")
        manifest = primary_inventory(
            args,
            root,
            selected,
            entries,
            snapshots,
            controls,
            retained,
            auth,
            independent,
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
    if auth is not None:
        _, final_layout = collect_mount(auth.root)
        auth.validate(final_layout[2])
        expected = snapshot[2].keys()
        if writer in final_layout[2]:
            # rewrapClosedDirectoryKeyTo takes the native root writer lease.
            # A restored account store may acquire that empty file on first use.
            if writer not in expected and "auth" in pending[: args.max_envelopes]:
                info = writer.lstat()
                require(
                    info.st_size == 0 and info.st_nlink == 1,
                    "invalid new data auth lock",
                )
                expected = expected | {writer}
                pins[writer] = final_layout[2][writer]
            require_idle(writer, final_layout[2][writer])
        require(final_layout[2].keys() == expected, "changed data auth layout")
    check()
    if snapshots is not None:
        require(current == snapshots, "rotated directory changed during inventory")
        return manifest
    return dict(
        version=1,
        plan_sha256=args.expect_plan_sha256,
        stores=entries,
        pending=remaining,
        phase="rewrapping" if remaining else "rewrapped",
    )


def run(
    argv=None,
    *,
    check_current=None,
    admit_batch=None,
    before_rewrap=None,
    deadline=None,
    memory_bytes=None,
    plan_limit=None,
    locked_root=None,
    encoded=False,
):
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
    account = parser.add_mutually_exclusive_group()
    account.add_argument(
        "--auth-root", type=Path, help="account store using this primary keyring"
    )
    account.add_argument(
        "--independent-auth-root",
        type=Path,
        help="separately keyed account store to preserve",
    )
    parser.add_argument(
        "--auth-keyring", type=Path, help="independent account read keyring"
    )
    parser.add_argument("--auth-profile", help="independent account recovery profile")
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
    add_execution_limits(parser)
    args = parser.parse_args(argv)
    local_deadline = lifecycle.operation_deadline(args)
    if local_deadline is not None:
        deadline = local_deadline if deadline is None else min(deadline, local_deadline)
    with operation_control.offline(
        args, deadline=deadline, memory_bytes=memory_bytes
    ) as budget:
        args.check_current = check_current
        args.admit_batch = admit_batch
        args.before_rewrap = before_rewrap
        args.deadline = deadline
        args.memory_bytes = budget.memory_bytes
        args.plan_limit = plan_limit
        require(args.max_envelopes <= budget.max_rows, "rotation exceeds row limit")
        report = _run(args, locked_root)
        return operation_control.encode_report(report) if encoded else report


def _run(args, locked_root):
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
    if locked_root is not None:
        # A detached-copy turn keeps this same descriptor locked across the
        # stopped batch and the independent retained-inventory verifier.
        import fcntl

        root, fd = locked_root
        require(
            root == args.root.absolute()
            and os.path.samestat(os.fstat(fd), root.lstat()),
            "changed stopped voter lease",
        )
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return reconcile(args, root, fd)
    return with_voter_root(args, reconcile)


if __name__ == "__main__":
    try:
        print(run(encoded=True))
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
                "unfinished vector publication",
                "unfinished secondary index publication",
            ):
                if str(exc).startswith(diagnostic + ":"):
                    reason = diagnostic
                    # Identify the affected shard without disclosing absolute
                    # paths, index names, request keys or ring locations.
                    group = re.search(r"/group-([0-9]{1,20})/table-db/", str(exc))
                    if group:
                        reason += " for group " + group[1]
                    break
        if isinstance(exc, OSError):
            reason += f" errno={exc.errno}"
        print(f"Rotation check failed ({reason}).", file=sys.stderr)
        print(
            "Stopped voter rewrap unverified. Recheck the pinned plan and disk before resuming.",
            file=sys.stderr,
        )
        raise SystemExit(2)
