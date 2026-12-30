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

"""Plan and resume snapshot envelope rotation for one stopped Raft data voter."""

import argparse
import os
from pathlib import Path

from collect_raft_snapshot_inventory import collect
from recovery.authority import pin_executable
from recovery.envelope_rotation import (
    raft_snapshot_command,
    read_ring,
    require,
    verify,
    storage_controls,
    authenticate_controls,
)
from recovery.evidence import (
    canonical_json_sha256,
    file_generation,
    pin_inventory_file,
    remaining_seconds,
)
from recovery.key_dependency import transfer_descriptors
from recovery.native import native_report
from recovery.raft_rotation import commitment, snapshot_receipt
from recovery.retained_bindings import match_raft_snapshot
from recovery.retained_inventory import directory_envelope_members
from recovery.staging import sync_directory
from recovery.stopped_rotation import (
    add_execution_limits,
    approved_plan,
    check_rotation_size,
    check_rotation_inputs,
    main,
    rotation_budget,
    run_locked,
    runtime_locks,
)


def reconcile(args, root, fd):
    cli = pin_executable(args.antfly)
    pins = dict(cli)
    rings = {}
    ids, material = set(), set()
    for name, path in zip(
        ("current", "successor", "transfer"),
        (*args.wal, args.transfer_keyring),
        strict=True,
    ):
        rings[name], keys = read_ring(path, pins, historical=name != "successor")
        require(
            ids.isdisjoint(keys) and material.isdisjoint(keys.values()),
            "expected independent rotation keys",
        )
        ids.update(keys)
        material.update(keys.values())
    original = approved_plan(args, pins, "Raft snapshot") if args.plan else None
    require(
        all(
            not p.resolve(strict=True).is_relative_to(root.resolve(strict=True))
            for p in pins
        ),
        "keep rotation inputs outside voter root",
    )

    digest_cache = {}

    def scan(*, sync_parents=(), installed=None):
        check_rotation_inputs(root, fd, pins)
        # The native rewrap command acquires this same lock during each
        # replacement. Release it between scans so the writer can enter.
        with runtime_locks([root / "quepaxa-replica.lock"], "Raft snapshot"):
            # The writer stages even retained names in snapshots/. A lost
            # reply may leave either directory unsynced. Confirm the rename
            # under the native lock before accepting the current inventory.
            base = root / "snapshots"
            for directory in (base / "retained", base):
                if directory in sync_parents:
                    sync_directory(directory)
            if installed is not None:
                # The native receipt authenticates the staged image. Bind the
                # installed name before touching another copy of this cut.
                target = Path(installed["path"])
                require(
                    target.parent.resolve(strict=True) == target.parent,
                    "voter changed during rotation",
                )
                generation = file_generation(target.lstat())
                _, digest = pin_inventory_file(target, generation, digest_cache)
                require(
                    digest == installed["sha256"], "snapshot changed during rotation"
                )
            _, _, observed, snapshot_files = directory_envelope_members(
                root, track_payloads=True
            )
            # Reject an oversized live/retained roster before hashing its files,
            # including any replacement recovered after an interrupted rename.
            check_rotation_size(observed[path] for path in snapshot_files)
            if installed is not None:
                require(
                    observed.get(target) == generation,
                    "snapshot changed during rotation",
                )
        check_rotation_inputs(root, fd, pins)
        return observed

    def inventory():
        return collect(
            [(root, args.owner, args.transfer_scope)], digest_cache=digest_cache
        )["copies"]

    def mount(generations):
        # Only snapshot names are replaced. Preserve directory identities while
        # allowing rename timestamps and retained hard-link counts to change.
        base = root / "snapshots"
        return canonical_json_sha256(
            {
                str(path.relative_to(root)): pin[:2]
                if path in (base, base / "retained")
                else pin
                for path, pin in generations.items()
                if not path.is_relative_to(base) or path in (base, base / "retained")
            }
        )

    generations = scan()
    rows = inventory()
    snapshots = {row["ref"]: row for row in rows if row["format"] == "raft_snapshot"}
    require(snapshots, "expected at least one protected snapshot")
    wal = root / "raft-log/state-wal"
    prior_ring = rings["current"]
    source = verify(
        cli[-1][0],
        wal,
        args.owner,
        args.wal[0],
        prior_ring.get("ids", [prior_ring["id"]]),
    )
    envelope = next(row for row in rows if row["format"] == "directory_key")
    require(source["sha256"] == envelope["sha256"], "changed WAL envelope")
    authenticate_controls(
        cli[-1][0],
        wal,
        args.owner,
        args.wal[0],
        source["sha256"],
        storage_controls(wal, pins, require_logged=True),
    )
    spec = dict(
        wal_receipt=source,
        version=1,
        root=str(root),
        device=os.fstat(fd).st_dev,
        inode=os.fstat(fd).st_ino,
        owner=args.owner,
        transfer_scope=args.transfer_scope,
        rings=rings,
        mount_sha256=mount(generations),
        wal=[row for row in rows if row["format"] != "raft_snapshot"],
    )
    before = {}
    if args.plan:
        before = original.pop("snapshots")
        require(
            original == dict(spec, pending=sorted(snapshots), plan_sha256=None)
            and before.keys() == snapshots.keys(),
            "changed Raft snapshot plan",
        )

    current, successor = args.wal

    # The voter owner, transfer scope and keyrings are fixed for this
    # invocation. A retained link may share its authenticated file with a
    # live name. Never reuse verification for a write or across invocations.
    verified = {}

    def inspect(row, installed, *, advance=False):
        path = Path(row["path"])
        generation = generations[path]
        identity = (generation, installed, row["index"], row["term"], row["sha256"])
        receipt = None if advance else verified.get(identity)
        if receipt is None:
            command = raft_snapshot_command(
                cli[-1][0],
                path,
                row,
                successor if installed else current,
                args.transfer_keyring,
                generation[2],
                successor=successor if advance else None,
            )
            receipt = native_report(
                command, remaining_seconds(rotation_budget().deadline)
            )
        match_raft_snapshot(row, receipt)
        transfer_descriptors(receipt, required=True)
        ring = rings["successor" if installed or advance else "current"]
        require(
            receipt["format"] == "raft_snapshot"
            and receipt["changed"] is advance
            and receipt["size_bytes"] == path.stat().st_size
            and receipt["wrapping_key_id"] in ring.get("ids", [ring["id"]])
            and (advance or receipt["sha256"] == row["sha256"]),
            "unexpected Raft snapshot receipt",
        )
        if not advance:
            verified[identity] = receipt
        return receipt

    # Preflight every name, including independently rewrapped hard links, before
    # authorizing a single write. Reconstruct progress from authenticated files.
    observed = {}
    pending = []
    for ref, row in sorted(snapshots.items()):
        installed = bool(before) and before[ref]["sha256"] != row["sha256"]
        receipt = inspect(row, installed)
        if before:
            require(
                commitment(receipt) == commitment(before[ref])
                if installed
                else snapshot_receipt(receipt) == snapshot_receipt(before[ref]),
                "snapshot differs from approved cut",
            )
        if not installed:
            pending.append(ref)
        observed[ref] = receipt
    # Even a verification-only retry can return a completed retirement
    # receipt. Confirm all observed successors before reporting progress
    # or authorizing the next name in a resumed batch.
    resumed = generations if len(pending) < len(snapshots) else ()
    require(scan(sync_parents=resumed) == generations, "voter changed during preflight")
    batch = pending[: args.batch_size] if args.advance else []
    for ref in batch:
        row = snapshots[ref]
        check_rotation_inputs(root, fd, pins)
        receipt = inspect(row, False, advance=True)
        require(
            commitment(receipt) == commitment(before[ref]),
            "rewrap changed snapshot identity",
        )
        row["sha256"] = receipt["sha256"]
        observed[ref] = dict(receipt, changed=False)
        fresh = scan(installed=row)
        target = Path(row["path"])
        # A successful rename changes the parent directories and ctime on
        # any other name of the old inode. Pin every unrelated file exactly.
        parents = {target.parent, root / "snapshots"}
        for path, generation in generations.items():
            if path == target:
                continue
            length = (
                2
                if path in parents
                else 4
                if generation[:2] == generations[target][:2]
                else 5
            )
            require(
                fresh.get(path, ())[:length] == generation[:length],
                "voter changed during rotation",
            )
        require(fresh.keys() == generations.keys(), "changed snapshot roster")
        generations = fresh
    pending = pending[len(batch) :]
    if batch:
        require(
            inventory() == rows
            and scan(sync_parents=generations if not pending else ()) == generations,
            "voter changed during rotation",
        )
    return dict(
        spec, snapshots=observed, pending=pending, plan_sha256=args.expect_plan_sha256
    )


def run(argv=None, *, encoded=False):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--antfly", required=True)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--owner", required=True)
    parser.add_argument(
        "--wal", type=Path, nargs=2, metavar=("CURRENT", "SUCCESSOR"), required=True
    )
    parser.add_argument("--transfer-keyring", type=Path, required=True)
    parser.add_argument("--transfer-scope", required=True)
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--expect-plan-sha256")
    parser.add_argument(
        "--advance", action="store_true", help="rotate a bounded batch of pending names"
    )
    parser.add_argument(
        "--batch-size", type=int, default=1, help="names per advance (1 to 128)"
    )
    add_execution_limits(parser)
    args = parser.parse_args(argv)
    require(1 <= args.batch_size <= 128, "invalid snapshot batch size")
    return run_locked(args, reconcile, encoded=encoded)


if __name__ == "__main__":
    main(run, "Raft snapshot")
