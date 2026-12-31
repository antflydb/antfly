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

"""Rotate QuePaxa data WAL and apply-store envelopes on one stopped voter."""

import os
from pathlib import Path
from dataclasses import asdict
from recovery.native import native_report
from recovery.operation_control import MAX_BYTES
from recovery.replica_directories import DATA_JOBS
from recovery.quepaxa_compaction import verify_compaction
from recovery.quepaxa_inventory import select_data_wals, generation_fields
from recovery.retained_inventory import (
    directory_envelope_members,
    retained_table_envelopes,
)
from recovery.envelope_rotation import (
    require,
    rewrap,
    storage_controls,
    require_paired_wal_modes,
)
from recovery.stopped_rotation import (
    main,
    reconcile_logged,
    rotation_budget,
    rotation_parser,
    run_locked,
    runtime_locks,
)
from recovery.evidence import (
    mutable_table_primary,
    validate_data_root,
    pin_inventory_file,
)
from recovery.quepaxa import Shard, consensus_mount_digest, data_directories


def reconcile(args, root, fd):
    shards = [Shard(*row) for row in sorted(args.shard)]
    directories = data_directories(
        args.node, args.incarnation.encode().hex(), args.root_id, shards
    )
    # Genesis holds this lock on the epoch directory even when a
    # compaction selector redirects the WAL into a generation below it.
    locks = [
        (root / t.path).parent / "quepaxa-replica.lock"
        for t in directories
        if t.role == "wal"
    ]
    with runtime_locks(locks, "consensus") as check_locks:
        return rotate_locked(args, root, fd, shards, directories, check_locks)


def rotate_locked(args, root, fd, shards, directories, check_locks):
    _, _, original, _ = directory_envelope_members(root, track_payloads=True)
    scope = os.environ.get("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE")
    labeled = [(t.path, t, None) for t in directories]
    selected = select_data_wals(root, labeled, original, scope)
    directories = [t for _, t, _ in labeled]
    targets = {t.path: t for t in directories if t.role in {"wal", "data"}}
    expected = {root / t.path / "directory.key" for t in directories}
    if root / DATA_JOBS in original:
        # Like sessions, the issuer lives under the unchanged primary ring.
        expected.add(root / DATA_JOBS / "directory.key")
    spec = dict(root_id=args.root_id, shards=[asdict(shard) for shard in shards])

    # A frozen table is independent of the consensus keyrings. Bind its
    # physical envelope without opening it with a WAL or projection key.
    groups = {root / f"group-{shard.group}" for shard in shards}
    retained = retained_table_envelopes("quepaxa", args.root_id, groups, original)
    control_pins = {}
    if retained:
        cache = {}
        frozen = {}
        controls = {}
        for path, owner in retained.items():
            name = str(path.parent.relative_to(root))
            require(".restore-stage-" not in name, "unsettled table exchange")
            frozen[name] = dict(
                owner=owner, sha256=pin_inventory_file(path, original[path], cache)[1]
            )
            store = path.parent
            if mutable_table_primary(store) or store.name == "change_journal":
                # The fleet audit authenticates these with the table keyring.
                # Pin the bytes here without loading table keys into consensus.
                pins = {}
                rows = storage_controls(store, pins)
                require(
                    all(original.get(p) == pin for p, pin in pins.items()),
                    "changed frozen WAL controls",
                )
                control_pins.update(pins)
                controls[store] = rows
        if controls:
            require_paired_wal_modes(controls)
            spec["retained_wal_controls"] = {
                str(store.relative_to(root)): {
                    kind: digest for kind, (_, digest) in rows.items()
                }
                for store, rows in controls.items()
            }
        spec["retained_primary"] = frozen
        expected.update(retained)

    def audit_transfers(binary, generations, pins, spec):
        require(generations == original, "changed consensus generation")
        keyring = Path(os.environ["ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"])
        require(
            not keyring.resolve(strict=True).is_relative_to(root),
            "keep transfer keyring outside voter root",
        )
        budget = rotation_budget()
        remaining = budget.max_bytes
        charged = set()
        receipts = {}
        for name, generation in selected.items():
            budget.check()
            target = targets[name]
            envelope = root / name / "directory.key"
            copy = dict(
                owner=target.owner,
                path=str(envelope),
                **generation_fields(target, generation, scope, generations, {}),
            )
            observed = []
            receipts[name] = verify_compaction(
                copy,
                binary,
                envelope,
                observed,
                budget.deadline,
                native_report,
                # Leave the native input cap in force when the operator
                # has not specified a tighter lifecycle budget.
                max_input_bytes=remaining if budget.max_bytes < MAX_BYTES else None,
            )
            for path, pin in observed:
                if path.is_relative_to(root):
                    require(generations.get(path) == pin, "changed voter file")
                    if path not in charged:
                        charged.add(path)
                        remaining -= pin[2]
                else:
                    require(
                        pins.setdefault(path, pin) == pin, "changed transfer keyring"
                    )
        spec["compactions"] = receipts
        return charged

    def inspect_mount(root, generations, envelopes):
        validate_data_root(root, generations, {}, args.root_id)
        require(
            all(generations.get(p) == original[p] for p in retained),
            "changed frozen envelope",
        )
        require(
            all(generations.get(p) == pin for p, pin in control_pins.items()),
            "changed frozen WAL controls",
        )
        require(envelopes == expected, "unexpected consensus voter roster")
        return consensus_mount_digest(root, generations, targets)

    return reconcile_logged(
        args,
        root,
        fd,
        targets=targets,
        spec=spec,
        inspect_mount=inspect_mount,
        rewrap=rewrap,
        check_locks=check_locks,
        family="consensus",
        packages=[item.snapshot for item in selected.values()],
        audit_transfers=audit_transfers if selected else None,
    )


def run(argv=None, *, encoded=False):
    parser = rotation_parser(__doc__, "data")
    parser.add_argument("--root-id", required=True)
    parser.add_argument(
        "--shard",
        nargs=3,
        type=int,
        metavar=("GROUP", "APPLICATION", "EPOCH"),
        action="append",
        required=True,
    )
    return run_locked(parser.parse_args(argv), reconcile, encoded=encoded)


if __name__ == "__main__":
    main(run, "consensus")
