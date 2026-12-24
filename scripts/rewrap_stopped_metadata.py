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

"""Plan or resume offline rewrap of a stopped QuePaxa catalog or agent voter."""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

from recovery.authority import pin_executable, pin_file, read_bytes
from recovery.envelope_rotation import (
    InvalidRotation,
    authenticate_controls,
    storage_controls,
    read_ring,
    require,
    rewrap,
    verified_successor,
    verify,
)
from recovery.evidence import VerificationError, pin_inventory_file, unique_fields
from recovery.generations import current_generations
from recovery.quepaxa import catalog_targets, metadata_mount_digest
from recovery.retained_inventory import directory_envelope_members


def reconcile(args, root, fd):
    cli = pin_executable(args.antfly)
    binary = cli[-1][0]
    require(re.fullmatch("[0-9a-f]{32}", args.incarnation), "invalid incarnation")
    targets = catalog_targets(
        args.node, args.incarnation.encode().hex(), agent_group=args.agent_group
    )
    paths = {t.role: root / t.path / "directory.key" for t in targets}
    pins = dict(cli)
    rings = {}
    material = set()
    names = set()
    for role in paths:
        rings[role] = []
        for path in getattr(args, role):
            ring, keys = read_ring(path, pins)
            names.add(ring["id"])
            material.update(keys.values())
            rings[role].append(ring)
    require(
        len(material) == len(names) == 4,
        "expected independent role and generation keys",
    )
    spec = dict(
        version=1,
        root=str(root),
        device=os.fstat(fd).st_dev,
        inode=os.fstat(fd).st_ino,
        incarnation=args.incarnation,
        node=args.node,
        agent_group=args.agent_group,
        rings=rings,
    )
    before = {}
    if args.plan:
        plan_pins = pin_file(args.plan)
        pins.update(plan_pins)
        raw = read_bytes(plan_pins, limit=65536)
        require(
            hashlib.sha256(raw).hexdigest() == args.expect_plan_sha256,
            "unapproved metadata plan",
        )
        plan = json.loads(raw, object_pairs_hook=unique_fields)
        before = plan.pop("stores")
    require(
        all(not p.resolve(strict=True).is_relative_to(root) for p in pins),
        "keep inputs outside voter root",
    )

    def snapshot():
        require(
            os.path.samestat(os.fstat(fd), root.lstat())
            and current_generations(pins.items()),
            "rotation inputs changed",
        )
        envelopes, required, generations, snapshots = directory_envelope_members(
            root, track_payloads=True
        )
        require(
            envelopes == set(paths.values())
            and required <= envelopes
            and not snapshots,
            "unexpected metadata roster",
        )
        return generations

    generations = snapshot()
    spec["mount_sha256"] = metadata_mount_digest(root, generations)
    # Bind the stopped payload across invocations without reading the WAL.
    # Replacing an envelope also updates its parent directory's timestamps.
    parents = {path.parent for path in paths.values()}
    digest = hashlib.sha256()
    for path, generation in sorted(generations.items()):
        if path not in paths.values():
            digest.update(
                json.dumps(
                    [
                        str(path.relative_to(root)),
                        generation[:2] if path in parents else generation,
                    ]
                ).encode()
            )
    spec["payload_generation_sha256"] = digest.hexdigest()
    controls = {
        role: storage_controls(
            envelope.parent, pins, require_logged=True, metadata=True
        )
        for role, envelope in paths.items()
    }
    spec["wal_protection"] = {
        role: rows["wal_protection"][1] for role, rows in controls.items()
    }
    if args.plan:
        require(
            json.dumps(plan, sort_keys=True) == json.dumps(spec, sort_keys=True)
            and before.keys() == paths.keys(),
            "changed metadata plan",
        )
    entries = {}
    pending = []

    def inspect(target, changed):
        role = target.role
        envelope = paths[role]
        _, digest = pin_inventory_file(envelope, generations[envelope], {})
        current, successor = getattr(args, role)
        old, new = rings[role]
        if changed or (before and before[role]["sha256"] != digest):
            ring = successor
            row = verified_successor(
                binary,
                envelope.parent,
                target.owner,
                current,
                successor,
                old,
                new,
                before[role],
            )
        else:
            ring = current
            row = verify(binary, envelope.parent, target.owner, current, (old["id"],))
            require(not before or row == before[role], "changed predecessor receipt")
            pending.append(target)
        require(row["sha256"] == digest, "receipt differs from disk")
        authenticate_controls(
            binary, envelope.parent, target.owner, ring, digest, controls[role]
        )
        entries[role] = row

    for target in targets:
        inspect(target, False)
    require(
        len({row["store_id"] for row in entries.values()}) == 2,
        "duplicate metadata identity",
    )
    require(snapshot() == generations, "metadata changed during verification")
    if not args.plan:
        return dict(spec, stores=entries)
    if args.advance and pending:
        target = pending.pop(0)
        envelope = paths[target.role]
        rewrap(binary, envelope.parent, target.owner, *getattr(args, target.role))
        fresh = snapshot()
        # Atomic envelope replacement changes its parent directory timestamps.
        require(
            fresh.keys() == generations.keys()
            and all(
                fresh[path] == pin
                or path == envelope
                or (path == envelope.parent and fresh[path][:2] == pin[:2])
                for path, pin in generations.items()
            ),
            "metadata changed during rewrap",
        )
        generations = fresh
        inspect(target, True)
        require(snapshot() == generations, "metadata changed after rewrap")
    return dict(
        spec,
        plan_sha256=args.expect_plan_sha256,
        stores=entries,
        pending=[t.role for t in pending],
    )


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--antfly", required=True)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--incarnation", required=True)
    parser.add_argument("--node", type=int, required=True)
    parser.add_argument("--agent-group", type=int)
    for role in ("wal", "metadata"):
        parser.add_argument(
            "--" + role,
            type=Path,
            nargs=2,
            metavar=("CURRENT", "SUCCESSOR"),
            required=True,
        )
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--expect-plan-sha256")
    parser.add_argument(
        "--advance", action="store_true", help="rewrap at most one pending envelope"
    )
    args = parser.parse_args(argv)
    require(
        (args.plan is None) == (args.expect_plan_sha256 is None)
        and (args.plan or not args.advance),
        "advance requires a pinned plan",
    )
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
        raise SystemExit(f"metadata rotation failed: {reason}") from None
