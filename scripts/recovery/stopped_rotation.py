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

"""Resumable rotation of logged envelopes on one stopped voter."""

import argparse
from contextlib import ExitStack, contextmanager
import fcntl
import hashlib
import json
import os
import re
import stat
from pathlib import Path
import subprocess

from . import lifecycle, operation_control
from .authority import pin_executable, pin_file, read_bytes
from .envelope_rotation import (
    InvalidRotation,
    inspect_rotation,
    storage_controls,
    read_ring,
    require,
)
from .evidence import VerificationError, unique_fields
from .generations import current_generations
from .retained_inventory import directory_envelope_members
from .quepaxa_journals import check_result_journals, require_transfer_coverage


def rotation_budget():
    budget = operation_control.current()
    require(budget is not None, "stopped rotation requires an admitted turn")
    budget.check()
    return budget


def check_rotation_inputs(root, fd, pins):
    """An inventory walk can outlast the mounted approval or keyrings."""
    budget = rotation_budget()
    require(
        os.path.samestat(os.fstat(fd), root.lstat())
        and current_generations(pins.items()),
        "rotation inputs changed",
    )
    budget.check()


def check_rotation_size(generations, *, growth=0):
    """Account once for each independently opened envelope or snapshot name."""
    budget = rotation_budget()
    left = budget.max_bytes - growth
    for count, pin in enumerate(generations, 1):
        left -= pin[2]
        require(left >= 0, "rotation exceeds byte limit")
        require(
            count <= budget.memory_bytes // 2048,
            "rotation inventory exceeds memory limit",
        )
    budget.check()


def approved_plan(args, pins, family, *, limit=16 * 1024 * 1024):
    plan_pins = pin_file(args.plan)
    pins.update(plan_pins)
    raw = read_bytes(plan_pins, limit=limit)
    require(
        hashlib.sha256(raw).hexdigest() == args.expect_plan_sha256,
        f"unapproved {family} plan",
    )
    return json.loads(raw, object_pairs_hook=unique_fields)


def reconcile_logged(
    args,
    root,
    fd,
    *,
    targets,
    spec,
    inspect_mount,
    check_locks,
    rewrap,
    family,
    packages=(),
    audit_transfers=None,
    companion=None,
    independent_auth=None,
):
    cli = pin_executable(args.antfly)
    binary = cli[-1][0]
    require(re.fullmatch("[0-9a-f]{32}", args.incarnation), "invalid incarnation")
    paths = {name: root / t.path / "directory.key" for name, t in targets.items()}
    pins = dict(cli)
    rings = {}
    material = set()
    names = set()
    roles = {t.role for t in targets.values()}
    for role in sorted(roles):
        rings[role] = []
        for path in getattr(args, role):
            ring, keys = read_ring(path, pins)
            names.add(ring["id"])
            material.update(keys.values())
            rings[role].append(ring)
    require(
        len(material) == len(names) == 2 * len(roles),
        "expected independent role and generation keys",
    )
    spec = dict(
        **spec,
        version=1,
        root=str(root),
        device=os.fstat(fd).st_dev,
        inode=os.fstat(fd).st_ino,
        incarnation=args.incarnation,
        node=args.node,
        rings=rings,
    )
    before = {}
    if args.plan:
        plan = approved_plan(args, pins, family)
        before = plan.pop("stores")
    roots = (root,) if companion is None else (root, companion.root)
    inputs = roots if independent_auth is None else (*roots, independent_auth.root)
    require(
        all(not p.resolve(strict=True).is_relative_to(r) for p in pins for r in inputs),
        "keep inputs outside voter root",
    )

    if independent_auth is not None:
        spec["independent_auth_sha256"] = independent_auth.verify_independent(
            binary, args.metadata, pins
        )

    def snapshot():
        check_rotation_inputs(root, fd, pins)
        generations = {}
        envelopes = set()
        for directory in roots:
            found, required, observed, snapshots = directory_envelope_members(
                directory, track_payloads=True
            )
            require(
                required <= found,
                f"incomplete voter storage (missing envelope count {len(required - found)})",
            )
            require(
                not snapshots,
                f"unexpected voter storage (snapshot entry count {len(snapshots)})",
            )
            generations.update(observed)
            envelopes.update(found)
        if companion is not None:
            companion.validate(generations)
        require_transfer_coverage(generations, packages)
        if family == "consensus":
            check_result_journals(root, generations, targets.values())
        mount = inspect_mount(root, generations, envelopes)
        check_locks()
        check_rotation_inputs(root, fd, pins)
        if "mount_sha256" in spec:
            require(mount == spec["mount_sha256"], "rotation mount changed")
        else:
            spec["mount_sha256"] = mount
        return generations

    generations = snapshot()
    # A selected QuePaxa generation includes its envelope. Charge the union
    # once, including any journal or selector opened by the cold verifier.
    charged = set(paths.values()).union(packages)
    check_rotation_size(generations[path] for path in charged)
    if audit_transfers:
        charged.update(audit_transfers(binary, generations, pins, spec))
        check_rotation_size(generations[path] for path in charged)
        require(
            all(not p.resolve(strict=True).is_relative_to(root) for p in pins),
            "keep recovery inputs outside voter root",
        )
        require(snapshot() == generations, "changed transfer inputs")
    # Bind the stopped payload across invocations without reading the WAL.
    # Replacing an envelope also updates its parent directory's timestamps.
    target_envelopes = set(paths.values())
    parents = {path.parent for path in target_envelopes}
    digest = hashlib.sha256()
    for path, generation in sorted(generations.items()):
        if path not in target_envelopes:
            digest.update(
                json.dumps(
                    [
                        str(path.relative_to(root))
                        if path.is_relative_to(root)
                        else str(path),
                        generation[:2] if path in parents else generation,
                    ]
                ).encode()
            )
    spec["payload_generation_sha256"] = digest.hexdigest()
    controls = {
        role: storage_controls(envelope.parent, pins, require_logged=True)
        for role, envelope in paths.items()
    }
    spec["wal_protection"] = {
        role: rows["wal_protection"][1] for role, rows in controls.items()
    }
    if args.plan:
        require(
            json.dumps(plan, sort_keys=True) == json.dumps(spec, sort_keys=True)
            and before.keys() == paths.keys()
            and all(isinstance(receipt, dict) for receipt in before.values()),
            f"changed {family} plan",
        )
    entries = {}
    pending = []

    def inspect(name, changed):
        target = targets[name]
        role = target.role
        envelope = paths[name]
        entries[name], needs_rewrap = inspect_rotation(
            binary,
            envelope.parent,
            target.owner,
            generations[envelope],
            controls[name],
            *getattr(args, role),
            *rings[role],
            before[name] if args.plan else None,
            after_write=changed,
        )
        if companion is not None and envelope.parent == companion.root:
            ring = getattr(args, role)[0 if needs_rewrap else 1]
            companion.verify(binary, ring, entries[name])
        if needs_rewrap:
            pending.append(name)

    for name in targets:
        inspect(name, False)
    check_rotation_size(
        (generations[path] for path in charged),
        growth=sum(
            max(
                0,
                len(rings[targets[name].role][1]["id"].encode())
                - len(rings[targets[name].role][0]["id"].encode()),
            )
            for name in pending
        ),
    )
    require(
        len({row["store_id"] for row in entries.values()}) == len(targets),
        f"duplicate {family} identity",
    )
    require(snapshot() == generations, f"{family} changed during verification")
    if not args.plan:
        document = dict(spec, stores=entries)
        require(
            len(json.dumps(document)) < operation_control.metadata_limit(16 << 20),
            "rotation plan too large",
        )
        return document
    if args.advance and pending:
        name = pending.pop(0)
        target = targets[name]
        envelope = paths[name]
        check_locks()
        check_rotation_inputs(root, fd, pins)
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
            f"{family} changed during rewrap",
        )
        generations = fresh
        check_rotation_size(generations[p] for p in charged)
        inspect(name, True)
        require(snapshot() == generations, f"{family} changed after rewrap")
    return dict(
        spec,
        plan_sha256=args.expect_plan_sha256,
        stores=entries,
        pending=pending,
    )


@contextmanager
def runtime_locks(locks, kind):
    """Hold native runtime locks through inventory, mutation and verification."""
    with ExitStack() as stack:
        pins = {}
        for path in locks:
            require(
                path.parent.resolve(strict=True) == path.parent,
                "expected physical runtime lock directory",
            )
            handle = os.open(
                path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600
            )
            stack.callback(os.close, handle)
            info = os.fstat(handle)
            require(
                stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
                f"invalid {kind} runtime lock",
            )
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise InvalidRotation(f"{kind} voter is still open") from None
            pins[path] = handle

        def check_locks():
            for path, handle in pins.items():
                info = os.fstat(handle)
                require(
                    info.st_nlink == 1 and os.path.samestat(info, path.lstat()),
                    f"{kind} runtime lock changed",
                )

        check_locks()
        yield check_locks
        check_locks()


def run_locked(args, reconcile, *, encoded=False):
    require(
        (args.plan is None) == (args.expect_plan_sha256 is None)
        and (args.plan or not args.advance),
        "advance requires a pinned plan",
    )
    with operation_control.offline(
        args, deadline=lifecycle.operation_deadline(args)
    ) as budget:
        require(
            getattr(args, "batch_size", 1) <= budget.max_rows,
            "rotation exceeds row limit",
        )
        report = with_voter_root(args, reconcile)
        return operation_control.encode_report(report) if encoded else report


@contextmanager
def locked_voter_root(path):
    """Exclude the data host and other offline operations on the same inode."""
    root = path.absolute()
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise InvalidRotation("voter root is still open") from None
        require(os.path.samestat(os.fstat(fd), root.lstat()), "changed voter root")
        yield root, fd
        require(os.path.samestat(os.fstat(fd), root.lstat()), "changed voter root")
    finally:
        os.close(fd)


def with_voter_root(args, reconcile):
    with locked_voter_root(args.root) as (root, fd):
        return reconcile(args, root, fd)


def rotation_parser(description, projection, *, optional_wal=False):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--antfly", required=True)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--incarnation", required=True)
    parser.add_argument("--node", type=int, required=True)
    for role in ("wal", projection):
        parser.add_argument(
            "--" + role,
            type=Path,
            nargs=2,
            metavar=("CURRENT", "SUCCESSOR"),
            required=role != "wal" or not optional_wal,
        )
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--expect-plan-sha256")
    parser.add_argument(
        "--advance", action="store_true", help="rewrap at most one pending envelope"
    )
    add_execution_limits(parser)
    return parser


def add_execution_limits(parser):
    lifecycle.add_timeout_argument(parser)
    operation_control.add_limits(parser)


def main(run, family):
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
        raise SystemExit(f"{family} rotation failed: {reason}") from None
