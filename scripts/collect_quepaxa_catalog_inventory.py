#!/usr/bin/env python3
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

"""Collect candidate key dependencies for a stopped epoch-one QuePaxa catalog."""

import argparse
import json
from pathlib import Path
import re
import sys

from recovery.evidence import pin_inventory_file
from recovery.quepaxa import catalog_targets
from verify_retained_backup_keys import directory_envelope_members, inventory


def collect(incarnation, members, voters, retained=()):
    """Bind every live voter and separately supplied historical disk to trusted owners."""

    def targets(node, scope, wal, metadata):
        profiles = {"wal": wal, "metadata": metadata}
        for target in catalog_targets(node, scope):
            yield target.role, target, profiles[target.role]

    return collect_replicas(incarnation, members, voters, retained, targets)


def collect_replicas(
    incarnation, members, voters, retained, derive_targets, *, validate_root=None
):
    """Collect the exact directory set for a single fixed QuePaxa roster."""
    if not re.fullmatch(r"[0-9a-f]{32}", incarnation):
        raise ValueError("expected the 32-character catalog incarnation")
    scope = incarnation.encode().hex()
    if any(type(node) is not int or not 0 < node < 2**64 for node in members):
        raise ValueError("invalid roster member")
    roster = set(members)
    if not roster or len(roster) != len(members):
        raise ValueError("expected distinct QuePaxa members")
    live = set()
    roots = {}
    copies = []
    cache = {}
    for kind, entries in (("voter", voters), ("retained", retained)):
        for position, (node, path, *options) in enumerate(entries):
            if not re.fullmatch(r"[1-9][0-9]{0,19}", node) or int(node) not in roster:
                raise ValueError("unexpected QuePaxa voter")
            if kind == "voter":
                if int(node) in live:
                    raise ValueError("duplicate live QuePaxa voter")
                live.add(int(node))
            root = Path(path).absolute()
            if any(root.is_relative_to(r) or r.is_relative_to(root) for r in roots):
                raise ValueError("overlapping QuePaxa roots")
            targets = list(derive_targets(int(node), scope, *options))
            expected = {root / t.path / "directory.key" for _, t, _ in targets}
            snapshot = directory_envelope_members(root, track_payloads=True)
            envelopes, required, generations, snapshots = snapshot
            if validate_root is not None:
                validate_root(root, generations, cache, *options)
            if envelopes != expected or not required <= envelopes or snapshots:
                raise ValueError(
                    "expected exactly the declared QuePaxa directory envelopes"
                )
            roots[root] = snapshot
            for label, target, profile in targets:
                envelope = root / target.path / "directory.key"
                _, digest = pin_inventory_file(envelope, generations[envelope], cache)
                copies.append(
                    dict(
                        ref=f"{kind}-{position}/node-{node}/{label}",
                        path=str(envelope),
                        format="directory_key",
                        owner=target.owner,
                        sha256=digest,
                        recovery_profile=profile,
                    )
                )
    if live != roster:
        raise ValueError("incomplete live QuePaxa roster")
    manifest = {"version": 1, "copies": copies}
    inventory(json.dumps(manifest))
    for root, snapshot in roots.items():
        if directory_envelope_members(root, track_payloads=True) != snapshot:
            raise ValueError("QuePaxa replica changed during collection")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--incarnation", required=True)
    parser.add_argument("--members", type=int, nargs="+", required=True)
    for flag in ("--voter", "--retained"):
        parser.add_argument(
            flag,
            action="append",
            nargs=4,
            required=flag == "--voter",
            default=[],
            metavar=("NODE", "REPLICA_ROOT", "WAL_PROFILE", "METADATA_PROFILE"),
        )
    args = parser.parse_args()
    try:
        result = collect(args.incarnation, args.members, args.voter, args.retained)
    except (OSError, ValueError, RuntimeError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
