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
    if not re.fullmatch(r"[0-9a-f]{32}", incarnation):
        raise ValueError("expected the 32-character catalog incarnation")
    scope = incarnation.encode().hex()
    roster = set(members)
    if not roster or len(roster) != len(members):
        raise ValueError("expected distinct catalog members")
    live = set()
    roots = {}
    copies = []
    cache = {}
    for kind, entries in (("voter", voters), ("retained", retained)):
        for position, (node, path, wal, metadata) in enumerate(entries):
            if not re.fullmatch(r"[1-9][0-9]{0,19}", node) or int(node) not in roster:
                raise ValueError("unexpected catalog voter")
            if kind == "voter":
                if int(node) in live:
                    raise ValueError("duplicate live catalog voter")
                live.add(int(node))
            root = Path(path).absolute()
            if any(root.is_relative_to(r) or r.is_relative_to(root) for r in roots):
                raise ValueError("overlapping catalog roots")
            targets = catalog_targets(int(node), scope)
            expected = {root / t.path / "directory.key" for t in targets}
            snapshot = directory_envelope_members(root, track_payloads=True)
            envelopes, required, generations, snapshots = snapshot
            if envelopes != expected or not required <= envelopes or snapshots:
                raise ValueError(
                    "expected only the catalog WAL and projection envelopes"
                )
            roots[root] = snapshot
            for target in targets:
                envelope = root / target.path / "directory.key"
                _, digest = pin_inventory_file(envelope, generations[envelope], cache)
                copies.append(
                    dict(
                        ref=f"{kind}-{position}/node-{node}/{target.role}",
                        path=str(envelope),
                        format="directory_key",
                        owner=target.owner,
                        sha256=digest,
                        recovery_profile={"wal": wal, "metadata": metadata}[
                            target.role
                        ],
                    )
                )
    if live != roster:
        raise ValueError("incomplete live catalog roster")
    manifest = {"version": 1, "copies": copies}
    inventory(json.dumps(manifest))
    for root, snapshot in roots.items():
        if directory_envelope_members(root, track_payloads=True) != snapshot:
            raise ValueError("catalog replica changed during collection")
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
