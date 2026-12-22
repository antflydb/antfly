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
import sys

from recovery.quepaxa import catalog_targets
from recovery.quepaxa_inventory import collect_replicas


def collect(incarnation, members, voters, retained=()):
    """Bind every live voter and separately supplied historical disk to trusted owners."""

    def targets(node, scope, _root, wal, metadata):
        profiles = {"wal": wal, "metadata": metadata}
        for target in catalog_targets(node, scope):
            yield target.role, target, profiles[target.role]

    return collect_replicas(incarnation, members, voters, retained, targets)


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
