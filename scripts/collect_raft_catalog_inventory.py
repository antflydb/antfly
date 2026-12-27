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

"""Collect candidate dependencies for stopped Raft catalog voters and retained disks."""

import argparse
import json
import sys

from recovery import metadata_auth, replica_envelopes
from recovery.evidence import pin_inventory_file
from recovery.replica_directories import raft_catalog_stores
from recovery.replica_inventory import collect_stopped
from recovery.retained_inventory import inventory


def collect(
    members,
    voters,
    retained=(),
    *,
    retired_members=(),
    replica_envelopes_pin=None,
    auth_roots=(),
):
    def prepare(node, root, options, generations, cache, retained):
        if len(options) not in ((1, 2) if retained else (1,)) or any(
            not isinstance(profile, str) or not profile.strip() for profile in options
        ):
            raise ValueError("expected a Raft metadata recovery profile")
        profiles = options * 2 if len(options) == 1 else options
        return (
            [
                (label, target, profile)
                for (label, target), profile in zip(
                    raft_catalog_stores(node).items(), profiles, strict=True
                )
            ],
            {},
            {},
        )

    return collect_stopped(
        "Raft",
        members,
        voters,
        retained,
        prepare,
        lambda manifest: inventory(json.dumps(manifest)),
        pin_inventory_file,
        retired_members=retired_members,
        replica_envelopes_pin=replica_envelopes_pin,
        auth_roots=auth_roots,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--members", type=int, nargs="+", required=True)
    parser.add_argument("--retired-members", type=int, nargs="+", default=[])
    for flag in ("--voter", "--retained"):
        parser.add_argument(
            flag,
            action="append",
            nargs=3 if flag == "--voter" else "+",
            required=flag == "--voter",
            default=[],
            metavar=("NODE", "REPLICA_ROOT", "METADATA_PROFILE")
            if flag == "--voter"
            else "ARG",
            help="NODE REPLICA_ROOT WAL_PROFILE [APPLY_PROFILE]"
            if flag == "--retained"
            else None,
        )
    metadata_auth.add_arguments(parser)
    replica_envelopes.add_arguments(parser)
    args = parser.parse_args()
    try:
        result = collect(
            args.members,
            args.voter,
            args.retained,
            retired_members=args.retired_members,
            replica_envelopes_pin=args.replica_envelopes,
            auth_roots=args.auth_root,
        )
    except (OSError, ValueError, RuntimeError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
