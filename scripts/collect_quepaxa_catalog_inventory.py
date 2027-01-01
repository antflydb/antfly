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

"""Collect candidate key dependencies for a stopped epoch-one QuePaxa catalog or agent group."""

import argparse
from functools import partial
import json
import sys

from recovery import metadata_auth, replica_envelopes
from recovery.evidence import check_catalog_generation
from recovery.quepaxa import catalog_targets
from recovery.quepaxa_inventory import collect_replicas


def collect(
    incarnation,
    members,
    voters,
    retained=(),
    *,
    agent_group=None,
    voter_generation=None,
    retained_catalog_voters=(),
    catalog_snapshot_profiles=(),
    retired_members=(),
    replica_envelopes_pin=None,
    auth_roots=(),
):
    """Bind every live voter and separately supplied historical disk to trusted owners."""

    if agent_group is not None and auth_roots:
        raise ValueError("an agent cannot own metadata auth")
    if agent_group is not None and len(members) != 3:
        raise ValueError("expected three QuePaxa agent voters")

    def targets(node, scope, _root, wal, metadata):
        profiles = {"wal": wal, "metadata": metadata}
        for target in catalog_targets(node, scope, agent_group=agent_group):
            label = (
                target.role
                if agent_group is None
                else f"agent-{agent_group}/{target.role}"
            )
            yield label, target, profiles[target.role]

    return collect_replicas(
        incarnation,
        members,
        voters,
        retained,
        targets,
        validate_catalog=partial(
            check_catalog_generation, expected=voter_generation, agent_group=agent_group
        ),
        retired_members=retired_members,
        retained_catalog_voters=retained_catalog_voters,
        catalog_snapshot_profiles=catalog_snapshot_profiles,
        replica_envelopes_pin=replica_envelopes_pin,
        auth_roots=auth_roots,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--incarnation", required=True)
    parser.add_argument(
        "--agent-group",
        type=int,
        help="Collect this agent group using its own incarnation instead of the main catalog",
    )
    parser.add_argument(
        "--voter-generation",
        help="Approved generation for every live rebuilt catalog voter",
    )
    parser.add_argument("--members", type=int, nargs="+", required=True)
    parser.add_argument("--retired-members", type=int, nargs="+", default=[])
    parser.add_argument(
        "--retained-catalog-voters",
        action="append",
        nargs=2,
        default=[],
        metavar=("REPLICA_ROOT", "SORTED_NODE_IDS"),
        help="Original signing roster for a retained catalog checkpoint, e.g. 1,2,3",
    )
    parser.add_argument(
        "--catalog-snapshot-profile",
        action="append",
        nargs=2,
        default=[],
        metavar=("REPLICA_ROOT", "PROFILE"),
        help="Recovery profile for a selected catalog snapshot if different from the projection",
    )
    for flag in ("--voter", "--retained"):
        parser.add_argument(
            flag,
            action="append",
            nargs=4,
            required=flag == "--voter",
            default=[],
            metavar=("NODE", "REPLICA_ROOT", "WAL_PROFILE", "METADATA_PROFILE"),
        )
    metadata_auth.add_arguments(parser)
    replica_envelopes.add_arguments(parser)
    args = parser.parse_args()
    try:
        result = collect(
            args.incarnation,
            args.members,
            args.voter,
            args.retained,
            agent_group=args.agent_group,
            voter_generation=args.voter_generation,
            retired_members=args.retired_members,
            retained_catalog_voters=[
                (root, [int(v) for v in roster.split(",")])
                for root, roster in args.retained_catalog_voters
            ],
            catalog_snapshot_profiles=args.catalog_snapshot_profile,
            replica_envelopes_pin=args.replica_envelopes,
            auth_roots=args.auth_root,
        )
    except (OSError, ValueError, RuntimeError) as error:
        parser.error(str(error))
    json.dump(result, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
