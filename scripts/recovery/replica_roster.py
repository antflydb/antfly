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

"""Membership accounting for stopped consensus replica inventories."""

import re

from .key_dependency import validate_wal_owner
from .quepaxa import CATALOG_APP, CATALOG_GROUP


def planned_node(member):
    """Operator labels may differ from consensus IDs only by explicit mapping."""
    label = member["voter"]
    numeric = re.fullmatch(r"[1-9][0-9]{0,19}", label)
    if "node_id" in member:
        node = member["node_id"]
        if (
            type(node) is not int
            or not 0 < node < 2**64
            or (numeric and int(label) != node)
        ):
            raise ValueError("invalid voter consensus ID")
        return node
    return int(label) if numeric else None


class LiveReplicaOwners:
    """Join the approved rollout to the pinned directory owners across scopes."""

    def __init__(self):
        self.roles = set()
        self.groups = {}
        self.epochs = {}

    def record(self, member, owner):
        cluster = member["cluster"]
        raft = validate_wal_owner(owner)
        if raft is not None:
            group, node = int(raft[2]), int(raft[3])
            role = "wal"
        elif owner.startswith(("quepaxa-wal/", "quepaxa-metadata/")):
            parts = owner.split("/")
            # Match replica_protection.QuePaxa.encode, including arbitrary
            # agent groups and the opaque ordered log with application zero.
            if (
                len(parts) != 6
                or not re.fullmatch(r"[0-9a-f]{64}", parts[1])
                or not all(
                    re.fullmatch(r"0|[1-9][0-9]{0,19}", part) and int(part) < 2**64
                    for part in parts[2:]
                )
            ):
                raise ValueError("invalid QuePaxa directory owner")
            incarnation = parts[1]
            application, group, epoch, node = map(int, parts[2:])
            if not group or not epoch or not node:
                raise ValueError("invalid QuePaxa consensus identity")
            role = parts[0].removeprefix("quepaxa-")
            if group == CATALOG_GROUP and application != CATALOG_APP:
                raise ValueError("invalid QuePaxa catalog application")
            # Agent groups have their own incarnation. Compare live members
            # within a group, and bind each projection to its local WAL epoch.
            config = (incarnation, application)
            if self.groups.setdefault((cluster, group), config) != config:
                raise ValueError("mixed live QuePaxa group configurations")
            if self.epochs.setdefault((cluster, group, node), epoch) != epoch:
                raise ValueError("mixed live QuePaxa replica epochs")
        else:
            if owner.startswith("antfly/data-raft/wal/"):
                raise ValueError("unsupported Raft WAL owner version")
            # Opaque owners still require exact envelope, store and receipt checks.
            return
        if planned_node(member) != node:
            raise ValueError("consensus owner differs from planned voter")
        identity = (cluster, group, node, role)
        if identity in self.roles:
            raise ValueError("duplicate live consensus directory")
        self.roles.add(identity)
        return node


class ReplicaRoster:
    def __init__(self, members, retired_members):
        self.members = self._nodes(members)
        self.retired = self._nodes(retired_members)
        if not self.members or self.members & self.retired:
            raise ValueError(
                "expected a nonempty live roster disjoint from retired members"
            )
        self.live = set()
        self.retained = set()

    @staticmethod
    def _nodes(nodes):
        if any(type(node) is not int or not 0 < node < 2**64 for node in nodes):
            raise ValueError("invalid roster member")
        if len(set(nodes)) != len(nodes):
            raise ValueError("duplicate roster member")
        return set(nodes)

    def record(self, node, *, retained):
        if retained:
            if node not in self.members and node not in self.retired:
                raise ValueError("unexpected retained replica")
            self.retained.add(node)
        else:
            if node not in self.members or node in self.live:
                raise ValueError("unexpected or duplicate live voter")
            self.live.add(node)

    def finish(self):
        if self.live != self.members:
            raise ValueError("incomplete live roster")
        if not self.retired <= self.retained:
            raise ValueError("missing retained disk for retired member")
