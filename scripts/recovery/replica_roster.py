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
