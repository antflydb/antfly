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

"""Pin the original, uncompacted QuePaxa journals through local rewrap."""

import stat
from dataclasses import dataclass

from .authority import pin_file, read_bytes
from .evidence import canonical_json_sha256, data_root_id
from .generations import current_generations
from .local_receipts import checked_groups
from .quepaxa import Shard, applied_checkpoint, data_directories
from .quepaxa_journals import SELECTOR_NAME, TRANSFER_NAMES, live_generation_checkpoint


def initial_wal_digest(cursors):
    return canonical_json_sha256(["antfly/local-initial-wals/v1", cursors])


def _layout(replicas, node, groups):
    # This exercise rotates the original directories only. The generation
    # and snapshot tests inventory selected, retired and staging layouts.
    if (replicas / "quepaxa-history-archives").exists() or (
        replicas / "quepaxa-history-archives"
    ).is_symlink():
        raise ValueError("unexpected retained history")
    roots = {}
    for group in groups:
        wal = replicas / Shard.wal_path(group, node, 1)
        voter = wal.parent
        for folder in (replicas, voter.parent, voter, wal):
            if not stat.S_ISDIR(folder.lstat().st_mode):
                raise ValueError("expected physical WAL directory")
        for entry in voter.parent.iterdir():
            if entry.name.startswith("node-") and (
                "-quepaxa-epoch-" in entry.name
                or entry.name.endswith("-learner.partial")
                or ("-learner-" in entry.name and entry.name.endswith(".snapshot"))
            ):
                raise ValueError("unexpected generation or learner")
        for entry in voter.iterdir():
            if (
                entry.name in TRANSFER_NAMES
                or entry.name == SELECTOR_NAME
                or entry.name.startswith(("quepaxa-wal-", "quepaxa-retired-wal-"))
            ):
                raise ValueError("unexpected generation or transfer")
        key = (wal / "directory.key").lstat()
        if not stat.S_ISREG(key.st_mode) or not key.st_size:
            raise ValueError("expected physical WAL envelope")
        roots[group] = voter
    return roots


@dataclass(frozen=True)
class InitialWals:
    node: int
    incarnation: str
    root: bytes
    cursors: tuple[tuple[int, bytes], ...]

    def encoded(self):
        return {str(group): cursor.hex() for group, cursor in self.cursors}

    def check(self, root, targets):
        shards = []
        for group, cursor in self.cursors:
            app, _ = applied_checkpoint(cursor, group, allow_restored=False)
            shards.append(Shard(group, app))
        if list(targets) != data_directories(
            self.node, self.incarnation, data_root_id(self.root).hex(), shards
        ):
            raise ValueError("rotation targets differ from pinned data voter")
        if self != sample_initial_wals(
            root, self.node, [s.group for s in shards], self.incarnation, stopped=True
        ):
            raise ValueError("stopped WAL or root changed")


def sample_initial_wals(root, node, groups, incarnation, *, stopped=False):
    groups = checked_groups(groups)
    replicas = root / "replicas"
    voters = _layout(replicas, node, groups)
    identities = pin_file(replicas / "root_identity.checkpoint")
    if len(identities) != 1:
        raise ValueError("expected physical identity")
    raw = read_bytes(identities, limit=32)
    data_root_id(raw)
    cursors = []
    pins = dict(identities)
    if stopped:
        # Live voters advance independently. A stopped check requires all
        # cursor generations to remain fixed for the entire multi-shard cut.
        for voter in voters.values():
            cursor_pins = pin_file(voter / "quepaxa-applied.v1")
            if len(cursor_pins) != 1:
                raise ValueError("expected physical WAL checkpoint")
            pins.update(cursor_pins)
    for group, voter in voters.items():
        selected, cursor = live_generation_checkpoint(voter, group, pins)
        if selected.wal != voter / "wal":
            raise ValueError("unexpected selected WAL")
        applied_checkpoint(cursor, group, allow_restored=False)
        cursors.append((group, cursor))
    _layout(replicas, node, groups)
    if not current_generations(pins.items()):
        raise ValueError("WAL selection changed during sample")
    return InitialWals(node, incarnation, raw, tuple(cursors))
