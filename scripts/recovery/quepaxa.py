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

# SPDX-License-Identifier: Apache-2.0
"""Active QuePaxa data directory identities shared by recovery and rotation."""

from dataclasses import dataclass
import hashlib
import re
from typing import NamedTuple


def _positive(value, bits):
    return type(value) is int and 0 < value < 1 << bits


@dataclass(frozen=True)
class Shard:
    group: int
    application: int
    epoch: int = 1

    def __post_init__(self):
        if not (
            _positive(self.group, 63)
            and _positive(self.application, 64)
            and _positive(self.epoch, 64)
        ):
            raise ValueError("invalid QuePaxa group, application or epoch")

    @staticmethod
    def wal_path(group, node, epoch):
        if not (_positive(group, 63) and _positive(node, 64) and _positive(epoch, 64)):
            raise ValueError("invalid QuePaxa WAL location")
        suffix = "" if epoch == 1 else f"-quepaxa-epoch-{epoch}"
        return f"group-{group}/node-{node}{suffix}/wal"

    def wal_owner(self, node, incarnation_hex):
        _validate_voter(node, incarnation_hex)
        return (
            f"quepaxa-wal/{incarnation_hex}/{self.application}/"
            f"{self.group}/{self.epoch}/{node}"
        )

    def history_owner(self, node, incarnation_hex):
        _validate_voter(node, incarnation_hex)
        return (
            f"quepaxa-history-archive/{incarnation_hex}/{self.application}/"
            f"{self.group}/{self.epoch}/{node}"
        )


def _validate_voter(node, incarnation_hex):
    if not _positive(node, 64) or not re.fullmatch(r"[0-9a-f]{64}", incarnation_hex):
        raise ValueError("invalid QuePaxa voter identity")


class Directory(NamedTuple):
    role: str
    path: str
    owner: str


CATALOG_GROUP = (1 << 63) | 1
_CATALOG_APP = int.from_bytes(b"AFMCATL1", "big")
CATALOG_STORES = {"wal": "wal", "metadata": "metadata/metadata-apply-store"}


def catalog_targets(node, incarnation):
    """Derive the epoch-one WAL and projection owners from the voter roster."""
    _validate_voter(node, incarnation)
    suffix = f"{incarnation}/{_CATALOG_APP}/{CATALOG_GROUP}/1/{node}"
    return [
        Directory(role, path, f"quepaxa-{role}/{suffix}")
        for role, path in CATALOG_STORES.items()
    ]


def data_store_count(shards):
    return 2 + 4 * shards


def data_directories(node, incarnation_hex, root, shards):
    """Bind local owners to the root and WALs to the active consensus epoch.

    Incarnations are hex-encoded catalog bytes. The root is the 16-byte
    local identity in lowercase hex. A predecessor archive is a separate
    retained dependency, never another active epoch of the same shard.
    """
    _validate_voter(node, incarnation_hex)
    if not re.fullmatch(r"[0-9a-f]{32}", root) or not int(root, 16):
        raise ValueError("invalid data root")
    apply = f"antfly/data-raft/apply/v1/{root}"
    targets = [
        Directory("data", "data-apply-store", f"{apply}/root"),
        Directory(
            "primary", "api-transaction-sessions", f"antfly/data-sessions/v1/{root}"
        ),
    ]
    groups = set()
    for shard in shards:
        group = shard.group
        if group in groups:
            raise ValueError("duplicate active QuePaxa group")
        groups.add(group)
        prefix = f"group-{group}"
        wal = Shard.wal_path(group, node, shard.epoch)
        owner = shard.wal_owner(node, incarnation_hex)
        primary = hashlib.sha256(
            b"antfly/embedded/directory-table-owner/v1\0"
            + f"antfly/quepaxa/table-root/v1/{root}".encode()
            + group.to_bytes(8, "little")
        ).hexdigest()
        journal = hashlib.sha256(
            b"antfly/quepaxa/change-journal/v1\0" + primary.encode()
        ).hexdigest()
        targets.extend(
            [
                Directory("wal", wal, owner),
                Directory("data", f"data-apply-groups/{prefix}", f"{apply}/{prefix}"),
                Directory("primary", f"{prefix}/table-db", primary),
                Directory("primary", f"{prefix}/table-db/change_journal", journal),
            ]
        )
    if not groups or len(targets) != data_store_count(len(groups)):
        raise ValueError("incomplete QuePaxa directory inventory")
    return targets
