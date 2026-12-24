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

"""Physical store identities shared by Raft and QuePaxa voters."""

import re
from typing import NamedTuple


_TABLE_PATH = re.compile(
    r"(?:^|/)group-[1-9][0-9]*/(?P<table>table-db"
    r"(?P<frozen>\.frozen-import-[0-9a-f]{64}(?:\.generation-images/[0-9a-f]{64})?"
    r"|/frozen-archive-[0-9a-f]{64})?"
    r"(?P<journal>/change_journal)?)\Z"
)


def replica_table_path(directory):
    """Classify live and historical table roles after removing exchange suffixes."""
    normalized = re.sub(
        r"\.restore-stage-[a-fA-F0-9]+-[a-fA-F0-9]+(?=/|\Z)", "", str(directory)
    )
    return normalized, _TABLE_PATH.search(normalized)


class Directory(NamedTuple):
    role: str
    path: str
    owner: str


def _validate_root(root):
    if (
        not isinstance(root, str)
        or not re.fullmatch(r"[0-9a-f]{32}", root)
        or not int(root, 16)
    ):
        raise ValueError("invalid data root")


def root_projection(root):
    _validate_root(root)
    return Directory(
        "data", "data-apply-store", f"antfly/data-raft/apply/v1/{root}/root"
    )


def transaction_sessions(root):
    _validate_root(root)
    return Directory(
        "primary", "api-transaction-sessions", f"antfly/data-sessions/v1/{root}"
    )


def root_directories(root):
    return [root_projection(root), transaction_sessions(root)]


def group_projection(root, group):
    _validate_root(root)
    if type(group) is not int or not 0 < group < 2**64:
        raise ValueError("invalid apply group")
    return Directory(
        "data",
        f"data-apply-groups/group-{group}",
        f"antfly/data-raft/apply/v1/{root}/group-{group}",
    )
