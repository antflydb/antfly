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

"""One set of rows, schemas and assertions for live replication drills."""

import secrets
from dataclasses import dataclass, field

from pathlib import Path

import pytest

with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
    from recovery.encryption_qualification import (
        CAPABILITIES,
        CASES as CASES,
        MODES,
        PRIVATE_VOTERS,
        STANDBY,
        VOTERS,
        Evidence,
    )


def indexed_body_schema():
    return {
        "storage_mode": "relational",
        "default_type": "row",
        "document_schemas": {
            "row": {
                "schema": {
                    "type": "object",
                    "properties": {"body": {"type": "string"}},
                    "required": ["body"],
                    "additionalProperties": False,
                }
            }
        },
        "relational_indexes": [{"name": "by_body", "keys": [{"column": "body"}]}],
    }


def _row(phase):
    return {"body": phase + "migration" + secrets.token_hex(24)}


def range_rows(phase):
    return {f"{prefix}:{secrets.token_hex(24)}": _row(phase) for prefix in "08z"}


@dataclass(frozen=True)
class Workload:
    """Three independent key ranges and one post-cutover mutation."""

    mode: str
    table: str = "migration_fixture"
    rows: dict = field(default_factory=lambda: range_rows("before"))
    later: dict = field(default_factory=lambda: _row("after"))

    def __post_init__(self):
        if self.mode not in MODES:
            raise ValueError("unknown storage mode")

    def definition(self, shards=1):
        definition = {"num_shards": shards}
        if self.mode == "relational":
            definition["schema"] = indexed_body_schema()
        return definition

    def assert_rows(self, actual, *, include_later=False):
        expected = self.rows | ({"later": self.later} if include_later else {})
        assert actual == expected, "recovered rows do not match the migration cut"


@dataclass(frozen=True)
class VoterAdapter:
    backend: str

    def run(self, work, offline, monkeypatch, workload, evidence):
        import test_backup_restore as backup
        from voter_qualification import Migration

        backup._same_backend_table_recovery(
            work,
            monkeypatch,
            self.backend,
            "encrypted-portable",
            False,
            workload.mode,
            offline,
            indexed_handoff=workload.mode == "document",
            protect_raft_replica=self.backend == "raft",
            qualification=Migration(workload, evidence),
        )


@dataclass(frozen=True)
class StandbyAdapter:
    backend: str

    def run(self, work, offline, monkeypatch, workload, evidence):
        from conftest import _isolate_owner_workspace
        from standby_migration import migrated_primary
        from standby_qualification import qualify_standby

        _isolate_owner_workspace(monkeypatch, work)
        with migrated_primary(work, monkeypatch, workload, evidence) as (cluster, ring):
            qualify_standby(cluster, ring, monkeypatch, workload, evidence)


def qualify(work, offline, monkeypatch, backend, mode):
    # Choose exactly one backend for the lifetime of the drill. A new
    # capability combination needs its own adapter before it can qualify.
    workload = Workload(mode)
    evidence = Evidence(backend, mode)
    adapter = {
        VOTERS: VoterAdapter,
        PRIVATE_VOTERS: VoterAdapter,
        STANDBY: StandbyAdapter,
    }[CAPABILITIES[backend]]
    adapter(backend).run(work, offline, monkeypatch, workload, evidence)
    return evidence.report()
