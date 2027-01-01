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

import json
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path

import pytest
import requests

from helpers import wait_until

with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
    from recovery import operation_control
    from recovery.encryption_qualification import (
        ARCHIVE_OPERATION as ARCHIVE_OPERATION,
        CAPABILITIES,
        CASES as CASES,
        MODES,
        PRIVATE_VOTERS,
        STANDBY,
        VOTERS,
        Evidence,
        VOTER_TEXT_INDEX as VOTER_TEXT_INDEX,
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


def document_index_ids(payload, index):
    """Only a complete, successful query can prove that a posting is absent."""
    if not isinstance(payload, dict) or payload.get("error") is not None:
        return None
    pages = payload.get("responses")
    if not isinstance(pages, list) or not pages:
        return None
    ids = []
    for page in pages:
        if (
            not isinstance(page, dict)
            or type(page.get("status")) is not int
            or page["status"] != 200
            or page.get("error") is not None
        ):
            return None
        if index is not None:
            resolved = page.get("resolved_indexes")
            if not isinstance(resolved, list) or index not in resolved:
                return None
        hits = page.get("hits")
        if not isinstance(hits, dict) or not isinstance(hits.get("hits"), list):
            return None
        for hit in hits["hits"]:
            if not isinstance(hit, dict) or not isinstance(hit.get("_id"), str):
                return None
            ids.append(hit["_id"])
    return ids


def assert_index_rows(
    post,
    url,
    rows,
    *,
    schema_version,
    text_index,
    absent=(),
    deadline=None,
    group_local=False,
):
    """Probe exact body values through one serving endpoint within one deadline."""
    if deadline is None:
        deadline = time.monotonic() + 60
    relational = schema_version is not None
    route = "query"
    if relational:
        route = "documents" if group_local else "rows/query"
    probes = [(key, row["body"]) for key, row in rows.items()]
    probes.extend((None, body) for body in absent)
    assert rows and len({body for _, body in probes}) == len(probes)
    last = {}

    def check():
        results = []
        for key, body in probes:
            if relational:
                payload = {
                    "schema_version": schema_version,
                    "index": "by_body",
                    "fields": ["body"],
                    "lower": {"values": [body]},
                    "upper": {"values": [body]},
                    "limit": 2,
                }
                if group_local:
                    # Match encodeScanRequest in table_reads.zig. Group scans
                    # carry the original row query inside the document route.
                    payload = {
                        "fields": payload["fields"],
                        "limit": payload["limit"],
                        "exclusive_to": True,
                        "_relational_query": payload,
                    }
            else:
                payload = {
                    "full_text_index": text_index,
                    "full_text_search": {"match": {"field": "body", "text": body}},
                    "limit": 2,
                }
            try:
                response = post(
                    f"{url}/{route}",
                    json=payload,
                    timeout=operation_control.request_timeout(5, deadline),
                )
            except (requests.ConnectionError, requests.Timeout):
                return None
            finally:
                # Withdrawal also stops a failed request before the next poll.
                operation_control.request_timeout(deadline=deadline)
            last.update(status=response.status_code, matched=len(results))
            if response.status_code in (404, 409, 503):
                if response.text.isidentifier() and len(response.text) < 80:
                    last["error"] = response.text
                elif response.headers.get("content-type", "").startswith(
                    "application/json"
                ):
                    code = response.json().get("code")
                    assert code != "ha_mutation_not_replicated", code
                    if isinstance(code, str) and code.isidentifier():
                        last["error"] = code
                return None
            response.raise_for_status()
            if response.status_code != 200:
                return None
            if relational:
                items = [json.loads(line) for line in response.text.splitlines()]
                # A primary scan cannot establish that the local secondary
                # opened at this epoch. Named index hits carry row cursors.
                if group_local and any(
                    type(item.get("schema_version")) is not int
                    or item["schema_version"] != schema_version
                    or not isinstance(item.get("cursor"), str)
                    or not item["cursor"]
                    for item in items
                ):
                    last["error"] = "missing or mismatched index receipt"
                    return None
                if any(item["row"] != {"body": body} for item in items):
                    return None
                found = [item["_id"] for item in items]
            else:
                found = document_index_ids(response.json(), text_index)
                if found is None:
                    return None
            if found != ([] if key is None else [key]):
                last.update(count=len(found), retired=key is None)
                return None
            results.extend(found)
        return sorted(results)

    matched = wait_until(
        check,
        timeout_s=operation_control.request_timeout(deadline=deadline),
        interval_s=0.25,
    )
    operation_control.request_timeout(deadline=deadline)
    assert matched == sorted(rows), last
    return matched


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

    def protected_options(self):
        """Open a fully protected voter without changing its replication mode."""
        if self.backend not in ("raft", "quepaxa"):
            raise ValueError("unsupported encrypted voter backend")
        return {
            "backend": self.backend,
            "protect_primary": True,
            "protect_raft_wal": self.backend == "raft",
            "protect_raft_transfer": self.backend == "raft",
            "protect_quepaxa_replica": self.backend == "quepaxa",
        }

    def run(self, work, offline, monkeypatch, workload, evidence, *, controller):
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
            qualification=Migration(workload, evidence, controller=controller),
        )


@dataclass(frozen=True)
class StandbyAdapter:
    backend: str

    def run(self, work, offline, monkeypatch, workload, evidence, *, controller):
        from conftest import _isolate_owner_workspace
        from standby_migration import migrated_primary
        from standby_qualification import qualify_standby

        _isolate_owner_workspace(monkeypatch, work)
        with migrated_primary(
            work, monkeypatch, workload, evidence, controller=controller
        ) as (cluster, ring):
            qualify_standby(cluster, ring, monkeypatch, workload, evidence, offline)


def qualify(work, offline, monkeypatch, backend, mode, *, controller):
    # Choose exactly one backend for the lifetime of the drill. A new
    # capability combination needs its own adapter before it can qualify.
    workload = Workload(mode)
    evidence = Evidence(backend, mode)
    adapter = {
        VOTERS: VoterAdapter,
        PRIVATE_VOTERS: VoterAdapter,
        STANDBY: StandbyAdapter,
    }[CAPABILITIES[backend]]
    adapter(backend).run(
        work, offline, monkeypatch, workload, evidence, controller=controller
    )
    return evidence.report()
