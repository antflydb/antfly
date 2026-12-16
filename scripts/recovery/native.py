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

"""Cold recovery evidence for a signed native table on an isolated cluster."""

import re
from datetime import UTC, datetime

from .drills import document_digest
from .evidence import string_set, timestamp


def observe(voters, read, document_key):
    """The adapter reads a live document and returns its body and OCC version."""
    processes = voters()
    body, version = read(document_key)
    if voters() != processes:
        raise ValueError("voters changed during document read")
    return {
        "processes": processes,
        "document_key": document_key,
        "document_sha256": document_digest(body),
        "document_version": version,
    }


def drill(
    *,
    identity,
    scope_id,
    staged,
    restore,
    voters,
    read,
    document_key,
    detach_and_restart,
):
    """Run inside the trusted recovery controller. Never load callbacks from a plan."""
    job = restore()
    before = observe(voters, read, document_key)
    detach_and_restart()
    after = observe(voters, read, document_key)
    return {
        "version": 1,
        "recovery_identity": identity,
        "scope_id": scope_id,
        "staged": staged,
        "job": job,
        "before": before,
        "after": after,
        "recovered_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def verify_native(report, probe, *, identity, scope_id, inventory_sha256, copy):
    """Replay the controller's pinned observations without refreshing their time."""
    if set(probe) != {
        "report",
        "report_sha256",
        "table_name",
        "idempotency_key",
        "destination_primary_key_policy_id",
        "manifest_policy_generation",
        "document_key",
        "document_sha256",
        "voters",
    } or any(
        not isinstance(probe[key], str) or not probe[key].strip()
        for key in probe.keys() - {"voters", "manifest_policy_generation"}
    ):
        raise ValueError("invalid native probe")
    generation = probe["manifest_policy_generation"]
    roster = string_set(probe["voters"])
    if (
        not roster
        or type(generation) is not int
        or not 0 < generation < 2**64
        or not re.fullmatch("[0-9a-f]{32}", probe["destination_primary_key_policy_id"])
        or not re.fullmatch("[0-9a-f]{64}", probe["document_sha256"])
        or type(report["version"]) is not int
        or report["version"] != 1
        or report["recovery_identity"] != identity
        or report["scope_id"] != scope_id
        or timestamp(report["recovered_at"]) > datetime.now(UTC)
    ):
        raise ValueError("native recovery identity or policy mismatch")
    staged = report["staged"]
    job = report["job"]
    if (
        type(staged["version"]) is not int
        or staged["version"] != 1
        or staged["status"] != "staged"
        or staged["inventory_sha256"] != inventory_sha256
        or staged["ref"] != copy["ref"]
        or staged["manifest_sha256"] != copy["sha256"]
        or type(staged["verified_object_count"]) is not int
        or staged["verified_object_count"] <= 0
        or not isinstance(staged["backup_id"], str)
        or not staged["backup_id"]
        or job["backup_id"] != staged["backup_id"]
        or job["native_manifest_sha256"] != copy["sha256"]
        or any(
            type(item["manifest_policy_generation"]) is not int
            or item["manifest_policy_generation"] != generation
            for item in (staged, job)
        )
        or any(
            job[key] != probe[key]
            for key in (
                "table_name",
                "idempotency_key",
                "destination_primary_key_policy_id",
            )
        )
        or not re.fullmatch("[1-9][0-9]{0,18}", job["job_id"])
        or job["scope"] != "table"
        or job["phase"] != "succeeded"
        or job["cancel_requested"] is not False
        or job["result"] != {"restore": "committed", "durability": "durable"}
        or any(
            type(job[key]) is not int or job[key] != count
            for key, count in (
                ("total_table_count", 1),
                ("completed_table_count", 1),
                ("published_table_count", 1),
                ("durability_pending_table_count", 0),
            )
        )
    ):
        raise ValueError("native restore does not match staged generation")
    seen = set()
    for read in (report["before"], report["after"]):
        processes = read["processes"]
        if not isinstance(processes, dict) or processes.keys() != roster:
            raise ValueError("incomplete native recovery roster")
        current = string_set(list(processes.values()))
        if (
            seen & current
            or read["document_key"] != probe["document_key"]
            or read["document_sha256"] != probe["document_sha256"]
            or type(read["document_version"]) is not int
            or not 0 < read["document_version"] < 2**64
            or read["document_version"] != report["before"]["document_version"]
        ):
            raise ValueError("unverified native cold reopen")
        seen.update(current)
    return report["recovered_at"]
