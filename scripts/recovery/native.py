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

import hashlib
import json
import re
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from .evidence import canonical_json_sha256 as document_digest
from .evidence import string_set, timestamp, unique_fields
from .generations import recovery_generation, scratch_environment
from .key_dependency import valid_source_pin


def native_report(command, timeout, *, request=None, scratch=None):
    if timeout <= 0:
        raise subprocess.TimeoutExpired(command, timeout)
    run = subprocess.run(
        command,
        stdin=subprocess.DEVNULL if request is None else None,
        input=request,
        env=scratch_environment(scratch) if scratch is not None else None,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=timeout,
        check=True,
    )
    return json.loads(run.stdout, object_pairs_hook=unique_fields)


def verify_directory_control(
    binary, path, envelope, owner, ring, kind, digest, envelope_digest
):
    """Authenticate a direct directory control against its exact pinned envelope."""
    report = native_report(
        [
            binary,
            "storage",
            "verify-directory-manifest",
            path,
            envelope,
            owner,
            ring,
            kind,
            "0",
            "0",
        ],
        30,
    )
    validate_directory_control(report, kind, digest, envelope_digest)


def validate_directory_control(report, kind, digest, envelope_digest):
    if (
        report.get("format") != "directory_manifest_artifact"
        or report.get("kind") != kind
        or any(
            type(report.get(k)) is not int or report[k] != 0
            for k in ("manifest_id", "sequence", "aes256_gcm_frames")
        )
        or report.get("sha256") != digest
        or report.get("envelope_sha256") != envelope_digest
    ):
        raise ValueError("directory control differs from physical owner")


def generation_digest(members):
    """Commit to the exact published paths, lengths and bytes for one generation."""
    digest = hashlib.sha256(b"antfly/native-repository/generation/v1\x00")
    for name in sorted(members):
        item = members[name]
        digest.update(
            json.dumps(
                [name, item["size_bytes"], item["sha256"]],
                ensure_ascii=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("ascii")
        )
        digest.update(b"\n")
    return digest.hexdigest()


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


def read_observations(base, probe, observed):
    """Bind the same controller file at local receipt issuance and fleet replay."""
    if not isinstance(probe, dict) or not isinstance(probe["report"], str):
        raise ValueError("invalid native report pin")
    path = base / probe["report"]
    observed.append(recovery_generation(path))
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != probe["report_sha256"]:
        raise ValueError("native recovery report differs from plan")
    return json.loads(raw, object_pairs_hook=unique_fields)


def verify_native(
    report,
    probe,
    *,
    identity,
    scope_id,
    inventory_sha256,
    copy,
    require_generation=True,
):
    """Replay the controller's pinned observations without refreshing their time."""
    fields = {
        "report",
        "report_sha256",
        "table_name",
        "idempotency_key",
        "destination_primary_key_policy_id",
        "manifest_policy_generation",
        "document_key",
        "document_sha256",
        "voters",
    }
    if require_generation or "generation_sha256" in probe:
        fields.add("generation_sha256")
        if (
            not valid_source_pin(probe.get("generation_sha256"))
            or report["staged"]["generation_sha256"] != probe["generation_sha256"]
        ):
            raise ValueError("native restore differs from pinned publication")
    if set(probe) != fields or any(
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


def native_probes(recovery):
    if "native_probes" not in recovery:
        return {}
    scopes = recovery["native_probes"]
    if not isinstance(scopes, dict) or not scopes:
        raise ValueError("invalid native recovery scopes")
    pins = {}
    for scope, probes in scopes.items():
        if not isinstance(probes, dict) or not probes or not scope.strip():
            raise ValueError("invalid native recovery scope")
        for ref, probe in probes.items():
            if not ref.strip() or not isinstance(probe, dict):
                raise ValueError("invalid native recovery reference")
            pins[scope, ref] = probe
    return pins


def match_signed_publications(recovery, scopes):
    """Bind each independently verified provider publication to its cold drill."""
    probes = native_probes(recovery)
    for scope in scopes:
        for publication in scope.get("signed_repositories", ()):
            locator = publication["scope_id"], publication["ref"]
            pin = probes.get(locator, {}).get("generation_sha256")
            if not valid_source_pin(pin) or pin != publication["generation_sha256"]:
                raise ValueError(
                    "native cold recovery differs from signed provider publication"
                )


def replay_native(
    probe, row, manifest, completed, identity, observed, *, require_generation
):
    """Recheck the operator's observations against the independent retention audit."""
    if probe is None or row["native_report_sha256"] != probe["report_sha256"]:
        raise ValueError("missing or mismatched native recovery pin")
    report = read_observations(Path.cwd(), probe, observed)
    recovered = verify_native(
        report,
        probe,
        identity=identity,
        scope_id=row["scope_id"],
        inventory_sha256=row["inventory_sha256"],
        copy={"ref": manifest["ref"], "sha256": manifest["expected_sha256"]},
        require_generation=require_generation,
    )
    staged = report["staged"]
    job = report["job"]
    # The audit and controller timestamps have second precision.
    # The server timestamps have millisecond precision.
    start_ms = int(completed.timestamp()) * 1000
    end_ms = (int(timestamp(recovered).timestamp()) + 1) * 1000
    if (
        type(job["created_at_ms"]) is not int
        or type(job["updated_at_ms"]) is not int
        or not start_ms <= job["created_at_ms"] <= job["updated_at_ms"] < end_ms
        or recovered != row["recovered_at"]
        or manifest["backup_id"] != staged["backup_id"]
        or any(
            type(manifest[key]) is not int or manifest[key] != staged[key]
            for key in ("manifest_policy_generation", "verified_object_count")
        )
    ):
        raise ValueError("native recovery differs from independent audit")
    # Only link the job and policy identities, never the document or process IDs.
    return {
        "report_sha256": probe["report_sha256"],
        **(
            {"generation_sha256": probe["generation_sha256"]}
            if "generation_sha256" in probe
            else {}
        ),
        "job_id": job["job_id"],
        "manifest_policy_generation": job["manifest_policy_generation"],
        "destination_primary_key_policy_id": job["destination_primary_key_policy_id"],
    }
