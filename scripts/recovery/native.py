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
import heapq
import json
import os
import re
import selectors
import subprocess
import time
from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path

from . import operation_control
from .authority import pin_file, read_verified_document
from .evidence import canonical_json_sha256 as document_digest
from .evidence import (
    process_ids,
    remaining_seconds,
    string_set,
    timestamp,
    unique_fields,
)
from .generations import scratch_environment
from .key_dependency import require_descriptors, valid_nonempty_pin, valid_source_pin
from .manifest_trust import match_trust, policy_binding, trust_pin


def verification_deadline(args, now):
    """Share a retained copy's cutoff or start a standalone verification."""
    deadline = getattr(args, "copy_deadline", now + args.timeout)
    if budget := operation_control.current():
        deadline = budget.limit("deadline", deadline)
    return deadline


def verification_timeout(args):
    """Charge inventory, pinning and staging to the same verifier budget."""
    now = time.monotonic()
    return verification_deadline(args, now) - now


def _bounded_report(
    command,
    *,
    timeout,
    deadline=None,
    memory_bytes,
    input=None,
    check=False,
    read_check=None,
    before_spawn=None,
    cooperative_deadline=False,
    report_limit=None,
    **options,
):
    """Drain a private binary report while feeding the worker's optional request."""
    # Leave room for decoded text, JSON containers, and the caller's inventory.
    # This bounds the controller's report buffer, not the child process's RSS.
    if type(memory_bytes) is not int or memory_bytes < 32:
        raise ValueError("invalid native report memory budget")
    limit = min(16 << 20, memory_bytes // 32)
    if report_limit is not None:
        if type(report_limit) is not int or report_limit < 1:
            raise ValueError("invalid native report limit")
        limit = min(limit, report_limit)
    if (
        options.get("stdout") != subprocess.PIPE
        or options.get("stderr") not in (subprocess.DEVNULL, subprocess.PIPE)
        or options.get("stdin") not in (None, subprocess.DEVNULL)
    ):
        raise ValueError("expected a private native report")
    pending = memoryview(input or b"")
    options["stdin"] = subprocess.PIPE if pending else subprocess.DEVNULL
    output = bytearray()
    # A verified negative probe must inspect *both* streams. Drain them
    # concurrently and charge their combined size to one private budget.
    diagnostic = bytearray() if options["stderr"] == subprocess.PIPE else None
    available = limit
    cutoff = time.monotonic() + timeout
    if deadline is not None:
        # The command may have waited for the interpreter or a disk probe
        # after computing its relative timeout. Never restart the turn here.
        cutoff = min(cutoff, deadline)

    def remaining():
        left = cutoff - time.monotonic()
        if left <= 0:
            raise subprocess.TimeoutExpired(command, timeout)
        return left

    # Limit the interval between checks even when a child has closed its
    # output early, is waiting for stdin, or has a continuously readable
    # pipe. Only disposable readers can be stopped at this boundary. A
    # writer keeps its lease through completion or the hard deadline.
    poll_ms = 250
    next_check = None

    def poll_timeout():
        nonlocal next_check
        if read_check is None:
            return remaining()
        now = time.monotonic()
        if next_check is None or now >= next_check:
            remaining()
            read_check()
            now = time.monotonic()
            next_check = now + poll_ms / 1000
        return min(remaining(), next_check - now)

    def dispatch():
        operation_control.check_interrupted()
        poll_timeout()  # A revoked or expired request cannot dispatch.
        if before_spawn is not None:
            # The scratch probe or a durable dispatch record can consume a
            # short admission lease. Check it only before the writer starts.
            before_spawn()
            operation_control.check_interrupted()
            remaining()
        argv = command
        if cooperative_deadline:
            # Local archive writers start a relative timer after CLI startup.
            # Compute it after scratch and authority checks. Leave at most
            # one poll interval (10% on short turns) for startup and cleanup.
            # The parent still enforces the original absolute cutoff.
            millis = int(remaining() * 1000)
            if millis < 1:
                raise subprocess.TimeoutExpired(command, timeout)
            millis -= min(poll_ms, millis // 10)
            argv = [*command, "--deadline-ms", str(millis)]
        return subprocess.Popen(argv, bufsize=0, **options)

    with (
        selectors.DefaultSelector() as pipes,
        dispatch() as worker,
    ):
        try:
            pipes.register(worker.stdout, selectors.EVENT_READ, output)
            if diagnostic is not None:
                pipes.register(worker.stderr, selectors.EVENT_READ, diagnostic)
            if pending:
                os.set_blocking(worker.stdin.fileno(), False)
                pipes.register(worker.stdin, selectors.EVENT_WRITE)
            while pipes.get_map():
                for key, event in pipes.select(poll_timeout()):
                    if event & selectors.EVENT_WRITE:
                        try:
                            sent = os.write(key.fd, pending[:65536])
                        except BlockingIOError:
                            continue
                        except BrokenPipeError:
                            # A worker may reject its inputs before reading stdin.
                            sent = len(pending)
                        pending = pending[sent:]
                        if not pending:
                            pipes.unregister(key.fd)
                            worker.stdin.close()
                    else:
                        block = os.read(key.fd, min(65536, available + 1))
                        if not block:
                            pipes.unregister(key.fd)
                        elif len(block) > available:
                            raise ValueError("native report exceeds memory budget")
                        else:
                            key.data.extend(block)
                            available -= len(block)
            while True:
                wait_for = poll_timeout()
                try:
                    status = worker.wait(timeout=wait_for)
                    break
                except subprocess.TimeoutExpired:
                    remaining()
            remaining()
        except BaseException:
            if worker.poll() is None:
                worker.kill()
            raise
    if check and status:
        raise subprocess.CalledProcessError(status, command)
    return subprocess.CompletedProcess(
        command, status, stdout=output, stderr=diagnostic
    )


def run_command(
    command,
    *,
    deadline,
    timeout=None,
    memory_bytes=None,
    read_check=None,
    before_spawn=None,
    cooperative_deadline=False,
    report_limit=None,
    **options,
):
    """Keep the per-command cap and charge every process to the same turn."""
    explicit_deadline = deadline is not None
    budget = operation_control.current()
    if budget is not None:
        budget.check()
        deadline = budget.limit("deadline", deadline)
        # Nested inventory probes do not always receive a budget argument.
        # A report must still fit. Mutations with discarded output keep
        # their lease and hard deadline without a report pipe.
        if options.get("stdout") == subprocess.PIPE:
            memory_bytes = budget.limit("memory_bytes", memory_bytes)
            if read_check is not None:
                # A generation or grant callback adds to the shared stop
                # condition. It cannot turn off controller cancellation.
                check_source = read_check

                def read_check():
                    budget.check()
                    check_source()

            elif budget.disposable_readers:
                read_check = budget.check
    if deadline is None:
        if timeout is None:
            raise ValueError("native command requires a time limit")
    else:
        left = remaining_seconds(deadline)
        timeout = left if timeout is None else min(timeout, left)
    try:
        if memory_bytes is None:
            if (
                read_check is not None
                or before_spawn is not None
                or cooperative_deadline
                or report_limit is not None
            ):
                raise ValueError("controlled native reports require a memory budget")
            result = subprocess.run(command, timeout=timeout, **options)
        else:
            if read_check is not None:
                options["read_check"] = read_check
            if before_spawn is not None:
                options["before_spawn"] = before_spawn
            if cooperative_deadline:
                options["cooperative_deadline"] = True
            if report_limit is not None:
                options["report_limit"] = report_limit
            result = _bounded_report(
                command,
                timeout=timeout,
                deadline=deadline,
                memory_bytes=memory_bytes,
                **options,
            )
    except subprocess.TimeoutExpired:
        if not explicit_deadline:
            raise
        # The lifecycle journal only exposes the classified error to operators.
        raise TimeoutError("native command expired") from None
    # Process creation and final output collection can exceed communicate's
    # timeout. A late mutation is reconciled from disk by the next turn.
    if read_check is not None:
        read_check()
    if budget is not None:
        budget.check()
    if deadline is not None:
        remaining_seconds(deadline)
    return result


def native_report(
    command,
    timeout=None,
    *,
    request=None,
    scratch=None,
    deadline=None,
    memory_bytes=None,
    read_check=None,
    before_spawn=None,
    cooperative_deadline=False,
):
    env = None
    if scratch is not None and (timeout is None or timeout > 0):
        # A filesystem probe on the staging mount can block before dispatch.
        if deadline is not None:
            remaining_seconds(deadline)
        start = time.monotonic()
        env = scratch_environment(scratch)
        if timeout is not None:
            timeout -= time.monotonic() - start
    if timeout is not None and timeout <= 0:
        if deadline is not None:
            raise TimeoutError("native command expired")
        raise subprocess.TimeoutExpired(command, timeout)
    run = run_command(
        command,
        deadline=deadline,
        memory_bytes=memory_bytes,
        read_check=read_check,
        before_spawn=before_spawn,
        cooperative_deadline=cooperative_deadline,
        stdin=subprocess.DEVNULL if request is None else None,
        input=request,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=timeout,
        check=True,
    )
    report = json.loads(run.stdout, object_pairs_hook=unique_fields)
    operation_control.check()
    if deadline is not None:
        remaining_seconds(deadline)
    return report


def verify_directory_control(
    binary,
    path,
    envelope,
    owner,
    ring,
    kind,
    digest,
    envelope_digest,
    *,
    deadline=None,
    memory_bytes=None,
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
        deadline=deadline,
        memory_bytes=memory_bytes,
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


def check_backup_id(backup_id):
    if (
        not isinstance(backup_id, str)
        or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", backup_id)
        or backup_id in (".", "..")
    ):
        raise ValueError("invalid backup ID")


def check_revision(revision):
    if not isinstance(revision, dict) or revision.keys() != {
        "generation",
        "updated_at_unix_ns",
    }:
        raise ValueError("invalid publication revision")
    generation = revision["generation"]
    updated = revision["updated_at_unix_ns"]
    if (
        type(generation) is not int
        or not 0 < generation < 2**64
        or type(updated) is not int
        or not -(2**127) <= updated < 2**127
    ):
        raise ValueError("invalid publication revision")


def publication_reference(backup_id, manifest_sha256, revision):
    """Encode the repository ref exactly as published, including its revision."""
    check_backup_id(backup_id)
    check_revision(revision)
    return json.dumps(
        dict(
            schema_version=1,
            backup_id=backup_id,
            manifest_sha256=manifest_sha256,
            generation=revision["generation"],
            updated_at_unix_ns=revision["updated_at_unix_ns"],
        ),
        separators=(",", ":"),
        allow_nan=False,
    ).encode()


def publication_seal(manifest_sha256, blob_count):
    """Reconstruct the exact portable seal from authenticated manifest facts."""
    return json.dumps(
        dict(
            schema_version=1,
            manifest_sha256=manifest_sha256,
            blob_count=blob_count,
            representation="portable",
        ),
        separators=(",", ":"),
        allow_nan=False,
    ).encode()


def generation_digest(members, *, blobs=()):
    """Commit to control files and native objects in canonical path order.

    Staging already holds the decoded object list. Sort references to it
    instead of allocating another path and metadata dictionary per blob.
    Provider inventories can pass their complete member map directly.
    """
    controls = (
        (name, members[name]["size_bytes"], members[name]["sha256"])
        for name in sorted(members)
    )
    objects = (
        (
            "blobs/sha256/" + obj["content_sha256"],
            obj["logical_size_bytes"],
            obj["content_sha256"],
        )
        for obj in sorted(blobs, key=lambda item: item["content_sha256"])
    )
    digest = hashlib.sha256(b"antfly/native-repository/generation/v1\x00")
    previous = None
    for name, size, content in heapq.merge(controls, objects):
        if name == previous:
            raise ValueError("duplicate native publication member")
        previous = name
        digest.update(
            json.dumps(
                [name, size, content],
                ensure_ascii=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("ascii")
        )
        digest.update(b"\n")
    return digest.hexdigest()


def observe(voters, read, document_key, roster, *prior, same_as=None):
    """The adapter reads a live document and returns its body and OCC version."""
    processes = deepcopy(voters())
    current = process_ids(processes, roster)
    if same_as is not None and processes != same_as["processes"]:
        raise ValueError("voters changed during native successor write")
    if any(current.intersection(item["processes"].values()) for item in prior):
        raise ValueError("native recovery reused a voter")
    body, version = read(document_key)
    if voters() != processes:
        raise ValueError("voters changed during document read")
    return {
        "processes": processes,
        "document_key": document_key,
        "document_sha256": document_digest(body),
        "document_version": version,
    }


def check_stage(staged):
    if not isinstance(staged, dict):
        raise ValueError("invalid native staging receipt")
    check_backup_id(staged.get("backup_id"))
    check_revision(staged.get("reference_revision"))
    pin = trust_pin(staged)
    if (
        type(staged.get("version")) is not int
        or staged["version"] != 1
        or staged.get("status") != "staged"
        or not valid_nonempty_pin(staged.get("manifest_sha256"))
        or type(staged.get("verified_object_count")) is not int
        or staged["verified_object_count"] < 2  # Catalog and at least one shard.
        or not valid_nonempty_pin(staged.get("inventory_sha256"))
        or not valid_nonempty_pin(staged.get("generation_sha256"))
        or type(staged.get("manifest_policy_generation")) is not int
        or staged["manifest_policy_generation"] != pin["generation"]
    ):
        raise ValueError("invalid native staging receipt")
    return pin


def require_distinct_attestations(rows):
    """Each manifest in a staged selection needs its own detached signature set."""
    string_set([row["manifest_trust"]["signature_set_sha256"] for row in rows])


def stage_rows(report):
    """Index one atomic publication without trusting a caller-supplied row position."""
    if not isinstance(report, dict):
        raise ValueError("invalid native staging report")
    if "generations" not in report:
        check_stage(report)
        string_set([report.get("ref")])
        if "blob_count" in report:
            raise ValueError("missing native staging generations")
        return {report["ref"]: report}
    rows = report["generations"]
    if (
        report.keys()
        != {"version", "status", "inventory_sha256", "blob_count", "generations"}
        or type(report["version"]) is not int
        or report["version"] != 1
        or report["status"] != "staged"
        or not valid_source_pin(report["inventory_sha256"])
        or not isinstance(rows, list)
        or len(rows) < 2
        or type(report["blob_count"]) is not int
    ):
        raise ValueError("invalid native staging batch")
    repositories, policies = set(), {}
    for row in rows:
        pin = check_stage(row)
        repositories.add(pin["repository_id"])
        identity, pair = policy_binding(pin)
        if (
            "generations" in row
            or "blob_count" in row
            or row.get("inventory_sha256") != report["inventory_sha256"]
            or not valid_source_pin(row.get("generation_sha256"))
            or policies.setdefault(identity, pair) != pair
        ):
            raise ValueError("inconsistent native staging batch")
    for field in ("ref", "backup_id", "manifest_sha256", "generation_sha256"):
        string_set([row.get(field) for row in rows])
    require_distinct_attestations(rows)
    counts = [row["verified_object_count"] for row in rows]
    if len(repositories) != 1 or not max(counts) <= report["blob_count"] <= sum(counts):
        raise ValueError("inconsistent staged repository or object count")
    return {row["ref"]: row for row in rows}


def audited_stages(report, copies, inventory_digest):
    """Reconcile the full selection once, including blobs shared across refs."""
    rows = stage_rows(report)
    blobs = set()
    for ref, row in rows.items():
        copy = copies.get(ref)
        if (
            copy is None
            or copy.get("scope") != "archive_wrapping_keys"
            or row.get("inventory_sha256") != inventory_digest
            or row["backup_id"] != copy["backup_id"]
            or row["manifest_sha256"] != copy["manifest_sha256"]
            or row["verified_object_count"] != len(copy["wrappers"])
            or not valid_source_pin(row.get("generation_sha256"))
        ):
            raise ValueError("staged generation differs from signed repository audit")
        require_descriptors(copy)
        match_trust(copy, row)
        blobs.update(wrapper["content_sha256"] for wrapper in copy["wrappers"])
    if "generations" in report and report["blob_count"] != len(blobs):
        raise ValueError("staged blob count differs from signed repository audit")
    return rows


def check_admission(staged, job, probe):
    """Match the admitted historical policy before trusting the restored data."""
    pin = check_stage(staged)
    if (
        any(
            job.get(key) != probe[key]
            for key in (
                "table_name",
                "idempotency_key",
                "destination_primary_key_policy_id",
            )
        )
        or job.get("native_manifest_sha256") != staged["manifest_sha256"]
        or job.get("backup_id") != staged["backup_id"]
        or type(job.get("manifest_policy_generation")) is not int
        or job["manifest_policy_generation"] != pin["generation"]
        or any(
            job.get("manifest_" + field) != pin[field]
            for field in ("repository_id", "mldsa_key_sha256", "slhdsa_key_sha256")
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
        raise ValueError(
            "native restore admission or completion differs from staged trust"
        )


def check_plan(staged, probe, inventory_sha256, copy):
    check_stage(staged)
    match_trust(copy, staged)
    fields = {
        "table_name",
        "idempotency_key",
        "destination_primary_key_policy_id",
        "manifest_policy_generation",
        "document_key",
        "document_sha256",
        "voters",
        "generation_sha256",
        "successor_document_sha256",
    }
    if (
        not valid_source_pin(probe.get("generation_sha256"))
        or staged.get("generation_sha256") != probe["generation_sha256"]
    ):
        raise ValueError("native restore differs from pinned publication")
    successor = probe.get("successor_document_sha256")
    if not valid_source_pin(successor) or successor == probe["document_sha256"]:
        raise ValueError("expected a distinct native recovery write")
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
        or staged["manifest_policy_generation"] != generation
        or staged["inventory_sha256"] != inventory_sha256
        or not valid_source_pin(inventory_sha256)
        or staged["ref"] != copy["ref"]
        or staged["manifest_sha256"] != copy["sha256"]
    ):
        raise ValueError("native restore does not match staged generation")
    return roster


def check_observations(probe, roster, *observations):
    seen = set()
    for read in observations:
        processes = read["processes"]
        current = process_ids(processes, roster)
        if (
            seen & current
            or read["document_key"] != probe["document_key"]
            or read["document_sha256"] != probe["document_sha256"]
            or type(read["document_version"]) is not int
            or not 0 < read["document_version"] < 2**64
            or read["document_version"] != observations[0]["document_version"]
        ):
            raise ValueError("unverified native cold reopen")
        seen.update(current)


def check_successor(probe, roster, before, after, written, *reopened):
    """The detached cluster must persist a distinct edit through a second restart."""
    successor = dict(probe, document_sha256=probe["successor_document_sha256"])
    check_observations(successor, roster, written, *reopened)
    if (
        written["processes"] != after["processes"]
        or written["document_version"] == after["document_version"]
        or any(
            set(read["processes"].values()).intersection(before["processes"].values())
            for read in reopened
        )
    ):
        raise ValueError("unverified native successor write")


def drill(
    *,
    identity,
    scope_id,
    staged,
    restore,
    voters,
    read,
    expected,
    inventory_sha256,
    copy,
    detach_and_restart,
    write_successor,
    restart,
):
    """Run inside the trusted recovery controller. Never load callbacks from a plan."""
    selected = stage_rows(staged).get(copy["ref"])
    if selected is None:
        raise ValueError("missing staged native generation")
    staged = deepcopy(selected)
    expected = deepcopy(expected)
    roster = check_plan(staged, expected, inventory_sha256, copy)
    job = deepcopy(restore())
    check_admission(staged, job, expected)
    before = observe(voters, read, expected["document_key"], roster)
    check_observations(expected, roster, before)
    detach_and_restart()
    after = observe(voters, read, expected["document_key"], roster, before)
    check_observations(expected, roster, before, after)
    write_successor(expected["document_key"])
    written = observe(voters, read, expected["document_key"], roster, same_as=after)
    check_successor(expected, roster, before, after, written)
    restart()
    reopened = observe(voters, read, expected["document_key"], roster, before, written)
    check_successor(expected, roster, before, after, written, reopened)
    return {
        "version": 1,
        "recovery_identity": identity,
        "scope_id": scope_id,
        "staged": staged,
        "job": job,
        "before": before,
        "after": after,
        "written": written,
        "reopened": reopened,
        "recovered_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def read_observations(base, probe, observed, *, observations=pin_file):
    """Bind the same controller file at local receipt issuance and fleet replay."""
    if not isinstance(probe, dict) or not isinstance(probe["report"], str):
        raise ValueError("invalid native report pin")
    path = base / probe["report"]
    pins = observations(path)
    observed.extend(pins)
    return read_verified_document(
        pins, probe["report_sha256"], "native recovery report differs from plan"
    )


def verify_native(
    report,
    probe,
    *,
    identity,
    scope_id,
    inventory_sha256,
    copy,
):
    """Replay the controller's pinned observations without refreshing their time."""
    if not {"report", "report_sha256"} <= probe.keys() or not all(
        isinstance(probe[k], str) and probe[k].strip()
        for k in ("report", "report_sha256")
    ):
        raise ValueError("invalid native report")
    expected = {k: v for k, v in probe.items() if k not in {"report", "report_sha256"}}
    if (
        type(report["version"]) is not int
        or report["version"] != 1
        or report["recovery_identity"] != identity
        or report["scope_id"] != scope_id
        or timestamp(report["recovered_at"]) > datetime.now(UTC)
    ):
        raise ValueError("native recovery identity or policy mismatch")
    staged = report["staged"]
    roster = check_plan(staged, expected, inventory_sha256, copy)
    check_admission(staged, report["job"], expected)
    check_observations(expected, roster, report["before"], report["after"])
    check_successor(
        expected,
        roster,
        report["before"],
        report["after"],
        report["written"],
        report["reopened"],
    )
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


def match_signed_publications(probes, scopes):
    """Match signed generations and return the earliest allowed restore per copy."""
    latest = {}
    for scope in scopes:
        for publication in scope.get("signed_repositories", ()):
            locator = publication["scope_id"], publication["ref"]
            pin = probes.get(locator, {}).get("generation_sha256")
            if not valid_source_pin(pin) or pin != publication["generation_sha256"]:
                raise ValueError(
                    "native cold recovery differs from signed provider publication"
                )
            compared = timestamp(publication["compared_at"])
            latest[locator] = max(latest.get(locator, compared), compared)
    return latest


def replay_native(
    probe, row, manifest, completed, identity, observed, *, observations=pin_file
):
    """Recheck the operator's observations against the independent retention audit."""
    if probe is None or row["native_report_sha256"] != probe["report_sha256"]:
        raise ValueError("missing or mismatched native recovery pin")
    report = read_observations(Path.cwd(), probe, observed, observations=observations)
    recovered = verify_native(
        report,
        probe,
        identity=identity,
        scope_id=row["scope_id"],
        inventory_sha256=row["inventory_sha256"],
        copy={
            "ref": manifest["ref"],
            "sha256": manifest["expected_sha256"],
            "manifest_trust": manifest["manifest_trust"],
        },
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
        "generation_sha256": probe["generation_sha256"],
        "successor_write_verified": True,
        "job_id": job["job_id"],
        "manifest_trust": manifest["manifest_trust"],
        "manifest_policy_generation": job["manifest_policy_generation"],
        "destination_primary_key_policy_id": job["destination_primary_key_policy_id"],
    }
