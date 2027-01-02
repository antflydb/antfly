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

"""Shared archive authentication, encrypted Lite and managed table recovery checks."""

import hashlib
import json
import re
import stat
import subprocess
import tempfile
import time
from contextlib import contextmanager
from copy import copy
from pathlib import Path

from recovery.authority import (
    confirm_recovery_digest,
    managed_inputs,
    open_pinned,
    pin_executable,
    pin_file,
    read_bytes,
    read_managed_proof,
)
from recovery.generations import (
    current_generations,
    recovery_generation,
    scratch_environment,
    scratch_identity,
)

from recovery.evidence import canonical_json_sha256 as document_digest
from recovery.evidence import (
    VerificationError,
    bounded_recovery_chunks,
    file_generation,
    remaining_seconds,
    unique_fields,
)
from recovery.archives import (
    PLAIN_AFE_PAYLOADS,
    lite_probe_digest,
    managed_table_inventory,
    managed_dependencies,
    valid_archive_size,
    valid_lite_recovery,
    validate_managed_restore,
)
from recovery.key_dependency import (
    archive_ciphers,
    EnvelopeDependency,
    descriptor_fields,
    valid_nonempty_pin,
)
from recovery.native import run_command


def recovery_deadline(args):
    deadline = getattr(args, "deadline", None)
    limit = time.monotonic() + args.timeout_seconds
    return limit if deadline is None else min(deadline, limit)


def pin_recovery_cli(args):
    """Bind an operation-local profile to its executable mount and target."""
    args.cli_pins = pin_executable(args.antfly)
    return args.cli_pins


def recovery_cli(args, work, observed=(), *, report_memory_bytes=None):
    deadline = recovery_deadline(args)
    # Direct callers start their own command sequence. A prepared provider
    # drill must instead retain the generation selected before acquisition.
    pins = getattr(args, "cli_pins", None) or pin_executable(args.antfly)
    cli = pins[-1][0]
    staging = scratch_identity(work, private=True)

    def confirm():
        if not current_generations([staging]):
            raise VerificationError("private recovery scratch directory changed")
        if not current_generations(pins):
            raise VerificationError("Antfly recovery executable changed")
        # The archive and cold destination join the same list after acquisition.
        # Recheck them across each command, including final inspection.
        if not current_generations(observed):
            raise VerificationError("recovery inputs changed during verification")

    def antfly(*command):
        confirm()
        # Standalone denial drills inspect stderr. Lifecycle archive checks
        # consume only a bounded JSON report and discard all diagnostics.
        outputs = (
            dict(capture_output=True)
            if report_memory_bytes is None
            else dict(stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        )
        result = run_command(
            [str(cli), *map(str, command)],
            deadline=None,
            memory_bytes=report_memory_bytes,
            stdin=subprocess.DEVNULL,
            cwd=work,
            env=scratch_environment(work),
            timeout=remaining_seconds(deadline),
            check=False,
            **outputs,
        )
        remaining_seconds(deadline)
        confirm()
        remaining_seconds(deadline)
        return result

    return antfly


def verify_recovery_archive(antfly, archive, archive_keyring, size, digest):
    verified = antfly(
        "backup",
        "verify",
        "--input",
        archive,
        "--keyring",
        archive_keyring,
        "--max-input-bytes",
        size,
    )
    if verified.returncode:
        raise VerificationError("Antfly could not authenticate the retained archive")
    protection = json.loads(verified.stdout, object_pairs_hook=unique_fields)
    if (
        protection["format"] != "afe"
        or not valid_archive_size(protection["size_bytes"])
        or protection["size_bytes"] != size
        or not valid_nonempty_pin(digest)
        or protection["sha256"] != digest
    ):
        raise VerificationError(
            "authenticated archive differs from the retained inventory"
        )
    try:
        EnvelopeDependency.read(protection, "afe", required=True)
    except (ValueError, TypeError, KeyError) as exc:
        raise VerificationError("invalid authenticated archive dependency") from exc
    return protection


def restore_lite_document(
    antfly,
    archive,
    archive_keyring,
    destination,
    file_keyring,
    document_key,
    document_sha256,
    archive_sha256,
    observed,
):
    lite = ("lite", "--file-keyring", file_keyring)
    restored = antfly(
        *lite,
        "restore",
        archive,
        "--out",
        destination,
        "--keyring",
        archive_keyring,
        "--source-sha256",
        archive_sha256,
    )
    if restored.returncode:
        raise VerificationError("Antfly could not restore the retained archive to Lite")
    # Pin the closed restore before the first cold open. Both the denial
    # and the canary must refer to the file inspected for the final receipt.
    info = destination.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not info.st_size:
        raise VerificationError("expected a private restored Lite file")
    observed.append((destination, file_generation(info)))
    return check_lite_document(
        antfly, destination, file_keyring, document_key, document_sha256, observed
    )


def verify_denial_diagnostic(stdout, stderr, command, reason):
    """Accept only the requested Antfly failure, without exposing process output."""
    lines = stderr.splitlines()
    if (
        stdout
        or not lines
        or not lines[-1].startswith(f"antfly {command}: ".encode())
        or not lines[-1].endswith(f" (error.{reason})".encode())
    ):
        raise VerificationError("missing expected recovery rejection diagnostic")


def check_lite_document(
    antfly, destination, file_keyring, document_key, document_sha256, observed
):
    def confirm():
        if not current_generations(observed):
            raise VerificationError(
                "archive, destination or keyrings changed during Lite verification"
            )

    confirm()
    denied = antfly("lite", "status", destination)
    if denied.returncode != 1:
        raise VerificationError("unverified Lite rejection without its file keyring")
    verify_denial_diagnostic(
        denied.stdout, denied.stderr, "lite", "LiteFileKeyRequired"
    )
    confirm()
    found = antfly(
        "lite",
        "--file-keyring",
        file_keyring,
        "lookup",
        destination,
        "--key",
        document_key,
        "--readonly",
    )
    if found.returncode:
        raise VerificationError("Antfly could not read the recovery document")
    probe = verify_lite_document(found.stdout, document_key, document_sha256)
    confirm()
    return probe


def verify_lite_document(raw, document_key, document_sha256):
    """Verify the exact row identity and full source after a cold reopen."""
    row = json.loads(raw, object_pairs_hook=unique_fields)
    if row.get("found") is not True or row.get("_id") != document_key:
        raise VerificationError("recovery document was not found")
    actual = document_digest(row["_source"])
    if actual != document_sha256:
        raise VerificationError("restored document differs from the expected digest")
    return lite_probe_digest(row["_id"], actual)


def authenticate_download(args, antfly, archive, archive_keyring, observed):
    """Pin the downloaded file before the first CLI read in either restore mode."""
    observed.append(recovery_generation(archive))
    protection = verify_recovery_archive(
        antfly, archive, archive_keyring, args.archive_size, args.archive_sha256
    )
    if not current_generations(observed):
        raise VerificationError("recovery inputs changed during archive authentication")
    return protection


def restore_lite_archive(args, work, archive, archive_keyring, file_keyring, observed):
    """Authenticate, restore and inventory a downloaded version in private scratch."""
    deadline = recovery_deadline(args)
    antfly = recovery_cli(args, work, observed)
    protection = authenticate_download(args, antfly, archive, archive_keyring, observed)
    archive_report = lite_archive_evidence(protection)
    destination = work / "recovered.aflite"
    probe = restore_lite_document(
        antfly,
        archive,
        archive_keyring,
        destination,
        file_keyring,
        args.document_key,
        args.document_sha256,
        args.archive_sha256,
        observed,
    )
    closed = recovery_generation(destination)
    proof = inspect_destination(antfly, destination, file_keyring)
    # Distinguish a replaced destination from an inconsistent inspector
    # receipt. The pinned read still checks for changes during hashing.
    if not current_generations((closed,)):
        raise VerificationError("Lite destination replaced or changed during inventory")
    confirm_recovery_digest(closed, proof["sha256"], deadline)
    return {
        "archive": archive_report,
        "lite_restore": lite_restore_evidence(proof, probe),
    }


def lite_restore_evidence(file_protection, probe):
    """Publish only after the unkeyed open failed and the cold document matched."""
    if not valid_nonempty_pin(probe):
        raise VerificationError("missing verified Lite probe")
    return {
        "file_key_required": True,
        "file_protection": file_protection,
        "lite_probe_sha256": probe,
    }


def inspect_destination(antfly, destination, file_keyring):
    # A point lookup alone exercises only the pages needed for the canary.
    # Reopen the closed file in a separate process for the full inventory.
    inspected = antfly(
        "--no-agent",
        "backup",
        "inspect",
        "--input",
        destination,
        "--file-keyring",
        file_keyring,
        "--staging-dir",
        destination.parent,
    )
    if inspected.returncode:
        raise VerificationError("Antfly could not inspect the recovered Lite file")
    report = json.loads(inspected.stdout, object_pairs_hook=unique_fields)
    source = report["source"]
    protection = source["file_protection"]
    # Validate the native receipt before projecting it into the portable
    # inventory. Projection omits redundant object IDs and cipher aliases.
    try:
        EnvelopeDependency.read(protection, "aflite", required=True)
    except (KeyError, TypeError, ValueError) as exc:
        raise VerificationError("incomplete encrypted Lite recovery inventory") from exc
    proof = {
        "sha256": source["sha256"],
        "file_id": protection["file_id"],
        **descriptor_fields(protection),
        "envelope_cipher": protection.get("envelope_cipher"),
        "cipher": protection["cipher"],
        "wrapping_key_id": protection["wrapping_key_id"],
        "documents": report["inventory"]["documents"],
    }
    # The native inspector can finish scanning and authenticate the file
    # while reporting incomplete counts or unresolved dependencies. Do not
    # attest the projected document inventory in that case.
    completeness = report.get("completeness")
    if (
        not isinstance(completeness, dict)
        or completeness.get("scan_complete") is not True
        or completeness.get("counts_complete") is not True
        or completeness.get("dependency_analysis_complete") is not True
        or completeness.get("failure_code") is not None
        or source["format"] != "lite"
        or not valid_lite_recovery(proof)
    ):
        raise VerificationError("incomplete encrypted Lite recovery inventory")
    return proof


def lite_archive_evidence(protection):
    suites = archive_ciphers(protection)
    # Lite backups can be classified as "other" by the archive reader.
    # Require the actual encrypted Lite restore and known document read
    # below before attesting any such payload.
    if (
        protection.get("payload_format") not in PLAIN_AFE_PAYLOADS
        or suites is None
        or not isinstance(protection.get("wrapping_key_id"), str)
        or not protection["wrapping_key_id"].strip()
        or not isinstance(protection.get("stream_id"), str)
        or not re.fullmatch("[0-9a-f]{32}", protection["stream_id"])
        or not valid_archive_size(protection["size_bytes"])
    ):
        raise VerificationError("expected an authenticated plain AFE archive")
    return archive_evidence(protection, suites)


def archive_evidence(protection, suites):
    """Use the same authenticated stream identity for both recovery modes."""
    return {
        "sha256": protection["sha256"],
        "size_bytes": protection["size_bytes"],
        **suites,
        **descriptor_fields(protection),
        "stream_id": protection["stream_id"],
        "payload_format": protection["payload_format"],
        "wrapping_key_id": protection["wrapping_key_id"],
    }


def archive_authority(keyring, profile=None):
    """Observe the configured mount and resolved keyring before provider I/O."""
    try:
        observed = list(pin_file(keyring))
    except ValueError as exc:
        raise VerificationError("invalid archive keyring") from exc
    resolved = observed[-1][0]
    if profile is not None:
        try:
            _, _, authority = managed_inputs(profile)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise VerificationError("invalid managed recovery authority") from exc
        observed.extend(authority)
    return resolved, observed


def recovery_keyrings(archive, destination, profile=None):
    source, observed = archive_authority(archive, profile)
    target, destination_inputs = archive_authority(destination)
    if source.samefile(target):
        raise VerificationError(
            "archive and destination require separate keyring files"
        )
    observed.extend(destination_inputs)
    return source, target, observed


def private_download(archive, size):
    """Only authenticate a complete, independent file in private staging."""
    info = archive.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != size:
        raise VerificationError("expected a private archive of the pinned size")
    return archive, file_generation(info)


def require_fields(value, names):
    if not isinstance(value, dict) or value.keys() != set(names):
        raise ValueError("invalid recovery fields")


def restore_snapshot(args, source_pins, work, authority):
    # Inspect a private copy. A lookup alone need not read all encrypted pages.
    keyring = args.file_keyring
    target = work / "recovered.aflite"
    digest = hashlib.sha256()
    remaining_seconds(args.deadline)
    with open_pinned(source_pins) as (retained, size):
        if not size or size != args.archive_size:
            raise VerificationError("snapshot size differs from inventory")
        with target.open("xb") as restored:
            for chunk in bounded_recovery_chunks(retained, size, args.deadline):
                digest.update(chunk)
                restored.write(chunk)
    remaining_seconds(args.deadline)
    if digest.hexdigest() != args.archive_sha256:
        raise VerificationError("snapshot differs from inventory")
    generation = private_download(target, args.archive_size)
    if not current_generations(authority):
        raise VerificationError("snapshot keyring changed during acquisition")
    observed = (*authority, generation)
    cli = recovery_cli(args, work, observed)
    canary = check_lite_document(
        cli,
        target,
        keyring,
        args.document_key,
        args.document_sha256,
        observed,
    )
    proof = inspect_destination(cli, target, keyring)
    if proof["sha256"] != args.archive_sha256 or not current_generations([generation]):
        raise VerificationError("snapshot changed during recovery")
    return {"lite_restore": lite_restore_evidence(proof, canary)}


def load_managed_recovery_checks(path, observed):
    sources = pin_file(path)
    observed.extend(sources)
    raw = read_bytes(sources)
    config = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(config, dict)
        or not {"version", "tables", "probes"}
        <= config.keys()
        <= {"version", "tables", "ordinary_tables", "probes"}
        or type(config["version"]) is not int
        or config["version"] not in (1, 2)
        or not isinstance(config["probes"], list)
    ):
        raise VerificationError("invalid managed recovery checks")
    tables, _ = managed_table_inventory(config)
    covered = set()
    grant_roles = {}
    projected = set()
    private_reads = set()
    fingerprints = {}
    required = {
        "table",
        "key",
        "proof_file",
        "public_sha256",
        "decrypted_json_sha256",
        "private_columns_sha256",
    }
    proof_fields = ["proof_file"]
    if config["version"] == 2:
        required.add("public_proof_file")
        proof_fields.append("public_proof_file")
    for probe in config["probes"]:
        if (
            not isinstance(probe, dict)
            or not (
                probe.keys() == required
                or (
                    config["version"] == 2
                    and probe.keys() == required | {"projected_decrypt"}
                    and probe["projected_decrypt"] is True
                )
            )
            or probe["table"] not in tables
            or any(
                not isinstance(probe[field], str) or not probe[field]
                for field in ("key", *proof_fields)
            )
            or any(
                not isinstance(probe[field], str)
                or not re.fullmatch(r"[0-9a-f]{64}", probe[field])
                for field in ("public_sha256", "decrypted_json_sha256")
            )
        ):
            raise VerificationError("invalid managed recovery probe")
        columns = probe["private_columns_sha256"]
        if columns is not None and (
            not isinstance(columns, dict)
            or not columns
            or any(
                not name
                or not isinstance(digest, str)
                or not re.fullmatch(r"[0-9a-f]{64}", digest)
                for name, digest in columns.items()
            )
        ):
            raise VerificationError("invalid protected column digests")
        # A projected document grant may legitimately omit every secret.
        # Such a control alone cannot establish private data recovery.
        if probe.get("projected_decrypt"):
            projected.add(probe["table"])
        if (
            columns is not None
            or probe["public_sha256"] != probe["decrypted_json_sha256"]
        ):
            private_reads.add(probe["table"])
        # The checks digest binds paths, so a copied grant must still count
        # only once. Keep content pins private to this invocation and its
        # cold reader. The public receipt contains no grant identifiers.
        proof_pins = {}
        for field in proof_fields:
            proof = path.parent / probe[field]
            pins = pin_file(proof)
            observed.extend(pins)
            generation = pins[-1][1]
            if generation not in fingerprints:
                try:
                    raw_proof = read_managed_proof(pins)
                except ValueError as exc:
                    raise VerificationError("invalid managed recovery proof") from exc
                fingerprints[generation] = hashlib.sha256(raw_proof).hexdigest()
                del raw_proof
            proof_pins[field] = fingerprints[generation]
            probe[field] = str(pins[-1][0])
        probe["proof_pins"] = proof_pins
        if len(set(proof_pins.values())) != len(proof_fields):
            raise VerificationError("expected independent public and decrypt proofs")
        # One grant cannot both allow and deny the same read on the
        # restored snapshot, even if the plan uses different file paths.
        for field, digest in proof_pins.items():
            grant = (probe["table"], probe["key"], digest)
            role = (
                field,
                field == "proof_file" and probe.get("projected_decrypt", False),
            )
            if grant_roles.setdefault(grant, role) != role:
                raise VerificationError("conflicting managed recovery grant roles")
        identity = (probe["table"], probe["key"], tuple(proof_pins.values()))
        if identity in covered:
            raise VerificationError("duplicate managed recovery probe")
        covered.add(identity)
    if {table for table, _, _ in covered} != set(tables):
        raise VerificationError("expected a recovery probe for each managed table")
    if not projected <= private_reads:
        raise VerificationError("expected a private read for each projected table")
    return config, hashlib.sha256(raw).hexdigest()


def restore_managed_archive(
    args,
    work,
    archive,
    archive_keyring,
    directory_keyring,
    config,
    checks_sha256,
    observed,
):
    """Authenticate a retained stream and cold-read the managed tables under grants."""
    if not args.directory_owner.strip():
        raise VerificationError("expected a recovery directory owner")
    profile = {
        "archive_keyring": archive_keyring,
        "options": args.managed_options,
        "operator_secret": args.managed_operator_secret,
    }
    checks = {
        "mount": {
            "directory_keyring": str(directory_keyring),
            "directory_owner": args.directory_owner,
        },
        "probes": config["probes"],
    }
    deadline = recovery_deadline(args)
    protection = authenticate_download(
        args, recovery_cli(args, work, observed), archive, archive_keyring, observed
    )
    suites = archive_ciphers(protection)
    if protection.get("payload_format") != "managed_embedded" or suites is None:
        raise VerificationError("expected an authenticated managed archive payload")
    try:
        EnvelopeDependency.read(protection, "managed_afe", required=True)
        proof, recovery_sources = managed_dependencies(
            {**config, "sha256": args.archive_sha256},
            work,
            archive,
            deadline,
            profile,
            checks=checks,
        )
        managed = {
            **proof,
            "checks_sha256": checks_sha256,
            "ordinary_tables": config.get("ordinary_tables", []),
        }
        validate_managed_restore(managed, config)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        raise VerificationError(
            "could not verify protected rows in the retained archive"
        ) from None
    remaining_seconds(deadline)
    observed.extend(recovery_sources)
    return {
        "archive": archive_evidence(protection, suites),
        "managed_restore": managed,
    }


class ArchiveRecovery:
    """Pin local recovery inputs before provider I/O and release evidence only
    after both the provider and the local files have been rechecked.
    """

    def __init__(self, args, *, managed):
        # A direct invocation owns its timeout. Preserve a tighter CLI
        # deadline without mutating a caller's reusable recovery profile.
        self.args = copy(args)
        self.args.deadline = recovery_deadline(args)
        if not valid_archive_size(args.archive_size) or args.timeout_seconds <= 0:
            raise VerificationError("archive size and timeout must be positive")
        remaining_seconds(self.args.deadline)
        digests = [args.archive_sha256]
        if not managed:
            digests.append(args.document_sha256)
        if any(not re.fullmatch(r"[0-9a-f]{64}", digest) for digest in digests):
            raise VerificationError("expected lowercase SHA-256 digests")
        profile = None
        if managed:
            profile = dict(
                options=args.managed_options,
                operator_secret=args.managed_operator_secret,
            )
        self.archive_keyring, self.destination_keyring, self.observed = (
            recovery_keyrings(
                args.archive_keyring,
                args.directory_keyring if managed else args.file_keyring,
                profile,
            )
        )
        if getattr(self.args, "scratch_dir", None) is not None:
            self.observed.append(scratch_identity(self.args.scratch_dir))
        self.observed.extend(pin_recovery_cli(self.args))
        self.checks = (
            load_managed_recovery_checks(Path(args.checks).absolute(), self.observed)
            if managed
            else None
        )

        self.check_inputs()

    def check_inputs(self):
        remaining_seconds(self.args.deadline)
        if not current_generations(self.observed):
            raise VerificationError(
                "recovery inputs changed during archive acquisition"
            )
        remaining_seconds(self.args.deadline)

    def provider_request(self, request):
        """Check current inputs between individual calls inside a provider step.

        Staging pins exist only from acquisition through local verification.
        Read the live set on every call, including the final remote recheck.
        """

        def invoke(*args, **kwargs):
            self.check_inputs()
            try:
                return request(*args, **kwargs)
            finally:
                self.check_inputs()

        return invoke

    @contextmanager
    def private_stage(self, work_pin, *, inputs=(), download=None):
        """Keep only external observations when a scratch attempt ends.

        On interruption, retries must recheck the original authority and any
        newly observed grants without consulting files removed by cleanup.
        Local copies already own the source and staging pins in their roster.
        """
        start = len(self.observed)
        self.observed.extend(inputs)
        self.observed.append(work_pin)
        added = len(self.observed)
        try:
            self.check_inputs()
            yield
        finally:
            disposable = (download, Path(work_pin[0]) / "recovered.aflite")
            retained = dict.fromkeys(
                pin for pin in self.observed[added:] if pin[0] not in disposable
            )
            for pin in self.observed[:added]:
                retained.pop(pin, None)
            self.observed[start:] = retained

    def restore_download(self, prefix, download, confirm_provider):
        """Bind a private download to provider checks before and after recovery."""

        def confirm():
            remaining_seconds(self.args.deadline)
            confirm_provider(report)
            remaining_seconds(self.args.deadline)

        self.check_inputs()
        with tempfile.TemporaryDirectory(
            prefix=prefix, dir=Path(self.args.scratch_dir).resolve(strict=True)
        ) as directory:
            work_pin = scratch_identity(directory, private=True)
            archive = Path(directory) / "retained.afe"
            with self.private_stage(work_pin, download=archive):
                report = download(archive)
                self.check_inputs()
                self.observed.append(private_download(archive, self.args.archive_size))
                confirm()
                evidence = self._restore_files(archive, archive.parent)
        remaining_seconds(self.args.deadline)
        if not current_generations(self.observed):
            raise VerificationError("recovery inputs changed during scratch cleanup")
        # The version, retention window or recovery identity can change
        # while large scratch trees are deleted. Do the final remote read
        # here, then recheck the local pins across that round trip.
        confirm()
        if not current_generations(self.observed):
            raise VerificationError(
                "archive or keyrings changed during final provider verification"
            )
        remaining_seconds(self.args.deadline)
        return {**report, **evidence}

    def restore(self, archive, confirm_provider, *, work=None):
        evidence = self._restore_files(
            archive, work if work is not None else archive.parent
        )
        confirm_provider()
        self.check_inputs()
        return evidence

    def _restore_files(self, archive, work):
        self.check_inputs()
        inputs = (
            self.args,
            work,
            archive,
            self.archive_keyring,
            self.destination_keyring,
        )
        if self.checks is None:
            evidence = restore_lite_archive(*inputs, self.observed)
        else:
            evidence = restore_managed_archive(*inputs, *self.checks, self.observed)
        remaining_seconds(self.args.deadline)
        if not current_generations(self.observed):
            raise VerificationError(
                "archive or keyrings changed, recovery checks changed, executable changed, or destination replaced during verification"
            )
        remaining_seconds(self.args.deadline)
        return evidence
