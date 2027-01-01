#!/usr/bin/env python3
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

"""Check whether a retiring wrapping key is still required by any retained copy.

Fully retired native return donors require --require-key-descriptors. An
otherwise clear local audit emits voter_recovery_required and exits 2 until
the fleet verifier joins it to independent live Raft recovery evidence.

Set --timeout-seconds to bound the complete inventory, including staging,
all native workers and final coverage checks. The standalone default is
five minutes for preflight plus one --timeout allowance. --max-bytes caps
the aggregate selected input, with each retained path counted once.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import time
from copy import copy as copy_options
from datetime import datetime, timezone
from pathlib import Path

from recovery.standby_inventory import (
    PLAINTEXT_METADATA,
    SEED_NAMES,
    conflicting_metadata,
    credential_member,
    verify_historical_metadata,
)
from recovery.standby_seed import SEEDS
from recovery.replica_directories import STANDALONE_METADATA_OWNER
from recovery.metadata_auth import require_catalog_auth, require_data_auth
from recovery.artifact_roots import RootVerificationError, authenticate_artifact_root
from recovery.archives import (
    PLAIN_AFE_PAYLOADS,
    managed_dependencies,
    repository_member_digest,
)
from recovery.authority import (
    confirm_recovery_digest,
    digest_pinned,
    pin_file,
    load_recovery_profiles,
    managed_inputs,
    pin_executable,
    read_bytes,
)
from recovery.evidence import (
    check_catalog_generation,
    VerificationError,
    audit_timestamp,
    canonical_json_sha256,
    enrollment_envelopes,
    file_generation,
    inherited_journal_marker,
    pin_inventory_file,
)
from recovery.generations import (
    MAX_ROOT_FILES as MAX_ROOT_FILES,
)
from recovery.generations import (
    RootGeneration as RootGeneration,
)
from recovery.generations import (
    current_generations,
    path_absent,
    recovery_generation,
)
from recovery.index_controls import (
    SecondaryInventory,
    WAL_RECEIPTS,
    VectorInventory,
    directory_scope_members,
    has_checkpoint_probe,
    index_control_members,
    native_member,
    posting_authority,
    require_secondary_roots,
    secondary_commitment,
    valid_checksum,
)
from recovery.key_dependency import (
    ARCHIVE_CIPHERS,
    DIRECTORY_REPORTS,
    MANAGED_CIPHERS,
    MANAGED_PRIMARY_FORMAT,
    NATIVE_PRIMARY_AFE_FORMAT,
    NATIVE_RETURN_BUNDLE_FORMAT,
    ORDINARY_STATE_FORMAT,
    PHYSICAL_FORMAT,
    RAFT_CAPTURE_FILES,
    RAFT_DIRECTORY_FORMATS,
    RAFT_RETENTION_ARTIFACTS,
    RAFT_TRANSFER_FIELDS,
    RAFT_TRANSFER_FORMAT,
    RAFT_TRANSFER_REPORT_FIELDS,
    RUN_CIPHERS,
    EnvelopeDependency,
    checkpoint_run_ids,
    descriptor_fields,
    evidence_rows,
    native_archive_descriptors,
    physical_wrapper_locations,
    quepaxa_transfer,
    raft_wrapper_cipher_fields,
    raft_wrapper_suites,
    restore_spool_slot,
    source_artifact_cipher,
    valid_cipher_count,
    validate_wrapper_layers,
)
from recovery.key_dependency import (
    BACKUP_RECOVERY_CHECKS as BACKUP_RECOVERY_CHECKS,
)
from recovery.key_dependency import (
    RAFT_COHORT_ROLES as RAFT_COHORT_ROLES,
)
from recovery import (
    lifecycle,
    managed_generations,
    operation_control,
    quepaxa_siblings,
    raft_transfer,
    retained_return,
    return_lineage,
)
from recovery.managed_generations import physical_generations
from recovery.native import native_report, verification_deadline, verification_timeout
from recovery.native_return import (
    RETURN_FIELDS,
    pin_bundle,
    require_return_coverage,
    validate_inventory_item as validate_return_inventory,
)
from recovery.quepaxa import initial_catalog_root, native_ready_cut
from recovery.quepaxa_compaction import verify_compaction
from recovery.quepaxa_journals import (
    HISTORY_PACKAGE,
    SELECTOR_NAME,
    SNAPSHOT_NAME,
    require_transfer_coverage,
)
from recovery.replica_directories import live_table_root
from recovery.envelope_rotation import (
    VOTER_CONTROL_FAMILIES,
    raft_snapshot_command,
    check_voter_controls,
    require_voter_roots,
)
from recovery.retained_bindings import (
    RETIREMENT_CIPHERS,
    RAFT_DIRECTORY_SCANS,
    root_evidence,
    load_destruction_records,
    directory_artifact_identity,
    RAFT_ARTIFACT_FIELDS,
    match_native_return_bundle,
    match_raft_transfer,
    match_raft_snapshot,
    retention_conflict,
    mark_unverified,
    reconcile_index_control_members,
)
from recovery.repository import (
    append_limits,
    native_authorities,
    verify_native_repository,
)
from recovery.retained_dependencies import (
    retirement_result,
)
from recovery.retained_dependencies import (
    MANIFEST_CIPHERS,
    RAFT_WRAPPER_ROLES,
    WAL_CIPHERS,
    directory_cipher_counts,
    local_archive_ciphers,
    valid_manifest_frames,
)
from recovery.retained_inventory import (
    ARTIFACT_ROOTS,
    LAKE_CACHE_FORMAT,
    check_detached_raft_snapshot,
    directory_envelope_members,
    restore_spool_inventory,
    restore_spool_commitment,
    table_sibling_snapshot,
    inventory,
    match_history_pin,
    native_primary_owner_groups,
    independent_raft_snapshots,
    raft_snapshot_members,
    reserved_raft_snapshot_root,
)
from recovery.retirement_targets import RetirementTargets
from recovery.snapshots import MOUNTED_TREES


def verify_destruction(copy, args, source_path, verified_sources):
    record = args.destruction_records.get(copy["ref"])
    if record is None:
        return {"status": "unverified", "reason": "missing_destruction_record"}
    if (
        not isinstance(record, dict)
        or record.get("sha256") != copy["sha256"]
        or record.get("format") != copy["format"]
        or not isinstance(record.get("receipt"), str)
        or not record["receipt"].strip()
        or not isinstance(record.get("receipt_sha256"), str)
        or not re.fullmatch("[0-9a-f]{64}", record["receipt_sha256"])
    ):
        return {"status": "unverified", "reason": "invalid_destruction_record"}
    try:
        confirmed = datetime.strptime(record.get("confirmed_at"), "%Y-%m-%dT%H:%M:%SZ")
        if confirmed.replace(tzinfo=timezone.utc) > datetime.now(timezone.utc):
            raise ValueError("future confirmation")
    except (ValueError, TypeError):
        return {"status": "unverified", "reason": "invalid_destruction_record"}
    if copy["format"] == "native_repository":
        source_path = source_path / "manifests" / copy["sha256"]
    try:
        if not path_absent(source_path):
            return {"status": "unverified", "reason": "copy_still_present"}
        registry = args.destruction_records_generation
        receipt = registry[0].parent / record["receipt"]
        pins = pin_file(receipt)
        sources = [registry, (source_path, None), *pins]
        if digest_pinned(pins) != record["receipt_sha256"]:
            return {
                "status": "unverified",
                "reason": "destruction_receipt_digest_mismatch",
            }
        if not current_generations(sources):
            return {"status": "unverified", "reason": "source_changed"}
    except (OSError, ValueError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = sources
    return {
        "status": "destruction_confirmed",
        "destruction_receipt": record["receipt"],
        "destruction_receipt_sha256": record["receipt_sha256"],
        "destruction_confirmed_at": record["confirmed_at"],
    }


def directory_envelope_ciphers(report, required):
    # Older receipts remain valid for key-only audits. A writer policy
    # cannot stand in for the authenticated envelope suite.
    if (
        "envelope_cipher" not in report
        and not required
        and "key_dependency" not in report
    ):
        return {}
    if report.get("envelope_cipher") not in ARCHIVE_CIPHERS:
        return None
    return {"envelope_cipher": report["envelope_cipher"], **descriptor_fields(report)}


def verify_directory_checkpoint(
    copy, args, source, keyring, profile_generation, verified_sources
):
    is_index = copy["format"] == "directory_index_checkpoint"
    envelope = (
        args.inventory.parent / copy["envelope"]
        if is_index
        else source / "directory.key"
    )
    try:
        observed = [recovery_generation(Path(keyring))]
        if profile_generation is not None:
            observed.append(profile_generation)
        root = source.lstat()
        if not stat.S_ISDIR(root.st_mode):
            return {"status": "unverified", "reason": "invalid_source_type"}
        observed.append((source, file_generation(root)))
        manifest = source / "manifest.bin"
        paths = [envelope, manifest]
        runs = source / "runs"
        try:
            run_directory = runs.lstat()
        except FileNotFoundError:
            observed.append((runs, None))
        else:
            if not stat.S_ISDIR(run_directory.st_mode):
                return {"status": "unverified", "reason": "invalid_source_type"}
            observed.append((runs, file_generation(run_directory)))
            paths.extend(runs.iterdir())
        total = 0
        for path in paths:
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode):
                return {"status": "unverified", "reason": "invalid_source_type"}
            operation_control.reserve_input(args, path, info.st_size)
            total += info.st_size
            if args.max_input_bytes is not None and total > args.max_input_bytes:
                return {"status": "unverified", "reason": "input_limit_exceeded"}
            observed.append((path, file_generation(info)))
            if path == manifest:
                manifest_pin = observed[-1]
            if path == envelope:
                envelope_pin = observed[-1]
        command = [
            args.antfly,
            "storage",
            "verify-directory-index-checkpoint"
            if is_index
            else "verify-directory-checkpoint",
            source,
        ]
        if is_index:
            command.append(envelope)
        command.extend((copy["owner"], keyring))
        if is_index:
            command.extend(
                ("--lsm-scope", copy["lsm_scope"], "--index-name", copy["index_name"])
            )
        if args.max_input_bytes is not None:
            command.extend(("--max-input-bytes", str(args.max_input_bytes)))
        report = native_report(command, verification_timeout(args))
        # Pin the manifest independently of the envelope so rewrapped
        # copies can be reconciled while the same generation is held.
        manifest_digest = digest_pinned([manifest_pin])
        envelope_digest = (
            copy["envelope_sha256"] if is_index else digest_pinned([envelope_pin])
        )
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["format"] != copy["format"]:
            return {"status": "unverified", "reason": "unexpected_format"}
        if (
            report["sha256"] != copy["sha256"]
            or copy.get("manifest_sha256", manifest_digest) != manifest_digest
            or report.get("manifest_sha256", manifest_digest) != manifest_digest
            or report.get("envelope_sha256", None if is_index else envelope_digest)
            != envelope_digest
        ):
            return {"status": "unverified", "reason": "digest_mismatch"}
        envelope_suites = directory_envelope_ciphers(
            report, bool(getattr(args, "retiring_archive_ciphers", ()))
        )
        if envelope_suites is None:
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        object_id, key = report["store_id"], report["wrapping_key_id"]
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(object_id, str)
            or not re.fullmatch("[0-9a-f]{32}", object_id)
            or is_index
            and (
                report.get("lsm_scope") != copy["lsm_scope"]
                or report.get("index_name") != copy["index_name"]
            )
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
        manifest_cipher = report["manifest_cipher"]
        counts = directory_cipher_counts(report, RUN_CIPHERS)
        ids = checkpoint_run_ids(report["run_ids"], counts)
        if {f"{run}.tbl" for run in ids} != {path.name for path in paths[2:]}:
            raise ValueError("checkpoint members differ from manifest")
        if manifest_cipher not in ARCHIVE_CIPHERS or any(
            not valid_cipher_count(count) for count in counts.values()
        ):
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        if (
            type(report["size_bytes"]) is not int
            or report["size_bytes"] != total
            or sum(counts.values()) != len(paths) - 2
        ):
            return {"status": "unverified", "reason": "incomplete_scan"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **envelope_suites,
            "wrapping_key_id": key,
            "object_id": object_id,
            "manifest_cipher": manifest_cipher,
            "run_cipher_counts": counts,
            "run_ids": ids,
            "manifest_sha256": manifest_digest,
            "envelope_sha256": envelope_digest,
            **(
                dict(lsm_scope=report["lsm_scope"], index_name=report["index_name"])
                if is_index
                else {}
            ),
        },
    )


def verify_directory_artifact(
    copy, args, source, keyring, profile_generation, verified_sources
):
    is_index_wal = copy["format"] == "directory_index_wal"
    is_index_control = copy["format"] == "directory_index_control"
    is_source_control = copy["format"] == "directory_source_control"
    is_wal = copy["format"] == "directory_wal_segment" or is_index_wal
    is_index = copy["format"] == "directory_index_artifact"
    command_name, position_fields, identity_fields = directory_artifact_identity(copy)
    envelope = args.inventory.parent / copy["envelope"]
    lsm_scope = copy.get("lsm_scope")
    named_index_log = (is_index_wal or is_index_control) and "index_name" in copy
    try:
        observed = [recovery_generation(Path(keyring))]
        if profile_generation is not None:
            observed.append(profile_generation)
        initial, key_stat = source.lstat(), envelope.lstat()
        if not stat.S_ISREG(initial.st_mode) or not stat.S_ISREG(key_stat.st_mode):
            return {"status": "unverified", "reason": "invalid_source_type"}
        operation_control.reserve_input(args, source, initial.st_size)
        operation_control.reserve_input(args, envelope, key_stat.st_size)
        if (
            args.max_input_bytes is not None
            and initial.st_size + key_stat.st_size > args.max_input_bytes
        ):
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        observed.extend(
            ((source, file_generation(initial)), (envelope, file_generation(key_stat)))
        )
        if (
            is_index_control
            and copy["kind"] == "hbc_posting"
            and source.name == "CURRENT"
        ):
            marker = source.with_name("AUTHORITY")
            try:
                info = marker.lstat()
            except FileNotFoundError:
                observed.append((marker, None))
            else:
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_size != 32
                    or "authority_sha256" not in copy
                ):
                    raise ValueError("unlisted posting authority")
                operation_control.reserve_input(args, marker, info.st_size)
                observed.append((marker, file_generation(info)))
        command = [
            args.antfly,
            "storage",
            command_name,
            source,
            envelope,
            copy["owner"],
            keyring,
            *(str(copy[field]) for field in position_fields),
        ]
        if lsm_scope is not None:
            command.extend(("--lsm-scope", lsm_scope))
            if not is_index:
                command.extend(("--index-name", copy["index_name"]))
        if named_index_log:
            command.extend(("--index-name", copy["index_name"]))
        if args.max_input_bytes is not None:
            command.extend(("--max-input-bytes", str(args.max_input_bytes)))
        report = native_report(command, verification_timeout(args))
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["format"] != copy["format"]:
            return {"status": "unverified", "reason": "unexpected_format"}
        if (
            report["sha256"] != copy["sha256"]
            or report["envelope_sha256"] != copy["envelope_sha256"]
        ):
            return {"status": "unverified", "reason": "digest_mismatch"}
        envelope_suites = directory_envelope_ciphers(
            report, bool(getattr(args, "retiring_archive_ciphers", ()))
        )
        if envelope_suites is None:
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        object_id, key = report["store_id"], report["wrapping_key_id"]
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(object_id, str)
            or not re.fullmatch("[0-9a-f]{32}", object_id)
            or report.get("lsm_scope") != lsm_scope
            or (
                (
                    is_index_control
                    or is_index
                    or is_wal
                    or copy["format"] == "directory_manifest_artifact"
                )
                and report.get("index_name") != copy.get("index_name")
            )
            or any(
                type(report[field]) is not type(copy[field])
                or report[field] != copy[field]
                for field in identity_fields
            )
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
        if copy["format"] == "directory_source_artifact":
            suite = source_artifact_cipher(report)
            counts = {suite: 1}
            details = {
                "source_cipher": suite,
                "logical_bytes": report["logical_bytes"],
                "size_bytes": report["size_bytes"],
            }
        elif is_index_control or is_source_control:
            suite = report["control_cipher"]
            if suite not in WAL_CIPHERS.values():
                return {"status": "unverified", "reason": "archive_cipher_unverified"}
            counts = {suite: 1}
            details = {"control_cipher": suite}
            if is_index_control:
                try:
                    if ("authority_sha256" in copy) != (
                        "authority_sha256" in report
                    ) or copy.get("authority_sha256") != report.get("authority_sha256"):
                        raise ValueError(
                            "posting authority differs from native receipt"
                        )
                    if "authority_sha256" in copy:
                        details["authority_sha256"] = copy["authority_sha256"]
                    details.update(index_control_members(copy, report))
                except ValueError:
                    return {"status": "unverified", "reason": "invalid_identity"}
        elif is_index:
            suite = report["index_cipher"]
            if suite not in RUN_CIPHERS.values():
                return {"status": "unverified", "reason": "archive_cipher_unverified"}
            counts = {suite: 1}
            details = {"index_cipher": suite}
            if copy["kind"] in ("active_index_root", "index_generation"):
                target = report.get("target_sha256")
                if not isinstance(target, str) or not re.fullmatch(
                    "[0-9a-f]{64}", target
                ):
                    return {"status": "unverified", "reason": "invalid_identity"}
                if type(report.get("native_v2")) is not bool:
                    return {"status": "unverified", "reason": "invalid_identity"}
                details.update(target_sha256=target, native_v2=report["native_v2"])
            if "logical_bytes" in report:
                length = report["logical_bytes"]
                if type(length) is not int or not 0 <= length < 2**64:
                    return {"status": "unverified", "reason": "invalid_identity"}
                details["logical_bytes"] = length
            for field in ("admission_checksum", "segment_checksum"):
                if field in report:
                    if not valid_checksum(report[field]):
                        return {"status": "unverified", "reason": "invalid_identity"}
                    details[field] = report[field]
        else:
            names = WAL_CIPHERS if is_wal else MANIFEST_CIPHERS
            counts = directory_cipher_counts(report, names)
            details = {
                ("wal_cipher_counts" if is_wal else "manifest_cipher_counts"): counts
            }
        if any(not valid_cipher_count(count) for count in counts.values()):
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        if (
            type(report["size_bytes"]) is not int
            or report["size_bytes"] != initial.st_size
            or (is_wal and bool(sum(counts.values())) != bool(initial.st_size))
            or (is_index_wal and (not initial.st_size or has_checkpoint_probe(report)))
            or ((is_index_control or is_source_control) and not initial.st_size)
            or (is_index and not initial.st_size)
            or (
                copy["format"] == "directory_manifest_artifact"
                and (
                    not valid_manifest_frames(copy, counts)
                    or not initial.st_size
                    or (
                        copy["kind"] in WAL_RECEIPTS
                        and initial.st_size != WAL_RECEIPTS[copy["kind"]][1]
                    )
                    or (copy["kind"] == "descriptor" and initial.st_size != 64)
                    or (copy["kind"] == "next" and initial.st_size != 56)
                )
            )
        ):
            return {"status": "unverified", "reason": "incomplete_scan"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **envelope_suites,
            "wrapping_key_id": key,
            "object_id": object_id,
            **{field: report[field] for field in identity_fields},
            "envelope_sha256": report["envelope_sha256"],
            **details,
        },
    )


def snapshot_transfer_keyring(args, profile):
    if profile is None:
        return args.snapshot_transfer_keyring
    return args.keyring_profiles.get(profile, {}).get("keyring")


def verify_native_return_bundle(
    copy, args, source, keyring, profile_generation, verified_sources
):
    """Authenticate a cold transfer only. This does not authorize mounting it."""
    try:
        deadline = verification_deadline(args, time.monotonic())
        validate_return_inventory(copy)
        observed = [recovery_generation(Path(keyring))]
        if profile_generation is not None:
            observed.append(profile_generation)
        files, pin = pin_bundle(source, args.max_input_bytes)
        operation_control.reserve_input(args, source, pin[1].size)
        if files != copy["files"]:
            return {"status": "unverified", "reason": "digest_mismatch"}
        observed.append(pin)
        report = native_report(
            [
                args.antfly,
                "storage",
                "verify-native-return-bundle",
                pin[0],
                keyring,
                str(copy["group"]),
                str(copy["index"]),
                str(copy["source_epoch"]),
                copy["transfer_scope"],
                copy["image_sha256"],
            ],
            deadline - time.monotonic(),
        )
        if pin_bundle(source, args.max_input_bytes) != (
            files,
            pin,
        ) or not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        fields = {"format", *RETURN_FIELDS, "transfer"}
        if copy["source_epoch"] == 2:
            fields.add("source_seals_sha256")
        if not isinstance(report, dict) or report.keys() != fields:
            raise ValueError("invalid native return report")
        evidence = {**report, "files": files, "expected_sha256": copy["sha256"]}
        match_native_return_bundle(copy, evidence)
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(args, copy, evidence)


def verify_raft_retention_artifact(
    copy, args, source, keyring, profile_generation, verified_sources
):
    fmt = copy["format"]
    fields = RAFT_ARTIFACT_FIELDS[fmt]
    is_capture = fmt == "raft_rotation_capture"
    command = [args.antfly, "storage", f"verify-{fmt.replace('_', '-')}", source]
    transfer_profile = copy.get("transfer_recovery_profile")
    recovery_paths = [Path(keyring)]
    field_profile = copy.get("field_recovery_profile")
    if fmt == MANAGED_PRIMARY_FORMAT:
        field = managed_field_keyring(copy, args)
        if field is None:
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.extend((keyring, field, *(copy[field_name] for field_name in fields)))
        recovery_paths.append(Path(field))
    elif fmt == "raft_cohort_snapshot":
        transfer_keyring = snapshot_transfer_keyring(args, transfer_profile)
        if transfer_keyring is None:
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.extend(
            (
                copy["owner"],
                keyring,
                transfer_keyring,
                *(str(copy[field]) for field in fields[1:]),
            )
        )
        recovery_paths.append(Path(transfer_keyring))
    else:
        command.extend((keyring, *(str(copy[field]) for field in fields)))
    identity = {field: copy[field] for field in fields}
    if args.max_input_bytes is not None:
        command.extend(("--max-input-bytes", str(args.max_input_bytes)))

    try:
        initial = source.stat()
        if not (
            stat.S_ISDIR(initial.st_mode)
            if is_capture
            else stat.S_ISREG(initial.st_mode)
        ):
            return {"status": "unverified", "reason": "invalid_source_type"}
        observed = [(source, file_generation(initial))]
        if is_capture:
            observed.extend(
                recovery_generation(source / name) for name in RAFT_CAPTURE_FILES
            )
            for member, generation in observed[1:]:
                operation_control.reserve_input(args, member, generation[2])
        else:
            operation_control.reserve_input(args, source, initial.st_size)
        observed.extend(
            recovery_generation(path) for path in dict.fromkeys(recovery_paths)
        )
        if (
            transfer_profile is not None
            or field_profile is not None
            or profile_generation is not None
        ):
            observed.append(args.keyring_profiles_generation)
        report = native_report(command, verification_timeout(args))
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["format"] != fmt or any(
            type(report[field]) is not type(expected) or report[field] != expected
            for field, expected in identity.items()
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
        if report["sha256"] != copy["sha256"]:
            return {"status": "unverified", "reason": "digest_mismatch"}
        detail = {}
        if fmt == "raft_cohort_selection":
            if report["phase"] not in ("selected", "fenced"):
                return {"status": "unverified", "reason": "invalid_identity"}
            detail["phase"] = report["phase"]
            if managed_generations.selector_name(
                source.name
            ) and managed_generations.node_group(source.parent):
                detail.update(
                    (field, report[field])
                    for field in managed_generations.SELECTOR_FIELDS
                )
        wrappers = []
        for role in RAFT_WRAPPER_ROLES[fmt]:
            validate_wrapper_layers(report[role], role)
            key, cipher = report[role]["wrapping_key_id"], report[role]["cipher"]
            if not isinstance(key, str) or not key or cipher not in ARCHIVE_CIPHERS:
                return {"status": "unverified", "reason": "incomplete_scan"}
            wrapper = {
                "role": role,
                "wrapping_key_id": key,
                **descriptor_fields(report[role]),
            }
            if "envelope_sha256" in report[role]:
                wrapper["envelope_sha256"] = report[role]["envelope_sha256"]
            for field in raft_wrapper_cipher_fields(role):
                if field in report[role]:
                    wrapper[field] = report[role][field]
            try:
                raft_wrapper_suites(
                    wrapper, bool(getattr(args, "retiring_archive_ciphers", ()))
                )
            except ValueError:
                return {"status": "unverified", "reason": "archive_cipher_unverified"}
            wrappers.append(wrapper)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **identity,
            **detail,
            "wrappers": wrappers,
        },
    )


def managed_field_keyring(copy, args):
    profile = copy.get("field_recovery_profile")
    return (
        args.keyring_profiles.get(profile, {}).get("keyring")
        if profile is not None
        else args.field_keyring
    )


def verify_physical_generation(
    copy, args, source, keyring, profile_generation, verified_sources
):
    fmt = copy["format"]
    ordinary = fmt == ORDINARY_STATE_FORMAT
    descriptor = copy["descriptor"]
    if ordinary:
        descriptor = {"cohort": None, "scope": None, **descriptor}
    command = [
        args.antfly,
        "storage",
        f"verify-{fmt.replace('_', '-')}",
        source,
        keyring,
    ]
    recovery_paths = {Path(keyring)}
    field_profile = None
    if not ordinary:
        field_profile = copy.get("field_recovery_profile")
        field = managed_field_keyring(copy, args)
        if field is None:
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.append(field)
        recovery_paths.add(Path(field))

    transfer_profile = None
    if not ordinary or descriptor["snapshots"]:
        transfer_profile = copy.get("transfer_recovery_profile")
        transfer = snapshot_transfer_keyring(args, transfer_profile)
        if transfer is None:
            return {"status": "unverified", "reason": "missing_recovery_configuration"}
        command.append(transfer)
        recovery_paths.add(Path(transfer))
    else:
        command.append("-")
    if args.max_input_bytes is not None:
        command.extend(("--max-input-bytes", str(args.max_input_bytes)))
    wants_cipher = bool(getattr(args, "retiring_archive_ciphers", ()))
    if wants_cipher:
        command.extend(RAFT_DIRECTORY_SCANS.values())
    try:
        observed = physical_generations(
            source,
            ordinary=ordinary,
            visit_file=lambda path, size: operation_control.reserve_input(
                args, path, size
            ),
        )
        observed.extend(recovery_generation(path) for path in recovery_paths)
        if (
            profile_generation is not None
            or transfer_profile is not None
            or field_profile is not None
        ):
            observed.append(args.keyring_profiles_generation)
        report = native_report(
            command,
            verification_timeout(args),
            request=json.dumps(descriptor, allow_nan=False).encode(),
        )
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["format"] != fmt or report["descriptor"] != descriptor:
            return {"status": "unverified", "reason": "invalid_identity"}
        if report["sha256"] != copy["sha256"]:
            return {"status": "unverified", "reason": "digest_mismatch"}
        locations = physical_wrapper_locations(descriptor, ordinary=ordinary)
        scans = (
            {name: report[name] for name in RAFT_DIRECTORY_SCANS}
            if wants_cipher
            else {}
        )
        wrappers = evidence_rows(report["wrappers"])
        for item in wrappers:
            candidate = (item["role"], item["path"])
            key = item["wrapping_key_id"]
            if candidate not in locations or not isinstance(key, str) or not key:
                return {"status": "unverified", "reason": "incomplete_scan"}
            locations.remove(candidate)
        if locations or type(report["files"]) is not int or report["files"] <= 0:
            return {"status": "unverified", "reason": "incomplete_scan"}
    except managed_generations.ManagedCoverageError as exc:
        return {"status": "unverified", "reason": str(exc)}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            "descriptor": descriptor,
            "files": report["files"],
            "wrappers": wrappers,
            **scans,
        },
    )


def native_primary_rings(copy, args):
    def select_ring(profile_field, default):
        name = copy.get(profile_field)
        return args.keyring_profiles.get(name, {}).get("keyring") if name else default

    archive_ring = select_ring("recovery_profile", args.archive_keyring)
    primary_ring = select_ring("primary_recovery_profile", args.directory_keyring)
    return archive_ring, primary_ring


def verify_native_primary_archive(copy, args, source, verified_sources):
    wants_cipher = bool(getattr(args, "retiring_archive_ciphers", ()))
    archive_ring, primary_ring = native_primary_rings(copy, args)
    if archive_ring is None or primary_ring is None or args.staging_dir is None:
        return {"status": "unverified", "reason": "missing_recovery_configuration"}

    try:
        initial = source.stat()
        if not stat.S_ISREG(initial.st_mode):
            return {"status": "unverified", "reason": "invalid_source_type"}
        size = initial.st_size
        operation_control.reserve_input(args, source, size)
        if args.max_input_bytes is not None and size > args.max_input_bytes:
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        observed = [
            (source, file_generation(initial)),
            recovery_generation(Path(archive_ring)),
            recovery_generation(Path(primary_ring)),
        ]
        if "recovery_profile" in copy or "primary_recovery_profile" in copy:
            observed.append(args.keyring_profiles_generation)
        expected_groups = native_primary_owner_groups(copy["native_primary_owners"])
        with tempfile.TemporaryDirectory(dir=args.staging_dir) as scratch:
            owner_path = Path(scratch) / "owners.json"
            owner_path.write_text(
                json.dumps({"version": 1, "shards": copy["native_primary_owners"]}),
                encoding="utf-8",
            )
            command = [
                args.antfly,
                "--no-agent",
                "backup",
                "inspect",
                "--input",
                source,
                "--keyring",
                archive_ring,
                "--native-primary-keyring",
                primary_ring,
                "--native-primary-owners",
                owner_path,
                "--staging-dir",
                scratch,
            ]
            append_limits(command, args)
            report = native_report(command, verification_timeout(args), scratch=scratch)
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["completeness"]["scan_complete"] is not True:
            return {"status": "unverified", "reason": "incomplete_scan"}
        # A key scan may finish without a complete logical row inventory.
        # Never carry a partial count into a cold recovery comparison.
        counts_complete = report["completeness"].get("counts_complete", False)
        if type(counts_complete) is not bool:
            raise ValueError("invalid native primary count completeness")
        rows = {}
        if counts_complete:
            count = report["inventory"]["documents"]
            if not valid_cipher_count(count):
                raise ValueError("invalid native primary archive row count")
            rows["row_count"] = count
        inspected = report["source"]
        if inspected["format"] != "native":
            return {"status": "unverified", "reason": "unexpected_format"}
        archive = inspected["archive_protection"]
        if (
            archive["ciphertext_sha256"] != copy["sha256"]
            or archive["ciphertext_size_bytes"] != size
        ):
            return {"status": "unverified", "reason": "digest_mismatch"}
        key, stream = archive["wrapping_key_id"], archive["stream_id"]
        suites = local_archive_ciphers(archive, wants_cipher, require_payload=True)
        if suites is None:
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        if (
            not isinstance(key, str)
            or not key
            or not re.fullmatch("[0-9a-f]{32}", stream)
        ):
            raise ValueError("invalid authenticated archive identity")
        primaries = inspected["native_primary_protection"]
        seen = set()
        for primary in primaries:
            group, primary_key = primary["group_id"], primary["wrapping_key_id"]
            if (
                type(group) is not int
                or group in seen
                or not isinstance(primary_key, str)
                or not primary_key
                or not re.fullmatch("[0-9a-f]{64}", primary["envelope_sha256"])
            ):
                raise ValueError("invalid authenticated primary identity")
            seen.add(group)
        if seen == expected_groups:
            native_archive_descriptors(
                {**archive, "native_primaries": primaries},
                owners={
                    r["group_id"]: r["owner"] for r in copy["native_primary_owners"]
                },
            )
        if seen != expected_groups:
            return {
                "status": "unverified",
                "reason": "incomplete_native_primary_inventory",
            }
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    cipher_coverage = {}
    if wants_cipher:
        unclassified = inspected.get("native_cipher_unclassified_artifacts")
        cipher_coverage = {
            "native_unclassified_artifacts": unclassified,
        }

    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **rows,
            **cipher_coverage,
            "scope": (
                "archive_and_native_wrapping_keys_and_classified_ciphers"
                if wants_cipher
                else "archive_and_native_primary_wrapping_keys"
            ),
            "wrapping_key_id": key,
            "object_id": stream,
            **suites,
            "native_primaries": primaries,
        },
    )


def verify_cache_key(copy, args, root, keyring, profile_generation, verified_sources):
    root = root.absolute()
    marker = root / "encrypted-v1" / "lake-range.key"
    ring = Path(keyring).absolute()
    try:
        info = marker.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("invalid cache marker")
        operation_control.reserve_input(args, marker, info.st_size)
        if args.max_input_bytes is not None and info.st_size > args.max_input_bytes:
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        observed = [(marker, file_generation(info)), recovery_generation(ring)]
        if profile_generation is not None:
            observed.append(profile_generation)
        # The native verifier hashes exactly the bytes it unlocks under OWNER.lock.
        report = native_report(
            [args.antfly, "storage", "verify-lake-cache-key", root, ring],
            verification_timeout(args),
        )
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if report["sha256"] != copy["sha256"] or report["owner"] != copy["owner"]:
            return {"status": "unverified", "reason": "cache_inventory_mismatch"}
        # The authenticated v1 scope fixes the range and inventory cipher.
        evidence = {
            **descriptor_fields(report),
            "scope": report["scope"],
            "revision": report["revision"],
            "owner": report["owner"],
            "wrapping_key_id": report["wrapping_key_id"],
            "envelope_cipher": report["cipher"],
            "payload_cipher": "aes256-gcm",
            "recovery": report["recovery"],
        }
        result = retirement_result(args, copy, evidence)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    if result["status"] != "unverified":
        verified_sources[copy["ref"]] = observed
    return result


def verify_artifact_root(
    copy, args, root, keyring, profile_generation, verified_sources
):
    try:
        proof, observed = authenticate_artifact_root(
            copy, args, root, keyring, profile_generation
        )
    except RootVerificationError as exc:
        return {"status": "unverified", "reason": str(exc)}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    verified_sources[copy["ref"]] = observed
    return retirement_result(
        args,
        copy,
        {
            **descriptor_fields(proof),
            **root_evidence(proof),
        },
    )


def recovery_keys(copy, args):
    fmt = copy["format"]
    managed = fmt == "managed_afe"
    profile = None
    profile_name = copy.get("recovery_profile")
    profile_generation = None
    if managed:
        if profile_name is None:
            profile = dict(
                archive_keyring=args.archive_keyring,
                options=args.managed_options,
                operator_secret=args.managed_operator_secret,
            )
        else:
            profile = args.managed_profiles.get(profile_name, {})
            if profile:
                profile_generation = args.managed_profiles_generation
        keyring = profile.get("archive_keyring") if all(profile.values()) else None
    elif profile_name is not None:
        keyring = args.keyring_profiles.get(profile_name, {}).get("keyring")
        if keyring is not None:
            profile_generation = args.keyring_profiles_generation
    elif fmt in (NATIVE_RETURN_BUNDLE_FORMAT, RAFT_TRANSFER_FORMAT):
        keyring = snapshot_transfer_keyring(args, None)
    elif fmt == "auth_seed":
        keyring = getattr(args, "auth_seed_keyring", None)
    elif fmt == "metadata_seed" or (
        fmt in DIRECTORY_REPORTS and copy.get("owner") == STANDALONE_METADATA_OWNER
    ):
        keyring = getattr(args, "standalone_metadata_keyring", None) or os.environ.get(
            "ANTFLY_STANDALONE_METADATA_KEYRING"
        )
    elif fmt == LAKE_CACHE_FORMAT:
        keyring = getattr(args, "lake_cache_keyring", None)
    elif fmt in ARTIFACT_ROOTS:
        keyring = getattr(args, ARTIFACT_ROOTS[fmt][1], None)
    else:
        keyring = {
            "aflite": args.file_keyring,
            "directory_key": args.directory_keyring,
            "raft_snapshot": args.directory_keyring,
            "directory_primary_checkpoint": args.directory_keyring,
            "directory_index_checkpoint": args.directory_keyring,
            "directory_wal_segment": args.directory_keyring,
            "directory_index_wal": args.directory_keyring,
            "directory_index_control": args.directory_keyring,
            "directory_source_control": args.directory_keyring,
            "directory_source_artifact": args.directory_keyring,
            "directory_manifest_artifact": args.directory_keyring,
            "directory_index_artifact": args.directory_keyring,
            PHYSICAL_FORMAT: args.directory_keyring,
            ORDINARY_STATE_FORMAT: args.directory_keyring,
            MANAGED_PRIMARY_FORMAT: args.directory_keyring,
            "raft_cohort_snapshot": args.directory_keyring,
            "raft_cohort_selection": args.directory_keyring,
            "raft_rotation_capture": getattr(args, "snapshot_transfer_keyring", None),
            "afe": args.archive_keyring,
        }[fmt]
    return keyring, profile_generation, profile


def catalog_snapshot_keyring(copy, args):
    name = copy.get("catalog_recovery_profile")
    if name is None:
        return None
    path = args.keyring_profiles.get(name, {}).get("keyring")
    if not path:
        raise ValueError("missing catalog snapshot recovery profile")
    return path


def recovery_authorities(copy, args, managed_cache, selected):
    """Select the same keys as the format verifier before the first scan."""
    fmt = copy["format"]
    if copy.get("disposition") == "destroyed":
        return
    if fmt == "native_repository":
        yield from native_authorities(copy, args)
        return
    if fmt == NATIVE_PRIMARY_AFE_FORMAT:
        yield from native_primary_rings(copy, args)
        return
    keyring, _, profile = recovery_keys(copy, args)
    yield keyring
    if profile:
        yield from profile.values()
        if keyring:
            name = copy.get("recovery_profile")
            if name not in managed_cache:
                # Never retry a failed profile midway through this roster.
                managed_cache[name] = None
                managed_cache[name] = managed_inputs(profile)[2]
            if managed_cache[name] is None:
                raise ValueError("invalid managed recovery profile")
            selected.extend(managed_cache[name])
    if fmt in (PHYSICAL_FORMAT, MANAGED_PRIMARY_FORMAT):
        yield managed_field_keyring(copy, args)
    if (
        fmt in (PHYSICAL_FORMAT, "raft_cohort_snapshot")
        or (fmt == ORDINARY_STATE_FORMAT and copy["descriptor"]["snapshots"])
        or (fmt == "raft_snapshot" and "transfer_scope" in copy)
    ):
        yield snapshot_transfer_keyring(args, copy.get("transfer_recovery_profile"))
    if "catalog_recovery_profile" in copy:
        yield catalog_snapshot_keyring(copy, args)
    elif "quepaxa_generation" in copy or "snapshot_index" in copy.get(
        "quepaxa_history", {}
    ):
        yield os.environ.get("ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING")


def pin_recovery_authorities(copies, args, cli_pins=()):
    """Share initial generations across copies, keeping failures per reference."""
    pins, generations, managed_cache = {}, {}, {}
    for copy in copies:
        selected = list(cli_pins) if copy.get("disposition") != "destroyed" else []
        if "recovery_profile" in copy:
            registry = {
                "native_repository": "native_profiles_generation",
                "managed_afe": "managed_profiles_generation",
            }.get(copy["format"], "keyring_profiles_generation")
            if hasattr(args, registry):
                selected.append(getattr(args, registry))
        if any(
            field in copy
            for field in (
                "field_recovery_profile",
                "transfer_recovery_profile",
                "primary_recovery_profile",
                "catalog_recovery_profile",
            )
        ) and hasattr(args, "keyring_profiles_generation"):
            selected.append(args.keyring_profiles_generation)
        try:
            for value in recovery_authorities(copy, args, managed_cache, selected):
                if value is None:
                    continue
                path = Path(value).absolute()
                if path not in generations:
                    try:
                        generations[path] = recovery_generation(path)
                    except FileNotFoundError:
                        generations[path] = (path, None)
                selected.append(generations[path])
            # Preserve first observations even for aliases shared by different
            # profiles. A later stat must never rebase the verification.
            for pin in selected:
                if generations.setdefault(pin[0], pin) != pin:
                    raise ValueError("inconsistent recovery authority")
        except (OSError, ValueError, KeyError, TypeError):
            pins[copy["ref"]] = None
        else:
            pins[copy["ref"]] = tuple(dict.fromkeys(selected))
    return pins


def verify_with_deadline(copy, args, verified_sources, blob_reports):
    # Subprocess timeouts alone exclude staging, receipt decoding, generation
    # checks and cleanup. Apply the per-copy limit to every format at dispatch.
    operation_control.check()
    deadline = verification_deadline(args, time.monotonic())
    pins = args.authority_pins[copy["ref"]]
    if pins is None:
        return {"status": "unverified", "reason": "invalid_recovery_configuration"}
    try:
        if not current_generations(pins):
            return {"status": "unverified", "reason": "source_changed"}
    except OSError:
        return {"status": "unverified", "reason": "source_changed"}
    timed_out = time.monotonic() >= deadline
    if not timed_out:
        # Authority checks can block. Carry the original cutoff into every
        # native dispatch without sharing it with another copy or retry.
        bounded = copy_options(args)
        bounded.copy_deadline = deadline
        result = verify(copy, bounded, verified_sources, blob_reports)
        operation_control.check()
        try:
            stable = current_generations(pins)
        except OSError:
            stable = False
        timed_out = time.monotonic() >= deadline
        if stable and not timed_out:
            return result
    verified_sources.pop(copy["ref"], None)
    # A late scan or a changed authority invalidates shared blob evidence.
    # Force subsequent repositories to authenticate those bytes again.
    if copy["format"] == "native_repository":
        blob_reports.clear()
    reason = "verification_timeout" if timed_out else "source_changed"
    return {"status": "unverified", "reason": reason}


def verify(copy, args, verified_sources, blob_reports=None):
    fmt = copy["format"]
    source_path = args.inventory.parent / copy["path"]
    if copy.get("disposition") == "destroyed":
        return verify_destruction(copy, args, source_path, verified_sources)
    if fmt == NATIVE_PRIMARY_AFE_FORMAT:
        return verify_native_primary_archive(copy, args, source_path, verified_sources)
    if fmt == "native_repository":
        if blob_reports is None:
            blob_reports = {}
        return verify_native_repository(
            copy, args, source_path, verified_sources, blob_reports
        )
    managed = fmt == "managed_afe"
    wants_cipher = bool(getattr(args, "retiring_archive_ciphers", ()))
    keyring, profile_generation, profile = recovery_keys(copy, args)
    if keyring is None or (
        fmt in ("aflite", "managed_afe") and args.staging_dir is None
    ):
        return {"status": "unverified", "reason": "missing_recovery_configuration"}
    if fmt == NATIVE_RETURN_BUNDLE_FORMAT:
        return verify_native_return_bundle(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt == LAKE_CACHE_FORMAT:
        return verify_cache_key(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in ARTIFACT_ROOTS:
        return verify_artifact_root(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in RAFT_DIRECTORY_FORMATS:
        return verify_physical_generation(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in (*RAFT_RETENTION_ARTIFACTS, MANAGED_PRIMARY_FORMAT):
        return verify_raft_retention_artifact(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in ("directory_primary_checkpoint", "directory_index_checkpoint"):
        return verify_directory_checkpoint(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    if fmt in (
        "directory_wal_segment",
        "directory_index_wal",
        "directory_index_control",
        "directory_source_control",
        "directory_source_artifact",
        "directory_manifest_artifact",
        "directory_index_artifact",
    ):
        return verify_directory_artifact(
            copy, args, source_path, keyring, profile_generation, verified_sources
        )
    command = [args.antfly]
    transfer_keyring = None
    if fmt in SEEDS:
        command.extend(
            ("storage", SEEDS[fmt].command, source_path, copy["generation"], keyring)
        )
        if args.max_input_bytes is not None:
            command.extend(("--max-input-bytes", str(args.max_input_bytes)))
    elif fmt == RAFT_TRANSFER_FORMAT:
        command.extend(
            (
                "storage",
                "verify-raft-snapshot",
                "--inner-only",
                source_path,
                str(copy["group"]),
                str(copy["index"]),
                str(copy["term"]),
                "--transfer-keyring",
                keyring,
                "--transfer-scope",
                copy["transfer_scope"],
            )
        )
        if args.max_input_bytes is not None:
            command.extend(("--max-input-bytes", str(args.max_input_bytes)))
    elif fmt == "raft_snapshot":
        if "transfer_scope" in copy:
            transfer_profile = copy.get("transfer_recovery_profile")
            transfer_keyring = snapshot_transfer_keyring(args, transfer_profile)
            if transfer_profile is not None and transfer_keyring is not None:
                profile_generation = args.keyring_profiles_generation
            if transfer_keyring is None:
                return {
                    "status": "unverified",
                    "reason": "missing_recovery_configuration",
                }
        command = raft_snapshot_command(
            args.antfly,
            source_path,
            copy,
            keyring,
            transfer_keyring,
            args.max_input_bytes,
        )
    elif fmt == "directory_key":
        command.extend(
            (
                "storage",
                "verify-directory-key",
                source_path,
                copy["owner"],
                keyring,
            )
        )
    else:
        physical = fmt == "aflite"
        command.extend(
            (
                "--no-agent",
                "backup",
                "inspect" if physical else "verify",
                "--input",
                source_path,
            )
        )
        if physical:
            command.extend(
                ("--file-keyring", keyring, "--staging-dir", args.staging_dir)
            )
        else:
            command.extend(("--keyring", keyring))
        append_limits(command, args)
    protection = {}
    try:
        if fmt == "raft_snapshot":
            check_detached_raft_snapshot(source_path.absolute(), copy)
        initial = source_path.stat()
        if not stat.S_ISREG(initial.st_mode):
            return {"status": "unverified", "reason": "invalid_source_type"}
        operation_control.reserve_input(args, source_path, initial.st_size)
        if args.max_input_bytes is not None and initial.st_size > args.max_input_bytes:
            return {"status": "unverified", "reason": "input_limit_exceeded"}
        deadline = verification_deadline(args, time.monotonic())
        observed = [
            (source_path, file_generation(initial)),
            recovery_generation(Path(keyring)),
        ]
        if profile_generation is not None:
            observed.append(profile_generation)
        if transfer_keyring is not None:
            observed.append(recovery_generation(Path(transfer_keyring)))
        compaction = {}
        if catalog := initial_catalog_root(source_path.absolute(), copy):
            # A rebuilt voter can still be on the initial WAL. Observe the
            # directory as well as the optional marker, including its absence.
            root_stat = catalog.lstat()
            if not stat.S_ISDIR(root_stat.st_mode):
                raise ValueError("expected physical catalog root")
            controls = {catalog: file_generation(root_stat)}
            for child in catalog.iterdir():
                if child.name in (
                    "quepaxa-generation.v1",
                    "quepaxa-generation.pending",
                ):
                    controls[child] = file_generation(child.lstat())
                if child.name in (
                    SELECTOR_NAME,
                    SELECTOR_NAME + ".partial",
                ) or child.name.startswith("quepaxa-wal-"):
                    raise ValueError("unexpected journal beside initial catalog WAL")
            check_catalog_generation(
                catalog, controls, copy.get("quepaxa_voter_generation")
            )
            observed.extend(controls.items())
            if "quepaxa_voter_generation" in copy:
                compaction["quepaxa_voter_generation"] = copy[
                    "quepaxa_voter_generation"
                ]
        if "quepaxa_generation" in copy:
            if fmt != "directory_key":
                raise ValueError("invalid QuePaxa generation format")
            compaction = verify_compaction(
                copy,
                args.antfly,
                source_path.absolute(),
                observed,
                deadline,
                native_report,
                args.max_input_bytes,
                catalog_keyring=catalog_snapshot_keyring(copy, args),
            )
        history = copy.get("quepaxa_history")
        if history is not None:
            if "snapshot_index" in history:
                ring = Path(os.environ["ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING"])
                observed.append(recovery_generation(ring))
            root = source_path.parent.parent.absolute()
            envelopes, required, generations, _ = directory_envelope_members(
                root, track_payloads=True
            )
            package = root / HISTORY_PACKAGE
            if (package in generations) != ("snapshot_index" in history):
                return {"status": "unverified", "reason": "history_package_mismatch"}
            require_transfer_coverage(
                generations, [package] if "snapshot_index" in history else ()
            )
            if envelopes != {source_path.absolute()} or not required <= envelopes:
                return {
                    "status": "unverified",
                    "reason": "unexpected_history_envelopes",
                }
            observed.extend(generations.items())
            for member, generation in generations.items():
                if member.is_file():
                    operation_control.reserve_input(args, member, generation[2])
            if (
                args.max_input_bytes is not None
                and sum(generation[2] for generation in generations.values())
                > args.max_input_bytes
            ):
                return {"status": "unverified", "reason": "input_limit_exceeded"}
            if "snapshot_index" in history:
                # Bind the same physical package as the native replay. The
                # post-replay generation check covers the entire archive.
                _, package_digest = pin_inventory_file(
                    package, generations[package], {}
                )
        journal_digest = copy.get("inherited_journal_marker_sha256")
        if journal_digest is not None:
            marker = inherited_journal_marker(source_path.absolute())
            generation = file_generation(marker.lstat())
            operation_control.reserve_input(args, marker, generation[2])
            independent = marker.with_name("directory.key")
            if (
                marker.resolve(strict=True) != marker
                or generation[2] != 64
                or not path_absent(independent)
                or pin_inventory_file(marker, generation, {})[1] != journal_digest
            ):
                raise ValueError("inherited journal differs from inventory")
            observed.extend(((marker, generation), (independent, None)))
        if fmt in ("aflite", "managed_afe"):
            report = native_report(
                command, deadline - time.monotonic(), scratch=args.staging_dir
            )
        else:
            report = native_report(command, deadline - time.monotonic())
        if (
            journal_digest is not None
            and report.get("expected_inherited_journal_marker_sha256") != journal_digest
        ):
            raise ValueError("journal marker differs from authenticated primary")
        if history is not None:
            replay = native_report(
                [
                    args.antfly,
                    "storage",
                    "verify-quepaxa-history",
                    root,
                    keyring,
                    history["manifest_sha256"],
                ],
                deadline - time.monotonic(),
                request=json.dumps(history["ready"]).encode(),
            )
            if (
                not isinstance(replay, dict)
                or type(replay.get("version")) is not int
                or replay["version"] != 1
                or replay.get("envelope") != report
            ):
                return {"status": "unverified", "reason": "history_envelope_mismatch"}
            actual = {
                field: replay[field]
                for field in ("manifest_sha256", "ready", "node", "voters", "compacted")
            }
            actual["ready"] = native_ready_cut(actual["ready"])
            transfer = replay.get("transfer")
            if "snapshot_index" in history:
                if not isinstance(transfer, dict):
                    raise ValueError("missing history transfer")
                actual.update(
                    transfer_scope=transfer["transfer_scope"],
                    snapshot_index=transfer["index"],
                )
                quepaxa_transfer(
                    {
                        "quepaxa_history": history,
                        "quepaxa_transfer": transfer,
                        "quepaxa_package_sha256": package_digest,
                    }
                )
            elif transfer is not None:
                raise ValueError("unexpected transfer")
            match_history_pin(copy, {"quepaxa_history": actual})
            if "snapshot_index" in history:
                try:
                    confirm_recovery_digest(
                        (package, generations[package]), package_digest, deadline
                    )
                except VerificationError:
                    return {"status": "unverified", "reason": "source_changed"}
        lineage = return_lineage.replay(
            copy,
            args,
            source_path.absolute(),
            keyring,
            observed,
            deadline,
            native_report,
        )
        if not current_generations(observed):
            return {"status": "unverified", "reason": "source_changed"}
        if fmt == RAFT_TRANSFER_FORMAT:
            if (
                not isinstance(report, dict)
                or report.keys() != RAFT_TRANSFER_REPORT_FIELDS
                or report["size_bytes"] != initial.st_size
            ):
                return {"status": "unverified", "reason": "invalid_snapshot_receipt"}
            evidence = dict(report)
            evidence["expected_sha256"] = evidence.pop("sha256")
            match_raft_transfer(copy, evidence)
            verified_sources[copy["ref"]] = observed
            return retirement_result(args, copy, evidence)
        if fmt == "raft_snapshot":
            if report["sha256"] != copy["sha256"]:
                return {"status": "unverified", "reason": "digest_mismatch"}
            if (
                report["format"] != fmt
                or report["changed"] is not False
                or report["size_bytes"] != initial.st_size
            ):
                return {"status": "unverified", "reason": "invalid_snapshot_receipt"}
            transfer_keys = match_raft_snapshot(copy, report)
            verified_sources[copy["ref"]] = observed
            return retirement_result(
                args,
                copy,
                {
                    field: report[field]
                    for field in (
                        "owner",
                        "index",
                        "term",
                        "digest",
                        "ciphertext_digest",
                        "size_bytes",
                        "wrapping_key_id",
                        "cipher",
                        *(RAFT_TRANSFER_FIELDS if transfer_keys else ()),
                        *(
                            report.keys()
                            & {
                                "envelope_cipher",
                                "native_return",
                                "transfer_ciphers",
                                "key_dependency",
                                "transfer_dependencies",
                                "transfer_materialization",
                            }
                        ),
                    )
                },
            )
        if fmt == "directory_key":
            if report["format"] != fmt:
                return {"status": "unverified", "reason": "unexpected_format"}
            # Both commands emit the same native directory inventory. Compare
            # the entire receipt before reducing it to the audit fields.
            if "managed_checkpoint_journal" in copy and canonical_json_sha256(
                report
            ) != canonical_json_sha256(copy["managed_checkpoint_journal"]):
                return {"status": "unverified", "reason": "checkpoint_journal_mismatch"}
            directory_policy = EnvelopeDependency.check_directory_policy(
                report,
                path=Path(os.path.abspath(source_path)).parent,
                owner=copy["owner"],
            )
            source = report
            object_id, key = source["store_id"], source["wrapping_key_id"]
            table = Path(os.path.abspath(source_path)).parent
            if table in getattr(args, "spool_pins", {}):
                keys, pins = args.spool_pins[table]
                spools = {}
                for slot, path in sorted(keys.items()):
                    scope, _ = restore_spool_slot(slot)
                    digest = pin_inventory_file(path, pins[path], {})[1]
                    proof = native_report(
                        [
                            args.antfly,
                            "storage",
                            "verify-restore-spool-key",
                            path,
                            copy["owner"],
                            scope,
                            keyring,
                        ],
                        deadline - time.monotonic(),
                    )
                    if (
                        proof["format"] != "restore_spool_key"
                        or proof["sha256"] != digest
                    ):
                        raise ValueError("restore spool identity mismatch")
                    spools[slot] = proof
                    observed.append((path, pins[path]))
                if spools:
                    if not current_generations(observed):
                        return {"status": "unverified", "reason": "source_changed"}
                    compaction["restore_spools"] = spools
        elif fmt == "aflite":
            if (
                report["completeness"]["scan_complete"] is not True
                or report["source"]["format"] != "lite"
            ):
                return {"status": "unverified", "reason": "incomplete_scan"}
            source = report["source"]
            protection = source["file_protection"]
            object_id, key = protection["file_id"], protection["wrapping_key_id"]
        else:
            if fmt in SEEDS:
                validated = SEEDS[fmt].validation
                if (
                    report["format"] != fmt
                    or report.get(validated) is not True
                    or report["generation"] != copy["generation"]
                    or type(report["size_bytes"]) is not int
                    or report["size_bytes"] != initial.st_size
                ):
                    raise ValueError("standby seed differs from inventory")
                if "topology_sha256" in copy:
                    if copy["size_bytes"] != initial.st_size:
                        raise ValueError(
                            "standby seed size differs from pinned capture"
                        )
                    compaction["topology_sha256"] = copy["topology_sha256"]
                compaction.update(
                    generation=copy["generation"],
                    payload_bytes=report["payload_bytes"],
                )
                compaction[validated] = True
                if fmt == "metadata_seed":
                    compaction["manifest_bytes"] = report["manifest_bytes"]
                    compaction["checkpoint_sha256"] = report["checkpoint_sha256"]
            elif report["format"] != "afe":
                return {"status": "unverified", "reason": "unexpected_format"}
            source = report
            object_id, key = source["stream_id"], source["wrapping_key_id"]
            protection = source
        if source["sha256"] != copy["sha256"]:
            return {"status": "unverified", "reason": "digest_mismatch"}
        if fmt == "afe":
            payload = report.get("payload_format")
            if payload == "managed_embedded":
                return {"status": "unverified", "reason": "managed_inventory_required"}
            if payload not in PLAIN_AFE_PAYLOADS:
                return {"status": "unverified", "reason": "archive_payload_unverified"}
        elif managed and report.get("payload_format") not in (None, "managed_embedded"):
            return {"status": "unverified", "reason": "unexpected_managed_payload"}
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(object_id, str)
            or not re.fullmatch("[0-9a-f]{32}", object_id)
        ):
            return {"status": "unverified", "reason": "invalid_identity"}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return {"status": "unverified", "reason": "verification_failed"}
    if fmt == "directory_key":
        suites = directory_envelope_ciphers(source, wants_cipher)
    else:
        suites = local_archive_ciphers(protection, wants_cipher)
    if suites is None:
        return {"status": "unverified", "reason": "archive_cipher_unverified"}
    managed_report = {"quepaxa_history": history} if history is not None else compaction
    if lineage is not None:
        managed_report[return_lineage.PROBE] = lineage
    if history is not None and "snapshot_index" in history:
        managed_report["quepaxa_transfer"] = transfer
        managed_report["quepaxa_package_sha256"] = package_digest
    if managed:
        try:
            dependencies, recovery_sources = managed_dependencies(
                copy, args.staging_dir, source_path, deadline, profile
            )
            observed.extend(recovery_sources)
            if not current_generations(observed):
                return {"status": "unverified", "reason": "source_changed"}
        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            subprocess.SubprocessError,
            VerificationError,
        ):
            return {"status": "unverified", "reason": "managed_recovery_failed"}
        if wants_cipher and any(
            field not in table for table in dependencies for field in MANAGED_CIPHERS
        ):
            return {"status": "unverified", "reason": "archive_cipher_unverified"}
        managed_report = {
            "scope": "archive_and_managed_table_wrapping_keys",
            "tables": dependencies,
        }
        if "ordinary_tables" in copy:
            managed_report["ordinary_tables"] = sorted(copy["ordinary_tables"])
    verified_sources[copy["ref"]] = observed
    result = {
        **managed_report,
        "wrapping_key_id": key,
        "object_id": object_id,
    }
    if fmt == "directory_key":
        result.update(directory_policy)
        if "managed_checkpoint_verification" in copy:
            result["managed_checkpoint_verification"] = copy[
                "managed_checkpoint_verification"
            ]
    if fmt in ("afe", "aflite", "managed_afe", *SEEDS):
        result["size_bytes"] = initial.st_size
    if fmt == "aflite":
        inventory = report.get("inventory")
        if not isinstance(inventory, dict) or "documents" not in inventory:
            return {"status": "unverified", "reason": "incomplete_scan"}
        result["documents"] = inventory["documents"]
    if (fmt == "afe" or managed) and report.get("payload_format") is not None:
        result["payload_format"] = report["payload_format"]
    if journal_digest is not None:
        result["inherited_journal_marker_sha256"] = journal_digest
    result.update(suites)
    return retirement_result(args, copy, result)


def native_repository_members(root):
    """Snapshot the flat manifest and blob namespaces of a local repository."""
    manifests = root / "manifests"
    blobs = root / "blobs" / "sha256"
    observed = []
    for path in (root, manifests, blobs.parent, blobs):
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("expected physical repository directories")
        observed.append((path, file_generation(info)))

    def digests(path):
        entries = set()
        for member in path.iterdir():
            info = member.lstat()
            digest = repository_member_digest(member, info)
            if digest is None:
                observed.append((member, file_generation(info)))
            else:
                entries.add(digest)
        return entries

    return digests(manifests), digests(blobs), observed


def reconcile_native_repositories(
    repositories, snapshots, copies, results, inventory_dir
):
    by_ref = {result["ref"]: result for result in results}
    standalone_blobs = {}
    for copy, result in zip(copies, results, strict=True):
        if (
            copy["format"] == "afe"
            and "disposition" not in copy
            and result["status"] != "unverified"
        ):
            path = (inventory_dir / copy["path"]).absolute()
            if path.name == copy["sha256"]:
                standalone_blobs.setdefault(path.parent, set()).add(path.name)

    coverage = []
    for root, entries in repositories.items():
        report = {"path": str(root)}
        coverage.append(report)
        snapshot = snapshots[root]
        if snapshot is None:
            report.update(status="unverified", reason="invalid_repository_layout")
            continue
        manifests, blobs, observed = snapshot
        try:
            stable = current_generations(observed)
        except OSError:
            stable = False
        if not stable:
            report.update(status="unverified", reason="repository_contents_changed")
            continue
        declared = {copy["sha256"] for copy in entries if "disposition" not in copy}
        report.update(manifest_count=len(manifests), blob_count=len(blobs))
        if manifests != declared:
            report.update(
                status="unverified",
                reason="incomplete_repository_manifests",
                unlisted_manifest_count=len(manifests - declared),
                missing_manifest_count=len(declared - manifests),
            )
            continue
        checked = [by_ref[copy["ref"]] for copy in entries]
        if any(result["status"] == "unverified" for result in checked):
            report.update(status="unverified", reason="unverified_repository_manifest")
            continue
        covered = {
            wrapper["content_sha256"]
            for result in checked
            for wrapper in result.get("wrappers", ())
        }
        covered.update(standalone_blobs.get(root / "blobs" / "sha256", ()))
        if blobs != covered:
            report.update(
                status="unverified",
                reason="incomplete_repository_blobs",
                unlisted_blob_count=len(blobs - covered),
                missing_blob_count=len(covered - blobs),
            )
        else:
            report["status"] = "verified"
    return coverage


def check_vector_coverage(root, generations, copies, results, inventory_dir):
    """Reconcile native files in the same physical walk as envelope coverage."""
    inventory = VectorInventory()
    aggregates = set()
    for item, row in zip(copies, results, strict=True):
        if "disposition" in item or row["status"] == "unverified":
            continue
        source = inventory_dir / item["path"]
        path = Path(os.path.abspath(source))
        if item["format"] in MOUNTED_TREES:
            if not (path.is_relative_to(root) or root.is_relative_to(path)):
                continue
            if source.resolve(strict=True) != path:
                raise ValueError("ambiguous generation root")
            # Ordinary Raft evidence covers only its declared subtrees.
            aggregate = MOUNTED_TREES[item["format"]](path, item, row)
            aggregates.update(aggregate.trees)
        elif path.is_relative_to(root) and (identity := native_member(path)):
            if (
                path not in generations
                or path in inventory.members
                or source.resolve(strict=True) != path
            ):
                raise ValueError("missing or duplicate vector inventory path")
            inventory.register(path, identity, item, row)
    inventory.validate()
    for path, generation in generations.items():
        # Whole-generation receipts already authenticate their own trees.
        if aggregates and any(parent in aggregates for parent in path.parents):
            continue
        if posting_authority(path) and inventory.authorities.get(path) is None:
            raise ValueError("unlisted posting authority")
        if identity := native_member(path):
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or file_generation(info) != generation:
                raise ValueError("vector member changed during inventory")
            inventory.check_file(path, identity, info.st_size)


def check_secondary_coverage(root, generations, copies, results, inventory_dir):
    inventory = SecondaryInventory()
    for item, result in zip(copies, results, strict=True):
        if "disposition" in item:
            continue
        source = inventory_dir / item["path"]
        if Path(os.path.abspath(source)).is_relative_to(root):
            inventory.register(inventory_dir, item, result)
    inventory.verify(generations, collect_wal=True)


def check_quepaxa_coverage(generations, members, inventory_dir):
    """A bare WAL receipt must not hide a separately wrapped recovery base."""
    packages = set()
    selectors = set()
    selected_directories = set()
    returns = set()
    for item in members:
        if item["format"] == NATIVE_RETURN_BUNDLE_FORMAT:
            returns.add(Path(os.path.abspath(inventory_dir / item["path"])))
        if item["format"] != "directory_key":
            continue
        wal = Path(os.path.abspath(inventory_dir / item["path"])).parent
        if "quepaxa_generation" in item:
            packages.add(wal.parent / SNAPSHOT_NAME)
            if item["quepaxa_generation"]["id"] is not None:
                selectors.add(wal.parent.parent / SELECTOR_NAME)
                selected_directories.add(wal.parent)
        elif "snapshot_index" in item.get("quepaxa_history", {}):
            packages.add(wal.parent / HISTORY_PACKAGE)
    require_return_coverage(generations, returns)
    require_transfer_coverage(generations, packages)
    if any(
        path.name.startswith("quepaxa-wal-") and path not in selected_directories
        for path in generations
    ):
        raise ValueError("unaccounted QuePaxa WAL generation")
    if selectors != {
        path
        for path in generations
        if path.name in (SELECTOR_NAME, SELECTOR_NAME + ".partial")
    }:
        raise ValueError("wrong QuePaxa generation selector inventory")


def reconcile_directory_envelopes(
    snapshots,
    copies,
    results,
    inventory_dir,
    *,
    siblings=None,
    require_voter_controls=False,
):
    declared = {}
    for copy, result in zip(copies, results, strict=True):
        if copy["format"] == "directory_key" and "disposition" not in copy:
            source = inventory_dir / copy["path"]
            path = Path(os.path.abspath(source))
            declared.setdefault(path, []).append((source, result))
    coverage = []
    by_ref = {item["ref"]: result for item, result in zip(copies, results, strict=True)}
    scopes = directory_scope_members(
        snapshots, inventory_dir, copies, tree_formats=MOUNTED_TREES
    )
    claims = quepaxa_siblings.walks(inventory_dir, copies, snapshots)
    for root, snapshot in snapshots.items():
        report = {"path": str(root)}
        coverage.append(report)
        if snapshot is None:
            report.update(
                status="unverified", reason="invalid_directory_envelope_layout"
            )
            continue
        try:
            stable = directory_envelope_members(root) == snapshot
            if root in claims:
                pins = (siblings or {}).get(root.parent)
                if not pins:
                    report.update(
                        status="unverified", reason="incomplete_quepaxa_inventory"
                    )
                    continue
                stable = stable and current_generations(pins)
                report[quepaxa_siblings.FIELD] = claims[root][0]
            if live_table_root(root):
                if not siblings or root not in siblings:
                    raise ValueError("missing initial table sibling inventory")
                commitment, pins = siblings[root]
                report["table_siblings_sha256"] = commitment
                stable = stable and all(
                    file_generation(path.lstat()) == pin for path, pin in pins.items()
                )
        except (OSError, ValueError, RuntimeError):
            stable = False
        if not stable:
            report.update(
                status="unverified", reason="directory_envelope_contents_changed"
            )
            continue
        envelopes, required, generations, snapshot_files = snapshot
        members = scopes[root]
        try:
            managed_generations.check_directory(
                generations, inventory_dir, members, by_ref
            )
            verify_historical_metadata(
                (p for p in generations if p.name.casefold() == PLAINTEXT_METADATA),
                generations,
            )
        except managed_generations.ManagedCoverageError as exc:
            report.update(status="unverified", reason=str(exc))
            continue
        except (OSError, ValueError, KeyError, TypeError, RuntimeError):
            report.update(
                status="unverified", reason="invalid_managed_generation_layout"
            )
            continue
        seed_paths = {
            Path(os.path.abspath(inventory_dir / item["path"])): item["format"]
            for item in members
            if item["format"] in SEEDS
        }
        if any(
            conflicting_metadata(p, seed_paths)
            or credential_member(p)
            and (p not in seed_paths or seed_paths[p] != SEED_NAMES.get(p.name))
            for p in generations
        ):
            report.update(status="unverified", reason="unlisted_standby_credentials")
            continue
        receipts = [by_ref[item["ref"]] for item in members]
        try:
            spool_inventory = (
                siblings[root][1] if live_table_root(root) else generations
            )
            tables = restore_spool_inventory(spool_inventory)
            for table, keys in tables.items():
                if (
                    not live_table_root(table)
                    or table / "directory.key" not in envelopes
                ):
                    raise ValueError("restore spool without live primary")
                rows = declared.get(table / "directory.key", ())
                if len(rows) != 1:
                    raise ValueError("ambiguous restore spool owner")
                observed = rows[0][1].get("restore_spools", {})
                if observed.keys() != keys.keys():
                    raise ValueError("restore spool inventory mismatch")
                for scope, path in keys.items():
                    if (
                        observed.get(scope, {}).get("sha256")
                        != pin_inventory_file(path, spool_inventory[path], {})[1]
                    ):
                        raise ValueError("unverified restore spool")
            if len(tables) != sum("restore_spools" in row for row in receipts):
                raise ValueError("unexpected restore spool receipt")
            if digest := restore_spool_commitment(inventory_dir, members, by_ref):
                report["restore_spools_sha256"] = digest
        except (ValueError, OSError, RuntimeError):
            report.update(
                status="unverified", reason="incomplete_restore_spool_inventory"
            )
            continue
        try:
            check_quepaxa_coverage(generations, members, inventory_dir)
        except (ValueError, OSError, RuntimeError):
            report.update(status="unverified", reason="incomplete_quepaxa_inventory")
            continue
        try:
            check_vector_coverage(root, generations, members, receipts, inventory_dir)
        except (ValueError, OSError, RuntimeError):
            report.update(status="unverified", reason="incomplete_vector_inventory")
            continue
        report["envelope_count"] = len(envelopes)
        listed = {
            Path(os.path.abspath(inventory_dir / item["path"]))
            for item in members
            if item["format"] == "directory_key"
        }
        duplicates = {path for path in listed if len(declared[path]) != 1}
        inherited = set()
        for path in envelopes & listed:
            if not any(
                "inherited_journal_marker_sha256" in row for _, row in declared[path]
            ):
                continue
            marker = inherited_journal_marker(path)
            if marker in generations:
                inherited.add(marker.with_name("directory.key"))
        # A separate table enrollment always requires its own journal key.
        if inherited:
            for marker in generations:
                if marker.name.endswith(".enrolled"):
                    inherited.difference_update(enrollment_envelopes(marker))
        differences = {
            "unlisted_envelopes": envelopes - listed,
            "missing_envelopes": listed - envelopes,
            "duplicate_envelopes": duplicates,
            "missing_enrollment_envelopes": required - envelopes - inherited,
        }
        if any(differences.values()):
            report.update(status="unverified", reason="incomplete_directory_envelopes")
            report.update(
                (field, sorted(str(path.relative_to(root)) for path in paths))
                for field, paths in differences.items()
                if paths
            )
            continue
        if not envelopes:
            report.update(status="unverified", reason="empty_directory_envelope_root")
        elif any(declared[path][0][1]["status"] == "unverified" for path in envelopes):
            report.update(status="unverified", reason="unverified_directory_envelope")
        else:
            try:
                exact_paths = all(
                    declared[path][0][0].resolve(strict=True) == path
                    for path in envelopes
                )
            except (OSError, ValueError, RuntimeError):
                exact_paths = False
            if not exact_paths:
                report.update(
                    status="unverified", reason="unexpected_directory_envelope_path"
                )
        if report.get("status") == "unverified":
            continue
        if require_voter_controls:
            for family in VOTER_CONTROL_FAMILIES:
                try:
                    refs = check_voter_controls(
                        inventory_dir,
                        members,
                        by_ref,
                        family=family,
                        generations=generations,
                    )
                    if refs:
                        report[f"{family}_wal_refs"] = refs
                except (ValueError, KeyError, TypeError, OSError, RuntimeError):
                    report.update(
                        status="unverified", reason=f"incomplete_{family}_wal_controls"
                    )
                    break
            if report.get("status") == "unverified":
                continue
        try:
            check_secondary_coverage(
                root, generations, members, receipts, inventory_dir
            )
            digest = secondary_commitment(root, inventory_dir, members, by_ref)
            if digest is not None:
                report["secondary_index_sha256"] = digest
        except (ValueError, OSError, RuntimeError):
            report.update(status="unverified", reason="incomplete_secondary_inventory")
            continue
        try:
            voters, payloads = raft_snapshot_members(
                root,
                members,
                inventory_dir,
                receipts=by_ref,
                snapshot_files=snapshot_files,
            )
            # Each retained name needs its own receipt even if it is still
            # hard-linked to the current file. Rewrap can split those links.
            required_files = {
                p
                for p in snapshot_files
                if p.parent in voters or p.parent.parent in voters
            }
            # A partial disk copy can contain an independently rewrapped
            # retained link or interrupted stage without its original WAL.
            # Another voter's successful audit cannot cover those files.
            independent = set(independent_raft_snapshots(inventory_dir, members))
            if any(
                reserved_raft_snapshot_root(p) is not None
                for p in snapshot_files - required_files - independent
            ):
                raise ValueError("unowned Raft snapshot or interrupted publication")
            if not required_files <= payloads.keys() or any(
                p.resolve(strict=True) != p for p in payloads
            ):
                raise ValueError("missing Raft snapshot receipt")
        except (ValueError, OSError, RuntimeError):
            report.update(status="unverified", reason="incomplete_raft_snapshots")
            continue
        if voters or payloads:
            refs = {item["ref"] for item in payloads.values()}
            report["raft_snapshot_refs"] = sorted(refs)
            if any(
                row["status"] == "unverified" and row["ref"] in refs for row in receipts
            ):
                report.update(status="unverified", reason="unverified_raft_snapshot")
                continue
        report["status"] = "verified"
    return coverage


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "inventory", type=Path, help="JSON inventory of immutable retained copies"
    )
    parser.add_argument(
        "--retained-return-lineage",
        action="append",
        nargs=5,
        default=[],
        metavar=(
            "APPROVED",
            "ACTIVATION",
            "ACTIVATION_SHA256",
            "CUTOVER",
            "CUTOVER_SHA256",
        ),
        help="verify each protected return after a single full-history QuePaxa repair",
    )
    parser.add_argument(
        "--destruction-records",
        type=Path,
        help="independently trusted JSON records for confirmed copy destruction",
    )
    parser.add_argument(
        "--retiring-key",
        dest="retiring_keys",
        action="append",
        default=[],
        help="exact wrapping key ID, KMS key ARN or artifact data_key_id (repeat per ID)",
    )
    parser.add_argument(
        "--retiring-archive-cipher",
        dest="retiring_archive_ciphers",
        action="append",
        choices=RETIREMENT_CIPHERS,
        default=[],
        help="authenticated backup payload cipher to retire (repeat for each cipher)",
    )
    parser.add_argument(
        "--require-key-descriptors",
        action="store_true",
        help="require native v1 descriptors for verified Lite file, archive, native primary, directory, artifact root, lake cache, Raft snapshot, cohort, managed primary and physical generation envelopes",
    )
    parser.add_argument("--archive-keyring", help="authorized AFE recovery keyring")
    parser.add_argument(
        "--keyring-profiles",
        dest="keyring_profiles_path",
        type=Path,
        help="trusted JSON map of keyrings for individual AFE, Lite and directory envelope copies",
    )
    parser.add_argument(
        "--native-catalog-keyring",
        help="authorized native backup catalog recovery keyring",
    )
    parser.add_argument(
        "--native-recovery-profiles",
        type=Path,
        help="trusted JSON map of named native repository recovery profiles",
    )
    parser.add_argument(
        "--manifest-openssl-library",
        help="trusted OpenSSL 3.5+ library for native backup attestations",
    )
    parser.add_argument(
        "--directory-keyring", help="authorized directory envelope recovery keyring"
    )
    parser.add_argument(
        "--snapshot-transfer-keyring",
        help="authorized Raft snapshot and native return transfer keyring",
    )
    parser.add_argument(
        "--field-keyring", help="authorized managed Raft primary field keyring"
    )
    parser.add_argument(
        "--auth-seed-keyring", help="standby authentication seed wrapping keyring"
    )
    parser.add_argument(
        "--standalone-metadata-keyring",
        help="standalone metadata recovery keyring (defaults to ANTFLY_STANDALONE_METADATA_KEYRING)",
    )
    parser.add_argument(
        "--lake-cache-keyring", help="external lake range cache wrapping keyring"
    )
    parser.add_argument(
        "--artifact-keyring", help="filesystem artifact root recovery keyring"
    )
    parser.add_argument(
        "--spool-keyring", help="logical replication spool recovery keyring"
    )
    parser.add_argument(
        "--workflow-keyring", help="workflow document artifact recovery keyring"
    )
    parser.add_argument("--file-keyring", help="authorized Lite recovery keyring")
    parser.add_argument(
        "--managed-options", help="trusted JSON protected table recovery options"
    )
    parser.add_argument(
        "--managed-operator-secret",
        help="path to the 32-byte protected table operator secret",
    )
    parser.add_argument(
        "--managed-recovery-profiles",
        type=Path,
        help="trusted JSON map of named managed recovery profiles",
    )
    parser.add_argument(
        "--staging-dir", help="protected scratch for physical database inspection"
    )
    parser.add_argument("--antfly", default="antfly", help="Antfly CLI executable")
    parser.add_argument(
        "--timeout", type=int, default=3600, help="per-copy timeout in seconds"
    )
    parser.add_argument(
        "--max-input-bytes", type=int, help="per-copy native input limit"
    )
    parser.add_argument(
        "--max-expanded-bytes", type=int, help="per-copy native expansion limit"
    )
    parser.add_argument(
        "--require-complete-native-repositories",
        action="store_true",
        help="require evidence for every manifest and blob in each listed local repository",
    )
    parser.add_argument(
        "--directory-envelope-root",
        type=Path,
        action="append",
        default=[],
        help="require evidence for each directory.key and ordinary encrypted Raft voter snapshot in a stopped or immutable root",
    )
    lifecycle.add_timeout_argument(parser)
    operation_control.add_limits(parser, worker=True)
    args = parser.parse_args(argv)
    if any(
        limit is not None and limit <= 0
        for limit in (args.max_input_bytes, args.max_expanded_bytes)
    ):
        parser.error("byte limits must be positive")
    if any(not key.strip() for key in args.retiring_keys) or args.timeout <= 0:
        parser.error("supply nonempty key IDs and a positive timeout")
    if not args.retiring_keys and not args.retiring_archive_ciphers:
        parser.error("supply a retiring key or archive cipher")
    try:
        deadline = lifecycle.operation_deadline(args)
        if (
            deadline is None
            and operation_control.current() is None
            and not hasattr(args, "controller_deadline")
        ):
            # Allow a full copy scan after the common preflight window.
            # An enclosing controller already set the absolute deadline.
            deadline = (
                time.monotonic() + operation_control.DEFAULT_SECONDS + args.timeout
            )
        with operation_control.offline(
            args, deadline=deadline, disposable_readers=True
        ) as budget:
            if budget.max_bytes != operation_control.MAX_BYTES:
                args.inventory_inputs = operation_control.InventoryInputs(budget)
                args.max_input_bytes = budget.limit("max_bytes", args.max_input_bytes)
                args.max_expanded_bytes = budget.limit(
                    "max_bytes", args.max_expanded_bytes
                )
            result = _audit(args, parser)
            if type(result) is not int:
                code, report = result
                encoded = operation_control.encode_report(
                    report,
                    limit=budget.memory_bytes // 16
                    if hasattr(args, "controller_deadline")
                    else None,
                )
    except (InterruptedError, ValueError, VerificationError) as exc:
        print(json.dumps({"status": "unverified", "reason": str(exc)}))
        return 2
    if type(result) is int:
        return result
    print(encoded)
    return code


def _audit(args, parser):
    retiring_keys = list(dict.fromkeys(args.retiring_keys))
    args.retiring_keys = frozenset(retiring_keys)
    args.retirement_targets = RetirementTargets(args.retiring_keys)
    started_at = audit_timestamp()
    try:
        inventory_pins = pin_file(args.inventory)
        raw = read_bytes(inventory_pins)
        mount_pins = {}
        retained_returns = {}
        copies = inventory(
            raw,
            key_descriptors=args.require_key_descriptors,
            mount_pins=mount_pins,
            base=args.inventory.parent,
            audit=True,
            retained_returns=retained_returns,
        )
        transfer_trees = raft_transfer.trees(copies, args.inventory.parent)
        args.successor_ceremonies = return_lineage.prepare(
            args.retained_return_lineage, retained_returns
        )
        require_catalog_auth(copies, args.inventory.parent, mount_pins)
        require_data_auth(copies, args.inventory.parent, mount_pins)
    except (OSError, ValueError) as exc:
        print(f"Invalid retention inventory ({exc})", file=sys.stderr)
        return 2
    repositories = {}
    repository_snapshots = {}
    if args.require_complete_native_repositories:
        for copy in copies:
            if copy["format"] == "native_repository":
                root = (args.inventory.parent / copy["path"]).absolute()
                repositories.setdefault(root, []).append(copy)
        if not repositories:
            parser.error("repository coverage requires a native_repository entry")
        for root in repositories:
            try:
                repository_snapshots[root] = native_repository_members(root)
            except (OSError, ValueError):
                repository_snapshots[root] = None
    directory_snapshots = {}
    siblings = {}
    for root in dict.fromkeys(
        Path(os.path.abspath(path)) for path in args.directory_envelope_root
    ):
        try:
            if live_table_root(root):
                siblings[root] = table_sibling_snapshot(root)
            directory_snapshots[root] = directory_envelope_members(root)
        except (OSError, ValueError, RuntimeError):
            directory_snapshots[root] = None
    try:
        if args.successor_ceremonies:
            for snapshot in directory_snapshots.values():
                if snapshot is not None:
                    return_lineage.require_settled_wals(snapshot[2])
        siblings.update(
            quepaxa_siblings.capture(args.inventory.parent, copies, directory_snapshots)
        )
        require_secondary_roots(copies, args.inventory.parent, directory_snapshots)
        if args.require_key_descriptors:
            require_voter_roots(copies, args.inventory.parent, directory_snapshots)
    except ValueError as exc:
        parser.error(str(exc))
    records_path = args.destruction_records
    args.destruction_records = {}
    if records_path is not None:
        try:
            (
                args.destruction_records,
                args.destruction_records_generation,
                records_digest,
            ) = load_destruction_records(records_path)
        except (OSError, ValueError) as exc:
            print(f"Invalid destruction records ({exc})", file=sys.stderr)
            return 2
    args.managed_profiles, args.native_profiles, args.keyring_profiles = {}, {}, {}
    try:
        if args.managed_recovery_profiles is not None:
            args.managed_profiles, args.managed_profiles_generation = (
                load_recovery_profiles(
                    args.managed_recovery_profiles,
                    {"archive_keyring", "options", "operator_secret"},
                )
            )
        if args.native_recovery_profiles is not None:
            args.native_profiles, args.native_profiles_generation = (
                load_recovery_profiles(
                    args.native_recovery_profiles,
                    {"catalog_keyring", "shard_keyring", "policy"},
                )
            )
        if args.keyring_profiles_path is not None:
            args.keyring_profiles, args.keyring_profiles_generation = (
                load_recovery_profiles(args.keyring_profiles_path, {"keyring"})
            )
    except (OSError, ValueError) as exc:
        print(f"Invalid recovery profiles ({exc})", file=sys.stderr)
        return 2
    cli_pins = ()
    if any(c.get("disposition") != "destroyed" for c in copies):
        try:
            cli_pins = pin_executable(args.antfly)
        except (OSError, ValueError) as exc:
            print(f"Cannot pin recovery executable ({exc})", file=sys.stderr)
            return 2
        args.antfly = str(cli_pins[-1][0])
    args.authority_pins = pin_recovery_authorities(copies, args, cli_pins)
    args.spool_pins = {}
    for root, snapshot in directory_snapshots.items():
        if snapshot is None:
            continue
        pins = siblings[root][1] if live_table_root(root) else snapshot[2]
        try:
            for table, keys in restore_spool_inventory(pins).items():
                args.spool_pins[table] = keys, pins
        except (ValueError, OSError, RuntimeError):
            directory_snapshots[root] = None
    transfer_pins = raft_transfer.observe(transfer_trees)
    verified_sources = {}
    blob_reports = {}
    results = [
        {
            "ref": c["ref"],
            "format": c["format"],
            "expected_sha256": c["sha256"],
            **{
                field: c[field]
                for field in (
                    "recovery_profile",
                    "transfer_recovery_profile",
                    "field_recovery_profile",
                    "primary_recovery_profile",
                    "catalog_recovery_profile",
                )
                if field in c
            },
            **verify_with_deadline(c, args, verified_sources, blob_reports),
        }
        for c in copies
    ]
    report = {"inventory_sha256": hashlib.sha256(raw).hexdigest(), "copies": results}
    if retained_returns:
        report[retained_return.FIELD] = sorted(retained_returns)

    def reconcile_coverage():
        if args.require_complete_native_repositories:
            report["repository_coverage"] = reconcile_native_repositories(
                repositories,
                repository_snapshots,
                copies,
                results,
                args.inventory.parent,
            )
        if directory_snapshots:
            report["directory_envelope_coverage"] = reconcile_directory_envelopes(
                directory_snapshots,
                copies,
                results,
                args.inventory.parent,
                siblings=siblings,
                require_voter_controls=args.require_key_descriptors,
            )
        coverage = (
            report.get("directory_envelope_coverage", []) if directory_snapshots else []
        )
        managed_generations.record_coverage(args.inventory.parent, copies, coverage)
        if coverage:
            report["directory_envelope_coverage"] = coverage

    # Exhaustive root walks can outlive an input keyring, signature or
    # recovery policy. Check all sources after those walks, including
    # inputs outside the roots. Recompute affected verdicts on failure.
    reconcile_coverage()
    changed = False
    for result in results:
        source = verified_sources.get(result["ref"])
        if source is None:
            continue
        try:
            if current_generations(source) and current_generations(
                args.authority_pins[result["ref"]]
            ):
                continue
        except OSError:
            pass
        mark_unverified(result, "source_changed")
        changed = True
    if changed:
        reconcile_coverage()
    reconcile_index_control_members(copies, results, args.inventory.parent)

    if transfer_trees:
        report[raft_transfer.FIELD] = raft_transfer.coverage(
            transfer_trees,
            transfer_pins,
            {r["ref"] for r in results if r["status"] == "unverified"},
        )
    statuses = {r["status"] for r in results}
    for field in (
        "repository_coverage",
        "directory_envelope_coverage",
        raft_transfer.FIELD,
    ):
        statuses.update(root["status"] for root in report.get(field, ()))
    if records_path is not None:
        report["destruction_records_sha256"] = records_digest
    if len(retiring_keys) == 1:
        report["retiring_key"] = retiring_keys[0]
    elif retiring_keys:
        report["retiring_keys"] = retiring_keys
    if args.retiring_archive_ciphers:
        report["retiring_archive_ciphers"] = list(
            dict.fromkeys(args.retiring_archive_ciphers)
        )
    # Keep per-copy dependencies visible even if the aggregate evidence
    # disagrees. A verified replacement cannot clear a conflicting mirror.
    if reason := retention_conflict(copies, results):
        statuses.add("unverified")
        report["reason"] = reason
    try:
        stable_inventory = current_generations(inventory_pins) and all(
            file_generation(path.lstat()) == pin for path, pin in mount_pins.items()
        )
    except OSError:
        stable_inventory = False
    if not stable_inventory:
        statuses.add("unverified")
        report["reason"] = "inventory_changed"
    try:
        stable_cli = current_generations(cli_pins)
    except OSError:
        stable_cli = False
    if not stable_cli:
        statuses.add("unverified")
        report["reason"] = "executable_changed"
    has_dependencies = bool(
        statuses.intersection(("requires_key", "uses_retiring_archive_cipher"))
    )
    status = (
        "unverified"
        if "unverified" in statuses
        else "retirement_dependency"
        if has_dependencies
        else retained_return.PENDING
        if retained_returns
        else "verified_clear"
    )
    report.update(
        audit="retained-backup-keys",
        started_at=started_at,
        completed_at=audit_timestamp(),
        status=status,
    )
    code = (
        2
        if status in ("unverified", retained_return.PENDING)
        else int(has_dependencies)
    )
    return code, report


if __name__ == "__main__":
    raise SystemExit(main())
