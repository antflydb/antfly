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

"""Recover pinned local archives into disposable storage and emit fleet receipts."""

import argparse
import hashlib
import json
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

from recovery.authority import open_pinned, pin_file, read_pinned
from recovery.archives import (
    lite_probe_digest,
    managed_table_inventory,
    valid_lite_restore,
    validate_managed_restore,
)
from recovery.drills import (
    ArchiveRecovery,
    VerificationError,
    archive_authority,
    check_lite_document,
    inspect_destination,
    lite_restore_evidence,
    pin_recovery_cli,
    private_download,
    recovery_cli,
    remaining_seconds,
)
from recovery.evidence import (
    audit_timestamp,
    bounded_recovery_chunks,
    timestamp,
    unique_fields,
)
from recovery.key_dependency import BACKUP_FORMATS, NATIVE_PRIMARY_AFE_FORMAT
from recovery.native import read_observations, verify_native
from recovery.native_primary import PRIMARY_PROBE_FIELDS, verify_primary_restore
from recovery.generations import (
    current_generations,
    scratch_identity,
)
from recovery.retained_inventory import (
    inventory,
    native_primary_owner_groups,
)


def require_fields(value, names):
    if not isinstance(value, dict) or value.keys() != set(names):
        raise ValueError("invalid recovery fields")


@dataclass(frozen=True)
class PreparedCopy:
    args: SimpleNamespace
    source_pins: tuple
    staging: tuple
    authority: tuple
    archive: ArchiveRecovery | None
    lite_probe_sha256: str | None

    @property
    def source(self):
        return self.source_pins[-1][0]

    @property
    def pins(self):
        return (*self.source_pins, self.staging, *self.authority)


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


def prepare_copy(options, copy, source, probe):
    fmt = copy["format"]
    if fmt not in {"afe", "aflite", "managed_afe"}:
        raise VerificationError("a native backup requires a separate recovery drill")
    fields = (
        {
            "directory_keyring",
            "directory_owner",
            "managed_options",
            "managed_operator_secret",
            "checks",
        }
        if fmt == "managed_afe"
        else {"file_keyring", "document_key", "document_sha256"}
    )
    if fmt != "aflite":
        fields.add("archive_keyring")
    require_fields(probe, fields)
    if not all(isinstance(v, str) and v.strip() for v in probe.values()):
        raise ValueError("invalid probe")
    canary = None
    if fmt != "managed_afe":
        canary = lite_probe_digest(probe["document_key"], probe["document_sha256"])
    base = options.plan.absolute().parent
    args = SimpleNamespace(
        antfly=options.antfly,
        timeout_seconds=options.timeout_seconds,
        archive_sha256=copy["sha256"],
        **{
            k: v
            if k in {"document_key", "document_sha256", "directory_owner"}
            else base / v
            for k, v in probe.items()
        },
    )
    staging = scratch_identity(options.scratch_dir)
    source_pins = pin_file(source)
    args.archive_size = source_pins[-1][1][2]
    if not args.archive_size:
        raise VerificationError("empty retained backup")
    if fmt == "aflite":
        args.file_keyring, pins = archive_authority(args.file_keyring)
        pins.extend(pin_recovery_cli(args))
        archive = None
    else:
        archive = ArchiveRecovery(args, managed=fmt == "managed_afe")
        if archive.checks is not None and managed_table_inventory(
            archive.checks[0]
        ) != managed_table_inventory(copy):
            raise VerificationError("managed tables differ from inventory")
        pins = archive.observed
        args = archive.args
    return PreparedCopy(args, source_pins, staging, tuple(pins), archive, canary)


def recover_copy(options, prepared, observed):
    args, source = prepared.args, prepared.source
    # The timeout belongs to this restore, not the preceding roster checks.
    args.deadline = time.monotonic() + options.timeout_seconds
    if not current_generations(prepared.pins):
        raise VerificationError("local recovery inputs changed before restore")
    remaining_seconds(args.deadline)
    with tempfile.TemporaryDirectory(
        dir=options.scratch_dir, prefix="antfly-local-"
    ) as tmp:
        work = Path(tmp).absolute()
        work_pin = scratch_identity(work, private=True)
        recovery = prepared.archive
        if recovery is None:
            evidence = restore_snapshot(
                args, prepared.source_pins, work, (*prepared.pins, work_pin)
            )
        else:

            def confirm_source():
                if not current_generations(prepared.pins):
                    raise VerificationError("local archive changed during recovery")

            # Keep the preflight mount and its selected target pinned across
            # every CLI invocation, even when authentication observes the
            # resolved path again after entering the staging directory.
            with recovery.private_stage(
                work_pin, inputs=(*prepared.source_pins, prepared.staging)
            ):
                evidence = recovery.restore(source, confirm_source, work=work)
        if not current_generations([work_pin]):
            raise VerificationError("private recovery scratch directory changed")
    remaining_seconds(args.deadline)
    if not current_generations(prepared.pins):
        raise VerificationError("local recovery inputs changed during scratch cleanup")
    remaining_seconds(args.deadline)
    if recovery is not None:
        # Include external observations from earlier interrupted attempts too.
        recovery.check_inputs()
        observed.extend(recovery.observed[len(prepared.authority) :])
    if prepared.lite_probe_sha256 is None:
        return evidence["managed_restore"]
    return evidence["lite_restore"]


def verify_primary_observation(
    report, probe, *, identity, scope_id, digest, copy, reserved_envelopes
):
    """Bind the controller's cold reads to this exact local archive inventory."""
    pins = PRIMARY_PROBE_FIELDS
    require_fields(probe, pins | {"report", "report_sha256"})
    expected = {
        "version": 1,
        "recovery_identity": identity,
        "scope_id": scope_id,
        "inventory_sha256": digest,
        "ref": copy["ref"],
        "sha256": copy["sha256"],
    }
    require_fields(report, expected.keys() | {"recovered_at", "native_primary_restore"})
    if (
        type(report["version"]) is not int
        or any(report[field] != value for field, value in expected.items())
        or timestamp(report["recovered_at"]) > datetime.now(UTC)
    ):
        raise ValueError("native primary observation differs from recovery plan")
    proof = report["native_primary_restore"]
    verify_primary_restore(
        proof,
        {field: probe[field] for field in pins},
        native_primary_owner_groups(copy["native_primary_owners"]),
        reserved_envelopes,
    )
    return report["recovered_at"], {"native_primary_restore": proof}


def verify(options):
    observed = []
    plan = json.loads(
        read_pinned(options.plan.absolute(), observed), object_pairs_hook=unique_fields
    )
    require_fields(plan, {"version", "recovery_identity", "scopes"})
    if type(plan["version"]) is not int or plan["version"] != 1:
        raise ValueError("unsupported plan")
    identity = plan["recovery_identity"]
    if (
        not isinstance(identity, str)
        or not identity.strip()
        or not isinstance(plan["scopes"], dict)
    ):
        raise ValueError("invalid recovery plan")
    rows = []
    pending = []
    reserved_envelopes = set()
    for scope_id, scope in plan["scopes"].items():
        require_fields(scope, {"inventory", "inventory_sha256", "probes"})
        path = options.plan.absolute().parent / scope["inventory"]
        raw = read_pinned(path, observed)
        digest = hashlib.sha256(raw).hexdigest()
        if not scope_id.strip() or digest != scope["inventory_sha256"]:
            raise VerificationError("scope or inventory digest differs from plan")
        copies = {
            c["ref"]: c
            for c in inventory(raw)
            if c["format"] in BACKUP_FORMATS and c.get("disposition") != "destroyed"
        }
        require_fields(scope["probes"], copies)
        for ref, copy in copies.items():
            probe = scope["probes"][ref]
            row = {
                "scope_id": scope_id,
                "inventory_sha256": digest,
                "source": {"ref": ref},
                "sha256": copy["sha256"],
            }
            rows.append(row)
            if copy["format"] == NATIVE_PRIMARY_AFE_FORMAT:
                row["recovered_at"], proof = verify_primary_observation(
                    read_observations(options.plan.absolute().parent, probe, observed),
                    probe,
                    identity=identity,
                    scope_id=scope_id,
                    digest=digest,
                    copy=copy,
                    reserved_envelopes=reserved_envelopes,
                )
                row.update(proof)
            elif copy["format"] == "native_repository":
                row["recovered_at"] = verify_native(
                    read_observations(options.plan.absolute().parent, probe, observed),
                    probe,
                    identity=identity,
                    scope_id=scope_id,
                    inventory_sha256=digest,
                    copy=copy,
                )
                row["native_report_sha256"] = probe["report_sha256"]
            else:
                prepared = prepare_copy(
                    options, copy, path.parent / copy["path"], probe
                )
                observed.extend(prepared.pins)
                pending.append((row, copy, prepared))

    # Validate the entire roster before opening any backup. Recheck each
    # member at dispatch and the complete roster before releasing receipts.
    if not current_generations(observed):
        raise VerificationError("local recovery inputs changed during preflight")
    for row, copy, prepared in pending:
        scan = recover_copy(options, prepared, observed)
        if copy["format"] == "managed_afe":
            validate_managed_restore(scan, copy)
            row["managed_restore"] = scan
        else:
            if not valid_lite_restore(scan, prepared.lite_probe_sha256):
                raise VerificationError(
                    "invalid Lite recovery scan or probe differs from plan"
                )
            row["lite_probe_sha256"] = scan["lite_probe_sha256"]
            row["lite_scan"] = scan["file_protection"]
        row["recovered_at"] = audit_timestamp()
        # Validate and timestamp this proof within its own budget before the
        # next copy receives a fresh deadline.
        remaining_seconds(prepared.args.deadline)
    if not rows or not current_generations(observed):
        raise VerificationError("empty recovery or inputs changed during verification")
    for row in rows:
        row.update(restored=True, cold_reopen=True, data_verified=True)
    return {"version": 2, "recovery_identity": identity, "copies": rows}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("--antfly", required=True, type=Path)
    parser.add_argument("--scratch-dir", required=True, type=Path)
    parser.add_argument("--timeout-seconds", type=int, default=900)
    options = parser.parse_args(argv)
    if options.timeout_seconds <= 0:
        parser.error("expected a positive per-copy timeout")
    try:
        report = verify(options)
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
        VerificationError,
    ):
        # No partial receipts or private configuration paths on failure.
        print("Local backup recovery unverified", file=sys.stderr)
        return 2
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
