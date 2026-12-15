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

"""Verify a generation-pinned GCS archive by recovering encrypted Lite or managed tables."""

import argparse
import http.client
import json
import re
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import quote

from backup_recovery_drill import (
    VerificationError,
    inspect_destination,
    lite_archive_evidence,
    recovery_keyrings,
    load_managed_recovery_checks,
    restore_managed_archive,
    recovery_cli,
    restore_lite_document,
    verify_recovery_archive,
)
from verify_gcs_retirement import (
    KMS_KEY,
    NUMBER,
    gcs_access_token,
    gcs_client,
    gcs_response,
)
from verify_retained_backup_keys import (
    audit_timestamp,
    current_generations,
    recovery_generation,
)


def download(token, path, selector, archive, size, timeout):
    with gcs_response(token, path, selector, media=True, timeout=timeout) as response:
        with archive.open("xb") as sink:
            remaining = size
            while remaining:
                chunk = response.read(min(remaining, 1024 * 1024))
                if not chunk:
                    raise VerificationError(
                        "GCS media is shorter than the retained archive"
                    )
                sink.write(chunk)
                remaining -= len(chunk)
            if response.read(1):
                raise VerificationError("GCS media exceeds the retained archive size")


def verify(args):
    for identifier in (args.project_number, args.generation):
        if not NUMBER.fullmatch(identifier):
            raise VerificationError("expected positive decimal GCS identities")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*[a-z0-9]", args.bucket):
        raise VerificationError("invalid GCS bucket name")
    if not KMS_KEY.fullmatch(args.kms_key):
        raise VerificationError("expected a Cloud KMS key or key version resource name")
    managed = args.checks is not None
    digests = [args.archive_sha256]
    if not managed:
        digests.append(args.document_sha256)
    for digest in digests:
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise VerificationError("expected lowercase SHA-256 digests")
    if args.archive_size <= 0 or args.timeout_seconds <= 0:
        raise VerificationError("archive size and timeout must be positive")

    archive_keyring, destination_keyring, observed = recovery_keyrings(
        args.archive_keyring, args.directory_keyring if managed else args.file_keyring
    )
    if managed:
        config, checks_sha256 = load_managed_recovery_checks(
            args.checks.absolute(), observed
        )

    token = gcs_access_token()
    meta = gcs_client(token)
    bucket_path = "/storage/v1/b/" + quote(args.bucket, safe="")
    bucket_fields = {"fields": "name,projectNumber,timeCreated,metageneration"}
    bucket = meta(bucket_path, bucket_fields)
    if (
        bucket["name"] != args.bucket
        or bucket["projectNumber"] != args.project_number
        or not isinstance(bucket["timeCreated"], str)
        or not bucket["timeCreated"].strip()
        or not NUMBER.fullmatch(bucket["metageneration"])
    ):
        raise VerificationError(
            "GCS bucket identity differs from the retained inventory"
        )
    path = bucket_path + "/o/" + quote(args.object, safe="")
    selector = {"generation": args.generation, "ifGenerationMatch": args.generation}
    metadata_query = {
        **selector,
        "fields": "bucket,name,generation,metageneration,size,kmsKeyName,timeDeleted,softDeleteTime",
    }
    obj = meta(path, metadata_query)
    key = obj.get("kmsKeyName")
    if (
        obj["bucket"] != args.bucket
        or obj["name"] != args.object
        or obj.get("softDeleteTime")
        or obj["generation"] != args.generation
        or obj["size"] != str(args.archive_size)
        or not NUMBER.fullmatch(obj["metageneration"])
        or not isinstance(key, str)
        or not KMS_KEY.fullmatch(key)
        or args.kms_key not in (key, key.split("/cryptoKeyVersions/", 1)[0])
    ):
        raise VerificationError(
            "GCS object identity, size or KMS key differs from inventory"
        )

    def check_provider():
        if (
            meta(path, metadata_query) != obj
            or meta(bucket_path, bucket_fields) != bucket
        ):
            raise VerificationError(
                "GCS bucket or object metadata changed during recovery"
            )

    with tempfile.TemporaryDirectory(
        prefix="antfly-gcs-restore-", dir=args.scratch_dir.resolve(strict=True)
    ) as directory:
        work = Path(directory)
        archive = work / "retained.afe"
        download(
            token,
            path,
            {
                **selector,
                "ifMetagenerationMatch": obj["metageneration"],
                "alt": "media",
            },
            archive,
            args.archive_size,
            args.timeout_seconds,
        )
        check_provider()
        observed.append(recovery_generation(archive))
        if managed:
            evidence = restore_managed_archive(
                args,
                work,
                archive,
                archive_keyring,
                destination_keyring,
                config,
                checks_sha256,
                observed,
            )
        else:
            antfly = recovery_cli(args, work)
            protection = verify_recovery_archive(
                antfly, archive, archive_keyring, args.archive_size, args.archive_sha256
            )
            archive_report = lite_archive_evidence(protection)
            destination = work / "recovered.aflite"
            restore_lite_document(
                antfly,
                archive,
                archive_keyring,
                destination,
                destination_keyring,
                args.document_key,
                args.document_sha256,
            )
            observed.append(recovery_generation(destination))
            file_protection = inspect_destination(
                antfly, destination, destination_keyring
            )
            evidence = {
                "archive": archive_report,
                "lite_restore": {
                    "file_key_required": True,
                    "file_protection": file_protection,
                    "document_sha256": args.document_sha256,
                },
            }
        # A long local restore can outlive the generation's retention
        # window. Confirm provider state again before issuing evidence.
        check_provider()
        if not current_generations(observed):
            raise VerificationError(
                "recovery inputs or destination changed during verification"
            )
    return {
        "project_number": args.project_number,
        "bucket": args.bucket,
        "bucket_created_at": bucket["timeCreated"],
        "bucket_metageneration": bucket["metageneration"],
        "object": args.object,
        "generation": args.generation,
        "metageneration": obj["metageneration"],
        "kms_key_name": key,
        "credential_source": "google_application_default",
        **evidence,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for field in (
        "project-number",
        "bucket",
        "object",
        "generation",
        "kms-key",
        "archive-sha256",
    ):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--document-key")
    parser.add_argument("--document-sha256")
    parser.add_argument("--file-keyring", type=Path)
    parser.add_argument("--directory-owner")
    for field in (
        "directory-keyring",
        "checks",
        "managed-options",
        "managed-operator-secret",
    ):
        parser.add_argument("--" + field, type=Path)
    for field in ("archive-keyring", "scratch-dir", "antfly"):
        parser.add_argument("--" + field, type=Path, required=True)
    parser.add_argument("--archive-size", type=int, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=300)
    args = parser.parse_args(argv)
    lite = (args.file_keyring, args.document_key, args.document_sha256)
    managed = (
        args.directory_keyring,
        args.directory_owner,
        args.checks,
        args.managed_options,
        args.managed_operator_secret,
    )
    required, forbidden = (
        (managed, lite) if args.checks is not None else (lite, managed)
    )
    if not all(required) or any(value is not None for value in forbidden):
        parser.error(
            "supply exactly one complete Lite or managed recovery configuration"
        )
    report = {"audit": "gcs-restore", "started_at": audit_timestamp()}
    try:
        report.update(verify(args), status="verified")
    except VerificationError as error:
        report.update(status="unverified", reason=str(error))
    except subprocess.TimeoutExpired:
        # TimeoutExpired includes the command line with the document key,
        # local keyring paths and potentially other private arguments.
        report.update(status="unverified", reason="recovery command timed out")
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        http.client.HTTPException,
    ):
        report.update(
            status="unverified", reason="recovery evidence unavailable or invalid"
        )
    report["completed_at"] = audit_timestamp()
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "verified" else 2


if __name__ == "__main__":
    raise SystemExit(main())
