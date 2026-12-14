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

"""Verify a generation-pinned GCS archive by recovering it to encrypted Lite."""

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
    ARCHIVE_CIPHERS,
    PLAIN_AFE_PAYLOADS,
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
    for digest in (args.archive_sha256, args.document_sha256):
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise VerificationError("expected lowercase SHA-256 digests")
    if args.archive_size <= 0 or args.timeout_seconds <= 0:
        raise VerificationError("archive size and timeout must be positive")

    archive_keyring = args.archive_keyring.resolve(strict=True)
    file_keyring = args.file_keyring.resolve(strict=True)
    if archive_keyring.samefile(file_keyring):
        raise VerificationError(
            "archive and Lite recovery require separate keyring files"
        )
    observed = [recovery_generation(archive_keyring), recovery_generation(file_keyring)]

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
        "fields": "bucket,name,generation,metageneration,size,kmsKeyName",
    }
    obj = meta(path, metadata_query)
    key = obj.get("kmsKeyName")
    if (
        obj["bucket"] != args.bucket
        or obj["name"] != args.object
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
        if (
            meta(path, metadata_query) != obj
            or meta(bucket_path, bucket_fields) != bucket
        ):
            raise VerificationError(
                "GCS bucket or object metadata changed during recovery read"
            )
        observed.append(recovery_generation(archive))
        antfly = recovery_cli(args, work)
        protection = verify_recovery_archive(
            antfly, archive, archive_keyring, args.archive_size, args.archive_sha256
        )
        # Lite backups can be classified as "other" by the archive reader.
        # Require the actual encrypted Lite restore and known document read
        # below before attesting any such payload.
        if (
            protection.get("payload_format") not in PLAIN_AFE_PAYLOADS
            or protection.get("cipher") not in ARCHIVE_CIPHERS
            or not isinstance(protection.get("wrapping_key_id"), str)
            or not protection["wrapping_key_id"].strip()
            or not isinstance(protection.get("stream_id"), str)
            or not re.fullmatch("[0-9a-f]{32}", protection["stream_id"])
            or type(protection["size_bytes"]) is not int
        ):
            raise VerificationError("expected an authenticated plain AFE archive")
        restore_lite_document(
            antfly,
            archive,
            archive_keyring,
            work / "recovered.aflite",
            file_keyring,
            args.document_key,
            args.document_sha256,
        )
        if not current_generations(observed):
            raise VerificationError("archive or keyrings changed during verification")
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
        "archive": {
            "sha256": protection["sha256"],
            "size_bytes": protection["size_bytes"],
            "cipher": protection["cipher"],
            "stream_id": protection["stream_id"],
            "payload_format": protection["payload_format"],
            "wrapping_key_id": protection["wrapping_key_id"],
        },
        "lite_restore": {
            "file_key_required": True,
            "document_sha256": args.document_sha256,
        },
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
        "document-key",
        "document-sha256",
    ):
        parser.add_argument("--" + field, required=True)
    for field in ("archive-keyring", "file-keyring", "scratch-dir", "antfly"):
        parser.add_argument("--" + field, type=Path, required=True)
    parser.add_argument("--archive-size", type=int, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=300)
    args = parser.parse_args(argv)
    report = {"audit": "gcs-restore", "started_at": audit_timestamp()}
    try:
        report.update(verify(args), status="verified")
    except (
        VerificationError,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        subprocess.TimeoutExpired,
        http.client.HTTPException,
    ) as error:
        report.update(status="unverified", reason=str(error))
    report["completed_at"] = audit_timestamp()
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "verified" else 2


if __name__ == "__main__":
    raise SystemExit(main())
