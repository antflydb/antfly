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
from pathlib import Path
from urllib.parse import quote

from recovery import gcs_transport
from recovery.drills import (
    ArchiveRecovery,
    VerificationError,
)
from recovery.gcp import GoogleReader
from recovery.gcs_inventory import (
    OBJECT_ENCRYPTION_FIELDS,
    OBJECT_LIFECYCLE_FIELDS,
    encryption_key,
    generation_state,
    valid_bucket_identity,
)
from recovery.object_inventory import valid_object_text
from recovery.retirement_targets import KMS_KEY, NUMBER
from recovery.evidence import audit_timestamp, bounded_recovery_chunks


def download(
    reader, path, selector, archive, size, deadline, check_inputs, *, scope=None
):
    if scope is not None:
        start = audit_timestamp()
    with reader.media(path, selector) as response:
        # The private scratch directory is created after the reader acquired
        # its inventory pins. Recheck it after waiting for the media headers.
        check_inputs()
        if scope is not None:
            request = gcs_transport.request_digest(
                response.getheader("X-GUploader-UploadID")
            )
        with archive.open("xb") as sink:
            for chunk in bounded_recovery_chunks(response, size, deadline):
                sink.write(chunk)
    if scope is None:
        return {}
    end = audit_timestamp()
    if end < start:
        raise VerificationError("clock moved backwards during GCS media request")
    return {
        "environment": "gcs",
        "media_request": dict(
            scope, request_id_sha256=request, started_at=start, completed_at=end
        ),
    }


def verify(args):
    scope = None
    deployment = getattr(args, "deployment", None)
    run_id = getattr(args, "run_id", None)
    if deployment is not None or run_id is not None:
        gcs_transport.require_scope(deployment, run_id)
        scope = dict(deployment=deployment, run_id=run_id)
    for identifier in (args.project_number, args.generation):
        if not NUMBER.fullmatch(identifier):
            raise VerificationError("expected positive decimal GCS identities")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*[a-z0-9]", args.bucket):
        raise VerificationError("invalid GCS bucket name")
    if not valid_object_text(args.object):
        raise VerificationError("invalid GCS object name")
    if not KMS_KEY.fullmatch(args.kms_key):
        raise VerificationError("expected a Cloud KMS key or key version resource name")
    recovery = ArchiveRecovery(args, managed=args.checks is not None)

    args = recovery.args
    reader = GoogleReader(args.deadline, sources=recovery.observed)
    meta = recovery.provider_request(reader.get)

    bucket_path = "/storage/v1/b/" + quote(args.bucket, safe="")
    bucket_fields = {"fields": "name,projectNumber,timeCreated,metageneration"}
    bucket = meta(bucket_path, bucket_fields)
    if not valid_bucket_identity(bucket, args.bucket, args.project_number):
        raise VerificationError(
            "GCS bucket identity differs from the retained inventory"
        )
    path = bucket_path + "/o/" + quote(args.object, safe="")
    selector = {"generation": args.generation, "ifGenerationMatch": args.generation}
    metadata_query = {
        **selector,
        "fields": (
            f"bucket,name,generation,metageneration,size,{OBJECT_ENCRYPTION_FIELDS},"
            f"{OBJECT_LIFECYCLE_FIELDS}"
        ),
    }
    obj = meta(path, metadata_query)
    key = encryption_key(obj)
    if (
        obj["bucket"] != args.bucket
        or obj["name"] != args.object
        or obj.get("softDeleteTime") is not None
        or obj.get("restoreToken") is not None
        or obj["generation"] != args.generation
        or obj["size"] != str(args.archive_size)
        or not NUMBER.fullmatch(obj["metageneration"])
        or key is None
        or args.kms_key not in (key, key.split("/cryptoKeyVersions/", 1)[0])
    ):
        raise VerificationError(
            "GCS object identity, size or KMS key differs from inventory"
        )

    lifecycle = generation_state(obj, created=bucket["timeCreated"])

    def check_provider(_report):
        if (
            meta(path, metadata_query) != obj
            or meta(bucket_path, bucket_fields) != bucket
        ):
            raise VerificationError(
                "GCS bucket or object metadata changed during recovery"
            )

    def fetch(archive):
        observed = download(
            reader,
            path,
            {
                **selector,
                "ifMetagenerationMatch": obj["metageneration"],
                "alt": "media",
            },
            archive,
            args.archive_size,
            args.deadline,
            recovery.check_inputs,
            scope=scope,
        )
        return {
            **observed,
            "project_number": args.project_number,
            "bucket": args.bucket,
            "bucket_created_at": bucket["timeCreated"],
            "bucket_metageneration": bucket["metageneration"],
            "object": args.object,
            "generation": args.generation,
            **lifecycle,
            "metageneration": obj["metageneration"],
            "kms_key_name": key,
            "credential_source": "google_application_default",
        }

    return recovery.restore_download("antfly-gcs-restore-", fetch, check_provider)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--deployment", help="deployment in the independent transport plan"
    )
    parser.add_argument("--run-id", help="transport run ID, required with --deployment")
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
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=300,
        help="Total time budget for provider checks, download and local recovery",
    )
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
