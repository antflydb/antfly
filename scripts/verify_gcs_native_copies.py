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

"""Compare one pinned Colony backup with its native GCS objects and download ZIP."""

import argparse
import hashlib
import http.client
import json
import re
import subprocess
import uuid
import zipfile
from pathlib import Path
from urllib.parse import quote

from recovery.spool import BLOCK, encrypted_spool
from verify_gcs_retirement import (
    KMS_KEY,
    NUMBER,
    gcs_access_token,
    gcs_client,
    gcs_response,
    pages,
)
from recovery.generations import current_generations, recovery_generation
from recovery.evidence import audit_timestamp, unique_fields

OBJECT_FIELDS = (
    "bucket,name,generation,metageneration,size,kmsKeyName,customerEncryption"
)
PIN_FIELDS = {"generation", "metageneration", "size_bytes", "sha256", "kms_key_name"}


def require(ok):
    if not ok:
        raise ValueError("managed backup differs from pinned inventory")


def validate_pin(pin):
    require(isinstance(pin, dict) and pin.keys() == PIN_FIELDS)
    require(
        NUMBER.fullmatch(pin["generation"]) and NUMBER.fullmatch(pin["metageneration"])
    )
    require(type(pin["size_bytes"]) is int and pin["size_bytes"] >= 0)
    require(re.fullmatch("[0-9a-f]{64}", pin["sha256"]))
    require(pin["kms_key_name"] is None or KMS_KEY.fullmatch(pin["kms_key_name"]))


def layout(plan):
    require(
        isinstance(plan, dict)
        and plan.keys()
        == {
            "version",
            "bucket",
            "project_number",
            "organization_id",
            "instance_id",
            "record_id",
            "backup_id",
            "objects",
            "zip",
        }
    )
    require(type(plan["version"]) is int and plan["version"] == 1)
    for key in ("organization_id", "instance_id", "record_id"):
        value = plan[key]
        require(
            isinstance(value, str)
            and str(uuid.UUID(value)) == value
            and uuid.UUID(value).int
        )
    require(NUMBER.fullmatch(plan["project_number"]))
    require(re.fullmatch("[a-z0-9][a-z0-9._-]*[a-z0-9]", plan["bucket"]))
    require(
        isinstance(plan["backup_id"], str)
        and plan["backup_id"].strip()
        and "\n" not in plan["backup_id"]
    )
    base = f"orgs/{plan['organization_id']}/instances/{plan['instance_id']}/"
    prefix = f"{base}backups/{plan['record_id']}/"
    bundle = f"{base}downloads/{plan['record_id']}.zip"
    require(isinstance(plan["objects"], dict) and plan["objects"])
    for name, pin in plan["objects"].items():
        require(
            "\\" not in name
            and "\0" not in name
            and all(part not in ("", ".", "..") for part in name.split("/"))
        )
        validate_pin(pin)
    validate_pin(plan["zip"])
    require(
        plan["zip"]["size_bytes"] > 0
        and any(pin["size_bytes"] for pin in plan["objects"].values())
    )
    return prefix, bundle


def verify_metadata(row, bucket, name, pin):
    require(
        row["bucket"] == bucket
        and row["name"] == name
        and "customerEncryption" not in row
    )
    require(
        row["generation"] == pin["generation"]
        and row["metageneration"] == pin["metageneration"]
    )
    require(
        row["size"] == str(pin["size_bytes"])
        and row.get("kmsKeyName") == pin["kms_key_name"]
    )


def checked_chunks(reader, pin):
    digest = hashlib.sha256()
    remaining = pin["size_bytes"]
    while remaining:
        chunk = reader.read(min(remaining, BLOCK))
        require(chunk and len(chunk) <= remaining)
        digest.update(chunk)
        yield chunk
        remaining -= len(chunk)
    require(not reader.read(1) and digest.hexdigest() == pin["sha256"])


def check_bytes(reader, pin):
    for _ in checked_chunks(reader, pin):
        pass


class _PinnedZipReader:
    """Bound the ZIP parser's directory allocation before it reads any members."""

    def __init__(self, file, objects):
        self.seek = file.seek
        self.tell = file.tell
        self.seekable = file.seekable
        self._file = file
        self._size = file.seek(0, 2)
        # JobsAF stores each pinned payload verbatim exactly once. Only
        # the remaining bytes can belong to headers and the directory.
        overhead = self._size - sum(obj["size_bytes"] for obj in objects.values())
        require(overhead > 0)
        self._limit = max(BLOCK, overhead)
        file.seek(0)

    def read(self, size=-1):
        # zipfile also reads the tail using a negative size for the EOCD.
        count = self._size - self.tell() if size < 0 else size
        require(0 <= count <= self._limit)
        return self._file.read(count)


def check_zip(file, objects):
    # Never extract provider-controlled paths. The parser reads the entire
    # central directory before returning any entry for validation.
    with zipfile.ZipFile(_PinnedZipReader(file, objects)) as archive:
        pending = dict(objects)
        for entry in archive.infolist():
            require(entry.orig_filename == entry.filename and entry.filename in pending)
            pin = pending.pop(entry.filename)
            require(
                entry.compress_type == zipfile.ZIP_STORED and not entry.flag_bits & 1
            )
            require(entry.file_size == entry.compress_size == pin["size_bytes"])
            with archive.open(entry) as reader:
                check_bytes(reader, pin)
        require(not pending)


def verify(plan, get, media, scratch):
    prefix, bundle = layout(plan)
    bucket = plan["bucket"]
    path = "/storage/v1/b/" + quote(bucket, safe="")
    source = f"gs://{bucket}/{prefix}\n{plan['backup_id']}"
    fingerprint = hashlib.sha256(source.encode()).hexdigest()

    def object_path(name):
        return path + "/o/" + quote(name, safe="")

    def inventory():
        settings = get(
            path,
            {
                "fields": "name,projectNumber,metageneration,timeCreated,iamConfiguration,softDeletePolicy,encryption"
            },
        )
        require(
            settings["name"] == bucket
            and settings["projectNumber"] == plan["project_number"]
        )
        require(
            NUMBER.fullmatch(settings["metageneration"]) and settings["timeCreated"]
        )
        iam = settings["iamConfiguration"]
        require(
            iam["uniformBucketLevelAccess"]["enabled"] is True
            and iam["publicAccessPrevention"] == "enforced"
        )
        retention = settings["softDeletePolicy"]["retentionDurationSeconds"]
        require(NUMBER.fullmatch(retention) and int(retention) >= 604800)
        pending = dict(plan["objects"])
        for item in pages(
            get,
            path + "/o",
            prefix=prefix,
            fields=f"items({OBJECT_FIELDS}),nextPageToken",
        ):
            name = item["name"]
            require(
                isinstance(name, str)
                and name.startswith(prefix)
                and name[len(prefix) :] in pending
            )
            verify_metadata(item, bucket, name, pending.pop(name[len(prefix) :]))
        require(not pending)
        download = get(
            object_path(bundle), {"fields": OBJECT_FIELDS + ",metadata,contentType"}
        )
        verify_metadata(download, bucket, bundle, plan["zip"])
        require(download["contentType"] == "application/zip")
        require(download["metadata"]["backup_record_id"] == plan["record_id"])
        require(download["metadata"]["backup_source_sha256"] == fingerprint)
        return settings

    def download(name, pin):
        selector = {
            "alt": "media",
            "generation": pin["generation"],
            "ifGenerationMatch": pin["generation"],
            "ifMetagenerationMatch": pin["metageneration"],
        }
        return media(object_path(name), selector)

    before = inventory()
    for name, pin in plan["objects"].items():
        with download(prefix + name, pin) as reader:
            check_bytes(reader, pin)
    pin = plan["zip"]
    with download(bundle, pin) as reader:
        with encrypted_spool(
            scratch, pin["size_bytes"], checked_chunks(reader, pin)
        ) as file:
            check_zip(file, plan["objects"])
    require(inventory() == before)
    return copy_summary(plan, before["timeCreated"], before["metageneration"])


def copy_summary(plan, created, metageneration):
    """Receipt fields independently reproducible from the inventory and bucket audit."""
    pins = [*plan["objects"].values(), plan["zip"]]
    return {
        "native_objects": len(plan["objects"]),
        "native_bytes": sum(pin["size_bytes"] for pin in plan["objects"].values()),
        "zip_bytes": plan["zip"]["size_bytes"],
        "scratch_cipher": "AES-256-GCM",
        "zip_generation": plan["zip"]["generation"],
        "bucket_created_at": created,
        "bucket_metageneration": metageneration,
        "credential_source": "google_application_default",
        "objects_with_kms_key": sum(pin["kms_key_name"] is not None for pin in pins),
        "objects_without_kms_key": sum(pin["kms_key_name"] is None for pin in pins),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--scratch-dir", type=Path, required=True)
    parser.add_argument("--timeout-seconds", type=int, default=300)
    args = parser.parse_args(argv)
    report = {
        "audit": "gcs-native-copies",
        "started_at": audit_timestamp(),
        "status": "unverified",
    }
    try:
        source = recovery_generation(args.inventory.absolute())
        raw = source[0].read_bytes()
        plan = json.loads(raw, object_pairs_hook=unique_fields)
        layout(plan)
        require(args.timeout_seconds > 0)
        token = gcs_access_token()

        def media(path, params):
            return gcs_response(
                token, path, params, media=True, timeout=args.timeout_seconds
            )

        result = verify(plan, gcs_client(token), media, args.scratch_dir)
        require(current_generations([source]))
        report.update(
            result, inventory_sha256=hashlib.sha256(raw).hexdigest(), status="verified"
        )
    except (
        ImportError,
        ValueError,
        TypeError,
        KeyError,
        OSError,
        http.client.HTTPException,
        subprocess.TimeoutExpired,
        zipfile.BadZipFile,
        EOFError,
        RuntimeError,
    ):
        # Never print provider URLs, object names, archive contents or local paths.
        report["reason"] = "native backup or ZIP evidence unavailable or inconsistent"
    report["completed_at"] = audit_timestamp()
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "verified" else 2


if __name__ == "__main__":
    raise SystemExit(main())
