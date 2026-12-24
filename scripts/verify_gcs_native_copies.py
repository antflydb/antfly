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
import subprocess
import time
import zipfile
from pathlib import Path
from urllib.parse import quote

from recovery.spool import BLOCK, encrypted_spool
from recovery.gcp import GoogleReader, pages
from recovery.generations import scratch_identity
from recovery.retirement_targets import NUMBER
from recovery.gcs_native import copy_summary, layout, require
from recovery.authority import PinnedInventory
from recovery.evidence import VerificationError, remaining_seconds
from recovery.evidence import audit_timestamp

OBJECT_FIELDS = (
    "bucket,name,generation,metageneration,size,kmsKeyName,customerEncryption"
)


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


def checked_chunks(reader, pin, deadline):
    digest = hashlib.sha256()
    remaining = pin["size_bytes"]
    # read1 returns after one buffered network read, so a slow object
    # cannot keep extending the audit merely by delivering smaller chunks.
    while remaining:
        remaining_seconds(deadline)
        chunk = reader.read1(min(remaining, BLOCK))
        remaining_seconds(deadline)
        require(chunk and len(chunk) <= remaining)
        digest.update(chunk)
        yield chunk
        remaining -= len(chunk)
    remaining_seconds(deadline)
    require(not reader.read(1) and digest.hexdigest() == pin["sha256"])
    remaining_seconds(deadline)


def check_bytes(reader, pin, deadline):
    for _ in checked_chunks(reader, pin, deadline):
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


def check_zip(file, objects, *, deadline=float("inf")):
    # Never extract provider-controlled paths. The parser reads the entire
    # central directory before returning any entry for validation.
    remaining_seconds(deadline)
    with zipfile.ZipFile(_PinnedZipReader(file, objects)) as archive:
        pending = dict(objects)
        for entry in archive.infolist():
            remaining_seconds(deadline)
            require(entry.orig_filename == entry.filename and entry.filename in pending)
            pin = pending.pop(entry.filename)
            require(
                entry.compress_type == zipfile.ZIP_STORED and not entry.flag_bits & 1
            )
            require(entry.file_size == entry.compress_size == pin["size_bytes"])
            with archive.open(entry) as reader:
                check_bytes(reader, pin, deadline)
        require(not pending)


def verify(plan, get, media, scratch, *, deadline):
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
            check_bytes(reader, pin, deadline)
    pin = plan["zip"]
    with download(bundle, pin) as reader:
        with encrypted_spool(
            scratch, pin["size_bytes"], checked_chunks(reader, pin, deadline)
        ) as file:
            check_zip(file, plan["objects"], deadline=deadline)
    require(inventory() == before)
    return copy_summary(plan, before["timeCreated"], before["metageneration"])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", type=Path, required=True)
    parser.add_argument("--scratch-dir", type=Path, required=True)
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=300,
        help="Total verification deadline including credentials, listings, downloads and ZIP checks",
    )
    args = parser.parse_args(argv)
    report = {
        "audit": "gcs-native-copies",
        "started_at": audit_timestamp(),
        "status": "unverified",
    }
    try:
        require(args.timeout_seconds > 0)
        deadline = time.monotonic() + args.timeout_seconds
        source = PinnedInventory.load(args.inventory)
        plan = source.document
        layout(plan)
        digest = source.sha256

        reader = GoogleReader(
            deadline, sources=(*source.pins, scratch_identity(args.scratch_dir))
        )
        result = verify(
            plan, reader.get, reader.media, args.scratch_dir, deadline=deadline
        )
        reader.remaining()
        report.update(result, inventory_sha256=digest, status="verified")
    except (
        ImportError,
        VerificationError,
        OverflowError,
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
