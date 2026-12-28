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

"""Check Cloud Storage generations for dependencies on retiring Cloud KMS keys."""

import argparse
import http.client
import json
import re
import subprocess
import time
from pathlib import Path
from urllib.parse import quote

from recovery.gcs_inventory import (
    OBJECT_ENCRYPTION_FIELDS,
    OBJECT_LIFECYCLE_FIELDS,
    SCOPE,
    encryption_key,
    generation_state,
    identity,
    inventory_copies,
    valid_bucket_identity,
)
from recovery.retirement_targets import (
    GCS as AUDIT,
    KMS_KEY,
    NUMBER,
    RetirementTargets,
    kms_dependency as kms_dependency,
)
from recovery.authority import PinnedInventory
from recovery.gcp import GoogleReader, pages
from recovery.evidence import VerificationError, audit_timestamp

COPY_FIELDS = (
    "items(bucket,name,generation,metageneration,size,"
    f"{OBJECT_LIFECYCLE_FIELDS},{OBJECT_ENCRYPTION_FIELDS}),nextPageToken"
)


def key_dependencies(key, retiring, *, bucket_default=False):
    return RetirementTargets(retiring).cloud(key, bucket_default=bucket_default)


def scan_objects(get, path, inventory, targets, soft_deleted, *, created):
    mode = {"softDeleted": "true"} if soft_deleted else {"versions": "true"}
    for item in pages(
        get, path, prefix=inventory["prefix"], fields=COPY_FIELDS, **mode
    ):
        lifecycle = generation_state(item, created=created)
        if (
            item["bucket"] != inventory["bucket"]
            or (lifecycle["state"] == "soft_deleted") != soft_deleted
        ):
            raise ValueError("GCS returned a generation outside the requested listing")
        row = {
            "name": item["name"],
            "generation": item["generation"],
            **lifecycle,
            "restore_token": item.get("restoreToken"),
            "kms_key_name": encryption_key(item),
        }
        # Retain the metadata revision for independently pinned restore
        # reports. A metadata-only audit can still account for a soft-deleted
        # generation whose bytes are not available for a read-only restore.
        if "metageneration" in item:
            if not NUMBER.fullmatch(item["metageneration"]):
                raise ValueError("invalid GCS object metageneration")
            row["metageneration"] = item["metageneration"]
        if "size" in item:
            if not re.fullmatch("0|[1-9][0-9]*", item["size"]):
                raise ValueError("invalid GCS object size")
            row["size_bytes"] = int(item["size"])
        copy = identity(row)
        if not copy[0].startswith(inventory["prefix"]):
            raise ValueError("out-of-scope GCS generation")
        matched, unresolved = targets.cloud(row["kms_key_name"])
        row.update(required_retiring_keys=matched, unresolved_retiring_keys=unresolved)
        yield copy, row


def audit(get, inventory, retiring, report):
    targets = RetirementTargets(retiring)
    expected = inventory_copies(inventory)
    path = "/storage/v1/b/" + quote(inventory["bucket"], safe="")
    bucket_params = {
        "fields": "name,projectNumber,metageneration,timeCreated,encryption(defaultKmsKeyName)"
    }
    copies = {}
    problems = report["incomplete_reasons"]

    def read_bucket():
        bucket = get(path, bucket_params)
        if not valid_bucket_identity(
            bucket, inventory["bucket"], inventory["project_number"]
        ):
            raise ValueError("GCS bucket identity differs from inventory")
        return bucket

    def check_soft_deleted_buckets():
        for bucket in pages(
            get,
            "/storage/v1/b",
            project=inventory["project_number"],
            softDeleted="true",
            fields="items(name,generation,projectNumber),nextPageToken",
        ):
            if bucket["projectNumber"] != inventory["project_number"]:
                raise ValueError("soft-deleted bucket has unexpected project owner")
            if bucket["name"] == inventory["bucket"]:
                problems.append("soft_deleted_bucket_requires_separate_recovery")
                return

    before = read_bucket()
    report["bucket_created_at"] = before["timeCreated"]
    report["bucket_metageneration"] = before["metageneration"]
    default_key = encryption_key(before.get("encryption", {}), bucket_default=True)
    # The current default names a key resource for future writes. Exact
    # historical object versions have to come from the objects themselves.
    matched, unresolved_default = targets.cloud(default_key, bucket_default=True)
    report["bucket_default_kms_key_name"] = default_key
    report["bucket_default_required_retiring_keys"] = matched
    report["bucket_default_unresolved_retiring_keys"] = unresolved_default

    def listing(soft_deleted):
        return scan_objects(
            get,
            path + "/o",
            inventory,
            targets,
            soft_deleted,
            created=before["timeCreated"],
        )

    for soft_deleted in (False, True):
        try:
            for copy, row in listing(soft_deleted):
                if copy in copies:
                    raise ValueError("duplicate GCS generation")
                copies[copy] = row
        except VerificationError:
            # Retain known dependencies when the audit budget or mount
            # expires. Partial evidence can never authorize retirement.
            report["copies"] = [copies[key] for key in sorted(copies)]
            raise
        except (OSError, ValueError, TypeError, KeyError, http.client.HTTPException):
            problems.append(
                "soft_deleted_listing_failed"
                if soft_deleted
                else "version_listing_failed"
            )
    report["copies"] = [copies[key] for key in sorted(copies)]
    check_soft_deleted_buckets()
    if copies.keys() != expected:
        problems.append("generations_differ_from_inventory")
    if not problems:
        # Object writes and metadata changes need not change the bucket
        # metageneration. Repeat both paginated listings under the original
        # deadline. Consume the approved set to catch duplicates and missing
        # generations without keeping another copy of the metadata.
        for soft_deleted in (False, True):
            for copy, row in listing(soft_deleted):
                if copy not in expected or copies[copy] != row:
                    problems.append("generation_changed_during_audit")
                    break
                expected.remove(copy)
            if problems:
                break
        if expected and not problems:
            problems.append("generation_changed_during_audit")
    if not problems:
        # A retained incarnation of the same bucket has a separate object
        # namespace. Neither live metadata nor object rechecks enumerate it.
        check_soft_deleted_buckets()
    if read_bucket() != before:
        problems.append("bucket_changed_during_audit")
    if unresolved_default or any(
        row["unresolved_retiring_keys"] for row in copies.values()
    ):
        problems.append("kms_key_version_unresolved")
    return (
        "unverified"
        if problems
        else "retirement_dependency"
        if matched or any(row["required_retiring_keys"] for row in copies.values())
        else "verified_clear"
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--retiring-key", action="append", default=[])
    mode.add_argument(
        "--inventory-only",
        action="store_true",
        help="collect provider evidence for archive key reconciliation without selecting a Cloud KMS target",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=300,
        help="Total audit budget including credential acquisition and every listing page",
    )
    args = parser.parse_args(argv)
    report = {"audit": AUDIT, "started_at": audit_timestamp(), "incomplete_reasons": []}
    try:
        if args.timeout_seconds <= 0:
            raise ValueError("expected a positive audit timeout")
        deadline = time.monotonic() + args.timeout_seconds
        source = PinnedInventory.load(args.inventory)
        inventory = source.document
        inventory_copies(inventory)
        retiring = set(args.retiring_key)
        if len(retiring) != len(args.retiring_key) or any(
            not KMS_KEY.fullmatch(key) for key in retiring
        ):
            raise ValueError("invalid or duplicate retiring Cloud KMS resource name")
        report.update(
            {field: inventory[field] for field in SCOPE},
            inventory_sha256=source.sha256,
            retiring_keys=sorted(retiring),
        )
        reader = GoogleReader(deadline, sources=source.pins)
        report["status"] = audit(reader.get, inventory, retiring, report)
        if args.inventory_only and report["status"] == "verified_clear":
            report["status"] = "inventory_verified"
        reader.remaining()
    except (
        VerificationError,
        OverflowError,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        RuntimeError,
        subprocess.TimeoutExpired,
        http.client.HTTPException,
    ) as error:
        report["incomplete_reasons"].append(str(error))
        report["status"] = "unverified"
    report["completed_at"] = audit_timestamp()
    print(json.dumps(report, sort_keys=True))
    return {
        "inventory_verified": 0,
        "verified_clear": 0,
        "retirement_dependency": 1,
        "unverified": 2,
    }[report["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
