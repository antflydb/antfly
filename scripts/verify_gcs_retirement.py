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

SCOPE = ("project_number", "bucket", "prefix")
COPY_FIELDS = "items(bucket,name,generation,metageneration,size,timeDeleted,softDeleteTime,restoreToken,kmsKeyName),nextPageToken"


def key_dependencies(key, retiring, *, bucket_default=False):
    return RetirementTargets(retiring).cloud(key, bucket_default=bucket_default)


def identity(row):
    state, name, generation, token = (
        row.get(field) for field in ("state", "name", "generation", "restore_token")
    )
    if (
        state not in ("live", "noncurrent", "soft_deleted")
        or not isinstance(name, str)
        or not name
        or not isinstance(generation, str)
        or not NUMBER.fullmatch(generation)
        or (
            token is not None
            and (state != "soft_deleted" or not isinstance(token, str) or not token)
        )
    ):
        raise ValueError("invalid GCS generation identity")
    return name, generation, token or "", state


def generation_identities(rows, prefix):
    identities = set()
    live = set()
    for row in rows:
        copy = identity(row)
        name, _, _, state = copy
        if copy in identities or not name.startswith(prefix):
            raise ValueError("duplicate or out-of-scope retained GCS generation")
        if state == "live":
            if name in live:
                raise ValueError("multiple live GCS generations for one object")
            live.add(name)
        identities.add(copy)
    if len({copy[:3] for copy in identities}) != len(identities):
        raise ValueError("conflicting retained GCS generation states")
    return identities


def inventory_copies(inventory):
    if (
        not isinstance(inventory, dict)
        or set(inventory) != {"version", *SCOPE, "copies"}
        or type(inventory["version"]) is not int
        or inventory["version"] != 1
        or not isinstance(inventory["project_number"], str)
        or not NUMBER.fullmatch(inventory["project_number"])
        or not isinstance(inventory["bucket"], str)
        or not re.fullmatch(r"[a-z0-9][a-z0-9._-]*[a-z0-9]", inventory["bucket"])
        or not isinstance(inventory["prefix"], str)
        or not isinstance(inventory["copies"], list)
    ):
        raise ValueError("invalid GCS retirement inventory")
    for row in inventory["copies"]:
        if not isinstance(row, dict) or set(row) - {
            "state",
            "name",
            "generation",
            "restore_token",
        }:
            raise ValueError("invalid retained GCS generation")
    return generation_identities(inventory["copies"], inventory["prefix"])


def scan_objects(get, path, inventory, targets, copies, soft_deleted):
    mode = {"softDeleted": "true"} if soft_deleted else {"versions": "true"}
    for item in pages(
        get, path, prefix=inventory["prefix"], fields=COPY_FIELDS, **mode
    ):
        if (
            item["bucket"] != inventory["bucket"]
            or bool(item.get("softDeleteTime")) != soft_deleted
        ):
            raise ValueError("GCS returned a generation outside the requested listing")
        state = (
            "soft_deleted"
            if soft_deleted
            else "noncurrent"
            if item.get("timeDeleted")
            else "live"
        )
        row = {
            "name": item["name"],
            "generation": item["generation"],
            "state": state,
            "restore_token": item.get("restoreToken"),
            "kms_key_name": item.get("kmsKeyName"),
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
        if copy in copies or not copy[0].startswith(inventory["prefix"]):
            raise ValueError("duplicate or out-of-scope GCS generation")
        matched, unresolved = targets.cloud(row["kms_key_name"])
        row.update(required_retiring_keys=matched, unresolved_retiring_keys=unresolved)
        copies[copy] = row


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
        if (
            bucket["name"] != inventory["bucket"]
            or bucket["projectNumber"] != inventory["project_number"]
            or not NUMBER.fullmatch(bucket["metageneration"])
            or not bucket["timeCreated"]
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
    default_key = before.get("encryption", {}).get("defaultKmsKeyName")
    # The current default names a key resource for future writes. Exact
    # historical object versions have to come from the objects themselves.
    matched, unresolved_default = targets.cloud(default_key, bucket_default=True)
    report["bucket_default_kms_key_name"] = default_key
    report["bucket_default_required_retiring_keys"] = matched
    report["bucket_default_unresolved_retiring_keys"] = unresolved_default
    for soft_deleted in (False, True):
        try:
            scan_objects(get, path + "/o", inventory, targets, copies, soft_deleted)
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
    if read_bucket() != before:
        problems.append("bucket_changed_during_audit")
    if copies.keys() != expected:
        problems.append("generations_differ_from_inventory")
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
