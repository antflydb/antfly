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
import hashlib
import http.client
import json
import re
import subprocess
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote, urlencode

from verify_retained_backup_keys import (
    KeyDependency,
    audit_timestamp,
    current_generations,
    recovery_generation,
    unique_fields,
)

AUDIT = "gcs-retirement"
SCOPE = ("project_number", "bucket", "prefix")
KMS_KEY = re.compile(
    r"projects/[^/\s]+/locations/[^/\s]+/keyRings/[^/\s]+/cryptoKeys/[^/\s]+"
    r"(?:/cryptoKeyVersions/[1-9][0-9]*)?"
)
NUMBER = re.compile(r"[1-9][0-9]*")
COPY_FIELDS = "items(bucket,name,generation,metageneration,size,timeDeleted,softDeleteTime,restoreToken,kmsKeyName),nextPageToken"


def kms_dependency(key, *, bucket_default=False):
    if not isinstance(key, str) or not KMS_KEY.fullmatch(key):
        raise ValueError("invalid Cloud KMS resource name")
    family, _, version = key.partition("/cryptoKeyVersions/")
    return KeyDependency(
        "gcs",
        "bucket_default" if bucket_default else "object",
        family,
        key_version=version or None,
    )


def key_dependencies(key, retiring, *, bucket_default=False):
    if key is None:
        return [], []
    dependency = kms_dependency(key, bucket_default=bucket_default)
    family, version = dependency.key_reference, dependency.key_version
    _, project, key_path = family.split("/", 2)
    matched = retiring.intersection((key, family))
    unresolved = []
    for target in retiring - matched:
        target_family, _, target_version = target.partition("/cryptoKeyVersions/")
        _, target_project, target_path = target_family.split("/", 2)
        if bucket_default and target_version:
            continue
        if target_family == family and not version:
            unresolved.append(target)
        elif (
            target_path == key_path
            and bool(NUMBER.fullmatch(project))
            != bool(NUMBER.fullmatch(target_project))
            and (not version or not target_version or version == target_version)
        ):
            # Cloud KMS projects can be named by ID or number. With no
            # independently verified alias mapping, keep the possible match.
            unresolved.append(target)
    return sorted(matched), sorted(unresolved)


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
    identities = set()
    for row in inventory["copies"]:
        if not isinstance(row, dict) or set(row) - {
            "state",
            "name",
            "generation",
            "restore_token",
        }:
            raise ValueError("invalid retained GCS generation")
        copy = identity(row)
        if copy in identities or not copy[0].startswith(inventory["prefix"]):
            raise ValueError("duplicate or out-of-scope retained GCS generation")
        identities.add(copy)
    if len({copy[:3] for copy in identities}) != len(identities):
        raise ValueError("conflicting retained GCS generation states")
    return identities


def pages(get, path, **params):
    tokens = set()
    while True:
        page = get(path, params)
        items = page.get("items", [])
        if not isinstance(items, list) or any(
            not isinstance(row, dict) for row in items
        ):
            raise ValueError("invalid GCS inventory page")
        yield from items
        if "nextPageToken" not in page:
            return
        token = page["nextPageToken"]
        if not isinstance(token, str) or not token or token in tokens:
            raise ValueError("invalid GCS continuation token")
        tokens.add(token)
        params["pageToken"] = token


def scan_objects(get, path, inventory, retiring, copies, soft_deleted):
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
        matched, unresolved = key_dependencies(row["kms_key_name"], retiring)
        row.update(required_retiring_keys=matched, unresolved_retiring_keys=unresolved)
        copies[copy] = row


def audit(get, inventory, retiring, report):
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
    matched, unresolved_default = key_dependencies(
        default_key, retiring, bucket_default=True
    )
    report["bucket_default_kms_key_name"] = default_key
    report["bucket_default_required_retiring_keys"] = matched
    report["bucket_default_unresolved_retiring_keys"] = unresolved_default
    for soft_deleted in (False, True):
        try:
            scan_objects(get, path + "/o", inventory, retiring, copies, soft_deleted)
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


def gcs_access_token():
    result = subprocess.run(
        ["gcloud", "auth", "application-default", "print-access-token"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=60,
        check=False,
        text=True,
    )
    token = result.stdout.strip()
    if result.returncode or not token or any(c.isspace() for c in token):
        raise ValueError("could not acquire a Google application-default access token")

    return token


@contextmanager
def gcs_response(token, path, params, *, media=False, timeout=30):
    connection = http.client.HTTPSConnection("storage.googleapis.com", timeout=timeout)
    headers = {"Authorization": f"Bearer {token}"}
    if media:
        headers["Accept-Encoding"] = "gzip"
    try:
        connection.request("GET", f"{path}?{urlencode(params)}", headers=headers)
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError(
                f"GCS {'media' if media else 'metadata'} request failed with HTTP {response.status}"
            )
        yield response
    finally:
        connection.close()


def gcs_client(token=None):
    token = gcs_access_token() if token is None else token

    def get(path, params):
        with gcs_response(token, path, params) as response:
            limit = 16 * 1024 * 1024
            body = response.read(limit + 1)
        if len(body) > limit:
            raise ValueError("GCS inventory page exceeds limit")
        payload = json.loads(body, object_pairs_hook=unique_fields)
        if not isinstance(payload, dict):
            raise ValueError("invalid GCS metadata response")
        return payload

    return get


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
    args = parser.parse_args(argv)
    report = {"audit": AUDIT, "started_at": audit_timestamp(), "incomplete_reasons": []}
    try:
        source = recovery_generation(args.inventory.absolute())
        raw = source[0].read_bytes()
        inventory = json.loads(raw, object_pairs_hook=unique_fields)
        inventory_copies(inventory)
        retiring = set(args.retiring_key)
        if len(retiring) != len(args.retiring_key) or any(
            not KMS_KEY.fullmatch(key) for key in retiring
        ):
            raise ValueError("invalid or duplicate retiring Cloud KMS resource name")
        report.update(
            {field: inventory[field] for field in SCOPE},
            inventory_sha256=hashlib.sha256(raw).hexdigest(),
            retiring_keys=sorted(retiring),
        )
        report["status"] = audit(gcs_client(), inventory, retiring, report)
        if args.inventory_only and report["status"] == "verified_clear":
            report["status"] = "inventory_verified"
        if not current_generations([source]):
            raise ValueError("GCS retirement inventory changed during audit")
    except (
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
