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

"""Audit one Compute Engine project's disks and snapshots for retiring Cloud KMS keys."""

import argparse
import hashlib
import http.client
import json
import re
import subprocess
from pathlib import Path
from urllib.parse import urlencode

from recovery.snapshots import GCP_DISK as AUDIT
from recovery.retirement_targets import (
    KMS_KEY,
    NUMBER,
    RetirementTargets,
    provider_dependencies,
)
from verify_gcs_retirement import gcs_access_token
from recovery.generations import current_generations, recovery_generation
from recovery.evidence import audit_timestamp, unique_fields

NAME = r"[a-z](?:[-a-z0-9]{0,61}[a-z0-9])?"
RESOURCE = re.compile(
    rf"(?:(?:zones|regions)/{NAME}/(?:disks|instantSnapshots)|(?:global|regions/{NAME})/snapshots)/{NAME}"
)
ERRORS = (OSError, ValueError, TypeError, KeyError, http.client.HTTPException)
LIST_KINDS = {
    "disks": "compute#diskAggregatedList",
    "instantSnapshots": "compute#instantSnapshotAggregatedList",
    "regions": "compute#regionList",
    "snapshots": "compute#snapshotList",
}
KEY_FIELDS = {"disks": "diskEncryptionKey", "snapshots": "snapshotEncryptionKey"}


def inventory_copies(inventory):
    if (
        not isinstance(inventory, dict)
        or inventory.keys() != {"version", "project", "copies"}
        or type(inventory["version"]) is not int
        or inventory["version"] != 1
        or not re.fullmatch(r"[a-z][-a-z0-9]{4,28}[a-z0-9]", inventory["project"])
        or not isinstance(inventory["copies"], list)
    ):
        raise ValueError("invalid Compute Engine inventory")
    expected = {}
    for row in inventory["copies"]:
        if (
            not isinstance(row, dict)
            or row.keys() != {"resource", "id"}
            or not RESOURCE.fullmatch(row["resource"])
            or not NUMBER.fullmatch(row["id"])
            or row["resource"] in expected
        ):
            raise ValueError("invalid or duplicate Compute Engine resource")
        expected[row["resource"]] = row["id"]
    return expected


def check_listing(payload):
    if (
        not isinstance(payload, dict)
        or "error" in payload
        or payload.get("unreachables", []) != []
        or (
            "warning" in payload
            and (
                not isinstance(payload["warning"], dict)
                or payload["warning"].get("code") != "NO_RESULTS_ON_PAGE"
            )
        )
    ):
        raise ValueError("incomplete Compute Engine listing")


def pages(get, path, *, aggregated=False):
    params = {"maxResults": 250}
    if aggregated:
        params.update(includeAllScopes="true", returnPartialSuccess="false")
    tokens = set()
    while True:
        page = get(path, dict(params))
        check_listing(page)
        if page.get("kind") != LIST_KINDS[path.rsplit("/", 1)[1]] or not (
            "items" in page or "warning" in page or "nextPageToken" in page
        ):
            raise ValueError("missing Compute Engine listing")
        items = page.get("items", {} if aggregated else [])
        if not isinstance(items, dict if aggregated else list):
            raise ValueError("invalid Compute Engine listing")
        yield items
        if "nextPageToken" not in page:
            return
        token = page["nextPageToken"]
        if not isinstance(token, str) or not token.strip() or token in tokens:
            raise ValueError("invalid Compute Engine continuation token")
        tokens.add(token)
        params["pageToken"] = token


def check_resource(item, path):
    if (
        not isinstance(item, dict)
        or "error" in item
        or not NUMBER.fullmatch(item["id"])
        or item["name"] != path.rsplit("/", 1)[1]
        or item["selfLink"]
        not in {
            "https://" + host + path
            for host in ("www.googleapis.com", "compute.googleapis.com")
        }
    ):
        raise ValueError("unexpected Compute Engine resource identity")


def list_resources(get, base, collection, snapshot_scopes):
    if collection == "snapshots":
        regions = set()
        for page in pages(get, base + "/regions"):
            for region in page:
                name = region["name"]
                if not re.fullmatch(NAME, name) or name in regions:
                    raise ValueError("invalid Compute Engine region")
                check_resource(region, base + "/regions/" + name)
                regions.add(name)
        if not regions:
            raise ValueError("empty Compute Engine region listing")
        for scope in ["global", *("regions/" + r for r in sorted(regions))]:
            for page in pages(get, base + "/" + scope + "/snapshots"):
                for item in page:
                    yield scope, item
            snapshot_scopes.append(scope)
    else:
        for page in pages(get, base + "/aggregated/" + collection, aggregated=True):
            for scope, group in page.items():
                check_listing(group)
                if (
                    not re.fullmatch(rf"global|(?:regions|zones)/{NAME}", scope)
                    or (collection not in group and "warning" not in group)
                    or not isinstance(group.get(collection, []), list)
                ):
                    raise ValueError("invalid Compute Engine scope")
                for item in group.get(collection, []):
                    yield scope, item


def resource_key(item, field):
    """Keep an absent provider key distinct from an incomplete CMEK wrapper."""
    if field not in item:
        return None, None
    wrapper = item[field]
    if (
        not isinstance(wrapper, dict)
        or not isinstance(wrapper.get("kmsKeyName"), str)
        or {"sha256", "rawKey", "rsaEncryptedKey"}.intersection(wrapper)
    ):
        raise ValueError("unknown disk or snapshot encryption")
    name = wrapper["kmsKeyName"]
    (dependency,) = provider_dependencies(AUDIT, [name])
    return name, dependency


def verified_key(item, detail, field):
    """A detail read can refine a listed key family, never replace a version."""
    _, listed = resource_key(item, field)
    name, observed = resource_key(detail, field)
    if (
        detail["id"] != item["id"]
        or detail["status"] != "READY"
        or item["status"] != "READY"
        or (
            listed is not None
            and (
                observed is None
                or observed.key_reference != listed.key_reference
                or (
                    listed.key_version is not None
                    and listed.key_version != observed.key_version
                )
            )
        )
    ):
        raise ValueError("unstable Compute Engine resource")
    return name, observed


def audit(
    get, inventory, retiring, report, *, require_cmek=False, require_key_versions=False
):
    targets = RetirementTargets(retiring)
    expected = inventory_copies(inventory)
    base = "/compute/v1/projects/" + inventory["project"]
    problems = report["incomplete_reasons"]
    copies = {}
    report["completed_snapshot_scopes"] = []
    for collection in ("disks", "instantSnapshots", "snapshots"):
        try:
            for scope, item in list_resources(
                get, base, collection, report["completed_snapshot_scopes"]
            ):
                if not isinstance(item, dict) or not re.fullmatch(NAME, item["name"]):
                    raise ValueError("invalid Compute Engine resource name")
                resource = scope + "/" + collection + "/" + item["name"]
                path = base + "/" + resource
                if not RESOURCE.fullmatch(resource) or resource in copies:
                    raise ValueError("duplicate or out-of-scope resource")
                check_resource(item, path)
                row = {"resource": resource, "id": item["id"]}
                copies[resource] = row
                if collection == "instantSnapshots":
                    problems.append("instant_snapshot_requires_separate_verification")
                    continue
                field = KEY_FIELDS[collection]
                try:
                    # Resource GET may expose the exact version omitted from a list.
                    detail = get(path, {"fields": "id,name,selfLink,status," + field})
                    check_resource(detail, path)
                    key, dependency = verified_key(item, detail, field)
                    matched, unknown = (
                        targets.match(dependency)
                        if dependency is not None
                        else (set(), set())
                    )
                    row.update(
                        kms_key_name=key,
                        required_retiring_keys=sorted(matched),
                        unresolved_retiring_keys=sorted(unknown),
                    )
                    if unknown or (
                        dependency is not None
                        and require_key_versions
                        and dependency.key_version is None
                    ):
                        problems.append("kms_key_version_unresolved")
                    if dependency is None and require_cmek:
                        problems.append("cmek_required")
                except ERRORS:
                    problems.append("resource_verification_failed:" + resource)
        except ERRORS:
            problems.append(collection + "_listing_failed")
    report["copies"] = [copies[k] for k in sorted(copies)]
    if {k: v["id"] for k, v in copies.items()} != expected:
        problems.append("resources_differ_from_inventory")
    if problems:
        return "unverified"
    if any(row["required_retiring_keys"] for row in copies.values()):
        return "retirement_dependency"
    return "verified_clear"


def compute_client():
    token = gcs_access_token()

    def get(path, params):
        connection = http.client.HTTPSConnection("compute.googleapis.com", timeout=30)
        try:
            connection.request(
                "GET",
                path + "?" + urlencode(params),
                headers={"Authorization": f"Bearer {token}"},
            )
            response = connection.getresponse()
            limit = 16 * 1024 * 1024
            if response.status != 200:
                raise ValueError("Compute Engine metadata request failed")
            data = response.read(limit + 1)
            if len(data) > limit:
                raise ValueError("oversized Compute Engine response")
            return json.loads(data, object_pairs_hook=unique_fields)
        finally:
            connection.close()

    return get


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("--retiring-key", action="append", required=True)
    parser.add_argument("--require-cmek", action="store_true")
    parser.add_argument("--require-key-versions", action="store_true")
    args = parser.parse_args(argv)
    report = dict(
        audit=AUDIT,
        started_at=audit_timestamp(),
        incomplete_reasons=[],
        require_cmek=args.require_cmek,
        require_key_versions=args.require_key_versions,
    )
    try:
        source = recovery_generation(args.inventory.absolute())
        raw = source[0].read_bytes()
        inventory = json.loads(raw, object_pairs_hook=unique_fields)
        inventory_copies(inventory)
        retiring = set(args.retiring_key)
        if len(retiring) != len(args.retiring_key) or any(
            not KMS_KEY.fullmatch(k) for k in retiring
        ):
            raise ValueError("invalid or duplicate retiring Cloud KMS key")
        report.update(
            project=inventory["project"],
            inventory_sha256=hashlib.sha256(raw).hexdigest(),
            retiring_keys=sorted(retiring),
        )
        report["status"] = audit(
            compute_client(),
            inventory,
            retiring,
            report,
            require_cmek=args.require_cmek,
            require_key_versions=args.require_key_versions,
        )
        if not current_generations([source]):
            raise ValueError("inventory changed during audit")
    except (*ERRORS, RuntimeError, subprocess.TimeoutExpired) as error:
        report["incomplete_reasons"].append(str(error))
        report["status"] = "unverified"
    report["completed_at"] = audit_timestamp()
    print(json.dumps(report, sort_keys=True))
    return {"verified_clear": 0, "retirement_dependency": 1, "unverified": 2}[
        report["status"]
    ]


if __name__ == "__main__":
    raise SystemExit(main())
