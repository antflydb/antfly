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
import http.client
import json
import re
import subprocess
import time
from pathlib import Path

from recovery.compute_inventory import (
    NAME,
    RESOURCE,
    inventory_copies,
    snapshot_coverage_complete,
)
from recovery.snapshots import GCP_DISK as AUDIT
from recovery.retirement_targets import (
    KMS_KEY,
    NUMBER,
    RetirementTargets,
    provider_dependencies,
)
from recovery.authority import PinnedInventory
from recovery.gcp import GoogleReader
from recovery.evidence import VerificationError, audit_timestamp

ERRORS = (OSError, ValueError, TypeError, KeyError, http.client.HTTPException)
LIST_KINDS = {
    "disks": "compute#diskAggregatedList",
    "instantSnapshots": "compute#instantSnapshotAggregatedList",
    "regions": "compute#regionList",
    "snapshots": "compute#snapshotList",
}
COLLECTIONS = ("disks", "instantSnapshots", "snapshots")
KEY_FIELDS = {"disks": "diskEncryptionKey", "snapshots": "snapshotEncryptionKey"}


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


def list_resources(get, base, collection, snapshot_scopes, regional_groups):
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
                if scope.startswith(("regions/", "zones/")):
                    regional_groups.add(scope)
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


def checked_resources(get, base, collection, scopes, regional_groups):
    for scope, item in list_resources(get, base, collection, scopes, regional_groups):
        if not isinstance(item, dict) or not re.fullmatch(NAME, item["name"]):
            raise ValueError("invalid Compute Engine resource name")
        resource = scope + "/" + collection + "/" + item["name"]
        if not RESOURCE.fullmatch(resource):
            raise ValueError("out-of-scope resource")
        check_resource(item, base + "/" + resource)
        yield resource, item


def read_key(get, path, item, field):
    # A resource GET may expose the exact version omitted from a listing.
    detail = get(path, {"fields": "id,name,selfLink,status," + field})
    check_resource(detail, path)
    return verified_key(item, detail, field)


def confirm_inventory(get, base, expected, copies, scopes):
    """Repeat every listing and detail read within the original audit budget."""
    confirmed_scopes = []
    regional_groups = set()
    for collection in COLLECTIONS:
        for resource, item in checked_resources(
            get, base, collection, confirmed_scopes, regional_groups
        ):
            # Consume the approved IDs to detect duplicates and omissions
            # without retaining another per-resource metadata inventory.
            if (
                collection == "instantSnapshots"
                or expected.pop(resource, None) != item["id"]
            ):
                return False
            key, _ = read_key(get, base + "/" + resource, item, KEY_FIELDS[collection])
            if key != copies[resource]["kms_key_name"]:
                return False
    return (
        not expected
        and confirmed_scopes == scopes
        and snapshot_coverage_complete(
            copies, confirmed_scopes, regional_groups=regional_groups
        )
    )


def audit(
    get, inventory, retiring, report, *, require_cmek=False, require_key_versions=False
):
    targets = RetirementTargets(retiring)
    expected = inventory_copies(inventory)
    base = "/compute/v1/projects/" + inventory["project"]
    problems = report["incomplete_reasons"]
    copies = {}
    report["completed_snapshot_scopes"] = []
    regional_groups = set()
    for collection in COLLECTIONS:
        try:
            for resource, item in checked_resources(
                get,
                base,
                collection,
                report["completed_snapshot_scopes"],
                regional_groups,
            ):
                if resource in copies:
                    raise ValueError("duplicate Compute Engine resource")
                row = {"resource": resource, "id": item["id"]}
                copies[resource] = row
                if collection == "instantSnapshots":
                    problems.append("instant_snapshot_requires_separate_verification")
                    continue
                field = KEY_FIELDS[collection]
                try:
                    key, dependency = read_key(get, base + "/" + resource, item, field)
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
        except VerificationError:
            # Retain known dependencies when the audit budget or mount
            # expires. Partial evidence can never authorize retirement.
            report["copies"] = [copies[key] for key in sorted(copies)]
            raise
        except ERRORS:
            problems.append(collection + "_listing_failed")
    report["copies"] = [copies[k] for k in sorted(copies)]
    if copies.keys() != expected.keys() or any(
        copies[name]["id"] != resource_id for name, resource_id in expected.items()
    ):
        problems.append("resources_differ_from_inventory")
    if not problems and not snapshot_coverage_complete(
        copies, report["completed_snapshot_scopes"], regional_groups=regional_groups
    ):
        problems.append("missing_regional_snapshot_scope")
    if not problems:
        try:
            if not confirm_inventory(
                get, base, expected, copies, report["completed_snapshot_scopes"]
            ):
                problems.append("resources_changed_during_audit")
        except ERRORS:
            problems.append("resource_recheck_failed")
    if problems:
        return "unverified"
    if any(row["required_retiring_keys"] for row in copies.values()):
        return "retirement_dependency"
    return "verified_clear"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("--retiring-key", action="append", required=True)
    parser.add_argument("--require-cmek", action="store_true")
    parser.add_argument("--require-key-versions", action="store_true")
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=300,
        help="Total audit budget including credential acquisition and every listing page",
    )
    args = parser.parse_args(argv)
    report = dict(
        audit=AUDIT,
        started_at=audit_timestamp(),
        incomplete_reasons=[],
        require_cmek=args.require_cmek,
        require_key_versions=args.require_key_versions,
    )
    try:
        if args.timeout_seconds <= 0:
            raise ValueError("expected a positive audit timeout")
        deadline = time.monotonic() + args.timeout_seconds
        source = PinnedInventory.load(args.inventory)
        inventory = source.document
        inventory_copies(inventory)
        retiring = set(args.retiring_key)
        if len(retiring) != len(args.retiring_key) or any(
            not KMS_KEY.fullmatch(k) for k in retiring
        ):
            raise ValueError("invalid or duplicate retiring Cloud KMS key")
        report.update(
            project=inventory["project"],
            inventory_sha256=source.sha256,
            retiring_keys=sorted(retiring),
        )
        reader = GoogleReader(deadline, sources=source.pins, compute=True)
        report["status"] = audit(
            reader.get,
            inventory,
            retiring,
            report,
            require_cmek=args.require_cmek,
            require_key_versions=args.require_key_versions,
        )
        reader.remaining()
    except (
        VerificationError,
        OverflowError,
        *ERRORS,
        RuntimeError,
        subprocess.TimeoutExpired,
    ) as error:
        report["incomplete_reasons"].append(str(error))
        report["status"] = "unverified"
    report["completed_at"] = audit_timestamp()
    print(json.dumps(report, sort_keys=True))
    return {"verified_clear": 0, "retirement_dependency": 1, "unverified": 2}[
        report["status"]
    ]


if __name__ == "__main__":
    raise SystemExit(main())
