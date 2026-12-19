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

"""Bind native backup byte comparisons to provider retirement inventories."""

import hashlib
import json
import re
from bisect import bisect_right

from verify_gcs_native_copies import copy_summary, layout
from verify_retained_backup_keys import recovery_generation

from .evidence import timestamp, unique_fields


def validate_pins(pins, base):
    if not isinstance(pins, list) or not pins:
        raise ValueError("expected native GCS copy checks")
    for pin in pins:
        if not isinstance(pin, dict) or pin.keys() != {
            "inventory",
            "inventory_sha256",
            "report",
            "report_sha256",
        }:
            raise ValueError("invalid native GCS copy check")
        for field in ("inventory", "report"):
            digest = pin[field + "_sha256"]
            if (
                not isinstance(pin[field], str)
                or not pin[field].strip()
                or not isinstance(digest, str)
                or not re.fullmatch("[0-9a-f]{64}", digest)
            ):
                raise ValueError("invalid native GCS evidence pin")
            pin[field] = (base / pin[field]).absolute()


def _load(pin, field, sources):
    source = recovery_generation(pin[field])
    sources.append(source)
    raw = source[0].read_bytes()
    if hashlib.sha256(raw).hexdigest() != pin[field + "_sha256"]:
        raise ValueError("native GCS evidence digest differs from plan")
    return json.loads(raw, object_pairs_hook=unique_fields)


def match_copies(pins, audit, scan, sources, now):
    """Pin every live object in each selected backup and its separate ZIP.

    A checksum comparison adds no application-key or restore coverage.
    Historical generations keep their own provider dependencies.
    """
    live = {row["name"]: row for row in audit["copies"] if row["state"] == "live"}
    bundles = set()
    checked = {}
    prefixes = set()
    for pin in pins:
        inventory = _load(pin, "inventory", sources)
        prefix, bundle = layout(inventory)
        if (
            prefix in prefixes
            or inventory["bucket"] != audit["bucket"]
            or inventory["project_number"] != audit["project_number"]
        ):
            raise ValueError("duplicate or foreign native GCS backup")
        prefixes.add(prefix)
        report = _load(pin, "report", sources)
        expected = copy_summary(
            inventory, audit["bucket_created_at"], audit["bucket_metageneration"]
        )
        expected.update(
            audit="gcs-native-copies",
            status="verified",
            inventory_sha256=pin["inventory_sha256"],
        )
        if (
            not isinstance(report, dict)
            or any(
                type(report.get(k)) is not type(v) or report[k] != v
                for k, v in expected.items()
            )
            or not timestamp(audit["completed_at"])
            <= timestamp(report["started_at"])
            <= timestamp(report["completed_at"])
            <= now
        ):
            raise ValueError("missing, inconsistent or stale native GCS copy check")
        # ZIP metadata authenticates the source backup ID as well as the
        # record path. Overlapping audits must describe the same source.
        scan.envelope_bindings.append(
            (
                (
                    "gcs_native_source",
                    audit["bucket"],
                    bundle,
                    inventory["zip"]["generation"],
                ),
                inventory["backup_id"],
            )
        )
        bundles.add(bundle)
        for name, item in inventory["objects"].items():
            checked[prefix + name] = (item, pin["report_sha256"])
        checked[bundle] = (inventory["zip"], pin["report_sha256"])

    # Canonical record prefixes are disjoint. Only the closest preceding
    # prefix could cover an extra object, including a deeply nested file.
    ordered = sorted(prefixes)
    for name in live:
        if name in checked:
            continue
        pos = bisect_right(ordered, name)
        if pos and name.startswith(ordered[pos - 1]):
            raise ValueError("unexpected live native GCS object")
    for name, (item, _) in checked.items():
        copy = live.get(name)
        if copy is None or any(
            copy.get(key) != item[key]
            for key in ("generation", "metageneration", "size_bytes", "kms_key_name")
        ):
            raise ValueError("native GCS generation differs from retirement evidence")
        scan.envelope_bindings.append(
            (
                ("gcs_archive", audit["bucket"], name, item["generation"], ""),
                (item["sha256"], item["size_bytes"]),
            )
        )
    if scan.resources is not None:
        for row in scan.resources:
            resource = row["resource"]
            name = resource.get("name")
            if resource.get("state") == "live" and name in checked:
                item, receipt = checked[name]
                row["native_copy"] = {
                    "kind": "zip" if name in bundles else "object",
                    "report_sha256": receipt,
                    "sha256": item["sha256"],
                    "size_bytes": item["size_bytes"],
                }
    return {
        "backups": len(bundles),
        "native_objects": len(checked) - len(bundles),
        "zip_objects": len(bundles),
    }
