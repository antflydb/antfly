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

"""EBS evidence shared between a live retirement audit and fleet reconciliation."""

import json
import re

from recovery.evidence import VerificationError, unique_fields
from recovery.retirement_targets import (
    KMS_KEY_ARN,
    RetirementTargets,
    provider_dependencies,
)
from recovery.snapshots import EBS


def ebs_inventory_entries(rows, kind, id_field, key_field, associated_keys):
    if not isinstance(rows, list):
        raise VerificationError("expected an EBS inventory array")
    entries = {}
    for row in rows:
        if not isinstance(row, dict):
            raise VerificationError("invalid EBS inventory entry")
        identity, key = row[id_field], row[key_field]
        associated = associated_keys(row)
        if (
            not isinstance(identity, str)
            or not re.fullmatch(rf"{kind}-(?:[0-9a-f]{{8}}|[0-9a-f]{{17}})", identity)
            or identity in entries
            or (
                key is not None
                and (not isinstance(key, str) or not KMS_KEY_ARN.fullmatch(key))
            )
            or not isinstance(associated, list)
            or any(
                not isinstance(item, str) or not KMS_KEY_ARN.fullmatch(item)
                for item in associated
            )
            or len(set(associated)) != len(associated)
            or key in associated
            or (associated and key is None)
        ):
            raise VerificationError("invalid or duplicate EBS resource or KMS key")
        entries[identity] = (key, tuple(sorted(associated)))
    return entries


def ebs_retirement_inventory(raw, account, region):
    document = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(document, dict)
        or document.keys()
        != {"version", "account_id", "region", "volumes", "snapshots"}
        or type(document["version"]) is not int
        or document["version"] != 1
        or (document["account_id"], document["region"]) != (account, region)
    ):
        raise VerificationError(
            "expected a version 1 EBS inventory for the exact account and Region"
        )

    def rows(group, id_field, extra=()):
        entries = document[group]
        required = {id_field, "kms_key_arn"}
        if not isinstance(entries, list) or any(
            not isinstance(row, dict)
            or not required <= row.keys() <= required.union(extra)
            for row in entries
        ):
            raise VerificationError("invalid EBS retirement inventory entries")
        return entries

    return (
        ebs_inventory_entries(
            rows("volumes", "volume_id"),
            "vol",
            "volume_id",
            "kms_key_arn",
            lambda _: [],
        ),
        ebs_inventory_entries(
            rows("snapshots", "snapshot_id", ("associated_kms_key_arns",)),
            "snap",
            "snapshot_id",
            "kms_key_arn",
            lambda row: row.get("associated_kms_key_arns", []),
        ),
    )


def associated_snapshot_keys(row):
    entries = row.get("AssociatedKmsKeys", [])
    if not isinstance(entries, list) or any(
        not isinstance(entry, dict) or "KmsKeyId" not in entry for entry in entries
    ):
        raise VerificationError("invalid EBS snapshot associated key evidence")
    return [entry["KmsKeyId"] for entry in entries]


def validate_default_key(reference, arn, account, region):
    """Check the same direct or AWS-managed default recorded by the live audit."""
    if reference == "alias/aws/ebs" and arn is None:
        return
    if not isinstance(arn, str) or not KMS_KEY_ARN.fullmatch(arn):
        raise ValueError("invalid EBS default key ARN")
    prefix, key_id = arn.split(":key/", 1)
    _, _, _, key_region, key_account = prefix.split(":")
    if key_region != region:
        raise ValueError("EBS default key differs from audited region")
    if reference == arn:
        return
    if (
        reference != prefix + ":alias/aws/ebs"
        or key_account != account
        or not re.fullmatch(r"[0-9a-f-]+", key_id)
    ):
        raise ValueError("inconsistent EBS default key reference")


def retirement_report(volumes, snapshots, default, retiring):
    """Match only verified, immutable KMS ARNs, retaining each resource's roles."""
    targets = RetirementTargets(retiring)

    def required(references, *, is_default=False):
        matched, unknown = targets.match_all(
            provider_dependencies(EBS, references, default=is_default)
        )
        if unknown:
            raise VerificationError("unresolved EBS key reference")
        return sorted(matched)

    def report(entries, id_field):
        return [
            {
                id_field: resource_id,
                "kms_key_arn": key,
                "associated_kms_key_arns": list(associated),
                "required_retiring_keys": required((key, *associated)),
            }
            for resource_id, (key, associated) in sorted(entries.items())
        ]

    volume_report = report(volumes, "volume_id")
    snapshot_report = report(snapshots, "snapshot_id")
    default_in_use = bool(required((default[1],), is_default=True))
    in_use = default_in_use or any(
        entry["required_retiring_keys"]
        for rows in (volume_report, snapshot_report)
        for entry in rows
    )
    return {
        "status": "retirement_dependency" if in_use else "verified_clear",
        "retiring_keys": sorted(targets.keys),
        "ebs_default_key_reference": default[0],
        "ebs_default_kms_key_arn": default[1],
        "ebs_default_uses_retiring_key": default_in_use,
        "volumes": volume_report,
        "snapshots": snapshot_report,
    }
