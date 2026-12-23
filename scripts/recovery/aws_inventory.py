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

"""S3 object versions and AWS Backup vault inventory contracts."""

import json
import re

from .archives import managed_table_inventory
from .evidence import VerificationError, unique_fields
from .retirement_targets import KMS_KEY_ARN


S3_KMS_ALGORITHMS = {"aws:kms", "aws:kms:dsse"}


BACKUP_VAULT_ARN = re.compile(
    r"arn:[^:\s]+:backup:([^:\s]+):([0-9]{12}):backup-vault:([a-zA-Z0-9_-]{2,50})"
)


RECOVERY_POINT_ARN = re.compile(r"arn:[^:\s]+:[^:\s]+:[^:\s]*:[^:\s]*:[^\s]+")


def backup_vault_inventory(raw, account, region):
    document = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(document, dict)
        or document.keys() != {"version", "account_id", "region", "vaults"}
        or type(document["version"]) is not int
        or document["version"] != 1
        or (document["account_id"], document["region"]) != (account, region)
        or not isinstance(document["vaults"], list)
    ):
        raise VerificationError(
            "expected a version 1 vault inventory for the exact account and Region"
        )

    def key_arn(key):
        return key is None or isinstance(key, str) and KMS_KEY_ARN.fullmatch(key)

    vaults = {}
    for vault in document["vaults"]:
        required = {"vault_arn", "kms_key_arn", "recovery_points"}
        if not isinstance(vault, dict) or not required <= vault.keys() <= required | {
            "source_vault_arn"
        }:
            raise VerificationError("invalid backup vault inventory entry")
        arn = vault["vault_arn"]
        scope = BACKUP_VAULT_ARN.fullmatch(arn)
        source = vault.get("source_vault_arn")
        if (
            not scope
            or scope.groups()[:2] != (region, account)
            or arn in vaults
            or not key_arn(vault["kms_key_arn"])
            or not isinstance(vault["recovery_points"], list)
            or (
                source is not None
                and (
                    not BACKUP_VAULT_ARN.fullmatch(source)
                    or source == arn
                    or vault["recovery_points"]
                )
            )
        ):
            raise VerificationError(
                "invalid or duplicate backup vault scope or inventory"
            )
        points = {}
        for entry in vault["recovery_points"]:
            if not isinstance(entry, dict) or entry.keys() != {
                "recovery_point_arn",
                "kms_key_arn",
            }:
                raise VerificationError("invalid recovery point inventory entry")
            point = entry["recovery_point_arn"]
            if (
                not RECOVERY_POINT_ARN.fullmatch(point)
                or point in points
                or not key_arn(entry["kms_key_arn"])
            ):
                raise VerificationError(
                    "invalid or duplicate recovery point ARN or key"
                )
            points[point] = entry["kms_key_arn"]
        vaults[arn] = (vault["kms_key_arn"], source, points)
    return vaults


def s3_version_ref(prefix, key, version):
    if not isinstance(key, str) or not key.startswith(prefix) or "\0" in key:
        raise VerificationError("invalid object key in S3 retirement scope")
    if not isinstance(version, str) or version in ("", "null") or "\0" in version:
        raise VerificationError("expected a non-null S3 version ID")
    return key, version


def s3_retirement_inventory(raw, args):
    inventory = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(inventory, dict) or (
        set(inventory) != {"version", "bucket", "bucket_owner", "prefix", "copies"}
        or type(inventory["version"]) is not int
        or inventory["version"] != 1
        or (inventory["bucket"], inventory["bucket_owner"], inventory["prefix"])
        != (args.bucket, args.bucket_owner, args.prefix)
        or not isinstance(inventory["copies"], list)
    ):
        raise VerificationError("expected a version 1 inventory for the exact S3 scope")
    copies = {}
    for copy in inventory["copies"]:
        required = {"object_key", "version_id", "size_bytes", "sha256", "kms_key_arn"}
        if not isinstance(copy, dict) or not required <= copy.keys():
            raise VerificationError("invalid S3 retirement inventory entry")
        fmt = copy.get("format", "afe")
        if fmt == "managed_afe":
            required |= {"format", "tables", "recovery_profile"}
            if not required <= copy.keys() <= required | {"ordinary_tables"} or (
                not isinstance(copy["recovery_profile"], str)
                or not copy["recovery_profile"].strip()
            ):
                raise VerificationError("invalid S3 managed archive inventory entry")
            managed_table_inventory(copy)
        elif fmt != "afe" or not copy.keys() <= required | {"format"}:
            raise VerificationError("invalid S3 retirement inventory entry")
        ref = s3_version_ref(args.prefix, copy["object_key"], copy["version_id"])
        if (
            ref in copies
            or type(copy["size_bytes"]) is not int
            or copy["size_bytes"] <= 0
            or not isinstance(copy["sha256"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", copy["sha256"])
            or not isinstance(copy["kms_key_arn"], str)
            or not KMS_KEY_ARN.fullmatch(copy["kms_key_arn"])
        ):
            raise VerificationError(
                "invalid or duplicate S3 retirement inventory entry"
            )
        copies[ref] = copy
    return copies
