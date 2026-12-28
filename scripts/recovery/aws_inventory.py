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
from .key_dependency import evidence_rows
from .object_inventory import valid_object_text
from .retirement_targets import KMS_KEY_ARN
from .snapshots import backup_point_identity


S3_KMS_ALGORITHMS = {"aws:kms", "aws:kms:dsse"}


BACKUP_VAULT_ARN = re.compile(
    r"arn:[^:\s]+:backup:([^:\s]+):([0-9]{12}):backup-vault:([a-zA-Z0-9_-]{2,50})"
)


RECOVERY_POINT_ARN = re.compile(r"arn:[^:\s]+:[^:\s]+:[^:\s]*:[^:\s]*:[^\s]+")


POINT_FIELDS = {"parent_recovery_point_arn", "is_parent", "status", "encrypted"}
POINT_STATES = ("COMPLETED", "AVAILABLE", "PARTIAL", "EXPIRED", "STOPPED")


def validate_backup_points(points):
    """A composite recovery point and all descendants must form a rooted tree."""
    parents = set()
    for arn, point in points.items():
        if not POINT_FIELDS <= point.keys():
            raise VerificationError("incomplete AWS Backup recovery point observations")
        parent = point["parent_recovery_point_arn"]
        if (
            not RECOVERY_POINT_ARN.fullmatch(arn)
            or point["status"] not in POINT_STATES
            or type(point["encrypted"]) is not bool
            or (not point["encrypted"] and point["kms_key_arn"] is not None)
        ):
            raise VerificationError("invalid AWS Backup recovery point observations")
        if parent is not None:
            if not isinstance(parent, str) or parent not in points:
                raise VerificationError(
                    "recovery point is missing its composite parent"
                )
            parents.add(parent)

    # Finish each chain once. A parent can itself be a child and a cycle
    # can satisfy every individual parent listing without having a root.
    verified = set()
    for arn, point in points.items():
        if point["is_parent"] is not (arn in parents):
            raise VerificationError("inconsistent composite recovery point membership")
        chain = set()
        while arn is not None and arn not in verified:
            if arn in chain:
                raise VerificationError("cyclic composite recovery point membership")
            chain.add(arn)
            arn = points[arn]["parent_recovery_point_arn"]
        verified.update(chain)


def validate_backup_vault_report(vault, points):
    # Compact inventory-only reports have no topology observations. Once
    # supplied, require the full set for every point in this vault.
    if "vault_type" not in vault and all(POINT_FIELDS.isdisjoint(p) for p in points):
        return
    if "vault_type" in vault:
        kind = vault["vault_type"]
        if vault["source_vault_arn"] is not None:
            if kind != "RESTORE_ACCESS_BACKUP_VAULT":
                raise VerificationError("unexpected restore-access vault type")
        elif kind not in ("BACKUP_VAULT", "LOGICALLY_AIR_GAPPED_BACKUP_VAULT"):
            raise VerificationError("unexpected owned vault type")
    validate_backup_points({p["recovery_point_arn"]: p for p in points})


def backup_point_bindings(vault, account):
    """Reconcile lifecycle state and both sides of shared parent-child relationships."""
    points = vault["recovery_points"]
    identities = {}
    children = {}
    for point in points:
        arn = point["recovery_point_arn"]
        identities[arn] = backup_point_identity(account, arn)
        parent = point.get("parent_recovery_point_arn")
        if parent is not None:
            children.setdefault(parent, set()).add(identities[arn])
    for point in points:
        arn = point["recovery_point_arn"]
        yield (
            ("backup_membership", identities[arn]),
            (
                identities.get(point.get("parent_recovery_point_arn")),
                frozenset(children.get(arn, ())),
                point.get("encrypted"),
                point.get("status"),
            ),
        )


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
        identities = set()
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
            identity = backup_point_identity(account, point)
            if identity in identities:
                raise VerificationError("duplicate physical recovery point in vault")
            identities.add(identity)
            points[point] = entry["kms_key_arn"]
        vaults[arn] = (vault["kms_key_arn"], source, points)
    return vaults


def s3_version_ref(prefix, key, version):
    if not valid_object_text(key) or not key.startswith(prefix):
        raise VerificationError("invalid object key in S3 retirement scope")
    if not valid_object_text(version) or version == "null" or not version.strip():
        raise VerificationError("expected a non-null S3 version ID")
    return key, version


def s3_encryption(algorithm, enabled):
    """Normalize the encryption observations used at acquisition and replay."""
    # S3 can omit a disabled flag on the wire. A captured observation always
    # records a boolean. Dual-layer KMS cannot use S3 Bucket Keys.
    if (
        not isinstance(algorithm, str)
        or algorithm not in S3_KMS_ALGORITHMS
        or type(enabled) is not bool
        or (enabled and algorithm != "aws:kms")
    ):
        raise VerificationError("invalid S3 encryption algorithm or bucket key flag")
    return algorithm, enabled


def validate_s3_heads(report, identities):
    pending = report.get("pending_multipart_uploads")
    if type(pending) is not int or pending != 0:
        raise ValueError("missing or nonempty S3 multipart upload inventory")
    # A latest delete marker can hide every archived version of a key.
    # Apply the same identity rules to each retained version as to its head.
    prefix = report["prefix"]
    if not valid_object_text(prefix, allow_empty=True):
        raise ValueError("invalid S3 inventory prefix")
    keys = {s3_version_ref(prefix, key, version)[0] for key, version in identities}
    heads = set()
    deleted = set()
    for row in evidence_rows(report["latest_versions"]):
        ref = s3_version_ref(report["prefix"], row["object_key"], row["version_id"])
        key = ref[0]
        marker = row["delete_marker"]
        if type(marker) is not bool or key in heads or marker == (ref in identities):
            raise ValueError("inconsistent S3 latest version evidence")
        heads.add(key)
        if marker:
            deleted.add(ref)
    # The latest marker (if any) is already accounted for by the head.
    # Require an explicit identity for every older marker so overlapping
    # scopes can compare their full histories even when the counts agree.
    for row in evidence_rows(report.get("noncurrent_delete_markers", [])):
        if row.keys() != {"object_key", "version_id"}:
            raise ValueError("invalid S3 noncurrent delete marker")
        ref = s3_version_ref(report["prefix"], row["object_key"], row["version_id"])
        if ref[0] not in heads or ref in identities or ref in deleted:
            raise ValueError("inconsistent S3 noncurrent delete marker")
        deleted.add(ref)
    count = report["delete_marker_count"]
    if type(count) is not int or count != len(deleted) or not keys.issubset(heads):
        raise ValueError("incomplete S3 latest version evidence")

    s3_encryption(report.get("bucket_encryption"), report.get("bucket_key_enabled"))
    for copy in evidence_rows(report["copies"]):
        s3_encryption(
            copy.get("object_encryption"), copy.get("object_bucket_key_enabled")
        )


def kms_key_in_region(arn, region):
    """A multi-region KMS key still has a distinct ARN for each replica."""
    return (
        isinstance(arn, str)
        and KMS_KEY_ARN.fullmatch(arn) is not None
        and arn.split(":", 4)[3] == region
    )


def validate_s3_key(arn, region):
    """SSE-KMS uses the bucket's region, including for shared and multi-region keys."""
    if not kms_key_in_region(arn, region):
        raise VerificationError(
            "expected an immutable KMS key ARN in the S3 bucket region"
        )


def s3_retirement_inventory(raw, args):
    inventory = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(inventory, dict) or (
        set(inventory) != {"version", "bucket", "bucket_owner", "prefix", "copies"}
        or type(inventory["version"]) is not int
        or inventory["version"] != 1
        or (inventory["bucket"], inventory["bucket_owner"], inventory["prefix"])
        != (args.bucket, args.bucket_owner, args.prefix)
        or not valid_object_text(inventory["prefix"], allow_empty=True)
        or not isinstance(inventory["copies"], list)
    ):
        raise VerificationError("expected a version 1 inventory for the exact S3 scope")
    copies = {}
    for copy in inventory["copies"]:
        required = {"object_key", "version_id", "size_bytes", "sha256", "kms_key_arn"}
        if not isinstance(copy, dict) or not required <= copy.keys():
            raise VerificationError("invalid S3 retirement inventory entry")
        fmt = copy.get("format", "afe")
        if "recovery_profile" in copy and (
            not isinstance(copy["recovery_profile"], str)
            or not copy["recovery_profile"].strip()
        ):
            raise VerificationError("invalid S3 recovery profile")
        if fmt == "managed_afe":
            required |= {"format", "tables", "recovery_profile"}
            if not required <= copy.keys() <= required | {"ordinary_tables"}:
                raise VerificationError("invalid S3 managed archive inventory entry")
            managed_table_inventory(copy)
        elif fmt != "afe" or not copy.keys() <= required | {
            "format",
            "recovery_profile",
        }:
            raise VerificationError("invalid S3 retirement inventory entry")
        ref = s3_version_ref(args.prefix, copy["object_key"], copy["version_id"])
        if (
            ref in copies
            or type(copy["size_bytes"]) is not int
            or copy["size_bytes"] <= 0
            or not isinstance(copy["sha256"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", copy["sha256"])
        ):
            raise VerificationError(
                "invalid or duplicate S3 retirement inventory entry"
            )
        validate_s3_key(copy["kms_key_arn"], args.region)
        copies[ref] = copy
    return copies
