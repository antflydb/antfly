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

"""Verify AWS storage encryption and hybrid TLS on backup and recovery calls."""

import argparse
import gzip
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from copy import copy as copy_args
from pathlib import Path

from recovery.aws_inventory import (
    S3_KMS_ALGORITHMS,
    BACKUP_VAULT_ARN,
    RECOVERY_POINT_ARN,
    POINT_STATES,
    validate_backup_points,
    backup_vault_inventory,
    s3_retirement_inventory,
    s3_version_ref,
    validate_s3_key,
)
from recovery.archives import (
    PLAIN_AFE_PAYLOADS,
    managed_dependencies,
)
from recovery.authority import (
    PinnedInventory,
    guard_inventory_request,
    inventory_call,
    load_recovery_profiles,
)
from recovery.aws import aws, bounded_request
from recovery.drills import (
    ArchiveRecovery,
    VerificationError,
    archive_authority,
    pin_recovery_cli,
    private_download,
    recovery_cli,
    recovery_deadline,
    remaining_seconds,
    verify_recovery_archive,
)
from recovery.ebs import (
    associated_snapshot_keys,
    ebs_inventory_entries,
    ebs_retirement_inventory,
    validate_default_key,
)
from recovery.ebs import (
    retirement_report as ebs_retirement_report,
)
from recovery.evidence import audit_timestamp
from recovery.generations import current_generations, scratch_identity
from recovery.key_dependency import (
    ARCHIVE_CIPHERS,
    descriptor_fields,
    valid_cipher_count,
)
from recovery.key_dependency import (
    archive_ciphers as authenticated_suites,
)
from recovery.retained_dependencies import (
    s3_dependencies,
)
from recovery.retirement_targets import (
    KMS_KEY_ARN,
    S3,
    RetirementTargets,
    provider_dependencies,
)
from recovery.snapshots import VAULTS

HYBRID_GROUPS = {
    "require_hybrid": {"X25519MLKEM768", "SecP384r1MLKEM1024"},
    "require_mlkem1024": {"SecP384r1MLKEM1024"},
}


def running_instance(request, instance_id):
    reservations = request("ec2", "describe-instances", "--instance-ids", instance_id)[
        "Reservations"
    ]
    instances = [instance for res in reservations for instance in res["Instances"]]
    if (
        len(instances) != 1
        or instances[0]["InstanceId"] != instance_id
        or instances[0]["State"]["Name"] != "running"
    ):
        raise VerificationError("expected a single running instance")
    return instances[0]


def verify_node(request, instance_id, allowed_keys):
    def attachments():
        volumes = {}
        for mapping in running_instance(request, instance_id)["BlockDeviceMappings"]:
            if "Ebs" not in mapping:
                raise VerificationError("found a device mapping outside EBS coverage")
            device, volume = mapping["DeviceName"], mapping["Ebs"]
            if volume["Status"] != "attached" or volume["VolumeId"] in volumes:
                raise VerificationError("EBS attachments are changing")
            volumes[volume["VolumeId"]] = device
        if not volumes:
            raise VerificationError("instance has no attached EBS volumes")
        return volumes

    expected = attachments()
    response = request("ec2", "describe-volumes", "--volume-ids", *sorted(expected))
    reported = response["Volumes"]
    actual = {entry["VolumeId"]: entry for entry in reported}
    if len(actual) != len(reported) or actual.keys() != expected.keys():
        raise VerificationError(
            "volume inventory differs from the instance attachments"
        )
    evidence = []
    for volume_id, device in sorted(expected.items()):
        volume = actual[volume_id]
        kms_key = volume.get("KmsKeyId")
        if (
            volume["State"] != "in-use"
            or volume["Encrypted"] is not True
            or kms_key not in allowed_keys
        ):
            raise VerificationError(
                f"volume {volume_id} does not satisfy the encryption policy"
            )
        if not any(
            entry["InstanceId"] == instance_id
            and entry["State"] == "attached"
            and entry["Device"] == device
            for entry in volume["Attachments"]
        ):
            raise VerificationError(f"volume {volume_id} attachment changed")
        evidence.append(
            {"volume_id": volume_id, "device": device, "kms_key_arn": kms_key}
        )
    if attachments() != expected:
        raise VerificationError("instance attachments changed during verification")
    return {
        "instance_id": instance_id,
        "verified_ebs_volumes": sorted(expected),
        "ebs_volume_evidence": evidence,
    }


def verify_restored_volume(
    request, instance_id, volume_id, volume_key, snapshot_id, owner, snapshot_key
):
    def attached_device():
        mappings = [
            mapping
            for mapping in running_instance(request, instance_id)["BlockDeviceMappings"]
            if mapping.get("Ebs", {}).get("VolumeId") == volume_id
        ]
        if len(mappings) != 1 or mappings[0]["Ebs"]["Status"] != "attached":
            raise VerificationError(
                "replacement volume is not attached on the instance"
            )
        return mappings[0]["DeviceName"]

    device = attached_device()
    snapshots = request(
        "ec2", "describe-snapshots", "--snapshot-ids", snapshot_id, "--owner-ids", owner
    )["Snapshots"]
    if len(snapshots) != 1:
        raise VerificationError("expected one visible retained snapshot")
    snapshot = snapshots[0]
    if (
        snapshot["SnapshotId"] != snapshot_id
        or snapshot["OwnerId"] != owner
        or snapshot["State"] != "completed"
        or snapshot["Encrypted"] is not True
        or snapshot.get("KmsKeyId") != snapshot_key
    ):
        raise VerificationError(
            "unexpected retained snapshot owner, state or encryption"
        )

    volumes = request("ec2", "describe-volumes", "--volume-ids", volume_id)["Volumes"]
    if len(volumes) != 1:
        raise VerificationError("expected one replacement volume")
    volume = volumes[0]
    if (
        volume["VolumeId"] != volume_id
        or volume.get("SnapshotId") != snapshot_id
        or volume["State"] != "in-use"
        or volume["Encrypted"] is not True
        or volume.get("KmsKeyId") != volume_key
        or not any(
            item.get("InstanceId") == instance_id
            and item["State"] == "attached"
            and item.get("Device") == device
            for item in volume["Attachments"]
        )
    ):
        raise VerificationError(
            "replacement volume source, attachment or encryption differs"
        )
    if attached_device() != device:
        raise VerificationError(
            "replacement volume attachment changed during verification"
        )
    return {
        "instance_id": instance_id,
        "volume_id": volume_id,
        "volume_key_arn": volume_key,
        "snapshot_id": snapshot_id,
        "snapshot_owner": owner,
        "snapshot_key_arn": snapshot_key,
    }


def complete_aws_listing(report, *fields):
    if not isinstance(report, dict) or any(
        report.get(name) for name in ("NextToken", "nextToken", "IsTruncated")
    ):
        raise VerificationError("incomplete AWS inventory listing")
    present = [field for field in fields if field in report]
    if len(present) != 1 or not isinstance(report[present[0]], list):
        raise VerificationError("invalid AWS inventory listing")
    return report[present[0]]


def ebs_default_key(request, account, region):
    configured = request("ec2", "get-ebs-default-kms-key-id")["KmsKeyId"]
    if configured == "alias/aws/ebs":
        # Describing a reserved alias directly can provision its AWS managed key.
        aliases = complete_aws_listing(request("kms", "list-aliases"), "Aliases")
        matches = [entry for entry in aliases if entry["AliasName"] == configured]
        if len(matches) != 1:
            raise VerificationError(
                "could not resolve the AWS-managed EBS default key alias"
            )
        alias = matches[0]
        arn = alias["AliasArn"].split(":", 5)
        if (
            len(arn) != 6
            or arn[0] != "arn"
            or arn[2:] != ["kms", region, account, configured]
        ):
            raise VerificationError("EBS default key alias is outside the audit scope")
        target = alias.get("TargetKeyId")
        if target is None:
            return configured, None
        if not isinstance(target, str) or not re.fullmatch(r"[0-9a-f-]+", target):
            raise VerificationError("invalid AWS-managed EBS default key ID")
        configured = ":".join(arn[:5]) + ":key/" + target
        return alias["AliasArn"], configured
    if not isinstance(configured, str) or not KMS_KEY_ARN.fullmatch(configured):
        raise VerificationError("expected the immutable EBS default key ARN")
    return configured, configured


@contextmanager
def confirm_inventory(report, partial, pins, reason):
    """Expose a matched first pass only while confirming the provider listing."""
    with inventory_call(
        pins, invalidate=partial.clear if partial is not None else None
    ):
        if partial is not None:
            partial.update(report, status="unverified", incomplete_reasons=[reason])
        yield
        # A later identity failure must not expose evidence from another session.
        if partial is not None:
            partial.clear()


def verify_ebs_retirement(request, args, partial=None):
    if not re.fullmatch(r"[0-9]{12}", args.account_id) or any(
        not KMS_KEY_ARN.fullmatch(key) for key in args.retiring_key
    ):
        raise VerificationError(
            "expected a 12-digit account ID and immutable retiring KMS key ARNs"
        )

    source = PinnedInventory.load(
        args.inventory, ebs_retirement_inventory, args.account_id, args.region
    )
    expected = source.document
    request = guard_inventory_request(
        request, source.pins, invalidate=partial.clear if partial is not None else None
    )
    retiring = set(args.retiring_key)
    identity = request("sts", "get-caller-identity")
    if (
        identity["Account"] != args.account_id
        or not identity["Arn"]
        or not identity["UserId"]
    ):
        raise VerificationError(
            "audit credentials do not match the expected AWS account"
        )

    def snapshot():
        def live_rows(report, field, states, owner=None):
            for row in complete_aws_listing(report, field):
                if (
                    row["State"] not in states
                    or (owner is not None and row["OwnerId"] != owner)
                    or type(row["Encrypted"]) is not bool
                    or row["Encrypted"] != bool(row.get("KmsKeyId"))
                ):
                    raise VerificationError(
                        "EBS resource state, owner or encryption metadata is unverified"
                    )
                yield {**row, "KmsKeyId": row.get("KmsKeyId")}

        volumes = ebs_inventory_entries(
            list(
                live_rows(
                    request("ec2", "describe-volumes", "--include-managed-resources"),
                    "Volumes",
                    {"available", "in-use"},
                )
            ),
            "vol",
            "VolumeId",
            "KmsKeyId",
            lambda _: [],
        )
        snapshots = ebs_inventory_entries(
            list(
                live_rows(
                    request(
                        "ec2", "describe-snapshots", "--owner-ids", args.account_id
                    ),
                    "Snapshots",
                    {"completed"},
                    args.account_id,
                )
            ),
            "snap",
            "SnapshotId",
            "KmsKeyId",
            associated_snapshot_keys,
        )
        recycled_snapshots = complete_aws_listing(
            request("ec2", "list-snapshots-in-recycle-bin"),
            "Snapshots",
            "SnapshotRecycleBinInfo",
        )
        recycled_volumes = complete_aws_listing(
            request("ec2", "list-volumes-in-recycle-bin"), "Volumes"
        )
        if recycled_snapshots or recycled_volumes:
            raise VerificationError(
                "EBS Recycle Bin contains retained resources with unverified keys"
            )
        default = ebs_default_key(request, args.account_id, args.region)
        validate_default_key(*default, args.account_id, args.region)
        return volumes, snapshots, default

    volumes, snapshots, default = snapshot()
    if (volumes, snapshots) != expected:
        raise VerificationError(
            "EBS inventory differs from observed volumes or snapshots"
        )
    report = {
        **ebs_retirement_report(volumes, snapshots, default, retiring),
        "account_id": args.account_id,
        "region": args.region,
        "audit_principal": identity["Arn"],
        "inventory_sha256": source.sha256,
    }
    with confirm_inventory(report, partial, source.pins, "ebs_confirmation_failed"):
        if snapshot() != (volumes, snapshots, default):
            raise VerificationError(
                "EBS resources or the default key changed during verification"
            )
    confirmed = request("sts", "get-caller-identity")
    if any(
        confirmed[field] != identity[field] for field in ("Account", "Arn", "UserId")
    ) or not current_generations(source.pins):
        if partial is not None:
            partial.clear()
        raise VerificationError(
            "EBS inventory or audit identity changed during verification"
        )

    return report


def backup_encryption_key(row, encrypted):
    key = row.get("EncryptionKeyArn")
    kind = row.get("EncryptionKeyType")
    if kind not in (None, "AWS_OWNED_KMS_KEY", "CUSTOMER_MANAGED_KMS_KEY"):
        raise VerificationError("unknown AWS Backup encryption key type")
    if encrypted is True:
        if key is None and kind == "AWS_OWNED_KMS_KEY":
            return None
        if isinstance(key, str) and KMS_KEY_ARN.fullmatch(key):
            return key
    elif encrypted is False and key is None and kind is None:
        return None
    raise VerificationError("AWS Backup encryption key evidence is incomplete")


def backup_recovery_points(request, name, vault_arn):
    def read_points(*filters):
        points = {}
        for row in complete_aws_listing(
            request(
                "backup",
                "list-recovery-points-by-backup-vault",
                "--backup-vault-name",
                name,
                *filters,
            ),
            "RecoveryPoints",
        ):
            arn = row["RecoveryPointArn"]
            parent = row.get("ParentRecoveryPointArn")
            is_parent = row.get("IsParent", False)
            status = row["Status"]
            if (
                not RECOVERY_POINT_ARN.fullmatch(arn)
                or arn in points
                or row.get("BackupVaultArn", vault_arn) != vault_arn
                or row.get("BackupVaultName", name) != name
                or (
                    parent is not None
                    and (parent == arn or not RECOVERY_POINT_ARN.fullmatch(parent))
                )
                or type(is_parent) is not bool
                or status not in POINT_STATES
            ):
                raise VerificationError("invalid or changing AWS Backup recovery point")
            points[arn] = {
                "kms_key_arn": backup_encryption_key(row, row["IsEncrypted"]),
                "parent_recovery_point_arn": parent,
                "is_parent": is_parent,
                "status": status,
                "encrypted": row["IsEncrypted"],
            }
        return points

    points = read_points()
    children_by_parent = {}
    for arn, point in points.items():
        parent = point["parent_recovery_point_arn"]
        if parent is not None:
            children_by_parent.setdefault(parent, set()).add(arn)
    pending = [arn for arn, point in points.items() if point["is_parent"]]
    verified_parents = set()
    while pending:
        parent = pending.pop()
        if parent in verified_parents:
            continue
        children = read_points("--by-parent-recovery-point-arn", parent)
        if not children or not children_by_parent.get(parent, set()) <= children.keys():
            raise VerificationError("incomplete composite recovery point membership")
        for arn, child in children.items():
            if child["parent_recovery_point_arn"] != parent or (
                arn in points and points[arn] != child
            ):
                raise VerificationError("composite recovery point membership changed")
            points[arn] = child
            if child["is_parent"]:
                pending.append(arn)
        verified_parents.add(parent)
    validate_backup_points(points)
    return points


def verify_backup_vault_retirement(request, args, partial=None):
    if not re.fullmatch(r"[0-9]{12}", args.account_id) or any(
        not KMS_KEY_ARN.fullmatch(key) for key in args.retiring_key
    ):
        raise VerificationError(
            "expected a 12-digit account ID and immutable retiring KMS key ARNs"
        )
    source = PinnedInventory.load(
        args.inventory, backup_vault_inventory, args.account_id, args.region
    )
    expected = source.document
    request = guard_inventory_request(request, source.pins)
    identity = request("sts", "get-caller-identity")
    if (
        identity["Account"] != args.account_id
        or not identity["Arn"]
        or not identity["UserId"]
    ):
        raise VerificationError(
            "audit credentials do not match the expected AWS account"
        )

    def capture():
        vaults = {}
        for listed in complete_aws_listing(
            request("backup", "list-backup-vaults"), "BackupVaultList"
        ):
            arn, name = listed["BackupVaultArn"], listed["BackupVaultName"]
            scope = BACKUP_VAULT_ARN.fullmatch(arn)
            if (
                not scope
                or scope.groups() != (args.region, args.account_id, name)
                or arn in vaults
            ):
                raise VerificationError("unexpected or duplicate owned backup vault")
            detail = request(
                "backup", "describe-backup-vault", "--backup-vault-name", name
            )
            kind = detail.get("VaultType", "BACKUP_VAULT")
            if (
                detail["BackupVaultArn"] != arn
                or detail["BackupVaultName"] != name
                or listed.get("VaultType", "BACKUP_VAULT") != kind
                or detail.get("VaultState", "AVAILABLE") != "AVAILABLE"
                or any(
                    listed.get(field, detail.get(field)) != detail.get(field)
                    for field in ("EncryptionKeyArn", "EncryptionKeyType")
                )
            ):
                raise VerificationError(
                    "backup vault metadata differs from the listing"
                )
            source = detail.get("SourceBackupVaultArn")
            if kind == "RESTORE_ACCESS_BACKUP_VAULT":
                if (
                    source is None
                    or not BACKUP_VAULT_ARN.fullmatch(source)
                    or source == arn
                ):
                    raise VerificationError(
                        "restore access vault is missing its source"
                    )
                key, points = None, {}
            else:
                if (
                    kind not in ("BACKUP_VAULT", "LOGICALLY_AIR_GAPPED_BACKUP_VAULT")
                    or source is not None
                ):
                    raise VerificationError("unsupported backup vault evidence")
                key = backup_encryption_key(detail, True)
                points = backup_recovery_points(request, name, arn)
            vaults[arn] = {
                "kms_key_arn": key,
                "source_vault_arn": source,
                "vault_type": kind,
                "recovery_points": points,
            }
        return vaults

    vaults = capture()
    actual = {
        arn: (
            vault["kms_key_arn"],
            vault["source_vault_arn"],
            {
                point_arn: point["kms_key_arn"]
                for point_arn, point in vault["recovery_points"].items()
            },
        )
        for arn, vault in vaults.items()
    }
    if actual != expected:
        raise VerificationError(
            "backup vault or recovery point inventory differs from AWS"
        )

    targets = RetirementTargets(args.retiring_key)

    def required(key):
        matches, unknown = targets.match_all(provider_dependencies(VAULTS, (key,)))
        if unknown:
            raise VerificationError("unresolved vault key reference")
        return sorted(matches)

    reports = []
    in_use = False
    for arn, vault in sorted(vaults.items()):
        points = []
        for point_arn, point in sorted(vault["recovery_points"].items()):
            matched = required(point["kms_key_arn"])
            in_use |= bool(matched)
            points.append(
                {
                    **point,
                    "recovery_point_arn": point_arn,
                    "required_retiring_keys": matched,
                }
            )
        matched = required(vault["kms_key_arn"])
        in_use |= bool(matched)
        reports.append(
            {
                **vault,
                "vault_arn": arn,
                "recovery_points": points,
                "required_retiring_keys": matched,
            }
        )
    report = {
        "status": "retirement_dependency" if in_use else "verified_clear",
        "account_id": args.account_id,
        "region": args.region,
        "audit_principal": identity["Arn"],
        "inventory_sha256": source.sha256,
        "retiring_keys": sorted(targets.keys),
        "vaults": reports,
    }
    with confirm_inventory(
        report, partial, source.pins, "backup_vault_confirmation_failed"
    ):
        if capture() != vaults:
            raise VerificationError(
                "backup vaults or recovery points changed during verification"
            )
    confirmed = request("sts", "get-caller-identity")
    if any(
        confirmed[field] != identity[field] for field in ("Account", "Arn", "UserId")
    ) or not current_generations(source.pins):
        raise VerificationError(
            "backup vault inventory or audit identity changed during verification"
        )
    return report


def verify_bucket_key(audit, scope, bucket_key):
    defaults = audit("s3api", "get-bucket-encryption", *scope)
    rules = defaults["ServerSideEncryptionConfiguration"]["Rules"]
    if len(rules) != 1:
        raise VerificationError("expected one bucket encryption rule")
    default = rules[0]["ApplyServerSideEncryptionByDefault"]
    if (
        default["SSEAlgorithm"] not in S3_KMS_ALGORITHMS
        or default.get("KMSMasterKeyID") != bucket_key
    ):
        raise VerificationError("unexpected bucket default KMS key or algorithm")


def verify_object(
    audit,
    recover,
    bucket,
    owner,
    key,
    version,
    bucket_key,
    object_key,
    *,
    download=None,
):
    scope = ["--bucket", bucket, "--expected-bucket-owner", owner]
    verify_bucket_key(audit, scope, bucket_key)
    return read_s3_version(
        recover, scope, key, version, object_key, download=download
    ) | {"bucket": bucket, "bucket_owner": owner, "bucket_key_arn": bucket_key}


def valid_s3_object(row):
    return (
        isinstance(row, dict)
        and row.get("DeleteMarker", False) is False
        and valid_cipher_count(row.get("ContentLength"))
        and row["ContentLength"] > 0
        and isinstance(row.get("ETag"), str)
        and bool(row["ETag"].strip())
    )


def read_s3_version(
    recover, scope, key, version, object_key, *, download=None, listing_etag=None
):
    obj = [*scope, "--key", key]
    if version:
        obj.extend(["--version-id", version])
    head = recover("s3api", "head-object", *obj)
    if listing_etag is not None and head["ETag"] != listing_etag:
        raise VerificationError("S3 object ETag differs from the version listing")
    if not valid_s3_object(head):
        raise VerificationError("expected a nonempty S3 object with an ETag")
    if (
        head.get("ServerSideEncryption") not in S3_KMS_ALGORITHMS
        or head.get("SSEKMSKeyId") != object_key
    ):
        raise VerificationError("unexpected object KMS key or algorithm")
    pinned = head.get("VersionId")
    if version and pinned != version:
        raise VerificationError("S3 returned a different object version")
    if not version and pinned is not None:
        obj.extend(["--version-id", pinned])
    # HEAD can succeed without decrypt access. Read either the probe byte
    # or the exact immutable archive into private recovery staging.
    extra = ["--range", "bytes=0-0"] if download is None else []
    if download is None:
        output_path, size = os.devnull, 1
        content_range = f"bytes 0-0/{head['ContentLength']}"
    else:
        output_path, size = download
        content_range = None
        if head["ContentLength"] != size:
            raise VerificationError("retained archive size differs from the inventory")
    result = recover(
        "s3api",
        "get-object",
        *obj,
        *extra,
        "--if-match",
        head["ETag"],
        str(output_path),
    )
    if (
        not valid_s3_object(result)
        or result["ContentLength"] != size
        or result.get("ContentRange") != content_range
        or result.get("VersionId") != pinned
        or result["ETag"] != head["ETag"]
        or result.get("SSEKMSKeyId") != object_key
        or result.get("ServerSideEncryption") != head["ServerSideEncryption"]
    ):
        raise VerificationError("object changed or recovery read failed verification")
    return {
        "object_key": key,
        "version": pinned,
        "etag": head["ETag"],
        "object_key_arn": object_key,
        "verified_recovery_bytes": size,
        **({"object_encryption": head["ServerSideEncryption"]} if download else {}),
    }


def recovery_identity(recover, role_id):
    identity = recover("sts", "get-caller-identity")
    if role_id is not None:
        principal_id, _, session = identity["UserId"].partition(":")
        arn = identity["Arn"].split(":", 5)
        if (
            principal_id != role_id
            or not session
            or len(arn) != 6
            or arn[0] != "arn"
            or arn[2:5] != ["sts", "", identity["Account"]]
            or not arn[5].startswith("assumed-role/")
            or not arn[5].endswith("/" + session)
        ):
            raise VerificationError(
                "recovery credentials do not match the expected IAM role"
            )
    return identity


def confirm_recovery_identity(recover, identity):
    confirmed = recover("sts", "get-caller-identity")
    if any(
        confirmed[field] != identity[field] for field in ("Arn", "Account", "UserId")
    ):
        raise VerificationError("recovery identity changed during verification")


def archive_ciphers(protection, *, require_envelope):
    suites = authenticated_suites(protection, require_envelope=require_envelope)
    if suites is None:
        raise VerificationError("unrecognized authenticated archive cipher")
    return suites


def verify_s3_recovery(
    audit,
    recover,
    bucket,
    owner,
    key,
    version,
    bucket_key,
    object_key,
    *,
    role_id=None,
    download=None,
):
    identity = recovery_identity(recover, role_id)

    report = verify_object(
        audit,
        recover,
        bucket,
        owner,
        key,
        version,
        bucket_key,
        object_key,
        download=download,
    )
    report["recovery_principal"] = identity["Arn"]
    if role_id is not None:
        confirm_recovery_identity(recover, identity)
        report["recovery_role_id"] = role_id
    return report


def confirm_s3_version(recover, scope, key, version, size, etag, kms_key, algorithm):
    head = recover(
        "s3api", "head-object", *scope, "--key", key, "--version-id", version
    )
    if (
        not valid_s3_object(head)
        or head["VersionId"] != version
        or head["ContentLength"] != size
        or head["ETag"] != etag
        or head.get("SSEKMSKeyId") != kms_key
        or head.get("ServerSideEncryption") != algorithm
    ):
        raise VerificationError("S3 object changed during recovery")


def confirm_s3_restore(audit, recover, args, report):
    scope = ["--bucket", args.bucket, "--expected-bucket-owner", args.bucket_owner]
    verify_bucket_key(audit, scope, args.bucket_key_arn)
    confirm_s3_version(
        recover,
        scope,
        args.object_key,
        args.version_id,
        args.archive_size,
        report["etag"],
        args.object_key_arn,
        report["object_encryption"],
    )


def verify_s3_lite_restore(audit, recover, args):
    return verify_s3_restore(audit, recover, args, managed=False)


def verify_s3_managed_restore(audit, recover, args):
    return verify_s3_restore(audit, recover, args, managed=True)


def verify_s3_restore(audit, recover, args, *, managed):
    s3_version_ref("", args.object_key, args.version_id)
    recovery = ArchiveRecovery(args, managed=managed)
    args = recovery.args
    identity = recovery_identity(recover, args.recovery_role_id)

    def fetch(archive):
        report = verify_object(
            audit,
            recover,
            args.bucket,
            args.bucket_owner,
            args.object_key,
            args.version_id,
            args.bucket_key_arn,
            args.object_key_arn,
            download=(archive, args.archive_size),
        )

        return {
            **report,
            "region": args.region,
            "recovery_principal": identity["Arn"],
            "recovery_role_id": args.recovery_role_id,
        }

    def confirm_provider(report):
        confirm_s3_restore(audit, recover, args, report)
        confirm_recovery_identity(recover, identity)

    prefix = "antfly-s3-managed-restore-" if managed else "antfly-s3-restore-"
    return recovery.restore_download(prefix, fetch, confirm_provider)


def list_s3_retirement_versions(audit, scope, bucket, prefix):
    # An unfinished upload can retain encrypted parts without a version ID.
    # Request a raw first page so an empty result must explicitly prove it is
    # complete. Any further page or upload already precludes clearance.
    pending = audit(
        "s3api", "list-multipart-uploads", *scope, "--prefix", prefix, "--no-paginate"
    )
    if (
        not isinstance(pending, dict)
        or pending.get("Bucket") != bucket
        or pending.get("Prefix") != prefix
        or pending.get("IsTruncated") is not False
        or pending.get("Uploads", []) != []
        or pending.get("CommonPrefixes", []) != []
        or any(
            pending.get(k) for k in ("NextToken", "NextKeyMarker", "NextUploadIdMarker")
        )
    ):
        raise VerificationError("cannot confirm S3 prefix is free of multipart uploads")

    # Leave AWS CLI pagination enabled. A limiting --max-items or a delimiter
    # would make a historical copy disappear from the result.
    listing = audit("s3api", "list-object-versions", *scope, "--prefix", prefix)
    # The CLI can omit page metadata in its aggregate response. When
    # present, require a complete listing of exactly the approved prefix.
    if (
        not isinstance(listing, dict)
        or listing.get("Name", bucket) != bucket
        or listing.get("Prefix", prefix) != prefix
        or listing.get("IsTruncated", False) is not False
        or listing.get("CommonPrefixes", []) != []
        or any(
            listing.get(field)
            for field in (
                "NextToken",
                "NextKeyMarker",
                "NextVersionIdMarker",
                "KeyMarker",
                "VersionIdMarker",
                "Delimiter",
            )
        )
    ):
        raise VerificationError("incomplete S3 version listing")
    versions = {}
    markers = {}
    for field, entries in (("Versions", versions), ("DeleteMarkers", markers)):
        rows = listing.get(field, [])
        if not isinstance(rows, list):
            raise VerificationError("invalid S3 version listing")
        for row in rows:
            ref = s3_version_ref(prefix, row["Key"], row["VersionId"])
            if ref in versions or ref in markers or type(row["IsLatest"]) is not bool:
                raise VerificationError("invalid or duplicate S3 version listing entry")
            entry = (row["IsLatest"],)
            if field == "Versions":
                size, etag = row["Size"], row["ETag"]
                if (
                    type(size) is not int
                    or size <= 0
                    or not isinstance(etag, str)
                    or not etag
                ):
                    raise VerificationError("invalid S3 version size or ETag")
                entry += size, etag
            entries[ref] = entry
    # The listing covers every version, including delete markers. Each
    # object has exactly one head, even when a deletion hides retained data.
    heads = set()
    keys = set()
    for entries in (versions, markers):
        for (key, _), entry in entries.items():
            keys.add(key)
            if entry[0]:
                if key in heads:
                    raise VerificationError("multiple latest S3 versions")
                heads.add(key)
    if heads != keys:
        raise VerificationError("missing latest S3 version")
    return versions, markers


def verify_s3_retirement(audit, recover, args, partial=None):
    args = copy_args(args)
    args.deadline = recovery_deadline(args)
    remaining_seconds(args.deadline)
    if not args.prefix.endswith("/") or args.timeout_seconds <= 0:
        raise VerificationError(
            "expected a dedicated S3 prefix ending in / and a positive timeout"
        )
    if (
        not (args.retiring_key or args.retiring_archive_cipher)
        or "" in args.retiring_key
    ):
        raise VerificationError("specify a key or archive cipher to retire")
    validate_s3_key(args.bucket_key_arn, args.region)
    source = PinnedInventory.load(args.inventory, s3_retirement_inventory, args)
    audit = guard_inventory_request(audit, source.pins)
    recover = guard_inventory_request(recover, source.pins)
    staging = scratch_identity(args.scratch_dir)
    observed = [*source.pins, staging]
    cli_pins = pin_recovery_cli(args)
    observed.extend(cli_pins)
    copies = source.document
    profiles = {}
    if args.managed_recovery_profiles is not None:
        profiles, profile_generation = load_recovery_profiles(
            args.managed_recovery_profiles,
            {"archive_keyring", "options", "operator_secret"},
        )
        observed.append(profile_generation)
    keyrings = {}
    if getattr(args, "keyring_profiles", None) is not None:
        keyrings, keyring_generation = load_recovery_profiles(
            args.keyring_profiles, {"keyring"}
        )
        observed.append(keyring_generation)
    # Pin each distinct authority before listing any version. A mount can
    # rotate while an earlier copy is downloading or before the first GET.
    authorities = {}
    for copy in copies.values():
        name = copy.get("recovery_profile")
        managed = copy.get("format") == "managed_afe"
        if (managed, name) in authorities:
            continue
        if managed:
            if name not in profiles:
                raise VerificationError("missing S3 managed archive recovery profile")
            profile = profiles[name]
            resolved, pins = archive_authority(profile["archive_keyring"], profile)
            pins.append(profile_generation)
        elif name is not None:
            if name not in keyrings:
                raise VerificationError("missing S3 archive keyring profile")
            resolved, pins = archive_authority(keyrings[name]["keyring"])
            pins.append(keyring_generation)
        else:
            if args.archive_keyring is None:
                raise VerificationError(
                    "missing S3 archive keyring for ordinary copies"
                )
            resolved, pins = archive_authority(args.archive_keyring)
        pins.extend(source.pins)
        observed.extend(pins)
        pins.extend(cli_pins)
        authorities[managed, name] = resolved, pins
    scope = ["--bucket", args.bucket, "--expected-bucket-owner", args.bucket_owner]
    targets = RetirementTargets(args.retiring_key)

    def snapshot():
        verify_bucket_key(audit, scope, args.bucket_key_arn)
        versioning = audit("s3api", "get-bucket-versioning", *scope)
        if not isinstance(versioning, dict) or versioning.get("Status") != "Enabled":
            raise VerificationError("S3 bucket versioning must be enabled")
        return list_s3_retirement_versions(audit, scope, args.bucket, args.prefix)

    versions, markers = snapshot()
    if versions.keys() != copies.keys():
        raise VerificationError(
            f"S3 inventory coverage differs from listing "
            f"({len(versions.keys() - copies.keys())} missing, "
            f"{len(copies.keys() - versions.keys())} absent from S3)"
        )
    identity = recovery_identity(recover, args.recovery_role_id)
    used, unresolved = targets.match_all(
        provider_dependencies(S3, (args.bucket_key_arn,), default=True)
    )
    if unresolved:
        raise VerificationError("unresolved S3 default key reference")
    default_in_use = bool(used)
    in_use = default_in_use
    results = []
    if not current_generations([staging]):
        raise VerificationError("S3 recovery scratch directory changed")
    with tempfile.TemporaryDirectory(
        prefix="antfly-s3-retirement-", dir=Path(args.scratch_dir).resolve()
    ) as directory:
        work = Path(directory)
        work_pin = scratch_identity(work, private=True)
        archive = work / "retained.afe"
        for (key, version), (_, size, etag) in sorted(versions.items()):
            if not current_generations([staging, work_pin]):
                raise VerificationError("S3 recovery scratch directory changed")
            antfly = recovery_cli(args, work)
            copy = copies[key, version]
            if size != copy["size_bytes"]:
                raise VerificationError(
                    "listed archive size differs from the inventory"
                )
            name = copy.get("recovery_profile")
            managed = copy.get("format") == "managed_afe"
            recovery_keyring, pins = authorities[managed, name]
            # The keyring or scratch mount may change between HEAD and GET.
            # Check only this version's authority, independent of fleet size.
            acquisition = (*pins, staging, work_pin)
            if not current_generations(acquisition):
                raise VerificationError(
                    "S3 recovery authority changed before acquisition"
                )
            observed_version = read_s3_version(
                guard_inventory_request(recover, acquisition),
                scope,
                key,
                version,
                copy["kms_key_arn"],
                download=(archive, size),
                listing_etag=etag,
            )
            if not current_generations(acquisition):
                raise VerificationError(
                    "S3 recovery authority changed during acquisition"
                )
            archive_generation = private_download(archive, size)
            protection = verify_recovery_archive(
                antfly, archive, recovery_keyring, size, copy["sha256"]
            )
            payload = protection.get("payload_format")
            if managed:
                if payload != "managed_embedded":
                    raise VerificationError(
                        "expected an authenticated managed S3 archive payload"
                    )
            elif payload == "managed_embedded":
                raise VerificationError(
                    "S3 managed archive requires a managed table inventory"
                )
            elif payload not in PLAIN_AFE_PAYLOADS:
                raise VerificationError(
                    "S3 retirement requires authenticated archive payload evidence"
                )
            wrapping_key = protection["wrapping_key_id"]
            suites = archive_ciphers(
                protection, require_envelope=bool(args.retiring_archive_cipher)
            )
            stream = protection.get("stream_id")
            if (
                not isinstance(stream, str)
                or not re.fullmatch("[0-9a-f]{32}", stream)
                or not isinstance(wrapping_key, str)
                or not wrapping_key
            ):
                raise VerificationError("unrecognized authenticated archive protection")
            managed_evidence = {}
            if managed:
                if not current_generations((*pins, staging, work_pin)):
                    raise VerificationError(
                        "S3 recovery authority changed before restore"
                    )
                try:
                    dependencies, recovery_sources = managed_dependencies(
                        copy,
                        work,
                        archive,
                        args.deadline,
                        dict(profiles[name], archive_keyring=recovery_keyring),
                    )
                except (
                    OSError,
                    ValueError,
                    KeyError,
                    TypeError,
                    subprocess.SubprocessError,
                ):
                    raise VerificationError(
                        "could not recover managed S3 archive"
                    ) from None
                observed.extend(recovery_sources)
                managed_evidence["managed_tables"] = dependencies
            evidence = {
                **copy,
                **managed_evidence,
                **descriptor_fields(protection),
                "payload_format": payload,
                "object_encryption": observed_version["object_encryption"],
                "wrapping_key_id": wrapping_key,
                **suites,
                "object_id": stream,
            }
            try:
                retained = s3_dependencies(evidence, bool(args.retiring_archive_cipher))
            except (ValueError, KeyError, TypeError) as exc:
                raise VerificationError(
                    "invalid S3 archive key or cipher evidence"
                ) from exc
            if not current_generations((*pins, staging, work_pin)):
                raise VerificationError(
                    "S3 recovery authority changed during verification"
                )
            if not current_generations([archive_generation]):
                raise VerificationError(
                    "downloaded S3 archive changed during verification"
                )
            archive.unlink()
            remaining_seconds(args.deadline)
            try:
                required_keys = sorted(targets.required_keys(retained.components))
            except ValueError as exc:
                raise VerificationError("unresolved S3 archive key reference") from exc
            uses_cipher = bool(set(args.retiring_archive_cipher) & retained.ciphers)
            in_use |= bool(required_keys) or uses_cipher
            results.append(
                {
                    **evidence,
                    "required_retiring_keys": required_keys,
                    "uses_retiring_archive_cipher": uses_cipher,
                }
            )

    report = {
        "status": "retirement_dependency" if in_use else "verified_clear",
        "bucket": args.bucket,
        "bucket_owner": args.bucket_owner,
        "prefix": args.prefix,
        "bucket_key_arn": args.bucket_key_arn,
        "bucket_default_uses_retiring_key": default_in_use,
        "recovery_principal": identity["Arn"],
        "recovery_role_id": args.recovery_role_id,
        "delete_marker_count": len(markers),
        "noncurrent_delete_markers": [
            {"object_key": key, "version_id": version}
            for (key, version), (latest,) in sorted(markers.items())
            if not latest
        ],
        "latest_versions": [
            {"object_key": key, "version_id": version, "delete_marker": deleted}
            for entries, deleted in ((versions, False), (markers, True))
            for (key, version), entry in sorted(entries.items())
            if entry[0]
        ],
        "inventory_sha256": source.sha256,
        "region": args.region,
        "retiring_keys": sorted(targets.keys),
        "retiring_archive_ciphers": sorted(set(args.retiring_archive_cipher)),
        "copies": results,
    }
    with confirm_inventory(report, partial, observed, "s3_confirmation_failed"):
        # The version listing does not include KMS keys or algorithms. Recheck
        # every version after recovery of the entire set, including those hidden
        # by delete markers. Keep the final listing after these calls so changes
        # to the set during confirmation also block retirement.
        for copy in results:
            remaining_seconds(args.deadline)
            key, version = copy["object_key"], copy["version_id"]
            _, size, etag = versions[key, version]
            confirm_s3_version(
                recover,
                scope,
                key,
                version,
                size,
                etag,
                copy["kms_key_arn"],
                copy["object_encryption"],
            )

        if snapshot() != (versions, markers):
            raise VerificationError("S3 version listing changed during verification")
    report["pending_multipart_uploads"] = 0
    confirm_recovery_identity(recover, identity)
    if not current_generations(observed):
        raise VerificationError(
            "S3 inventory or recovery credentials changed during verification"
        )
    remaining_seconds(args.deadline)
    return report


def verify_cloudtrail_tls(event, label, tls_policy):
    tls = event.get("tlsDetails") or {}
    group = tls.get("keyExchange")
    if (
        tls.get("tlsVersion") != "TLSv1.3"
        or not isinstance(group, str)
        or group not in HYBRID_GROUPS[tls_policy]
    ):
        raise VerificationError(f"{label} did not negotiate the required hybrid TLS")
    return {"tls_version": tls["tlsVersion"], "key_exchange": group}


def verify_s3_tls(
    records,
    region,
    bucket,
    key,
    writer,
    recovery,
    tls_policy,
    *,
    multipart=None,
    recovery_version=None,
):
    if recovery_version in ("", "null"):
        raise VerificationError("expected a non-null S3 recovery version ID")
    event_ids = {writer[0], recovery[0]}
    if len(event_ids) != 2:
        raise VerificationError("expected separate S3 write and read event IDs")
    if multipart is not None:
        upload_id, part_count = multipart
        if not upload_id or not 1 <= part_count <= 10_000:
            raise VerificationError("expected an upload ID and 1 to 10000 parts")
    selected = {}
    part_ids = set()
    additional_attempts = {}
    # Drill keys are unique. Include all observed transfers by the named
    # principals, even failed attempts, retries and parallel range reads.
    principals = {
        "PutObject": writer[1],
        "CreateMultipartUpload": writer[1],
        "CompleteMultipartUpload": writer[1],
        "UploadPart": writer[1],
        "GetObject": recovery[1],
    }
    for event in records:
        event_id = event.get("eventID")
        parameters = event.get("requestParameters") or {}
        operation = event.get("eventName")
        is_s3 = event.get("eventSource") == "s3.amazonaws.com"
        same_object = (
            is_s3
            and parameters.get("bucketName") == bucket
            and parameters.get("key") == key
        )
        is_part_operation = is_s3 and operation in ("UploadPart", "UploadPartCopy")
        is_part = (
            multipart is not None
            and is_part_operation
            and parameters.get("uploadId") == upload_id
        )
        is_scoped_part = is_part_operation and same_object
        principal = (event.get("userIdentity") or {}).get("arn")
        if is_scoped_part and not parameters.get("uploadId"):
            raise VerificationError("S3 upload part is missing its upload ID")
        if same_object and operation == "UploadPartCopy" and principal == writer[1]:
            raise VerificationError("expected direct S3 call, not a part copy")
        if (
            same_object
            and not is_part
            and operation in principals
            and principal == principals[operation]
            and event_id not in event_ids
        ):
            if not isinstance(event_id, str) or not event_id:
                raise VerificationError("missing S3 transfer event ID")
            if operation == "CompleteMultipartUpload" and not parameters.get(
                "uploadId"
            ):
                raise VerificationError("S3 completion is missing its upload ID")
            # A restarted upload may have a different ID. Verify its TLS, but
            # never credit its parts to the selected successful completion.
            additional_attempts[event_id] = operation
        if is_part:
            if not isinstance(event_id, str) or not event_id or event_id in event_ids:
                raise VerificationError("expected a separate S3 upload part event ID")
            part_ids.add(event_id)
        if (
            event_id in event_ids
            or is_part
            or is_scoped_part
            or event_id in part_ids
            or event_id in additional_attempts
        ):
            if event_id in selected and selected[event_id] != event:
                raise VerificationError(
                    "conflicting CloudTrail records for an S3 event ID"
                )
            selected[event_id] = event

    def verify_event(operation, event_id, principal, *, allow_failed_attempt=False):
        label = f"S3 {operation} event"
        if event_id not in selected:
            raise VerificationError(f"missing CloudTrail record for {label}")
        event = selected[event_id]
        identity = event.get("userIdentity") or {}
        parameters = event.get("requestParameters") or {}
        if (
            event.get("eventSource") != "s3.amazonaws.com"
            or event.get("eventName") != operation
            or event.get("awsRegion") != region
            or event.get("eventType") != "AwsApiCall"
            or event.get("eventCategory") != "Data"
            or (
                not allow_failed_attempt
                and ("errorCode" in event or "errorMessage" in event)
            )
            or identity.get("arn") != principal
            or "invokedBy" in identity
            or parameters.get("bucketName") != bucket
            or parameters.get("key") != key
        ):
            raise VerificationError(f"{label} differs from the expected direct S3 call")
        result = {
            "event_id": event_id,
            "principal": principal,
            **verify_cloudtrail_tls(event, label, tls_policy),
        }
        if operation == "GetObject" and recovery_version is not None:
            if parameters.get("versionId") != recovery_version:
                raise VerificationError(
                    "S3 recovery read did not request the expected version"
                )
            result["version"] = recovery_version
        return result

    report = {
        "bucket": bucket,
        "write": verify_event(
            "PutObject" if multipart is None else "CompleteMultipartUpload", *writer
        ),
        "read": verify_event("GetObject", *recovery),
    }
    if additional_attempts:
        report["additional_attempts"] = []
        for event_id, operation in sorted(additional_attempts.items()):
            event = selected[event_id]
            report["additional_attempts"].append(
                {
                    "operation": operation,
                    "succeeded": "errorCode" not in event
                    and "errorMessage" not in event,
                    **verify_event(
                        operation,
                        event_id,
                        principals[operation],
                        allow_failed_attempt=True,
                    ),
                }
            )
    report["object_key"] = key
    if multipart is None:
        return report

    if selected[writer[0]]["requestParameters"].get("uploadId") != upload_id:
        raise VerificationError("S3 completion differs from the expected upload ID")
    completed_parts = set()
    part_reports = []
    for event_id in sorted(part_ids):
        event = selected[event_id]
        part_report = verify_event(
            "UploadPart", event_id, writer[1], allow_failed_attempt=True
        )
        part = event["requestParameters"].get("partNumber")
        if not re.fullmatch(r"[1-9][0-9]{0,4}", str(part)) or int(part) > part_count:
            raise VerificationError(
                "S3 upload part differs from the expected part range"
            )
        part_number = int(part)
        succeeded = "errorCode" not in event and "errorMessage" not in event
        if succeeded:
            completed_parts.add(part_number)
        part_reports.append(
            {"part_number": part_number, "succeeded": succeeded, **part_report}
        )
    if len(completed_parts) != part_count:
        raise VerificationError(
            "missing successful CloudTrail record for an S3 upload part"
        )
    report["parts"] = part_reports
    return report


def cloudtrail_records(paths):
    for path in paths:
        open_log = gzip.open if path.endswith(".gz") else open
        with open_log(path, "rt", encoding="utf-8") as log:
            yield from json.load(log)["Records"]


def verify_kms_tls(audit, region, key_arn, writer, recovery, tls_policy):
    def verify_event(operation, event_id, principal):
        label = f"KMS {operation} event"
        if not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", event_id):
            raise VerificationError(f"{label} requires a CloudTrail event ID")
        result = audit(
            "cloudtrail",
            "lookup-events",
            "--lookup-attributes",
            json.dumps([{"AttributeKey": "EventId", "AttributeValue": event_id}]),
            "--no-paginate",
        )
        events = result["Events"]
        if len(events) != 1 or result.get("NextToken"):
            raise VerificationError(f"expected one CloudTrail record for {label}")
        event = json.loads(events[0]["CloudTrailEvent"])
        identity = event.get("userIdentity") or {}
        resources = event.get("resources") or []
        if (
            events[0].get("EventId") != event_id
            or event.get("eventID") != event_id
            or event.get("eventSource") != "kms.amazonaws.com"
            or event.get("eventName") != operation
            or event.get("awsRegion") != region
            or event.get("eventType") != "AwsApiCall"
            or "errorCode" in event
            or "errorMessage" in event
            or identity.get("arn") != principal
            or "invokedBy" in identity
            or not any(resource.get("ARN") == key_arn for resource in resources)
        ):
            raise VerificationError(
                f"{label} differs from the expected direct KMS call"
            )

        parameters = event.get("requestParameters") or {}
        context = parameters.get("encryptionContext") or {}
        binding = context.get("antfly-envelope-v1")
        if (
            parameters.get("encryptionAlgorithm") != "SYMMETRIC_DEFAULT"
            or not isinstance(binding, str)
            or not re.fullmatch(r"[0-9a-f]{64}", binding)
        ):
            raise VerificationError(f"{label} lacks a valid Antfly envelope binding")
        return binding, {
            "event_id": event_id,
            "principal": principal,
            **verify_cloudtrail_tls(event, label, tls_policy),
        }

    wrapped, wrap = verify_event("Encrypt", *writer)
    unwrapped, unwrap = verify_event("Decrypt", *recovery)
    if wrapped != unwrapped:
        raise VerificationError("KMS events name different Antfly envelope bindings")
    return {"key_arn": key_arn, "wrap": wrap, "unwrap": unwrap}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--region", required=True)
    parser.add_argument(
        "--profile", help="AWS CLI audit profile (defaults to the ambient identity)"
    )
    modes = parser.add_subparsers(dest="mode", required=True)
    node = modes.add_parser(
        "ebs", help="inspect every EBS device attached to one running instance"
    )
    node.add_argument("--instance-id", required=True)
    node.add_argument(
        "--key-arn",
        action="append",
        required=True,
        help="permitted EBS KMS key ARN (repeatable)",
    )
    restore = modes.add_parser(
        "ebs-restore",
        help="check the snapshot that supplied an attached replacement volume",
    )
    for flag in (
        "instance-id",
        "volume-id",
        "volume-key-arn",
        "snapshot-id",
        "snapshot-owner",
        "snapshot-key-arn",
    ):
        restore.add_argument("--" + flag, required=True)
    ebs_retirement = modes.add_parser(
        "ebs-retirement",
        help="audit EBS volumes and owned snapshots in one account and Region",
    )
    ebs_retirement.add_argument("--account-id", required=True)
    ebs_retirement.add_argument("--inventory", required=True, type=Path)
    ebs_retirement.add_argument("--retiring-key", action="append", required=True)
    vault_retirement = modes.add_parser(
        "backup-vault-retirement",
        help="audit AWS Backup vaults and retained recovery points",
    )
    vault_retirement.add_argument("--account-id", required=True)
    vault_retirement.add_argument("--inventory", required=True, type=Path)
    vault_retirement.add_argument("--retiring-key", action="append", required=True)
    s3_scope = argparse.ArgumentParser(add_help=False)
    for flag in (
        "bucket",
        "bucket-owner",
        "object-key",
        "bucket-key-arn",
        "object-key-arn",
    ):
        s3_scope.add_argument("--" + flag, required=True)
    obj = modes.add_parser(
        "s3",
        parents=[s3_scope],
        help="inspect the bucket default and read a pinned object as the recovery operator",
    )
    recovery_credentials = obj.add_mutually_exclusive_group(required=True)
    recovery_credentials.add_argument(
        "--recovery-profile", help="AWS CLI recovery profile"
    )
    recovery_credentials.add_argument(
        "--ambient-recovery",
        action="store_true",
        help="use the recovery workload's ambient AWS credentials",
    )
    obj.add_argument(
        "--version-id",
        help="retained version to read (defaults to the current version)",
    )
    obj.add_argument(
        "--recovery-role-id",
        help="require the unique IAM RoleId of the recovery role before and after reading",
    )
    s3_restore = modes.add_parser(
        "s3-restore",
        parents=[s3_scope],
        help="recover an immutable portable archive to a protected Lite file using ambient AWS credentials",
    )
    for flag in (
        "version-id",
        "recovery-role-id",
        "antfly",
        "archive-keyring",
        "file-keyring",
        "scratch-dir",
        "archive-sha256",
        "document-key",
        "document-sha256",
    ):
        s3_restore.add_argument("--" + flag, required=True)
    s3_restore.add_argument("--archive-size", required=True, type=int)
    s3_restore.add_argument(
        "--timeout-seconds",
        type=int,
        default=900,
        help="Total time budget for provider checks, download and local recovery",
    )
    managed_restore = modes.add_parser(
        "s3-managed-restore",
        parents=[s3_scope],
        help="recover and read protected rows from one immutable managed archive using ambient AWS credentials",
    )
    for flag in (
        "version-id",
        "recovery-role-id",
        "antfly",
        "archive-keyring",
        "archive-sha256",
        "directory-keyring",
        "directory-owner",
        "managed-options",
        "managed-operator-secret",
        "checks",
        "scratch-dir",
    ):
        managed_restore.add_argument("--" + flag, required=True)
    managed_restore.add_argument("--archive-size", required=True, type=int)
    managed_restore.add_argument(
        "--timeout-seconds",
        type=int,
        default=900,
        help="Total time budget for provider checks, download and local recovery",
    )
    retirement = modes.add_parser(
        "s3-retirement",
        help="audit every retained AFE version in a dedicated S3 prefix for retirement dependencies",
    )
    for flag in (
        "bucket",
        "bucket-owner",
        "prefix",
        "bucket-key-arn",
        "inventory",
        "recovery-role-id",
        "antfly",
        "scratch-dir",
    ):
        retirement.add_argument("--" + flag, required=True)
    retirement.add_argument("--archive-keyring")
    retirement.add_argument(
        "--keyring-profiles",
        type=Path,
        help="Trusted JSON map of named keyrings for ordinary AFE versions",
    )
    retirement.add_argument("--managed-recovery-profiles", type=Path)
    retirement.add_argument("--retiring-key", action="append", default=[])
    retirement.add_argument(
        "--retiring-archive-cipher",
        choices=ARCHIVE_CIPHERS,
        action="append",
        default=[],
    )
    for mode in (retirement, ebs_retirement, vault_retirement):
        mode.add_argument(
            "--timeout-seconds",
            type=int,
            default=900,
            help="Total audit budget including all retained copies and final inventory checks",
        )
    kms_tls = modes.add_parser(
        "kms-tls", help="verify hybrid TLS on one Antfly wrap and unwrap"
    )
    kms_tls.add_argument("--key-arn", required=True)
    s3_tls = modes.add_parser(
        "s3-tls", help="verify hybrid TLS on an S3 upload and recovery download"
    )
    s3_tls.add_argument("--bucket", required=True)
    s3_tls.add_argument("--object-key", required=True)
    s3_tls.add_argument(
        "--recovery-version-id",
        help="require all matching GetObject calls to select this retained version",
    )
    s3_tls.add_argument("--upload-id", help="S3 multipart upload ID")
    s3_tls.add_argument(
        "--part-count",
        type=int,
        help="expected number of parts in an Antfly multipart upload",
    )
    s3_tls.add_argument(
        "--cloudtrail-log",
        action="append",
        required=True,
        help="CloudTrail data logs for the fresh drill key, including retries and range reads (.json or .json.gz, repeatable)",
    )
    for mode in (kms_tls, s3_tls):
        for flag in (
            "writer-event-id",
            "writer-principal",
            "recovery-event-id",
            "recovery-principal",
        ):
            mode.add_argument("--" + flag, required=True)
        mode.add_argument(
            "--tls-policy", choices=tuple(HYBRID_GROUPS), default="require_hybrid"
        )
    args = parser.parse_args(argv)

    def audit(*operation):
        return aws(args.region, args.profile, *operation)

    retirement_mode = args.mode in (
        "backup-vault-retirement",
        "ebs-retirement",
        "s3-retirement",
    )
    restore_mode = args.mode in ("s3-restore", "s3-managed-restore")
    partial = {}
    started_at = audit_timestamp() if retirement_mode or restore_mode else None
    try:
        if retirement_mode or restore_mode:
            if args.timeout_seconds <= 0:
                raise VerificationError("expected a positive recovery timeout")
            args.deadline = time.monotonic() + args.timeout_seconds
            audit = bounded_request(
                aws,
                args.region,
                args.profile,
                args.deadline,
                limit=None if args.mode == "s3-retirement" else 90,
            )
        if args.mode == "ebs":
            report = verify_node(audit, args.instance_id, set(args.key_arn))
        elif args.mode == "ebs-restore":
            report = verify_restored_volume(
                audit,
                args.instance_id,
                args.volume_id,
                args.volume_key_arn,
                args.snapshot_id,
                args.snapshot_owner,
                args.snapshot_key_arn,
            )
        elif args.mode == "ebs-retirement":
            report = verify_ebs_retirement(audit, args, partial)
        elif args.mode == "backup-vault-retirement":
            report = verify_backup_vault_retirement(audit, args, partial)
        elif args.mode in ("s3-restore", "s3-managed-restore", "s3-retirement"):
            recover = bounded_request(aws, args.region, None, args.deadline)
            if args.mode == "s3-retirement":
                report = verify_s3_retirement(audit, recover, args, partial)
            elif args.mode == "s3-managed-restore":
                report = verify_s3_managed_restore(audit, recover, args)
            else:
                report = verify_s3_lite_restore(audit, recover, args)
        elif args.mode == "kms-tls":
            report = verify_kms_tls(
                audit,
                args.region,
                args.key_arn,
                (args.writer_event_id, args.writer_principal),
                (args.recovery_event_id, args.recovery_principal),
                args.tls_policy,
            )
        elif args.mode == "s3-tls":
            if (args.upload_id is None) != (args.part_count is None):
                raise VerificationError("provide both --upload-id and --part-count")
            multipart = (
                None if args.upload_id is None else (args.upload_id, args.part_count)
            )
            report = verify_s3_tls(
                cloudtrail_records(args.cloudtrail_log),
                args.region,
                args.bucket,
                args.object_key,
                (args.writer_event_id, args.writer_principal),
                (args.recovery_event_id, args.recovery_principal),
                args.tls_policy,
                multipart=multipart,
                recovery_version=args.recovery_version_id,
            )
        else:

            def recover(*operation):
                return aws(args.region, args.recovery_profile, *operation)

            report = verify_s3_recovery(
                audit,
                recover,
                args.bucket,
                args.bucket_owner,
                args.object_key,
                args.version_id,
                args.bucket_key_arn,
                args.object_key_arn,
                role_id=args.recovery_role_id,
            )
        if retirement_mode or restore_mode:
            remaining_seconds(args.deadline)
    except (
        VerificationError,
        KeyError,
        TypeError,
        ValueError,
        OSError,
        subprocess.TimeoutExpired,
    ) as error:
        if (restore_mode or retirement_mode) and not isinstance(
            error, VerificationError
        ):
            # Subprocess errors can include private document keys and paths.
            error = "recovery evidence unavailable or invalid"
        print(f"Storage encryption verification failed ({error})", file=sys.stderr)
        if retirement_mode:
            if partial:
                partial.update(
                    audit=args.mode,
                    started_at=started_at,
                    completed_at=audit_timestamp(),
                )
            print(json.dumps(partial or {"status": "unverified"}, sort_keys=True))
            return 2
        return 1
    if restore_mode:
        report["status"] = "verified"
    if retirement_mode or restore_mode:
        report.update(
            audit=args.mode, started_at=started_at, completed_at=audit_timestamp()
        )
    print(json.dumps(report, sort_keys=True))
    return int(retirement_mode and report["status"] == "retirement_dependency")


if __name__ == "__main__":
    raise SystemExit(main())
