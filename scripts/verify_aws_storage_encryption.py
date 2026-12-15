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
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from recovery.key_dependency import descriptor_fields
from backup_recovery_drill import (
    VerificationError,
    inspect_destination,
    lite_archive_evidence,
    recovery_keyrings,
    recovery_cli,
    restore_lite_document,
    verify_recovery_archive,
)
from verify_retained_backup_keys import (
    ARCHIVE_CIPHERS,
    archive_ciphers as authenticated_suites,
    PLAIN_AFE_PAYLOADS,
    audit_timestamp,
    current_generations,
    load_recovery_profiles,
    managed_dependencies,
    managed_table_inventory,
    recovery_generation,
    s3_dependencies,
    unique_fields,
)


HYBRID_GROUPS = {
    "require_hybrid": {"X25519MLKEM768", "SecP384r1MLKEM1024"},
    "require_mlkem1024": {"SecP384r1MLKEM1024"},
}


def aws(region, profile, service, operation, *arguments, timeout=90):
    command = ["aws", "--region", region, "--output", "json", "--no-cli-pager"]
    if profile:
        command.extend(["--profile", profile])
    result = subprocess.run(
        [*command, service, operation, *arguments],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=timeout,
        check=False,
    )
    if result.returncode:
        raise VerificationError(f"AWS {service} {operation} failed")
    return json.loads(result.stdout)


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


S3_KMS_ALGORITHMS = {"aws:kms", "aws:kms:dsse"}
KMS_KEY_ARN = re.compile(r"arn:[^:]+:kms:[^:]+:[0-9]{12}:key/[^/\s]+")


def complete_aws_listing(report, *fields):
    if not isinstance(report, dict) or any(
        report.get(name) for name in ("NextToken", "nextToken", "IsTruncated")
    ):
        raise VerificationError("incomplete AWS inventory listing")
    present = [field for field in fields if field in report]
    if len(present) != 1 or not isinstance(report[present[0]], list):
        raise VerificationError("invalid AWS inventory listing")
    return report[present[0]]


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


def verify_ebs_retirement(request, args):
    if not re.fullmatch(r"[0-9]{12}", args.account_id) or any(
        not KMS_KEY_ARN.fullmatch(key) for key in args.retiring_key
    ):
        raise VerificationError(
            "expected a 12-digit account ID and immutable retiring KMS key ARNs"
        )

    observed = recovery_generation(Path(args.inventory).absolute())
    raw = observed[0].read_bytes()
    expected = ebs_retirement_inventory(raw, args.account_id, args.region)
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
            lambda row: [
                entry["KmsKeyId"] for entry in row.get("AssociatedKmsKeys", [])
            ],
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
        return (
            volumes,
            snapshots,
            ebs_default_key(request, args.account_id, args.region),
        )

    volumes, snapshots, default = snapshot()
    if (volumes, snapshots) != expected:
        raise VerificationError(
            "EBS inventory differs from observed volumes or snapshots"
        )
    if snapshot() != (volumes, snapshots, default):
        raise VerificationError(
            "EBS resources or the default key changed during verification"
        )
    confirmed = request("sts", "get-caller-identity")
    if any(
        confirmed[field] != identity[field] for field in ("Account", "Arn", "UserId")
    ) or not current_generations([observed]):
        raise VerificationError(
            "EBS inventory or audit identity changed during verification"
        )

    def report(entries, id_field):
        return [
            {
                id_field: resource_id,
                "kms_key_arn": key,
                "associated_kms_key_arns": list(associated),
                "required_retiring_keys": sorted(
                    retiring.intersection((key, *associated))
                ),
            }
            for resource_id, (key, associated) in sorted(entries.items())
        ]

    volume_report = report(volumes, "volume_id")
    snapshot_report = report(snapshots, "snapshot_id")
    default_in_use = default[1] in retiring
    in_use = default_in_use or any(
        entry["required_retiring_keys"] for entry in (*volume_report, *snapshot_report)
    )
    return {
        "status": "retirement_dependency" if in_use else "verified_clear",
        "account_id": args.account_id,
        "region": args.region,
        "audit_principal": identity["Arn"],
        "inventory_sha256": hashlib.sha256(raw).hexdigest(),
        "retiring_keys": sorted(retiring),
        "ebs_default_key_reference": default[0],
        "ebs_default_kms_key_arn": default[1],
        "ebs_default_uses_retiring_key": default_in_use,
        "volumes": volume_report,
        "snapshots": snapshot_report,
    }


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
                or status
                not in ("COMPLETED", "AVAILABLE", "PARTIAL", "EXPIRED", "STOPPED")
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
    if any(
        point["parent_recovery_point_arn"] is not None
        and point["parent_recovery_point_arn"] not in verified_parents
        for point in points.values()
    ):
        raise VerificationError("recovery point is missing its composite parent")
    return points


def verify_backup_vault_retirement(request, args):
    if not re.fullmatch(r"[0-9]{12}", args.account_id) or any(
        not KMS_KEY_ARN.fullmatch(key) for key in args.retiring_key
    ):
        raise VerificationError(
            "expected a 12-digit account ID and immutable retiring KMS key ARNs"
        )
    observed = recovery_generation(Path(args.inventory).absolute())
    raw = observed[0].read_bytes()
    expected = backup_vault_inventory(raw, args.account_id, args.region)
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
    if capture() != vaults:
        raise VerificationError(
            "backup vaults or recovery points changed during verification"
        )
    confirmed = request("sts", "get-caller-identity")
    if any(
        confirmed[field] != identity[field] for field in ("Account", "Arn", "UserId")
    ) or not current_generations([observed]):
        raise VerificationError(
            "backup vault inventory or audit identity changed during verification"
        )

    retiring = set(args.retiring_key)
    reports = []
    in_use = False
    for arn, vault in sorted(vaults.items()):
        points = []
        for point_arn, point in sorted(vault["recovery_points"].items()):
            matched = sorted(retiring.intersection((point["kms_key_arn"],)))
            in_use |= bool(matched)
            points.append(
                {
                    **point,
                    "recovery_point_arn": point_arn,
                    "required_retiring_keys": matched,
                }
            )
        matched = sorted(retiring.intersection((vault["kms_key_arn"],)))
        in_use |= bool(matched)
        reports.append(
            {
                **vault,
                "vault_arn": arn,
                "recovery_points": points,
                "required_retiring_keys": matched,
            }
        )
    return {
        "status": "retirement_dependency" if in_use else "verified_clear",
        "account_id": args.account_id,
        "region": args.region,
        "audit_principal": identity["Arn"],
        "inventory_sha256": hashlib.sha256(raw).hexdigest(),
        "retiring_keys": sorted(retiring),
        "vaults": reports,
    }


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


def read_s3_version(
    recover, scope, key, version, object_key, *, download=None, listing_etag=None
):
    obj = [*scope, "--key", key]
    if version:
        obj.extend(["--version-id", version])
    head = recover("s3api", "head-object", *obj)
    if listing_etag is not None and head["ETag"] != listing_etag:
        raise VerificationError("S3 object ETag differs from the version listing")
    if head["ContentLength"] < 1:
        raise VerificationError("select a nonempty object to verify decrypt access")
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
        result["ContentLength"] != size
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


def confirm_s3_restore(audit, recover, args, report):
    scope = ["--bucket", args.bucket, "--expected-bucket-owner", args.bucket_owner]
    verify_bucket_key(audit, scope, args.bucket_key_arn)
    head = recover(
        "s3api",
        "head-object",
        *scope,
        "--key",
        args.object_key,
        "--version-id",
        args.version_id,
    )
    if (
        head["VersionId"] != args.version_id
        or head["ContentLength"] != args.archive_size
        or head["ETag"] != report["etag"]
        or head.get("SSEKMSKeyId") != args.object_key_arn
        or head.get("ServerSideEncryption") != report["object_encryption"]
    ):
        raise VerificationError("S3 object changed during recovery")


def verify_s3_lite_restore(audit, recover, args):
    if args.version_id in ("", "null"):
        raise VerificationError("expected a non-null S3 recovery version ID")
    if args.archive_size <= 0 or args.timeout_seconds <= 0:
        raise VerificationError("archive size and timeout must be positive")
    for digest in (args.archive_sha256, args.document_sha256):
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise VerificationError("expected lowercase SHA-256 digests")

    archive_keyring, file_keyring, observed = recovery_keyrings(
        args.archive_keyring, args.file_keyring
    )
    identity = recovery_identity(recover, args.recovery_role_id)
    with tempfile.TemporaryDirectory(
        prefix="antfly-s3-restore-", dir=Path(args.scratch_dir).resolve()
    ) as directory:
        work = Path(directory)
        archive = work / "retained.afe"
        destination = work / "recovered.aflite"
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
        observed.append(recovery_generation(archive))

        antfly = recovery_cli(args, work)
        protection = verify_recovery_archive(
            antfly, archive, archive_keyring, args.archive_size, args.archive_sha256
        )
        archive_report = lite_archive_evidence(protection)
        restore_lite_document(
            antfly,
            archive,
            archive_keyring,
            destination,
            file_keyring,
            args.document_key,
            args.document_sha256,
        )
        observed.append(recovery_generation(destination))
        file_protection = inspect_destination(antfly, destination, file_keyring)
        confirm_s3_restore(audit, recover, args, report)
        confirm_recovery_identity(recover, identity)
        if not current_generations(observed):
            raise VerificationError(
                "archive or keyrings changed, or recovery destination replaced during verification"
            )
        report["region"] = args.region
        report["recovery_principal"] = identity["Arn"]
        report["recovery_role_id"] = args.recovery_role_id
        report["archive"] = archive_report
        report["lite_restore"] = {
            "document_sha256": args.document_sha256,
            "file_key_required": True,
            "file_protection": file_protection,
        }
        return report


def load_managed_recovery_checks(path, observed):
    source = recovery_generation(path)
    observed.append(source)
    raw = path.read_bytes()
    config = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(config, dict)
        or not {"version", "tables", "probes"}
        <= config.keys()
        <= {"version", "tables", "ordinary_tables", "probes"}
        or type(config["version"]) is not int
        or config["version"] != 1
        or not isinstance(config["probes"], list)
    ):
        raise VerificationError("invalid managed recovery checks")
    tables, _ = managed_table_inventory(config)
    covered = set()
    required = {
        "table",
        "key",
        "proof_file",
        "public_sha256",
        "decrypted_json_sha256",
        "private_columns_sha256",
    }
    for probe in config["probes"]:
        if (
            not isinstance(probe, dict)
            or probe.keys() != required
            or probe["table"] not in tables
            or any(
                not isinstance(probe[field], str) or not probe[field]
                for field in ("key", "proof_file")
            )
            or any(
                not isinstance(probe[field], str)
                or not re.fullmatch(r"[0-9a-f]{64}", probe[field])
                for field in ("public_sha256", "decrypted_json_sha256")
            )
        ):
            raise VerificationError("invalid managed recovery probe")
        columns = probe["private_columns_sha256"]
        if columns is not None and (
            not isinstance(columns, dict)
            or not columns
            or any(
                not name
                or not isinstance(digest, str)
                or not re.fullmatch(r"[0-9a-f]{64}", digest)
                for name, digest in columns.items()
            )
        ):
            raise VerificationError("invalid protected column digests")
        identity = (probe["table"], probe["key"], probe["proof_file"])
        if identity in covered:
            raise VerificationError("duplicate managed recovery probe")
        covered.add(identity)
        proof = path.parent / probe["proof_file"]
        observed.append(recovery_generation(proof))
        probe["proof_file"] = str(proof)
    if {table for table, _, _ in covered} != set(tables):
        raise VerificationError("expected a recovery probe for each managed table")
    return config, hashlib.sha256(raw).hexdigest()


def verify_s3_managed_restore(audit, recover, args):
    s3_version_ref("", args.object_key, args.version_id)
    if (
        args.archive_size <= 0
        or args.timeout_seconds <= 0
        or not re.fullmatch(r"[0-9a-f]{64}", args.archive_sha256)
    ):
        raise VerificationError(
            "expected positive recovery limits and a lowercase archive digest"
        )
    archive_keyring, directory_keyring, observed = recovery_keyrings(
        args.archive_keyring, args.directory_keyring
    )
    config, checks_sha256 = load_managed_recovery_checks(
        Path(args.checks).absolute(), observed
    )
    profile = {
        "archive_keyring": archive_keyring,
        "options": args.managed_options,
        "operator_secret": args.managed_operator_secret,
    }
    checks = {
        "mount": {
            "directory_keyring": str(directory_keyring),
            "directory_owner": args.directory_owner,
        },
        "probes": config["probes"],
    }
    identity = recovery_identity(recover, args.recovery_role_id)
    with tempfile.TemporaryDirectory(
        prefix="antfly-s3-managed-restore-", dir=Path(args.scratch_dir).resolve()
    ) as directory:
        work = Path(directory)
        archive = work / "retained.afe"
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
        observed.append(recovery_generation(archive))
        deadline = time.monotonic() + args.timeout_seconds
        protection = verify_recovery_archive(
            recovery_cli(args, work),
            archive,
            archive_keyring,
            args.archive_size,
            args.archive_sha256,
        )
        suites = archive_ciphers(protection, require_envelope=True)
        if protection.get("payload_format") != "managed_embedded":
            raise VerificationError(
                "expected an authenticated managed S3 archive payload"
            )
        try:
            tables, recovery_sources = managed_dependencies(
                config, work, archive, deadline, profile, checks=checks
            )
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
            raise VerificationError(
                "could not verify protected rows in the retained archive"
            ) from None
        observed.extend(recovery_sources)
        confirm_s3_restore(audit, recover, args, report)
        confirm_recovery_identity(recover, identity)
        if not current_generations(observed):
            raise VerificationError(
                "archive, recovery checks or credentials changed during verification"
            )
        return {
            **report,
            "bucket": args.bucket,
            "bucket_owner": args.bucket_owner,
            "region": args.region,
            "recovery_principal": identity["Arn"],
            "recovery_role_id": args.recovery_role_id,
            "archive": {
                "sha256": protection["sha256"],
                **suites,
                "wrapping_key_id": protection["wrapping_key_id"],
            },
            "managed_restore": {
                "checks_sha256": checks_sha256,
                "verified_probe_count": len(config["probes"]),
                "tables": tables,
            },
        }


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


def list_s3_retirement_versions(audit, scope, prefix):
    # Leave AWS CLI pagination enabled. A limiting --max-items or a delimiter
    # would make a historical copy disappear from the result.
    listing = audit("s3api", "list-object-versions", *scope, "--prefix", prefix)
    if not isinstance(listing, dict) or any(
        listing.get(field)
        for field in (
            "NextToken",
            "NextKeyMarker",
            "NextVersionIdMarker",
            "IsTruncated",
            "CommonPrefixes",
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
    return versions, markers


def verify_s3_retirement(audit, recover, args):
    if not args.prefix.endswith("/") or args.timeout_seconds <= 0:
        raise VerificationError(
            "expected a dedicated S3 prefix ending in / and a positive timeout"
        )
    if (
        not (args.retiring_key or args.retiring_archive_cipher)
        or "" in args.retiring_key
    ):
        raise VerificationError("specify a key or archive cipher to retire")
    if not KMS_KEY_ARN.fullmatch(args.bucket_key_arn):
        raise VerificationError("specify the immutable default bucket KMS key ARN")
    observed = [recovery_generation(Path(args.inventory).absolute())]
    raw = observed[0][0].read_bytes()
    copies = s3_retirement_inventory(raw, args)
    profiles = {}
    if args.managed_recovery_profiles is not None:
        profiles, profile_generation = load_recovery_profiles(
            args.managed_recovery_profiles,
            {"archive_keyring", "options", "operator_secret"},
        )
        observed.append(profile_generation)
    if any(
        copy.get("format") == "managed_afe" and copy["recovery_profile"] not in profiles
        for copy in copies.values()
    ):
        raise VerificationError("missing S3 managed archive recovery profile")
    scope = ["--bucket", args.bucket, "--expected-bucket-owner", args.bucket_owner]
    keyring = None
    if any(copy.get("format", "afe") == "afe" for copy in copies.values()):
        if args.archive_keyring is None:
            raise VerificationError("missing S3 archive keyring for ordinary copies")
        keyring = Path(args.archive_keyring).resolve(strict=True)
    retiring_keys = set(args.retiring_key)

    def snapshot():
        verify_bucket_key(audit, scope, args.bucket_key_arn)
        versioning = audit("s3api", "get-bucket-versioning", *scope)
        if not isinstance(versioning, dict) or versioning.get("Status") != "Enabled":
            raise VerificationError("S3 bucket versioning must be enabled")
        return list_s3_retirement_versions(audit, scope, args.prefix)

    versions, markers = snapshot()
    if versions.keys() != copies.keys():
        raise VerificationError(
            f"S3 inventory coverage differs from listing "
            f"({len(versions.keys() - copies.keys())} missing, "
            f"{len(copies.keys() - versions.keys())} absent from S3)"
        )
    identity = recovery_identity(recover, args.recovery_role_id)
    default_in_use = args.bucket_key_arn in retiring_keys
    in_use = default_in_use
    results = []
    with tempfile.TemporaryDirectory(
        prefix="antfly-s3-retirement-", dir=Path(args.scratch_dir).resolve()
    ) as directory:
        work = Path(directory)
        archive = work / "retained.afe"
        antfly = recovery_cli(args, work)
        for (key, version), (_, size, etag) in sorted(versions.items()):
            copy = copies[key, version]
            if size != copy["size_bytes"]:
                raise VerificationError(
                    "listed archive size differs from the inventory"
                )
            read_s3_version(
                recover,
                scope,
                key,
                version,
                copy["kms_key_arn"],
                download=(archive, size),
                listing_etag=etag,
            )
            managed = copy.get("format") == "managed_afe"
            profile = profiles[copy["recovery_profile"]] if managed else None
            recovery_keyring = profile["archive_keyring"] if managed else keyring
            observed.append(recovery_generation(recovery_keyring))
            archive_generation = recovery_generation(archive)
            deadline = time.monotonic() + args.timeout_seconds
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
                try:
                    dependencies, recovery_sources = managed_dependencies(
                        copy, work, archive, deadline, profile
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
            if not current_generations([archive_generation]):
                raise VerificationError(
                    "downloaded S3 archive changed during verification"
                )
            archive.unlink()
            required_keys = sorted(retiring_keys & retained.keys)
            uses_cipher = bool(set(args.retiring_archive_cipher) & retained.ciphers)
            in_use |= bool(required_keys) or uses_cipher
            results.append(
                {
                    **evidence,
                    "required_retiring_keys": required_keys,
                    "uses_retiring_archive_cipher": uses_cipher,
                }
            )

    if snapshot() != (versions, markers):
        raise VerificationError("S3 version listing changed during verification")
    confirm_recovery_identity(recover, identity)
    if not current_generations(observed):
        raise VerificationError(
            "S3 inventory or recovery credentials changed during verification"
        )
    return {
        "status": "retirement_dependency" if in_use else "verified_clear",
        "bucket": args.bucket,
        "bucket_owner": args.bucket_owner,
        "prefix": args.prefix,
        "bucket_key_arn": args.bucket_key_arn,
        "bucket_default_uses_retiring_key": default_in_use,
        "recovery_principal": identity["Arn"],
        "recovery_role_id": args.recovery_role_id,
        "delete_marker_count": len(markers),
        "inventory_sha256": hashlib.sha256(raw).hexdigest(),
        "region": args.region,
        "retiring_keys": sorted(retiring_keys),
        "retiring_archive_ciphers": sorted(set(args.retiring_archive_cipher)),
        "copies": results,
    }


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
    s3_restore.add_argument("--timeout-seconds", type=int, default=900)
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
    managed_restore.add_argument("--timeout-seconds", type=int, default=900)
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
    retirement.add_argument("--managed-recovery-profiles", type=Path)
    retirement.add_argument("--retiring-key", action="append", default=[])
    retirement.add_argument(
        "--retiring-archive-cipher",
        choices=ARCHIVE_CIPHERS,
        action="append",
        default=[],
    )
    retirement.add_argument("--timeout-seconds", type=int, default=900)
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
        timeout = args.timeout_seconds if args.mode == "s3-retirement" else 90
        return aws(args.region, args.profile, *operation, timeout=timeout)

    retirement_mode = args.mode in (
        "backup-vault-retirement",
        "ebs-retirement",
        "s3-retirement",
    )
    started_at = audit_timestamp() if retirement_mode else None
    try:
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
            report = verify_ebs_retirement(audit, args)
        elif args.mode == "backup-vault-retirement":
            report = verify_backup_vault_retirement(audit, args)
        elif args.mode in ("s3-restore", "s3-managed-restore", "s3-retirement"):

            def recover(*operation):
                return aws(args.region, None, *operation, timeout=args.timeout_seconds)

            verify = {
                "s3-restore": verify_s3_lite_restore,
                "s3-managed-restore": verify_s3_managed_restore,
                "s3-retirement": verify_s3_retirement,
            }[args.mode]
            report = verify(audit, recover, args)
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
    except (
        VerificationError,
        KeyError,
        TypeError,
        ValueError,
        OSError,
        subprocess.TimeoutExpired,
    ) as error:
        if args.mode in ("s3-restore", "s3-managed-restore") and not isinstance(
            error, VerificationError
        ):
            # Subprocess errors can include private document keys and paths.
            error = "recovery evidence unavailable or invalid"
        print(f"Storage encryption verification failed ({error})", file=sys.stderr)
        if retirement_mode:
            print(json.dumps({"status": "unverified"}))
            return 2
        return 1
    if retirement_mode:
        report.update(
            audit=args.mode, started_at=started_at, completed_at=audit_timestamp()
        )
    print(json.dumps(report, sort_keys=True))
    return int(retirement_mode and report["status"] == "retirement_dependency")


if __name__ == "__main__":
    raise SystemExit(main())
