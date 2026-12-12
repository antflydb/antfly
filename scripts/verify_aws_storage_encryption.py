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
from pathlib import Path


class VerificationError(Exception):
    pass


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
    defaults = audit("s3api", "get-bucket-encryption", *scope)
    rules = defaults["ServerSideEncryptionConfiguration"]["Rules"]
    algorithms = {"aws:kms", "aws:kms:dsse"}
    if len(rules) != 1:
        raise VerificationError("expected one bucket encryption rule")
    default = rules[0]["ApplyServerSideEncryptionByDefault"]
    if (
        default["SSEAlgorithm"] not in algorithms
        or default.get("KMSMasterKeyID") != bucket_key
    ):
        raise VerificationError("unexpected bucket default KMS key or algorithm")
    obj = [*scope, "--key", key]
    if version:
        obj.extend(["--version-id", version])
    head = recover("s3api", "head-object", *obj)
    if head["ContentLength"] < 1:
        raise VerificationError("select a nonempty object to verify decrypt access")
    if (
        head.get("ServerSideEncryption") not in algorithms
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
        "bucket": bucket,
        "bucket_owner": owner,
        "object_key": key,
        "version": pinned,
        "etag": head["ETag"],
        "bucket_key_arn": bucket_key,
        "object_key_arn": object_key,
        "verified_recovery_bytes": size,
    }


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
        confirmed = recover("sts", "get-caller-identity")
        if any(
            confirmed[field] != identity[field]
            for field in ("Arn", "Account", "UserId")
        ):
            raise VerificationError("recovery identity changed during verification")
        report["recovery_role_id"] = role_id
    return report


def verify_s3_lite_restore(audit, recover, args):
    if args.version_id in ("", "null"):
        raise VerificationError("expected a non-null S3 recovery version ID")
    if args.archive_size <= 0 or args.timeout_seconds <= 0:
        raise VerificationError("archive size and timeout must be positive")
    for digest in (args.archive_sha256, args.document_sha256):
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise VerificationError("expected lowercase SHA-256 digests")

    cli = Path(args.antfly).resolve()
    archive_keyring = Path(args.archive_keyring).resolve()
    file_keyring = Path(args.file_keyring).resolve()
    with tempfile.TemporaryDirectory(
        prefix="antfly-s3-restore-", dir=Path(args.scratch_dir).resolve()
    ) as directory:
        work = Path(directory)
        archive = work / "retained.afe"
        destination = work / "recovered.aflite"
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
            download=(archive, args.archive_size),
        )

        def antfly(*command):
            return subprocess.run(
                [str(cli), *map(str, command)],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                cwd=work,
                env={
                    **os.environ,
                    "TMPDIR": directory,
                    "TMP": directory,
                    "TEMP": directory,
                },
                timeout=args.timeout_seconds,
                check=False,
            )

        verified = antfly(
            "backup",
            "verify",
            "--input",
            archive,
            "--keyring",
            archive_keyring,
            "--max-input-bytes",
            args.archive_size,
        )
        if verified.returncode:
            raise VerificationError(
                "Antfly could not authenticate the retained archive"
            )
        protection = json.loads(verified.stdout)
        if (
            protection["format"] != "afe"
            or protection["size_bytes"] != args.archive_size
            or protection["sha256"] != args.archive_sha256
        ):
            raise VerificationError(
                "authenticated archive differs from the retained inventory"
            )
        lite = ("lite", "--file-keyring", file_keyring)
        restored = antfly(
            *lite,
            "restore",
            archive,
            "--out",
            destination,
            "--keyring",
            archive_keyring,
        )
        if restored.returncode:
            raise VerificationError(
                "Antfly could not restore the retained archive to Lite"
            )
        if not antfly("lite", "status", destination).returncode:
            raise VerificationError(
                "restored Lite database opened without its file keyring"
            )
        found = antfly(
            *lite, "lookup", destination, "--key", args.document_key, "--readonly"
        )
        if found.returncode:
            raise VerificationError("Antfly could not read the recovery document")
        row = json.loads(found.stdout)
        if row.get("found") is not True or row.get("_id") != args.document_key:
            raise VerificationError("recovery document was not found")
        document = json.dumps(
            row["_source"], sort_keys=True, separators=(",", ":"), ensure_ascii=True
        )
        if hashlib.sha256(document.encode("utf-8")).hexdigest() != args.document_sha256:
            raise VerificationError(
                "restored document differs from the expected digest"
            )
        report["archive"] = {
            "sha256": protection["sha256"],
            "cipher": protection["cipher"],
            "wrapping_key_id": protection["wrapping_key_id"],
        }
        report["lite_restore"] = {
            "document_sha256": args.document_sha256,
            "file_key_required": True,
        }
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
    for event in records:
        event_id = event.get("eventID")
        parameters = event.get("requestParameters") or {}
        is_part_operation = (
            multipart is not None
            and event.get("eventSource") == "s3.amazonaws.com"
            and event.get("eventName") in ("UploadPart", "UploadPartCopy")
        )
        is_part = is_part_operation and parameters.get("uploadId") == upload_id
        is_scoped_part = (
            is_part_operation
            and parameters.get("bucketName") == bucket
            and parameters.get("key") == key
        )
        if is_scoped_part and not parameters.get("uploadId"):
            raise VerificationError("S3 upload part is missing its upload ID")
        if is_part:
            if not isinstance(event_id, str) or not event_id or event_id in event_ids:
                raise VerificationError("expected a separate S3 upload part event ID")
            part_ids.add(event_id)
        if event_id in event_ids or is_part or is_scoped_part or event_id in part_ids:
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
        return {
            "event_id": event_id,
            "principal": principal,
            **verify_cloudtrail_tls(event, label, tls_policy),
        }

    report = {
        "bucket": bucket,
        "write": verify_event(
            "PutObject" if multipart is None else "CompleteMultipartUpload", *writer
        ),
        "read": verify_event("GetObject", *recovery),
    }
    if recovery_version is not None:
        parameters = selected[recovery[0]]["requestParameters"]
        if parameters.get("versionId") != recovery_version:
            raise VerificationError(
                "S3 recovery read did not request the expected version"
            )
        report["read"]["version"] = recovery_version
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
        help="require the GetObject event to select this retained object version",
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
        help="CloudTrail data event log (.json or .json.gz, repeatable)",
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
        elif args.mode == "s3-restore":

            def recover(*operation):
                return aws(args.region, None, *operation, timeout=args.timeout_seconds)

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
    except (
        VerificationError,
        KeyError,
        ValueError,
        OSError,
        subprocess.TimeoutExpired,
    ) as error:
        print(f"Storage encryption verification failed ({error})", file=sys.stderr)
        return 1
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
