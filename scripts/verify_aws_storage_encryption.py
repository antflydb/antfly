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

"""Verify AWS storage encryption on nodes, restored EBS volumes and retained S3 objects."""

import argparse
import json
import os
import subprocess
import sys


class VerificationError(Exception):
    pass


def aws(region, profile, service, operation, *arguments):
    command = ["aws", "--region", region, "--output", "json", "--no-cli-pager"]
    if profile:
        command.extend(["--profile", profile])
    result = subprocess.run(
        [*command, service, operation, *arguments],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=90,
        check=False,
    )
    if result.returncode:
        raise VerificationError(f"AWS {service} {operation} failed")
    return json.loads(result.stdout)


def verify_node(request, instance_id, allowed_keys):
    def attachments():
        reservations = request(
            "ec2", "describe-instances", "--instance-ids", instance_id
        )["Reservations"]
        instances = [instance for res in reservations for instance in res["Instances"]]
        if (
            len(instances) != 1
            or instances[0]["InstanceId"] != instance_id
            or instances[0]["State"]["Name"] != "running"
        ):
            raise VerificationError("expected a single running instance")
        volumes = {}
        for mapping in instances[0]["BlockDeviceMappings"]:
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
    actual = {entry["VolumeId"]: entry for entry in response["Volumes"]}
    if actual.keys() != expected.keys():
        raise VerificationError(
            "volume inventory differs from the instance attachments"
        )
    for volume_id, device in expected.items():
        volume = actual[volume_id]
        if (
            volume["State"] != "in-use"
            or volume["Encrypted"] is not True
            or volume.get("KmsKeyId") not in allowed_keys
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
    if attachments() != expected:
        raise VerificationError("instance attachments changed during verification")
    return {"instance_id": instance_id, "verified_ebs_volumes": sorted(expected)}


def verify_restored_volume(
    request, instance_id, volume_id, volume_key, snapshot_id, owner, snapshot_key
):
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
            item.get("InstanceId") == instance_id and item["State"] == "attached"
            for item in volume["Attachments"]
        )
    ):
        raise VerificationError(
            "replacement volume source, attachment or encryption differs"
        )
    return {
        "instance_id": instance_id,
        "volume_id": volume_id,
        "volume_key_arn": volume_key,
        "snapshot_id": snapshot_id,
        "snapshot_owner": owner,
        "snapshot_key_arn": snapshot_key,
    }


def verify_object(audit, recover, bucket, owner, key, version, bucket_key, object_key):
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
    # HEAD can succeed with no kms:Decrypt grant. Read one pinned byte through
    # the recovery profile and discard the body without printing or retaining it.
    result = recover(
        "s3api",
        "get-object",
        *obj,
        "--range",
        "bytes=0-0",
        "--if-match",
        head["ETag"],
        os.devnull,
    )
    if (
        result["ContentLength"] != 1
        or result["ContentRange"] != f"bytes 0-0/{head['ContentLength']}"
        or result.get("VersionId") != pinned
        or result["ETag"] != head["ETag"]
        or result.get("SSEKMSKeyId") != object_key
        or result.get("ServerSideEncryption") != head["ServerSideEncryption"]
    ):
        raise VerificationError("object changed or recovery read failed verification")
    return {"bucket": bucket, "version": pinned, "verified_recovery_bytes": 1}


def main():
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
    obj = modes.add_parser(
        "s3",
        help="inspect the bucket default and read a pinned object as the recovery operator",
    )
    for flag in (
        "bucket",
        "bucket-owner",
        "object-key",
        "bucket-key-arn",
        "object-key-arn",
        "recovery-profile",
    ):
        obj.add_argument("--" + flag, required=True)
    obj.add_argument(
        "--version-id",
        help="retained version to read (defaults to the current version)",
    )
    args = parser.parse_args()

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
        else:

            def recover(*operation):
                return aws(args.region, args.recovery_profile, *operation)

            identity = recover("sts", "get-caller-identity")["Arn"]
            report = verify_object(
                audit,
                recover,
                args.bucket,
                args.bucket_owner,
                args.object_key,
                args.version_id,
                args.bucket_key_arn,
                args.object_key_arn,
            )
            report["recovery_principal"] = identity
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
