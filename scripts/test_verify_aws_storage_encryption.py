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

import os
import unittest
from unittest.mock import Mock

from verify_aws_storage_encryption import (
    VerificationError,
    verify_node,
    verify_object,
    verify_restored_volume,
)


class AwsEncryptionTest(unittest.TestCase):
    def test_node_checks_each_disk_and_rechecks_attachment(self):
        attachments = {
            "Reservations": [
                {
                    "Instances": [
                        {
                            "InstanceId": "i-node",
                            "State": {"Name": "running"},
                            "BlockDeviceMappings": [
                                {
                                    "DeviceName": dev,
                                    "Ebs": {"Status": "attached", "VolumeId": vol},
                                }
                                for vol, dev in [
                                    ("vol-a", "/dev/a"),
                                    ("vol-b", "/dev/b"),
                                ]
                            ],
                        }
                    ]
                }
            ]
        }
        volumes = {
            "Volumes": [
                {
                    "VolumeId": vol,
                    "State": "in-use",
                    "KmsKeyId": "approved",
                    "Encrypted": True,
                    "Attachments": [
                        {"InstanceId": "i-node", "State": "attached", "Device": dev}
                    ],
                }
                for vol, dev in [("vol-a", "/dev/a"), ("vol-b", "/dev/b")]
            ]
        }
        run = Mock(side_effect=[attachments, volumes, attachments])
        self.assertEqual(
            verify_node(run, "i-node", {"approved"})["verified_ebs_volumes"],
            ["vol-a", "vol-b"],
        )
        run = Mock(side_effect=[attachments, volumes, {"Reservations": []}])
        with self.assertRaises(VerificationError):
            verify_node(run, "i-node", {"approved"})
        volumes["Volumes"][1]["Encrypted"] = False
        with self.assertRaises(VerificationError):
            verify_node(
                Mock(side_effect=[attachments, volumes]), "i-node", {"approved"}
            )

    def test_restored_volume_from_retained_copy_after_key_rotation(self):
        snapshot = {
            "SnapshotId": "snap-copy",
            "OwnerId": "backup-account",
            "Encrypted": True,
            "KmsKeyId": "retained",
            "State": "completed",
            "VolumeId": "unrelated-source",
        }
        volume = {
            "VolumeId": "vol-new",
            "SnapshotId": "snap-copy",
            "Encrypted": True,
            "KmsKeyId": "replacement",
            "State": "in-use",
            "Attachments": [{"InstanceId": "i-recovery", "State": "attached"}],
        }

        def check(snapshots, volumes):
            request = Mock(side_effect=[{"Snapshots": snapshots}, {"Volumes": volumes}])
            result = verify_restored_volume(
                request,
                "i-recovery",
                "vol-new",
                "replacement",
                "snap-copy",
                "backup-account",
                "retained",
            )
            self.assertEqual(
                request.call_args_list[0].args,
                (
                    "ec2",
                    "describe-snapshots",
                    "--snapshot-ids",
                    "snap-copy",
                    "--owner-ids",
                    "backup-account",
                ),
            )
            request.assert_called_with(
                "ec2", "describe-volumes", "--volume-ids", "vol-new"
            )
            return result

        result = check([snapshot], [volume])
        self.assertEqual(result["snapshot_key_arn"], "retained")
        self.assertEqual(result["volume_key_arn"], "replacement")
        for field, value in (
            ("SnapshotId", "snap-other"),
            ("OwnerId", "other"),
            ("Encrypted", False),
            ("KmsKeyId", "other"),
            ("State", "pending"),
        ):
            with (
                self.subTest(snapshot_field=field),
                self.assertRaises(VerificationError),
            ):
                check([{**snapshot, field: value}], [volume])
        for field, value in (
            ("VolumeId", "vol-other"),
            ("SnapshotId", "snap-other"),
            ("Encrypted", False),
            ("KmsKeyId", "retained"),
            ("State", "available"),
            ("Attachments", []),
            ("Attachments", [{"InstanceId": "i-other", "State": "attached"}]),
            ("Attachments", [{"InstanceId": "i-recovery", "State": "detaching"}]),
        ):
            with self.subTest(volume_field=field), self.assertRaises(VerificationError):
                check([snapshot], [{**volume, field: value}])
        for snapshots, volumes in (([], [volume]), ([snapshot], [])):
            with self.assertRaises(VerificationError):
                check(snapshots, volumes)

    def test_s3_checks_existing_version_and_recovery_authorization(self):
        default = {
            "ServerSideEncryptionConfiguration": {
                "Rules": [
                    {
                        "ApplyServerSideEncryptionByDefault": {
                            "SSEAlgorithm": "aws:kms",
                            "KMSMasterKeyID": "current",
                        }
                    }
                ]
            }
        }
        head = {
            "ContentLength": 52,
            "ETag": '"etag"',
            "VersionId": "v2",
            "ServerSideEncryption": "aws:kms",
            "SSEKMSKeyId": "historical",
        }
        read = {**head, "ContentLength": 1, "ContentRange": "bytes 0-0/52"}

        def check(recovery):
            return verify_object(
                Mock(return_value=default),
                recovery,
                "bucket",
                "owner",
                "a/backup.afe",
                None,
                "current",
                "historical",
            )

        recovery = Mock(side_effect=[head, read])
        self.assertEqual(check(recovery)["version"], "v2")
        recovery.assert_called_with(
            "s3api",
            "get-object",
            "--bucket",
            "bucket",
            "--expected-bucket-owner",
            "owner",
            "--key",
            "a/backup.afe",
            "--version-id",
            "v2",
            "--range",
            "bytes=0-0",
            "--if-match",
            '"etag"',
            os.devnull,
        )
        for invalid in (
            {**head, "SSEKMSKeyId": "current"},
            {**head, "ContentLength": 0},
        ):
            with self.assertRaises(VerificationError):
                check(Mock(side_effect=[invalid]))
        with self.assertRaises(VerificationError):
            check(Mock(side_effect=[head, VerificationError("get denied")]))
        with self.assertRaises(VerificationError):
            check(Mock(side_effect=[head, {**read, "VersionId": "v3"}]))
