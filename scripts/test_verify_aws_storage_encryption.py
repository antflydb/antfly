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

from verify_aws_storage_encryption import VerificationError, verify_node, verify_object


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
