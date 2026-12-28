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

import gzip
import hashlib
import json
import os
import secrets
import subprocess
import tempfile
import unittest
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from recovery.aws import aws, bounded_request
from recovery.aws_inventory import s3_retirement_inventory, validate_s3_heads
from recovery.cloudtrail import _LogReader
from verify_aws_storage_encryption import (
    VerificationError,
    archive_ciphers,
    backup_recovery_points,
    cloudtrail_records,
    complete_aws_listing,
    list_s3_retirement_versions,
    main,
    recovery_cli,
    verify_kms_tls,
    verify_node,
    verify_object,
    verify_recovery_archive,
    verify_restored_volume,
    verify_s3_recovery,
    verify_s3_restore,
    verify_s3_tls,
)


def s3_transport_fixture(report, resource, suffix=""):
    """Independent endpoint and bucket-owner observations for one full read."""
    when = report["media_request"]["started_at"]
    host = f"{report['bucket']}.s3.{report['region']}.amazonaws.com"
    session = report["recovery_principal"]
    request = dict(
        authority=host + ":443",
        operation="s3:GetObject",
        principal_sha256=hashlib.sha256(session.encode()).hexdigest(),
        resource_sha256=hashlib.sha256(resource.encode()).hexdigest(),
    )
    scope = dict(version=1, deployment="offline", run_id="restore-1")
    hop = dict(
        id="s3" + suffix,
        probe_id="retained" + suffix,
        client="cli",
        server="s3",
        endpoint=request["authority"],
        channel="recovery",
    )
    plan = dict(
        **scope,
        max_age_seconds=300,
        required_service_probes=[hop["probe_id"]],
        hops=[
            dict(
                hop,
                policy="require_hybrid",
                client_request=request,
                server_request=request,
            )
        ],
    )
    observed = dict(
        request, succeeded=True, request_id="s3-request" + suffix, observed_at=when
    )
    tls = dict(
        tlsVersion="TLSv1.3",
        keyExchange="SecP384r1MLKEM1024",
        clientProvidedHostHeader=host,
    )
    evidence = dict(
        **scope,
        hops=[
            dict(
                hop,
                connection_id="download" + suffix,
                observed_at=when,
                tls_version=tls["tlsVersion"],
                key_exchange=tls["keyExchange"],
                peer_verified=True,
                classical_kex_rejected=True,
                client_request=dict(observed),
                server_request=dict(observed),
            )
        ],
    )
    obj = dict(bucketName=report["bucket"], key=report["object_key"])
    event = dict(
        eventTime=when,
        eventSource="s3.amazonaws.com",
        eventType="AwsApiCall",
        eventCategory="Data",
        awsRegion=report["region"],
        recipientAccountId=report["bucket_owner"],
        tlsDetails=tls,
    )
    write = dict(
        event,
        eventID="writer" + suffix,
        eventName="PutObject",
        requestParameters=obj,
        userIdentity=dict(arn="writer-arn", principalId="AROAWRITER:writer"),
        responseElements={"x-amz-version-id": report["version"]},
    )
    read = dict(
        event,
        eventID="reader" + suffix,
        eventName="GetObject",
        requestID=observed["request_id"],
        requestParameters=dict(obj, versionId=report["version"]),
        userIdentity=dict(
            arn=session,
            principalId=report["recovery_role_id"] + ":" + session.rsplit("/", 1)[1],
        ),
        additionalEventData=dict(bytesTransferredOut=report["archive"]["size_bytes"]),
    )
    return dict(report=report, plan=plan, evidence=evidence, records=[write, read])


def replay_s3_transport(root, fixture, *, stale=None, extra=(), records=None):
    manifest = {"version": 1}
    for name in ("report", "plan", "evidence"):
        path = root / f"{name}.json"
        path.write_text(json.dumps(fixture[name]))
        manifest[name] = path.name
        manifest[name + "_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    path = root / "manifest.json"
    path.write_text(json.dumps(manifest))
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if stale:
        with (root / f"{stale}.json").open("a") as changed:
            changed.write(" ")
    log = root / "events.json"
    if records is None:
        records = fixture["records"]
    log.write_text(json.dumps({"Records": records}))
    write, read = fixture["records"][:2]
    argv = [
        "--region",
        "us-west-2",
        "s3-tls",
        "--bucket",
        read["requestParameters"]["bucketName"],
        "--object-key",
        read["requestParameters"]["key"],
        "--recovery-version-id",
        read["requestParameters"]["versionId"],
        "--writer-event-id",
        write["eventID"],
        "--writer-principal",
        write["userIdentity"]["arn"],
        "--recovery-event-id",
        read["eventID"],
        "--recovery-principal",
        read["userIdentity"]["arn"],
        "--cloudtrail-log",
        str(log),
        "--recovery-transport",
        str(path),
        "--recovery-transport-sha256",
        digest,
        *extra,
    ]
    with (
        patch("builtins.print") as output,
        patch("verify_aws_storage_encryption.aws") as api,
    ):
        status = main(argv)
    api.assert_not_called()
    output.assert_called_once()
    return status, output.call_args.args[0]


class AwsEncryptionTest(unittest.TestCase):
    def test_s3_transport_links_the_only_full_get_to_the_pinned_restore(self):
        now = datetime.now(UTC)
        when = (now - timedelta(seconds=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
        late = now.strftime("%Y-%m-%dT%H:%M:%SZ")
        protection = dict(cipher="aes256-gcm", envelope_cipher="aes256-gcm")
        dependency = dict(version=1, revision=1, key_version=None, cipher="aes256-gcm")
        report = dict(
            audit="s3-restore",
            status="verified",
            environment="s3",
            started_at=when,
            completed_at=late,
            region="us-west-2",
            bucket="backups",
            bucket_owner="123456789012",
            object_key="old/é #.afe",
            version="v2/+",
            recovery_principal="arn:aws:sts::123456789012:assumed-role/recovery/restore-job",
            recovery_role_id="AROAEXAMPLERECOVERY",
            verified_recovery_bytes=200,
            archive=dict(
                **protection,
                size_bytes=200,
                sha256="4" * 64,
                stream_id="2" * 32,
                payload_format="embedded",
                wrapping_key_id="archive",
                key_dependency=dict(
                    **dependency,
                    member="2" * 32,
                    role="backup_stream",
                    scope="antfly/backup-stream-key/v1",
                    key_reference="archive",
                    recovery="restore_and_read",
                ),
            ),
            lite_restore=dict(
                file_key_required=True,
                lite_probe_sha256="5" * 64,
                file_protection=dict(
                    **protection,
                    documents=1,
                    file_id="7" * 32,
                    sha256="6" * 64,
                    wrapping_key_id="target",
                    key_dependency=dict(
                        **dependency,
                        member="7" * 32,
                        role="file",
                        scope="antfly/lite-file-key/aes256-gcm/v1",
                        key_reference="target",
                        recovery="cold_reopen_and_read",
                    ),
                ),
            ),
            media_request=dict(
                deployment="offline",
                run_id="restore-1",
                started_at=when,
                completed_at=when,
            ),
        )
        resource = "s3://backups/old/%C3%A9%20%23.afe?versionId=v2%2F%2B"
        fixture = s3_transport_fixture(report, resource)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            status, message = replay_s3_transport(root, fixture)
            self.assertEqual(status, 0, message)
            proof = json.loads(message)["recovery_transport"]
            self.assertEqual(proof["archive_sha256"], "4" * 64)
            self.assertEqual(proof["probe_id"], "retained")
            self.assertEqual(
                proof["resource_sha256"], hashlib.sha256(resource.encode()).hexdigest()
            )
            self.assertEqual(
                proof["report_sha256"],
                hashlib.sha256((root / "report.json").read_bytes()).hexdigest(),
            )
            self.assertEqual(
                proof["principal_sha256"],
                hashlib.sha256(report["recovery_principal"].encode()).hexdigest(),
            )
            self.assertEqual(
                proof["request_id_sha256"], hashlib.sha256(b"s3-request").hexdigest()
            )
            self.assertEqual(proof["size_bytes"], 200)
            self.assertEqual(proof["operation"], "s3:GetObject")
            self.assertEqual(len(proof["route_sha256"]), 64)
            self.assertEqual(len(proof["event_sha256"]), 64)
            self.assertNotIn("s3-request", message)

            # Duplicate exports of the same event are fine. A different
            # transfer cannot claim the GET observed by both TLS endpoints,
            # even if it would otherwise be outside this drill's filters.
            write, read = fixture["records"]
            other = deepcopy(read)
            other.update(eventID="unrelated", requestID="unrelated-request")
            other["requestParameters"]["key"] = "other.afe"
            other["userIdentity"]["arn"] += "-other"
            for extra in (deepcopy(read), other):
                self.assertEqual(
                    replay_s3_transport(root, fixture, records=[write, read, extra])[0],
                    0,
                )
            collision = dict(other, requestID=read["requestID"])
            for records in ([write, read, collision], [collision, write, read]):
                # Keep the writer and reader event IDs independently pinned.
                self.assertEqual(
                    replay_s3_transport(root, fixture, records=records)[0], 1
                )

            # The same pinned evidence must still be fresh after reading
            # the complete export. A TLS observation can predate the GET.
            older = deepcopy(fixture)
            older["evidence"]["hops"][0]["observed_at"] = (
                now - timedelta(seconds=290)
            ).strftime("%Y-%m-%dT%H:%M:%SZ")
            for elapsed, expected in ((2, 0), (20, 1), (-1, 1)):
                with patch("recovery.s3_transport.datetime") as clock:
                    clock.now.side_effect = [now, now + timedelta(seconds=elapsed)]
                    self.assertEqual(replay_s3_transport(root, older)[0], expected)

            for name in ("report", "plan", "evidence", "manifest"):
                with self.subTest(stale=name):
                    self.assertEqual(
                        replay_s3_transport(root, fixture, stale=name)[0], 1
                    )
            empty = hashlib.sha256(b"").hexdigest()
            for path, value in (
                (("report", "status"), "unverified"),
                (("report", "started_at"), "2000-01-01T00:00:00Z"),
                (("report", "environment"), "kind"),
                (("report", "version"), "other"),
                (("report", "media_request", "run_id"), "other-run"),
                (("report", "recovery_role_id"), "AROANEW"),
                (("report", "archive", "size_bytes"), 199),
                (("report", "archive", "sha256"), empty),
                (("report", "lite_restore", "lite_probe_sha256"), empty),
                (("report", "lite_restore", "file_protection", "sha256"), empty),
                (("report", "lite_restore", "file_protection", "sha256"), "4" * 64),
                (("report", "archive", "key_dependency"), None),
                (("report", "lite_restore", "file_key_required"), False),
                (("records", 0, "responseElements"), None),
                (("records", 0, "responseElements"), {"x-amz-version-id": "other"}),
                (
                    ("records", 0, "userIdentity", "principalId"),
                    "AROAEXAMPLERECOVERY:writer",
                ),
                (
                    ("records", 1, "userIdentity", "principalId"),
                    "AROAEXAMPLERECOVERY:other",
                ),
                (("records", 1, "recipientAccountId"), "987654321098"),
                (("records", 1, "eventTime"), late),
                (("records", 1, "requestID"), "other-request"),
                (("records", 1, "additionalEventData", "bytesTransferredOut"), 1),
                (
                    ("records", 1, "tlsDetails", "clientProvidedHostHeader"),
                    "other-host",
                ),
                (("records", 1, "responseElements"), {"x-amz-version-id": "other"}),
                (("plan", "required_service_probes"), []),
                (("evidence", "hops", 0, "classical_kex_rejected"), False),
                (("evidence", "hops", 0, "key_exchange"), "X25519MLKEM768"),
                (("evidence", "hops", 0, "client_request", "observed_at"), late),
            ):
                with self.subTest(path=path, value=value):
                    changed = deepcopy(fixture)
                    row = changed
                    for part in path[:-1]:
                        row = row[part]
                    row[path[-1]] = value
                    self.assertEqual(replay_s3_transport(root, changed)[0], 1)

            # If the approved service leg pins the record cipher, the
            # independent bucket-owner event must corroborate the selection.
            pinned = deepcopy(fixture)
            for document in ("plan", "evidence"):
                pinned[document]["hops"][0]["cipher_suite"] = "TLS_AES_256_GCM_SHA384"
            self.assertEqual(replay_s3_transport(root, pinned)[0], 1)
            tls = pinned["records"][1]["tlsDetails"]
            tls["cipherSuite"] = "TLS_AES_128_GCM_SHA256"
            self.assertEqual(replay_s3_transport(root, pinned)[0], 1)
            tls["cipherSuite"] = "TLS_AES_256_GCM_SHA384"
            self.assertEqual(replay_s3_transport(root, pinned)[0], 0)

            # A matching GET cannot qualify a different session's retry
            # or a metadata request that took an unapproved route.
            pinned["plan"]["hops"][0]["policy"] = "require_mlkem1024"
            pinned["evidence"]["hops"][0]["mlkem768_rejected"] = True
            for action in ("GetObject", "HeadObject"):
                retry = deepcopy(pinned["records"][1])
                retry.update(eventName=action, eventID="retry", requestID="attempt")
                if action == "GetObject":
                    retry["errorCode"] = "SlowDown"
                pinned["records"].append(retry)
                self.assertEqual(replay_s3_transport(root, pinned)[0], 0)
                for section, key, value in (
                    (None, "recipientAccountId", "222222222222"),
                    (None, "requestID", "s3-request"),
                    ("userIdentity", "principalId", "OTHER:restore-job"),
                    ("tlsDetails", "clientProvidedHostHeader", "other-host"),
                    ("tlsDetails", "keyExchange", "X25519MLKEM768"),
                    ("tlsDetails", "cipherSuite", "TLS_AES_128_GCM_SHA256"),
                ):
                    with self.subTest(action=action, key=key):
                        changed = deepcopy(pinned)
                        row = changed["records"][-1]
                        (row if section is None else row[section])[key] = value
                        self.assertEqual(replay_s3_transport(root, changed)[0], 1)
                pinned["records"].pop()

            # Both endpoints and the plan can agree about a different principal or version.
            for field in ("principal_sha256", "resource_sha256"):
                other = deepcopy(fixture)
                for doc in ("plan", "evidence"):
                    for side in ("client_request", "server_request"):
                        other[doc]["hops"][0][side][field] = "f" * 64
                self.assertEqual(replay_s3_transport(root, other)[0], 1)
            self.assertEqual(
                replay_s3_transport(
                    root, fixture, extra=("--tls-policy", "require_mlkem1024")
                )[0],
                1,
            )
            retry = dict(fixture["records"][1], eventID="retry", requestID="retry")
            fixture["records"].append(retry)
            self.assertEqual(replay_s3_transport(root, fixture)[0], 1)
            retry["errorCode"] = "SlowDown"
            self.assertEqual(replay_s3_transport(root, fixture)[0], 0)
            # A different connection may negotiate either approved hybrid group.
            retry["tlsDetails"] = dict(
                retry["tlsDetails"], keyExchange="X25519MLKEM768"
            )
            self.assertEqual(replay_s3_transport(root, fixture)[0], 0)

    def test_historical_s3_versions_are_validated_even_below_delete_markers(self):
        key = "tenant/a/../é"
        report = dict(
            prefix="tenant/",
            bucket_encryption="aws:kms",
            bucket_key_enabled=False,
            copies=[dict(object_encryption="aws:kms", object_bucket_key_enabled=False)],
            latest_versions=[
                dict(object_key=key, version_id="deleted", delete_marker=True)
            ],
            pending_multipart_uploads=0,
            delete_marker_count=1,
        )
        validate_s3_heads(report, {(key, "old+/=")})
        for version in ("", " ", "null", "old\0id", "old\ud800id", None):
            with self.subTest(version=version):
                with self.assertRaises(VerificationError):
                    validate_s3_heads(report, {(key, version)})

    def test_s3_retirement_replays_encryption_below_delete_markers(self):
        archived = dict(
            object_key="backup",
            version_id="old",
            object_encryption="aws:kms",
            object_bucket_key_enabled=True,
        )
        report = dict(
            prefix="",
            latest_versions=[
                dict(object_key="backup", version_id="deleted", delete_marker=True)
            ],
            pending_multipart_uploads=0,
            delete_marker_count=1,
            bucket_encryption="aws:kms:dsse",
            bucket_key_enabled=False,
            copies=[archived],
        )
        versions = {("backup", "old")}
        validate_s3_heads(report, versions)
        for fault in (
            {"bucket_key_enabled": True},
            {"bucket_encryption": None},
            {"bucket_key_enabled": 0},
            {"copies": [dict(archived, object_encryption="aws:kms:dsse")]},
            {"copies": [dict(archived, object_bucket_key_enabled=None)]},
            {"copies": [dict(archived, object_bucket_key_enabled=1)]},
            {"copies": [{"object_encryption": "aws:kms"}]},
        ):
            with self.subTest(fault=fault), self.assertRaises(VerificationError):
                validate_s3_heads(report | fault, versions)

    def test_retirement_requires_complete_kms_and_ec2_pages(self):
        for field, page in (
            ("Aliases", dict(Truncated=True)),
            ("Aliases", dict(NextMarker="more")),
            ("Aliases", dict(Truncated=0)),
            ("Snapshots", dict(NextToken=False)),
            ("RecoveryPoints", dict(Error={"Code": "Incomplete"})),
            ("BackupVaultList", dict(IsTruncated=0)),
        ):
            with (
                self.subTest(field=field, page=page),
                self.assertRaises(VerificationError),
            ):
                complete_aws_listing({field: [], **page}, field)
        self.assertEqual(
            complete_aws_listing(dict(Aliases=[], Truncated=False), "Aliases"), []
        )

    def test_s3_retirement_requires_unfiltered_first_pages(self):
        pending = dict(Bucket="bucket", Prefix="tenant/", IsTruncated=False)
        for operation, fault in (
            ("uploads", dict(KeyMarker="tenant/m")),
            ("uploads", dict(UploadIdMarker="prior")),
            ("uploads", dict(Delimiter="/")),
            ("uploads", dict(NextUploadIdMarker=False)),
            ("uploads", dict(Error={"Code": "Incomplete"})),
            ("versions", dict(NextVersionIdMarker=0)),
            ("versions", dict(Error={"Code": "Incomplete"})),
            ("versions", dict(NextToken=[])),
        ):
            pages = [dict(pending), {}]
            pages[0 if operation == "uploads" else 1].update(fault)
            request = Mock(side_effect=pages)
            with (
                self.subTest(operation=operation, fault=fault),
                self.assertRaises(VerificationError),
            ):
                list_s3_retirement_versions(request, (), "bucket", "tenant/")
        # S3 can echo the absent starting markers as empty strings.
        request = Mock(side_effect=[dict(pending, KeyMarker="", UploadIdMarker=""), {}])
        self.assertEqual(
            list_s3_retirement_versions(request, (), "bucket", "tenant/"), ({}, {})
        )

    def test_unusable_s3_prefix_cannot_clear_an_empty_inventory(self):
        for prefix in ("tenant/\0", "tenant/\ud800"):
            with self.subTest(prefix=prefix):
                scope = dict(
                    bucket="bucket", bucket_owner="123456789012", prefix=prefix
                )
                raw = json.dumps(dict(scope, version=1, copies=[]))
                with self.assertRaises(VerificationError):
                    s3_retirement_inventory(raw, SimpleNamespace(**scope))
                with self.assertRaises(ValueError):
                    validate_s3_heads(
                        dict(
                            prefix=prefix,
                            latest_versions=[],
                            pending_multipart_uploads=0,
                            delete_marker_count=0,
                        ),
                        set(),
                    )

    def test_aws_adapter_rejects_ambiguous_responses_and_redacts_timeouts(self):
        for body in (b'{"keys":[{"id":"a","id":"b"}]}', b"[]"):
            with patch(
                "recovery.aws.subprocess.run",
                return_value=SimpleNamespace(returncode=0, stdout=body),
            ):
                with self.assertRaises((VerificationError, ValueError)):
                    aws("region", "profile", "s3api", "list-object-versions")
        request = Mock(side_effect=subprocess.TimeoutExpired("private object", 2))
        with self.assertRaises(VerificationError) as caught:
            bounded_request(request, "region", None, float("inf"))(
                "s3api", "get-object"
            )
        self.assertNotIn("private", str(caught.exception))

    def test_retirement_rejects_late_provider_or_final_evidence(self):
        for mode in ("ebs-retirement", "backup-vault-retirement", "s3-retirement"):
            argv = [
                "--region",
                "local",
                mode,
                "--inventory",
                "fixture",
                "--retiring-key",
                "key",
                "--timeout-seconds",
                "4",
            ]
            if mode == "s3-retirement":
                for flag in (
                    "bucket",
                    "bucket-owner",
                    "prefix",
                    "bucket-key-arn",
                    "recovery-role-id",
                    "antfly",
                    "scratch-dir",
                ):
                    argv.extend(["--" + flag, "fixture"])
            else:
                argv.extend(["--account-id", "fixture"])
            for late_provider in (True, False):
                now = 100
                timeouts = []

                def call(*args, timeout):
                    nonlocal now
                    timeouts.append(timeout)
                    now += 2 if late_provider else 1
                    return {}

                def audit(request, *inputs):
                    nonlocal now
                    request("sts", "get-caller-identity")
                    second = inputs[0] if mode == "s3-retirement" else request
                    second("sts", "get-caller-identity")
                    self.assertFalse(late_provider)
                    now += 2
                    return {"status": "verified_clear"}

                name = "verify_aws_storage_encryption.verify_" + mode.replace("-", "_")
                with (
                    self.subTest(mode=mode, late=late_provider),
                    patch("verify_aws_storage_encryption.time.monotonic", lambda: now),
                    patch("verify_aws_storage_encryption.aws", side_effect=call),
                    patch(name, audit),
                    patch("builtins.print") as output,
                ):
                    self.assertEqual(main(argv), 2)
                self.assertEqual(timeouts, [4, 2 if late_provider else 3])
                self.assertEqual(
                    json.loads(output.call_args.args[0]), {"status": "unverified"}
                )

    def test_local_cli_discards_late_results_and_stops_launching_commands(self):
        args = SimpleNamespace(antfly=__file__, timeout_seconds=5)
        with (
            tempfile.TemporaryDirectory() as work,
            patch("recovery.drills.time.monotonic", side_effect=[10, 11, 15, 16]),
            patch("recovery.drills.subprocess.run") as run,
        ):
            cli = recovery_cli(args, work)
            with self.assertRaisesRegex(VerificationError, "deadline exceeded"):
                cli("backup", "verify")
            with self.assertRaisesRegex(VerificationError, "deadline exceeded"):
                cli("lite", "restore")
        run.assert_called_once()
        self.assertEqual(run.call_args.kwargs["timeout"], 4)

    def test_s3_provider_and_cli_share_restore_deadline(self):
        argv = [
            "--region",
            "us-west-2",
            "--profile",
            "audit",
            "s3-restore",
            "--timeout-seconds",
            "6",
            "--archive-size",
            "1",
        ]
        for flag in (
            "bucket",
            "bucket-owner",
            "object-key",
            "bucket-key-arn",
            "object-key-arn",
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
            argv.extend(["--" + flag, __file__ if flag == "antfly" else "fixture"])

        now = 100
        budgets = []

        def operation(*args, timeout, **kwargs):
            nonlocal now
            budgets.append(timeout)
            now += 1
            return {}

        def restore(audit, recover, args):
            nonlocal now
            audit("s3api", "get-bucket-encryption")
            recover("s3api", "get-object")
            cli = recovery_cli(args, work)
            cli("backup", "verify")
            cli("lite", "restore")
            recover("s3api", "head-object")
            now += 1  # Final inventory check reaches the deadline.
            return {"private": "fixture"}

        with (
            tempfile.TemporaryDirectory() as work,
            patch("recovery.drills.time.monotonic", lambda: now),
            patch("verify_aws_storage_encryption.aws", side_effect=operation),
            patch("recovery.drills.subprocess.run", side_effect=operation),
            patch("verify_aws_storage_encryption.verify_s3_lite_restore", restore),
            patch("builtins.print") as output,
        ):
            self.assertEqual(main(argv), 1)
        self.assertEqual(budgets, [6, 5, 4, 3, 2])
        output.assert_called_once()
        self.assertIn("recovery deadline exceeded", output.call_args.args[0])
        self.assertNotIn("fixture", output.call_args.args[0])

    def test_s3_restore_checks_inputs_at_both_identity_checks(
        self,
    ):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "archive"
            archive.touch()
            destination = root / "destination"
            destination.touch()
            for key in ("file", "field", "operator"):
                (root / key).touch()
            options = root / "options"
            options.write_text('{"file_keyring":"file","field_keyring":"field"}')
            args = SimpleNamespace(
                antfly=__file__,
                managed_options=options,
                managed_operator_secret=root / "operator",
                version_id="v2",
                object_key="retained.afe",
                archive_size=1,
                archive_sha256="a" * 64,
                document_sha256="b" * 64,
                timeout_seconds=10,
                deadline=float("inf"),
                archive_keyring=archive,
                file_keyring=destination,
                directory_keyring=destination,
                checks=root / "checks",
                recovery_role_id="role",
                scratch_dir=root,
                bucket="backups",
                bucket_owner="owner",
                bucket_key_arn="current",
                object_key_arn="historical",
                region="us-west-2",
            )

            def identify(*_):
                # The caller can recycle its profile during the identity RPC.
                args.version_id = "v3"
                return {"Arn": "reader"}

            def fetch(*request, download, media_scope):
                self.assertIsNone(media_scope)
                self.assertEqual(request[5], "v2")
                path, size = download
                path.write_bytes(b"x" * size)
                return {}

            def replace_keyring(*_):
                replacement = root / "replacement"
                replacement.touch()
                replacement.replace(destination)

            def confirm_session(*_):
                # A second identity read must cover scratch cleanup too.
                staged = list(root.glob("antfly-s3-*"))
                self.assertEqual(len(staged), int(confirm.call_count == 1))
                if confirm.call_count == 1 + late:
                    replace_keyring()

            for managed, late in (
                (False, False),
                (False, True),
                (True, False),
                (True, True),
            ):
                mode = "managed" if managed else "lite"
                args.version_id = "v2"
                with (
                    self.subTest(mode=mode, late=late),
                    patch(
                        "verify_aws_storage_encryption.recovery_identity",
                        side_effect=identify,
                    ),
                    patch(
                        "verify_aws_storage_encryption.verify_object", side_effect=fetch
                    ),
                    patch(
                        "verify_aws_storage_encryption.confirm_s3_restore"
                    ) as confirm,
                    patch(
                        "verify_aws_storage_encryption.confirm_recovery_identity",
                        side_effect=confirm_session,
                    ),
                    patch(
                        "recovery.drills.load_managed_recovery_checks",
                        return_value=({}, "c" * 64),
                    ),
                    patch(
                        f"recovery.drills.restore_{mode}_archive", return_value={}
                    ) as restore,
                ):
                    reason = (
                        "keyrings changed" if late else "during archive acquisition"
                    )
                    with self.assertRaisesRegex(VerificationError, reason):
                        verify_s3_restore(None, None, args, managed=managed)
                    self.assertEqual(restore.call_count, int(late))
                    self.assertEqual(confirm.call_count, 1 + late)
                    self.assertFalse(list(root.glob("antfly-s3-*")))

    def test_s3_rechecks_private_scratch_between_head_and_download(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("archive", "file"):
                (root / name).touch()
            args = SimpleNamespace(
                antfly=__file__,
                version_id="v2",
                object_key="retained.afe",
                archive_size=1,
                archive_sha256="a" * 64,
                document_sha256="b" * 64,
                timeout_seconds=10,
                archive_keyring=root / "archive",
                file_keyring=root / "file",
                recovery_role_id="role",
                scratch_dir=root,
                bucket="backups",
                bucket_owner="owner",
                bucket_key_arn="current",
                object_key_arn="historical",
                region="us-west-2",
            )

            def recover(service, operation, *request):
                if service == "sts":
                    return {
                        "Account": "owner",
                        "Arn": "arn:aws:sts::owner:assumed-role/reader/test",
                        "UserId": "role:test",
                    }
                self.assertEqual(operation, "head-object")
                (work,) = root.glob("antfly-s3-*")
                work.chmod(0o750)
                if failed:
                    raise OSError("HEAD failed")
                return {
                    "VersionId": "v2",
                    "ContentLength": 1,
                    "ETag": "test",
                    "ServerSideEncryption": "aws:kms",
                    "SSEKMSKeyId": "historical",
                }

            audit = Mock(
                return_value={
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
            )
            for failed in (False, True):
                with self.subTest(failed=failed):
                    with self.assertRaisesRegex(
                        VerificationError, "during archive acquisition"
                    ):
                        verify_s3_restore(audit, recover, args, managed=False)
                    self.assertFalse(list(root.glob("antfly-s3-*")))

    def test_s3_archive_cipher_evidence(self):
        legacy = {"cipher": "aes256-gcm"}
        self.assertEqual(archive_ciphers(legacy, require_envelope=False), legacy)
        with self.assertRaises(VerificationError):
            archive_ciphers(legacy, require_envelope=True)
        complete = {**legacy, "envelope_cipher": "aes256-gcm"}
        for required in (True, False):
            self.assertEqual(
                archive_ciphers(complete, require_envelope=required), complete
            )
            for invalid in (None, "unknown"):
                with self.assertRaises(VerificationError):
                    archive_ciphers(
                        {**legacy, "envelope_cipher": invalid},
                        require_envelope=required,
                    )

    def test_ebs_retirement_reconciles_account_inventory_and_all_key_references(self):
        account = "123456789012"
        region = "us-west-2"
        kms = f"arn:aws:kms:{region}:{account}"
        old, current, associated = (
            f"{kms}:key/{name}" for name in ("old", "current", "associated")
        )
        aws_default = f"{kms}:key/0a10fe27-8074-4011-ab1f-29c8c37bb662"
        volume_id, plaintext_id, snapshot_id = (
            "vol-0123456789abcdef0",
            "vol-0123456789abcdef1",
            "snap-0123456789abcdef0",
        )
        identity = {
            "Account": account,
            "Arn": f"arn:aws:iam::{account}:role/audit",
            "UserId": "audit",
        }
        inventory = {
            "version": 1,
            "account_id": account,
            "region": region,
            "volumes": [
                {"volume_id": volume_id, "kms_key_arn": old},
                {"volume_id": plaintext_id, "kms_key_arn": None},
            ],
            "snapshots": [
                {
                    "snapshot_id": snapshot_id,
                    "kms_key_arn": current,
                    "associated_kms_key_arns": [associated],
                },
            ],
        }
        volumes = [
            {
                "VolumeId": volume_id,
                "State": "available",
                "Encrypted": True,
                "KmsKeyId": old,
            },
            {"VolumeId": plaintext_id, "State": "in-use", "Encrypted": False},
        ]
        snapshot = {
            "SnapshotId": snapshot_id,
            "OwnerId": account,
            "State": "completed",
            "StorageTier": "archive",
            "Encrypted": True,
            "KmsKeyId": current,
            "AssociatedKmsKeys": [{"KmsKeyId": associated}],
        }
        command_args = {
            ("sts", "get-caller-identity"): (),
            ("ec2", "describe-volumes"): ("--include-managed-resources",),
            ("ec2", "describe-snapshots"): ("--owner-ids", account),
            ("ec2", "list-snapshots-in-recycle-bin"): (),
            ("ec2", "list-volumes-in-recycle-bin"): (),
            ("ec2", "get-ebs-default-kms-key-id"): (),
            ("kms", "list-aliases"): (),
        }
        replies = {
            ("sts", "get-caller-identity"): identity,
            ("ec2", "describe-volumes"): {"Volumes": volumes},
            ("ec2", "describe-snapshots"): {"Snapshots": [snapshot]},
            ("ec2", "list-snapshots-in-recycle-bin"): {"Snapshots": []},
            ("ec2", "list-volumes-in-recycle-bin"): {"Volumes": []},
            ("ec2", "get-ebs-default-kms-key-id"): {"KmsKeyId": "alias/aws/ebs"},
            ("kms", "list-aliases"): {
                "Aliases": [
                    {
                        "AliasName": "alias/aws/ebs",
                        "AliasArn": f"{kms}:alias/aws/ebs",
                        "TargetKeyId": aws_default.rsplit("/", 1)[1],
                    }
                ]
            },
        }

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "ebs-retention.json"
            raw = json.dumps(inventory)
            argv = [
                "--region",
                region,
                "--profile",
                "observer",
                "ebs-retirement",
                "--account-id",
                account,
                "--inventory",
                str(path),
            ]

            def run(
                keys,
                *,
                changes=None,
                second_pass=False,
                manifest=raw,
                replace_inventory=None,
            ):
                path.write_text(manifest)
                changes = changes or {}
                calls = {}

                def request(
                    actual_region, profile, service, operation, *arguments, timeout=90
                ):
                    self.assertEqual((actual_region, profile), (region, "observer"))
                    command = (service, operation)
                    self.assertEqual(arguments, command_args[command])
                    calls[command] = calls.get(command, 0) + 1
                    if command == replace_inventory and calls[command] == 2:
                        path.write_text(manifest + " ")
                    if command in changes and (not second_pass or calls[command] == 2):
                        value = changes[command]
                        if isinstance(value, Exception):
                            raise value
                        return value
                    return replies[command]

                flags = [item for key in keys for item in ("--retiring-key", key)]
                with (
                    patch("verify_aws_storage_encryption.aws", side_effect=request),
                    patch("builtins.print") as output,
                ):
                    status = main([*argv, *flags])
                report = json.loads(output.call_args.args[0])
                return status, report, calls

            status, report, calls = run([old, associated, aws_default])
            self.assertEqual((status, report["status"]), (1, "retirement_dependency"))
            self.assertEqual(report["volumes"][0]["required_retiring_keys"], [old])
            self.assertEqual(report["volumes"][1]["required_retiring_keys"], [])
            self.assertEqual(
                report["snapshots"][0]["required_retiring_keys"], [associated]
            )
            self.assertEqual(report["ebs_default_kms_key_arn"], aws_default)
            self.assertTrue(report["ebs_default_uses_retiring_key"])
            self.assertEqual(
                report["inventory_sha256"], hashlib.sha256(raw.encode()).hexdigest()
            )
            self.assertEqual(calls, {command: 2 for command in command_args})

            status, report, _ = run(
                [f"{kms}:key/unused"],
                changes={
                    ("ec2", "describe-volumes"): {"Volumes": list(reversed(volumes))},
                    ("ec2", "list-snapshots-in-recycle-bin"): {
                        "SnapshotRecycleBinInfo": []
                    },
                },
                second_pass=True,
            )
            self.assertEqual((status, report["status"]), (0, "verified_clear"))

            # Match each role independently. A hit on one resource must
            # never mask a missed dependency on another.
            for key, volume_keys, snapshot_keys, default_used in (
                (old, [old], [], False),
                (current, [], [current], False),
                (associated, [], [associated], False),
                (aws_default, [], [], True),
            ):
                with self.subTest(key=key):
                    status, report, _ = run([key])
                    self.assertEqual(
                        (status, report["status"]), (1, "retirement_dependency")
                    )
                    self.assertEqual(
                        report["volumes"][0]["required_retiring_keys"], volume_keys
                    )
                    self.assertEqual(
                        report["snapshots"][0]["required_retiring_keys"], snapshot_keys
                    )
                    self.assertIs(report["ebs_default_uses_retiring_key"], default_used)

            # Empty non-arrays cannot prove absence of associated keys,
            # even if the expected inventory also omits associated keys.
            no_associated = {
                **inventory,
                "snapshots": [{"snapshot_id": snapshot_id, "kms_key_arn": current}],
            }
            for malformed in ({}, "", [None], [{"KmsKeyId": current}]):
                with self.subTest(associated=malformed):
                    status, report, _ = run(
                        [associated],
                        manifest=json.dumps(no_associated),
                        changes={
                            ("ec2", "describe-snapshots"): {
                                "Snapshots": [
                                    {**snapshot, "AssociatedKmsKeys": malformed}
                                ]
                            }
                        },
                    )
                    self.assertEqual((status, report), (2, {"status": "unverified"}))

            for case, changes, second_pass in (
                (
                    "unlisted volume",
                    {
                        ("ec2", "describe-volumes"): {
                            "Volumes": [
                                *volumes,
                                {**volumes[0], "VolumeId": "vol-0123456789abcdef2"},
                            ]
                        }
                    },
                    False,
                ),
                (
                    "duplicate volume",
                    {("ec2", "describe-volumes"): {"Volumes": [*volumes, volumes[0]]}},
                    False,
                ),
                (
                    "partial listing",
                    {
                        ("ec2", "describe-volumes"): {
                            "Volumes": volumes,
                            "NextToken": "more",
                        }
                    },
                    False,
                ),
                (
                    "foreign snapshot",
                    {
                        ("ec2", "describe-snapshots"): {
                            "Snapshots": [{**snapshot, "OwnerId": "999999999999"}]
                        }
                    },
                    False,
                ),
                (
                    "pending snapshot",
                    {
                        ("ec2", "describe-snapshots"): {
                            "Snapshots": [{**snapshot, "State": "pending"}]
                        }
                    },
                    False,
                ),
                (
                    "missing associated key",
                    {
                        ("ec2", "describe-snapshots"): {
                            "Snapshots": [{**snapshot, "AssociatedKmsKeys": []}]
                        }
                    },
                    False,
                ),
                (
                    "recycled volume",
                    {
                        ("ec2", "list-volumes-in-recycle-bin"): {
                            "Volumes": [{"VolumeId": volume_id}]
                        }
                    },
                    False,
                ),
                (
                    "recycled snapshot",
                    {
                        ("ec2", "list-snapshots-in-recycle-bin"): {
                            "Snapshots": [{"SnapshotId": snapshot_id}]
                        }
                    },
                    False,
                ),
                (
                    "foreign region default",
                    {
                        ("ec2", "get-ebs-default-kms-key-id"): {
                            "KmsKeyId": current.replace(region, "us-east-1")
                        }
                    },
                    False,
                ),
                (
                    "changed identity",
                    {("sts", "get-caller-identity"): {**identity, "UserId": "other"}},
                    True,
                ),
                (
                    "wrong account",
                    {
                        ("sts", "get-caller-identity"): {
                            **identity,
                            "Account": "999999999999",
                        }
                    },
                    False,
                ),
            ):
                with self.subTest(case=case):
                    status, report, _ = run(
                        [old], changes=changes, second_pass=second_pass
                    )
                    self.assertEqual((status, report), (2, {"status": "unverified"}))

            for name, changes in (
                (
                    "changed default",
                    {("ec2", "get-ebs-default-kms-key-id"): {"KmsKeyId": current}},
                ),
                (
                    "missing volume",
                    {("ec2", "describe-volumes"): {"Volumes": volumes[:1]}},
                ),
                (
                    "changed key",
                    {
                        ("ec2", "describe-snapshots"): {
                            "Snapshots": [{**snapshot, "KmsKeyId": old}]
                        }
                    },
                ),
                (
                    "recycled snapshot",
                    {
                        ("ec2", "list-snapshots-in-recycle-bin"): {
                            "Snapshots": [snapshot]
                        }
                    },
                ),
                (
                    "timed out",
                    {
                        ("ec2", "describe-snapshots"): subprocess.TimeoutExpired(
                            "private", 1
                        )
                    },
                ),
            ):
                with self.subTest(case=name):
                    status, report, _ = run(
                        [old, associated, aws_default],
                        changes=changes,
                        second_pass=True,
                    )
                    self.assertEqual((status, report["status"]), (2, "unverified"))
                    self.assertEqual(
                        report["incomplete_reasons"], ["ebs_confirmation_failed"]
                    )
                    self.assertEqual(
                        report["volumes"][0]["required_retiring_keys"], [old]
                    )
                    self.assertEqual(
                        report["snapshots"][0]["required_retiring_keys"], [associated]
                    )
                    self.assertTrue(report["ebs_default_uses_retiring_key"])
                    self.assertEqual(
                        report["inventory_sha256"],
                        hashlib.sha256(raw.encode()).hexdigest(),
                    )
                    self.assertEqual(report["audit"], "ebs-retirement")
                    self.assertNotIn("private", json.dumps(report))

            # Even if no first-pass dependency was found, drift blocks clearance.
            status, report, _ = run(
                [f"{kms}:key/unused"],
                second_pass=True,
                changes={("ec2", "describe-snapshots"): {"Snapshots": []}},
            )
            self.assertEqual((status, report["status"]), (2, "unverified"))

            for command in (
                ("sts", "get-caller-identity"),
                ("ec2", "describe-volumes"),
            ):
                for changes in ({}, {command: subprocess.TimeoutExpired("private", 1)}):
                    status, report, calls = run(
                        [old],
                        replace_inventory=command,
                        second_pass=True,
                        changes=changes,
                    )
                    self.assertEqual((status, report), (2, {"status": "unverified"}))
                    if command[0] == "ec2":
                        self.assertEqual(calls[("ec2", "describe-snapshots")], 1)
            status, report, calls = run(
                [old], manifest=json.dumps({**inventory, "region": "us-east-1"})
            )
            self.assertEqual((status, report), (2, {"status": "unverified"}))
            self.assertFalse(calls)

    def test_composite_point_listings_must_reach_a_root(self):
        base = "arn:aws:backup:us-west-2:123456789012:"
        a, b = (base + "recovery-point:" + name for name in ("a", "b"))
        points = [
            dict(
                RecoveryPointArn=child,
                ParentRecoveryPointArn=parent,
                IsParent=True,
                IsEncrypted=True,
                EncryptionKeyType="AWS_OWNED_KMS_KEY",
                Status="COMPLETED",
            )
            for child, parent in ((a, b), (b, a))
        ]

        def request(*args):
            if "--by-parent-recovery-point-arn" in args:
                return {
                    "RecoveryPoints": [
                        p for p in points if p["ParentRecoveryPointArn"] == args[-1]
                    ]
                }
            return {"RecoveryPoints": points}

        with self.assertRaisesRegex(VerificationError, "cyclic"):
            backup_recovery_points(request, "owned", base + "backup-vault:owned")

    def test_backup_vault_retirement_includes_composite_and_air_gapped_keys(self):
        account, region = "123456789012", "us-west-2"
        base = f"arn:aws:backup:{region}:{account}"
        key_base = f"arn:aws:kms:{region}:{account}:key"
        current, child_key, empty_key = (
            f"{key_base}/{name}"
            for name in ("current", "historical-child", "old-empty")
        )
        identity = {
            "Account": account,
            "Arn": f"arn:aws:iam::{account}:role/audit",
            "UserId": "audit",
        }
        names = ("standard", "air-gapped", "empty", "access")
        standard, air, empty, access = (f"{base}:backup-vault:{name}" for name in names)
        parent, child, copy = (
            f"{base}:recovery-point:{name}" for name in ("parent", "child", "copy")
        )
        source = f"arn:aws:backup:{region}:999999999999:backup-vault:shared-source"
        vaults = {
            "standard": {
                "BackupVaultArn": standard,
                "BackupVaultName": "standard",
                "EncryptionKeyArn": current,
            },
            "air-gapped": {
                "BackupVaultArn": air,
                "BackupVaultName": "air-gapped",
                "VaultType": "LOGICALLY_AIR_GAPPED_BACKUP_VAULT",
                "EncryptionKeyType": "AWS_OWNED_KMS_KEY",
            },
            "empty": {
                "BackupVaultArn": empty,
                "BackupVaultName": "empty",
                "EncryptionKeyArn": empty_key,
            },
            "access": {
                "BackupVaultArn": access,
                "BackupVaultName": "access",
                "VaultType": "RESTORE_ACCESS_BACKUP_VAULT",
            },
        }
        parent_point = {
            "RecoveryPointArn": parent,
            "BackupVaultArn": standard,
            "Status": "PARTIAL",
            "IsEncrypted": True,
            "EncryptionKeyArn": current,
            "IsParent": True,
        }
        child_point = {
            "RecoveryPointArn": child,
            "BackupVaultArn": standard,
            "Status": "COMPLETED",
            "IsEncrypted": True,
            "EncryptionKeyArn": child_key,
            "ParentRecoveryPointArn": parent,
        }
        copied_point = {
            "RecoveryPointArn": copy,
            "BackupVaultArn": air,
            "Status": "COMPLETED",
            "IsEncrypted": True,
            "EncryptionKeyType": "AWS_OWNED_KMS_KEY",
        }
        inventory = dict(
            version=1,
            account_id=account,
            region=region,
            vaults=[
                dict(
                    vault_arn=standard,
                    kms_key_arn=current,
                    recovery_points=[
                        dict(recovery_point_arn=parent, kms_key_arn=current),
                        dict(recovery_point_arn=child, kms_key_arn=child_key),
                    ],
                ),
                dict(
                    vault_arn=air,
                    kms_key_arn=None,
                    recovery_points=[
                        dict(recovery_point_arn=copy, kms_key_arn=None),
                    ],
                ),
                dict(vault_arn=empty, kms_key_arn=empty_key, recovery_points=[]),
                dict(
                    vault_arn=access,
                    kms_key_arn=None,
                    source_vault_arn=source,
                    recovery_points=[],
                ),
            ],
        )

        list_vaults = ("backup", "list-backup-vaults")
        list_points = ("backup", "list-recovery-points-by-backup-vault")
        child_listing = (
            *list_points,
            "--backup-vault-name",
            "standard",
            "--by-parent-recovery-point-arn",
            parent,
        )
        replies = {
            ("sts", "get-caller-identity"): identity,
            list_vaults: {"BackupVaultList": list(vaults.values())},
            (*list_points, "--backup-vault-name", "standard"): {
                "RecoveryPoints": [parent_point]
            },
            (*list_points, "--backup-vault-name", "air-gapped"): {
                "RecoveryPoints": [copied_point]
            },
            (*list_points, "--backup-vault-name", "empty"): {"RecoveryPoints": []},
            child_listing: {"RecoveryPoints": [child_point]},
        }
        for name, vault in vaults.items():
            details = {**vault, "VaultState": "AVAILABLE"}
            if name == "access":
                details["SourceBackupVaultArn"] = source
            replies["backup", "describe-backup-vault", "--backup-vault-name", name] = (
                details
            )

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "vault-inventory.json"
            raw = json.dumps(inventory)
            flags = [
                "--region",
                region,
                "--profile",
                "observer",
                "backup-vault-retirement",
                "--account-id",
                account,
                "--inventory",
                str(path),
            ]

            def run(keys, *, changes=None, second_pass=False, manifest=raw):
                path.write_text(manifest)
                changes = changes or {}
                calls = {}

                def request(actual_region, profile, *command, timeout=90):
                    self.assertEqual((region, "observer"), (actual_region, profile))
                    calls[command] = calls.get(command, 0) + 1
                    if command in changes and (not second_pass or calls[command] == 2):
                        return changes[command]
                    return replies[command]

                argv = [
                    *flags,
                    *(arg for key in keys for arg in ("--retiring-key", key)),
                ]
                with (
                    patch("verify_aws_storage_encryption.aws", side_effect=request),
                    patch("builtins.print") as output,
                ):
                    status = main(argv)
                return status, json.loads(output.call_args.args[0]), calls

            status, report, calls = run([child_key, empty_key])
            self.assertEqual((status, report["status"]), (1, "retirement_dependency"))
            self.assertEqual(calls, {command: 2 for command in replies})
            self.assertEqual(
                report["inventory_sha256"], hashlib.sha256(raw.encode()).hexdigest()
            )
            by_vault = {vault["vault_arn"]: vault for vault in report["vaults"]}
            points = {
                point["recovery_point_arn"]: point
                for point in by_vault[standard]["recovery_points"]
            }
            self.assertEqual(points[child]["required_retiring_keys"], [child_key])
            self.assertEqual(points[child]["parent_recovery_point_arn"], parent)
            self.assertEqual(by_vault[empty]["required_retiring_keys"], [empty_key])
            self.assertIsNone(by_vault[air]["recovery_points"][0]["kms_key_arn"])
            self.assertEqual(by_vault[access]["source_vault_arn"], source)
            self.assertEqual(by_vault[access]["recovery_points"], [])

            status, report, _ = run([f"{key_base}/unused"])
            self.assertEqual((status, report["status"]), (0, "verified_clear"))
            for label, changes, second in (
                (
                    "partial vault listing",
                    {list_vaults: {**replies[list_vaults], "NextToken": "more"}},
                    False,
                ),
                ("missing child", {child_listing: {"RecoveryPoints": []}}, False),
                (
                    "missing encrypted child key",
                    {
                        child_listing: {
                            "RecoveryPoints": [
                                {**child_point, "EncryptionKeyArn": None},
                            ]
                        }
                    },
                    False,
                ),
                (
                    "changed child key",
                    {
                        child_listing: {
                            "RecoveryPoints": [
                                {**child_point, "EncryptionKeyArn": current},
                            ]
                        }
                    },
                    True,
                ),
                (
                    "child from another vault",
                    {
                        child_listing: {
                            "RecoveryPoints": [
                                {**child_point, "BackupVaultArn": air},
                            ]
                        }
                    },
                    False,
                ),
                (
                    "not yet stable",
                    {
                        child_listing: {
                            "RecoveryPoints": [
                                {**child_point, "Status": "CREATING"},
                            ]
                        }
                    },
                    False,
                ),
                (
                    "changed identity",
                    {("sts", "get-caller-identity"): {**identity, "UserId": "other"}},
                    True,
                ),
            ):
                with self.subTest(case=label):
                    status, report, _ = run(
                        [child_key], changes=changes, second_pass=second
                    )
                    if label == "changed child key":
                        self.assertEqual((status, report["status"]), (2, "unverified"))
                        self.assertEqual(
                            report["incomplete_reasons"],
                            ["backup_vault_confirmation_failed"],
                        )
                        observed = {v["vault_arn"]: v for v in report["vaults"]}
                        self.assertEqual(observed[standard], by_vault[standard])
                        self.assertEqual(observed[empty]["required_retiring_keys"], [])
                    else:
                        self.assertEqual(
                            (status, report), (2, {"status": "unverified"})
                        )

    def test_cloudtrail_pins_the_whole_batch_before_reading_any_event(self):
        with tempfile.TemporaryDirectory() as temp:
            first = Path(temp) / "write.json"
            second = Path(temp) / "read.json.gz"
            for changed in (first, second):
                with self.subTest(changed=changed):
                    first.write_text('{"Records":[{"eventID":"write"}]}')
                    second.write_bytes(
                        gzip.compress(b'{"Records":[{"eventID":"read"}]}')
                    )
                    with (
                        self.assertRaisesRegex(VerificationError, "inventory changed"),
                        cloudtrail_records([first, second]) as events,
                    ):
                        self.assertEqual(next(events), {"eventID": "write"})
                        # Change an unread input or a consumed input during
                        # verification. Both invalidate the same evidence.
                        if changed == first:
                            list(events)
                        replacement = Path(temp) / "replacement"
                        replacement.write_bytes(changed.read_bytes())
                        replacement.replace(changed)
                        list(events)
                    with cloudtrail_records([first, second]) as events:
                        self.assertEqual(
                            list(events), [{"eventID": "write"}, {"eventID": "read"}]
                        )

    def test_cloudtrail_streams_values_across_decode_boundaries(self):
        records = [
            {"eventID": "one", "nested": [{"field": '🎨"\\],['}]},
            {"eventID": "two"},
        ]
        body = (
            '{"metadata":-12.875e+12,"Re\\u0063ords":'
            + json.dumps(records, ensure_ascii=False)
            + ',"after":{"note":"ok"}} \t\n'
        )
        with tempfile.TemporaryDirectory() as temp:
            for compressed in (False, True):
                log = Path(temp) / ("events.json.gz" if compressed else "events.json")
                for encoding in ("utf-8", "utf-8-sig", "utf-16", "utf-32"):
                    data = body.encode(encoding)
                    log.write_bytes(gzip.compress(data) if compressed else data)
                    for block in (1, 3, 7, 16, 19, 32):
                        with (
                            self.subTest(
                                encoding=encoding, compressed=compressed, block=block
                            ),
                            patch.object(_LogReader, "_block", block),
                            cloudtrail_records([log]) as events,
                        ):
                            self.assertEqual(list(events), records)

    def test_cloudtrail_checks_tail_even_when_reader_stops_after_match(self):
        prefix = b'{"Records":[{"eventID":"one"}'
        with tempfile.TemporaryDirectory() as temp:
            log = Path(temp) / "events.json.gz"
            for tail in (
                b",]}",
                b',{"eventID":"two","eventID":"three"}]}',
                b'],"Re\\u0063ords":[]}',
                b'],"meta":{"tag":1,"tag":2}}',
                b'],"meta":1e}',
                b"]} {}",
                b"]}\x00",
                b"]",
            ):
                log.write_bytes(gzip.compress(prefix + tail))
                with (
                    self.subTest(tail=tail),
                    self.assertRaises(VerificationError),
                    cloudtrail_records([log]) as events,
                ):
                    self.assertEqual(next(events), {"eventID": "one"})
            log.write_bytes(gzip.compress(prefix + b"]}" + b" " * 200000)[:-4])
            with (
                self.assertRaises(VerificationError),
                cloudtrail_records([log]) as events,
            ):
                self.assertEqual(next(events), {"eventID": "one"})

    def test_cloudtrail_limits_one_value_independently_of_log_length(self):
        with (
            tempfile.TemporaryDirectory() as temp,
            patch.object(_LogReader, "_block", 16),
            patch.object(_LogReader, "_max_value", 128),
        ):
            log = Path(temp) / "events.json.gz"
            record = b'{"eventID":"one","data":"' + b"x" * 101 + b'"}'
            self.assertEqual(len(record), 128)
            log.write_bytes(
                gzip.compress(b'{"Records":[' + b",".join([record] * 2000) + b"]}")
            )
            with cloudtrail_records([log]) as events:
                self.assertEqual(sum(1 for _ in events), 2000)
            for bad in (record.replace(b"one", b"long"), b'{"field":"' + b"x" * 10000):
                log.write_bytes(gzip.compress(b'{"Records":[' + bad + b"]}"))
                with (
                    self.assertRaisesRegex(VerificationError, "read limit"),
                    cloudtrail_records([log]) as events,
                ):
                    list(events)

    def test_cloudtrail_rejects_ambiguous_or_malformed_data_logs(self):
        with tempfile.TemporaryDirectory() as temp:
            for suffix in (".json", ".json.gz"):
                log = Path(temp) / ("events" + suffix)
                for body in (
                    b'{"Records":[],"Records":[]}',
                    b'{"Records":[{"tlsDetails":{"keyExchange":"x","keyExchange":"y"}}]}',
                    b'{"Records":[{"requestParameters":["x"]}]}',
                    b'{"Records":[{"tlsDetails":"invalid"}]}',
                    b'{"Records":[{"eventID":[]}]}',
                    b'{"Records":[{"eventName":{}}]}',
                    b'{"Records":[{"eventSource":" "}]}',
                    b'{"Records":[false]}',
                    b'{"Records":{}}',
                    b'{"Records":[]',
                    b"null",
                ):
                    with self.subTest(suffix=suffix, body=body):
                        log.write_bytes(
                            gzip.compress(body) if suffix.endswith(".gz") else body
                        )
                        with (
                            self.assertRaises(VerificationError),
                            cloudtrail_records([log]) as events,
                        ):
                            list(events)
            log.write_bytes(gzip.compress(b'{"Records":[]}')[:-4])
            with (
                self.assertRaises(VerificationError),
                cloudtrail_records([log]) as events,
            ):
                list(events)

    def test_s3_hybrid_tls_checks_scoped_write_and_read(self):
        writer = ("91235988-eb87-476a-ac2c-0cdc244e6dca", "writer-arn")
        recovery = ("abcde202-ba1a-467c-b4ba-f729d45ae521", "recovery-arn")

        def event(operation, scope, group):
            return {
                "eventID": scope[0],
                "eventSource": "s3.amazonaws.com",
                "eventName": operation,
                "eventType": "AwsApiCall",
                "eventCategory": "Data",
                "awsRegion": "us-west-2",
                "userIdentity": {"arn": scope[1]},
                "requestParameters": {"bucketName": "backups", "key": "drill.afe"},
                "tlsDetails": {"tlsVersion": "TLSv1.3", "keyExchange": group},
            }

        write = event("PutObject", writer, "X25519MLKEM768")
        read = event("GetObject", recovery, "SecP384r1MLKEM1024")

        def check(*records, policy="require_hybrid", version=None):
            return verify_s3_tls(
                records,
                "us-west-2",
                "backups",
                "drill.afe",
                writer,
                recovery,
                policy,
                recovery_version=version,
            )

        # Fields outside the TLS report still participate in identity.
        detailed = {**read, "resources": [{"type": "object", "extra": "x" * 100000}]}
        reordered = dict(reversed(list(detailed.items())))
        self.assertEqual(check(write, detailed, reordered), check(write, read))
        for conflicting in (read, {**detailed, "resources": [{"type": "bucket"}]}):
            with self.assertRaisesRegex(VerificationError, "conflicting CloudTrail"):
                check(write, detailed, conflicting)

        # Simulate a streaming provider reusing an event dictionary.
        def reused():
            yield write
            yield detailed
            detailed["resources"].clear()
            yield detailed

        with self.assertRaisesRegex(VerificationError, "conflicting CloudTrail"):
            verify_s3_tls(
                reused(),
                "us-west-2",
                "backups",
                "drill.afe",
                writer,
                recovery,
                "require_hybrid",
            )

        result = check(read, write, read)
        self.assertEqual(result["write"]["event_id"], writer[0])
        self.assertEqual(result["read"]["key_exchange"], "SecP384r1MLKEM1024")
        self.assertEqual(result["object_key"], "drill.afe")
        pinned = {
            **read,
            "requestParameters": {**read["requestParameters"], "versionId": "v/1+"},
        }
        self.assertEqual(
            check(write, pinned, version="v/1+")["read"]["version"], "v/1+"
        )
        with tempfile.TemporaryDirectory() as temp:
            log = Path(temp) / "transfer.json.gz"
            log.write_bytes(
                gzip.compress(json.dumps({"Records": [write, pinned]}).encode())
            )
            argv = [
                "--region",
                "us-west-2",
                "s3-tls",
                "--bucket",
                "backups",
                "--object-key",
                "drill.afe",
                "--recovery-version-id",
                "v/1+",
                "--writer-event-id",
                writer[0],
                "--writer-principal",
                writer[1],
                "--recovery-event-id",
                recovery[0],
                "--recovery-principal",
                recovery[1],
                "--cloudtrail-log",
                str(log),
            ]
            with patch("builtins.print") as output:
                self.assertEqual(main(argv), 0)
                self.assertEqual(
                    json.loads(output.call_args.args[0]),
                    check(write, pinned, version="v/1+"),
                )
                self.assertEqual(main(argv + ["--tls-policy", "require_mlkem1024"]), 1)
                self.assertEqual(main(argv + ["--writer-principal", " "]), 1)
            # Log rotation can split a retry and a conflicting record across
            # files. Neither ordering should produce a successful CLI report.
            other_log = Path(temp) / "other.json"
            attempt = dict(pinned, eventID="range")
            other_log.write_text(
                json.dumps({"Records": [dict(attempt, eventName="HeadObject")]})
            )
            log.write_bytes(
                gzip.compress(
                    json.dumps({"Records": [write, pinned, attempt]}).encode()
                )
            )
            for first, second in ((log, other_log), (other_log, log)):
                args = [*argv[:-1], str(first), "--cloudtrail-log", str(second)]
                with patch("builtins.print") as output:
                    self.assertEqual(main(args), 1)
                    output.assert_called_once()
                    self.assertIn("conflicting CloudTrail", output.call_args.args[0])
        # Recovery probes before and after transfer, and cleanup on an
        # abandoned write, must not silently use weaker TLS.
        head = {**pinned, "eventID": "head", "eventName": "HeadObject"}
        probe = {**write, "eventID": "probe", "eventName": "HeadObject"}
        abort = event("AbortMultipartUpload", ("abort", writer[1]), "X25519MLKEM768")
        abort["requestParameters"]["uploadId"] = "old"
        abort["errorCode"] = "NoSuchUpload"
        for call in (head, probe, abort):
            with (
                self.subTest(call=call["eventID"]),
                self.assertRaisesRegex(VerificationError, "required hybrid TLS"),
            ):
                check(write, pinned, {**call, "tlsDetails": {}}, version="v/1+")
        extra = check(write, pinned, head, probe, abort, version="v/1+")[
            "additional_attempts"
        ]
        self.assertEqual(
            [(row["event_id"], row["succeeded"]) for row in extra],
            [("abort", False), ("head", True), ("probe", True)],
        )
        self.assertEqual(extra[1]["version"], "v/1+")
        with self.assertRaisesRegex(VerificationError, "expected version"):
            check(
                write,
                pinned,
                {**head, "requestParameters": read["requestParameters"]},
                version="v/1+",
            )
        with self.assertRaisesRegex(VerificationError, "missing CloudTrail"):
            check(write, head)

        # A successful single PUT can follow a failed multipart upload.
        abandoned = event("UploadPart", ("abandoned", writer[1]), "x25519")
        abandoned["requestParameters"].update(uploadId="old", partNumber=1)
        with self.assertRaisesRegex(VerificationError, "required hybrid TLS"):
            check(abandoned, write, pinned)
        retry = {**write, "eventID": "writer-retry", "errorCode": "SlowDown"}
        ranged = {**pinned, "eventID": "range", "requestID": "second-range"}
        unrelated = {
            **ranged,
            "eventID": "unrelated",
            "userIdentity": {"arn": "other-reader"},
            "tlsDetails": {},
        }
        other_key = {
            **read,
            "eventID": "other-key",
            "requestParameters": {"bucketName": "backups", "key": "other.afe"},
            "tlsDetails": {},
        }
        verified = check(
            retry, pinned, ranged, write, unrelated, other_key, ranged, version="v/1+"
        )["additional_attempts"]
        self.assertEqual(
            [(row["operation"], row["succeeded"]) for row in verified],
            [("GetObject", True), ("PutObject", False)],
        )
        self.assertEqual(verified[0]["version"], "v/1+")
        for attempt in (retry, ranged):
            other = {**other_key, "eventID": attempt["eventID"]}
            for pair in ((other, attempt), (attempt, other)):
                with self.assertRaisesRegex(
                    VerificationError, "conflicting CloudTrail"
                ):
                    check(write, pinned, *pair)
            # A repeated ID outside the drill does not affect its evidence.
            self.assertEqual(check(write, read, other, other), result)
            with self.subTest(attempt=attempt["eventID"]):
                with self.assertRaisesRegex(VerificationError, "required hybrid TLS"):
                    check(
                        write,
                        pinned,
                        {
                            **attempt,
                            "tlsDetails": {
                                "tlsVersion": "TLSv1.3",
                                "keyExchange": "x25519",
                            },
                        },
                    )
                with self.assertRaisesRegex(VerificationError, "missing S3 transfer"):
                    check(write, pinned, {**attempt, "eventID": ""})
                with self.assertRaisesRegex(
                    VerificationError, "conflicting CloudTrail"
                ):
                    check(write, pinned, attempt, {**attempt, "tlsDetails": {}})
        with self.assertRaisesRegex(VerificationError, "expected version"):
            check(write, pinned, {**read, "eventID": "unpinned"}, version="v/1+")
        with self.assertRaisesRegex(VerificationError, "missing CloudTrail"):
            check(retry, pinned, ranged)
        for read_event in (read, pinned):
            with (
                self.subTest(read_event=read_event),
                self.assertRaisesRegex(
                    VerificationError, "did not request the expected version"
                ),
            ):
                check(write, read_event, version="other")
        for version in ("null", " ", "v\0", "v\ud800"):
            with (
                self.subTest(version=version),
                self.assertRaisesRegex(VerificationError, "non-null"),
            ):
                matching = dict(
                    pinned,
                    requestParameters=dict(
                        pinned["requestParameters"], versionId=version
                    ),
                )
                check(write, matching, version=version)
        for key in ("", "object\0", "object\ud800"):
            with (
                self.subTest(key=key),
                self.assertRaisesRegex(VerificationError, "object key"),
            ):
                verify_s3_tls(
                    [
                        dict(
                            row,
                            requestParameters=dict(row["requestParameters"], key=key),
                        )
                        for row in (write, read)
                    ],
                    "us-west-2",
                    "backups",
                    key,
                    writer,
                    recovery,
                    "require_hybrid",
                )
        with self.assertRaisesRegex(VerificationError, "required hybrid TLS"):
            check(write, read, policy="require_mlkem1024")
        with self.assertRaisesRegex(VerificationError, "missing CloudTrail record"):
            check(write)
        with self.assertRaisesRegex(
            VerificationError, "conflicting CloudTrail records"
        ):
            check(write, read, {**read, "eventName": "HeadObject"})

        for field, value in {
            "eventSource": "kms.amazonaws.com",
            "eventName": "HeadObject",
            "eventCategory": "Management",
            "awsRegion": "us-east-1",
            "errorCode": "AccessDenied",
            "userIdentity": {"arn": recovery[1], "invokedBy": "s3.amazonaws.com"},
            "requestParameters": {"bucketName": "backups", "key": "other.afe"},
            "tlsDetails": {"tlsVersion": "TLSv1.3", "keyExchange": "x25519"},
        }.items():
            with self.subTest(field=field), self.assertRaises(VerificationError):
                check(write, {**read, field: value})

    def test_s3_multipart_tls_checks_every_part_and_retry(self):
        writer = ("complete", "writer-arn")
        recovery = ("get", "recovery-arn")
        upload_id = "drill-upload"
        group = "SecP384r1MLKEM1024"

        def event(operation, event_id, principal, **params):
            return {
                "eventID": event_id,
                "eventSource": "s3.amazonaws.com",
                "eventName": operation,
                "eventType": "AwsApiCall",
                "eventCategory": "Data",
                "awsRegion": "us-west-2",
                "userIdentity": {"arn": principal},
                "requestParameters": {
                    "bucketName": "backups",
                    "key": "drill.afe",
                    **params,
                },
                "tlsDetails": {"tlsVersion": "TLSv1.3", "keyExchange": group},
            }

        complete = event("CompleteMultipartUpload", *writer, uploadId=upload_id)
        read = event("GetObject", *recovery)
        first = event(
            "UploadPart", "part-1", writer[1], uploadId=upload_id, partNumber="1"
        )
        second = event(
            "UploadPart", "part-2", writer[1], uploadId=upload_id, partNumber=2
        )
        retry = {**second, "eventID": "part-2-retry", "errorCode": "SlowDown"}
        unrelated = event(
            "UploadPart", "other", writer[1], uploadId="other", partNumber=2
        )

        def check(*parts, completion=complete):
            return verify_s3_tls(
                [read, completion, *parts],
                "us-west-2",
                "backups",
                "drill.afe",
                writer,
                recovery,
                "require_mlkem1024",
                multipart=(upload_id, 2),
            )

        result = check(retry, unrelated, first, second, first)
        self.assertEqual(result["write"]["event_id"], writer[0])
        self.assertEqual(
            [(part["part_number"], part["succeeded"]) for part in result["parts"]],
            [(1, True), (2, True), (2, False)],
        )
        other = {**first, "eventName": "HeadObject"}
        for pair in ((other, first), (first, other)):
            with self.assertRaisesRegex(VerificationError, "conflicting CloudTrail"):
                check(*pair, second)
        create = event("CreateMultipartUpload", "create", writer[1])
        finish_retry = {**complete, "eventID": "retry", "errorCode": "SlowDown"}
        another_read = {**read, "eventID": "second-read"}
        other_upload = event(
            "CompleteMultipartUpload", "other-completion", writer[1], uploadId="other"
        )
        attempts = check(
            first,
            second,
            create,
            finish_retry,
            another_read,
            other_upload,
            unrelated,
        )["additional_attempts"]
        self.assertEqual(
            [(row["event_id"], row["succeeded"]) for row in attempts],
            [
                ("create", True),
                ("other", True),
                ("other-completion", True),
                ("retry", False),
                ("second-read", True),
            ],
        )
        for attempt in (create, finish_retry, another_read, other_upload, unrelated):
            with self.subTest(attempt=attempt["eventID"]):
                with self.assertRaisesRegex(VerificationError, "required hybrid TLS"):
                    check(
                        first,
                        second,
                        {
                            **attempt,
                            "tlsDetails": {
                                "tlsVersion": "TLSv1.3",
                                "keyExchange": "X25519MLKEM768",
                            },
                        },
                    )
        with self.assertRaisesRegex(VerificationError, "missing its upload ID"):
            check(first, second, event("CompleteMultipartUpload", "no-id", writer[1]))
        with self.assertRaisesRegex(VerificationError, "missing successful"):
            check(first, unrelated, retry)
        with self.assertRaisesRegex(VerificationError, "required hybrid TLS"):
            check(
                first,
                second,
                {
                    **retry,
                    "tlsDetails": {**retry["tlsDetails"], "keyExchange": "x25519"},
                },
            )
        with self.assertRaisesRegex(VerificationError, "expected direct S3 call"):
            check(first, second, {**retry, "eventName": "UploadPartCopy"})
        with self.assertRaisesRegex(VerificationError, "expected part range"):
            check(
                first,
                second,
                {
                    **retry,
                    "requestParameters": {
                        **retry["requestParameters"],
                        "partNumber": "3",
                    },
                },
            )
        with self.assertRaisesRegex(
            VerificationError, "conflicting CloudTrail records"
        ):
            check(first, second, {**second, "errorCode": "SlowDown"})
        with self.assertRaisesRegex(VerificationError, "expected upload ID"):
            check(
                first,
                second,
                completion={
                    **complete,
                    "requestParameters": {
                        **complete["requestParameters"],
                        "uploadId": "other",
                    },
                },
            )

    @staticmethod
    def _kms_pair():
        key = "arn:aws:kms:us-west-2:123456789012:key/example"
        writer = ("91235988-eb87-476a-ac2c-0cdc244e6dca", "writer-arn")
        recovery = ("abcde202-ba1a-467c-b4ba-f729d45ae521", "recovery-arn")

        def event(operation, scope, group):
            return {
                "eventID": scope[0],
                "eventSource": "kms.amazonaws.com",
                "eventName": operation,
                "eventType": "AwsApiCall",
                "awsRegion": "us-west-2",
                "userIdentity": {"arn": scope[1]},
                "resources": [{"ARN": key}],
                "requestParameters": {
                    "encryptionAlgorithm": "SYMMETRIC_DEFAULT",
                    "encryptionContext": {"antfly-envelope-v1": "a" * 64},
                },
                "tlsDetails": {"tlsVersion": "TLSv1.3", "keyExchange": group},
            }

        wrap = event("Encrypt", writer, "SecP384r1MLKEM1024")
        unwrap = event("Decrypt", recovery, "X25519MLKEM768")
        return key, writer, recovery, wrap, unwrap

    def test_kms_hybrid_tls_checks_exact_pair_and_context(self):
        key, writer, recovery, wrap, unwrap = self._kms_pair()

        def page(record):
            return {
                "Events": [
                    {
                        "EventId": record["eventID"],
                        "CloudTrailEvent": json.dumps(record),
                    }
                ],
            }

        def check(*pages, policy="require_hybrid"):
            audit = Mock(side_effect=pages)
            result = verify_kms_tls(audit, "us-west-2", key, writer, recovery, policy)
            self.assertEqual(audit.call_count, 2)
            for call, scope in zip(audit.call_args_list, (writer, recovery)):
                self.assertEqual(
                    call.args[:3],
                    (
                        "cloudtrail",
                        "lookup-events",
                        "--lookup-attributes",
                    ),
                )
                self.assertEqual(
                    json.loads(call.args[3]),
                    [{"AttributeKey": "EventId", "AttributeValue": scope[0]}],
                )
                self.assertEqual(call.args[4:], ("--no-paginate",))
            return result

        result = check(page(wrap), page(unwrap))
        self.assertEqual(
            check(
                page(wrap),
                page(
                    dict(
                        unwrap,
                        eventCategory="Management",
                        resources=[
                            dict(
                                ARN=key, accountId="123456789012", type="AWS::KMS::Key"
                            )
                        ],
                        requestParameters=dict(unwrap["requestParameters"], keyId=key),
                    )
                ),
            ),
            result,
        )
        self.assertEqual(result["wrap"]["key_exchange"], "SecP384r1MLKEM1024")
        self.assertEqual(result["unwrap"]["key_exchange"], "X25519MLKEM768")
        self.assertNotIn("a" * 64, json.dumps(result))
        with self.assertRaisesRegex(VerificationError, "required hybrid TLS"):
            check(page(wrap), page(unwrap), policy="require_mlkem1024")
        for response in (
            {},
            [],
            {"Events": None},
            dict(page(unwrap), NextToken=[]),
            dict(page(unwrap), IsTruncated=True),
            dict(page(unwrap), Error={"Code": "Partial"}),
        ):
            with self.subTest(response=response), self.assertRaises(VerificationError):
                check(page(wrap), response)
        for encoded in (
            json.dumps(unwrap).replace(
                '"keyExchange":', '"keyExchange":"x","keyExchange":'
            ),
            json.dumps({**unwrap, "resources": ["invalid"]}),
            json.dumps(
                {**unwrap, "requestParameters": {"encryptionContext": "invalid"}}
            ),
            "null",
        ):
            with self.subTest(event=encoded), self.assertRaises(VerificationError):
                malformed = page(unwrap)
                malformed["Events"][0]["CloudTrailEvent"] = encoded
                check(page(wrap), malformed)
        with self.assertRaisesRegex(VerificationError, "separate"):
            verify_kms_tls(Mock(), "us-west-2", key, writer, writer, "require_hybrid")
        for invalid in ("writer-arn ", "writer\narn"):
            audit = Mock()
            with (
                self.subTest(principal=invalid),
                self.assertRaisesRegex(VerificationError, "principal"),
            ):
                verify_kms_tls(
                    audit,
                    "us-west-2",
                    key,
                    (writer[0], invalid),
                    recovery,
                    "require_hybrid",
                )
            audit.assert_not_called()
        for invalid in (
            key.replace("us-west-2", "us-east-1"),
            key.replace(":key/", ":alias/"),
        ):
            audit = Mock()
            with (
                self.subTest(key=invalid),
                self.assertRaisesRegex(VerificationError, "immutable"),
            ):
                verify_kms_tls(
                    audit, "us-west-2", invalid, writer, recovery, "require_hybrid"
                )
            audit.assert_not_called()
        stronger_unwrap = dict(unwrap, tlsDetails=wrap["tlsDetails"])
        check(page(wrap), page(stronger_unwrap), policy="require_mlkem1024")

        for key_name, wrong in {
            "eventSource": "s3.amazonaws.com",
            "eventName": "Encrypt",
            "eventType": "AwsServiceEvent",
            "eventID": writer[0],
            "awsRegion": "us-east-1",
            "errorCode": "AccessDenied",
            "resources": [{"ARN": "different-key"}],
            "userIdentity": {"arn": writer[1]},
            "requestParameters": {},
            "tlsDetails": {},
        }.items():
            with self.subTest(field=key_name), self.assertRaises(VerificationError):
                check(page(wrap), page({**unwrap, key_name: wrong}))
        for tls in (
            {"tlsVersion": "TLSv1.2", "keyExchange": "X25519MLKEM768"},
            {"tlsVersion": "TLSv1.3", "keyExchange": "X25519"},
        ):
            with (
                self.subTest(tls=tls),
                self.assertRaisesRegex(VerificationError, "required hybrid TLS"),
            ):
                check(page(wrap), page({**unwrap, "tlsDetails": tls}))
        service_call = {
            **unwrap,
            "userIdentity": {"arn": recovery[1], "invokedBy": "s3.amazonaws.com"},
        }
        with self.assertRaisesRegex(VerificationError, "expected direct KMS call"):
            check(page(wrap), page(service_call))
        for record in (wrap, unwrap):
            # An otherwise matching context with an additional attribute
            # cannot be a direct request from the Antfly KMS client.
            params = record["requestParameters"]
            extra = {
                **record,
                "requestParameters": {
                    **params,
                    "encryptionContext": {
                        **params["encryptionContext"],
                        "tenant": "another",
                    },
                },
            }
            with (
                self.subTest(operation=record["eventName"]),
                self.assertRaisesRegex(VerificationError, "Antfly envelope binding"),
            ):
                check(
                    page(extra if record is wrap else wrap),
                    page(extra if record is unwrap else unwrap),
                )
        with self.assertRaisesRegex(VerificationError, "different Antfly envelope"):
            other_context = {
                **unwrap["requestParameters"],
                "encryptionContext": {"antfly-envelope-v1": "b" * 64},
            }
            check(page(wrap), page({**unwrap, "requestParameters": other_context}))
        with self.assertRaisesRegex(
            VerificationError, "expected one CloudTrail record"
        ):
            check(page(wrap), {"Events": []})

    def test_kms_tls_offline_matches_lookup_without_aws(self):
        key, writer, recovery, wrap, unwrap = self._kms_pair()
        argv = [
            "--region",
            "us-west-2",
            "kms-tls",
            "--key-arn",
            key,
            "--writer-event-id",
            writer[0],
            "--writer-principal",
            writer[1],
            "--recovery-event-id",
            recovery[0],
            "--recovery-principal",
            recovery[1],
        ]
        pages = [
            {
                "Events": [
                    {"EventId": row["eventID"], "CloudTrailEvent": json.dumps(row)}
                ]
            }
            for row in (wrap, unwrap)
        ]
        with (
            patch("verify_aws_storage_encryption.aws", side_effect=pages) as audit,
            patch("builtins.print") as output,
        ):
            self.assertEqual(main(argv), 0)
            self.assertEqual(audit.call_count, 2)
            expected = json.loads(output.call_args.args[0])

        with (
            tempfile.TemporaryDirectory() as temp,
            patch(
                "verify_aws_storage_encryption.aws",
                side_effect=AssertionError("unexpected AWS request"),
            ),
        ):
            first = Path(temp) / "first.json"
            second = Path(temp) / "second.json.gz"
            first.write_text(json.dumps({"Records": [wrap]}))
            unrelated = dict(unwrap, eventID="unrelated", tlsDetails={})
            repeated = dict(reversed(list(wrap.items())))

            def write_log(*rows):
                second.write_bytes(
                    gzip.compress(json.dumps({"Records": rows}).encode())
                )

            def replay(*flags, reverse=False, success=False):
                args = argv.copy()
                for path in (second, first) if reverse else (first, second):
                    args.extend(["--cloudtrail-log", str(path)])
                with patch("builtins.print") as output:
                    self.assertEqual(main([*args, *flags]), 0 if success else 1)
                    output.assert_called_once()
                    line = output.call_args.args[0]
                    self.assertNotIn("a" * 64, line)
                    if success:
                        self.assertEqual(json.loads(line), expected)
                    else:
                        self.assertIn("verification failed", line)

            # A missing log cannot trigger a fallback to the ambient AWS identity.
            replay()
            write_log(unrelated, unwrap, repeated)
            replay(success=True)
            replay(reverse=True, success=True)
            replay("--tls-policy", "require_mlkem1024")
            replay("--writer-principal", "another-writer")
            replay("--key-arn", "another-key")
            replay("--writer-event-id", "invalid-id")
            replay("--writer-event-id", recovery[0])
            second.write_bytes(second.read_bytes()[:-4])
            replay()
            # A record can conflict even when its TLS fields are identical.
            write_log(unwrap, dict(wrap, requestID="different"))
            replay()
            replay(reverse=True)
            write_log(unrelated, wrap)
            replay()
            other = key.replace("example", "different")
            for field, value in (
                ("eventName", "Encrypt"),
                ("eventSource", "s3.amazonaws.com"),
                ("eventCategory", "Data"),
                ("awsRegion", "us-east-1"),
                ("resources", [{"ARN": key}, {"ARN": other}]),
                ("resources", [{"ARN": key, "accountId": "999999999999"}]),
                ("resources", [{"ARN": key, "type": "AWS::S3::Object"}]),
                ("requestParameters", dict(unwrap["requestParameters"], keyId=other)),
                ("errorCode", "AccessDenied"),
                ("userIdentity", dict(arn=recovery[1], invokedBy="s3.amazonaws.com")),
                ("tlsDetails", dict(tlsVersion="TLSv1.3", keyExchange="X25519")),
                (
                    "requestParameters",
                    dict(
                        unwrap["requestParameters"],
                        encryptionContext={"antfly-envelope-v1": "b" * 64},
                    ),
                ),
                (
                    "requestParameters",
                    {
                        **unwrap["requestParameters"],
                        "encryptionContext": {
                            "antfly-envelope-v1": "a" * 64,
                            "extra": "value",
                        },
                    },
                ),
            ):
                with self.subTest(field=field):
                    write_log(dict(unwrap, **{field: value}))
                    replay()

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
                    "KmsKeyId": key,
                    "Encrypted": True,
                    "Attachments": [
                        {"InstanceId": "i-node", "State": "attached", "Device": dev}
                    ],
                }
                for vol, dev, key in [
                    ("vol-b", "/dev/b", "scratch-key"),
                    ("vol-a", "/dev/a", "data-key"),
                ]
            ]
        }
        keys = {"data-key", "scratch-key"}
        run = Mock(side_effect=[attachments, volumes, attachments])
        report = verify_node(run, "i-node", keys)
        self.assertEqual(report["verified_ebs_volumes"], ["vol-a", "vol-b"])
        self.assertEqual(
            report["ebs_volume_evidence"],
            [
                {"volume_id": "vol-a", "device": "/dev/a", "kms_key_arn": "data-key"},
                {
                    "volume_id": "vol-b",
                    "device": "/dev/b",
                    "kms_key_arn": "scratch-key",
                },
            ],
        )
        duplicate = {**volumes["Volumes"][0], "Encrypted": False}
        ambiguous = {"Volumes": [duplicate, *volumes["Volumes"]]}
        with self.assertRaisesRegex(VerificationError, "volume inventory differs"):
            verify_node(Mock(side_effect=[attachments, ambiguous]), "i-node", keys)
        run = Mock(side_effect=[attachments, volumes, {"Reservations": []}])
        with self.assertRaises(VerificationError):
            verify_node(run, "i-node", keys)
        volumes["Volumes"][1]["Encrypted"] = False
        with self.assertRaises(VerificationError):
            verify_node(Mock(side_effect=[attachments, volumes]), "i-node", keys)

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
            "Attachments": [
                {"InstanceId": "i-recovery", "State": "attached", "Device": "/dev/sdf"}
            ],
        }

        def instance(device="/dev/sdf", attachment="attached", state="running"):
            return {
                "Reservations": [
                    {
                        "Instances": [
                            {
                                "InstanceId": "i-recovery",
                                "State": {"Name": state},
                                "BlockDeviceMappings": [
                                    {
                                        "DeviceName": device,
                                        "Ebs": {
                                            "VolumeId": "vol-new",
                                            "Status": attachment,
                                        },
                                    }
                                ],
                            }
                        ]
                    }
                ]
            }

        def check(snapshots, volumes, first=None, last=None):
            request = Mock(
                side_effect=[
                    first or instance(),
                    {"Snapshots": snapshots},
                    {"Volumes": volumes},
                    last or instance(),
                ]
            )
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
                request.call_args_list[1].args,
                (
                    "ec2",
                    "describe-snapshots",
                    "--snapshot-ids",
                    "snap-copy",
                    "--owner-ids",
                    "backup-account",
                ),
            )
            self.assertEqual(
                request.call_args_list[2].args,
                ("ec2", "describe-volumes", "--volume-ids", "vol-new"),
            )
            for index in (0, 3):
                self.assertEqual(
                    request.call_args_list[index].args,
                    ("ec2", "describe-instances", "--instance-ids", "i-recovery"),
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
            (
                "Attachments",
                [
                    {
                        "InstanceId": "i-recovery",
                        "State": "attached",
                        "Device": "/dev/sdg",
                    }
                ],
            ),
        ):
            with self.subTest(volume_field=field), self.assertRaises(VerificationError):
                check([snapshot], [{**volume, field: value}])
        for snapshots, volumes in (([], [volume]), ([snapshot], [])):
            with self.assertRaises(VerificationError):
                check(snapshots, volumes)
        with self.assertRaisesRegex(VerificationError, "single running instance"):
            check([snapshot], [volume], first=instance(state="stopped"))
        with self.assertRaisesRegex(VerificationError, "not attached on the instance"):
            check([snapshot], [volume], last=instance(attachment="detaching"))
        with self.assertRaisesRegex(VerificationError, "attachment changed"):
            check([snapshot], [volume], last=instance(device="/dev/sdg"))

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
        report = check(recovery)
        self.assertEqual(report["version"], "v2")
        self.assertEqual(report["object_key"], "a/backup.afe")
        self.assertEqual(report["bucket_owner"], "owner")
        self.assertEqual(report["etag"], '"etag"')
        self.assertEqual(report["bucket_key_arn"], "current")
        self.assertEqual(report["object_key_arn"], "historical")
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
            {**head, "ContentLength": True},
            {**head, "ContentLength": 52.0},
            {**head, "ETag": ""},
            {**head, "DeleteMarker": True},
        ):
            with self.assertRaises(VerificationError):
                check(Mock(side_effect=[invalid]))
        with self.assertRaises(VerificationError):
            check(Mock(side_effect=[head, VerificationError("get denied")]))
        for invalid in (
            {**read, "VersionId": "v3"},
            {**read, "ContentLength": True},
            {**read, "DeleteMarker": True},
        ):
            with self.assertRaises(VerificationError):
                check(Mock(side_effect=[head, invalid]))

        # A matching KMS ARN cannot override contradictory encryption
        # metadata. Both observations must describe the same version.
        for extra in (
            {"SSECustomerAlgorithm": "AES256"},
            {"SSECustomerKeyMD5": None},
            {"BucketKeyEnabled": 1},
            {"BucketKeyEnabled": None},
            {"BucketKeyEnabled": True, "ServerSideEncryption": "aws:kms:dsse"},
        ):
            for point in ("head", "read"):
                with self.subTest(point=point, extra=extra):
                    recovery = Mock(
                        side_effect=[
                            head | extra if point == "head" else head,
                            read | extra if point == "read" else read,
                        ]
                    )
                    with self.assertRaises(VerificationError):
                        check(recovery)
                    self.assertEqual(recovery.call_count, 1 if point == "head" else 2)
        with self.assertRaises(VerificationError):
            check(Mock(side_effect=[head, dict(read, BucketKeyEnabled=True)]))
        rule = default["ServerSideEncryptionConfiguration"]["Rules"][0]
        policy = rule["ApplyServerSideEncryptionByDefault"]
        for algorithm, enabled in (
            ("aws:kms", None),
            ("aws:kms", 0),
            ("aws:kms:dsse", True),
        ):
            policy["SSEAlgorithm"] = algorithm
            rule["BucketKeyEnabled"] = enabled
            with self.subTest(algorithm=algorithm, enabled=enabled):
                with self.assertRaises(VerificationError):
                    check(Mock(side_effect=[head, read]))
        # Older versions need not use the bucket's current encryption mode.
        policy["SSEAlgorithm"] = "aws:kms:dsse"
        rule["BucketKeyEnabled"] = False
        enabled = {"BucketKeyEnabled": True}
        report = check(Mock(side_effect=[head | enabled, read | enabled]))
        self.assertTrue(report["object_bucket_key_enabled"])
        self.assertFalse(report["bucket_key_enabled"])
        self.assertEqual(report["bucket_encryption"], "aws:kms:dsse")
        policy["SSEAlgorithm"] = "aws:kms"
        del rule["BucketKeyEnabled"]

        role_id = "AROAEXAMPLERECOVERY"
        identity = {
            "Arn": "arn:aws:sts::123456789012:assumed-role/recovery/restore-job",
            "Account": "123456789012",
            "UserId": f"{role_id}:restore-job",
        }

        def check_role(*responses, expected=role_id):
            recovery = Mock(side_effect=responses)
            audit = Mock(return_value=default)
            return verify_s3_recovery(
                audit,
                recovery,
                "bucket",
                "owner",
                "a/backup.afe",
                "v2",
                "current",
                "historical",
                role_id=expected,
            )

        unpinned = check_role(identity, head, read, identity, expected=None)
        self.assertNotIn("recovery_role_id", unpinned)
        with self.assertRaisesRegex(VerificationError, "identity changed"):
            check_role(
                identity, head, read, {**identity, "UserId": "other"}, expected=None
            )

        report = check_role(identity, head, read, identity)
        self.assertEqual(report["recovery_principal"], identity["Arn"])
        self.assertEqual(report["recovery_role_id"], role_id)
        for other in (
            {**identity, "UserId": "AROARECREATEDROLE:restore-job"},
            {**identity, "Arn": "arn:aws:iam::123456789012:user/recovery"},
            {**identity, "Account": "234567890123"},
        ):
            # Wrong or malformed credentials stop before any S3 request.
            with (
                self.subTest(identity=other),
                self.assertRaisesRegex(
                    VerificationError, "do not match the expected IAM role"
                ),
            ):
                check_role(other)
        with self.assertRaisesRegex(VerificationError, "identity changed"):
            check_role(
                identity,
                head,
                read,
                {
                    **identity,
                    "Arn": identity["Arn"].replace("/restore-job", "/another-session"),
                },
            )

        argv = [
            "verify_aws_storage_encryption.py",
            "--region",
            "us-west-2",
            "--profile",
            "audit",
            "s3",
            "--bucket",
            "bucket",
            "--bucket-owner",
            "owner",
            "--object-key",
            "a/backup.afe",
            "--version-id",
            "v2",
            "--bucket-key-arn",
            "current",
            "--object-key-arn",
            "historical",
            "--ambient-recovery",
            "--recovery-role-id",
            role_id,
        ]
        with (
            patch("sys.argv", argv),
            patch(
                "verify_aws_storage_encryption.aws",
                side_effect=[identity, default, head, read, identity],
            ) as invoke,
            patch("builtins.print") as output,
        ):
            self.assertEqual(main(), 0)
            self.assertEqual(
                [(call.args[1], call.args[2:4]) for call in invoke.call_args_list],
                [
                    (None, ("sts", "get-caller-identity")),
                    ("audit", ("s3api", "get-bucket-encryption")),
                    (None, ("s3api", "head-object")),
                    (None, ("s3api", "get-object")),
                    (None, ("sts", "get-caller-identity")),
                ],
            )
            self.assertEqual(
                json.loads(output.call_args.args[0])["recovery_role_id"], role_id
            )

    @unittest.skipUnless(
        os.environ.get("ANTFLY_BIN"), "requires the packaged Antfly CLI"
    )
    def test_pinned_s3_restore_reopens_real_protected_lite(self):
        cli = Path(os.environ["ANTFLY_BIN"]).resolve()
        role_id = "AROAEXAMPLERECOVERY"
        identity = {
            "Arn": "arn:aws:sts::123456789012:assumed-role/recovery/restore-job",
            "Account": "123456789012",
            "UserId": f"{role_id}:restore-job",
        }
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scratch = root / "scratch"
            scratch.mkdir()
            marker = secrets.token_hex(24)
            document = {"z": marker, "a": "café"}
            document_hash = hashlib.sha256(
                json.dumps(
                    document, sort_keys=True, separators=(",", ":"), ensure_ascii=True
                ).encode()
            ).hexdigest()

            # Use a versioned application reference independent of S3's
            # provider key. The local keyring supplies the test material.
            family = "projects/my-project/locations/us/keyRings/r/cryptoKeys/archive"
            archive_id = family + "/cryptoKeyVersions/7"

            def new_keyring(name, key_id=None):
                path = root / f"{name}.json"
                name = key_id or name
                path.touch(mode=0o600)
                path.write_text(
                    json.dumps(
                        {
                            "active": name,
                            "keys": [{"id": name, "key": secrets.token_hex(32)}],
                        }
                    )
                )
                return path

            writer = new_keyring("writer")
            archive_keyring = new_keyring("archive", archive_id)
            file_keyring = new_keyring("destination")
            previous = root / "previous.afe"
            previous_id = family + "/cryptoKeyVersions/6"
            previous_keyring = new_keyring("previous", previous_id)
            source = root / "source.aflite"
            backup = root / "retained.afe"
            replacement = root / "replacement.afe"
            write = root / "write.json"
            from recovery.archives import lite_probe_digest

            approved_probe = lite_probe_digest("canary", document_hash)
            write.write_text(
                json.dumps({"inserts": {"canary": document, "alternate": document}})
            )
            for command in (
                ("init", source),
                ("batch", source, "--file", write),
                *(
                    (
                        "backup",
                        source,
                        "--out",
                        path,
                        "--keyring",
                        previous_keyring if path == previous else archive_keyring,
                        "--cipher",
                        "aes256-gcm",
                    )
                    for path in (backup, replacement, previous)
                ),
            ):
                subprocess.run(
                    [
                        str(cli),
                        "lite",
                        "--file-keyring",
                        str(writer),
                        *map(str, command),
                    ],
                    capture_output=True,
                    check=True,
                    cwd=root,
                    timeout=30,
                )
            retained = backup.read_bytes()
            substitute = replacement.read_bytes()
            self.assertNotEqual(retained, substitute)
            digest = hashlib.sha256(retained).hexdigest()
            historical = previous.read_bytes()
            self.assertEqual(len(historical), len(retained))
            for path in (source, writer, backup, replacement, write, previous):
                path.unlink()

            def run(
                drill_archive,
                *,
                archive_hash=digest,
                row_hash=document_hash,
                row_key="canary",
                version="v2",
                after_verify=None,
                change_recovery_session=False,
                changed_after_read=None,
            ):
                argv = [
                    "--region",
                    "us-west-2",
                    "--profile",
                    "audit",
                    "s3-restore",
                    "--deployment",
                    "offline",
                    "--run-id",
                    "restore-1",
                    "--bucket",
                    "backups",
                    "--bucket-owner",
                    "123456789012",
                    "--object-key",
                    "retained.afe",
                    "--version-id",
                    "v2",
                    "--bucket-key-arn",
                    "current",
                    "--object-key-arn",
                    "historical",
                    "--recovery-role-id",
                    role_id,
                    "--antfly",
                    str(cli),
                    "--archive-keyring",
                    str(archive_keyring),
                    "--file-keyring",
                    str(file_keyring),
                    "--scratch-dir",
                    str(scratch),
                    "--archive-sha256",
                    archive_hash,
                    "--archive-size",
                    str(len(retained)),
                    "--document-key",
                    row_key,
                    "--document-sha256",
                    row_hash,
                ]
                read = {
                    "ContentLength": len(drill_archive),
                    "VersionId": version,
                    "ETag": '"etag"',
                    "ServerSideEncryption": "aws:kms",
                    "SSEKMSKeyId": "historical",
                }

                document_read = False
                if changed_after_read == "mount":
                    mounted = root / "mounted-file.json"
                    mounted.symlink_to(file_keyring)
                    argv[argv.index("--file-keyring") + 1] = str(mounted)

                def recovery_command(args, work, observed):
                    antfly = recovery_cli(args, work, observed)

                    def run_command(*command):
                        nonlocal document_read
                        if after_verify and "restore" in command:
                            self.fail(
                                "restore started after an authority or archive change"
                            )
                        result = antfly(*command)
                        if result.returncode == 0:
                            if command[:2] == ("backup", "verify") and after_verify:
                                after_verify(work / "retained.afe")
                            if command[:1] == ("lite",) and "lookup" in command:
                                document_read = True
                                if changed_after_read == "mount":
                                    mounted.unlink()
                                    mounted.symlink_to(new_keyring("different"))
                            if (
                                "inspect" in command
                                and changed_after_read == "destination"
                            ):
                                target = work / "recovered.aflite"
                                target.write_bytes(target.read_bytes() + b"x")
                        return result

                    return run_command

                def fake_aws(
                    region, profile, service, operation, *arguments, timeout=90
                ):
                    self.assertEqual(region, "us-west-2")
                    if operation == "get-caller-identity":
                        self.assertIsNone(profile)
                        if document_read and change_recovery_session:
                            return {
                                **identity,
                                "Arn": identity["Arn"].replace(
                                    "/restore-job", "/different-job"
                                ),
                                "UserId": f"{role_id}:different-job",
                            }
                        return identity
                    if operation == "get-bucket-encryption":
                        self.assertEqual(profile, "audit")
                        return {
                            "ServerSideEncryptionConfiguration": {
                                "Rules": [
                                    {
                                        "ApplyServerSideEncryptionByDefault": {
                                            "SSEAlgorithm": (
                                                "aws:kms:dsse"
                                                if document_read
                                                and changed_after_read == "default"
                                                else "aws:kms"
                                            ),
                                            "KMSMasterKeyID": "current",
                                        },
                                    }
                                ]
                            }
                        }
                    self.assertEqual(service, "s3api")
                    self.assertIsNone(profile)
                    self.assertEqual(
                        arguments[arguments.index("--version-id") + 1], "v2"
                    )
                    if operation == "head-object":
                        if document_read and changed_after_read == "bucket_key":
                            return {**read, "BucketKeyEnabled": True}
                        if document_read and changed_after_read == "object":
                            return {**read, "ETag": '"changed"'}
                        return {**read, "VersionId": "v2"}
                    self.assertEqual(operation, "get-object")
                    self.assertNotIn("--range", arguments)
                    self.assertEqual(
                        arguments[arguments.index("--if-match") + 1], '"etag"'
                    )
                    destination = Path(arguments[-1])
                    self.assertEqual(destination.parent.parent, scratch.resolve())
                    self.assertEqual(destination.parent.stat().st_mode & 0o777, 0o700)
                    destination.write_bytes(drill_archive)
                    return read

                with (
                    patch("verify_aws_storage_encryption.aws", side_effect=fake_aws),
                    patch(
                        "recovery.drills.recovery_cli",
                        side_effect=recovery_command,
                    ),
                    patch("builtins.print") as output,
                ):
                    status = main(argv)
                self.assertEqual(list(scratch.iterdir()), [])
                message = output.call_args.args[0]
                self.assertNotIn(marker, message)
                return status, message

            status, message = run(retained)
            self.assertEqual(status, 0, message)
            report = json.loads(message)
            self.assertEqual(report["version"], "v2")
            self.assertEqual(report["verified_recovery_bytes"], len(retained))
            observed = s3_transport_fixture(
                report, "s3://backups/retained.afe?versionId=v2"
            )
            status, proof = replay_s3_transport(root, observed)
            self.assertEqual(status, 0, proof)
            self.assertEqual(
                json.loads(proof)["recovery_transport"]["archive_sha256"], digest
            )
            import verify_key_retirement_evidence as fleet

            receipt = root / "restore.json"
            receipt.write_text(message)
            pin = dict(
                report=receipt,
                report_sha256=hashlib.sha256(receipt.read_bytes()).hexdigest(),
                lite_probe_sha256=approved_probe,
                object_key="retained.afe",
                version_id="v2",
            )
            archive = report["archive"]
            audit = dict(
                bucket="backups",
                bucket_owner="123456789012",
                bucket_key_arn="current",
                bucket_encryption="aws:kms",
                bucket_key_enabled=False,
                recovery_role_id=role_id,
                recovery_principal=identity["Arn"],
                region="us-west-2",
                completed_at=report["started_at"],
                copies=[
                    dict(
                        object_key="retained.afe",
                        version_id="v2",
                        kms_key_arn="historical",
                        object_encryption="aws:kms",
                        object_bucket_key_enabled=False,
                        size_bytes=len(retained),
                        sha256=digest,
                        object_id=archive["stream_id"],
                        wrapping_key_id=archive_id,
                        cipher="aes256-gcm",
                        envelope_cipher="aes256-gcm",
                        key_dependency=archive["key_dependency"],
                    )
                ],
            )
            result = {}
            fleet.match_s3_archives(
                dict(archive_recoveries=[pin]),
                audit,
                fleet.FleetEvidence(set()),
                [],
                result,
                fleet.timestamp(report["completed_at"]),
            )
            self.assertEqual(result, {"archive_recovery_count": 1})
            status, alternate = run(retained, row_key="alternate")
            self.assertEqual(status, 0, alternate)
            receipt.write_text(alternate)
            pin["report_sha256"] = hashlib.sha256(receipt.read_bytes()).hexdigest()
            result = {}
            fleet.match_s3_archives(
                dict(archive_recoveries=[pin]),
                audit,
                fleet.FleetEvidence(set()),
                [],
                result,
                fleet.timestamp(json.loads(alternate)["completed_at"]),
            )
            self.assertEqual(result["status"], fleet.UNVERIFIED)
            self.assertEqual(result["archive_recovery_count"], 0)
            archive = report["archive"]
            self.assertEqual(
                archive.pop("key_dependency"),
                {
                    "version": 1,
                    "role": "backup_stream",
                    "scope": "antfly/backup-stream-key/v1",
                    "member": archive["stream_id"],
                    "revision": 1,
                    "key_reference": archive_id,
                    "key_version": None,
                    "cipher": "aes256-gcm",
                    "recovery": "restore_and_read",
                },
            )
            self.assertRegex(report["archive"].pop("stream_id"), "^[a-f0-9]{32}$")
            self.assertIn(
                report["archive"].pop("payload_format"), ("other", "embedded")
            )
            self.assertEqual(report["archive"].pop("size_bytes"), len(retained))
            proof = report["lite_restore"].pop("file_protection")
            self.assertEqual(proof["key_dependency"]["member"], proof["file_id"])
            self.assertEqual(proof["key_dependency"]["key_reference"], "destination")
            self.assertEqual(proof["documents"], 2)
            self.assertEqual(proof["wrapping_key_id"], "destination")
            self.assertRegex(proof["sha256"], "^[a-f0-9]{64}$")
            self.assertEqual(
                report["archive"],
                {
                    "sha256": digest,
                    "cipher": "aes256-gcm",
                    "envelope_cipher": "aes256-gcm",
                    "wrapping_key_id": archive_id,
                },
            )
            self.assertEqual(
                report["lite_restore"],
                {
                    "lite_probe_sha256": approved_probe,
                    "file_key_required": True,
                },
            )

            damaged = retained[:-1] + bytes([retained[-1] ^ 1])
            for invalid, options, error in (
                (damaged, {}, "could not authenticate"),
                (retained, {"changed_after_read": "object"}, "S3 object changed"),
                (retained, {"changed_after_read": "bucket_key"}, "S3 object changed"),
                (
                    retained,
                    {"changed_after_read": "default"},
                    "S3 bucket encryption changed",
                ),
                (retained, {"changed_after_read": "mount"}, "keyrings changed"),
                (
                    retained,
                    {"changed_after_read": "destination"},
                    "destination replaced",
                ),
                (
                    retained,
                    {"archive_hash": "0" * 64},
                    "differs from the retained inventory",
                ),
                (retained, {"row_hash": "0" * 64}, "document differs"),
                (retained, {"version": "v3"}, "object changed"),
                (
                    retained,
                    {"after_verify": lambda path: path.write_bytes(substitute)},
                    "recovery inputs changed during archive authentication",
                ),
                (
                    retained,
                    {
                        "after_verify": lambda _: file_keyring.write_bytes(
                            file_keyring.read_bytes() + b"\n"
                        )
                    },
                    "recovery inputs changed during archive authentication",
                ),
                (
                    retained,
                    {"change_recovery_session": True},
                    "recovery identity changed",
                ),
            ):
                with self.subTest(error=error):
                    status, message = run(invalid, **options)
                    self.assertEqual(status, 1, message)
                    self.assertIn(error, message)

            object_key = "vault/café%25.afe"
            current_key = "arn:aws:kms:us-west-2:123456789012:key/current"
            historical_key = "arn:aws:kms:us-west-2:123456789012:key/historical"
            entries = {
                version: {
                    "object_key": object_key,
                    "version_id": version,
                    "size_bytes": len(retained),
                    "sha256": digest,
                    "kms_key_arn": key,
                }
                for version, key in (("v/1+", historical_key), ("v2", current_key))
            }
            listing = {
                "Versions": [
                    {
                        "Key": object_key,
                        "VersionId": version,
                        "IsLatest": False,
                        "Size": len(retained),
                        "ETag": f'"etag-{version}"',
                    }
                    for version in entries
                ],
                "DeleteMarkers": [
                    {"Key": object_key, "VersionId": "delete-3", "IsLatest": True}
                ],
            }
            inventory = root / "inventory.json"
            argv = [
                "--region",
                "us-west-2",
                "--profile",
                "audit",
                "s3-retirement",
                "--bucket",
                "backups",
                "--bucket-owner",
                "123456789012",
                "--prefix",
                "vault/",
                "--bucket-key-arn",
                current_key,
                "--inventory",
                str(inventory),
                "--recovery-role-id",
                role_id,
                "--antfly",
                str(cli),
                "--archive-keyring",
                str(archive_keyring),
                "--scratch-dir",
                str(scratch),
            ]

            def retire(
                *options,
                copies=tuple(entries.values()),
                initial=listing,
                pending=(None, None),
                replace_inventory=False,
                final=listing,
                old_bytes=retained,
                final_identity=identity,
                payload_override=None,
                omit_stream=False,
                verification_seconds=0,
                changed_head=None,
                changed_default=None,
            ):
                inventory.write_text(
                    json.dumps(
                        {
                            "version": 1,
                            "bucket": "backups",
                            "bucket_owner": "123456789012",
                            "prefix": "vault/",
                            "copies": copies,
                        }
                    )
                )
                lists = iter((initial, final))
                scans = iter(pending)
                identities = iter((identity, final_identity))
                downloads = []

                def fake_aws(
                    region, profile, service, operation, *arguments, timeout=90
                ):
                    self.assertEqual(region, "us-west-2")
                    if operation == "get-caller-identity":
                        self.assertIsNone(profile)
                        return next(identities)
                    self.assertEqual(service, "s3api")
                    self.assertIn("123456789012", arguments)
                    if operation == "get-bucket-encryption":
                        self.assertEqual(profile, "audit")
                        return {
                            "ServerSideEncryptionConfiguration": {
                                "Rules": [
                                    {
                                        "ApplyServerSideEncryptionByDefault": {
                                            "SSEAlgorithm": "aws:kms",
                                            "KMSMasterKeyID": current_key,
                                        },
                                        **(
                                            changed_default
                                            if downloads and changed_default
                                            else {}
                                        ),
                                    }
                                ]
                            }
                        }
                    if operation == "get-bucket-versioning":
                        self.assertEqual(profile, "audit")
                        return {"Status": "Enabled"}
                    if operation == "list-multipart-uploads":
                        self.assertEqual(profile, "audit")
                        self.assertEqual(
                            arguments[-3:], ("--prefix", "vault/", "--no-paginate")
                        )
                        row = dict(Bucket="backups", Prefix="vault/", IsTruncated=False)
                        if replace_inventory and downloads:
                            replacement = inventory.with_suffix(".next")
                            replacement.write_bytes(inventory.read_bytes())
                            replacement.replace(inventory)
                        row.update(next(scans) or {})
                        return row
                    if operation == "list-object-versions":
                        self.assertEqual(profile, "audit")
                        self.assertEqual(arguments[-2:], ("--prefix", "vault/"))
                        for flag in ("--no-paginate", "--delimiter", "--max-items"):
                            self.assertNotIn(flag, arguments)
                        return next(lists)

                    self.assertIsNone(profile)
                    self.assertEqual(
                        arguments[arguments.index("--key") + 1], object_key
                    )
                    version = arguments[arguments.index("--version-id") + 1]
                    etag = f'"etag-{version}"'
                    transfer = {
                        "ContentLength": len(retained),
                        "VersionId": version,
                        "ETag": etag,
                        "ServerSideEncryption": "aws:kms",
                        "SSEKMSKeyId": entries[version]["kms_key_arn"],
                    }
                    if operation == "get-object":
                        self.assertEqual(
                            arguments[arguments.index("--if-match") + 1], etag
                        )
                        self.assertNotIn("--range", arguments)
                        target = Path(arguments[-1])
                        self.assertFalse(target.exists())
                        self.assertEqual(target.parent.parent, scratch.resolve())
                        self.assertEqual(target.parent.stat().st_mode & 0o777, 0o700)
                        target.write_bytes(old_bytes if version == "v/1+" else retained)
                        downloads.append(version)
                    else:
                        self.assertEqual(operation, "head-object")
                        if changed_head and version == "v/1+" and "v2" in downloads:
                            transfer.update(changed_head)
                    return transfer

                now = 100

                def check_archive(*args):
                    nonlocal now
                    report = verify_recovery_archive(*args)
                    now += verification_seconds
                    if omit_stream:
                        del report["stream_id"]
                    if payload_override is not None:
                        report["payload_format"] = payload_override
                    return report

                with (
                    patch("verify_aws_storage_encryption.time.monotonic", lambda: now),
                    patch("verify_aws_storage_encryption.aws", side_effect=fake_aws),
                    patch(
                        "verify_aws_storage_encryption.verify_recovery_archive",
                        side_effect=check_archive,
                    ),
                    patch("builtins.print") as output,
                ):
                    status = main([*argv, *options])
                self.assertEqual(list(scratch.iterdir()), [])
                message = output.call_args.args[0]
                self.assertNotIn(marker, message)
                return status, json.loads(message), downloads

            keyrings = root / "keyrings.json"
            keyrings.write_text(
                json.dumps({"historical": {"keyring": previous_keyring.name}})
            )
            separate = [
                dict(
                    entries["v/1+"],
                    recovery_profile="historical",
                    sha256=hashlib.sha256(historical).hexdigest(),
                ),
                entries["v2"],
            ]
            status, report, downloads = retire(
                "--retiring-key",
                previous_id,
                "--keyring-profiles",
                str(keyrings),
                copies=separate,
                old_bytes=historical,
            )
            self.assertEqual((status, downloads), (1, ["v/1+", "v2"]))
            self.assertEqual(
                [row["required_retiring_keys"] for row in report["copies"]],
                [[previous_id], []],
            )
            self.assertEqual(report["copies"][0]["recovery_profile"], "historical")
            # A named keyring must never fall back to the default, even
            # when that default could successfully open both versions.
            status, report, downloads = retire(
                "--retiring-key",
                previous_id,
                copies=[
                    dict(entries["v/1+"], recovery_profile="unknown"),
                    entries["v2"],
                ],
            )
            self.assertEqual(
                (status, report, downloads), (2, {"status": "unverified"}, [])
            )

            foreign_region = current_key.replace("us-west-2", "us-east-1")
            for options, copies in (
                (["--bucket-key-arn", foreign_region], list(entries.values())),
                (
                    [],
                    [dict(row, kms_key_arn=foreign_region) for row in entries.values()],
                ),
            ):
                status, report, downloads = retire(
                    "--retiring-key", historical_key, *options, copies=copies
                )
                self.assertEqual((status, report), (2, {"status": "unverified"}))
                self.assertEqual(downloads, [])

            for fault in (
                dict(Uploads=[dict(Key=object_key, UploadId="partial")]),
                dict(IsTruncated=True),
                dict(NextUploadIdMarker="more"),
                dict(Prefix="elsewhere/"),
                dict(Bucket="other"),
                dict(Uploads=None),
                dict(CommonPrefixes=[dict(Prefix="vault/nested/")]),
            ):
                with self.subTest(multipart=fault):
                    status, report, downloads = retire(
                        "--retiring-key", "unused", pending=(fault, None)
                    )
                    self.assertEqual(
                        (status, report, downloads), (2, {"status": "unverified"}, [])
                    )
            for replace in (False, True):
                status, report, downloads = retire(
                    "--retiring-key",
                    historical_key,
                    replace_inventory=replace,
                    pending=(
                        None,
                        dict(Uploads=[dict(Key=object_key, UploadId="late")]),
                    ),
                )
                self.assertEqual((status, report["status"]), (2, "unverified"))
                self.assertEqual(downloads, ["v/1+", "v2"])
                if replace:
                    self.assertEqual(report, {"status": "unverified"})
                else:
                    self.assertEqual(
                        report["incomplete_reasons"], ["s3_confirmation_failed"]
                    )
                    self.assertNotIn("pending_multipart_uploads", report)
                    self.assertEqual(
                        report["copies"][0]["required_retiring_keys"], [historical_key]
                    )

            # Each retained version fits separately, but the pair exceeds the audit budget.
            status, report, downloads = retire(
                "--retiring-key", historical_key, verification_seconds=500
            )
            self.assertEqual((status, report), (2, {"status": "unverified"}))
            self.assertEqual(downloads, ["v/1+", "v2"])

            status, report, downloads = retire("--retiring-key", historical_key)
            self.assertEqual((status, report["status"]), (1, "retirement_dependency"))
            self.assertEqual(downloads, ["v/1+", "v2"])
            self.assertEqual(report["delete_marker_count"], 1)
            self.assertEqual(report["pending_multipart_uploads"], 0)
            self.assertEqual(
                report["latest_versions"],
                [
                    dict(
                        object_key=object_key, version_id="delete-3", delete_marker=True
                    )
                ],
            )
            for copy in report["copies"]:
                self.assertRegex(copy["object_id"], r"^[0-9a-f]{32}$")
                self.assertIn(copy["payload_format"], ("embedded", "other"))
                self.assertEqual(copy["object_encryption"], "aws:kms")
            self.assertEqual(
                report["copies"][0]["required_retiring_keys"], [historical_key]
            )
            self.assertEqual(report["copies"][1]["required_retiring_keys"], [])
            for target in (archive_id, family):
                status, report, _ = retire("--retiring-key", target)
                self.assertEqual(status, 1)
                self.assertEqual(
                    [copy["required_retiring_keys"] for copy in report["copies"]],
                    [[target], [target]],
                )
            status, report, _ = retire(
                "--retiring-key", family + "/cryptoKeyVersions/8"
            )
            self.assertEqual((status, report["status"]), (0, "verified_clear"))
            status, report, _ = retire(
                "--retiring-key", family.replace("my-project", "12345")
            )
            self.assertEqual((status, report), (2, {"status": "unverified"}))
            status, report, _ = retire("--retiring-archive-cipher", "aes256-gcm")
            self.assertEqual((status, report["status"]), (1, "retirement_dependency"))
            for copy in report["copies"]:
                self.assertEqual(copy["cipher"], "aes256-gcm")
                self.assertEqual(copy["envelope_cipher"], "aes256-gcm")
                self.assertTrue(copy["uses_retiring_archive_cipher"])
            empty = {"Versions": [], "DeleteMarkers": []}
            status, report, _ = retire(
                "--retiring-key", current_key, copies=(), initial=empty, final=empty
            )
            self.assertEqual(status, 1)
            self.assertTrue(report["bucket_default_uses_retiring_key"])
            self.assertEqual(report["copies"], [])

            self.assertEqual(report["latest_versions"], [])
            deleted = {"DeleteMarkers": listing["DeleteMarkers"]}
            status, report, _ = retire(
                "--retiring-key", "unused", copies=(), initial=deleted, final=deleted
            )
            self.assertEqual(status, 0)
            self.assertEqual(report["copies"], [])
            self.assertEqual(
                report["latest_versions"],
                [
                    dict(
                        object_key=object_key, version_id="delete-3", delete_marker=True
                    )
                ],
            )
            live = {
                "Versions": [
                    listing["Versions"][0],
                    dict(listing["Versions"][1], IsLatest=True),
                ]
            }
            status, report, _ = retire(
                "--retiring-key", "unused", initial=live, final=live
            )
            self.assertEqual(status, 0)
            self.assertEqual(
                report["latest_versions"],
                [dict(object_key=object_key, version_id="v2", delete_marker=False)],
            )
            history = dict(
                live,
                DeleteMarkers=[
                    dict(Key=object_key, VersionId=version, IsLatest=False)
                    for version in ("delete-2", "delete-1")
                ],
            )
            status, report, _ = retire(
                "--retiring-key", "unused", initial=history, final=history
            )
            self.assertEqual(status, 0)
            self.assertEqual(report["delete_marker_count"], 2)
            self.assertEqual(
                report["noncurrent_delete_markers"],
                [
                    dict(object_key=object_key, version_id=version)
                    for version in ("delete-1", "delete-2")
                ],
            )
            for invalid in (
                {"Versions": listing["Versions"]},
                {**listing, **live},
                dict(live, Name="wrong"),
                dict(live, Prefix="elsewhere/"),
                dict(live, IsTruncated=0),
                dict(live, CommonPrefixes=None),
                dict(live, KeyMarker="resume"),
                dict(live, VersionIdMarker="resume"),
                dict(live, Delimiter="/"),
            ):
                status, report, _ = retire(
                    "--retiring-key", "unused", initial=invalid, final=invalid
                )
                self.assertEqual((status, report), (2, {"status": "unverified"}))

            retiring_key = "arn:aws:kms:us-west-2:123456789012:key/retiring"
            for options in (
                # No change to the listing, version or ETag. The first
                # version is hidden by a delete marker, and its KMS metadata
                # changes while the second download is being verified.
                {"changed_head": {"SSEKMSKeyId": retiring_key}},
                {"changed_head": {"ServerSideEncryption": "aws:kms:dsse"}},
                {"changed_head": {"DeleteMarker": True}},
                {"changed_head": {"BucketKeyEnabled": True}},
                {"changed_head": {"SSECustomerAlgorithm": "AES256"}},
                {"changed_default": {"BucketKeyEnabled": True}},
                {"copies": (entries["v2"],)},
                {"final": {**listing, "DeleteMarkers": []}},
                {"initial": {**listing, "NextToken": "truncated"}},
                {"initial": {**listing, "Versions": listing["Versions"] * 2}},
                {"old_bytes": damaged},
                {"payload_override": "managed_embedded"},
                {"payload_override": "unknown_embedded"},
                {"omit_stream": True},
                {"final_identity": {**identity, "UserId": f"{role_id}:other-session"}},
            ):
                with self.subTest(options=tuple(options)):
                    status, report, _ = retire(
                        "--retiring-key", retiring_key, **options
                    )
                    if (
                        "changed_head" in options
                        or "changed_default" in options
                        or "final" in options
                    ):
                        self.assertEqual((status, report["status"]), (2, "unverified"))
                        self.assertEqual(
                            report["incomplete_reasons"], ["s3_confirmation_failed"]
                        )
                        self.assertEqual(len(report["copies"]), 2)
                    else:
                        self.assertEqual(
                            (status, report), (2, {"status": "unverified"})
                        )
