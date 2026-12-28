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

"""Join a scoped S3 restore to its two endpoint observations and data events.

For s3-restore or s3-managed-restore, supply --deployment and --run-id from
the transport plan. Use a dedicated role session and one complete download.
For s3-tls, supply --recovery-version-id, --recovery-transport MANIFEST and
--recovery-transport-sha256 DIGEST. The version 1 manifest pins report, plan
and evidence by path relative to the manifest, each with a _sha256 field.
The operator approves that digest and authenticates collector provenance.

The plan must require the s3:GetObject service probe. Hash the STS session
ARN and s3://BUCKET/KEY?versionId=VERSION, percent encoding UTF-8 except
for slashes in the key. Use the S3 request ID observed at each endpoint.
Provide the bucket-owner CloudTrail export with writer response version
and GET byte count. A CLI restore alone cannot prove the negotiated TLS
parameters, and CloudTrail alone cannot prove a recovery or its route.

For the retirement verifier the optional S3 recovery_transport scope pins
deployment, run_id, plan, plan_sha256, evidence, evidence_sha256 and
cloudtrail, a nonempty list of {path, sha256} data-log pins. The archive
reports already bind their independently audited versions. Require one
probe per version. Only the recovery route is qualified in this mode.
"""

import hashlib
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import quote

from . import object_transport, transport
from .archives import match_archive_payload
from .authority import inventory_call, pin_file, read_verified_document
from .evidence import VerificationError, timestamp


def scope(deployment, run_id):
    if deployment is None and run_id is None:
        return None
    object_transport.require_scope(deployment, run_id)
    return {"deployment": deployment, "run_id": run_id}


@contextmanager
def inputs(path, digest):
    """Hold every approved mount through the complete CloudTrail replay."""
    if path is None and digest is None:
        yield None
        return
    if path is None or digest is None:
        raise VerificationError("expected S3 transport manifest and SHA-256")
    pins = pin_file(path)
    config = read_verified_document(pins, digest, "S3 transport digest mismatch")
    files = ("report", "plan", "evidence")
    if (
        not isinstance(config, dict)
        or config.keys() != {"version", *files, *(k + "_sha256" for k in files)}
        or type(config["version"]) is not int
        or config["version"] != 1
        or not all(isinstance(config[k], str) and config[k].strip() for k in files)
    ):
        raise VerificationError("invalid S3 transport manifest")
    sources = {name: pin_file(path.parent / config[name]) for name in files}
    with inventory_call(
        (*pins, *(pin for observed in sources.values() for pin in observed))
    ):
        docs = {
            name: read_verified_document(
                observed,
                config[name + "_sha256"],
                f"S3 transport {name} digest mismatch",
            )
            for name, observed in sources.items()
        }
        # Resolve the exact service request before filtering any data
        # events. Even an otherwise unrelated event can claim its ID.
        report, plan = docs["report"], docs["plan"]
        started = datetime.now(UTC)
        checked = transport.verify(plan, docs["evidence"], started)
        _check_restore(report)
        restore = observation(report, config["report_sha256"])
        (download,) = bind(plan, checked, [restore], started).values()
        window = {
            "oldest_observation": min(
                report["started_at"],
                min(h["observed_at"] for h in checked["verified_hops"]),
            ),
            "max_age_seconds": plan["max_age_seconds"],
        }
        object_transport.check_freshness(window, started)
        yield ScopedRestore(digest, checked, download)
        # A large export can outlive the approval window. Include every
        # handshake and the whole restore, just as for retirement evidence.
        finished = datetime.now(UTC)
        if finished < started:
            raise VerificationError("clock moved backwards during S3 verification")
        object_transport.check_freshness(window, finished)


def _digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def observation(report, report_sha256):
    return object_transport.observation(
        report,
        report_sha256,
        "region",
        "bucket",
        "bucket_owner",
        "object_key",
        "version",
        "verified_recovery_bytes",
        "recovery_principal",
        "recovery_role_id",
    )


def selector(event):
    params = event["requestParameters"]
    return (
        params.get("bucketName"),
        params.get("key"),
        params.get("versionId"),
        event["userIdentity"].get("arn"),
    )


@dataclass(frozen=True)
class Download:
    request: dict
    terminal: dict
    report: dict
    region: str
    owner: str
    principal_id: str
    size: int
    first: datetime
    last: datetime

    def confirm_session(self, event):
        authority = self.request["authority"]
        tls = event["tlsDetails"]
        if (
            event["awsRegion"] != self.region
            or event["recipientAccountId"] != self.owner
            or event["userIdentity"].get("principalId") != self.principal_id
            or "invokedBy" in event["userIdentity"]
            or event["host"] not in (authority, authority.removesuffix(":443"))
            or tls.get("tlsVersion") != "TLSv1.3"
            or not transport.accepts_group(
                self.terminal["policy"], tls.get("keyExchange")
            )
            or (
                "cipher_suite" in self.terminal
                and self.terminal["cipher_suite"] != tls.get("cipherSuite")
            )
        ):
            raise VerificationError(
                "S3 event differs from the recovery session or TLS endpoint"
            )

    def confirm_get(self, event):
        # Only the complete GET must match the specific handshake observed
        # by both collectors. Other attempts must still meet its policy.
        self.confirm_session(event)
        if (
            self.request["request_id"] != event["requestID"]
            or self.terminal["key_exchange"] != event["tlsDetails"]["keyExchange"]
            or type(event.get("bytes")) is not int
            or event["bytes"] != self.size
            or not self.first <= timestamp(event["eventTime"]) <= self.last
        ):
            raise VerificationError("S3 GET differs from the full recovery observation")


def bind(plan, checked, restores, now):
    """Require a one-to-one mapping of authenticated restores to service probes."""
    requests = object_transport.requests(plan, checked, "s3:GetObject")
    hops = {h["id"]: h for h in checked["verified_hops"]}
    downloads = {}
    for report in restores:
        size = report["verified_recovery_bytes"]
        archive = report["archive"]
        owner = report["bucket_owner"]
        principal = report["recovery_principal"]
        role = report["recovery_role_id"]
        session = re.fullmatch(
            r"arn:[^:]+:sts::[0-9]{12}:assumed-role/[^/]+/([^/]+)", principal
        )
        if (
            report["audit"] not in ("s3-restore", "s3-managed-restore")
            or report["status"] != "verified"
            or report["environment"] != "s3"
            or not re.fullmatch(r"[0-9]{12}", owner)
            or not session
            or not re.fullmatch("[A-Za-z0-9]+", role)
            or type(size) is not int
            or size <= 0
            or type(archive["size_bytes"]) is not int
            or archive["size_bytes"] != size
            or not re.fullmatch(r"[a-f0-9]{64}", archive["sha256"])
        ):
            raise VerificationError("invalid scoped S3 restore")
        bucket, key, version = report["bucket"], report["object_key"], report["version"]
        resource = (
            f"s3://{bucket}/{quote(key, safe='/')}?versionId={quote(version, safe='')}"
        )
        request = requests.pop(_digest(resource), None)
        if (
            request is None
            or request["principal_sha256"] != _digest(principal)
            or not request["authority"].endswith(":443")
        ):
            raise VerificationError(
                "S3 transport does not match the version and principal"
            )
        first, last = object_transport.transfer_interval(checked, request, report, now)
        downloads[bucket, key, version, principal] = Download(
            request,
            hops[request["server_hop"]],
            report,
            report["region"],
            owner,
            role + ":" + session[1],
            size,
            first,
            last,
        )
    if requests or not downloads:
        raise VerificationError(
            "S3 transport inventory differs from the restored versions"
        )
    return downloads


def _check_restore(report):
    # The drill pins one complete restore report by digest. Replay its
    # envelope and cold-read checks independently of the transfer. Only
    # fleet reconciliation also has an independent retained inventory.
    archive = report["archive"]
    pin = dict(
        archive_size=report["verified_recovery_bytes"], archive_sha256=archive["sha256"]
    )
    if report["audit"] == "s3-managed-restore":
        restored = report["managed_restore"]
        pin.update(
            managed_checks_sha256=restored["checks_sha256"],
            probe_count=restored["verified_probe_count"],
            tables=[row["table"] for row in restored["tables"]],
            ordinary_tables=restored["ordinary_tables"],
        )
    else:
        pin["lite_probe_sha256"] = report["lite_restore"]["lite_probe_sha256"]
    _, _, lite = match_archive_payload(pin, report, archive)
    if "key_dependency" not in archive or (
        lite is not None and "key_dependency" not in lite
    ):
        raise VerificationError("missing S3 restore key dependency")


@dataclass(frozen=True)
class ScopedRestore:
    manifest_sha256: str
    verified: dict
    download: Download


def verify(inputs, region, bucket, key, version, write, read, tls_policy, other_reads):
    """A fresh-key drill must also prove which version its writer produced."""
    checked, download = inputs.verified, inputs.download
    report = download.report
    writer_id = write["userIdentity"].get("principalId")
    if (
        selector(read) != (bucket, key, version, report["recovery_principal"])
        or download.region != region
        or (report["bucket"], report["object_key"], report["version"])
        != (bucket, key, version)
        or write.get("version_id") != version
        or write["recipientAccountId"] != download.owner
        or timestamp(write["eventTime"]) > timestamp(read["eventTime"])
        or write["userIdentity"]["arn"] == report["recovery_principal"]
        or not isinstance(writer_id, str)
        or not writer_id.strip()
        or writer_id.split(":", 1)[0] == report["recovery_role_id"]
    ):
        raise VerificationError("S3 transfer differs from writer or recovery scope")
    download.confirm_get(read)
    for attempt in other_reads:
        download.confirm_session(attempt)
    probe = download.request["probe_id"]
    if tls_policy == "require_mlkem1024" and any(
        hop.get("probe_id") == probe and hop["policy"] == "require_hybrid"
        for hop in checked["verified_hops"]
    ):
        raise VerificationError(
            "S3 route lacks required post-quantum exchange controls"
        )
    return {
        "deployment": checked["deployment"],
        "run_id": checked["run_id"],
        "probe_id": probe,
        "manifest_sha256": inputs.manifest_sha256,
        **object_transport.recovery_record(
            object_transport.route_digests(checked),
            download.request,
            download.report,
            read["sha256"],
        ),
    }
