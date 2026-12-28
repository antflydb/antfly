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

"""Verify AWS CloudTrail evidence for S3 transfers and KMS operations."""

import gzip
import io
import json
import re
import zlib
from contextlib import closing, contextmanager

from . import object_transport, s3_transport
from .authority import digest_pinned, inventory_call, open_pinned, pin_file
from .aws import complete_listing
from .aws_inventory import kms_key_in_region, s3_version_ref
from .evidence import VerificationError, canonical_json_sha256, unique_fields
from .object_inventory import valid_object_text
from .transport import HYBRID_GROUPS


def _event(event):
    if not isinstance(event, dict) or any(
        event.get(field) is not None and not isinstance(event[field], dict)
        for field in ("userIdentity", "requestParameters", "tlsDetails")
    ):
        raise VerificationError("invalid CloudTrail event")
    for field in ("eventID", "eventName", "eventSource"):
        if field in event and (
            not isinstance(event[field], str) or not event[field].strip()
        ):
            raise VerificationError("invalid CloudTrail event identity")
    return event


def _decode(raw):
    try:
        document = json.loads(raw, object_pairs_hook=unique_fields)
    except (ValueError, TypeError, RecursionError):
        raise VerificationError("invalid CloudTrail JSON") from None
    if not isinstance(document, dict):
        raise VerificationError("invalid CloudTrail document")
    return document


class _LogReader:
    """Stream the Records array, delegating individual values to the JSON decoder."""

    _space = re.compile(r"[ \t\r\n]*")
    _block = 64 * 1024
    _max_value = 16 * 1024 * 1024

    def __init__(self, stream):
        self.stream = stream
        self.decoder = json.JSONDecoder(object_pairs_hook=unique_fields)
        self.buffer = ""
        self.offset = 0

    def _peek(self):
        while True:
            self.offset = self._space.match(self.buffer, self.offset).end()
            if self.offset < len(self.buffer):
                return self.buffer[self.offset]
            self.buffer = self.stream.read(self._block)
            self.offset = 0
            if not self.buffer:
                return ""

    def _take(self, token):
        if self._peek() != token:
            raise VerificationError("invalid CloudTrail JSON")
        self.offset += 1

    def _value(self):
        if not self._peek():
            raise VerificationError("incomplete CloudTrail JSON")
        while True:
            try:
                value, end = self.decoder.raw_decode(self.buffer, self.offset)
            except json.JSONDecodeError:
                pass
            else:
                # A number may end at a block boundary or have an incomplete
                # exponent. Do not accept its prefix as the entire value.
                if end < len(self.buffer) and self.buffer[end] in " \t\r\n,:]}":
                    self.offset = end
                    return value
            # Retry geometrically for large records. Limit incomplete JSON
            # as well as complete values, including on the gzip path.
            pending = self.buffer[self.offset :]
            room = self._max_value + 1 - len(pending)
            if room <= 0:
                raise VerificationError("CloudTrail value exceeds the read limit")
            more = self.stream.read(min(room, max(self._block, len(pending))))
            if not more:
                raise VerificationError("incomplete CloudTrail JSON")
            self.buffer = pending + more
            self.offset = 0

    def records(self):
        self._take("{")
        fields = set()
        while True:
            if self._peek() != '"':
                raise VerificationError("invalid CloudTrail field")
            name = self._value()
            if name in fields:
                raise VerificationError("duplicate CloudTrail field")
            fields.add(name)
            self._take(":")
            if name == "Records":
                self._take("[")
                if self._peek() != "]":
                    while True:
                        yield _event(self._value())
                        if self._peek() != ",":
                            break
                        self._take(",")
                self._take("]")
            else:
                self._value()
            if self._peek() != ",":
                break
            self._take(",")
        self._take("}")
        if "Records" not in fields or self._peek():
            raise VerificationError("invalid CloudTrail document")


def _records(stream):
    # Match json.loads(bytes) encoding detection, including BOM handling.
    encoding = json.detect_encoding(stream.peek(4)[:4])
    text = io.TextIOWrapper(
        stream, encoding=encoding, errors="surrogatepass", newline=""
    )
    try:
        yield from _LogReader(text).records()
    finally:
        # open_pinned must check the descriptor again before closing it.
        text.detach()


def _events(logs):
    for pins, compressed in logs:
        with open_pinned(pins) as (stream, _):
            if compressed:
                with gzip.GzipFile(fileobj=stream, mode="rb") as log:
                    yield from _records(log)
            else:
                yield from _records(stream)


@contextmanager
def cloudtrail_records(paths, *, observations=pin_file):
    # Pin all logs before the first event. A write and its recovery read
    # often arrive in separate files on the same mounted inventory.
    try:
        logs = [(observations(path), str(path).endswith(".gz")) for path in paths]
        with inventory_call(pin for pins, _ in logs for pin in pins):
            with closing(_events(logs)) as events:
                yield events
                # Even an early match requires a valid tail and gzip checksum.
                for _ in events:
                    pass
    except (OSError, ValueError, EOFError, RecursionError, zlib.error):
        raise VerificationError("unreadable CloudTrail evidence") from None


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


def _transfer_scope(service, writer, recovery):
    for event_id, principal in (writer, recovery):
        if not all(
            isinstance(field, str)
            and field
            and field.isprintable()
            and field.strip() == field
            for field in (event_id, principal)
        ):
            raise VerificationError(f"expected {service} event ID and principal")
    if writer[0] == recovery[0]:
        raise VerificationError(f"expected separate {service} event IDs")
    return {writer[0], recovery[0]}


def _event_digest(event):
    try:
        return canonical_json_sha256(event)
    except (ValueError, TypeError, RecursionError):
        raise VerificationError("invalid CloudTrail event") from None


def _transfer_evidence(event, *, scoped=False):
    # Multipart uploads can have thousands of events. Retain the fields
    # needed for admission and a commitment to the entire original event
    # so even a difference in discarded metadata invalidates a duplicate.
    evidence = {"sha256": _event_digest(event)}
    for field in (
        "eventSource",
        "eventName",
        "awsRegion",
        "eventType",
        "eventCategory",
    ):
        evidence[field] = event.get(field)
    for section, fields in (
        ("userIdentity", ("arn", "invokedBy", "principalId")),
        (
            "requestParameters",
            ("bucketName", "key", "versionId", "uploadId", "partNumber"),
        ),
        ("tlsDetails", ("tlsVersion", "keyExchange", "cipherSuite")),
    ):
        values = event.get(section) or {}
        evidence[section] = {key: values[key] for key in fields if key in values}
    response = event.get("responseElements")
    if response is not None:
        if not isinstance(response, dict):
            raise VerificationError("invalid S3 response elements")
        for name, value in response.items():
            if name.lower() == "x-amz-version-id":
                if "version_id" in evidence:
                    raise VerificationError("ambiguous S3 response version")
                evidence["version_id"] = value
    if scoped:
        for field in ("eventTime", "requestID", "recipientAccountId"):
            evidence[field] = event.get(field)
        tls = event.get("tlsDetails") or {}
        evidence["host"] = tls.get("clientProvidedHostHeader")
        data = event.get("additionalEventData")
        if isinstance(data, dict):
            evidence["bytes"] = data.get("bytesTransferredOut")
    for field in ("errorCode", "errorMessage"):
        if field in event:
            evidence[field] = True
    return evidence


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
    recovery_transport=None,
):
    if recovery_transport is not None and recovery_version is None:
        raise VerificationError("S3 recovery transport requires an explicit version")
    if recovery_version is not None:
        s3_version_ref("", key, recovery_version)
    elif not valid_object_text(key):
        raise VerificationError("invalid S3 recovery object key")
    event_ids = _transfer_scope("S3", writer, recovery)
    if multipart is not None:
        upload_id, part_count = multipart
        if not upload_id or not 1 <= part_count <= 10_000:
            raise VerificationError("expected an upload ID and 1 to 10000 parts")
    selected = {}
    # Retry and part IDs become known only as we encounter scoped events.
    # Remember just the IDs of earlier out-of-scope records so changing
    # log order cannot hide a conflict with a later transfer.
    unscoped_ids = set()
    part_ids = set()
    additional_attempts = {}
    # Drill keys are unique. Include all observed transfers by the named
    # principals, even failed attempts, retries and parallel range reads.
    # Both sides can probe the object's metadata. An interrupted native
    # multipart write can also attempt cleanup before a successful retry.
    principals = {
        "PutObject": (writer[1],),
        "CreateMultipartUpload": (writer[1],),
        "CompleteMultipartUpload": (writer[1],),
        "AbortMultipartUpload": (writer[1],),
        "UploadPart": (writer[1],),
        "GetObject": (recovery[1],),
        "HeadObject": (writer[1], recovery[1]),
    }

    def recovery_read(operation, principal):
        return operation in ("GetObject", "HeadObject") and principal == recovery[1]

    request_id = (
        recovery_transport.download.request["request_id"]
        if recovery_transport is not None
        else None
    )
    for event in records:
        event_id = event.get("eventID")
        if (
            request_id is not None
            and event.get("requestID") == request_id
            and event_id != recovery[0]
        ):
            raise VerificationError("ambiguous S3 recovery request ID")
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
            and principal in principals.get(operation, ())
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
            additional_attempts[event_id] = operation, principal
        if is_part:
            if not isinstance(event_id, str) or not event_id or event_id in event_ids:
                raise VerificationError("expected a separate S3 upload part event ID")
            part_ids.add(event_id)
        if (
            event_id in event_ids
            or is_part
            or is_scoped_part
            or event_id in additional_attempts
            or event_id in selected
        ):
            evidence = _transfer_evidence(
                event,
                scoped=recovery_transport is not None
                and (event_id in event_ids or recovery_read(operation, principal)),
            )
            if event_id in unscoped_ids or (
                event_id in selected and selected[event_id] != evidence
            ):
                raise VerificationError(
                    "conflicting CloudTrail records for an S3 event ID"
                )
            selected[event_id] = evidence
        elif event_id:
            unscoped_ids.add(event_id)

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
        # A version pinned in the GET must also agree with any version
        # observed in the PUT or completion response, including retries.
        if (
            recovery_version is not None
            and "version_id" in event
            and (
                operation in ("PutObject", "CompleteMultipartUpload")
                or principal == recovery[1]
            )
        ):
            if event["version_id"] != recovery_version:
                raise VerificationError("S3 response differs from the expected version")
            result["version"] = recovery_version
        if recovery_read(operation, principal) and recovery_version is not None:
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
        for event_id, (operation, principal) in sorted(additional_attempts.items()):
            event = selected[event_id]
            report["additional_attempts"].append(
                {
                    "operation": operation,
                    "succeeded": "errorCode" not in event
                    and "errorMessage" not in event,
                    **verify_event(
                        operation,
                        event_id,
                        principal,
                        allow_failed_attempt=True,
                    ),
                }
            )
    report["object_key"] = key
    if recovery_transport is not None:
        # The restore CLI performs one full GET. A second successful read
        # on this drill key and session makes that correlation ambiguous.
        if any(
            row["operation"] == "GetObject" and row["succeeded"]
            for row in report.get("additional_attempts", ())
        ):
            raise VerificationError("ambiguous S3 recovery GET")
        report["recovery_transport"] = s3_transport.verify(
            recovery_transport,
            region,
            bucket,
            key,
            recovery_version,
            selected[writer[0]],
            selected[recovery[0]],
            tls_policy,
            (
                selected[event_id]
                for event_id, (operation, principal) in additional_attempts.items()
                if recovery_read(operation, principal)
            ),
        )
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


def verify_s3_recovery(config, restores, observations, now, bindings):
    """Join an entire retirement scope to one streamed replay of its approved logs."""
    plan, checked = object_transport.verify(config, observations, now)
    downloads = s3_transport.bind(plan, checked, restores, now)
    logs = {}
    for log in config["cloudtrail"]:
        pins = observations(log["path"])
        if digest_pinned(pins) != log["sha256"]:
            raise VerificationError("CloudTrail digest differs from plan")
        logs[log["path"]] = pins
    with cloudtrail_records(logs, observations=logs.__getitem__) as records:
        complete = _verify_s3_recovery_reads(records, downloads)
    # Publish only after the complete scope passed transport, data-event
    # and freshness checks. One CloudTrail export may cover several scopes.
    matches, events = [], []
    for download in downloads.values():
        request = download.request
        event_id, digest = complete[request["request_id"]]
        matches.append((request, download.report, digest))
        events.append((("s3_recovery_event", event_id), digest))
    proof = object_transport.receipt(config, plan, checked, matches, now, bindings)
    proof["cloudtrail_log_sha256"] = sorted(
        log["sha256"] for log in config["cloudtrail"]
    )
    bindings.extend(events)
    return proof


def _verify_s3_recovery_reads(records, downloads):
    sessions = {(bucket, key, principal) for bucket, key, _, principal in downloads}
    requests = {d.request["request_id"] for d in downloads.values()}
    complete, other, seen = {}, set(), {}
    for event in records:
        event_id = event.get("eventID")
        request_id = event.get("requestID")
        operation = event.get("eventName")
        params = event.get("requestParameters") or {}
        principal = (event.get("userIdentity") or {}).get("arn")
        is_expected = isinstance(request_id, str) and request_id in requests
        related = (
            event.get("eventSource") == "s3.amazonaws.com"
            and operation in ("GetObject", "HeadObject")
            and (params.get("bucketName"), params.get("key"), principal) in sessions
        )
        if not related and not is_expected:
            if event_id in seen:
                raise VerificationError("conflicting CloudTrail recovery event")
            if event_id:
                other.add(event_id)
            continue
        if not event_id or event_id in other:
            raise VerificationError("missing or conflicting CloudTrail recovery event")
        row = _transfer_evidence(event, scoped=True)
        if event_id in seen:
            if seen[event_id] != row["sha256"]:
                raise VerificationError("conflicting CloudTrail recovery event")
            continue
        seen[event_id] = row["sha256"]
        download = downloads.get(s3_transport.selector(row))
        if (
            not related
            or download is None
            or row["eventType"] != "AwsApiCall"
            or row["eventCategory"] != "Data"
            or ("version_id" in row and row["version_id"] != params.get("versionId"))
        ):
            raise VerificationError("S3 request differs from the recovery inventory")
        # Keep retries and metadata probes in scope, but never credit them
        # as the independently observed full-object transfer.
        if operation != "GetObject" or "errorCode" in row or "errorMessage" in row:
            download.confirm_session(row)
            if is_expected:
                raise VerificationError("expected a successful S3 GET")
            continue
        download.confirm_get(row)
        if request_id in complete:
            raise VerificationError("ambiguous S3 recovery GET")
        complete[request_id] = event_id, row["sha256"]
    if complete.keys() != requests:
        raise VerificationError("missing CloudTrail recovery GET")
    return complete


def verify_kms_tls(audit, region, key_arn, writer, recovery, tls_policy):
    """Fetch the requested management events and validate their lookup wrappers."""
    records = _kms_lookups(audit, writer, recovery)
    return verify_kms_tls_records(
        records, region, key_arn, writer, recovery, tls_policy
    )


def _kms_lookups(audit, writer, recovery):
    for operation, (event_id, _) in (("Encrypt", writer), ("Decrypt", recovery)):
        label = f"KMS {operation} event"
        result = audit(
            "cloudtrail",
            "lookup-events",
            "--lookup-attributes",
            json.dumps([{"AttributeKey": "EventId", "AttributeValue": event_id}]),
            "--no-paginate",
        )
        events = result.get("Events") if isinstance(result, dict) else None
        if (
            not isinstance(events, list)
            or len(events) != 1
            or not isinstance(events[0], dict)
            or not complete_listing(result)
        ):
            raise VerificationError(f"expected one CloudTrail record for {label}")
        event = _event(_decode(events[0].get("CloudTrailEvent")))
        if events[0].get("EventId") != event_id or event.get("eventID") != event_id:
            raise VerificationError(
                f"{label} differs from the expected direct KMS call"
            )
        yield event


def verify_kms_tls_records(records, region, key_arn, writer, recovery, tls_policy):
    """Verify the same pinned KMS pair in a lookup stream or exported logs."""
    _transfer_scope("KMS", writer, recovery)
    if not kms_key_in_region(key_arn, region):
        raise VerificationError(
            "expected an immutable KMS key ARN in the selected region"
        )
    key_account = key_arn.split(":", 5)[4]
    expected = {
        writer[0]: ("Encrypt", writer[1]),
        recovery[0]: ("Decrypt", recovery[1]),
    }
    for event_id, (operation, _) in expected.items():
        if not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", event_id):
            raise VerificationError(
                f"KMS {operation} event requires a CloudTrail event ID"
            )

    def verify_event(event, event_id, operation, principal):
        label = f"KMS {operation} event"
        identity = event.get("userIdentity") or {}
        resources = event.get("resources") or []
        parameters = event.get("requestParameters") or {}
        # Antfly sends an immutable key ARN on both direct calls. A shared
        # key may belong to another account, but its resource must agree
        # with that ARN and no second key can participate in this operation.
        if (
            event.get("eventSource") != "kms.amazonaws.com"
            or event.get("eventName") != operation
            or event.get("awsRegion") != region
            or event.get("eventType") != "AwsApiCall"
            or event.get("eventCategory", "Management") != "Management"
            or "errorCode" in event
            or "errorMessage" in event
            or identity.get("arn") != principal
            or "invokedBy" in identity
            or not isinstance(resources, list)
            or len(resources) != 1
            or not isinstance(resources[0], dict)
            or resources[0].get("ARN") != key_arn
            or resources[0].get("accountId", key_account) != key_account
            or resources[0].get("type", "AWS::KMS::Key") != "AWS::KMS::Key"
            or parameters.get("keyId", key_arn) != key_arn
        ):
            raise VerificationError(
                f"{label} differs from the expected direct KMS call"
            )

        context = parameters.get("encryptionContext") or {}
        binding = (
            context.get("antfly-envelope-v1") if isinstance(context, dict) else None
        )
        if (
            parameters.get("encryptionAlgorithm") != "SYMMETRIC_DEFAULT"
            # The direct KMS client sends exactly this one context field.
            # Matching only a subset can join unrelated wrap and unwrap calls.
            or not isinstance(binding, str)
            or context.keys() != {"antfly-envelope-v1"}
            or not re.fullmatch(r"[0-9a-f]{64}", binding)
        ):
            raise VerificationError(f"{label} lacks a valid Antfly envelope binding")
        return binding, {
            "event_id": event_id,
            "principal": principal,
            **verify_cloudtrail_tls(event, label, tls_policy),
        }

    # Overlapping exports may repeat an event. Check the entire stream for
    # conflicting copies while retaining only the two digests and receipts.
    digests = {}
    verified = {}
    for event in records:
        event_id = event.get("eventID")
        if event_id not in expected:
            continue
        digest = _event_digest(event)
        if digests.setdefault(event_id, digest) != digest:
            raise VerificationError("conflicting CloudTrail records for a KMS event ID")
        if event_id not in verified:
            verified[event_id] = verify_event(event, event_id, *expected[event_id])
    if verified.keys() != expected.keys():
        raise VerificationError("missing CloudTrail record for a KMS event")
    wrapped, wrap = verified[writer[0]]
    unwrapped, unwrap = verified[recovery[0]]
    if wrapped != unwrapped:
        raise VerificationError("KMS events name different Antfly envelope bindings")
    return {"key_arn": key_arn, "wrap": wrap, "unwrap": unwrap}
