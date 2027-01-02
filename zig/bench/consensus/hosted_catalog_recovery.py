# SPDX-License-Identifier: Apache-2.0
"""Exercise catalog provisioning and recovery in the production metadata executable."""

import argparse
import base64
import errno
import hashlib
import hmac
import http.client
import json
import math
import os
import re
import secrets
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, closing, contextmanager, nullcontext
from graphlib import CycleError, TopologicalSorter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import groupby
from pathlib import Path
from threading import Barrier, BoundedSemaphore, Condition, Event, Lock, Thread
from typing import NamedTuple
from urllib.parse import quote, urlsplit

from history_recovery import (
    audit_history_transfer,
    check_history,
    history_inventory,
    pin_history,
)
from hosted_agent_recovery import MetadataCluster, server_command
from voter_resources import APPEND_SYNC_TRACE, sample_voters

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts"))
from recovery.encrypted_indexes import (  # noqa: E402
    GraphEdge,
    text_segments,
    verify_graph_files,
    verify_text_segments,
)
from recovery.key_dependency import EnvelopeDependency, valid_name  # noqa: E402
from recovery.quepaxa import Shard, data_directories, data_store_count  # noqa: E402

LOST_PREPARED_REPLY = (
    "database-prepared-lost-reply",
    "database-prepared-rollback-lost-reply",
)
PREPARED_COMMIT = ("database-prepared-commit", "database-prepared-lost-reply")
PREPARED_DATABASE_RETIREMENT = (
    "database-prepared",
    "database-prepared-commit",
    *LOST_PREPARED_REPLY,
)
FORCED_DATABASE_RETIREMENT = ("database-force", *PREPARED_DATABASE_RETIREMENT)
DATABASE_RETIREMENT = ("database", *FORCED_DATABASE_RETIREMENT)
SCOPE_RETIREMENT = ("schema", *DATABASE_RETIREMENT)
SQL_EXECUTION_NOT_ADMITTED = (
    "SQL execution capacity is temporarily exhausted. No statement was admitted."
)


def service_token(credentials):
    def encode(blob):
        return base64.urlsafe_b64encode(blob).rstrip(b"=")

    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "iss": credentials["ANTFLY_INTERNAL_SERVICE_ISSUER"],
        "sub": "antfly-node",
        "aud": "antfly-internal-v1",
        "principal_kind": "service",
        "admin": True,
        "iat": now,
        "exp": now + 60,
    }
    message = b".".join(encode(json.dumps(part).encode()) for part in (header, payload))
    key = credentials["ANTFLY_INTERNAL_SERVICE_SECRET"].encode()
    signature = hmac.new(key, message, hashlib.sha256).digest()
    return (message + b"." + encode(signature)).decode()


def setting_grant(credentials, query, purpose):
    expiry = int(time.time()) + 60
    key = hmac.digest(
        credentials["ANTFLY_SETTING_AUTHORITY_SECRET"].encode(),
        b"antfly/sql-setting-authority/key/v1",
        "sha256",
    )
    payload = (
        b"sql-setting-catalog-v1"
        + credentials["ANTFLY_SETTING_AUTHORITY_ISSUER"].encode()
        + b"\x00"
        + purpose.encode()
        + expiry.to_bytes(8, "little", signed=True)
        + hashlib.sha256(json.dumps(query).encode()).digest()
    )
    mac = hmac.new(key, payload, hashlib.sha256).hexdigest()
    return f"v1:{expiry}:{mac}"


def request(
    cluster,
    node,
    method,
    path,
    body=None,
    *,
    signed=True,
    headers=None,
    request_deadline=None,
):
    uri = cluster.cluster[str(node)]["orchestration_url"] + path
    headers = {"Content-Type": "application/json", **(headers or {})}
    if signed:
        headers["X-Antfly-Trusted-Principal"] = service_token(cluster.credentials)
    # A background catalog transition can win the exact-prefix race.
    # Retry only when the server proves this mutation had no effect.
    deadline = time.monotonic() + 10
    while True:
        timeout = 8 if request_deadline is None else request_deadline - time.monotonic()
        if timeout <= 0:
            raise TimeoutError("request deadline expired")
        status, payload, response_headers = json_response(
            uri, method, body, headers=headers, timeout=timeout
        )
        if (
            status != 503
            or response_headers.get("X-Antfly-Raft-Mutation-Outcome")
            != "not-applied-v1"
            or time.monotonic() >= deadline
        ):
            return status, payload
        time.sleep(0.1)


def recovery_snapshot(cluster, node, deadline):
    """Read the authoritative catalog within the recovery poll's existing budget."""
    path = "/internal/v1/catalog/linearizable-snapshot"
    uri = cluster.cluster[str(node)]["orchestration_url"] + path
    headers = {
        "Content-Type": "application/json",
        "X-Antfly-Trusted-Principal": service_token(cluster.credentials),
    }
    for attempt in range(3):
        remaining = deadline - time.monotonic()
        assert remaining > 0, ("catalog snapshot deadline", node)
        status, body, response = json_response(
            uri, "POST", {}, headers=headers, timeout=min(8, remaining)
        )
        if status == 200:
            return json.loads(body)
        # The same authority hint on a mutation can mean unknown outcome.
        # Restrict this retry to this read-only endpoint.
        delay = response.get("Retry-After", "")
        assert (
            status == 503
            and response.get("X-Antfly-Metadata-Not-Leader") == "true"
            and delay.isdecimal()
            and attempt < 2
            and time.monotonic() + int(delay) < deadline
        ), (node, status, body[:300])
        print(f"Retrying catalog snapshot on voter {node} after {delay}s", flush=True)
        time.sleep(int(delay))


def json_request(uri, method, body=None, *, headers=None, timeout=8):
    status, payload, _ = json_response(
        uri, method, body, headers=headers, timeout=timeout
    )
    return status, payload


def json_response(uri, method, body=None, *, headers=None, timeout=8):
    data = body
    if body is not None and not isinstance(body, bytes):
        data = json.dumps(body).encode()
    outgoing = urllib.request.Request(
        uri,
        data=data,
        headers=headers or {"Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(outgoing, timeout=timeout) as res:
            return res.status, res.read(), res.headers
    except urllib.error.HTTPError as err:
        return err.code, err.read(), err.headers


def start_dropped_http_reply(pool, resources, release, payload, dispatch):
    """Forward one request, expose the upstream result, and withhold the reply."""
    upstream = []
    completed = Event()

    class DropResponse(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            try:
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                upstream.append(dispatch(body))
            finally:
                completed.set()
            release.wait(timeout=30)
            self.close_connection = True

    proxy = ThreadingHTTPServer(("127.0.0.1", 0), DropResponse)
    thread = Thread(target=proxy.serve_forever, daemon=True)
    thread.start()
    resources.callback(thread.join)
    resources.callback(proxy.server_close)
    resources.callback(proxy.shutdown)

    def client():
        start = time.monotonic_ns()
        try:
            json_request(
                f"http://127.0.0.1:{proxy.server_port}/", "POST", payload, timeout=35
            )
        except http.client.RemoteDisconnected:
            return start, time.monotonic_ns()
        raise AssertionError("reply reached the client")

    task = pool.submit(client)
    assert completed.wait(15) and upstream, "proxy did not receive an upstream reply"
    return task, upstream[0]


def quepaxa_applied_index(checkpoint, *, allow_pending=False):
    encoded = checkpoint.read_bytes()
    if allow_pending and len(encoded) == 132 and encoded[:4] in (b"QPR1", b"QPR2"):
        # The snapshot intent is durable, but the application is still being installed.
        return 0
    assert (len(encoded), encoded[:4]) in (
        (92, b"QPC2"),
        (92, b"QPC4"),
        (92, b"QPC6"),
        (132, b"QPC3"),
        (132, b"QPC5"),
        (132, b"QPC7"),
    ), checkpoint
    return int.from_bytes(encoded[20:28], "little")


def mixed_index_label(count):
    if count == 0:
        return "queuedindexseed"
    return "queuedindexodd" if count % 2 else "queuedindexeven"


MIXED_EPHEMERAL_LABEL = "queuedindexephemeral"
MIXED_WRITE_SYNC_LEVEL = "write"
MIXED_READ_CONSISTENCY = "read_index"
MIXED_FULL_TEXT_INDEXES = {
    "default_full_text": ("full_text_index_v0",),
    "named_full_text": ("full_text_index_v0", "mixed_text"),
}


def mixed_ephemeral_key(key):
    return f"{key}-ephemeral"


def assert_mixed_index(reader, keys, count, index_name, *, row_lifecycle=False):
    expected = {mixed_index_label(count): set(keys)}
    for stale in (mixed_index_label(0), mixed_index_label(count + 1)):
        expected[stale] = set()
    if row_lifecycle:
        expected[MIXED_EPHEMERAL_LABEL] = set()
    deadline = time.monotonic() + 35
    for label, expected_keys in expected.items():
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, (label, expected_keys)
            status, body = json_request(
                reader + "/db/v1/tables/placed/query",
                "POST",
                {
                    "full_text_index": index_name,
                    "full_text_search": {"match": label, "field": "label"},
                    "fields": ["label"],
                    "limit": len(keys),
                },
                timeout=min(remaining, 8),
            )
            if status == 200:
                query = json.loads(body)["responses"][0]
                if query["status"] == 200:
                    hits = (query.get("hits") or {}).get("hits", [])
                    if {hit["_id"] for hit in hits} == expected_keys:
                        assert all(hit["_source"]["label"] == label for hit in hits), (
                            hits
                        )
                        break
            time.sleep(0.2)


REQUEST_DISPATCH_UNAVAILABLE = (
    b'{"error":"REQUEST_DISPATCH_UNAVAILABLE","message":"request was not dispatched"}'
)


def definite_write_rejection(status, body):
    """Only retry a mutation when the public API excludes a later commit."""
    if status == 429 and body == b"write capacity exhausted":
        return "admission"
    if status not in (429, 503):
        return None
    if status == 503 and body == REQUEST_DISPATCH_UNAVAILABLE:
        return "dispatch"
    try:
        problem = json.loads(body)
    except ValueError:
        return None
    if not isinstance(problem, dict) or problem.get("retryable") is not True:
        return None
    if problem.get("transaction_id") is not None:
        return None
    code = problem.get("code")
    if status == 429:
        if problem.get("status") is None and code in (
            "table_backpressured",
            "dense_repair_backpressure",
        ):
            return "admission"
        return None
    if problem.get("status") is None and code in (
        "transaction_precommit_read_unavailable",
        "constraint_activation_pending",
    ):
        return "precommit"
    if code == "transaction_precommit_aborted" and problem.get("status") == "aborted":
        return "precommit"
    return None


def unknown_stateless_conflict(status, body):
    """Require the server to forbid replay of an unkeyed, uncertain write."""
    return unknown_batch_conflict(status, body, identified=False)


def unknown_batch_conflict(status, body, *, identified, allow_legacy=True):
    """Only a retained batch identity can reconcile an unknown outcome."""
    if status != 409:
        return False
    if body == b"write outcome unknown":
        return allow_legacy
    try:
        problem = json.loads(body)
    except ValueError:
        return False
    return (
        isinstance(problem, dict)
        and problem.get("code") == "transaction_outcome_unknown"
        and problem.get("retryable") is identified
        and problem.get("status") is None
        and (not identified or problem.get("transaction_id") is None)
    )


def check_counter_history(histories):
    """Find a linearization of alternating increments and strong reads.

    Each read fixes a prefix of every writer. Sort by total count to recover
    the order of distinct snapshots. Within one prefix, independent operations
    can run at their earliest possible time. Only the indexed last writer must
    follow all other newly visible increments.
    """
    previous = [0] * len(histories)
    earliest = 0
    reads = sorted(
        (sum(vector), vector, last, read)
        for history in histories
        for _, read, vector, last in history
    )
    for total, group in groupby(reads, key=lambda row: row[0]):
        same = list(group)
        _, current, last, _ = same[0]
        assert all(row[1:3] == (current, last) for row in same), same
        pending = {}
        for writer, (old, new) in enumerate(zip(previous, current, strict=True)):
            # Each client reads before starting its next increment.
            assert old <= new <= old + 1, (previous, current)
            if old < new:
                pending[writer] = histories[writer][old][0]
        final = []
        if last is not None:
            assert last in pending, (previous, current, last)
            final.append(pending.pop(last))
        for phase in (pending.values(), final, [row[3] for row in same]):
            boundary = earliest
            for start, finish in phase:
                assert max(start, boundary) <= finish, (total, boundary, start, finish)
                earliest = max(earliest, start)
        previous = current
    assert list(previous) == [len(history) for history in histories], previous


class ContendedCounter:
    """Track every contributor seen by one reader of the shared document."""

    def __init__(self, clients, iterations, writer=None):
        self.previous = [0] * clients
        self.iterations = iterations
        self.writer = writer
        self.last = None

    def check(self, document, count, indexed):
        current = [document[f"writer_{i}"] for i in range(len(self.previous))]
        assert all(
            type(value) is int and prior <= value <= self.iterations
            for prior, value in zip(self.previous, current, strict=True)
        ), (self.previous, document)
        assert document["count"] == sum(current), document
        if self.writer is None:
            # Seeding and both cold voters must agree on every contribution.
            assert current == [count] * len(current), document
        else:
            assert current[self.writer] == count, (self.writer, count, document)
        if indexed:
            # A different writer can win between acknowledgement and read.
            last = document["last_writer"]
            assert type(last) is int and 0 <= last < len(current), document
            assert not count or current[last] > 0, document
            assert document["label"] == mixed_index_label(current[last]), document
            self.last = last
        self.previous = current


def assert_mixed_document(reader, key, count, indexed, **options):
    _, retries = read_mixed_document(reader, key, count, indexed, **options)
    return retries


def crash_payload(key, size):
    """A reproducible ASCII field unique to each write, including lost replies."""
    return hashlib.shake_128(key.encode()).hexdigest((size + 1) // 2)[:size]


def check_crash_payload(document, key, size):
    if size and document.get("payload") != crash_payload(key, size):
        raise AssertionError(f"{key}: expected the original {size}-byte payload")


def read_mixed_document(
    reader,
    key,
    count,
    indexed,
    *,
    allow_absent=False,
    payload_bytes=0,
    cold=False,
    admission=None,
    label=None,
    counter=None,
    timeout=8,
    server_attempt_ms=None,
):
    started = time.monotonic()
    deadline = started + timeout
    retries = Counter()
    uri = reader + (
        f"/db/v1/tables/placed/documents/{key}?consistency={MIXED_READ_CONSISTENCY}"
    )
    while True:
        if admission is not None:
            assert admission.acquire(timeout=max(0, deadline - time.monotonic())), (
                key,
                count,
                retries,
            )
        try:
            try:
                remaining = deadline - time.monotonic()
                assert remaining > 0, (key, count, retries)
                if server_attempt_ms is None:
                    status, body, headers = json_response(uri, "GET", timeout=remaining)
                else:
                    # A sealed voter can spend a whole request waiting on
                    # its old route. Bound the server's work so an explicit
                    # refusal leaves time to resolve the successor. Reserve
                    # 100 ms for delivery as the caller deadline approaches.
                    budget_ms = min(
                        server_attempt_ms, max(1, int(remaining * 1000) - 100)
                    )
                    status, body, headers = json_response(
                        uri,
                        "GET",
                        headers={"X-Antfly-Timeout-Ms": str(budget_ms)},
                        timeout=remaining,
                    )
                    if time.monotonic() > deadline:
                        raise TimeoutError("ReadIndex reply arrived after the deadline")
            except TimeoutError as err:
                err.add_note(
                    f"ReadIndex GET key={key} count={count} reader={reader} "
                    f"start_ns={int(started * 1e9)} timeout_s={timeout} "
                    f"attempt_budget_s={remaining:.3f} prior_retries={dict(retries)}"
                )
                raise
            finally:
                if admission is not None:
                    admission.release()
        except urllib.error.URLError as err:
            # Cold probes can wait for a free port without holding a read permit.
            if not cold or getattr(err.reason, "errno", None) != errno.EADDRNOTAVAIL:
                raise
            retries["loopback_unavailable"] += 1
            time.sleep(min(0.25, max(0, deadline - time.monotonic())))
            continue
        if (status, body) == (504, b"request deadline exceeded"):
            retries["deadline"] += 1
            time.sleep(0.01)
            continue
        if status != 503:
            if count is None or (allow_absent and status == 404):
                assert status == 404, (key, status, body)
                return False, retries
            assert status == 200, (status, body)
            document = json.loads(body)
            check_crash_payload(document, key, payload_bytes)
            if counter is not None:
                counter.check(document, count, indexed)
                return True, retries
            assert document["count"] == count, (key, document)
            if indexed:
                assert document["label"] == (label or mixed_index_label(count)), (
                    key,
                    document,
                )
            return True, retries
        if body == REQUEST_DISPATCH_UNAVAILABLE:
            retries["dispatch"] += 1
        elif body == b"group leader unavailable":
            retries["group_leader_unavailable"] += 1
        elif cold:
            retries["cold_unavailable"] += 1
        else:
            try:
                problem = json.loads(body)
            except ValueError as err:
                raise AssertionError((key, status, body)) from err
            assert (
                problem.get("code") == "storage_read_temporarily_unavailable"
                and problem.get("retryable") is True
            ), (status, problem)
            retries["storage_unavailable"] += 1
        # Respect the server's election backoff. All waits count toward
        # the latency and deadline of this GET, including admission time.
        retry_after = headers.get("Retry-After", "")
        delay = max(0.01, int(retry_after)) if retry_after.isdecimal() else 0.01
        time.sleep(min(delay, max(0, deadline - time.monotonic())))


def increment_cutover_counter(key):
    return {
        "sync_level": "write",
        "transforms": [
            {
                "key": key,
                "operations": [{"op": "$inc", "path": "count", "value": 1}],
            }
        ],
    }


def snapshot_receipt_bytes(path, *, protected=False, predecessor=False):
    with path.open("rb") as file:
        header = file.read(88)
    assert len(header) == 88, path
    magic = header[:8]
    expected = b"AFQASNP4" if protected else b"AFQASNP3"
    assert magic == expected or (
        predecessor and not protected and magic == b"AFQASNP2"
    ), (path, magic)
    packed = int.from_bytes(header[80:88], "big")
    original = int.from_bytes(header[24:32], "big") * 256
    if predecessor:
        assert 0 < packed <= original, (path, packed, original)
    else:
        assert original > 64 * 1024 and 0 < packed < original, (path, packed, original)
    return packed, original


def compact_receipt_archive_bytes(path, cut):
    header_size = 100
    with path.open("rb") as file:
        header = file.read(header_size)
    assert len(header) == header_size, path
    magic = header[:4]
    assert magic in (b"QRA2", b"QRA3", b"QRA4"), (path, magic)
    assert int.from_bytes(header[20:28], "little") == 0, path
    assert int.from_bytes(header[28:36], "little") == cut and cut > 0, (path, cut)
    actual = path.stat().st_size
    block_count = (cut + 15) // 16
    if magic == b"QRA4":
        fixed = header_size + cut * 32 + block_count * (54 + 32)
        codes = actual - fixed
        assert 0 <= codes <= cut * 4 and codes % 4 == 0, (path, actual, fixed)
    else:
        expected = (
            header_size + cut * 36 + block_count * (42 + 32)
            if magic == b"QRA3"
            else header_size + cut * 52
        )
        assert actual == expected, (path, magic, actual, expected)
    return actual


def verify_successor_snapshot(root, group, application, *, protected):
    """Match the installed snapshot to its durable application checkpoint."""
    directory = selected_checkpoint_dir(root)
    checkpoint = directory / "quepaxa-applied.v1"
    cursor = checkpoint.read_bytes()
    assert len(cursor) == 132 and cursor[:4] in (b"QPC3", b"QPC5", b"QPC7"), checkpoint
    resident = directory / "quepaxa-compaction-snapshot.v1"
    with resident.open("rb") as image:
        header = image.read(88)
        assert len(header) == 88, resident
        if protected:
            assert header[:8] == b"AFQASNP4", resident
        else:
            assert header[:8] in (b"AFQASNP3", b"AFQASNP4"), resident
        for offset, identity in ((8, group), (16, application)):
            assert int.from_bytes(header[offset : offset + 8], "big") == identity, (
                resident
            )
            assert (
                int.from_bytes(cursor[offset - 4 : offset + 4], "little") == identity
            ), checkpoint
        cut = int.from_bytes(header[24:32], "big")
        applied = int.from_bytes(cursor[20:28], "little")
        assert 0 < cut <= applied and cursor[60:68] == header[24:32], checkpoint
        if cut == applied:
            assert cursor[28:60] == header[32:64], checkpoint
        prefix, native, receipts = (
            int.from_bytes(header[i : i + 8], "big") for i in (64, 72, 80)
        )
        assert native and receipts, resident
        assert image.seek(0, os.SEEK_END) == 88 + prefix + native + receipts + 32, (
            resident
        )
        image.seek(-32, os.SEEK_END)
        assert image.read(32) == cursor[68:100], checkpoint
    wal = directory / "wal"
    if protected:
        assert (wal / "wal.protection").is_file(), wal
    # WAL tables can compress the receipt and manifest markers into Snappy
    # back-references. Check the actual receipts by retrying through each cold
    # quorum, including a different payload with the same request identity.
    assert any(
        segment.suffix in (".log", ".tbl") and segment.stat().st_size > 0
        for segment in wal.rglob("*")
    ), wal
    return resident


def verify_voter_snapshot_copy(source, destination, *, progress=None):
    """Compare the synced prefix or the entire selected image in bounded reads."""
    with source.open("rb") as donor, destination.open("rb") as receiver:
        original = os.fstat(donor.fileno())
        received = os.fstat(receiver.fileno())
        assert not os.path.samestat(original, received)
        size = original.st_size
        assert size >= 32
        if progress is None:
            limit = size
            assert received.st_size == size, (received.st_size, size)
        else:
            # The transfer identifies the immutable donor image by its final
            # authentication tag. Bytes after the synced offset can be torn.
            assert len(progress) == 120 and progress[:8] == b"QPSPOOL1"
            donor.seek(-32, os.SEEK_END)
            if donor.read(32) != progress[40:72]:
                raise AssertionError("Snapshot marker names a different donor image")
            donor.seek(0)
            total = int.from_bytes(progress[72:80], "little")
            limit = int.from_bytes(progress[80:88], "little")
            assert 0 < limit < total == size, (limit, total, size)
            assert received.st_size >= limit, (received.st_size, limit)
        offset = 0
        while offset < limit:
            length = min(limit - offset, 1024 * 1024)
            chunk = donor.read(length)
            if len(chunk) != length or chunk != receiver.read(length):
                raise AssertionError(
                    f"Snapshot copy differs in block at offset {offset}"
                )
            offset += length
        return limit


def selected_checkpoint_dir(root):
    selector = root / "quepaxa-voter-wal.v1"
    if not selector.exists():
        return root
    selection = selector.read_bytes()
    if selection[:4] == b"QWG1":
        return root
    assert selection[:4] in (b"QWG2", b"QWG3"), selection
    return root / f"quepaxa-wal-{selection[4:20].hex()}"


def verify_identified_delete(left, right, group, read_path):
    """A late retry must not delete the new generation of a document."""
    path = "/db/v1/tables/placed/batch"
    headers = {"Idempotency-Key": f"{group}:recovered-delete"}
    deletion = {"deletes": ["first"], "sync_level": "write"}
    replacement = {"inserts": {"first": {"count": 1}}, "sync_level": "write"}
    status, body = json_request(
        right + path, "POST", deletion, headers=headers, timeout=35
    )
    assert status == 201, (status, body)
    receipt = json.loads(body)
    assert receipt["status"] == "committed" and receipt["deleted"] == 1, receipt
    status, body = json_request(left + read_path, "GET")
    assert status == 404, (status, body)
    status, body = json_request(left + path, "POST", replacement, timeout=35)
    assert status == 201 and json.loads(body)["status"] == "committed", (status, body)
    status, body = json_request(
        left + path, "POST", deletion, headers=headers, timeout=35
    )
    assert status == 201 and json.loads(body) == receipt, (status, body)
    status, body = json_request(
        right + path, "POST", replacement, headers=headers, timeout=35
    )
    assert status == 409 and b"already used" in body, (status, body)
    status, body = json_request(right + read_path, "GET")
    assert status == 200 and json.loads(body)["count"] == 1, (status, body)


def submit_receipt_batch(batch_url, payload, headers, retries):
    """Run one identified batch under the original eight-second request budget."""
    key = headers["Idempotency-Key"]
    assert key
    encoded = json.dumps(payload).encode()
    deadline = time.monotonic() + 8
    while (remaining := deadline - time.monotonic()) > 0:
        status, body = json_request(
            batch_url, "POST", encoded, headers=headers, timeout=remaining
        )
        if status == 201:
            result = json.loads(body)
            assert result["status"] == "committed", (key, result)
            if time.monotonic() >= deadline:
                break
            return result
        # Keep explicit refusals separate from identified receipt lookups.
        # A generic 409, mismatched payload or unkeyed unknown must fail.
        if unknown_batch_conflict(status, body, identified=True, allow_legacy=False):
            retries["outcome_unknown"] += 1
        elif (reason := definite_write_rejection(status, body)) is not None:
            retries[reason] += 1
        else:
            raise AssertionError((key, status, body))
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    raise TimeoutError(f"Receipt deadline expired for {key} with retries {retries}")


def verify_identified_receipt(batch_url, payload, headers, expected, retries):
    result = submit_receipt_batch(batch_url, payload, headers, retries)
    assert result == expected, (headers["Idempotency-Key"], result, expected)


def write_identified_batch(batch_url, group, key, count, payload, attempts, retries):
    deadline = time.monotonic() + 35
    # Every retry retains the same public identity and exact request bytes.
    # Replaying an increment after a lost acknowledgement must apply once.
    encoded = json.dumps(payload).encode()
    headers = {
        "Content-Type": "application/json",
        "Idempotency-Key": f"{group}:{key}-{count}",
    }
    while (remaining := deadline - time.monotonic()) > 0:
        attempts.append(time.monotonic_ns())
        try:
            status, body = json_request(
                batch_url,
                "POST",
                encoded,
                headers=headers,
                timeout=min(8, remaining),
            )
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            retries["transport"] += 1
        else:
            if status == 201:
                result = json.loads(body)
                assert result["status"] == "committed", result
                if time.monotonic() >= deadline:
                    break
                return result
            # Cutover can surface a batch conflict. Keep the key if
            # any earlier attempt had an ambiguous outcome.
            if unknown_batch_conflict(status, body, identified=True):
                retries["outcome_unknown"] += 1
            elif (rejection := definite_write_rejection(status, body)) is not None:
                # Keep explicit refusals separate from uncertain 503s. A
                # later refusal cannot clear uncertainty from a prior try.
                retries[rejection] += 1
            elif status in (503, 504) or (status, body) == (
                409,
                b"batch transaction conflicted",
            ):
                retries[str(status)] += 1
            else:
                raise AssertionError((key, count, status, body))
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    raise TimeoutError(
        f"Cutover deadline expired for {headers['Idempotency-Key']} with retries {retries}"
    )


@contextmanager
def measure_cutover_stage(durations_ms, stage):
    """Include all admission waits and retries within the control operation."""
    start = time.monotonic_ns()
    try:
        yield
    finally:
        durations_ms[stage] = round((time.monotonic_ns() - start) / 1e6, 3)


def exercise_public_cutover_traffic(
    group,
    writer,
    reader,
    cutover,
    *,
    operation="relocation",
    clients=4,
    warm_seconds=0,
    receipts=None,
    control_ms=None,
):
    batch_url = writer + "/db/v1/tables/placed/batch"
    keys = [f"{operation}-{client}" for client in range(clients)]

    if receipts is not None:
        for key in keys:
            assert key not in receipts
            receipts[key] = []

    def write(key, count, payload, attempts, retries):
        result = write_identified_batch(
            batch_url, group, key, count, payload, attempts, retries
        )
        if receipts is not None:
            # Only one client owns each counter, including its initial insert.
            assert len(receipts[key]) == count
            receipts[key].append((payload, result))
        return result

    for key in keys:
        result = write(
            key,
            0,
            {"sync_level": "write", "inserts": {key: {"count": 0}}},
            [],
            Counter(),
        )
        assert result["inserted"] == 1, result
        assert_mixed_document(reader, key, 0, indexed=False)

    started = Barrier(len(keys) + 1)
    completed = Event()
    stop = Event()

    def run_client(key, first_ack):
        payload = increment_cutover_counter(key)
        count = 0
        write_starts = []
        write_windows = []
        read_windows = []
        retries = Counter()
        started.wait(timeout=15)
        while not stop.is_set():
            after_cutover = completed.is_set()
            count += 1
            began = time.monotonic_ns()
            result = write(key, count, payload, write_starts, retries)
            write_windows.append((began, time.monotonic_ns()))
            assert result["transformed"] == 1, result
            first_ack.set()
            began = time.monotonic_ns()
            read_retries = assert_mixed_document(
                reader, key, count, indexed=False, cold=True, server_attempt_ms=2500
            )
            read_windows.append((began, time.monotonic_ns()))
            retries["read_unavailable"] += sum(read_retries.values())
            if after_cutover:
                return key, count, write_starts, read_windows, retries, write_windows

    with ThreadPoolExecutor(max_workers=len(keys)) as pool:
        first_acks = [Event() for _ in keys]
        futures = [
            pool.submit(run_client, key, first_acks[index])
            for index, key in enumerate(keys)
        ]
        try:
            started.wait(timeout=15)
            deadline = time.monotonic() + 15
            for index, ack in enumerate(first_acks):
                if not ack.wait(timeout=max(0, deadline - time.monotonic())):
                    if futures[index].done():
                        futures[index].result()
                    raise AssertionError(
                        f"{operation} client did not acknowledge a warm write"
                    )
            warm_started = time.monotonic_ns()
            if warm_seconds:
                time.sleep(warm_seconds)
            start = time.monotonic_ns()
            observed = None
            try:
                active = cutover()
                observed = time.monotonic_ns()
                completed.set()
                results = [future.result() for future in futures]
            except Exception as exc:
                # Compare a failed GET's start and budget with the actual
                # control interval, even when no summary can be emitted.
                exc.add_note(
                    f"cutover={operation} start_ns={start} observed_ns={observed} "
                    f"control_ms={control_ms or {}}"
                )
                raise
        finally:
            stop.set()

    writes_during_cutover = 0
    reads_during_cutover = 0
    counts = {}
    retries = Counter()
    windows = []
    reads = []
    for (
        key,
        count,
        write_starts,
        read_windows,
        client_retries,
        write_windows,
    ) in results:
        counts[key] = count
        writes_during_cutover += sum(
            start <= stamp < observed for stamp in write_starts
        )
        reads_during_cutover += sum(
            start <= began < observed for began, _ in read_windows
        )
        reads.extend(read_windows)
        retries.update(client_retries)
        windows.extend(write_windows)
    assert writes_during_cutover > 0 and reads_during_cutover > 0
    acknowledgments = sorted(ack for _, ack in windows)
    longest_gap = max(
        later - earlier
        for earlier, later in zip(acknowledgments, acknowledgments[1:])
        if earlier < observed and later >= start
    )
    first_new_ack = min(ack for began, ack in windows if began >= observed)
    warm_metrics = {}
    if warm_seconds:
        warm_acks = sum(warm_started <= ack < start for ack in acknowledgments)
        warm_metrics["warm_write_acks_per_s"] = round(
            warm_acks * 1e9 / (start - warm_started), 2
        )
    milestone = "reopen" if operation == "compaction" else "activation"
    print(
        json.dumps(
            {
                "phase": f"live_{operation}",
                "clients": len(keys),
                "cutover_observed_ms": round((observed - start) / 1e6, 3),
                f"longest_ack_gap_during_{operation}_ms": round(longest_gap / 1e6, 3),
                f"ms_from_{milestone}_to_first_new_write_ack": round(
                    (first_new_ack - observed) / 1e6, 3
                ),
                "writes_acknowledged": sum(counts.values()),
                f"writes_started_before_{milestone}_observed": writes_during_cutover,
                f"reads_started_before_{milestone}_observed": reads_during_cutover,
                "write_latency_during_cutover": summarize_latency_ns(
                    end - began for began, end in windows if start <= began < observed
                ),
                "strong_read_latency_during_cutover": summarize_latency_ns(
                    end - began for began, end in reads if start <= began < observed
                ),
                "retries": dict(retries),
                **({"control_ms": control_ms} if control_ms is not None else {}),
                **warm_metrics,
            }
        ),
        flush=True,
    )
    return active, counts


RELOCATION_DECISIONS = (
    "committed",
    "committed_visibility_pending",
    "committed_recovery_pending",
    "committed_repair_required",
)


def submit_relocation_transaction(
    writer, tables, read_set, key, document, *, require_preflight_proof=False
):
    payload = {
        "sync_level": "write",
        "read_set": read_set,
        "tables": {
            table: {"inserts": {key: document}, "sync_level": "write"}
            for table in tables
        },
    }
    try:
        status, body, headers = json_response(
            writer + "/db/v1/transactions/commit", "POST", payload, timeout=15
        )
    except (urllib.error.URLError, TimeoutError, ConnectionError):
        if require_preflight_proof:
            raise
        return "unknown"
    proof = headers.get("X-Antfly-Txn-Pre-Decision-Outcome")
    if require_preflight_proof:
        assert status in (503, 504) and proof == "not-proposed-v1", (
            status,
            proof,
            body,
        )
    if status in (200, 202):
        result = json.loads(body)
        assert result["status"] in RELOCATION_DECISIONS, result
        assert all(result["tables"][table]["inserted"] == 1 for table in tables), result
        # Only completed delivery qualifies as progress during the drain.
        # Preserve pending decisions for the cold recovery check below.
        return result["status"]
    if status == 409:
        assert json.loads(body)["status"] == "aborted", (status, body)
        return "aborted"
    if status in (503, 504) and proof == "not-proposed-v1":
        assert not body.startswith(b"transaction outcome is unknown"), body
        return "not_proposed"
    if status in (503, 504):
        failure = json.loads(body) if body.startswith(b"{") else {}
        return "aborted" if failure.get("status") == "aborted" else "unknown"
    assert status == 500 and body.startswith(b"transaction outcome is unknown;"), (
        status,
        body,
    )
    return "unknown"


def exercise_cross_shard_relocation(
    writer,
    reader,
    tables,
    begin_drain,
    await_cutover,
    *,
    round_number=1,
    first_counts=(1, 1),
):
    read_set = []
    for table, count in zip(tables, first_counts, strict=True):
        status, body, headers = json_response(
            reader + f"/db/v1/tables/{table}/documents/first?consistency=read_index",
            "GET",
        )
        assert status == 200 and json.loads(body) == {"count": count}, (
            table,
            status,
            body,
        )
        version = headers.get("X-Antfly-Version")
        assert version, (table, headers)
        read_set.append({"table": table, "key": "first", "version": version})

    first_commit = Event()
    moved = Event()
    stop = Event()

    def run_client():
        attempts = []
        deadline = time.monotonic() + 40
        while not stop.is_set():
            assert time.monotonic() < deadline, attempts[-5:]
            after_activation = moved.is_set()
            key = f"relocation-{round_number}-txn-{len(attempts):06d}"
            document = {"count": len(attempts) + 2}
            sent = time.monotonic_ns()
            outcome = submit_relocation_transaction(
                writer, tables, read_set, key, document
            )
            # Each stateless request owns a different key pair. Resolve its
            # outcome by checking both shards after recovery, without replay.
            attempts.append((key, document, outcome, sent))
            if outcome == "committed":
                first_commit.set()
                if after_activation:
                    return attempts
            else:
                time.sleep(0.05)

    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            # Start after the shutdown request is durable. Hold the new
            # learner through the first acknowledgement so a fast seal
            # cannot race the client thread out of the drain window.
            with begin_drain:
                start = time.monotonic_ns()
                client = pool.submit(run_client)
                if not first_commit.wait(timeout=15):
                    if client.done():
                        client.result()
                    raise AssertionError("No transaction committed while draining")
                first_ack = time.monotonic_ns()
            active = await_cutover()
            activated = time.monotonic_ns()
            moved.set()
            attempts = client.result()
        finally:
            stop.set()

    during_drain = Counter(
        outcome for _, _, outcome, sent in attempts if start <= sent < activated
    )
    assert during_drain["committed"] > 0, during_drain
    outcomes = Counter(outcome for _, _, outcome, _ in attempts)
    print(
        json.dumps(
            {
                "phase": "cross_shard_relocation",
                "round": round_number,
                "first_commit_before_learner_resume_ms": round(
                    (first_ack - start) / 1e6, 3
                ),
                "cutover_observed_ms": round((activated - start) / 1e6, 3),
                "outcomes": dict(outcomes),
                "outcomes_of_requests_started_during_drain": dict(during_drain),
            }
        ),
        flush=True,
    )
    return active, attempts, read_set


def verify_relocated_transactions(api_url, tables, attempts):
    visible = set()
    for key, document, outcome, _ in attempts:
        deadline = time.monotonic() + 20
        read_rows = []
        for table in tables:
            uri = (
                api_url
                + f"/db/v1/tables/{table}/documents/{key}?consistency=read_index"
            )
            while True:
                remaining = deadline - time.monotonic()
                assert remaining > 0, (key, table, outcome)
                status, body = json_request(uri, "GET", timeout=min(8, remaining))
                if status == 200:
                    read_rows.append(json.loads(body))
                    break
                if status == 404:
                    read_rows.append(None)
                    break
                assert status == 503, (key, table, status, body)
                time.sleep(0.05)
        accepted = [document] * len(tables)
        aborted = [None] * len(tables)
        expected = {
            **dict.fromkeys(RELOCATION_DECISIONS, (accepted,)),
            "aborted": (aborted,),
            "not_proposed": (aborted,),
            "unknown": (accepted, aborted),
        }
        assert read_rows in expected[outcome], (
            api_url,
            key,
            outcome,
            read_rows,
        )
        if read_rows == accepted:
            visible.add(key)
    return visible


def mixed_catalog_names(count):
    return [f"mixed_catalog_{index:04d}" for index in range(count)]


def observe_sql_catalog_operation(endpoint, receipt, timeout=25):
    deadline = time.monotonic() + timeout
    token = receipt["recovery_token"]
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("catalog outcome lookup stayed unavailable")
        try:
            status, body = json_request(
                endpoint + "/operations/status",
                "POST",
                {"recovery_token": token},
                timeout=remaining,
            )
        except urllib.error.URLError as error:
            if not isinstance(error.reason, (TimeoutError, socket.timeout)):
                raise
            status = 503
        except (TimeoutError, socket.timeout):
            status = 503
        if status != 503:
            break
        time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    recovered = json.loads(body)
    assert status == 200, (status, recovered)
    assert recovered["recovery_token"] == token, recovered
    return recovered


def recover_sql_catalog_create(endpoint, receipt, deadline, *, retain_unknown=False):
    observations = Counter()
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            recovered = observe_sql_catalog_operation(
                endpoint, receipt, timeout=min(3, remaining)
            )
        except TimeoutError:
            observations["unavailable"] += 1
            continue
        state = recovered["state"]
        if state == "committed":
            return recovered
        assert state in ("unknown", "pending"), state
        observations[state] += 1
        time.sleep(min(0.5, max(0, deadline - time.monotonic())))
    # Only the concurrent crash campaign has a cold oracle for non-acks.
    # Neither a lookup timeout nor a pending operation proves absence.
    if retain_unknown and observations["unknown"] and not observations["pending"]:
        return receipt
    raise AssertionError(
        f"catalog CREATE outcome remained unknown for {receipt['name']} "
        f"after receipt lookups: {dict(observations)}"
    )


class CatalogFaultCut:
    """Rendezvous outside the timed requests after the injector locates its voter."""

    def __init__(self, workers):
        self.midpoint = Barrier(workers, timeout=30)
        self.sent = Event()

    def before_stop(self):
        self.midpoint.wait()
        if not self.sent.wait(timeout=25):
            raise TimeoutError("No catalog client dispatched at the fault cut")

    def dispatch(self, endpoint, statement, timeout):
        # Signal after sending the body, never on entry to the client call.
        # Do not delay reading the reply to manufacture an outstanding request.
        url = urlsplit(endpoint)
        assert url.scheme == "http" and not url.query, endpoint
        with closing(http.client.HTTPConnection(url.netloc, timeout=timeout)) as conn:
            conn.request(
                "POST",
                url.path,
                body=json.dumps({"statement": statement}).encode(),
                headers={"Content-Type": "application/json", "Connection": "close"},
            )
            self.sent.set()
            with conn.getresponse() as response:
                return response.status, response.read(), response.headers


def create_mixed_catalog_objects(
    api,
    observer,
    names,
    ready=None,
    crash=None,
    *,
    kind,
    retain_unknown=False,
    cut=None,
):
    samples = []
    receipts = []
    outcomes = Counter()
    admission_reasons = Counter()
    endpoint = api + "/db/v1/sql"
    fault = None
    if ready is not None:
        ready.wait()
    for index, name in enumerate(names):
        at_cut = cut is not None and index == len(names) // 2
        if crash is not None and index == len(names) // 2:
            fault = crash(cut.before_stop) if at_cut else crash()
        elif at_cut:
            cut.midpoint.wait()
        begin = time.monotonic_ns()
        statement = (
            f"CREATE SEQUENCE {name} START 100 CACHE 1"
            if kind == "sequence"
            else f"CREATE TYPE {name} AS ENUM ('queued', 'done')"
        )
        deadline = time.monotonic() + 25
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, name
            if at_cut and crash is None:
                at_cut = False
                status, body, headers = cut.dispatch(endpoint, statement, remaining)
            else:
                status, body, headers = json_response(
                    endpoint,
                    "POST",
                    {"statement": statement},
                    timeout=remaining,
                )
            if status == 503 and body == REQUEST_DISPATCH_UNAVAILABLE:
                outcomes["dispatch_retries"] += 1
                time.sleep(min(0.01, max(0, deadline - time.monotonic())))
                continue
            reply = json.loads(body)
            reason = ddl_nonadmission_reason(status, reply)
            if reason is None:
                break
            outcomes["admission_retries"] += 1
            admission_reasons[reason] += 1
            if reason == "superseded":
                outcomes["not_applied_retries"] += 1
            if reason == "execution_capacity":
                outcomes["execution_capacity_retries"] += 1
            retry_after = headers.get("Retry-After", "")
            delay = int(retry_after) if retry_after.isdecimal() else 0.5
            time.sleep(min(delay, max(0, deadline - time.monotonic())))
        receipt = reply.get("catalog_receipt") or {}
        if status == 409 and receipt.get("state") == "unknown":
            receipt = recover_sql_catalog_create(
                observer + "/db/v1/sql",
                receipt,
                time.monotonic() + 25,
                retain_unknown=retain_unknown,
            )
            if receipt["state"] == "committed":
                outcomes["recovered_commit_receipts"] += 1
        else:
            assert status == 200 and receipt.get("state") == "committed", (
                name,
                status,
                reply,
            )
        samples.append((begin, time.monotonic_ns()))
        assert receipt["name"] == name, receipt
        assert receipt["kind"] == ("sequence" if kind == "sequence" else "type"), (
            receipt
        )
        receipts.append(receipt)
    return samples, outcomes, admission_reasons, receipts, fault


def assert_exact_sql_catalog_receipt(api, receipt):
    endpoint = api + "/db/v1/sql"
    committed = observe_sql_catalog_operation(endpoint, receipt, timeout=5)
    assert committed["state"] == "committed", committed["state"]

    original = receipt["recovery_token"]
    token = json.loads(base64.urlsafe_b64decode(original + "=" * (-len(original) % 4)))
    # Keep the catalog binding and statement identical, with a nonce that
    # was never submitted. Matching the name alone would give a false commit.
    admission = token["request"]["admission"]
    admission.get("request", admission)["nonce"] = list(secrets.token_bytes(16))
    absent = base64.urlsafe_b64encode(json.dumps(token).encode()).decode().rstrip("=")
    unknown = observe_sql_catalog_operation(
        endpoint, {"recovery_token": absent}, timeout=5
    )
    assert unknown["state"] == "unknown", unknown["state"]
    assert unknown["name"] == committed["name"], unknown["name"]


def summarize_latency_ns(samples):
    samples = sorted(samples)
    return {
        "count": len(samples),
        "p50_ms": round(samples[math.ceil(len(samples) * 0.50) - 1] / 1e6, 3),
        "p99_ms": round(samples[math.ceil(len(samples) * 0.99) - 1] / 1e6, 3),
    }


class CrashRead(NamedTuple):
    key: str
    count: int
    acknowledged: bool
    visible: bool

    def check_recovery(self, present):
        # A lost reply can precede a later commit. Once a quorum read saw
        # this unique key, no subsequent read can legitimately lose it.
        assert len(set(present)) == 1 and (
            not (self.acknowledged or self.visible) or all(present)
        ), (self, present)


def longest_ack_gap_ms(completions_ns):
    """Measure observed silence between replies, including in-flight successes."""
    ordered = sorted(completions_ns)
    if len(ordered) < 2:
        return None
    return round(max(b - a for a, b in zip(ordered, ordered[1:])) / 1e6, 3)


def measure_public_voter_crash(
    writer,
    survivor_urls,
    writer_process,
    clients,
    iterations,
    *,
    indexed,
    voters=None,
    sync_logs=None,
    payload_bytes=0,
):
    """Measure a writer kill during public traffic without replaying unknown writes."""
    base = "/db/v1/tables/placed"
    barrier = Barrier(clients + 1)
    lock = Lock()
    ready_to_crash = Condition(lock)
    acknowledgements = []
    in_flight = 0
    rejected_at_cut = 0
    unknown_after_cut = 0
    cut = None
    crash_after = clients * iterations // 2

    def write(key, count, alternate):
        nonlocal in_flight, rejected_at_cut, unknown_after_cut
        deadline = time.monotonic() + 35
        started = time.monotonic_ns()
        retries = 0
        document = {"count": count}
        if payload_bytes:
            document["payload"] = crash_payload(key, payload_bytes)
        if indexed:
            document["label"] = mixed_index_label(count)
        payload = {"inserts": {key: document}, "sync_level": MIXED_WRITE_SYNC_LEVEL}
        while (remaining := deadline - time.monotonic()) > 0:
            with lock:
                before_cut = cut is None
                endpoint = writer if before_cut else alternate
                in_flight += 1
                if cut is None and len(acknowledgements) >= crash_after:
                    ready_to_crash.notify()
            pending = True
            rejected = False
            try:
                try:
                    status, body, _ = json_response(
                        endpoint + base + "/batch", "POST", payload, timeout=remaining
                    )
                except (urllib.error.URLError, OSError, http.client.HTTPException):
                    with lock:
                        if cut is None:
                            raise
                    return False, retries
                if status == 201:
                    result = json.loads(body)
                    assert (
                        result["status"] == "committed" and result["inserted"] == 1
                    ), result
                    with lock:
                        finished = time.monotonic_ns()
                        # Exclude this finished request before waking the
                        # fault driver, even if the client still holds the GIL.
                        in_flight -= 1
                        pending = False
                        acknowledgements.append(
                            (before_cut, finished, finished - started)
                        )
                        if cut is None and len(acknowledgements) >= crash_after:
                            ready_to_crash.notify()
                    return True, retries
                if definite_write_rejection(status, body) is not None:
                    rejected = True
                    retries += 1
                else:
                    with lock:
                        outage_started = cut is not None
                    # Transport loss and uncertain outcomes are checked by key
                    # on the recovered quorum instead of submitting them again.
                    if outage_started and (
                        status in (503, 504) or unknown_stateless_conflict(status, body)
                    ):
                        return False, retries
                    raise AssertionError((status, body, key))
            finally:
                if pending:
                    with lock:
                        in_flight -= 1
                        # Count attempts under the same lock as the fault.
                        # A pre-cut rejection can lead to a post-cut retry.
                        if rejected and before_cut and cut is not None:
                            rejected_at_cut += 1
                        elif not rejected and not before_cut:
                            unknown_after_cut += 1
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))
        raise TimeoutError(f"write was not admitted for {key}")

    def client(index):
        alternate = survivor_urls[index % len(survivor_urls)]
        reader = survivor_urls[(index + 1) % len(survivor_urls)]
        receipts, reads = [], []
        read_retries = Counter()
        write_retries = 0
        barrier.wait()
        for count in range(1, iterations + 1):
            key = f"voter-crash-{index:04d}-{count:05d}"
            acknowledged, attempts = write(key, count, alternate)
            write_retries += attempts
            started = time.monotonic_ns()
            try:
                visible, retries = read_mixed_document(
                    reader,
                    key,
                    count,
                    indexed,
                    allow_absent=not acknowledged,
                    payload_bytes=payload_bytes,
                )
            except Exception as exc:
                ended = time.monotonic_ns()
                with lock:
                    fault = cut
                details = {
                    "key": key,
                    "reader": reader,
                    "acknowledged": acknowledged,
                    "elapsed_ms": round((ended - started) / 1e6, 3),
                    "start_ms_from_crash": None
                    if fault is None
                    else round((started - fault) / 1e6, 3),
                }
                raise AssertionError(f"Crash read failed {details}: {exc}") from exc
            read_retries.update(retries)
            receipts.append(CrashRead(key, count, acknowledged, visible))
            reads.append(time.monotonic_ns() - started)
        return receipts, reads, write_retries, read_retries

    # A failed client can make the halfway cut unreachable. Preserve
    # its error instead of reporting an unrelated fault-driver timeout.
    failures = []

    def observe_failure(future):
        if future.exception() is not None:
            with ready_to_crash:
                failures.append(future)
                ready_to_crash.notify()

    with (
        sample_voters(voters, sync_logs=sync_logs) as resources,
        ThreadPoolExecutor(max_workers=clients) as pool,
    ):
        futures = [pool.submit(client, index) for index in range(clients)]
        for future in futures:
            future.add_done_callback(observe_failure)
        started = time.monotonic_ns()
        barrier.wait()
        # The halfway acknowledgement may drain the last write while all
        # clients read. Wait for the next dispatch and kill under the same lock.
        with ready_to_crash:
            assert ready_to_crash.wait_for(
                lambda: (
                    failures or (len(acknowledgements) >= crash_after and in_flight > 0)
                ),
                timeout=60,
            ), "no active write after the acknowledgement cut"
            if failures:
                failures[0].result()
            assert writer_process.poll() is None, (
                "initial writer exited before the fault"
            )
            acknowledged_at_cut = len(acknowledgements)
            inflight_at_crash = in_flight
            assert inflight_at_crash > 0, "no write attempt overlapped the fault"
            cut = time.monotonic_ns()
            writer_process.kill()
        writer_process.wait(timeout=15)
        results = [result.result() for result in futures]
        finished = time.monotonic_ns()

    pre_crash = [observed for _, observed, _ in acknowledgements[:acknowledged_at_cut]]
    post_crash = [observed for before, observed, _ in acknowledgements if not before]
    assert pre_crash and post_crash, (len(pre_crash), len(post_crash))
    receipts = [receipt for writes, _, _, _ in results for receipt in writes]
    timings = {
        **resources,
        "clients": clients,
        "writes_per_client": iterations,
        "write_sync_level": MIXED_WRITE_SYNC_LEVEL,
        "read_consistency": MIXED_READ_CONSISTENCY,
        "crash_payload_bytes": payload_bytes,
        "default_full_text": indexed,
        "unacknowledged_visible": sum(
            not row.acknowledged and row.visible for row in receipts
        ),
        "unacknowledged_missing": sum(not row.visible for row in receipts),
        "write_attempts_in_flight_at_crash": inflight_at_crash,
        "in_flight_definite_rejections": rejected_at_cut,
        "post_crash_dispatched_unacknowledged": unknown_after_cut,
        "pre_crash_acknowledged": len(pre_crash),
        "post_crash_dispatched_and_acknowledged": len(post_crash),
        "ms_to_first_new_write_ack": round((min(post_crash) - cut) / 1e6, 3),
        "ms_between_acks_across_fault": round(
            (min(post_crash) - max(pre_crash)) / 1e6, 3
        ),
        "longest_ack_gap_ms": longest_ack_gap_ms(
            observed for _, observed, _ in acknowledgements
        ),
        "pre_crash_acknowledged_writes_per_s": round(
            len(pre_crash) * 1e9 / (cut - started), 2
        ),
        "post_crash_acknowledged_writes_per_s": round(
            len(post_crash) * 1e9 / (finished - cut), 2
        ),
        "acknowledged_writes_per_s": round(
            len(acknowledgements) * 1e9 / (finished - started), 2
        ),
        "acknowledged_write_latency": summarize_latency_ns(
            latency for _, _, latency in acknowledgements
        ),
        "strong_read_latency": summarize_latency_ns(
            read for _, reads, _, _ in results for read in reads
        ),
        "definite_write_retries": sum(retries for _, _, retries, _ in results),
        "strong_read_retries": dict(
            sum((retries for _, _, _, retries in results), Counter())
        ),
    }
    return receipts, timings


def write_failure_evidence(path):
    # Deferred apply can push the proposal evidence out of the log tail
    # before the last client drains. Keep definite refusals separate so
    # they cannot crowd out the smaller number of uncertain outcomes.
    refused = deque(maxlen=8)
    unknown = deque(maxlen=16)
    interrupted = deque(maxlen=8)
    raft_apply = deque(maxlen=24)
    reads = deque(maxlen=12)
    try:
        with path.open(errors="replace") as stream:
            for line in stream:
                if (
                    "antfly_stall_lookup " in line
                    or "data read-index wait failed" in line
                ):
                    reads.append(line.strip()[:512])
                elif "QuePaxa write wait interrupted " in line:
                    # A matching local receipt can still resolve this wait.
                    interrupted.append(line.strip()[:512])
                elif any(
                    marker in line
                    for marker in (
                        "data apply backlog group_id=",
                        "data raft local apply group_id=",
                        "data raft apply wait timed out group_id=",
                    )
                ):
                    # Capture the apply budget, queue and watermark together.
                    # An advanced watermark cannot confirm the proposal.
                    raft_apply.append(line.strip()[:512])
                elif "data raft pre-admission failed" in line:
                    refused.append(line.strip()[:512])
                elif any(
                    marker in line
                    for marker in (
                        "public table batch outcome unknown ",
                        "batch has partial write outcome ",
                        "data raft batch outcome ",
                        "data raft batch forward outcome unknown",
                        "QuePaxa write outcome unknown",
                    )
                ):
                    unknown.append(line.strip()[:512])
    except OSError as err:
        return {"error": str(err)}
    evidence = {"refusals": list(refused), "unconfirmed": list(unknown)}
    if interrupted:
        evidence["interrupted_waits"] = list(interrupted)
    if raft_apply:
        evidence["raft_apply"] = list(raft_apply)
    if reads:
        evidence["reads"] = list(reads)
    return evidence


class UnconfirmedWriteResponse(AssertionError):
    def __init__(self, status, body):
        self.status = status
        self.body = body[:256].decode(errors="replace")
        super().__init__(status, self.body)


class UnconfirmedIncrement(AssertionError):
    def __init__(self, client, count, reason):
        self.client = client
        self.count = count
        self.failure = (
            {"status": reason.status, "body": reason.body}
            if isinstance(reason, UnconfirmedWriteResponse)
            else {"error": type(reason).__name__}
        )
        super().__init__(f"writer_{client} increment {count} unconfirmed: {reason}")


def local_port_exhausted(err):
    return getattr(getattr(err, "reason", err), "errno", None) == errno.EADDRNOTAVAIL


class ColdReader:
    """One worker owns one persistent connection per surviving gateway."""

    def __init__(self):
        self.connections = {}
        self.connects = 0

    def close(self):
        for conn in self.connections.values():
            conn.close()

    def get(self, uri, timeout):
        url = urlsplit(uri)
        assert url.scheme == "http" and url.query == "consistency=read_index"
        conn = self.connections.get(url.netloc)
        if conn is None:
            conn = http.client.HTTPConnection(url.netloc)
            self.connections[url.netloc] = conn
        conn.timeout = timeout
        if conn.sock is None:
            self.connects += 1
        else:
            conn.sock.settimeout(timeout)
        try:
            conn.request("GET", url.path + "?" + url.query)
            with conn.getresponse() as response:
                return response.status, response.read()
        except Exception:
            # Even a failed connect can leave HTTPConnection in Request-sent.
            conn.close()
            raise


def read_cold_receipt(uri, deadline, *, reader):
    """Strong GET after the timed interval. Never replay the original mutation."""
    port_retries = 0
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            status, body = reader.get(uri, timeout=remaining)
        except OSError as err:
            if not local_port_exhausted(err):
                raise
            port_retries += 1
            delay = 1
        else:
            if status != 503:
                return status, body, port_retries
            delay = 0.05
        time.sleep(min(delay, max(0, deadline - time.monotonic())))
    raise TimeoutError(
        f"Cold receipt read expired after {port_retries} port retries: {uri}"
    )


def report_unconfirmed_increments(readers, key, expected, failures, deadline):
    # Each writer has at most one outstanding increment. Observing its new
    # count proves visibility. An older count cannot rule out a later commit.
    for reader in readers:
        uri = reader + f"/db/v1/tables/placed/documents/{key}?consistency=read_index"
        evidence = {
            "reader": reader,
            "key": key,
            "attempted": expected,
            "write_failures": failures,
        }
        try:
            # The same local port exhaustion can affect the diagnostic GET.
            for attempt in range(31):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("diagnostic read budget exhausted")
                try:
                    status, body = json_request(uri, "GET", timeout=min(8, remaining))
                    break
                except OSError as err:
                    if not local_port_exhausted(err) or attempt == 30:
                        raise
                    evidence["port_retries"] = attempt + 1
                    time.sleep(1)
            evidence["status"] = status
            if status == 200:
                document = json.loads(body)
                evidence["observed"] = {field: document[field] for field in expected}
        except (
            OSError,
            http.client.HTTPException,
            ValueError,
            KeyError,
            TypeError,
        ) as err:
            evidence["error"] = str(err)
        print("Unconfirmed increments:", json.dumps(evidence), file=sys.stderr)


def journal_counters(cluster):
    """Sample local observations outside the timed interval on every voter."""
    path = "/internal/v1/catalog/journal-counters"
    snapshots = {}
    for node in sorted(cluster.processes):
        status, payload = request(cluster, node, "GET", path)
        if status == 404:
            continue  # Older binaries have no counters.
        assert status == 200, (node, status, payload)
        snapshot = json.loads(payload)
        assert snapshot["node"] == node and snapshot["version"] == 1, snapshot
        snapshots[node] = snapshot["system_catalog"]
    if snapshots and len(snapshots) != len(cluster.processes):
        raise AssertionError("partial catalog counter coverage")
    return snapshots


def journal_deltas(before, after):
    if before.keys() != after.keys():
        raise AssertionError("catalog voter set changed during measurement")
    result = {}
    for node, start in before.items():
        end = after[node]
        if start.keys() != end.keys():
            raise AssertionError("catalog counter schema changed")
        delta = {key: end[key] - value for key, value in start.items()}
        if any(value < 0 for value in delta.values()):
            raise AssertionError("catalog counters reset during measurement")
        result[node] = delta
    return result


def measure_public_mixed_rows(
    writer,
    readers,
    protocol,
    clients,
    iterations,
    *,
    metadata_backend="quepaxa",
    checkpoint=None,
    profile="custom_schema",
    write_admission_limit=None,
    read_concurrency=None,
    row_lifecycle=False,
    contended=False,
    catalog_creates=0,
    catalog_concurrency=1,
    catalog_kind="sequence",
    catalog_crash=None,
    catalog_cluster=None,
    voters=None,
    sync_logs=None,
):
    table_path = "/db/v1/tables/placed"
    batch_url = writer + table_path + "/batch"
    keys = [f"mixed-{index:06d}" for index in range(1 if contended else clients)]
    index_names = MIXED_FULL_TEXT_INDEXES.get(profile, ())
    indexed = bool(index_names)
    assignments = [(keys[i % len(keys)], i % len(readers)) for i in range(clients)]
    final_counter = ContendedCounter(clients, iterations) if contended else None
    admissions = [
        BoundedSemaphore(read_concurrency) if read_concurrency is not None else None
        for _ in readers
    ]

    stopped = Event()

    def write(payload):
        deadline = time.monotonic() + 35
        retries = Counter()
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, (payload, retries)
            status, body, headers = json_response(
                batch_url,
                "POST",
                {**payload, "sync_level": MIXED_WRITE_SYNC_LEVEL},
                timeout=remaining,
            )
            # Retrying an ambiguous error could increment the document twice.
            reason = definite_write_rejection(status, body)
            if reason is not None:
                delay = 0.01 if reason == "dispatch" else 1
                if reason != "dispatch":
                    assert headers.get("Retry-After") == "1", (status, body, headers)
                retries[reason] += 1
                time.sleep(min(delay, max(0, deadline - time.monotonic())))
                continue
            if status != 201:
                raise UnconfirmedWriteResponse(status, body)
            result = json.loads(body)
            assert result["status"] == "committed", result
            return result, retries

    for key, voter in assignments[: len(keys)]:
        document = {"count": 0}
        if contended:
            document.update({f"writer_{i}": 0 for i in range(clients)})
            if indexed:
                document["last_writer"] = 0
        if indexed:
            document["label"] = mixed_index_label(0)
        result, _ = write({"inserts": {key: document}})
        assert result["inserted"] == 1, result
        assert_mixed_document(readers[voter], key, 0, indexed, counter=final_counter)

    catalog_names = mixed_catalog_names(catalog_creates)
    catalog_receipts = []
    if catalog_names:
        # Prime SQL catalog admission and verify the receipt before timing.
        _, _, _, catalog_receipts, _ = create_mixed_catalog_objects(
            writer, readers[0], ["mixed_catalog_warmup"], kind=catalog_kind
        )
        assert_exact_sql_catalog_receipt(readers[0], catalog_receipts[0])
    # A killed voter's terminal counters cannot be recovered. Leave fault
    # runs to the independent receipt and application checks.
    sample_journal = (
        catalog_names
        and metadata_backend == "quepaxa"
        and catalog_cluster is not None
        and catalog_crash is None
    )
    initial_journal = journal_counters(catalog_cluster) if sample_journal else {}
    catalog_workers = min(catalog_concurrency, len(catalog_names))
    ready = Barrier(clients + catalog_workers + 1)
    lifecycle_operations = (
        "inserts",
        "reads_after_insert",
        "deletes",
        "reads_after_delete",
    )

    def run_client(client, key, voter):
        operations = [{"op": "$inc", "path": "count", "value": 1}]
        if indexed:
            operations.append(
                {"op": "$set", "path": "label", "value": mixed_index_label(0)}
            )
        counter = None
        if contended:
            counter = ContendedCounter(clients, iterations, client)
            operations.append({"op": "$inc", "path": f"writer_{client}", "value": 1})
            if indexed:
                operations.append(
                    {"op": "$set", "path": "last_writer", "value": client}
                )
        batch = {"transforms": [{"key": key, "operations": operations}]}

        writes = []
        update_windows = []
        lifecycle_acks = []
        history = []
        reads = []
        write_retries = Counter()
        read_retries = Counter()
        lifecycle_samples = (
            {kind: [] for kind in lifecycle_operations} if row_lifecycle else {}
        )
        ephemeral = mixed_ephemeral_key(key)
        ready.wait()
        for count in range(1, iterations + 1):
            if indexed:
                operations[1]["value"] = mixed_index_label(count)
            begin = time.monotonic_ns()
            if stopped.is_set():
                break
            try:
                result, retries = write(batch)
            except (
                OSError,
                http.client.HTTPException,
                AssertionError,
                ValueError,
            ) as err:
                stopped.set()
                raise UnconfirmedIncrement(client, count, err) from err
            finished = time.monotonic_ns()
            writes.append(finished - begin)
            update_windows.append((begin, finished))
            write_retries.update(retries)
            assert result["transformed"] == 1, result
            begin = time.monotonic_ns()
            read_retries.update(
                assert_mixed_document(
                    readers[voter],
                    key,
                    count,
                    indexed,
                    admission=admissions[voter],
                    counter=counter,
                )
            )
            read_end = time.monotonic_ns()
            reads.append(read_end - begin)
            if contended:
                history.append(
                    (
                        (finished - writes[-1], finished),
                        (begin, read_end),
                        tuple(counter.previous),
                        counter.last,
                    )
                )
            if row_lifecycle:
                document = {"count": count}
                if indexed:
                    document["label"] = MIXED_EPHEMERAL_LABEL
                for kind, payload, acknowledged, expected, read_kind in (
                    (
                        "inserts",
                        {ephemeral: document},
                        "inserted",
                        count,
                        "reads_after_insert",
                    ),
                    ("deletes", [ephemeral], "deleted", None, "reads_after_delete"),
                ):
                    begin = time.monotonic_ns()
                    outcome, retries = write({kind: payload})
                    acknowledged_at = time.monotonic_ns()
                    lifecycle_acks.append(acknowledged_at)
                    lifecycle_samples[kind].append(acknowledged_at - begin)
                    write_retries.update(retries)
                    assert outcome[acknowledged] == 1, outcome
                    begin = time.monotonic_ns()
                    read_retries.update(
                        assert_mixed_document(
                            readers[voter],
                            ephemeral,
                            expected,
                            indexed,
                            admission=admissions[voter],
                            label=MIXED_EPHEMERAL_LABEL,
                        )
                    )
                    lifecycle_samples[read_kind].append(time.monotonic_ns() - begin)
        return {
            "samples": {"updates": writes, "strong_reads": reads, **lifecycle_samples},
            "write_retries": write_retries,
            "read_retries": read_retries,
            "update_windows": update_windows,
            "lifecycle_acks": lifecycle_acks,
            "history": history,
        }

    first_index = quepaxa_applied_index(checkpoint) if checkpoint else None
    with (
        sample_voters(voters, sync_logs=sync_logs) as resources,
        ThreadPoolExecutor(max_workers=clients + catalog_workers) as pool,
    ):
        futures = [
            pool.submit(run_client, i, key, voter)
            for i, (key, voter) in enumerate(assignments)
        ]
        cut = (
            CatalogFaultCut(catalog_workers)
            if catalog_crash is not None and catalog_workers > 1
            else None
        )
        catalog_futures = [
            pool.submit(
                create_mixed_catalog_objects,
                writer,
                readers[0],
                catalog_names[worker::catalog_workers],
                ready,
                catalog_crash if worker == 0 else None,
                cut=cut,
                kind=catalog_kind,
                retain_unknown=catalog_crash is not None
                and catalog_workers > 1
                and catalog_kind == "sequence",
            )
            for worker in range(catalog_workers)
        ]
        begin = time.monotonic_ns()
        ready.wait()
        try:
            results = [future.result() for future in futures]
        except Exception:
            wait(futures)
            attempts = {}
            failures = {}
            for future in futures:
                if isinstance(err := future.exception(), UnconfirmedIncrement):
                    key, _ = assignments[err.client]
                    field = f"writer_{err.client}" if contended else "count"
                    attempts.setdefault(key, {})[field] = err.count
                    failures.setdefault(key, {})[field] = err.failure
            # Bound diagnostics across all independent keys as well as all
            # readers. They cannot turn the original failure into a success.
            deadline = time.monotonic() + 60
            for key, expected in attempts.items():
                report_unconfirmed_increments(
                    readers, key, expected, failures[key], deadline
                )
            raise
        data_finished = time.monotonic_ns()
        catalog_results = [future.result() for future in catalog_futures]
    journal = (
        journal_deltas(initial_journal, journal_counters(catalog_cluster))
        if sample_journal
        else {}
    )
    catalog_samples = []
    catalog_outcomes = Counter()
    catalog_admission_reasons = Counter()
    catalog_fault = None
    unresolved = []
    for samples, outcomes, admission_reasons, receipts, fault in catalog_results:
        committed = []
        for window, receipt in zip(samples, receipts, strict=True):
            if receipt["state"] == "committed":
                catalog_samples.append(window)
                committed.append(receipt)
            else:
                assert receipt["state"] == "unknown"
                unresolved.append(window)
        assert_exact_sql_catalog_receipt(readers[0], committed[-1])
        catalog_outcomes.update(outcomes)
        catalog_admission_reasons.update(admission_reasons)
        catalog_receipts.extend(receipts)
        if fault is not None:
            assert catalog_fault is None, "multiple metadata faults"
            catalog_fault = fault
    elapsed = data_finished - begin
    if contended:
        check_counter_history([result["history"] for result in results])
    slots = (
        {"applied_slots": quepaxa_applied_index(checkpoint) - first_index}
        if checkpoint
        else {}
    )
    read_retries = Counter()
    write_retries = Counter()
    for result in results:
        read_retries.update(result["read_retries"])
        write_retries.update(result["write_retries"])

    for reader in readers:
        for index_name in index_names:
            assert_mixed_index(
                reader, keys, iterations, index_name, row_lifecycle=row_lifecycle
            )
    for key, voter in assignments[: len(keys)]:
        assert_mixed_document(
            readers[voter], key, iterations, indexed, counter=final_counter
        )
    latencies = {
        kind: summarize_latency_ns(
            sample for result in results for sample in result["samples"][kind]
        )
        for kind in results[0]["samples"]
    }
    operation_count = sum(summary["count"] for summary in latencies.values())
    windows = [window for result in results for window in result["update_windows"]]
    latencies["updates"]["longest_ack_gap_ms"] = longest_ack_gap_ms(
        finish for _, finish in windows
    )
    if row_lifecycle:
        # Successful inserts and deletes also interrupt a gap between
        # update acknowledgements. Keep both measurements.
        acks = [finish for _, finish in windows]
        for result in results:
            acks.extend(result["lifecycle_acks"])
        latencies["longest_write_ack_gap_ms"] = longest_ack_gap_ms(acks)
    fault_metrics = {}
    if catalog_fault is not None:
        voter, crash_ns = catalog_fault
        assert begin < crash_ns < data_finished, (
            "metadata fault missed live data workload"
        )
        before = [finish for _, finish in windows if finish < crash_ns]
        after = [finish for start, finish in windows if start >= crash_ns]
        assert before and after, (
            "updates did not acknowledge on both sides of the crash"
        )
        assert all(start < crash_ns <= finish for start, finish in unresolved), (
            "unconfirmed DDL outside the metadata fault",
            unresolved,
        )
        outstanding = sum(
            start < crash_ns <= finish for start, finish in catalog_samples + unresolved
        )
        prior_ddl = sum(finish < crash_ns for _, finish in catalog_samples)
        new_ddl = [finish for start, finish in catalog_samples if start >= crash_ns]
        assert prior_ddl and new_ddl, "catalog commits must straddle the crash"
        first_ddl = min(new_ddl)
        fault_metrics = {
            "crashed_metadata_voter": voter,
            "pre_crash_catalog_commits": prior_ddl,
            "outstanding_catalog_operations": outstanding,
            "post_crash_new_catalog_commits": len(new_ddl),
            "pre_crash_acknowledged_updates": len(before),
            "post_crash_dispatched_and_acknowledged_updates": len(after),
            "ms_to_first_new_update_ack": round((min(after) - crash_ns) / 1e6, 3),
            "ms_between_update_acks_across_fault": round(
                (min(after) - max(before)) / 1e6, 3
            ),
            "ms_to_first_new_catalog_commit": round((first_ddl - crash_ns) / 1e6, 3),
        }
    if catalog_samples:
        overlap = sum(start < data_finished for start, _ in catalog_samples)
        completed = sum(finish <= data_finished for _, finish in catalog_samples)
        assert completed > 0, "no catalog mutations completed during the data workload"
        latencies["catalog_creates"] = {
            **({"system_catalog_proposals": journal} if journal else {}),
            **summarize_latency_ns(finish - start for start, finish in catalog_samples),
            "longest_ack_gap_ms": longest_ack_gap_ms(
                finish for _, finish in catalog_samples
            ),
            "concurrency": catalog_workers,
            "kind": catalog_kind,
            "operations_per_s": round(
                len(catalog_samples)
                * 1e9
                / (
                    max(finish for _, finish in catalog_samples + unresolved)
                    - min(start for start, _ in catalog_samples + unresolved)
                ),
                2,
            ),
            "started_during_data": overlap,
            "committed_during_data": completed,
            "unconfirmed": len(unresolved),
            "admission_retries": catalog_outcomes["admission_retries"],
            "admission_retry_reasons": dict(sorted(catalog_admission_reasons.items())),
            "not_applied_retries": catalog_outcomes["not_applied_retries"],
            "execution_capacity_retries": catalog_outcomes[
                "execution_capacity_retries"
            ],
            "dispatch_retries": catalog_outcomes["dispatch_retries"],
            "recovered_commit_receipts": catalog_outcomes["recovered_commit_receipts"],
            "verified_exact_receipt": True,
        }
    print(
        json.dumps(
            {
                "data_backend": protocol,
                "metadata_backend": metadata_backend,
                "default_schema": profile != "custom_schema",
                "default_full_text": profile == "default_full_text",
                "full_text_indexes": index_names,
                "clients": clients,
                "pairs_per_client": iterations,
                "write_sync_level": MIXED_WRITE_SYNC_LEVEL,
                "read_consistency": MIXED_READ_CONSISTENCY,
                "writers_per_key": clients if contended else 1,
                "counter_history_verified": contended,
                "write_admission_limit_override": write_admission_limit,
                "read_concurrency_limit": read_concurrency,
                "read_voters": len(readers),
                "phase": "metadata_crash" if catalog_fault is not None else "steady",
                "operations_per_s": round(operation_count * 1e9 / elapsed, 2),
                **latencies,
                **resources,
                "write_admission_retries": write_retries["admission"],
                "write_dispatch_retries": write_retries["dispatch"],
                "write_precommit_retries": write_retries["precommit"],
                "strong_read_retries": sum(read_retries.values()),
                "strong_read_deadline_retries": read_retries["deadline"],
                "strong_read_dispatch_retries": read_retries["dispatch"],
                "strong_read_group_leader_unavailable_retries": read_retries[
                    "group_leader_unavailable"
                ],
                "strong_read_storage_unavailable_retries": read_retries[
                    "storage_unavailable"
                ],
                **slots,
                **fault_metrics,
                **({"row_lifecycle": True} if row_lifecycle else {}),
            }
        ),
        flush=True,
    )
    return keys, catalog_receipts


def await_ready(cluster, nodes, expected=200):
    pending = set(nodes)
    deadline = time.monotonic() + 90
    while pending and time.monotonic() < deadline:
        for node in list(pending):
            if cluster.processes[node].poll() is not None:
                raise AssertionError(
                    f"Node {node} exited\n{cluster.logs[node].read_text()}"
                )
            try:
                if (
                    request(cluster, node, "GET", "/readyz", signed=False)[0]
                    == expected
                ):
                    pending.remove(node)
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                pass
        if pending:
            time.sleep(0.1)
    assert not pending, {node: cluster.logs[node].read_text() for node in pending}


def assert_definition_changes(cluster, node, table, admin_route, head, other_node=None):
    def current():
        status, body = request(cluster, node, "POST", admin_route, {})
        assert status == 200, (status, body)
        return next(
            record
            for record in json.loads(body)["tables"]
            if record["name"] == table.rsplit("/", 1)[-1]
        )

    before = current()
    version = json.loads(before["schema_json"] or "{}").get("version", 0)
    headers = {
        "X-Antfly-Schema-Mutation-Mode": "replace",
        "X-Antfly-Expected-Schema-Version": str(version),
    }
    schema_route = table + "/schema:mutate"

    def schema(field):
        return {
            "default_type": "doc",
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "properties": {field: {"type": "string"}},
                    }
                }
            },
        }

    status, body = request(
        cluster,
        node,
        "POST",
        schema_route,
        schema("category"),
        signed=False,
        headers=headers,
    )
    assert status in (401, 403), (status, body)
    with ThreadPoolExecutor(max_workers=2) as submit:
        writes = [
            submit.submit(
                request,
                cluster,
                voter,
                "POST",
                schema_route,
                schema(field),
                headers=headers,
            )
            for voter, field in ((node, "category"), (other_node or node, "title"))
        ]
        responses = [write.result() for write in writes]
    assert sorted(status for status, _ in responses) == [200, 409], responses
    applied = next(json.loads(body) for status, body in responses if status == 200)
    assert applied["version"] == version + 1, applied
    updated = current()
    assert updated["schema_json"] == applied["schema_json"], updated

    replacement = {**updated, "description": "qualified catalog definition"}
    definition_route = table + "/definition:stamped"
    status, body = request(
        cluster,
        node,
        "PUT",
        definition_route,
        {"expected": updated, "definition": replacement},
    )
    assert status == 202, (status, body)
    stamp = json.loads(body)
    for field in ("metadata_group_id", "metadata_incarnation"):
        assert stamp[field] == head[field], stamp
    assert stamp["index"] > 0 and stamp["term"] > 0, stamp
    status, body = request(
        cluster,
        node,
        "PUT",
        definition_route,
        {
            "expected": updated,
            "definition": {**replacement, "description": "stale edit"},
        },
    )
    assert status == 409, (status, body)
    final = current()
    assert final["description"] == replacement["description"], final
    index = table + "/indexes/metadata_text"
    status, body = request(cluster, node, "PUT", index, {"type": "full_text"})
    assert status == 202, (status, body)
    indexed = current()
    authored_index = json.loads(indexed["indexes_json"])["metadata_text"]
    for name in ("table-routing-snapshot", "linearizable-table-routing-snapshot"):
        status, body = request(
            cluster,
            node,
            "POST",
            "/internal/v2/catalog/" + name,
            {"table_name": indexed["name"]},
        )
        assert status == 200, (status, body)
        owner = json.loads(body)["tables"][0]
        assert owner["table_id"] == indexed["table_id"], owner
        assert json.loads(owner["schema_json"]) == json.loads(indexed["schema_json"]), (
            owner
        )
        assert json.loads(owner["indexes_json"])["metadata_text"] == authored_index, (
            owner
        )
    progress = {
        "table_id": indexed["table_id"],
        "node_id": 99,
        "schema_version": json.loads(indexed["schema_json"])["version"],
    }
    status, body = request(
        cluster, node, "POST", "/internal/v1/schema-progress/batch", [progress]
    )
    assert status == 200, (status, body)
    status, body = request(cluster, node, "POST", admin_route, {})
    assert status == 200, (status, body)
    assert progress in json.loads(body)["schema_progresses"], body

    status, body = request(cluster, node, "DELETE", index)
    assert status == 204, (status, body)
    final = current()
    assert "metadata_text" not in json.loads(final["indexes_json"])
    return final


def catalog_call(cluster, voter, query, *, retryable=False, expected_status=200):
    headers = {}
    purpose = None
    if (
        "fk_initial_create_status" in query
        or "fk_generation_publication_status" in query
        or "schema_validation_receipt_read" in query
        or "schema_validation_owner_read" in query
    ):
        purpose = "read"
    elif any(
        call in query
        for call in (
            "store_root_enroll",
            "store_root_enrollment_status",
            "sql_relation_boot_read",
            "sql_sequence_snapshot",
            "sql_type_snapshot",
            "sql_sequence_counter_mutate",
            "sql_sequence_counter_outcome",
            "table_retirement_queue",
            "table_retirement_owner_work",
            "scope_retirement_work",
            "sql_prepared_read",
            "sql_lock_read",
            "restore_coordinator_read",
            "restore_coordinator_progress",
            "restore_coordinator_receipt",
            "restore_coordinator_apply",
            "backup_cohort_read",
            "backup_cohort_first",
            "backup_cohort_write",
            "reserve_quepaxa_successor",
            "quepaxa_replacement_candidate",
            "quepaxa_successor_plan",
            "record_quepaxa_successor_readiness",
            "quepaxa_successor_ready_cut",
            "activate_quepaxa_successor",
        )
    ):
        purpose = "admin"
    if purpose:
        headers["X-Antfly-Setting-Grant"] = setting_grant(
            cluster.credentials, query, purpose
        )
    deadline = time.monotonic() + 10
    while True:
        status, body = request(
            cluster,
            voter,
            "POST",
            "/internal/v1/system-catalog",
            query,
            headers={
                "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
                **headers,
            },
        )
        if not (
            "store_root_enroll" in query
            and status == 500
            and body == b"MetadataMutationNotApplied"
            and time.monotonic() < deadline
        ):
            break
        time.sleep(0.1)
    if retryable and status == 503:
        return None
    expected = (
        (expected_status,) if isinstance(expected_status, int) else expected_status
    )
    assert status in expected, (voter, status, body)
    return json.loads(body) if status == 200 else body


def successor_root(store):
    return {name: store[name] for name in ("node_id", "store_id")} | {
        "root_incarnation": store["replica_root_incarnation"],
        "root_public_key": store["replica_root_public_key"],
    }


def successor_control(
    cluster,
    stores,
    group,
    table,
    voter,
    action,
    *,
    epoch=1,
    approval,
    grant=True,
    expected_status=200,
    wait_for_decoder=False,
):
    command = {
        "group": group,
        "table": table,
        "predecessor_epoch": epoch,
        "plan_digest": approval["digest"],
        "action": action,
    }
    endpoint = stores[voter]["api_url"] + (
        f"/internal/v1/groups/{group}/tables/{quote(table, safe='')}/quepaxa-successor"
    )
    deadline = time.monotonic() + 40
    while True:
        headers = {
            "Content-Type": "application/json",
            "X-Antfly-Trusted-Principal": service_token(cluster.credentials),
            "X-Antfly-Timeout-Ms": "5000",
        }
        if grant:
            headers["X-Antfly-Setting-Grant"] = setting_grant(
                cluster.credentials, command, "admin"
            )
        status, body = json_request(endpoint, "POST", command, headers=headers)
        if (
            expected_status == status == 503
            and body == b"SuccessorPlanQuorumUnavailable"
        ):
            break
        retryable = status in (503, 504) or (
            wait_for_decoder
            and status == 426
            and body == b"ApplicationDecoderUnavailable"
        )
        if not retryable or time.monotonic() >= deadline:
            break
        time.sleep(0.2)
    assert status == expected_status, (voter, status, body)
    return json.loads(body) if status == 200 else body


def activate_successor(cluster, node, ready, receipts):
    evidence = {"ready": ready, "receipts": receipts}
    assert (
        catalog_call(cluster, node, {"record_quepaxa_successor_readiness": evidence})
        == ready
    )
    assert catalog_call(cluster, node, {"activate_quepaxa_successor": ready}) == ready
    return evidence


def require_registered_root(identity, store):
    """Do not let a proof from a different disk redefine a live voter."""
    key = store["replica_root_public_key"]
    if isinstance(key, str):
        key = key.encode()
    assert store["live"] and store["status_generation"]
    assert identity["node_id"] == store["node_id"]
    assert identity["store_id"] == store["store_id"]
    assert identity["root_incarnation"] == store["replica_root_incarnation"]
    assert identity["public_key"] == list(key)


def confirm_enrollment(cluster, readers, identity):
    for voter in readers:
        observed = catalog_call(
            cluster, voter, {"store_root_enrollment_status": identity}
        )
        assert observed == identity, (identity["node_id"], voter)


def enroll_store_roots(
    cluster,
    cli,
    metadata_incarnation,
    roots,
    readers,
    *,
    replaces=None,
    registered=None,
    verifiers=None,
):
    """Enroll each physical root and its ML-DSA-87 verifier atomically."""
    enrolled_roots = {}
    for node, root in roots.items():
        if verifiers is not None and node in verifiers:
            # The spare for the losing compacted plan can become the final
            # replacement. Recheck its grant without resubmitting the proof.
            identity, _ = verifiers[node]
            assert identity["metadata_incarnation"] == metadata_incarnation
            require_registered_root(identity, registered[node])
            confirm_enrollment(cluster, readers, identity)
            enrolled_roots[node] = identity
            continue
        proof = json.loads(
            subprocess.check_output(
                [
                    str(cli),
                    "internal",
                    "store-root",
                    "proof",
                    "--replica-root-dir",
                    str(root),
                    "--metadata-incarnation",
                    metadata_incarnation,
                    "--node-id",
                    str(node),
                    "--store-id",
                    str(node),
                ]
                + (["--replaces-root", str(replaces[node])] if replaces else []),
                timeout=20,
            )
        )
        identity = proof["identity"]
        identity["root_incarnation"] = int(identity["root_incarnation"])
        identity["public_key"] = list(bytes.fromhex(identity["public_key"]))
        proof["signature"] = list(bytes.fromhex(proof["signature"]))
        if replaces:
            proof["replaces_root"] = int(proof["replaces_root"])
            assert proof["replaces_root"] == replaces[node]
        assert identity["metadata_incarnation"] == metadata_incarnation
        assert identity["node_id"] == identity["store_id"] == node
        if registered is not None:
            require_registered_root(identity, registered[node])
        pin = bytes.fromhex(identity["pq_key_id"])
        assert len(pin) == 32 and any(pin)
        binding = proof["mldsa87"]
        assert re.fullmatch("[0-9a-f]{5184}", binding["public_key"])
        assert re.fullmatch("[0-9a-f]{9254}", binding["signature"])
        identity["pq_key_id"] = list(pin)
        enrolled = catalog_call(cluster, readers[0], {"store_root_enroll": proof})
        assert enrolled == identity, node
        enrolled_roots[node] = identity
        confirm_enrollment(cluster, readers, identity)
        if verifiers is not None:
            public = bytes.fromhex(binding["public_key"])
            assert all(public != prior for _, prior in verifiers.values())
            verifiers[node] = (identity, public)
    return enrolled_roots


def start_catalog_voter(
    cluster,
    voter,
    metadata_backend,
    mode,
    placement_backend,
    *,
    binary=None,
    initial_placement=True,
    five_voter_shards=False,
    reconcile_successors=False,
    repair_placements=False,
    repair_failed_stores=False,
    automatic_split_bytes=None,
):
    if metadata_backend == "quepaxa":
        cluster.start(
            voter,
            mode,
            binary=binary,
            catalog=True,
            initial_placement=initial_placement,
            placement_backend=placement_backend,
            five_voter_shards=five_voter_shards,
            reconcile_successors=reconcile_successors,
            repair_placements=repair_placements,
            repair_failed_stores=repair_failed_stores,
            automatic_split_bytes=automatic_split_bytes,
        )
    else:
        cluster.start(voter, binary=binary)


def require_live_catalog_voters(cluster):
    # Cluster.stop removes intentional outages from the process map. A crash
    # of any other voter must not be hidden by a successful read or restart.
    for voter, process in cluster.processes.items():
        status = process.poll()
        if status is not None:
            raise AssertionError(
                f"Metadata voter {voter} unexpectedly exited with status {status}"
            )


def restart_catalog_majority(
    cluster,
    placement_backend="quepaxa",
    *,
    metadata_backend="quepaxa",
    voters=(2, 3),
    initial_placement=True,
):
    require_live_catalog_voters(cluster)
    for voter in voters:
        if voter in cluster.processes:
            cluster.stop(voter)
    for voter in voters:
        start_catalog_voter(
            cluster,
            voter,
            metadata_backend,
            "recover",
            placement_backend,
            initial_placement=initial_placement,
        )
    await_ready(cluster, voters)
    if metadata_backend == "raft":
        await_raft_metadata_leader(cluster)


def check_ranked_sql(cluster, voter, *, activate=False):
    """Enroll a fresh group once, then require the same activation after recovery."""
    binding = {"incarnation": cluster.default_incarnation, "generation": ""}
    deadline = time.monotonic() + 15

    def control(action, **params):
        status, raw = request(
            cluster,
            voter,
            "POST",
            "/internal/v1/catalog/ranked-sql",
            {**binding, "action": action, **params},
            request_deadline=deadline,
        )
        if status == 503:
            return None
        assert status == 200, (voter, status, raw)
        ack = json.loads(raw)
        assert ack["version"] == 1 and ack["node"] == voter, ack
        assert all(ack[key] == value for key, value in binding.items()), ack
        return ack

    attempted = False
    while time.monotonic() < deadline:
        state = control("status")
        if state is not None:
            if activate and state["epoch"] == 0:
                assert state["active"] is False, state
                attempted = True
                state = control("activate", expected_epoch=state["epoch"])
            if state is not None:
                assert attempted or not activate, state
                assert state["active"] is True and state["epoch"] == 1, state
                return
        # An activation can have committed despite a lost acknowledgement.
        # Re-observe the epoch before deciding whether to submit it again.
        time.sleep(0.1)
    raise AssertionError(("ranked SQL activation unavailable", voter))


def ddl_not_admitted(status, reply):
    return ddl_nonadmission_reason(status, reply) is not None


def ddl_nonadmission_reason(status, reply):
    if not (
        status == 503
        and reply.get("retryable") is True
        and reply.get("transaction_status") == "idle"
        and all(
            reply.get(field) is None
            for field in (
                "transaction_id",
                "mutation_outcome",
                "admission_outcome",
                "status",
                "ddl_receipt",
                "catalog_receipt",
            )
        )
    ):
        return None
    message = reply.get("message", "")
    code = reply.get("code")
    if code == "55P03" and message.startswith(
        "The database was busy with competing work; the statement was not applied."
    ):
        return "superseded"
    if code == "53300":
        for reason, prefix in (
            (
                "statement_read",
                "A consistent SQL statement read is temporarily unavailable.",
            ),
            ("execution_capacity", SQL_EXECUTION_NOT_ADMITTED),
            (
                "relation_publication",
                "The relation catalog publication is not ready to authorize this DDL. No schema change was admitted.",
            ),
            (
                "metadata_publication",
                "The metadata cluster is not yet ready for coordinated catalog publication. No schema change was admitted.",
            ),
        ):
            if message.startswith(prefix):
                return reason
    return None


def assert_public_sql_sequence_recovery(cluster, apis, metadata_backend):
    api, survivor, peer = (apis[node] + "/db/v1/sql" for node in (100, 101, 102))

    def catalog_voter(quepaxa_voter):
        if metadata_backend == "raft":
            return await_raft_metadata_leader(cluster)
        return quepaxa_voter

    def restart():
        restart_catalog_majority(
            cluster, metadata_backend, metadata_backend=metadata_backend
        )

    def mutate(endpoint, statement, timeout=25):
        status, body = json_request(
            endpoint, "POST", {"statement": statement}, timeout=timeout
        )
        return status, json.loads(body)

    sequence = "qualification_counter"

    def sequence_ddl(endpoint, statement):
        deadline = time.monotonic() + 25
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, statement
            status, reply = mutate(endpoint, statement, timeout=remaining)
            if not ddl_not_admitted(status, reply):
                break
            time.sleep(min(0.5, max(0, deadline - time.monotonic())))
        assert status == 200 and reply["catalog_receipt"]["state"] == "committed", (
            status,
            reply,
        )

    def next_value(endpoint):
        status, reply = mutate(endpoint, f"SELECT nextval('{sequence}')")
        assert status == 200 and len(reply["rows"]) == 1, (status, reply)
        return int(reply["rows"][0][0])

    sequence_ddl(api, f"CREATE SEQUENCE {sequence} START 100 INCREMENT 3 CACHE 1")
    assert next_value(peer) == 100
    assert next_value(survivor) == 103
    snapshot = catalog_call(
        cluster,
        catalog_voter(2),
        {
            "sql_sequence_snapshot": {
                "targets": [{"table": sequence}],
                "include_counters": True,
            }
        },
    )
    entry = snapshot["entries"][0]
    counter = {
        "target": entry["target"],
        "namespace_id": entry["namespace_id"],
        "sequence_id": entry["value"]["sequence"]["id"],
        "incarnation": snapshot["incarnation"],
        "request": {
            "expected": entry["counter"],
            "request_id": list(secrets.token_bytes(16)),
            "operation": {"set": {"value": 103, "called": True}},
        },
    }
    receipt = catalog_call(
        cluster, catalog_voter(2), {"sql_sequence_counter_mutate": counter}
    )
    assert receipt["success"]["state"]["revision"] == entry["counter"]["revision"] + 1
    cluster.stop(1)
    restart()
    assert (
        catalog_call(
            cluster, catalog_voter(3), {"sql_sequence_counter_outcome": counter}
        )
        == receipt
    )
    assert (
        catalog_call(
            cluster, catalog_voter(2), {"sql_sequence_counter_mutate": counter}
        )
        == receipt
    )
    assert next_value(survivor) == 106

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(next_value, (peer, survivor))) == [109, 112]
    assert (
        catalog_call(
            cluster, catalog_voter(2), {"sql_sequence_counter_outcome": counter}
        )
        == receipt
    )

    sequence_ddl(peer, f"ALTER SEQUENCE {sequence} RESTART WITH 200")
    assert next_value(survivor) == 200
    sequence_ddl(survivor, f"DROP SEQUENCE {sequence}")
    restart()
    status, reply = mutate(peer, f"SELECT nextval('{sequence}')")
    assert status != 200 and reply.get("code") == "42P01", (status, reply)


def stage_catalog_extension(root):
    # Core WASM exporting the Antfly allocation, release, and call ABI.
    # The call returns the fixed SQL scalar reply {"sql_null":false,"text":"7"}.
    module = bytes.fromhex(
        "0061736d0100000001130360017f017f60027f7f0060047f7f7f7f017e03040300010205050101018001075f04066d65"
        "6d6f7279020016616e74666c795f657874656e73696f6e5f616c6c6f6300001c616e74666c795f657874656e73696f6e"
        "5f667265655f62756666657200011a616e74666c795f657874656e73696f6e5f63616c6c5f746f6f6c00020a14030500"
        "4180200b02000b09004280808080d0030b0b23010041000b1d7b2273716c5f6e756c6c223a66616c73652c2274657874"
        "223a2237227d"
    )
    digest = hashlib.sha256(module).hexdigest()
    package = root / "sha256" / digest
    package.mkdir(parents=True)
    (package / "module.wasm").write_bytes(module)
    manifest = {
        "name": "qualification_extension",
        "version": "1.0.0",
        "digest": "sha256:" + digest,
        "relocatable": True,
        "artifacts": [
            {"kind": "wasm", "path": "module.wasm", "digest": "sha256:" + digest}
        ],
        "install": {
            "scopes_supported": ["embedded_db"],
            "runtimes": [{"name": "sql", "mode": "wasm", "artifact": "module.wasm"}],
        },
        "sql": {
            "default_version": "1.0.0",
            "exports": [
                {
                    "name": "qualification_marker",
                    "runtime": "sql",
                    "export_name": "qualification_marker",
                    "result": {"scalar": "int64"},
                    "volatility": "immutable",
                }
            ],
        },
    }
    (package / "extension.json").write_text(json.dumps(manifest))


class NativeFkRecoveryFaults:
    def __init__(self, *, lose_image=False, lose_store=False):
        self.lose_image = lose_image or lose_store
        self.lose_store = lose_store
        self.pause_provision = Event()
        self.pause_publish = Event()
        self.pause_replacement = Event()
        self.replacement_observed = Event()
        self.interrupted_image = None
        self.proxies = {}

    def proxy(self, endpoint):
        if endpoint in self.proxies:
            return self.proxies[endpoint][0]
        target = urlsplit(endpoint)
        faults = self

        class Handler(BaseHTTPRequestHandler):
            # The data nodes poll these endpoints continuously. A fresh pair
            # of loopback connections per poll can exhaust the host's ports
            # before the fault under test. Keep a private upstream per client.
            protocol_version = "HTTP/1.1"

            def handle(self):
                self.connection.settimeout(15)
                with closing(
                    http.client.HTTPConnection(target.hostname, target.port, timeout=15)
                ) as self.upstream:
                    try:
                        super().handle()
                    except (BrokenPipeError, ConnectionResetError):
                        # A data voter can die while waiting for another call.
                        pass

            def log_message(self, *_):
                pass

            def forward(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                if (
                    faults.pause_provision.is_set()
                    and b'"fk_initial_child_decision"' in body
                ):
                    call = json.loads(body).get("fk_initial_child_decision", {})
                    if call.get("action") == "provision":
                        self.send_error(503)
                        return
                if (
                    faults.pause_publish.is_set() or faults.pause_replacement.is_set()
                ) and b'"fk_initial_create_mutate"' in body:
                    command = json.loads(body).get("fk_initial_create_mutate", {})
                    if (
                        command.get("action") == "publish_child"
                        and faults.pause_publish.is_set()
                    ):
                        self.send_error(503)
                        return
                    if (
                        command.get("action")
                        in ("replace_native_child", "replace_native_child_store")
                        and faults.pause_replacement.is_set()
                    ):
                        faults.interrupted_image = command["native_child_adoption"][
                            "binding"
                        ]["physical_root_incarnation"]
                        faults.replacement_observed.set()
                        self.send_error(503)
                        return
                headers = {
                    key: value
                    for key, value in self.headers.items()
                    if key.lower() not in ("host", "connection")
                }
                try:
                    upstream = self.upstream
                    # The previous reply was read in full. Discard a socket
                    # closed by a voter restart before sending anything new.
                    if upstream.sock and select.select([upstream.sock], [], [], 0)[0]:
                        upstream.close()
                    upstream.request(
                        self.command, self.path, body=body, headers=headers
                    )
                    with upstream.getresponse() as response:
                        payload = response.read()
                        self.send_response(response.status)
                        for key, value in response.getheaders():
                            if key.lower() not in (
                                "content-length",
                                "transfer-encoding",
                                "connection",
                            ):
                                self.send_header(key, value)
                        self.send_header("Content-Length", str(len(payload)))
                        self.end_headers()
                        self.wfile.write(payload)
                except (OSError, http.client.HTTPException):
                    # The voter might have accepted a mutation. Never replay it.
                    self.close_connection = True

            do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = forward

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        address = f"http://127.0.0.1:{server.server_port}"
        self.proxies[endpoint] = (address, server, thread)
        return address

    def close(self):
        self.pause_provision.clear()
        self.pause_publish.clear()
        self.pause_replacement.clear()
        for _, server, thread in self.proxies.values():
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


def assert_native_owner_recovery(
    cluster,
    processes,
    apis,
    start_data,
    metadata_backend,
    placement_backend,
    cli,
    fk_faults,
):
    def catalog_voter():
        return await_raft_metadata_leader(cluster) if metadata_backend == "raft" else 2

    def read_catalog(voter, query):
        return request(
            cluster,
            voter,
            "POST",
            "/internal/v1/system-catalog",
            query,
            headers={
                "X-Antfly-Setting-Grant": setting_grant(
                    cluster.credentials, query, "admin"
                ),
                "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            },
        )

    voter = catalog_voter()
    status, body = request(
        cluster, voter, "POST", "/internal/v1/catalog/linearizable-snapshot", {}
    )
    assert status == 200, (status, body)
    incarnation = json.loads(body)["status"]["metadata_incarnation"]

    def enroll_store_root(node, *, replaces=None):
        return enroll_store_roots(
            cluster,
            cli,
            incarnation,
            {node: cluster.root / f"data-{node}" / "data" / "replicas"},
            (catalog_voter(),),
            replaces={node: replaces} if replaces is not None else None,
        )[node]

    for node in apis:
        enroll_store_root(node)

    node = 100
    lifetimes = {"sql_relation_lifetime_page": {"selection": {"node": node}}}

    def ready_boot(voter, previous=0, *, temporary_retired=False, target_node=node):
        deadline = time.monotonic() + 65
        while True:
            status, body = read_catalog(
                voter, {"sql_relation_boot_read": {"node": target_node}}
            )
            if status == 200:
                result = json.loads(body)
                boot = result.get("record")
                if (
                    result["registration_current"]
                    and boot
                    and boot["generation"] > previous
                    and boot["phase"] == "ready"
                ):
                    if temporary_retired:
                        status, page = read_catalog(voter, lifetimes)
                        if status == 200 and not json.loads(page)["entries"]:
                            return boot
                    else:
                        return boot
            assert time.monotonic() < deadline, (target_node, previous, status, body)
            time.sleep(0.25)

    before = ready_boot(voter)
    endpoint = apis[node] + "/db/v1/sql"
    status, body = json_request(endpoint + "/connections", "POST", {}, timeout=20)
    assert status == 200, (status, body)
    connection = json.loads(body)["connection_id"]
    statements = (
        "CREATE TEMP TABLE private_owner(id BIGINT PRIMARY KEY)",
        "INSERT INTO private_owner VALUES (1)",
        "SELECT id FROM private_owner",
    )
    for statement in statements:
        deadline = time.monotonic() + 25
        while True:
            status, body = json_request(
                endpoint,
                "POST",
                {"statement": statement, "connection_id": connection},
                timeout=20,
            )
            result = json.loads(body)
            if status == 200:
                break
            assert (
                statement == statements[0]
                and ddl_not_admitted(status, result)
                and (time.monotonic() < deadline)
            ), (statement, status, result)
            time.sleep(0.25)
    assert result["rows"] == [["1"]], result
    # A named prepared transaction can outlive its connection. Rolling back
    # a savepoint must not erase the transaction's TEMP access record.
    for statement in (
        "BEGIN",
        "SAVEPOINT before_temp",
        "SELECT id FROM private_owner",
        "ROLLBACK TO SAVEPOINT before_temp",
        "PREPARE TRANSACTION 'private_owner_forbidden'",
        "ROLLBACK",
    ):
        status, body = json_request(
            endpoint,
            "POST",
            {"statement": statement, "connection_id": connection},
            timeout=20,
        )
        result = json.loads(body)
        if statement.startswith("PREPARE"):
            assert status != 200 and result["code"] == "0A000", (status, result)
        else:
            assert status == 200, (statement, status, result)
            if statement.startswith("SELECT"):
                assert result["rows"] == [["1"]], result
    status, body = read_catalog(voter, lifetimes)
    assert status == 200 and len(json.loads(body)["entries"]) == 1, (status, body)

    processes[node].kill()
    assert processes[node].wait(timeout=15) == -signal.SIGKILL
    cluster.stop(1)
    restart_catalog_majority(
        cluster, placement_backend, metadata_backend=metadata_backend
    )
    start_data(node)
    after = ready_boot(catalog_voter(), before["generation"], temporary_retired=True)
    assert after["unclean_restart"], after

    # Restore the full voter set before new DDL activates additional decoders.
    start_catalog_voter(cluster, 1, metadata_backend, "recover", placement_backend)
    await_ready(cluster, (1, 2, 3))

    def current_sql_endpoint(data_node=node):
        status, payload = request(
            cluster,
            catalog_voter(),
            "POST",
            "/internal/v1/catalog/linearizable-snapshot",
            {},
        )
        assert status == 200, (status, payload)
        return next(
            store["api_url"] + "/db/v1/sql"
            for store in json.loads(payload)["stores"]
            if store["node_id"] == data_node and store["store_id"] == data_node
        )

    def native_sql(endpoint, statement):
        status, payload = json_request(
            endpoint, "POST", {"statement": statement}, timeout=20
        )
        return status, json.loads(payload)

    def recover_empty(previous):
        processes[node].kill()
        assert processes[node].wait(timeout=15) == -signal.SIGKILL
        start_data(node)
        boot = ready_boot(catalog_voter(), previous)
        assert boot["unclean_restart"], boot
        endpoint = current_sql_endpoint()
        deadline = time.monotonic() + 20
        while True:
            status, result = native_sql(endpoint, "SELECT id FROM unlogged_recovery")
            if status == 200:
                assert result["rows"] == [], result
                return boot["generation"], endpoint
            assert (
                status == 503 and result["retryable"] and time.monotonic() < deadline
            ), (
                status,
                result,
            )
            time.sleep(0.25)

    endpoint = current_sql_endpoint()
    create = (
        "CREATE UNLOGGED TABLE unlogged_recovery "
        "(id BIGINT PRIMARY KEY, score BIGINT, parent_id BIGINT, "
        "CONSTRAINT positive_score CHECK (score > 0))"
    )
    deadline = time.monotonic() + 25
    while True:
        status, result = native_sql(endpoint, create)
        if status == 200:
            break
        assert ddl_not_admitted(status, result) and time.monotonic() < deadline, (
            status,
            result,
        )
        time.sleep(0.25)
    status, result = native_sql(
        endpoint, "INSERT INTO unlogged_recovery (id, score) VALUES (1, 5)"
    )
    assert status == 200 and result["rows_affected"] == 1, (status, result)

    recovered_generation, endpoint = recover_empty(after["generation"])
    status, result = native_sql(
        endpoint, "INSERT INTO unlogged_recovery (id, score) VALUES (2, -1)"
    )
    assert status != 200 and result["code"] == "23514", (status, result)
    status, result = native_sql(
        endpoint, "INSERT INTO unlogged_recovery (id, score) VALUES (2, 5)"
    )
    assert status == 200 and result["rows_affected"] == 1, (status, result)
    status, result = native_sql(
        endpoint,
        "MERGE INTO unlogged_recovery t USING (VALUES (2, 7), (3, 9)) s(id, score) "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET score = s.score "
        "WHEN NOT MATCHED THEN INSERT (id, score) VALUES (s.id, s.score)",
    )
    assert status == 200 and result["rows_affected"] == 2, (status, result)
    status, result = native_sql(
        endpoint, "SELECT id, score FROM unlogged_recovery ORDER BY id"
    )
    assert status == 200 and result["rows"] == [["2", "7"], ["3", "9"]], (
        status,
        result,
    )
    status, result = native_sql(
        endpoint, "UPDATE unlogged_recovery SET parent_id = 2 WHERE id = 3"
    )
    assert status == 200 and result["rows_affected"] == 1, (status, result)
    add_fk = (
        "ALTER TABLE unlogged_recovery ADD CONSTRAINT same_owner_parent "
        "FOREIGN KEY (parent_id) REFERENCES unlogged_recovery(id) NOT VALID"
    )
    deadline = time.monotonic() + 35
    while True:
        status, result = native_sql(endpoint, add_fk)
        ddl = result.get("ddl_receipt") or {}
        if ddl.get("fk_generation_publication_id"):
            break
        assert ddl_not_admitted(status, result) and time.monotonic() < deadline, (
            status,
            result,
        )
        time.sleep(0.25)
    table_id = int(ddl["table_id"])
    admission = (status, result)
    deadline = time.monotonic() + 65
    while True:
        record = catalog_call(
            cluster,
            catalog_voter(),
            {"fk_generation_publication_status": table_id},
            retryable=True,
            expected_status=(200, 409),
        )
        if isinstance(record, bytes):
            assert record == b"GenerationPublicationNotFound", record
            record = None
        if record and record["phase"] == "published":
            status, payload = request(
                cluster,
                catalog_voter(),
                "POST",
                "/internal/v1/catalog/linearizable-snapshot",
                {},
            )
            if status == 200:
                table = next(
                    table
                    for table in json.loads(payload)["tables"]
                    if int(table["table_id"]) == table_id
                )
                if not table.get("read_schema_json"):
                    break
        assert time.monotonic() < deadline, (admission, record and record["phase"])
        time.sleep(0.25)
    for statement in (
        "DELETE FROM unlogged_recovery WHERE id = 2",
        "INSERT INTO unlogged_recovery VALUES (4, 5, 999)",
    ):
        status, result = native_sql(endpoint, statement)
        assert status != 200 and result["code"] == "23503", (statement, status, result)
    status, result = native_sql(
        endpoint, "INSERT INTO unlogged_recovery VALUES (4, 5, 2)"
    )
    assert status == 200 and result["rows_affected"] == 1, (status, result)
    _, endpoint = recover_empty(recovered_generation)
    status, result = native_sql(
        endpoint, "INSERT INTO unlogged_recovery VALUES (4, 5, 999)"
    )
    assert status != 200 and result["code"] == "23503", (status, result)
    for statement in (
        "INSERT INTO unlogged_recovery VALUES (2, 7, NULL)",
        "INSERT INTO unlogged_recovery VALUES (4, 5, 2)",
    ):
        status, result = native_sql(endpoint, statement)
        assert status == 200 and result["rows_affected"] == 1, (
            statement,
            status,
            result,
        )
    status, result = native_sql(endpoint, "DELETE FROM unlogged_recovery WHERE id = 2")
    assert status != 200 and result["code"] == "23503", (status, result)

    status, body = read_catalog(catalog_voter(), {"sql_relation_boot_read": {}})
    assert status == 200, (status, body)
    owner = json.loads(body)["record"]
    owner_node = owner["node_id"]
    gateway = current_sql_endpoint(
        next(node for node in processes if node != owner_node)
    )
    stopped = processes[owner_node]
    stopped.send_signal(signal.SIGSTOP)
    try:
        create_lost = (
            "CREATE UNLOGGED TABLE lost_fk "
            "(id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES lost_fk(id))"
        )
        deadline = time.monotonic() + 10
        while True:
            status, outcome = native_sql(gateway, create_lost)
            if status in (200, 202):
                break
            assert ddl_not_admitted(status, outcome) and time.monotonic() < deadline, (
                status,
                outcome,
            )
            time.sleep(0.15)
        lost_id = int(outcome["ddl_receipt"]["table_id"])
        status_query = {"fk_initial_create_status": lost_id}
        pending = catalog_call(cluster, catalog_voter(), status_query, retryable=True)
        assert pending["phase"] == "provisioning_child", pending
        assert (
            pending["plan"]["child"]["sql_persistence"]["owner_node_id"] == owner_node
        ), pending
        retired_group = int(pending["plan"]["child_ranges"][0]["group_id"])
    finally:
        stopped.send_signal(signal.SIGCONT)

    replica_root = cluster.root / f"data-{owner_node}" / "data" / "replicas"
    image = replica_root / f"group-{retired_group}" / "table-db"
    marker = replica_root / "native-initial-fk" / f"{retired_group:016x}.json"
    deadline = time.monotonic() + 10
    # Opening the DB means the owner has already read its scoped permit.
    # Withhold the catalog quorum before the newly written image can
    # complete publication, then lose that data process.
    while not image.is_dir():
        assert time.monotonic() < deadline, image
        time.sleep(0.001)
    paused = []
    try:
        for voter in cluster.processes.values():
            if voter.poll() is None:
                voter.send_signal(signal.SIGSTOP)
                paused.append(voter)
        assert marker.is_file(), marker
        # With no catalog quorum, the owner can finish its local image
        # and flush it while the release remains pending.
        deadline = time.monotonic() + 8
        physical_stamp = image / "root_identity.checkpoint"
        while not physical_stamp.is_file():
            assert time.monotonic() < deadline, physical_stamp
            time.sleep(0.025)
        time.sleep(0.5)
        stopped.kill()
        assert stopped.wait(timeout=15) == -signal.SIGKILL
    finally:
        for voter in paused:
            voter.send_signal(signal.SIGCONT)
    start_data(owner_node)
    deadline = time.monotonic() + 45
    while True:
        publication = catalog_call(
            cluster, catalog_voter(), status_query, retryable=True
        )
        if publication is None:
            assert time.monotonic() < deadline
            time.sleep(0.25)
            continue
        if publication["phase"] == "canceled":
            assert publication["native_unpublished_cancellation"], publication
            break
        assert publication["phase"] != "published", publication
        assert time.monotonic() < deadline, publication
        time.sleep(0.25)
    status, body = read_catalog(
        catalog_voter(),
        {"sql_relation_boot_read": {"retired_group": retired_group}},
    )
    proof = json.loads(body)
    assert (
        status == 200
        and proof["native_retired_image"]["namespace"]["table_id"] == lost_id
    ), (
        status,
        proof,
    )
    status, outcome = native_sql(gateway, "SELECT id FROM lost_fk")
    assert status != 200 and outcome["code"] == "42P01", (status, outcome)
    deadline = time.monotonic() + 45
    provision = marker.with_suffix(".binding")
    while image.exists() or marker.exists() or provision.exists():
        assert time.monotonic() < deadline, (image, marker, provision)
        time.sleep(0.25)
    print(
        "Canceled hidden native FK creation and reclaimed its cold storage after owner loss."
    )

    fk_faults.pause_provision.set()
    try:
        gateway = current_sql_endpoint()
        statement = (
            "CREATE UNLOGGED TABLE unproven_fk "
            "(id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES unproven_fk(id))"
        )
        deadline = time.monotonic() + 20
        while True:
            status, reply = native_sql(gateway, statement)
            if status in (200, 202):
                break
            assert ddl_not_admitted(status, reply) and time.monotonic() < deadline, (
                status,
                reply,
            )
            time.sleep(0.15)
        table_id = int(reply["ddl_receipt"]["table_id"])
        query = {"fk_initial_create_status": table_id}
        pending = catalog_call(cluster, catalog_voter(), query)
        assert (
            pending["phase"] == "provisioning_child"
            and not pending["child_provisioned"]
        ), pending
        native_owner = pending["plan"]["child"]["sql_persistence"]["owner_node_id"]
        group = pending["plan"]["child_ranges"][0]["group_id"]
        replicas = cluster.root / f"data-{native_owner}" / "data" / "replicas"
        marker = replicas / "native-initial-fk" / f"{group:016x}.json"
        image = replicas / f"group-{group}" / "table-db"
        assert not marker.exists() and not image.exists(), (marker, image)
        processes[native_owner].terminate()
        assert processes[native_owner].wait(timeout=30) == 0
        status, body = read_catalog(
            catalog_voter(), {"sql_relation_boot_read": {"node": native_owner}}
        )
        assert status == 200 and json.loads(body)["record"]["phase"] == "clean", (
            status,
            body,
        )
        start_data(native_owner)
    finally:
        fk_faults.pause_provision.clear()

    deadline = time.monotonic() + 45
    while True:
        publication = catalog_call(cluster, catalog_voter(), query, retryable=True)
        if publication is not None and publication["phase"] == "canceled":
            assert publication["native_unpublished_cancellation"], publication
            break
        assert time.monotonic() < deadline, publication
        time.sleep(0.25)
    while marker.exists() or image.exists():
        assert time.monotonic() < deadline, (marker, image)
        time.sleep(0.25)
    print("Retired a hidden native FK after a clean restart before first provision.")

    gateway = current_sql_endpoint()
    statement = "CREATE TABLE IF NOT EXISTS forward_fk_parent (id BIGINT PRIMARY KEY)"
    deadline = time.monotonic() + 25
    while True:
        status, reply = native_sql(gateway, statement)
        if status in (200, 202):
            break
        assert (
            ddl_not_admitted(status, reply)
            or (
                status == 409
                and reply.get("code") == "40001"
                and reply.get("retryable") is True
                and reply.get("transaction_status") == "idle"
            )
        ) and time.monotonic() < deadline, (status, reply)
        time.sleep(0.25)
    parent_table_id = int(reply["ddl_receipt"]["table_id"])
    # Wait for the parent shard to serve a read before issuing the seed write.
    # A pending placement can leave the outcome of a write ambiguous.
    while True:
        status, reply = native_sql(gateway, "SELECT id FROM forward_fk_parent")
        if status == 200:
            assert reply["rows"] == [], reply
            break
        assert (
            status == 503
            or reply.get("code") == "42P01"
            or (reply.get("code") == "40001" and reply.get("retryable") is True)
        ) and time.monotonic() < deadline, (status, reply)
        time.sleep(0.25)
    status, reply = native_sql(gateway, "INSERT INTO forward_fk_parent VALUES (1)")
    assert status == 200 and reply["rows_affected"] == 1, (status, reply)

    replacement_owner = None
    if fk_faults.lose_store and placement_backend == "raft":
        # Register the first eligible native owner after the replicated
        # parent has placed its voters.
        replacement_owner = min(processes) - 1
        start_data(replacement_owner)
        deadline = time.monotonic() + 30
        while True:
            status, body = request(
                cluster,
                catalog_voter(),
                "POST",
                "/internal/v1/catalog/linearizable-snapshot",
                {},
            )
            if status == 200 and any(
                store["node_id"] == replacement_owner
                and store["replica_root_incarnation"]
                for store in json.loads(body)["stores"]
            ):
                break
            assert time.monotonic() < deadline, (status, body)
            time.sleep(0.25)
        enroll_store_root(replacement_owner)
        ready_boot(catalog_voter(), target_node=replacement_owner)
        gateway = current_sql_endpoint(replacement_owner)

    fk_faults.pause_publish.set()
    try:
        statement = (
            "CREATE UNLOGGED TABLE forward_fk_child "
            "(id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES forward_fk_parent(id) ON UPDATE CASCADE)"
        )
        deadline = time.monotonic() + 25
        while True:
            status, reply = native_sql(gateway, statement)
            if status in (200, 202):
                break
            assert ddl_not_admitted(status, reply) and time.monotonic() < deadline, (
                status,
                reply,
            )
            time.sleep(0.25)
        query = {"fk_initial_create_status": int(reply["ddl_receipt"]["table_id"])}
        deadline = time.monotonic() + 45
        while True:
            previous = catalog_call(cluster, catalog_voter(), query, retryable=True)
            if previous is not None and previous["phase"] == "publishing_child":
                assert (
                    previous["parent_activated"] and previous["parent_acknowledged"]
                ), previous
                assert previous["child_released"], previous
                break
            assert time.monotonic() < deadline, previous
            time.sleep(0.25)
        status, reply = native_sql(gateway, "SELECT id FROM forward_fk_child")
        assert status != 200 and reply["code"] == "42P01", (status, reply)
        owner = previous["plan"]["child"]["sql_persistence"]["owner_node_id"]
        if replacement_owner is not None:
            assert owner == replacement_owner, (owner, replacement_owner)
        if metadata_backend == "quepaxa":
            cluster.stop(1)
        processes[owner].kill()
        assert processes[owner].wait(timeout=15) == -signal.SIGKILL
        # Lose the local discovery journal while retaining the exact empty
        # image and the store signing identity. Committed parent effects
        # require the catalog to rediscover the child on the next boot.
        child_group = previous["plan"]["child_ranges"][0]["group_id"]
        owner_root = cluster.root / f"data-{owner}" / "data" / "replicas"
        journal = owner_root / "native-initial-fk"
        marker = journal / f"{child_group:016x}.json"
        assert marker.is_file(), marker
        marker.unlink()
        (journal / f"{child_group:016x}.binding").unlink()
        child_image = owner_root / f"group-{child_group}" / "table-db"
        assert child_image.is_dir(), child_image
        old_root = int(previous["native_child_binding"]["identity"]["root_incarnation"])
        if fk_faults.lose_store:
            owner_root.rename(owner_root.with_name("replicas.lost"))
        elif fk_faults.lose_image:
            child_image.rename(child_image.with_name("table-db.lost"))
        if fk_faults.lose_image:
            fk_faults.pause_replacement.set()
        enrolled = (
            enroll_store_root(owner, replaces=old_root)
            if fk_faults.lose_store
            else None
        )
        start_data(owner)
        if enrolled is not None:
            deadline = time.monotonic() + 60
            while True:
                status, body = request(
                    cluster,
                    catalog_voter(),
                    "POST",
                    "/internal/v1/catalog/linearizable-snapshot",
                    {},
                )
                if status == 200:
                    owner_store = next(
                        (
                            store
                            for store in json.loads(body)["stores"]
                            if store["store_id"] == owner
                        ),
                        None,
                    )
                    if owner_store and int(
                        owner_store["replica_root_incarnation"]
                    ) == int(enrolled["root_incarnation"]):
                        break
                assert time.monotonic() < deadline, (status, body)
                time.sleep(0.25)
        if fk_faults.lose_image:
            assert fk_faults.replacement_observed.wait(timeout=75), (
                "owner never attempted to publish a replacement image"
            )
            status, reply = native_sql(
                current_sql_endpoint(owner), "SELECT id FROM forward_fk_child"
            )
            assert status != 200 and reply["code"] == "42P01", (status, reply)
            processes[owner].kill()
            assert processes[owner].wait(timeout=15) == -signal.SIGKILL
            fk_faults.pause_replacement.clear()
            start_data(owner)

        # Keep visibility paused until the replacement boot has submitted its
        # binding. The catalog could still publish from the old boot before
        # it observes the replacement registration.
        deadline = time.monotonic() + 60
        while True:
            durable = catalog_call(cluster, catalog_voter(), query, retryable=True)
            if durable is not None and durable.get("native_child_resumed"):
                assert durable["phase"] in ("published_hidden", "publishing_child"), (
                    durable
                )
                break
            assert time.monotonic() < deadline, durable
            time.sleep(0.25)
    finally:
        fk_faults.pause_publish.clear()

    deadline = time.monotonic() + 60
    while True:
        recovered = catalog_call(cluster, catalog_voter(), query, retryable=True)
        if recovered is not None and recovered["phase"] == "published":
            assert recovered["native_child_resumed"], recovered
            assert recovered["parent_staged"] == previous["parent_staged"], recovered
            assert recovered["parent_activated"] == previous["parent_activated"], (
                recovered
            )
            assert (
                recovered["parent_acknowledged"] == previous["parent_acknowledged"]
            ), recovered
            assert recovered["child_released"], recovered
            assert recovered["child_released"] != previous["child_released"], recovered
            original = previous["native_child_binding"]
            resumed = recovered["native_child_adoption"]
            assert resumed["boot_generation"] > original["boot_generation"], recovered
            same_image = (
                resumed["binding"]["physical_root_incarnation"]
                == original["binding"]["physical_root_incarnation"]
            )
            assert same_image != fk_faults.lose_image, recovered
            assert (
                resumed["identity"]["root_incarnation"]
                != original["identity"]["root_incarnation"]
            ) == fk_faults.lose_store, recovered
            assert (
                recovered.get("native_child_store_replaced", False)
                == fk_faults.lose_store
            ), recovered
            if fk_faults.lose_image:
                assert resumed["binding"]["physical_root_incarnation"] == (
                    fk_faults.interrupted_image
                ), recovered
            assert (
                recovered.get("native_child_replaced", False) == fk_faults.lose_image
            ), recovered
            break
        assert time.monotonic() < deadline, recovered
        time.sleep(0.25)
    if metadata_backend == "quepaxa":
        start_catalog_voter(cluster, 1, metadata_backend, "recover", placement_backend)
        await_ready(cluster, (1, 2, 3))
    if fk_faults.lose_image:
        status, body = read_catalog(
            catalog_voter(),
            {
                "sql_relation_boot_read": {
                    "node": owner,
                    "binding_table": query["fk_initial_create_status"],
                    "creation_scope": recovered["native_child_adoption"][
                        "creation_scope"
                    ],
                    "initial_fk_replacement": [1] * 32,
                }
            },
        )
        assert status == 200 and json.loads(body).get("uninitialized") is None, (
            status,
            body,
        )
    endpoint = current_sql_endpoint(owner)
    deadline = time.monotonic() + 20
    while True:
        status, reply = native_sql(endpoint, "SELECT id FROM forward_fk_child")
        if status == 200:
            assert reply["rows"] == [], reply
            break
        assert (
            status == 503 or reply.get("code") == "42P01"
        ) and time.monotonic() < deadline, (status, reply)
        time.sleep(0.25)

    if fk_faults.lose_store:
        print(
            "Recovered the hidden child on a newly enrolled root with unchanged parent receipts."
        )

    session_endpoint = endpoint
    if fk_faults.lose_store:
        # Use the new owner as the gateway. Its disk never hosted the
        # replicated parent, so guarded SQL must reach a surviving voter.
        deadline = time.monotonic() + 25
        for relation, rows in (
            ("forward_fk_parent", [["1"]]),
            ("forward_fk_child", []),
        ):
            while True:
                status, reply = native_sql(
                    session_endpoint, f"SELECT id FROM {relation}"
                )
                if status == 200:
                    assert reply["rows"] == rows, reply
                    break
                assert (
                    status == 503
                    and reply.get("retryable")
                    or reply.get("code") == "42P01"
                ) and time.monotonic() < deadline, (
                    relation,
                    status,
                    reply,
                )
                time.sleep(0.25)
    elif placement_backend == "raft":
        # The gateway must forward the native control to the child owner.
        # The parent leader must also fetch the failed root proof remotely.
        deadline = time.monotonic() + 25
        while True:
            status, body = request(
                cluster,
                catalog_voter(),
                "POST",
                "/internal/v1/catalog/linearizable-snapshot",
                {},
            )
            assert status == 200, (status, body)
            snapshot = json.loads(body)
            (group,) = (
                row["group_id"]
                for row in snapshot["ranges"]
                if int(row["table_id"]) == parent_table_id
            )
            voters = {
                store["node_id"]: (store["api_url"], report["local_leader"])
                for store in snapshot["stores"]
                for report in store.get("group_statuses", [])
                if report["group_id"] == group and report["local_voter"]
            }
            leaders = [node for node, (_, leader) in voters.items() if leader]
            if len(voters) == 3 and len(leaders) == 1:
                follower = next(
                    node for node in voters if node not in (owner, leaders[0])
                )
                session_endpoint = voters[follower][0] + "/db/v1/sql"
                print(
                    f"Running SQL rollback on Raft follower {follower} with "
                    f"native owner {owner} and parent leader {leaders[0]}."
                )
                break
            assert time.monotonic() < deadline, voters
            time.sleep(0.25)
    else:
        # QuePaxa has no fixed parent leader. Exercise the same remote
        # child path through a voter that owns a replicated batch writer.
        gateway_node = next(node for node in sorted(processes) if node != owner)
        session_endpoint = current_sql_endpoint(gateway_node)
        print(
            f"Running SQL rollback on voter {gateway_node} with native owner {owner}."
        )

    status, body = json_request(
        session_endpoint + "/connections", "POST", {}, timeout=20
    )
    assert status == 200, (status, body)
    connection = json.loads(body)["connection_id"]

    def session_sql(statement):
        status, body = json_request(
            session_endpoint,
            "POST",
            {"statement": statement, "connection_id": connection},
            timeout=25,
        )
        return status, json.loads(body)

    for statement, violates in (
        ("INSERT INTO forward_fk_child VALUES (2, 1)", False),
        ("INSERT INTO forward_fk_child VALUES (3, 9)", True),
        ("DELETE FROM forward_fk_parent WHERE id = 1", True),
    ):
        status, reply = session_sql("BEGIN")
        assert status == 200, (status, reply)
        status, reply = session_sql(statement)
        if status != 200:
            assert violates and reply["code"] == "23503", (statement, status, reply)
            status, reply = session_sql("ROLLBACK")
            assert status == 200, (status, reply)
            continue
        assert reply["rows_affected"] == 1, (statement, reply)
        status, reply = session_sql("COMMIT")
        if violates:
            assert status != 200 and reply["code"] == "23503", (
                statement,
                status,
                reply,
            )
        else:
            assert status == 200, (statement, status, reply)
    if placement_backend == "raft":
        proof_url = (
            session_endpoint.removesuffix("/db/v1/sql")
            + "/internal/v1/sql/failed-root-proof"
        )
        status, body = json_request(proof_url, "POST", {})
        assert status == 401, (status, body)
    status, reply = native_sql(endpoint, "INSERT INTO forward_fk_child VALUES (4, 1)")
    assert status in (200, 202) and reply["rows_affected"] == 1, (status, reply)
    status, reply = native_sql(
        endpoint, "UPDATE forward_fk_child SET parent_id = 9 WHERE id = 4"
    )
    assert status != 200 and reply["code"] == "23503", (status, reply)
    parent_endpoint = session_endpoint if fk_faults.lose_store else endpoint
    status, reply = native_sql(
        parent_endpoint, "UPDATE forward_fk_parent SET id = 5 WHERE id = 1"
    )
    assert status in (200, 202) and reply["rows_affected"] == 1, (status, reply)
    deadline = time.monotonic() + 15
    while True:
        status, reply = native_sql(
            endpoint, "SELECT id, parent_id FROM forward_fk_child ORDER BY id"
        )
        if status == 200 and reply["rows"] == [["2", "5"], ["4", "5"]]:
            break
        assert time.monotonic() < deadline, (status, reply)
        time.sleep(0.25)
    status, reply = native_sql(
        parent_endpoint, "DELETE FROM forward_fk_parent WHERE id = 5"
    )
    assert status != 200 and reply["code"] == "23503", (status, reply)
    status, reply = native_sql(
        parent_endpoint, "SELECT id FROM forward_fk_parent ORDER BY id"
    )
    assert status == 200 and reply["rows"] == [["5"]], (status, reply)
    print(
        "Resumed an FK with committed parent changes and verified stateless writes across the native child and replicated parent."
    )


def assert_grouped_source_publication(cluster, shards):
    def query(endpoint, group, value):
        path = (
            f"/internal/v1/groups/{group}/tables/placed/documents/%00relational_control"
        )
        return json_request(
            endpoint
            + path
            + "?consistency=read_index&_group_source="
            + quote(json.dumps(value), safe=""),
            "GET",
            headers={"X-Antfly-Trusted-Principal": service_token(cluster.credentials)},
        )

    status, body = json_request(
        shards[0]["writer"] + "/db/v1/tables/placed/artifacts/turns/enrichment",
        "PUT",
        {
            "kind": "group",
            "source": {
                "group_by": "thread_id",
                "order_by": "ordinal",
                "segment_by": "turn_id",
                "field": "text",
            },
        },
    )
    assert status in (200, 201, 204), (status, body)
    for shard in shards:
        deadline = time.monotonic() + 45
        while True:
            status, body = query(
                shard["writer"], shard["group_id"], {"action": "definitions"}
            )
            if status == 200:
                definition = next(
                    (
                        entry["definition"]
                        for entry in json.loads(body)
                        if entry["artifact"] == "turns"
                    ),
                    None,
                )
                if definition is not None:
                    status, body = query(
                        shard["writer"],
                        shard["group_id"],
                        {
                            "action": "activation",
                            "artifact": "turns",
                            "definition": definition,
                        },
                    )
                    if status == 200 and json.loads(body) is True:
                        break
            assert time.monotonic() < deadline, (
                "grouped source activation",
                shard["group_id"],
                status,
                body,
            )
            time.sleep(0.2)

    status_query = {
        "action": "status",
        "artifact": "turns",
        "definition": definition,
        "group": "thread",
        "segment": "a",
        "cell": 0,
    }

    def await_publication(after):
        deadline = time.monotonic() + 45
        while True:
            for shard in shards:
                status, body = query(shard["reader"], shard["group_id"], status_query)
                if status == 200:
                    publication = json.loads(body).get("snapshot")
                    if (
                        publication
                        and publication["revision"] > after
                        and publication["units"]
                    ):
                        assert len(publication["units"]) == 1, publication
                        return publication
            if time.monotonic() >= deadline:
                progress = [
                    query(
                        shard["reader"],
                        shard["group_id"],
                        {
                            "action": "backfill",
                            "artifact": "turns",
                            "definition": definition,
                        },
                    )
                    for shard in shards
                ]
                raise AssertionError(
                    ("grouped source publication", after, status, body, progress)
                )
            time.sleep(0.2)

    def write(shard, payload, counter):
        status, body = json_request(
            shard["writer"] + "/db/v1/tables/placed/batch",
            "POST",
            {**payload, "sync_level": "write"},
            timeout=20,
        )
        assert status == 201 and json.loads(body)[counter] == 1, (status, body)

    def insert(shard, key, ordinal, value):
        document = {
            "count": ordinal,
            "thread_id": "thread",
            "turn_id": "a",
            "ordinal": ordinal,
            "text": value,
        }
        write(shard, {"inserts": {key: document}}, "inserted")

    left, right = shards
    right_key = right["start_key"] + "-grouped"
    insert(left, "00-grouped", 1, "alpha")
    first = await_publication(0)
    insert(right, right_key, 2, "beta")
    combined = await_publication(first["revision"])
    assert (
        combined["units"] == first["units"]
        and combined["input_digest"] != first["input_digest"]
    ), combined
    write(right, {"deletes": [right_key]}, "deleted")
    restored = await_publication(combined["revision"])
    assert (
        restored["units"] == first["units"]
        and restored["input_digest"] == first["input_digest"]
    ), restored


def statement_read_unavailable(status, reply):
    return (
        status == 503
        and reply.get("code") == "53300"
        and reply.get("message", "").startswith("A consistent SQL statement read")
        and reply.get("retryable") is True
        and reply.get("transaction_id") is None
    )


def reported_raft_partition_owner(snapshot, group, voters):
    """Choose a fault target only when the parent has a stable voter roster."""
    voters = sorted(voters)
    expected = hashlib.sha256(
        b"antfly-raft-voter-set-v1\0"
        + b"".join(node.to_bytes(8, "big") for node in (len(voters), *voters))
    ).digest()
    reports = {
        store["node_id"]: status
        for store in snapshot["stores"]
        if store["live"]
        for status in store.get("group_statuses") or ()
        if status["group_id"] == group and status["local_voter"]
    }
    if not reports or reports.keys() != set(voters):
        return None
    for status in reports.values():
        if (
            not status["voter_set_known"]
            or status["voter_count"] != len(voters)
            or status["joint_consensus"]
            or status["transition_pending"]
        ):
            return None
        fingerprint = status["voter_set_fingerprint"]
        if isinstance(fingerprint, str):
            fingerprint = fingerprint.encode()
        if bytes(fingerprint) != expected:
            return None
    term = max(status["raft_term"] for status in reports.values())
    leaders = [node for node, status in reports.items() if status["local_leader"]]
    if (
        len(leaders) == 1
        and term > 0
        and reports[leaders[0]]["raft_term"] == term
        and sum(status["raft_term"] == term for status in reports.values())
        > len(voters) // 2
    ):
        return leaders[0]
    return None


def assert_public_sql_recovery(
    cluster,
    processes,
    apis,
    start_data,
    *,
    metadata_backend="quepaxa",
    placement_backend,
    sql_drop=False,
    sql_fk=False,
    sql_fk_partition=False,
    sql_session=False,
    sql_temp_cli=None,
    native_fk_recovery_faults=None,
    sql_validation_cli=None,
    sql_unique_index_cli=None,
    journaled_ddl=False,
):
    if sql_temp_cli:
        return assert_native_owner_recovery(
            cluster,
            processes,
            apis,
            start_data,
            metadata_backend,
            placement_backend,
            sql_temp_cli,
            native_fk_recovery_faults,
        )
    scope_retirement = sql_drop in SCOPE_RETIREMENT
    retire_database = sql_drop in DATABASE_RETIREMENT
    force = sql_drop in FORCED_DATABASE_RETIREMENT
    prepare_retirement = sql_drop in PREPARED_DATABASE_RETIREMENT
    lose_prepared_reply = sql_drop in LOST_PREPARED_REPLY
    commit_prepared = sql_drop in PREPARED_COMMIT
    logical_database = "sql_retirement_db" if retire_database else "default"
    namespace = "sql_retirement_scope" if sql_drop == "schema" else "public"
    relation = "sql_qualification"
    name = f"{namespace}.{relation}" if sql_drop == "schema" else relation
    peer_relation = f"{relation}_peer"
    ingress = 100
    api = apis[ingress] + "/db/v1/sql"

    def restart_metadata(voters=(2, 3)):
        restart_catalog_majority(
            cluster, placement_backend, metadata_backend=metadata_backend, voters=voters
        )

    def execute_sql(endpoint, statement, timeout, database, *, connection=None):
        payload = {"statement": statement}
        if database != "default":
            payload["database"] = database
        if connection is not None:
            payload["connection_id"] = connection
        status, body = json_request(endpoint, "POST", payload, timeout=timeout)
        return status, json.loads(body)

    def open_connection(endpoint):
        status, body = json_request(
            endpoint + "/connections",
            "POST",
            {"database": logical_database},
            timeout=25,
        )
        assert status == 200, (status, body)
        return json.loads(body)["connection_id"]

    def create(statement, database=logical_database, *, endpoint=None):
        endpoint = endpoint or api
        deadline = time.monotonic() + 25
        while True:
            status, reply = execute_sql(endpoint, statement, 20, database)
            if status == 200:
                break
            receipt = reply.get("catalog_receipt") or {}
            if (
                status == 202
                and receipt.get("state") == "committed"
                and (reply.get("ddl_receipt") or {}).get("state") == "pending"
            ):
                break
            if status == 409 and receipt.get("state") == "unknown":
                reply["catalog_receipt"] = recover_sql_catalog_create(
                    endpoint, receipt, time.monotonic() + 25
                )
                break
            # A retry needs a response proving that the DDL never ran.
            assert ddl_not_admitted(status, reply) and time.monotonic() < deadline, (
                statement,
                status,
                reply,
            )
            time.sleep(0.5)
        return reply

    if retire_database:
        create(f"CREATE DATABASE {logical_database}", database="default")
    if sql_drop == "schema":
        create(f"CREATE SCHEMA {namespace}")
    score_type = "BIGINT" if sql_validation_cli else "BIGINT NOT NULL"
    tables = {relation: name}
    if prepare_retirement:
        tables[peer_relation] = peer_relation
    table_ids = {}
    table_receipts = {}
    pending_activations = []
    for table, qualified in tables.items():
        reply = create(
            f"CREATE TABLE {qualified} (id TEXT PRIMARY KEY, score {score_type})"
        )
        assert reply["catalog_receipt"]["state"] == "committed", reply
        table_receipts[table] = reply["catalog_receipt"]
        table_ids[table] = int(reply["ddl_receipt"]["table_id"])
        if reply["ddl_receipt"]["state"] == "pending":
            pending_activations.append((table, reply["ddl_receipt"]["schema_version"]))
    table_id = table_ids[relation]

    def resolve(voter, table=relation):
        query = {
            "resolve": {
                "database": logical_database,
                "namespace": namespace,
                "table": table,
            }
        }
        deadline = time.monotonic() + 25
        while True:
            # A successful JSON null proves the retired table is absent.
            # An unavailable read returns the raw 503 body.
            resolved = catalog_call(cluster, voter, query, expected_status=(200, 503))
            if not isinstance(resolved, bytes):
                return resolved
            assert time.monotonic() < deadline, (voter, query)
            time.sleep(0.25)

    def catalog_readers():
        if metadata_backend == "raft":
            return (await_raft_metadata_leader(cluster),)
        return (2, 3)

    def restart_data_majority(voters):
        def stores(deadline):
            snapshot = recovery_snapshot(cluster, catalog_readers()[0], deadline)
            return {store["store_id"]: store for store in snapshot["stores"]}

        previous = stores(time.monotonic() + 8)
        assert all(node in previous for node in voters), previous
        for process in processes.values():
            process.kill()
            process.wait(timeout=15)
        for node in voters:
            start_data(node)
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            current = stores(deadline)
            if all(
                node in current
                and current[node]["live"]
                and current[node]["reporter_incarnation"]
                != previous[node]["reporter_incarnation"]
                for node in voters
            ):
                return tuple(current[node]["api_url"] + "/db/v1/sql" for node in voters)
            assert all(processes[node].poll() is None for node in voters)
            time.sleep(0.4)
        raise AssertionError("Cold data majority did not register")

    def resolve_tables(voter):
        return tuple(resolve(voter, table) for table in tables)

    original, *other_copies = (resolve_tables(voter) for voter in catalog_readers())
    assert all(original) and tuple(row["table_id"] for row in original) == tuple(
        table_ids.values()
    ), original
    assert all(copy == original for copy in other_copies)
    if sql_drop:
        cluster.stop(1)
    # The FK workload restarts both quorums after enforcing the first FK.
    # Wait for the initial placements before disrupting metadata.
    if not sql_fk or sql_fk_partition:
        restart_metadata()
    assert all(resolve_tables(voter) == original for voter in catalog_readers())

    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        snapshot = recovery_snapshot(cluster, catalog_readers()[0], deadline)
        ranges = [
            row for row in snapshot["ranges"] if row["table_id"] in table_ids.values()
        ]
        groups = {row["group_id"] for row in ranges}
        if len(ranges) == len(groups) == len(table_ids):
            assert {row["table_id"] for row in ranges} == set(table_ids.values()), (
                ranges
            )
            if placement_backend == "raft":
                members = {group: {} for group in groups}
                for store in snapshot["stores"]:
                    for replica in store.get("group_statuses", []):
                        group = replica["group_id"]
                        if group in groups:
                            members[group][store["store_id"]] = replica
                if all(
                    replicas.keys() == apis.keys()
                    and sum(replica["local_leader"] for replica in replicas.values())
                    == 1
                    for replicas in members.values()
                ):
                    break
            elif all(
                any(
                    (cluster.root / f"data-{node}").rglob(
                        f"quepaxa-data-admitted-{group}"
                    )
                )
                for group in groups
                for node in apis
            ):
                break
        time.sleep(0.25)
    else:
        raise AssertionError("SQL table did not enroll on every data voter")

    for table, schema_version in pending_activations:
        uri = (
            apis[ingress] + f"/db/v1/databases/{logical_database}/namespaces/"
            f"{namespace}/tables/{table}/constraints/status"
        )
        deadline = time.monotonic() + 25
        while True:
            status, body = json_request(uri, "GET")
            if status == 200:
                constraints = json.loads(body)
                if (
                    constraints["state"] == "enforced"
                    and constraints["schema_version"] == schema_version
                ):
                    break
                assert constraints["state"] in ("enforced", "validating"), constraints
            else:
                assert status in (503, 504), (status, body)
            assert time.monotonic() < deadline, (table, status, body)
            time.sleep(0.2)

    def mutate(
        endpoint, statement, *, await_visibility=False, database=logical_database
    ):
        deadline = time.monotonic() + 30
        while True:
            status, reply = execute_sql(endpoint, statement, 25, database)
            read_unavailable = statement_read_unavailable(status, reply)
            not_yet_visible = (
                await_visibility and status == 400 and reply.get("code") == "42P01"
            )
            busy_not_applied = (
                status == 503
                and reply.get("code") == "55P03"
                and reply.get("retryable")
                and reply.get("transaction_status") == "idle"
            )
            if not (
                (
                    (
                        (sql_fk or sql_validation_cli or sql_unique_index_cli)
                        and (read_unavailable or not_yet_visible or busy_not_applied)
                    )
                    or (
                        sql_session
                        and read_unavailable
                        and reply.get("transaction_status") == "idle"
                    )
                )
                and time.monotonic() < deadline
            ):
                return status, reply
            time.sleep(0.4)

    def write(endpoint, statement, *, await_visibility=False):
        status, reply = mutate(endpoint, statement, await_visibility=await_visibility)
        assert status == 200 and reply["rows_affected"] == 1, (status, reply)

    write(api, f"INSERT INTO {name} (id, score) VALUES ('a', 10)")
    if sql_session:
        status, body = json_request(api + "/connections", "POST", {}, timeout=20)
        assert status == 200, (status, body)
        connection = json.loads(body)["connection_id"]

        def execute(statement, *, retry_idle_read=False):
            deadline = time.monotonic() + 15
            while True:
                status, body = json_request(
                    api,
                    "POST",
                    {"statement": statement, "connection_id": connection},
                    timeout=25,
                )
                result = json.loads(body)
                if status == 200:
                    return result
                assert (
                    retry_idle_read
                    and status == 503
                    and result.get("code") == "53300"
                    and result.get("message", "").startswith(
                        "A consistent SQL statement read"
                    )
                    and result.get("transaction_status") == "idle"
                    and result.get("retryable")
                    and time.monotonic() < deadline
                ), (statement, status, body)
                time.sleep(0.4)

        assert execute("SELECT 1")["rows"] == [["1"]]
        execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        select = f"SELECT id, score FROM {name} ORDER BY id"
        assert execute(select)["rows"] == [["a", "10"]]
        write(
            apis[101] + "/db/v1/sql", f"INSERT INTO {name} (id, score) VALUES ('z', 20)"
        )
        cluster.stop(1)
        restart_metadata()
        assert execute(select)["rows"] == [["a", "10"]]
        execute("ROLLBACK")

        execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        assert execute(select)["rows"] == [["a", "10"], ["z", "20"]]
        execute("ROLLBACK")
        assert execute(select, retry_idle_read=True)["rows"] == [
            ["a", "10"],
            ["z", "20"],
        ]
        execute("BEGIN")
        assert (
            execute(f"INSERT INTO {name} (id, score) VALUES ('m', 30)")["rows_affected"]
            == 1
        )
        assert (
            execute(f"UPDATE {name} SET score = 11 WHERE id = 'a'")["rows_affected"]
            == 1
        )
        assert execute(f"DELETE FROM {name} WHERE id = 'z'")["rows_affected"] == 1
        peer = apis[101] + "/db/v1/sql"
        status, reply = mutate(peer, select)
        assert status == 200 and reply["rows"] == [["a", "10"], ["z", "20"]], (
            status,
            reply,
        )
        execute("COMMIT")
        status, reply = mutate(peer, select)
        assert status == 200 and reply["rows"] == [["a", "11"], ["m", "30"]], (
            status,
            reply,
        )
        status, body = json_request(
            api + "/connections/" + connection, "DELETE", timeout=20
        )
        assert status == 200, (status, body)
        status, body = json_request(
            api,
            "POST",
            {"statement": "SELECT 1", "connection_id": connection},
            timeout=20,
        )
        assert status != 200 and json.loads(body)["code"] == "08003", (status, body)
        return
    if not (sql_drop or sql_fk or sql_validation_cli or sql_unique_index_cli):
        processes[100].kill()
        processes[100].wait(timeout=15)
    survivor = apis[101] + "/db/v1/sql"

    def read_rows(endpoint, statement, expected, *, await_visibility=False):
        deadline = time.monotonic() + 25
        while True:
            status, reply = execute_sql(endpoint, statement, 20, logical_database)
            if status == 200:
                assert reply["rows"] == expected, reply
                return
            retryable_snapshot_loss = (
                status == 409
                and reply.get("code") == "40001"
                and reply.get("transaction_status") == "idle"
            )
            temporary = reply.get("retryable") and (
                status == 503 or retryable_snapshot_loss
            )
            not_yet_visible = await_visibility and reply.get("code") == "42P01"
            assert (temporary or not_yet_visible) and time.monotonic() < deadline, (
                status,
                reply,
            )
            time.sleep(0.4)

    def read(expected, *, statement=None):
        if statement is None:
            statement = f"SELECT id, score FROM {name} WHERE id = 'a'"
        read_rows(survivor, statement, expected)

    read([["a", "10"]])
    root_cli = sql_fk or sql_validation_cli or sql_unique_index_cli
    if root_cli:
        readers = catalog_readers()
        snapshot = recovery_snapshot(cluster, readers[0], time.monotonic() + 8)
        metadata_incarnation = snapshot["status"]["metadata_incarnation"]
        enroll_store_roots(
            cluster,
            root_cli,
            metadata_incarnation,
            {
                node: cluster.root / f"data-{node}" / "data" / "replicas"
                for node in apis
            },
            readers,
        )

    if sql_unique_index_cli:
        index = "qualification_unique_score"
        select_rows = f"SELECT id, score FROM {name} ORDER BY id"
        write(survivor, f"INSERT INTO {name} VALUES ('b', 20)")
        statement = f"CREATE UNIQUE INDEX {index} ON {name} (score)"
        deadline = time.monotonic() + 40
        while True:
            status, payload = execute_sql(api, statement, 25, logical_database)
            receipt = payload.get("ddl_receipt") or {}
            token = receipt.get("index_publication_token")
            if token:
                assert int(receipt["table_id"]) == table_id, receipt
                break
            assert ddl_not_admitted(status, payload) and time.monotonic() < deadline, (
                status,
                payload,
            )
            time.sleep(0.25)

        def await_index(endpoint):
            publication = (
                endpoint + f"/db/v1/databases/{logical_database}/namespaces/"
                f"{namespace}/tables/{relation}/indexes/{index}/publication"
            )
            deadline = time.monotonic() + 75
            while True:
                status, body = json_request(
                    publication,
                    "GET",
                    headers={"X-Antfly-Index-Publication-Token": token},
                    timeout=8,
                )
                if status == 200:
                    result = json.loads(body)
                    assert result["publication_token"] == token, result
                    assert int(result["table_id"]) == table_id, result
                    assert result["index_name"] == index, result
                    if result["state"] == "published" and not result.get(
                        "replication_pending"
                    ):
                        return
                    assert result["state"] in (
                        "pending",
                        "admission_unknown",
                        "published",
                    ), result
                else:
                    # The definition can change between resolving the table
                    # guard and reading the publication. Retry the same token.
                    changed_during_read = status == 409 and json.loads(body) == {
                        "error": "CatalogGenerationChanged"
                    }
                    assert status in (503, 504) or changed_during_read, (status, body)
                assert time.monotonic() < deadline, (status, body)
                time.sleep(0.25)

        def reject_duplicate(endpoint):
            status, reply = mutate(
                endpoint, f"INSERT INTO {name} VALUES ('duplicate', 10)"
            )
            assert status != 200 and reply.get("code") == "23505", (status, reply)

        await_index(apis[101])
        reject_duplicate(survivor)
        read_rows(survivor, select_rows, [["a", "10"], ["b", "20"]])
        restart_metadata()
        cold, peer = restart_data_majority((101, 102))
        await_index(cold.removesuffix("/db/v1/sql"))
        reject_duplicate(cold)
        write(peer, f"INSERT INTO {name} VALUES ('c', 30)")
        read_rows(cold, select_rows, [["a", "10"], ["b", "20"], ["c", "30"]])
        return

    if sql_validation_cli:
        if metadata_backend == "raft":
            owner = await_raft_metadata_leader(cluster)
        else:
            owner = await_quepaxa_catalog_worker(cluster)
            original_generation = await_catalog_work_generation(cluster, owner)
        survivors = tuple(
            voter for voter in sorted(cluster.processes) if voter != owner
        )
        assert len(survivors) == 2
        statement = f"ALTER TABLE {name} ALTER COLUMN score SET NOT NULL"
        status, body = json_request(api, "POST", {"statement": statement}, timeout=25)
        reply = json.loads(body)
        assert status in (200, 202, 409) and reply.get("ddl_receipt"), (status, reply)
        token = reply["ddl_receipt"]["schema_validation_token"]
        assert token
        publication = apis[101] + f"/db/v1/tables/{name}/schema/publication"

        def wait_for_publication():
            deadline = time.monotonic() + 60
            while True:
                require_live_catalog_voters(cluster)
                status, body = json_request(
                    publication,
                    "GET",
                    headers={"X-Antfly-Schema-Validation-Token": token},
                    timeout=12,
                )
                if status == 200:
                    result = json.loads(body)
                    assert result["schema_validation_token"] == token
                    if result["state"] == "succeeded":
                        assert result["owner_count"] == result["installed"] == 1, result
                        return result
                    assert result["state"] == "pending", result
                else:
                    assert status == 503, (status, body)
                assert time.monotonic() < deadline, (status, body)
                time.sleep(0.4)

        # Recover the admitted job on the replacement catalog owner.
        cluster.stop(owner)
        restart_metadata(survivors)
        if metadata_backend == "raft":
            assert await_raft_metadata_leader(cluster) in survivors
        else:
            successor = await_quepaxa_catalog_worker(cluster)
            assert successor in survivors
            assert (
                await_catalog_work_generation(cluster, successor) > original_generation
            )
        published = wait_for_publication()
        restart_metadata(survivors)
        recovered = wait_for_publication()
        assert recovered["active_schema_version"] == published["active_schema_version"]
        read([["a", "10"]])
        status, reply = mutate(
            survivor, f"INSERT INTO {name} (id, score) VALUES ('null-score', NULL)"
        )
        assert status != 200 and reply.get("code") == "23502", (status, reply)
        return

    def partition_owner(table):
        voter = catalog_readers()[0]
        snapshot = recovery_snapshot(cluster, voter, time.monotonic() + 8)
        (row,) = (item for item in snapshot["ranges"] if item["table_id"] == table)
        group = row["group_id"]
        namespace = b"".join(
            int(value).to_bytes(8, "big")
            for value in (
                table,
                row.get("doc_identity_shard_id") or group,
                row.get("doc_identity_range_id") or row.get("range_id") or group,
            )
        )
        address = {"group_id": group, "namespace": list(namespace)}
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if placement_backend == "raft":
                node = reported_raft_partition_owner(snapshot, group, apis)
                if node is not None:
                    return node, address
                time.sleep(0.2)
                snapshot = recovery_snapshot(cluster, catalog_readers()[0], deadline)
                continue
            for placement in snapshot["placement_intents"]:
                record = placement["record"]
                if record["group_id"] != group:
                    continue
                node = record["local_node_id"]
                status, body = json_request(
                    apis[node] + f"/internal/v1/groups/{group}/quepaxa/work-owner",
                    "POST",
                    {
                        "metadata_group": snapshot["status"]["metadata_group_id"],
                        "metadata_incarnation": snapshot["status"][
                            "metadata_incarnation"
                        ],
                        "table_id": table,
                        "node": node,
                        "placement_version": record["metadata_version"],
                    },
                    headers={
                        "X-Antfly-Trusted-Principal": service_token(
                            cluster.credentials
                        ),
                    },
                    timeout=4,
                )
                if status == 200:
                    return node, address
                assert status in (503, 504), (node, status, body)
            time.sleep(0.2)
        raise AssertionError(
            f"No {placement_backend} owner for partition parent {group}"
        )

    def stop_partition_owner(receipt, node, address):
        voter = catalog_readers()[0]
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            publication = catalog_call(
                cluster,
                voter,
                {"fk_initial_create_status": int(receipt["table_id"])},
                retryable=True,
            )
            lookup = (publication or {}).get("partition_journal")
            if lookup:
                query = {
                    "schema_validation_owner_read": {
                        "lookup": lookup,
                        "ordinal": 0,
                        "projection": "replay",
                        "source_owner": address,
                    }
                }
                replay = catalog_call(cluster, voter, query, retryable=True)
                if replay and replay["head"]["ready"]:
                    assert replay["head"]["released"] == 0, replay["head"]
                    owner = replay["owner"]
                    assert owner["root_epoch"] == 0, owner
                    processes[node].kill()
                    processes[node].wait(timeout=15)
                    return query, owner["physical_root_incarnation"]
            time.sleep(0.05)
        raise AssertionError("Partition parent never acknowledged ready")

    if sql_fk:

        def submit_fk(endpoint, statement):
            connection = None if sql_fk_partition else open_connection(endpoint)
            deadline = time.monotonic() + 30
            while True:
                if connection is None:
                    status, reply = mutate(endpoint, statement)
                else:
                    status, reply = execute_sql(
                        endpoint, statement, 25, logical_database, connection=connection
                    )
                if not ddl_not_admitted(status, reply) or time.monotonic() >= deadline:
                    break
                time.sleep(0.4)
            assert status in (200, 202), (status, reply)
            receipt = reply["ddl_receipt"]
            assert receipt["fk_generation_publication_id"], receipt
            return receipt

        def await_fk_publication(receipt):
            publication_id = receipt["fk_generation_publication_id"]
            query = {"fk_generation_publication_status": int(receipt["table_id"])}
            deadline = time.monotonic() + 105
            while True:
                installed = catalog_call(
                    cluster, catalog_readers()[0], query, retryable=True
                )
                if installed is not None:
                    observed = installed["plan"]["id"]
                    observed_id = (
                        observed.encode()
                        if isinstance(observed, str)
                        else bytes(observed)
                    )
                    assert observed_id.hex() == publication_id, installed
                    assert installed["phase"] != "canceled", installed
                    if installed["phase"] == "published":
                        return
                assert time.monotonic() < deadline, (receipt, installed)
                time.sleep(0.4)

        def wait_initial_fk(receipt, child):
            child_id = int(receipt["table_id"])
            publication_query = {"fk_initial_create_status": child_id}
            deadline = time.monotonic() + 105
            while True:
                require_live_catalog_voters(cluster)
                voter = catalog_readers()[0]
                try:
                    published = catalog_call(
                        cluster, voter, {"resolve": {"table": child}}, retryable=True
                    )
                except urllib.error.URLError:
                    if (
                        cluster.processes[voter].poll() is not None
                        or time.monotonic() >= deadline
                    ):
                        raise
                    time.sleep(0.4)
                    continue
                if published is not None:
                    assert published["table_id"] == child_id, published
                    break
                if time.monotonic() >= deadline:
                    publication = catalog_call(cluster, voter, publication_query)
                    diagnostic = {
                        key: publication.get(key)
                        for key in (
                            "phase",
                            "revision",
                            "child_provisioned",
                            "partition_journal",
                            "partition_ready",
                        )
                    }
                    if lookup := diagnostic["partition_journal"]:
                        journal = catalog_call(
                            cluster,
                            voter,
                            {
                                "schema_validation_receipt_read": {
                                    "lookup": lookup,
                                    "expected": {"admission": {}},
                                }
                            },
                            retryable=True,
                        )
                        head = (journal or {}).get("head") or {}
                        diagnostic["parent_progress"] = {
                            key: head.get(key)
                            for key in ("phase", "ready", "installed", "released")
                        }
                    raise AssertionError((receipt, diagnostic))
                time.sleep(0.4)
            assert all(
                resolve(voter, child) == published for voter in catalog_readers()
            )
            return published, publication_query

        def reject_fk(endpoint, statement, *, await_visibility=False):
            status, reply = mutate(
                endpoint, statement, await_visibility=await_visibility
            )
            assert status != 200 and reply.get("code") == "23503", (status, reply)

        if sql_fk_partition:
            peer = apis[102] + "/db/v1/sql"
            partitioned = "sql_fk_partitioned_qualification"
            leaf = f"{partitioned}_2026"
            partition_receipt = submit_fk(
                api,
                f"CREATE TABLE {partitioned} (id TEXT, ts TIMESTAMPTZ, parent_id TEXT NOT NULL, "
                f"PRIMARY KEY (id, ts), FOREIGN KEY (parent_id) REFERENCES {name}(id)) "
                "PARTITION BY RANGE (ts)",
            )
            parent, _ = wait_initial_fk(partition_receipt, partitioned)
            data_majority = (101, 102)
            owner_after_loss = None
            if sql_fk_partition == "owner-loss":
                assigned, address = partition_owner(parent["table_id"])
                data_majority = tuple(
                    node for node in (100, 101, 102) if node != assigned
                )
                survivor, peer = (apis[node] + "/db/v1/sql" for node in data_majority)

            leaf_receipt = submit_fk(
                peer,
                f"CREATE TABLE {leaf} PARTITION OF {partitioned} "
                "FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
            )
            if sql_fk_partition == "owner-loss":
                owner_after_loss = stop_partition_owner(leaf_receipt, assigned, address)
            cluster.stop(1)
            restart_metadata()
            _, leaf_query = wait_initial_fk(leaf_receipt, leaf)
            next_leaf = f"{partitioned}_2027"
            voter = catalog_readers()[0]
            publication = catalog_call(cluster, voter, leaf_query)
            parent_query = {
                "schema_validation_receipt_read": {
                    "lookup": publication["partition_journal"],
                    "expected": {"admission": {}},
                }
            }
            deadline = time.monotonic() + 30
            while True:
                parent = catalog_call(cluster, voter, parent_query, retryable=True)
                if parent and parent["head"]["phase"] == "succeeded":
                    break
                assert time.monotonic() < deadline, parent
                time.sleep(0.4)
            if owner_after_loss:
                replay_query, original_root = owner_after_loss
                adopted = catalog_call(cluster, voter, replay_query)["owner"]
                assert (
                    adopted["root_epoch"] > 0
                    and adopted["root_origin"] == original_root
                ), adopted
                assert adopted["physical_root_incarnation"] != original_root, adopted
                print(
                    "Recovered the accepted schema progress on a replacement physical root."
                )
            next_receipt = submit_fk(
                survivor,
                f"CREATE TABLE {next_leaf} PARTITION OF {partitioned} "
                "FOR VALUES FROM ('2027-01-01') TO ('2028-01-01')",
            )
            wait_initial_fk(next_receipt, next_leaf)
            select_leaf = f"SELECT id, parent_id FROM {leaf}"
            select_family = f"SELECT id, parent_id FROM {partitioned}"
            read_rows(peer, select_leaf, [], await_visibility=True)
            write(
                peer,
                f"INSERT INTO {name} (id, score) VALUES ('partition-parent', 50)",
            )
            reject_fk(
                peer,
                f"INSERT INTO {partitioned} VALUES ('orphan', '2026-06-01', 'missing')",
                await_visibility=True,
            )
            write(
                survivor,
                f"INSERT INTO {partitioned} VALUES ('partition-row', '2026-06-01', 'partition-parent')",
                await_visibility=True,
            )
            insert_second = f"INSERT INTO {partitioned} VALUES ('second-row', '2027-06-01', 'partition-parent')"
            if owner_after_loss and placement_backend == "raft":
                # A group born during the outage has no durable decoder floor.
                # Require a definite refusal while the voter is down, then
                # rejoin it only to authorize the new protocol. The final cold
                # majority will again exclude this voter.
                select_second = f"SELECT id, parent_id FROM {next_leaf}"
                read_rows(peer, select_second, [], await_visibility=True)
                status, reply = execute_sql(peer, insert_second, 25, logical_database)
                assert (
                    statement_read_unavailable(status, reply)
                    and reply.get("transaction_status") == "idle"
                ), (status, reply)
                read_rows(peer, select_second, [])
                start_data(assigned)
                print(
                    "Verified refusal before BEGIN and restarted the missing Raft voter."
                )
            write(peer, insert_second, await_visibility=True)
            expected = [["partition-row", "partition-parent"]]
            second = [["second-row", "partition-parent"]]
            read_rows(peer, select_leaf, expected)
            survivor, peer = restart_data_majority(data_majority)
            read_rows(
                survivor,
                select_family + " ORDER BY id",
                expected + second,
                await_visibility=True,
            )
            read_rows(peer, select_leaf, expected, await_visibility=True)
            read_rows(
                peer,
                f"SELECT id, parent_id FROM {next_leaf}",
                second,
                await_visibility=True,
            )
            reject_fk(survivor, f"DELETE FROM {name} WHERE id = 'partition-parent'")
            print("Recovered partition birth and enforced the inherited foreign key.")
            return

        child = "sql_fk_qualification"
        receipt = submit_fk(
            api,
            f"CREATE TABLE {child} (id TEXT PRIMARY KEY, parent_id TEXT NOT NULL, "
            f"CONSTRAINT qualification_parent FOREIGN KEY (parent_id) REFERENCES {name}(id))",
        )
        published, publication_query = wait_initial_fk(receipt, child)
        peer = apis[102] + "/db/v1/sql"

        def read_child(endpoint, expected, *, await_visibility=False):
            read_rows(
                endpoint,
                f"SELECT id, parent_id FROM {child} ORDER BY id",
                expected,
                await_visibility=await_visibility,
            )

        read_child(api, [], await_visibility=True)
        read_child(peer, [], await_visibility=True)
        read_child(survivor, [], await_visibility=True)
        write(
            api,
            f"INSERT INTO {child} (id, parent_id) VALUES ('child', 'a')",
            await_visibility=True,
        )
        reject_fk(
            peer,
            f"INSERT INTO {child} (id, parent_id) VALUES ('orphan', 'missing')",
            await_visibility=True,
        )
        reject_fk(survivor, f"DELETE FROM {name} WHERE id = 'a'", await_visibility=True)
        cluster.stop(1)
        restart_metadata()
        readers = catalog_readers()
        assert all(resolve(voter, child) == published for voter in readers)
        publication = catalog_call(cluster, readers[0], publication_query)
        assert publication["phase"] == "published", publication
        assert publication["child_provisioned"] and publication["child_released"], (
            publication
        )
        assert publication["parent_staged"] and publication["parent_activated"], (
            publication
        )
        assert publication["parent_acknowledged"], publication
        assert all(
            catalog_call(cluster, voter, publication_query) == publication
            for voter in readers[1:]
        )

        read_child(survivor, [["child", "a"]])

        reject_fk(peer, f"UPDATE {child} SET parent_id = 'missing' WHERE id = 'child'")
        write(peer, f"INSERT INTO {name} (id, score) VALUES ('b', 20)")
        write(survivor, f"UPDATE {child} SET parent_id = 'b' WHERE id = 'child'")
        write(api, f"DELETE FROM {name} WHERE id = 'a'")
        reject_fk(api, f"DELETE FROM {name} WHERE id = 'b'")
        read_child(api, [["child", "b"]])

        populated = "sql_fk_populated_qualification"
        create(
            f"CREATE TABLE {populated} (id TEXT PRIMARY KEY, parent_id TEXT NOT NULL)"
        )
        historical_rows = [["existing-child", "historical-parent"]]
        select_populated = f"SELECT id, parent_id FROM {populated} ORDER BY id"
        read_rows(peer, select_populated, [], await_visibility=True)
        write(peer, f"INSERT INTO {name} (id, score) VALUES ('historical-parent', 40)")
        write(
            survivor,
            f"INSERT INTO {populated} (id, parent_id) "
            "VALUES ('existing-child', 'historical-parent')",
            await_visibility=True,
        )
        alter_receipt = submit_fk(
            api,
            f"ALTER TABLE {populated} ADD CONSTRAINT qualification_historical_parent "
            f"FOREIGN KEY (parent_id) REFERENCES {name}(id)",
        )
        restart_metadata()
        await_fk_publication(alter_receipt)
        read_rows(peer, select_populated, historical_rows, await_visibility=True)
        reject_fk(peer, f"DELETE FROM {name} WHERE id = 'historical-parent'")
        reject_fk(
            survivor,
            f"INSERT INTO {populated} (id, parent_id) VALUES ('orphan', 'missing')",
        )

        survivor, peer = restart_data_majority((101, 102))
        read_child(survivor, [["child", "b"]], await_visibility=True)
        read_child(peer, [["child", "b"]], await_visibility=True)
        reject_fk(survivor, f"DELETE FROM {name} WHERE id = 'b'")
        write(peer, f"DELETE FROM {child} WHERE id = 'child'")
        write(survivor, f"DELETE FROM {name} WHERE id = 'b'")
        read_child(peer, [])
        read_rows(peer, select_populated, historical_rows, await_visibility=True)
        reject_fk(survivor, f"DELETE FROM {name} WHERE id = 'historical-parent'")
        drop_receipt = submit_fk(
            peer,
            f"ALTER TABLE {populated} DROP CONSTRAINT qualification_historical_parent",
        )
        assert drop_receipt["schema_version"] > alter_receipt["schema_version"]
        await_fk_publication(drop_receipt)
        write(survivor, f"DELETE FROM {name} WHERE id = 'historical-parent'")
        read_rows(peer, select_populated, historical_rows)
        print(
            "Recovered a foreign key added to a populated table, enforced its historical reference, "
            "and released the reference after dropping the constraint."
        )

        # Race an insert and a delete through separate ingress voters. A
        # serialization failure can be replayed after the competing statement
        # returns. An ambiguous commit is a test failure.
        for attempt in range(4):
            key = f"race-{attempt}"
            insert = f"INSERT INTO {child} (id, parent_id) VALUES ('{key}', '{key}')"
            delete = f"DELETE FROM {name} WHERE id = '{key}'"
            writer, deleter = (survivor, peer) if attempt % 2 == 0 else (peer, survivor)
            write(writer, f"INSERT INTO {name} (id, score) VALUES ('{key}', 30)")
            start = Barrier(2, timeout=5)

            def contest(endpoint, statement):
                start.wait()
                return mutate(endpoint, statement)

            with ThreadPoolExecutor(max_workers=2) as pool:
                inserting = pool.submit(contest, writer, insert)
                deleting = pool.submit(contest, deleter, delete)
                inserted, deleted = inserting.result(), deleting.result()
            assert not (inserted[0] == 200 and deleted[0] == 200), (inserted, deleted)

            def settle(endpoint, statement, outcome):
                deadline = time.monotonic() + 15
                status, reply = outcome
                while reply.get("code") == "40001" and reply.get("retryable"):
                    assert reply["transaction_status"] == "idle", reply
                    assert time.monotonic() < deadline, (statement, reply)
                    status, reply = mutate(endpoint, statement)
                if status == 200:
                    assert reply["rows_affected"] == 1, (statement, reply)
                    return True
                assert reply.get("code") == "23503", (statement, status, reply)
                return False

            won_insert = settle(writer, insert, inserted)
            won_delete = settle(deleter, delete, deleted)
            assert won_insert != won_delete, (inserted, deleted)
            read_child(peer, [[key, key]] if won_insert else [])
            read_rows(
                survivor,
                f"SELECT id FROM {name} WHERE id = '{key}'",
                [[key]] if won_insert else [],
            )
            if won_insert:
                write(peer, f"DELETE FROM {child} WHERE id = '{key}'")
                write(survivor, delete)
        read_child(survivor, [])

        retiring_key = "retiring-child-reference"
        delete_parent = f"DELETE FROM {name} WHERE id = '{retiring_key}'"
        write(peer, f"INSERT INTO {name} (id, score) VALUES ('{retiring_key}', 50)")
        write(
            survivor, f"INSERT INTO {child} VALUES ('{retiring_key}', '{retiring_key}')"
        )
        reject_fk(peer, delete_parent)
        deadline = time.monotonic() + 30
        while True:
            status, reply = execute_sql(
                peer, f"DROP TABLE {child}", 25, logical_database
            )
            if not ddl_not_admitted(status, reply) or time.monotonic() >= deadline:
                break
            time.sleep(0.4)
        assert status in (200, 202), (status, reply)
        retirement = reply["ddl_receipt"]
        assert int(retirement["table_id"]) == int(published["table_id"]), retirement

        restart_metadata()
        if placement_backend == "raft":
            survivor, peer, _ = restart_data_majority((101, 102, 100))
        await_fk_publication(retirement)
        if placement_backend == "quepaxa":
            assert processes[100].poll() is not None
        assert all(resolve(voter, child) is None for voter in catalog_readers())
        select_parent = f"SELECT id FROM {name} WHERE id = '{retiring_key}'"
        read_rows(survivor, select_parent, [[retiring_key]])
        write(survivor, delete_parent)
        status, reply = mutate(peer, f"SELECT id FROM {child}")
        assert status == 400 and reply.get("code") == "42P01", (status, reply)
        print(
            "Recovered foreign-key table retirement and released its parent reference."
        )

        return
    if sql_drop:
        views = ()

        def retirement_sources(voter):
            names = (name, *views)
            result = catalog_call(
                cluster,
                voter,
                {
                    "resolve_many": {
                        "sql_sources": [{"name": {"table": source}} for source in names]
                    }
                },
            )
            assert result["sql_sources_resolved"] and len(result["sql_sources"]) == len(
                names
            ), result
            return result["sql_sources"]

        if sql_drop == "cascade-views":
            views = (f"{name}_view", f"{name}_nested")
            for view, source in zip(views, (name, views[0])):
                status, reply = mutate(
                    api, f"CREATE VIEW {view} AS SELECT id FROM {source}"
                )
                receipt = reply.get("catalog_receipt") or {}
                if status == 409 and receipt.get("state") == "unknown":
                    reply["catalog_receipt"] = recover_sql_catalog_create(
                        api, receipt, time.monotonic() + 25
                    )
                else:
                    assert status == 200, (status, reply)
                assert reply["catalog_receipt"]["state"] == "committed", reply
            reader, *other_readers = catalog_readers()
            sources = retirement_sources(reader)
            assert "table" in sources[0]["value"], sources
            assert all("view" in source["value"] for source in sources[1:]), sources
            assert all(retirement_sources(voter) == sources for voter in other_readers)
            status, reply = mutate(survivor, f"SELECT id FROM {views[-1]}")
            assert status == 200 and reply["rows"] == [["a"]], (status, reply)
            status, reply = mutate(api, f"DROP TABLE {name} RESTRICT")
            assert status == 400 and reply.get("code") == "2BP01", (status, reply)
        cascade = scope_retirement or sql_drop in ("cascade", "cascade-views")
        if retire_database:
            statement = f"DROP DATABASE {logical_database}"
        elif sql_drop == "schema":
            statement = f"DROP SCHEMA {namespace} CASCADE"
        else:
            statement = f"DROP TABLE {name}" + (" CASCADE" if cascade else "")
        if prepare_retirement:
            write(api, f"INSERT INTO {peer_relation} (id, score) VALUES ('b', 20)")
            prepared_connection = open_connection(api)
            gid = "qualification_retirement"
            for command, command_tag in (
                ("BEGIN", "BEGIN"),
                (f"UPDATE {name} SET score = 11 WHERE id = 'a'", "UPDATE"),
                (f"UPDATE {peer_relation} SET score = 21 WHERE id = 'b'", "UPDATE"),
                (f"PREPARE TRANSACTION '{gid}'", "PREPARE TRANSACTION"),
            ):
                status, reply = execute_sql(
                    api, command, 25, logical_database, connection=prepared_connection
                )
                assert status == 200, (command, status, reply)
                assert reply["command_tag"] == command_tag, (command, reply)
                if command.startswith("UPDATE"):
                    assert reply["rows_affected"] == 1, reply

            def read_prepared(lookup):
                return catalog_call(
                    cluster, catalog_readers()[0], {"sql_prepared_read": lookup}
                )["records"]

            def prepared_record():
                records = read_prepared({"gid": gid})
                assert len(records) == 1 and records[0]["phase"] == "prepared", records
                record = records[0]
                participants = record["participants"]
                assert len(participants) == len(groups), participants
                assert {p["route"]["route"]["group_id"] for p in participants} == groups
                return record

            prepared = prepared_record()
            processes[ingress].kill()
            processes[ingress].wait(timeout=15)
            restart_metadata()
            recovery_voters = (101, 102)
            ingress = recovery_voters[0]
            api, survivor = restart_data_majority(recovery_voters)
            assert prepared_record() == prepared
            select_participants = (
                f"SELECT id, score FROM {name} UNION ALL "
                f"SELECT id, score FROM {peer_relation} ORDER BY id"
            )
            unchanged = [["a", "10"], ["b", "20"]]
            read(unchanged, statement=select_participants)
            status, reply = execute_sql(
                survivor, statement + " WITH (FORCE)", 25, "default"
            )
            assert status == 400 and reply["code"] == "55006", (status, reply)
            assert prepared_record() == prepared
            decision = "COMMIT PREPARED" if commit_prepared else "ROLLBACK PREPARED"
            if lose_prepared_reply:
                # Keep metadata available while withholding the data quorum
                # needed to finish the SQL request.
                paused, resolver = (processes[node] for node in recovery_voters)
                paused.send_signal(signal.SIGSTOP)
                operation = {"operation": prepared["identity"]["operation_id"]}
                with ThreadPoolExecutor(max_workers=1) as client:
                    response = client.submit(
                        execute_sql,
                        survivor,
                        f"{decision} '{gid}'",
                        45,
                        logical_database,
                    )
                    try:
                        deadline = time.monotonic() + 20
                        while True:
                            assert not response.done(), response.result()
                            records = read_prepared(operation)
                            if records and records[0]["decision"] is not None:
                                expected = "committed" if commit_prepared else "aborted"
                                assert records[0]["decision"]["status"] == expected, (
                                    records
                                )
                                assert records[0]["phase"] != "retired", records
                                durable_decision = records[0]["decision"]
                                break
                            assert time.monotonic() < deadline, (
                                f"No durable decision for {decision}",
                                [r["phase"] for r in records],
                            )
                            time.sleep(0.15)
                        assert not response.done(), response.result()
                        resolver.kill()
                        resolver.wait(timeout=15)
                        try:
                            result = response.result(timeout=5)
                        except (ConnectionError, urllib.error.URLError):
                            pass
                        else:
                            raise AssertionError(
                                (f"The {decision} client received a reply", result)
                            )
                    finally:
                        paused.send_signal(signal.SIGCONT)
                restart_metadata()
                recovery_voters = (100, 101)
                ingress = recovery_voters[0]
                api, survivor = restart_data_majority(recovery_voters)
                deadline = time.monotonic() + 30
                while True:
                    records = read_prepared(operation)
                    assert all(r["decision"] == durable_decision for r in records)
                    if not records or records[0]["phase"] == "retired":
                        break
                    assert time.monotonic() < deadline, (
                        f"No background recovery after the lost {decision} reply",
                        [
                            (r["phase"], r["resolutions"], r["visibility"])
                            for r in records
                        ],
                    )
                    time.sleep(0.25)
            else:
                status, reply = execute_sql(
                    survivor, f"{decision} '{gid}'", 25, logical_database
                )
                assert status == 200 and reply["command_tag"] == decision, (
                    status,
                    reply,
                )
                if commit_prepared:
                    assert reply["mutation_outcome"] == "committed", reply
            expected_rows = [["a", "11"], ["b", "21"]] if commit_prepared else unchanged
            read(expected_rows, statement=select_participants)
            if commit_prepared or lose_prepared_reply:
                restart_metadata()
                api, survivor = restart_data_majority(recovery_voters)
                read(expected_rows, statement=select_participants)
            if lose_prepared_reply and not commit_prepared:
                write(api, f"UPDATE {name} SET score = 12 WHERE id = 'a'")
                write(survivor, f"UPDATE {peer_relation} SET score = 22 WHERE id = 'b'")
                read([["a", "12"], ["b", "22"]], statement=select_participants)
        if force:
            idle_connection = open_connection(api)
            status, reply = execute_sql(
                api,
                f"SELECT id FROM {name}",
                25,
                logical_database,
                connection=idle_connection,
            )
            assert status == 200 and reply["rows"] == [["a"]], (status, reply)
            status, reply = execute_sql(survivor, statement, 25, "default")
            assert status == 400 and reply["code"] == "55006", (status, reply)
            statement += " WITH (FORCE)"
            status, reply = execute_sql(
                api, statement, 25, logical_database, connection=idle_connection
            )
            assert status == 400 and reply["code"] == "55006", (status, reply)

        def admit_drop():
            deadline = time.monotonic() + 30
            while True:
                status, result = mutate(api, statement, database="default")
                if not ddl_not_admitted(status, result) or time.monotonic() >= deadline:
                    return status, result
                time.sleep(0.4)

        if force:
            # Stall the shard's retirement while keeping the SQL ingress and
            # metadata quorum available to admit the scope operation.
            paused = []
            try:
                for node, process in processes.items():
                    if node == ingress or process.poll() is not None:
                        continue
                    process.send_signal(signal.SIGSTOP)
                    paused.append(process)
                status, reply = admit_drop()
                assert (
                    status == 202 and reply["mutation_outcome"] == "committed_pending"
                ), (
                    status,
                    reply,
                )
                restart_metadata()
                pending = observe_sql_catalog_operation(api, reply["catalog_receipt"])
                assert pending["state"] == "pending", pending
            finally:
                for voter in paused:
                    voter.send_signal(signal.SIGCONT)
        else:
            status, reply = admit_drop()
        assert status in (200, 202), (status, reply)
        assert reply["mutation_outcome"] in ("committed", "committed_pending"), reply
        if cascade:
            receipt = reply["catalog_receipt"]
            expected_kind = (
                "database"
                if retire_database
                else "namespace"
                if scope_retirement
                else "table"
            )
            assert receipt["kind"] == expected_kind and receipt["recovery_token"], (
                receipt
            )
        else:
            receipt = reply["ddl_receipt"]
            assert int(receipt["table_id"]) == table_id, receipt
            if status == 202:
                assert receipt["fk_generation_publication_id"], receipt

        deadline = time.monotonic() + 40
        removed = [None] * (1 + len(views))
        while True:
            if views:
                remaining = tuple(
                    retirement_sources(voter) for voter in catalog_readers()
                )
                assert all(all(cut) or cut == removed for cut in remaining), remaining
                if all(cut == removed for cut in remaining):
                    break
            else:
                remaining = tuple(
                    row for voter in catalog_readers() for row in resolve_tables(voter)
                )
                if all(value is None for value in remaining):
                    break
            if time.monotonic() >= deadline:
                if scope_retirement:
                    voter = catalog_readers()[0]
                    work = catalog_call(cluster, voter, {"scope_retirement_work": 0})
                    head = work.get("head") if work else None
                    phase = head["progress"]["phase"] if head else None
                    lock = None
                    if phase == "draining_connections" and retire_database:
                        lock = catalog_call(
                            cluster,
                            voter,
                            {
                                "sql_lock_read": {
                                    "incarnation": [0] * 16,
                                    "standalone": False,
                                    "actor": {
                                        "session_user": {
                                            "kind": "bootstrap",
                                            "instance": [0] * 16,
                                        },
                                        "credential": "",
                                    },
                                    "database": head["lookup"]["reference"]["database"],
                                    "database_work": {"wrap": True},
                                }
                            },
                        )["scope"]
                    raise AssertionError((statement, phase, remaining, lock or work))
                voter = catalog_readers()[0]
                queue = catalog_call(cluster, voter, {"table_retirement_queue": 0})
                work = None
                if queue["lookup"]:
                    work = catalog_call(
                        cluster, voter, {"table_retirement_owner_work": queue["lookup"]}
                    )["head"]
                raise AssertionError((remaining, queue, work))
            time.sleep(0.5)
        restart_metadata()
        assert all(
            row is None for voter in catalog_readers() for row in resolve_tables(voter)
        )
        if views:
            assert all(
                retirement_sources(voter) == removed for voter in catalog_readers()
            )
        if cascade:
            recovered = observe_sql_catalog_operation(survivor, receipt)
            assert recovered["state"] == "committed", recovered
        if scope_retirement:
            status, reply = mutate(survivor, f"SELECT id FROM {name}")
            expected_codes = (
                ("3D000", "42P01") if retire_database else ("3F000", "42P01")
            )
            assert status == 400 and reply.get("code") in expected_codes, (
                status,
                reply,
            )
        if force:
            create(f"CREATE DATABASE {logical_database}", database="default")
            status, reply = execute_sql(
                api, "SELECT 1", 25, logical_database, connection=idle_connection
            )
            assert status == 400 and reply["code"] == "08003", (
                status,
                reply,
            )
            replacement = open_connection(survivor)
            status, reply = execute_sql(
                survivor, "SELECT 1", 25, logical_database, connection=replacement
            )
            assert status == 200 and reply["rows"] == [["1"]], (status, reply)
            assert (
                observe_sql_catalog_operation(survivor, receipt)["state"] == "committed"
            )
        for view in views:
            for node in (100, 101):
                status, reply = mutate(
                    apis[node] + "/db/v1/sql", f"SELECT id FROM {view}"
                )
                assert status == 400 and reply.get("code") == "42P01", (status, reply)
        return

    if journaled_ddl:
        receipts = [table_receipts[relation]]
        for statement in (
            "CREATE ROLE qualification_reader",
            "CREATE EXTENSION qualification_extension",
            f"CREATE INDEX qualification_text ON {name} USING antfly_full_text(id)",
        ):
            reply = create(statement, endpoint=survivor)
            assert reply["catalog_receipt"]["state"] == "committed", reply
            receipts.append(reply["catalog_receipt"])
        read_rows(survivor, "SELECT qualification_marker()", [["7"]])
        cluster.stop(1)
        restart_metadata()
        if cluster.quorum_ranked_sql:
            for voter in (2, 3):
                check_ranked_sql(cluster, voter)
        for node in (101, 102):
            for receipt in receipts:
                assert_exact_sql_catalog_receipt(apis[node], receipt)
            read_rows(
                apis[node] + "/db/v1/sql", "SELECT qualification_marker()", [["7"]]
            )
        print(
            json.dumps(
                {
                    "phase": "cold_sql_catalog_receipts",
                    "engine": metadata_backend,
                    "verified_receipts": [receipt["kind"] for receipt in receipts],
                    "verified_endpoints": 2,
                }
            ),
            flush=True,
        )
    write(survivor, f"UPDATE {name} SET score = 11 WHERE id = 'a'")
    read([["a", "11"]])
    write(survivor, f"DELETE FROM {name} WHERE id = 'a'")
    read([])


# Single-shard baselines include both per-voter stores. Split verification
# uses the number of active groups on each physical voter.
VOTER_ENVELOPE_COUNT = data_store_count(1)


def require_split_projection(cluster, endpoint, voter, group, key, expected):
    """A routed read can conceal a missing local projection on one voter."""
    uri = (
        f"{endpoint}/internal/v1/groups/{group}/tables/placed/documents/{key}"
        "?read_consistency=stale"
    )
    deadline = time.monotonic() + 20
    while True:
        status, raw = json_request(
            uri,
            "GET",
            headers={"X-Antfly-Trusted-Principal": service_token(cluster.credentials)},
        )
        if status == 200:
            actual = json.loads(raw)
            if all(actual.get(field) == value for field, value in expected.items()):
                return
        assert status in (200, 404, 409, 503) and time.monotonic() < deadline, (
            voter,
            group,
            key,
            status,
        )
        time.sleep(0.2)


class ReplacementGraph:
    """Follow one edge through predecessor, successor and rewrapped cuts."""

    table = "/db/v1/tables/placed"

    def __init__(self, endpoint):
        self.source = secrets.token_hex(24)
        self.targets = []
        status, body = json_request(
            endpoint + self.table + "/indexes/links",
            "POST",
            {"type": "graph", "name": "links", "edge_types": [{"name": "cites"}]},
            timeout=35,
        )
        assert status in (200, 201), (status, body)
        created = json.loads(body)
        assert created["type"] == "graph" and created["name"] == "links"
        self.move(endpoint)

    def move(self, endpoint):
        edge = GraphEdge(self.source, secrets.token_hex(24), tuple(self.targets))
        status, body = json_request(
            endpoint + self.table + "/batch",
            "POST",
            {"inserts": edge.documents(), "sync_level": "full_index"},
            timeout=35,
        )
        assert status == 201 and json.loads(body)["inserted"] == 2, (status, body)
        self.edge = edge
        self.targets.append(edge.target)
        self.check(endpoint)

    def check(self, endpoint):
        payload = self.edge.query()
        deadline = time.monotonic() + 30
        while True:
            status, body = json_request(
                endpoint + self.table + "/query", "POST", payload
            )
            if status == 200 and self.edge.matches(json.loads(body)):
                return
            assert status in (200, 404, 409, 503) and time.monotonic() < deadline, (
                endpoint,
                status,
                "graph recovery mismatch",
            )
            time.sleep(0.2)


def require_encrypted_contents(envelopes, *labels):
    """Bound scan memory even when a split carries large segments or WALs."""
    markers = tuple(label.encode() for label in labels)
    assert markers and all(markers)
    markers += tuple(base64.b64encode(value) for value in markers)
    overlap = max(map(len, markers)) - 1
    for path in envelopes:
        if path.name == "change_journal":
            continue  # Already covered by the primary scan.
        directory = path.parent if path.name == "wal" else path
        for file in directory.rglob("*"):
            if not file.is_file():
                continue
            with file.open("rb") as source:
                tail = b""
                while chunk := source.read(1 << 20):
                    window = tail + chunk
                    assert all(value not in window for value in markers), file
                    tail = window[-overlap:]


def sealed_segment(path):
    with path.open("rb") as source:
        if source.seek(0, os.SEEK_END) < 84:
            return False
        source.seek(-84, os.SEEK_END)
        return source.read(5) == b"AFSR\x01"


def active_directories(root, voter, incarnation, shards):
    replicas = root / f"data-{voter}" / "data" / "replicas"
    identity = (replicas / "root_identity.checkpoint").read_bytes()
    assert len(identity) == 32 and identity.startswith(b"AFROOTI1"), replicas
    for shard in shards:
        marker = replicas / f"group-{shard.group}" / "table-directory-key.enrolled"
        assert marker.is_file(), marker
    targets = data_directories(
        voter, incarnation.encode().hex(), identity[12:28].hex(), shards
    )
    return tuple((replicas / t.path, t.owner, t.role.upper()) for t in targets)


def voter_directory_owners(root, voter, group, epoch, application, incarnation):
    return active_directories(
        root, voter, incarnation, [Shard(group, application, epoch)]
    )


def verify_protected_voter(
    cli,
    root,
    voter,
    group,
    epoch,
    application,
    incarnation,
    keyrings,
    *,
    excluded_keyrings=None,
):
    """Authenticate the local envelopes against the catalog and data-root identity."""
    stores = voter_directory_owners(root, voter, group, epoch, application, incarnation)
    return verify_directories(cli, stores, keyrings, excluded_keyrings)


def verify_directories(cli, stores, keyrings, excluded_keyrings=None):
    envelopes = {}
    for path, owner, keyring_kind in stores:
        keyring = keyrings[keyring_kind]
        command = [
            str(cli),
            "storage",
            "verify-directory-key",
            str(path / "directory.key"),
            owner,
        ]
        result = subprocess.run(
            [*command, str(keyring)],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert result.returncode == 0, (path, result.stderr)
        envelope = json.loads(result.stdout)
        EnvelopeDependency.directory_receipt(envelope, owner=owner, path=path)
        if excluded_keyrings is not None:
            denied = subprocess.run(
                [*command, str(excluded_keyrings[keyring_kind])],
                check=False,
                capture_output=True,
                text=True,
                timeout=10,
            )
            assert denied.returncode != 0 and "Unavailable" in denied.stderr, (
                path,
                denied.stdout,
                denied.stderr,
            )
            assert not denied.stdout, (path, denied.stdout)
        assert (
            envelope["wrapping_key_id"] == json.loads(keyring.read_text())["active"]
        ), path
        assert (path / "wal.protection").is_file(), path
        envelopes[path] = envelope
    return envelopes


def rewrap_directories(cli, stores, previous, fresh, expected):
    """Preflight every active owner before changing a stopped voter's keys."""
    before = verify_directories(cli, stores, previous)
    assert len(before) == len(stores)
    assert all(expected[path] == value for path, value in before.items())
    # Pin the intended recipients before changing any envelope. A later
    # read of a changed ring must not redefine a successful rotation.
    planned = {}
    for path, _, kind in stores:
        if kind not in planned:
            recipient = json.loads(fresh[kind].read_text())["active"]
            if not valid_name(recipient):
                raise ValueError("invalid successor reference")
            planned[kind] = recipient
        if before[path]["wrapping_key_id"] == planned[kind]:
            raise ValueError("directory rotation requires a distinct successor")
    for path, owner, kind in stores:
        command = [
            cli,
            "storage",
            "rewrap-directory-primary",
            path,
            owner,
            previous[kind],
            fresh[kind],
        ]
        subprocess.run(command, capture_output=True, check=True, timeout=15)
        # A lost response must be retryable without rewriting the new envelope.
        envelope = (path / "directory.key").read_bytes()
        subprocess.run(command, capture_output=True, check=True, timeout=15)
        assert (path / "directory.key").read_bytes() == envelope, path
    after = verify_directories(cli, stores, fresh, previous)
    for path, owner, kind in stores:
        EnvelopeDependency.directory_rotation(
            before[path],
            after[path],
            owner=owner,
            path=path,
            predecessor=expected[path]["wrapping_key_id"],
            successor=planned[kind],
        )
    return after


SCRATCH_VOLUME_BYTES = 256 * 1024 * 1024
SNAPSHOT_VOLUME_BYTES = 2 * 1024**3
# tmpfs can use its remaining blocks directly. Keep room for small control
# records while leaving less than one of the large fixture WAL writes.
LINUX_SCRATCH_RESERVE_BYTES = 512 * 1024


def data_wal_fault(group, voter):
    return f"QuePaxa WAL full group_id={group} voter={voter} ".encode()


def expect_unavailable_write(status, body):
    assert status in (409, 503, 504), (status, body)
    if status == 409:
        assert unknown_batch_conflict(status, body, identified=True), body


def drive_wal_fault(uri, batch, headers, log_path, offset, group, voter):
    """Require a failed WAL append before testing loss of the read quorum."""
    assert headers.get("Idempotency-Key"), "WAL pressure requires an identified write"
    marker = data_wal_fault(group, voter)
    deadline = time.monotonic() + 35
    statuses = []
    # Registration and strong reads can succeed while write admission
    # still needs a fresh projection. An unknown reply does not tell us
    # whether the voter reached its WAL. Keep the same request throughout.
    with log_path.open("rb") as log:
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, ("WAL fault not observed", marker, statuses)
            status, body = json_request(
                uri, "POST", batch, headers=headers, timeout=remaining
            )
            expect_unavailable_write(status, body)
            statuses.append(status)
            log.seek(offset)
            if marker in log.read():
                return statuses
            remaining = deadline - time.monotonic()
            assert remaining > 0, ("WAL fault not observed", marker, statuses)
            time.sleep(min(0.5, remaining))


def assert_data_capacity_failure(log, group, voter, *, projection_only):
    # A WAL can fail before issuing a file append. Its capacity observer
    # records the failing group and voter at the point of poisoning.
    wal = data_wal_fault(group, voter)
    if not projection_only:
        assert wal in log, (wal, log[-2048:])
        return
    assert wal not in log, "Projection pressure also poisoned the consensus WAL"
    assert any(
        b"lsm appendFileAbsolute" in line
        and b"/table-db/wal/" in line
        and b"err=NoSpaceLeft" in line
        for line in log.splitlines()
    ), log[-2048:]


def assert_storage_error_transport(path, offset):
    # Healthy peers can finish a write even when the blocked voter's
    # background worker loses its typed error at the runtime boundary.
    assert path.stat().st_size >= offset, f"Voter log truncated: {path}"
    with path.open("rb") as log:
        log.seek(offset)
        for line in log:
            if (
                b"runtime boundary unclassified" in line
                or b"untransportable error" in line
                or b"RuntimeBoundaryFailure" in line
            ):
                raise AssertionError((path, line[:512]))


@contextmanager
def isolated_full_disk_volume(home, *, size_bytes=SCRATCH_VOLUME_BYTES):
    """Mount a bounded scratch filesystem for one voter."""
    root = home.parent
    home.mkdir()
    if sys.platform == "linux":
        volume = None
        attach = [
            "mount",
            "-t",
            "tmpfs",
            "-o",
            f"size={size_bytes},mode=0700,nodev,nosuid,noexec",
            "tmpfs",
            str(home),
        ]
        detach = ["umount", str(home)]
    else:
        volume = root / "wal-pressure.sparseimage"
        subprocess.run(
            [
                "hdiutil",
                "create",
                "-size",
                f"{size_bytes // (1024 * 1024)}m",
                "-fs",
                "APFS",
                "-volname",
                "AntflyWALPressure",
                "-type",
                "SPARSE",
                "-o",
                str(volume),
            ],
            check=True,
        )
        attach = [
            "hdiutil",
            "attach",
            str(volume),
            "-nobrowse",
            "-mountpoint",
            str(home),
        ]
        detach = ["hdiutil", "detach", str(home)]
    try:
        subprocess.run(attach, check=True)
        if not home.is_mount() or home.stat().st_dev == root.stat().st_dev:
            raise RuntimeError(
                "The scratch filesystem does not isolate the voter data directory"
            )
        yield
    finally:
        if home.is_mount():
            subprocess.run(detach, check=True)
        if volume is not None:
            volume.unlink(missing_ok=True)


@contextmanager
def isolate_initialized_store(path, original, *, size_bytes=SCRATCH_VOLUME_BYTES):
    # Enrollment already completed. Move the store while the voter is
    # offline, then copy its durable contents to the scratch filesystem.
    path.rename(original)
    with isolated_full_disk_volume(path, size_bytes=size_bytes):
        assert path.stat().st_dev != original.stat().st_dev
        shutil.copytree(original, path, dirs_exist_ok=True)
        yield


def exhaust_scratch_volume(home, *, reserve=0, size_bytes=SCRATCH_VOLUME_BYTES):
    capacity = shutil.disk_usage(home).total
    if not home.is_mount() or not 0 < capacity <= size_bytes:
        raise RuntimeError(
            f"Expected a dedicated scratch filesystem of at most {size_bytes} bytes"
        )
    device = home.stat().st_dev
    filler = home / ".antfly-wal-pressure"
    # Reaching ENOSPC with 1 MiB writes alone can leave room for small WAL records.
    with filler.open("xb", buffering=0) as out:
        if os.fstat(out.fileno()).st_dev != device:
            raise RuntimeError("The filler file opened outside the scratch filesystem")
        for size in (1024 * 1024, 4096):
            chunk = os.urandom(size)
            while not reserve or shutil.disk_usage(home).free >= reserve + size:
                try:
                    if out.tell() > capacity:
                        raise RuntimeError(
                            "The scratch filesystem failed to enforce capacity"
                        )
                    out.write(chunk)
                    os.fsync(out.fileno())
                except OSError as err:
                    if err.errno != errno.ENOSPC:
                        raise
                    break
    assert filler.stat().st_size > 0
    return filler


def restore_scratch_volume_space(filler):
    # A filesystem observer may hold the file open after unlink. Truncate it
    # first so live WAL recovery can see the freed space immediately.
    try:
        with filler.open("r+b") as out:
            out.truncate()
            os.fsync(out.fileno())
    except OSError as err:
        # APFS can need a free metadata block even to shrink a file.
        if err.errno != errno.ENOSPC:
            raise
    filler.unlink()


class ConsensusLinkCut:
    """Proxy the advertised consensus listeners while clients use the API ports."""

    def __init__(self, cleanup):
        self.cleanup = cleanup
        self.cut = Event()
        self.blocked = Event()
        self.links = {}

    def arguments(self, node):
        if node in self.links:
            return self.links[node]
        with closing(socket.socket()) as reservation:
            reservation.bind(("127.0.0.1", 0))
            upstream_port = reservation.getsockname()[1]
        fault = self

        class Link(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def forward(self):
                try:
                    self.forward_request()
                except (OSError, http.client.HTTPException):
                    self.close_connection = True

            do_GET = do_POST = forward

            def forward_request(self):
                if fault.cut.is_set():
                    fault.blocked.set()
                    self.send_error(503)
                    return
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                headers = {
                    key: value
                    for key, value in self.headers.items()
                    if key.lower() not in ("host", "connection")
                }
                with closing(
                    http.client.HTTPConnection("127.0.0.1", upstream_port, timeout=5)
                ) as upstream:
                    upstream.request(self.command, self.path, body, headers)
                    reply = upstream.getresponse()
                    status = reply.status
                    payload = reply.read()
                    response_headers = reply.getheaders()
                self.send_response_only(status)
                for key, value in response_headers:
                    if key.lower() not in {
                        "connection",
                        "transfer-encoding",
                        "content-length",
                    }:
                        self.send_header(key, value)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        proxy = ThreadingHTTPServer(("127.0.0.1", 0), Link)
        thread = Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        self.cleanup.callback(thread.join)
        self.cleanup.callback(proxy.server_close)
        self.cleanup.callback(proxy.shutdown)
        args = (
            "--raft-host",
            "127.0.0.1",
            "--raft-port",
            str(upstream_port),
            "--raft-advertise-url",
            f"http://127.0.0.1:{proxy.server_port}",
            "--raft-tick-ms",
            "50",
        )
        self.links[node] = args
        return args


def check_register_history(operations):
    """Find a write order consistent with reads and the recorded real-time edges."""
    writes = [op["version"] for op in operations if op["kind"] == "write"]
    assert len(set(writes)) == len(writes), "a write value was reused"
    for op in operations:
        assert op["kind"] in ("read", "write"), op
        assert op.get("outcome") in (None, "unknown", "rejected"), op
        assert op.get("outcome") is None or op["kind"] == "write", op
        assert op["start"] <= op["end"] and op["version"] in writes, op

    # Complete an unknown write if a read observed it. Unobserved pending
    # writes can be discarded: removing them leaves every read unchanged.
    observed = {op["version"] for op in operations if op["kind"] == "read"}
    for op in operations:
        if op.get("outcome") == "rejected":
            assert op["version"] not in observed, ("read of rejected write", op)
    operations = [
        op
        for op in operations
        if op.get("outcome") is None or op["version"] in observed
    ]
    predecessors = {op["version"]: set() for op in operations if op["kind"] == "write"}

    # A write and all reads of its unique value form one block in any
    # linearization. Put the write first and respect real-time edges between
    # reads within the block. Edges crossing blocks order the writes.
    for i, before in enumerate(operations):
        # Losing the response gives no upper bound on when the write
        # linearized. Its invocation still constrains incoming edges.
        if before.get("outcome") == "unknown":
            continue
        for j, after in enumerate(operations):
            if i == j or before["end"] > after["start"]:
                continue
            left, right = before["version"], after["version"]
            if left == right:
                assert after["kind"] != "write", (
                    "read before its write",
                    before,
                    after,
                )
            else:
                predecessors[right].add(left)

    try:
        return list(TopologicalSorter(predecessors).static_order())
    except CycleError as err:
        raise AssertionError(("no legal register write order", err.args[1])) from err


class PlacedTableReadiness:
    """Wait for the catalog to activate the same table on the enrolled roots."""

    def __init__(self):
        self.enrolled = None
        self.pending = None
        self.prior_tables = None

    def before_public_create(self, snapshot, voters, stores, enroll):
        self.enroll_once(snapshot, voters, stores, enroll)
        if self.prior_tables is None:
            self.prior_tables = {t["table_id"] for t in snapshot["tables"]}

    def placed(self, snapshot):
        if self.prior_tables is None:
            return next((t for t in snapshot["tables"] if t["name"] == "placed"), None)
        # Public names are resolved through SQL namespaces. The private
        # catalog can expose only the physical name. This isolated fixture
        # has exactly one creator until the workload begins.
        created = [
            t for t in snapshot["tables"] if t["table_id"] not in self.prior_tables
        ]
        assert len(created) <= 1, "ambiguous public table creation"
        if not created:
            return None
        table = created[0]
        assert table.get("logical_name", "placed") == "placed"
        return table

    def enroll_once(self, snapshot, voters, stores, enroll):
        incarnation = snapshot["status"]["metadata_incarnation"]
        roots = tuple((i, stores[i]["replica_root_incarnation"]) for i in voters)
        identity = incarnation, roots
        if self.enrolled is not None:
            assert self.enrolled == identity, (
                "catalog or root changed during activation"
            )
            return
        enroll(incarnation, voters)
        self.enrolled = identity

    def ready(self, snapshot, voters, stores, enroll):
        table = self.placed(snapshot)
        if table is None:
            assert self.pending is None, "placed table disappeared during activation"
            return False
        if not table.get("requires_statement_timeline", False):
            assert self.pending is None, "placed table lost its statement requirement"
            return True
        fresh = self.enrolled is None
        self.enroll_once(snapshot, voters, stores, enroll)
        identity = table["table_id"]
        if self.pending is None:
            self.pending = identity
            if fresh:
                return False
        assert self.pending == identity, (
            "catalog, table or root changed during activation"
        )
        timeline = table.get("statement_timeline")
        if timeline is None:
            return False
        assert timeline["activation_epoch"] > 0, timeline
        return True


def check_replacement_signers(receipts, verifiers):
    # The catalog performs signature verification and key pinning. Match
    # the exact CLI verifier observed for each physical signer as well.
    seen = set()
    for receipt in receipts:
        node = receipt["node_id"]
        assert node in verifiers and node not in seen
        seen.add(node)
        proof = receipt["proof"]
        assert proof["public"] == base64.b64encode(verifiers[node][1]).decode("ascii")
        assert len(proof["signature"]) == 64
        assert re.fullmatch("[A-Za-z0-9+/]{6170}", proof["mldsa87"])
    assert len(seen) >= 2


def replacement_table_ready(snapshot, stores, group, table_id, relational):
    """Wait for the exact placed table to admit its first statement."""
    (placement,) = (row for row in snapshot["ranges"] if row["group_id"] == group)
    assert placement["table_id"] == table_id
    (table,) = (row for row in snapshot["tables"] if row["table_id"] == table_id)
    if not relational:
        assert table["requires_statement_timeline"] is True
        timeline = table.get("statement_timeline")
        if not timeline or not timeline["activation_epoch"]:
            return False
    for store in stores.values():
        status, body = json_request(store["api_url"] + "/db/v1/tables/placed", "GET")
        if status in (404, 503):
            return False
        assert status == 200, status
        observed = json.loads(body)
        assert int(observed["table_id"]) == table_id
        assert observed["name"] == "placed"
        if not relational:
            assert type(observed.get("statement_ready")) is bool
            if not observed["statement_ready"]:
                return False
    return True


def placement_intents_complete(intents, ids):
    """Accept only a complete, consistent voter set before starting the workload."""
    if not intents:
        return False
    members = {intent["record"]["local_node_id"] for intent in intents}
    expected = set(ids)
    assert len(members) == len(intents) and members <= expected, intents
    assert len({intent["record"]["group_id"] for intent in intents}) == 1, intents
    for intent in intents:
        peers = intent["peer_node_ids"]
        assert len(peers) == len(expected) and set(peers) == expected, intent
    return members == expected


def assert_initial_placement(
    cluster,
    binary,
    node,
    admin_route,
    quepaxa_data,
    worker_probe=None,
    *,
    metadata_backend="quepaxa",
    grouped_source=False,
    sql_ddl=False,
    journaled_ddl=False,
    sql_drop=False,
    sql_fk=False,
    sql_fk_partition=False,
    sql_sequence=False,
    sql_session=False,
    sql_temp_cli=None,
    native_fk_image_loss=False,
    native_fk_store_loss=False,
    sql_validation_cli=None,
    sql_unique_index_cli=None,
    mixed_rows=None,
    mixed_profile="custom_schema",
    mixed_voter_crash=False,
    crash_payload_bytes=0,
    mixed_resources=False,
    public_read_history_writers=0,
    public_read_history_lost_replies=False,
    disk_full_scope=None,
    mixed_row_lifecycle=False,
    mixed_contended=False,
    mixed_catalog_creates=0,
    mixed_catalog_concurrency=1,
    mixed_catalog_kind="sequence",
    mixed_catalog_crash=None,
    follower_data_binary=None,
    snapshot_receiver_binary=None,
    write_admission_limit=None,
    read_concurrency=None,
    read_voters=1,
    voter_rejoin=False,
    voter_replacement=None,
    verify_encrypted_replacement=None,
    store_root_cli=None,
    plaintext_predecessors=False,
    plaintext_predecessor_data_binary=None,
    precompact_plaintext_donor=False,
    relational_replacement=False,
    replacement_count=8,
    snapshot_repair_mib=0,
    snapshot_repair_pressure=False,
    snapshot_repair_relay=False,
    snapshot_repair_interrupt=False,
    data_voters=3,
    previous_replacement_data_binary=None,
):
    processes = {}
    native_fk_recovery_faults = (
        NativeFkRecoveryFaults(
            lose_image=native_fk_image_loss, lose_store=native_fk_store_loss
        )
        if sql_temp_cli
        else None
    )
    logs = {}
    ids = tuple(range(100, 100 + data_voters))
    # The retiring voter runs the new binary. The retained voters 102 and
    # 103 and the spare need their own upgrades during the handoff.
    previous_data_voters = (
        {ids[2], ids[3], ids[-1] + 1} if previous_replacement_data_binary else set()
    )
    scan_path = "/db/v1/tables/placed/documents"
    scan = {"fields": ["count"]}
    query_path = "/db/v1/tables/placed/query"
    query = {
        "query": {"match_all": {}},
        "fields": ["count"],
        "limit": 10,
    }
    data_config = None
    if write_admission_limit is not None:
        data_config = cluster.root / "data-admission.json"
        data_config.write_text(
            json.dumps(
                {
                    "resources": {
                        "write": {
                            "admission": {
                                "max_concurrent_requests": write_admission_limit
                            }
                        }
                    }
                }
            ),
            encoding="utf-8",
        )

    def assert_quorum_loss_reads(left, stopped, group, read_path):
        # A distributed search uses a revision token, even for one shard.
        # Capture a published cut and prove its floor is usable before
        # removing the other member of the recovered majority.
        status, body = json_request(left + query_path, "POST", query)
        assert status == 200, (status, body)
        before = json.loads(body)["responses"][0]
        assert before["status"] == 200, before
        (shard,) = before["shard_reads"]
        assert shard["group_id"] == group, shard
        floor = shard["consistency"]["read_revision"]
        fenced_query = {
            **query,
            "consistency": {
                "mode": "at_least",
                "minimum_revision_token": before["revision_token"],
            },
        }

        def check_floor(*, quorum):
            status, body = json_request(left + query_path, "POST", fenced_query)
            if not quorum and status == 503:
                return
            if not quorum and status == 504:
                error = json.loads(body)
                assert error["code"] == "query_timeout" and error["retryable"], error
                return
            assert status == 200, (status, body)
            result = json.loads(body)["responses"][0]
            if not quorum and result["status"] == 503:
                return
            assert result["status"] == 200, result
            (observed,) = result["shard_reads"]
            assert observed["group_id"] == group, observed
            assert observed["consistency"]["read_revision"] >= floor, observed

        check_floor(quorum=True)
        processes[stopped].kill()
        processes[stopped].wait(timeout=15)
        status, body = json_request(left + read_path, "GET")
        assert status == 503, (status, body)
        status, body = json_request(
            left + "/db/v1/sql", "POST", {"statement": 'SELECT "count" FROM placed'}
        )
        assert status == 503 and json.loads(body)["retryable"], (status, body)
        status, body = json_request(left + scan_path, "POST", scan)
        assert status == 503, (status, body)
        # The point read, SQL and scan need a quorum. The index can serve
        # an already published revision if it still proves the requested floor.
        check_floor(quorum=False)

    def assert_scan_and_query(scan_node, query_node, count):
        status, body = json_request(scan_node + scan_path, "POST", scan)
        assert status == 200, (status, body)
        assert [json.loads(line) for line in body.splitlines()] == [
            {"_id": "first", "count": count}
        ], body
        # The workload acknowledges the row at write durability. The
        # restarted query owner can still be catching up its full-text index.
        deadline = time.monotonic() + 8
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, (status, body[:500])
            status, body = json_request(
                query_node + query_path, "POST", query, timeout=remaining
            )
            if status == 200:
                result = json.loads(body)["responses"][0]
                assert result["status"] == 200, result
                hits = result["hits"]["hits"]
                if hits:
                    assert [hit["_id"] for hit in hits] == ["first"], result
                    observed = hits[0]["_source"]["count"]
                    assert observed <= count, result
                    if observed == count:
                        return
            else:
                assert (
                    status == 503
                    and b'"code":"storage_read_temporarily_unavailable"' in body
                ), (status, body)
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))

    def assert_public_schema_update(api_url):
        status, body = request(cluster, node, "POST", admin_route, {})
        assert status == 200, (status, body)
        catalog = json.loads(body)
        table = next(table for table in catalog["tables"] if table["name"] == "placed")
        contract = {
            field: catalog["status"][field]
            for field in ("metadata_group_id", "metadata_incarnation")
        }
        contract.update(
            table_id=table["table_id"],
            table_name=table["name"],
            schema_json=table["schema_json"],
            indexes_json=table["indexes_json"],
            range=next(
                r for r in catalog["ranges"] if r["table_id"] == table["table_id"]
            ),
        )
        check_path = "/internal/v1/catalog/publication-check"
        status, body = request(cluster, node, "POST", check_path, contract)
        assert status == 204, (status, body)

        table_url = api_url + "/db/v1/tables/placed"
        patch = {
            "document_schemas": {
                "doc": {"schema": {"properties": {"label": {"type": "string"}}}}
            }
        }
        if mixed_profile != "custom_schema":
            patch["default_type"] = "doc"
            patch["document_schemas"]["doc"]["schema"]["properties"]["count"] = {
                "type": "integer"
            }
        status, body = json_request(
            table_url + "/schema",
            "PATCH",
            patch,
            headers={"Content-Type": "application/merge-patch+json"},
            timeout=35,
        )
        assert status == 200, (status, body)
        status, error_body = request(cluster, node, "POST", check_path, contract)
        assert status == 409, (status, error_body)
        applied = json.loads(body)["schema"]
        assert applied["version"] == 1, applied
        properties = applied["document_schemas"]["doc"]["schema"]["properties"]
        assert properties == {
            "count": {"type": "integer"},
            "label": {"type": "string"},
        }, applied
        status, body = json_request(table_url, "GET")
        assert status == 200 and json.loads(body)["schema"] == applied, (status, body)
        status, body = json_request(api_url + "/db/v1/tables?prefix=placed", "GET")
        assert status == 200 and [table["name"] for table in json.loads(body)] == [
            "placed"
        ], (status, body)

    def authoritative_indexes():
        status, body = request(
            cluster,
            node,
            "POST",
            "/internal/v2/catalog/linearizable-table-routing-snapshot",
            {"table_name": "placed"},
        )
        assert status == 200, (status, body)
        tables = json.loads(body)["tables"]
        assert len(tables) == 1 and tables[0]["name"] == "placed", tables
        return json.loads(tables[0]["indexes_json"])

    def run_worker_probe(stores):
        worker_probe.run(
            processes,
            {i: stores[i]["api_url"] for i in ids},
            authoritative_indexes,
        )
        require_live_catalog_voters(cluster)

    def assert_sql_read(api, count):
        deadline = time.monotonic() + 15
        while True:
            status, body = json_request(
                api + "/db/v1/sql",
                "POST",
                {"statement": 'SELECT "count" FROM placed'},
                timeout=5,
            )
            if status != 503 or time.monotonic() >= deadline:
                break
            time.sleep(0.2)
        assert status == 200, (status, body)
        assert json.loads(body)["rows"] == [[str(count)]], body

    def assert_public_index_lifecycle(writer, reader, count):
        index_name = "qualified_text"
        table_url = writer + "/db/v1/tables/placed"
        index_url = table_url + "/indexes/" + index_name

        def search(label, deadline):
            query = {
                "full_text_index": index_name,
                "full_text_search": {"match": label, "field": "label"},
                "fields": ["label"],
                "limit": 10,
            }
            while (remaining := deadline - time.monotonic()) > 0:
                try:
                    status, body = json_request(
                        reader + query_path, "POST", query, timeout=min(5, remaining)
                    )
                    if status != 503:
                        return status, body
                except urllib.error.URLError as error:
                    if not isinstance(error.reason, (TimeoutError, socket.timeout)):
                        raise
                except (TimeoutError, socket.timeout):
                    pass
                time.sleep(min(0.1, max(0, deadline - time.monotonic())))
            raise TimeoutError(f"indexed query for {label} stayed unavailable")

        def catalog_indexes():
            status, body = request(cluster, node, "POST", admin_route, {})
            assert status == 200, (status, body)
            table = next(
                table
                for table in json.loads(body)["tables"]
                if table["name"] == "placed"
            )
            return json.loads(table["indexes_json"])

        previous_incarnation = None
        previous_label = None
        for label in ("quorumneedle", "replacementneedle"):
            status, body = json_request(
                table_url + "/batch",
                "POST",
                {
                    "inserts": {"first": {"count": count, "label": label}},
                    "sync_level": "write",
                },
                timeout=35,
            )
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )
            status, body = json_request(
                index_url, "POST", {"type": "full_text", "field": "label"}, timeout=35
            )
            assert status == 201, (status, body)
            incarnation = catalog_indexes()[index_name]["_index_incarnation"]
            assert incarnation and incarnation != previous_incarnation, incarnation
            previous_incarnation = incarnation

            deadline = time.monotonic() + 35
            while True:
                status, body = search(label, deadline)
                if status == 200:
                    result = json.loads(body)["responses"][0]
                    if result["status"] == 200:
                        hits = (result.get("hits") or {}).get("hits", [])
                        if hits:
                            assert [
                                (hit["_id"], hit["_source"]["label"]) for hit in hits
                            ] == [("first", label)], result
                            break
                assert time.monotonic() < deadline, (status, body)
                time.sleep(0.2)
            if previous_label is not None:
                status, body = search(previous_label, deadline)
                assert status == 200, (status, body)
                result = json.loads(body)["responses"][0]
                assert result["status"] == 200 and not (result.get("hits") or {}).get(
                    "hits"
                ), result
            previous_label = label

            # This test is the only writer of the named index. Check its
            # incarnation before retrying an explicitly unapplied deletion.
            deadline = time.monotonic() + 35
            while True:
                remaining = deadline - time.monotonic()
                assert remaining > 0, (status, body)
                status, body = json_request(index_url, "DELETE", timeout=remaining)
                if status != 503:
                    break
                outcome = json.loads(body)
                if outcome.get("error") != "metadata_mutation_not_applied" or (
                    outcome.get("retryable") is not True
                ):
                    break
                assert (
                    catalog_indexes()[index_name]["_index_incarnation"] == incarnation
                )
                time.sleep(0.2)
            assert status == 201, (status, body)
            assert index_name not in catalog_indexes()
        status, body = json_request(index_url, "DELETE", timeout=35)
        assert status == 404, (status, body)

    def assert_identified_batch_from_unplaced_node(group, voter, read_path):
        ingress = 103
        start_data(ingress)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and processes[ingress].poll() is None:
            status, body = request(cluster, node, "POST", admin_route, {})
            assert status == 200, (status, body)
            snapshot = json.loads(body)
            store = next(
                (store for store in snapshot["stores"] if store["store_id"] == ingress),
                None,
            )
            if store and store["live"] and store["status_generation"]:
                intents = [
                    intent
                    for intent in snapshot["placement_intents"]
                    if intent["record"]["group_id"] == group
                ]
                assert {intent["record"]["local_node_id"] for intent in intents} == set(
                    ids
                ), intents
                assert all(
                    report["group_id"] != group
                    for report in (store.get("group_statuses") or [])
                ), store
                break
            time.sleep(0.2)
        else:
            raise AssertionError("The unplaced API node did not register")

        batch_path = "/db/v1/tables/placed/batch"
        headers = {"Idempotency-Key": f"{group}:unplaced-ingress"}
        increment = {
            "transforms": [
                {
                    "key": "first",
                    "operations": [{"op": "$inc", "path": "count", "value": 1}],
                }
            ],
            "sync_level": "write",
        }
        ingress_url = store["api_url"]
        for target in (ingress_url, voter, ingress_url):
            status, body = json_request(
                target + batch_path, "POST", increment, headers=headers
            )
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )
        status, body = json_request(
            ingress_url + batch_path,
            "POST",
            {"deletes": ["first"], "sync_level": "write"},
            headers=headers,
        )
        assert status == 409 and b"already used" in body, (status, body)
        status, body = json_request(voter + read_path, "GET")
        assert status == 200 and json.loads(body)["count"] == 3, (status, body)
        processes[ingress].kill()
        processes[ingress].wait(timeout=15)
        print(
            "Verified identified writes through a data node outside shard placement",
            flush=True,
        )

    replacement_keyrings = {}
    snapshot_transfer_enabled = not plaintext_predecessors

    def protected_voter(voter):
        return not plaintext_predecessors or voter not in ids

    def new_keyrings(voter, purpose):
        rings = {}
        for kind in ("WAL", "DATA", "PRIMARY"):
            path = cluster.root / f"{purpose}-{voter}-{kind.lower()}.json"
            key_id = f"{purpose}-{voter}-{kind.lower()}-{secrets.token_hex(8)}"
            path.touch(mode=0o600)
            path.write_text(
                json.dumps(
                    {
                        "active": key_id,
                        "keys": [{"id": key_id, "key": secrets.token_hex(32)}],
                    }
                )
            )
            rings[kind] = path
        return rings

    def voter_keyrings(voter):
        if voter in replacement_keyrings:
            return replacement_keyrings[voter]
        if voter in ids:
            return {
                kind: Path(os.environ[f"ANTFLY_QUEPAXA_{kind}_KEYRING"])
                for kind in ("WAL", "DATA", "PRIMARY")
            }
        replacement_keyrings[voter] = new_keyrings(voter, "replacement")
        return replacement_keyrings[voter]

    metadata_seed = 2 if sql_drop in SCOPE_RETIREMENT else node

    def start_data(node_id, *, compact_group=None, compact_after_slots=None):
        home = cluster.root / f"data-{node_id}"
        home.mkdir(exist_ok=True)
        logs[node_id] = (
            cluster.root / f"data-{node_id}-process.log"
            if disk_full_scope
            else home / "process.log"
        )
        executable = binary
        if plaintext_predecessor_data_binary and not snapshot_transfer_enabled:
            executable = plaintext_predecessor_data_binary
        elif node_id in previous_data_voters:
            executable = previous_replacement_data_binary
        elif snapshot_receiver_binary and node_id == ids[-1] and node_id in processes:
            # Start on the original build. Change only the offline receiver,
            # keeping the same selected store across install and cold reopen.
            executable = snapshot_receiver_binary
            print(f"Reopening voter {node_id} with {executable}.", flush=True)
        elif follower_data_binary and node_id in (101, 102):
            executable = follower_data_binary
        # Keep the other endpoints available across metadata failure.
        metadata_endpoints = [metadata_seed]
        if (
            grouped_source
            or mixed_catalog_creates
            or voter_replacement == "coordinator"
            or sql_fk
            or sql_fk_partition
            or sql_validation_cli
            or sql_sequence
            or journaled_ddl
            or sql_temp_cli
            or sql_unique_index_cli
            or (metadata_backend == "raft" and (sql_ddl or sql_session or sql_drop))
        ):
            metadata_endpoints.extend(
                voter for voter in (1, 2, 3) if voter != metadata_seed
            )
        args = [
            *server_command(str(executable), "data"),
            "--data-dir",
            str(home),
            "--node-id",
            str(node_id),
            "--store-id",
            str(node_id),
            "--health",
            "false",
            "--auth",
            "false",
        ]
        for voter in metadata_endpoints:
            endpoint = cluster.cluster[str(voter)]["orchestration_url"]
            if native_fk_recovery_faults is not None:
                endpoint = native_fk_recovery_faults.proxy(endpoint)
            args.extend(("--metadata-api", endpoint))
        if consensus_link_cut is not None:
            args.extend(consensus_link_cut.arguments(node_id))
        if quepaxa_data:
            args.append("--quepaxa-data")
            if cluster.quorum_ranked_sql:
                args.append("--quorum-ranked-sql")
        if compact_group is not None:
            args.extend(("--quepaxa-compact-group", str(compact_group)))
        if compact_after_slots is not None:
            args.extend(("--quepaxa-compact-after-slots", str(compact_after_slots)))
        if data_config is not None:
            args.extend(("--config", str(data_config)))
        environment = {**os.environ, **cluster.credentials}
        if verify_encrypted_replacement:
            if protected_voter(node_id):
                environment.update(
                    {
                        f"ANTFLY_QUEPAXA_{kind}_KEYRING": str(path)
                        for kind, path in voter_keyrings(node_id).items()
                    }
                )
            else:
                # Existing projections keep their physical format. The
                # shared transfer key seals state for the incoming voter.
                for kind in ("WAL", "DATA", "PRIMARY"):
                    environment.pop(f"ANTFLY_QUEPAXA_{kind}_KEYRING", None)
                if not snapshot_transfer_enabled:
                    environment.pop("ANTFLY_QUEPAXA_DATA_SNAPSHOT_KEYRING", None)
                    environment.pop("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE", None)
        if worker_probe is not None:
            environment.update(worker_probe.environment(node_id))
        with logs[node_id].open("ab") as log:
            processes[node_id] = subprocess.Popen(
                args,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                env=environment,
            )

    def cold_open_data_majority(
        stores, survivors, read_path, expected_count=1, *, keep=()
    ):
        assert set(keep).isdisjoint(survivors)
        for voter, proc in processes.items():
            if voter not in keep:
                proc.kill()
                proc.wait(timeout=15)
        for voter in survivors:
            start_data(voter)
        return await_data_restarts(stores, survivors, read_path, expected_count)

    def await_data_restarts(
        stores, survivors, read_path=None, expected_count=1, *, rebuilding_index=False
    ):
        # The donor reopens an existing projection. The recovering quorum
        # must also wait for the receiver to tokenize and merge every row.
        started = time.monotonic()
        deadline = started + 60 + snapshot_repair_mib * (3 if rebuilding_index else 1)
        last_read = None
        while time.monotonic() < deadline:
            for voter in survivors:
                code = processes[voter].poll()
                if code is not None:
                    raise AssertionError(
                        f"Cold voter {voter} exited with status {code} before recovery"
                    )
            snapshot = recovery_snapshot(cluster, node, deadline)
            restarted = {store["store_id"]: store for store in snapshot["stores"]}
            pending = [
                voter
                for voter in survivors
                if voter not in restarted
                or restarted[voter]["reporter_incarnation"]
                == stores[voter]["reporter_incarnation"]
            ]
            if not pending:
                if read_path is None:
                    return restarted
                try:
                    # A replacement may register before it can serve the
                    # activated epoch. Require every new ingress to complete
                    # a read barrier before replaying an identified write.
                    readers = (
                        survivors
                        if verify_encrypted_replacement or disk_full_scope
                        else survivors[:1]
                    )
                    for reader in readers:
                        status, body = json_request(
                            restarted[reader]["api_url"] + read_path, "GET"
                        )
                        if status != 200:
                            last_read = (reader, status, body[:256])
                            assert status in (404, 503), (status, body)
                            break
                        if expected_count is not None:
                            assert json.loads(body)["count"] == expected_count, body
                    else:
                        if snapshot_repair_mib:
                            print(
                                f"Read count {expected_count} via voter {survivors[0]} "
                                f"after {time.monotonic() - started:.2f}s.",
                                flush=True,
                            )
                        return restarted
                except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
                    last_read = str(exc)
            time.sleep(0.2)
        raise AssertionError(
            f"Cold data quorum did not recover the committed row via {survivors} "
            f"after {time.monotonic() - started:.2f}s, last read {last_read!r}"
        )

    def assert_public_read_history(stores, initial_writer):
        operations = []
        write_overlap_by_phase = []
        read_path = "/db/v1/tables/placed/documents/first?consistency=read_index"
        batch_path = "/db/v1/tables/placed/batch"
        deadline_header = {"X-Antfly-Timeout-Ms": "2500"}

        def observe(voter, *, unavailable=False):
            start = time.monotonic_ns()
            status, body = json_request(
                stores[voter]["api_url"] + read_path,
                "GET",
                headers=deadline_header,
                timeout=8,
            )
            end = time.monotonic_ns()
            if unavailable:
                assert status in (503, 504), (voter, status, body[:300])
                return status
            assert status == 200, (voter, status, body[:300])
            version = json.loads(body)["count"]
            operations.append(
                dict(kind="read", voter=voter, version=version, start=start, end=end)
            )
            return version

        def write_payload(version):
            return {
                "transforms": [
                    {
                        "key": "first",
                        "operations": [
                            {"op": "$set", "path": "count", "value": version}
                        ],
                    }
                ],
                "sync_level": "write",
            }

        def traffic(preferred, readers, versions):
            first_operation = len(operations)
            writers = tuple(dict.fromkeys((preferred, *readers)))[
                :public_read_history_writers
            ]
            ready = Barrier(len(readers) + len(writers))

            def read_series(voter):
                ready.wait(timeout=10)
                for _ in versions:
                    observe(voter)

            def write_series(writer, assigned):
                ready.wait(timeout=10)
                for version in assigned:
                    start = time.monotonic_ns()
                    status, body = json_request(
                        stores[writer]["api_url"] + batch_path,
                        "POST",
                        write_payload(version),
                        timeout=12,
                    )
                    end = time.monotonic_ns()
                    assert (
                        status == 201 and json.loads(body)["status"] == "committed"
                    ), (
                        writer,
                        version,
                        status,
                        body[:500],
                    )
                    operations.append(
                        dict(
                            kind="write",
                            voter=writer,
                            version=version,
                            start=start,
                            end=end,
                        )
                    )

            with ThreadPoolExecutor(max_workers=len(readers) + len(writers)) as pool:
                tasks = [pool.submit(read_series, voter) for voter in readers]
                tasks.extend(
                    pool.submit(write_series, voter, versions[i :: len(writers)])
                    for i, voter in enumerate(writers)
                )
                for task in tasks:
                    task.result()

            writes = [
                op for op in operations[first_operation:] if op["kind"] == "write"
            ]
            overlap = sum(
                left["voter"] != right["voter"]
                and left["start"] < right["end"]
                and right["start"] < left["end"]
                for i, left in enumerate(writes)
                for right in writes[i + 1 :]
            )
            if len(writers) > 1:
                assert overlap > 0, ("writers did not overlap", versions)
            write_overlap_by_phase.append(overlap)

            # Read the winner after all pending writes finish. The checker
            # determines whether this value can legally be last in the phase.
            final_version = observe(readers[0])
            assert final_version in versions, (versions, final_version)
            for voter in readers[1:]:
                assert observe(voter) == final_version
            return final_version

        # The fixture acknowledged version 1 before invoking this checker.
        seeded_at = time.monotonic_ns()
        operations.append(
            dict(
                kind="write",
                voter=initial_writer,
                version=1,
                start=seeded_at,
                end=seeded_at,
            )
        )
        survivors = tuple(voter for voter in ids if voter != initial_writer)
        before_partition = traffic(initial_writer, survivors, range(2, 10))

        lost_replies = {}
        lost_reply_recovered_value = None
        isolated_rejection = None

        def drop_reply(pool, voter, version, release, *, marker=False):
            payload = write_payload(version)
            if marker:
                payload["inserts"] = {"lost-reply-marker": {"count": version}}
            api_url = stores[voter]["api_url"]

            def dispatch(body):
                return json_request(
                    api_url + batch_path,
                    "POST",
                    body,
                    headers=deadline_header,
                    timeout=8,
                )

            task, (status, body) = start_dropped_http_reply(
                pool, fault_resources, release, payload, dispatch
            )
            lost_replies[version] = status
            return (task, voter, version), status, body

        with ThreadPoolExecutor(max_workers=len(ids) + 2) as pool:
            release_replies = Event()
            dropped = []
            try:
                if public_read_history_lost_replies:
                    task, status, body = drop_reply(
                        pool, initial_writer, 26, release_replies, marker=True
                    )
                    dropped.append(task)
                    assert (
                        status == 201 and json.loads(body)["status"] == "committed"
                    ), (
                        status,
                        body[:300],
                    )
                    before_partition = 26
                    for voter in survivors:
                        assert observe(voter) == before_partition

                consensus_link_cut.cut.set()
                partition_start = time.monotonic_ns()
                if public_read_history_lost_replies:
                    task, status, body = drop_reply(
                        pool, survivors[0], 27, release_replies
                    )
                    dropped.append(task)
                    # The proxy discarded the reply, but the upstream
                    # response must still give a direct caller safe advice.
                    # A generic conflict does not describe an uncertain vote.
                    assert status in (503, 504) or unknown_stateless_conflict(
                        status, body
                    ), (status, body[:300])
                    isolated_rejection = definite_write_rejection(status, body)
                blocked_read_statuses = list(
                    pool.map(lambda voter: observe(voter, unavailable=True), ids)
                )
                assert consensus_link_cut.blocked.is_set(), (
                    "no consensus traffic reached the partition"
                )
                processes[initial_writer].kill()
                processes[initial_writer].wait(timeout=15)
            finally:
                release_replies.set()
            for task, voter, version in dropped:
                start, end = task.result()
                operations.append(
                    dict(
                        kind="write",
                        voter=voter,
                        version=version,
                        start=start,
                        end=end,
                        outcome=(
                            "rejected"
                            if version == 27 and isolated_rejection
                            else "unknown"
                        ),
                    )
                )
        consensus_link_cut.cut.clear()
        partition_end = time.monotonic_ns()

        # Reopen the survivors before sending any more writes. A recorder
        # can leave a recoverable vote even when its proposer lost quorum.
        # Verify the committed batch's other row even if that vote wins.
        if public_read_history_lost_replies:
            stores = cold_open_data_majority(
                stores, survivors, read_path, expected_count=None
            )
            recovered = [observe(voter) for voter in survivors]
            lost_reply_recovered_value = recovered[0]
            possible_values = (26,) if isolated_rejection else (26, 27)
            assert lost_reply_recovered_value in possible_values, recovered
            assert all(
                version == lost_reply_recovered_value for version in recovered
            ), recovered
            for voter in survivors:
                assert_mixed_document(
                    stores[voter]["api_url"], "lost-reply-marker", 26, False, cold=True
                )
        else:
            assert_mixed_document(
                stores[survivors[0]]["api_url"],
                "first",
                before_partition,
                False,
                cold=True,
            )
        before_restart = traffic(survivors[0], survivors, range(10, 18))

        start_data(initial_writer)
        stores = await_data_restarts(
            stores, (initial_writer,), read_path, expected_count=before_restart
        )
        for voter in ids:
            assert observe(voter) == before_restart
        stores = cold_open_data_majority(
            stores, survivors, read_path, expected_count=before_restart
        )
        for voter in survivors:
            assert observe(voter) == before_restart
        final_version = traffic(survivors[1], survivors, range(18, 26))

        write_order = check_register_history(operations)
        writes = [
            op
            for op in operations
            if op["kind"] == "write" and op.get("outcome") is None
        ]
        reads = [op for op in operations if op["kind"] == "read"]
        overlapping_reads = sum(
            any(
                write["start"] < read["end"] and read["start"] < write["end"]
                for write in writes
            )
            for read in reads
        )
        assert overlapping_reads > 0, "history did not exercise concurrent reads"
        print(
            json.dumps(
                {
                    "phase": "public_register_history",
                    "backend": metadata_backend,
                    "partition": {"start": partition_start, "end": partition_end},
                    "killed_writer": initial_writer,
                    "blocked_read_statuses": blocked_read_statuses,
                    "writes": len(writes),
                    "writers_per_phase": public_read_history_writers,
                    "overlapping_write_pairs_by_phase": write_overlap_by_phase,
                    "write_order": write_order,
                    "dropped_upstream_statuses": lost_replies,
                    "lost_reply_recovered_value": lost_reply_recovered_value,
                    "lost_reply_marker_value": 26 if lost_replies else None,
                    "isolated_write_not_dispatched": isolated_rejection == "dispatch",
                    "isolated_write_rejection": isolated_rejection,
                    "before_cold_restart": before_restart,
                    "final_version": final_version,
                    "reads": len(reads),
                    "reads_overlapping_writes": overlapping_reads,
                    "cold_voters": survivors,
                    "operations": operations,
                }
            ),
            flush=True,
        )

    def assert_public_data_disk_full(stores, group, writer):
        # Leave the healthy writer running when remounting the follower.
        # With Raft it must be the current leader for the first write.
        full, stopped = (voter for voter in ids if voter != writer)
        home = cluster.root / f"data-{full}"
        batch_path = "/db/v1/tables/placed/batch"
        read_path = "/db/v1/tables/placed/documents/first?consistency=read_index"
        local_read_path = f"/internal/v1/groups/{group}/tables/placed/documents/first?consistency=read_index"
        group_dir = home / "data" / "replicas" / f"group-{group}"
        pressure_volume = {
            "wal": group_dir / f"node-{full}" / "wal",
            "projection": group_dir / "table-db",
            "voter": home,
        }[disk_full_scope]
        projection_only = disk_full_scope == "projection"
        assert projection_only or quepaxa_data
        processes[full].kill()
        processes[full].wait(timeout=15)
        fault_resources.enter_context(
            isolate_initialized_store(
                pressure_volume, cluster.root / "data-before-mount"
            )
        )
        start_data(full)
        stores = await_data_restarts(stores, (full,), read_path)
        full_process = processes[full]
        endpoint = stores[writer]["api_url"]
        full_endpoint = stores[full]["api_url"]

        def read_document(gateway, path, timeout):
            if path == local_read_path:
                service_headers = {
                    "X-Antfly-Trusted-Principal": service_token(cluster.credentials),
                }
                return json_request(
                    gateway + path, "GET", headers=service_headers, timeout=timeout
                )
            return json_request(gateway + path, "GET", timeout=timeout)

        def await_document(gateway, path, deadline):
            last_read = None
            while True:
                remaining = deadline - time.monotonic()
                assert remaining > 0, (gateway, path, last_read)
                assert full_process.poll() is None and processes[full] is full_process
                try:
                    status, body = read_document(gateway, path, min(12, remaining))
                except TimeoutError:
                    last_read = "timeout"
                    continue
                if status == 200:
                    return json.loads(body)
                last_read = (status, body[:500])
                assert status in (503, 504), (gateway, path, last_read)
                time.sleep(0.1)

        # A routed read alone can succeed even if the remounted replica
        # has yet to open its local index and apply the seed.
        seed = await_document(full_endpoint, local_read_path, time.monotonic() + 60)
        assert seed["count"] == 1, seed
        for voter in ids:
            assert_mixed_document(stores[voter]["api_url"], "first", 1, False)
        processes[stopped].kill()
        processes[stopped].wait(timeout=15)
        full_log_offset = logs[full].stat().st_size
        # Leave reported free space so the test can detect a reopen based
        # solely on the logical record size while the volume is still full.
        reserve = (
            LINUX_SCRATCH_RESERVE_BYTES if sys.platform == "linux" else 4 * 1024 * 1024
        )
        filler = exhaust_scratch_volume(pressure_volume, reserve=reserve)
        payload = base64.b64encode(os.urandom(704 * 1024)).decode()
        increment = {
            "transforms": [
                {
                    "key": "first",
                    "operations": [
                        {"op": "$inc", "path": "count", "value": 1},
                        {"op": "$set", "path": "payload", "value": payload},
                    ],
                },
            ],
            "sync_level": "write",
        }
        # Keep one durable identity across the failed append, live repair
        # and cold reopen. Retrying an anonymous increment could double it.
        headers = {"Idempotency-Key": f"{group}:full-disk"}

        read_statuses = []
        projection_read_ms = None
        routed_read_status = None
        failed_direct_write = None
        if projection_only:
            status, body = json_request(
                endpoint + batch_path, "POST", increment, headers=headers, timeout=35
            )
            write_statuses = [status]
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )
            # The public gateway can still route to the healthy projection.
            # A direct group read must wait for the full voter's own apply.
            started = time.monotonic_ns()
            status, body = read_document(full_endpoint, local_read_path, 12)
            projection_read_ms = round((time.monotonic_ns() - started) / 1e6, 3)
            assert status in (503, 504), (status, body[:500])
            read_statuses.append(status)
            routed_read_status, body = read_document(full_endpoint, read_path, 12)
            assert routed_read_status == 200, (routed_read_status, body[:500])
            document = json.loads(body)
            assert document["count"] == 2 and document["payload"] == payload
        else:
            write_statuses = drive_wal_fault(
                endpoint + batch_path,
                increment,
                headers,
                logs[full],
                full_log_offset,
                group,
                full,
            )
            for gateway in (endpoint, full_endpoint):
                status, body = json_request(gateway + read_path, "GET", timeout=12)
                assert status in (503, 504), (gateway, status, body)
                read_statuses.append(status)
            status, body = json_request(
                full_endpoint + batch_path,
                "POST",
                increment,
                headers=headers,
                timeout=35,
            )
            expect_unavailable_write(status, body)
            failed_direct_write = status

        with logs[full].open("rb") as log:
            log.seek(full_log_offset)
            fault_log = log.read()
        assert_data_capacity_failure(
            fault_log, group, full, projection_only=projection_only
        )
        # The full voter must stay online throughout the fault. Recover a
        # writable quorum by restarting the other healthy voter first.
        assert processes[full].poll() is None
        start_data(stopped)
        healthy = await_data_restarts(stores, (stopped,))
        deadline = time.monotonic() + 60
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, (status, body)
            status, body = json_request(
                endpoint + batch_path,
                "POST",
                increment,
                headers=headers,
                timeout=remaining,
            )
            if status == 201:
                assert json.loads(body)["status"] == "committed", body
                break
            expect_unavailable_write(status, body)
            time.sleep(0.1)

        def expect_recovered_row(gateway, count=2):
            assert_mixed_document(gateway, "first", count, False, cold=True)
            status, body = json_request(gateway + read_path, "GET")
            assert status == 200, status
            assert json.loads(body)["payload"] == payload, "recovered payload differs"

        for voter in (writer, stopped):
            expect_recovered_row(healthy[voter]["api_url"])

        starting = f"QuePaxa disk-full WAL recovery starting group_id={group}"
        reopened = f"QuePaxa disk-full WAL reopened group_id={group}"
        reopening_failed = f"QuePaxa disk-full WAL reopen deferred group_id={group}"
        # Let the healthy pair drive ordinary reconciliation while the
        # affected volume is still at the capacity that failed the append.
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            assert processes[full].poll() is None
            if quepaxa_data:
                with logs[full].open("rb") as log:
                    log.seek(full_log_offset)
                    recovery_log = log.read()
                    assert starting.encode() not in recovery_log, (
                        "WAL owner retired under pressure"
                    )
                    assert reopened.encode() not in recovery_log, (
                        "WAL reopened under pressure"
                    )
                    assert reopening_failed.encode() not in recovery_log, (
                        "WAL replay attempted under pressure"
                    )
            time.sleep(0.1)
        reserved_bytes = filler.stat().st_size
        available_bytes_under_pressure = shutil.disk_usage(pressure_volume).free
        processes[writer].kill()
        processes[writer].wait(timeout=15)
        space_restored_at = time.monotonic()
        restore_scratch_volume_space(filler)

        # The only surviving quorum includes the formerly full voter. Both
        # public gateways must recover the exact row before any cold restart.
        deadline = time.monotonic() + 60
        for gateway, lookup_path in (
            (full_endpoint, local_read_path if projection_only else read_path),
            (healthy[stopped]["api_url"], read_path),
        ):
            document = await_document(gateway, lookup_path, deadline)
            assert document["count"] == 2 and document["payload"] == payload
        if quepaxa_data:
            with logs[full].open("rb") as log:
                log.seek(full_log_offset)
                history = log.read()
            for marker in (starting, reopened):
                assert (marker.encode() in history) == (not projection_only), marker
        status, body = json_request(
            full_endpoint + batch_path,
            "POST",
            increment,
            headers=headers,
            timeout=35,
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        expect_recovered_row(full_endpoint)

        fresh_increment = {
            "transforms": [
                {
                    "key": "first",
                    "operations": [{"op": "$inc", "path": "count", "value": 1}],
                }
            ],
            "sync_level": "write",
        }
        live_headers = {"Idempotency-Key": f"{group}:after-live-wal-reopen"}
        status, body = json_request(
            full_endpoint + batch_path,
            "POST",
            fresh_increment,
            headers=live_headers,
            timeout=35,
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        assert full_process.poll() is None and processes[full] is full_process
        live_recovery_ms = round((time.monotonic() - space_restored_at) * 1000, 3)
        expect_recovered_row(healthy[stopped]["api_url"], 3)

        restarted = cold_open_data_majority(
            healthy, (full, stopped), read_path, expected_count=3
        )
        for voter in (full, stopped):
            gateway = restarted[voter]["api_url"]
            for batch, batch_headers in (
                (increment, headers),
                (fresh_increment, live_headers),
            ):
                status, body = json_request(
                    gateway + batch_path,
                    "POST",
                    batch,
                    headers=batch_headers,
                    timeout=35,
                )
                assert status == 201 and json.loads(body)["status"] == "committed", (
                    voter,
                    status,
                    body,
                )
            expect_recovered_row(gateway, 3)
        status, body = json_request(
            restarted[full]["api_url"] + batch_path,
            "POST",
            fresh_increment,
            timeout=35,
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        expect_recovered_row(restarted[stopped]["api_url"], 4)
        assert_scan_and_query(
            restarted[full]["api_url"], restarted[stopped]["api_url"], 4
        )
        assert_storage_error_transport(logs[full], full_log_offset)
        print(
            json.dumps(
                {
                    "phase": "data_disk_full_recovery",
                    "engine": metadata_backend,
                    "replayed_identified_writes": True,
                    "pressure_scope": disk_full_scope,
                    "isolated_volume_bytes_written": reserved_bytes,
                    "available_bytes_under_pressure": available_bytes_under_pressure,
                    "fault_write_statuses": write_statuses,
                    "write_status_during_pressure": write_statuses[-1],
                    "unavailable_write_status": (
                        None if projection_only else write_statuses[-1]
                    ),
                    "unavailable_read_statuses": read_statuses,
                    "full_projection_read_ms": projection_read_ms,
                    "routed_read_status_during_projection_pressure": routed_read_status,
                    "unavailable_full_voter_write_status": failed_direct_write,
                    "live_recovered_voters": [full, stopped],
                    "space_restored_to_write_ms": live_recovery_ms,
                    "cold_voters": [full, stopped],
                    "count_after_live_recovery_write": 3,
                    "cold_recovered_count": 3,
                    "count_after_fresh_write": 4,
                }
            ),
            flush=True,
        )

    def voter_sampling():
        if not mixed_resources:
            return {}
        options = {"voters": {"metadata": cluster.processes, "data": processes}}
        if os.getenv(APPEND_SYNC_TRACE) == "1":
            options["sync_logs"] = {"metadata": cluster.logs, "data": logs}
        return options

    def assert_public_voter_crash(stores, writer_id, group):
        survivor_ids = tuple(voter for voter in ids if voter != writer_id)
        endpoints = [stores[voter]["api_url"] for voter in survivor_ids]
        indexed = mixed_profile in MIXED_FULL_TEXT_INDEXES
        receipts, timings = measure_public_voter_crash(
            stores[writer_id]["api_url"],
            endpoints,
            processes[writer_id],
            *mixed_rows,
            **voter_sampling(),
            indexed=indexed,
            payload_bytes=crash_payload_bytes,
        )
        print(
            json.dumps(
                {
                    "phase": "public_voter_crash",
                    "data_backend": "quepaxa" if quepaxa_data else "raft",
                    "metadata_backend": metadata_backend,
                    "stopped_node": writer_id,
                    "write_admission_limit_override": write_admission_limit,
                    "shard": group,
                    **timings,
                    "default_full_text": mixed_profile == "default_full_text",
                    "full_text_indexes": MIXED_FULL_TEXT_INDEXES.get(mixed_profile, ()),
                }
            ),
            flush=True,
        )

        restarted = cold_open_data_majority(
            stores,
            survivor_ids,
            "/db/v1/tables/placed/documents/first?consistency=read_index",
        )

        def verify(receipt, reader):
            key, count = receipt.key, receipt.count
            port_retries = 0
            present = []
            for voter in survivor_ids:
                endpoint = restarted[voter]["api_url"]
                uri = (
                    endpoint
                    + f"/db/v1/tables/placed/documents/{key}?consistency=read_index"
                )
                status, body, retries = read_cold_receipt(
                    uri, time.monotonic() + 12, reader=reader
                )
                port_retries += retries
                assert status in (200, 404), (voter, key, status, body)
                if status == 200:
                    row = json.loads(body)
                    check_crash_payload(row, key, crash_payload_bytes)
                    assert row["count"] == count, (voter, key, row)
                    if indexed:
                        assert row["label"] == mixed_index_label(count), (
                            voter,
                            key,
                            row,
                        )
                present.append(status == 200)
            receipt.check_recovery(present)
            return receipt.acknowledged, present[0], port_retries

        # Verification follows the timed workload. Opening a new TCP
        # connection per key and voter can exhaust the loopback port range.
        workers = min(8, mixed_rows[0])

        def verify_partition(index):
            with closing(ColdReader()) as reader:
                rows = [verify(row, reader) for row in receipts[index::workers]]
                return rows, reader.connects

        with ThreadPoolExecutor(max_workers=workers) as pool:
            partitions = list(pool.map(verify_partition, range(workers)))
        recovered = [row for rows, _ in partitions for row in rows]
        assert len(recovered) == len(receipts)
        print(
            json.dumps(
                {
                    "phase": "public_voter_crash_cold_verification",
                    "crash_payload_bytes": crash_payload_bytes,
                    "data_backend": "quepaxa" if quepaxa_data else "raft",
                    "metadata_backend": metadata_backend,
                    "connection_attempts": sum(n for _, n in partitions),
                    "port_retries": sum(n for _, _, n in recovered),
                    "acknowledged_recovered": sum(ack for ack, _, _ in recovered),
                    "unacknowledged_present": sum(
                        not ack and present for ack, present, _ in recovered
                    ),
                    "unacknowledged_absent": sum(
                        not ack and not present for ack, present, _ in recovered
                    ),
                    "cold_voters": len(survivor_ids),
                }
            ),
            flush=True,
        )

    def assert_five_voter_data(stores, shard):
        first = ids[:3]
        cold = ids[2:]
        for voter in ids[3:]:
            processes[voter].kill()
            processes[voter].wait(timeout=15)
        batch_path = "/db/v1/tables/placed/batch"
        read_path = "/db/v1/tables/placed/documents/first?consistency=read_index"
        key = {"Idempotency-Key": f"{shard}:before-five-voter-restart"}
        payload = {"inserts": {"first": {"count": 1}}, "sync_level": "write"}
        status, body = json_request(
            stores[first[0]]["api_url"] + batch_path,
            "POST",
            payload,
            headers=key,
            timeout=35,
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )

        restarted = cold_open_data_majority(stores, cold, read_path)
        for voter in cold:
            assert_mixed_document(
                restarted[voter]["api_url"], "first", 1, False, cold=True
            )
        survivor = restarted[cold[-1]]["api_url"]
        status, body = json_request(
            survivor + batch_path, "POST", payload, headers=key, timeout=35
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        status, body = json_request(
            survivor + batch_path,
            "POST",
            {"deletes": ["first"], "sync_level": "write"},
            headers=key,
        )
        assert status == 409 and b"already used" in body, (status, body)
        status, body = json_request(
            survivor + batch_path,
            "POST",
            {"inserts": {"first": {"count": 2}}, "sync_level": "write"},
            timeout=35,
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        assert_mixed_document(
            restarted[cold[0]]["api_url"], "first", 2, False, cold=True
        )
        processes[cold[0]].kill()
        processes[cold[0]].wait(timeout=15)
        status, body = json_request(survivor + read_path, "GET", timeout=25)
        assert status == 503, (status, body)
        minority_headers = {"Idempotency-Key": f"{shard}:five-voter-minority"}
        increment = increment_cutover_counter("first")
        status, body = json_request(
            survivor + batch_path,
            "POST",
            increment,
            headers=minority_headers,
            timeout=35,
        )
        assert status == 503, (status, body)

        # Change quorums again. An unacknowledged attempt may have left a
        # durable vote, so retry its identity and check one applied increment.
        next_cold = (*first[:2], cold[-1])
        recovered = cold_open_data_majority(
            restarted, next_cold, read_path, expected_count=None
        )
        for voter in next_cold[:2]:
            status, body = json_request(
                recovered[voter]["api_url"] + batch_path,
                "POST",
                increment,
                headers=minority_headers,
                timeout=35,
            )
            assert status == 201 and json.loads(body)["transformed"] == 1, (
                status,
                body,
            )
        for voter in next_cold:
            assert_mixed_document(
                recovered[voter]["api_url"], "first", 3, False, cold=True
            )
        print(
            "A two-voter minority refused the write; a different cold majority "
            "applied its exact retry once.",
            flush=True,
        )

    def checkpoint_application(checkpoint, group):
        cursor = checkpoint.read_bytes()
        assert len(cursor) == 92 and cursor[:4] in (b"QPC2", b"QPC4"), checkpoint
        assert int.from_bytes(cursor[4:12], "little") == group, checkpoint
        application = int.from_bytes(cursor[12:20], "little")
        assert application != 0 and int.from_bytes(cursor[20:28], "little") > 0
        return application

    def require_relational_index_rows(endpoint, expected, absent_labels=()):
        status, body = json_request(endpoint + "/db/v1/tables/placed", "GET")
        assert status == 200, (status, body)
        schema_version = json.loads(body)["schema"]["version"]
        probes = [(row["label"], (key, row["count"])) for key, row in expected.items()]
        probes.extend((label, None) for label in absent_labels)
        for label, match in probes:
            deadline = time.monotonic() + 15
            while True:
                status, body = json_request(
                    endpoint + "/db/v1/tables/placed/rows/query",
                    "POST",
                    {
                        "schema_version": schema_version,
                        "index": "by_label",
                        "fields": ["label", "count"],
                        "lower": {"values": [label]},
                        "upper": {"values": [label]},
                        "limit": 2,
                    },
                )
                if status not in (409, 503) or time.monotonic() >= deadline:
                    break
                time.sleep(0.2)
            assert status == 200, (status, body)
            hits = [json.loads(line) for line in body.splitlines()]
            if match is None:
                assert not hits, hits
                continue
            key, count = match
            expected_columns = {"label": label, "count": count}
            assert [(hit["_id"], hit["row"]) for hit in hits] == [
                (key, expected_columns)
            ], hits

    def require_recovered_index(group, voter, endpoint, rows, *, absent_labels=()):
        if relational_replacement:
            require_relational_index_rows(endpoint, rows, absent_labels)
            return

        primary = (
            cluster.root
            / f"data-{voter}"
            / "data"
            / "replicas"
            / f"group-{group}"
            / "table-db"
        )
        probes = [(row["label"], [key]) for key, row in rows.items()]
        probes.extend((label, []) for label in absent_labels)
        for label, expected in probes:
            deadline = time.monotonic() + 15
            while True:
                status, body = json_request(
                    endpoint + query_path,
                    "POST",
                    {
                        "full_text_search": {
                            "match": {"field": "label", "text": label}
                        },
                        "limit": 5,
                    },
                )
                if status == 200:
                    (response,) = json.loads(body)["responses"]
                    assert not response.get("error"), response
                    hits = (response.get("hits") or {}).get("hits", [])
                    if [hit["_id"] for hit in hits] == expected:
                        break
                assert time.monotonic() < deadline, (voter, status, body)
                time.sleep(0.2)
        # A routed search can succeed while this voter's local index is
        # still being published after replay.
        deadline = time.monotonic() + 15
        while not (segments := text_segments(primary)):
            assert time.monotonic() < deadline, primary
            time.sleep(0.2)
        assert all(
            sealed_segment(path) == protected_voter(voter) for path in segments
        ), primary

    def verify_archive(
        voter,
        group,
        epoch,
        application,
        incarnation,
        cut,
        *,
        recovery_ring=None,
        excluded_ring=None,
    ):
        home = cluster.root / f"data-{voter}"
        (manifest,) = (
            path
            for path in home.rglob(f"{group}-{epoch}/archive.v1.json")
            if "quepaxa-history-archives" in path.parts
        )
        assert json.loads(manifest.read_bytes())["cut"] == cut, manifest
        journal = manifest.parent / "wal"
        owner = Shard(group, application, epoch).history_owner(
            voter, incarnation.encode().hex()
        )
        return verify_directories(
            verify_encrypted_replacement,
            [(journal, owner, "WAL")],
            {"WAL": recovery_ring or voter_keyrings(voter)["WAL"]},
            {"WAL": excluded_ring} if excluded_ring else None,
        )

    # For a fresh three-voter encrypted replacement, initial statement
    # activation can precede the first batch. It needs enrolled roots even
    # while the predecessor disks themselves are still plaintext.
    verifiers = {} if verify_encrypted_replacement and data_voters == 3 else None
    initial_roots = None
    placed_id = None

    def enroll_voters(incarnation, voters, registered=None):
        cli = (
            store_root_cli
            or verify_encrypted_replacement
            or Path(binary).with_name("antfly")
        )
        if not Path(cli).is_file():
            raise FileNotFoundError(
                f"Pass --store-root-cli for voter enrollment: {cli}"
            )
        return enroll_store_roots(
            cluster,
            cli,
            incarnation,
            {
                voter: cluster.root / f"data-{voter}" / "data" / "replicas"
                for voter in voters
            },
            (await_raft_metadata_leader(cluster),)
            if metadata_backend == "raft"
            else tuple(sorted(cluster.processes)),
            registered=registered,
            verifiers=verifiers,
        )

    def reconcile_replacement(
        shard,
        incarnation,
        ready,
        retired,
        previous,
        live,
        predecessor_envelopes,
        archived,
        recover,
        *,
        split_child=None,
    ):
        """Audit both sides of retained rotation against the same stopped roots."""
        from rotation_evidence import audit_rotation

        def stop_writers():
            for proc in processes.values():
                proc.kill()
                proc.wait(timeout=15)

        group, application = shard.group, shard.application
        assert shard.epoch == ready["predecessor_epoch"] == 1
        assert ready["group"] == group
        predecessor = set(ids)
        assert predecessor - live.keys() == {retired}
        assert len(live) == len(predecessor)
        assert previous.keys() == live.keys() | {retired}
        stop_writers()
        retained = []
        retired_rings = new_keyrings(retired, "retained")
        replacement = {}
        histories = {}
        archive_path = f"{group}-1/archive.v1.json"
        for voter in predecessor:
            for manifest in (cluster.root / f"data-{voter}").rglob(archive_path):
                journal = manifest.parent / "wal"
                assert journal in archived
                owner = shard.history_owner(voter, incarnation.encode().hex())
                retained.append((journal, owner, previous[voter]["WAL"]))
                pin = pin_history(manifest.parent, ready, voter, len(predecessor))
                histories[journal] = history_inventory(
                    manifest.parent, pin, ready, voter, len(predecessor)
                )
                rings = retired_rings if voter == retired else voter_keyrings(voter)
                replacement[journal] = rings["WAL"]
        assert histories.keys() == archived.keys()
        archived_voters = {entry["node"] for entry in histories.values()}
        assert len(archived_voters) == len(histories)
        assert archived_voters | {retired} == predecessor
        # A planned drain archives the WAL. An outage leaves the original WAL
        # on the retired disk. Both retain the other five physical directories.
        for path, owner, kind in voter_directory_owners(
            cluster.root, retired, group, 1, application, incarnation
        ):
            if retired in archived_voters and kind == "WAL":
                continue
            assert (
                hashlib.sha256((path / "directory.key").read_bytes()).hexdigest()
                == predecessor_envelopes[path]["sha256"]
            )
            retained.append((path, owner, previous[retired][kind]))
            replacement[path] = retired_rings[kind]

        def collect_stopped():
            from collect_quepaxa_data_inventory import collect

            disks = {}
            placements = []
            for voter in previous:
                root = (cluster.root / f"data-{voter}" / "data" / "replicas").resolve(
                    strict=True
                )
                identity = (root / "root_identity.checkpoint").read_bytes()
                disks[voter] = (
                    str(voter),
                    root,
                    identity[12:28].hex(),
                    "WAL",
                    "DATA",
                    "PRIMARY",
                )
                placements.append(
                    (root, Shard(group, application, 1 if voter == retired else 2))
                )
                if voter != retired and split_child is not None:
                    placements.append((root, split_child))
            result = collect(
                incarnation,
                list(live),
                [],
                [disks[v] for v in live],
                [disks[retired]],
                disk_shards=placements,
                retired_members=[retired],
                histories=[
                    (disks[pin["node"]][1], application, "WAL", pin)
                    for pin in histories.values()
                ],
            )
            return result["copies"]

        audit_args = (
            verify_encrypted_replacement,
            cluster.root,
            incarnation,
            group,
            previous,
            replacement_keyrings,
            live,
        )
        reconcile = audit_rotation(
            *audit_args,
            retained,
            histories,
            credentials=cluster.credentials,
            collected=collect_stopped(),
        )
        final = recover()
        historical = {}
        for voter in archived_voters:
            historical.update(
                verify_archive(
                    voter,
                    group,
                    1,
                    application,
                    incarnation,
                    ready["cut"],
                    recovery_ring=previous[voter]["WAL"],
                    excluded_ring=retired_rings["WAL"]
                    if voter == retired
                    else voter_keyrings(voter)["WAL"],
                )
            )
        assert historical == archived
        reconcile(final)
        stop_writers()
        # Each retained path can have a different wrapping key. Validate
        # every sealed history against its pinned cut before the first rewrap.
        retained_before = predecessor_envelopes | archived
        for path, _, old in retained:
            if path in histories:
                assert (
                    check_history(
                        verify_encrypted_replacement,
                        path.parent,
                        old,
                        histories[path]["manifest_sha256"],
                        ready,
                        cluster.credentials,
                        controls=True,
                    )
                    == retained_before[path]
                )
        changed = rewrap_directories(
            verify_encrypted_replacement,
            [(path, owner, path) for path, owner, _ in retained],
            {path: old for path, _, old in retained},
            replacement,
            retained_before,
        )
        refreshed = []
        for path, owner, old in retained:
            fresh = replacement[path]
            if path in histories:
                pin = histories[path]["manifest_sha256"]
                check_history(
                    verify_encrypted_replacement,
                    path.parent,
                    old,
                    pin,
                    ready,
                    cluster.credentials,
                    reject=True,
                )
                assert (
                    check_history(
                        verify_encrypted_replacement,
                        path.parent,
                        fresh,
                        pin,
                        ready,
                        cluster.credentials,
                    )
                    == changed[path]
                )
            refreshed.append((path, owner, fresh))
        cleared = audit_rotation(
            *audit_args,
            refreshed,
            histories,
            collected=collect_stopped(),
            credentials=cluster.credentials,
            evidence_name="retained-rotation-evidence",
        )
        offsets = {v: logs[v].stat().st_size for v in live}
        current = recover()
        assert current == final
        for voter in live:
            with logs[voter].open("rb") as log:
                log.seek(offsets[voter])
                assert b"QuePaxa history archive recovery failed" not in log.read()
        cleared(current)
        print(
            f"Replayed {len(archived)} sealed archives across retained key rotation.",
            flush=True,
        )

    def assert_live_voter_snapshot_repair(stores, group, storage_name):
        donor, witness, spare, downstream, lagging = ids
        batch_path = "/db/v1/tables/placed/batch"
        read_path = "/db/v1/tables/placed/documents/first?consistency=read_index"

        def require_live(voters):
            for node in voters:
                code = processes[node].poll()
                if code is not None:
                    raise AssertionError(
                        f"Required snapshot voter {node} exited with {code}: "
                        f"{logs[node].read_text(errors='replace')[-8192:]}"
                    )

        def await_selector(voter, checkpoint_kinds, peers):
            home = cluster.root / f"data-{voter}"
            deadline = time.monotonic() + 60 + snapshot_repair_mib
            while time.monotonic() < deadline:
                require_live((voter, *peers))
                for path in home.rglob("quepaxa-voter-wal.v1"):
                    if f"group-{group}" not in path.parts:
                        continue
                    selection = path.read_bytes()
                    if selection[:4] in checkpoint_kinds:
                        assert len(selection) == 132, path
                        generation = (
                            path.parent / f"quepaxa-wal-{selection[4:20].hex()}"
                        )
                        image = generation / "quepaxa-compaction-snapshot.v1"
                        return selection, image
                time.sleep(0.2)
            raise AssertionError(
                f"Voter {voter} did not select a checkpoint: {logs[voter].read_text()[-8192:]}"
            )

        writer = stores[donor]["api_url"] + batch_path
        status, body = json_request(
            writer, "POST", {"inserts": {"first": {"count": 1}}, "sync_level": "write"}
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        assert_mixed_document(stores[lagging]["api_url"], "first", 1, False, cold=True)
        processes[lagging].kill()
        processes[lagging].wait(timeout=15)

        # Generate one batch at a time. Every document is distinct, and none
        # exists on the receiver's original disk. Recompute the expected bytes
        # independently of the server after installation.
        def payload(key):
            raw = hashlib.shake_256(key.encode()).digest(192 * 1024)
            return base64.b64encode(raw).decode("ascii")

        def snapshot_label(batch):
            # One exact result set per 64 documents, well below the hit cap.
            return f"snapshotmarker{batch // 16}"

        retries = Counter()
        for batch in range(snapshot_repair_mib):
            require_live(ids[:-1])
            keys = [f"snapshot-{batch}-{i}" for i in range(4)]
            rows = {
                key: {"payload": payload(key), "label": snapshot_label(batch)}
                for key in keys
            }
            receipt = write_identified_batch(
                writer,
                group,
                "snapshot-seed",
                batch,
                {"inserts": rows, "sync_level": "write"},
                [],
                retries,
            )
            assert receipt["inserted"] == len(rows), (batch, receipt)
            if (batch + 1) % 32 == 0:
                print(f"Committed {batch + 1} MiB on the surviving voters.", flush=True)

        increment = increment_cutover_counter("first")
        headers = {"Idempotency-Key": f"{group}:snapshot-repair-increment-0"}
        receipt = write_identified_batch(
            writer,
            group,
            "snapshot-repair-increment",
            0,
            increment,
            [],
            retries,
        )
        assert receipt["transformed"] == 1, receipt
        # Compaction retains the command at the checkpoint boundary. Advance
        # past the missed increment so the follower needs the snapshot.
        receipt = write_identified_batch(
            writer,
            group,
            "checkpoint-boundary",
            0,
            {"inserts": {"checkpoint-boundary": {"count": 0}}, "sync_level": "write"},
            [],
            retries,
        )
        assert receipt["inserted"] == 1, receipt
        if retries:
            print(f"Snapshot seed retries by cause: {dict(retries)}", flush=True)
        processes[donor].kill()
        processes[donor].wait(timeout=15)
        start_data(donor, compact_group=group)
        stores = await_data_restarts(stores, (donor,), read_path, 2)
        donor_selection, donor_image = await_selector(
            donor, (b"QWG1", b"QWG3"), ids[1:-1]
        )

        # Only the compacted donor can supply the missing snapshot. A full
        # data quorum returns after this live process selects the new image.
        for voter in ids[1:-1]:
            processes[voter].kill()
            processes[voter].wait(timeout=15)
        filler = None
        if snapshot_repair_pressure:
            # Keep staging and the live DB on the same device for atomic
            # generation exchange. Leave room for the WAL and selector but
            # less than the 1 GiB index reserve.
            group_home = cluster.root / f"data-{lagging}/data/replicas/group-{group}"
            fault_resources.enter_context(
                isolate_initialized_store(
                    group_home,
                    cluster.root / "group-before-mount",
                    size_bytes=SNAPSHOT_VOLUME_BYTES,
                )
            )
            filler = exhaust_scratch_volume(
                group_home, reserve=768 * 1024**2, size_bytes=SNAPSHOT_VOLUME_BYTES
            )
        start_data(lagging)
        interrupted = None
        if snapshot_repair_interrupt:
            # A marker names synced bytes. Kill the process before the private
            # generation can be selected, then read the last durable offset.
            home = cluster.root / f"data-{lagging}/data/replicas/group-{group}"
            deadline = time.monotonic() + 60 + snapshot_repair_mib
            while time.monotonic() < deadline:
                require_live((donor, lagging))
                marker = next(
                    home.rglob("quepaxa-voter-snapshot.partial.progress"), None
                )
                if marker is not None:
                    processes[lagging].kill()
                    processes[lagging].wait(timeout=15)
                    break
                time.sleep(0.01)
            else:
                raise AssertionError(
                    f"No resumable snapshot on voter {lagging}: "
                    f"{logs[lagging].read_text(errors='replace')[-8192:]}"
                )
            partial = marker.with_suffix("")
            offset = verify_voter_snapshot_copy(
                donor_image, partial, progress=marker.read_bytes()
            )
            total = donor_image.stat().st_size
            assert not (marker.parent / "quepaxa-voter-wal.v1").exists()
            interrupted = marker, partial, offset
            print(
                f"Killed voter {lagging} after syncing {offset} of {total} bytes.",
                flush=True,
            )
            start_data(lagging)
        stores = await_data_restarts(stores, (lagging,))
        receiver_pid = processes[lagging].pid
        installed, installed_image = await_selector(lagging, (b"QWG2",), (donor,))
        assert installed[60:100] == donor_selection[60:100]
        installed_size = verify_voter_snapshot_copy(donor_image, installed_image)
        if interrupted is not None:
            marker, partial, offset = interrupted
            index = int.from_bytes(installed[60:68], "little")
            resumed = (
                f"QuePaxa voter snapshot resumed group_id={group} index={index} "
                f"offset={offset} total={installed_size} donor={donor}"
            )
            assert resumed in logs[lagging].read_text(errors="replace"), resumed
            assert not marker.exists() and not partial.exists()
            print(resumed, flush=True)
        print(f"Installed a {installed_size}-byte native snapshot.", flush=True)
        assert processes[lagging].pid == receiver_pid
        assert processes[lagging].poll() is None

        if filler is not None:
            marker = f"QuePaxa replica open deferred group_id={group} err=RaftApplyWriterUnavailable"
            deadline = time.monotonic() + 60
            while marker not in logs[lagging].read_text(errors="replace"):
                assert processes[lagging].poll() is None, (
                    "receiver exited during repair"
                )
                assert time.monotonic() < deadline, (
                    "receiver did not report capacity denial"
                )
                time.sleep(0.2)
            assert "err=CapacityUnavailable" in logs[lagging].read_text(
                errors="replace"
            )
            restore_scratch_volume_space(filler)
            print(
                "Released receiver capacity after index admission was deferred.",
                flush=True,
            )

        start_data(witness)
        stores = await_data_restarts(
            stores, (witness,), read_path, 2, rebuilding_index=True
        )

        # The size test measures availability during index maintenance.
        # Keep a single request per successful observation. Never replay
        # an uncertain publication or accept an older count.
        request_timeout = 60 if snapshot_repair_mib else 8

        def check_count(voter, expected):
            started = time.monotonic()
            assert_mixed_document(
                stores[voter]["api_url"],
                "first",
                expected,
                False,
                cold=True,
                timeout=request_timeout,
            )
            if snapshot_repair_mib:
                print(
                    f"Voter {voter} returned count {expected} in "
                    f"{time.monotonic() - started:.2f}s.",
                    flush=True,
                )

        def check_increment(identity, voter=lagging):
            started = time.monotonic()
            status, body = json_request(
                stores[voter]["api_url"] + batch_path,
                "POST",
                increment,
                headers=identity,
                timeout=request_timeout,
            )
            assert status == 201 and json.loads(body)["transformed"] == 1, (
                status,
                body,
            )
            if snapshot_repair_mib:
                print(
                    f"Increment response in {time.monotonic() - started:.2f}s.",
                    flush=True,
                )

        for store in (lagging, donor):
            check_count(store, 2)
        check_increment(headers)
        check_count(lagging, 2)
        check_increment({"Idempotency-Key": f"{group}:after-snapshot-repair"})
        for voter in (lagging, donor):
            check_count(voter, 3)
        assert processes[lagging].pid == receiver_pid
        assert processes[lagging].poll() is None

        def verify_local_documents(voter, expected_count):
            # A public lookup may route to the donor. Require the repaired
            # voter's own projection to supply every byte after reopening.
            base = (
                stores[voter]["api_url"]
                + f"/internal/v1/groups/{group}/tables/{quote(storage_name, safe='')}/documents/"
            )

            def local_read(key):
                status, body = json_request(
                    base + key + "?consistency=read_index",
                    "GET",
                    timeout=request_timeout,
                    headers={
                        "X-Antfly-Trusted-Principal": service_token(cluster.credentials)
                    },
                )
                assert status == 200, (key, status, body[:512])
                return json.loads(body)

            assert local_read("first")["count"] == expected_count
            for batch in range(snapshot_repair_mib):
                for i in range(4):
                    key = f"snapshot-{batch}-{i}"
                    assert local_read(key)["payload"] == payload(key), key
            # Search the same local projection. A successful primary lookup
            # alone says nothing about the rebuilt full-text segments.
            for start in range(0, snapshot_repair_mib, 16):
                expected = {
                    f"snapshot-{batch}-{i}"
                    for batch in range(start, min(start + 16, snapshot_repair_mib))
                    for i in range(4)
                }
                status, body = json_request(
                    base.removesuffix("documents/") + "query",
                    "POST",
                    {
                        "full_text_index": "full_text_index_v0",
                        "full_text_search": {
                            "match": snapshot_label(start),
                            "field": "label",
                        },
                        "fields": ["label"],
                        "limit": len(expected) + 1,
                    },
                    timeout=request_timeout,
                    headers={
                        "X-Antfly-Trusted-Principal": service_token(cluster.credentials)
                    },
                )
                assert status == 200, (start, status, body[:512])
                (response,) = json.loads(body)["responses"]
                hits = response["hits"]["hits"]
                assert (
                    len(hits) == len(expected)
                    and {hit["_id"] for hit in hits} == expected
                ), (start, body[:512])
            print(
                f"Verified {snapshot_repair_mib * 4} documents and full-text hits after cold restart on voter {voter}.",
                flush=True,
            )

        if snapshot_repair_mib:
            processes[lagging].kill()
            processes[lagging].wait(timeout=15)
            start_data(lagging)
            stores = await_data_restarts(stores, (lagging,), read_path, 3)
            verify_local_documents(lagging, 3)
        if snapshot_repair_relay:
            # The downstream voter missed the fresh increment. Move the
            # checkpoint past that command before asking it to catch up.
            check_increment({"Idempotency-Key": f"{group}:relay-boundary"})
            start_data(spare)
            stores = await_data_restarts(stores, (spare,), read_path, 4)
            # A compactor needs three *other* live voters throughout cutover.
            processes[lagging].kill()
            processes[lagging].wait(timeout=15)
            start_data(lagging, compact_group=group)
            stores = await_data_restarts(stores, (lagging,), read_path, 4)
            newer, newer_image = await_selector(
                lagging, (b"QWG1", b"QWG3"), (donor, witness, spare)
            )
            assert int.from_bytes(newer[60:68], "little") > int.from_bytes(
                installed[60:68], "little"
            )
            # Leave the cold receiver as the sole source of the new snapshot.
            for voter in (donor, witness, spare):
                processes[voter].kill()
                processes[voter].wait(timeout=15)
            start_data(downstream)
            stores = await_data_restarts(stores, (downstream,))
            relayed, relayed_image = await_selector(downstream, (b"QWG2",), (lagging,))
            assert relayed[60:100] == newer[60:100]
            verify_voter_snapshot_copy(newer_image, relayed_image)
            start_data(witness)
            stores = await_data_restarts(
                stores, (witness,), read_path, 4, rebuilding_index=True
            )
            processes[downstream].kill()
            processes[downstream].wait(timeout=15)
            start_data(downstream)
            stores = await_data_restarts(stores, (downstream,), read_path, 4)
            verify_local_documents(downstream, 4)
            check_increment(headers, downstream)
            check_increment(
                {"Idempotency-Key": f"{group}:after-snapshot-repair"}, downstream
            )
            check_count(downstream, 4)
            check_increment(
                {"Idempotency-Key": f"{group}:after-snapshot-relay"}, downstream
            )
            for voter in (lagging, witness, downstream):
                check_count(voter, 5)
            print(
                "The restarted receiver repaired a second voter without the original donor.",
                flush=True,
            )
        print(
            "A running data voter selected the donor checkpoint, recovered the original receipt, and committed a fresh write.",
            flush=True,
        )

    def assert_five_voter_replacement(stores, placed):
        live_drain = voter_replacement == "automatic"
        group = placed[0]["record"]["group_id"]
        predecessor = placed[0]["peer_node_ids"]
        retired = ids[-1]
        spare = retired + 1
        successor = [spare if voter == retired else voter for voter in predecessor]
        batch_path = "/db/v1/tables/placed/batch"
        read_path = "/db/v1/tables/placed/documents/first?consistency=read_index"
        payload = {"inserts": {"first": {"count": 1}}, "sync_level": "write"}
        first = payload["inserts"]["first"]
        if verify_encrypted_replacement:
            first["label"] = secrets.token_hex(24)
            removed = {"count": 3, "label": secrets.token_hex(24)}
            payload["inserts"]["removed"] = removed
        graph = (
            ReplacementGraph(stores[ids[0]]["api_url"])
            if verify_encrypted_replacement
            and not relational_replacement
            and not previous_replacement_data_binary
            else None
        )
        headers = {"Idempotency-Key": f"{group}:before-five-voter-replacement"}
        status, body = json_request(
            stores[ids[0]]["api_url"] + batch_path,
            "POST",
            payload,
            headers=headers,
            timeout=35,
        )
        original = json.loads(body)
        assert status == 201 and original["status"] == "committed", (status, body)

        def snapshot():
            status, body = request(cluster, node, "POST", admin_route, {})
            assert status == 200, (status, body)
            view = json.loads(body)
            return view, {entry["store_id"]: entry for entry in view["stores"]}

        if verify_encrypted_replacement:
            view, _ = snapshot()
            incarnation = view["status"]["metadata_incarnation"]
            checkpoint = (
                cluster.root
                / f"data-{ids[0]}"
                / "data"
                / "replicas"
                / f"group-{group}"
                / f"node-{ids[0]}"
                / "quepaxa-applied.v1"
            )
            application = checkpoint_application(checkpoint, group)

            def verify_member(voter, epoch):
                return verify_protected_voter(
                    verify_encrypted_replacement,
                    cluster.root,
                    voter,
                    group,
                    epoch,
                    application,
                    incarnation,
                    voter_keyrings(voter),
                    excluded_keyrings=voter_keyrings(retired)
                    if voter == spare
                    else None,
                )

            predecessor_envelopes = verify_member(retired, 1)

        start_data(spare)
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            _, stores = snapshot()
            fresh = stores.get(spare)
            if (
                fresh
                and fresh["live"]
                and fresh["status_generation"]
                and fresh["replica_root_incarnation"]
            ):
                break
            assert processes[spare].poll() is None, logs[spare].read_text()
            time.sleep(0.2)
        else:
            raise AssertionError("replacement store failed to register")

        if not previous_replacement_data_binary:
            view, _ = snapshot()
            enroll_voters(view["status"]["metadata_incarnation"], successor)

        shutdown = f"/internal/v1/nodes/{retired}/shutdown"
        if live_drain:
            status, body = request(cluster, node, "PUT", shutdown, {"type": "remove"})
            assert status == 202, (status, body)
        else:
            processes[retired].kill()
            processes[retired].wait(timeout=15)
        upgrade_probe_keys = []
        if previous_replacement_data_binary:
            plan_query = {
                "quepaxa_successor_plan": {"group": group, "predecessor_epoch": 1}
            }
            candidate = catalog_call(
                cluster, node, {"quepaxa_replacement_candidate": group}
            )
            assert candidate is not None
            plan_request = {"reserve_quepaxa_successor": candidate}
            denied = catalog_call(cluster, node, plan_request, expected_status=426)
            assert denied == b"TableTopologyProtocolUpgradeRequired", denied
            assert catalog_call(cluster, node, plan_query) is None

            def check_predecessor_write(key):
                status, body = json_request(
                    stores[ids[0]]["api_url"] + batch_path,
                    "POST",
                    {"inserts": {key: {"count": 1}}, "sync_level": "write"},
                    headers={"Idempotency-Key": f"{group}:{key}"},
                    timeout=35,
                )
                assert status == 201 and json.loads(body)["status"] == "committed", (
                    status,
                    body,
                )
                upgrade_probe_keys.append(key)

            check_predecessor_write("metadata-upgrade-pending")
            print(
                "A previous metadata voter blocked reservation while the predecessor still accepted writes.",
                flush=True,
            )
            cluster.stop(3)
            start_catalog_voter(
                cluster,
                3,
                "quepaxa",
                "recover",
                "quepaxa",
                five_voter_shards=True,
                repair_placements=True,
            )
            await_ready(cluster, (3,))
            view, _ = snapshot()
            enroll_voters(view["status"]["metadata_incarnation"], successor)
            approved = catalog_call(cluster, node, plan_request)
            assert catalog_call(cluster, node, plan_query) == candidate

            view, stores = snapshot()
            table = next(
                row["name"]
                for row in view["tables"]
                if row["table_id"] == candidate["table_id"]
            )
            route = f"/internal/v1/groups/{group}/tables/{quote(table, safe='')}/quepaxa-successor"
            command = {
                "group": group,
                "table": table,
                "predecessor_epoch": 1,
                "plan_digest": approved["digest"],
                "action": {"seal": {}},
            }
            deadline = time.monotonic() + 20
            while True:
                status, body = json_request(
                    stores[ids[0]]["api_url"] + route,
                    "POST",
                    command,
                    headers={
                        "Content-Type": "application/json",
                        "X-Antfly-Trusted-Principal": service_token(
                            cluster.credentials
                        ),
                        "X-Antfly-Setting-Grant": setting_grant(
                            cluster.credentials, command, "admin"
                        ),
                        "X-Antfly-Timeout-Ms": "5000",
                    },
                )
                if (
                    status != 503
                    or body != b"TransitionDestinationProvisioningBusy"
                    or time.monotonic() >= deadline
                ):
                    break
                time.sleep(0.1)
            assert status == 426 and body == b"ApplicationDecoderUnavailable", (
                status,
                body,
            )
            check_predecessor_write("data-upgrade-pending")
            print(
                "The retiring voter could not count toward the upgraded successor majority.",
                flush=True,
            )

            for voter in (spare, ids[2]):
                processes[voter].kill()
                processes[voter].wait(timeout=15)
                previous_data_voters.remove(voter)
                start_data(voter)

        ready_query = {
            "quepaxa_successor_ready_cut": {
                "group": group,
                "predecessor_epoch": 1,
                "active": True,
            }
        }
        deadline = time.monotonic() + 90
        drained = None
        while time.monotonic() < deadline:
            ready = catalog_call(cluster, node, ready_query)
            view, stores = snapshot()
            current = [
                intent
                for intent in view["placement_intents"]
                if intent["record"]["group_id"] == group
            ]
            if live_drain:
                status, body = request(cluster, node, "GET", shutdown)
                assert status == 200, (status, body)
                drained = json.loads(body)
            if ready is not None and (drained is None or drained["safe_to_terminate"]):
                assert {intent["record"]["local_node_id"] for intent in current} == set(
                    successor
                ), current
                assert all(
                    intent["peer_node_ids"] == successor for intent in current
                ), current
                break
            time.sleep(0.2)
        else:
            raise AssertionError((ready, current, drained))

        plan = catalog_call(
            cluster,
            node,
            {"quepaxa_successor_plan": {"group": group, "predecessor_epoch": 1}},
        )
        assert [member["node_id"] for member in plan["predecessor"]] == predecessor
        assert [member["node_id"] for member in plan["successor"]] == successor

        if live_drain:
            old_placement = next(
                intent["record"]
                for intent in placed
                if intent["record"]["local_node_id"] == retired
            )
            status, body = json_request(
                stores[retired]["api_url"]
                + f"/internal/v1/groups/{group}/quepaxa/work-owner",
                "POST",
                {
                    "metadata_group": plan["metadata_group"],
                    "metadata_incarnation": plan["metadata_incarnation"],
                    "table_id": plan["table_id"],
                    "node": retired,
                    "placement_version": old_placement["metadata_version"],
                },
                headers={
                    "X-Antfly-Trusted-Principal": service_token(cluster.credentials)
                },
            )
            assert status == 503 and body == b"shard work owner unavailable", (
                status,
                body,
            )

        archive_path = f"{group}-1/archive.v1.json"
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            archives = [
                path
                for voter in ids
                for path in (cluster.root / f"data-{voter}").rglob(archive_path)
            ]
            if archives:
                manifest = json.loads(archives[0].read_text())
                assert manifest["config"]["members"] == predecessor
                assert manifest["cut"] == ready["cut"]
                break
            time.sleep(0.2)
        else:
            raise AssertionError(
                "predecessor voters failed to publish a sealed five-voter archive"
            )

        metadata_quorum = (node, next(voter for voter in (1, 2, 3) if voter != node))
        for voter in tuple(cluster.processes):
            cluster.stop(voter)
        for voter in metadata_quorum:
            start_catalog_voter(
                cluster, voter, "quepaxa", "recover", "quepaxa", five_voter_shards=True
            )
        await_ready(cluster, metadata_quorum)
        for voter in metadata_quorum:
            assert catalog_call(cluster, voter, ready_query) == ready

        cold = (*ids[2:4], spare)
        # The remaining previous data voter now opens its original root with
        # the new binary and catches up to the already activated successor.
        previous_data_voters.clear()
        restarted = cold_open_data_majority(stores, cold, read_path)
        for voter in cold:
            for key in upgrade_probe_keys:
                assert_mixed_document(
                    restarted[voter]["api_url"], key, 1, False, cold=True
                )
            assert_mixed_document(
                restarted[voter]["api_url"], "first", 1, False, cold=True
            )
        if verify_encrypted_replacement:
            recovered = {}
            for voter in cold:
                recovered.update(verify_member(voter, 2))
                require_recovered_index(
                    group, voter, restarted[voter]["api_url"], payload["inserts"]
                )
                if graph:
                    graph.check(restarted[voter]["api_url"])
            recovered_ids = {entry["store_id"] for entry in recovered.values()}
            assert (
                len(recovered_ids) == len(recovered) == VOTER_ENVELOPE_COUNT * len(cold)
            )
            assert recovered_ids.isdisjoint(
                entry["store_id"] for entry in predecessor_envelopes.values()
            )

        writer = restarted[spare]["api_url"] + batch_path
        status, body = json_request(
            writer, "POST", payload, headers=headers, timeout=35
        )
        assert status == 201 and json.loads(body) == original, (status, body, original)
        status, body = json_request(
            writer,
            "POST",
            {"deletes": ["first"], "sync_level": "write"},
            headers=headers,
            timeout=35,
        )
        assert status == 409 and b"already used" in body, (status, body)
        updated = {"count": 2}
        mutation = {"inserts": {"first": updated}, "sync_level": "write"}
        if verify_encrypted_replacement:
            mutation["deletes"] = ["removed"]
            updated["label"] = secrets.token_hex(24)
        status, body = json_request(
            writer,
            "POST",
            mutation,
            timeout=35,
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        for voter in cold:
            assert_mixed_document(
                restarted[voter]["api_url"], "first", 2, False, cold=True
            )

        if verify_encrypted_replacement:
            if graph:
                graph.move(restarted[spare]["api_url"])
            assert json.loads(body)["deleted"] == 1, body
            (physical_name,) = [
                quote(row["name"], safe="")
                for row in view["tables"]
                if row["table_id"] == plan["table_id"]
            ]
            local_documents = (
                f"/internal/v1/groups/{group}/tables/{physical_name}/documents/"
            )

            def verify_successors(voters, endpoints, expected=updated, extra_absent=()):
                envelopes = {}
                for voter in voters:
                    endpoint = endpoints[voter]["api_url"]
                    assert_mixed_document(
                        endpoint,
                        "first",
                        expected["count"],
                        True,
                        cold=True,
                        label=expected["label"],
                    )
                    local_headers = {
                        "X-Antfly-Trusted-Principal": service_token(cluster.credentials)
                    }
                    # ReadIndex may route to the overlapping voter. Require
                    # the new row to be present on this voter's own projection.
                    deadline = time.monotonic() + 30
                    while True:
                        status, body = json_request(
                            endpoint + local_documents + "first?read_consistency=stale",
                            "GET",
                            headers=local_headers,
                        )
                        if status == 200:
                            row = json.loads(body)
                            if all(row.get(k) == v for k, v in expected.items()):
                                break
                        assert (
                            status in (200, 404, 409, 503)
                            and time.monotonic() < deadline
                        ), (
                            voter,
                            status,
                            body[:256] if status != 200 else "row mismatch",
                        )
                        time.sleep(0.2)
                    # A retried predecessor batch must neither resurrect its
                    # deleted row nor restore the superseded secondary key.
                    status, body = json_request(
                        endpoint + local_documents + "removed?read_consistency=stale",
                        "GET",
                        headers=local_headers,
                    )
                    assert status == 404, (voter, status, body)
                    assert_mixed_document(endpoint, "removed", None, False, cold=True)
                    require_recovered_index(
                        group,
                        voter,
                        endpoint,
                        {"first": expected},
                        absent_labels=(first["label"], removed["label"], *extra_absent),
                    )
                    if graph:
                        graph.check(endpoint)
                    envelopes.update(verify_member(voter, 2))
                return envelopes

            # Exclude the spare that accepted the write. Only one of the
            # restarted voters participated in its committing majority.
            rotated = tuple(ids[:3])
            assert set(rotated).intersection(cold) == {ids[2]}
            restarted = cold_open_data_majority(
                restarted, rotated, read_path, expected_count=2
            )
            assert processes[spare].poll() is not None
            caught_up = verify_successors(rotated, restarted)
            assert len(caught_up) == VOTER_ENVELOPE_COUNT * len(rotated)
            for path in recovered.keys() & caught_up.keys():
                assert recovered[path] == caught_up[path]
            recovered.update(caught_up)
            assert len(recovered) == VOTER_ENVELOPE_COUNT * len(successor)

            # The predecessor receipt must still be idempotent on a laggard.
            # Replaying it cannot undo the replacement's newer indexed row.
            status, body = json_request(
                restarted[rotated[0]]["api_url"] + batch_path,
                "POST",
                payload,
                headers=headers,
                timeout=35,
            )
            assert status == 201 and json.loads(body) == original, (
                status,
                body,
                original,
            )
            restarted = cold_open_data_majority(
                restarted, successor, read_path, expected_count=2
            )
            reopened = verify_successors(successor, restarted)
            assert all(reopened[path] == record for path, record in recovered.items())
            store_ids = {entry["store_id"] for entry in reopened.values()}
            assert (
                len(store_ids) == len(reopened) == VOTER_ENVELOPE_COUNT * len(successor)
            )
            assert store_ids.isdisjoint(
                entry["store_id"] for entry in predecessor_envelopes.values()
            )
            archived = {}
            for voter in ids:
                if any((cluster.root / f"data-{voter}").rglob(archive_path)):
                    archived.update(
                        verify_archive(
                            voter, group, 1, application, incarnation, ready["cut"]
                        )
                    )
            # Only the voter that was already down at replacement can
            # still have its epoch-one WAL outside an archive.
            assert len(archived) == len(ids) - int(not live_drain), archived.keys()
            archive_ids = {entry["store_id"] for entry in archived.values()}
            assert len(archive_ids) == len(archived) and store_ids.isdisjoint(
                archive_ids
            )
            require_encrypted_contents(
                reopened | archived, first["label"], updated["label"], removed["label"]
            )
            # Rotate one successor at a time. A restarted process receives
            # only the new keys. Archives keep their historical recovery keys.
            previous = {v: voter_keyrings(v) for v in predecessor + [spare]}
            rotated_envelopes = {}
            for voter in successor:
                processes[voter].kill()
                processes[voter].wait(timeout=15)
                survivor = next(v for v in successor if v != voter)
                assert_mixed_document(
                    restarted[survivor]["api_url"],
                    "first",
                    2,
                    True,
                    cold=True,
                    label=updated["label"],
                )
                fresh = new_keyrings(voter, "rotated")
                directories = voter_directory_owners(
                    cluster.root, voter, group, 2, application, incarnation
                )
                checked = rewrap_directories(
                    verify_encrypted_replacement,
                    directories,
                    previous[voter],
                    fresh,
                    reopened,
                )
                replacement_keyrings[voter] = fresh
                if graph:
                    ((primary, owner),) = [
                        (path, owner)
                        for path, owner, _ in directories
                        if path.name == "table-db"
                    ]
                    verify_graph_files(
                        verify_encrypted_replacement, primary, owner, fresh["PRIMARY"]
                    )
                    verify_text_segments(
                        verify_encrypted_replacement, primary, owner, fresh["PRIMARY"]
                    )
                rotated_envelopes.update(checked)
                start_data(voter)
                restarted = await_data_restarts(restarted, (voter,), read_path, 2)
                assert verify_successors((voter,), restarted) == checked

            # Exercise fresh writes under the new keys. After the full
            # restart the old receipt must still describe its original write.
            latest = {"count": 4, "label": secrets.token_hex(24)}
            status, body = json_request(
                restarted[spare]["api_url"] + batch_path,
                "POST",
                {"inserts": {"first": latest}, "sync_level": "write"},
                timeout=35,
            )
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )
            if graph:
                graph.move(restarted[spare]["api_url"])
            live = {
                v: voter_directory_owners(
                    cluster.root, v, group, 2, application, incarnation
                )
                for v in successor
            }

            def recover_rotated():
                nonlocal restarted
                restarted = cold_open_data_majority(
                    restarted, successor, read_path, expected_count=4
                )
                status, body = json_request(
                    restarted[spare]["api_url"] + batch_path,
                    "POST",
                    payload,
                    headers=headers,
                    timeout=35,
                )
                assert status == 201 and json.loads(body) == original, (status, body)
                final = verify_successors(
                    successor, restarted, latest, (updated["label"],)
                )
                assert final == rotated_envelopes
                assert rotated_envelopes.keys() == reopened.keys()
                return final

            if not live_drain:
                # A failed voter's original disk remains a key dependency.
                # Never infer that all copies are covered by the new roster.
                offline = verify_protected_voter(
                    verify_encrypted_replacement,
                    cluster.root,
                    retired,
                    group,
                    1,
                    application,
                    incarnation,
                    previous[retired],
                    excluded_keyrings=voter_keyrings(spare),
                )
                assert offline == predecessor_envelopes
                require_encrypted_contents(offline, first["label"], removed["label"])
            require_encrypted_contents(
                rotated_envelopes | archived,
                first["label"],
                updated["label"],
                removed["label"],
                latest["label"],
            )
            if graph:
                require_encrypted_contents(
                    rotated_envelopes | archived | predecessor_envelopes,
                    graph.source,
                    *graph.targets,
                )
            reconcile_replacement(
                Shard(group, application),
                incarnation,
                ready,
                retired,
                previous,
                live,
                predecessor_envelopes,
                archived,
                recover_rotated,
            )
            print(
                f"Rewrapped {len(rotated_envelopes)} live envelopes and authenticated "
                f"{len(archived)} archived journals with historical keys.",
                flush=True,
            )
            print(
                f"Authenticated {len(reopened)} five-voter successor envelopes and recovered "
                "the updated index without superseded or deleted labels on overlapping cold majorities and the full cold roster.",
                flush=True,
            )

    directory_fault = object()
    symlink_fault = object()
    fifo_fault = object()

    @contextmanager
    def unavailable_voter(voter, group, missing, expected, *, replacement=None):
        # Only move files while the voter is offline. Keep the admission
        # marker and projection in place so restart must recover, never seed.
        assert processes[voter].poll() is not None
        parked = []
        try:
            for path in missing:
                saved = cluster.root / f"parked-{voter}-{path.name}"
                assert not saved.exists()
                path.rename(saved)
                parked.append((path, saved))
            if replacement is not None:
                (path,) = missing
                if replacement is directory_fault:
                    path.mkdir()
                elif replacement is symlink_fault:
                    target_digest = hashlib.sha256(saved.read_bytes()).digest()
                    path.symlink_to(saved.resolve())
                elif replacement is fifo_fault:
                    os.mkfifo(path)
                else:
                    with path.open("xb") as f:
                        f.write(replacement)
            offset = logs[voter].stat().st_size
            start_data(voter)
            message = (
                f"QuePaxa shard unavailable group_id={group} err={expected}".encode()
            )
            deadline = time.monotonic() + 30
            while message not in logs[voter].read_bytes()[offset:]:
                assert (
                    processes[voter].poll() is None and time.monotonic() < deadline
                ), (
                    message,
                    logs[voter].read_text()[-2500:],
                )
                time.sleep(0.1)
            yield
            assert processes[voter].poll() is None, logs[voter].read_text()[-2500:]
        finally:
            if processes[voter].poll() is None:
                processes[voter].kill()
            processes[voter].wait(timeout=15)
            for path, saved in reversed(parked):
                if replacement is None:
                    assert not path.exists() and not path.is_symlink(), path
                elif replacement is directory_fault:
                    path.rmdir()  # Also verifies the voter left the directory empty.
                elif replacement is symlink_fault:
                    assert path.readlink() == saved.resolve(), path
                    assert hashlib.sha256(saved.read_bytes()).digest() == target_digest
                    path.unlink()
                elif replacement is fifo_fault:
                    assert path.is_fifo(), path
                    path.unlink()
                else:
                    assert path.read_bytes() == replacement, path
                    # A directory cannot atomically replace a regular file.
                    if saved.is_dir():
                        path.unlink()
                saved.replace(path)

    def assert_mounted_compaction(stores, group, read_path, *, mode):
        competing = mode == "concurrent-compaction"
        windowed = mode == "windowed-compaction"
        scheduled = mode == "scheduled-compaction" or windowed
        threshold = 8
        local, witness, stopped = 100, 101, 102
        candidates = (local, stopped) if competing else (local,)
        cold_peer = stopped if competing else witness
        batch_path = "/db/v1/tables/placed/batch"
        headers = {
            "Content-Type": "application/json",
            "Idempotency-Key": f"{group}:after-wal-stage",
        }
        increment = {
            "transforms": [
                {
                    "key": "first",
                    "operations": [{"op": "$inc", "path": "count", "value": 1}],
                }
            ],
            "sync_level": "write",
        }

        def selectors(voter):
            home = cluster.root / f"data-{voter}"
            return [
                p
                for p in home.rglob("quepaxa-voter-wal.v1")
                if f"group-{group}" in p.parts
            ]

        def await_log(voter, message, *, occurrences=1):
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                log = logs[voter].read_text()
                if log.count(message) >= occurrences:
                    return log
                if processes[voter].poll() is not None:
                    break
                time.sleep(0.1)
            raise AssertionError(f"Data voter {voter} did not report {message}")

        windowed_counter = "compaction-windowed-counter"
        if windowed:
            writer = stores[local]["api_url"] + batch_path
            status, body = json_request(
                writer,
                "POST",
                {"inserts": {windowed_counter: {"count": 0}}, "sync_level": "write"},
            )
            assert status == 201 and json.loads(body)["inserted"] == 1, (status, body)
            windowed_command = increment_cutover_counter(windowed_counter)
            status, body = json_request(
                writer,
                "POST",
                windowed_command,
                headers={
                    "Content-Type": "application/json",
                    "Idempotency-Key": f"issue:{group}",
                },
            )
            assert status == 200, (status, body)
            key = json.loads(body)["idempotency_key"]
            assert key.startswith("windowed-v1."), key
            windowed_identity = {
                "Content-Type": "application/json",
                "Idempotency-Key": key,
            }
            status, body = json_request(
                writer, "POST", windowed_command, headers=windowed_identity
            )
            assert status == 201 and json.loads(body)["transformed"] == 1, (
                status,
                body,
            )
            windowed_receipt = json.loads(body)
            home = cluster.root / f"data-{local}"
            (windowed_cursor,) = (
                path
                for path in home.rglob("quepaxa-applied.v1")
                if f"group-{group}" in path.parts
            )
            windowed_applied = quepaxa_applied_index(windowed_cursor)
            assert windowed_applied > 0, windowed_cursor
            # Leave a later durable effect so replay can detect a second apply.
            status, body = json_request(writer, "POST", windowed_command)
            assert status == 201 and json.loads(body)["transformed"] == 1, (
                status,
                body,
            )

        # A scheduled run must have more than 256 receipt frames from seed
        # commands alone so snapshot streaming crosses a 64 KiB boundary.
        seed_count = 264 if scheduled else 128
        seed_batch = 1 if scheduled else 16
        documents = {
            f"compaction-seed-{index:03d}": {
                "count": 0,
                "payload": base64.b64encode(
                    hashlib.shake_256(f"compaction-seed-{index}".encode()).digest(8192)
                ).decode(),
            }
            for index in range(seed_count)
        }
        seed = list(documents.items())
        for offset in range(0, len(seed), seed_batch):
            inserts = dict(seed[offset : offset + seed_batch])
            status, body = json_request(
                stores[local]["api_url"] + batch_path,
                "POST",
                {"inserts": inserts, "sync_level": "write"},
            )
            assert status == 201 and json.loads(body)["inserted"] == len(inserts), (
                status,
                body,
            )

        unkeyed_counter = "compaction-independent-increments"
        if scheduled:
            status, body = json_request(
                stores[local]["api_url"] + batch_path,
                "POST",
                {"sync_level": "write", "inserts": {unkeyed_counter: {"count": 0}}},
            )
            assert status == 201 and json.loads(body)["inserted"] == 1, (status, body)
            for _ in range(2):
                status, body = json_request(
                    stores[local]["api_url"] + batch_path,
                    "POST",
                    increment_cutover_counter(unkeyed_counter),
                )
                assert status == 201 and json.loads(body)["transformed"] == 1, (
                    status,
                    body,
                )

        for voter in (stopped, local):
            processes[voter].kill()
            processes[voter].wait(timeout=15)
        start_data(
            local,
            compact_group=None if scheduled else group,
            compact_after_slots=threshold if scheduled else None,
        )
        restarted = await_data_restarts(stores, (local,), read_path)
        await_log(
            local,
            f"QuePaxa compaction deferred group_id={group} err=ApplicationDecoderUnavailable",
        )
        assert selectors(local) == []
        if scheduled:
            assert not [
                p
                for p in (cluster.root / f"data-{local}").rglob("quepaxa-wal-*")
                if p.is_dir() and f"group-{group}" in p.parts
            ], "Automatic compaction should probe before staging a rewrite"
        status, body = json_request(
            restarted[local]["api_url"] + batch_path, "POST", increment, headers=headers
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )

        reopened_message = f"QuePaxa compaction reopened group_id={group} cutover_ms="

        def cutover():
            start_data(stopped, compact_group=group if competing else None)
            recovered_peers = await_data_restarts(restarted, (stopped,))
            for candidate in candidates:
                log = await_log(candidate, reopened_message)
                line = next(
                    line for line in log.splitlines() if reopened_message in line
                )
                print(f"Voter {candidate}: {line}", flush=True)
            return recovered_peers

        traffic_voter = witness if competing or scheduled else local
        api = restarted[traffic_voter]["api_url"]
        restarted, counts = exercise_public_cutover_traffic(
            group,
            api,
            api,
            cutover,
            operation="compaction",
            clients=4 if scheduled else 8,
            warm_seconds=1,
        )
        for candidate in candidates:
            (selector,) = selectors(candidate)
            generation = selector.read_bytes()
            assert generation[:4] in (b"QWG1", b"QWG3"), generation
        scheduled_receipts = []
        receipt_retries = Counter()
        if scheduled:
            prior_reopens = logs[local].read_text().count(reopened_message)
            # Cross the threshold again without restarting the process or
            # issuing a manual compaction request.
            for sequence in range(threshold * 2):
                identity = {"Idempotency-Key": f"{group}:scheduled-next-{sequence}"}
                result = submit_receipt_batch(
                    restarted[witness]["api_url"] + batch_path,
                    increment,
                    identity,
                    receipt_retries,
                )
                assert result["transformed"] == 1, result
                scheduled_receipts.append((identity, result))
            log = await_log(local, reopened_message, occurrences=prior_reopens + 1)
            print(
                [line for line in log.splitlines() if reopened_message in line][-1],
                flush=True,
            )
            (selector,) = selectors(local)
            assert selector.read_bytes() != generation

        if mode == "mounted-compaction":
            processes[local].kill()
            processes[local].wait(timeout=15)
            (selector,) = selectors(local)
            selection = selector.read_bytes()
            selected = selector.parent / f"quepaxa-wal-{selection[4:20].hex()}"
            checkpoint = selected_checkpoint_dir(selector.parent)
            cursor = checkpoint / "quepaxa-applied.v1"
            results = checkpoint / "quepaxa-results.v2"
            archive = checkpoint / "quepaxa-results-prefix.v1"
            snapshot = selected / "quepaxa-compaction-snapshot.v1"
            # Checksum failures must never select an earlier generation.
            # Preserve every original file for the subsequent cold quorum.
            damaged = selection[:-1] + bytes([selection[-1] ^ 1])
            for path, expected_error, replacement in (
                (results, "InvalidApplicationResult", directory_fault),
                (archive, "InvalidApplicationResult", directory_fault),
                (archive, "InvalidApplicationResult", fifo_fault),
                (cursor, "InvalidApplicationCheckpoint", symlink_fault),
                (results, "InvalidApplicationResult", symlink_fault),
                (archive, "InvalidApplicationResult", symlink_fault),
                (selected / "wal", "InvalidVoterWalGeneration", b"not a WAL directory"),
                (selected, "InvalidVoterWalGeneration", b"not a generation directory"),
                (selector, "MissingReplicaLog", None),
                (selector, "InvalidVoterWalGeneration", b"truncated"),
                (selected / "wal", "MissingReplicaLog", None),
                (snapshot, "MissingReplicaLog", None),
                (cursor, "ApplicationSnapshotRecoveryRequired", None),
                (results, "ApplicationSnapshotRecoveryRequired", None),
                (archive, "ApplicationSnapshotRecoveryRequired", None),
                (selector, "InvalidVoterWalGeneration", damaged),
                (cursor, "InvalidApplicationCheckpoint", b"truncated"),
                (archive, "InvalidApplicationResult", b"truncated"),
                (
                    results,
                    "InvalidApplicationResultsLength",
                    results.read_bytes() + bytes(129),
                ),
                (snapshot, "InvalidApplicationSnapshot", b"truncated"),
            ):
                if replacement is fifo_fault and not hasattr(os, "mkfifo"):
                    continue
                with unavailable_voter(
                    local, group, (path,), expected_error, replacement=replacement
                ):
                    if path != selector:
                        assert selector.read_bytes() == selection
                    elif replacement is None:
                        assert not selector.exists()
                    else:
                        assert selector.read_bytes() == replacement
                    assert not (selector.parent / "wal").exists()
                assert selector.read_bytes() == selection

        expected = 2 + len(scheduled_receipts)
        recovered = cold_open_data_majority(
            restarted, (local, cold_peer), read_path, expected
        )
        if scheduled:
            (selector,) = selectors(local)
            generation = selector.read_bytes()
            snapshot_dir = selector.parent / f"quepaxa-wal-{generation[4:20].hex()}"
            receipt_bytes, original_bytes = snapshot_receipt_bytes(
                snapshot_dir / "quepaxa-compaction-snapshot.v1"
            )
            journal_dir = selector.parent if generation[:4] == b"QWG1" else snapshot_dir
            cursor_path = journal_dir / "quepaxa-applied.v1"
            assert cursor_path.read_bytes()[:4] in (b"QPC6", b"QPC7"), cursor_path
            archive_cut = int.from_bytes(generation[60:68], "little")
            if windowed:
                assert archive_cut >= windowed_applied, (archive_cut, windowed_applied)
            journal_bytes = (journal_dir / "quepaxa-results.v2").stat().st_size
            assert (
                journal_bytes
                == (quepaxa_applied_index(cursor_path) - archive_cut) * 128
            )
            archive = journal_dir / "quepaxa-results-prefix.v1"
            archive_bytes = compact_receipt_archive_bytes(archive, archive_cut)
            assert not (selector.parent / "quepaxa-results.v2").exists()
            print(
                json.dumps(
                    {
                        "phase": "receipt_prefix",
                        "receipt_bytes": receipt_bytes,
                        "legacy_receipt_bytes": original_bytes,
                        "local_journal_bytes": journal_bytes,
                        "local_archive_bytes": archive_bytes,
                    }
                ),
                flush=True,
            )
        status, body = json_request(
            recovered[local]["api_url"] + batch_path, "POST", increment, headers=headers
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        for identity, result in scheduled_receipts:
            verify_identified_receipt(
                recovered[local]["api_url"] + batch_path,
                increment,
                identity,
                result,
                receipt_retries,
            )
        if scheduled:
            print(f"Scheduled receipt retries: {dict(receipt_retries)}", flush=True)
        for voter in (local, cold_peer):
            assert_mixed_document(
                recovered[voter]["api_url"], "first", expected, False, cold=True
            )
            if scheduled:
                assert_mixed_document(
                    recovered[voter]["api_url"], unkeyed_counter, 2, False, cold=True
                )
        if windowed:
            for voter in (local, cold_peer):
                api = recovered[voter]["api_url"]
                status, body = json_request(
                    api + batch_path,
                    "POST",
                    windowed_command,
                    headers=windowed_identity,
                )
                assert status == 201 and json.loads(body) == windowed_receipt, (
                    status,
                    body,
                    windowed_receipt,
                )
                changed = increment_cutover_counter(windowed_counter)
                changed["transforms"][0]["operations"][0]["value"] = 2
                status, body = json_request(
                    api + batch_path, "POST", changed, headers=windowed_identity
                )
                assert status == 409, (status, body)
                assert_mixed_document(api, windowed_counter, 2, False, cold=True)
            with archive.open("rb") as file:
                magic = file.read(4)
            assert magic == b"QRA4", (archive, magic)
            legacy_archive_bytes = (
                100 + archive_cut * 36 + ((archive_cut + 15) // 16) * 74
            )
            assert archive_bytes < legacy_archive_bytes, (
                archive_bytes,
                legacy_archive_bytes,
            )
        for key, count in counts.items():
            for sequence in range(1, count + 1):
                status, body = json_request(
                    recovered[local]["api_url"] + batch_path,
                    "POST",
                    increment_cutover_counter(key),
                    headers={
                        "Content-Type": "application/json",
                        "Idempotency-Key": f"{group}:{key}-{sequence}",
                    },
                )
                assert status == 201 and json.loads(body)["transformed"] == 1, (
                    key,
                    sequence,
                    status,
                    body,
                )
            for voter in (local, cold_peer):
                assert_mixed_document(recovered[voter]["api_url"], key, count, False)
        for key, document in documents.items():
            status, body = json_request(
                recovered[local]["api_url"]
                + f"/db/v1/tables/placed/documents/{key}?consistency=read_index",
                "GET",
            )
            assert status == 200 and json.loads(body) == document, key

    def assert_voter_replacement(
        snapshot, placed, batch, write_headers, read_path, original_receipt
    ):
        nonlocal node, snapshot_transfer_enabled
        split_after_replacement = voter_replacement == "split"
        outage_replacement = voter_replacement in ("outage", "split")
        cross_shard = voter_replacement == "cross-shard"
        compacted_drain = voter_replacement == "automatic-compacted"
        late_learner = voter_replacement == "late-learner-precopy"
        manual_learner = voter_replacement == "learner-precopy" or late_learner
        live_drain = voter_replacement in (
            "automatic",
            "automatic-compacted",
            "cross-shard",
        )
        automatic_replacement = live_drain or outage_replacement
        bootstrap_compacted = voter_replacement == "bootstrap-compacted"
        cold_retained_join = voter_replacement == "compacted"
        disjoint = voter_replacement == "disjoint-compacted"
        compacted = bootstrap_compacted or voter_replacement in (
            "compacted",
            "repeated-compacted",
            "disjoint-compacted",
        )
        # A transfer-only plaintext donor cannot install a protected
        # snapshot onto a plaintext primary. Stage its own full journal at
        # the seal before it goes offline. The new encrypted voter still
        # has to authenticate and install the compacted package.
        stage_witness = (
            plaintext_predecessors and voter_replacement == "repeated-compacted"
        )
        group = placed[0]["record"]["group_id"]
        predecessor = placed[0]["peer_node_ids"]
        donor, witness, retired = 100, 101, 102
        replacement = 103
        fresh_joiner = 104
        quorum = (donor, replacement)
        replacements = {retired: replacement}
        if bootstrap_compacted or disjoint:
            replacements[witness] = fresh_joiner
        if disjoint:
            replacements[donor] = 105
            quorum = (replacement, fresh_joiner)
        successor = [replacements.get(voter, voter) for voter in predecessor]
        if disjoint:
            assert set(successor).isdisjoint(predecessor)
        table_id = next(
            row["table_id"] for row in snapshot["ranges"] if row["group_id"] == group
        )
        table = next(
            table for table in snapshot["tables"] if table["table_id"] == table_id
        )
        root = cluster.root / f"data-{donor}"
        (checkpoint,) = (
            path
            for path in root.rglob("quepaxa-applied.v1")
            if f"group-{group}" in path.parts
        )
        application = checkpoint_application(checkpoint, group)
        incarnation = snapshot["status"]["metadata_incarnation"]

        def verify_voter(voter, epoch, *, excluded_keyrings=None):
            if not protected_voter(voter):
                replicas = cluster.root / f"data-{voter}" / "data" / "replicas"
                group_root = replicas / f"group-{group}"
                assert (group_root / "table-db").is_dir(), group_root
                assert not (group_root / "table-directory-key.enrolled").exists()
                assert not list(replicas.rglob("directory.key")), replicas
                return {}
            return verify_protected_voter(
                verify_encrypted_replacement,
                cluster.root,
                voter,
                group,
                epoch,
                application,
                incarnation,
                voter_keyrings(voter),
                excluded_keyrings=excluded_keyrings,
            )

        batch_path = "/db/v1/tables/placed/batch"

        receipt_retries = Counter()

        def assert_original_receipt(writer):
            verify_identified_receipt(
                writer + batch_path,
                batch,
                write_headers,
                original_receipt,
                receipt_retries,
            )
            status, body = json_request(
                writer + batch_path,
                "POST",
                {"deletes": ["first"], "sync_level": "write"},
                headers=write_headers,
            )
            assert status == 409 and b"already used" in body, (status, body)

        if plaintext_predecessors:
            original = {store["node_id"]: store for store in snapshot["stores"]}
            for voter in predecessor:
                deadline = time.monotonic() + 35
                while True:
                    status, body = json_request(
                        original[voter]["api_url"] + read_path, "GET"
                    )
                    if status == 200:
                        assert json.loads(body)["count"] == 1, body
                        break
                    assert status in (404, 503) and time.monotonic() < deadline, (
                        voter,
                        status,
                        body,
                    )
                    time.sleep(0.2)
                verify_voter(voter, 1)
            if precompact_plaintext_donor:
                processes[donor].kill()
                processes[donor].wait(timeout=15)
                start_data(donor, compact_group=group)
                original = await_data_restarts(original, (donor,), read_path)
                replica = checkpoint.parent
                selector = replica / "quepaxa-voter-wal.v1"
                deadline = time.monotonic() + 45
                while not selector.is_file() or (replica / "wal").exists():
                    assert processes[donor].poll() is None, logs[donor].read_text()
                    assert time.monotonic() < deadline, logs[donor].read_text()[-2500:]
                    time.sleep(0.2)
                generation = selector.read_bytes()
                assert generation[:4] in (b"QWG1", b"QWG3"), generation
                image = replica / f"quepaxa-wal-{generation[4:20].hex()}"
                snapshot_receipt_bytes(
                    image / "quepaxa-compaction-snapshot.v1", predecessor=True
                )
                assert not (image / "wal" / "wal.protection").exists()
                print(
                    "The plaintext donor pruned its WAL before transfer enrollment",
                    flush=True,
                )
            snapshot_transfer_enabled = True
            for voter in predecessor:
                processes[voter].kill()
                processes[voter].wait(timeout=15)
                start_data(voter)
                original = await_data_restarts(original, (voter,), read_path)
                verify_voter(voter, 1)
                if plaintext_predecessor_data_binary:
                    assert_original_receipt(original[voter]["api_url"])
                    print(
                        f"Upgraded plaintext voter {voter} and verified its original write receipt",
                        flush=True,
                    )
            print(
                "Enabled authenticated transfers one voter at a time on the existing plaintext stores",
                flush=True,
            )

        streamed_counter = "streamed-receipts"
        streamed_count = 264  # More than 64 KiB in the legacy 256-byte layout.
        streamed_receipts = []

        def catalog_snapshot():
            deadline = time.monotonic() + 15
            while True:
                status, body = request(cluster, node, "POST", admin_route, {})
                if status == 200:
                    return json.loads(body)
                assert status in (503, 504) and time.monotonic() < deadline, (
                    status,
                    body,
                )
                time.sleep(0.1)

        def assert_compacted_checkpoint(voter, *, epoch=2):
            (replica,) = (
                path
                for path in (cluster.root / f"data-{voter}").rglob(
                    f"*-quepaxa-epoch-{epoch}"
                )
                if f"group-{group}" in path.parts and path.is_dir()
            )
            return verify_successor_snapshot(
                replica,
                group,
                application,
                protected=verify_encrypted_replacement and protected_voter(voter),
            )

        if initial_roots is None:
            enroll_voters(incarnation, predecessor)
        else:
            # Reopening transfer-only donors cannot authorize a different
            # physical signer. Observe the old grant instead of re-enrolling.
            assert set(predecessor) == initial_roots.keys()
            current = catalog_snapshot()
            assert current["status"]["metadata_incarnation"] == incarnation
            registered = {s["node_id"]: s for s in current["stores"]}
            for voter, identity in initial_roots.items():
                require_registered_root(identity, registered[voter])
                confirm_enrollment(cluster, sorted(cluster.processes), identity)

        def register_data_root(voter):
            # A losing reservation leaves a live registration behind. A
            # new process can reuse the same root but has a fresh reporter
            # and listener. Never send a staging request to its predecessor.
            prior = next(
                (
                    store["reporter_incarnation"]
                    for store in catalog_snapshot()["stores"]
                    if store["node_id"] == voter
                ),
                None,
            )
            start_data(voter)
            deadline = time.monotonic() + 35
            while time.monotonic() < deadline:
                assert processes[voter].poll() is None
                current_view = catalog_snapshot()
                assert current_view["status"]["metadata_incarnation"] == incarnation
                current = {store["node_id"]: store for store in current_view["stores"]}
                store = current.get(voter)
                if (
                    store
                    and store["live"]
                    and store["replica_root_incarnation"]
                    and store["status_generation"]
                    and store["reporter_incarnation"] != prior
                ):
                    enroll_voters(incarnation, (voter,), registered=current)
                    return current
                time.sleep(0.2)
            raise AssertionError(
                f"The replacement store {voter} did not register its physical root"
            )

        tables = ("placed", "relocation_companion")
        if cross_shard:
            donor_uri = next(
                store["api_url"]
                for store in snapshot["stores"]
                if store["node_id"] == donor
            )
            status, body = json_request(
                donor_uri + f"/db/v1/tables/{tables[1]}",
                "POST",
                {"num_shards": 1, "indexes": {}},
            )
            assert status in (200, 201), (status, body)
            companion_id = int(json.loads(body)["table_id"])
            deadline = time.monotonic() + 35
            while True:
                current = catalog_snapshot()
                row = next(
                    (
                        row
                        for row in current["ranges"]
                        if row["table_id"] == companion_id
                    ),
                    None,
                )
                if row is not None:
                    marker = f"quepaxa-data-admitted-{row['group_id']}"
                    if all(
                        any((cluster.root / f"data-{voter}").rglob(marker))
                        for voter in predecessor
                    ):
                        break
                assert time.monotonic() < deadline, (
                    companion_id,
                    current["ranges"],
                    current["placement_intents"],
                )
                time.sleep(0.2)
            companion_group = row["group_id"]
            assert companion_group != group
            companion_intents = [
                intent
                for intent in current["placement_intents"]
                if intent["record"]["group_id"] == companion_group
            ]
            assert {
                intent["record"]["local_node_id"] for intent in companion_intents
            } == set(predecessor), companion_intents
            roster = companion_intents[0]["peer_node_ids"]
            assert all(
                intent["peer_node_ids"] == roster for intent in companion_intents
            )
            companion_successor = [
                replacement if voter == retired else voter for voter in roster
            ]
            status, body = json_request(
                donor_uri + f"/db/v1/tables/{tables[1]}/batch",
                "POST",
                batch,
            )
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )

        stores = register_data_root(replacement)
        if disjoint:
            for voter in successor:
                if voter != replacement:
                    stores = register_data_root(voter)
        if compacted_drain:
            for sequence in range(16):
                status, body = json_request(
                    stores[donor]["api_url"] + batch_path,
                    "POST",
                    {
                        "sync_level": "write",
                        "inserts": {
                            f"before-compaction-{sequence}": {"count": sequence}
                        },
                    },
                    headers={
                        "Idempotency-Key": f"{group}:before-compaction-{sequence}"
                    },
                )
                assert status == 201 and json.loads(body)["inserted"] == 1, (
                    status,
                    body,
                )
            for voter in predecessor:
                processes[voter].kill()
                processes[voter].wait(timeout=15)
                start_data(voter, compact_group=group)
                stores = await_data_restarts(stores, (voter,), read_path)
                deadline = time.monotonic() + 60
                while (
                    f"QuePaxa compaction reopened group_id={group} cutover_ms="
                    not in logs[voter].read_text()
                ):
                    assert (
                        processes[voter].poll() is None and time.monotonic() < deadline
                    ), logs[voter].read_text()
                    time.sleep(0.1)
            print(
                "Every predecessor voter compacted its WAL before the drain",
                flush=True,
            )
        if bootstrap_compacted:
            stores = register_data_root(fresh_joiner)
            predecessor_api = stores[donor]["api_url"]
            status, body = json_request(
                predecessor_api + batch_path,
                "POST",
                {"sync_level": "write", "inserts": {streamed_counter: {"count": 0}}},
            )
            assert status == 201, (status, body)
            for step in range(streamed_count):
                headers = {"Idempotency-Key": f"{group}:snapshot-prefix-{step}"}
                status, body = json_request(
                    predecessor_api + batch_path,
                    "POST",
                    increment_cutover_counter(streamed_counter),
                    headers=headers,
                )
                assert status == 201 and json.loads(body)["transformed"] == 1, (
                    step,
                    status,
                    body,
                )
                streamed_receipts.append((headers, json.loads(body)))

        def physical_root(voter):
            return successor_root(stores[voter])

        plan = {
            "metadata_group": snapshot["status"]["metadata_group_id"],
            "metadata_incarnation": snapshot["status"]["metadata_incarnation"],
            "table_id": table["table_id"],
            "group": group,
            "application": application,
            "predecessor_epoch": 1,
            "predecessor": [physical_root(i) for i in predecessor],
            "successor": [physical_root(i) for i in successor],
        }

        def work_placement(voter, version):
            return {
                "metadata_group": plan["metadata_group"],
                "metadata_incarnation": plan["metadata_incarnation"],
                "table_id": table_id,
                "node": voter,
                "placement_version": version,
            }

        def decode_work_token(payload):
            encoded = json.loads(payload)
            token = encoded.encode() if isinstance(encoded, str) else bytes(encoded)
            assert len(token) == 104 and int.from_bytes(token[:8], "big") == group
            assert int.from_bytes(token[8:16], "big") == application
            return token

        previous_work = None
        if split_after_replacement or disjoint:
            deadline = time.monotonic() + 25
            while previous_work is None and time.monotonic() < deadline:
                for intent in placed:
                    record = intent["record"]
                    voter = record["local_node_id"]
                    query = work_placement(voter, record["metadata_version"])
                    status, payload = json_request(
                        stores[voter]["api_url"]
                        + f"/internal/v1/groups/{group}/quepaxa/work-owner",
                        "POST",
                        query,
                        headers={
                            "Content-Type": "application/json",
                            "X-Antfly-Trusted-Principal": service_token(
                                cluster.credentials
                            ),
                        },
                        timeout=4,
                    )
                    if status in (503, 504):
                        continue
                    assert status == 200, (status, payload)
                    token = decode_work_token(payload)
                    assert int.from_bytes(token[48:56], "big") == 1
                    assert int.from_bytes(token[56:64], "big") == voter
                    previous_work = {"placement": query, "token": list(token)}
                    break
                if previous_work is None:
                    time.sleep(0.2)
            assert previous_work is not None, (
                "Could not capture the predecessor's work assignment"
            )

        def catalog_repair_plan(retiring_voter, expected):
            shutdown = f"/internal/v1/nodes/{retiring_voter}/shutdown"
            status, body = request(cluster, node, "PUT", shutdown, {"type": "remove"})
            assert status == 202, (status, body)
            status, body = request(cluster, node, "GET", shutdown)
            assert status == 200, (status, body)
            shutdown_status = json.loads(body)
            assert group in shutdown_status["pending_groups"], shutdown_status
            assert not shutdown_status["safe_to_terminate"], shutdown_status
            observed = catalog_call(
                cluster, node, {"quepaxa_replacement_candidate": group}
            )
            assert observed == expected, (observed, expected)
            return observed

        if voter_replacement in ("repeated", "coordinator", "repeated-compacted"):
            plan = catalog_repair_plan(retired, plan)
        approved = None
        if not automatic_replacement:
            approved = catalog_call(cluster, node, {"reserve_quepaxa_successor": plan})
            print(
                "Reserved the exact replacement roster and physical roots", flush=True
            )

        def control(voter, action, *, approval=approved, **options):
            return successor_control(
                cluster,
                stores,
                group,
                "placed",
                voter,
                action,
                approval=approval,
                **options,
            )

        def activate_replacement(ready, receipts):
            if verifiers is not None:
                check_replacement_signers(receipts, verifiers)
            activate_successor(cluster, node, ready, receipts)

        def assert_roster(voters):
            intents = catalog_snapshot()["placement_intents"]
            expected = {group: voters}
            if cross_shard:
                expected[companion_group] = companion_successor
            assert {intent["record"]["group_id"] for intent in intents} == set(expected)
            for target, roster in expected.items():
                placements = [
                    intent
                    for intent in intents
                    if intent["record"]["group_id"] == target
                ]
                assert {
                    intent["record"]["local_node_id"] for intent in placements
                } == set(roster), (target, placements, roster)
                assert all(
                    intent["peer_node_ids"] == roster for intent in placements
                ), (target, placements, roster)
                assert all(
                    intent["record"]["metadata_version"] > 1 for intent in placements
                )

        def await_activation(metadata_voter, shard=group, *, epoch=1):
            query = {
                "quepaxa_successor_ready_cut": {
                    "group": shard,
                    "predecessor_epoch": epoch,
                    "active": True,
                }
            }
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                active = catalog_call(cluster, metadata_voter, query, retryable=True)
                if active is not None:
                    return active
                time.sleep(0.2)
            raise AssertionError("The replacement worker did not activate the cut")

        @contextmanager
        def paused_voters(voters):
            with ExitStack() as resume:
                for voter in voters:
                    process = processes[voter]
                    process.send_signal(signal.SIGSTOP)
                    resume.callback(process.send_signal, signal.SIGCONT)
                yield

        def require_refused_seal(unavailable):
            # A current predecessor quorum alone cannot justify an irreversible
            # seal. Stale liveness records for spares must not count as support.
            with paused_voters(unavailable):
                refusal = control(donor, {"seal": {}}, expected_status=503)
                assert refusal == b"SuccessorPlanQuorumUnavailable", refusal

        if not automatic_replacement:
            control(donor, {"seal": {}}, grant=False, expected_status=403)
        if disjoint:
            check = {"check_destination": {"node_id": replacement}}
            control(replacement, check, grant=False, expected_status=403)
            control(fresh_joiner, check, expected_status=409)
            different_plan = list(approved["digest"])
            different_plan[0] ^= 1
            control(
                replacement,
                check,
                approval={"digest": different_plan},
                expected_status=409,
            )
            destination = control(replacement, check)
            assert destination["member"] == physical_root(replacement), destination
            assert destination["plan_digest"] == approved["digest"], destination
            assert destination["decoder_version"] > 0, destination
            require_refused_seal(quorum)
            status, body = json_request(
                stores[donor]["api_url"] + batch_path,
                "POST",
                {
                    "sync_level": "write",
                    "inserts": {"after-refused-seal": {"count": 17}},
                },
            )
            assert status == 201 and json.loads(body)["inserted"] == 1, (status, body)
            print(
                "An unavailable successor majority left the predecessor writable",
                flush=True,
            )
        if verify_encrypted_replacement and compacted:
            prepare_snapshot = {"prepare_protected_compaction": {}}
            control(donor, prepare_snapshot, grant=False, expected_status=403)
            with paused_voters((retired,)):
                status = control(donor, prepare_snapshot, expected_status=426)
                assert status == b"ApplicationDecoderUnavailable", status
            activated = control(donor, prepare_snapshot, wait_for_decoder=True)
            assert activated["applied_index"] > 1, activated
            print(
                "Activated protected compaction with all predecessor voters before draining",
                flush=True,
            )
        if manual_learner:
            # Move the identified write below the snapshot cut. Its retry
            # fingerprint must survive in the compacted prefix, even if the
            # donor still retains the command at the cut itself.
            status, body = json_request(
                stores[donor]["api_url"] + batch_path,
                "POST",
                {
                    "sync_level": "write",
                    "inserts": {"before-learner-copy": {"count": 15}},
                },
            )
            assert status == 201 and json.loads(body)["inserted"] == 1, (status, body)
            learner_batch = increment_cutover_counter("before-learner-copy")
            learner_headers = {"Idempotency-Key": f"{group}:before-learner-copy"}
            status, body = json_request(
                stores[donor]["api_url"] + batch_path,
                "POST",
                learner_batch,
                headers=learner_headers,
            )
            assert status == 201 and json.loads(body)["transformed"] == 1, (
                status,
                body,
            )
            learner_receipt = json.loads(body)
            prepared = control(donor, {"prepare_learner": {}})
            learner_index = prepared["index"]
            assert learner_index > 0
            copy = {"copy_learner": {"donor_node": donor, "index": learner_index}}
            control(replacement, copy, grant=False, expected_status=403)
            control(witness, copy, expected_status=409)
            assert control(replacement, copy) == prepared
            learner_home = cluster.root / f"data-{replacement}"
            (learner_copy,) = learner_home.rglob("*-learner-*.snapshot")
            assert not list(learner_home.rglob("*-quepaxa-epoch-2"))
            donor_home = cluster.root / f"data-{donor}"
            (donor_copy,) = donor_home.rglob("quepaxa-learner-source.v1")
            for voter in (donor, replacement):
                processes[voter].kill()
                processes[voter].wait(timeout=15)
            partial = donor_copy.with_name(donor_copy.name + ".partial")
            partial.write_bytes(b"interrupted learner snapshot")
            for voter in (donor, replacement):
                start_data(voter)
            stores = await_data_restarts(stores, (donor, replacement), read_path)
            deadline = time.monotonic() + 15
            while donor_copy.exists() or partial.exists():
                assert (
                    processes[donor].poll() is None and time.monotonic() < deadline
                ), (
                    donor_copy,
                    partial,
                )
                time.sleep(0.1)
            assert learner_copy.is_file(), learner_copy
            print(
                "Cold start reclaimed the donor's learner snapshot and retained the downloaded checkpoint",
                flush=True,
            )
            status, body = json_request(
                stores[donor]["api_url"] + batch_path,
                "POST",
                {
                    "sync_level": "write",
                    "inserts": {"after-learner-copy": {"count": 17}},
                },
                headers={"Idempotency-Key": f"{group}:after-learner-copy"},
            )
            assert status == 201 and json.loads(body)["inserted"] == 1, (status, body)
        lookup = {"quepaxa_successor_plan": {"group": group, "predecessor_epoch": 1}}
        if outage_replacement:
            voter = processes[retired]
            voter.send_signal(signal.SIGSTOP)
            try:
                time.sleep(2.5)
                assert catalog_call(cluster, node, lookup) is None
            finally:
                voter.send_signal(signal.SIGCONT)
            time.sleep(2)
            assert catalog_call(cluster, node, lookup) is None
            print(
                "A brief loss of reachability left the original configuration intact",
                flush=True,
            )
        retired_node = f"/internal/v1/nodes/{retired}"
        relocation_counts = {}
        relocation_transactions = []
        relocation_read_set = []

        @contextmanager
        def begin_live_drain(voter, learner=None):
            path = f"/internal/v1/nodes/{voter}/shutdown"
            with paused_voters((learner,) if learner is not None else ()):
                status, body = request(cluster, node, "PUT", path, {"type": "remove"})
                assert status == 202, (status, body)
                yield

        def await_live_cutover(epoch=1):
            first = await_activation(node, epoch=epoch)
            if cross_shard:
                await_activation(node, companion_group, epoch=epoch)
            return first

        def request_live_drain():
            with begin_live_drain(retired):
                pass
            return await_live_cutover()

        def await_drain_completion(voter):
            path = f"/internal/v1/nodes/{voter}/shutdown"
            deadline = time.monotonic() + 60
            progress = None
            while time.monotonic() < deadline:
                assert processes[voter].poll() is None
                status, body = request(cluster, node, "GET", path)
                assert status == 200, (status, body)
                progress = json.loads(body)
                if progress["safe_to_terminate"]:
                    assert progress["phase"] == "complete", progress
                    assert not progress["pending_groups"], progress
                    return
                time.sleep(0.2)
            raise AssertionError(
                f"Drained node never became safe to terminate: {progress}"
            )

        def finalize_drain(voter):
            path = f"/internal/v1/nodes/{voter}"
            processes[voter].terminate()
            processes[voter].wait(timeout=15)
            status, body = request(cluster, node, "DELETE", path)
            assert status == 202, (status, body)
            status, body = request(cluster, node, "GET", path + "/shutdown")
            assert status == 200, (status, body)
            progress = json.loads(body)
            assert progress["phase"] == "not_found" and progress["safe_to_terminate"], (
                progress
            )

        if live_drain:
            # A live retirement may reclaim the original WAL immediately
            # after publishing its sealed archive. Authenticate it first.
            if verify_encrypted_replacement:
                predecessor_envelopes = verify_voter(retired, 1)
            status, body = request(cluster, node, "DELETE", retired_node)
            assert status == 409 and body == b"node is not ready to finalize", (
                status,
                body,
            )

            if compacted_drain:
                ready = request_live_drain()
            elif cross_shard:
                ready, relocation_transactions, relocation_read_set = (
                    exercise_cross_shard_relocation(
                        stores[donor]["api_url"],
                        stores[witness]["api_url"],
                        tables,
                        begin_live_drain(retired, replacement),
                        await_live_cutover,
                    )
                )
            else:
                ready, relocation_counts = exercise_public_cutover_traffic(
                    group,
                    stores[donor]["api_url"],
                    stores[witness]["api_url"],
                    request_live_drain,
                )
        else:
            offline = witness if cold_retained_join else retired
            processes[offline].kill()
            processes[offline].wait(timeout=15)
            if verify_encrypted_replacement:
                predecessor_envelopes = verify_voter(retired, 1)
            if automatic_replacement:
                ready = await_activation(node)
        if automatic_replacement:
            reserved = catalog_call(cluster, node, lookup)
            assert reserved == plan, (reserved, plan)
            print(
                "The worker reserved and activated the replacement without replacement control requests",
                flush=True,
            )
        else:
            if cold_retained_join:
                # The old majority still includes a retiring voter. Once
                # the retained witness stops, the fresh root is essential.
                require_refused_seal((replacement,))
            # A disjoint quorum can seal with the late joiner offline.
            with paused_voters(set(successor) - set(quorum) if disjoint else ()):
                ready = control(donor, {"seal": {}}, wait_for_decoder=True)
            assert ready == control(donor, {"seal": {}}, wait_for_decoder=True)
            seal_peer = retired if cold_retained_join else witness
            assert ready == control(seal_peer, {"seal": {}}, wait_for_decoder=True)
            print(
                "Sealed the predecessor while the late retained voter was offline"
                if cold_retained_join
                else "Sealed the predecessor with the retiring voter offline",
                flush=True,
            )
        if voter_replacement == "coordinator":

            def await_owner(nodes, after=0):
                deadline = time.monotonic() + 45
                while time.monotonic() < deadline:
                    for voter in nodes:
                        marker = (
                            f"QuePaxa metadata work assigned node={voter} generation="
                        )
                        for line in cluster.logs[voter].read_text().splitlines():
                            if marker not in line:
                                continue
                            generation = int(line.partition(marker)[2].split()[0])
                            if generation > after:
                                return voter, generation
                    time.sleep(0.2)
                raise AssertionError("No metadata replacement worker took ownership")

            voters = (1, 2, 3)
            former, generation = await_owner(voters)
            for voter in voters:
                cluster.stop(voter)
            elected = tuple(voter for voter in voters if voter != former)
            for voter in elected:
                start_catalog_voter(
                    cluster,
                    voter,
                    "quepaxa",
                    "recover",
                    "quepaxa",
                    reconcile_successors=True,
                )
            await_ready(cluster, elected)
            successor_owner, _ = await_owner(elected, generation)
            node = successor_owner

            observed = await_activation(successor_owner)
            assert observed == ready, (observed, ready)
            print(
                "The new metadata owner activated the sealed cut while its predecessor stayed offline",
                flush=True,
            )
        elif not automatic_replacement:
            stage = {"stage": {"donor_node": donor, "cut": ready["cut"]}}
            if voter_replacement == "root-loss":
                # An enrolled root can be replaced only after its first
                # signed boot has bound it to the current reporter.
                started = time.monotonic()
                deadline = started + 45
                while True:
                    observation = catalog_call(
                        cluster,
                        node,
                        {"sql_relation_boot_read": {"node": witness}},
                        retryable=True,
                    )
                    if (
                        observation
                        and observation.get("registration_current")
                        and observation.get("record")
                    ):
                        assert (
                            observation["record"]["identity"]["root_incarnation"]
                            == stores[witness]["replica_root_incarnation"]
                        )
                        break
                    assert time.monotonic() < deadline, (witness, observation)
                    time.sleep(0.2)
                print(
                    f"Verified signed boot before root loss after {time.monotonic() - started:.3f}s",
                    flush=True,
                )
                processes[witness].kill()
                processes[witness].wait(timeout=15)
                old_store = stores[witness]
                # Replacement requires an administrative proof signed by the
                # new physical root. Keep the original disk untouched.
                successor_identity = enroll_store_roots(
                    cluster,
                    store_root_cli
                    or verify_encrypted_replacement
                    or Path(binary).with_name("antfly"),
                    incarnation,
                    {witness: cluster.root / f"replacement-{witness}"},
                    (node,),
                    replaces={witness: old_store["replica_root_incarnation"]},
                )[witness]
                changed_store = old_store | {
                    "reporter_incarnation": old_store["reporter_incarnation"]
                    ^ (1 << 63)
                    or 1,
                    "replica_root_incarnation": successor_identity["root_incarnation"],
                    "replica_root_public_key": successor_identity["public_key"],
                    "status_generation": 1,
                    "group_statuses": [],
                    "runtime_statuses": [],
                }
                # Model a changed registry entry through the signed store
                # control. A blank process cannot reuse this enrolled ID.
                status, body = request(
                    cluster, node, "POST", "/internal/v1/nodes", changed_store
                )
                assert status == 202, (status, body)
                current = next(
                    store
                    for store in catalog_snapshot()["stores"]
                    if store["node_id"] == witness
                )
                assert (
                    current["replica_root_incarnation"]
                    == changed_store["replica_root_incarnation"]
                )
            if disjoint:
                receipts = [
                    control(
                        voter, {"stage": {**stage["stage"], "compacted_history": True}}
                    )
                    for voter in quorum
                ]
                for voter in quorum:
                    assert_compacted_checkpoint(voter)
                print(
                    "Staged a compacted quorum on a completely disjoint successor roster",
                    flush=True,
                )
            elif compacted:
                receipts = [
                    control(donor, stage),
                    control(
                        replacement,
                        {"stage": {**stage["stage"], "compacted_history": True}},
                    ),
                ]
                assert_compacted_checkpoint(replacement)
                print(
                    "Staged a replacement with a native snapshot and compacted consensus history",
                    flush=True,
                )
            elif late_learner:
                receipts = [control(voter, stage) for voter in (donor, witness)]
                processes[replacement].kill()
                processes[replacement].wait(timeout=15)
                assert not list(learner_home.rglob("*-quepaxa-epoch-2"))
            elif manual_learner:
                receipts = [
                    control(donor, stage),
                    control(
                        replacement,
                        {"stage": {**stage["stage"], "donor_node": witness}},
                    ),
                ]
            else:
                receipts = [control(voter, stage) for voter in quorum]
            staged_voters = (donor, witness) if late_learner else quorum
            if stage_witness:
                witness_stage = {"stage": {**stage["stage"], "donor_node": witness}}
                witness_receipt = control(witness, witness_stage)
                assert control(witness, witness_stage) == witness_receipt
                receipts.append(witness_receipt)
                staged_voters = (*staged_voters, witness)
            assert [receipt["node_id"] for receipt in receipts] == list(staged_voters)
            retry_stage = (
                {"stage": {**stage["stage"], "compacted_history": True}}
                if disjoint
                else stage
            )
            assert receipts[0] == control(quorum[0], retry_stage)
            assert {
                intent["record"]["local_node_id"]
                for intent in catalog_snapshot()["placement_intents"]
            } == set(predecessor)
            if voter_replacement == "single":
                # The witness is still in the reserved roster, but the other
                # two physical roots have already staged the sealed cut.
                witness_shutdown = f"/internal/v1/nodes/{witness}/shutdown"
                status, body = request(
                    cluster, node, "PUT", witness_shutdown, {"type": "remove"}
                )
                assert status == 202, (status, body)
                status, body = request(cluster, node, "GET", witness_shutdown)
                assert status == 200 and group in json.loads(body)["pending_groups"], (
                    status,
                    body,
                )
            if not cold_retained_join and not late_learner:
                processes[witness].kill()
                processes[witness].wait(timeout=15)
                if manual_learner:
                    (old_root,) = (
                        path
                        for path in (cluster.root / f"data-{witness}").rglob(
                            f"node-{witness}"
                        )
                        if f"group-{group}" in path.parts and path.is_dir()
                    )
                    old_cursor = (
                        selected_checkpoint_dir(old_root) / "quepaxa-applied.v1"
                    )
                    assert quepaxa_applied_index(old_cursor) > learner_index, old_cursor
            if bootstrap_compacted or disjoint:
                unstaged = next(voter for voter in successor if voter not in quorum)
                processes[unstaged].kill()
                processes[unstaged].wait(timeout=15)
            activate_replacement(ready, receipts)
            if voter_replacement == "root-loss":
                assert (
                    catalog_call(
                        cluster,
                        node,
                        {
                            "quepaxa_replica_admission": {
                                "group_id": group,
                                "node_id": witness,
                                "store_id": stores[witness]["store_id"],
                            }
                        },
                    )
                    is None
                )
                print(
                    "Activated the original sealed roster while fencing the replacement physical root",
                    flush=True,
                )
            if voter_replacement == "single":
                status, body = request(cluster, node, "DELETE", witness_shutdown)
                assert status == 202, (status, body)
                print("Activated the sealed cut while a successor voter was draining")
        if not automatic_replacement and voter_replacement != "coordinator":
            assert (
                catalog_call(cluster, node, {"activate_quepaxa_successor": ready})
                == ready
            )
        assert_roster(successor)
        if live_drain:
            await_drain_completion(retired)
            previous_placement = next(
                intent["record"]
                for intent in placed
                if intent["record"]["local_node_id"] == retired
            )
            status, body = json_request(
                stores[retired]["api_url"]
                + f"/internal/v1/groups/{group}/quepaxa/work-owner",
                "POST",
                {
                    "metadata_group": plan["metadata_group"],
                    "metadata_incarnation": plan["metadata_incarnation"],
                    "table_id": table["table_id"],
                    "node": retired,
                    "placement_version": previous_placement["metadata_version"],
                },
                headers={
                    "X-Antfly-Trusted-Principal": service_token(cluster.credentials)
                },
            )
            assert status == 503 and body == b"shard work owner unavailable", (
                status,
                body,
            )
            if compacted_drain:
                # The public listener is still running, but this store has
                # relinquished its local shard. Retry the exact original
                # command and check that a changed body conflicts there too.
                assert_original_receipt(stores[retired]["api_url"])
                retired_url = stores[retired]["api_url"] + batch_path
                status, body = json_request(
                    retired_url,
                    "POST",
                    {
                        "inserts": {"through-retiring-voter": {"count": 1}},
                        "sync_level": "write",
                    },
                )
                assert status == 201 and json.loads(body)["inserted"] == 1, (
                    status,
                    body,
                )
                print(
                    "The retiring listener forwarded public writes to the successor",
                    flush=True,
                )
                # The original insert is durable. Once every successor is
                # offline, the same listener can prove non-delivery of a
                # retry, but cannot disprove the original commit.
                for voter in successor:
                    processes[voter].kill()
                    processes[voter].wait(timeout=15)
                status, body = json_request(
                    retired_url, "POST", batch, headers=write_headers
                )
                assert status == 409, (status, body)
                problem = json.loads(body)
                assert unknown_batch_conflict(status, body, identified=True), problem
                assert "same Idempotency-Key" in problem["message"], problem
                print(
                    "The retired listener preserved the unknown receipt across total successor loss",
                    flush=True,
                )
            finalize_drain(retired)
            if verify_encrypted_replacement and protected_voter(retired):
                archive = verify_archive(
                    retired, group, 1, application, incarnation, ready["cut"]
                )
                assert next(iter(archive.values()))["store_id"] not in {
                    entry["store_id"] for entry in predecessor_envelopes.values()
                }
                predecessor_envelopes.update(archive)
            print(
                "Drained the live voter, refused its old work request, and finalized removal",
                flush=True,
            )
        print(
            "Activated the disjoint replacement with a fresh quorum staged"
            if disjoint
            else "Activated the replacement while the pre-copied learner was offline"
            if late_learner
            else "Activated the replacement with a retained and a fresh voter staged",
            flush=True,
        )

        metadata_quorum = (
            tuple(sorted(cluster.processes))
            if voter_replacement == "coordinator"
            else (node, next(voter for voter in (1, 2, 3) if voter != node))
        )

        def cold_open_catalog(*, enable_splits=False, repair_placements=False):
            for voter in tuple(cluster.processes):
                cluster.stop(voter)
            for voter in metadata_quorum:
                start_catalog_voter(
                    cluster,
                    voter,
                    "quepaxa",
                    "recover",
                    "quepaxa",
                    automatic_split_bytes=32 * 1024 if enable_splits else None,
                    repair_placements=repair_placements,
                )
            await_ready(cluster, metadata_quorum)

        cold_open_catalog()
        assert (
            catalog_call(
                cluster,
                node,
                {
                    "quepaxa_successor_ready_cut": {
                        "group": group,
                        "predecessor_epoch": 1,
                        "active": True,
                    }
                },
            )
            == ready
        )
        if live_drain:
            recovered = catalog_snapshot()
            for kind in ("nodes", "stores"):
                assert all(
                    record["node_id"] != retired for record in recovered[kind]
                ), (
                    kind,
                    retired,
                )
            assert_roster(successor)
        print(
            "Recovered the active successor placement on a cold metadata quorum",
            flush=True,
        )

        restarted = cold_open_data_majority(
            stores, quorum, read_path, keep=(donor,) if disjoint else ()
        )
        if disjoint:
            for voter in quorum:
                status, body = json_request(
                    restarted[voter]["api_url"]
                    + "/db/v1/tables/placed/documents/after-refused-seal?consistency=read_index",
                    "GET",
                )
                assert status == 200 and json.loads(body) == {"count": 17}, (
                    voter,
                    status,
                    body,
                )
        if verify_encrypted_replacement:
            donor_envelopes = verify_voter(donor, 2)
            replacement_envelopes = verify_voter(
                replacement,
                2,
                excluded_keyrings=voter_keyrings(retired)
                if protected_voter(retired)
                else None,
            )
            assert {
                record["wrapping_key_id"] for record in donor_envelopes.values()
            }.isdisjoint(
                record["wrapping_key_id"] for record in replacement_envelopes.values()
            )
            recovered_envelopes = donor_envelopes | replacement_envelopes
            store_ids = {record["store_id"] for record in recovered_envelopes.values()}
            assert (
                len(store_ids)
                == len(recovered_envelopes)
                == VOTER_ENVELOPE_COUNT * (1 if plaintext_predecessors else 2)
            )
            assert store_ids.isdisjoint(
                record["store_id"] for record in predecessor_envelopes.values()
            )
        fresh = restarted[replacement]["api_url"]
        if compacted_drain:
            for voter in quorum:
                assert_mixed_document(
                    restarted[voter]["api_url"],
                    "through-retiring-voter",
                    1,
                    indexed=False,
                    cold=True,
                )
        if late_learner:
            # A forwarded strong read can succeed while the learner installs
            # the prefix. Wait for its own mount before inspecting its cursor.
            deadline = time.monotonic() + 35
            while time.monotonic() < deadline:
                if any(
                    marker.parent.name.endswith("-quepaxa-epoch-2")
                    and f"group-{group}" in marker.parts
                    for marker in learner_home.rglob("quepaxa-serving.v1")
                ):
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("The late learner never published its local mount")
        if compacted_drain or manual_learner:
            assert_compacted_checkpoint(replacement)
            adopted = (
                f"QuePaxa successor adopted learner checkpoint group_id={group} index="
            )
            learner_cuts = [
                int(line.partition(adopted)[2])
                for line in logs[replacement].read_text().splitlines()
                if adopted in line
            ]
            assert learner_cuts and all(
                index < ready["cut"]["index"] for index in learner_cuts
            ), learner_cuts
            if manual_learner:
                assert learner_cuts == [learner_index], learner_cuts
                status, body = json_request(
                    fresh + batch_path, "POST", learner_batch, headers=learner_headers
                )
                assert status == 201 and json.loads(body) == learner_receipt, (
                    status,
                    body,
                )
                changed = increment_cutover_counter("before-learner-copy")
                changed["transforms"][0]["operations"][0]["value"] = 2
                status, body = json_request(
                    fresh + batch_path, "POST", changed, headers=learner_headers
                )
                assert status == 409 and b"already used" in body, (status, body)
                assert_mixed_document(
                    fresh, "before-learner-copy", 16, indexed=False, cold=True
                )
                assert_mixed_document(
                    fresh, "after-learner-copy", 17, indexed=False, cold=True
                )
            else:
                assert_mixed_document(
                    fresh, "before-compaction-15", 15, indexed=False, cold=True
                )
        if relocation_counts:
            for voter in quorum:
                for key, count in relocation_counts.items():
                    assert_mixed_document(
                        restarted[voter]["api_url"],
                        key,
                        count,
                        indexed=False,
                        cold=True,
                    )
            print("Both cold voters recovered every acknowledged increment", flush=True)
        if relocation_transactions:
            visible = [
                verify_relocated_transactions(
                    restarted[voter]["api_url"], tables, relocation_transactions
                )
                for voter in quorum
            ]
            assert visible[0] == visible[1], visible
            print(
                "Both cold voters verified atomic outcomes across the relocated shards",
                flush=True,
            )
            # With just one data voter, the stateless read set cannot reach a
            # quorum. Confirm that ingress reports definite nonadmission and
            # that neither proposed row exists after restoring the quorum.
            processes[replacement].kill()
            processes[replacement].wait(timeout=15)
            probe_key = "relocation-preflight-minority"
            probe_document = {"count": 17}
            try:
                outcome = submit_relocation_transaction(
                    restarted[donor]["api_url"],
                    tables,
                    relocation_read_set,
                    probe_key,
                    probe_document,
                    require_preflight_proof=True,
                )
                assert outcome == "not_proposed", outcome
            finally:
                start_data(replacement)
            restarted = await_data_restarts(restarted, (replacement,), read_path)
            fresh = restarted[replacement]["api_url"]
            for voter in quorum:
                verify_relocated_transactions(
                    restarted[voter]["api_url"],
                    tables,
                    [(probe_key, probe_document, outcome, None)],
                )
            print(
                "The isolated voter proved stateless preflight nonadmission",
                flush=True,
            )
            # The read versions were captured on the original placement.
            # The cold successor must validate both and commit a new mutation.
            # Advance only the companion's version to isolate its stale check.
            commit_uri = fresh + "/db/v1/transactions/commit"
            status, body = json_request(
                commit_uri,
                "POST",
                {
                    "sync_level": "write",
                    "read_set": relocation_read_set,
                    "tables": {
                        tables[0]: {"inserts": {"after-cold-cutover": {"count": 2}}},
                        tables[1]: {"inserts": {"first": {"count": 2}}},
                    },
                },
                timeout=35,
            )
            assert status == 200 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )
            stale_key = "after-cold-cutover-stale"
            rejected = {"count": 3}
            status, body = json_request(
                commit_uri,
                "POST",
                {
                    "sync_level": "write",
                    "read_set": relocation_read_set,
                    "tables": {
                        table: {"inserts": {stale_key: rejected}} for table in tables
                    },
                },
                timeout=35,
            )
            assert status == 409 and json.loads(body)["status"] == "aborted", (
                status,
                body,
            )
            conflict = json.loads(body)["conflict"]
            assert (conflict["kind"], conflict["table"], conflict["key"]) == (
                "version_conflict",
                tables[1],
                "first",
            ), conflict
            for voter in quorum:
                api = restarted[voter]["api_url"]
                for table, key in zip(
                    tables, ("after-cold-cutover", "first"), strict=True
                ):
                    status, body = json_request(
                        api
                        + f"/db/v1/tables/{table}/documents/{key}?consistency=read_index",
                        "GET",
                    )
                    assert status == 200 and json.loads(body) == {"count": 2}, (
                        voter,
                        table,
                        status,
                        body,
                    )
                verify_relocated_transactions(
                    api, tables, [(stale_key, rejected, "aborted", None)]
                )
            print(
                "The cold successor accepted pre-cutover versions and rejected "
                "a stale companion version without publishing either write",
                flush=True,
            )

        def epoch_checkpoint(voter):
            root = cluster.root / f"data-{voter}"
            paths = [
                selected_checkpoint_dir(path) / "quepaxa-applied.v1"
                for path in root.rglob("*-quepaxa-epoch-2")
                if f"group-{group}" in path.parts and path.is_dir()
            ]
            paths = [path for path in paths if path.exists()]
            assert len(paths) <= 1, paths
            return paths[0] if paths else None

        def epoch_applied(voter):
            checkpoint = epoch_checkpoint(voter)
            return (
                quepaxa_applied_index(checkpoint, allow_pending=True)
                if checkpoint
                else 0
            )

        def await_epoch_catchup(voter, target, prior_stores):
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                assert processes[voter].poll() is None
                if epoch_applied(voter) >= target:
                    current_stores = {
                        store["node_id"]: store
                        for store in catalog_snapshot()["stores"]
                    }
                    if (
                        current_stores[voter]["reporter_incarnation"]
                        != prior_stores[voter]["reporter_incarnation"]
                    ):
                        return current_stores
                time.sleep(0.2)
            raise AssertionError(
                (voter, target, epoch_applied(voter), logs[voter].read_text()[-6000:])
            )

        assert_original_receipt(fresh)
        after = {"count": 2}
        if verify_encrypted_replacement:
            after["label"] = secrets.token_hex(24)
        status, body = json_request(
            fresh + batch_path,
            "POST",
            {"inserts": {"after": after}, "sync_level": "write"},
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        other_voter = next(voter for voter in quorum if voter != replacement)
        status, body = json_request(
            restarted[other_voter]["api_url"] + read_path.replace("/first?", "/after?"),
            "GET",
        )
        assert status == 200 and json.loads(body)["count"] == 2, (status, body)

        if verify_encrypted_replacement:
            marker = batch["inserts"]["first"]["label"]
            restarted = cold_open_data_majority(restarted, quorum, read_path)
            fresh = restarted[replacement]["api_url"]
            reopened_envelopes = verify_voter(donor, 2) | verify_voter(replacement, 2)
            assert reopened_envelopes == recovered_envelopes
            for voter in quorum:
                endpoint = restarted[voter]["api_url"]
                for path, label in (
                    (read_path, marker),
                    (read_path.replace("/first?", "/after?"), after["label"]),
                ):
                    deadline = time.monotonic() + 15
                    while True:
                        status, body = json_request(endpoint + path, "GET")
                        if status != 503 or time.monotonic() >= deadline:
                            break
                        time.sleep(0.2)
                    assert status == 200 and json.loads(body)["label"] == label, (
                        status,
                        body,
                    )

                require_recovered_index(
                    group,
                    voter,
                    endpoint,
                    {"first": batch["inserts"]["first"], "after": after},
                )
            require_encrypted_contents(reopened_envelopes, marker, after["label"])
            index_kind = (
                "relational secondary" if relational_replacement else "full-text"
            )
            print(
                f"Authenticated {len(reopened_envelopes)} successor envelopes, queried {index_kind} indexes, "
                "and checked enrolled stores for both plaintext markers.",
                flush=True,
            )

        if late_learner:
            reopened = cold_open_data_majority(restarted, quorum, read_path)
            learner = reopened[replacement]["api_url"]
            assert_original_receipt(learner)
            assert_mixed_document(
                learner, "after-learner-copy", 17, indexed=False, cold=True
            )
            assert_mixed_document(learner, "after", 2, indexed=False, cold=True)
            print(
                "The late learner recovered its checkpoint and both acknowledged writes on a cold quorum",
                flush=True,
            )
            return

        if split_after_replacement or disjoint:
            # Discover work on the recovered placement through the normal data
            # HTTP servers while the remaining original voter is still offline.
            deadline = time.monotonic() + 20
            owner = None
            while owner is None and time.monotonic() < deadline:
                current = catalog_snapshot()
                placements = {
                    intent["record"]["local_node_id"]: intent["record"]
                    for intent in current["placement_intents"]
                    if intent["record"]["group_id"] == group
                }
                for voter in quorum:
                    uri = (
                        restarted[voter]["api_url"]
                        + f"/internal/v1/groups/{group}/quepaxa/work-owner"
                    )
                    query = work_placement(voter, placements[voter]["metadata_version"])
                    headers = {
                        "Content-Type": "application/json",
                        "X-Antfly-Trusted-Principal": service_token(
                            cluster.credentials
                        ),
                    }
                    status, payload = json_request(
                        uri, "POST", query, headers=headers, timeout=4
                    )
                    if status in (503, 504):
                        continue
                    assert status == 200, (status, payload)
                    token = decode_work_token(payload)
                    assert int.from_bytes(token[48:56], "big") == 2
                    assert int.from_bytes(token[56:64], "big") == voter
                    assert int.from_bytes(token[64:72], "big") > 0
                    status, _ = json_request(uri, "POST", query)
                    assert status == 401, status
                    for field, value in {
                        "metadata_group": query["metadata_group"] + 1,
                        "metadata_incarnation": "0" * 32,
                        "placement_version": query["placement_version"] - 1,
                        "table_id": query["table_id"] + 1,
                        "node": witness,
                    }.items():
                        status, payload = json_request(
                            uri, "POST", {**query, field: value}, headers=headers
                        )
                        assert status == 503, (field, status, payload)
                    # A donor status read needs a current assignment and a
                    # quorum even before a merge reservation exists.
                    source_range = next(
                        row for row in current["ranges"] if row["group_id"] == group
                    )
                    read_scope = {
                        "fence": {
                            "transition_id": 1,
                            "attempt": 1,
                            "admission_epoch": 1,
                            "owner_group_id": group,
                            "peer_group_id": group + 1,
                            "role": "merge_source",
                            "namespace": {
                                "table_id": table["table_id"],
                                "shard_id": source_range.get("doc_identity_shard_id")
                                or group,
                                "range_id": source_range.get("doc_identity_range_id")
                                or source_range.get("range_id")
                                or group,
                            },
                            "catalog_digest": [1] * 32,
                        },
                        "receiver_namespace": {
                            "table_id": table["table_id"],
                            "shard_id": group + 1,
                            "range_id": group + 1,
                        },
                        "consumer_epoch": 1,
                        "copy_attempt": {"donor_term": 2, "sequence": 1},
                    }
                    observe = {"scope": read_scope, "operation": {"status": "donor"}}
                    observe_uri = (
                        restarted[voter]["api_url"]
                        + f"/internal/v1/groups/{group}/tables/placed/online-merge-io"
                    )
                    assignment = {"placement": query, "token": list(token)}
                    status, payload = json_request(
                        observe_uri,
                        "POST",
                        observe,
                        headers={
                            **headers,
                            "X-Antfly-Shard-Work": json.dumps(assignment),
                        },
                        timeout=6,
                    )
                    if status in (503, 504):
                        continue
                    assert status == 200, (status, payload)
                    observed = json.loads(payload)
                    assert observed["scope"]["fence"]["owner_group_id"] == group
                    assert observed.get("progress") is None
                    # Retry with the actual previous assignment, then bind
                    # its token to the current placement as a negative control.
                    for stale in (
                        previous_work,
                        {"placement": query, "token": previous_work["token"]},
                    ):
                        status, payload = json_request(
                            observe_uri,
                            "POST",
                            observe,
                            headers={
                                **headers,
                                "X-Antfly-Shard-Work": json.dumps(stale),
                            },
                            timeout=6,
                        )
                        assert (
                            status == 409
                            and payload == b"online merge scope or receipt changed"
                        ), (
                            stale["placement"],
                            status,
                            payload,
                        )
                    status, payload = json_request(
                        observe_uri, "POST", observe, headers=headers
                    )
                    assert status == 409, (status, payload)
                    assignment["token"][-1] ^= 1
                    status, payload = json_request(
                        observe_uri,
                        "POST",
                        observe,
                        headers={
                            **headers,
                            "X-Antfly-Shard-Work": json.dumps(assignment),
                        },
                    )
                    assert status == 409, (status, payload)
                    owner = voter
                    break
                if owner is None:
                    time.sleep(0.2)
            assert owner is not None, (
                "No shard work owner responded on the cold majority"
            )
            print(
                "The cold quorum accepted current work authority and rejected the predecessor token",
                flush=True,
            )
        if disjoint:
            assert processes[donor].poll() is None
            assert all(
                processes[voter].poll() is not None for voter in (witness, retired)
            )
            retired_gateway = stores[donor]["api_url"]
            assert_original_receipt(retired_gateway)
            next_headers = {"Idempotency-Key": f"{group}:disjoint-replacement"}
            increment = increment_cutover_counter("first")
            status, body = json_request(
                retired_gateway + batch_path, "POST", increment, headers=next_headers
            )
            assert status == 201 and json.loads(body)["transformed"] == 1, (
                status,
                body,
            )
            restarted = cold_open_data_majority(
                restarted, quorum, read_path, expected_count=2
            )
            for voter in quorum:
                recovered = restarted[voter]["api_url"]
                assert_original_receipt(recovered)
                status, body = json_request(
                    recovered + batch_path, "POST", increment, headers=next_headers
                )
                assert status == 201 and json.loads(body)["transformed"] == 1, (
                    status,
                    body,
                )
                assert_mixed_document(recovered, "first", 2, indexed=False, cold=True)
            print(
                "The retired gateway forwarded an exact retry and a new write to the disjoint quorum",
                flush=True,
            )

            # Start the unstaged voter with one compacted successor as its
            # only donor. Check its durable cursor before exercising its API.
            donor_voter, offline_voter = quorum
            target = epoch_applied(donor_voter)
            assert target > ready["cut"]["index"]
            assert epoch_applied(unstaged) == 0
            assert all(processes[voter].poll() is not None for voter in predecessor)
            processes[offline_voter].kill()
            processes[offline_voter].wait(timeout=15)
            start_data(unstaged)
            joined = await_epoch_catchup(unstaged, target, restarted)
            assert_compacted_checkpoint(unstaged)
            joined_api = joined[unstaged]["api_url"]
            assert_original_receipt(joined_api)
            status, body = json_request(
                joined_api + batch_path, "POST", increment, headers=next_headers
            )
            assert status == 201 and json.loads(body)["transformed"] == 1, (
                status,
                body,
            )
            assert_mixed_document(joined_api, "first", 2, indexed=False, cold=True)
            status, body = json_request(
                joined_api + batch_path,
                "POST",
                {
                    "inserts": {"after-disjoint-join": {"count": 1}},
                    "sync_level": "write",
                },
            )
            assert status == 201 and json.loads(body)["inserted"] == 1, (status, body)
            joined_quorum = (donor_voter, unstaged)
            joined = cold_open_data_majority(
                joined, joined_quorum, read_path, expected_count=2
            )
            for voter in joined_quorum:
                assert_mixed_document(
                    joined[voter]["api_url"],
                    "after-disjoint-join",
                    1,
                    indexed=False,
                    cold=True,
                )
            print(
                "An unstaged successor caught up from one compacted voter and formed a quorum",
                flush=True,
            )
            return

        if split_after_replacement:
            start_data(witness)

            rows = {
                f"split:{index:03d}": {
                    "count": index,
                    "payload": hashlib.shake_256(str(index).encode()).hexdigest(1024),
                }
                for index in range(96)
            }
            if verify_encrypted_replacement:
                for row in rows.values():
                    row["label"] = secrets.token_hex(24)
            status, body = json_request(
                fresh + batch_path,
                "POST",
                {"inserts": rows, "sync_level": "write"},
                timeout=35,
            )
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )
            cold_open_catalog(enable_splits=True)
            returning = next(
                voter for voter in (1, 2, 3) if voter not in metadata_quorum
            )
            start_catalog_voter(
                cluster,
                returning,
                "quepaxa",
                "recover",
                "quepaxa",
                automatic_split_bytes=32 * 1024,
            )
            await_ready(cluster, (returning,))
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                current = catalog_snapshot()
                groups = {
                    row["group_id"]
                    for row in current["ranges"]
                    if row["table_id"] == table["table_id"]
                }
                if len(groups) == 2:
                    assert group in groups, groups
                    roster_by_group = {
                        shard: {
                            intent["record"]["local_node_id"]
                            for intent in current["placement_intents"]
                            if intent["record"]["group_id"] == shard
                        }
                        for shard in groups
                    }
                    assert all(
                        roster == set(successor) for roster in roster_by_group.values()
                    ), roster_by_group
                    split = next(
                        row
                        for row in current["split_transitions"]
                        if row["source_group_id"] == group
                        and row["phase"] == "finalized"
                    )
                    assert min(rows) < split["split_key"] <= max(rows), split
                    break
                time.sleep(0.5)
            else:
                placements = [
                    (intent["record"]["group_id"], intent["peer_node_ids"])
                    for intent in current["placement_intents"]
                ]
                raise AssertionError(
                    f"The epoch-2 shard did not split: {current.get('split_transitions')}. "
                    f"Placement rosters: {placements}"
                )
            current_stores = {store["node_id"]: store for store in current["stores"]}
            cold_open_catalog()

            def split_ranges(snapshot):
                return sorted(
                    (
                        row
                        for row in snapshot["ranges"]
                        if row["table_id"] == table["table_id"]
                    ),
                    key=lambda row: row["start_key"],
                )

            ranges = split_ranges(catalog_snapshot())
            assert [(r["group_id"], r["start_key"], r["end_key"]) for r in ranges] == [
                (r["group_id"], r["start_key"], r["end_key"])
                for r in split_ranges(current)
            ]
            recovered = cold_open_data_majority(current_stores, quorum, read_path)
            for index, (key, expected) in enumerate(rows.items()):
                uri = recovered[quorum[index % len(quorum)]][
                    "api_url"
                ] + read_path.replace("/first?", f"/{key}?")
                deadline = time.monotonic() + 20
                while True:
                    status, body = json_request(uri, "GET")
                    if status not in (404, 503) or time.monotonic() >= deadline:
                        break
                    time.sleep(0.2)
                actual = json.loads(body) if status == 200 else {}
                assert status == 200 and all(
                    actual.get(name) == value for name, value in expected.items()
                ), (key, status, body)
            if verify_encrypted_replacement:
                # Exercise both sides of the cut through one transaction. The
                # replacement cohort must publish new index entries and retire
                # both old postings after the decoder floor has advanced.
                lower, upper = min(rows), max(rows)
                assert lower < split["split_key"] <= upper
                probes = {key: rows[key] for key in (lower, upper)}
                left, right = ranges
                assert left["end_key"] == right["start_key"] == split["split_key"]

                def check_split_rows(expected, stale=None, voters=quorum):
                    for voter in voters:
                        endpoint = recovered[voter]["api_url"]
                        for shard, key in zip(ranges, probes, strict=True):
                            require_split_projection(
                                cluster,
                                endpoint,
                                voter,
                                shard["group_id"],
                                key,
                                expected[key],
                            )
                            require_recovered_index(
                                shard["group_id"],
                                voter,
                                endpoint,
                                {key: expected[key]},
                                absent_labels=[stale[key]["label"]] if stale else (),
                            )

                check_split_rows(probes)
                updated = {
                    key: dict(
                        row, label=secrets.token_hex(24), count=row["count"] + 100
                    )
                    for key, row in probes.items()
                }
                status, body = json_request(
                    recovered[replacement]["api_url"] + batch_path,
                    "POST",
                    {"inserts": updated, "sync_level": "write"},
                    timeout=35,
                )
                assert status == 201 and json.loads(body)["status"] == "committed", (
                    status,
                    body,
                )
                check_split_rows(updated, probes)
                recovered = cold_open_data_majority(recovered, quorum, read_path)
                check_split_rows(updated, probes)

                (child,) = groups - {group}
                # Bring back the third voter before taking any member offline.
                start_data(witness)
                recovered = await_data_restarts(current_stores, (witness,), read_path)
                check_split_rows(updated, probes, successor)
                child_apps = set()
                live = {}
                before = {}
                for voter in successor:
                    cursor = (
                        cluster.root
                        / f"data-{voter}"
                        / "data"
                        / "replicas"
                        / f"group-{child}"
                        / f"node-{voter}"
                        / "quepaxa-applied.v1"
                    )
                    child_app = checkpoint_application(cursor, child)
                    child_apps.add(child_app)
                    live[voter] = active_directories(
                        cluster.root,
                        voter,
                        incarnation,
                        [Shard(group, application, 2), Shard(child, child_app)],
                    )
                    before.update(
                        verify_directories(
                            verify_encrypted_replacement,
                            live[voter],
                            voter_keyrings(voter),
                        )
                    )
                assert len(child_apps) == 1, child_apps
                assert len(before) == len(successor) * data_store_count(len(groups))
                assert len({row["store_id"] for row in before.values()}) == len(before)
                assert all(
                    before[path] == key for path, key in reopened_envelopes.items()
                )

                archived = {}
                for voter in (donor, witness):
                    archived.update(
                        verify_archive(
                            voter, group, 1, application, incarnation, ready["cut"]
                        )
                    )
                assert len(archived) == 2
                rotated = {}
                previous = {v: voter_keyrings(v) for v in [*successor, retired]}
                for voter in successor:
                    processes[voter].kill()
                    processes[voter].wait(timeout=15)
                    survivors = [v for v in successor if v != voter]
                    check_split_rows(updated, probes, survivors)
                    fresh = new_keyrings(voter, "split-rotation")
                    rotated[voter] = rewrap_directories(
                        verify_encrypted_replacement,
                        live[voter],
                        previous[voter],
                        fresh,
                        before,
                    )
                    replacement_keyrings[voter] = fresh
                    start_data(voter)
                    recovered = await_data_restarts(recovered, (voter,), read_path)
                    check_split_rows(updated, probes, successor)

                def recover_rotated_split():
                    nonlocal recovered
                    recovered = cold_open_data_majority(recovered, successor, read_path)
                    check_split_rows(updated, probes, successor)
                    final = {}
                    for voter in successor:
                        checked = verify_directories(
                            verify_encrypted_replacement,
                            live[voter],
                            voter_keyrings(voter),
                            previous[voter],
                        )
                        assert checked == rotated[voter]
                        final.update(checked)
                    return final

                reconcile_replacement(
                    Shard(group, application),
                    incarnation,
                    ready,
                    retired,
                    previous,
                    live,
                    predecessor_envelopes,
                    archived,
                    recover_rotated_split,
                    split_child=Shard(child, next(iter(child_apps))),
                )
                require_encrypted_contents(
                    before,
                    *(
                        row["label"]
                        for batch_rows in (probes, updated)
                        for row in batch_rows.values()
                    ),
                )
                print(
                    f"Rotated and cold-verified {len(before)} active split envelopes across {len(successor)} voters",
                    flush=True,
                )
            print(
                "An epoch-2 shard split and both ranges recovered on cold quorums",
                flush=True,
            )
            return

        if voter_replacement == "root-loss":
            stores = register_data_root(fresh_joiner)
            repaired = [
                fresh_joiner if voter == witness else voter for voter in successor
            ]
            expected = plan | {
                "predecessor_epoch": 2,
                "predecessor": plan["successor"],
                "successor": [physical_root(voter) for voter in repaired],
            }
            repair = catalog_call(
                cluster, node, {"quepaxa_replacement_candidate": group}
            )
            assert repair == expected, (repair, expected)
            approval = catalog_call(
                cluster, node, {"reserve_quepaxa_successor": repair}
            )
            repaired_cut = control(donor, {"seal": {}}, epoch=2, approval=approval)
            repair_stage = {"stage": {"donor_node": donor, "cut": repaired_cut["cut"]}}
            repaired_quorum = (donor, fresh_joiner)
            repaired_receipts = [
                control(voter, repair_stage, epoch=2, approval=approval)
                for voter in repaired_quorum
            ]
            activate_replacement(repaired_cut, repaired_receipts)
            assert_roster(repaired)
            latest = cold_open_data_majority(stores, repaired_quorum, read_path)
            fresh = latest[fresh_joiner]["api_url"]
            assert_original_receipt(fresh)
            status, body = json_request(
                fresh + read_path.replace("/first?", "/after?"), "GET"
            )
            assert status == 200 and json.loads(body)["count"] == 2, (status, body)
            print(
                "Repaired the lost voter in the next epoch and recovered writes on a cold quorum",
                flush=True,
            )
            return

        if cross_shard:
            # Restart the repair loop on the recovered catalog before
            # draining the next voter from both shards.
            cold_open_catalog(repair_placements=True)
            previous_companion = await_activation(node, companion_group)
            stores = register_data_root(fresh_joiner)
            second, attempts, second_read_set = exercise_cross_shard_relocation(
                stores[donor]["api_url"],
                stores[replacement]["api_url"],
                tables,
                begin_live_drain(replacement, fresh_joiner),
                lambda: await_live_cutover(epoch=2),
                round_number=2,
                first_counts=(1, 2),
            )
            second_companion = await_activation(node, companion_group, epoch=2)
            assert second["cut"]["index"] > ready["cut"]["index"], second
            assert (
                second_companion["cut"]["index"] > previous_companion["cut"]["index"]
            ), second_companion
            next_roster = [
                fresh_joiner if voter == replacement else voter for voter in successor
            ]
            companion_successor = [
                fresh_joiner if voter == replacement else voter
                for voter in companion_successor
            ]
            assert_roster(next_roster)
            await_drain_completion(replacement)
            finalize_drain(replacement)
            cold_open_catalog()
            for cut in (ready, previous_companion, second, second_companion):
                assert (
                    catalog_call(cluster, node, {"activate_quepaxa_successor": cut})
                    == cut
                )
            assert_roster(next_roster)
            quorum = (donor, fresh_joiner)
            stores = cold_open_data_majority(stores, quorum, read_path)
            # Route recovery can briefly reject preparation after the catalog
            # and data listeners reopen. Give each attempt a fresh key and
            # reconcile every ambiguous response on both cold voters.
            final_attempts = []
            final_document = {"count": 3}
            deadline = time.monotonic() + 35
            while True:
                assert time.monotonic() < deadline, final_attempts
                final_key = f"after-second-cold-cutover-{len(final_attempts)}"
                outcome = submit_relocation_transaction(
                    stores[fresh_joiner]["api_url"],
                    tables,
                    second_read_set,
                    final_key,
                    final_document,
                )
                final_attempts.append((final_key, final_document, outcome, None))
                if outcome == "committed":
                    break
                time.sleep(0.1)

            recovered = []
            for voter in quorum:
                api = stores[voter]["api_url"]
                assert_original_receipt(api)
                previous = verify_relocated_transactions(
                    api, tables, relocation_transactions
                )
                current = verify_relocated_transactions(api, tables, attempts)
                final = verify_relocated_transactions(api, tables, final_attempts)
                recovered.append((previous, current, final))
            assert recovered[0] == recovered[1], recovered
            assert visible[0] <= recovered[0][0], (visible, recovered)
            print(
                "Both shards survived two drains and cold recovery with atomic transaction outcomes",
                flush=True,
            )

        if voter_replacement == "coordinator" or automatic_replacement:
            return

        if bootstrap_compacted:
            witness = fresh_joiner
        target = epoch_applied(donor)
        assert target > ready["cut"]["index"]
        assert epoch_applied(witness) == (ready["cut"]["index"] if stage_witness else 0)
        deadline = time.monotonic() + 30
        while epoch_applied(replacement) < target:
            assert time.monotonic() < deadline, (
                "The fresh voter did not apply the post-cutover write"
            )
            time.sleep(0.2)
        processes[donor].kill()
        processes[donor].wait(timeout=15)
        if (
            voter_replacement == "repeated-compacted"
            and verify_encrypted_replacement
            and not plaintext_predecessors
        ):
            # The donor retains a transfer alongside its complete epoch-one
            # journal. It must block key retirement just like a compacted WAL.
            archived = verify_archive(
                donor, group, 1, application, incarnation, ready["cut"]
            )
            ((journal, envelope),) = archived.items()
            pin = pin_history(journal.parent, ready, donor, 3)
            donor_args = (
                verify_encrypted_replacement,
                journal.parent,
                voter_keyrings(donor)["WAL"],
                pin,
                ready,
                cluster.credentials,
            )
            assert check_history(*donor_args, controls=True) == envelope
            handoff = audit_history_transfer(
                *donor_args,
                root=cluster.root / f"data-{donor}" / "data" / "replicas",
                incarnation=incarnation,
                application=application,
                envelope=envelope,
                voter=donor,
            )
            assert not handoff["compacted"]
            print("Verified the retained handoff alongside the full WAL", flush=True)
        start_data(witness)
        current_stores = await_epoch_catchup(witness, target, stores)
        if cold_retained_join:
            assert_compacted_checkpoint(witness)
            assert_original_receipt(current_stores[witness]["api_url"])
            print(
                "The retained voter missed sealing and recovered from the compacted successor",
                flush=True,
            )
        if bootstrap_compacted:
            inherited_image = assert_compacted_checkpoint(witness)
            snapshot_receipt_bytes(
                inherited_image, protected=bool(verify_encrypted_replacement)
            )
            assert_original_receipt(current_stores[witness]["api_url"])
            print(
                "A fresh voter bootstrapped from the only online compacted donor",
                flush=True,
            )
        status, body = json_request(
            current_stores[witness]["api_url"] + batch_path,
            "POST",
            {"inserts": {"late": {"count": 3}}, "sync_level": "write"},
        )
        assert status == 201 and json.loads(body)["status"] == "committed", (
            status,
            body,
        )
        deadline = time.monotonic() + 15
        while True:
            status, body = json_request(
                fresh + read_path.replace("/first?", "/late?"), "GET"
            )
            if status != 503 or time.monotonic() >= deadline:
                break
            time.sleep(0.2)
        assert status == 200 and json.loads(body)["count"] == 3, (status, body)
        print(
            "The unstaged voter caught up and formed a quorum after the original donor stopped",
            flush=True,
        )
        if cold_retained_join or manual_learner:
            current_stores = cold_open_data_majority(
                current_stores, (replacement, witness), read_path
            )
            fresh = current_stores[replacement]["api_url"]
            for voter in (replacement, witness):
                api = current_stores[voter]["api_url"]
                assert_original_receipt(api)
                assert_mixed_document(api, "late", 3, indexed=False, cold=True)

        if bootstrap_compacted:
            current_stores = cold_open_data_majority(
                current_stores, (replacement, witness), read_path
            )
            fresh = current_stores[replacement]["api_url"]
            bootstrapped = current_stores[witness]["api_url"]
            assert_original_receipt(bootstrapped)
            for headers, expected in streamed_receipts:
                retry = increment_cutover_counter(streamed_counter)
                status, body = json_request(
                    bootstrapped + batch_path, "POST", retry, headers=headers
                )
                assert status == 201 and json.loads(body) == expected, (status, body)
                retry["transforms"][0]["operations"][0]["value"] = 2
                status, body = json_request(
                    bootstrapped + batch_path, "POST", retry, headers=headers
                )
                assert status == 409 and b"already used" in body, (status, body)
            for api in (fresh, bootstrapped):
                assert_mixed_document(
                    api, streamed_counter, streamed_count, indexed=False, cold=True
                )
            status, body = json_request(
                bootstrapped + read_path.replace("/first?", "/late?"),
                "GET",
            )
            assert status == 200 and json.loads(body)["count"] == 3, (status, body)
            checkpoint_dir = assert_compacted_checkpoint(witness).parent
            cursor = (checkpoint_dir / "quepaxa-applied.v1").read_bytes()
            assert cursor[:4] == b"QPC7", (checkpoint_dir, cursor[:4])
            applied = int.from_bytes(cursor[20:28], "little")
            archived = int.from_bytes(cursor[60:68], "big")
            archive = checkpoint_dir / "quepaxa-results-prefix.v1"
            compact_receipt_archive_bytes(archive, archived)
            journal = checkpoint_dir / "quepaxa-results.v2"
            assert journal.stat().st_size == 128 * (applied - archived), journal
            print(
                f"The cold voter kept {archived} archived receipts and "
                f"{applied - archived} journal receipts. All {len(streamed_receipts)} "
                "identified retries preserved the counter and rejected conflicting payloads.",
                flush=True,
            )

        if voter_replacement in ("repeated", "repeated-compacted"):
            assert set(cluster.processes) == set(metadata_quorum)
            second_replacement = 104
            stores = register_data_root(second_replacement)
            retiring = (
                replacement if compacted and not plaintext_predecessors else donor
            )
            second_successor = [
                second_replacement if voter == retiring else voter
                for voter in successor
            ]
            # The donor was stopped to prove catch-up from the first
            # encrypted replacement. Keep it down during the next seal.
            retry_writer = replacement if stage_witness else retiring
            retry_key = "increment-during-second-placement"
            retry_batch = increment_cutover_counter(retry_key)
            retry_headers = {"Idempotency-Key": f"{group}:{retry_key}"}
            if compacted:
                status, body = json_request(
                    stores[retry_writer]["api_url"] + batch_path,
                    "POST",
                    {"inserts": {retry_key: {"count": 0}}, "sync_level": "write"},
                )
                assert status == 201 and json.loads(body)["inserted"] == 1, (
                    status,
                    body,
                )
            second_plan = plan | {
                "predecessor_epoch": 2,
                "predecessor": [physical_root(voter) for voter in successor],
                "successor": [physical_root(voter) for voter in second_successor],
            }
            second_plan = catalog_repair_plan(retiring, second_plan)
            losing_plan = None
            if compacted:
                spare = 105
                stores = register_data_root(spare)
                alternative = second_plan | {
                    "successor": [
                        physical_root(spare)
                        if voter == second_replacement
                        else physical_root(voter)
                        for voter in second_successor
                    ],
                }
            pending = (
                closing(
                    http.client.HTTPConnection(
                        urlsplit(stores[retry_writer]["api_url"]).netloc, timeout=15
                    )
                )
                if compacted
                else nullcontext()
            )
            with pending as connection:
                if connection is not None:
                    # Send the entire request without reading its response.
                    # A separate voter proves it applied before we seal the
                    # reserved cut and discard the original connection.
                    connection.request(
                        "POST",
                        batch_path,
                        body=json.dumps(retry_batch).encode(),
                        headers={"Content-Type": "application/json", **retry_headers},
                    )
                    contenders = (second_plan, alternative)
                    start_race = Barrier(len(contenders))

                    def reserve(voter, candidate):
                        start_race.wait(timeout=15)
                        return catalog_call(
                            cluster,
                            voter,
                            {"reserve_quepaxa_successor": candidate},
                            expected_status=(200, 409),
                        )

                    assert len(metadata_quorum) == len(contenders)
                    with ThreadPoolExecutor(max_workers=2) as pool:
                        results = [
                            pool.submit(reserve, voter, candidate)
                            for voter, candidate in zip(metadata_quorum, contenders)
                        ]
                        replies = [result.result() for result in results]
                    winners = [
                        i for i, reply in enumerate(replies) if isinstance(reply, dict)
                    ]
                    assert len(winners) == 1, replies
                    (winner,) = winners
                    assert replies[1 - winner] == b"ConflictingSuccessorPlan", replies
                    second_approval = replies[winner]
                    second_plan = contenders[winner]
                    losing_plan = contenders[1 - winner]
                    second_successor = [
                        member["node_id"] for member in second_plan["successor"]
                    ]
                    (second_replacement,) = set(second_successor) - set(successor)

                    readable, _, _ = select.select([connection.sock], [], [], 15)
                    assert readable, (
                        "The unread write response never reached the socket"
                    )
                    assert_mixed_document(
                        stores[witness]["api_url"],
                        retry_key,
                        1,
                        indexed=False,
                        cold=True,
                    )
                else:
                    second_approval = catalog_call(
                        cluster, node, {"reserve_quepaxa_successor": second_plan}
                    )
                # The second seal requires a quorum of retained hybrid signers.
                # When the first replacement retires, the original donor is one.
                if retiring == replacement:
                    start_data(donor)
                try:
                    second_ready = control(
                        witness,
                        {"seal": {}},
                        epoch=2,
                        approval=second_approval,
                        wait_for_decoder=retiring == replacement,
                    )
                finally:
                    if retiring == replacement:
                        processes[donor].kill()
                        processes[donor].wait(timeout=15)
            assert second_ready["cut"]["index"] > ready["cut"]["index"]
            second_stage = {
                "stage": {"donor_node": witness, "cut": second_ready["cut"]}
            }
            second_quorum = (witness, second_replacement)
            second_receipts = [
                control(witness, second_stage, epoch=2, approval=second_approval)
            ]
            if compacted:
                second_stage = {
                    "stage": {
                        "donor_node": replacement,
                        "cut": second_ready["cut"],
                        "compacted_history": True,
                    }
                }
            second_receipts.append(
                control(
                    second_replacement, second_stage, epoch=2, approval=second_approval
                )
            )
            if compacted:
                assert_compacted_checkpoint(second_replacement, epoch=3)
            activate_replacement(second_ready, second_receipts)

            if compacted and retiring == replacement:
                retired_root = cluster.root / f"data-{retiring}"
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    archives = [
                        path
                        for path in retired_root.rglob("archive.v1.json")
                        if "quepaxa-history-archives" in path.parts
                        and path.parent.name == f"{group}-2"
                    ]
                    if archives:
                        (path,) = archives
                        manifest = json.loads(path.read_bytes())
                        assert manifest["cut"] == second_ready["cut"], manifest
                        assert manifest["snapshot"]["index"] <= ready["cut"]["index"], (
                            manifest
                        )
                        package = path.parent / "quepaxa-handoff-archive.v1"
                        with package.open("rb") as image:
                            expected_magic = (
                                b"AFQASNP4"
                                if verify_encrypted_replacement
                                else b"AFQASNP3"
                            )
                            assert image.read(8) == expected_magic, package
                        (replica,) = (
                            root
                            for root in retired_root.rglob("*-quepaxa-epoch-2")
                            if f"group-{group}" in root.parts and root.is_dir()
                        )
                        active = selected_checkpoint_dir(replica)
                        source_package = active / "quepaxa-compaction-snapshot.v1"
                        if (
                            not (active / "wal").exists()
                            and not source_package.exists()
                            and not list(active.glob("quepaxa-retired-wal-*"))
                        ):
                            break
                    time.sleep(0.2)
                else:
                    raise AssertionError(
                        "The retired compacted voter did not publish and reclaim its WAL and snapshot alias"
                    )
                if verify_encrypted_replacement:
                    archive_wal = package.parent / "wal"
                    owner = Shard(group, application, 2).history_owner(
                        retiring, incarnation.encode().hex()
                    )
                    verified = verify_directories(
                        verify_encrypted_replacement,
                        [(archive_wal, owner, "WAL")],
                        voter_keyrings(retiring),
                    )
                    assert verified[archive_wal]["store_id"] not in store_ids
                print(
                    "Retired a compacted voter after persisting its snapshot and sealed archive",
                    flush=True,
                )
                processes[retiring].kill()
                processes[retiring].wait(timeout=15)
                # Recreate an alias from a disk layout that predates source
                # cleanup and check it again through a cold remount.
                os.link(package, source_package)
                different_package = active / "quepaxa-handoff-archive.v1"
                different_bytes = bytearray(package.read_bytes())
                different_bytes[-1] ^= 1
                different_package.write_bytes(different_bytes)
                archive_root = package.parent.parent
                staging = archive_root / f".pending-{group}-2"
                staging.mkdir()
                os.link(package, staging / package.name)
                (staging / f"{package.name}.partial").write_bytes(b"unfinished")
                interrupted_reclamation = archive_root / f".reclaimed-{group}-1"
                interrupted_reclamation.mkdir()
                (interrupted_reclamation / "remaining-segment").write_bytes(b"partial")
                unrelated = archive_root / f".pending-{group}-02"
                unrelated.mkdir()
                symlink = archive_root / f".pending-{group}-3"
                symlink.symlink_to(package.parent.name, target_is_directory=True)
                offset = logs[retiring].stat().st_size
                if verify_encrypted_replacement:
                    pin = pin_history(package.parent, second_ready, retiring, 3)
                    archive_args = (
                        verify_encrypted_replacement,
                        package.parent,
                        voter_keyrings(retiring)["WAL"],
                        pin,
                        second_ready,
                        cluster.credentials,
                    )
                    envelope = verified[archive_wal]
                    assert check_history(*archive_args, controls=True) == envelope
                    evidence = audit_history_transfer(
                        *archive_args,
                        root=cluster.root / f"data-{retiring}" / "data" / "replicas",
                        incarnation=incarnation,
                        application=application,
                        envelope=envelope,
                        voter=retiring,
                    )
                    assert evidence["compacted"]
                    evidence["full_history_handoff"] = handoff
                    (cluster.root / "compacted-history-evidence.json").write_text(
                        json.dumps(evidence)
                    )
                with package.open("r+b", buffering=0) as image:
                    midpoint = package.stat().st_size // 2
                    image.seek(midpoint)
                    original = image.read(1)
                    image.seek(midpoint)
                    image.write(bytes([original[0] ^ 1]))
                    os.fsync(image.fileno())
                    try:
                        if verify_encrypted_replacement:
                            check_history(*archive_args, reject=True)
                        start_data(retiring)
                        deadline = time.monotonic() + 30
                        rejected = (
                            f"QuePaxa history archive recovery failed name={group}-2 "
                            "err=InvalidApplicationSnapshot"
                        ).encode()
                        while True:
                            with logs[retiring].open("rb") as log:
                                log.seek(offset)
                                output = log.read()
                            if rejected in output:
                                assert not staging.exists(), staging
                                assert not interrupted_reclamation.exists()
                                assert unrelated.is_dir(), unrelated
                                assert symlink.is_symlink(), symlink
                                assert package.is_file(), package
                                assert source_package.is_file(), source_package
                                break
                            assert processes[retiring].poll() is None, output
                            assert time.monotonic() < deadline, output
                            time.sleep(0.2)
                    finally:
                        processes[retiring].kill()
                        processes[retiring].wait(timeout=15)
                        image.seek(midpoint)
                        image.write(original)
                        os.fsync(image.fileno())
                print(
                    "Cold archive recovery reclaimed abandoned staging and rejected a corrupted snapshot",
                    flush=True,
                )
                retired_learner_source = replica / "quepaxa-learner-source.v1"
                retired_learner_source.write_bytes(b"expired learner snapshot")
                start_data(retiring)
                try:
                    deadline = time.monotonic() + 30
                    while retired_learner_source.exists() or source_package.exists():
                        assert (
                            processes[retiring].poll() is None
                            and time.monotonic() < deadline
                        ), retired_learner_source
                        time.sleep(0.2)
                    assert package.is_file(), package
                    assert different_package.read_bytes() == different_bytes
                finally:
                    processes[retiring].kill()
                    processes[retiring].wait(timeout=15)
                print(
                    "The intact archive remounted and reclaimed its retired learner source",
                    flush=True,
                )

            cold_open_catalog()
            assert (
                catalog_call(cluster, node, {"activate_quepaxa_successor": ready})
                == ready
            )
            assert (
                catalog_call(
                    cluster, node, {"activate_quepaxa_successor": second_ready}
                )
                == second_ready
            )
            assert_roster(second_successor)
            if losing_plan is not None:
                assert (
                    catalog_call(
                        cluster,
                        node,
                        {"reserve_quepaxa_successor": losing_plan},
                        expected_status=409,
                    )
                    == b"ConflictingSuccessorPlan"
                )

            control(witness, {"seal": {}}, expected_status=409)

            # The inherited receipt and the write between cutovers both have
            # to survive after every voter outside the newest quorum stops.
            latest = cold_open_data_majority(stores, second_quorum, read_path)
            status, body = json_request(
                latest[witness]["api_url"] + read_path.replace("/first?", "/late?"),
                "GET",
            )
            assert status == 200 and json.loads(body)["count"] == 3, (status, body)
            writer = latest[second_replacement]["api_url"]
            assert_original_receipt(writer)
            if compacted:
                replayed_receipts = []
                for voter in second_quorum:
                    api = latest[voter]["api_url"]
                    status, body = json_request(
                        api + batch_path, "POST", retry_batch, headers=retry_headers
                    )
                    assert status == 201 and json.loads(body)["transformed"] == 1, (
                        status,
                        body,
                    )
                    replayed_receipts.append(json.loads(body))
                    assert_mixed_document(api, retry_key, 1, indexed=False, cold=True)
                assert replayed_receipts[0] == replayed_receipts[1], replayed_receipts
                status, body = json_request(
                    writer + batch_path,
                    "POST",
                    {"deletes": [retry_key], "sync_level": "write"},
                    headers=retry_headers,
                )
                assert status == 409 and b"already used" in body, (status, body)
                print(
                    "One competing reservation won and its cold quorum recovered the write with the lost reply",
                    flush=True,
                )
            status, body = json_request(
                writer + batch_path,
                "POST",
                {"inserts": {"second": {"count": 4}}, "sync_level": "write"},
            )
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )
            status, body = json_request(
                latest[witness]["api_url"] + read_path.replace("/first?", "/second?"),
                "GET",
            )
            assert status == 200 and json.loads(body)["count"] == 4, (status, body)
            if verify_encrypted_replacement:
                newest = verify_voter(second_replacement, 3)
                inherited = verify_voter(witness, 3)
                newest_ids = {record["store_id"] for record in newest.values()}
                assert len(newest_ids) == VOTER_ENVELOPE_COUNT
                assert newest_ids.isdisjoint(
                    record["store_id"]
                    for record in (recovered_envelopes | inherited).values()
                )
                status, body = json_request(writer + read_path, "GET")
                assert status == 200 and json.loads(body)["label"] == marker, (
                    status,
                    body,
                )
            if relational_replacement:
                for voter in second_quorum:
                    require_relational_index_rows(
                        latest[voter]["api_url"],
                        {"first": batch["inserts"]["first"], "after": after},
                    )
            print(
                "A second replacement survived cold recovery and a stale activation retry",
                flush=True,
            )
            if plaintext_predecessors:
                enrolled_quorum = (replacement, second_replacement)
                start_data(replacement)
                warmed = await_data_restarts(latest, (replacement,), read_path)
                enrolled = cold_open_data_majority(warmed, enrolled_quorum, read_path)
                assert all(processes[voter].poll() is not None for voter in ids)
                for voter in enrolled_quorum:
                    assert len(verify_voter(voter, 3)) == VOTER_ENVELOPE_COUNT
                    endpoint = enrolled[voter]["api_url"]
                    assert_original_receipt(endpoint)
                    status, body = json_request(
                        endpoint + read_path.replace("/first?", "/second?"), "GET"
                    )
                    assert status == 200 and json.loads(body)["count"] == 4, (
                        status,
                        body,
                    )
                print(
                    "The two enrolled voters cold-recovered without any original voter",
                    flush=True,
                )

                # In compacted mode either contender can win the second
                # seal. Reuse the enrolled root that lost that reservation.
                (final_voter,) = {104, 105} - {second_replacement}
                stores = register_data_root(final_voter)
                final_roster = [
                    final_voter if voter == witness else voter
                    for voter in second_successor
                ]
                final_plan = catalog_repair_plan(
                    witness,
                    plan
                    | {
                        "predecessor_epoch": 3,
                        "predecessor": [
                            physical_root(voter) for voter in second_successor
                        ],
                        "successor": [physical_root(voter) for voter in final_roster],
                    },
                )
                final_approval = catalog_call(
                    cluster, node, {"reserve_quepaxa_successor": final_plan}
                )
                final_ready = control(
                    second_replacement, {"seal": {}}, epoch=3, approval=final_approval
                )
                assert final_ready["cut"]["index"] > second_ready["cut"]["index"]
                stage = {
                    "stage": {
                        "donor_node": second_replacement,
                        "cut": final_ready["cut"],
                    }
                }
                prior_image = (
                    assert_compacted_checkpoint(second_replacement, epoch=3)
                    if compacted
                    else None
                )
                retained = control(
                    second_replacement, stage, epoch=3, approval=final_approval
                )
                if compacted:
                    retained_image = assert_compacted_checkpoint(
                        second_replacement, epoch=4
                    )
                    assert not retained_image.samefile(prior_image)
                    with (
                        retained_image.open("rb") as staged,
                        prior_image.open("rb") as prior,
                    ):
                        assert (
                            hashlib.file_digest(staged, "sha256").digest()
                            == hashlib.file_digest(prior, "sha256").digest()
                        )
                    assert retained == control(
                        second_replacement, stage, epoch=3, approval=final_approval
                    )
                    stage["stage"]["compacted_history"] = True
                admitted = control(final_voter, stage, epoch=3, approval=final_approval)
                if compacted:
                    assert_compacted_checkpoint(final_voter, epoch=4)
                activate_replacement(final_ready, [retained, admitted])
                cold_open_catalog()
                assert_roster(final_roster)
                final = cold_open_data_majority(stores, final_roster, read_path)
                envelopes = {}
                for voter in final_roster:
                    assert processes[voter].poll() is None
                    endpoint = final[voter]["api_url"]
                    assert_original_receipt(endpoint)
                    status, body = json_request(
                        endpoint + read_path.replace("/first?", "/second?"), "GET"
                    )
                    assert status == 200 and json.loads(body)["count"] == 4, (
                        status,
                        body,
                    )
                    require_recovered_index(
                        group,
                        voter,
                        endpoint,
                        {"first": batch["inserts"]["first"], "after": after},
                    )
                    envelopes.update(verify_voter(voter, 4))
                assert all(processes[voter].poll() is not None for voter in ids)
                assert (
                    len({record["store_id"] for record in envelopes.values()})
                    == 3 * VOTER_ENVELOPE_COUNT
                )
                require_encrypted_contents(envelopes, marker, after["label"])
                status, body = json_request(
                    final[final_voter]["api_url"] + batch_path,
                    "POST",
                    {"inserts": {"third": {"count": 5}}, "sync_level": "write"},
                )
                assert status == 201 and json.loads(body)["status"] == "committed", (
                    status,
                    body,
                )
                for voter in final_roster:
                    assert_mixed_document(
                        final[voter]["api_url"], "third", 5, indexed=False, cold=True
                    )
                print(
                    f"All three enrolled voters cold-recovered and authenticated {len(envelopes)} storage envelopes",
                    flush=True,
                )
            elif compacted:
                stores = latest
                roster = second_successor
                donor_voter, leaving = second_replacement, witness
                activations = [ready, second_ready]
                acknowledged = {}
                cutover_receipts = {}

                def check_cold_history(api, retry_count):
                    assert_original_receipt(api)
                    verify_identified_receipt(
                        api + batch_path,
                        retry_batch,
                        retry_headers,
                        replayed_receipts[0],
                        receipt_retries,
                    )
                    assert_mixed_document(
                        api, retry_key, retry_count, indexed=False, cold=True
                    )
                    assert cutover_receipts.keys() == acknowledged.keys()
                    for key, count in acknowledged.items():
                        assert len(cutover_receipts[key]) == count + 1
                        assert_mixed_document(api, key, count, indexed=False, cold=True)
                        for sequence, (payload, expected) in enumerate(
                            cutover_receipts[key]
                        ):
                            verify_identified_receipt(
                                api + batch_path,
                                payload,
                                {
                                    "Content-Type": "application/json",
                                    "Idempotency-Key": f"{group}:{key}-{sequence}",
                                },
                                expected,
                                receipt_retries,
                            )
                        assert_mixed_document(api, key, count, indexed=False, cold=True)

                # Advance through multiple generations of previously fresh
                # donors. Every cold recovery must retain the entire history.
                for epoch in range(3, replacement_count + 1):
                    incoming = 106 + (epoch - 3)
                    stores = register_data_root(incoming)
                    next_roster = [
                        incoming if voter == leaving else voter for voter in roster
                    ]
                    candidate = plan | {
                        "predecessor_epoch": epoch,
                        "predecessor": [physical_root(voter) for voter in roster],
                        "successor": [physical_root(voter) for voter in next_roster],
                    }

                    control_ms = {}

                    def replace_voter(*, control_ms=control_ms):
                        with measure_cutover_stage(control_ms, "reserve"):
                            approval = catalog_call(
                                cluster, node, {"reserve_quepaxa_successor": candidate}
                            )
                        with measure_cutover_stage(control_ms, "seal"):
                            cut = control(
                                donor_voter,
                                {"seal": {}},
                                epoch=epoch,
                                approval=approval,
                            )
                        assert cut["cut"]["index"] > activations[-1]["cut"]["index"], (
                            cut
                        )
                        stage = {"donor_node": donor_voter, "cut": cut["cut"]}
                        with measure_cutover_stage(control_ms, "stage_retained"):
                            retained = control(
                                donor_voter,
                                {"stage": stage},
                                epoch=epoch,
                                approval=approval,
                            )
                        with measure_cutover_stage(control_ms, "stage_incoming"):
                            joined = control(
                                incoming,
                                {"stage": {**stage, "compacted_history": True}},
                                epoch=epoch,
                                approval=approval,
                            )
                        with measure_cutover_stage(control_ms, "activate"):
                            activate_replacement(cut, [retained, joined])
                        return cut

                    cut, counts = exercise_public_cutover_traffic(
                        group,
                        stores[donor_voter]["api_url"],
                        stores[leaving]["api_url"],
                        replace_voter,
                        operation=f"placement-churn-{epoch}",
                        receipts=cutover_receipts,
                        control_ms=control_ms,
                    )
                    activations.append(cut)
                    acknowledged.update(counts)
                    cold_open_catalog()
                    for cut in activations:
                        assert (
                            catalog_call(
                                cluster, node, {"activate_quepaxa_successor": cut}
                            )
                            == cut
                        )
                    assert_roster(next_roster)
                    if epoch == 3:
                        # The epoch-2 donor stayed available through epoch 3.
                        # The next activation proves that no new voter can
                        # enter through the epoch-2 history route.
                        assert package.is_file(), package
                        start_data(retiring)
                        try:
                            deadline = time.monotonic() + 45
                            archived_root = package.parent
                            reclaiming = archived_root.with_name(
                                ".reclaimed-" + archived_root.name
                            )
                            while archived_root.exists() or reclaiming.exists():
                                assert (
                                    processes[retiring].poll() is None
                                    and time.monotonic() < deadline
                                ), archived_root
                                time.sleep(0.2)
                        finally:
                            processes[retiring].kill()
                            processes[retiring].wait(timeout=15)
                        print(
                            "A cold retired donor reclaimed its obsolete epoch-2 archive after epoch 4 activated",
                            flush=True,
                        )
                    quorum = (donor_voter, incoming)
                    stores = cold_open_data_majority(stores, quorum, read_path)
                    checkpoint_dir = assert_compacted_checkpoint(
                        incoming, epoch=epoch + 1
                    ).parent
                    cursor = (checkpoint_dir / "quepaxa-applied.v1").read_bytes()
                    assert cursor[:4] == b"QPC7", checkpoint_dir
                    archived = int.from_bytes(cursor[60:68], "big")
                    compact_receipt_archive_bytes(
                        checkpoint_dir / "quepaxa-results-prefix.v1", archived
                    )
                    for voter in quorum:
                        check_cold_history(stores[voter]["api_url"], 1)
                    assert len(activations) == epoch
                    print(
                        f"Cold quorum verified {epoch} activations and "
                        f"{sum(acknowledged.values())} concurrent increments",
                        flush=True,
                    )
                    roster = next_roster
                    donor_voter, leaving = incoming, donor_voter
                # The third voter missed every one of the live cutovers.
                # Only one current voter is available to repair it, so a
                # successful strong read requires the returning vote.
                (returning,) = set(roster) - set(quorum)
                recovered = cold_open_data_majority(
                    stores, (returning, donor_voter), read_path
                )
                for voter in (returning, donor_voter):
                    check_cold_history(recovered[voter]["api_url"], 1)
                # Force the repaired voter to carry a new acknowledged write
                # into a different cold majority without its repair donor.
                fresh_headers = {"Idempotency-Key": f"{group}:after-late-repair"}
                status, payload = json_request(
                    recovered[returning]["api_url"] + batch_path,
                    "POST",
                    retry_batch,
                    headers=fresh_headers,
                )
                assert status == 201, (status, payload)
                fresh_receipt = json.loads(payload)
                assert fresh_receipt["status"] == "committed", fresh_receipt
                assert fresh_receipt["transformed"] == 1, fresh_receipt
                (other,) = set(quorum) - {donor_voter}
                final = cold_open_data_majority(
                    recovered, (returning, other), read_path
                )
                for voter in (other, returning):
                    api = final[voter]["api_url"]
                    check_cold_history(api, 2)
                    verify_identified_receipt(
                        api + batch_path,
                        retry_batch,
                        fresh_headers,
                        fresh_receipt,
                        receipt_retries,
                    )
                    assert_mixed_document(api, retry_key, 2, indexed=False, cold=True)
                print(
                    f"Returning voter {returning} formed a cold quorum with "
                    f"{donor_voter} after missing {replacement_count - 2} live cutovers "
                    f"and recovered its next write with {other} after donor loss",
                    flush=True,
                )
                print(
                    f"Replacement receipt retries: {dict(receipt_retries)}",
                    flush=True,
                )
                print(
                    f"{replacement_count} replacements preserved exact receipts and every acknowledged increment on cold majorities",
                    flush=True,
                )
            return

        # A newly admitted voter may have voted. Moving its data directory
        # aside while retaining the root marker must never allow reseeding.
        processes[witness].kill()
        processes[witness].wait(timeout=15)
        checkpoint = epoch_checkpoint(witness)
        assert checkpoint is not None
        replica = checkpoint.parent
        marker = replica.parent.parent / f"quepaxa-data-admitted-{group}-epoch-2"
        assert marker.is_file(), marker
        parked = cluster.root / f"parked-successor-{witness}"
        replica.rename(parked)
        offset = logs[witness].stat().st_size
        start_data(witness)
        deadline = time.monotonic() + 30
        while b"MissingReplicaLog" not in logs[witness].read_bytes()[offset:]:
            assert time.monotonic() < deadline, logs[witness].read_text()[-2500:]
            time.sleep(0.2)
        late_path = read_path.replace("/first?", "/late?")
        status, body = json_request(fresh + late_path, "GET", timeout=15)
        assert status in (503, 504), (status, body)
        increment = {
            "transforms": [
                {
                    "key": "late",
                    "operations": [{"op": "$inc", "path": "count", "value": 4}],
                }
            ],
            "sync_level": "write",
        }
        retry_headers = {"Idempotency-Key": f"{group}:missing-successor-wal"}
        status, body = json_request(
            fresh + batch_path,
            "POST",
            increment,
            headers=retry_headers,
            timeout=15,
        )
        # A lone voter can reject before proposing or retain a local vote
        # whose outcome remains unknown. Neither response acknowledges success.
        assert status in (503, 504) or (
            status == 409 and body == b"write outcome unknown"
        ), (status, body)
        assert not replica.exists(), replica
        print(
            "A voter that lost its admitted successor WAL stayed unable to vote",
            flush=True,
        )

        processes[witness].kill()
        processes[witness].wait(timeout=15)
        parked.rename(replica)
        start_data(witness)
        recovered = await_data_restarts(current_stores, (witness,), read_path)
        survivors = (replacement, witness)
        receipt = None

        def assert_increment_receipt(placements):
            nonlocal receipt
            for voter in survivors:
                api_url = placements[voter]["api_url"]
                status, body = json_request(
                    api_url + batch_path,
                    "POST",
                    increment,
                    headers=retry_headers,
                    timeout=35,
                )
                assert status == 201 and json.loads(body)["transformed"] == 1, (
                    status,
                    body,
                )
                if receipt is None:
                    receipt = json.loads(body)
                else:
                    assert json.loads(body) == receipt, (voter, body, receipt)
                status, body = json_request(api_url + late_path, "GET")
                assert status == 200 and json.loads(body)["count"] == 7, (status, body)

        assert_increment_receipt(recovered)
        recovered = cold_open_data_majority(recovered, survivors, read_path)
        assert_increment_receipt(recovered)
        print(
            "The identified increment applied exactly once and its receipt survived a cold restart",
            flush=True,
        )

    def assert_voter_rejoin(stores, group, writer):
        current, lagging = (voter for voter in ids if voter != writer)
        batch = "/db/v1/tables/placed/batch"

        def read_path(key, table="placed"):
            return f"/db/v1/tables/{table}/documents/{key}?consistency=read_index"

        def write_batch(payload, path=batch, voter=writer):
            status, body = json_request(
                stores[voter]["api_url"] + path,
                "POST",
                {**payload, "sync_level": "write"},
                timeout=35,
            )
            assert status == 201 and json.loads(body)["status"] == "committed", (
                status,
                body,
            )

        def applied_index(voter, deadline):
            if quepaxa_data:
                replica = (
                    cluster.root
                    / f"data-{voter}"
                    / "data"
                    / "replicas"
                    / f"group-{group}"
                    / f"node-{voter}"
                )
                return quepaxa_applied_index(
                    selected_checkpoint_dir(replica) / "quepaxa-applied.v1"
                )
            snapshot = recovery_snapshot(cluster, node, deadline)
            return next(
                (
                    int(report["raft_applied_index"])
                    for store in snapshot["stores"]
                    if store["store_id"] == voter
                    for report in store.get("group_statuses", [])
                    if report["group_id"] == group
                ),
                0,
            )

        def await_applied(voter, minimum):
            deadline = time.monotonic() + 35
            while True:
                observed = applied_index(voter, deadline)
                if observed >= minimum:
                    return observed
                assert time.monotonic() < deadline, (voter, observed, minimum)
                time.sleep(0.25)

        companion = "companion"
        if voter_rejoin == "missing-log":
            status, body = request(
                cluster,
                node,
                "POST",
                f"/internal/v1/tables/{companion}",
                {"indexes": {}},
            )
            assert status == 201, (status, body)
            deadline = time.monotonic() + 30
            while True:
                snapshot = recovery_snapshot(cluster, node, deadline)
                table = next(t for t in snapshot["tables"] if t["name"] == companion)
                sibling = next(
                    (
                        r["group_id"]
                        for r in snapshot["ranges"]
                        if r["table_id"] == table["table_id"]
                    ),
                    None,
                )
                if sibling is not None and all(
                    (
                        cluster.root
                        / f"data-{voter}"
                        / "data"
                        / "replicas"
                        / f"quepaxa-data-admitted-{sibling}"
                    ).is_file()
                    for voter in ids
                ):
                    break
                assert time.monotonic() < deadline, sibling
                time.sleep(0.25)
            assert sibling != group
            write_batch(
                {"inserts": {"anchor": {"count": 42}}},
                f"/db/v1/tables/{companion}/batch",
            )

        initial_cut = applied_index(writer, time.monotonic() + 10)
        write_batch(
            {
                "inserts": {
                    "anchor": {"count": 1},
                    "edited": {"count": 1},
                    "removed": {"count": 1},
                }
            }
        )
        status, body = json_request(
            stores[lagging]["api_url"] + read_path("anchor"), "GET"
        )
        assert status == 200 and json.loads(body)["count"] == 1, (status, body)
        baseline = await_applied(writer, initial_cut + 1)
        await_applied(lagging, baseline)
        processes[lagging].kill()
        processes[lagging].wait(timeout=15)
        rows = {f"missed-{i:02}": {"count": i} for i in range(32)}
        for key, document in rows.items():
            write_batch({"inserts": {key: document}})
        write_batch(
            {
                "transforms": [
                    {
                        "key": "edited",
                        "operations": [{"op": "$inc", "path": "count", "value": 1}],
                    }
                ]
            }
        )
        write_batch({"deletes": ["removed"]})
        # The writer must report every new operation applied before going down.
        acknowledged_cut = await_applied(writer, baseline + len(rows) + 2)
        assert applied_index(lagging, time.monotonic() + 10) < acknowledged_cut

        if voter_rejoin == "missing-log":
            replica_root = cluster.root / f"data-{lagging}" / "data" / "replicas"
            replica = replica_root / f"group-{group}" / f"node-{lagging}"
            assert (replica_root / f"quepaxa-data-admitted-{group}").is_file()
            cursor = selected_checkpoint_dir(replica) / "quepaxa-applied.v1"
            original = cursor.read_bytes()
            damaged = original[:-1] + bytes([original[-1] ^ 1])
            journal = replica / "wal"
            (claim,) = replica.glob("quepaxa-genesis-v1-*")
            sibling_replica = replica_root / f"group-{sibling}" / f"node-{lagging}"
            sibling_cursor = (
                selected_checkpoint_dir(sibling_replica) / "quepaxa-applied.v1"
            )
            for paths, expected_error, replacement in (
                ((cursor,), "WrongApplicationCheckpoint", sibling_cursor.read_bytes()),
                ((claim,), "ReplicaManifestMismatch", directory_fault),
                (
                    (claim, replica / "quepaxa-serving.v1"),
                    "MissingReplicaEnrollment",
                    None,
                ),
                ((cursor,), "InvalidApplicationCheckpoint", directory_fault),
                ((cursor,), "InvalidApplicationCheckpoint", fifo_fault),
                ((cursor,), "InvalidApplicationCheckpoint", bytes(4096)),
                ((cursor,), "InvalidApplicationCheckpoint", symlink_fault),
                ((replica,), "InvalidReplicaEnrollment", b"not a replica directory"),
                ((journal,), "InvalidVoterWalGeneration", b"not a WAL directory"),
                ((journal,), "MissingReplicaLog", None),
                (
                    (journal, replica / "quepaxa-serving.v1"),
                    "InvalidReplicaEnrollment",
                    None,
                ),
                ((cursor,), "InvalidApplicationCheckpoint", damaged),
            ):
                if replacement is fifo_fault and not hasattr(os, "mkfifo"):
                    continue
                with unavailable_voter(
                    lagging, group, paths, expected_error, replacement=replacement
                ):
                    stores = await_data_restarts(
                        stores, (lagging,), read_path("anchor", companion), 42
                    )
            assert cursor.read_bytes() == original
            with unavailable_voter(lagging, group, (replica,), "MissingReplicaLog"):
                processes[writer].kill()
                processes[writer].wait(timeout=15)
                status, body = json_request(
                    stores[current]["api_url"] + read_path("anchor"), "GET", timeout=20
                )
                assert status == 503, (status, body)
                deadline = time.monotonic() + 20
                while True:
                    status, body = json_request(
                        stores[current]["api_url"] + read_path("anchor", companion),
                        "GET",
                    )
                    if status == 200:
                        assert json.loads(body)["count"] == 42, body
                        break
                    assert status == 503 and time.monotonic() < deadline, (status, body)
                    time.sleep(0.25)
                write_batch(
                    {"inserts": {"anchor": {"count": 43}}},
                    f"/db/v1/tables/{companion}/batch",
                    voter=current,
                )

        rejoined = cold_open_data_majority(
            stores, (current, lagging), read_path("anchor")
        )
        assert processes[writer].poll() is not None
        await_applied(lagging, acknowledged_cut)
        rows["edited"] = {"count": 2}
        for key, document in rows.items():
            status, body = json_request(
                rejoined[lagging]["api_url"] + read_path(key), "GET"
            )
            assert status == 200 and json.loads(body)["count"] == document["count"], (
                key,
                status,
                body,
            )
        status, body = json_request(
            rejoined[lagging]["api_url"] + read_path("removed"), "GET"
        )
        assert status == 404, (status, body)
        if voter_rejoin == "missing-log":
            status, body = json_request(
                rejoined[lagging]["api_url"] + read_path("anchor", companion), "GET"
            )
            assert status == 200 and json.loads(body)["count"] == 43, (status, body)

    def verify_cold_mixed_rows(api_url, keys, checkpoint=None, acknowledged_cut=None):
        for key in keys:
            try:
                assert_mixed_document(
                    api_url,
                    key,
                    mixed_rows[1],
                    mixed_profile in MIXED_FULL_TEXT_INDEXES,
                    cold=True,
                    counter=ContendedCounter(*mixed_rows) if mixed_contended else None,
                )
                if mixed_row_lifecycle:
                    assert_mixed_document(
                        api_url,
                        mixed_ephemeral_key(key),
                        None,
                        False,
                        cold=True,
                    )
            except TimeoutError as err:
                if checkpoint is None:
                    raise
                raise AssertionError(
                    f"Cold voter timed out reading {key} at applied slot "
                    f"{quepaxa_applied_index(checkpoint)} of acknowledging slot {acknowledged_cut}"
                ) from err
        if checkpoint is not None:
            assert quepaxa_applied_index(checkpoint) >= acknowledged_cut
        for index_name in MIXED_FULL_TEXT_INDEXES.get(mixed_profile, ()):
            assert_mixed_index(
                api_url,
                keys,
                mixed_rows[1],
                index_name,
                row_lifecycle=mixed_row_lifecycle,
            )

    def recover_mixed_rows(stores, survivors, read_path, keys, acknowledged_cut=None):
        start = time.monotonic_ns()
        restarted = cold_open_data_majority(stores, survivors, read_path)
        first_read = time.monotonic_ns()
        for voter in survivors:
            checkpoint = None
            if acknowledged_cut is not None:
                (checkpoint,) = (cluster.root / f"data-{voter}").rglob(
                    "quepaxa-applied.v1"
                )
            verify_cold_mixed_rows(
                restarted[voter]["api_url"], keys, checkpoint, acknowledged_cut
            )
        verified = time.monotonic_ns()
        api_url = restarted[survivors[-1]]["api_url"]
        status, body = json_request(
            api_url + "/db/v1/tables/placed/batch",
            "POST",
            {"deletes": keys, "sync_level": "write"},
            timeout=35,
        )
        assert status == 201 and json.loads(body)["deleted"] == len(keys), (
            status,
            body,
        )
        print(
            json.dumps(
                {
                    "phase": "cold_majority",
                    "data_backend": "quepaxa" if quepaxa_data else "raft",
                    "metadata_backend": metadata_backend,
                    "first_verified_strong_read_ms": round(
                        (first_read - start) / 1e6, 3
                    ),
                    "all_counters_verified_ms": round((verified - start) / 1e6, 3),
                    "recovered_counters": len(keys),
                    "verified_increments": mixed_rows[0] * mixed_rows[1],
                    **(
                        {"verified_deleted_documents": len(keys)}
                        if mixed_row_lifecycle
                        else {}
                    ),
                    "verified_voters": len(survivors),
                    "default_full_text": mixed_profile == "default_full_text",
                    "full_text_indexes": MIXED_FULL_TEXT_INDEXES.get(mixed_profile, ()),
                }
            ),
            flush=True,
        )
        return restarted

    def verify_mixed_catalog(api_urls, catalog_receipts):
        if catalog_receipts:
            verify_cold_catalog_objects(
                cluster,
                api_urls,
                catalog_receipts,
                metadata_backend,
                "quepaxa" if quepaxa_data else "raft",
                crashed=mixed_catalog_crash is not None,
                kind=mixed_catalog_kind,
            )

    fault_resources = ExitStack()
    consensus_link_cut = (
        ConsensusLinkCut(fault_resources) if public_read_history_writers else None
    )
    try:
        if data_voters == 5:
            tablespace = catalog_call(
                cluster,
                node,
                {
                    "mutate": {
                        "mutation": {
                            "action": "create",
                            "kind": "tablespace",
                            "name": "five",
                            "placement_policy": {"desired_replica_count": 5},
                        }
                    }
                },
            )
            assert (
                tablespace["resource"]["placement_policy"]["desired_replica_count"] == 5
            )
        for node_id in ids:
            start_data(node_id)

        route = "/internal/v1/tables/placed"
        table_created = False
        readiness = PlacedTableReadiness()
        creation_status = None
        deadline = time.monotonic() + 90
        last = None
        while time.monotonic() < deadline and all(
            proc.poll() is None for proc in processes.values()
        ):
            status, body = request(cluster, node, "POST", admin_route, {})
            if status == 503:
                time.sleep(0.2)
                continue
            assert status == 200, (status, body)
            last = json.loads(body)
            stores = {store["store_id"]: store for store in last["stores"]}
            if not all(i in stores and stores[i]["status_generation"] for i in ids):
                time.sleep(0.2)
                continue
            for i in ids:
                store = stores[i]
                assert store["node_id"] == i and store["live"], store
                assert (
                    store["reporter_incarnation"] and store["replica_root_incarnation"]
                ), store
                key = store["replica_root_public_key"]
                if isinstance(key, str):
                    key = key.encode()
                assert len(key) == 32 and any(key), store
            if verifiers is not None and initial_roots is None:
                incarnation = last["status"]["metadata_incarnation"]
                assert incarnation == cluster.default_incarnation
                initial_roots = enroll_voters(incarnation, ids, registered=stores)
            if not table_created:
                schema = {
                    "version": 0,
                    "default_type": "doc",
                    "document_schemas": {
                        "doc": {
                            "schema": {
                                "type": "object",
                                "properties": {"count": {"type": "integer"}},
                                "required": ["count"],
                            }
                        }
                    },
                }
                if relational_replacement:
                    schema["storage_mode"] = "relational"
                    properties = schema["document_schemas"]["doc"]["schema"][
                        "properties"
                    ]
                    properties.update(
                        {"label": {"type": "string"}, "payload": {"type": "string"}}
                    )
                    schema["relational_indexes"] = [
                        {"name": "by_label", "keys": [{"column": "label"}]}
                    ]
                # The public CREATE waits for activation in the request.
                # Its owners need their enrollment before that wait starts.
                public_create = data_voters == 5 or voter_replacement == "cross-shard"
                if public_create:
                    readiness.before_public_create(last, ids, stores, enroll_voters)
                if data_voters == 5:
                    public = stores[ids[0]]["api_url"] + "/db/v1"
                    definition = {"num_shards": 1, "tablespace_name": "five"}
                    if relational_replacement:
                        # Public table creation assigns its own schema version.
                        definition["schema"] = {
                            key: value
                            for key, value in schema.items()
                            if key != "version"
                        }
                    elif not verify_encrypted_replacement:
                        definition["indexes"] = {}
                    status, body = json_request(
                        public + "/tables/placed",
                        "POST",
                        definition,
                    )
                elif voter_replacement == "cross-shard":
                    # Both transaction participants need a public catalog binding.
                    status, body = json_request(
                        stores[100]["api_url"] + "/db/v1/tables/placed",
                        "POST",
                        {"num_shards": 1, "indexes": {}},
                    )
                else:
                    status, body = request(
                        cluster,
                        node,
                        "POST",
                        route,
                        {
                            "custom_schema": {
                                "schema": schema,
                                **({"num_shards": 2} if grouped_source else {}),
                            },
                            "default_no_indexes": {"indexes": {}},
                            "default_full_text": {},
                            "named_full_text": {
                                "indexes": {
                                    "mixed_text": {
                                        "name": "mixed_text",
                                        "type": "full_text",
                                    }
                                }
                            },
                        }[mixed_profile],
                    )
                creation_status = status
                if status == 426:
                    # Raft can elect before all metadata decoders report.
                    time.sleep(0.2)
                    continue
                # A committed creation can still need placement repair. Wait
                # for all five placements below without resubmitting the DDL.
                if (
                    public_create or voter_replacement == "live-snapshot-repair"
                ) and status == 202:
                    assert json.loads(body) == {"status": "committed_repair_required"}
                else:
                    assert status == 201 or (public_create and status == 200), (
                        status,
                        body,
                    )
                table_created = True
                continue
            # A complete placement can precede statement activation. Resolve
            # the committed CREATE by observation before timing any writes.
            if not readiness.ready(last, ids, stores, enroll_voters):
                time.sleep(0.2)
                continue
            intents = last["placement_intents"]
            if grouped_source:
                if len(intents) != 6:
                    time.sleep(0.2)
                    continue
                shards = []
                for range_ in sorted(last["ranges"], key=lambda row: row["start_key"]):
                    group = range_["group_id"]
                    members = sorted(
                        intent["record"]["local_node_id"]
                        for intent in intents
                        if intent["record"]["group_id"] == group
                    )
                    assert len(members) == 3, intents
                    if not all(
                        any(
                            row["group_id"] == group
                            and row["local_voter"]
                            and row["voter_count"] == 3
                            for row in stores[member].get("group_statuses", [])
                        )
                        for member in members
                    ):
                        break
                    shards.append(
                        {
                            "group_id": group,
                            "start_key": range_["start_key"],
                            "members": members,
                            "writer": stores[members[0]]["api_url"],
                            "reader": stores[members[1]]["api_url"],
                        }
                    )
                if len(shards) != 2:
                    time.sleep(0.2)
                    continue
                assert set(shards[0]["members"]).isdisjoint(shards[1]["members"]), (
                    shards
                )
                assert_grouped_source_publication(cluster, shards)
                return intents
            # Raft can publish the first placement intent before its peers.
            # Poll within the existing setup deadline, outside timed work.
            if placement_intents_complete(intents, ids):
                if mixed_profile != "custom_schema":
                    placed = readiness.placed(last)
                    indexes = json.loads(placed["indexes_json"])
                    expected = set(MIXED_FULL_TEXT_INDEXES.get(mixed_profile, ()))
                    assert set(indexes) == expected, placed
                assert len(intents) == data_voters, intents
                groups = {intent["record"]["group_id"] for intent in intents}
                if quepaxa_data:
                    assert all(
                        intent["record"]["bootstrap_mode"] == "quepaxa_genesis"
                        for intent in intents
                    ), intents
                    marker = f"quepaxa-data-admitted-{next(iter(groups))}"
                    if all(
                        any((cluster.root / f"data-{i}").rglob(marker)) for i in ids
                    ):
                        if data_voters == 5:
                            shard = next(iter(groups))
                            if not all(
                                any(
                                    row["group_id"] == shard
                                    and row["local_voter"]
                                    and row["voter_count"] == data_voters
                                    and row["voter_set_known"]
                                    for row in stores[voter].get("group_statuses", [])
                                )
                                for voter in ids
                            ):
                                time.sleep(0.2)
                                continue
                            if voter_replacement in ("automatic", "outage"):
                                assert_five_voter_replacement(stores, intents)
                            elif voter_replacement == "live-snapshot-repair":
                                (table,) = last["tables"]
                                assert_live_voter_snapshot_repair(
                                    stores, shard, table["name"]
                                )
                            else:
                                assert_five_voter_data(stores, shard)
                            return intents
                        if voter_rejoin:
                            assert_voter_rejoin(stores, next(iter(groups)), 100)
                            return intents
                        if sql_sequence:
                            assert_public_sql_sequence_recovery(
                                cluster,
                                {i: stores[i]["api_url"] for i in ids},
                                metadata_backend,
                            )
                            return intents
                        if (
                            sql_ddl
                            or sql_drop
                            or sql_fk
                            or sql_session
                            or sql_validation_cli
                        ):
                            assert_public_sql_recovery(
                                cluster,
                                processes,
                                {i: stores[i]["api_url"] for i in ids},
                                start_data,
                                metadata_backend=metadata_backend,
                                placement_backend="quepaxa",
                                sql_drop=sql_drop,
                                sql_fk=sql_fk,
                                sql_fk_partition=sql_fk_partition,
                                sql_session=sql_session,
                                sql_temp_cli=sql_temp_cli,
                                native_fk_recovery_faults=native_fk_recovery_faults,
                                sql_validation_cli=sql_validation_cli,
                                sql_unique_index_cli=sql_unique_index_cli,
                                journaled_ddl=journaled_ddl,
                            )
                            require_live_catalog_voters(cluster)
                            return intents
                        if worker_probe is not None:
                            run_worker_probe(stores)
                            return intents
                        if initial_roots is not None:
                            assert last["status"]["metadata_incarnation"] == incarnation
                            if placed_id is None:
                                (placed_id,) = (
                                    row["table_id"]
                                    for row in last["ranges"]
                                    if row["group_id"] in groups
                                )
                            if not replacement_table_ready(
                                last,
                                stores,
                                next(iter(groups)),
                                placed_id,
                                relational_replacement,
                            ):
                                time.sleep(0.2)
                                continue
                        writer = stores[100]["api_url"]
                        batch = {
                            "inserts": {"first": {"count": 1}},
                            "sync_level": "write",
                        }
                        if verify_encrypted_replacement:
                            batch["inserts"]["first"]["label"] = secrets.token_hex(24)
                        write_headers = (
                            {
                                "Content-Type": "application/json",
                                "Idempotency-Key": f"{next(iter(groups))}:before-replacement",
                            }
                            if voter_replacement
                            else None
                        )
                        status, body = json_request(
                            writer + "/db/v1/tables/placed/batch",
                            "POST",
                            batch,
                            headers=write_headers,
                            timeout=35,
                        )
                        assert (
                            status == 201 and json.loads(body)["status"] == "committed"
                        ), (status, body)
                        original_receipt = json.loads(body)
                        if disk_full_scope:
                            assert_public_data_disk_full(
                                stores, next(iter(groups)), ids[1]
                            )
                            return intents
                        if public_read_history_writers:
                            assert_public_read_history(stores, 100)
                            return intents
                        if mixed_voter_crash:
                            assert_public_voter_crash(stores, 100, next(iter(groups)))
                            return intents
                        peer = stores[101]["api_url"]
                        mixed_keys = []
                        catalog_receipts = []
                        if mixed_rows is not None:
                            checkpoints = list(
                                (cluster.root / "data-100").rglob("quepaxa-applied.v1")
                            )
                            assert len(checkpoints) == 1, checkpoints
                            mixed_keys, catalog_receipts = measure_public_mixed_rows(
                                writer,
                                [
                                    stores[voter]["api_url"]
                                    for voter in (101, 102)[:read_voters]
                                ],
                                "quepaxa",
                                *mixed_rows,
                                metadata_backend=metadata_backend,
                                checkpoint=checkpoints[0],
                                profile=mixed_profile,
                                row_lifecycle=mixed_row_lifecycle,
                                contended=mixed_contended,
                                catalog_creates=mixed_catalog_creates,
                                catalog_concurrency=mixed_catalog_concurrency,
                                catalog_kind=mixed_catalog_kind,
                                catalog_crash=mixed_catalog_crash,
                                catalog_cluster=cluster,
                                **voter_sampling(),
                                write_admission_limit=write_admission_limit,
                                read_concurrency=read_concurrency,
                            )
                            mixed_applied_cut = quepaxa_applied_index(checkpoints[0])
                            if node not in cluster.processes:
                                node = min(cluster.processes)
                        read_path = "/db/v1/tables/placed/documents/first?consistency=read_index"
                        status, body = json_request(peer + read_path, "GET")
                        assert status == 200 and json.loads(body)["count"] == 1, (
                            status,
                            body,
                        )
                        if voter_replacement:
                            if voter_replacement in (
                                "mounted-compaction",
                                "concurrent-compaction",
                                "scheduled-compaction",
                                "windowed-compaction",
                            ):
                                assert_mounted_compaction(
                                    stores,
                                    next(iter(groups)),
                                    read_path,
                                    mode=voter_replacement,
                                )
                            else:
                                assert_voter_replacement(
                                    last,
                                    intents,
                                    batch,
                                    write_headers,
                                    read_path,
                                    original_receipt,
                                )
                            return intents
                        if mixed_keys:
                            restarted = recover_mixed_rows(
                                stores,
                                (101, 102),
                                read_path,
                                mixed_keys,
                                mixed_applied_cut,
                            )
                        else:
                            restarted = cold_open_data_majority(
                                stores, (101, 102), read_path
                            )
                        left = restarted[101]["api_url"]
                        right = restarted[102]["api_url"]
                        verify_identified_delete(
                            left, right, next(iter(groups)), read_path
                        )
                        batch_path = "/db/v1/tables/placed/batch"
                        status, body = json_request(
                            right + batch_path,
                            "POST",
                            {"inserts": {"first": {"count": 2}}, "sync_level": "write"},
                            timeout=35,
                        )
                        assert (
                            status == 201 and json.loads(body)["status"] == "committed"
                        ), (status, body)
                        status, body = json_request(left + read_path, "GET")
                        assert status == 200 and json.loads(body)["count"] == 2, (
                            status,
                            body,
                        )
                        assert_scan_and_query(left, right, 2)
                        assert_public_schema_update(left)
                        assert_sql_read(right, 2)
                        assert_identified_batch_from_unplaced_node(
                            next(iter(groups)), right, read_path
                        )
                        assert_public_index_lifecycle(left, right, 3)
                        status, body = json_request(
                            left + batch_path,
                            "POST",
                            {"deletes": ["first"], "sync_level": "write"},
                            timeout=35,
                        )
                        assert status == 201 and json.loads(body)["deleted"] == 1, (
                            status,
                            body,
                        )
                        status, body = json_request(right + read_path, "GET")
                        assert status == 404, (status, body)
                        verify_mixed_catalog((left, right), catalog_receipts)
                        assert_quorum_loss_reads(
                            left, 102, next(iter(groups)), read_path
                        )
                        return intents
                    time.sleep(0.2)
                    continue
                members = {
                    i: next(
                        (
                            report
                            for report in stores[i]["group_statuses"]
                            if report["group_id"] in groups
                            and report["local_voter"]
                            and report["voter_count"] == len(ids)
                        ),
                        None,
                    )
                    for i in ids
                }
                leaders = [
                    i
                    for i, report in members.items()
                    if report and report["local_leader"]
                ]
                if all(members.values()) and len(leaders) == 1:
                    if worker_probe is not None:
                        run_worker_probe(stores)
                        return intents
                    if voter_rejoin:
                        assert_voter_rejoin(stores, next(iter(groups)), leaders[0])
                        return intents
                    if sql_sequence:
                        assert_public_sql_sequence_recovery(
                            cluster,
                            {i: stores[i]["api_url"] for i in ids},
                            metadata_backend,
                        )
                        return intents
                    if (
                        sql_validation_cli
                        or sql_fk
                        or sql_session
                        or sql_ddl
                        or sql_drop
                    ):
                        assert_public_sql_recovery(
                            cluster,
                            processes,
                            {i: stores[i]["api_url"] for i in ids},
                            start_data,
                            metadata_backend=metadata_backend,
                            placement_backend="raft",
                            sql_drop=sql_drop,
                            sql_fk=sql_fk,
                            sql_fk_partition=sql_fk_partition,
                            sql_session=sql_session,
                            sql_temp_cli=sql_temp_cli,
                            native_fk_recovery_faults=native_fk_recovery_faults,
                            sql_validation_cli=sql_validation_cli,
                            sql_unique_index_cli=sql_unique_index_cli,
                            journaled_ddl=journaled_ddl,
                        )
                        require_live_catalog_voters(cluster)
                        return intents
                    leader = leaders[0]
                    status, body = json_request(
                        stores[leader]["api_url"] + "/db/v1/tables/placed/batch",
                        "POST",
                        {"inserts": {"first": {"count": 1}}, "sync_level": "write"},
                        timeout=35,
                    )
                    assert status == 201, (status, body)
                    result = json.loads(body)
                    assert (
                        result["status"] == "committed" and result["inserted"] == 1
                    ), (
                        status,
                        body,
                    )
                    if disk_full_scope:
                        assert_public_data_disk_full(stores, next(iter(groups)), leader)
                        return intents
                    if public_read_history_writers:
                        assert_public_read_history(stores, leader)
                        return intents
                    if mixed_voter_crash:
                        assert_public_voter_crash(stores, leader, next(iter(groups)))
                        return intents
                    followers = [i for i in ids if i != leader]
                    follower = followers[0]
                    catalog_receipts = []
                    if mixed_rows is not None:
                        mixed_keys, catalog_receipts = measure_public_mixed_rows(
                            stores[leader]["api_url"],
                            [
                                stores[voter]["api_url"]
                                for voter in followers[:read_voters]
                            ],
                            "raft",
                            *mixed_rows,
                            metadata_backend=metadata_backend,
                            profile=mixed_profile,
                            row_lifecycle=mixed_row_lifecycle,
                            contended=mixed_contended,
                            catalog_creates=mixed_catalog_creates,
                            catalog_concurrency=mixed_catalog_concurrency,
                            catalog_kind=mixed_catalog_kind,
                            catalog_crash=mixed_catalog_crash,
                            catalog_cluster=cluster,
                            **voter_sampling(),
                            write_admission_limit=write_admission_limit,
                            read_concurrency=read_concurrency,
                        )
                        if node not in cluster.processes:
                            node = await_raft_metadata_leader(cluster)
                        read_path = "/db/v1/tables/placed/documents/first?consistency=read_index"
                        stores = recover_mixed_rows(
                            stores, followers, read_path, mixed_keys
                        )
                        leader, follower = followers
                    status, body = json_request(
                        stores[follower]["api_url"]
                        + "/db/v1/tables/placed/documents/first?consistency=read_index",
                        "GET",
                    )
                    assert status == 200 and json.loads(body)["count"] == 1, (
                        status,
                        body,
                    )
                    verify_identified_delete(
                        stores[leader]["api_url"],
                        stores[follower]["api_url"],
                        next(iter(groups)),
                        read_path,
                    )
                    assert_scan_and_query(
                        stores[follower]["api_url"], stores[follower]["api_url"], 1
                    )
                    assert_public_schema_update(stores[leader]["api_url"])
                    assert_sql_read(stores[follower]["api_url"], 1)
                    assert_public_index_lifecycle(
                        stores[leader]["api_url"], stores[follower]["api_url"], 1
                    )
                    verify_mixed_catalog(
                        (stores[leader]["api_url"], stores[follower]["api_url"]),
                        catalog_receipts,
                    )
                    assert_quorum_loss_reads(
                        stores[leader]["api_url"],
                        follower,
                        next(iter(groups)),
                        read_path,
                    )
                    return intents
            time.sleep(0.2)
        if not table_created:
            registered = (
                []
                if last is None
                else [s["store_id"] for s in last["stores"] if s["status_generation"]]
            )
            raise AssertionError(
                f"CREATE did not complete (status={creation_status}, "
                f"registered={registered}, expected={ids})"
            )
        if last is not None:
            # Distinguish a stalled installation from a missing placement
            # without dumping schemas or root enrollment material.
            table = readiness.placed(last)
            if table is None:
                raise AssertionError("Committed placement has no catalog table")
            if table.get("requires_statement_timeline") and not table.get(
                "statement_timeline"
            ):
                raise AssertionError(
                    f"Statement activation pending for table {table['table_id']} "
                    f"on {len(last['placement_intents'])} placements"
                )
        observed = None if last is None else last["placement_intents"]
        raise AssertionError(f"Data nodes did not report the placed shard: {observed}")
    except Exception as err:
        if mixed_rows:
            print(
                "Voter write evidence:",
                json.dumps(
                    {i: write_failure_evidence(path) for i, path in logs.items()}
                ),
                file=sys.stderr,
            )
        output = {
            i: path.read_text(errors="replace")[-3500:] for i, path in logs.items()
        }
        metadata_logs = {
            i: (proc.poll(), cluster.logs[i].read_text(errors="replace")[-3500:])
            for i, proc in cluster.processes.items()
        }
        raise AssertionError(
            f"Shard exercise failed: {err}. Metadata voters: {metadata_logs}. Data logs: {output}"
        ) from err
    finally:
        try:
            for proc in processes.values():
                if proc.poll() is None:
                    proc.kill()
            for proc in processes.values():
                proc.wait(timeout=15)
            if native_fk_recovery_faults is not None:
                native_fk_recovery_faults.close()
        finally:
            fault_resources.close()


def await_catalog_work_generation(cluster, node):
    marker = f"QuePaxa metadata work assigned node={node} generation="
    cluster.wait_for(node, marker)
    return max(
        int(line.partition(marker)[2].split()[0])
        for line in cluster.logs[node].read_text(errors="replace").splitlines()
        if marker in line
    )


def exercise(
    binary,
    root,
    data_binary=None,
    quepaxa_data=False,
    *,
    mixed_rows=None,
    mixed_profile="custom_schema",
    mixed_row_lifecycle=False,
    follower_data_binary=None,
    write_admission_limit=None,
    read_concurrency=None,
    read_voters=1,
):
    with MetadataCluster(str(binary), root) as cluster:
        cluster.credentials.update(
            ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE="enforce",
            ANTFLY_SETTING_AUTHORITY_SECRET=secrets.token_hex(32),
            ANTFLY_SETTING_AUTHORITY_ISSUER="quepaxa-qualification-settings",
        )

        def provision(node):
            cluster.start(
                node,
                "provision",
                catalog=True,
                initial_placement=False,
                placement_backend="raft",
            )

        provision(1)
        await_ready(cluster, (1,), expected=503)
        for node in (2, 3):
            provision(node)
        await_ready(cluster, (1, 2, 3))

        original_work_generation = await_catalog_work_generation(cluster, 1)
        head_route = "/metadata/v1/head"
        status, body = request(cluster, 1, "GET", head_route)
        assert status == 200, (status, body)
        original_head = json.loads(body)
        status, body = request(cluster, 1, "GET", "/metadata/v1/runtime-topology")
        assert status == 200, (status, body)
        topology = json.loads(body)
        for field in ("metadata_group_id", "metadata_incarnation"):
            assert topology[field] == original_head[field], topology
        assert topology["metadata_raft_role"] == "absent", topology
        assert topology.get("metadata_raft_leader_id") is None, topology

        status_route = "/metadata/v1/status"
        status, body = request(cluster, 1, "GET", status_route, signed=False)
        assert status == 403, (status, body)
        status, body = request(cluster, 1, "GET", status_route)
        assert status == 200, (status, body)
        initial_status = json.loads(body)
        for field in ("metadata_group_id", "metadata_incarnation"):
            assert initial_status[field] == topology[field], initial_status
        assert initial_status["metadata_raft_role"] == "absent", initial_status
        assert initial_status["metadata_epoch"] > 0, initial_status

        table = "/internal/v1/tables/qualified"
        status, body = request(cluster, 1, "POST", table, {}, signed=False)
        assert status == 403, (status, body)
        status, body = request(cluster, 1, "POST", table, {})
        assert status == 201, (status, body)
        status, body = request(cluster, 1, "GET", status_route)
        assert status == 200, (status, body)
        assert json.loads(body)["metadata_epoch"] > initial_status["metadata_epoch"], (
            body
        )
        readiness_route = "/internal/v1/catalog/store-root-readiness"
        status, body = request(cluster, 1, "POST", readiness_route, {})
        assert status == 200, (status, body)
        activated = json.loads(body)["activated_version"]
        assert activated > 0
        registration = {
            "node_id": 99,
            "store_id": 99,
            "reporter_incarnation": 10,
            "replica_root_incarnation": 17,
            "api_url": "http://data.local:8080",
        }
        status, body = request(
            cluster, 1, "POST", "/internal/v1/nodes", registration, signed=False
        )
        assert status == 403, (status, body)
        status, body = request(
            cluster, 1, "POST", "/internal/v1/nodes", {**registration, "store_id": 98}
        )
        assert status == 400, (status, body)
        status, body = request(cluster, 1, "POST", "/internal/v1/nodes", registration)
        assert status == 202, (status, body)
        update_route = "/internal/v1/nodes/99/status/update"
        report = {
            "store_id": 99,
            "reporter_incarnation": 10,
            "status_generation": 1,
            "group_statuses": [{"group_id": 700, "raft_term": 1}],
        }
        update = {"sequence": 1, "report": report}
        status, body = request(cluster, 1, "POST", update_route, update, signed=False)
        assert status == 403, (status, body)
        status, body = request(cluster, 1, "POST", update_route, update)
        assert status == 200, (status, body)
        cursor = json.loads(body)
        admin_route = "/internal/v1/catalog/linearizable-snapshot"
        definition = assert_definition_changes(
            cluster, 1, table, admin_route, original_head, other_node=2
        )
        route = "/internal/v2/catalog/linearizable-table-routing-snapshot"
        lookup = {"table_name": "qualified"}
        status, body = request(cluster, 1, "POST", route, lookup)
        assert status == 200, (status, body)
        original = json.loads(body)["tables"]
        assert len(original) == 1, original
        status, body = request(cluster, 1, "POST", admin_route, {}, signed=False)
        assert status == 403, (status, body)
        status, body = request(cluster, 1, "POST", admin_route, {})
        assert status == 200, (status, body)
        admin_original = json.loads(body)
        assert len(admin_original["tables"]) == 1, admin_original
        assert len(admin_original["nodes"]) == 1, admin_original
        assert len(admin_original["stores"]) == 1, admin_original
        for node in (1, 2, 3):
            cluster.stop(node)

        cluster.start(1)
        assert cluster.processes[1].wait(timeout=15) != 0
        assert "QuePaxaCatalogRoot" in cluster.logs[1].read_text()
        del cluster.processes[1]
        for node in (2, 3):
            cluster.start(
                node,
                "recover",
                catalog=True,
                initial_placement=data_binary is not None,
                placement_backend="quepaxa" if quepaxa_data else "raft",
            )
        await_ready(cluster, (2, 3))
        recovered_work_generation = await_catalog_work_generation(cluster, 2)
        assert recovered_work_generation > original_work_generation, (
            original_work_generation,
            recovered_work_generation,
        )
        status, body = request(cluster, 2, "GET", head_route)
        assert status == 200, (status, body)
        recovered_head = json.loads(body)
        for field in ("metadata_group_id", "metadata_incarnation"):
            assert recovered_head[field] == original_head[field], recovered_head
        status, body = request(cluster, 2, "POST", route, lookup)
        assert status == 200 and json.loads(body)["tables"] == original, (status, body)
        status, body = request(cluster, 2, "POST", admin_route, {})
        assert status == 200, (status, body)
        recovered = json.loads(body)
        for collection in ("tables", "nodes", "stores", "schema_progresses"):
            assert recovered[collection] == admin_original[collection], recovered
        assert recovered["tables"] == [definition], recovered
        status, body = request(cluster, 2, "POST", readiness_route, {})
        assert status == 200 and json.loads(body)["activated_version"] == activated
        for voter in (2, 3):
            retirement_queue = catalog_call(
                cluster, voter, {"table_retirement_queue": 0}
            )
            assert retirement_queue == {"next": 0, "lookup": None}, retirement_queue
        status, body = request(cluster, 2, "POST", update_route, update)
        assert status == 200 and json.loads(body) == cursor, (status, body)
        newer_report = {
            **report,
            "status_generation": 2,
            "group_statuses": [{"group_id": 700, "raft_term": 2}],
        }
        next_update = {"sequence": 2, "base": cursor, "report": newer_report}
        status, body = request(cluster, 2, "POST", update_route, next_update)
        assert status == 200 and json.loads(body)["sequence"] == 2, (status, body)
        status, body = request(cluster, 3, "POST", update_route, update)
        assert status == 409, (status, body)
        status, body = request(cluster, 3, "DELETE", table)
        assert status == 200, (status, body)
        status, body = request(cluster, 2, "POST", route, lookup)
        assert status == 200 and json.loads(body)["tables"] == [], (status, body)
        if data_binary is not None:
            placement = assert_initial_placement(
                cluster,
                data_binary,
                2,
                admin_route,
                quepaxa_data,
                mixed_rows=mixed_rows,
                mixed_profile=mixed_profile,
                mixed_row_lifecycle=mixed_row_lifecycle,
                follower_data_binary=follower_data_binary,
                write_admission_limit=write_admission_limit,
                read_concurrency=read_concurrency,
                read_voters=read_voters,
            )
            for node in (2, 3):
                cluster.stop(node)
            for node in (2, 3):
                cluster.start(
                    node,
                    "recover",
                    catalog=True,
                    initial_placement=True,
                    placement_backend="quepaxa" if quepaxa_data else "raft",
                )
            await_ready(cluster, (2, 3))
            status, body = request(cluster, 3, "POST", admin_route, {})
            assert status == 200, (status, body)
            recovered_placement = {
                intent["record"]["local_node_id"]: intent
                for intent in json.loads(body)["placement_intents"]
            }
            assert recovered_placement == {
                intent["record"]["local_node_id"]: intent for intent in placement
            }, recovered_placement
        assert await_catalog_work_generation(cluster, 2) == recovered_work_generation
        cluster.stop(3)
        cluster.wait_for(
            2, f"QuePaxa metadata work suspended generation={recovered_work_generation}"
        )
        status, body = request(cluster, 2, "GET", status_route)
        assert status == 200, (status, body)
        local_status = json.loads(body)
        assert (
            local_status["metadata_epoch"] >= admin_original["status"]["metadata_epoch"]
        )
        assert local_status["metadata_raft_role"] == "absent", local_status
        status, body = request(cluster, 2, "POST", route, lookup)
        assert status == 503, (status, body)
        status, body = request(cluster, 2, "POST", admin_route, {})
        assert status == 503, (status, body)
        status, body = request(cluster, 2, "POST", readiness_route, {})
        assert status == 503, (status, body)
        status, body = request(cluster, 2, "POST", "/internal/v1/nodes", registration)
        assert status == 503, (status, body)
        status, body = request(cluster, 2, "POST", update_route, next_update)
        assert status == 503, (status, body)
        status, body = request(
            cluster,
            2,
            "POST",
            table + "/schema:mutate",
            {},
            headers={"X-Antfly-Schema-Mutation-Mode": "replace"},
        )
        assert status == 503, (status, body)


class SqlCatalogFixture:
    def __init__(self, cluster):
        self.cluster = cluster

    def prepare(self, voter, name, description):
        return self.read_sql_catalog(
            voter,
            {
                "sql_catalog_prepare": {
                    "request": {
                        "mutation": {
                            "kind": "table",
                            "action": "create",
                            "name": name,
                        },
                        "physical_name": f"table:{name}",
                        "create_table_json": json.dumps({"description": description}),
                    },
                    "nonce": list(os.urandom(16)),
                },
            },
            retry_errors=(
                b"CatalogOccupancyNotReady",
                b"CatalogPublicationProofPending",
            ),
        )

    @staticmethod
    def outcome(headers):
        values = headers.get_all("X-Antfly-Raft-Mutation-Outcome", ())
        return values[0] if len(values) == 1 else None

    def created(self, response):
        # A committed journal entry can record a semantic rejection.
        status, body, headers = response
        outcome = self.outcome(headers)
        assert (status, outcome) == (200, "committed-v1"), (status, outcome, body[:300])
        receipt = json.loads(body)
        assert isinstance(receipt, dict) and receipt.keys() == {"success"}, receipt
        return receipt

    def rejoin_create_decoder(self, command, leader, writer, survivors):
        # A fresh Raft table reserves a statement timeline. A numeric floor or
        # even the previous split activation cannot replace live decoder votes.
        status, body, headers = self.submit(leader, command)
        assert (
            status == 426
            and body == b"TableTopologyProtocolUpgradeRequired"
            and self.outcome(headers) == "not-proposed-v1"
        ), (status, body)
        for voter in survivors:
            assert self.observe(voter, command) is None
        start_catalog_voter(
            self.cluster, writer, "raft", "recover", "raft", initial_placement=False
        )
        await_ready(self.cluster, (writer, *survivors))
        return await_raft_metadata_leader(self.cluster)

    def exercise_query_source(self, voter):
        history = []
        for mutation in (
            {
                "action": "create",
                "name": "history",
                "source_json": json.dumps(
                    {
                        "union": [
                            {"table": "catalog_quorum_loss"},
                            {"table": "lost_catalog_reply"},
                        ]
                    }
                ),
            },
            {"action": "rename", "name": "history", "new_name": "archive"},
            {"action": "drop", "name": "archive"},
        ):
            command = self.read_sql_catalog(
                voter,
                {
                    "sql_catalog_prepare": {
                        "request": {"mutation": {"kind": "query_source", **mutation}},
                        "nonce": list(os.urandom(16)),
                    }
                },
            )
            status, body, _ = self.submit(voter, command)
            assert status == 200 and "success" in json.loads(body), (status, body)
            history.append((command, json.loads(body)))
        return history

    def observe(self, voter, command):
        return self.read_sql_catalog(voter, self.observation(command))

    @staticmethod
    def observation(command):
        mutation = command["mutation"]
        digest = hashlib.sha256(
            b"antfly:sql-catalog-command:v1"
            + json.dumps(command, separators=(",", ":")).encode()
        ).digest()
        return {
            "sql_catalog_outcome": {
                "admission": command["sql_catalog_admission"],
                "target": {
                    key: mutation[key]
                    for key in (
                        "kind",
                        "action",
                        "database",
                        "namespace",
                        "name",
                        "table_id",
                    )
                },
                "expected_revision": command["expected_revision"],
                "digest": list(digest),
            },
        }

    def sql_catalog(self, voter, query):
        endpoint = self.cluster.cluster[str(voter)]["orchestration_url"]
        return json_response(
            endpoint + "/internal/v1/system-catalog",
            "POST",
            query,
            headers={
                "X-Antfly-Trusted-Principal": service_token(self.cluster.credentials),
                "X-Antfly-Setting-Grant": setting_grant(
                    self.cluster.credentials, query, "admin"
                ),
                "X-Antfly-Raft-Mutation-Remaining-Ms": "5000",
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            },
            timeout=12,
        )

    def read_sql_catalog(self, voter, query, *, retry_errors=()):
        # A ready process may still be waiting for a quorum snapshot.
        # Prepare and outcome queries are read-only. Keep the original nonce
        # and deadline, and never extend this retry to mutation submission.
        assert query.keys() in ({"sql_catalog_prepare"}, {"sql_catalog_outcome"})
        retry_errors = (*retry_errors, b"MetadataSnapshotUnavailable")
        if "sql_catalog_prepare" in query:
            # The decoder activation may have committed. Preparation cannot
            # submit the user's DDL, so re-read with exactly the same nonce.
            retry_errors += (b"MetadataMutationOutcomeUnknown",)
        deadline = time.monotonic() + 15
        while True:
            status, body, headers = self.sql_catalog(voter, query)
            if status == 200:
                return json.loads(body)
            assert (
                status == 503
                and (body in retry_errors or self.outcome(headers) == "not-applied-v1")
                and time.monotonic() < deadline
            ), (voter, status, body[:300])
            time.sleep(0.1)

    def submit(self, voter, command):
        deadline = time.monotonic() + 30
        while True:
            status, body, headers = self.sql_catalog(
                voter, {"sql_catalog_mutate": command}
            )
            if status != 503 or self.outcome(headers) not in (
                "not-applied-v1",
                "not-proposed-v1",
            ):
                return status, body, headers
            assert time.monotonic() < deadline, (voter, status, body)
            time.sleep(0.05)


def exercise_catalog_lost_reply(binary, root, metadata_backend):
    with (
        ExitStack() as resources,
        MetadataCluster(str(binary), root, log_dir=root) as cluster,
    ):
        cluster.credentials.update(
            ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE="enforce",
            ANTFLY_SETTING_AUTHORITY_SECRET=secrets.token_hex(32),
            ANTFLY_SETTING_AUTHORITY_ISSUER="catalog-lost-reply-qualification",
        )
        placement_backend = metadata_backend
        voters = (1, 2, 3)
        for voter in voters:
            start_catalog_voter(
                cluster,
                voter,
                metadata_backend,
                "provision",
                placement_backend,
                initial_placement=False,
            )
        await_ready(cluster, voters)
        catalog = SqlCatalogFixture(cluster)
        writer = (
            await_raft_metadata_leader(cluster) if metadata_backend == "raft" else 1
        )
        survivors = tuple(voter for voter in voters if voter != writer)

        committed_description = "committed before the response disconnected"
        committed = catalog.prepare(writer, "lost_catalog_reply", committed_description)
        assert catalog.observe(writer, committed) is None
        release = Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            try:
                task, upstream = start_dropped_http_reply(
                    pool,
                    resources,
                    release,
                    committed,
                    lambda command: catalog.submit(writer, command),
                )
                receipt = catalog.created(upstream)
                pending_description = (
                    "submitted while only one metadata voter was reachable"
                )
                pending = catalog.prepare(
                    writer, "catalog_quorum_loss", pending_description
                )
                assert not task.done(), (
                    "the reply disconnected before the writer was killed"
                )
                cluster.stop(writer)
            finally:
                release.set()
            task.result()

        solo, offline = survivors
        cluster.stop(offline)
        snapshot_path = "/internal/v1/catalog/linearizable-snapshot"
        snapshot_status, body = request(cluster, solo, "POST", snapshot_path, {})
        assert snapshot_status in (503, 504), (snapshot_status, body[:300])
        isolated_receipt_status, isolated_receipt_body, _ = catalog.sql_catalog(
            solo, catalog.observation(committed)
        )
        assert isolated_receipt_status in (503, 504), (
            isolated_receipt_status,
            isolated_receipt_body[:300],
        )
        status, body, headers = catalog.sql_catalog(
            solo, {"sql_catalog_mutate": pending}
        )
        assert status in (503, 504), (status, body[:300])
        isolated_outcome = catalog.outcome(headers)

        restart_catalog_majority(
            cluster,
            placement_backend,
            metadata_backend=metadata_backend,
            voters=survivors,
            initial_placement=False,
        )
        current = (
            await_raft_metadata_leader(cluster) if metadata_backend == "raft" else solo
        )
        assert catalog.observe(current, committed) == receipt
        replay = catalog.submit(current, committed)
        assert catalog.created(replay) == receipt
        pending_receipt = catalog.observe(current, pending)
        if isolated_outcome in ("not-proposed-v1", "not-applied-v1"):
            assert pending_receipt is None, pending_receipt
        # The original receipt must be available with the writer still down.
        # Only a *new* Raft reservation needs all the statement decoders online.
        rejoined = metadata_backend == "raft" and pending_receipt is None
        if rejoined:
            current = catalog.rejoin_create_decoder(pending, current, writer, survivors)
        retried = catalog.created(catalog.submit(current, pending))
        assert pending_receipt is None or pending_receipt == retried
        if rejoined:
            # Keep the query-source changes and second cold recovery on the
            # original survivors, even if the returning process won an election.
            cluster.stop(writer)
            current = await_raft_metadata_leader(cluster)
        assert catalog.observe(current, pending) == retried

        def verify_tables(voter):
            status, body = request(cluster, voter, "POST", snapshot_path, {})
            assert status == 200, (voter, status, body[:300])
            tables = {row["name"]: row for row in json.loads(body)["tables"]}
            for command, description in (
                (committed, committed_description),
                (pending, pending_description),
            ):
                target = command["mutation"]
                row = tables.get(target["storage_name"])
                assert row is not None, (voter, target["storage_name"], sorted(tables))
                assert (
                    row["table_id"] == target["table_id"]
                    and row["description"] == description
                ), row

        source_history = catalog.exercise_query_source(current)
        verify_tables(current)
        restart_catalog_majority(
            cluster,
            placement_backend,
            metadata_backend=metadata_backend,
            voters=survivors,
            initial_placement=False,
        )
        for voter in survivors:
            verify_tables(voter)
        for voter in survivors:
            assert catalog.observe(voter, committed) == receipt
            assert catalog.observe(voter, pending) == retried
            for command, result in source_history:
                assert catalog.observe(voter, command) == result
        print(
            json.dumps(
                {
                    "phase": "metadata_catalog_lost_reply",
                    "query_source_receipts": len(source_history),
                    "create_decoder_rejoined": rejoined,
                    "backend": metadata_backend,
                    "stopped_writer": writer,
                    "cold_voters": survivors,
                    "lost_reply_upstream_status": 200,
                    "isolated_read_status": snapshot_status,
                    "isolated_mutation_outcome": isolated_outcome,
                    "isolated_mutation_recovered_before_retry": pending_receipt
                    is not None,
                    "recovered_receipts": 2,
                    "receipt_voters": survivors,
                    "isolated_receipt_status": isolated_receipt_status,
                    "isolated_receipt_error": isolated_receipt_body.decode(),
                    "table_snapshot_voters": survivors,
                    "table_ids": [
                        committed["mutation"]["table_id"],
                        pending["mutation"]["table_id"],
                    ],
                    "receipts": [receipt, retried],
                }
            ),
            flush=True,
        )


def exercise_catalog_disk_full(
    binary, root, *, compacted=False, projection_only=False, isolate_wal=False
):
    root.mkdir()
    full, writer, stopped = (2, 1, 3)
    home = root / str(full)
    pressure_volume = home
    if projection_only:
        pressure_volume = (
            home / "metadata" / "replicas" / "metadata" / "metadata-apply-store"
        )
    elif isolate_wal:
        pressure_volume = home / "metadata" / "replicas" / "wal"
    snapshot_path = "/internal/v1/catalog/linearizable-snapshot"
    outcome_header = "X-Antfly-Raft-Mutation-Outcome"
    with (
        ExitStack() as pressure,
        isolated_full_disk_volume(home) if pressure_volume == home else nullcontext(),
        MetadataCluster(str(binary), root, log_dir=root) as cluster,
    ):
        cluster.credentials.update(
            ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE="enforce",
            ANTFLY_SETTING_AUTHORITY_SECRET=secrets.token_hex(32),
            ANTFLY_SETTING_AUTHORITY_ISSUER="catalog-disk-pressure-qualification",
        )

        def start(voters, mode):
            for voter in voters:
                cluster.start(
                    voter,
                    mode,
                    catalog=True,
                    catalog_compact_after_entries=(
                        1
                        if compacted and voter == full and mode == "provision"
                        else None
                    ),
                )

        catalog = SqlCatalogFixture(cluster)
        prepare, observe, submit = catalog.prepare, catalog.observe, catalog.submit

        def tables(voter):
            deadline = time.monotonic() + 15
            while True:
                status, body = request(cluster, voter, "POST", snapshot_path, {})
                if status == 200:
                    return {row["name"]: row for row in json.loads(body)["tables"]}
                assert (
                    status == 503
                    and body == b"metadata authority unavailable"
                    and time.monotonic() < deadline
                ), (voter, status, body[:300])
                time.sleep(0.1)

        def success_receipt(status, body):
            assert status == 200, (status, body[:300])
            receipt = json.loads(body)
            assert isinstance(receipt, dict) and "success" in receipt, receipt
            return receipt

        def check_table(voter, command, description):
            target = command["mutation"]
            visible = tables(voter)
            row = visible.get(target["storage_name"])
            assert row is not None, (voter, target["storage_name"], sorted(visible))
            assert row["table_id"] == target["table_id"]
            assert row["description"] == description, "catalog description differs"

        start((full, writer, stopped), "provision")
        await_ready(cluster, (full, writer, stopped))
        if pressure_volume != home:
            # Enrollment requires an empty replica root. Isolate the chosen
            # initialized store while its voter is offline.
            cluster.stop(full)
            pressure.enter_context(
                isolate_initialized_store(pressure_volume, root / "store-before-mount")
            )
            start((full,), "recover")
            await_ready(cluster, (full,))
        # A cold catalog can still be populating the name registry when
        # prepare succeeds. A durable rejection belongs to that nonce. Only
        # start a fresh setup attempt after observing that exact rejection.
        deadline = time.monotonic() + 30
        while True:
            seed = prepare(
                writer, "before_pressure", "acknowledged before disk pressure"
            )
            status, body, _ = submit(writer, seed)
            if status != 200 or json.loads(body) != {
                "rejected": "CatalogOccupancyNotReady"
            }:
                seed_receipt = success_receipt(status, body)
                break
            assert observe(writer, seed) == json.loads(body), body
            assert time.monotonic() < deadline, body
            time.sleep(0.2)
        if compacted:
            for voter in (full, writer, stopped):
                assert observe(voter, seed) == seed_receipt
            deadline = time.monotonic() + 30
            while not any(home.rglob("quepaxa-voter-wal.v1")):
                assert time.monotonic() < deadline, cluster.logs[full].read_text()
                time.sleep(0.1)
        description = base64.b64encode(os.urandom(704 * 1024)).decode()
        pending = prepare(writer, "during_pressure", description)
        assert observe(writer, pending) is None
        cluster.stop(stopped)
        for voter in (full, writer):
            assert observe(voter, seed) == seed_receipt
            check_table(voter, seed, "acknowledged before disk pressure")
        # Pressure only the mounted filesystem. In the projection case the
        # consensus journal remains writable on the parent filesystem.
        offset = cluster.logs[full].stat().st_size
        reserve = (
            LINUX_SCRATCH_RESERVE_BYTES if sys.platform == "linux" else 6 * 1024 * 1024
        )
        filler = exhaust_scratch_volume(pressure_volume, reserve=reserve)
        assert cluster.processes[full].poll() is None, cluster.logs[full].read_text()

        status, body, headers = submit(writer, pending)
        outcome = headers.get(outcome_header)
        if projection_only:
            assert (status, outcome) == (200, "committed-v1"), (
                status,
                outcome,
                body[:300],
            )
            receipt = success_receipt(status, body)
            check_table(writer, pending, description)
            status, body = request(cluster, full, "POST", snapshot_path, {})
            assert status == 503, (status, body[:300])
            rejected = None
        else:
            assert (status, outcome) == (503, "unknown-v1"), (
                status,
                outcome,
                body[:300],
                cluster.processes[full].poll(),
                shutil.disk_usage(pressure_volume).free,
            )
            for voter in (writer, full):
                status, body = request(cluster, voter, "POST", snapshot_path, {})
                assert status == 503, (voter, status, body[:300])
            # Capture the refusal from the failed voter itself. Retrying a
            # proven refusal would poll a full disk until the test times out.
            status, body, headers = catalog.sql_catalog(
                full, {"sql_catalog_mutate": pending}
            )
            rejected = catalog.outcome(headers)
            assert (status, rejected) == (503, "not-proposed-v1"), (
                status,
                rejected,
                body,
            )

        deadline = time.monotonic() + 15
        while True:
            with cluster.logs[full].open("rb") as log:
                log.seek(offset)
                fault_log = log.read()
            durable_failures = [
                line
                for line in fault_log.splitlines()
                if b"lsm appendFileAbsolute" in line
                and b"/wal/" in line
                and b"err=NoSpaceLeft" in line
            ]
            if durable_failures or not projection_only or time.monotonic() >= deadline:
                break
            # A projection-only fault can commit on the healthy pair before
            # the affected voter reaches its own apply attempt.
            time.sleep(0.1)
            status, body = request(cluster, full, "POST", snapshot_path, {})
            assert status == 503, (status, body[:300])
        assert durable_failures and all(
            (b"/metadata-apply-store/" in line) == projection_only
            for line in durable_failures
        ), fault_log
        if projection_only:
            failed_sizes = [
                int(value)
                for line in durable_failures
                for value in re.findall(rb" bytes=(\d+) ", line)
            ]
            assert any(size >= len(description) for size in failed_sizes), fault_log
        assert cluster.processes[full].poll() is None

        start((stopped,), "recover")
        await_ready(cluster, (writer, stopped))
        if not projection_only:
            recovered = observe(writer, pending)
            status, body, _ = submit(writer, pending)
            receipt = success_receipt(status, body)
            assert recovered is None or recovered == receipt
        assert observe(stopped, pending) == receipt
        for voter in (writer, stopped):
            check_table(voter, pending, description)

        cluster.stop(writer)
        full_process = cluster.processes[full]
        space_restored_at = time.monotonic()
        restore_scratch_volume_space(filler)

        # The restored majority must include the same voter process. The
        # other healthy voter is offline throughout live recovery.
        deadline = time.monotonic() + 60
        for voter in (full, stopped):
            while True:
                assert (
                    cluster.processes[full] is full_process
                    and full_process.poll() is None
                )
                status, body = request(cluster, voter, "POST", snapshot_path, {})
                if status == 200:
                    break
                assert status == 503 and time.monotonic() < deadline, (
                    voter,
                    status,
                    body[:300],
                )
                time.sleep(0.1)
            assert observe(voter, pending) == receipt
            check_table(voter, pending, description)
        wal_reopened = (
            "QuePaxa disk-full catalog WAL reopened" in cluster.logs[full].read_text()
        )
        assert wal_reopened == (not projection_only)
        live = prepare(full, "after_live_recovery", "committed by the live majority")
        status, body, _ = submit(full, live)
        live_receipt = success_receipt(status, body)
        assert full_process.poll() is None
        live_recovery_ms = round((time.monotonic() - space_restored_at) * 1000, 3)
        check_table(stopped, live, "committed by the live majority")

        for voter in (full, stopped):
            cluster.stop(voter)
        start((full, stopped), "recover")
        await_ready(cluster, (full, stopped))
        for voter in (full, stopped):
            assert observe(voter, seed) == seed_receipt
            for command, original in ((pending, receipt), (live, live_receipt)):
                assert observe(voter, command) == original
                status, body, _ = submit(voter, command)
                assert status == 200 and json.loads(body) == original, (
                    voter,
                    status,
                    body,
                )
            check_table(voter, pending, description)
            check_table(voter, live, "committed by the live majority")
        fresh = prepare(full, "after_pressure", "committed by the restored majority")
        status, body, _ = submit(full, fresh)
        success_receipt(status, body)
        check_table(stopped, fresh, "committed by the restored majority")
        assert_storage_error_transport(cluster.logs[full], offset)
        print(
            json.dumps(
                {
                    "phase": "quepaxa_catalog_disk_full_recovery",
                    "compacted_catalog": compacted,
                    "projection_only": projection_only,
                    "wal_only": isolate_wal,
                    "attempted_mutation": outcome,
                    "fenced_voter_retry": rejected,
                    "live_recovered_voters": [full, stopped],
                    "space_restored_to_write_ms": live_recovery_ms,
                    "cold_voters": [full, stopped],
                    "acknowledged_receipts_recovered": 3,
                    "fresh_mutation_status": status,
                }
            ),
            flush=True,
        )


def exercise_five_voter_catalog(binary, root):
    first = (1, 2, 3)
    cold = (3, 4, 5)
    voters = (1, 2, 3, 4, 5)
    table = "/internal/v1/tables/qualified"
    snapshot = "/internal/v1/catalog/linearizable-snapshot"

    with MetadataCluster(str(binary), root, voters=len(voters)) as cluster:
        cluster.credentials["ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE"] = "enforce"

        def start(nodes, mode):
            for node in nodes:
                cluster.start(node, mode, catalog=True)

        def read_tables(node):
            status, body = request(cluster, node, "POST", snapshot, {})
            assert status == 200, (node, status, body)
            return json.loads(body)["tables"]

        start(voters[:2], "provision")
        await_ready(cluster, voters[:2], expected=503)
        start(voters[2:], "provision")
        await_ready(cluster, voters)
        original_owner = await_catalog_work_generation(cluster, 1)
        for node in (4, 5):
            cluster.stop(node)

        status, body = request(cluster, 1, "POST", table, {})
        assert status == 201, (status, body)
        original = read_tables(2)
        assert len(original) == 1 and original[0]["name"] == "qualified", original
        assert original[0]["table_id"] != 0, original
        for node in first:
            cluster.stop(node)

        # The cold majority shares one WAL with the write quorum.
        start(cold[:2], "recover")
        await_ready(cluster, cold[:2], expected=503)
        for method, path in (
            ("POST", snapshot),
            ("POST", "/internal/v1/tables/minority"),
        ):
            status, body = request(cluster, 4, method, path, {})
            assert status == 503, (method, path, status, body)
        start(cold[2:], "recover")
        await_ready(cluster, cold)
        recovered_owner = await_catalog_work_generation(cluster, 3)
        assert recovered_owner > original_owner, (original_owner, recovered_owner)
        for node in cold:
            entries = [
                entry for entry in read_tables(node) if entry["name"] == "qualified"
            ]
            assert entries == original, entries

        status, body = request(cluster, 5, "DELETE", table)
        assert status == 200, (status, body)
        start(voters[:2], "recover")
        await_ready(cluster, voters)
        for node in voters:
            assert "qualified" not in {entry["name"] for entry in read_tables(node)}

        cluster.stop(1)
        endpoints = cluster.cluster
        try:
            cluster.cluster = {str(node): endpoints[str(node)] for node in first}
            start((1,), "recover")
            assert cluster.processes[1].wait(timeout=15) != 0
            assert "ReplicaManifestMismatch" in cluster.logs[1].read_text()
            cluster.stop(1)
        finally:
            cluster.cluster = endpoints
        start((1,), "recover")
        await_ready(cluster, (1,))
        assert "qualified" not in {entry["name"] for entry in read_tables(1)}


def await_raft_metadata_leader(cluster):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        status, body = request(
            cluster, min(cluster.processes), "GET", "/metadata/v1/status"
        )
        assert status == 200, (status, body)
        leader = json.loads(body)["metadata_raft_leader_id"]
        if leader in cluster.processes:
            # Election status can report a leader before it can serve a
            # linearizable catalog read after the voters restart.
            status, body = request(
                cluster,
                leader,
                "POST",
                "/internal/v1/catalog/linearizable-snapshot",
                {},
            )
            if status == 200:
                if json.loads(body)["status"]["metadata_incarnation"] is not None:
                    return leader
            else:
                assert status == 503, (leader, status, body)
        time.sleep(0.1)
    raise AssertionError("Raft metadata did not elect a leader with a readable catalog")


def await_quepaxa_catalog_worker(cluster):
    assignment = re.compile(
        r"QuePaxa metadata work assigned node=(\d+) generation=(\d+)"
    )
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        observed = [
            (int(generation), int(node))
            for path in cluster.logs.values()
            for node, generation in assignment.findall(path.read_text(errors="replace"))
        ]
        if observed:
            _, node = max(observed)
            if node in cluster.processes and cluster.processes[node].poll() is None:
                return node
        time.sleep(0.1)
    raise AssertionError("QuePaxa metadata did not assign a live worker")


def catalog_sequence_identities(cluster, voter, names):
    # sequence_catalog.max_lookup_targets applies to each request. The setup
    # sequence is additional to the maximum 64 timed creates.
    identities = {}
    for offset in range(0, len(names), 64):
        page = names[offset : offset + 64]
        snapshot = catalog_call(
            cluster,
            voter,
            {
                "sql_sequence_snapshot": {
                    "targets": [{"table": name} for name in page],
                    "include_counters": False,
                }
            },
        )
        entries = snapshot["entries"]
        assert len(entries) == len(page), snapshot
        assert {entry["target"]["table"] for entry in entries} == set(page), snapshot
        for entry in entries:
            identities[entry["target"]["table"]] = entry["value"]["sequence"]["id"]
    assert len(set(identities.values())) == len(names) and all(identities.values()), (
        identities
    )
    return identities


def catalog_enum_identities(cluster, voter, names):
    identities = {}
    for name in names:
        snapshot = catalog_call(
            cluster, voter, {"sql_type_snapshot": {"targets": [{"table": name}]}}
        )
        assert snapshot["scopes"][0]["target"]["table"] == name, snapshot
        identities[name] = snapshot["found"]["record"]["identity"]["id"]
    assert len(set(identities.values())) == len(names) and all(identities.values())
    return identities


def check_unconfirmed_sequence(cluster, voter, receipt):
    # Absence here is an observation at this cut, never permission to replay.
    name = receipt["name"]
    snapshot = catalog_call(
        cluster,
        voter,
        {
            "sql_sequence_snapshot": {
                "targets": [{"table": name}],
                "include_counters": False,
            }
        },
    )
    (entry,) = snapshot["entries"]
    assert entry["target"]["table"] == name and entry["value"] == {"absent": {}}, entry


def verify_cold_catalog_objects(
    cluster, api_urls, receipts, metadata_backend, placement_backend, *, crashed, kind
):
    unresolved = [r for r in receipts if r["state"] == "unknown"]
    receipts = [r for r in receipts if r["state"] == "committed"]
    names = [receipt["name"] for receipt in receipts]
    assert len(set(names + [r["name"] for r in unresolved])) == len(names) + len(
        unresolved
    )
    live = (
        await_raft_metadata_leader(cluster)
        if metadata_backend == "raft"
        else min(cluster.processes)
    )
    read_identities = (
        catalog_sequence_identities if kind == "sequence" else catalog_enum_identities
    )
    identities = read_identities(cluster, live, names)
    assert identities == {
        receipt["name"]: int(receipt["object_id"]) for receipt in receipts
    }, identities
    cold_started = time.monotonic_ns()
    if not crashed:
        cluster.stop(1)
    survivors = tuple(sorted(cluster.processes))
    assert len(survivors) == 2, survivors
    restart_catalog_majority(
        cluster, placement_backend, metadata_backend=metadata_backend, voters=survivors
    )
    voter = (
        await_raft_metadata_leader(cluster)
        if metadata_backend == "raft"
        else survivors[0]
    )
    assert read_identities(cluster, voter, names) == identities
    for receipt in unresolved:
        assert crashed and kind == "sequence"
        # The internal Raft endpoint requires the leader. The public
        # receipt lookup below is served through both data gateways.
        check_unconfirmed_sequence(cluster, voter, receipt)
        for api_url in api_urls:
            observed = observe_sql_catalog_operation(api_url + "/db/v1/sql", receipt)
            assert (
                observed["state"] == "unknown" and observed["name"] == receipt["name"]
            ), observed
    catalog_verified = time.monotonic_ns()
    # sequence_outcomes.retained is 64. Only the setup create precedes
    # every timed admission. Worker completion order cannot identify expiry.
    expired = kind == "sequence" and len(receipts) == 65
    retained = receipts[1:] if expired else receipts
    for api_url in api_urls:
        endpoint = api_url + "/db/v1/sql"
        if expired:
            assert receipts[0]["name"] == "mixed_catalog_warmup"
            prior = observe_sql_catalog_operation(endpoint, receipts[0])
            assert (
                prior["name"] == receipts[0]["name"] and prior["state"] == "unknown"
            ), prior
        for original in retained:
            recovered = observe_sql_catalog_operation(endpoint, original)
            assert recovered == original, (api_url, original["name"], recovered)
        # A new nonce for an existing object must still yield an unknown outcome.
        assert_exact_sql_catalog_receipt(api_url, retained[0])
    print(
        json.dumps(
            {
                "phase": "cold_metadata_majority",
                "metadata_backend": metadata_backend,
                "catalog_kind": kind,
                "verified_catalog_creates": len(identities),
                "verified_catalog_receipts": len(retained),
                "unconfirmed_absent_at_cold_read": len(unresolved),
                "verified_expired_receipts": int(expired),
                "verified_receipt_endpoints": len(api_urls),
                "catalog_verified_ms": round(
                    (catalog_verified - cold_started) / 1e6, 3
                ),
                "receipts_verified_ms": round(
                    (time.monotonic_ns() - cold_started) / 1e6, 3
                ),
            }
        ),
        flush=True,
    )


def stop_catalog_writer(cluster, writer, pause_ms):
    """Optionally hold the surviving quorum across a mixed-workload crash."""
    if not pause_ms:
        cluster.stop(writer)
        return
    assert len(cluster.processes) == 3 and writer in cluster.processes
    survivors = []
    with ExitStack() as resume:
        for node, process in cluster.processes.items():
            if node == writer:
                continue
            assert process.poll() is None, f"metadata voter {node} already exited"
            process.send_signal(signal.SIGSTOP)
            resume.callback(process.send_signal, signal.SIGCONT)
            survivors.append(node)
        cluster.stop(writer)
        start = time.monotonic_ns()
        time.sleep(pause_ms / 1000)
        elapsed = time.monotonic_ns() - start
    print(
        json.dumps(
            {
                "phase": "metadata_survivor_pause",
                "writer": writer,
                "survivors": survivors,
                "requested_ms": pause_ms,
                "start_ns": start,
                "elapsed_ms": elapsed / 1e6,
            }
        ),
        flush=True,
    )


def exercise_placed(
    binary,
    root,
    data_binary,
    metadata_backend,
    quepaxa_data,
    *,
    sql_ddl=False,
    sql_drop=False,
    sql_fk=False,
    sql_fk_partition=False,
    sql_session=False,
    voter_replacement=None,
    snapshot_repair_mib=0,
    snapshot_repair_pressure=False,
    snapshot_repair_relay=False,
    snapshot_repair_interrupt=False,
    previous_replacement_metadata_binary=None,
    mixed_metadata_crash=False,
    mixed_metadata_pause_ms=0,
    **workload,
):
    ranked = metadata_backend == "quepaxa" and bool(workload.get("journaled_ddl"))
    with MetadataCluster(str(binary), root, quorum_ranked_sql=ranked) as cluster:
        cluster.credentials.update(
            ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE="enforce",
            ANTFLY_SETTING_AUTHORITY_SECRET=secrets.token_hex(32),
            ANTFLY_SETTING_AUTHORITY_ISSUER="placed-catalog-qualification",
        )
        if workload.get("journaled_ddl"):
            extension_store = cluster.root / "extension-store"
            stage_catalog_extension(extension_store)
            cluster.credentials["ANTFLY_EXTENSION_PACKAGE_STORE"] = str(extension_store)
        if (
            sql_session
            or sql_fk
            or sql_fk_partition
            or sql_drop in FORCED_DATABASE_RETIREMENT
        ):
            cluster.credentials.update(
                ANTFLY_SQL_PREPARATION_SECRET=secrets.token_hex(32),
                ANTFLY_SQL_PREPARATION_ISSUER="placed-catalog-qualification-sql",
            )
        placement_backend = "quepaxa" if quepaxa_data else "raft"
        for node in (1, 2, 3):
            start_catalog_voter(
                cluster,
                node,
                metadata_backend,
                "provision",
                placement_backend,
                binary=previous_replacement_metadata_binary if node == 3 else None,
                five_voter_shards=workload.get("data_voters") == 5,
                repair_placements=voter_replacement
                in ("automatic", "automatic-compacted", "cross-shard"),
                repair_failed_stores=voter_replacement in ("outage", "split"),
            )
        await_ready(cluster, (1, 2, 3))
        if cluster.quorum_ranked_sql:
            check_ranked_sql(cluster, 1, activate=True)
        node = 2 if sql_drop or sql_fk or sql_session or sql_ddl else 1
        if metadata_backend == "raft":
            node = await_raft_metadata_leader(cluster)

        def crash_catalog_writer(before_stop=None):
            writer = (
                await_raft_metadata_leader(cluster)
                if metadata_backend == "raft"
                else await_quepaxa_catalog_worker(cluster)
            )
            if before_stop is not None:
                before_stop()
            crash_ns = time.monotonic_ns()
            stop_catalog_writer(cluster, writer, mixed_metadata_pause_ms)
            return writer, crash_ns

        assert_initial_placement(
            cluster,
            data_binary,
            node,
            "/internal/v1/catalog/linearizable-snapshot",
            quepaxa_data,
            metadata_backend=metadata_backend,
            sql_ddl=sql_ddl,
            sql_drop=sql_drop,
            sql_fk=sql_fk,
            sql_fk_partition=sql_fk_partition,
            sql_session=sql_session,
            voter_replacement=voter_replacement,
            snapshot_repair_mib=snapshot_repair_mib,
            snapshot_repair_pressure=snapshot_repair_pressure,
            snapshot_repair_relay=snapshot_repair_relay,
            snapshot_repair_interrupt=snapshot_repair_interrupt,
            mixed_catalog_crash=crash_catalog_writer if mixed_metadata_crash else None,
            **workload,
        )


def exercise_restore_coordinator(binary, root, metadata_backend, previous_binary):
    with MetadataCluster(str(binary), root) as cluster:
        cluster.credentials.update(
            ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE="enforce",
            ANTFLY_SETTING_AUTHORITY_SECRET=secrets.token_hex(32),
            ANTFLY_SETTING_AUTHORITY_ISSUER="restore-coordinator-qualification",
        )
        for voter in (1, 2, 3):
            start_catalog_voter(
                cluster,
                voter,
                metadata_backend,
                "provision",
                "raft",
                binary=str(previous_binary) if previous_binary and voter == 3 else None,
            )
        await_ready(cluster, (1, 2, 3))
        readers = (
            (await_raft_metadata_leader(cluster),)
            if metadata_backend == "raft"
            else (2, 3)
        )
        restore_id = [1] * 16
        job = {"restore_coordinator_read": restore_id}
        progress = {"restore_coordinator_progress": restore_id}
        cancel = {
            "restore_coordinator_apply": json.dumps(
                {"id": restore_id, "action": "cancel_reservation"}
            )
        }
        status, body = request(
            cluster, readers[0], "POST", "/internal/v1/system-catalog", cancel
        )
        assert status == 403, (status, body)
        assert catalog_call(cluster, readers[0], job) is None
        assert catalog_call(cluster, readers[0], progress) is None
        cohort = {"backup_cohort_read": 1}
        assert catalog_call(cluster, readers[0], cohort) is None
        stale_checkpoint = {
            "backup_cohort_write": {
                "job_id": 1,
                "expected_revision": 1,
                "value": json.dumps(
                    {
                        "revision": 2,
                        "phase": "publishing",
                        "cursor": 0,
                        "owner_count": 0,
                        "plan_digest": [1] * 32,
                    }
                ),
            }
        }
        assert (
            catalog_call(cluster, readers[0], stale_checkpoint, expected_status=500)
            == b"BackupCohortChanged"
        )
        assert catalog_call(cluster, readers[0], {"backup_cohort_first": {}}) is None
        canceled = catalog_call(cluster, readers[0], cancel)
        assert canceled["state"] == "canceled", canceled

        status, body = request(cluster, readers[0], "GET", "/metadata/v1/head")
        assert status == 200, (status, body)
        incarnation = json.loads(body)["metadata_incarnation"]
        active_id = [2] * 16
        active_job = {"restore_coordinator_read": active_id}
        reserve = {
            "restore_coordinator_apply": json.dumps(
                {
                    "id": active_id,
                    "action": "reserve",
                    "record_reservation_outcome": True,
                    "plan": {
                        "id": active_id,
                        "expected_incarnation": incarnation,
                        "cohort_digest": [3] * 32,
                        "targets": [
                            {
                                "source_table_id": 1,
                                "table": {
                                    "table_id": 701,
                                    "name": "hosted_restore_target",
                                    "schema_json": "{}",
                                },
                                "ranges": [
                                    {
                                        "table_id": 701,
                                        "group_id": 701,
                                        "range_id": 701,
                                        "doc_identity_shard_id": 701,
                                        "doc_identity_range_id": 701,
                                        "start_key": "",
                                    }
                                ],
                            }
                        ],
                    },
                }
            )
        }
        if previous_binary:
            assert (
                catalog_call(cluster, readers[0], reserve, expected_status=426)
                == b"TableTopologyProtocolUpgradeRequired"
            )
            assert catalog_call(cluster, readers[0], active_job) is None
            cluster.stop(3)
            start_catalog_voter(cluster, 3, metadata_backend, "recover", "raft")
            await_ready(cluster, (3,))
        admitted = catalog_call(cluster, readers[0], reserve)
        assert admitted["plan"]["id"] == active_id, admitted
        assert admitted["state"] == "importing", admitted
        admitted_progress = {"restore_coordinator_progress": active_id}
        initial_progress = catalog_call(cluster, readers[0], admitted_progress)
        assert initial_progress["state"] == "importing", initial_progress

        status, body = request(
            cluster,
            readers[0],
            "POST",
            "/internal/v1/nodes",
            {
                "node_id": 500,
                "store_id": 500,
                "reporter_incarnation": 10,
                "replica_root_incarnation": 17,
                "api_url": "http://127.0.0.1:9",
            },
        )
        assert status == 202, (status, body)

        cluster.stop(1)
        restart_catalog_majority(cluster, "raft", metadata_backend=metadata_backend)
        readers = (
            (await_raft_metadata_leader(cluster),)
            if metadata_backend == "raft"
            else (2, 3)
        )
        for voter in readers:
            assert catalog_call(cluster, voter, progress) == canceled
            assert catalog_call(cluster, voter, job) is None
            assert catalog_call(cluster, voter, cohort) is None
            assert catalog_call(cluster, voter, active_job) == admitted
            assert catalog_call(cluster, voter, admitted_progress) == initial_progress
            status, body = request(
                cluster,
                voter,
                "POST",
                "/internal/v1/catalog/restore-staging-authority",
                {"node_id": 7, "plan_id": restore_id, "owner_group": 701},
            )
            assert (status, body) == (403, b"restore staging scope changed"), (
                status,
                body,
            )
            status, body = request(
                cluster,
                voter,
                "POST",
                "/internal/v1/catalog/provisioning",
                {"node_id": 7},
            )
            assert status == 200, (status, body)
            projection = json.loads(body)
            assert projection["node_id"] == 7, projection
            assert all(
                not projection["catalog"][field]
                for field in ("tables", "ranges", "jobs_json")
            ), projection
        assert catalog_call(cluster, readers[0], cancel) == canceled
        assert catalog_call(cluster, readers[0], reserve) == admitted


def exercise_raft_definitions(binary, root):
    root.mkdir()
    with MetadataCluster(str(binary), root) as cluster:
        cluster.credentials["ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE"] = "enforce"
        for node in (1, 2, 3):
            cluster.start(node)
        await_ready(cluster, (1, 2, 3))
        table = "/internal/v1/tables/qualified"
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            status, body = request(cluster, 1, "GET", "/metadata/v1/status")
            assert status == 200, (status, body)
            leader = json.loads(body)["metadata_raft_leader_id"]
            if leader in (1, 2, 3):
                status, body = request(cluster, leader, "POST", table, {})
                if status != 426:
                    assert status == 201, (status, body)
                    break
            time.sleep(0.1)
        else:
            raise AssertionError("Raft metadata did not admit table creation")
        status, body = request(cluster, leader, "GET", "/metadata/v1/head")
        assert status == 200, (status, body)
        assert_definition_changes(
            cluster,
            leader,
            table,
            "/internal/v1/catalog/linearizable-snapshot",
            json.loads(body),
        )


def exercise_restore_voter_mount(binary, data_binary, root, voter_count=3):
    with MetadataCluster(str(binary), root) as cluster:
        cluster.credentials.update(
            ANTFLY_INTERNAL_SERVICE_ROLLOUT_MODE="enforce",
            ANTFLY_SETTING_AUTHORITY_SECRET=secrets.token_hex(32),
            ANTFLY_SETTING_AUTHORITY_ISSUER="restore-voter-qualification",
        )
        for voter in (1, 2, 3):
            start_catalog_voter(
                cluster,
                voter,
                "quepaxa",
                "provision",
                "quepaxa",
                five_voter_shards=voter_count == 5,
            )
        await_ready(cluster, (1, 2, 3))
        metadata_node = 2
        status, body = request(cluster, metadata_node, "GET", "/metadata/v1/head")
        assert status == 200, (status, body)
        incarnation = json.loads(body)["metadata_incarnation"]
        shard = 701
        table = "hidden_restore_voter"
        plan_id = [6] * 16
        reserve = {
            "id": plan_id,
            "action": "reserve",
            "record_reservation_outcome": True,
            "plan": {
                "id": plan_id,
                "expected_incarnation": incarnation,
                "cohort_digest": [3] * 32,
                "targets": [
                    {
                        "source_table_id": 1,
                        "table": {
                            "table_id": 701,
                            "name": table,
                            "schema_json": "{}",
                            "desired_replica_count": voter_count,
                        },
                        "ranges": [
                            {
                                "table_id": 701,
                                "group_id": shard,
                                "range_id": shard,
                                "doc_identity_shard_id": shard,
                                "doc_identity_range_id": shard,
                                "start_key": "",
                            }
                        ],
                        "source_artifacts": [
                            {
                                "target_group_id": shard,
                                "source_namespace": {
                                    "table_id": 1,
                                    "shard_id": 41,
                                    "range_id": 41,
                                },
                                "format": "portable",
                                "snapshot_path": "restore-fixture.afb",
                                "artifact_size_bytes": 1,
                                "artifact_sha256": [7] * 32,
                            }
                        ],
                    }
                ],
            },
        }
        admitted = catalog_call(
            cluster, metadata_node, {"restore_coordinator_apply": json.dumps(reserve)}
        )
        assert admitted["state"] == "importing", admitted
        voters = tuple(range(100, 100 + voter_count))
        quorum = voter_count // 2 + 1
        data = {}
        logs = {}
        homes = {}
        endpoints = {}
        for node in voters:
            homes[node] = root / f"restore-data-{node}"
            homes[node].mkdir()
            logs[node] = homes[node] / "server.log"

        def start(node):
            args = [
                str(data_binary),
                "--data-dir",
                str(homes[node]),
                "--metadata-api",
                cluster.cluster[str(metadata_node)]["orchestration_url"],
                "--node-id",
                str(node),
                "--store-id",
                str(node),
                "--health",
                "false",
                "--auth",
                "false",
                "--quepaxa-data",
            ]
            with logs[node].open("ab") as log:
                data[node] = subprocess.Popen(
                    args,
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    env={**os.environ, **cluster.credentials},
                )

        def retry(probe):
            deadline = time.monotonic() + 50
            while time.monotonic() < deadline:
                assert all(proc.poll() is None for proc in data.values()), {
                    node: logs[node].read_text() for node in data
                }
                result = probe()
                if result is not None:
                    return result
                time.sleep(0.15)
            raise AssertionError({node: logs[node].read_text() for node in data})

        def placements():
            status, payload = request(
                cluster,
                metadata_node,
                "POST",
                "/internal/v1/catalog/linearizable-snapshot",
                {},
            )
            assert status == 200, (status, payload)
            snapshot = json.loads(payload)
            assert all(row["group_id"] != shard for row in snapshot["ranges"]), (
                snapshot["ranges"]
            )
            for store in snapshot["stores"]:
                if store["node_id"] in voters:
                    endpoints[store["node_id"]] = store["api_url"]
            marker = f"quepaxa-data-admitted-{shard}"
            if len(endpoints) == len(voters) and all(
                any(homes[node].rglob(marker)) for node in voters
            ):
                return True
            return None

        try:
            for node in voters:
                start(node)
            retry(placements)
            wire = catalog_call(
                cluster,
                metadata_node,
                {
                    "quepaxa_replica_admission": {
                        "group_id": shard,
                        "node_id": voters[0],
                        "store_id": voters[0],
                        "restore": True,
                    }
                },
            )
            members = wire["genesis"]["members"]
            assert len(members) == voter_count, members
            assert {member["node_id"] for member in members} == set(voters), members
            scope = wire["restore_owner"]["scope"]
            route = f"/internal/v1/groups/{shard}/tables/{table}/restore-owner"

            def control(node, action):
                try:
                    status, payload = json_request(
                        endpoints[node] + route,
                        "POST",
                        {"scope": scope, "action": action},
                        headers={
                            "Content-Type": "application/json",
                            "X-Antfly-Trusted-Principal": service_token(
                                cluster.credentials
                            ),
                        },
                    )
                except (urllib.error.URLError, TimeoutError, ConnectionError):
                    return None
                if status in (404, 503):
                    return None
                assert status == 200, (status, payload, logs[node].read_text())
                result = json.loads(payload)
                assert result["phase"] == "importing", result
                return result

            if voter_count == 5:
                for node in voters[quorum:]:
                    proc = data.pop(node)
                    proc.kill()
                    proc.wait(timeout=15)
            receipt = retry(lambda: control(voters[0], "begin"))
            for proc in data.values():
                proc.kill()
                proc.wait(timeout=15)
            data.clear()
            cold = voters[-quorum:]
            for node in cold:
                start(node)

            def recovered(voter):
                status, payload = request(
                    cluster,
                    metadata_node,
                    "POST",
                    "/internal/v1/catalog/linearizable-snapshot",
                    {},
                )
                assert status == 200, (status, payload)
                snapshot = json.loads(payload)
                assert all(row["group_id"] != shard for row in snapshot["ranges"]), (
                    snapshot["ranges"]
                )
                for store in snapshot["stores"]:
                    endpoints[store["node_id"]] = store["api_url"]
                return control(voter, "status")

            for voter in cold:
                assert retry(lambda: recovered(voter))["receipt"] == receipt["receipt"]
        finally:
            for proc in data.values():
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--data-binary", type=Path)
    parser.add_argument(
        "--store-root-cli",
        type=Path,
        help="Antfly CLI for voter enrollment (defaults to --verify-encrypted-replacement or antfly beside --data-binary)",
    )
    parser.add_argument(
        "--root",
        type=Path,
        help="Retain process logs and replica files in an empty directory",
    )
    parser.add_argument(
        "--follower-data-binary",
        type=Path,
        help="Use a second executable for both data voters that survive the cold restart",
    )
    parser.add_argument("--quepaxa-data", action="store_true")
    parser.add_argument(
        "--data-backend",
        choices=("raft", "quepaxa"),
        help="Select the data engine (default: raft)",
    )
    parser.add_argument(
        "--metadata-backend",
        choices=("raft", "quepaxa"),
        default="quepaxa",
        help="Select the metadata engine for a shared qualification scenario",
    )
    parser.add_argument(
        "--restore-previous-metadata-binary",
        type=Path,
        help="Start one restore coordinator voter with a pre-activation QuePaxa executable",
    )
    parser.add_argument(
        "--verify-encrypted-replacement",
        type=Path,
        metavar="ANTFLY_CLI",
        help="Authenticate local successor envelopes and verify encrypted index recovery with configured keyrings",
    )
    parser.add_argument(
        "--plaintext-predecessors",
        action="store_true",
        help="Start the original data voters without at-rest enrollment and enroll only the incoming voter",
    )
    parser.add_argument(
        "--plaintext-predecessor-data-binary",
        type=Path,
        help="Create plaintext stores with this data executable, then roll to --data-binary one voter at a time during transfer enrollment",
    )
    parser.add_argument(
        "--precompact-plaintext-donor",
        action="store_true",
        help="Prune the plaintext donor's WAL before enrolling the snapshot transfer key",
    )
    parser.add_argument(
        "--relational-replacement",
        action="store_true",
        help="Use a relational table with an indexed column in the encrypted voter replacement drill",
    )
    parser.add_argument(
        "--replacement-previous-metadata-binary",
        type=Path,
        help="Metadata executable from before five-voter replacement, used by --five-voter-replacement",
    )
    parser.add_argument(
        "--replacement-previous-data-binary",
        type=Path,
        help="Data executable from before five-voter replacement, used by --five-voter-replacement",
    )
    qualification = parser.add_mutually_exclusive_group()
    qualification.add_argument(
        "--five-voter-data",
        action="store_true",
        help="Verify a five-voter QuePaxa data shard through its public API",
    )
    qualification.add_argument(
        "--five-voter-catalog",
        action="store_true",
        help="Verify production QuePaxa metadata recovery across cold five-voter quorums",
    )
    qualification.add_argument(
        "--restore-voter-mount",
        action="store_true",
        help="Verify hidden QuePaxa restore voter startup and cold recovery of a restore receipt",
    )
    qualification.add_argument(
        "--restore-coordinator",
        action="store_true",
        help="Verify a canceled restore reservation survives a cold metadata majority",
    )
    qualification.add_argument(
        "--sql-unique-index",
        type=Path,
        metavar="ANTFLY_CLI",
        help="Build a unique SQL index on existing rows and verify it after cold recovery",
    )
    qualification.add_argument(
        "--sql-ddl",
        action="store_true",
        help="Verify SQL table creation, cold metadata recovery and row writes after voter loss",
    )
    qualification.add_argument(
        "--sql-journaled-ddl",
        action="store_true",
        help="Verify table, role, WASM extension, and native index receipts on cold metadata voters",
    )
    qualification.add_argument(
        "--sql-drop",
        action="store_const",
        const="restrict",
        help="Verify SQL table retirement across cold metadata restarts",
    )
    qualification.add_argument(
        "--sql-drop-cascade",
        dest="sql_drop",
        action="store_const",
        const="cascade",
        help="Verify queued SQL CASCADE retirement across cold metadata restarts",
    )
    qualification.add_argument(
        "--sql-drop-cascade-views",
        dest="sql_drop",
        action="store_const",
        const="cascade-views",
        help="Verify SQL CASCADE removes dependent views across cold metadata restarts",
    )
    qualification.add_argument(
        "--sql-scope-retirement",
        dest="sql_drop",
        action="store_const",
        const="schema",
        help="Verify populated schema CASCADE and its receipt across cold metadata restarts",
    )
    qualification.add_argument(
        "--sql-database-retirement",
        dest="sql_drop",
        action="store_const",
        const="database",
        help="Verify populated DROP DATABASE and its receipt across cold metadata restarts",
    )
    qualification.add_argument(
        "--sql-database-force",
        dest="sql_drop",
        action="store_const",
        const="database-force",
        help="Verify FORCE retirement and invalidation of an idle SQL connection",
    )
    qualification.add_argument(
        "--sql-database-prepared",
        dest="sql_drop",
        action="store_const",
        const="database-prepared",
        help="Verify cross-shard prepared rollback and forced retirement after cold majority restarts",
    )
    qualification.add_argument(
        "--sql-database-prepared-commit",
        dest="sql_drop",
        action="store_const",
        const="database-prepared-commit",
        help="Verify cross-shard prepared commit and forced retirement after cold majority restarts",
    )
    qualification.add_argument(
        "--sql-database-prepared-lost-reply",
        dest="sql_drop",
        action="store_const",
        const="database-prepared-lost-reply",
        help="Lose the prepared commit reply after the durable decision and verify background recovery",
    )
    qualification.add_argument(
        "--sql-database-prepared-rollback-lost-reply",
        dest="sql_drop",
        action="store_const",
        const="database-prepared-rollback-lost-reply",
        help="Lose the prepared rollback reply and verify background recovery releases both shard locks",
    )
    qualification.add_argument(
        "--sql-fk",
        type=Path,
        metavar="ANTFLY_CLI",
        help="Enroll local roots using this CLI, then verify foreign-key publication, enforcement and cold recovery",
    )
    qualification.add_argument(
        "--sql-fk-partition",
        type=Path,
        metavar="ANTFLY_CLI",
        help="Verify partitioned foreign-key catalog publication and recovery",
    )
    qualification.add_argument(
        "--voter-rejoin",
        action="store_const",
        const="intact",
        help="Verify a stale data voter cold-rejoins and locally applies missed acknowledged writes",
    )
    qualification.add_argument(
        "--voter-replacement",
        action="store_const",
        const="single",
        help="Seal and replace a QuePaxa voter across hosted catalog and data processes",
    )
    qualification.add_argument(
        "--root-loss-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="root-loss",
        help="Replace one reserved successor root after sealing and recover with the other two",
    )
    parser.add_argument(
        "--snapshot-receiver-binary",
        type=Path,
        help="Upgrade the offline receiving voter before live snapshot installation",
    )
    parser.add_argument(
        "--snapshot-repair-relay",
        action="store_true",
        help="Require a restarted snapshot receiver to repair another lagging voter alone",
    )
    parser.add_argument(
        "--snapshot-repair-interrupt",
        action="store_true",
        help="Kill the receiver after a durable chunk and verify its restart resumes at that offset",
    )
    parser.add_argument(
        "--snapshot-repair-pressure",
        action="store_true",
        help="Block index rebuild on an isolated receiver filesystem, then release space",
    )
    parser.add_argument(
        "--snapshot-repair-mib",
        type=int,
        default=0,
        help="Write and verify this many MiB of document fields during live voter snapshot repair",
    )
    qualification.add_argument(
        "--live-voter-snapshot-repair",
        dest="voter_replacement",
        action="store_const",
        const="live-snapshot-repair",
        help="Recover an online five-voter replica from a compacted donor",
    )
    qualification.add_argument(
        "--mounted-compaction",
        dest="voter_replacement",
        action="store_const",
        const="mounted-compaction",
        help="Compact a serving data voter and qualify the remaining-quorum gate",
    )
    qualification.add_argument(
        "--concurrent-mounted-compaction",
        dest="voter_replacement",
        action="store_const",
        const="concurrent-compaction",
        help="Qualify two competing WAL compactions under public traffic",
    )
    qualification.add_argument(
        "--scheduled-mounted-compaction",
        dest="voter_replacement",
        action="store_const",
        const="scheduled-compaction",
        help="Run two automatic WAL compactions and verify receipts on a cold quorum",
    )
    qualification.add_argument(
        "--windowed-receipt-compaction",
        dest="voter_replacement",
        action="store_const",
        const="windowed-compaction",
        help="Verify a windowed receipt in the sparse archive after automatic compaction and cold recovery",
    )
    qualification.add_argument(
        "--compacted-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="compacted",
        help="Stage a snapshot-backed compacted voter and verify cold quorum recovery",
    )
    qualification.add_argument(
        "--bootstrap-from-compacted-voter",
        dest="voter_replacement",
        action="store_const",
        const="bootstrap-compacted",
        help="Bootstrap a fresh voter when only a compacted successor remains online",
    )
    qualification.add_argument(
        "--disjoint-compacted-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="disjoint-compacted",
        help="Replace all voters and verify stale authority and exact retries on a cold successor quorum",
    )
    qualification.add_argument(
        "--repeated-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="repeated",
        help="Replace voters twice in one shard and verify historical activation receipts",
    )
    qualification.add_argument(
        "--repeated-compacted-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="repeated-compacted",
        help="Verify compacted retirement and cold recovery across repeated voter replacements",
    )
    parser.add_argument(
        "--replacement-count",
        type=int,
        help="Total cutovers for --repeated-compacted-voter-replacement (default 8, minimum 3)",
    )
    qualification.add_argument(
        "--resume-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="coordinator",
        help="Recover a sealed cut through the metadata replacement coordinator",
    )
    qualification.add_argument(
        "--automatic-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="automatic",
        help="Drain a node and let the metadata worker reserve and complete its replacement",
    )
    qualification.add_argument(
        "--automatic-compacted-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="automatic-compacted",
        help="Drain a node after every predecessor voter has compacted its WAL",
    )
    qualification.add_argument(
        "--learner-precopy-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="learner-precopy",
        help="Restart a learner after checkpoint pre-copy and recover a write made before sealing",
    )
    qualification.add_argument(
        "--late-learner-precopy-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="late-learner-precopy",
        help="Recover a pre-copied learner that joins after successor activation",
    )
    qualification.add_argument(
        "--five-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="five-live",
        help="Drain and replace a five-voter QuePaxa replica, then reopen a cold successor majority",
    )
    qualification.add_argument(
        "--five-voter-outage-replacement",
        dest="voter_replacement",
        action="store_const",
        const="five-outage",
        help="Automatically replace a failed five-voter QuePaxa replica",
    )
    qualification.add_argument(
        "--cross-shard-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="cross-shard",
        help="Run cross-shard public transactions during live voter replacement",
    )
    qualification.add_argument(
        "--outage-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="outage",
        help="Kill a voter and verify automatic replacement without a drain request",
    )
    qualification.add_argument(
        "--split-after-voter-replacement",
        dest="voter_replacement",
        action="store_const",
        const="split",
        help="Automatically replace a failed voter, split the successor shard, and cold-recover both ranges",
    )
    qualification.add_argument(
        "--voter-log-loss",
        dest="voter_rejoin",
        action="store_const",
        const="missing-log",
        help="Verify an enrolled QuePaxa voter without its log cannot contribute to a quorum",
    )
    qualification.add_argument(
        "--sql-sequence",
        action="store_true",
        help="Verify public SQL sequence lifecycle and allocations across cold metadata recovery",
    )
    qualification.add_argument(
        "--sql-session",
        action="store_true",
        help="Verify a public SQL session retains its table snapshot across a concurrent write and metadata recovery",
    )
    qualification.add_argument(
        "--sql-temp",
        type=Path,
        metavar="ANTFLY_CLI",
        help="Enroll data roots and verify temporary retirement and unlogged recovery after owner restart",
    )
    parser.add_argument(
        "--native-fk-image-loss",
        action="store_true",
        help="Remove the hidden child image before the --sql-temp owner restart",
    )
    parser.add_argument(
        "--native-fk-store-loss",
        action="store_true",
        help="Replace the registered replica root during the --sql-temp owner restart",
    )
    qualification.add_argument(
        "--grouped-source",
        action="store_true",
        help="Verify grouped-source publication across disjoint hosted data shards",
    )
    qualification.add_argument(
        "--sql-schema-validation",
        type=Path,
        metavar="ANTFLY_CLI",
        help="Enroll signed data roots and verify SQL SET NOT NULL after a metadata owner handoff",
    )
    qualification.add_argument(
        "--mixed-rows",
        type=int,
        nargs=2,
        metavar=("CLIENTS", "PAIRS_PER_CLIENT"),
        help="Measure concurrent durable updates and strong point reads on the placed shard",
    )
    qualification.add_argument(
        "--public-read-history",
        action="store_true",
        help="Check a public register history across loss of quorum, writer loss, and cold restart.",
    )
    parser.add_argument(
        "--public-read-history-writers",
        type=int,
        choices=(1, 2),
        help="Number of public register writers per phase (default: 1).",
    )
    parser.add_argument(
        "--public-read-history-lost-replies",
        action="store_true",
        help="Lose a committed reply and an isolated write reply while cutting consensus links.",
    )
    qualification.add_argument(
        "--metadata-catalog-lost-reply",
        action="store_true",
        help="Recover exact catalog receipts after a lost response and a cold metadata restart.",
    )
    parser.add_argument(
        "--quepaxa-catalog-disk-full",
        action="store_true",
        help="Exhaust isolated filesystems for a QuePaxa metadata voter and its application store.",
    )
    parser.add_argument(
        "--data-disk-full",
        choices=("projection", "wal", "voter"),
        help="Exhaust a data voter's application store on either engine, or its WAL or entire root on QuePaxa.",
    )
    parser.add_argument(
        "--crash-payload-bytes",
        type=int,
        default=0,
        help="Include this many extra ASCII bytes per insert and verify live and cold reads",
    )
    parser.add_argument(
        "--mixed-voter-crash",
        action="store_true",
        help="Kill the initial writer during matched public inserts and strong reads, then verify the cold majority",
    )
    parser.add_argument(
        "--mixed-contended",
        action="store_true",
        help="Increment one shared document and verify every client contribution on both cold voters",
    )
    parser.add_argument(
        "--mixed-row-lifecycle",
        action="store_true",
        help="Add timed insert/delete pairs with strong reads and cold tombstone verification",
    )
    parser.add_argument(
        "--mixed-catalog-creates",
        type=int,
        default=0,
        metavar="COUNT",
        help="Time public catalog creates while the data workload runs and verify the cold metadata majority",
    )
    parser.add_argument(
        "--mixed-catalog-kind",
        choices=("sequence", "enum"),
        default="sequence",
        help="Catalog object created by each mixed catalog operation",
    )
    parser.add_argument(
        "--mixed-catalog-concurrency",
        type=int,
        default=1,
        metavar="CLIENTS",
        help="Run this many concurrent catalog clients on the same writer",
    )
    parser.add_argument(
        "--mixed-metadata-crash",
        action="store_true",
        help="Kill the metadata leader or worker between catalog creates while the data workload runs",
    )
    parser.add_argument(
        "--mixed-metadata-pause-ms",
        type=int,
        default=0,
        metavar="MS",
        help="Pause both metadata survivors during --mixed-metadata-crash for a routing outage",
    )
    profiles = parser.add_mutually_exclusive_group()
    profiles.add_argument(
        "--mixed-default-schema",
        dest="mixed_profile",
        action="store_const",
        const="default_no_indexes",
        default="custom_schema",
        help="Start the mixed-row workload with the built-in document schema and no indexes",
    )
    profiles.add_argument(
        "--mixed-default-full-text",
        dest="mixed_profile",
        action="store_const",
        const="default_full_text",
        help="Exercise text updates and recovery with the built-in schema and full-text index",
    )
    profiles.add_argument(
        "--mixed-named-full-text",
        dest="mixed_profile",
        action="store_const",
        const="named_full_text",
        help="Verify updates and recovery with a named, uncustomized full-text index",
    )
    parser.add_argument(
        "--mixed-write-admission-limit",
        type=int,
        metavar="REQUESTS",
        help="Set a positive per-data-server write admission limit for a matched mixed workload",
    )
    parser.add_argument(
        "--mixed-read-concurrency",
        type=int,
        metavar="REQUESTS",
        help="Bound in-flight point reads per reader during the mixed workload and include queue time in latency",
    )
    parser.add_argument(
        "--mixed-read-voters",
        type=int,
        choices=(1, 2),
        default=1,
        help="Spread point reads across this many non-writing voters",
    )
    parser.add_argument(
        "--restore-voter-count",
        type=int,
        choices=(3, 5),
        default=3,
        help="Select the data-shard voter count for --restore-voter-mount",
    )
    parser.add_argument(
        "--sql-fk-partition-owner-loss",
        action="store_true",
        help="Kill the partition parent's Raft leader or assigned QuePaxa voter after its ready receipt",
    )
    parser.add_argument(
        "--mixed-resources",
        action="store_true",
        help="Sample data and metadata voter CPU and RSS during --mixed-rows (requires psutil)",
    )
    args = parser.parse_args()
    if args.replacement_count is not None and (
        args.voter_replacement != "repeated-compacted" or args.replacement_count < 3
    ):
        parser.error(
            "--replacement-count requires --repeated-compacted-voter-replacement and at least 3 cutovers"
        )
    if (
        args.snapshot_receiver_binary
        and args.voter_replacement != "live-snapshot-repair"
    ):
        parser.error("--snapshot-receiver-binary requires --live-voter-snapshot-repair")
    if args.snapshot_repair_relay and not args.snapshot_repair_mib:
        parser.error(
            "--snapshot-repair-relay requires --snapshot-repair-mib for a cold receiver"
        )
    if args.snapshot_repair_interrupt and args.snapshot_repair_mib < 128:
        parser.error(
            "--snapshot-repair-interrupt requires --snapshot-repair-mib of at least 128"
        )
    if args.snapshot_repair_pressure and (
        sys.platform not in ("darwin", "linux")
        or args.root is None
        or not 1 <= args.snapshot_repair_mib <= 32
    ):
        parser.error(
            "--snapshot-repair-pressure requires macOS or Linux, an empty --root and --snapshot-repair-mib between 1 and 32"
        )
    if args.snapshot_repair_mib < 0 or (
        args.snapshot_repair_mib and args.voter_replacement != "live-snapshot-repair"
    ):
        parser.error(
            "--snapshot-repair-mib requires a nonnegative size and --live-voter-snapshot-repair"
        )
    if args.mixed_resources and not args.mixed_rows:
        parser.error("--mixed-resources requires --mixed-rows")
    if (args.native_fk_image_loss or args.native_fk_store_loss) and not args.sql_temp:
        parser.error("native FK loss scenarios require --sql-temp")
    if args.native_fk_image_loss and args.native_fk_store_loss:
        parser.error("select one native FK loss scenario")
    if args.sql_temp:
        args.sql_session = True
    previous_replacement = (
        args.replacement_previous_metadata_binary,
        args.replacement_previous_data_binary,
    )
    if any(previous_replacement) and (
        not all(previous_replacement) or args.voter_replacement != "five-live"
    ):
        parser.error(
            "pass both previous replacement binaries with --five-voter-replacement"
        )
    for previous in filter(None, previous_replacement):
        if not previous.is_file():
            parser.error(f"previous replacement binary does not exist: {previous}")
    if args.restore_voter_count != 3 and not args.restore_voter_mount:
        parser.error("--restore-voter-count requires --restore-voter-mount")
    if args.restore_previous_metadata_binary and (
        not args.restore_coordinator or args.metadata_backend != "quepaxa"
    ):
        parser.error(
            "--restore-previous-metadata-binary requires --restore-coordinator with QuePaxa metadata"
        )
    if args.quepaxa_data and args.data_backend == "raft":
        parser.error("--quepaxa-data conflicts with --data-backend raft")
    args.quepaxa_data = args.quepaxa_data or args.data_backend == "quepaxa"
    if args.sql_journaled_ddl:
        if any(
            (
                args.sql_drop,
                args.sql_fk,
                args.sql_fk_partition,
                args.sql_session,
                args.sql_sequence,
                args.sql_unique_index,
                args.sql_temp,
                args.sql_schema_validation,
            )
        ):
            parser.error("--sql-journaled-ddl runs as its own SQL recovery scenario")
        args.sql_ddl = True
    if args.sql_unique_index:
        if not args.sql_unique_index.is_file():
            parser.error(
                "--sql-unique-index requires the Antfly CLI for store-root enrollment"
            )
        args.sql_ddl = True
    args.sql_fk = args.sql_fk or args.sql_fk_partition
    if args.voter_replacement and (
        not args.quepaxa_data or args.metadata_backend != "quepaxa"
    ):
        parser.error("--voter-replacement requires QuePaxa metadata and data")
    if args.relational_replacement and not args.verify_encrypted_replacement:
        parser.error("--relational-replacement requires --verify-encrypted-replacement")
    if args.verify_encrypted_replacement and not args.voter_replacement:
        parser.error(
            "--verify-encrypted-replacement requires a voter replacement scenario"
        )
    if args.plaintext_predecessors and (
        not args.verify_encrypted_replacement
        or args.voter_replacement
        not in ("single", "automatic", "repeated", "compacted", "repeated-compacted")
    ):
        parser.error(
            "--plaintext-predecessors requires encrypted verification and a compatible replacement scenario"
        )
    if args.plaintext_predecessor_data_binary:
        previous = args.plaintext_predecessor_data_binary
        if not args.plaintext_predecessors or args.follower_data_binary:
            parser.error(
                "--plaintext-predecessor-data-binary requires --plaintext-predecessors and excludes --follower-data-binary"
            )
        if not previous.is_file() or not os.access(previous, os.X_OK):
            parser.error(f"expected an executable plaintext data binary: {previous}")
        if args.data_binary is None:
            parser.error("--plaintext-predecessor-data-binary requires --data-binary")
        if args.data_binary.is_file() and previous.samefile(args.data_binary):
            parser.error("plaintext predecessor and current data binaries must differ")
    if args.precompact_plaintext_donor and (
        not args.plaintext_predecessors or args.voter_replacement != "compacted"
    ):
        parser.error(
            "--precompact-plaintext-donor requires --plaintext-predecessors and --compacted-voter-replacement"
        )
    if args.verify_encrypted_replacement:
        for kind in ("WAL", "DATA", "PRIMARY", "DATA_SNAPSHOT"):
            if not os.environ.get(f"ANTFLY_QUEPAXA_{kind}_KEYRING"):
                parser.error(
                    f"--verify-encrypted-replacement requires ANTFLY_QUEPAXA_{kind}_KEYRING"
                )
        if not os.environ.get("ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"):
            parser.error(
                "--verify-encrypted-replacement requires ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"
            )
    if args.sql_fk_partition_owner_loss and not args.sql_fk_partition:
        parser.error("--sql-fk-partition-owner-loss requires --sql-fk-partition")
    if (
        args.public_read_history_writers or args.public_read_history_lost_replies
    ) and not args.public_read_history:
        parser.error("Public register options require --public-read-history")
    matching_backend_scenario = bool(
        args.grouped_source
        or args.sql_ddl
        or args.sql_schema_validation
        or args.sql_drop
        or args.sql_fk
        or args.sql_session
        or args.sql_sequence
        or args.voter_rejoin
        or args.voter_replacement
        or args.public_read_history
    )
    if args.metadata_catalog_lost_reply and (
        args.data_binary is not None
        or args.five_voter_catalog
        or args.quepaxa_catalog_disk_full
    ):
        parser.error(
            "--metadata-catalog-lost-reply is a dedicated three-voter metadata workload"
        )
    if args.quepaxa_catalog_disk_full and (
        sys.platform not in ("darwin", "linux")
        or args.root is None
        or args.metadata_backend != "quepaxa"
        or args.data_binary is not None
        or matching_backend_scenario
        or args.mixed_rows
        or args.five_voter_catalog
        or args.restore_coordinator
        or args.sql_sequence
    ):
        parser.error(
            "--quepaxa-catalog-disk-full requires macOS or Linux, an empty --root, and a "
            "dedicated QuePaxa metadata workload."
        )
    if args.data_disk_full and (
        sys.platform not in ("darwin", "linux")
        or args.root is None
        or args.data_binary is None
        or (args.metadata_backend == "quepaxa") != args.quepaxa_data
        or (not args.quepaxa_data and args.data_disk_full != "projection")
        or matching_backend_scenario
        or args.mixed_rows
        or args.five_voter_data
        or args.five_voter_catalog
        or args.restore_voter_mount
        or args.restore_coordinator
        or args.sql_sequence
    ):
        parser.error(
            "--data-disk-full requires macOS or Linux, an empty --root, --data-binary, "
            "and a dedicated three-voter workload with matching engines. "
            "Only projection pressure is supported on Raft."
        )
    if args.five_voter_data and (
        args.metadata_backend != "quepaxa"
        or not args.quepaxa_data
        or not args.data_binary
        or args.mixed_rows
    ):
        parser.error("--five-voter-data requires --quepaxa-data and --data-binary")
    if args.five_voter_catalog and (
        args.metadata_backend != "quepaxa" or args.data_binary or args.mixed_rows
    ):
        parser.error(
            "--five-voter-catalog requires QuePaxa metadata and runs without a data workload"
        )
    if args.metadata_backend == "raft":
        if not (
            args.mixed_rows
            or matching_backend_scenario
            or args.data_disk_full
            or args.restore_coordinator
            or args.metadata_catalog_lost_reply
        ):
            parser.error(
                "--metadata-backend raft requires a shared qualification scenario"
            )
        if args.quepaxa_data:
            parser.error("Raft metadata provisions Raft data voters in this fixture")
    if matching_backend_scenario and (
        args.data_binary is None
        or (
            args.metadata_backend == "quepaxa"
            and not args.quepaxa_data
            and not args.sql_fk_partition
            and not args.sql_schema_validation
        )
    ):
        parser.error(
            "The selected hosted scenario requires --data-binary and matching metadata and data engines"
        )
    if args.quepaxa_data and args.data_binary is None:
        parser.error("--quepaxa-data requires --data-binary")
    if args.restore_voter_mount and (
        args.metadata_backend != "quepaxa" or not args.quepaxa_data
    ):
        parser.error(
            "--restore-voter-mount requires QuePaxa metadata and data with --data-binary"
        )
    if args.voter_rejoin == "missing-log" and not args.quepaxa_data:
        parser.error("--voter-log-loss requires QuePaxa data voters")
    if (args.sql_ddl or args.sql_drop) and args.mixed_rows:
        parser.error(
            "SQL table creation and retirement run separately from --mixed-rows"
        )
    if args.follower_data_binary and args.data_binary is None:
        parser.error("--follower-data-binary requires --data-binary")
    if args.mixed_rows and (args.data_binary is None or min(args.mixed_rows) < 1):
        parser.error("--mixed-rows requires --data-binary and two positive counts")
    if not 0 <= args.mixed_catalog_creates <= 64 or (
        args.mixed_catalog_creates and not args.mixed_rows
    ):
        parser.error(
            "--mixed-catalog-creates requires --mixed-rows and a count from 0 to 64"
        )
    if args.mixed_catalog_kind != "sequence" and not args.mixed_catalog_creates:
        parser.error("--mixed-catalog-kind requires --mixed-catalog-creates")
    if not 1 <= args.mixed_catalog_concurrency <= max(1, args.mixed_catalog_creates):
        parser.error(
            "--mixed-catalog-concurrency must be between 1 and the number of creates"
        )
    if args.mixed_contended and (
        not args.mixed_rows
        or args.mixed_rows[0] < 2
        or args.mixed_row_lifecycle
        or args.mixed_voter_crash
    ):
        parser.error(
            "--mixed-contended requires at least two clients and excludes lifecycle and voter-crash inserts"
        )
    if args.crash_payload_bytes < 0 or (
        args.crash_payload_bytes and not args.mixed_voter_crash
    ):
        parser.error(
            "--crash-payload-bytes requires --mixed-voter-crash and a nonnegative size"
        )
    if args.mixed_voter_crash and (
        not args.mixed_rows
        or args.mixed_rows[0] < 2
        or args.mixed_rows[1] < 4
        or args.mixed_row_lifecycle
        or args.mixed_catalog_creates
        or args.mixed_read_concurrency is not None
        or args.mixed_read_voters != 1
        or (args.metadata_backend == "quepaxa") != args.quepaxa_data
    ):
        parser.error(
            "--mixed-voter-crash requires matching backends and --mixed-rows with at least two clients and four iterations. "
            "It reads through both survivors and does not use catalog creates or row lifecycle options."
        )
    if args.mixed_metadata_pause_ms < 0 or (
        args.mixed_metadata_pause_ms and not args.mixed_metadata_crash
    ):
        parser.error(
            "--mixed-metadata-pause-ms requires --mixed-metadata-crash and a nonnegative duration"
        )
    if args.mixed_metadata_crash and (
        args.mixed_catalog_creates < 2 * args.mixed_catalog_concurrency
        or (args.metadata_backend == "quepaxa") != args.quepaxa_data
    ):
        parser.error(
            "--mixed-metadata-crash requires matching backends and at least two catalog creates per catalog client"
        )
    if args.mixed_row_lifecycle and not args.mixed_rows:
        parser.error("--mixed-row-lifecycle requires --mixed-rows")
    if args.mixed_profile != "custom_schema" and not args.mixed_rows:
        parser.error("Mixed-row profile options require --mixed-rows")
    if args.mixed_write_admission_limit is not None and (
        not args.mixed_rows or not 1 <= args.mixed_write_admission_limit <= 2**32 - 1
    ):
        parser.error(
            "--mixed-write-admission-limit requires --mixed-rows and a positive u32 limit"
        )
    if args.mixed_read_concurrency is not None and (
        not args.mixed_rows
        or not 1 <= args.mixed_read_concurrency <= args.mixed_rows[0]
    ):
        parser.error(
            "--mixed-read-concurrency must be between 1 and the mixed client count"
        )
    if args.mixed_read_voters != 1 and (
        not args.mixed_rows or args.mixed_rows[0] < args.mixed_read_voters
    ):
        parser.error(
            "--mixed-read-voters requires a mixed workload with at least as many clients"
        )
    if args.root is not None:
        try:
            args.root.mkdir(parents=True, exist_ok=True)
            if any(args.root.iterdir()):
                parser.error("--root must be an empty directory")
        except OSError as err:
            parser.error(f"could not open --root: {err}")
    with (
        nullcontext(args.root.resolve())
        if args.root is not None
        else tempfile.TemporaryDirectory(prefix="quepaxa-catalog-")
    ) as root:
        if args.metadata_catalog_lost_reply:
            exercise_catalog_lost_reply(
                args.binary.resolve(), Path(root), args.metadata_backend
            )
            raise SystemExit(0)
        if args.quepaxa_catalog_disk_full:
            for compacted, name in ((False, "original-wal"), (True, "compacted-wal")):
                exercise_catalog_disk_full(
                    args.binary.resolve(), Path(root) / name, compacted=compacted
                )
            exercise_catalog_disk_full(
                args.binary.resolve(), Path(root) / "projection", projection_only=True
            )
            exercise_catalog_disk_full(
                args.binary.resolve(), Path(root) / "wal-only", isolate_wal=True
            )
            raise SystemExit(0)
        if args.five_voter_data:
            exercise_placed(
                args.binary.resolve(),
                Path(root),
                args.data_binary.resolve(),
                "quepaxa",
                True,
                data_voters=5,
            )
            print(
                "A five-voter QuePaxa data shard recovered its public writes and receipt on a cold majority."
            )
            raise SystemExit(0)
        if args.five_voter_catalog:
            exercise_five_voter_catalog(args.binary.resolve(), Path(root))
            print(
                "Five production metadata voters recovered the catalog and transferred work ownership across a cold quorum."
            )
            raise SystemExit(0)
        if args.restore_voter_mount:
            exercise_restore_voter_mount(
                args.binary.resolve(),
                args.data_binary.resolve(),
                Path(root),
                args.restore_voter_count,
            )
            print(
                "A cold QuePaxa data majority recovered the hidden restore scope and its durable admission receipt."
            )
            raise SystemExit(0)
        if args.restore_coordinator:
            exercise_restore_coordinator(
                args.binary.resolve(),
                Path(root),
                args.metadata_backend,
                args.restore_previous_metadata_binary.resolve()
                if args.restore_previous_metadata_binary
                else None,
            )
            print(
                f"{args.metadata_backend} metadata recovered an admitted restore plan and "
                "a canceled reservation after a cold majority restart. Both commands could "
                "be repeated safely."
            )
            raise SystemExit(0)
        if args.mixed_rows or matching_backend_scenario or args.data_disk_full:
            five_voter_modes = {
                "five-live": "automatic",
                "five-outage": "outage",
                "live-snapshot-repair": "live-snapshot-repair",
            }
            exercise_placed(
                args.binary.resolve(),
                Path(root),
                args.data_binary.resolve(),
                args.metadata_backend,
                args.quepaxa_data,
                grouped_source=args.grouped_source,
                sql_ddl=args.sql_ddl,
                journaled_ddl=args.sql_journaled_ddl,
                sql_drop=args.sql_drop,
                sql_fk=args.sql_fk.resolve() if args.sql_fk else False,
                sql_fk_partition=(
                    "owner-loss"
                    if args.sql_fk_partition_owner_loss
                    else bool(args.sql_fk_partition)
                ),
                sql_session=args.sql_session,
                sql_validation_cli=args.sql_schema_validation.resolve()
                if args.sql_schema_validation
                else None,
                sql_sequence=args.sql_sequence,
                sql_temp_cli=args.sql_temp.resolve() if args.sql_temp else None,
                native_fk_image_loss=args.native_fk_image_loss,
                native_fk_store_loss=args.native_fk_store_loss,
                sql_unique_index_cli=args.sql_unique_index.resolve()
                if args.sql_unique_index
                else None,
                mixed_rows=args.mixed_rows,
                mixed_profile=args.mixed_profile,
                mixed_row_lifecycle=args.mixed_row_lifecycle,
                mixed_contended=args.mixed_contended,
                mixed_catalog_creates=args.mixed_catalog_creates,
                mixed_catalog_concurrency=args.mixed_catalog_concurrency,
                mixed_catalog_kind=args.mixed_catalog_kind,
                mixed_metadata_crash=args.mixed_metadata_crash,
                mixed_metadata_pause_ms=args.mixed_metadata_pause_ms,
                follower_data_binary=args.follower_data_binary.resolve()
                if args.follower_data_binary
                else None,
                write_admission_limit=args.mixed_write_admission_limit,
                read_concurrency=args.mixed_read_concurrency,
                read_voters=args.mixed_read_voters,
                voter_rejoin=args.voter_rejoin,
                replacement_count=args.replacement_count or 8,
                snapshot_repair_mib=args.snapshot_repair_mib,
                snapshot_repair_pressure=args.snapshot_repair_pressure,
                snapshot_repair_relay=args.snapshot_repair_relay,
                snapshot_repair_interrupt=args.snapshot_repair_interrupt,
                snapshot_receiver_binary=args.snapshot_receiver_binary.resolve()
                if args.snapshot_receiver_binary
                else None,
                voter_replacement=five_voter_modes.get(
                    args.voter_replacement, args.voter_replacement
                ),
                data_voters=6
                if args.grouped_source
                else 5
                if args.voter_replacement in five_voter_modes
                else 3,
                mixed_voter_crash=args.mixed_voter_crash,
                crash_payload_bytes=args.crash_payload_bytes,
                mixed_resources=args.mixed_resources,
                public_read_history_writers=args.public_read_history_writers
                or int(args.public_read_history),
                public_read_history_lost_replies=args.public_read_history_lost_replies,
                disk_full_scope=args.data_disk_full,
                previous_replacement_metadata_binary=args.replacement_previous_metadata_binary.resolve()
                if args.replacement_previous_metadata_binary
                else None,
                previous_replacement_data_binary=args.replacement_previous_data_binary.resolve()
                if args.replacement_previous_data_binary
                else None,
                store_root_cli=args.store_root_cli.resolve()
                if args.store_root_cli
                else None,
                verify_encrypted_replacement=args.verify_encrypted_replacement.resolve()
                if args.verify_encrypted_replacement
                else None,
                plaintext_predecessors=args.plaintext_predecessors,
                plaintext_predecessor_data_binary=args.plaintext_predecessor_data_binary.resolve()
                if args.plaintext_predecessor_data_binary
                else None,
                precompact_plaintext_donor=args.precompact_plaintext_donor,
                relational_replacement=args.relational_replacement,
            )
            if args.voter_replacement == "mounted-compaction":
                print(
                    "Compaction deferred without a surviving quorum and a cold quorum preserved the write made during staging."
                )
            elif args.voter_replacement == "concurrent-compaction":
                print(
                    "Both compacted voters formed a cold quorum and verified all acknowledged writes."
                )
            elif args.voter_replacement == "windowed-compaction":
                print(
                    "Both cold voters replayed the original windowed receipt and rejected a changed payload after sparse archive compaction."
                )
            elif args.voter_replacement == "scheduled-compaction":
                print(
                    "Two scheduled WAL compactions preserved acknowledged writes and exact retries on a cold quorum."
                )
            elif (
                args.voter_replacement
                and args.voter_replacement != "live-snapshot-repair"
            ):
                print(
                    "A cold successor quorum recovered the original receipt and committed a new write."
                )
            elif args.voter_rejoin == "missing-log":
                print(
                    "The voter with a missing log could not restore quorum. A "
                    "healthy shard accepted a write, and the original voter "
                    "caught up after its log was returned."
                )
            elif args.voter_rejoin:
                print(
                    f"{args.metadata_backend} data voter caught up through a cold majority "
                    "and locally applied the writes it missed while offline."
                )
            if (
                args.mixed_rows
                or args.voter_rejoin
                or args.voter_replacement
                or args.data_disk_full
                or args.public_read_history
            ):
                raise SystemExit(0)
        else:
            exercise(
                args.binary.resolve(),
                Path(root),
                args.data_binary.resolve() if args.data_binary else None,
                args.quepaxa_data,
                follower_data_binary=args.follower_data_binary.resolve()
                if args.follower_data_binary
                else None,
            )
        if not (
            args.grouped_source
            or args.sql_ddl
            or args.sql_drop
            or args.sql_fk
            or args.sql_sequence
            or args.sql_session
            or args.sql_schema_validation
        ):
            exercise_raft_definitions(args.binary.resolve(), Path(root) / "raft")
    if args.grouped_source:
        print(
            f"{args.metadata_backend} published a grouped source across two disjoint shards, visible from a second coordinator voter."
        )
        raise SystemExit(0)
    if args.sql_temp:
        print(
            f"{args.metadata_backend} catalog and data recovered the restarted native owner "
            "and retired its former temporary table. The unlogged table recovered empty "
            "and enforced its CHECK and self-referencing foreign key constraints. "
            "Stateless MERGE and FK writes committed."
        )
        raise SystemExit(0)
    if args.sql_session:
        print(
            "A public SQL connection retained its table snapshot across a concurrent "
            f"write and a cold {args.metadata_backend} metadata majority restart. "
            "Rollback released the snapshot. A subsequent transaction committed an insert, "
            "update, and delete that became visible together on another voter. The closed "
            "connection rejected reuse."
        )
        raise SystemExit(0)
    if args.sql_schema_validation:
        print(
            f"SQL SET NOT NULL published after {args.metadata_backend} catalog handoff. "
            "Cold metadata majorities recovered the admitted job and published schema, "
            f"and {'QuePaxa' if args.quepaxa_data else 'Raft'} data rejected NULL."
        )
        raise SystemExit(0)
    if args.sql_sequence:
        print(
            f"{args.metadata_backend} SQL sequence allocations and retirement survived cold metadata majority restarts."
        )
        raise SystemExit(0)
    if args.sql_fk_partition:
        print(f"{args.metadata_backend} published the partitioned foreign-key table.")
        raise SystemExit(0)
    if args.sql_fk:
        print(
            f"{args.metadata_backend} foreign-key enforcement survived cold metadata "
            "and data majority restarts and concurrent parent deletes."
        )
        raise SystemExit(0)
    if args.sql_drop:
        if args.sql_drop in PREPARED_DATABASE_RETIREMENT:
            decision = "commit" if args.sql_drop in PREPARED_COMMIT else "rollback"
            if args.sql_drop in LOST_PREPARED_REPLY:
                print(
                    f"A surviving worker finished the durable {decision} without "
                    f"retrying {decision.upper()} PREPARED."
                )
            print(
                "Both prepared shard participants survived cold metadata and data restarts. "
                f"FORCE refused retirement until {decision}, then retired the database."
            )
            raise SystemExit(0)
        operation = {
            "restrict": "DROP TABLE",
            "cascade": "DROP TABLE CASCADE",
            "cascade-views": "DROP TABLE CASCADE",
            "schema": "DROP SCHEMA CASCADE",
            "database": "DROP DATABASE",
            "database-force": "DROP DATABASE WITH (FORCE)",
        }[args.sql_drop]
        print(
            f"Public SQL {operation} retired a populated shard and the deletion "
            "survived a cold metadata majority restart."
        )
        raise SystemExit(0)
    if args.sql_unique_index:
        print(
            f"SQL unique index enforced existing rows after cold {args.metadata_backend} catalog and data recovery."
        )
        raise SystemExit(0)
    if args.sql_ddl:
        print(
            f"Public SQL CREATE TABLE recovered on a cold {args.metadata_backend} metadata majority. "
            "The surviving data quorum recovered an acknowledged insert and committed an update and delete."
        )
        raise SystemExit(0)
    print(
        "Both metadata engines verified schema admission, stamped replacements and named index mutations. QuePaxa also verified signed requests, store report replay, engine exclusion and cold quorum recovery."
    )
    if args.quepaxa_data:
        print(
            "Production QuePaxa data voters verified cold quorum recovery, row and schema mutations, full-text index search and recreation, point reads, scans, queries, SQL reads, and rejection of strong reads after quorum loss."
        )
    elif args.data_binary:
        print(
            "Production Raft data voters verified row and schema mutations, follower point reads, scans, queries, SQL reads, and full-text index search and recreation on a shard placed by QuePaxa metadata."
        )
