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

"""Measure pgwire client density against a fresh standalone production binary.

From the repo root, with the e2e dependencies and psycopg installed:
    PYTHONPATH=zig/scripts python zig/e2e/antfly/bench_pgwire_density.py --help
"""

import argparse
import base64
import http.client
import json
import math
import select
import socket
import struct
import subprocess
import sys
import time
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from threading import Condition, Event, Lock
from urllib.parse import urlsplit

import conftest as harness
import psycopg
import requests
from bench_descriptor_pressure import descriptor_reader, distribution
from test_grep_indexed import logical_process_reader
from test_pgwire_transactions import _wait_for_pool

PORTAL_BODY = b"x" * 16384
DENSITY_ROWS = 32
PRESSURE_STATEMENT_TIMEOUT_MS = 100


def thread_count(pid):
    if sys.platform == "linux":
        return len(list(Path(f"/proc/{pid}/task").iterdir()))
    return len(subprocess.check_output(["ps", "-M", "-p", str(pid)]).splitlines()) - 1


def close_clients(sessions):
    # libpq sends Terminate and closes its descriptor without waiting for the
    # server. Keep a read handle for each healthy plaintext session so recovery
    # is sampled after the listener actually closes its side of every socket.
    with ExitStack() as handles:
        readers = []
        for client in sessions:
            reader = socket.fromfd(client.fileno(), socket.AF_INET, socket.SOCK_STREAM)
            readers.append(handles.enter_context(reader))
            client.close()
        deadline = time.monotonic() + 30
        for reader in readers:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("pgwire disconnects did not drain within 30 seconds")
            reader.settimeout(remaining)
            if reader.recv(1):
                raise RuntimeError("unexpected pgwire data after Terminate")


def pool_metrics(server):
    response = requests.get(f"{server.health_url}/metrics", timeout=5)
    response.raise_for_status()
    return {
        key.removeprefix("antfly_pgwire_"): int(value)
        for key, value in (
            line.split()
            for line in response.text.splitlines()
            if line.startswith("antfly_pgwire_")
        )
    }


def retained_snapshot(server, wire, connected):
    # Health metrics are cached. Keep the suspended portal alive through a
    # snapshot refresh; Flush neither fetches rows nor releases its slot.
    observed = time.monotonic()
    while time.monotonic() - observed < 12:
        wire.sendall(frame(b"H"))
        sample = pool_metrics(server)
        if (
            time.monotonic() - observed >= 5.1
            and sample["connected_clients"] == connected
            and sample["transaction_slots_in_use"] == 1
            and sample["retained_bytes"] > 0
        ):
            return sample
        time.sleep(0.25)
    raise TimeoutError("no fresh metrics snapshot for the suspended portal")


def frame(tag, payload=b""):
    return tag + struct.pack("!I", len(payload) + 4) + payload


def read_portal(reader, stop, expected_body=PORTAL_BODY):
    rows = []
    while True:
        header = reader.read(5)
        if len(header) != 5:
            raise EOFError("portal closed before completion")
        length = struct.unpack("!I", header[1:])[0]
        if not 4 <= length <= 1 << 20:
            raise ValueError(f"unexpected response length {length}")
        payload = reader.read(length - 4)
        if len(payload) != length - 4:
            raise EOFError("short portal frame")
        tag = header[:1]
        if tag == b"E":
            raise RuntimeError(f"portal error {payload!r}")
        if tag == b"D":
            columns, size = struct.unpack_from("!Hi", payload)
            if columns != 2 or size < 0:
                raise ValueError("expected two non-null text fields")
            tail = payload[6 + size :]
            if tail != struct.pack("!I", len(expected_body)) + expected_body:
                raise ValueError("slow reader lost row payload")
            rows.append(payload[6 : 6 + size].decode())
        if tag == stop:
            return rows


def open_portal(wire, reader):
    sql = b"SELECT id, body FROM density_rows ORDER BY id"
    bind = b"density\0\0" + struct.pack("!HHH", 0, 0, 0)
    wire.sendall(
        frame(b"P", b"\0" + sql + b"\0\0\0")
        + frame(b"B", bind)
        + frame(b"E", b"density\0" + struct.pack("!I", 1))
        + frame(b"H")
    )
    if read_portal(reader, b"s") != ["00"]:
        raise ValueError("portal did not suspend after the first row")


def drain_slow_portal(wire, reader, delay):
    wire.sendall(frame(b"E", b"density\0" + struct.pack("!I", 0)) + frame(b"S"))
    time.sleep(delay)
    if read_portal(reader, b"Z") != [f"{i:02}" for i in range(1, DENSITY_ROWS)]:
        raise ValueError("resumed portal returned incorrect remaining rows")


class HttpPressure:
    """Keep verified HTTP peers and unfinished request bodies live across levels."""

    def __init__(self, stack, server, args):
        target = urlsplit(server.api_url)
        self.path = target.path.rstrip("/") + "/sql"
        auth = base64.b64encode(
            f"admin:{harness.AUTH_BOOTSTRAP_PASSWORD}".encode()
        ).decode()
        self.headers = {
            "Authorization": f"Basic {auth}",
            "Content-Type": "application/json",
        }
        self.peers = []
        for _ in range(args.http_peers):
            peer = http.client.HTTPConnection(target.hostname, target.port, timeout=15)
            stack.callback(peer.close)
            peer.request(
                "POST",
                self.path,
                json.dumps({"statement": "SELECT 'density-peer'"}),
                self.headers,
            )
            reply = peer.getresponse()
            payload = reply.read()
            if (
                reply.status != 200
                or json.loads(payload)["rows"] != [["density-peer"]]
                or peer.sock is None
            ):
                raise RuntimeError(
                    f"HTTP SQL setup returned {reply.status}, body={payload[:300]!r}, connected={peer.sock is not None}"
                )
            self.peers.append((peer, peer.sock))
        self.uploads = []
        for _ in range(args.slow_uploads):
            peer = http.client.HTTPConnection(target.hostname, target.port, timeout=15)
            stack.callback(peer.close)
            peer.request(
                "POST",
                self.path,
                b"{",
                {**self.headers, "Content-Length": str(args.upload_bytes)},
            )
            self.uploads.append(peer)

    def start_read(self):
        peer, connected = self.peers[0]
        peer.request(
            "POST",
            self.path,
            json.dumps({"statement": "SELECT id, body FROM density_rows ORDER BY id"}),
            self.headers,
        )
        reply = peer.getresponse()
        if reply.status != 200 or peer.sock is not connected:
            raise RuntimeError("HTTP reader lost its retained connection")
        return reply

    def verify(self):
        for peer, connected in self.peers:
            peer.request(
                "POST",
                self.path,
                json.dumps({"statement": "SELECT 'density-peer'"}),
                self.headers,
            )
            reply = peer.getresponse()
            if (
                reply.status != 200
                or json.load(reply)["rows"] != [["density-peer"]]
                or peer.sock is not connected
            ):
                raise RuntimeError("retained HTTP peer failed under load")
        # An unfinished peer must still be waiting for the rest of its body.
        if any(select.select([peer.sock], [], [], 0)[0] for peer in self.uploads):
            raise RuntimeError("an unfinished upload was answered or closed early")


def query_one(client):
    if client.execute("SELECT 1").fetchone() != (1,):
        raise RuntimeError("unexpected SELECT result")


class QueryFailure(Exception):
    """A server error with a verified idle connection after the failed offer."""

    def __init__(self, sqlstate, message):
        super().__init__(message)
        self.sqlstate = sqlstate


def run_open_loop(
    workers,
    clients,
    queries,
    interval_ms,
    capacity,
    pressure=None,
    offering=None,
    execute=query_one,
):
    """Offer queries independently of replies. One worker owns each connection."""
    pending = deque()
    ready = Condition()
    finished = False

    def consume(client):
        waits, service, completions = [], [], []
        outcomes = Counter()
        last_reply = 0.0
        first_success = None
        while True:
            with ready:
                ready.wait_for(lambda: pending or finished)
                if not pending:
                    return (
                        waits,
                        service,
                        completions,
                        outcomes,
                        last_reply,
                        first_success,
                    )
                offered_at, queued_at = pending.popleft()
            started = time.perf_counter()
            waits.append(started - queued_at)
            accepted = True
            if pressure is not None:
                pressure.start_query()
            try:
                execute(client)
            except psycopg.Error as exc:
                if exc.sqlstate not in {"53300", "57014"}:
                    raise
                outcomes["refused", exc.sqlstate] += 1
                accepted = False
            except QueryFailure as exc:
                outcomes["failed", exc.sqlstate] += 1
                accepted = False
            finally:
                if pressure is not None:
                    pressure.finish_query(refused=not accepted)
            last_reply = time.perf_counter()
            if accepted:
                if first_success is None:
                    first_success = last_reply
                completions.append(last_reply - offered_at)
            service.append(last_reply - started)

    jobs = []
    offered = len(clients) * queries
    dropped = 0
    high_water = 0
    max_offer_lag = 0.0
    try:
        for client in clients:
            jobs.append(workers.submit(consume, client))
        origin = time.perf_counter()
        if offering is not None:
            offering.set()
        interval = interval_ms / (1000 * len(clients))
        for index in range(offered):
            offered_at = origin + interval * index
            remaining = offered_at - time.perf_counter()
            if remaining > 0:
                time.sleep(remaining)
            with ready:
                queued_at = time.perf_counter()
                max_offer_lag = max(max_offer_lag, queued_at - offered_at)
                if len(pending) == capacity:
                    dropped += 1
                else:
                    pending.append((offered_at, queued_at))
                    high_water = max(high_water, len(pending))
                    ready.notify()
    finally:
        with ready:
            finished = True
            ready.notify_all()

    waits, service, completed = [], [], []
    outcomes = Counter()
    drained_at = offered_at
    successes = []
    for job in jobs:
        queue_times, reply_times, completions, errors, last_reply, first_success = (
            job.result()
        )
        if first_success is not None:
            successes.append(first_success)
        waits.extend(queue_times)
        service.extend(reply_times)
        completed.extend(completions)
        outcomes.update(errors)
        drained_at = max(drained_at, last_reply)
    started = len(waits)
    if started + dropped != offered or len(completed) + outcomes.total() != started:
        raise RuntimeError("open-loop query counts do not reconcile")
    refused = {
        code: count for (kind, code), count in outcomes.items() if kind == "refused"
    }
    failed = {
        code: count for (kind, code), count in outcomes.items() if kind == "failed"
    }
    return {
        "offered": offered,
        "started": started,
        "completed": len(completed),
        "refused": sum(refused.values()),
        "refused_by_sqlstate": refused,
        "failed": sum(failed.values()),
        "failed_by_sqlstate": failed,
        "dropped": dropped,
        "queue_capacity": capacity,
        "peak_queued": high_water,
        "client_queue": distribution(waits) if waits else None,
        "start_to_reply": distribution(service) if service else None,
        "offer_to_completion": distribution(completed) if completed else None,
        "first_success_ms": 1000 * (min(successes) - origin) if successes else None,
        "max_offer_lag_ms": 1000 * max_offer_lag,
        "last_offer_to_drain_ms": 1000 * (drained_at - offered_at),
    }


class CompletionPressure:
    def __init__(self):
        self.refusal = Event()
        self.lock = Lock()
        self.started = 0
        self.finished = 0

    def start_query(self):
        with self.lock:
            self.started += 1

    def finish_query(self, refused):
        with self.lock:
            self.finished += 1
            if refused:
                self.refusal.set()

    def time_command(self, cursor, sql):
        with self.lock:
            finished_before = self.finished
            start = time.perf_counter()
        cursor.execute(sql)
        with self.lock:
            elapsed = time.perf_counter() - start
            # Includes arrivals already in flight and those started during SQL.
            overlapping = self.started - finished_before
        return elapsed * 1000, overlapping


def complete_under_pressure(workers, held, peer, active, args):
    # The held cursor and this peer own both transaction slots before arrivals.
    with psycopg.ClientCursor(peer) as rollback:
        rollback.execute("BEGIN")
        rollback.execute("SELECT 1")
        pressure = CompletionPressure()
        arrivals = workers.submit(
            run_open_loop,
            workers,
            active,
            args.queries,
            args.offer_interval_ms,
            args.offer_queue,
            pressure,
        )
        if not pressure.refusal.wait(2):
            if arrivals.done():
                arrivals.result()
            raise TimeoutError(
                "no admission refusal observed with both transaction slots occupied"
            )
        rollback_job = workers.submit(pressure.time_command, rollback, "ROLLBACK")
        try:
            commit_ms, commit_overlap = pressure.time_command(held, "COMMIT")
        finally:
            rollback_ms, rollback_overlap = rollback_job.result()
        results = arrivals.result()
        if not commit_overlap or not rollback_overlap:
            raise RuntimeError(
                "completion pressure needs SQL arrivals overlapping both COMMIT and ROLLBACK"
            )
        return {
            "arrival_statement_timeout_ms": PRESSURE_STATEMENT_TIMEOUT_MS,
            "commit_ms": commit_ms,
            "peer_rollback_ms": rollback_ms,
            "commit_overlapping_queries": commit_overlap,
            "peer_rollback_overlapping_queries": rollback_overlap,
            "arrivals": results,
        }


def principal_clients(server, stack, user, count):
    response = requests.post(
        server.url + "/auth/v1/users/" + user,
        auth=("admin", harness.AUTH_BOOTSTRAP_PASSWORD),
        json={"password": "density-test-only", "initial_policies": []},
        timeout=10,
    )
    response.raise_for_status()
    return [
        stack.enter_context(
            psycopg.connect(
                host=server.host,
                port=server.pgwire_port,
                dbname="default",
                user=user,
                password="density-test-only",
                autocommit=True,
                sslmode="disable",
                connect_timeout=5,
            )
        )
        for _ in range(count)
    ]


def measure_two_tenants(server, args):
    """A fills every slot and queues up to its limit before B offers work."""
    _wait_for_pool(server, transaction_queue_capacity=args.active)
    capacity = pool_metrics(server)
    waiter_limit = capacity.get("transaction_principal_queue_capacity", args.active)
    with ExitStack() as stack:
        tenant_a = principal_clients(
            server, stack, "density_a", args.slots + waiter_limit
        )
        owners, waiters = tenant_a[: args.slots], tenant_a[args.slots :]
        (tenant_b,) = principal_clients(server, stack, "density_b", 1)
        query_one(tenant_b)
        with ThreadPoolExecutor(len(waiters) + 2) as workers:

            def offers():
                return run_open_loop(
                    workers,
                    [tenant_b],
                    args.queries,
                    args.offer_interval_ms,
                    args.queries,
                )

            baseline = offers()

            def trial(waiter_count):
                # Metrics refresh asynchronously. Cross an idle snapshot so a
                # transient waiter count from the previous trial cannot qualify.
                _wait_for_pool(
                    server, transaction_slots_in_use=0, transaction_waiters=0
                )
                for owner in owners:
                    owner.execute("BEGIN")
                try:
                    pending = [
                        workers.submit(query_one, client)
                        for client in waiters[:waiter_count]
                    ]
                    _wait_for_pool(
                        server,
                        transaction_slots_in_use=args.slots,
                        transaction_waiters=waiter_count,
                    )
                    offering = Event()
                    results = workers.submit(
                        run_open_loop,
                        workers,
                        [tenant_b],
                        args.queries,
                        args.offer_interval_ms,
                        args.queries,
                        offering=offering,
                    )
                    if not offering.wait(5):
                        raise RuntimeError("tenant B did not start")
                    time.sleep(args.offer_interval_ms * (args.queries - 1) / 2000)
                finally:
                    for owner in owners:
                        owner.execute("ROLLBACK")
                for job in pending:
                    job.result()
                contended = results.result()
                query_one(tenant_b)
                return {
                    **contended,
                    "a_waiters": waiter_count,
                    "rejection_rate": contended["refused"] / contended["offered"],
                }

            full = len(waiters) == args.active
            return {
                "baseline": baseline,
                "a_slots": len(owners),
                "full_queue" if full else "principal_limit": trial(len(waiters)),
                "one_place_free" if full else "one_below_principal_limit": trial(
                    len(waiters) - 1
                ),
            }


def measure(server, args, report):
    pid = server.proc.pid
    memory = logical_process_reader(pid)
    fds = descriptor_reader(pid)

    def sample():
        return {**memory(), "threads": thread_count(pid), "fds": fds()}

    def connect():
        return psycopg.connect(
            host=server.host,
            port=server.pgwire_port,
            dbname="default",
            user="admin",
            password=harness.AUTH_BOOTSTRAP_PASSWORD,
            autocommit=True,
            sslmode="disable",
            connect_timeout=5,
        )

    def queries(client):
        latencies = []
        for _ in range(args.queries):
            start = time.perf_counter()
            query_one(client)
            latencies.append(time.perf_counter() - start)
        return latencies

    report["before_connections"] = sample()
    with ExitStack() as clients, requests.Session() as http:
        active = [clients.enter_context(connect()) for _ in range(args.active)]
        for client in active:
            queries(client)
        if args.mixed:
            held = clients.enter_context(connect())
            portal = clients.enter_context(connect())
            cursor = clients.enter_context(psycopg.ClientCursor(held))
            cursor.execute("CREATE TABLE density_rows (id TEXT PRIMARY KEY, body TEXT)")
            body = PORTAL_BODY.decode()
            for offset in range(0, DENSITY_ROWS, 4):
                rows = ",".join(
                    f"('{i:02}','{body}')" for i in range(offset, offset + 4)
                )
                # Catalog publication can overlap fixture setup on a fresh node.
                # Retry only a serialization failure that aborted the statement.
                for attempt in range(5):
                    try:
                        cursor.execute(f"INSERT INTO density_rows VALUES {rows}")
                        break
                    except psycopg.errors.SerializationFailure:
                        if attempt == 4:
                            raise
                        time.sleep(0.05 * 2**attempt)
            cursor.execute("CREATE TABLE density_writes (id TEXT PRIMARY KEY)")
            pressure = HttpPressure(clients, server, args)
            wire = clients.enter_context(
                socket.fromfd(portal.fileno(), socket.AF_INET, socket.SOCK_STREAM)
            )
            wire.settimeout(10)
            wire.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
            reader = clients.enter_context(wire.makefile("rb"))
        idle = []
        report["before_idle"] = sample()
        with ThreadPoolExecutor(
            args.active + int(args.mixed) + int(args.open_loop)
        ) as workers:
            for count in args.idle:
                try:
                    while len(idle) < count:
                        idle.append(clients.enter_context(connect()))
                except psycopg.OperationalError as exc:
                    report["connection_failure"] = {
                        "requested_idle": count,
                        "connected_idle": len(idle),
                        "error": str(exc),
                    }
                    report["connection_failure"].update(sample())
                    break
                if args.completion_pressure:
                    # Only the arrivals used to prove saturation get a short deadline.
                    for client in active:
                        with psycopg.ClientCursor(client) as offered:
                            offered.execute(
                                f"SET statement_timeout = {PRESSURE_STATEMENT_TIMEOUT_MS}"
                            )
                if args.mixed:
                    cursor.execute("BEGIN")
                    cursor.execute(
                        "DECLARE held CURSOR WITH HOLD FOR SELECT id FROM density_rows ORDER BY id"
                    )
                    cursor.execute("FETCH 1 FROM held")
                    if cursor.fetchall() != [("00",)]:
                        raise ValueError("incorrect held cursor prefix")
                    if args.completion_pressure:
                        completion = complete_under_pressure(
                            workers, cursor, portal, active, args
                        )
                        for client in active:
                            with psycopg.ClientCursor(client) as offered:
                                offered.execute("RESET statement_timeout")
                    else:
                        cursor.execute("COMMIT")
                    open_portal(wire, reader)
                    http_reader = pressure.start_read()
                    retained_sample = retained_snapshot(
                        server, wire, count + len(active) + 2
                    )
                if args.open_loop:
                    arrivals = workers.submit(
                        run_open_loop,
                        workers,
                        active,
                        args.queries,
                        args.offer_interval_ms,
                        args.offer_queue,
                    )
                else:
                    jobs = [workers.submit(queries, client) for client in active]
                if args.mixed:
                    # Keep the suspended portal's slot occupied while work is offered.
                    time.sleep(args.reader_delay_ms / 1000)
                    slow = workers.submit(
                        drain_slow_portal, wire, reader, args.reader_delay_ms / 1000
                    )
                    write_start = time.perf_counter()
                    cursor.execute(
                        f"INSERT INTO density_writes VALUES ('level-{count}') RETURNING id"
                    )
                    if cursor.fetchall() != [(f"level-{count}",)]:
                        raise ValueError("foreground write lost its acknowledgement")
                    write_ms = (time.perf_counter() - write_start) * 1000
                health = []
                for _ in range(args.queries):
                    start = time.perf_counter()
                    http.get(
                        f"{server.health_url}/healthz", timeout=5
                    ).raise_for_status()
                    health.append(time.perf_counter() - start)
                level = {
                    "idle_clients": count,
                    "health": distribution(health),
                }
                if args.completion_pressure:
                    level["held_cursor_completion"] = completion
                if args.open_loop:
                    level["open_loop"] = arrivals.result()
                    level["offered_query"] = level["open_loop"]["offer_to_completion"]
                else:
                    level["query"] = distribution(
                        [latency for job in jobs for latency in job.result()]
                    )
                level.update(sample())
                if args.mixed:
                    level["foreground_write_ms"] = write_ms
                    with http_reader:
                        rows = json.load(http_reader)["rows"]
                    if rows != [
                        [f"{i:02}", PORTAL_BODY.decode()] for i in range(DENSITY_ROWS)
                    ]:
                        raise ValueError("delayed HTTP reader lost rows")
                    pressure.verify()
                    level.update(
                        http_peers=args.http_peers, unfinished_uploads=args.slow_uploads
                    )
                    slow.result()
                    cursor.execute("FETCH ALL FROM held")
                    if cursor.fetchall() != [
                        (f"{i:02}",) for i in range(1, DENSITY_ROWS)
                    ]:
                        raise ValueError(
                            "held cursor returned incorrect remaining rows after commit"
                        )
                    cursor.execute("CLOSE held")
                    level["pool_during_retention"] = retained_sample
                if args.open_loop:
                    recovery = []
                    for client in active:
                        started = time.perf_counter()
                        query_one(client)
                        recovery.append(time.perf_counter() - started)
                    level["recovery_query"] = distribution(recovery)
                # Prove every counted idle socket still belongs to a live session.
                for client in idle:
                    if client.execute("SELECT 1").fetchone() != (1,):
                        raise RuntimeError("idle client lost its session")
                report["levels"].append(level)
        _wait_for_pool(
            server,
            connected_clients=len(active) + len(idle) + 2 * int(args.mixed),
            transaction_slots_in_use=0,
        )
        if args.mixed:
            cursor.close()
            reader.close()
            wire.close()
            close_clients([portal])
            # Deliberately abandon one transaction and observe server-side expiry.
            with psycopg.ClientCursor(held) as expiring:
                expiring.execute("BEGIN")
            _wait_for_pool(server, expired_idle_transaction_total=1)
            held.close()
        disconnect_started = time.perf_counter()
        close_clients(active + idle)
        report["disconnect_to_eof_ms"] = 1000 * (
            time.perf_counter() - disconnect_started
        )
    _wait_for_pool(
        server,
        connected_clients=0,
        transaction_slots_in_use=0,
        session_bytes=0,
        retained_bytes=0,
    )
    report["disconnect_to_zero_snapshot_ms"] = 1000 * (
        time.perf_counter() - disconnect_started
    )
    report["pool_after_disconnect"] = pool_metrics(server)
    time.sleep(args.recovery_seconds)
    report["after_disconnect"] = sample()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=harness.DEFAULT_ANTFLY_BIN)
    parser.add_argument("--idle", nargs="+", type=int, default=[0, 16, 48])
    parser.add_argument("--active", type=int, default=2)
    parser.add_argument("--slots", type=int, default=2)
    parser.add_argument("--queries", type=int, default=30)
    parser.add_argument(
        "--two-tenant",
        action="store_true",
        help="measure an independent principal while another fills all slots and queues up to its limit",
    )
    parser.add_argument("--recovery-seconds", type=float, default=1)
    parser.add_argument(
        "--mixed",
        action="store_true",
        help="Hold a cursor across commit and delay a suspended portal reader while offering SQL at a fixed rate",
    )
    parser.add_argument(
        "--http-peers",
        type=int,
        default=32,
        help="Persistent HTTP connections in the mixed workload",
    )
    parser.add_argument(
        "--slow-uploads",
        type=int,
        default=8,
        help="Unfinished HTTP request bodies in the mixed workload",
    )
    parser.add_argument(
        "--upload-bytes",
        type=int,
        default=4 << 20,
        help="Declared size of each unfinished upload",
    )
    parser.add_argument(
        "--open-loop",
        action="store_true",
        help="Offer work independently of replies (also enabled by --mixed)",
    )
    parser.add_argument(
        "--offer-queue",
        type=int,
        default=32,
        help="Maximum number of queries waiting for a client worker",
    )
    parser.add_argument(
        "--offer-interval-ms",
        type=float,
        default=5,
        help="Interval per active client; arrivals are staggered across clients",
    )
    parser.add_argument("--reader-delay-ms", type=float, default=75)
    parser.add_argument(
        "--completion-pressure",
        action="store_true",
        help="Measure held-cursor COMMIT and a peer ROLLBACK with both slots occupied as SQL arrives",
    )
    args = parser.parse_args()
    if args.two_tenant and (args.mixed or args.completion_pressure):
        parser.error("--two-tenant runs independently of the mixed workload")
    if args.completion_pressure and args.slots != 2:
        parser.error("--completion-pressure needs two slots, one per transaction")
    args.mixed = args.mixed or args.completion_pressure
    args.open_loop = args.open_loop or args.mixed or args.two_tenant
    if args.offer_queue < 1:
        parser.error("offer queue capacity must be positive")
    if not all(
        math.isfinite(x) and x > 0
        for x in (args.offer_interval_ms, args.reader_delay_ms)
    ):
        parser.error("offer interval and reader delay must be finite and positive")
    if args.http_peers < 1 or args.slow_uploads < 0 or args.upload_bytes < 2:
        parser.error(
            "mixed workload needs a reader, nonnegative uploads, and at least two declared bytes"
        )
    if args.idle != sorted(set(args.idle)) or min(args.idle) < 0:
        parser.error("--idle must contain increasing nonnegative counts")
    if min(args.active, args.slots, args.queries) < 1 or args.recovery_seconds < 0:
        parser.error(
            "active, slots and queries must be positive and recovery nonnegative"
        )
    max_connections = max(args.idle) + args.active + 2 * int(args.mixed)
    if args.two_tenant:
        max_connections = args.slots + args.active + 1
    if max(max_connections, args.slots) > 65535 or not math.isfinite(
        args.recovery_seconds
    ):
        parser.error(
            "client and slot counts must fit in 16 bits and recovery must be finite"
        )
    server = harness.StandaloneAntflyServer(
        str(args.binary.resolve()),
        "127.0.0.1",
        0,
        metrics=True,
        pgwire_options={
            "max_connections": max(max_connections, args.slots),
            "max_transactions": args.slots,
            **(
                {
                    "max_transaction_waiters": args.active,
                    "transaction_wait_timeout_ms": 60000,
                }
                if args.two_tenant
                else {}
            ),
            **({"idle_transaction_timeout_ms": 3000} if args.mixed else {}),
        },
    )
    report = {
        "active_clients": args.active,
        "transaction_slots": args.slots,
        "levels": [],
        "mixed": args.mixed,
        "open_loop": args.open_loop,
        "offer_interval_ms": args.offer_interval_ms if args.open_loop else None,
        "reader_delay_ms": args.reader_delay_ms if args.mixed else None,
    }
    try:
        if args.two_tenant:
            report["two_tenant"] = measure_two_tenants(server, args)
        else:
            measure(server, args, report)
        if "connection_failure" in report:
            raise SystemExit(1)
    except Exception as exc:
        report["error"] = str(exc)
        report["server_exit_code"] = server.proc.poll()
        print(server.debug_logs(), file=sys.stderr)
        raise
    finally:
        try:
            print(json.dumps(report, indent=2))
        finally:
            server.stop()


if __name__ == "__main__":
    main()
