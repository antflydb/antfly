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
import json
import math
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

import conftest as harness
import psycopg
import requests
from bench_descriptor_pressure import descriptor_reader, distribution
from test_grep_indexed import logical_process_reader
from test_pgwire_transactions import _wait_for_pool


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
            if client.execute("SELECT 1").fetchone() != (1,):
                raise RuntimeError("unexpected SELECT result")
            latencies.append(time.perf_counter() - start)
        return latencies

    report["before_connections"] = sample()
    with ExitStack() as clients, requests.Session() as http:
        active = [clients.enter_context(connect()) for _ in range(args.active)]
        for client in active:
            queries(client)
        idle = []
        report["before_idle"] = sample()
        with ThreadPoolExecutor(args.active) as workers:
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
                jobs = [workers.submit(queries, client) for client in active]
                health = []
                for _ in range(args.queries):
                    start = time.perf_counter()
                    http.get(
                        f"{server.health_url}/healthz", timeout=5
                    ).raise_for_status()
                    health.append(time.perf_counter() - start)
                sql = [latency for job in jobs for latency in job.result()]
                level = {
                    "idle_clients": count,
                    **sample(),
                    "query": distribution(sql),
                    "health": distribution(health),
                }
                # Prove every counted idle socket still belongs to a live session.
                for client in idle:
                    if client.execute("SELECT 1").fetchone() != (1,):
                        raise RuntimeError("idle client lost its session")
                report["levels"].append(level)
        _wait_for_pool(
            server,
            connected_clients=len(active) + len(idle),
            transaction_slots_in_use=0,
        )
        close_clients(active + idle)
    _wait_for_pool(server, connected_clients=0, transaction_slots_in_use=0)
    time.sleep(args.recovery_seconds)
    report["after_disconnect"] = sample()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=harness.DEFAULT_ANTFLY_BIN)
    parser.add_argument("--idle", nargs="+", type=int, default=[0, 16, 48])
    parser.add_argument("--active", type=int, default=2)
    parser.add_argument("--slots", type=int, default=2)
    parser.add_argument("--queries", type=int, default=30)
    parser.add_argument("--recovery-seconds", type=float, default=1)
    args = parser.parse_args()
    if args.idle != sorted(set(args.idle)) or min(args.idle) < 0:
        parser.error("--idle must contain increasing nonnegative counts")
    if min(args.active, args.slots, args.queries) < 1 or args.recovery_seconds < 0:
        parser.error(
            "active, slots and queries must be positive and recovery nonnegative"
        )
    max_connections = max(args.idle) + args.active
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
        },
    )
    report = {
        "active_clients": args.active,
        "transaction_slots": args.slots,
        "levels": [],
    }
    try:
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
