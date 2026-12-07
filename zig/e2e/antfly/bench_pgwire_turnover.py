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

"""Compare native pgwire queue disciplines in the instrumented standalone build."""

import argparse
import json
import math
import os
import re
import socket
import struct
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from threading import Event
from unittest.mock import patch

import conftest as harness
import psycopg
from bench_pgwire_density import (
    QueryFailure,
    frame,
    pool_metrics,
    principal_clients,
    run_open_loop,
)

POLICIES = (
    "fifo",
    "admission",
    "round_robin",
    "admission_round_robin",
    "counted",
    "headroom",
)
ADMISSION_POLICIES = ("fifo", "admission", "counted")
HEADROOM_POLICIES = ("fifo", "admission", "headroom")
ADMISSION_WORKLOADS = ("single", "mixed", "overload")
SERVER_ERROR = re.compile(
    r"pgwire benchmark error sqlstate=(\w+) stage=(\w) cause=(\w+)"
)


def message(reader):
    header = reader.read(5)
    if len(header) != 5:
        raise EOFError("incomplete pgwire header")
    length = struct.unpack_from("!I", header, 1)[0]
    if not 4 <= length <= 65536:
        raise ValueError(f"unexpected frame length {length}")
    body = reader.read(length - 4)
    if len(body) != length - 4:
        raise EOFError("incomplete pgwire body")
    return header[:1], body


def query_error(reader, body, waiting_for_slot):
    fields = {field[:1]: field[1:] for field in body.split(b"\0") if field}
    if fields[b"S"] != b"ERROR" or message(reader) != (b"Z", b"I"):
        raise RuntimeError(f"failed cycle did not return to idle: {fields!r}")
    code, detail = fields[b"C"].decode(), fields[b"M"].decode()
    if waiting_for_slot and code in {"53300", "57014"}:
        raise psycopg.errors.lookup(code)(detail)
    raise QueryFailure(code, detail)


def held_query(channel, hold_seconds):
    wire, reader = channel
    wire.sendall(
        frame(b"P", b"\0SELECT 1\0\0\0") + frame(b"B", b"\0\0" + bytes(6)) + frame(b"H")
    )
    for expected in (b"1", b"2"):
        tag, body = message(reader)
        if tag == b"E":
            wire.sendall(frame(b"S"))
            query_error(reader, body, waiting_for_slot=expected == b"1")
        if (tag, body) != (expected, b""):
            raise ValueError(f"unexpected admission response {(tag, body)!r}")
    time.sleep(hold_seconds)
    wire.sendall(frame(b"E", bytes(5)) + frame(b"S"))
    for expected in (
        (b"D", struct.pack("!HI", 1, 1) + b"1"),
        (b"C", b"SELECT 1\0"),
        (b"Z", b"I"),
    ):
        actual = message(reader)
        if actual[0] == b"E":
            query_error(reader, actual[1], waiting_for_slot=False)
        if actual != expected:
            raise ValueError(f"expected {expected!r}, received {actual!r}")


def read_counters(server, connected, policy, minimum_ns=0):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        metrics = pool_metrics(server)
        if "bench_policy" not in metrics:
            raise RuntimeError("apply the turnover benchmark patch and rebuild Antfly")
        if metrics["bench_policy"] != POLICIES.index(policy):
            raise RuntimeError("listener is using a different queue discipline")
        busy_ns = metrics["bench_busy_ns"]
        if (
            metrics["connected_clients"] == connected
            and metrics["transaction_slots_in_use"] == 0
            and busy_ns >= minimum_ns
        ):
            return metrics
        time.sleep(0.1)
    raise TimeoutError("listener metrics did not reach the workload boundary")


def trial(args, policy, workload="overload", hold_ms=None, waiters=None):
    waiters = args.waiters if waiters is None else waiters
    hold_ms = args.hold_ms if hold_ms is None else hold_ms
    sparse_clients = 0 if workload == "single" else args.sparse_clients
    a_interval_ms = (
        args.control_a_interval_ms if workload == "mixed" else args.a_interval_ms
    )
    with ExitStack() as stack:
        with patch.dict(os.environ, ANTFLY_BENCH_QUEUE_POLICY=policy):
            server = harness.StandaloneAntflyServer(
                str(args.binary.resolve()),
                "127.0.0.1",
                0,
                metrics=True,
                api_root=harness.ANTFLY_PUBLIC_API_ROOT,
                pgwire_options={
                    "max_transactions": args.slots,
                    "max_transaction_waiters": waiters,
                    "max_connections": args.clients + sparse_clients,
                    "transaction_wait_timeout_ms": 30000,
                },
            )
        stack.callback(server.stop)
        clients = stack.enter_context(ExitStack())

        def channels(user, count):
            result = []
            for client in principal_clients(server, clients, user, count):
                wire = clients.enter_context(
                    socket.fromfd(client.fileno(), socket.AF_INET, socket.SOCK_STREAM)
                )
                wire.settimeout(35)
                result.append((wire, clients.enter_context(wire.makefile("rb"))))
            return result

        busy = channels("turnover_a", args.clients)
        sparse = channels("turnover_b", sparse_clients) if sparse_clients else []
        before = read_counters(server, len(busy) + len(sparse), policy)

        def transaction(channel):
            held_query(channel, hold_ms / 1000)

        # Equal time holding the slot for both principals. A starts first and
        # continues offering until B's last scheduled arrival.
        a_queries = math.ceil(
            (args.warmup_ms + args.queries * args.interval_ms) / a_interval_ms
        )
        offering = Event()
        with ThreadPoolExecutor(args.clients + sparse_clients + 1) as workers:
            start = time.perf_counter()
            a_result = workers.submit(
                run_open_loop,
                workers,
                busy,
                a_queries,
                a_interval_ms,
                args.clients,
                offering=offering,
                execute=transaction,
            )
            if not offering.wait(5):
                raise RuntimeError("busy principal did not start")
            b = None
            if sparse:
                time.sleep(args.warmup_ms / 1000)
                b = run_open_loop(
                    workers,
                    sparse,
                    args.queries // len(sparse),
                    args.interval_ms * len(sparse),
                    args.queries,
                    execute=transaction,
                )
            a = a_result.result()
            elapsed = time.perf_counter() - start
        clients.close()
        after = read_counters(server, 0, policy, before["bench_busy_ns"] + 1)
        occupied = (after["bench_busy_ns"] - before["bench_busy_ns"]) / 1e9
        mutex_ns = after.get("bench_mutex_ns", 0) - before.get("bench_mutex_ns", 0)
        mutex_wait_ns = after.get("bench_mutex_wait_ns", 0) - before.get(
            "bench_mutex_wait_ns", 0
        )
        sections = after.get("bench_mutex_sections", 0) - before.get(
            "bench_mutex_sections", 0
        )
        if (args.admission_experiment or args.headroom_experiment) and (
            not sections or "bench_mutex_wait_ns" not in after
        ):
            raise RuntimeError("benchmark binary lacks queue mutex timing")
        with server.log_path.open() as log:
            causes = Counter(
                ":".join(match.groups())
                for line in log
                if (match := SERVER_ERROR.search(line))
            )
        if args.headroom_experiment and "bench_peak_waiters" not in after:
            raise RuntimeError("benchmark binary lacks headroom saturation metrics")
        return {
            "policy": policy,
            "waiter_capacity": waiters,
            "peak_native_waiters": after.get("bench_peak_waiters"),
            "principal_refusals": after.get("bench_principal_rejections"),
            "busy_clients": len(busy),
            "low_rate_clients": len(sparse),
            "workload": workload,
            "hold_ms": hold_ms,
            "busy_offer_interval_ms_per_client": a_interval_ms,
            "a": a,
            "b": b,
            "elapsed_s": elapsed,
            "completed_per_s": (a["completed"] + (b["completed"] if b else 0))
            / elapsed,
            "mean_idle_slots": args.slots - occupied / elapsed,
            "queue_mutex_wait_ns": mutex_wait_ns,
            "queue_mutex_hold_ns": mutex_ns,
            "queue_mutex_sections": sections,
            "queue_mutex_ns_per_section": mutex_ns / sections if sections else None,
            "queue_mutex_wait_ns_per_section": mutex_wait_ns / sections
            if sections
            else None,
            "server_error_causes": dict(causes),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--slots", type=int, default=4)
    parser.add_argument(
        "--clients",
        type=int,
        help="busy connections (default: 40 for headroom, 16 otherwise)",
    )
    parser.add_argument("--sparse-clients", type=int, default=2)
    parser.add_argument("--waiters", type=int, default=8)
    parser.add_argument("--queries", type=int, default=40)
    parser.add_argument("--a-interval-ms", type=int, default=100)
    parser.add_argument("--interval-ms", type=int, default=500)
    parser.add_argument("--hold-ms", type=int, default=40)
    parser.add_argument("--warmup-ms", type=int, default=750)
    experiment = parser.add_mutually_exclusive_group()
    experiment.add_argument("--admission-experiment", action="store_true")
    experiment.add_argument("--headroom-experiment", action="store_true")
    parser.add_argument("--waiter-depths", type=int, nargs="+")
    parser.add_argument("--short-hold-ms", type=int, default=2)
    parser.add_argument(
        "--control-a-interval-ms",
        type=int,
        help="mixed workload interval per busy connection (default: 1900 for headroom, 750 otherwise)",
    )
    parser.add_argument("--workload", choices=ADMISSION_WORKLOADS)
    parser.add_argument("--hold", choices=("short", "long"))
    args = parser.parse_args()
    if args.clients is None:
        args.clients = 40 if args.headroom_experiment else 16
    if args.control_a_interval_ms is None:
        args.control_a_interval_ms = 1900 if args.headroom_experiment else 750
    if any(type(value) is int and value < 1 for value in vars(args).values()):
        parser.error("counts and intervals must be positive")
    if args.workload != "single" and args.queries % args.sparse_clients:
        parser.error("queries must be divisible by the number of sparse clients")
    matrix = args.admission_experiment or args.headroom_experiment
    if (args.workload or args.hold or args.waiter_depths) and not matrix:
        parser.error(
            "scenario selectors require --admission-experiment or --headroom-experiment"
        )
    depths = args.waiter_depths or (
        [8, 32] if args.headroom_experiment else [args.waiters]
    )
    if min(depths) <= 0 or max(depths) > 65535 or len(set(depths)) != len(depths):
        parser.error("waiter depths must be unique and fit in 16 bits")
    if args.headroom_experiment and args.clients <= args.slots + max(depths):
        parser.error(
            "headroom requires enough busy clients to fill all slots and waiters"
        )
    if args.headroom_experiment:
        policies = HEADROOM_POLICIES
    elif args.admission_experiment:
        policies = ADMISSION_POLICIES
    else:
        policies = POLICIES[:4]
    workloads = (
        ((args.workload,) if args.workload else ADMISSION_WORKLOADS)
        if matrix
        else ("overload",)
    )
    holds = {"short": args.short_hold_ms, "long": args.hold_ms}
    durations = (
        ((holds[args.hold],) if args.hold else tuple(holds.values()))
        if matrix
        else (args.hold_ms,)
    )
    scenarios = [
        (depth, workload, hold)
        for depth in depths
        for workload in workloads
        for hold in durations
    ]
    for index in range(args.rounds):
        # Rotate policy order within each scenario and reverse scenario order
        # on alternate rounds to reduce the effect of drifting host load.
        order = scenarios if index % 2 == 0 else reversed(scenarios)
        for depth, workload, hold in order:
            for offset in range(len(policies)):
                policy = policies[(index + offset) % len(policies)]
                result = trial(args, policy, workload, hold, depth)
                print(json.dumps({"round": index + 1, **result}), flush=True)


if __name__ == "__main__":
    main()
