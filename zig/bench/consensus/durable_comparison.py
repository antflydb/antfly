# SPDX-License-Identifier: Apache-2.0
"""Compare local applied-write receipts on independent three-process shards."""

import argparse
import hashlib
import json
import math
import os
import signal
import tempfile
import time
from pathlib import Path

from process_recovery import Replica, expect


def start(nodes, voters, protocol):
    for voter in voters:
        node = nodes[voter]
        mode = (
            ("follow-recover" if node.url else "follow-create")
            if protocol == "quepaxa"
            else None
        )
        node.start(mode)
    endpoints = " ".join(n.url for n in nodes)
    for voter in voters:
        nodes[voter].check(endpoints, "configured")


def raft_leader(nodes, voters):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        for voter in voters:
            if int(nodes[voter].request("leader")) == 11 + voter:
                return voter
        time.sleep(0.01)
    raise TimeoutError("the surviving Raft voters failed to elect a leader")


def verify(nodes, voters, protocol, expected):
    deadline = time.monotonic() + 30
    for voter in voters:
        while True:
            rows = json.loads(nodes[voter].request("inspect"))["rows"]
            state = {row["key"]: row["value"] for row in rows}
            if state == expected and len(rows) == len(expected):
                break
            if time.monotonic() >= deadline:
                raise AssertionError(
                    f"{protocol} voter {voter} failed to recover acknowledged rows"
                )
            time.sleep(0.01)


def run_cluster(binary, protocol, root, writes, fault, value_bytes):
    # Both inspect paths return every acknowledged value in one JSON line.
    # Include the warmup and failover rows, keys, and response framing.
    response_bytes = max(65536, (writes + 25) * (value_bytes + 128))
    nodes = [
        Replica(binary, root, voter, max_response_bytes=response_bytes)
        for voter in range(3)
    ]
    expected = {}
    last_index = 0

    def write(voter):
        nonlocal last_index
        number = len(expected) + 1
        key = f"doc:{number:08d}"
        # Preserve the original small-value workload. The larger values are
        # deterministic across engines and contain independently varying bytes.
        value = (
            f"{number:064x}"
            if value_bytes == 64
            else hashlib.shake_256(key.encode()).hexdigest(value_bytes // 2)
        )
        command = f"write {number} 256 put:{key}={value}"
        begin = time.monotonic_ns()
        reply = nodes[voter].request(command)
        elapsed = time.monotonic_ns() - begin
        if not reply.startswith("ok "):
            raise AssertionError(f"{protocol} write {number} returned {reply!r}")
        index = int(reply.removeprefix("ok "))
        if index <= last_index:
            raise AssertionError(
                f"{protocol} receipt regressed to {index} after {last_index}"
            )
        last_index = index
        expected[key] = value
        return elapsed

    try:
        start(nodes, range(3), protocol)
        if protocol == "raft":
            nodes[0].check("campaign", "ok")
            expect(raft_leader(nodes, range(3)), 0)
        for _ in range(8):
            write(0)
        verify(nodes, range(3), protocol, expected)
        begin = time.monotonic_ns()
        healthy = [write(0) for _ in range(writes)]
        end = time.monotonic_ns()

        # Stop the proposer immediately after its final receipt. SIGSTOP
        # leaves its sockets open and may interrupt an in-flight peer request.
        if fault == "kill":
            nodes[0].kill()
        else:
            os.kill(nodes[0].process.pid, signal.SIGSTOP)
            _, status = os.waitpid(nodes[0].process.pid, os.WUNTRACED)
            expect(os.WIFSTOPPED(status), True)
        survivors = (1, 2)
        writer = raft_leader(nodes, survivors) if protocol == "raft" else survivors[0]
        write(writer)
        recovered = time.monotonic_ns()
        for _ in range(16):
            write(writer)

        for node in nodes:
            node.kill()
        # Exclude the last acknowledging writer from the recovery majority.
        cold = tuple(v for v in range(3) if v != writer)
        cold_start = time.monotonic_ns()
        start(nodes, cold, protocol)
        if protocol == "raft":
            raft_leader(nodes, cold)
        else:
            # A successful quorum read repairs any last decision that the
            # killed writer had no opportunity to announce.
            deadline = time.monotonic() + 25
            while True:
                result = nodes[cold[0]].request("read")
                if result != "error ReadApplyBudgetExhausted":
                    json.loads(result)
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError("QuePaxa cold read failed to catch up")
        verify(nodes, cold, protocol, expected)
        cold_end = time.monotonic_ns()
        start(nodes, [writer], protocol)
        verify(nodes, [writer], protocol, expected)
        for node in nodes:
            node.kill()
        # Include consensus, catalog and projection files after rejoin. Stop
        # the processes first so background storage work cannot race the walk.
        replica_file_bytes = [
            sum(path.stat().st_size for path in node.root.rglob("*") if path.is_file())
            for node in nodes
        ]
        ordered = sorted(healthy)
        return {
            "protocol": protocol,
            "fault": fault,
            "writes": writes,
            "value_bytes": value_bytes,
            "p50_ms": round(ordered[math.ceil(0.50 * writes) - 1] / 1e6, 3),
            "p99_ms": round(ordered[math.ceil(0.99 * writes) - 1] / 1e6, 3),
            "writes_per_s": round(writes * 1e9 / (end - begin), 2),
            "failover_gap_ms": round((recovered - end) / 1e6, 3),
            "cold_majority_ms": round((cold_end - cold_start) / 1e6, 3),
            "verified_rows_per_voter": len(expected),
            "recovered_replica_file_bytes": replica_file_bytes,
        }
    finally:
        for node in nodes:
            node.kill(verify=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raft", type=Path)
    parser.add_argument("quepaxa", type=Path)
    parser.add_argument(
        "--writes", type=int, default=128, choices=range(1, 257), metavar="1..256"
    )
    parser.add_argument("--value-bytes", type=int, choices=(64, 4096), default=64)
    parser.add_argument("--trials", type=int, default=4)
    parser.add_argument(
        "--baseline-quepaxa",
        type=Path,
        help="interleave a previous QuePaxa binary with the Raft and QuePaxa trials",
    )
    parser.add_argument("--fault", choices=("kill", "pause", "both"), default="both")
    args = parser.parse_args()
    if args.trials < 1:
        parser.error("--trials must be positive")
    cache = Path(".zig-cache")
    cache.mkdir(exist_ok=True)
    replicas = [("raft", args.raft, None), ("quepaxa", args.quepaxa, "candidate")]
    if args.baseline_quepaxa:
        replicas.append(("quepaxa", args.baseline_quepaxa, "baseline"))
    executable_hashes = {}
    for _, binary, _ in replicas:
        digest = hashlib.sha256()
        with binary.open("rb") as executable:
            for block in iter(lambda: executable.read(1024 * 1024), b""):
                digest.update(block)
        executable_hashes[binary] = digest.hexdigest()
    faults = ["kill", "pause"] if args.fault == "both" else [args.fault]
    for trial in range(1, args.trials + 1):
        for fault in faults:
            for protocol, binary, build in replicas:
                with tempfile.TemporaryDirectory(
                    prefix="durable-consensus-", dir=cache
                ) as root:
                    result = run_cluster(
                        binary.resolve(),
                        protocol,
                        Path(root),
                        args.writes,
                        fault,
                        args.value_bytes,
                    )
                    result["replica_sha256"] = executable_hashes[binary]
                    if args.baseline_quepaxa and build is not None:
                        result["build"] = build
                    print(json.dumps({"trial": trial, **result}), flush=True)
        # Rotate so the middle build also changes in a three-build trial.
        replicas = replicas[1:] + replicas[:1]
        faults.reverse()


if __name__ == "__main__":
    main()
