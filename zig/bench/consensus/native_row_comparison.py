# SPDX-License-Identifier: Apache-2.0
"""Measure durable native inserts and updates on Antfly shards."""

import argparse
import hashlib
import json
import math
from pathlib import Path
import tempfile
import time

from durable_comparison import raft_leader
from process_recovery import Replica, expect


def start(nodes, indexes):
    for i in indexes:
        node = nodes[i]
        node.start("table-recover" if node.url else "table-create")
    endpoints = " ".join(node.url for node in nodes)
    for i in indexes:
        nodes[i].check(endpoints, "configured")


def write(node, payload):
    body = json.dumps({"sync_level": "write", **payload}, separators=(",", ":"))
    command = "batch docs " + body
    if len(command) >= 8192:
        raise ValueError("batch exceeds the replica fixture input buffer")
    begin = time.monotonic_ns()
    node.check(command, "ok")
    return time.monotonic_ns() - begin


def measure(node, batches, rows_per_batch):
    begin = time.monotonic_ns()
    timings = sorted(write(node, batch) for batch in batches)
    duration = time.monotonic_ns() - begin
    return {
        "rows_per_s": round(len(timings) * rows_per_batch * 1e9 / duration, 2),
        "batch_p50_ms": round(timings[math.ceil(len(timings) * 0.50) - 1] / 1e6, 3),
        "batch_p99_ms": round(timings[math.ceil(len(timings) * 0.99) - 1] / 1e6, 3),
    }


def trial(binary, protocol, root, count, rows_per_batch):
    nodes = [Replica(binary, root, i) for i in range(3)]
    values = {
        f"doc-{i:06d}": {
            "count": i,
            "payload": hashlib.shake_256(str(i).encode()).hexdigest(64),
        }
        for i in range(count * rows_per_batch)
    }
    keys = list(values)
    chunks = [
        keys[offset : offset + rows_per_batch]
        for offset in range(0, len(keys), rows_per_batch)
    ]
    inserts = [{"inserts": {key: values[key] for key in chunk}} for chunk in chunks]
    updates = [
        {
            "transforms": [
                {
                    "key": key,
                    "operations": [{"op": "$inc", "path": "count", "value": 1}],
                }
                for key in chunk
            ]
        }
        for chunk in chunks
    ]
    try:
        start(nodes, (0, 1, 2))
        if protocol == "raft":
            nodes[0].check("campaign", "ok")
            expect(raft_leader(nodes, (0, 1, 2)), 0)
        write(nodes[0], {"inserts": {"a-warmup": {"count": 0}}})
        write(nodes[0], {"inserts": {"a-warmup": {"count": 1}}})
        inserts_result = measure(nodes[0], inserts, rows_per_batch)
        updates_result = measure(nodes[0], updates, rows_per_batch)

        # Cold verification excludes the acknowledging process and its files.
        for node in nodes:
            node.kill()
        start(nodes, (1, 2))
        deadline = time.monotonic() + 60
        if protocol == "quepaxa":
            while True:
                reply = nodes[1].request("read")
                if reply != "error ReadApplyBudgetExhausted":
                    json.loads(reply)
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError("cold quorum did not recover the applied prefix")
            for key, expected in values.items():
                reply = nodes[1].request(f"lookup read_index {key}")
                expect(json.loads(reply), {**expected, "count": expected["count"] + 1})
        else:
            reader = raft_leader(nodes, (1, 2))
            for key, expected in values.items():
                target = {**expected, "count": expected["count"] + 1}
                while json.loads(nodes[reader].request(f"native-row {key}")) != target:
                    if time.monotonic() >= deadline:
                        raise AssertionError(
                            f"cold Raft majority did not recover {key}"
                        )
                    time.sleep(0.01)
        return {
            "batches_per_operation": count,
            "rows_per_batch": rows_per_batch,
            "verified_rows": len(values),
            "inserts": inserts_result,
            "updates": updates_result,
        }
    finally:
        for node in nodes:
            node.kill(verify=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--raft", type=Path)
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument("--batches", type=int, default=96)
    parser.add_argument("--rows-per-batch", type=int, nargs="+", default=[1, 8])
    args = parser.parse_args()
    if min(args.pairs, args.batches, *args.rows_per_batch) < 1:
        parser.error("all workload sizes must be positive")
    executables = [(args.binary.resolve(), "quepaxa")]
    if args.previous:
        executables.insert(0, (args.previous.resolve(), "quepaxa"))
    if args.raft:
        executables.insert(0, (args.raft.resolve(), "raft"))
    digests = {}
    for binary, _ in executables:
        digest = hashlib.sha256()
        with binary.open("rb") as stream:
            for block in iter(lambda: stream.read(1 << 20), b""):
                digest.update(block)
        digests[binary] = digest.hexdigest()
    if len(set(digests.values())) != len(executables):
        parser.error("the previous and candidate executables must differ")
    for pair in range(args.pairs):
        order = executables if pair % 2 == 0 else list(reversed(executables))
        for size in args.rows_per_batch:
            for binary, protocol in order:
                with tempfile.TemporaryDirectory(
                    prefix="antfly-native-row-"
                ) as directory:
                    result = trial(
                        binary, protocol, Path(directory), args.batches, size
                    )
                print(
                    json.dumps(
                        {
                            "pair": pair + 1,
                            "binary_sha256": digests[binary],
                            "protocol": protocol,
                            **result,
                        }
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
