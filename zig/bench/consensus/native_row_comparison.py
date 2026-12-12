# SPDX-License-Identifier: Apache-2.0
"""Measure durable native inserts and updates on Antfly shards."""

import argparse
import hashlib
import json
import math
import tempfile
import time
from itertools import product
from pathlib import Path

from durable_comparison import raft_leader
from process_recovery import Replica, expect


def start(nodes, indexes):
    for i in indexes:
        node = nodes[i]
        node.start("table-recover" if node.url else "table-create")
    endpoints = " ".join(node.url for node in nodes)
    for i in indexes:
        nodes[i].check(endpoints, "configured")


def batch_body(payload):
    body = json.dumps({"sync_level": "write", **payload}, separators=(",", ":"))
    if len("batch docs " + body) >= 8192:
        raise ValueError("batch exceeds the replica fixture input buffer")
    return body


def write(node, payload):
    command = "batch docs " + batch_body(payload)
    begin = time.monotonic_ns()
    node.check(command, "ok")
    return time.monotonic_ns() - begin


def measure(node, batches, rows_per_batch, clients):
    if clients is None:
        begin = time.monotonic_ns()
        timings = [write(node, batch) for batch in batches]
        duration = time.monotonic_ns() - begin
    else:
        bodies = [batch_body(batch) for batch in batches]
        node.send(f"batch-stream docs {clients} {len(bodies)}")
        for body in bodies:
            node.send(body)
        response = node.receive()
        if response.startswith("error "):
            raise RuntimeError(f"batch stream failed: {response}")
        run = json.loads(response)
        samples = run["samples"]
        expect(len(samples), len(bodies))
        failures = [sample["failure"] for sample in samples if sample["failure"]]
        if failures:
            raise AssertionError(
                f"{len(failures)}/{len(bodies)} writes failed with {clients} clients: "
                f"{sorted(set(failures))}"
            )
        timings = [sample["ns"] for sample in samples]
        duration = run["wall_ns"]
    timings.sort()
    return {
        "rows_per_s": round(len(timings) * rows_per_batch * 1e9 / duration, 2),
        "batch_p50_ms": round(timings[math.ceil(len(timings) * 0.50) - 1] / 1e6, 3),
        "batch_p99_ms": round(timings[math.ceil(len(timings) * 0.99) - 1] / 1e6, 3),
    }


def wal_pair_count(node):
    response = node.request("wal-pairs")
    if not response.isdecimal():
        raise RuntimeError(f"paired WAL counter unavailable: {response}")
    return int(response)


def wal_triple_count(node):
    response = node.request("wal-triples")
    if not response.isdecimal():
        raise RuntimeError(f"grouped follower WAL counter unavailable: {response}")
    return int(response)


def trial(
    binary,
    protocol,
    root,
    count,
    rows_per_batch,
    require_paired_wal,
    require_follower_wal,
    clients=None,
    raft_routed=False,
    local_batch_limit=None,
    native_first=False,
):
    nodes = [
        Replica(
            binary,
            root,
            i,
            local_batch_limit=local_batch_limit,
            native_first=native_first,
        )
        for i in range(3)
    ]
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
            if raft_routed:
                nodes[0].check("route-writes", "ok")
        write(nodes[0], {"inserts": {"a-warmup": {"count": 0}}})
        write(nodes[0], {"inserts": {"a-warmup": {"count": 1}}})
        pairs_before = wal_pair_count(nodes[0]) if require_paired_wal else None
        triples_before = (
            [wal_triple_count(node) for node in nodes[1:]]
            if require_follower_wal
            else None
        )
        inserts_result = measure(nodes[0], inserts, rows_per_batch, clients)
        pairs_after_inserts = wal_pair_count(nodes[0]) if require_paired_wal else None
        updates_result = measure(nodes[0], updates, rows_per_batch, clients)
        timed_wal_pairs = None
        if pairs_before is not None:
            pairs_after_updates = wal_pair_count(nodes[0])
            inserts_result["wal_slots"] = pairs_after_inserts - pairs_before
            updates_result["wal_slots"] = pairs_after_updates - pairs_after_inserts
            timed_wal_pairs = pairs_after_updates - pairs_before
            if clients is None or clients == 1:
                expect(timed_wal_pairs, 2 * count)
            elif timed_wal_pairs <= 0:
                raise AssertionError(
                    "the timed writes did not exercise grouped proposer WAL commits"
                )

        timed_wal_triples = None
        if triples_before is not None:
            timed_wal_triples = sum(
                wal_triple_count(node) - prior
                for node, prior in zip(nodes[1:], triples_before)
            )
            if timed_wal_triples <= 0:
                raise AssertionError(
                    "the timed writes did not exercise grouped follower WAL commits"
                )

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
            **(
                {"timed_wal_pairs": timed_wal_pairs}
                if timed_wal_pairs is not None
                else {}
            ),
            **(
                {"timed_follower_wal_triples": timed_wal_triples}
                if timed_wal_triples is not None
                else {}
            ),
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
    parser.add_argument(
        "--raft-routed",
        action="store_true",
        help="add a Raft trial with shared routed table admission to every matched run",
    )
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument("--require-paired-wal", action="store_true")
    parser.add_argument("--require-follower-wal", action="store_true")
    application_profiles = parser.add_mutually_exclusive_group()
    application_profiles.add_argument(
        "--native-first",
        action="store_true",
        help="use native-first application on the QuePaxa candidate",
    )
    application_profiles.add_argument(
        "--compare-native-first",
        action="store_true",
        help="run both application profiles on the same QuePaxa candidate",
    )
    parser.add_argument("--batches", type=int, default=96)
    parser.add_argument("--rows-per-batch", type=int, nargs="+", default=[1, 8])
    parser.add_argument(
        "--local-batch-limits",
        type=int,
        nargs="+",
        help="sweep these QuePaxa server-side batch limits on the candidate binary",
    )
    parser.add_argument(
        "--clients",
        type=int,
        nargs="+",
        help="measure independent same-shard requests with these client counts",
    )
    args = parser.parse_args()
    if min(args.pairs, args.batches, *args.rows_per_batch) < 1:
        parser.error("all workload sizes must be positive")
    if args.clients and (
        args.batches > 1024
        or any(
            clients < 1 or clients > min(args.batches, 64) for clients in args.clients
        )
    ):
        parser.error(
            "--clients requires 1 to 64 clients and between client count and 1024 batches"
        )
    if args.raft_routed and not args.raft:
        parser.error("--raft-routed requires --raft")
    if args.local_batch_limits and any(
        not 1 <= limit <= 32 for limit in args.local_batch_limits
    ):
        parser.error("--local-batch-limits requires values between 1 and 32")
    candidate = args.binary.resolve()
    executables = [(candidate, "quepaxa", "routed", None)]
    if args.previous:
        executables.insert(0, (args.previous.resolve(), "quepaxa", "routed", None))
    if args.raft:
        raft = args.raft.resolve()
        executables.insert(0, (raft, "raft", "fixed", None))
        if args.raft_routed:
            executables.insert(1, (raft, "raft", "routed", None))
    digests = {}
    for binary, _, _, _ in executables:
        if binary in digests:
            continue
        digest = hashlib.sha256()
        with binary.open("rb") as stream:
            for block in iter(lambda: stream.read(1 << 20), b""):
                digest.update(block)
        digests[binary] = digest.hexdigest()
    if len(set(digests.values())) != len(executables) - int(args.raft_routed):
        parser.error("the previous and candidate executables must differ")
    if args.local_batch_limits:
        executables.pop()
        executables.extend(
            (candidate, "quepaxa", "routed", limit) for limit in args.local_batch_limits
        )
    configurations = []
    for executable in executables:
        if executable[0] == candidate and args.compare_native_first:
            configurations.extend([(*executable, False), (*executable, True)])
        else:
            configurations.append(
                (*executable, args.native_first and executable[0] == candidate)
            )
    cache = Path(".zig-cache")
    cache.mkdir(exist_ok=True)
    for pair in range(args.pairs):
        order = configurations if pair % 2 == 0 else list(reversed(configurations))
        for size, clients in product(args.rows_per_batch, args.clients or [None]):
            for binary, protocol, write_path, local_batch_limit, native_first in order:
                with tempfile.TemporaryDirectory(
                    prefix="antfly-native-row-", dir=cache
                ) as directory:
                    result = trial(
                        binary,
                        protocol,
                        Path(directory).resolve(),
                        args.batches,
                        size,
                        args.require_paired_wal and binary == candidate,
                        args.require_follower_wal and binary == candidate,
                        clients,
                        protocol == "raft" and write_path == "routed",
                        local_batch_limit,
                        native_first,
                    )
                print(
                    json.dumps(
                        {
                            "pair": pair + 1,
                            "binary_sha256": digests[binary],
                            "protocol": protocol,
                            **(
                                {"native_first": native_first}
                                if args.native_first or args.compare_native_first
                                else {}
                            ),
                            **({"write_path": write_path} if args.raft_routed else {}),
                            **({"clients": clients} if clients is not None else {}),
                            **(
                                {"local_batch_limit": local_batch_limit}
                                if local_batch_limit is not None
                                else {}
                            ),
                            **result,
                        }
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
