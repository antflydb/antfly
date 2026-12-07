# SPDX-License-Identifier: Apache-2.0
"""Compare public research-job admission, reads and cancellation on three metadata servers."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import platform
import resource
import tempfile
import time
import urllib.error
import urllib.request

from hosted_agent_recovery import MetadataCluster

JOBS = "/db/v1/agents/research/jobs"
TERMINAL = {"cancelled", "failed", "succeeded"}


def raft_leader(host, nodes):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for node in nodes:
            url = host.cluster[str(node)]["orchestration_url"] + "/metadata/v1/status"
            try:
                with urllib.request.urlopen(url, timeout=2) as response:
                    status = json.load(response)
            except urllib.error.HTTPError as error:
                with error:
                    if error.code != 503:
                        raise
                continue
            except (OSError, http.client.HTTPException):
                continue
            if (
                status.get("metadata_raft_role") == "leader"
                and status.get("metadata_raft_leader_id") == node
                and status.get("metadata_incarnation")
            ):
                return node
        time.sleep(0.05)
    raise TimeoutError("Raft did not report a leader with a committed incarnation")


def wait_read(host, nodes, path, status):
    deadline = time.monotonic() + 90
    last = {}
    while time.monotonic() < deadline:
        for node in nodes:
            if host.processes[node].poll() is not None:
                raise RuntimeError(host.logs[node].read_text(errors="replace")[-4000:])
            try:
                with urllib.request.urlopen(
                    host.cluster[str(node)]["orchestration_url"] + path, timeout=3
                ) as response:
                    observed = response.status
                    response.read()
            except urllib.error.HTTPError as error:
                with error:
                    observed = error.code
            except (OSError, http.client.HTTPException) as error:
                last[node] = repr(error)
                continue
            if observed == status:
                return node
            if observed != 503:
                raise AssertionError(
                    f"{path} on node {node}: unexpected HTTP {observed}"
                )
            last[node] = observed
        time.sleep(0.05)
    raise TimeoutError(f"no ready job reader for {path}: {last}")


def lifecycle(host, worker, query):
    start = time.monotonic_ns()
    accepted, path = host.create_job(worker, query)
    created = time.monotonic_ns()
    if accepted["query"] != query:
        raise AssertionError("HTTP 202 returned a different job")
    host.check_read(worker, path, 200, accepted)
    read = time.monotonic_ns()
    url = host.cluster[str(worker)]["orchestration_url"] + path + "/cancel"
    with urllib.request.urlopen(
        urllib.request.Request(url, data=b""), timeout=15
    ) as response:
        if response.status != 200:
            raise AssertionError(f"cancel returned HTTP {response.status}")
        row = json.load(response)
    cancelled = time.monotonic_ns()
    if any(
        row[field] != accepted[field] for field in ("job_id", "created_at_ms", "query")
    ):
        raise AssertionError("cancel returned a different job")
    if not row["cancel_requested"] or row["state"] not in {"running", "cancelled"}:
        raise AssertionError("cancel did not acknowledge the submitted job")
    return (
        path,
        row,
        (created - start, read - created, cancelled - read),
        created,
        cancelled,
    )


def ready_lifecycle(host, nodes, engine, query):
    # Startup probes are distinct submissions. Record explicit availability
    # refusals and never replay a measured operation or a lost response.
    refusals = Counter()
    deadline = time.monotonic() + 60
    while True:
        worker = nodes[0] if engine == "quepaxa" else raft_leader(host, nodes)
        try:
            result = lifecycle(host, worker, f"{query}-{sum(refusals.values())}")
            return worker, result, dict(refusals)
        except urllib.error.HTTPError as error:
            with error:
                detail = json.load(error)
                if error.code != 503 or not error.url.endswith(JOBS):
                    raise AssertionError(
                        f"{error.url}: HTTP {error.code} {detail}"
                    ) from error
                reason = detail.get("code", detail.get("error"))
                if reason not in {
                    "metadata_leader_unavailable",
                    "agent job storage requires a cluster upgrade",
                }:
                    raise AssertionError(
                        f"unexpected startup refusal: {detail}"
                    ) from error
                refusals[reason] += 1
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"{engine} {query} availability refusals: {refusals}"
                    ) from error
            time.sleep(0.1)


def verify_acknowledged(host, reader, records):
    if len({path for path, *_ in records}) != len(records):
        raise AssertionError("two submissions returned the same job ID")
    for path, receipt, *_ in records:
        row = host.check_read(reader, path, 200, receipt)
        if receipt["state"] in TERMINAL:
            if row != receipt:
                raise AssertionError(f"acknowledged terminal row changed at {path}")
        elif receipt["cancel_requested"] and not row["cancel_requested"]:
            raise AssertionError(f"lost cancellation at {path}")


def percentiles(values):
    ordered = sorted(values)
    return {
        label: round(ordered[math.ceil(len(ordered) * fraction) - 1] / 1e6, 3)
        for label, fraction in (("p50", 0.50), ("p95", 0.95), ("p99", 0.99), ("max", 1))
    }


def trial(binary, root, engine, clients, jobs, warmups):
    quepaxa = engine == "quepaxa"
    with MetadataCluster(binary, root) as host:
        cpu_start = resource.getrusage(resource.RUSAGE_CHILDREN)
        for node in (1, 2, 3):
            host.start(
                node,
                "provision" if quepaxa else None,
                0 if quepaxa and node == 1 else None,
            )
        if quepaxa:
            for node in host.processes:
                host.wait_for(node, "agent placement verified")
        worker, first, startup_refusals = ready_lifecycle(
            host, [1, 2, 3], engine, "warmup-00000"
        )
        warm = [first]
        warm.extend(
            lifecycle(host, worker, f"warmup-{i:05d}") for i in range(1, warmups)
        )

        with ThreadPoolExecutor(max_workers=clients) as pool:
            start = time.monotonic_ns()
            records = list(
                pool.map(
                    lambda i: lifecycle(host, worker, f"sample-{i:05d}"), range(jobs)
                )
            )
            end = time.monotonic_ns()

        # Start the two non-acknowledging servers from disk. No response, WAL
        # or application state from the former accepting process is available.
        host.stop(worker)
        cold = [node for node in (1, 2, 3) if node != worker]
        for node in cold:
            host.stop(node)
        cpu_end = resource.getrusage(resource.RUSAGE_CHILDREN)
        footprints = [
            sum(
                p.stat().st_size
                for p in (root / str(node)).rglob("*")
                if p.is_file() and p.name not in {"process.log", "profile.json"}
            )
            for node in (1, 2, 3)
        ]
        last_path = max(records, key=lambda record: record[4])[0]
        restart = time.monotonic_ns()
        for node in cold:
            host.start(
                node,
                "recover" if quepaxa else None,
                2 if quepaxa and node == cold[0] else None,
            )
        reader = wait_read(host, cold, last_path, 200)
        cold_read = time.monotonic_ns()
        if quepaxa:
            # The operator explicitly nominated this voter at startup.
            host.wait_for(cold[0], "agent worker assigned")
        cold_writer, recovered, cold_refusals = ready_lifecycle(
            host, cold, engine, "after-restart"
        )
        verify_acknowledged(host, reader, warm + records + [recovered])

        ack_times = sorted(record[3] for record in records)
        times = list(zip(*(record[2] for record in records)))
        return {
            "engine": engine,
            "clients": clients,
            "jobs": jobs,
            "warmup_jobs": warmups,
            "worker": worker,
            "cold_reader": reader,
            "startup_refusals": startup_refusals,
            "cold_refusals": cold_refusals,
            "cold_majority_first_create_ms": round((recovered[3] - restart) / 1e6, 3),
            "cold_writer": cold_writer,
            "jobs_per_s": round(jobs * 1e9 / (end - start), 2),
            "http_ms": dict(zip(("create", "read", "cancel"), map(percentiles, times))),
            "max_create_ack_gap_ms": round(
                max(b - a for a, b in zip([start] + ack_times, ack_times)) / 1e6, 3
            ),
            "cancel_states": dict(Counter(r[1]["state"] for r in records)),
            "cold_majority_first_read_ms": round((cold_read - restart) / 1e6, 3),
            "rows_verified_on_cold_majority": len(warm) + jobs + 1,
            "initial_process_cpu_s": round(
                cpu_end.ru_utime
                + cpu_end.ru_stime
                - cpu_start.ru_utime
                - cpu_start.ru_stime,
                3,
            ),
            "replica_file_bytes_before_reopen": footprints,
        }


def fingerprint(binary):
    digest = hashlib.sha256()
    with binary.open("rb") as stream:
        build = os.fstat(stream.fileno())
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return build, digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "--previous-quepaxa",
        type=Path,
        help="pair the candidate with this previous QuePaxa metadata binary",
    )
    parser.add_argument("--jobs", type=int, default=128)
    parser.add_argument("--warmups", type=int, default=4)
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 4])
    parser.add_argument("--pairs", type=int, default=4)
    args = parser.parse_args()
    if (
        min(args.jobs, args.warmups, args.pairs, *args.clients) < 1
        or max(args.clients) > args.jobs
    ):
        parser.error(
            "positive counts and at most one client per measured job are required"
        )
    candidate = args.binary.resolve()
    profiles = [("raft", candidate), ("quepaxa", candidate)]
    if args.previous_quepaxa:
        profiles[0] = ("quepaxa", args.previous_quepaxa.resolve())
    builds = {path: fingerprint(path) for path in {path for _, path in profiles}}
    if args.previous_quepaxa and len({digest for _, digest in builds.values()}) != 2:
        parser.error(
            "candidate and previous QuePaxa executables have identical contents"
        )
    environment = {
        "os": platform.platform(),
        "cpu_count": os.cpu_count(),
    }
    for pair in range(args.pairs):
        # Reverse engine order within each load and rotate the order of loads.
        levels = (
            args.clients[pair % len(args.clients) :]
            + args.clients[: pair % len(args.clients)]
        )
        for clients in levels:
            for engine, binary in profiles if pair % 2 == 0 else reversed(profiles):
                build, digest = builds[binary]
                with tempfile.TemporaryDirectory(
                    prefix="antfly-job-comparison-"
                ) as root:
                    try:
                        result = trial(
                            binary, Path(root), engine, clients, args.jobs, args.warmups
                        )
                    except urllib.error.HTTPError as error:
                        with error:
                            raise RuntimeError(
                                f"{engine} pair {pair + 1}, {clients} clients: "
                                f"{error.url} returned HTTP {error.code}: {error.read(4096)!r}"
                            ) from error
                    current = binary.stat()
                    if (
                        not os.path.samestat(build, current)
                        or current.st_mtime_ns != build.st_mtime_ns
                        or current.st_size != build.st_size
                    ):
                        raise RuntimeError(
                            "metadata executable changed during comparison"
                        )
                    print(
                        json.dumps(
                            {
                                "pair": pair + 1,
                                "binary_sha256": digest,
                                **environment,
                                **result,
                            }
                        ),
                        flush=True,
                    )


if __name__ == "__main__":
    main()
