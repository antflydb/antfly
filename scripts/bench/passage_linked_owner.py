#!/usr/bin/env python3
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

"""Exercise allocation scopes in the split Linux server using only generated data."""

import argparse
import base64
import hashlib
import http.client
import json
import os
import random
import re
import secrets
import subprocess
import time
from pathlib import Path

SCOPES = (
    "ingestion",
    "dense_replay",
    "text_replay",
    "checkpoint",
    "query",
    "lsm_read",
    "source",
)


def sample(text):
    values = {}
    for line in text.splitlines():
        name, _, value = line.partition(" ")
        if re.fullmatch(
            r"antfly_(?:probe_(?:medium|large)_[a-z_]+_bytes|probe_unclassified_bytes|"
            r"dense_probe_(?:enabled|live_bytes|small_bytes|medium_bytes|large_bytes)|"
            r"dense_(?:hot_posting|idle_workspace)_bytes|posting_live_(?:roots|blob_bytes))",
            name,
        ):
            if name in values or not value.isdigit():
                raise ValueError("invalid counter " + name)
            values[name] = int(value)
    if values.get("antfly_dense_probe_enabled") != 1:
        raise ValueError("linked allocation probe unavailable")
    categories = ("medium", "large")
    named = 0
    for size in categories:
        for key in SCOPES:
            named += values[f"antfly_probe_{size}_{key}_bytes"]
    total = sum(values[f"antfly_dense_probe_{s}_bytes"] for s in categories)
    other = sum(values[f"antfly_probe_{s}_other_bytes"] for s in categories)
    missed = values["antfly_probe_unclassified_bytes"]
    return {
        "by_scope": {
            scope: sum(
                values[f"antfly_probe_{size}_{scope}_bytes"] for size in categories
            )
            for scope in SCOPES
        },
        "live": values["antfly_dense_probe_live_bytes"],
        "medium": values["antfly_dense_probe_medium_bytes"],
        "large": values["antfly_dense_probe_large_bytes"],
        "named": named,
        "other": other,
        "missed": missed,
        "skew": total - named - other - missed,
        "posting": values["antfly_dense_hot_posting_bytes"],
        "idle_workspace": values["antfly_dense_idle_workspace_bytes"],
        "roots": values["antfly_posting_live_roots"],
        "blobs": values["antfly_posting_live_blob_bytes"],
    }


def ordered_ids(reply, rows):
    ids = [hit["_id"] for hit in reply.get("responses", [reply])[0]["hits"]["hits"]]
    if (
        len(ids) != 10
        or len(set(ids)) != 10
        or not all(
            isinstance(i, str)
            and i.isascii()
            and i.isdecimal()
            and i == str(int(i))
            and int(i) < rows
            for i in ids
        )
    ):
        raise ValueError("incomplete, duplicate or unknown result")
    return ids


def scoped_reply(reply, group, rows, *, cached):
    ids = ordered_ids(reply, rows)
    if any(int(i) % 2 != group for i in ids):
        raise ValueError("out-of-filter ID")
    profile = reply.get("responses", [reply])[0]["profile"]["dense_search"]
    lookups = profile.get("ordinal_lookups", 0)
    hits = profile.get("ordinal_cache_hits", 0)
    windows = profile.get("ordinal_window_lookups", 0)
    if (
        any(type(n) is not int for n in (lookups, hits, windows))
        or not 0 <= hits <= lookups
        or not 0 <= windows <= lookups
    ):
        raise ValueError("invalid mapping counters")
    # Compact selections share the hit counter with aligned windows.
    # Only credit reuse on a query whose lookups all used windows.
    if (hits and windows != lookups) or (not cached and windows):
        raise ValueError("unexpected ordinal window path")
    return ids, lookups, hits


# Stable milestones shared by the two database branches. Other profiling
# events, including work specific to a backend, may interleave with them.
CLOSE_MILESTONES = (
    "begin",
    "repair_stopped",
    "executor_stopped",
    "mutation_cleanup",
    "core_deinit",
    "text_close",
    "dense_close",
    "journal_close",
    "primary_close",
    "core_stopped",
    "backend_close",
    "end",
)


def close_progress(log):
    # Keep overlapping closes separate. Never include identifiers or the
    # rest of a server log in a benchmark receipt or error message.
    attempts = {}
    for step, attempt in re.findall(
        r"antfly_close phase=([a-z_]+) at_ns=\d+ close_id=(\d+)", log
    ):
        attempts.setdefault(attempt, []).append(step)
    return list(attempts.values())


PAPER_IO = (
    "LSM_MERGE_READS",
    "COMPACT_METADATA_READS",
    "RETAIN_TABLE_PAGES",
    "RETAIN_POSTING_PAGES",
    "DEFER_SERVING_REWRITE",
)
OWNER_STAGES = (
    "begin",
    "stores",
    "queries",
    "runtime",
    "caches",
    "allocator",
    "context",
    "end",
)


def owner_progress(log):
    attempts = {}
    for stage, remaining, sequence in re.findall(
        r"antfly_owner_(?:close stage=([a-z_]+)|slabs remaining_bytes=(\d+)) sequence=(\d+)",
        log,
    ):
        # Only allow known phase names and byte counts into diagnostic output.
        event = (
            (stage if stage in OWNER_STAGES else "unknown") if stage else int(remaining)
        )
        attempts.setdefault(sequence, []).append(event)
    return list(attempts.values())


def checked_stop(
    docker,
    container,
    phase,
    *,
    profile=False,
    owner_slabs=None,
    construction=False,
    storage=False,
):
    if (construction or storage) and not owner_slabs:
        raise ValueError("construction check requires owner slab tracing")
    if owner_slabs is not None and not profile:
        raise ValueError("owner check requires close tracing")
    # Stop is idempotent even for a process that already crashed.
    docker("stop", "--timeout", "60", container)
    state = json.loads(docker("inspect", "--format", "{{json .State}}", container))
    attempts = []
    if profile:
        # Docker retains earlier logs across starts, and each new process
        # starts allocating close IDs from the same initial value.
        logs = docker(
            "logs",
            "--since",
            state["StartedAt"],
            "--tail",
            "4096",
            container,
            stderr=subprocess.STDOUT,
        )
        attempts = close_progress(logs)
    detail = f", close phases={sorted(a[-1] for a in attempts)}" if profile else ""
    if owner_slabs is not None:
        owners = owner_progress(logs)
        detail += f", owner progress={owners}"
    if state["Status"] != "exited" or state["ExitCode"] != 0 or state["OOMKilled"]:
        raise RuntimeError(
            f"unclean shutdown after {phase}, exit={state['ExitCode']} "
            f"oom={state['OOMKilled']}{detail}"
        )
    if profile:
        # Both the serving and ingestion trees must physically close. Also
        # reject an incomplete attempt even if two other closes succeeded.
        for attempt in attempts:
            milestones = tuple(s for s in attempt if s in CLOSE_MILESTONES)
            if milestones != CLOSE_MILESTONES or attempt[-1] != "end":
                raise RuntimeError(
                    f"incomplete shutdown sequence after {phase}{detail}"
                )
        if len(attempts) < 2:
            raise RuntimeError(f"missing shutdown evidence after {phase}{detail}")
    if owner_slabs is not None:
        expected = list(OWNER_STAGES)
        if owner_slabs:
            expected.insert(expected.index("context"), 0)
        if not owners or any(events != expected for events in owners):
            raise RuntimeError(f"incomplete owner shutdown after {phase}{detail}")
        samples = re.findall(
            r"antfly_owner_construction peak_bytes=(\d+) pool_misses=(\d+) sequence=(\d+)",
            logs,
        )
        if construction or storage:
            sequences = re.findall(
                r"antfly_owner_close stage=begin sequence=(\d+)", logs
            )
            if sorted(s[2] for s in samples) != sorted(sequences):
                raise RuntimeError("missing or mismatched construction pool trace")
            peaks = [int(s[0]) for s in samples]
            capacity = (2048 if storage else 512) * 1024**2
            if any(n > capacity or n % 32768 for n in peaks):
                raise RuntimeError("invalid construction pool peak")
            peak = max(peaks)
            if phase == "ingestion" and not peak:
                raise RuntimeError("construction pool unused during ingestion")
            return {
                "largest_owner_peak_bytes": peak,
                "pool_misses": sum(int(s[1]) for s in samples),
            }
        if samples:
            raise RuntimeError("unexpected construction pool")


def run(args, dense):
    def docker(*parts, **kwargs):
        return subprocess.check_output(
            ["docker", "--context", args.context, *parts], text=True, **kwargs
        ).strip()

    secret = secrets.token_urlsafe(32)
    auth = "Basic " + base64.b64encode(("admin:" + secret).encode()).decode()
    image = docker("image", "inspect", "-f", "{{.Id}}", "busybox:1.36")
    lifecycle = dense and args.tenant_lifecycle
    check_scope = dense and (args.verify_ordinal_scope or lifecycle)
    transition = dense and (args.serving_transition or args.paper_io or lifecycle)
    extra = ["-e", "ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0"]
    if args.storage_slabs or args.cache_slabs:
        mode = "LSM_CACHE_SLABS" if args.cache_slabs else "STORAGE_SLABS"
        extra.extend(("-e", f"ANTFLY_EXPERIMENT_{mode}=1"))
        if lifecycle:
            extra.extend(("-e", "ANTFLY_BENCH_OWNER_CLOSE=1"))
    if args.paper_io:
        if args.construction_slabs:
            extra.extend(("-e", "ANTFLY_EXPERIMENT_CONSTRUCTION_SLABS=1"))
        if not args.legacy_close_trace:
            extra.extend(("-e", "ANTFLY_BENCH_OWNER_CLOSE=1"))
        for setting in PAPER_IO:
            extra.extend(("-e", "ANTFLY_EXPERIMENT_" + setting + "=1"))
    if args.serving_transition and dense:
        for setting in (
            "ORDINAL_EXPAND=1",
            "ORDINAL_MIB=64",
            "LSM_RELEASE_MIB=128",
            "HOT_POSTING_MIB=320",
            "DENSE_REPLAY_SUBTREES=1",
            "POST_REPLAY_RECLAIM=1",
            "POST_INGEST_READ_TRIM=1",
        ):
            extra.extend(("-e", "ANTFLY_EXPERIMENT_" + setting))
    if transition:
        extra.extend(("-e", "ANTFLY_DB_OPEN_PROFILE=1"))
    if lifecycle and args.conservative_exact:
        extra.extend(("-e", "ANTFLY_EXPERIMENT_CONSERVATIVE_EXACT=1"))
    if lifecycle and args.snapshot_diagnostics:
        extra.extend(
            ("-e", "ANTFLY_BENCH_METRICS=1", "-e", "ANTFLY_BENCH_QUERY_PROFILE=1")
        )
    # Run both paths over the same durable tree. The marker only affects
    # the second process, which performs authoritative uncached lookups.
    launcher = []
    if check_scope:
        cached = (
            "export ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_WINDOWS=1 "
            "ANTFLY_EXPERIMENT_ORDINAL_FIRST_FILL=1 ANTFLY_EXPERIMENT_ORDINAL_SCOPE=1"
        )
        if lifecycle:
            cached = (
                "export ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_WINDOWS=1"
                if args.force_windows
                else ":"
            )
        launcher = [
            "sh",
            "-ec",
            (
                "if test -e /tmp/control; then export ANTFLY_EXPERIMENT_SNAPSHOT_ORDINAL_RANGES=0; "
                f"else {cached}; fi; "
                'exec "$@"'
            ),
            "runner",
        ]
    container = docker(
        "create",
        "--memory",
        "3g",
        "--cpus",
        "4",
        "--ulimit",
        "nofile=65536:65536",
        "-e",
        "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD",
        *extra,
        *([] if args.unprofiled else ["-e", "ANTFLY_BENCH_OWNER_ALLOCATIONS=1"]),
        *(["-e", "ANTFLY_EXPERIMENT_OWNER_SLABS=1"] if args.owner_slabs else []),
        "-p",
        "127.0.0.1::8080",
        "-p",
        "127.0.0.1::4200",
        image,
        *launcher,
        "/antfly",
        "standalone",
        "--host",
        "0.0.0.0",
        "--port",
        "8080",
        "--auth",
        "true",
        "--health",
        "true",
        "--health-port",
        "4200",
        "--data-dir",
        "/data",
        env=dict(os.environ, ANTFLY_BOOTSTRAP_ADMIN_PASSWORD=secret),
    )
    try:
        docker("cp", str(args.binary.resolve()), container + ":/antfly")
        docker("start", container)
        ports = {}

        def refresh_ports():
            for port in (8080, 4200):
                address = docker("port", container, f"{port}/tcp")
                if not re.fullmatch(r"127\.0\.0\.1:\d+", address):
                    raise ValueError("expected loopback port")
                ports[port] = int(address.split(":")[1])

        refresh_ports()

        def measure():
            if args.unprofiled:
                return {}
            snap = request("/metrics")
            status = docker("exec", container, "cat", "/proc/1/status")
            snap["anonymous"] = (
                int(re.search(r"^RssAnon:\s+(\d+) kB$", status, re.MULTILINE)[1]) * 1024
            )
            return snap

        def request(
            path,
            obj=None,
            *,
            method=None,
            auth_header=None,
            expect_missing=False,
            on_sent=None,
        ):
            health = path == "/metrics"
            conn = http.client.HTTPConnection(
                "127.0.0.1", ports[4200 if health else 8080], timeout=60
            )
            try:
                conn.request(
                    method or ("GET" if obj is None else "POST"),
                    path,
                    None if obj is None else json.dumps(obj).encode(),
                    {}
                    if health
                    else {
                        "Authorization": auth if auth_header is None else auth_header,
                        "Content-Type": "application/json",
                    },
                )
                if on_sent is not None:
                    on_sent()
                r = conn.getresponse()
                if expect_missing:
                    r.read()
                    if r.status != 404:
                        raise ValueError(
                            f"expected missing or hidden document, got HTTP {r.status}"
                        )
                    return None
                if not 200 <= r.status < 300:
                    raise RuntimeError(f"HTTP {r.status}")
                return sample(r.read().decode()) if health else json.loads(r.read())
            finally:
                conn.close()

        def wait_for(check):
            end = time.monotonic() + args.timeout
            while time.monotonic() < end:
                if check():
                    return
                time.sleep(1)
            raise TimeoutError("startup or indexing deadline")

        def up():
            try:
                request("/db/v1/tables")
                return True
            except (OSError, http.client.HTTPException, RuntimeError):
                return False

        wait_for(up)
        table = "/db/v1/tables/memprobe"
        schema = {
            "type": "object",
            "additionalProperties": True,
            "properties": {
                "body": {"type": "string", "x-antfly-field": {"type": "text"}}
            },
        }
        if check_scope or args.paper_io:
            schema["properties"]["group_id"] = {
                "type": "string",
                "x-antfly-field": {"type": "keyword"},
            }

        def create_table(target):
            info = request(
                target,
                {
                    "num_shards": 1,
                    "schema": {
                        "default_type": "default",
                        "document_schemas": {"default": {"schema": schema}},
                    },
                },
            )
            names = ["full_text_index_v" + str(info["schema"]["version"])]
            if dense:
                names.append("vec")
                request(
                    target + "/indexes/vec",
                    {
                        "type": "embeddings",
                        "dimension": 768,
                        "external": True,
                        "distance_metric": "cosine",
                        "quantization_bits": 4,
                    },
                )
            return names

        serving = table + "active"
        serving_rows = 4096
        serving_names = create_table(serving) if transition else []
        names = create_table(table)

        def indexed(target, indexes, count):
            return all(
                request(target + "/indexes/" + name)["status"]["total_indexed"] == count
                for name in indexes
            )

        def ready():
            return indexed(table, names, args.rows) and indexed(
                serving, serving_names, serving_rows
            )

        def insert(target, docs):
            result = request(
                target + "/batch", {"inserts": docs, "sync_level": "write"}
            )
            if result.get("status") != "committed":
                raise ValueError("missing acknowledgement")

        rng = random.Random(17)
        timeline = {}
        probes = []
        for start in range(0, args.rows, 128):
            docs = {}
            for k in range(start, start + 128):
                doc = {"body": ("sample passage " + str(k) + " ") * 44}
                if check_scope or args.paper_io:
                    doc["group_id"] = str(k % 2)
                if dense:
                    doc["_embeddings"] = {
                        "vec": [round(rng.uniform(-1, 1), 4) for _ in range(768)]
                    }
                    if args.verify_restart and k % (args.rows // 8) == 0:
                        probes.append(
                            {
                                "embeddings": doc["_embeddings"],
                                "indexes": ["vec"],
                                "limit": 10,
                            }
                        )
                docs[str(k)] = doc
            if transition and start < serving_rows:
                insert(serving, docs)
                if start + 128 == serving_rows:
                    wait_for(lambda: indexed(serving, serving_names, serving_rows))
            insert(table, docs)
            if (start + 128) % 4096 == 0:
                if transition:
                    ordered_ids(request(serving + "/query", probes[0]), serving_rows)
                timeline[str(start + 128)] = measure()
        wait_for(ready)
        # Allow the server's normal stats sampler to observe each boundary.
        if not args.unprofiled:
            time.sleep(12)
        timeline["indexed"] = measure()
        for _ in range(args.polls):
            if not ready():
                raise ValueError("indexed count changed without a write")
        if not args.unprofiled:
            time.sleep(12)
        timeline["idle"] = measure()
        if lifecycle:
            from passage_tenant_lifecycle import Lifecycle, sentinel, stop_under_load

            trial = Lifecycle(args, table, request, probes, docker, container)
            expected = trial.exercise()
            docker("exec", container, "touch", "/tmp/control")

            def run_cycle(cycle):
                if cycle:
                    start_ns = time.monotonic_ns()
                    docker("start", container)
                    refresh_ports()
                    wait_for(up)
                    doc = sentinel(cycle - 1)
                    if request(serving + "/documents/0").get("body") != doc["body"]:
                        raise ValueError("missing acknowledged document after restart")
                    trial.receipt[f"document_{cycle}_ms"] = (
                        time.monotonic_ns() - start_ns
                    ) / 1e6
                    wait_for(ready)
                    probe = dict(probes[0], embeddings=doc["_embeddings"])
                    wait_for(
                        lambda: (
                            ordered_ids(
                                request(serving + "/query", probe), serving_rows
                            )[0]
                            == "0"
                        )
                    )
                    trial.receipt[f"vector_{cycle}_ms"] = (
                        time.monotonic_ns() - start_ns
                    ) / 1e6
                    stage = f"control_{cycle}"
                    trial.compare(stage, expected, trial.wave(stage, cached=False))
                trial.receipt[f"drain_{cycle}"] = stop_under_load(
                    lambda group, **kwargs: trial.query(group, probes[0], **kwargs),
                    lambda: checked_stop(
                        docker,
                        container,
                        f"cycle {cycle}",
                        profile=True,
                        owner_slabs=True
                        if args.storage_slabs or args.cache_slabs
                        else None,
                        storage=args.storage_slabs,
                    ),
                    args.timeout,
                    write=(lambda: insert(serving, {"0": sentinel(cycle)}))
                    if cycle < args.restarts
                    else None,
                )

            for cycle in range(args.restarts + 1):
                run_cycle(cycle)
            trial.require_ordered()
            timeline["tenant_lifecycle"] = trial.receipt
        elif args.verify_restart:

            def search(cached):
                results = []
                if transition:
                    results.append(
                        ordered_ids(
                            request(serving + "/query", probes[0]), serving_rows
                        )
                    )
                total, hits = 0, 0
                for q in probes:
                    results.append(ordered_ids(request(table + "/query", q), args.rows))
                    if check_scope or args.paper_io:
                        for group in (0, 1):
                            query = dict(
                                q,
                                fields=["group_id"],
                                profile=check_scope,
                                filter_query={"term": {"group_id": str(group)}},
                            )
                            if args.paper_io:
                                reply = request(table + "/query", query)
                                ids = ordered_ids(reply, args.rows)
                                rows = reply.get("responses", [reply])[0]["hits"][
                                    "hits"
                                ]
                                if any(
                                    int(i) % 2 != group
                                    or row["_source"]["group_id"] != str(group)
                                    for i, row in zip(ids, rows, strict=True)
                                ):
                                    raise ValueError(
                                        "filtered identity or projection changed"
                                    )
                                results.append(ids)
                                continue
                            ids, count, reused = scoped_reply(
                                request(table + "/query", query),
                                group,
                                args.rows,
                                cached=cached,
                            )
                            results.append(ids)
                            total += count
                            hits += reused
                if check_scope and (not total or bool(hits) != cached):
                    raise ValueError(
                        f"unexpected mapping path: {total} lookups, {hits} hits, cached={cached}"
                    )
                return results

            before = search(True)
            if check_scope:
                docker("exec", container, "touch", "/tmp/control")
            check_owner = (
                (
                    args.owner_slabs
                    or args.construction_slabs
                    or args.storage_slabs
                    or args.cache_slabs
                )
                if args.paper_io and not args.legacy_close_trace
                else None
            )
            usage = checked_stop(
                docker,
                container,
                "ingestion",
                profile=transition,
                owner_slabs=check_owner,
                construction=args.construction_slabs,
                storage=args.storage_slabs,
            )
            if usage is not None:
                timeline["construction_pool"] = usage
            for cycle in range(1, args.restarts + 1):
                docker("start", container)
                refresh_ports()
                wait_for(up)
                wait_for(ready)
                if before != search(False):
                    raise ValueError("ordered results changed after restart")
                if cycle == 1:
                    # Wait for a fresh sample only when the probe is enabled.
                    if not args.unprofiled:
                        time.sleep(12)
                    timeline["recovered"] = measure()
                checked_stop(
                    docker,
                    container,
                    f"recovery {cycle}",
                    profile=transition,
                    owner_slabs=check_owner,
                    construction=args.construction_slabs,
                    storage=args.storage_slabs,
                )
        else:
            checked_stop(docker, container, "ingestion")
        return timeline
    finally:
        docker("rm", "-f", "-v", container)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("--context", default="default")
    p.add_argument("--rows", type=int, default=16384)
    p.add_argument("--polls", type=int, default=64)
    p.add_argument("--timeout", type=int, default=180)
    slabs = p.add_mutually_exclusive_group()
    slabs.add_argument("--owner-slabs", action="store_true")
    slabs.add_argument("--construction-slabs", action="store_true")
    slabs.add_argument("--storage-slabs", action="store_true")
    slabs.add_argument("--cache-slabs", action="store_true")
    p.add_argument(
        "--legacy-close-trace",
        action="store_true",
        help="for an older paper binary, require DB close traces and clean exit but report shared teardown as unverified",
    )
    p.add_argument(
        "--paper-io",
        action="store_true",
        help="use the five paper I/O switches without changing ordinal defaults and verify shared owner teardown",
    )
    p.add_argument(
        "--serving-transition",
        action="store_true",
        help="exercise two live owners, posting residency, replay reclamation and shutdown",
    )
    p.add_argument("--verify-restart", action="store_true")
    p.add_argument("--restarts", type=int, default=1)
    p.add_argument(
        "--unprofiled",
        action="store_true",
        help="skip allocation tracking, memory sampling and sampler waits during shutdown stress",
    )
    p.add_argument(
        "--verify-ordinal-scope",
        action="store_true",
        help="compare filtered snapshot windows to uncached results after restart",
    )
    p.add_argument(
        "--tenant-lifecycle",
        action="store_true",
        help="verify API-key row policies, mutations, concurrent shutdown and uncached restart",
    )
    p.add_argument(
        "--conservative-exact",
        action="store_true",
        help="test guarded exhaustive routing on both sides of the tenant comparison",
    )
    p.add_argument(
        "--force-windows",
        action="store_true",
        help="enable windows explicitly when testing older Linux builds",
    )
    p.add_argument(
        "--idle-seconds",
        type=int,
        default=0,
        help="also compare an idle interval with a second identical tenant wave",
    )
    p.add_argument(
        "--snapshot-diagnostics",
        action="store_true",
        help="also count snapshot refusals in the tail of the fixture log",
    )
    p.add_argument("--require-attribution", action="store_true")
    args = p.parse_args()
    if args.cache_slabs and (
        not args.unprofiled
        or not (args.paper_io or args.tenant_lifecycle)
        or args.legacy_close_trace
    ):
        p.error(
            "--cache-slabs requires --unprofiled, current close tracing and either --paper-io or --tenant-lifecycle"
        )
    if args.storage_slabs and (
        not (args.paper_io or args.tenant_lifecycle) or args.legacy_close_trace
    ):
        p.error(
            "--storage-slabs requires --paper-io or --tenant-lifecycle and current close tracing"
        )
    if args.construction_slabs and (not args.paper_io or args.legacy_close_trace):
        p.error("--construction-slabs requires --paper-io and current close tracing")
    if args.legacy_close_trace and not args.paper_io:
        p.error("--legacy-close-trace requires --paper-io")
    if args.paper_io and (
        not args.verify_restart
        or not args.unprofiled
        or args.tenant_lifecycle
        or args.verify_ordinal_scope
        or args.serving_transition
    ):
        p.error(
            "--paper-io requires --unprofiled --verify-restart and runs separately from other transitions"
        )
    if not 1 <= args.restarts <= 100 or (
        args.restarts != 1 and not args.verify_restart
    ):
        p.error("--restarts requires --verify-restart and a count from 1 to 100")
    if args.tenant_lifecycle:
        if (
            not args.verify_restart
            or args.verify_ordinal_scope
            or args.serving_transition
        ):
            p.error(
                "--tenant-lifecycle requires --verify-restart and runs separately from experimental scope modes"
            )
        if not 0 <= args.idle_seconds <= 3600:
            p.error("invalid idle interval")
    elif (
        args.force_windows
        or args.idle_seconds
        or args.snapshot_diagnostics
        or args.conservative_exact
    ):
        p.error(
            "--force-windows, --idle-seconds, --snapshot-diagnostics and --conservative-exact require --tenant-lifecycle"
        )
    if args.unprofiled and args.require_attribution:
        p.error("--unprofiled is incompatible with --require-attribution")
    if args.verify_ordinal_scope and not args.verify_restart:
        p.error("--verify-ordinal-scope requires --verify-restart")
    if args.serving_transition and not args.verify_ordinal_scope:
        p.error("--serving-transition requires --verify-ordinal-scope")
    if not (
        4096 <= args.rows <= 65536
        and args.rows % 128 == 0
        and 0 <= args.polls <= 1000
        and args.timeout > 0
    ):
        p.error(
            "expected 4096–65536 rows in whole 128-row batches, 0–1000 polls and positive timeout"
        )
    with args.binary.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    for dense in (True,) if args.tenant_lifecycle or args.paper_io else (False, True):
        series = run(args, dense)
        lifecycle = series.pop("tenant_lifecycle", None)
        print(
            json.dumps(
                {
                    "dense": dense,
                    "sha256": digest,
                    "rows": args.rows,
                    "owner_slabs": args.owner_slabs,
                    "construction_slabs": args.construction_slabs,
                    "storage_slabs": args.storage_slabs,
                    "cache_slabs": args.cache_slabs,
                    "serving_transition": args.serving_transition and dense,
                    **(
                        {
                            "paper_io": True,
                            "owner_close_checked": not args.legacy_close_trace,
                        }
                        if args.paper_io
                        else {}
                    ),
                    "ordinal_scope_checked": dense and args.verify_ordinal_scope,
                    **(
                        {
                            "tenant_lifecycle": lifecycle,
                            "conservative_exact": args.conservative_exact,
                            "force_windows": args.force_windows,
                            "snapshot_diagnostics": args.snapshot_diagnostics,
                        }
                        if lifecycle is not None
                        else {}
                    ),
                    "restart_checked": args.verify_restart,
                    "clean_restarts": args.restarts if args.verify_restart else 0,
                    "allocation_probe": not args.unprofiled,
                    "polls": args.polls,
                    "bytes_and_counts": series,
                }
            ),
            flush=True,
        )
        if (
            dense
            and args.require_attribution
            and not any(x["named"] for x in series.values())
        ):
            raise SystemExit("no named allocation scope observed on the dense path")


if __name__ == "__main__":
    main()
