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

"""Generated two-owner workload. Only aggregate counters leave the fixture."""

import concurrent.futures
import http.client
import math
import random
import re
import secrets
import subprocess
import threading
import time
from collections import Counter


def declined(logs):
    return dict(
        Counter(
            re.findall(
                r"antfly_bench_(?:db_snapshot declined|snapshot_cut reason)=([a-z_]+)\b",
                logs,
            )
        )
    )


def counters(io, memory):
    # cgroup v2 accounts for the entire fixture, including background work.
    totals = dict.fromkeys(("rios", "wios", "rbytes", "wbytes"), 0)
    for line in io.splitlines():
        values = dict(field.split("=") for field in line.split()[1:])
        # A device with io.max configured can have only a major:minor
        # entry until its first accounted operation.
        if not values:
            continue
        for field in totals:
            if field not in values:
                raise ValueError("incomplete cgroup I/O counters")
            totals[field] += int(values[field])
    stats = dict(line.split() for line in memory.splitlines())
    for key in ("anon", "file", "pgmajfault", "workingset_refault_file"):
        totals[key] = int(stats[key])
    return totals


def interval(start, end):
    result = {}
    for name, initial in start.items():
        if name in ("anon", "file"):
            result[name + "_bytes"] = end[name]
        else:
            result[name] = end[name] - initial
            if result[name] < 0:
                raise ValueError("cgroup counters reset within a phase")
    return result


def tenants(request, table):
    keys = []
    for group in (0, 1):
        user = "/auth/v1/users/probe" + str(group)
        request(
            user,
            {
                "password": secrets.token_urlsafe(32),
                "initial_policies": [
                    {
                        "resource": table.rsplit("/", 1)[1],
                        "resource_type": "table",
                        "type": "read",
                    }
                ],
            },
        )
        request(
            user + "/row-filters/" + table.rsplit("/", 1)[1],
            {"term": {"group_id": str(group)}},
            method="PUT",
        )
        key = request(user + "/api-keys", {"name": "lifecycle"})
        if not key["encoded"]:
            raise ValueError("missing tenant API key")
        keys.append("Bearer " + key["encoded"])
    return keys


def validate(reply, group, rows, owner):
    response = reply.get("responses", [reply])[0]
    hits = response["hits"]["hits"]
    ids = tuple(hit["_id"] for hit in hits)
    if len(ids) != 10 or len(set(ids)) != 10:
        raise ValueError("incomplete or duplicate tenant results")
    for hit in hits:
        doc = hit["_id"]
        if not (
            doc.isascii()
            and doc.isdecimal()
            and int(doc) < rows
            and str(int(doc)) == doc
        ):
            raise ValueError("unknown tenant result")
        expected = owner if doc == "0" else int(doc) % 2
        if expected != group or hit["_source"]["group_id"] != str(group):
            raise ValueError("stale or cross-tenant result")
    profile = response["profile"]["dense_search"]
    metrics = tuple(
        profile.get(k, 0)
        for k in (
            "ordinal_lookups",
            "ordinal_window_lookups",
            "ordinal_cache_hits",
            "ordinal_range_lookups",
        )
    )
    lookups, windows, hits, ranges = metrics
    # The hit counter also includes compact pages. Require an unambiguous
    # window-only proof on every request that contributes a hit.
    if (
        any(type(m) is not int for m in metrics)
        or not 0 <= hits <= windows <= lookups
        or not 0 <= ranges <= lookups - hits
        or (hits and windows != lookups)
    ):
        raise ValueError("invalid tenant ordinal counters")
    route = profile["search_route"]
    if route not in ("hbc_snapshot", "hbc_snapshot_native", "hbc"):
        raise ValueError("unexpected search route")
    return ids, metrics, route


def check_path(stage, group, cached, routes, lookups, windows, hits):
    # A tombstone can prevent the snapshot proof. Accept the regular
    # HBC route only for that wave, and still check every returned hit.
    if (
        stage == "delete"
        and set(routes) == {"hbc"}
        and not (lookups or windows or hits)
    ):
        return
    if not lookups or cached != bool(hits) or cached != bool(windows):
        raise ValueError(
            f"{stage} group {group}: unexpected ordinal path {lookups}/{windows}/{hits}"
        )


def scorer(profile):
    # search_route reports the snapshot owner even when the planner chose
    # exhaustive scoring. Only the exact executor fills exact_candidate_count.
    count = profile.get("exact_candidate_count", 0)
    if type(count) is not int or count < 0:
        raise ValueError("invalid exact candidate count")
    return "exact" if count else "hbc"


def compare_waves(before, after):
    previous, previous_routes = before
    current, current_routes = after
    changed = switched = changed_on_switch = replaced = 0
    for left, right, first, last in zip(
        previous, current, previous_routes, current_routes, strict=True
    ):
        changed += left != right
        switched += first != last
        changed_on_switch += left != right and first != last
        replaced += len(set(left).difference(right))
    return {
        "queries": len(previous),
        "changed": changed,
        "scorer_switches": switched,
        "changed_on_switch": changed_on_switch,
        "replaced_hits": replaced,
    }


def sentinel(cycle):
    # A different document version and vector for every close. Keeping this
    # on the second table leaves the ranked generation unchanged for restart.
    rng = random.Random(1985 + cycle)
    return {
        "body": f"acknowledged cycle {cycle}",
        "group_id": "0",
        "_embeddings": {"vec": [round(rng.uniform(-1, 1), 4) for _ in range(768)]},
    }


def stop_under_load(search, stop, timeout, *, write=None):
    # Each reader completes a warmup and sends another request before the
    # coordinator can stop the server, even on the last (read-only) cycle.
    draining = threading.Event()
    stopped = threading.Event()
    ready = threading.Barrier(3, timeout=timeout)

    def worker(group):
        started = False

        def sent():
            nonlocal started
            ready.wait()
            started = True

        try:
            search(group)
            completed = 1
            while not stopped.is_set():
                try:
                    search(group, on_sent=None if started else sent)
                except (ConnectionError, http.client.IncompleteRead):
                    if not started or not draining.is_set():
                        raise
                    break
                if not started:
                    raise RuntimeError("missing tenant request dispatch")
                completed += 1
            return completed
        finally:
            # Aborting a released barrier could mask a reader's failure
            # while a peer is still returning from wait().
            if not started:
                ready.abort()

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(worker, group) for group in (0, 1)]
        try:
            ready.wait()
            if write is not None:
                write()
            draining.set()
            stop()
        except threading.BrokenBarrierError:
            for job in jobs:
                cause = job.exception()
                if cause and not isinstance(cause, threading.BrokenBarrierError):
                    raise cause
            raise
        finally:
            stopped.set()
        return [job.result() for job in jobs]


class Lifecycle:
    def __init__(self, args, table, request, probes, docker, container):
        self.args = args
        self.request = request
        self.table = table
        self.probes = probes
        self.keys = tenants(request, table)
        self.owner = 0
        self.docker = docker
        self.container = container
        self.receipt = {}

    def sample(self):
        def read(name):
            return self.docker("exec", self.container, "cat", "/sys/fs/cgroup/" + name)

        return counters(read("io.stat"), read("memory.stat"))

    def query(self, group, probe, *, work=None, on_sent=None):
        body = dict(probe, fields=["group_id"], profile=True)
        reply = self.request(
            self.table + "/query",
            body,
            auth_header=self.keys[group],
            on_sent=on_sent,
        )
        checked = validate(reply, group, self.args.rows, self.owner)
        if work is not None:
            profile = reply.get("responses", [reply])[0]["profile"]["dense_search"]
            work.append(scorer(profile))
        return checked

    def documents(self):
        # Cross-check the application of the same policy on direct reads.
        # Key 0 changes owners, 2 and 1 remain live throughout.
        for group, key in enumerate(self.keys):
            for doc, owner in ((0, self.owner), (1, 1), (2, 0), (self.args.rows, None)):
                result = self.request(
                    self.table + "/documents/" + str(doc),
                    auth_header=key,
                    expect_missing=owner != group,
                )
                if owner == group and result.get("group_id") != str(group):
                    raise ValueError("incorrect tenant document")

    def wave(self, stage, *, cached):
        results = []
        scorers = []
        start = self.sample()
        elapsed = []
        for group in (0, 1):
            lookups = windows = hits = ranges = 0
            routes = {}
            for i, probe in enumerate(self.probes):
                begin = time.monotonic_ns()
                ids, (count, selected, reused, streamed), route = self.query(
                    group, probe, work=scorers
                )
                # Group totals cannot prove that every control used point
                # lookups, or that a single probe did not silently fall back.
                if not (stage == "delete" and route == "hbc"):
                    if not count or route == "hbc":
                        raise ValueError("missing snapshot ordinal proof at " + stage)
                    if not cached and (selected or reused or streamed):
                        raise ValueError("expected point lookups at " + stage)
                routes[route] = routes.get(route, 0) + 1
                elapsed.append((time.monotonic_ns() - begin) / 1e6)
                if i == 0 and group == self.owner and ids[0] != "0":
                    raise ValueError(
                        "latest acknowledged vector missing from first rank at " + stage
                    )
                results.append(ids)
                lookups += count
                windows += selected
                hits += reused
                ranges += streamed
            check_path(stage, group, cached, routes, lookups, windows, hits)
            self.receipt[f"{stage}_group_{group}"] = {
                "lookups": lookups,
                "windows": windows,
                "hits": hits,
                "ranges": ranges,
                "routes": routes,
            }
        self.receipt[stage] = dict(
            interval(start, self.sample()),
            queries=len(elapsed),
            scorers=dict(Counter(scorers)),
            p95_ms=sorted(elapsed)[math.ceil(len(elapsed) * 0.95) - 1],
        )
        self.documents()
        return results, scorers

    def compare(self, stage, before, after):
        self.receipt.setdefault("ordered_checks", {})[stage] = compare_waves(
            before, after
        )

    def require_ordered(self):
        # Record all independent checks, including shutdown and recovery,
        # before failing the run. A scorer switch never excuses a mismatch.
        checks = self.receipt["ordered_checks"]
        if any(check["changed"] for check in checks.values()):
            raise ValueError(f"ordered tenant results changed: {checks}")

    def exercise(self):
        reference = self.wave("indexed", cached=True)
        if self.args.idle_seconds:
            start = self.sample()
            begin = time.monotonic()
            time.sleep(self.args.idle_seconds)
            self.receipt["idle"] = dict(
                interval(start, self.sample()), seconds=time.monotonic() - begin
            )
            self.compare("idle", reference, self.wave("settled", cached=True))
        # Change the tenant of a known nearest neighbour, remove it, then
        # reuse the same document key with a different exact vector.
        for stage, owner in (("move", 1), ("delete", None), ("reinsert", 0)):
            if owner is None:
                mutation = {"deletes": ["0"]}
            else:
                if stage == "reinsert":
                    self.probes[0] = dict(
                        self.probes[0],
                        embeddings={
                            "vec": [-x for x in self.probes[0]["embeddings"]["vec"]]
                        },
                    )
                mutation = {
                    "inserts": {
                        "0": {
                            "body": "updated",
                            "group_id": str(owner),
                            "_embeddings": self.probes[0]["embeddings"],
                        }
                    }
                }
            reply = self.request(
                self.table + "/batch", dict(mutation, sync_level="full_index")
            )
            if reply.get("status") != "committed":
                raise ValueError("missing mutation acknowledgement")
            self.owner = owner
            reference = self.wave(stage, cached=True)
        if self.args.snapshot_diagnostics:
            # Only emit aggregate reason counts from the generated workload.
            logs = self.docker(
                "logs", "--tail", "4096", self.container, stderr=subprocess.STDOUT
            )
            self.receipt["snapshot_declines_tail"] = declined(logs)
        return reference
