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

"""Observe a stable serving row and a separately acknowledged replacement row."""

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from urllib.error import HTTPError


def observe(query, expected, *, targeted):
    """query returns (outer HTTP status, inner Antfly query response)."""
    result = dict(
        http_status=None,
        query_status=None,
        hits=None,
        rank=None,
        id_match=None,
        tenant_match=None,
        projection_match=None,
    )
    begin = time.monotonic()
    try:
        http, reply = query()
        result["http_status"] = http
        result["query_status"] = reply["status"]
        if http != 200 or reply["status"] != 200:
            result["match"] = False
            result["duration_s"] = time.monotonic() - begin
            return result
        hits = reply["hits"]["hits"]
        if not isinstance(hits, list):
            raise TypeError("hits")
        result["hits"] = len(hits)
        ranks = [i for i, h in enumerate(hits, 1) if h.get("_id") == expected["id"]]
        result["id_match"] = len(ranks) == 1
        result["tenant_match"] = (
            all(
                (h.get("_source") or {}).get("tenant") == expected["tenant"]
                for h in hits
            )
            if hits
            else None
        )
        if ranks:
            result["rank"] = ranks[0]
            source = hits[ranks[0] - 1].get("_source") or {}
            result["projection_match"] = source.get("page") == expected["page"]
    except Exception as exc:
        if isinstance(exc, HTTPError):
            exc.close()
        result["error_type"] = type(exc).__name__
        result["http_status"] = getattr(
            exc, "status", getattr(exc, "code", result["http_status"])
        )
    result["match"] = bool(
        result["id_match"]
        and result["tenant_match"]
        and result["projection_match"]
        and (not targeted or result["hits"] == 1)
    )
    result["duration_s"] = time.monotonic() - begin
    return result


class LifecycleProbes:
    def __init__(self, path, *, interval=0.5):
        if interval <= 0:
            raise ValueError("interval must be positive")
        self.path = path
        self.interval = interval
        self.lock = threading.Lock()

    def record(self, probe, **fields):
        with self.lock:
            event = dict(probe=probe, seconds=time.monotonic() - self.start, **fields)
            self.file.write(json.dumps(event) + "\n")
            self.file.flush()
        return event

    @contextmanager
    def serving(self, query, expected):
        """Preflight before dispatch. Keep probing through acknowledgement and catch-up."""
        self.active_ok = self.active_failed = 0
        self.start = time.monotonic()
        stop = threading.Event()
        wake_reader = threading.Event()
        with self.path.open("x") as self.file:
            pre = self.record(
                "active_preflight", **observe(query, expected, targeted=True)
            )
            if not pre["match"]:
                raise RuntimeError("active serving preflight failed; see probe receipt")

            def reader():
                while not stop.is_set():
                    began = time.monotonic()
                    result = observe(query, expected, targeted=True)
                    self.record(
                        "active",
                        began_s=began - self.start,
                        ended_s=time.monotonic() - self.start,
                        **result,
                    )
                    if result["match"]:
                        self.active_ok += 1
                    else:
                        self.active_failed += 1
                    wake_reader.wait(max(0, self.interval - (time.monotonic() - began)))
                    wake_reader.clear()

            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(reader)
                try:
                    yield wake_reader.set
                finally:
                    stop.set()
                    wake_reader.set()
                    future.result()
                    self.record(
                        "active_summary",
                        successful=self.active_ok,
                        failed=self.active_failed,
                    )

    def freshness(self, expected, targeted, broad, status, *, ack_time, deadline):
        """Report first observed matching targeted hit and broad rank one separately."""
        self.record("ack", ack_seconds=ack_time - self.start)

        def poll(label, query, targeted_probe):
            first_match = None
            scope_violations = sequence_samples = 0
            while time.monotonic() < deadline:
                try:
                    s = status()
                    seq = dict(
                        applied=s["dense_replay_applied_sequence"],
                        target=s["dense_replay_target_sequence"],
                    )
                    if not all(type(v) is int and v >= 0 for v in seq.values()):
                        raise ValueError("invalid sequence")
                    sequence_samples += 1
                except Exception as exc:
                    if isinstance(exc, HTTPError):
                        exc.close()
                    seq = dict(status_error=type(exc).__name__)
                sampled = time.monotonic()
                if sampled >= deadline:
                    break
                res = observe(query, expected, targeted=targeted_probe)
                end = time.monotonic()
                self.record(
                    label,
                    since_ack_s=end - ack_time,
                    sequence_sample_s=sampled - ack_time,
                    **seq,
                    **res,
                )
                scope_violations += res["tenant_match"] is False
                if (
                    end <= deadline
                    and res["match"]
                    and (targeted_probe or res["rank"] == 1)
                ):
                    if first_match is None:
                        first_match = end - ack_time
                    if sequence_samples:
                        break
                time.sleep(max(0, min(self.interval, deadline - end)))
            return first_match, scope_violations, sequence_samples

        # A cold broad query can take a minute. Allow at most one outstanding
        # call of each kind so it cannot hide earlier targeted visibility.
        with ThreadPoolExecutor(max_workers=2) as pool:
            narrow = pool.submit(poll, "replacement_targeted", targeted, True)
            wide = pool.submit(poll, "replacement_broad", broad, False)
            first_visible, narrow_violations, narrow_samples = narrow.result()
            first_one, wide_violations, wide_samples = wide.result()
        return self.record(
            "freshness_summary",
            first_targeted_hit_s=first_visible,
            first_broad_rank_one_s=first_one,
            scope_violations=narrow_violations + wide_violations,
            sequence_samples=narrow_samples + wide_samples,
        )


def qualify(
    probes,
    *,
    active_row,
    active_query,
    replacement_row,
    replacement_targeted,
    replacement_broad,
    index_status,
    write,
    timeout,
):
    """The write callback must return only after the sync_level=write ACK."""
    with probes.serving(active_query, active_row) as wake_reader:
        absent = probes.record(
            "replacement_preflight",
            **observe(replacement_targeted, replacement_row, targeted=True),
        )
        if (
            absent["http_status"] != 200
            or absent["query_status"] != 200
            or absent["hits"] != 0
        ):
            raise RuntimeError(
                "replacement preflight requires a successful empty result"
            )
        probes.record("write_dispatch")
        dispatch = time.monotonic() - probes.start
        wake_reader()
        try:
            write()
        except Exception as exc:
            probes.record(
                "write_error",
                error_type=type(exc).__name__,
                http_status=getattr(exc, "status", getattr(exc, "code", None)),
            )
            raise
        ack = time.monotonic()
        freshness = probes.freshness(
            replacement_row,
            replacement_targeted,
            replacement_broad,
            index_status,
            ack_time=ack,
            deadline=ack + timeout,
        )
    with probes.path.open() as events:
        overlapping = sum(
            e["probe"] == "active"
            and e["began_s"] <= ack - probes.start
            and e["ended_s"] >= dispatch
            for e in map(json.loads, events)
        )
    return dict(
        active_reads_overlapping_write=overlapping,
        active_verified=probes.active_ok > 0 and probes.active_failed == 0,
        **{
            k: freshness[k]
            for k in (
                "first_targeted_hit_s",
                "first_broad_rank_one_s",
                "scope_violations",
                "sequence_samples",
            )
        },
    )


def run_http(
    url,
    plan,
    receipt,
    *,
    active_auth,
    replacement_auth,
    writer_auth,
    timeout=120,
    write_schedule=None,
):
    """Run one write on a disposable replacement table. Auth values are full headers."""
    from pathlib import Path
    from urllib.parse import quote
    from urllib.request import Request, urlopen

    freshness_deadline = None

    def request(path, auth, body=None, *, after_write=False):
        data = None if body is None else json.dumps(body).encode()
        req = Request(
            url.rstrip("/") + "/db/v1" + path,
            data=data,
            headers={"Authorization": auth, "Content-Type": "application/json"},
        )
        budget = timeout
        if after_write and freshness_deadline is not None:
            budget = freshness_deadline - time.monotonic()
            if budget <= 0:
                raise TimeoutError("freshness deadline")
        with urlopen(req, timeout=budget) as r:
            return r.status, json.load(r)

    def lookup(table, row, auth, targeted):
        predicates = [{"term": {"tenant": row["tenant"]}}]
        if targeted:
            predicates.append({"ids": [row["id"]]})
        body = dict(
            table=table,
            limit=1 if targeted else 100,
            fields=["page", "tenant"],
            filter_query={"conjuncts": predicates},
            embeddings={"vec": row["vec"]},
        )

        def query():
            http, reply = request("/query", auth, body, after_write=table == b)
            return http, reply["responses"][0]

        return query

    a, b = plan["active_table"], plan["replacement_table"]
    source, row = plan["active_row"], plan["replacement_row"]
    if a == b or timeout <= 0:
        raise ValueError(
            "requires separate active and disposable replacement tables and a positive timeout"
        )
    table = "/tables/" + quote(b, safe="")
    # A zero-hit vector query alone cannot detect an existing, unindexed document.
    try:
        request(table + "/documents/" + quote(row["id"], safe=""), writer_auth)
    except HTTPError as e:
        with e:
            if e.code != 404:
                raise
    else:
        raise ValueError("replacement document already exists")

    def write():
        doc = {k: v for k, v in row.items() if k not in ("id", "vec")}
        doc["_embeddings"] = {"vec": row["vec"]}
        _, reply = request(
            table + "/batch",
            writer_auth,
            dict(inserts={row["id"]: doc}, sync_level="write"),
        )
        if reply.get("status") != "committed":
            raise RuntimeError("write did not commit")

    def dispatch():
        nonlocal freshness_deadline
        (write if write_schedule is None else write_schedule)()
        freshness_deadline = time.monotonic() + timeout

    return qualify(
        LifecycleProbes(Path(receipt)),
        active_row=source,
        active_query=lookup(a, source, active_auth, True),
        replacement_row=row,
        replacement_targeted=lookup(b, row, replacement_auth, True),
        replacement_broad=lookup(b, row, replacement_auth, False),
        index_status=lambda: request(
            table + "/indexes/vec", writer_auth, after_write=True
        )[1]["status"],
        write=dispatch,
        timeout=timeout,
    )


if __name__ == "__main__":
    import argparse
    import os
    from pathlib import Path

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url")
    parser.add_argument("plan", type=Path)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("--timeout", type=float, default=120)
    args = parser.parse_args()
    result = run_http(
        args.url,
        json.loads(args.plan.read_text()),
        args.receipt,
        active_auth=os.environ["ANTFLY_ACTIVE_AUTH"],
        replacement_auth=os.environ["ANTFLY_REPLACEMENT_AUTH"],
        writer_auth=os.environ["ANTFLY_WRITER_AUTH"],
        timeout=args.timeout,
    )
    print(json.dumps(result))
    if (
        not result["active_verified"]
        or not result["active_reads_overlapping_write"]
        or not result["sequence_samples"]
        or result["scope_violations"]
        or any(
            result[k] is None
            for k in ("first_targeted_hit_s", "first_broad_rank_one_s")
        )
    ):
        raise SystemExit(1)
