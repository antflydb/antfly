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

import hashlib
import json
import math
import random
import re
import select
import struct
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
from http.client import HTTPException
from urllib.error import HTTPError


def bounded_supplied_batches(template, seed, *, batch_count=32, batch_size=32):
    """Return the final marker and reproducible supplied-vector batches before timing."""
    dims = len(template["vec"])
    if min(batch_count, batch_size, dims) < 1:
        raise ValueError("requires positive batch and vector dimensions")
    rng = random.Random(seed)
    pack = struct.Struct(f"<{dims}f")

    def unit_vector():
        raw = [rng.uniform(-1, 1) for _ in range(dims)]
        norm = math.sqrt(sum(x * x for x in raw))
        return [x / norm for x in raw]

    # Stable IDs let the existing primary-document preflight detect reuse of
    # a completed trial even when its runner generates a fresh receipt name.
    marker = unit_vector()
    attrs = {k: v for k, v in template.items() if k not in ("id", "vec", "_embeddings")}
    batches = []
    seen = set()
    for batch in range(batch_count):
        inserts = {}
        for i in range(batch_size):
            last = batch + 1 == batch_count and i + 1 == batch_size
            vector = marker if last else unit_vector()
            fingerprint = hashlib.sha256(pack.pack(*vector)).hexdigest()
            if fingerprint in seen:
                raise ValueError("duplicate supplied vector in bounded workload")
            seen.add(fingerprint)
            page = f"bounded-{fingerprint}#page=1"
            ident = hashlib.sha256((attrs["tenant"] + "\0" + page).encode()).hexdigest()
            doc = dict(attrs, page=page)
            inserts[ident] = dict(doc, _embeddings={"vec": vector})
            if last:
                marker_row = dict(doc, id=ident, vec=vector)
        batches.append(inserts)
    return marker_row, batches


def write_bounded_plan(path, batches):
    """Save the ordered HTTP batch inputs for the standalone Zig fixture."""
    if len(batches) != 32 or any(len(batch) != 32 for batch in batches):
        raise ValueError("the bounded workload requires 32 batches of 32")
    with path.open("x", encoding="utf-8") as f:
        json.dump(
            [
                {
                    "key": key,
                    "value": json.dumps(doc, separators=(",", ":"), allow_nan=False),
                }
                for batch in batches
                for key, doc in batch.items()
            ],
            f,
            separators=(",", ":"),
        )


def reported_error_tokens(message):
    # The public receipt may leave the machine. Keep only recognized server
    # diagnostics, never document contents, raw error bodies or headers.
    if isinstance(message, dict):
        message = json.dumps(
            [message.get(k) for k in ("code", "error", "errors", "message")]
        )
    if not isinstance(message, str):
        return []
    return sorted(
        set(
            re.findall(
                r"\b(?:StorageReadTemporarilyUnavailable|ResourceBudgetExceeded|DeadlineExceeded|"
                r"StorageDescriptorPressure|storage_descriptor_pressure|storage_read_temporarily_unavailable)\b",
                message,
            )
        )
    )


# Never retain the raw profile. Candidate pairs, vector identities and
# debug payloads can contain private workload data. Timings can overlap.
_DENSE_COUNTERS = (
    "db_request_ns",
    "db_access_wait_ns",
    "request_prepare_ns",
    "total_ns",
    "index_lookup_ns",
    "hbc_search_ns",
    "hbc_index_search_ns",
    "hbc_setup_ns",
    "hbc_root_load_ns",
    "hbc_runtime_txn_ns",
    "hbc_admission_wait_ns",
    "hbc_native_leaf_lookup_ns",
    "hbc_leaf_score_ns",
    "hbc_leaf_scan_bytes",
    "hbc_native_leaf_scan_fallbacks",
    "hbc_rerank_ns",
    "hbc_rerank_candidate_count",
    "hbc_rerank_metadata_lookup_ns",
    "hbc_rerank_artifact_read_ns",
    "hbc_rerank_vector_load_ns",
    "hbc_rerank_distance_ns",
    "exact_candidate_count",
    "exact_metadata_lookup_ns",
    "exact_artifact_read_ns",
    "doc_key_resolve_ns",
    "doc_ordinal_lookup_ns",
    "result_finalize_ns",
    "load_projected_document_ns",
    "postprocess_ns",
)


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
            result["reported_error_tokens"] = reported_error_tokens(reply)
            result["match"] = False
            result["duration_s"] = time.monotonic() - begin
            return result
        profile = reply.get("profile")
        dense = profile.get("dense_search") if isinstance(profile, dict) else None
        if isinstance(dense, dict):
            result["dense_counters"] = {
                k: dense[k]
                for k in _DENSE_COUNTERS
                if type(dense.get(k)) is int and dense[k] >= 0
            }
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
            try:
                body = exc.read(8192).decode("utf-8", errors="replace")
                try:
                    message = json.loads(body)
                except ValueError:
                    message = body
                result["reported_error_tokens"] = reported_error_tokens(message)
            except (HTTPException, OSError):
                result["reported_error_tokens"] = []
            finally:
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


def serving_window(events):
    latencies = sorted(e["arrival_latency_s"] for e in events if e.get("match") is True)
    n = len(latencies)
    skipped = sum(e["probe"] == "active_skipped" for e in events)
    failed = len(events) - n - skipped
    p95 = latencies[math.ceil(0.95 * n) - 1] if n else None
    p99 = latencies[math.ceil(0.99 * n) - 1] if n else None
    maximum = latencies[-1] if n else None
    return dict(
        failures=dict(Counter(e["failure"] for e in events if "failure" in e)),
        skips=dict(Counter(e["reason"] for e in events if "reason" in e)),
        http_503=sum(e.get("http_status") == 503 for e in events),
        arrivals=len(events),
        successful=n,
        failed=failed,
        skipped=skipped,
        p95_s=p95,
        p99_s=p99,
        max_s=maximum,
        passed=bool(n)
        and not (failed or skipped)
        and p95 <= 1
        and p99 <= 2
        and maximum <= 5,
    )


def _wait_until(stop, arrival, timer):
    """Keep the monotonic schedule even if a timer wakes early."""
    if timer is None:
        return stop.wait(max(0, arrival - time.monotonic()))
    # Darwin sys/event.h NOTE_CRITICAL | NOTE_NSECONDS. Ordinary Event.wait
    # can coalesce by over 100 ms and miss the final 2 Hz arrival on macOS.
    # Bound cancellation latency to one normal tick even for slow schedules.
    while not stop.is_set():
        remaining = arrival - time.monotonic()
        if remaining <= 0:
            return False
        event = select.kevent(
            1,
            filter=select.KQ_FILTER_TIMER,
            flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT,
            fflags=0x20 | 0x04,
            data=math.ceil(min(remaining, 0.5) * 1e9),
        )
        timer.control([event], 1, 1)
    return True


class LifecycleProbes:
    def __init__(self, path, *, interval=0.5, scheduled=False, frozen=None):
        if frozen is not None and not scheduled:
            raise ValueError("frozen reads require scheduling")
        self.frozen = frozen
        if interval <= 0:
            raise ValueError("interval must be positive")
        self.path = path
        self.scheduled = scheduled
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

            def read(scheduled_at=None):
                began = time.monotonic()
                if self.frozen is None:
                    result = observe(query, expected, targeted=True)
                else:
                    slot = round((scheduled_at - first_arrival) / self.interval)
                    result = self.frozen.read(slot)
                ended = time.monotonic()
                fields = {}
                if scheduled_at is not None:
                    fields = dict(
                        scheduled_s=scheduled_at - self.start,
                        arrival_latency_s=ended - scheduled_at,
                    )
                self.record(
                    "active",
                    began_s=began - self.start,
                    ended_s=ended - self.start,
                    **fields,
                    **result,
                )
                with self.lock:
                    if result["match"]:
                        self.active_ok += 1
                    else:
                        self.active_failed += 1
                return began

            def reader():
                if self.scheduled:
                    self.run_schedule(stop, read, first_arrival)
                    return
                while not stop.is_set():
                    began = read()
                    wake_reader.wait(max(0, self.interval - (time.monotonic() - began)))
                    wake_reader.clear()

            with ThreadPoolExecutor(max_workers=1) as pool:
                first_arrival = time.monotonic()
                future = pool.submit(reader)
                try:
                    yield wake_reader.set
                finally:
                    self.schedule_end = time.monotonic()
                    stop.set()
                    wake_reader.set()
                    future.result()
                    self.record(
                        "active_summary",
                        successful=self.active_ok,
                        failed=self.active_failed,
                    )

    def run_schedule(self, stop, read, arrival, *, count=None):
        # The coordinator owns the pending set. Workers never queue behind a
        # saturated client: every scheduled arrival is dispatched or counted.
        clock = closing(select.kqueue()) if sys.platform == "darwin" else nullcontext()
        with clock as timer, ThreadPoolExecutor(max_workers=8) as workers:
            pending = set()
            slot = 0
            first = arrival
            while (count is None or slot < count) and not _wait_until(
                stop, arrival, timer
            ):
                now = time.monotonic()
                for future in tuple(pending):
                    if future.done():
                        future.result()
                        pending.remove(future)
                if now - arrival >= self.interval or len(pending) == 8:
                    self.record(
                        "active_skipped",
                        scheduled_s=arrival - self.start,
                        reason="scheduler_late"
                        if now - arrival >= self.interval
                        else "client_limit",
                    )
                else:
                    pending.add(workers.submit(read, arrival))
                slot += 1
                arrival = first + slot * self.interval
            while count is None and arrival <= self.schedule_end:
                self.record(
                    "active_skipped",
                    scheduled_s=arrival - self.start,
                    reason="scheduler_late",
                )
                arrival += self.interval
            for future in pending:
                future.result()

    def freshness(
        self,
        expected,
        targeted,
        broad,
        status,
        *,
        ack_time,
        deadline,
        before_write_target=None,
        before_write_applied=0,
    ):
        """Report first observed matching targeted hit and broad rank one separately."""
        self.record("ack", ack_seconds=ack_time - self.start)

        visible = threading.Event()

        def sample_catch_up():
            highest_target = before_write_target
            highest_applied = before_write_applied
            # On this single-writer replacement, observing the unique final row
            # proves the sequence sample that follows is from after its replay.
            while time.monotonic() < deadline:
                witnessed = visible.is_set()
                try:
                    current = status()
                    applied = current["dense_replay_applied_sequence"]
                    target = current["dense_replay_target_sequence"]
                    if not all(type(n) is int and n >= 0 for n in (applied, target)):
                        raise ValueError("invalid sequence")
                except Exception as exc:
                    if isinstance(exc, HTTPError):
                        exc.close()
                    self.record("replacement_sequence", error_type=type(exc).__name__)
                else:
                    end = time.monotonic()
                    # This probe follows one replacement in one process.
                    # A reset or stale status must never shrink the proof.
                    regression = target < highest_target or applied < highest_applied
                    highest_target = max(highest_target, target)
                    highest_applied = max(highest_applied, applied)
                    self.record(
                        "replacement_sequence",
                        sequence_regression=regression,
                        applied=applied,
                        target=target,
                        final_row_witnessed=witnessed,
                        since_ack_s=end - ack_time,
                    )
                    if (
                        witnessed
                        and not regression
                        and applied == target == highest_target
                        and target > before_write_target
                        and end <= deadline
                    ):
                        return end - ack_time
                time.sleep(max(0, min(self.interval, deadline - time.monotonic())))
            return None

        def poll(label, query, targeted_probe):
            first_match = None
            scope_violations = sequence_samples = 0
            while time.monotonic() < deadline:
                seq = {}
                if not self.scheduled:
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
                    if targeted_probe:
                        visible.set()
                    if self.scheduled or sequence_samples:
                        break
                time.sleep(max(0, min(self.interval, deadline - end)))
            return first_match, scope_violations, sequence_samples

        # A cold broad query can take a minute. Allow at most one outstanding
        # call of each kind so it cannot hide earlier targeted visibility.
        with ThreadPoolExecutor(max_workers=3) as pool:
            sequence = pool.submit(sample_catch_up) if self.scheduled else None
            narrow = pool.submit(poll, "replacement_targeted", targeted, True)
            wide = pool.submit(poll, "replacement_broad", broad, False)
            first_visible, narrow_violations, narrow_samples = narrow.result()
            first_one, wide_violations, wide_samples = wide.result()
        return self.record(
            "freshness_summary",
            first_caught_up_s=sequence.result() if sequence else None,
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
    expected_initial_target=None,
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
        before_write_target = None
        before_write_applied = 0
        if probes.scheduled or expected_initial_target is not None:
            initial = index_status()
            before_write_target = initial["dense_replay_target_sequence"]
            if type(before_write_target) is not int or before_write_target < 0:
                raise ValueError("invalid pre-write replacement target")
            # Older preflight responses expose only the target.
            before_write_applied = initial.get("dense_replay_applied_sequence", 0)
            if type(before_write_applied) is not int or before_write_applied < 0:
                raise ValueError("invalid pre-write applied sequence")
            probes.record(
                "sequence_preflight",
                target=before_write_target,
                applied=initial.get("dense_replay_applied_sequence"),
            )
            if expected_initial_target is not None and (
                type(expected_initial_target) is not int
                or before_write_target != expected_initial_target
            ):
                raise ValueError("unexpected pre-write replacement target")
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
            before_write_target=before_write_target,
            before_write_applied=before_write_applied,
        )
    skipped = overlapping = completed_during_write = sequence_samples = 0
    replacement_errors = {"targeted": 0, "broad": 0, "status": 0}
    scheduled_events = []
    highest_target = before_write_target
    last_applied = None
    sequence_regressions = 0
    ack_s = ack - probes.start
    with probes.path.open() as events:
        for event in map(json.loads, events):
            kind = event["probe"]
            if kind == "replacement_sequence" and "applied" in event:
                sequence_samples += 1
                highest_target = max(highest_target, event["target"])
                last_applied = event["applied"]
                if event["sequence_regression"]:
                    sequence_regressions += 1
            if kind in ("replacement_broad", "replacement_targeted"):
                # A missing marker is expected until replay catches up. Once
                # returned, it must be unique and have the acknowledged contents.
                # An ID-filtered query may never return a different row.
                invalid_hit = (
                    event["hits"]
                    and kind == "replacement_targeted"
                    and not event["match"]
                ) or (
                    event["rank"] is not None
                    and (not event["id_match"] or not event["projection_match"])
                )
                if (
                    invalid_hit
                    or "error_type" in event
                    or event["http_status"] != 200
                    or event["query_status"] != 200
                ):
                    replacement_errors[kind.removeprefix("replacement_")] += 1
                if "status_error" in event:
                    replacement_errors["status"] += 1
            elif kind == "replacement_sequence" and "error_type" in event:
                replacement_errors["status"] += 1
            if kind not in ("active", "active_skipped"):
                continue
            if kind == "active_skipped":
                skipped += 1
            elif event["began_s"] <= ack_s and event["ended_s"] >= dispatch:
                overlapping += 1
                if (
                    event["match"]
                    and dispatch <= event["began_s"]
                    and event["ended_s"] <= ack_s
                ):
                    completed_during_write += 1
            if (
                probes.scheduled
                and dispatch <= event["scheduled_s"] <= freshness["seconds"]
            ):
                scheduled_events.append(event)
    schedule = {}
    if probes.scheduled:
        freshness["sequence_samples"] = sequence_samples
        milestones = (
            (freshness["first_targeted_hit_s"], 2),
            (freshness["first_broad_rank_one_s"], 10),
            (freshness["first_caught_up_s"], 10),
        )
        schedule = dict(
            scheduled_write_window=serving_window(
                [e for e in scheduled_events if e["scheduled_s"] <= ack_s]
            ),
            scheduled_post_ack_window=serving_window(
                [e for e in scheduled_events if e["scheduled_s"] > ack_s]
            ),
            scheduled_replacement_window=serving_window(scheduled_events),
            initial_target=before_write_target,
            highest_target=highest_target,
            last_applied=last_applied,
            sequence_regressions=sequence_regressions,
            freshness_passed=freshness["scope_violations"] == 0
            and sequence_regressions == 0
            and not any(replacement_errors.values())
            and all(t is not None and t <= limit for t, limit in milestones),
            first_caught_up_s=freshness["first_caught_up_s"],
            active_skipped=skipped,
        )
        # A query may overlap the write interval yet remain blocked until ACK.
        # The scheduled trial must actually serve a verified read in that window.
        schedule["scheduled_write_window"]["passed"] &= completed_during_write > 0
    return dict(
        active_verified_reads_during_write=completed_during_write,
        replacement_errors=replacement_errors,
        active_reads_overlapping_write=overlapping,
        active_verified=probes.active_ok > 0
        and probes.active_failed == 0
        and skipped == 0,
        **schedule,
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
    preflight_absent_ids=(),
    expected_initial_target=None,
    profile_replacement=False,
    scheduled=False,
    frozen=None,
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

        if profile_replacement and table == b:
            body["profile"] = True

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
    schedule_ids = getattr(write_schedule, "preflight_absent_ids", ())
    for ident in dict.fromkeys((row["id"], *schedule_ids, *preflight_absent_ids)):
        try:
            request(table + "/documents/" + quote(ident, safe=""), writer_auth)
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
        if reply.get("status") != "committed" or reply.get("errors"):
            raise RuntimeError("write did not commit")

    def dispatch():
        nonlocal freshness_deadline
        (write if write_schedule is None else write_schedule)()
        freshness_deadline = time.monotonic() + timeout

    return qualify(
        LifecycleProbes(Path(receipt), scheduled=scheduled, frozen=frozen),
        active_row=source,
        active_query=lookup(a, source, active_auth, True),
        replacement_row=row,
        replacement_targeted=lookup(b, row, replacement_auth, True),
        replacement_broad=lookup(b, row, replacement_auth, False),
        index_status=lambda: request(
            table + "/indexes/vec", writer_auth, after_write=True
        )[1]["status"],
        write=dispatch,
        expected_initial_target=expected_initial_target,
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
    parser.add_argument(
        "--scheduled",
        action="store_true",
        help="Schedule two active reads per second with at most eight outstanding",
    )
    parser.add_argument(
        "--profile-replacement",
        action="store_true",
        help="Diagnostic only. Request dense timing counters on replacement queries.",
    )
    parser.add_argument(
        "--expected-initial-target",
        type=int,
        help="Abort before writing if the retained replacement target differs.",
    )
    args = parser.parse_args()
    result = run_http(
        args.url,
        json.loads(args.plan.read_text()),
        args.receipt,
        active_auth=os.environ["ANTFLY_ACTIVE_AUTH"],
        replacement_auth=os.environ["ANTFLY_REPLACEMENT_AUTH"],
        writer_auth=os.environ["ANTFLY_WRITER_AUTH"],
        timeout=args.timeout,
        scheduled=args.scheduled,
        expected_initial_target=args.expected_initial_target,
        profile_replacement=args.profile_replacement,
    )
    print(json.dumps(result))
    if (
        (
            args.scheduled
            and not (
                result["scheduled_write_window"]["passed"]
                and result["scheduled_replacement_window"]["passed"]
                and result["freshness_passed"]
            )
        )
        or any(result["replacement_errors"].values())
        or not result["active_verified"]
        or not result["active_reads_overlapping_write"]
        or not result["sequence_samples"]
        or result["scope_violations"]
        or any(
            result[k] is None
            for k in ("first_targeted_hit_s", "first_broad_rank_one_s")
        )
    ):
        raise SystemExit(1)
