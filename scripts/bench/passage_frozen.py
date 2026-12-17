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

"""Aggregate-only serving checks for the private retained HTTP trial."""

import json
import math
import threading
import time
from urllib.error import HTTPError

from passage_lifecycle import LifecycleProbes, serving_window
from passage_write_stall import summary


def fixed_schedule(events, count):
    """Use scheduled arrival times, independent of completion or log order."""
    if count not in (1, 8, 408) or len(events) != count:
        raise ValueError("incomplete serving window")
    slots = set()
    for event in events:
        due = event["scheduled_s"]
        slot = round(due * 2)
        if (
            not math.isclose(due, slot * 0.5, rel_tol=0, abs_tol=1e-8)
            or not 0 <= slot < count
            or slot in slots
        ):
            raise ValueError("invalid or repeated scheduled arrival")
        if event["probe"] == "active":
            elapsed = event["arrival_latency_s"]
            if (
                event["slot"] != slot
                or not math.isfinite(elapsed)
                or elapsed < 0
                or type(event["match"]) is not bool
            ):
                raise ValueError("invalid scheduled result")
        elif event["probe"] != "active_skipped" or "match" in event:
            raise ValueError("invalid scheduled outcome")
        slots.add(slot)
    report = serving_window(events)
    if report["successful"] == count:
        report["completion_s"] = max(
            e["scheduled_s"] + e["arrival_latency_s"] for e in events
        )
    else:
        report["completion_s"] = None
    return report


class FrozenReads:
    """Each entry binds a scoped HTTP call and its independent ordered oracle.

    The managed caller supplies zero-argument callables returning (HTTP status,
    inner query response). No request, credentials or document data enter the
    event stream. Keep the same slot order when requests complete out of order.
    """

    def __init__(self, entries):
        self.entries = []
        for call, tenant, expected in entries:
            rows = tuple((ident, page) for ident, page in expected)
            if (
                not callable(call)
                or not tenant
                or not rows
                or len({ident for ident, _ in rows}) != len(rows)
                or any(not ident or page is None for ident, page in rows)
            ):
                raise ValueError("incomplete scoped oracle")
            self.entries.append((call, tenant, rows))
        if len(self.entries) != 408:
            raise ValueError("expected 408 frozen arrivals")

    def read(self, slot):
        call, tenant, expected = self.entries[slot % len(self.entries)]
        result = dict(match=False, slot=slot)
        try:
            status, response = call()
            if type(status) is int:
                result["http_status"] = status
            if status != 200:
                return dict(result, failure="http")
            if response["status"] != 200:
                return dict(result, failure="query")
            hits = response["hits"]["hits"]
            if not isinstance(hits, list):
                return dict(result, failure="malformed")
            if any((h.get("_source") or {}).get("tenant") != tenant for h in hits):
                return dict(result, failure="scope")
            if [h["_id"] for h in hits] != [ident for ident, _ in expected]:
                return dict(result, failure="ranking")
            if any(
                h["_source"].get("page") != page for h, (_, page) in zip(hits, expected)
            ):
                return dict(result, failure="projection")
            result["match"] = True
            return result
        except HTTPError as exc:
            exc.close()
            return dict(result, failure="http", http_status=exc.code)
        except TimeoutError:
            return dict(result, failure="timeout")
        except Exception:
            return dict(result, failure="request_or_response")

    def serving_only(self, path):
        """Retain the full sustained-serving schedule and its original budgets."""
        return self._run(path, len(self.entries))

    def opening_wave(self, path, *, recovery_status=None, single=False):
        """Time one independent cold opening. Bracket recovery outside the measured window."""

        def sample():
            status = recovery_status()
            values = (
                status["dense_replay_applied_sequence"],
                status["dense_replay_target_sequence"],
            )
            if (
                not all(type(n) is int and n >= 0 for n in values)
                or values[0] > values[1]
            ):
                raise ValueError("invalid replacement frontier")
            return values

        if recovery_status is not None:
            if single:
                raise ValueError("no single-query recovery budget")
            before, target = sample()
            if before == target:
                raise ValueError("no replacement backlog at dispatch")
        report = self._run(path, 1 if single else 8)
        elapsed = report["completion_s"]
        budget = 1 if single else 15 if recovery_status is not None else 12
        report["budget_s"] = budget
        report["latency_passed"] = elapsed is not None and (
            elapsed < budget if single else elapsed <= budget
        )
        report["passed"] = report["latency_passed"]
        if recovery_status is not None:
            after, final_target = sample()
            report["recovery"] = dict(
                applied_before=before,
                target_before=target,
                applied_after=after,
                target_after=final_target,
                advanced=after > before and final_target >= target,
            )
            report["passed"] &= report["recovery"]["advanced"]
        return report

    def _run(self, path, count):
        probes = LifecycleProbes(path, scheduled=True)

        def read(due):
            slot = round((due - probes.start) / probes.interval)
            result = self.read(slot)
            probes.record(
                "active",
                scheduled_s=due - probes.start,
                arrival_latency_s=time.monotonic() - due,
                **result,
            )

        with path.open("x") as probes.file:
            probes.start = time.monotonic()
            probes.run_schedule(threading.Event(), read, probes.start, count=count)
            elapsed = time.monotonic() - probes.start
        with path.open() as stream:
            events = list(map(json.loads, stream))
        report = fixed_schedule(events, count)
        report.update(
            elapsed_s=elapsed,
            successful_per_s=report["successful"] / elapsed,
        )
        return report


class FrozenWrites:
    """Pre-encode the managed supplied-vector batches outside the timed window."""

    def __init__(self, post, batches, marker):
        self.post = post
        self.payloads = []
        seen = set()
        for batch in batches:
            # JSON object keys are strings. Reject implicit conversions
            # before checking uniqueness within and across requests.
            if (
                len(batch) != 128
                or any(not isinstance(key, str) or not key for key in batch)
                or not seen.isdisjoint(batch)
            ):
                raise ValueError("invalid or reused batch")
            for doc in batch.values():
                vec = doc["_embeddings"]["vec"]
                if len(vec) != 768 or not all(type(x) in (int, float) for x in vec):
                    raise ValueError("invalid vector")
            if not self.payloads:
                self.preflight_absent_ids = tuple(batch)
            seen.update(batch)
            self.payloads.append(
                json.dumps(
                    dict(inserts=batch, sync_level="write"),
                    allow_nan=False,
                    separators=(",", ":"),
                ).encode()
            )
        if len(self.payloads) != 128:
            raise ValueError("expected 128 batches")
        last = batch.get(marker["id"])
        if last is None or (
            last["tenant"],
            last["page"],
            last["_embeddings"]["vec"],
        ) != (marker["tenant"], marker["page"], marker["vec"]):
            raise ValueError("marker must be in the last batch")
        self.started = False
        self.report = {}

    def __call__(self):
        if self.started:
            raise RuntimeError("requires a fresh trial")
        self.started = True
        times = []
        start = time.monotonic()
        try:
            for payload in self.payloads:
                sent = time.monotonic()
                status, reply = self.post(payload)
                if (
                    status != 200
                    or reply.get("status") != "committed"
                    or reply.get("errors")
                ):
                    raise RuntimeError("unacknowledged batch")
                times.append((time.monotonic() - sent) * 1000)
        finally:
            elapsed = time.monotonic() - start
            self.report = dict(
                acknowledged_rows=128 * len(times),
                elapsed_s=elapsed,
                rows_per_s=128 * len(times) / elapsed if elapsed else None,
                write_ms=summary(times),
            )
