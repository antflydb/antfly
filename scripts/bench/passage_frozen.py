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
import threading
import time
from urllib.error import HTTPError

from passage_lifecycle import LifecycleProbes, serving_window
from passage_write_stall import summary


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
        """One fixed wave, without a preflight that would prime the cold path."""
        probes = LifecycleProbes(path, scheduled=True)

        def read(due):
            slot = round((due - probes.start) / probes.interval)
            result = self.read(slot)
            probes.record("active", arrival_latency_s=time.monotonic() - due, **result)

        with path.open("x") as probes.file:
            probes.start = time.monotonic()
            probes.run_schedule(
                threading.Event(), read, probes.start, count=len(self.entries)
            )
            elapsed = time.monotonic() - probes.start
        with path.open() as stream:
            events = list(map(json.loads, stream))
        report = serving_window(events)
        if report["arrivals"] != len(self.entries):
            raise RuntimeError("incomplete serving window")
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
                if status != 200 or reply.get("status") != "committed":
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
