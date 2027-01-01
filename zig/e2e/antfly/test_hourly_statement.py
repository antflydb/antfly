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

"""Regress #2164 with per-prefix distributions that change every batch."""

import json
import os
import re
import shutil
import subprocess
import sys
import time
from collections import Counter, OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Barrier, Event, Lock

import pytest
import requests
from conftest import finish_create_table
from helpers import wait_until
from store_root_fixture import registered_local_incarnation, store_root_proof


@pytest.mark.parametrize(
    ("stderr", "code"),
    [
        ('{"error":{"code":"FileNotFound","message":"private"}}', "FileNotFound"),
        ("private", "unclassified"),
        ('{"error":{"code":"bad/private"}}', "unclassified"),
    ],
)
def test_store_root_failure_preserves_only_the_status(monkeypatch, stderr, code):
    calls = []

    def fail(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(command, 1, stdout="private", stderr=stderr)

    monkeypatch.setattr(subprocess, "run", fail)
    with pytest.raises(AssertionError, match=f"exit=1 code={code}$") as failure:
        store_root_proof(["private"])
    assert "private" not in str(failure.value)
    assert calls == [["private"]]


def test_enrollment_waits_for_owner_registration(monkeypatch):
    from types import SimpleNamespace

    server = SimpleNamespace(metadata_admin_url="http://127.0.0.1")
    store = dict(
        store_id=2,
        node_id=2,
        live=True,
        reporter_incarnation=11,
        replica_root_incarnation=12,
        replica_root_public_key=[1] * 32,
    )
    replies = []

    def get(url, timeout):
        assert url == "http://127.0.0.1/metadata/v1/admin/snapshot"
        assert 0 < timeout <= 5
        identity, stores = replies.pop(0)
        return SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {
                "status": {"metadata_incarnation": identity},
                "stores": stores,
            },
        )

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    replies.extend(
        [
            ("a", []),
            ("a", [dict(store, reporter_incarnation=0)]),
            ("a", [dict(store, replica_root_incarnation=0)]),
            ("a", [dict(store, replica_root_public_key=[0] * 32)]),
            ("a", [store]),
        ]
    )
    assert registered_local_incarnation(server) == "a"
    assert not replies
    replies.extend([("a", []), ("b", [store])])
    with pytest.raises(AssertionError, match="incarnation changed"):
        registered_local_incarnation(server)
    replies.append(("a", [dict(store, node_id=3)]))
    with pytest.raises(AssertionError, match="unexpected owner"):
        registered_local_incarnation(server)
    with pytest.raises(AssertionError, match="did not advertise"):
        registered_local_incarnation(server, timeout_s=0)
    server.data_proc = SimpleNamespace(poll=lambda: 1)
    server.debug_logs = lambda: ""
    with pytest.raises(RuntimeError, match="server process exited"):
        registered_local_incarnation(server)


@pytest.mark.parametrize("elapsed", [0, 13])
def test_fixture_times_only_the_first_successful_root_enrollment(monkeypatch, elapsed):
    from conftest import StatefulAntflyServer

    server = StatefulAntflyServer.__new__(StatefulAntflyServer)
    server.root_enrollment_ns = None
    calls = []

    def enroll(owner):
        calls.append(owner)
        if len(calls) == 1:
            raise RuntimeError("owner unavailable")

    monkeypatch.delenv("ANTFLY_COMPARISON_PROGRESS", raising=False)
    monkeypatch.setattr("store_root_fixture.enroll_local_root", enroll)
    ticks = iter([10, 20, 20 + elapsed])
    monkeypatch.setattr(time, "monotonic_ns", lambda: next(ticks))
    with pytest.raises(RuntimeError, match="owner unavailable"):
        server.enroll_local_root()
    assert server.root_enrollment_ns is None
    server.enroll_local_root()
    assert server.root_enrollment_ns == elapsed
    server.enroll_local_root()
    assert calls == [server, server]


def pending_primary_rows(api, name, docs, deadline):
    # Large seed batches interleave key prefixes. Verify every
    # value through bounded primary scans, without consulting the index
    # under test. Check gaps and stale values by key below. Small rotations
    # keep their original point-read workload.
    if len(docs) < 1000:
        return docs
    remaining = docs.copy()
    prefixes = {}
    for key in docs:
        prefixes.setdefault(key[0], []).append(key)
    for keys in prefixes.values():
        lo, hi = min(keys), max(keys)
        inclusive = True
        while True:
            assert time.monotonic() < deadline, ("primary scan", len(remaining))
            started = time.monotonic()
            try:
                rows = api.scan_keys(
                    name,
                    {
                        "from": lo,
                        "to": hi,
                        "inclusive_from": inclusive,
                        "limit": 512,
                        "fields": ["at", "other"],
                    },
                )
            except requests.RequestException as exc:
                elapsed_ms = round((time.monotonic() - started) * 1000)
                exc.add_note(
                    f"pending primary scan elapsed_ms={elapsed_ms} "
                    f"remaining={len(remaining)} inclusive={inclusive}"
                )
                raise
            assert time.monotonic() < deadline, ("primary scan", len(remaining))
            if not rows:
                break
            for row in rows:
                key = row["_id"]
                assert (key >= lo if inclusive else key > lo) and key <= hi, key
                lo, inclusive = key, False
                if key in remaining and all(
                    row.get(field) == value for field, value in remaining[key].items()
                ):
                    del remaining[key]
            if lo == hi:
                break
    return remaining


def confirm_batch(api, name, docs, *, indexed, wait_for_index=True, on_ack=None):
    result = api.batch_write(
        name, inserts=docs, sync_level="full_index" if wait_for_index else "write"
    )
    assert result["status"] in ("committed", "committed_pending"), result
    assert result["inserted"] == len(docs) and not result.get("failure"), result
    if on_ack is not None:
        on_ack(result["status"])
    if result["status"] == "committed":
        return
    # A durable 202 cannot be retried. Check every affected primary before
    # allowing a subsequent rotation to overwrite it. Readers keep running.
    deadline = time.monotonic() + 60
    for key, expected in pending_primary_rows(api, name, docs, deadline).items():
        while True:
            try:
                row = api.lookup_key(name, key)
            except requests.HTTPError as exc:
                if exc.response is None or exc.response.status_code != 404:
                    raise
                row = None
            assert time.monotonic() < deadline, (key, row, expected)
            if row == expected:
                break
            time.sleep(0.02)
    if indexed and wait_for_index:
        while True:
            status = api.get_index(name, "counts")["status"]
            assert time.monotonic() < deadline and not status["repair_degraded"], status
            if (
                status["planner_lifecycle_ready"]
                and not status["replay_catch_up_required"]
                and status["replay_applied_sequence"]
                >= status["replay_target_sequence"]
            ):
                break
            time.sleep(0.02)


def test_pending_seed_preserves_scan_failure_without_resubmission():
    calls = []

    class Primary:
        def scan_keys(self, name, payload):
            calls.append(name)
            raise requests.HTTPError("primary scan timed out")

    with pytest.raises(requests.HTTPError) as error:
        pending_primary_rows(
            Primary(), "docs", {str(i): {} for i in range(1000)}, time.monotonic() + 10
        )
    assert calls == ["docs"]
    assert "remaining=1000" in error.value.__notes__[0]


def test_pending_seed_checks_every_row_with_gaps_and_short_pages():
    docs = {f"{i % 2}{i}": {"at": str(i), "other": "expected"} for i in range(1000)}

    class Primary:
        def scan_keys(self, name, payload):
            lo = payload["from"]
            return [
                dict(_id=k, at=v["at"], other="old" if k == "00" else v["other"])
                for k, v in sorted(docs.items())
                if (k >= lo if payload["inclusive_from"] else k > lo)
                and k <= payload["to"]
                and k != "11"
            ][:37]

    remaining = pending_primary_rows(Primary(), "docs", docs, time.monotonic() + 60)
    assert remaining == {k: docs[k] for k in ("00", "11")}
    assert len(docs) == 1000


def test_pending_rotation_observes_rows_and_replay_without_resubmitting():
    class Pending:
        writes = lookups = checks = 0

        def batch_write(self, name, *, inserts, sync_level):
            self.writes += 1
            return {"status": "committed_pending", "inserted": len(inserts)}

        def lookup_key(self, name, key):
            self.lookups += 1
            return {"at": "old" if self.lookups == 1 else key}

        def get_index(self, name, index):
            self.checks += 1
            return {
                "status": {
                    "planner_lifecycle_ready": True,
                    "repair_degraded": False,
                    "replay_catch_up_required": False,
                    "replay_applied_sequence": self.checks,
                    "replay_target_sequence": 2,
                }
            }

    api = Pending()
    seen = []
    confirm_batch(
        api,
        "docs",
        {"a": {"at": "a"}, "b": {"at": "b"}},
        indexed=True,
        on_ack=lambda status: seen.append((status, api.lookups, api.checks)),
    )
    assert seen == [("committed_pending", 0, 0)]
    assert (api.writes, api.lookups, api.checks) == (1, 3, 2)


def failure_category(response):
    """Only return known public error codes, including for non-JSON routes."""
    if response is None:
        return None
    body = response.content
    if not body or len(body) > 16384:
        return "unknown"
    plain = {
        b"write unavailable": "write_unavailable",
        b"storage read temporarily unavailable": "storage_read_unavailable",
        b"request deadline exceeded": "deadline_exceeded",
        b"statement participant unavailable": "participant_unavailable",
    }
    if body.strip() in plain:
        return plain[body.strip()]
    try:
        payload = json.loads(body)
    except (ValueError, RecursionError):
        return "unknown"
    # The single-query wrapper can return HTTP 200 with a failed child.
    # Never attribute another query's error to the measured statement.
    if isinstance(payload, dict) and "code" not in payload:
        children = payload.get("responses")
        if isinstance(children, list) and len(children) == 1:
            child = children[0]
            if isinstance(child, dict) and child.get("status") in (503, 504):
                payload = child
    code = payload.get("code") if isinstance(payload, dict) else None
    if code in (
        "query_timeout",
        "transaction_precommit_aborted",
        "transaction_precommit_read_unavailable",
        "transaction_outcome_unknown",
        "write_outcome_unknown",
        "index_rebuilding",
        "storage_read_temporarily_unavailable",
        "capacity_unavailable",
        "read_requires_primary",
        "standby_read_unavailable",
        "distributed_query_unavailable",
        "doc_identity_unavailable",
        "metric_not_ready",
        "metric_stale",
    ):
        return code
    return "unknown"


def scan_route(route, *, forced_native=False):
    # The exclusion in hourly_query disables the native temporal probe.
    # A scan_* decline can combine materialized and exact owner results.
    # Legacy servers may report the decline even on the forced path.
    if forced_native:
        return route == "scan"
    return isinstance(route, str) and (route == "scan" or route.startswith("scan_"))


def test_native_forced_scan_rejects_partial_temporal_folds():
    assert scan_route("scan", forced_native=True)
    for route in ("scan_stale_temporal_index", "scan_temporal_index_not_ready"):
        assert scan_route(route)
        assert not scan_route(route, forced_native=True)
    for route in (None, "materialized_temporal", "scanner"):
        assert not scan_route(route)
        assert not scan_route(route, forced_native=True)


def successful(outcome):
    return len(outcome) == 1 and (
        outcome[0] == "materialized_temporal" or scan_route(outcome[0])
    )


def hourly_query_result(body):
    # A single statement cannot be certified by the first of several
    # replies. Count a malformed envelope just like a failed request.
    children = body.get("responses", [body]) if isinstance(body, dict) else None
    if (
        not isinstance(children, list)
        or len(children) != 1
        or not isinstance(children[0], dict)
    ):
        return None, "query_invalid_response"
    result = children[0]
    status = result.get("status")
    if type(status) is not int or not 100 <= status <= 599:
        return None, "query_invalid_status"
    return result, None


def exact_hourly_total(result, expected):
    hits = result.get("hits")
    total = hits.get("total") if isinstance(hits, dict) else None
    return (
        isinstance(total, dict)
        and total.get("relation") == "exact"
        and type(total.get("value")) is int
        and total["value"] == expected
    )


def hourly_read_response(session, url, payload):
    """One request. Return a bounded failure key without inspecting server logs."""
    try:
        response = session.post(url, json=payload, timeout=180)
    except requests.Timeout:
        return None, ("http_timeout",)
    except requests.RequestException:
        return None, ("http_transport_error",)
    if response.status_code != 200:
        return None, (f"http_{response.status_code}", failure_category(response))
    try:
        body = response.json()
    except (ValueError, RecursionError):
        return None, ("query_invalid_response",)
    result, issue = hourly_query_result(body)
    if issue:
        return None, (issue,)
    status = result["status"]
    if status != 200:
        return None, (f"query_{status}", failure_category(response))
    return result, None


def sample_hourly_read(read, session, counts, routes, *, exact, compound, on_failure):
    # End the sample after response validation, before any log or disk I/O.
    diagnostics = {}
    started = time.monotonic_ns()
    outcome = read(session, diagnostics=diagnostics, writing=True, compound=compound)
    elapsed_ms = (time.monotonic_ns() - started + 999_999) // 1_000_000
    counts[outcome] += 1
    # Keep failures in their original reader slot. Only successful exact
    # scans can prove writer progress. The final gate checks every outcome.
    route = outcome[0] if successful(outcome) else "failed"
    category = (route, exact)
    if category not in routes:
        routes[category] = Counter()
    routes[category][elapsed_ms] += 1
    if route == "failed":
        on_failure(outcome, started, elapsed_ms)
    return started, elapsed_ms, outcome, diagnostics


def temporal_backfill_status(session, url):
    # A failed coverage check should keep its original outcome even if
    # status is unavailable. Never print arbitrary repair errors or rows.
    try:
        response = session.get(url, timeout=3)
        evidence = {"http": response.status_code}
        if response.status_code == 200:
            status = response.json().get("status", {})
            for key in (
                "planner_lifecycle_ready",
                "backfill_active",
                "catch_up_active",
                "replay_catch_up_required",
                "replay_applied_sequence",
                "replay_target_sequence",
                "index_repair_target_sequence",
                "index_repair_action_required",
                "repair_degraded",
                "repair_issue_count",
                "source_doc_count",
                "doc_count",
            ):
                value = status.get(key)
                if type(value) in (int, bool):
                    evidence[key] = value
            # Sequence totals can match while replacement publication is blocked.
            # Only extract fixed boolean fields, never the free-form repair reason.
            repair = status.get("repair")
            if isinstance(repair, dict):
                for key in ("action_required", "blocks_queryable", "blocks_complete"):
                    if type(repair.get(key)) is bool:
                        evidence["repair_" + key] = repair[key]
            milestones = status.get("milestones")
            if isinstance(milestones, dict):
                for key in ("queryable", "complete"):
                    entry = milestones.get(key)
                    if isinstance(entry, dict) and type(entry.get("reached")) is bool:
                        evidence[key + "_reached"] = entry["reached"]
        return evidence
    except (requests.RequestException, AttributeError, ValueError):
        return {"status_unavailable": True}


def test_temporal_backfill_status_limits_failure_fields():
    class Session:
        status_code = 200

        def get(self, url, timeout):
            assert timeout == 3
            if not url:
                raise requests.Timeout("private")
            return self

        def json(self):
            return {
                "status": {
                    "planner_lifecycle_ready": False,
                    "replay_target_sequence": 23,
                    "replay_applied_sequence": "private",
                    "index_repair_last_error": "private",
                    "backfill_active": True,
                    "repair": {"blocks_queryable": True, "reason": "private"},
                    "milestones": {
                        "queryable": {"reached": False, "blockers": ["private"]},
                        "complete": {"reached": "private"},
                    },
                }
            }

    assert temporal_backfill_status(Session(), "/index") == {
        "http": 200,
        "planner_lifecycle_ready": False,
        "replay_target_sequence": 23,
        "backfill_active": True,
        "repair_blocks_queryable": True,
        "queryable_reached": False,
    }
    assert temporal_backfill_status(Session(), "") == {"status_unavailable": True}


def report_hourly_read_failure(api, outcome):
    # Only the local fixture can supply evidence. A missing log or server
    # must not turn a counted HTTP failure into an exception in the reader.
    print(f"hourly request failed outcome={outcome}", flush=True)
    try:
        logs = api.debug_logs()[-65536:]
        print_admission_failure(logs)
        waits = admission_wait_counts(logs.splitlines())
        print(f"hourly recent_waits={dict(waits)}", flush=True)
        if outcome == ("http_timeout",):
            pending = {}
            for ident, phase, ordinal, ms in re.findall(
                r"(?m)^statement_phase id=(\d{1,39}) "
                r"phase=(acquire|pinned|execute|executed|scan|scanned|"
                r"release|released|reduced|failed) "
                r"shard=(\d{1,20}) elapsed_ms=(\d{1,20})\r?$",
                logs,
            ):
                if phase in {"released", "reduced", "scanned", "failed"}:
                    pending.pop(ident, None)
                else:
                    pending[ident] = (phase, ordinal, ms)
            print("hourly unfinished phases", list(pending.values())[-12:], flush=True)
        root = getattr(getattr(api, "_server", None), "root", None)
        if root is not None:
            free = shutil.disk_usage(root).free
            print(f"hourly free_bytes={free}", flush=True)
    except OSError:
        pass


@pytest.mark.parametrize(
    "failure, expected",
    [
        (requests.Timeout("private"), ("http_timeout",)),
        (requests.ConnectionError("private"), ("http_transport_error",)),
        ((503, b"private"), ("http_503", "unknown")),
        (
            (
                200,
                b'{"responses":[{"status":504,"code":"query_timeout",'
                b'"message":"private"}]}',
            ),
            ("query_504", "query_timeout"),
        ),
        ((200, b'{"status":"private"}'), ("query_invalid_status",)),
        ((200, b'{"status":200.0}'), ("query_invalid_status",)),
        ((200, b"private"), ("query_invalid_response",)),
        ((200, b'{"responses":[]}'), ("query_invalid_response",)),
        (
            (200, b'{"responses":[{"status":200},{"status":504}]}'),
            ("query_invalid_response",),
        ),
    ],
)
def test_hourly_read_slot_counts_failure_then_success(
    monkeypatch, capsys, failure, expected
):
    class Fixture:
        calls = logs = now = 0

        def post(self, url, *, json, timeout):
            assert timeout == 180
            self.calls += 1
            self.now += 1_000_001
            item = failure if self.calls == 1 else (200, b'{"status":200}')
            if isinstance(item, Exception):
                raise item
            response = requests.Response()
            response.status_code, response._content = item
            return response

        def debug_logs(self):
            self.logs += 1
            self.now += 9_000_000_000
            return (
                "statement_phase id=1 phase=acquire shard=0 elapsed_ms=10\n"
                "statement_phase id=2 phase=private shard=0 elapsed_ms=11\n"
                "data raft apply wait timed out group_id=1 err=private\n"
            )

    def read(session, *, diagnostics, writing, compound):
        assert writing and compound
        result, error = hourly_read_response(session, "/query", {})
        if error:
            return error
        assert result == {"status": 200}
        return ("scan",)

    fixture = Fixture()
    monkeypatch.setattr(time, "monotonic_ns", lambda: fixture.now)
    counts, routes = Counter(), {}

    def on_failure(outcome, started, elapsed_ms):
        assert started == 0 and elapsed_ms == 2
        assert counts[outcome] == routes["failed", True][elapsed_ms] == 1
        report_hourly_read_failure(fixture, outcome)

    for wanted in (expected, ("scan",)):
        _, elapsed, outcome, _ = sample_hourly_read(
            read,
            fixture,
            counts,
            routes,
            exact=True,
            compound=True,
            on_failure=on_failure,
        )
        assert outcome == wanted and elapsed == 2
    assert (fixture.calls, fixture.logs) == (2, 1)
    assert counts == {expected: 1, ("scan",): 1}
    assert not all(map(successful, counts))
    assert routes == {("failed", True): {2: 1}, ("scan", True): {2: 1}}
    output = capsys.readouterr().out
    assert "private" not in output and "apply_timeout" in output
    if expected == ("http_timeout",):
        assert "acquire" in output


def test_hourly_read_failure_allows_missing_log(capsys):
    class Missing:
        def debug_logs(self):
            raise FileNotFoundError("private")

    report_hourly_read_failure(Missing(), ("http_timeout",))
    output = capsys.readouterr().out
    assert "http_timeout" in output and "private" not in output


def activation_observation(response, shards, *, mode="published"):
    """Return the readiness result and the participant set for a fixed topology."""
    if response.status_code == 503:
        return "http_503", None
    assert response.status_code == 200, ("activation HTTP error", response.status_code)
    result, issue = hourly_query_result(response.json())
    assert issue is None, ("activation query error", issue)
    if result["status"] == 503:
        return "query_503", None
    assert result["status"] == 200, ("activation query error", result["status"])
    instant = result.get("profile", {}).get("statement_read_time")
    if instant is None:
        return "legacy", None
    statement_read_time(result, shards, mode)
    return "active", frozenset(row["group_id"] for row in result["shard_reads"])


def statement_read_time(result, shards, mode, *, minimum=0):
    """Require a logical instant and the physical proof for every routed range."""
    instant = result.get("profile", {}).get("statement_read_time")
    assert valid_instant(instant)
    token = result.get("revision_token")
    assert isinstance(token, str) and token.startswith("rev3_") and token[5:]
    issue = shard_proof_error(result.get("shard_reads"), shards, mode)
    assert issue is None, issue
    assert int(instant) >= minimum, "statement below requested floor"
    return int(instant)


def activated_read(response, shards, *, mode=None):
    return activation_observation(response, shards, mode=mode)[0]


def fresh_roster(response, shards, *, mode="published"):
    # finish_create_table already handles a 202. Retrying the first query
    # after a completed CREATE would conceal an availability failure.
    state, groups = activation_observation(response, shards, mode=mode)
    assert state == "active", state
    return groups


def test_pending_create_waits_for_statement_readiness():
    class Fixture:
        def __init__(self):
            self._created_tables = set()
            self.reads = 0

        def _check(self, response):
            return response.json()

        def _request(self, method, path):
            assert (method, path) == ("GET", "/tables/events")
            self.reads += 1
            return response(
                200, name="events", table_id="8", statement_ready=self.reads == 2
            )

    def response(code, **fields):
        result = requests.Response()
        result.status_code = code
        result._content = json.dumps(fields).encode()
        return result

    api = Fixture()
    result = finish_create_table(
        api, "events", response(202, status="committed_visibility_pending")
    )
    assert api.reads == 2 and result["statement_ready"] is True


def test_activation_requires_a_complete_statement():
    class Probe:
        status_code = 200
        result = {"status": 200}

        def json(self):
            return {"responses": [self.result]}

    probe = Probe()
    assert activated_read(probe, 2) == "legacy"
    with pytest.raises(AssertionError, match="legacy"):
        fresh_roster(probe, 2)
    probe.status_code = 404
    with pytest.raises(AssertionError, match="activation HTTP"):
        fresh_roster(probe, 2)
    probe.status_code = 503
    assert activated_read(probe, 2) == "http_503"
    with pytest.raises(AssertionError, match="http_503"):
        fresh_roster(probe, 2)
    probe.status_code = 500
    with pytest.raises(AssertionError, match="activation HTTP"):
        activated_read(probe, 2)
    probe.status_code = 200
    probe.result["status"] = 503
    assert activated_read(probe, 2) == "query_503"
    with pytest.raises(AssertionError, match="query_503"):
        fresh_roster(probe, 2)
    probe.result["status"] = 500
    with pytest.raises(AssertionError, match="activation query"):
        activated_read(probe, 2)
    probe.result.update(
        status=200,
        profile={"statement_read_time": "103"},
        revision_token="rev3_example",
        shard_reads=[{"group_id": 1}, {"group_id": 1}],
    )
    with pytest.raises(AssertionError):
        activated_read(probe, 2)
    probe.result["shard_reads"][1]["group_id"] = 2
    # A complete roster alone does not prove that any shard pinned a read.
    with pytest.raises(AssertionError, match="invalid_shard_proof"):
        fresh_roster(probe, 2)
    for row in probe.result["shard_reads"]:
        row.update(
            consistency=dict(mode="published", read_revision=1),
            freshness=dict(caught_up=True, target_revision=1),
        )
    roster = fresh_roster(probe, 2)
    assert roster == {1, 2}
    # A single replicated range still needs a routed statement proof.
    single = dict(probe.result, shard_reads=probe.result["shard_reads"][:1])
    assert statement_read_time(single, 1, "published", minimum=103) == 103
    with pytest.raises(AssertionError, match="below requested floor"):
        statement_read_time(single, 1, "published", minimum=104)
    with pytest.raises(AssertionError, match="missing_shard_proof"):
        statement_read_time(dict(single, shard_reads=[]), 1, "published")
    with pytest.raises(AssertionError):
        statement_read_time(dict(single, revision_token="rev2_legacy"), 1, "published")
    rows = probe.result["shard_reads"][::-1]
    rows[0]["freshness"]["target_revision"] = 2
    with pytest.raises(AssertionError, match="invalid_shard_proof"):
        fresh_roster(probe, 2)
    # A published view may lag if its freshness identifies the gap.
    rows[0]["freshness"]["caught_up"] = False
    assert fresh_roster(probe, 2) == roster
    rows[0]["consistency"]["mode"] = "at_least"
    with pytest.raises(AssertionError, match="invalid_shard_proof"):
        activated_read(probe, 2)
    rows[1]["consistency"]["mode"] = "at_least"
    with pytest.raises(AssertionError, match="invalid_shard_proof"):
        fresh_roster(probe, 2)
    assert fresh_roster(probe, 2, mode="at_least") == roster
    for row in rows:
        row["consistency"]["mode"] = "published"
    assert shard_proof_error(rows, 2, "published", expected_groups=roster) is None
    rows[0]["group_id"] = 3
    assert (
        shard_proof_error(rows, 2, "published", expected_groups=roster)
        == "unexpected_shard_cover"
    )


def retirement_counts(events):
    commits = {key for key, event in events if event == "commit"}
    aborted = {key for key, event in events if event == "abort"}
    assert commits.isdisjoint(aborted), "contradictory terminal decisions"
    retired = {key for key, event in events if event == "retire"}
    return len(commits), len(commits - retired)


def test_retirement_requires_matching_final_ack():
    events = [("a", "commit"), ("a", "seal"), ("b", "retire"), ("b", "retire")]
    assert retirement_counts(events) == (1, 1)
    assert retirement_counts(events + [("a", "retire")]) == (1, 0)
    with pytest.raises(AssertionError, match="contradictory terminal"):
        retirement_counts(events + [("a", "retire"), ("a", "abort")])


def cluster_terminal_events(paths):
    """Deduplicate replica observations, preserving contradictory decisions."""
    events = set()
    for path in paths:
        if path.exists():
            events.update(
                re.findall(
                    rb"statement_terminal id=([a-f0-9]{32}) event=(commit|abort|retire)",
                    path.read_bytes(),
                )
            )
    commits = {key for key, phase in events if phase == b"commit"}
    aborts = {key for key, phase in events if phase == b"abort"}
    assert commits.isdisjoint(aborts), events
    return events


def require_retirement(api, expected):
    # Read the local qualification log incrementally. debug_logs() only
    # returns its tail, so long ingestion runs could otherwise lose commits.
    pattern = re.compile(
        rb"statement_terminal id=([a-f0-9]{32}) event=(commit|abort|retire)"
    )
    deadline = time.monotonic() + 90
    events = set()
    remaining = b""
    with api._server.data_log_path.open("rb") as stream:
        while True:
            lines = (remaining + stream.read()).split(b"\n")
            remaining = lines.pop()
            for line in lines:
                if match := pattern.search(line):
                    events.add((match[1], match[2].decode("ascii")))
            count, pending = retirement_counts(events)
            if count == expected and not pending:
                print(f"hourly retired={count} pending=0", flush=True)
                return count
            if count > expected or time.monotonic() >= deadline:
                pytest.fail(f"expected={expected} commits={count} pending={pending}")
            time.sleep(0.25)


def measured_log_records(path, start, end):
    # Seeding is often much slower than replacement. Bound the scan to
    # complete lines appended during the measured window. Never retain raw
    # log data or count a partial record crossing either boundary.
    with path.open("rb") as stream:
        stream.seek(start)
        if start:
            stream.seek(start - 1)
            skipping = stream.read(1) != b"\n"
        else:
            skipping = False
        while stream.tell() < end:
            line = stream.readline(min(8192, end - stream.tell()))
            if not line:
                break
            if not line.endswith(b"\n"):
                skipping = True
                continue
            if not skipping:
                yield line
            skipping = False


def measured_log_lines(path, start, end):
    for line in measured_log_records(path, start, end):
        yield line.decode(errors="replace")


def test_rotation_log_preserves_early_readers_and_excludes_seed_and_retirement(
    tmp_path,
):
    path = tmp_path / "db.log"
    seed = b"seed\nincomplete"
    first = seed + b"-reader\nreader-1\nreader-2\n"
    end = first + b"write\ncut"
    path.write_bytes(end + b"-write\nretirement\n")
    assert list(measured_log_lines(path, len(seed), len(end))) == [
        "reader-1\n",
        "reader-2\n",
        "write\n",
    ]
    assert list(measured_log_lines(path, len(first), len(end))) == ["write\n"]


def phased_lines(lines, boundaries):
    # Boundaries are byte offsets in the disposable process log. Attribute
    # split lines to their start, never to the next workload phase.
    offset = 0
    phases = iter(boundaries)
    phase = "activation"
    next_boundary = next(phases, None)
    for line in lines:
        while next_boundary and offset >= next_boundary[0]:
            phase = next_boundary[1]
            next_boundary = next(phases, None)
        offset += len(line)
        yield phase, line


def statement_failures(lines, boundaries):
    failures = Counter()
    for phase, line in phased_lines(lines, boundaries):
        match = re.search(rb"statement_failure phase=(\w+) cause=(\w+)$", line)
        if match:
            failures[phase, *[value.decode("ascii") for value in match.groups()]] += 1
    return dict(failures)


def failure_window(path, start):
    # Other readers can overlap. These are candidates for correlation,
    # never proof that an error belongs to the failing HTTP request.
    try:
        with path.open("rb") as stream:
            end = os.fstat(stream.fileno())
            if (start.st_dev, start.st_ino) != (end.st_dev, end.st_ino):
                return None
            if end.st_size < start.st_size:
                return None
            if start.st_size:
                stream.seek(start.st_size - 1)
                if stream.read(1) != b"\n":
                    # A log write may already have started before the request.
                    stream.readline(end.st_size - start.st_size)

            def complete_lines():
                while stream.tell() < end.st_size:
                    line = stream.readline(end.st_size - stream.tell())
                    if not line or not line.endswith(b"\n"):
                        break
                    yield line

            return statement_failures(complete_lines(), [(0, "overlap")])
    except OSError:
        return None


def test_failure_window_excludes_setup_and_partial_records(tmp_path):
    path = tmp_path / "data.log"
    probe = b"statement_failure phase=fence cause=TopologyChanged\n"
    path.write_bytes(probe + b"partial ")
    start = path.stat()
    with path.open("ab") as stream:
        stream.write(probe * 3 + probe.rstrip())
    assert failure_window(path, start) == {("overlap", "fence", "TopologyChanged"): 2}
    path.write_bytes(b"")
    assert failure_window(path, start) is None
    path.unlink()
    assert failure_window(path, start) is None


def test_statement_failures_exclude_query_text():
    probe = b"\xff statement_failure phase=fence cause=TopologyChanged\n"
    seed = b"statement_failure phase=delivery cause=NotLeader\n"
    assert statement_failures(
        [
            probe,
            seed,
            probe,
            b"statement_failure phase=fence cause=ReadUnavailable table=private",
            b"statement_failure phase=fence",
        ],
        [(len(probe), "seed"), (len(probe + seed), "rotation")],
    ) == {
        ("activation", "fence", "TopologyChanged"): 1,
        ("seed", "delivery", "NotLeader"): 1,
        ("rotation", "fence", "TopologyChanged"): 1,
    }


def print_admission_failure(logs):
    admission = re.findall(
        r"statement admission expired err=\w+ local=\w+ shards=\d+ "
        r"attempts=\d+ busy_captures=\d+ (?:window_retries=\d+ )?"
        r"(?:projection_retries=\d+ )?elapsed_ms=\d+ queued_polls=\d+ shared=\w+ offers=\d+"
        r"(?: phase=\w+ group=\d+ last_busy_group=\d+ busy_by_phase=[{0-9, }]+"
        r"(?:failed_by_phase=\{[0-9, ]*\}(?: installing=\d+)?)?"
        r"(?: capture_failures=[{0-9, }]+alignment_repins=\d+)?"
        r"(?: interval_repins=\d+)?"
        r"(?: fence_misses=\d+ unavailable=\d+)?"
        r"(?: *waiting_group=\d+ lower=\d+ upper=\d+ lag=\d+)?)?",
        logs,
    )
    if admission:
        print(admission[-1], flush=True)


@contextmanager
def query_failure_diagnostics(path, table):
    """Report only complete, new diagnostics from the listener that handled a read."""
    try:
        start = path.stat() if path is not None else None
    except OSError:
        start = None
    try:
        yield
    except Exception:
        if start is not None:
            try:
                _report_query_failure(path, start, table)
            except OSError:
                # Missing or rotated logs must never replace the query failure.
                pass
        raise


def _report_query_failure(path, start, table):
    with path.open("rb") as stream:
        end = os.fstat(stream.fileno())
        if not os.path.samestat(start, end) or end.st_size <= start.st_size:
            return
        offset = max(start.st_size, end.st_size - 65536)
        stream.seek(max(0, offset - 1))
        tail = stream.read(end.st_size - stream.tell())
    if offset:
        # Include the byte before the window so a setup or truncated line
        # cannot be attributed to this call.
        tail = tail.partition(b"\n")[2]
    logs = tail.rpartition(b"\n")[0].decode(errors="replace")
    print_admission_failure(logs)
    # Other requests can overlap this read. Keep only the Zig error name
    # for the same table, never a table name, request body or response.
    matches = re.findall(
        r"public table query (read|execution) failed table="
        + re.escape(table)
        + r" err=(?:error\.)?([A-Z][A-Za-z0-9_]{0,79})(?: attempt=\d+)?\r?$",
        logs,
        re.MULTILINE,
    )
    if matches:
        phase, cause = matches[-1]
        print(f"listener query {phase} err={cause}", flush=True)


@pytest.mark.parametrize(
    "case", ["failed", "rotated", "truncated", "partial", "success"]
)
def test_query_diagnostics_require_new_complete_lines(tmp_path, capsys, case):
    path = tmp_path / "listener.log"
    prefix = b"error: public table query execution failed table=private.name err=error."
    event = prefix + b"IndexRebuilding\n"
    path.write_bytes(prefix + b"Stale\n" + prefix)

    def check():
        with query_failure_diagnostics(path, "private.name"):
            if case == "rotated":
                path.rename(tmp_path / "old")
            with path.open("ab") as stream:
                stream.write(b"Partial\n")
                if case != "partial":
                    stream.write(event)
                if case == "truncated":
                    stream.write(b"x" * 65536 + b"\n")
                stream.write(event.replace(b"private.name", b"private-name"))
                stream.write(prefix + b"Unexpected payload=excluded\n")
                stream.write(prefix + b"Unterminated")
            if case != "success":
                raise requests.Timeout

    if case == "success":
        check()
    else:
        with pytest.raises(requests.Timeout):
            check()
    assert capsys.readouterr().out == (
        "listener query execution err=IndexRebuilding\n" if case == "failed" else ""
    )


def test_admission_diagnostic_preserves_only_known_fields(capsys):
    for extra in (
        "",
        "failed_by_phase={ 0, 2 } installing=1 capture_failures={ 1, 4 } alignment_repins=3 ",
        "failed_by_phase={ 0, 2 } capture_failures={ 1, 4 } "
        "alignment_repins=3 interval_repins=7 fence_misses=8 unavailable=8 ",
    ):
        line = (
            "statement admission expired err=Timeout local=false shards=64 "
            "attempts=2 busy_captures=0 window_retries=0 projection_retries=0 "
            "elapsed_ms=5000 queued_polls=0 shared=false offers=0 phase=admit "
            f"group=3 last_busy_group=0 busy_by_phase={{ 0, 0 }} {extra}"
            "waiting_group=0 lower=0 upper=0 lag=0"
        )
        for diagnostic in (line, line.replace("projection_retries=0 ", "")):
            print_admission_failure("warning: " + diagnostic + " payload=excluded")
            assert capsys.readouterr().out.strip() == diagnostic


def allocated_kib(root):
    # Checkpoints unlink files during enumeration. A file removed before
    # stat no longer belongs in this sample. Surface all other I/O errors.
    def onerror(error):
        if not isinstance(error, FileNotFoundError):
            raise error

    root.stat()
    seen = set()
    blocks = 0
    for directory, _, files in os.walk(root, onerror=onerror):
        for name in files:
            try:
                stat = os.lstat(os.path.join(directory, name))
            except FileNotFoundError:
                continue
            identity = (stat.st_dev, stat.st_ino)
            if identity not in seen:
                seen.add(identity)
                blocks += stat.st_blocks
    return (blocks + 1) // 2


def test_hourly_allocated_kib(tmp_path):
    path = tmp_path / "payload"
    path.write_bytes(b"x" * 65536)
    os.link(path, tmp_path / "alias")
    assert allocated_kib(tmp_path) == (path.stat().st_blocks + 1) // 2
    with pytest.raises(FileNotFoundError):
        allocated_kib(tmp_path / "missing")


def storage_charges_kib(lines):
    # Match only fixed memory families, never arbitrary labels or sample data.
    pattern = re.compile(
        r"antfly_(resource_host_memory_used_bytes|lsm_(?:mutable|immutable|retired_immutable)_bytes"
        r'|resource_used_bytes\{slice="[a-z0-9_.]+"\}|lsm_cache_kind_used_bytes\{kind="[a-z0-9_.]+"\}) (\d+)'
    )
    charges = {}
    for line in lines:
        if match := pattern.fullmatch(line):
            if int(match[2]) or match[1] == "resource_host_memory_used_bytes":
                charges[match[1]] = (int(match[2]) + 1023) // 1024
    return charges


def test_storage_charges_exclude_other_metrics_and_labels():
    assert storage_charges_kib(
        [
            "antfly_resource_host_memory_used_bytes 0",
            'antfly_resource_used_bytes{slice="text_merge.buffers"} 1025',
            'antfly_lsm_cache_kind_used_bytes{kind="run_table_block"} 1024',
            "antfly_lsm_mutable_bytes 2048",
            "antfly_lsm_immutable_bytes 0",
            'antfly_resource_used_bytes{table="docs"} 42',
            "antfly_resource_host_memory_limit_bytes 4096",
        ]
    ) == {
        "resource_host_memory_used_bytes": 0,
        'resource_used_bytes{slice="text_merge.buffers"}': 2,
        'lsm_cache_kind_used_bytes{kind="run_table_block"}': 1,
        "lsm_mutable_bytes": 2,
    }


def hourly_resources(server, batch):
    # Measure only the two local fixture processes. RSS includes mapped pages
    # and code. Allocated disk blocks exclude sparse holes and test logs.
    def rss(proc):
        assert proc.poll() is None
        args = ["ps", "-o", "rss=", "-p", str(proc.pid)]
        return int(subprocess.check_output(args, timeout=10))

    metadata = server.root / "metadata-replicas"
    data = server.replica_root
    wal = metadata / "metadata-apply-store" / "wal"
    usage = {
        "metadata_rss": rss(server.metadata_proc),
        "data_rss": rss(server.data_proc),
        "metadata_disk": allocated_kib(metadata),
        "data_disk": allocated_kib(data),
        "metadata_wal": allocated_kib(wal),
    }
    print(f"hourly sample_kib batch={batch} {usage}", flush=True)
    # Opt in for diagnosis only. Scraping storage metrics can affect latency.
    if os.getenv("ANTFLY_HOURLY_MEMORY_TRACE") == "1" and (
        not isinstance(batch, int) or batch % 50 == 0
    ):
        with requests.get(
            server.health_url + "/metrics", timeout=3, allow_redirects=False
        ) as response:
            response.raise_for_status()
            charges = storage_charges_kib(response.text.splitlines())
            assert charges, "Missing storage resource gauges"
            print(f"hourly charges_kib batch={batch} {charges}", flush=True)
    # Report host pressure separately from the fixture's resource limits.
    # A load average alone cannot attribute latency to the database.
    if hasattr(os, "getloadavg"):
        print(
            f"hourly host batch={batch} load1={os.getloadavg()[0]:.2f} cpus={os.cpu_count()} "
            f"free_bytes={shutil.disk_usage(server.root).free}"
        )
    return usage


def check_hourly_resources(samples):
    # Qualification limits for this fixed-size overwrite workload, independent
    # of the number of rotations. Require evidence of an actual WAL checkpoint.
    peaks = {key: max(row[key] for row in samples) for key in samples[0]}
    drops = sum(
        after["metadata_wal"] < before["metadata_wal"]
        for before, after in zip(samples, samples[1:])
    )
    # Combine co-sampled processes. Independent peaks may be minutes apart.
    for resource in ("rss", "disk"):
        peaks[f"combined_{resource}"] = max(
            row[f"metadata_{resource}"] + row[f"data_{resource}"] for row in samples
        )
    print(f"hourly peak_kib={peaks} wal_drops={drops}", flush=True)
    assert peaks["combined_rss"] <= 3072 * 1024, peaks
    assert peaks["combined_disk"] <= 1024 * 1024, peaks
    assert peaks["metadata_wal"] <= 64 * 1024, peaks
    assert drops > 0, peaks


def test_hourly_resource_limits_require_checkpoint_and_bound_each_sample():
    first = dict(
        metadata_rss=2048 * 1024,
        data_rss=1024 * 1024,
        metadata_disk=256 * 1024,
        data_disk=768 * 1024,
        metadata_wal=64 * 1024,
    )
    last = dict(first, metadata_rss=1024 * 1024, data_rss=2048 * 1024, metadata_wal=1)
    check_hourly_resources([first, last])
    with pytest.raises(AssertionError):
        check_hourly_resources([first, first])
    for key in first:
        with pytest.raises(AssertionError):
            check_hourly_resources([{**first, key: first[key] + 1}, last])


def valid_instant(instant):
    return (
        isinstance(instant, str)
        and instant.isascii()
        and instant.isdecimal()
        and len(instant) <= 39
        and 0 < int(instant) < 2**128 - 1
    )


def shard_proof_error(
    observations, shards, mode, *, quiet=False, minimum=None, expected_groups=None
):
    if not isinstance(observations, list) or shards <= 0 or len(observations) != shards:
        return "missing_shard_proof"
    groups = set()
    for item in observations:
        group = item.get("group_id") if isinstance(item, dict) else None
        if type(group) is not int or not 0 < group < 2**64 or group in groups:
            return "missing_shard_proof"
        groups.add(group)
        observed = item.get("consistency") or {}
        freshness = item.get("freshness") or {}
        if not isinstance(observed, dict) or not isinstance(freshness, dict):
            return "invalid_shard_proof"
        # Some probes can follow either a published read or a carried
        # minimum. All participating owners must report the same mode.
        if mode is None:
            mode = observed.get("mode")
            if mode not in ("published", "at_least"):
                return "invalid_shard_proof"
        read = observed.get("read_revision")
        target = freshness.get("target_revision")
        if (
            observed.get("mode") != mode
            or type(read) is not int
            or type(target) is not int
            or not 0 <= read <= target < 2**64
            or freshness.get("caught_up") is not (read == target)
            or (quiet and read != target)
            or (minimum is not None and (group not in minimum or read < minimum[group]))
        ):
            return "invalid_shard_proof"
    if expected_groups is not None and groups != expected_groups:
        return "unexpected_shard_cover"
    return None


def hourly_buckets(result, key):
    groups = result.get("aggregations")
    group = groups.get(key) if isinstance(groups, dict) else None
    return group.get("buckets") if isinstance(group, dict) else None


def histogram_errors(key, buckets, expected):
    if not isinstance(buckets, list):
        yield f"{key}_invalid_buckets"
        return
    observed = {}
    mass = 0
    for bucket in buckets:
        if (
            not isinstance(bucket, dict)
            or type(bucket.get("key")) not in (str, int)
            or type(bucket.get("doc_count")) is not int
            or bucket["doc_count"] < 0
        ):
            yield f"{key}_invalid_bucket"
            return
        mass += bucket["doc_count"]
        observed[bucket["key"]] = bucket["doc_count"]
    if mass != sum(expected.values()):
        yield f"{key}_wrong_mass"
    if len(buckets) != len(expected) or observed != expected:
        yield f"{key}_mixed_bins"


def nearest_rank(samples, percentile):
    """Return the requested rank in the units of the original histogram."""
    assert 1 <= percentile <= 100
    remaining = (sum(samples.values()) * percentile + 99) // 100
    for value, count in sorted(samples.items()):
        remaining -= count
        if remaining <= 0:
            return value
    raise AssertionError("no completed requests")


def percentile_99_ms(samples):
    return nearest_rank(samples, 99)


def slow_storage_turns(lines):
    """Only slow completions are traced. Never treat this as a latency CDF."""
    raw = re.compile(
        r"warning: ordered projection completion group=\d+ index=\d+ elapsed_ms=(\d+)"
    )
    native = re.compile(
        r"warning: ordered storage completion group=\d+ index=\d+ "
        r"phase=\w+ elapsed_ms=(\d+) result=\w+ end_ns=\d+"
    )
    counts, maxima = Counter(), Counter()
    for line in lines:
        line = line.rstrip("\r\n")
        for label, pattern in (("projection", raw), ("native", native)):
            if match := pattern.fullmatch(line):
                counts[label] += 1
                maxima[label] = max(maxima[label], int(match[1]))
                break
    return {key: (count, maxima[key]) for key, count in counts.items()}


def test_slow_storage_turns_separate_projection_and_native():
    raw = "warning: ordered projection completion group=31 index=11 elapsed_ms="
    native = "warning: ordered storage completion group=31 index=11 phase=commit "
    assert slow_storage_turns(
        [
            raw + "106\n",
            raw + "501",
            native + "elapsed_ms=701 result=ok end_ns=509",
            native + "elapsed_ms=812",
            raw + "393" + native,
        ]
    ) == {"projection": (2, 501), "native": (1, 701)}


def test_delivery_diagnostics_keep_ambiguity_separate_from_deadlines():
    prefix = "warning: transaction resolution failed group_id=17 err="
    assert admission_wait_counts(
        [
            prefix + "CatalogRoutingSnapshotTimeout mapped=DeadlineExceeded\r\n",
            prefix + "Timeout mapped=DeadlineExceeded",
            prefix + "RaftBatchWriteOutcomeUnknown mapped=RaftBatchWriteOutcomeUnknown",
            prefix + "PrivateFailure mapped=Internal",
            prefix + "Timeout mapped=DeadlineExceeded body=private",
            prefix + "Other mapped=PrivateFailure",
        ]
    ) == {
        "resolution_CatalogRoutingSnapshotTimeout": 1,
        "resolution_Timeout": 1,
        "resolution_outcome_unknown": 1,
        "resolution_unclassified": 1,
    }


def test_resolution_diagnostics_accept_only_complete_known_context():
    prefix = "warning: transaction resolution failed group_id=17 "
    timeout = "err=Timeout mapped=DeadlineExceeded"
    assert admission_wait_counts(
        [
            prefix + "sync_level=write status=committed " + timeout,
            prefix + "sync_level=full_index status=committed " + timeout + "\r\n",
            prefix + "sync_level=write status=aborted err=Unknown mapped=Internal",
            prefix + "sync_level=write " + timeout,
            prefix + "status=committed " + timeout,
            prefix + "sync_level=private status=committed " + timeout,
            prefix + "sync_level=write status=private " + timeout,
            prefix + "sync_level=write status=committed " + timeout + " body=private",
        ]
    ) == {"resolution_Timeout": 2, "resolution_unclassified": 1}


def test_recovery_trace_counts_only_known_stages():
    assert admission_wait_counts(
        [
            "statement_recovery phase=aborted stage=driver_busy error=ReadUnavailable",
            "statement_recovery phase=committed stage=destination error=ReadUnavailable",
            "statement_recovery phase=committed stage=read_resolve error=ReadUnavailable",
            "statement_recovery phase=aborted stage=read_retire error=ReadUnavailable",
            "statement_recovery phase=committed stage=read_purge error=ReadUnavailable",
            "statement_recovery phase=aborted stage=read_private error=ReadUnavailable",
            "statement_recovery phase=aborted stage=driver_busy error=NotLeader",
            "statement_recovery phase=committed stage=private error=ReadUnavailable",
            "statement_recovery phase=committed stage=resolve error=ReadUnavailable extra",
        ]
    ) == {
        "recovery_stage_driver_busy": 1,
        "recovery_stage_destination": 1,
        "recovery_stage_read_resolve": 1,
        "recovery_stage_read_retire": 1,
        "recovery_stage_read_purge": 1,
    }


RECOVERY_STAGE = (
    r"stage=(hint|initial_proof|route|descriptor|binding|continuation|driver_busy|"
    r"completed_prefix|leader_term|coordinator|participant|read_resolve|read_retire|read_purge|"
    r"destination|resolve|seal|retire|purge|abort)"
)


def recovery_evidence(lines):
    """Bounded stage totals for local jobs. Timings may overlap across workers."""
    counts = {}
    for line in lines:
        if not line.startswith("statement_recovery_work "):
            continue
        sample = re.fullmatch(
            r"statement_recovery_work phase=(?:begun|prepared|committed|aborted) "
            + RECOVERY_STAGE
            + r" queue_ns=([0-9]{1,20}) execution_ns=([0-9]{1,20})",
            line.rstrip("\r\n"),
        )
        if not sample:
            continue
        queue, execution = int(sample[2]), int(sample[3])
        if max(queue, execution) >= 2**64:
            continue
        row = counts.setdefault(sample[1], Counter())
        row["jobs"] += 1
        row["queue_ns"] += queue
        row["execution_ns"] += execution
        row["max_queue_ns"] = max(row["max_queue_ns"], queue)
        row["max_execution_ns"] = max(row["max_execution_ns"], execution)
    return counts


def test_recovery_evidence():
    case = "statement_recovery_work phase=committed stage=resolve queue_ns=19 execution_ns=21"
    assert recovery_evidence(
        [
            case,
            case.replace("19", "7") + "\r\n",
            case + " data=private",
            case.replace("resolve", "private"),
            case.replace("committed", "private"),
            case.replace("19", str(2**64)),
            case.replace("21", "-1"),
        ]
    ) == {
        "resolve": dict(
            jobs=2, queue_ns=26, execution_ns=42, max_queue_ns=19, max_execution_ns=21
        )
    }


def test_admission_waits_validate_owner_to_handler_errors():
    owner = "statement discovery owner group=7 deadline=200 drain=false err=NotLeader"
    handler = "statement installation deferred group=7 deadline=200 err=NotLeader"
    assert not admission_wait_counts([owner, handler])["callback_error"]
    changed = handler.replace("NotLeader", "InvalidRelationalPredicate")
    sibling = changed.replace("group=7", "group=8")
    assert not admission_wait_counts([owner, sibling, handler])["callback_error"]
    assert not admission_wait_counts([owner, changed.replace("=200", "=201")])[
        "callback_error"
    ]
    assert admission_wait_counts([owner, sibling, changed])["callback_error"] == 1


def admission_wait_counts(lines):
    """Keep only bounded categories from the local fixture after timing."""
    counts = Counter()
    # Synchronous owner inspection and its receiver use the same local
    # deadline. Compare only matching trace pairs, even across interleaved
    # requests. Raw error ids are local to a runtime and can silently alias.
    inspections = {}
    for line in lines:
        if (
            "statement discovery owner " in line
            or "statement installation deferred " in line
        ):
            callback = re.search(
                r"statement (discovery owner|installation deferred) group=(\d{1,20}) "
                r"deadline=(\d{1,20}) (?:drain=(?:true|false) )?err=(\w{1,96})\s*$",
                line,
            )
            if callback:
                key = callback[2], callback[3]
                if callback[1] == "discovery owner":
                    if len(inspections) >= 128:
                        inspections.pop(next(iter(inspections)))
                    inspections[key] = callback[4]
                elif inspections.pop(key, callback[4]) != callback[4]:
                    counts["callback_error"] += 1
        apply = "data apply backlog " in line
        if apply or "data read-index backlog " in line:
            prefix = "apply_" if apply else ""
            progress = re.search(r" progress=(idle|running|ready)\b", line)
            if progress:
                counts[prefix + "worker_" + progress[1]] += 1
            if " capacity=false " in line:
                counts[prefix + "pool_full"] += 1
            if " persistence=none " not in line:
                counts[prefix + "persisting"] += 1
        if "data raft apply wait timed out " in line:
            counts["apply_timeout"] += 1
        if "data raft local apply " in line:
            if " budget_ms=0 " in line:
                counts["apply_budget_below_ms"] += 1
            if " backlog_available=false" in line:
                counts["apply_backlog_unavailable"] += 1
        # Resolution warnings may have a logger prefix. Count only known
        # categories, never a group ID, transaction identifier or raw payload.
        if "transaction resolution failed " in line:
            resolution = re.search(
                r"transaction resolution failed group_id=[0-9]{1,20} "
                # Older resolvers omitted both fields. Require the pair when present.
                r"(?:sync_level=(?:propose|write|full_text|enrichments|full_index) "
                r"status=(?:pending|committed|aborted) )?"
                r"err=([A-Za-z0-9_]{1,96}) mapped=(DeadlineExceeded|RaftBatchWriteOutcomeUnknown|Internal)$",
                line.rstrip("\r\n"),
            )
            if resolution:
                cause, mapped = resolution.groups()
                if mapped == "DeadlineExceeded" and cause in {
                    "DeadlineExceeded",
                    "Timeout",
                    "CatalogRoutingSnapshotTimeout",
                }:
                    counts["resolution_" + cause] += 1
                elif mapped == "RaftBatchWriteOutcomeUnknown" and cause == mapped:
                    counts["resolution_outcome_unknown"] += 1
                else:
                    counts["resolution_unclassified"] += 1
        if line.startswith("statement_recovery "):
            stage = re.fullmatch(
                r"statement_recovery phase=(?:begun|prepared|committed|aborted) "
                + RECOVERY_STAGE
                + r" error=ReadUnavailable",
                line.rstrip("\r\n"),
            )
            if stage:
                counts["recovery_stage_" + stage[1]] += 1
        if "operation=TimelineRecoveryJob.run err=ReadUnavailable" in line:
            counts["recovery_read_unavailable"] += 1
        if "transaction participant acknowledgement deferred " in line:
            counts["deferred_ack"] += 1
        if "data read-index wait failed error=ReadIndexTimeout " in line:
            counts["read_index_timeout"] += 1
            position = re.search(r" commit=(\d+) applied=(\d+)", line)
            if position and int(position[1]) > int(position[2]):
                counts["apply_behind"] += 1
            if " raft_lock_busy=true " in line:
                counts["raft_busy"] += 1
        if "data raft batch outcome unknown after proposal " in line:
            counts["uncertain_apply"] += 1
        if "runtime callback returned untransportable error " in line:
            counts["callback_error"] += 1
    return counts


def admission_wait_samples(lines):
    """Retain bounded, numeric evidence even when phase tracing is disabled."""
    events = (
        "data apply backlog",
        "data read-index backlog",
        "data raft local apply",
        "data raft apply wait timed out",
        "data read-index wait failed",
    )
    fields = re.compile(
        r" (group_id|target|applied|commit|installed|durable_index|tasks|first_index|"
        r"entries|reads|queued_ms|attempts|persistence_ms|budget_ms|elapsed_ms|"
        r"submissions|first_submission_ms)=([0-9]{1,20})(?=\s|$)"
    )
    samples = []
    for line in lines:
        event = next((name for name in events if name + " " in line), None)
        if event is None:
            continue
        values = {key: int(value) for key, value in fields.findall(line)}
        samples.append((event, values))
        if len(samples) == 16:
            break
    return samples


def test_admission_wait_samples_bound_and_filter():
    backlog = "data apply backlog group_id=7 queued_ms=2100 attempts=3 retry=busy"
    timeout = "data raft apply wait timed out group_id=7 target=18 applied=17"
    rows = admission_wait_samples(["unknown group_id=8", backlog, timeout] * 24)
    assert len(rows) == 16
    assert rows[0] == (
        "data apply backlog",
        dict(group_id=7, queued_ms=2100, attempts=3),
    )
    assert rows[1] == (
        "data raft apply wait timed out",
        dict(group_id=7, target=18, applied=17),
    )


def apply_timeout_evidence(lines, boundaries):
    """Correlate a timed-out position with its eventual slow worker completion."""
    timeout = re.compile(
        rb"data raft apply wait timed out group_id=(\d{1,20}) target=(\d{1,20})\b"
    )
    completion = re.compile(
        rb"warning: ordered (storage|projection) completion group=(\d{1,20}) "
        rb"index=(\d{1,20}) (?:phase=(\w+) )?elapsed_ms=(\d{1,20})\b"
    )
    slow = re.compile(
        rb"warning: slow data apply group=(\d{1,20}) bytes=\d{1,20} total_ms=\d{1,20} "
        rb"projection_ms=\d{1,20} statement_ms=\d{1,20} phase=\w+ owner_ms=(\d{1,20}) "
        rb"invalidation_ms=\d{1,20} index=(\d{1,20}) dispatch_ms=(\d{1,20}) collect_ms=(\d{1,20})\b"
    )
    # Either side of a timeout may log first. Keep only timings for the
    # most recent positions until a deadline puts them in the report.
    recent = OrderedDict()
    samples = {}
    for phase, line in phased_lines(lines, boundaries):
        if event := timeout.search(line):
            key = int(event[1]), int(event[2])
            if len(samples) < 16 and key not in samples:
                samples[key] = dict(phase=phase, **recent.pop(key, {}))
            continue
        if event := completion.match(line):
            key = int(event[2]), int(event[3])
            kind = event[1].decode("ascii")
            if event[4] in (b"prepare", b"commit", b"rows", b"close"):
                kind = event[4].decode("ascii")
            timings = {kind: int(event[5])}
        elif event := slow.match(line):
            key = int(event[1]), int(event[3])
            timings = dict(
                owner_ms=int(event[2]),
                dispatch_ms=int(event[4]),
                collect_ms=int(event[5]),
            )
        else:
            continue
        if key in samples:
            row = samples[key]
        else:
            row = recent.setdefault(key, {})
            recent.move_to_end(key)
            if len(recent) > 64:
                recent.popitem(last=False)
        for field, ms in timings.items():
            row[field] = max(ms, row.get(field, 0))
    return samples


def test_apply_timeout_evidence_joins_exact_positions_across_phases():
    first = b"data raft apply wait timed out group_id=7 target=151 applied=150\n"
    native = b"warning: ordered storage completion group=7 index=151 phase=commit elapsed_ms=5010 result=ok end_ns=1\n"
    projection = (
        b"warning: ordered projection completion group=7 index=151 elapsed_ms=180\n"
    )
    rows = [
        first,
        native,
        projection,
        native.replace(b"7 ", b"8 "),
        projection.replace(b"151", b"152"),
    ]
    assert apply_timeout_evidence(rows, [(0, "seed"), (len(first), "rotation")]) == {
        (7, 151): dict(phase="seed", commit=5010, projection=180)
    }
    assert (
        len(
            apply_timeout_evidence(
                [first.replace(b"151", str(i).encode()) for i in range(32)], []
            )
        )
        == 16
    )


def test_apply_timeout_evidence_keeps_bounded_prior_phases():
    timeout = (
        b"warning: data raft apply wait timed out group_id=7 target=15 applied=14\n"
    )
    projection = (
        b"warning: ordered projection completion group=7 index=15 elapsed_ms=461\n"
    )
    native = b"warning: ordered storage completion group=7 index=15 phase=rows elapsed_ms=6515 result=ok end_ns=1\n"
    slow = (
        b"warning: slow data apply group=7 bytes=406230 total_ms=6520 projection_ms=0 "
        b"statement_ms=6520 phase=rows owner_ms=6515 invalidation_ms=0 index=15 "
        b"dispatch_ms=0 collect_ms=6520\n"
    )
    unrelated = [
        projection.replace(b"index=15 ", f"index={i} ".encode()) for i in range(20, 85)
    ]
    rows = [
        projection,
        projection.replace(b"461", b"100"),
        native.replace(b"7 ", b"8 "),
        slow.replace(b"index=15 ", b"index=16 "),
        timeout,
        *unrelated,
        native,
        slow,
        native.replace(b"rows", b"sensitive").replace(b"6515", b"3"),
    ]
    assert apply_timeout_evidence(rows, [(len(projection), "seed")]) == {
        (7, 15): dict(
            phase="seed",
            projection=461,
            rows=6515,
            owner_ms=6515,
            collect_ms=6520,
            dispatch_ms=0,
            storage=3,
        )
    }
    assert apply_timeout_evidence([projection, *unrelated, timeout], []) == {
        (7, 15): dict(phase="activation")
    }
    assert apply_timeout_evidence([projection, native, slow], []) == {}


def check_statement_admission(path, boundaries):
    # Topology changes during activation invalidate old route proofs. Count
    # these recaptures separately from missed deadlines or ambiguous writes.
    with path.open(errors="replace") as stream:
        waits = admission_wait_counts(stream)
    with path.open("rb") as stream:
        failures = statement_failures(stream, boundaries)
    print(f"hourly statement_failures={failures} waits={dict(waits)}")
    if (
        waits["read_index_timeout"]
        or waits["apply_timeout"]
        or waits["uncertain_apply"]
    ):
        with path.open(errors="replace") as stream:
            print(f"hourly wait_samples={admission_wait_samples(stream)}")
    if waits["apply_timeout"]:
        with path.open("rb") as stream:
            print(
                f"hourly stalled_positions={apply_timeout_evidence(stream, boundaries)}"
            )
    assert not (
        waits["read_index_timeout"]
        or waits["apply_timeout"]
        or waits["uncertain_apply"]
        or waits["callback_error"]
    ), (waits, failures)


@pytest.mark.parametrize(
    "event",
    [
        "data read-index wait failed error=ReadIndexTimeout group=7",
        "data raft batch outcome unknown after proposal group=7",
        "data raft apply wait timed out group_id=7 target=9 applied=8",
        "runtime callback returned untransportable error code=1",
    ],
)
def test_activation_recapture_cannot_erase_internal_failure(tmp_path, event):
    path = tmp_path / "data.log"
    recapture = "statement_failure phase=fence cause=TopologyChanged\n"
    path.write_text(recapture)
    check_statement_admission(path, [])
    path.write_text(f"{event}\n{recapture}")
    with pytest.raises(AssertionError):
        check_statement_admission(path, [])


def test_hourly_admission_timeout_accounting():
    prefix = "data read-index wait failed error=ReadIndexTimeout "
    assert admission_wait_counts(
        [
            "data read-index backlog capacity=false persistence=ready progress=running",
            "data read-index backlog capacity=true persistence=none progress=ready",
            "data apply backlog capacity=false persistence=none progress=running",
            "data raft local apply group_id=7 budget_ms=0 elapsed_ms=0 backlog_available=false",
            "data raft apply wait timed out group_id=7 target=9 applied=8",
            "operation=TimelineRecoveryJob.run err=ReadUnavailable",
            "transaction participant acknowledgement deferred group_id=7",
            prefix + "raft_lock_busy=true commit=null applied=null",
            prefix + "raft_lock_busy=false commit=85 applied=84",
            prefix + "raft_lock_busy=false commit=91 applied=91",
            "data raft batch outcome unknown after proposal group_id=42",
            "runtime callback returned untransportable error method=test",
        ]
    ) == {
        "worker_running": 1,
        "worker_ready": 1,
        "pool_full": 1,
        "persisting": 1,
        "read_index_timeout": 3,
        "apply_worker_running": 1,
        "apply_pool_full": 1,
        "apply_timeout": 1,
        "apply_budget_below_ms": 1,
        "apply_backlog_unavailable": 1,
        "recovery_read_unavailable": 1,
        "deferred_ack": 1,
        "apply_behind": 1,
        "raft_busy": 1,
        "uncertain_apply": 1,
        "callback_error": 1,
    }


def fence_profile(lines, *, trace_duration_ms):
    fields = "start_ns total_us status phase route prepare owner native retain proof validate descriptor".split()
    pattern = re.compile(
        "statement_fence "
        + " ".join(rf"{key}=(\d+)" for key in fields)
        + r"(?: source=(none|shared|independent|refreshed))?"
    )
    bins = {}
    worst = {}
    for line in lines:
        match = pattern.fullmatch(line.rstrip("\r\n"))
        if not match:
            continue
        *values, source = match.groups()
        sample = dict(zip(fields, map(int, values), strict=True))
        total = sample["total_us"]
        residual = total - sum(sample[key] for key in fields[4:])
        if not 0 <= residual < len(fields) - 4 or total > trace_duration_ms * 1000:
            continue
        if (
            sample["status"] not in (0, 1, 2, 3, 4)
            or sample["phase"] >= len(fields) - 4
        ):
            continue
        outcome = ("failed", "busy", "acquired", "behind", "reused")[sample["status"]]
        if source:
            bins.setdefault(f"descriptor_{source}", Counter())[
                (sample["descriptor"] + 999) // 1000
            ] += 1
        if outcome in ("busy", "failed"):
            stage = fields[4 + sample["phase"]]
            bins.setdefault(f"fence_{outcome}_at_{stage}", Counter())[
                (total + 999) // 1000
            ] += 1
        for key in ["total_us", *fields[4:]]:
            name = "total" if key == "total_us" else key
            hist = bins.setdefault(f"fence_{outcome}_{name}", Counter())
            hist[(sample[key] + 999) // 1000] += 1
        if not worst or total > worst["total_us"]:
            worst = sample
    return bins, worst


def test_fence_profile_distinguishes_contention_and_rejects_partial_traces():
    head = "statement_fence start_ns=123 total_us=1003 status="
    tail = " route=11 prepare=41 owner=950 native=0 retain=0 proof=0 validate=0 descriptor=0"
    bins, worst = fence_profile(
        [
            head + "1 phase=2" + tail + " source=shared",
            head + "1 phase=2" + tail + " source=broken",
            head + "2 phase=6" + tail,
            head + "0 phase=0",
            head + "0 phase=8" + tail,
            head
            + "0 phase=7"
            + tail.replace("owner=950", "owner=0").replace(
                "descriptor=0", "descriptor=950"
            ),
            head + "4 phase=6" + tail,
        ],
        trace_duration_ms=100,
    )
    assert bins["descriptor_shared"] == {0: 1}
    assert bins["fence_failed_at_descriptor"] == {2: 1}
    assert bins["fence_failed_descriptor"] == {1: 1}
    assert bins["fence_busy_owner"] == {1: 1}
    assert bins["fence_busy_at_owner"] == {2: 1}
    assert bins["fence_acquired_total"] == {2: 1}
    assert bins["fence_reused_total"] == {2: 1}
    assert bins["fence_failed_owner"] == {0: 1}
    assert worst["phase"] == 2


def alignment_counts(lines):
    counts = Counter()
    for line in lines:
        match = re.fullmatch(
            r"statement_alignment repins=(\d+) failures=\{[ \d,]+\}", line.strip()
        )
        if match:
            counts[int(match[1])] += 1
    return counts


def test_alignment_counts_preserve_zero_and_ignore_partial_records():
    assert alignment_counts(
        [
            "statement_alignment repins=0 failures={ 0, 0 }",
            "statement_alignment repins=12 failures={ 0, 1 }",
            "statement_alignment repins=5 failures={",
        ]
    ) == {0: 1, 12: 1}


def fold_records(lines, trace_duration_ms):
    fields = "exact shards finished measured wall_us cpu_us max_dispatch_us max_worker_us".split()
    scheduling = "max_submit_us max_start_delay_us same_thread same_thread_us".split()
    pattern = re.compile(
        "statement_fold "
        + " ".join(rf"{k}=(?P<{k}>\d{{1,20}})" for k in fields)
        + "(?:"
        + "".join(rf" {k}=(?P<{k}>\d{{1,20}})" for k in scheduling)
        + ")?"
        + r"(?: id=(?P<id>\d{1,20}))?"
    )
    for line in lines:
        match = pattern.fullmatch(line.rstrip("\r\n"))
        if not match:
            continue
        row = {k: int(match[k]) for k in fields + scheduling if match[k] is not None}
        n = row["shards"]
        wall = row["wall_us"]
        if (
            row["exact"] > 1
            or not n
            or row["finished"] > n
            or row["measured"] > n
            or wall > trace_duration_ms * 1000
            or row.get("same_thread", 0) > n
            or row.get("max_start_delay_us", 0) > row["max_dispatch_us"]
            or row.get("max_submit_us", 0) > wall
            or max(row["max_worker_us"], row["max_dispatch_us"]) > wall
        ):
            continue
        yield match["id"], row


# Nested clocks partition route_ns, including the metadata handshake.
# Keep them out of the top-level wall-clock sum.
ROUTE_FIELDS = (
    "placement_ns",
    "participant_ids_ns",
    "completion_preflight_ns",
    "protocol_preflight_ns",
)
COMMIT_FIELDS = (
    "participants",
    "route_ns",
    "begin_coordinator_ns",
    "begin_followers_ns",
    "prepare_ns",
    "revalidate_ns",
    "decision_ns",
    "delivery_ns",
    "tail_ns",
)


SCAN_DURATIONS = (
    "directory_ns",
    "visibility_and_load_ns",
    "filter_and_fold_ns",
    "cursor_and_other_ns",
)


def scan_cpu_sample(scan, thread_ns):
    cpu = scan.get("cpu")
    if not isinstance(cpu, dict) or type(thread_ns) is not int:
        return None
    if not all(type(cpu.get(k)) is int and 0 <= cpu[k] < 2**64 for k in SCAN_DURATIONS):
        return None
    if sum(cpu[k] for k in SCAN_DURATIONS) != thread_ns:
        return None
    return {k: cpu[k] for k in SCAN_DURATIONS}


def slow_operation_summary(
    stream, *, pair_commit=False, projection_samples=None, execution_observer=None
):
    # Keep the CPU, wall and wait measurements from the *same* event.
    # Never aggregate across statements to infer critical path attribution.
    worst = {}
    paired_ids = {}
    for line in stream:
        pos = line.find('{"event":')
        if pos < 0 or len(line) - pos > 8192:
            continue
        try:
            event = json.loads(line[pos:])
        except (ValueError, RecursionError):
            continue
        if event.get("event") != "slow_operation":
            continue
        op = event.get("operation")
        if op not in (
            "query",
            "ranked_execution",
            "statement_admission",
            "write",
            "retained_rpc",
            "retained_rpc_client",
            "consensus_apply",
            "consensus_projection",
            "statement_close",
            "flush",
            "compaction",
            "transaction_commit",
            "recovery",
            "temporal_scan",
            "replay",
        ):
            continue
        sample = {
            key: event[key]
            for key in (
                "wall_ns",
                "queued_ns",
                "shard",
                "apply_index",
                "thread_cpu_ns",
                "rows_scanned",
                "inclusive_wall_ns",
                "backend_lock_wait_ns",
                "capture_yield_ns",
                "wal_lock_ns",
                "wal_append_ns",
                "append_open_ns",
                "append_position_ns",
                "append_write_ns",
                "append_end_ns",
                "append_fsync_ns",
                "append_close_ns",
                "reader_route_ns",
                "reader_prefix_ns",
                "reader_validation_ns",
                "reader_release_ns",
            )
            if type(event.get(key)) is int and 0 <= event[key] < 2**64
        }
        # Use the same duration as the slow threshold. A short execution
        # can be the worst offender when it waited seconds for dispatch.
        if "wall_ns" not in sample:
            continue
        if execution_observer is not None and op == "ranked_execution":
            execution_observer(event)
        if projection_samples is not None and op == "temporal_scan":
            # Count only complete scan events inside the caller's measurement
            # window. These describe logged work, not all server activity.
            projection_samples["events"] += 1
            scan = event.get("scan")
            if event.get("cause") is not None:
                projection_samples["failed"] += 1
            elif isinstance(scan, dict):
                values = {
                    "pages": scan.get("pages"),
                    "rows": sample.get("rows_scanned"),
                    "reused_rows": scan.get("projection_reused_rows"),
                    "saturated_pages": scan.get("projection_saturated_pages"),
                }
                if (
                    all(type(n) is int and 0 <= n < 2**64 for n in values.values())
                    and values["reused_rows"] <= values["rows"]
                    and values["saturated_pages"] <= values["pages"] <= values["rows"]
                ):
                    projection_samples["complete"] += 1
                    projection_samples.update(values)
        prior = worst.get(op, {})
        if sample.get("inclusive_wall_ns", sample["wall_ns"]) > prior.get(
            "inclusive_wall_ns", prior.get("wall_ns", -1)
        ):
            scan = event.get("scan")
            if op == "temporal_scan" and isinstance(scan, dict):
                sample["scan"] = {
                    name: scan[name]
                    for name in (
                        "pages",
                        "directory_opens",
                        "directory_seeks",
                        "projection_reused_rows",
                        "projection_saturated_pages",
                        *SCAN_DURATIONS,
                    )
                    if type(scan.get(name)) is int and 0 <= scan[name] < 2**64
                }
                cpu = scan_cpu_sample(scan, sample.get("thread_cpu_ns"))
                if cpu is not None:
                    sample["scan"]["cpu"] = cpu
            sample.update(
                execution_timings(
                    {
                        "profile": {
                            "execution_stats": event.get("execution")
                            or {"admission": event.get("admission")}
                        }
                    }
                )
            )
            commit = event.get("commit")
            if op == "transaction_commit" and isinstance(commit, dict):
                sample.update(
                    {
                        "commit_" + key: commit[key]
                        for key in (
                            *COMMIT_FIELDS,
                            *ROUTE_FIELDS,
                            "delegated_completion_ns",
                            "delivery_ack_ns",
                            "delivery_window_ns",
                            "delivery_rediscovery_ns",
                            "delivery_projection_ns",
                        )
                        if type(commit.get(key)) is int and 0 <= commit[key] < 2**64
                    }
                )
                # The explicit null is a measured write-only boundary.
                # Keep missing or malformed observations absent.
                if (
                    "delivery_projection_ns" in commit
                    and commit["delivery_projection_ns"] is None
                ):
                    sample["commit_delivery_projection_ns"] = None
                if type(commit.get("delivery_tail_is_projection")) is bool:
                    sample["commit_delivery_tail_is_projection"] = commit[
                        "delivery_tail_is_projection"
                    ]
                profile = commit.get("history_preflight")
                if isinstance(profile, dict):
                    # This is an optional nested diagnostic. Never add it to
                    # the coordinator phases or use it as a receipt.
                    bounded = {
                        key: profile[key]
                        for key in ("session_ns", "waves", "wave_ns")
                        if type(profile.get(key)) is int and 0 <= profile[key] < 2**64
                    }
                    check = profile.get("tail")
                    if isinstance(check, dict):
                        bounded.update(
                            {
                                key: check[key]
                                for key in ("shard", "start_delay_ns", "wall_ns")
                                if type(check.get(key)) is int
                                and 0 <= check[key] < 2**64
                            }
                        )
                        local = check.get("local")
                        if isinstance(local, dict):
                            bounded.update(
                                {
                                    key: local[key]
                                    for key in (
                                        "attempts",
                                        "resident_borrows",
                                        "catalog_ns",
                                        "read_index_ns",
                                        "proof_ns",
                                        "owner_ns",
                                        "storage_ns",
                                        "retry_wait_ns",
                                    )
                                    if type(local.get(key)) is int
                                    and 0 <= local[key] < 2**64
                                }
                            )
                    sample["history_preflight"] = bounded
                tail = commit.get("delivery_tail")
                if isinstance(tail, dict):
                    sample["delivery_tail"] = {
                        key: tail[key]
                        for key in (
                            "shard",
                            "queued_ns",
                            "wall_ns",
                            "cpu_ns",
                            "local_apply_ns",
                            "statement_admission_ns",
                            "terminal_confirmation_ns",
                            "admission_probe_ns",
                            "decision_collect_ns",
                            "admission_refresh_ns",
                            "proposal_wait_ns",
                            "proposal_hold_ns",
                            "route_lookup_ns",
                            "decision_route_ns",
                            "decision_validate_ns",
                            "index_wait_ns",
                            "index_owner_ns",
                            "index_status_ns",
                            "index_report_ns",
                            "sync_ns",
                            "backend_ns",
                        )
                        if type(tail.get(key)) is int and 0 <= tail[key] < 2**64
                    }
            worst[op] = sample
            if pair_commit and op in ("transaction_commit", "write"):
                paired_ids[op] = event.get("statement_id")
    if pair_commit and "transaction_commit" in worst:
        key = paired_ids.get("write")
        worst["transaction_commit"]["matched_write"] = (
            type(key) is int
            and 2**127 <= key < 2**128
            and type(paired_ids.get("transaction_commit")) is int
            and paired_ids["transaction_commit"] == key
        )
    return worst


def test_slow_operation_summary_keeps_measurements_together():
    base = {"event": "slow_operation", "operation": "write", "query": "secret"}
    rows = [
        "broken",
        json.dumps(dict(base, wall_ns=1, thread_cpu_ns=1)),
        json.dumps(dict(base, wall_ns=50, thread_cpu_ns=None)),
        json.dumps(dict(base, wall_ns=25, thread_cpu_ns=24)),
    ]
    assert slow_operation_summary(rows) == {"write": {"wall_ns": 50}}


def test_slow_operation_summary_keeps_optional_worker_clocks_on_the_same_event():
    append = dict(
        wall_ns=80,
        wal_append_ns=60,
        append_open_ns=7,
        append_position_ns=0,
        append_write_ns=19,
        append_end_ns=11,
        append_fsync_ns=13,
        append_close_ns=2,
    )
    reader = dict(
        wall_ns=90,
        reader_route_ns=3,
        reader_prefix_ns=5,
        reader_validation_ns=18,
        reader_release_ns=0,
    )
    rows = [
        dict(operation="consensus_apply", **append),
        dict(operation="statement_admission", **reader),
        dict(operation="statement_admission", wall_ns=12, reader_release_ns=11),
        dict(
            operation="replay",
            wall_ns=2**64 - 1,
            append_open_ns=True,
            append_position_ns=-1,
            append_write_ns=2**64,
            append_end_ns="private",
            append_close_ns=None,
            reader_route_ns=1.5,
            reader_prefix_ns=False,
            reader_validation_ns=[],
            reader_release_ns={},
            unknown_ns=3,
        ),
    ]
    assert slow_operation_summary(
        json.dumps(dict(event="slow_operation", **row)) for row in rows
    ) == {
        "consensus_apply": append,
        "statement_admission": reader,
        "replay": {"wall_ns": 2**64 - 1},
    }


def test_scan_diagnostics_keep_one_complete_operation():
    base = dict(event="slow_operation", operation="temporal_scan")
    scan = dict(
        pages=8,
        directory_opens=1,
        directory_seeks=3,
        projection_reused_rows=27,
        projection_saturated_pages=2,
        directory_ns=200,
        visibility_and_load_ns=300,
        filter_and_fold_ns=400,
        cursor_and_other_ns=100,
    )
    rows = [
        json.dumps(dict(base, wall_ns=900, scan={"directory_ns": 700})),
        json.dumps(dict(base, wall_ns=1000, scan=dict(**scan, extra="ignored"))),
    ]
    assert slow_operation_summary(rows)["temporal_scan"] == {
        "wall_ns": 1000,
        "scan": scan,
    }


def test_scan_cpu_requires_complete_phases_from_the_reported_thread():
    cpu = dict(zip(SCAN_DURATIONS, (40, 10, 60, 20), strict=True))

    def sample(thread_ns, **overrides):
        record = dict(
            event="slow_operation",
            operation="temporal_scan",
            wall_ns=1000,
            thread_cpu_ns=thread_ns,
            scan=dict(cpu={**cpu, **overrides}),
        )
        return slow_operation_summary([json.dumps(record)])["temporal_scan"]["scan"]

    assert sample(130, path="unrelated") == {"cpu": cpu}
    assert sample(None) == {}
    assert sample(129) == {}
    assert sample(131) == {}
    assert sample(130, directory_ns=None) == {}
    assert sample(91, directory_ns=True) == {}


def test_queued_worker_dominates_shorter_inclusive_operation():
    base = {"event": "slow_operation", "operation": "consensus_apply"}
    delayed = {
        "wall_ns": 1,
        "queued_ns": 100,
        "inclusive_wall_ns": 101,
        "apply_index": 7,
    }
    rows = [
        json.dumps(dict(base, **delayed)),
        json.dumps(dict(base, wall_ns=80, inclusive_wall_ns=85, apply_index=9)),
    ]
    close = {"wall_ns": 3, "queued_ns": 78, "inclusive_wall_ns": 81}
    rows.append(json.dumps(dict(base, operation="statement_close", **close)))
    assert slow_operation_summary(rows) == {
        "consensus_apply": delayed,
        "statement_close": close,
    }


def observed_fields(fields):
    # Compact records omit null optional clocks. An observed zero is distinct.
    return {key: value for key, value in fields.items() if value is not None}


def check_execution_clocks(record):
    """Partition a successful terminal event without adding concurrent workers."""
    stats = record["execution"]
    prep = observed_fields(stats["preparation"])
    handoff = observed_fields(stats["handoff"])
    assert {"readers_ns", "release_ns"} <= handoff.keys()
    assert prep.get("identity_ns", 0) <= prep["preflight_ns"]
    # Catalog resolution is nested in binding. Both binding and physical
    # authorization finish before native dispatch. Count their parent once.
    if "before_dispatch_ns" in prep:
        assert (
            prep["public_binding_ns"] + prep["authorization_ns"]
            <= prep["before_dispatch_ns"]
        )
        assert prep.get("catalog_resolve_ns", 0) <= prep["public_binding_ns"]
        for name in ("public_binding_ns", "authorization_ns", "catalog_resolve_ns"):
            assert type(prep.get(name, 0)) is int and prep.get(name, 0) >= 0
    else:
        assert (
            not {"public_binding_ns", "catalog_resolve_ns", "authorization_ns"}
            & prep.keys()
        )
    phases = {
        k: prep[k]
        for k in (
            "before_dispatch_ns",
            "ingress_policy_ns",
            "routing_session_ns",
            "routed_span_ns",
            "preflight_ns",
        )
        if k in prep
    }
    phases["admission_ns"] = stats["admission"]["elapsed_ns"]
    phases["other_before_ns"] = stats["before_execution_ns"] - sum(phases.values())
    phases["wave_ns"] = stats["wave_wall_ns"]
    phases["merge_ns"] = stats["merge_ns"]
    phases["other_execution_ns"] = (
        stats["execution_ns"] - stats["merge_ns"] - stats["wave_wall_ns"]
    )
    delivery = {
        "handoff_" + k: handoff[k]
        for k in ("readers_ns", "authority_ns", "policy_ns", "release_ns")
        if k in handoff
    }
    phases.update(delivery)
    phases["other_delivery_ns"] = (
        record["wall_ns"] - stats["execution_ns"] - sum(delivery.values())
    )
    assert all(
        type(n) is int and 0 <= n < 2**64
        for n in (
            *phases.values(),
            prep.get("identity_ns", 0),
            stats["execution_ns"],
            stats["before_execution_ns"],
            record["wall_ns"],
            record["inclusive_wall_ns"],
        )
    )
    assert sum(phases.values()) == record["inclusive_wall_ns"]
    return phases


def test_coordinator_stage_clocks_are_disjoint_in_compact_and_explicit_logs():
    sample = dict(
        admission=dict(elapsed_ns=20, slowest_wave_cpu_ns=None),
        preparation=dict(identity_ns=4, preflight_ns=6, ingress_policy_ns=None),
        handoff=dict(readers_ns=2, policy_ns=None, release_ns=1),
        before_execution_ns=26,
        merge_ns=3,
        wave_wall_ns=7,
        execution_ns=10,
    )
    record = dict(execution=sample, wall_ns=13, inclusive_wall_ns=39)
    check_execution_clocks(record)
    sample["preparation"].update(
        before_dispatch_ns=15,
        public_binding_ns=10,
        catalog_resolve_ns=9,
        authorization_ns=4,
    )
    sample["before_execution_ns"] += 15
    record["inclusive_wall_ns"] += 15
    check_execution_clocks(record)
    for field in ("admission", "preparation", "handoff"):
        sample[field] = observed_fields(sample[field])
    check_execution_clocks(record)
    assert observed_fields({"cpu": 0}) != observed_fields({"cpu": None})
    for section, key in (
        (sample, "merge_ns"),
        (sample["preparation"], "identity_ns"),
        (sample["preparation"], "public_binding_ns"),
        (sample["preparation"], "catalog_resolve_ns"),
        (sample["preparation"], "authorization_ns"),
        (sample["admission"], "elapsed_ns"),
        (sample["handoff"], "readers_ns"),
    ):
        section[key] += 3
        with pytest.raises(AssertionError):
            check_execution_clocks(record)
        section[key] -= 3


def check_operation_logs(path, table_name, shards):
    # This fixture uses threshold zero to make the checks independent of
    # host speed. Do not print raw logs when a redaction check fails.
    seen = Counter()
    admitted = {}
    completed_queries = set()
    writes = set()
    commits = set()
    scans = defaultdict(set)
    with path.open(errors="replace") as stream:
        for line in stream:
            pos = line.find('{"event":"slow_operation"')
            if pos < 0:
                continue
            encoded = line[pos:]
            if any(marker in encoded for marker in (table_name, "2026-12-", "Bearer ")):
                raise AssertionError("sensitive fixture value in execution telemetry")
            record = json.loads(encoded)
            kind = record["operation"]
            assert not record.get("detail_truncated"), f"truncated {kind} telemetry"
            assert record["inclusive_wall_ns"] >= record["wall_ns"] >= 0
            assert record.get("thread_cpu_ns") is None or record["thread_cpu_ns"] >= 0
            if kind == "write":
                writes.add(record["statement_id"])
            if kind == "transaction_commit":
                stats = record["commit"]
                duration = sum(
                    (stats.get(key) or 0)
                    for key in COMMIT_FIELDS
                    if key.endswith("_ns")
                )
                assert 0 <= duration <= record["wall_ns"]
                if stats.get("delegated_completion_ns") is not None:
                    assert stats.get("route_ns") is None
                    assert stats.get("completion_preflight_ns") is None
                    assert 0 <= stats["delegated_completion_ns"] <= stats["tail_ns"]
                if stats.get("route_ns") is not None:
                    assert (
                        sum(stats.get(k) or 0 for k in ROUTE_FIELDS)
                        <= stats["route_ns"]
                    )
                if stats.get("delivery_ack_ns") is not None:
                    assert 0 <= stats["delivery_ack_ns"] <= stats["delivery_ns"]
                # Seed batches touch a subset of the shards scanned by the query.
                if stats.get("decision_ns") is not None and stats["participants"] > 1:
                    assert stats["participants"] <= shards
                    assert (
                        stats["route_ns"] is not None
                        and stats["prepare_ns"] is not None
                    )
                    commits.add(record["statement_id"])
            if kind == "query":
                completed_queries.add(record["statement_id"])
            if kind == "statement_admission":
                admitted[record["statement_id"]] = observed_fields(record["admission"])
            if kind == "ranked_execution":
                execution = record["execution"]
                assert execution["shards"] == shards
                assert execution["statement_id"] == record["statement_id"] > 0
                assert (
                    observed_fields(execution["admission"])
                    == admitted[record["statement_id"]]
                )
                if record.get("cause") is None:
                    check_execution_clocks(record)
                admission = execution["admission"]
                assert admission["attempts"] > 0
                waits = [
                    admission[k + "_backoff_ns"]
                    for k in ("registry", "primary", "replay", "pin")
                ]
                assert all(type(n) is int and n >= 0 for n in waits)
                assert sum(waits) <= admission["capture_backoff_ns"]
                wave = admission["slowest_wave_ns"]
                if wave:
                    assert admission["slowest_wave_shard"] > 0
                    assert 0 <= admission["slowest_wave_queue_ns"] <= wave
                    assert 0 <= admission["slowest_wave_backoff_ns"] <= wave
                    assert admission["slowest_wave_lock_ns"] >= 0
                    cpu = admission.get("slowest_wave_cpu_ns")
                    assert cpu is None or cpu >= 0
                assert (
                    sum(
                        admission["alignment_" + reason]
                        for reason in ("disjoint", "floor", "empty", "replay_lag")
                    )
                    == admission["alignment_repins"]
                )
                if "capture_parks" in admission:
                    assert (
                        0
                        <= admission["capture_wakes"]
                        <= admission["capture_parks"]
                        <= admission["capture_pin_failures"]
                    )
                if "alignment_parks" in admission:
                    assert (
                        0
                        <= admission["alignment_wakes"]
                        <= admission["alignment_parks"]
                        <= admission["alignment_rounds"]
                    )
                assert record["statement_id"] in admitted
                assert 2**127 <= record["statement_id"] < 2**128
            if kind == "temporal_scan":
                phases = record["scan"]
                # Older comparison binaries only reported page and scope counts.
                if "directory_seeks" in phases:
                    assert 0 <= phases["directory_seeks"] <= record["rows_scanned"]
                if "projection_reused_rows" in phases:
                    assert (
                        0 <= phases["projection_reused_rows"] <= record["rows_scanned"]
                    )
                    assert 0 <= phases["projection_saturated_pages"] <= phases["pages"]
                assert (
                    0
                    <= phases["directory_opens"]
                    <= phases["pages"]
                    <= record["rows_scanned"]
                )
                measured = sum(phases[key] for key in SCAN_DURATIONS)
                assert 0 <= measured <= record["wall_ns"]
                if phases.get("cpu") is not None:
                    assert (
                        scan_cpu_sample(phases, record.get("thread_cpu_ns")) is not None
                    )
                assert record["statement_id"] in admitted
                assert record["shard"] > 0
                scans[record["statement_id"]].add(record["shard"])
            seen[kind] += 1
    assert any(2**127 <= trace < 2**128 for trace in writes & commits)
    assert any(
        len(owners) == shards and trace in completed_queries
        for trace, owners in scans.items()
    )
    assert {"query", "statement_admission", "ranked_execution", "temporal_scan"} <= set(
        seen
    )


# These are observations within an admission attempt. Some counters can
# describe the same event (e.g. a fence miss and a failed fence capture).
ADMISSION_MISS_FIELDS = (
    "fence_misses",
    "prefix_misses",
    "capture_admit_failures",
    "capture_fence_failures",
    "capture_pin_failures",
    "capture_validate_failures",
    "capture_replay_failures",
    "capture_visibility_failures",
    "capture_route_failures",
)


def temporal_coverage(result, shards):
    """Summarize only the contributing owners of a delivered histogram."""
    wrapper = result.get("profile")
    stats = wrapper.get("execution_stats") if isinstance(wrapper, dict) else None
    raw = stats.get("temporal") if isinstance(stats, dict) else None
    if raw is None:
        return {}
    assert isinstance(raw, dict)
    fields = (
        "materialized_shards",
        "exact_shards",
        "pending_shards",
        "pending_keys",
        "pending_cells",
    )
    counts = {key: raw.get(key) for key in fields}
    assert all(type(n) is int and n >= 0 for n in counts.values())
    materialized, exact, pending, keys, cells = counts.values()
    assert materialized + exact == shards and pending <= materialized
    if pending:
        assert min(keys, cells) >= pending
    else:
        assert keys == cells == 0
    route = wrapper.get("aggregation_execution")
    if route == "materialized_temporal":
        assert exact == 0
    elif route == "scan":
        assert materialized == 0
    else:
        assert scan_route(route) and exact > 0
    return counts


def test_temporal_coverage_counts_only_returned_contributions():
    raw = dict(
        materialized_shards=2,
        exact_shards=2,
        pending_shards=1,
        pending_keys=3,
        pending_cells=1,
    )
    stats = {"temporal": {**raw, "opaque_key": "private"}}
    profile = {
        "aggregation_execution": "scan_stale_temporal_index",
        "execution_stats": stats,
    }
    result = {"profile": profile}
    assert temporal_coverage(result, 4) == raw
    assert not temporal_coverage({}, 4)
    for key, bad in (
        ("exact_shards", 3),
        ("pending_cells", 0),
        ("pending_keys", True),
        ("pending_shards", -1),
    ):
        stats["temporal"] = {**raw, key: bad}
        with pytest.raises(AssertionError):
            temporal_coverage(result, 4)
    stats["temporal"] = raw
    profile["aggregation_execution"] = "scan"
    with pytest.raises(AssertionError):
        temporal_coverage(result, 4)
    stats["temporal"] = dict.fromkeys(raw, 0) | {"exact_shards": 4}
    assert temporal_coverage(result, 4)["pending_keys"] == 0
    profile["aggregation_execution"] = "materialized_temporal"
    stats["temporal"] = {**raw, "exact_shards": 0}
    assert temporal_coverage(result, 2)["pending_keys"] == 3


CATALOG_CLIENT_CLOCKS = ("rpc", "access", "decode")
CATALOG_OWNER_CLOCKS = (
    "owner",
    "identity",
    "barrier",
    "projection",
    "apply_wait",
    "encode",
)
CATALOG_CLOCKS = (
    *CATALOG_CLIENT_CLOCKS,
    *CATALOG_OWNER_CLOCKS,
    "rpc_outside_owner",
    "projection_outside_wait",
    "owner_other",
)


def catalog_timings(preparation, resolve):
    """Pair durations on the same request, including zeroes. Never join quantiles."""
    clocks = preparation.get("catalog") if isinstance(preparation, dict) else None
    if resolve is None or not isinstance(clocks, dict):
        return {}
    client = (
        "attempts",
        "observed",
        "wait_samples",
        *(k + "_ns" for k in CATALOG_CLIENT_CLOCKS),
    )
    server = tuple(k + "_ns" for k in CATALOG_OWNER_CLOCKS)
    if any(
        type(clocks.get(k)) is not int or not 0 <= clocks[k] < 2**64
        for k in (*client, *server)
    ):
        return {}
    attempts, observed = clocks["attempts"], clocks["observed"]
    rpc = clocks["rpc_ns"]
    if (
        attempts >= 2**32
        or observed > attempts
        or (not attempts and rpc)
        or rpc + clocks["decode_ns"] + clocks["access_ns"] > resolve
    ):
        return {}
    row = {"catalog_" + k: clocks[k] for k in client}
    # A direct owner has no RPC clocks. A legacy owner may omit its header.
    # Do not interpret either as a zero-duration quorum read.
    if not attempts:
        del row["catalog_rpc_ns"]
    if not observed:
        return row
    owner = clocks["owner_ns"]
    projection, wait = clocks["projection_ns"], clocks["apply_wait_ns"]
    phases = (
        clocks["identity_ns"] + clocks["barrier_ns"] + projection + clocks["encode_ns"]
    )
    waits = clocks["wait_samples"]
    if (
        phases > owner
        or owner > rpc
        or wait > projection
        or waits > observed
        or (not waits and wait)
    ):
        return {}
    row.update({"catalog_" + k: clocks[k] for k in server})
    if waits == observed:
        row["catalog_projection_outside_wait_ns"] = projection - wait
    else:
        del row["catalog_apply_wait_ns"]
    row["catalog_owner_other_ns"] = owner - phases
    if observed == attempts:
        row["catalog_rpc_outside_owner_ns"] = rpc - owner
    return row


def execution_timings(result):
    # Never forward arbitrary profile keys or strings from a server.
    wrapper = result.get("profile")
    profile = wrapper.get("execution_stats") if isinstance(wrapper, dict) else None
    if not isinstance(profile, dict):
        return {}
    fields = {
        key: profile[key]
        for key in (
            "shards",
            "before_execution_ns",
            "execution_ns",
            "merge_ns",
            "waves",
            "wave_wall_ns",
            "wave_tail_worker_ns",
            "wave_tail_cpu_ns",
            "wave_tail_measured",
            "wave_tail_lock_wait_ns",
            "longest_wave_ns",
            "longest_wave_last_shard",
            "worker_calls",
            "measured_calls",
            "worker_cpu_ns",
            "inline_cpu_ns",
            "worker_backend_lock_wait_ns",
            "max_submit_to_start_ns",
            "slowest_shard",
            "slowest_worker_ns",
            "slowest_cpu_ns",
            "slowest_submit_to_start_ns",
            "slowest_backend_lock_wait_ns",
        )
        if type(profile.get(key)) is int and 0 <= profile[key] <= 2**64 - 1
    }
    for phase, keys in (
        (
            "preparation",
            (
                "before_dispatch_ns",
                "public_binding_ns",
                "catalog_resolve_ns",
                "authorization_ns",
                "ingress_policy_ns",
                "routing_session_ns",
                "routed_span_ns",
                "preflight_ns",
                "identity_ns",
            ),
        ),
        ("handoff", ("readers_ns", "authority_ns", "policy_ns", "release_ns")),
    ):
        measured = profile.get(phase)
        if isinstance(measured, dict):
            for key in keys:
                if type(measured.get(key)) is int and 0 <= measured[key] < 2**64:
                    fields[phase + "_" + key] = measured[key]
    fields.update(
        catalog_timings(
            profile.get("preparation"), fields.get("preparation_catalog_resolve_ns")
        )
    )
    admission = profile.get("admission")
    if isinstance(admission, dict):
        for key in (
            "elapsed_ns",
            "attempts",
            "route_ns",
            "route_lookup_ns",
            "route_descriptors_ns",
            "route_join_catalog_ns",
            "route_join_local_ns",
            "route_join_remote_ns",
            "descriptor_policy_ns",
            "descriptor_policy_checks",
            "inline_capture_lanes",
            "descriptor_batches",
            "reused_descriptor_batches",
            "admit_ns",
            "fence_ns",
            "pin_ns",
            "validate_ns",
            "visibility_ns",
            "replay_ns",
            "capture_backoff_ns",
            "registry_backoff_ns",
            "primary_backoff_ns",
            "replay_backoff_ns",
            "pin_backoff_ns",
            "alignment_backoff_ns",
            "alignment_requested_ns",
            "alignment_overrun_ns",
            "alignment_paced_ns",
            "alignment_register_ns",
            "alignment_park_ns",
            "alignment_release_ns",
            "alignment_repins",
            "alignment_rounds",
            "alignment_unchanged",
            "alignment_yields",
            "alignment_yield_owners",
            "alignment_parks",
            "alignment_wakes",
            "capture_parks",
            "capture_wakes",
            "alignment_empty",
            "alignment_replay_lag",
            "alignment_floor",
            "alignment_disjoint",
            "interval_repins",
            "last_alignment_shard",
            "last_alignment_lag",
            "retry_sleep_ns",
            "slowest_wave_shard",
            "slowest_wave_ns",
            "slowest_wave_queue_ns",
            "slowest_wave_cpu_ns",
            "slowest_wave_lock_ns",
            "slowest_wave_backoff_ns",
            "slowest_wave_route_ns",
            "slowest_wave_prefix_ns",
            "slowest_wave_validation_ns",
            "slowest_wave_release_ns",
            *ADMISSION_MISS_FIELDS,
        ):
            if type(admission.get(key)) is int and 0 <= admission[key] <= 2**64 - 1:
                fields["admission_" + key] = admission[key]
    return fields


def test_delivery_trace_keeps_observed_coordinator_stages_only():
    stats = {
        "preparation": {
            "ingress_policy_ns": 0,
            "preflight_ns": 19,
            "identity_ns": 7,
            "routed_span_ns": True,
            "routing_session_ns": -1,
            "table": "private",
        },
        "handoff": {
            "readers_ns": 3,
            "policy_ns": 5,
            "authority_ns": 2**64,
            "release_ns": None,
            "extra": "private",
        },
    }
    event = dict(
        event="slow_operation",
        operation="ranked_execution",
        wall_ns=77,
        execution=stats,
    )
    assert slow_operation_summary([json.dumps(event)]) == {
        "ranked_execution": dict(
            wall_ns=77,
            preparation_ingress_policy_ns=0,
            preparation_preflight_ns=19,
            preparation_identity_ns=7,
            handoff_readers_ns=3,
            handoff_policy_ns=5,
        )
    }


def test_execution_timings_accept_optional_numeric_route_details():
    admission = {"route_ns": 50}
    result = {"profile": {"execution_stats": {"admission": admission}}}
    assert execution_timings(result) == {"admission_route_ns": 50}
    admission.update(route_lookup_ns=0, route_descriptors_ns=31)
    assert execution_timings(result) == {
        "admission_route_ns": 50,
        "admission_route_lookup_ns": 0,
        "admission_route_descriptors_ns": 31,
    }
    admission.update(route_lookup_ns="secret", route_descriptors_ns=-1)
    assert execution_timings(result) == {"admission_route_ns": 50}


def test_execution_timings_omit_query_data_and_unmeasured_cpu():
    assert not execution_timings({})
    stats = {
        "slowest_shard": 17,
        "slowest_cpu_ns": None,
        "worker_calls": "secret",
        "extra": "literal",
        "slowest_worker_ns": 9000,
        "max_submit_to_start_ns": -1,
    }
    assert execution_timings({"profile": {"execution_stats": stats}}) == {
        "slowest_shard": 17,
        "slowest_worker_ns": 9000,
    }


def fold_profile(lines, *, trace_duration_ms):
    """Keep the slowest whole fold together. CPU summed over workers can exceed wall."""
    bins = defaultdict(Counter)
    worst = {}
    for _, row in fold_records(lines, trace_duration_ms):
        n = row["shards"]
        wall = row["wall_us"]
        kind = "exact" if row["exact"] else "materialized"
        if row["finished"] != n:
            kind += "_incomplete"
        if kind not in worst or wall > worst[kind]["wall_us"]:
            worst[kind] = row
        for key in ("wall_us", "cpu_us", "max_dispatch_us", "max_worker_us"):
            if key == "cpu_us" and row["measured"] != n:
                continue
            bins[f"{kind}_{key[:-3]}"][(row[key] + 999) // 1000] += 1
    return bins, worst


def acquisition_profile(lines, *, trace_duration_ms):
    fields = (
        "attempts total_us route admit fence pin validate visibility replay".split()
    )
    waits = ["capture_wait", "alignment_wait"]
    pattern = re.compile(
        "statement_acquire "
        + " ".join(rf"{key}=(\d{{1,20}})" for key in fields)
        + r"(?: capture_wait=(\d{1,20}) alignment_wait=(\d{1,20}))?"
    )
    bins = {key: Counter() for key in [*fields[2:], *waits, "outside"]}
    worst = {}
    for line in lines:
        match = pattern.fullmatch(line.rstrip("\r\n"))
        if not match:
            continue
        sample = {
            key: int(value)
            for key, value in zip(fields + waits, match.groups(), strict=True)
            if value is not None
        }
        total = sample["total_us"]
        outside = total - sum(sample.get(key, 0) for key in fields[2:] + waits)
        if outside < 0 or total > trace_duration_ms * 1000:
            continue
        sample["outside"] = outside
        for key in bins:
            if key in sample:
                bins[key][(sample[key] + 999) // 1000] += 1
        if not worst or total > worst["total_us"]:
            worst = sample
    return bins, worst


def test_acquisition_profile_separates_backoff_from_work():
    line = "statement_acquire attempts=1 total_us=5000 route=0 admit=0 fence=120 pin=0 validate=0 visibility=30 replay=0"
    bins, worst = acquisition_profile(
        [
            line + " capture_wait=2000 alignment_wait=2500",
            line + " capture_wait=2000 alignment_wait=3000",
            line.replace("5000", "1000"),
        ],
        trace_duration_ms=10,
    )
    assert bins["capture_wait"] == {2: 1}
    assert bins["alignment_wait"] == {3: 1}
    assert bins["fence"] == {1: 2}
    assert worst["outside"] == 350


def test_acquisition_profile_keeps_worst_request_together():
    tail = " route=0 admit=17 fence=1000 pin=50 validate=1 visibility=0 replay=60"
    bins, worst = acquisition_profile(
        [
            "statement_acquire attempts=2 total_us=2000" + tail,
            "statement_acquire attempts=1 total_us=1200" + tail,
            "statement_acquire attempts=1 total_us=90000" + tail,
            "statement_acquire attempts=1 total_us=12" + tail,
        ],
        trace_duration_ms=50,
    )
    assert worst["outside"] == 872 and worst["attempts"] == 2
    assert bins["fence"] == {1: 2}


def write_phase_bins(lines, *, trace_duration_ms):
    """Aggregate complete, anonymous samples including seed and recovery work.

    Preflight is nested in routing for ordinary commits. A delegated
    completion returns before that boundary. Only inline seals and
    retirement are part of delivery. Phase percentiles are independent.
    """
    allowed = {
        "route",
        "route_verified",
        "route_acquire",
        "placement",
        "participant_ids",
        "completion_preflight",
        "delegated_completion",
        "protocol_preflight",
        "begin_coordinator",
        "begin_followers",
        "prepare",
        "revalidate",
        "decision",
        "delivery",
        "seal",
        "retirement_handoff",
        "retire_followers",
        "retire_coordinator",
    }
    pattern = re.compile(
        r"statement_(write|retirement) phase=(\w+) participants=([1-9]\d{0,9}) duration_us=(\d{1,20})"
    )
    bins = {}
    for line in lines:
        match = pattern.fullmatch(line.rstrip("\r\n"))
        if not match or match[2] not in allowed:
            continue
        if match[1] == "retirement" and match[2] not in {
            "seal",
            "retire_followers",
            "retire_coordinator",
        }:
            continue
        micros = int(match[4])
        if micros <= trace_duration_ms * 1000:
            name = match[1] + "_" + match[2]
            bins.setdefault(name, Counter())[(micros + 999) // 1000] += 1
    return bins


def test_write_phase_bins_reject_spliced_and_unrecognized_events():
    sample = "statement_write phase=seal participants=4 duration_us=1001"
    assert write_phase_bins(
        [
            sample,
            sample + "\n",
            sample + "1",
            sample + " interrupted",
            "warning: " + sample,
            sample.replace("seal", "unknown"),
            sample.replace("=4", "=0"),
            sample.replace("1001", "0"),
        ],
        trace_duration_ms=10,
    ) == {"write_seal": {2: 2, 0: 1}}


def test_write_phases_distinguish_delegation_and_background_retirement():
    template = "statement_{} phase={} participants=4 duration_us=1001"
    rows = [
        template.format(lane, phase)
        for lane in ("write", "retirement")
        for phase in ("seal", "protocol_preflight", "delegated_completion")
    ]
    assert write_phase_bins(rows, trace_duration_ms=10) == {
        "write_seal": {2: 1},
        "retirement_seal": {2: 1},
        "write_protocol_preflight": {2: 1},
        "write_delegated_completion": {2: 1},
    }


def test_preflight_diagnostics_keep_one_owner_and_ignore_untrusted_fields():
    attempt = dict(
        attempts=2,
        resident_borrows=1,
        catalog_ns=13,
        read_index_ns=30,
        storage_ns=8,
        retry_wait_ns=3,
        owner_ns=-1,
        proof_ns=True,
        description="not telemetry",
    )
    sample = dict(shard=42, wall_ns=58, start_delay_ns=9, local=attempt)
    profile = dict(session_ns=7, waves=3, wave_ns=69, tail=sample)
    event = dict(
        event="slow_operation",
        operation="transaction_commit",
        wall_ns=114,
        commit=dict(history_preflight=profile, completion_preflight_ns=93),
    )
    result = slow_operation_summary([json.dumps(event)])["transaction_commit"]
    assert result["commit_completion_preflight_ns"] == 93
    assert result["history_preflight"] == dict(
        session_ns=7,
        waves=3,
        wave_ns=69,
        shard=42,
        wall_ns=58,
        start_delay_ns=9,
        attempts=2,
        resident_borrows=1,
        catalog_ns=13,
        read_index_ns=30,
        storage_ns=8,
        retry_wait_ns=3,
    )


def test_public_write_yield_is_separate_from_delegated_commit():
    def row(operation, **stats):
        return json.dumps(
            dict(
                event="slow_operation",
                operation=operation,
                wall_ns=100,
                **stats,
            )
        )

    events = [
        row("write", capture_yield_ns=14),
        row("transaction_commit", commit=dict(tail_ns=85, delegated_completion_ns=42)),
    ]
    worst = slow_operation_summary(events)
    assert worst["write"]["capture_yield_ns"] == 14
    assert worst["transaction_commit"]["commit_delegated_completion_ns"] == 42
    assert "commit_completion_preflight_ns" not in worst["transaction_commit"]


def statement_phase_bins(lines, *, trace_duration_ms):
    # Pair events by statement and ordinal. A scan uses its own start
    # clock per shard. Ignore truncated captures and abandoned attempts.
    pattern = re.compile(
        r"statement_phase id=(\d+) phase=(\w+) (shard|planned_width)=(\d+) elapsed_ms=(\d+)"
    )
    starts = {
        "acquire": "pinned",
        "execute": "executed",
        "scan": "scanned",
        "release": "released",
    }
    pending = {}
    bins = {phase: Counter() for phase in starts}
    for line in lines:
        # Concurrent stderr writes can splice a nanosecond timestamp
        # into a partial elapsed_ms field. Only accept whole phase lines.
        match = pattern.fullmatch(line.rstrip("\r\n"))
        if not match:
            continue
        ident, phase, field, shard, elapsed = match.groups()
        # Older traces printed the lane count as a shard on pushed events.
        if field == "planned_width" and phase != "pushed":
            continue
        elapsed = int(elapsed)
        # A spliced timestamp can be entirely numeric. No phase of this
        # statement can predate the start of the test that issued it.
        if elapsed > trace_duration_ms:
            for end in starts.values():
                pending.pop((ident, end, shard), None)
            continue
        if phase == "pushed":
            bins.setdefault(f"pushdown_width_{shard}", Counter())[elapsed] += 1
            continue
        if phase in starts:
            pending[ident, starts[phase], shard] = phase, elapsed
            continue
        previous = pending.pop((ident, phase, shard), None)
        if previous and elapsed >= previous[1]:
            bins[previous[0]][elapsed - previous[1]] += 1
        if phase == "released":
            for end in starts.values():
                pending.pop((ident, end, shard), None)
    return bins


def test_hourly_interleaved_phase_timings():
    def event(i, phase, ms):
        return f"statement_phase id={i} phase={phase} shard=0 elapsed_ms={ms}"

    bins = statement_phase_bins(
        [
            event(1, "acquire", 1),
            event(2, "acquire", 3),
            event(2, "pinned", 21),
            event(1, "pinned", 8),
            event(3, "acquire", 0),
            event(3, "released", 10),
            event(3, "pinned", 11),
            event(1, "release", 22),
            event(1, "released", 23),
            event(4, "scan", 0),
            "info: antfly_stall_phase at_ns=" + event(4, "scanned", 790553700902000),
            event(5, "scan", 0),
            event(5, "scanned", 7) + "info: interrupted",
            event(6, "scan", 0),
            event(6, "scanned", 12) + "\n",
            event(7, "release", 1),
            event(7, "released", 807009873890593),
            event(8, "scan", 0),
            event(8, "scanned", 10000),
            "statement_phase id=9 phase=pushed planned_width=3 elapsed_ms=10",
            "statement_phase id=10 phase=pushed shard=2 elapsed_ms=8",
            "statement_phase id=11 phase=scan planned_width=0 elapsed_ms=2",
            event(11, "scanned", 17),
        ],
        trace_duration_ms=10000,
    )
    assert bins["acquire"] == {7: 1, 18: 1}
    assert bins["release"] == {1: 1}
    assert bins["scan"] == {12: 1, 10000: 1}
    assert bins["pushdown_width_2"] == {8: 1}
    assert bins["pushdown_width_3"] == {10: 1}


def test_hourly_latency_bins():
    assert percentile_99_ms({50: 1, 2: 98, 4: 1}) == 4
    assert percentile_99_ms({13: 1}) == 13


def observed_intermediate_tag(outcome, diagnostics, committed, rounds):
    # Visibility may lead or trail the writer's acknowledgement. Require an
    # intermediate version and a completion inside the confirmed write window.
    tag = diagnostics.get("batch_tag")
    return (
        successful(outcome)
        and tag is not None
        and 0 < tag < rounds
        and 0 < committed < rounds
    )


def test_intermediate_tag_requires_success_during_confirmed_writes():
    route = ("materialized_temporal",)
    # Neither quiet proof, a failed read, nor a response drained after the
    # last write can prove that readers observed progress under ingestion.
    assert not observed_intermediate_tag(route, {}, 2, 4)
    assert not observed_intermediate_tag(("mixed_batch",), {"batch_tag": 1}, 2, 4)
    for endpoint in (0, 4):
        assert not observed_intermediate_tag(route, {"batch_tag": endpoint}, 2, 4)
        assert not observed_intermediate_tag(route, {"batch_tag": 1}, endpoint, 4)
    assert observed_intermediate_tag(route, {"batch_tag": 1}, 2, 4)
    assert observed_intermediate_tag(("scan",), {"batch_tag": 3}, 2, 4)


def require_tagged_progress(progress, *, qualified):
    assert progress, "no intermediate tag during writes"
    # A declined h query can mix exact and materialized owners. Require
    # independent evidence from the actual h and h+x paths on native runs.
    if qualified:
        assert progress["h", "materialized_temporal"] > 0, progress
        assert progress["hx", "scan"] > 0, progress


def test_tagged_progress_requires_both_native_paths():
    materialized = Counter({("h", "materialized_temporal"): 1})
    exact = Counter({("hx", "scan"): 1})
    require_tagged_progress(materialized + exact, qualified=True)
    for incomplete in (
        materialized,
        exact,
        materialized + Counter({("h", "scan"): 1}),
        materialized + Counter({("hx", "scan_temporal_index_not_ready"): 1}),
    ):
        with pytest.raises(AssertionError):
            require_tagged_progress(incomplete, qualified=True)
    require_tagged_progress(materialized, qualified=False)


def record_tag_time(windows, batch, instant):
    # Readers can finish out of order. Different full-table versions must
    # still have strictly disjoint, ordered logical visibility intervals.
    low, high = windows.get(batch, (instant, instant))
    windows[batch] = min(low, instant), max(high, instant)
    tags = sorted(windows)
    for earlier, later in zip(tags, tags[1:]):
        assert windows[earlier][1] < windows[later][0], windows


def test_tag_time_rejects_reused_or_reversed_instants():
    windows = {}
    for batch, instant in ((2, 17), (0, 10), (1, 12), (1, 16), (2, 17)):
        record_tag_time(windows, batch, instant)
    for batch, instant in ((0, 12), (2, 15), (1, 9), (1, 17)):
        with pytest.raises(AssertionError):
            record_tag_time(windows.copy(), batch, instant)


def test_torn_rotation_preserves_mass_but_changes_hours():
    # Prove the oracle detects every proper nonempty prefix subset,
    # for both write sizes. A shard may own several prefixes.
    for size in (24, 120):
        for mask in range(1, (1 << 12) - 1):
            selected = [i for i in range(size) if mask & (1 << (i % 12))]
            # Every other batch touches only the first 24 keys, so the
            # remaining 96 are two rotations behind on the larger batch.
            before = Counter((i - (1 if i < 24 else 2)) % 24 for i in selected)
            after = Counter(i % 24 for i in selected)
            assert before != after, (size, mask)

    # Only half of the twelve prefix owners published the replacement.
    initial = Counter(i % 24 for i in range(8192))
    partial = initial.copy()
    for i in range(120):
        if i % 12 < 6:
            partial[i % 24] -= 1
            partial[(i + 1) % 24] += 1

    def check(counts):
        buckets = [{"key": k, "doc_count": n} for k, n in counts.items()]
        return list(histogram_errors("h", buckets, initial))

    assert not check(initial)
    assert check(partial) == ["h_mixed_bins"]
    assert check({}) == ["h_wrong_mass", "h_mixed_bins"]


def hourly_fields():
    hours = [f"2026-12-01T{h:02}:00:00Z" for h in range(24)]
    prefixes = ["\x07", "\x1d", "*", "7", "K", "T", "m", "y", "Ö", "ѐ", "愛", "𐌰"]
    return hours, prefixes


def hourly_documents(hours, prefixes, ids, shift, tagged=False):
    period = len(prefixes)
    return {
        prefixes[i % period] + str(i): {
            "at": hours[2 * shift if tagged else (i + shift) % 24],
            "other": hours[2 * shift + 1 if tagged else 0],
        }
        for i in ids
    }


def hourly_query(hours, keys, offset, restrict, compound):
    payload = {
        "limit": 0,
        "count": True,
        "profile": True,
        "aggregations": {
            k: {
                "type": "date_histogram",
                "field": "at" if k == "h" else "other",
                "calendar_interval": "hour",
                "min_doc_count": 1,
            }
            for k in keys
        },
    }
    if offset:
        payload["offset"] = offset
    if restrict:
        span = {
            "field": "at",
            "start": hours[0],
            "end": "2026-12-02T00:00:00Z",
            "inclusive_start": True,
            "inclusive_end": False,
        }
        payload["query"] = {"bool": {"filter": [span]}}
    if compound:
        # All fixture rows carry this value. Force the equivalent exact
        # path with two additional row predicates on the same table.
        payload["filter_query"] = {"term": {"path": "/other", "value": hours[0]}}
        payload["exclusion_query"] = {"term": {"path": "/other", "value": hours[1]}}
    return payload


def hourly_config(shards, mode):
    field = {"type": "string", "x-antfly-field": {"type": "date", "sortable": True}}
    recipe = {
        "type": "algebraic",
        "derive_from_schema": True,
        "aggregates": [{"name": "h", "op": "count", "time": "at", "bucket": "hour"}],
    }
    return {
        "num_shards": shards,
        "schema": {
            "default_type": "trip",
            "document_schemas": {
                "trip": {
                    "schema": {
                        "type": "object",
                        "properties": {"at": field, "other": field},
                    }
                }
            },
        },
        "indexes": {}
        if mode in ("plain", "backfill", "bounded_scan")
        else {"counts": recipe},
    }, recipe


@pytest.mark.parametrize(
    "mode,n,shards,rounds",
    [
        # Probe only once after CREATE, before the first mutation.
        *[
            pytest.param(
                cadence,
                0,
                width,
                0,
                marks=pytest.mark.skipif(
                    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
                    reason="requires an isolated timeline qualification cluster",
                ),
            )
            # A cold owner and a recently active owner must both serve reads.
            for cadence, width in (
                ("activation", 1),
                ("activation_paced", 4),
                ("activation", 4),
                ("activation", 16),
                ("activation", 32),
                ("activation", 64),
            )
        ],
        ("empty_ranges", 960, 4, 0),
        ("restart_indexed", 960, 4, 8),
        ("tagged", 960, 4, 10),
        # At least four idle ranges alongside the populated participants.
        # Both materialized and exact readers must see one batch identity.
        ("tagged", 960, 16, 10),
        ("backfill", 8192, 1, 0),
        ("backfill", 8192, 4, 0),
        ("plain", 8192, 4, 40),
        ("bounded_scan", 8192, 4, 40),
        ("indexed", 8192, 4, 40),
        ("plain", 32000, 1, 80),
        ("indexed", 32000, 1, 80),
        # Fast #2164 gates for the isolated fresh timeline fixture. Select
        # [stress-small] or [stress-medium] with the same timeline and
        # retirement tracing settings as the sustained qualification run.
        # Keep the 120k release gate independent of the short profiles.
        *[
            pytest.param(
                "stress",
                rows,
                width,
                rotations,
                id=f"stress-{size}",
                marks=pytest.mark.skipif(
                    not os.getenv("ANTFLY_HOURLY_TIMELINE_TABLE"),
                    reason="requires an isolated timeline qualification cluster",
                ),
            )
            for size, rows, width, rotations in (
                ("small", 960, 4, 8),
                ("medium", 12000, 16, 32),
            )
        ],
        ("distributed_fallback", 960, 16, 20),
        ("distributed", 120000, 16, 20),
        # Exceed the flat result budget without depending on a replay race.
        ("bounded_scan", 120000, 16, 0),
    ],
)
def test_hourly_statement_versions(stateful_api, monkeypatch, mode, n, shards, rounds):
    trace_start = time.monotonic_ns()
    api = stateful_api

    def report_failure_phases():
        try:
            read_failure_phases()
        except OSError:
            # Teardown must not obscure the original request failure.
            pass

    def read_failure_phases():
        path = getattr(getattr(api, "_server", None), "data_log_path", None)
        if not path or not path.is_file():
            return
        with path.open("rb") as stream:
            if positions := apply_timeout_evidence(stream, boundaries):
                print(f"hourly stalled_positions={positions}", flush=True)
        if os.getenv("ANTFLY_STATEMENT_PHASES"):
            # Keep failure evidence when the isolated fixture is removed.
            with path.open(errors="replace") as stream:
                duration = (time.monotonic_ns() - trace_start + 999_999) // 1_000_000
                bins, worst = fence_profile(stream, trace_duration_ms=duration)
                outcomes = {
                    k: sum(v.values())
                    for k, v in bins.items()
                    if k.endswith("_total") or "_at_" in k
                }
                print(f"hourly failed_fences={outcomes} worst_us={worst}", flush=True)
                stream.seek(0)
                _, acquisition = acquisition_profile(stream, trace_duration_ms=duration)
                print(f"hourly failed_acquisition_worst_us={acquisition}", flush=True)
                stream.seek(0)
                errors = Counter()
                deferrals = Counter()
                for line in stream:
                    if match := re.search(r"antfly_stall_deferred stage=(\w+)", line):
                        deferrals[match[1]] += 1
                    match = re.search(
                        r"ordered participant apply group=\d+ index=\d+ result=(\w+)",
                        line,
                    )
                    if match:
                        errors[match[1]] += 1
                print(
                    f"hourly participant_errors={dict(errors)} sampled_deferrals={dict(deferrals)}",
                    flush=True,
                )

    stress = mode == "stress"
    if stress:
        # Keep one exact scan. A soak can cross the same number of
        # commit boundaries as the large fixture without its seed cost.
        mode = "distributed_fallback"
        repetitions = int(os.getenv("ANTFLY_HOURLY_STRESS_REPEAT", "1"))
        if not 1 <= repetitions <= 20:
            pytest.fail("ANTFLY_HOURLY_STRESS_REPEAT must be between 1 and 20")
        rounds *= repetitions
    if mode == "distributed":
        # Keep the default CI control and let a quiet host run a longer
        # sample without weakening or changing any correctness assertion.
        rounds = int(os.environ.get("ANTFLY_HOURLY_BATCHES", rounds))
        if not 20 <= rounds <= 2000:
            pytest.fail("ANTFLY_HOURLY_BATCHES must be between 20 and 2000")
        if rounds > 20:
            # A sustained run can verify over 40,000 pending primary rows.
            # Reuse each reader's own HTTP session and the serialized writer
            # session. Keep every lookup, deadline and status assertion.
            monkeypatch.setitem(api.s.headers, "Connection", "keep-alive")
    tagged = mode == "tagged"
    # Track only extrema per tag, independent of reader throughput.
    tagged_versions = {}
    tagged_times = {}
    versions_lock = Lock()
    if (tagged or mode == "restart_indexed") and not api.supports_restart:
        pytest.skip("requires an isolated, restartable fixture")
    requested = os.environ.get("ANTFLY_HOURLY_TIMELINE_TABLE")
    if requested:
        assert re.fullmatch(r"hourly_[a-z0-9_]+", requested)
        assert not os.getenv("ANTFLY_STATEFUL_URL")
        assert os.getenv("ANTFLY_E2E_STATEFUL_RAFT") == "1"
        assert os.getenv("ANTFLY_E2E_DISABLE_PROCESS_REUSE") == "1"
        assert api.uses_stateful_raft
    name = requested or f"hourly_{mode}_{time.time_ns()}"
    table = f"/tables/{name}"
    config, recipe = hourly_config(shards, mode)
    finish_create_table(api, name, api._request("POST", table, config))
    # Derive the expected protocol from the fixture. A missing readiness
    # marker must fail qualification before the first write.
    qualified = api.uses_stateful_raft
    if qualified:
        assert api.get_table(name).get("statement_ready") is True
    # A single replicated range also returns the logical instant and owner proof.
    check_proofs = qualified or shards > 1
    # Index replacement and coordinator restart preserve these ranges.
    # Establish the expected participants before any data is written.
    initial_groups = None
    boundaries = []
    if qualified:
        # CREATE (including a pending 202) has completed. A legacy reader
        # or an unavailable first query is a qualification failure.
        if mode == "activation_paced":
            time.sleep(0.25)
        started = time.monotonic()
        response = api.s.post(
            api.url + table + "/query",
            json={
                "limit": 0,
                "count": True,
                "profile": True,
                "aggregations": {
                    "h": {
                        "type": "date_histogram",
                        "field": "at",
                        "calendar_interval": "hour",
                        "min_doc_count": 1,
                    }
                },
            },
            timeout=10,
        )
        try:
            initial_groups = fresh_roster(response, shards)
            if mode == "empty_ranges":
                # All ranges are still pristine. Empty exact scans also
                # produce the right count but do not demonstrate coverage.
                empty, issue = hourly_query_result(response.json())
                assert issue is None, issue
                assert (
                    empty["profile"]["aggregation_execution"] == "materialized_temporal"
                )
                assert exact_hourly_total(empty, 0)
                assert not empty["aggregations"]["h"].get("buckets")
        except AssertionError:
            print_admission_failure(api.debug_logs())
            report_failure_phases()
            raise
        print(
            f"hourly activated shards={shards} seconds={time.monotonic() - started:.3f}",
            flush=True,
        )
        path = api._server.data_log_path
        if mode in ("activation", "activation_paced"):
            check_statement_admission(path, boundaries)
            return
        boundaries.append((path.stat().st_size, "seed"))
    hours, prefixes = hourly_fields()
    if mode == "empty_ranges":
        # A fresh shard has neither writes nor cached visibility metadata.
        # Keep every key on one range. The others still owe a read proof.
        prefixes = ["a"] * 12
    expected = Counter(hours[i % 24] for i in range(n))

    distributed_indexed = tagged or mode in (
        "distributed_fallback",
        "distributed",
        "restart_indexed",
    )

    # Every row of a tagged write carries the same batch ID in two
    # different date fields. A coherent response has one even hour and
    # the matching odd hour, regardless of how far replay is behind.
    committed = 0

    def documents(ids, shift):
        return hourly_documents(hours, prefixes, ids, shift, tagged)

    # Keep the benchmark comparable. Only the separate coverage run lets
    # primary commits outrun projection replay, after a fully indexed seed.
    lag_run = os.getenv("ANTFLY_HOURLY_PENDING") == "1"
    if lag_run:
        assert distributed_indexed and qualified and rounds > 1

    def write(ids, shift):
        nonlocal committed
        try:
            confirm_batch(
                api,
                name,
                documents(ids, shift),
                wait_for_index=not lag_run or shift == 0 or shift == rounds,
                indexed=distributed_indexed or mode in ("indexed", "empty_ranges"),
            )
        except requests.RequestException:
            report_failure_phases()
            raise

        committed = shift

    for start in range(0, n, 5000):
        end = min(n, start + 5000)
        write(range(start, end), 0)
        if n >= 5000:
            print(f"hourly seed rows={end}/{n}", flush=True)

    bounded = distributed_indexed or mode == "bounded_scan"
    if mode == "bounded_scan":
        # Fixed outliers must not influence the filtered total, even if
        # another shard has already exported partials when the scan begins.
        outliers = {
            "a_before": {"at": "2026-11-30T23:59:59Z"},
            "z_end": {"at": "2026-12-02T00:00:00Z"},
        }
        confirm_batch(api, name, outliers, indexed=False)

    # The terminal trace only covers multi-owner decisions. The empty
    # ranges fixture writes to one owner. The bounded scan adds one
    # cross-range batch. Sparse validation writes are always single-owner.
    seed_decisions = 0 if mode == "empty_ranges" else (n + 4999) // 5000
    decisions = seed_decisions + rounds + int(mode == "bounded_scan")

    def check_retirement():
        if qualified and shards > 1 and os.getenv("ANTFLY_HOURLY_RETIREMENT") == "1":
            require_retirement(api, decisions)

    # Idle closes may advance logical time without changing any rows.
    # Keep tokens opaque and compare every physical revision separately.
    issued_times = {}

    def same_versions(current, previous):
        if not qualified:
            return current == previous
        return {k: v for k, v in current.items() if k != "token"} == {
            k: v for k, v in previous.items() if k != "token"
        }

    def read(
        session,
        keys="h",
        restrict=bounded,
        *,
        offset=0,
        compound=False,
        proof=None,
        observed_times=None,
        minimum=None,
        writing=False,
        diagnostics=None,
    ):
        if tagged and compound:
            keys = "hx"
        payload = hourly_query(hours, keys, offset, restrict, compound and not tagged)
        if minimum is not None:
            payload["consistency"] = {
                "mode": "at_least",
                "minimum_revision_token": minimum["token"],
            }
        result, failure = hourly_read_response(
            session, api.url + table + "/query", payload
        )
        if failure is not None:
            # Concurrent readers record latency and counts before diagnostics.
            if not writing:
                report_hourly_read_failure(api, failure)
                report_failure_phases()
            return failure
        if not exact_hourly_total(result, n):
            return ("inexact_total",)
        if offset:
            assert not result["hits"].get("hits")
        errors = []
        if check_proofs:
            if qualified:
                instant = result.get("profile", {}).get("statement_read_time")
                if not valid_instant(instant):
                    errors.append("missing_logical_read_time")
                else:
                    token = result["revision_token"]
                    assert token.startswith("rev3_") and token[5:]
                    if minimum is not None:
                        assert int(instant) >= issued_times[minimum["token"]]
                    if proof is not None:
                        assert issued_times.setdefault(token, int(instant)) == int(
                            instant
                        )
                    if observed_times is not None:
                        observed_times.append(int(instant))
            # An exact answer on quiet data can hide a route that skipped
            # statement acquisition. Require one owner proof per shard.
            if proof is not None:
                proof["token"] = result["revision_token"]
            observations = result.get("shard_reads") or []
            issue = shard_proof_error(
                observations,
                shards,
                "at_least" if minimum is not None else "published",
                quiet=proof is not None and not writing,
                minimum=minimum,
                expected_groups=initial_groups,
            )
            if issue:
                errors.append(issue)
            elif proof is not None:
                for item in observations:
                    proof[item["group_id"]] = item["consistency"]["read_revision"]
        if tagged:
            bins = hourly_buckets(result, "h")
            if (
                not isinstance(bins, list)
                or len(bins) != 1
                or not isinstance(bins[0], dict)
                or bins[0].get("key") not in hours[0 : rounds * 2 + 1 : 2]
            ):
                return ("mixed_batch",)
            batch = hours.index(bins[0]["key"]) // 2
            with versions_lock:
                if qualified and "missing_logical_read_time" not in errors:
                    record_tag_time(tagged_times, batch, int(instant))
                ranges = tagged_versions.setdefault(batch, {})
                for item in observations:
                    group = item["group_id"]
                    rev = item["consistency"]["read_revision"]
                    low, high = ranges.get(group, (rev, rev))
                    ranges[group] = min(low, rev), max(high, rev)
            if not writing and batch != committed:
                errors.append("wrong_batch")
        for key in keys:
            buckets = hourly_buckets(result, key)
            desired = expected if key == "h" else {hours[0]: n}
            if tagged:
                desired = {hours[2 * batch + int(key == "x")]: n}
            errors.extend(histogram_errors(key, buckets, desired))
        route = result.get("profile", {}).get("aggregation_execution")
        if diagnostics is not None:
            diagnostics.update(execution_timings(result))
            if tagged and writing:
                diagnostics["batch_tag"] = batch
            if lag_run and writing and not compound:
                diagnostics["coverage"] = temporal_coverage(result, shards)
        if compound:
            # Tagged h+x reads omit the exclusion and can legitimately decline.
            if not scan_route(route, forced_native=qualified and not tagged):
                errors.append(f"unexpected_{route}")
        elif restrict and mode == "backfill":
            # The owner can certify histogram mass as the exact hit count
            # only for a predicate covering precisely the requested bins.
            if route not in (
                "scan",
                "materialized_temporal",
                "scan_missing_temporal_index",
                "scan_stale_temporal_index",
                "scan_temporal_index_not_ready",
            ):
                errors.append(f"unexpected_{route}")
        elif restrict and mode == "bounded_scan":
            if route != "scan_missing_temporal_index":
                errors.append(f"unexpected_{route}")
        # The per-owner fold supports the full 120k-row fixture too.
        # During replay accept only a typed lag or busy decline. Require
        # full coverage and every bin on both paths, plus agreement of
        # their independent revision vectors on the quiet dataset.
        elif (
            restrict
            and route != "materialized_temporal"
            and not (
                writing
                and distributed_indexed
                and route
                in ("scan_stale_temporal_index", "scan_temporal_index_not_ready")
            )
        ):
            errors.append(f"unexpected_{route}")
        return tuple(errors) or (route,)

    if check_proofs and (distributed_indexed or mode in ("indexed", "empty_ranges")):
        accelerated, scanned = {}, {}
        initial_times = []
        accelerated_stats, scan_stats = {}, {}
        indexed = read(
            api.s,
            restrict=True,
            proof=accelerated,
            observed_times=initial_times,
            diagnostics=accelerated_stats,
        )
        assert indexed == ("materialized_temporal",), indexed
        bounded_read = read(api.s, restrict=True, minimum=accelerated)
        assert bounded_read == indexed, bounded_read
        # Hit pagination must not change the reduction or lose its cohort.
        offset_proof = {}
        assert (
            read(
                api.s, restrict=True, offset=1, minimum=accelerated, proof=offset_proof
            )
            == indexed
        )
        assert same_versions(offset_proof, accelerated)
        exact = read(
            api.s,
            restrict=True,
            compound=True,
            proof=scanned,
            diagnostics=scan_stats,
            minimum=accelerated,
            offset=1,
        )
        assert successful(exact), exact
        assert len(scanned) == shards + 1 and same_versions(scanned, accelerated)
        if os.getenv("ANTFLY_HOURLY_DIAGNOSTICS") == "1":
            for stats in (accelerated_stats, scan_stats):
                print("hourly diagnostics", stats, flush=True)
                assert stats["shards"] == shards
                assert stats["worker_calls"] >= shards
                assert stats["slowest_shard"] > 0
                assert stats["execution_ns"] >= stats["slowest_worker_ns"]
                assert stats["worker_cpu_ns"] >= stats["inline_cpu_ns"]
                assert 0 < stats["waves"] <= stats["worker_calls"]
                assert 0 < stats["longest_wave_ns"] <= stats["wave_wall_ns"]
                assert stats["longest_wave_last_shard"] > 0
                assert stats["wave_wall_ns"] <= stats["execution_ns"]
                assert stats["wave_tail_worker_ns"] <= stats["wave_wall_ns"]
                assert stats["wave_tail_cpu_ns"] <= stats["worker_cpu_ns"]
                assert stats["wave_tail_measured"] <= stats["waves"]
                assert stats["admission_attempts"] >= 1
                assert stats["admission_elapsed_ns"] > 0
            if os.getenv("ANTFLY_HOURLY_CLI") == "1":
                assert qualified and api._server
                plan = hourly_query(hours, "h", 0, True, False)
                result = subprocess.run(
                    [
                        os.environ["ANTFLY_BIN"],
                        "--no-agent",
                        "--output",
                        "json",
                        "query",
                        "--table",
                        name,
                        "--explain",
                        "--analyze",
                        "--limit",
                        "0",
                        "--query",
                        json.dumps(plan["query"]),
                        "--aggregations",
                        json.dumps(plan["aggregations"]),
                    ],
                    env={**os.environ, "ANTFLY_URL": api._server.url},
                    capture_output=True,
                    check=True,
                    timeout=30,
                )
                response = json.loads(result.stdout)["responses"][0]
                assert execution_timings(response)["shards"] == shards
                assert response["profile"]["aggregation_execution"] == indexed[0]
            if os.getenv("ANTFLY_SLOW_OPERATION_MS") == "0":
                check_operation_logs(api._server.data_log_path, name, shards)
            # The health listener serves a snapshot refreshed every five
            # seconds. Wait for a new scrape without repeating the queries.
            deadline = time.monotonic() + 15
            while True:
                metrics = requests.get(
                    api._server.health_url + "/metrics",
                    timeout=10,
                    allow_redirects=False,
                )
                metrics.raise_for_status()
                observed = {
                    kind: int(count)
                    for kind, count in re.findall(
                        r'^antfly_operation_duration_seconds_count\{operation="(\w+)"\} ([0-9]+)$',
                        metrics.text,
                        re.MULTILINE,
                    )
                }
                scanned_rows = re.search(
                    r"^antfly_temporal_rows_scanned_total ([0-9]+)$",
                    metrics.text,
                    re.MULTILINE,
                )
                required = (
                    "query",
                    "ranked_execution",
                    "statement_admission",
                    "scheduler_wait",
                    "shard_execution",
                    "temporal_scan",
                )
                if (
                    scanned_rows
                    and int(scanned_rows[1]) > 0
                    and all(observed.get(k, 0) > 0 for k in required)
                ):
                    assert "antfly_operation_thread_cpu_samples_total{" in metrics.text
                    assert "antfly_operation_thread_cpu_seconds_total{" in metrics.text
                    assert (
                        'antfly_statement_repins_total{reason="alignment"}'
                        in metrics.text
                    )
                    for reason in ("empty", "replay_lag", "floor", "disjoint"):
                        assert (
                            f'antfly_statement_alignment_repins_total{{reason="{reason}"}}'
                            in metrics.text
                        )
                    assert re.search(
                        r'^antfly_aggregation_executions_total\{route="materialized_temporal"\} [1-9]',
                        metrics.text,
                        re.MULTILINE,
                    )
                    print("hourly operation counts", observed, flush=True)
                    break
                assert time.monotonic() < deadline, observed
                time.sleep(0.5)
        if mode == "empty_ranges":
            unbounded = read(api.s, restrict=False)
            assert successful(unbounded), unbounded
            # An unbounded scan can include documents without a timestamp.
            # Hit totals come from the rows, never from histogram mass.
            confirm_batch(api, name, {"a_missing": {"other": hours[0]}}, indexed=True)
            n += 1
            sparse_cut = {}
            sparse = read(api.s, restrict=False, proof=sparse_cut)
            assert successful(sparse), sparse
            if qualified:
                advances = [sparse_cut[g] - accelerated[g] for g in initial_groups]
                assert min(advances) >= 0 and advances.count(0) == shards - 1, advances
            check_retirement()
            return
    if mode == "distributed":
        control = read(api.s, restrict=False)
        assert successful(control), control
    quiet = read(api.s)
    assert successful(quiet), quiet
    if mode == "bounded_scan" and not rounds:
        assert quiet == ("scan_missing_temporal_index",), quiet
        check_retirement()
        return
    if mode == "backfill" and shards > 1:
        check_retirement()
        # Index DDL can change the revision domain. Compare both paths
        # inside each stable domain, never recycle a floor across DDL.
        for cycle in range(2):
            if cycle:
                api.delete_index(name, "counts")
            absent = read(api.s, restrict=True)
            assert absent == ("scan_missing_temporal_index",), absent
            api._request("POST", table + "/indexes/counts", recipe).raise_for_status()
            routes = Counter()
            root = api._server.root
            min_free = shutil.disk_usage(root).free
            for _ in range(180):
                sample = read(api.s, restrict=True)
                min_free = min(min_free, shutil.disk_usage(root).free)
                assert successful(sample), (sample, cycle, min_free)
                routes.update(sample)
                if sample == ("materialized_temporal",):
                    break
                time.sleep(0.25)
            else:
                status = temporal_backfill_status(
                    api.s, api.url + table + "/indexes/counts"
                )
                pytest.fail(
                    f"distributed backfill did not converge cycle={cycle} "
                    f"minimum_free_bytes={min_free} routes={routes} status={status}"
                )
            materialized = {}
            assert read(api.s, restrict=True, proof=materialized) == (
                "materialized_temporal",
            )
            for keys in ("hx", "xh"):
                exact = {}
                sample = read(
                    api.s,
                    keys,
                    restrict=True,
                    compound=True,
                    minimum=materialized,
                    proof=exact,
                )
                assert successful(sample), sample
                assert same_versions(exact, materialized), (exact, materialized)
        # The primary count includes the sparse row, but no timestamp
        # bucket may include it. Verify this on the replacement index.
        if qualified:
            confirm_batch(api, name, {"a_missing": {"other": hours[0]}}, indexed=True)
            n += 1
            unbounded = read(api.s, restrict=False)
            assert unbounded == ("materialized_temporal",), unbounded
        return
    if mode == "backfill":
        api._request("POST", table + "/indexes/counts", recipe).raise_for_status()
        routes = Counter()
        for _ in range(180):
            sample = read(api.s, restrict=True)
            routes.update(sample)
            assert successful(sample), sample
            if sample == ("materialized_temporal",):
                break
            time.sleep(0.25)
        else:
            status = api.get_index(name, "counts")["status"]
            pytest.fail(f"materialization never became available ({routes}, {status})")
        # A single owner computes exact unbounded totals separately. It
        # must still use the materialization, even with sparse timestamps.
        for sparse in (False, True):
            if sparse:
                confirm_batch(
                    api, name, {"a_missing": {"other": hours[0]}}, indexed=True
                )
                n += 1
            unbounded = read(api.s)
            assert unbounded == ("materialized_temporal",), (
                unbounded,
                sparse,
                api.get_index(name, "counts")["status"],
            )
        for keys in ("hx", "xh"):
            sample = read(api.s, keys)
            assert successful(sample) and sample != ("materialized_temporal",), sample
        return

    # The shared test client serializes requests. Give each reader a separate
    # connection with the same test principal and no implicit query retries.
    # Repeat the unmodified control separately. Materializations may serve
    # every concurrent read on a healthy host, hiding the slow scan path.
    force_scan = mode == "distributed_fallback" or (
        mode == "distributed" and os.getenv("ANTFLY_HOURLY_FORCE_SCAN") == "1"
    )
    scan_progress = Counter()
    # Keep one forced scan while increasing contention among indexed
    # readers. Only the opt-in short profiles accept a load override.
    reader_count = int(os.getenv("ANTFLY_HOURLY_STRESS_READERS", "4")) if stress else 4
    if not 4 <= reader_count <= 16:
        pytest.fail("ANTFLY_HOURLY_STRESS_READERS must be between 4 and 16")
    tag_progress = [Counter() for _ in range(reader_count)]
    pending_progress = [Counter() for _ in range(reader_count)]
    ready = Barrier(reader_count + 1, timeout=60)
    stop = Event()

    def reader(index):
        counts = Counter()
        routes = {}
        exact = force_scan and index == 3
        compound = exact or (tagged and index % 2 == 1)
        path = api._server.data_log_path if qualified else None

        def on_failure(outcome, started, elapsed_ms):
            after = committed
            overlap = failure_window(path, mark) if mark is not None else None
            if counts[outcome] == 1 and outcome[0].startswith(("http_", "query_")):
                report_hourly_read_failure(api, outcome)
            print(
                f"hourly failure reader={index} start_ms={(started - epoch) // 1_000_000} "
                f"elapsed_ms={elapsed_ms} batches={before}..{after} "
                f"forced_scan={exact} overlapping_errors={overlap}",
                flush=True,
            )

        with requests.Session() as session:
            session.headers.update(api.s.headers)
            session.auth = api.s.auth
            session.cookies.update(api.s.cookies)
            ready.wait()
            while True:
                mark = None
                if path is not None:
                    try:
                        mark = path.stat()
                    except OSError:
                        pass
                before = committed
                started, elapsed_ms, outcome, diagnostics = sample_hourly_read(
                    read,
                    session,
                    counts,
                    routes,
                    exact=exact,
                    compound=compound,
                    on_failure=on_failure,
                )
                if exact and successful(outcome):
                    assert scan_route(outcome[0], forced_native=qualified), outcome
                    scan_progress[committed - before] += 1
                if tagged and observed_intermediate_tag(
                    outcome, diagnostics, committed, rounds
                ):
                    tag_progress[index]["hx" if compound else "h", outcome[0]] += 1
                if lag_run and successful(outcome):
                    coverage = diagnostics.get("coverage")
                    if coverage and coverage["pending_shards"]:
                        pending_progress[index].update(coverage)
                        pending_progress[index]["responses"] += 1
                if elapsed_ms >= 1000:
                    print(
                        f"slow reader={index} start_ms={(started - epoch) // 1_000_000} "
                        f"elapsed_ms={elapsed_ms} route={outcome[0]} batch={committed} timings={diagnostics}",
                        flush=True,
                    )
                if stop.is_set():
                    return counts, routes

    measure = mode == "distributed" and os.getenv("ANTFLY_HOURLY_RESOURCES") == "1"
    resource_samples = []
    if measure:
        assert qualified and rounds >= 600 and n == 120000 and shards == 16
        assert os.getenv("ANTFLY_HOURLY_RETIREMENT") == "1" and force_scan
        resource_samples.append(hourly_resources(api._server, 0))
    rotation_path = getattr(getattr(api, "_server", None), "data_log_path", None)
    capture_log = qualified or lag_run or os.getenv("ANTFLY_STATEMENT_PHASES")
    if capture_log and rotation_path and rotation_path.is_file():
        rotation_start = rotation_path.stat().st_size
    else:
        rotation_path = None
        rotation_start = 0
    if qualified:
        assert rotation_path
        boundaries.append((rotation_start, "rotation"))
    epoch = time.monotonic_ns()
    with ThreadPoolExecutor(reader_count) as pool:
        jobs = [pool.submit(reader, index) for index in range(reader_count)]
        try:
            write_latency = Counter()
            start = time.monotonic()
            ready.wait()
            for i in range(rounds):
                # Rotations preserve every bin. Tagged writes instead move
                # the whole table in one atomic batch.
                started = time.monotonic_ns()
                write(range(n if tagged else (24 if i % 2 == 0 else 120)), i + 1)
                elapsed_ms = (time.monotonic_ns() - started + 999_999) // 1_000_000
                write_latency[elapsed_ms] += 1
                if measure and (i + 1) % 10 == 0:
                    resource_samples.append(hourly_resources(api._server, i + 1))
                if elapsed_ms >= 500:
                    print(
                        f"slow batch={i + 1} start_ms={(started - epoch) // 1_000_000} "
                        f"elapsed_ms={elapsed_ms}",
                        flush=True,
                    )
        finally:
            stop.set()
    elapsed = time.monotonic() - start
    rotation_elapsed_ms = (time.monotonic_ns() - epoch + 999_999) // 1_000_000
    rotation_end = rotation_path.stat().st_size if rotation_path else 0
    if qualified:
        boundaries.append((rotation_end, "retirement"))

    def rotation_lines():
        return measured_log_lines(rotation_path, rotation_start, rotation_end)

    results, latency = Counter(), Counter()
    by_route = {}
    for job in jobs:
        counts, routes = job.result()
        times = Counter()
        for category, bins in routes.items():
            by_route.setdefault(category, Counter()).update(bins)
            times.update(bins)
        assert sum(times.values()) == sum(counts.values())
        failures = sum(c for k, c in counts.items() if not successful(k))
        print(
            f"hourly reader reads={sum(counts.values())} failures={failures} "
            f"max_ms={max(times)}"
        )
        assert sum(counts.values()) > 0
        results.update(counts)
        latency.update(times)
    # Scan the full log at most once for failures in the rotation.
    if not all(map(successful, results)):
        report_failure_phases()
    if qualified and os.getenv("ANTFLY_HOURLY_DIAGNOSTICS") == "1":
        for op, sample in slow_operation_summary(rotation_lines()).items():
            print(f"hourly slowest_operation={op} sample={sample}")
    if os.getenv("ANTFLY_STATEMENT_PHASES") and rotation_path:
        print(f"hourly internal_waits={dict(admission_wait_counts(rotation_lines()))}")
        for stage, (count, maximum) in slow_storage_turns(rotation_lines()).items():
            print(f"hourly slow_stage={stage} traced={count} max_ms={maximum}")
        duration = rotation_elapsed_ms
        phases = statement_phase_bins(rotation_lines(), trace_duration_ms=duration)
        phases.update(write_phase_bins(rotation_lines(), trace_duration_ms=duration))
        repins = alignment_counts(rotation_lines())
        if repins:
            print(
                f"hourly alignment samples={repins.total()} "
                f"repins={sum(n * count for n, count in repins.items())} "
                f"p99={percentile_99_ms(repins)} max={max(repins)}"
            )
        folds, slowest_folds = fold_profile(
            rotation_lines(), trace_duration_ms=duration
        )
        for route, sample in slowest_folds.items():
            print(f"hourly fold={route} slowest={sample}")
        phases.update({f"fold_{key}": bins for key, bins in folds.items()})
        breakdown, worst = acquisition_profile(
            rotation_lines(), trace_duration_ms=duration
        )
        if worst:
            print(f"hourly acquisition_worst_us={worst}")
            phases.update({f"acquire_{k}": v for k, v in breakdown.items()})
        fences, slowest = fence_profile(rotation_lines(), trace_duration_ms=duration)
        if slowest:
            print(f"hourly fence_worst_us={slowest}")
            phases.update(fences)
        for phase, samples in phases.items():
            if samples:
                print(
                    f"hourly phase={phase} samples={sum(samples.values())} "
                    f"p99_ms={percentile_99_ms(samples)} max_ms={max(samples)}"
                )
    if lag_run:
        pending = sum(pending_progress, Counter())
        assert pending["responses"], (
            "No correct response used a nonempty pinned replay delta"
        )
        print(f"hourly verified_incremental={dict(pending)}")
    for (route, forced), bins in sorted(by_route.items()):
        print(
            f"hourly route={route} forced_scan={forced} reads={sum(bins.values())} "
            f"read_p99_ms={percentile_99_ms(bins)} max_ms={max(bins)} "
            f"mean_ms={sum(ms * count for ms, count in bins.items()) / bins.total():.2f} "
            f"completed_per_s={bins.total() / elapsed:.3f}"
        )
    if force_scan:
        assert scan_progress
        # A 960-row scan may end before the first commit. The sustained
        # workload must additionally prove overlapping writer progress.
        if mode == "distributed":
            # A lone completion could be a write already in flight when
            # the scan began. Two prove an entire subsequent rotation fit.
            assert max(scan_progress) >= 2, scan_progress
        print(
            f"hourly exact scans={sum(scan_progress.values())} "
            f"max_commits_during_scan={max(scan_progress)}"
        )
    # End-to-end latency includes JSON validation and pending commit checks.
    print(
        f"hourly {mode} rows={n} shards={shards} readers={reader_count} batches={rounds} "
        f"reads={sum(latency.values())} elapsed_s={elapsed:.3f} "
        f"reads_per_s={sum(latency.values()) / elapsed:.2f} "
        f"read_p99_ms={percentile_99_ms(latency)} "
        f"batch_p99_ms={percentile_99_ms(write_latency)}"
    )
    final_cut = {}
    final_times = []
    final = read(api.s, proof=final_cut, observed_times=final_times)
    assert successful(final), final
    if check_proofs and (distributed_indexed or mode == "indexed"):
        if qualified and rounds:
            assert final_times[0] > initial_times[0], (initial_times, final_times)
        # A balanced histogram is identical after every complete rotation.
        # Prove that the readers left the initial cut and that replay reached
        # every owner's primary, including those untouched by the workload.
        assert any(
            final_cut[group] > revision
            for group, revision in accelerated.items()
            if group != "token"
        ), (accelerated, final_cut)
        exact_cut = {}
        exact = read(
            api.s, restrict=True, compound=True, minimum=final_cut, proof=exact_cut
        )
        assert successful(exact) and same_versions(exact_cut, final_cut), (
            exact,
            final_cut,
            exact_cut,
        )
    if distributed_indexed:
        assert results[("materialized_temporal",)] > 0, results
        assert final == ("materialized_temporal",), final
    if tagged:
        # Every populated range has the same keys overwritten by every
        # tagged batch. Even a coherent-looking set of bins is wrong if a
        # changed batch reuses an earlier populated range's row version.
        tags = sorted(tagged_versions)
        if qualified:
            assert sorted(tagged_times) == tags
        assert tags[0] == 0 and tags[-1] == rounds
        progress = sum(tag_progress, Counter())
        print(f"hourly intermediate_tags={dict(progress)}", flush=True)
        require_tagged_progress(progress, qualified=qualified)
        groups = set(accelerated) - {"token"}
        assert all(set(ranges) == groups for ranges in tagged_versions.values())
        changed = [g for g in groups if final_cut[g] > accelerated[g]]
        assert len(changed) >= 2
        if shards > len(prefixes):
            assert len(changed) <= len(prefixes), (changed, accelerated, final_cut)
        for group in changed:
            for earlier, later in zip(tags, tags[1:]):
                assert (
                    tagged_versions[earlier][group][1]
                    < tagged_versions[later][group][0]
                ), (group, earlier, later, tagged_versions)
    if tagged or mode == "restart_indexed":
        # Discard coordinator history and all process-local reader handles.
        # A freshness floor is independent of the lifetime of those handles.
        # This isolated fixture owns metadata. A legacy unbound token could
        # also round-trip after restart, without exercising lineage checks.
        assert final_cut["token"].startswith("rev3_" if qualified else "rev2_")
        api.restart_server()
        for compound in (False, True):
            reopened = {}
            outcome = read(
                api.s,
                restrict=True,
                compound=compound,
                proof=reopened,
                minimum=final_cut,
            )
            assert successful(outcome), outcome
            assert same_versions(reopened, final_cut), (reopened, final_cut)

    check_retirement()

    if measure:
        resource_samples.append(hourly_resources(api._server, "retired"))
        if qualified and mode == "distributed" and rounds >= 1200:
            # Include idle maintenance in the same high-water bounds. RSS
            # alone cannot distinguish allocator reuse from pinned readers.
            for seconds in range(10, 61, 10):
                time.sleep(10)
                resource_samples.append(
                    hourly_resources(api._server, f"idle-{seconds}")
                )
            resumed = {}
            outcome = read(api.s, restrict=True, minimum=final_cut, proof=resumed)
            assert outcome == ("materialized_temporal",), outcome
            assert same_versions(resumed, final_cut), (resumed, final_cut)
            resource_samples.append(hourly_resources(api._server, "resumed"))

    # Report all independent qualification failures from this expensive run.
    failures = []
    if measure:
        try:
            check_hourly_resources(resource_samples)
        except AssertionError as err:
            failures.append(err)
    if qualified and (stress or (mode == "distributed" and rounds >= 600)):
        try:
            check_statement_admission(api._server.data_log_path, boundaries)
        except AssertionError as err:
            failures.append(err)
    if sum(results.values()) <= 4 or not all(map(successful, results)):
        failures.append(AssertionError(results))
    if failures:
        raise ExceptionGroup("Hourly statement qualification failed", failures)

    crash = os.getenv("ANTFLY_HOURLY_CRASH_DECISION")
    if qualified and tagged and crash:
        # Stop only the disposable local fixture. Verify the intended cut
        # from the complete trace before starting either process again.
        assert crash in {"prepare", "commit", "seal"}
        marker = b" event=" + crash.encode("ascii")
        assert os.getenv("ANTFLY_HOURLY_RETIREMENT") == "1"
        assert os.getenv("ANTFLY_E2E_DISABLE_PROCESS_REUSE") == "1"
        server = api._server
        rounds += 1
        with server.data_log_path.open("rb") as trace, ThreadPoolExecutor(1) as pool:
            trace.seek(0, os.SEEK_END)
            start = trace.tell()
            pending = pool.submit(
                api.s.post,
                api.url + table + "/batch",
                json={
                    "inserts": documents(range(n), rounds),
                    "sync_level": "full_index",
                },
                timeout=30,
            )
            until = time.monotonic() + 30
            line = b""
            while time.monotonic() < until:
                line += trace.readline()
                if b"statement_terminal id=" in line and marker in line:
                    server.pause(crash=True)
                    break
                if line.endswith(b"\n"):
                    line = b""
                elif pending.done() and crash != "seal":
                    pytest.fail("writer returned before decision crash")
                else:
                    time.sleep(0.001)
            else:
                pytest.fail("no coordinator decision observed")
            trace.seek(start)
            evidence = trace.read()
            assert evidence.count(b" event=commit") == int(crash != "prepare")
            assert b" event=abort" not in evidence
            assert evidence.count(b" event=seal") == int(crash == "seal")
            assert b" event=retire" not in evidence
            # Sealing can now run after the full_index acknowledgment.
            try:
                response = pending.result(timeout=10)
            except requests.ConnectionError:
                pass
            else:
                assert crash == "seal" and response.status_code == 200
                assert response.json()["status"] == "committed"
        api.s.close()
        api.resume_server()
        if crash == "prepare":
            # An unresolved vote must not turn into a commit or change
            # either histogram. Keep the real five-minute expiry policy.
            prepared = re.findall(
                rb"statement_terminal id=([0-9a-f]{32}) event=prepare", evidence
            )
            assert len(prepared) == 1
            key = b"statement_terminal id=" + prepared[0] + b" event="
            deadline = time.monotonic() + 420
            checks = 0
            with server.data_log_path.open("rb") as trace:
                trace.seek(start)
                history = b""
                while True:
                    history += trace.read()
                    assert key + b"commit" not in history
                    if key + b"retire" in history:
                        assert key + b"abort" in history and key + b"seal" in history
                        break
                    if time.monotonic() >= deadline:
                        pytest.fail("prepared transaction did not abort and retire")
                    visible = read(api.s, minimum=final_cut, compound=checks % 2 == 1)
                    assert successful(visible), visible
                    checks += 1
                    if checks % 10 == 0:
                        print(f"hourly prepared reads={checks}", flush=True)
                    time.sleep(5)
            assert checks > 0
            print(f"hourly prepared reads={checks} aborted and retired")
        else:
            require_retirement(api, rounds + 1)
            committed = rounds
        recovered = {}
        result = read(api.s, restrict=True, proof=recovered, minimum=final_cut)
        assert successful(result), result
        scanned = {}
        exact = read(
            api.s, restrict=True, compound=True, minimum=recovered, proof=scanned
        )
        assert successful(exact) and same_versions(scanned, recovered), (
            exact,
            scanned,
            recovered,
        )
        print(f"hourly crash after {crash} recovered without resubmission")

    if qualified and mode == "restart_indexed":
        # Create a combination no coordinator has queried. The single-key
        # commit must advance exactly one row clock above the prior cross-
        # shard transaction. The other owners must close through its time
        # without receiving a new batch or a query to publish a witness.
        confirm_batch(
            api,
            name,
            {"a_after_rotation": {"at": hours[17], "other": hours[0]}},
            indexed=True,
        )
        expected[hours[17]] += 1
        n += 1
        api.restart_server()
        fresh_cut = {}
        fresh_times = []
        cold = read(
            api.s,
            restrict=True,
            proof=fresh_cut,
            observed_times=fresh_times,
            minimum=final_cut,
        )
        assert cold == ("materialized_temporal",), cold
        assert fresh_times[0] > final_times[0], (fresh_times, final_times)
        assert set(fresh_cut) == set(final_cut)
        assert fresh_cut["token"] != final_cut["token"]
        assert (
            sum(
                fresh_cut[group] > final_cut[group]
                for group in final_cut
                if group != "token"
            )
            == 1
        ), (final_cut, fresh_cut)
        scanned_cut = {}
        scan = read(
            api.s,
            restrict=True,
            compound=True,
            minimum=fresh_cut,
            proof=scanned_cut,
        )
        assert successful(scan) and same_versions(scanned_cut, fresh_cut), (
            scan,
            scanned_cut,
        )


@contextmanager
def sample_parked_worker(server):
    if os.getenv("ANTFLY_LOG_FLIGHT_RECORDER") != "1" or sys.platform not in (
        "darwin",
        "linux",
    ):
        yield
        return
    # This process belongs to the disposable local fixture. Preserve only
    # thread-state summaries surrounding the first ten-second stall.
    sampler = Path(__file__).resolve().parents[3] / "scripts" / "profile_execution.py"
    with subprocess.Popen(
        [
            sys.executable,
            str(sampler),
            str(server.data_proc.pid),
            "--incident-log",
            str(server.data_log_path),
            "--trigger-ms",
            "9000",
            "--capacity",
            "64",
            "--after",
            "4",
            "--seconds",
            "60",
        ],
        stdout=subprocess.PIPE,
    ) as child:
        try:
            yield
            output, _ = child.communicate(timeout=10)
            assert child.returncode == 0
            samples = [json.loads(row) for row in output.splitlines()]
            assert 5 < len(samples) <= 64
            assert samples[-5].get("incident_observed")
            assert any(s["thread_cpu_ns"] is not None for s in samples)
            assert any(s["states"].get("waiting") for s in samples)
        finally:
            if child.poll() is None:
                child.terminate()


@pytest.mark.skipif(
    os.getenv("ANTFLY_TEST_PARK_ORDERED_COMMIT") != "1"
    and os.getenv("ANTFLY_TEST_PARK_ORDERED_ROWS") != "1"
    and os.getenv("ANTFLY_TEST_PARK_ORDERED_PROJECTION") != "1",
    reason="requires a local Raft server built with -Dstatement-terminal-trace=true -Dstatement-test-faults=true",
)
def test_ordered_storage_managed_isolation(stateful_api):
    """A sleeping storage worker must not stall unrelated table progress."""
    api = stateful_api
    assert os.environ["ANTFLY_E2E_DISABLE_PROCESS_REUSE"] == "1"
    assert not os.getenv("ANTFLY_STATEFUL_URL")
    assert api.uses_stateful_raft
    stages = [
        operation
        for operation in ("commit", "rows", "projection")
        if os.getenv(f"ANTFLY_TEST_PARK_ORDERED_{operation.upper()}") == "1"
    ]
    assert len(stages) == 1, "select exactly one ordered worker to park"
    stage = stages[0].encode()
    missing_hold = (
        f"ordered {stages[0]} hold never started, requires -Dstatement-test-faults=true"
    )
    resumed = b"ordered " + stage + b" resumed"
    parked, sibling = "hourly_parked", "hourly_sibling"
    hours, _ = hourly_fields()
    query = hourly_query(hours, "h", 0, True, False)
    groups = {}
    for name in (parked, sibling):
        # Only a single-range table guarantees a direct row entry for
        # the whole batch. Keep the sibling's distributed path unchanged.
        shards = 1 if stage == b"rows" and name == parked else 4
        config, _ = hourly_config(shards, "indexed")
        path = f"/tables/{name}"
        finish_create_table(api, name, api._request("POST", path, config))
        probe = api.s.post(api.url + path + "/query", json=query, timeout=10)
        groups[name] = fresh_roster(probe, shards)

    assert groups[parked].isdisjoint(groups[sibling])
    docs = {
        f"{prefix}{i}": {"at": f"2026-12-01T{i:02}:00:00Z"}
        for i, prefix in enumerate(["*", "7", "K", "T", "m", "y", "Ö", "ѐ", "愛", "𐌰"])
    }

    def check_outcome(completion, *, resumed_at=None):
        response, returned_at = completion
        # The deliberate delay can exceed the decision probe deadline if
        # the worker owns the coordinator. Never retry a stateless batch.
        if response.status_code == 409:
            if stage == b"rows":
                # The single-range request can time out after proposal.
                # Check eventual delivery below without replaying it.
                assert response.text.strip() == "write outcome unknown"
                return
            outcome = response.json()
            assert outcome["code"] == "transaction_outcome_unknown"
            assert outcome["retryable"] is False
        elif response.status_code == 202:
            assert response.json()["status"] == "committed_pending"
        else:
            assert response.status_code in (200, 201), response.text[:500]
            assert resumed_at is not None and returned_at >= resumed_at, (
                "full_index acknowledged before ordered apply resumed",
                returned_at,
                resumed_at,
            )
            assert response.json()["status"] == "committed"

    def verify_index(name, expected, deadline):
        # Allow a previously published view while other ranges catch up.
        # A served response must always be complete and use the same
        # owners. Once caught up, no stale or mixed bins are legal.
        while True:
            remaining = deadline - time.monotonic()
            assert remaining > 0, "index did not catch up"
            proof = api.s.post(
                api.url + f"/tables/{name}/query",
                json=query,
                timeout=min(8, remaining),
            )
            assert fresh_roster(proof, len(groups[name])) == groups[name]
            view, issue = hourly_query_result(proof.json())
            assert issue is None, issue
            buckets = view["aggregations"]["h"].get("buckets", [])
            assert exact_hourly_total(view, sum(b["doc_count"] for b in buckets))
            caught_up = all(
                item["freshness"]["caught_up"] for item in view["shard_reads"]
            )
            if caught_up:
                assert not list(histogram_errors("h", buckets, expected)), (
                    buckets,
                    expected,
                )
                assert (
                    view["profile"]["aggregation_execution"] == "materialized_temporal"
                )
                return
            time.sleep(0.01)

    def write():
        # An independent session avoids serializing on the API helper lock.
        response = requests.post(
            api.url + f"/tables/{parked}/batch",
            headers=api.s.headers,
            json={"inserts": docs, "sync_level": "full_index"},
            timeout=40,
        )
        # Bound the log prefix as soon as the request returns. Polling
        # the Future from the sibling loop can miss an early success.
        return response, api._server.data_log_path.stat().st_size

    with (
        sample_parked_worker(api._server),
        api._server.data_log_path.open("rb") as trace,
        ThreadPoolExecutor(1) as pool,
    ):
        origin = trace.seek(0, 2)
        pending = pool.submit(write)
        deadline = time.monotonic() + 25
        evidence = b""
        while not (
            hold := re.search(
                b"ordered " + stage + rb" parked group=(\d+) index=(\d+)\b", evidence
            )
        ):
            if pending.done():
                check_outcome(pending.result())
            assert time.monotonic() < deadline, missing_hold
            evidence += trace.read()
            time.sleep(0.01)
        assert int(hold[1]) in groups[parked]
        marker = re.compile(
            resumed + rb" group=" + hold[1] + rb" index=" + hold[2] + rb"\b"
        )
        started = time.monotonic()
        for version in range(3):
            row = {"at": f"2026-12-01T{version:02}:00:00Z"}
            result = api.batch_write_with_timeout(
                sibling, inserts={"a": row}, sync_level="full_index", timeout_s=8
            )
            assert result["status"] == "committed", result
            barrier = api.s.get(
                api.url + f"/tables/{sibling}/documents/a",
                params={"consistency": "read_index"},
                timeout=8,
            )
            assert barrier.status_code == 200 and barrier.json() == row
            verify_index(sibling, {hours[version]: 1}, started + 10)
        if stage == b"rows":
            # The projection has committed, but the worker still owns the
            # row effect. No reader may see that unapplied prefix.
            before = api.s.post(
                api.url + f"/tables/{parked}/query", json=query, timeout=8
            )
            assert fresh_roster(before, 1) == groups[parked]
            snapshot, issue = hourly_query_result(before.json())
            assert issue is None, issue
            assert exact_hourly_total(snapshot, 0)
            assert not snapshot["aggregations"]["h"].get("buckets")
        evidence += trace.read()
        assert time.monotonic() - started < 10
        assert resumed not in evidence
        completion = pending.result(timeout=40)
        deadline = time.monotonic() + 30
        while not (release := marker.search(evidence)):
            assert time.monotonic() < deadline
            evidence += trace.read()
            time.sleep(0.01)
        check_outcome(completion, resumed_at=origin + release.end())
        for key, row in docs.items():
            while True:
                try:
                    assert api.lookup_key(parked, key) == row
                    break
                except requests.HTTPError as exc:
                    if exc.response is None or exc.response.status_code != 404:
                        raise
                assert time.monotonic() < deadline
                time.sleep(0.02)
        verify_index(parked, Counter(row["at"] for row in docs.values()), deadline)
        if os.getenv("ANTFLY_LOG_FLIGHT_RECORDER") == "1":
            # Only this disposable fixture has a deliberately blocked worker.
            # Require evidence from the metric refresher, independently of
            # terminal tracing and without forwarding arbitrary log lines.
            expected_op = (
                "consensus_projection" if stage == b"projection" else "consensus_apply"
            )
            deadline = time.monotonic() + 45
            while True:
                evidence += trace.read()
                if parked_worker_recorded(
                    evidence, expected_op, int(hold[1]), int(hold[2])
                ):
                    break
                assert time.monotonic() < deadline, "missing ordered worker evidence"
                time.sleep(0.25)
            metrics = requests.get(
                api._server.health_url + "/metrics", timeout=10, allow_redirects=False
            )
            metrics.raise_for_status()
            for kind in (expected_op, "consensus_queue"):
                assert re.search(
                    rf'^antfly_operation_duration_seconds_count\{{operation="{kind}"\}} [1-9]',
                    metrics.text,
                    re.MULTILINE,
                )


def parked_worker_recorded(evidence, operation, group, position):
    slow = set()
    captured = set()
    for line in evidence.splitlines():
        index = line.find(b'{"event":')
        if index < 0:
            continue
        try:
            event = json.loads(line[index:])
        except (ValueError, UnicodeError):
            continue
        if event.get("event") == "flight_recorder":
            assert 0 < event["total"] <= 128
            assert len(event["events"]) <= 8
            captured.update(
                (sample["end_ns"], sample["wall_ns"])
                for sample in event["events"]
                if sample["op"] == operation
                and sample.get("apply_index") == position
                and sample.get("shard") == group
                and sample["wall_ns"] >= 9_000_000_000
            )
        elif (
            event.get("event") == "slow_operation"
            and event.get("operation") == operation
            and event.get("shard") == group
            and event.get("apply_index") == position
        ):
            assert event["wall_ns"] >= 9_000_000_000
            assert event["queued_ns"] >= 0
            cpu = event["thread_cpu_ns"]
            if cpu is not None:
                assert cpu < event["wall_ns"] // 2
            slow.add((event["start_ns"] + event["wall_ns"], event["wall_ns"]))
    return bool(slow & captured)


@pytest.mark.skipif(
    bool(os.getenv("ANTFLY_STATEFUL_URL")), reason="requires a disposable local root"
)
@pytest.mark.fresh_antfly_process(raft_data_config={}, enroll_store_root=False)
def test_statement_late_enrollment(stateful_api):
    """Registration cannot activate a table. Enrollment resumes the same CREATE."""
    api = stateful_api
    assert api.uses_stateful_raft and api._server.root_enrollment_ns is None
    name = "hourly_late_enrollment"
    path = f"/tables/{name}"
    config, _ = hourly_config(2, "distributed")
    pending = api.s.post(api.url + path, json=config, timeout=60)
    assert pending.status_code == 202, pending.status_code
    assert pending.json()["status"] == "committed_visibility_pending"
    api._created_tables.add(name)

    def observe_pending():
        table = api._check(api._request("GET", path))
        assert table["statement_ready"] is False
        assert int(table["table_id"]) > 0
        return table["table_id"]

    identity = observe_pending()
    # The committed response can precede the first reconciliation attempt.
    with api._server.metadata_log_path.open("rb") as log:
        assert wait_until(
            lambda: any(
                b"err=StatementStoreRootEnrollmentRequired" in line for line in log
            ),
            timeout_s=10,
            interval_s=0.1,
        )
    with api._server.data_log_path.open("rb") as log:
        assert not any(b"operation=runLeannReplicationJob" in line for line in log)
    api.restart_server()
    assert observe_pending() == identity
    api._server.enroll_local_root()
    ready = finish_create_table(api, name, pending)
    assert ready["table_id"] == identity and ready["statement_ready"] is True
    hours, _ = hourly_fields()
    query = hourly_query(hours, "h", 0, False, False)
    response = api._request("POST", path + "/query", query)
    fresh_roster(response, 2)
    result, issue = hourly_query_result(api._check(response))
    assert issue is None and exact_hourly_total(result, 0)


@pytest.mark.skipif(
    bool(os.getenv("ANTFLY_STATEFUL_URL")), reason="requires a disposable local root"
)
@pytest.mark.fresh_antfly_process(raft_data_config={})
@pytest.mark.parametrize("create_late", [False, True], ids=["initial", "late"])
def test_hourly_index_activation_write(stateful_api, create_late):
    api = stateful_api
    assert api.uses_stateful_raft and api._server.root_enrollment_ns is not None
    hours, _ = hourly_fields()
    name = f"hourly_activation_{time.time_ns()}"
    path = f"/tables/{name}"
    config, recipe = hourly_config(1, "backfill" if create_late else "indexed")
    finish_create_table(api, name, api._request("POST", path, config))
    assert api.get_table(name).get("statement_ready") is True
    confirm_batch(api, name, {"first": {"at": hours[0]}}, indexed=not create_late)
    if create_late:
        api._request("POST", path + "/indexes/counts", recipe).raise_for_status()

    def verify(total):
        deadline = time.monotonic() + 30
        while True:
            response = api._request(
                "POST", path + "/query", hourly_query(hours, "h", 0, False, False)
            )
            result, issue = hourly_query_result(api._check(response))
            assert issue is None, issue
            assert result["status"] == 200
            statement_read_time(result, 1, "published")
            assert exact_hourly_total(result, total)
            buckets = result["aggregations"]["h"]["buckets"]
            assert not list(histogram_errors("h", buckets, {hours[0]: 1}))
            route = result["profile"]["aggregation_execution"]
            if route == "materialized_temporal":
                return
            assert time.monotonic() < deadline, route
            time.sleep(0.1)

    verify(1)
    confirm_batch(api, name, {"missing": {"other": hours[0]}}, indexed=True)
    verify(2)

    # The original installed route may itself have included counts.
    # A drop must also permit a write before any replacement exists.
    api.delete_index(name, "counts")
    confirm_batch(api, name, {"after_drop": {"other": hours[0]}}, indexed=False)
    api._request("POST", path + "/indexes/counts", recipe).raise_for_status()
    verify(3)
