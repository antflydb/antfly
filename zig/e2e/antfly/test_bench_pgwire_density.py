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

from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from functools import partial
from threading import Event
from types import SimpleNamespace

import pytest


def test_turnover_execution_failure_is_counted_separately_after_sync():
    from io import BytesIO

    pytest.importorskip("psycopg")
    from bench_pgwire_density import frame, run_open_loop
    from bench_pgwire_turnover import query_error

    outcomes = iter([b"XX000", b"53300", None])

    def execute(_):
        code = next(outcomes)
        if code:
            query_error(
                BytesIO(frame(b"Z", b"I")),
                b"SERROR\0C" + code + b"\0Mexample\0\0",
                waiting_for_slot=code == b"53300",
            )

    with ThreadPoolExecutor(1) as workers:
        result = run_open_loop(workers, [None], 3, 1, 3, execute=execute)
    assert result["completed"] == 1
    assert result["failed_by_sqlstate"] == {"XX000": 1}
    assert result["refused_by_sqlstate"] == {"53300": 1}


def test_open_loop_counts_offers_independently_of_replies():
    psycopg = pytest.importorskip("psycopg")
    from bench_pgwire_density import run_open_loop

    class DeferredWorker:
        # Hold the worker until the producer has finished. This makes queue
        # overflow and the exact number of replies independent of wall time.
        def submit(self, fn, client):
            return SimpleNamespace(result=partial(fn, client))

    class Client:
        calls = 0

        def execute(self, sql):
            assert sql == "SELECT 1"
            self.calls += 1
            if self.calls == 2:
                raise psycopg.errors.TooManyConnections()
            return SimpleNamespace(fetchone=lambda: (1,))

    result = run_open_loop(DeferredWorker(), [Client()], 5, 0.01, 2)
    assert result["offered"] == 5
    assert result["started"] == result["peak_queued"] == 2
    assert result["completed"] == result["refused"] == 1
    assert result["refused_by_sqlstate"] == {"53300": 1}
    assert result["dropped"] == 3
    assert result["client_queue"]["count"] == result["start_to_reply"]["count"] == 2
    assert result["offer_to_completion"]["count"] == 1
    assert result["first_success_ms"] is not None


@pytest.mark.parametrize("keep_query_in_flight", [False, True])
def test_completion_requires_overlapping_queries(monkeypatch, keep_query_in_flight):
    psycopg = pytest.importorskip("psycopg")
    from bench_pgwire_density import complete_under_pressure

    monkeypatch.setattr(psycopg, "ClientCursor", nullcontext)
    in_flight, committed, rolled_back = Event(), Event(), Event()

    def refuse(sql):
        assert sql == "SELECT 1"
        if keep_query_in_flight:
            assert in_flight.wait(5)
        raise psycopg.errors.TooManyConnections()

    def query(sql):
        assert sql == "SELECT 1"
        in_flight.set()
        assert committed.wait(5) and rolled_back.wait(5)
        return SimpleNamespace(fetchone=lambda: (1,))

    held = SimpleNamespace(
        execute=lambda sql: committed.set() if sql == "COMMIT" else None
    )
    peer = SimpleNamespace(
        execute=lambda sql: rolled_back.set() if sql == "ROLLBACK" else None
    )
    clients = [SimpleNamespace(execute=refuse)]
    if keep_query_in_flight:
        clients.append(SimpleNamespace(execute=query))
    args = SimpleNamespace(queries=1, offer_interval_ms=1, offer_queue=2)
    with ThreadPoolExecutor(len(clients) + 2) as workers:
        if not keep_query_in_flight:
            with pytest.raises(
                RuntimeError, match="overlapping both COMMIT and ROLLBACK"
            ):
                complete_under_pressure(workers, held, peer, clients, args)
            return
        result = complete_under_pressure(workers, held, peer, clients, args)
    assert result["commit_overlapping_queries"] == 1
    assert result["peer_rollback_overlapping_queries"] == 1
    assert result["arrivals"]["completed"] == result["arrivals"]["refused"] == 1


def test_admission_matrix_runs_all_policies_in_each_scenario(monkeypatch, capsys):
    import json
    import sys

    pytest.importorskip("psycopg")
    import bench_pgwire_turnover as turnover

    monkeypatch.setattr(
        sys,
        "argv",
        ["turnover", "--binary", "antfly", "--admission-experiment", "--rounds", "2"],
    )
    monkeypatch.setattr(
        turnover,
        "trial",
        lambda _, policy, workload, hold, depth: dict(
            policy=policy, workload=workload, hold_ms=hold, waiter_capacity=depth
        ),
    )
    turnover.main()
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(rows) == 36
    for round_number in (1, 2):
        for workload in ("single", "mixed", "overload"):
            for hold in (2, 40):
                assert [
                    r["policy"]
                    for r in rows
                    if (r["round"], r["workload"], r["hold_ms"])
                    == (round_number, workload, hold)
                ] == (
                    ["fifo", "admission", "counted"]
                    if round_number == 1
                    else ["admission", "counted", "fifo"]
                )


def test_headroom_matrix_compares_identical_workloads_at_both_queue_depths(
    monkeypatch, capsys
):
    import json
    import sys

    pytest.importorskip("psycopg")
    import bench_pgwire_turnover as turnover

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "turnover",
            "--binary",
            "antfly",
            "--headroom-experiment",
            "--hold",
            "long",
            "--rounds",
            "1",
        ],
    )

    def trial(args, policy, workload, hold, depth):
        assert args.clients == 40
        assert args.control_a_interval_ms == 1900
        return {"trial": (policy, workload, hold, depth)}

    monkeypatch.setattr(turnover, "trial", trial)
    turnover.main()
    rows = [
        tuple(json.loads(line)["trial"])
        for line in capsys.readouterr().out.splitlines()
    ]
    assert len(rows) == 18
    assert set(rows) == {
        (policy, workload, 40, depth)
        for policy in ("fifo", "admission", "headroom")
        for workload in ("single", "mixed", "overload")
        for depth in (8, 32)
    }
