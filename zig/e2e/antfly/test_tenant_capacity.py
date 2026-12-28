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

"""Test the read-only deployment runner without using an external controller."""

import hashlib
import json
import secrets
import sys
import time
from pathlib import Path

import pytest
import requests
import tenant_capacity as runner
from tenant_evidence import ControllerRecords

ROOTS = [f"https://{h}.example.com/db/v1" for h in "abc"]
INVENTORY = {
    "ingress": dict(zip(ROOTS, "abc", strict=True)),
    "replicas": {"docs": ["a", "d", "e"], "grants": ["b", "d", "e"]},
    "data_probes": {h: f"https://{h}.example.com/db/v1" for h in "de"},
}


def test_migration_counters_and_limits():
    from tenant_migration_capacity import Latencies, MigrationSample, check_limits

    values = iter([(100, 13), (220, 94), (125, 144)])
    stats = MigrationSample([lambda: next(values)])
    stats.sample()

    def reply(tenant, recall):
        return {
            "index_stats": {"plan": "hbc", "recall_at_k": recall},
            "responses": [{"hits": {"hits": [{"_source": {"label": tenant}}]}}],
        }

    for tenant in ("t0", "t3"):
        stats.record(tenant, reply(tenant, 1), 5)
    for body in (reply("t3", 1), reply("t0", 0.5)):
        with pytest.raises(AssertionError):
            stats.record("t0", body, 4)
    run = stats.finish(2, {"other_p99_ms": 2.5})
    assert run["hot_indexed_reads"] == 1
    assert run["written_bytes"] == 131 and run["rss_growth_bytes"] == 120
    assert run["other_p99_ratio"] == 2 and run["qps"] == 1
    report = {"phases": {"copying": run}, "write_amplification": 10.0}
    check_limits(
        report, {"min_qps": 1, "max_other_p99_ratio": 2, "max_write_amplification": 10}
    )
    for bad in [
        {"max_write_amplification": 9},
        {"min_qps": 2},
        {"max_other_p99_ratio": 1},
        {"max_peak_rss_bytes": 210},
    ]:
        with pytest.raises(AssertionError):
            check_limits(report, bad)
    with pytest.raises(ValueError):
        check_limits(report, {"max_typo": 1})
    latency = Latencies()
    for n in range(100000):
        latency.add(n)
    assert latency.p99() == 99000 and len(latency.hist) <= 5200


def test_only_load_time_counts_towards_duration(monkeypatch):
    from types import SimpleNamespace

    elapsed = 0

    def post(session, url, *, headers, **kwargs):
        nonlocal elapsed
        tenant = headers["tenant"]
        denied = tenant == "ungranted"
        elapsed += 100 if denied else 1
        return SimpleNamespace(
            status_code=403 if denied else 200,
            json=lambda: {} if denied else {"rows": [[tenant, tenant]]},
        )

    monkeypatch.setattr(requests.Session, "post", post)
    monkeypatch.setattr(runner, "time", SimpleNamespace(monotonic=lambda: elapsed))
    report = runner.measure(
        ROOTS[:1], 3, 1, lambda tenant: {"tenant": tenant}, duration_seconds=10
    )
    assert [p["elapsed"] for p in report] == [3, 6, 3, 6]


def test_capacity_counts_snapshot_restarts(monkeypatch):
    attempts = 0

    def post(session, url, *, headers, **kwargs):
        nonlocal attempts
        tenant = headers["tenant"]
        response = requests.Response()
        if tenant == "ungranted":
            response.status_code, body = 403, {}
        elif tenant == "t1" and attempts == 0:
            response.status_code, body = 409, {"code": "40001", "retryable": True}
            attempts += 1
        else:
            response.status_code, body = 200, {"rows": [[tenant, tenant]]}
        response._content = json.dumps(body).encode()
        return response

    monkeypatch.setattr(requests.Session, "post", post)
    report = runner.measure(ROOTS[:1], 3, 1, lambda tenant: {"tenant": tenant})
    assert [p["retries"] for p in report] == [1, 0]
    assert [p["reads"] for p in report] == [3, 6]


def test_offline_check_matches_rotating_load_driver(monkeypatch):
    from itertools import count
    from types import SimpleNamespace

    from tenant_qualification import verify_passes

    def post(session, url, *, headers, **kwargs):
        tenant = headers["tenant"]
        denied = tenant == "ungranted"
        return SimpleNamespace(
            status_code=403 if denied else 200,
            json=lambda: {} if denied else {"rows": runner.expected_rows(tenant, 4)},
        )

    ticks = count()
    monkeypatch.setattr(requests.Session, "post", post)
    monkeypatch.setattr(
        runner, "time", SimpleNamespace(monotonic=lambda: next(ticks) / 1000)
    )
    passes = runner.measure(
        ROOTS, 11, 5, lambda tenant: {"tenant": tenant}, rounds=3, rows_per_tenant=4
    )
    policy = {
        "rounds": 3,
        "tenants": 11,
        "rows_per_tenant": 4,
        "clients": 5,
        "duration_seconds": 0.01,
        "min_qps": 1,
        "max_retries": 0,
        "max_p99_ms": 1000,
        "max_other_p99_ratio": 100,
    }
    measured = verify_passes(json.loads(json.dumps(passes)), policy, len(ROOTS))
    assert measured == sum(p["elapsed"] for p in passes)
    passes[-1]["per_endpoint"] = passes[1]["per_endpoint"]
    with pytest.raises(ValueError, match="ingress"):
        verify_passes(passes, policy, len(ROOTS))


def test_zone_quorum_checked_before_load():
    zones = dict(zip("abcde", "abcde", strict=True))
    for bad in (
        {"a": "z"},
        {**zones, "b": " A "},
        {**zones, "e": "D"},
        {**zones, "d": ""},
    ):
        with pytest.raises(ValueError, match="zone"):
            runner.outage_plan(
                ROOTS, {**INVENTORY, "zones": bad}, [], [], complete=True
            )
    placement, _ = runner.outage_plan(
        ROOTS, {**INVENTORY, "zones": {**zones, "e": "C"}}, [], [], complete=True
    )
    assert placement["zones"] == 4


def test_complete_outage_plan():
    _, plan = runner.outage_plan(ROOTS, INVENTORY, [], [], complete=True)
    assert [h for h, _, _ in plan] == list("abcde")
    assert plan[3:] == [(k, None, v) for k, v in INVENTORY["data_probes"].items()]
    _, single = runner.outage_plan(ROOTS, INVENTORY, [], ["e"])
    assert single == plan[-1:]
    for replacement in [
        {"replicas": {"grants": ["d", "e"]}},
        {"data_probes": {}},
        {"data_probes": {"d": ROOTS[0]}},
        {"data_probes": {"d": "http://d.example.com/db/v1"}},
        {"data_probes": {"a": "https://x.example.com/db/v1"}},
    ]:
        with pytest.raises(ValueError):
            runner.outage_plan(
                ROOTS, {**INVENTORY, **replacement}, [], [], complete=True
            )
    with pytest.raises(ValueError):
        runner.outage_plan(ROOTS, INVENTORY, ROOTS[:1], [], complete=True)


def test_data_listener_is_credential_free(monkeypatch):
    def check(status):
        def get(session, url, **kwargs):
            assert not session.trust_env and not session.auth
            assert "headers" not in kwargs and not kwargs["allow_redirects"]
            assert url == ROOTS[0] + "/status"
            if isinstance(status, Exception):
                raise status
            response = requests.Response()
            response.status_code = status
            response._content_consumed = True
            return response

        monkeypatch.setattr(requests.Session, "get", get)
        return runner.probe_data_listener(ROOTS[0])

    assert check(401) == check(200) == "ok"
    assert check(503) == "unavailable"
    assert check(requests.ConnectionError()) == "offline"
    with pytest.raises(requests.exceptions.SSLError):
        check(requests.exceptions.SSLError())
    with pytest.raises(RuntimeError):
        check(302)


def test_outage_counts_only_interior_rounds(monkeypatch, capsys):
    states = iter(
        [
            "ok",
            "offline",
            "offline",
            "offline",
            "unavailable",
            "offline",
            "offline",
            "offline",
            "offline",
            "ok",
        ]
    )
    monkeypatch.setattr(runner, "probe_data_listener", lambda _: next(states))
    monkeypatch.setattr(runner, "probe_outage_endpoint", lambda *a, **kw: "ok")
    result = runner.observe_outage(
        ROOTS, None, None, data_root=ROOTS[0], minimum=0.001, clients=6
    )
    assert result["data_root"] == ROOTS[0]
    log = capsys.readouterr()
    assert ROOTS[0] not in log.out + log.err
    ready, confirmed, finished = log.out.splitlines()
    assert ready == "tenant_outage_ready data"
    assert confirmed == "tenant_outage_confirmed data"
    assert json.loads(finished.removeprefix("tenant_outage ")) == {
        k: v for k, v in result.items() if k not in ("data_root", "endpoint")
    }
    assert result["during_checks"] == [2, 2, 2]
    assert result["verified_pairs"] == [4, 4, 4]
    assert result["verified_tenants"] == [1, 1, 1]


def test_measure_each_maintenance_process_before_aggregation():
    from tenant_migration_capacity import (
        COUNTERS,
        FOLD_COUNTERS,
        check_limits,
        counter_delta,
    )

    start = dict.fromkeys(COUNTERS, 10)
    end = dict.fromkeys(COUNTERS, 42)
    delta = counter_delta({"a": start, "b": start}, {"a": end, "b": end})
    assert delta["lsm_wal_bytes"] == 64
    old = dict.fromkeys(COUNTERS - FOLD_COUNTERS, 10)
    legacy = counter_delta({"a": old}, {"a": old}, legacy=True)
    assert legacy.keys() == old.keys()
    with pytest.raises(ValueError):
        counter_delta({"a": old}, {"a": old})
    with pytest.raises(ValueError):
        counter_delta({"a": old}, {"a": end}, legacy=True)
    with pytest.raises(ValueError, match="reset"):
        counter_delta(
            {"a": start, "b": start}, {"a": end, "b": dict(end, raft_bytes=0)}
        )
    with pytest.raises(ValueError):
        counter_delta({"a": start}, {"b": end})
    with pytest.raises(AssertionError):
        check_limits({"counters": delta}, {"max_lsm_wal_bytes": 63})
    with pytest.raises(AssertionError):
        check_limits({"moves_per_second": 3}, {"min_moves_per_second": 4})


def test_serial_comparison_keeps_one_workload_and_reverses_order(tmp_path, monkeypatch):
    import compare_tenant_raft as compare

    old, new = tmp_path / "old", tmp_path / "new"
    for binary in (old, new):
        binary.write_text(binary.name)
    dest = tmp_path / "trial"
    monkeypatch.setattr(
        sys, "argv", ["compare", str(old), str(new), str(dest), "--legacy-baseline"]
    )
    visits = []

    def trial(command, cwd, env, check):
        assert check and command[-1].endswith("::test_tenant_migration_capacity")
        binary = Path(env["ANTFLY_BIN"])
        assert env["ANTFLY_MIGRATION_LEGACY_COUNTERS"] == (
            "1" if binary == old else "0"
        )
        visits.append(binary)
        phase = {"reads": 4, "seconds": 2, "other_p99_ms": 10, "min_recall_at_1": 1}
        report = {
            "control": env["ANTFLY_MIGRATION_CONTROL"],
            "tenants": 1000,
            "rows_per_relation": 512,
            "minimum_seconds": 10,
            "transfers": {},
            "moved": 1024,
            "source_bytes": 100,
            "written_bytes": 200,
            "moves_per_second": len(visits),
            "counters": {"raft_bytes": 8, "raft_checkpoint_bytes": 5},
            "phases": {"baseline": phase, "validation": phase},
        }
        Path(env["ANTFLY_MIGRATION_REPORT"]).write_text(json.dumps(report))

    monkeypatch.setattr(compare.subprocess, "run", trial)
    compare.main()
    assert visits == [old, new, new, old]
    medians = json.loads((dest / "medians.json").read_text())
    assert medians["before"]["rows_per_second"] == 2.5
    assert medians["after"]["foreground_qps"] == 2


def test_outage_covers_non_coprime_populations(monkeypatch):
    states = iter(["ok"] + ["offline"] * 20 + ["ok"])
    monkeypatch.setattr(runner, "probe_data_listener", lambda _: next(states))
    monkeypatch.setattr(runner, "probe_outage_endpoint", lambda *a, **kw: "ok")
    result = runner.observe_outage(
        ROOTS,
        None,
        None,
        data_root=ROOTS[0],
        minimum=0.001,
        clients=6,
        tenants=25,
        min_tenants_per_ingress=25,
    )
    assert result["verified_tenants"] == [25] * len(ROOTS)


@pytest.fixture
def controller(tmp_path):
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

    key = MLDSA87PrivateKey.generate()
    public = tmp_path / "operator.pem"
    public.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    placement = tmp_path / "inventory.json"
    events = tmp_path / "outages.json"

    def sign(path, obj):
        data = json.dumps(obj).encode()
        path.write_bytes(data)
        Path(str(path) + ".sig").write_bytes(
            key.sign(data, context=obj["kind"].encode("ascii"))
        )

    sign(
        placement,
        {
            "kind": "antfly-tenant-placement-v1",
            "deployment": "staging",
            "valid_from_unix": time.time() - 1000,
            "valid_until_unix": time.time() + 600,
            "inventory": INVENTORY,
        },
    )
    return public, placement, events, sign


def test_signed_records_require_current_run_and_placement(controller):
    public, placement, events, sign = controller
    verifier = ControllerRecords(public, placement)
    now = time.time()
    observation = {
        "host": "a",
        "ready_unix": now - 20,
        "offline_unix": now - 16,
        "confirmed_unix": now - 10,
        "recovered_unix": now,
    }
    entry = {"event_id": "one", "host": "a", "down_unix": now - 17, "up_unix": now - 5}
    record = {
        "kind": "antfly-tenant-outages-v1",
        **verifier.challenge,
        "events": [entry],
    }
    sign(events, record)
    with pytest.raises(ValueError, match="run"):
        ControllerRecords(public, placement).verify_outages(events, [observation])
    for change in [
        {"deployment": "somewhere-else"},
        {"placement_sha256": "0" * 64},
        {"events": []},
        {"events": [entry, entry]},
        *(
            {"events": [{**entry, **bad}]}
            for bad in [
                {"host": "b"},
                {"down_unix": now - 15},
                {"up_unix": now + 1},
                {"up_unix": now - 11},
                {"down_unix": now - 21},
                {"down_unix": True},
            ]
        ),
    ]:
        sign(events, {**record, **change})
        with pytest.raises(ValueError):
            verifier.verify_outages(events, [observation])
    # Both observations are otherwise valid. The controller cannot attest
    # to two independent outages with the same host or event ID.
    second = {k: v + 20 if k.endswith("_unix") else "b" for k, v in observation.items()}
    for other in ({**entry, "host": "b"}, {**entry, "event_id": "two"}):
        sign(events, {**record, "events": [entry, other]})
        with pytest.raises(ValueError, match="distinct"):
            verifier.verify_outages(events, [observation, second])
    events.write_text(json.dumps(record))
    with pytest.raises(ValueError, match="signature"):
        verifier.verify_outages(events, [observation])
    sign(placement, {**json.loads(placement.read_bytes()), "valid_until_unix": now - 1})
    with pytest.raises(ValueError, match="validity"):
        ControllerRecords(public, placement)
    placement.write_bytes(placement.read_bytes() + b" ")
    with pytest.raises(ValueError, match="signature"):
        ControllerRecords(public, placement)


def test_deployment_gate(controller, tmp_path, monkeypatch, capsys):
    from types import SimpleNamespace

    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey
    from tenant_qualification import main as check_release
    from tenant_qualification import verify

    public, placement, events, sign = controller
    pinned_inventory = {**INVENTORY, "zones": dict(zip("abcde", "abcde", strict=True))}
    sign(
        placement,
        {
            **json.loads(placement.read_bytes()),
            "revision": "rev1",
            "inventory": pinned_inventory,
        },
    )
    key = MLDSA87PrivateKey.generate()
    private = tmp_path / "measure.pem"
    private.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    pinned = tmp_path / "measure-public.pem"
    pinned.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    report = tmp_path / "report.json"
    secret = secrets.token_hex(32)
    monkeypatch.setenv("ANTFLY_TENANT_CAPACITY_SECRET", secret)
    argv = [
        "tenant_capacity",
        "--qualify-deployment",
        str(public),
        "--challenge-output",
        str(tmp_path / "challenge.json"),
        "--placement",
        str(placement),
        "--host-events",
        str(events),
        "--report",
        str(report),
        "--report-signing-key",
        str(private),
        "--tenants",
        "100",
        "--duration-seconds",
        "1",
        "--min-qps",
        "10",
        "--max-p99-ms",
        "400",
        "--max-retries",
        "0",
        "--max-other-p99-ratio",
        "2",
    ]
    for root in ROOTS:
        argv.extend(["--endpoint", root])
    monkeypatch.setattr(sys, "argv", argv)
    seen = []
    start_time = time.time() - 200
    clock = [start_time]
    monkeypatch.setattr(runner, "time", SimpleNamespace(time=lambda: clock[0]))

    def observe(roots, index, headers, *, data_root, **kwargs):
        assert kwargs["min_tenants_per_ingress"] == 25
        seen.append((index, data_root))
        start = start_time + 20 * len(seen)
        checks = [0 if i == index else 25 for i in range(3)]
        return {
            "endpoint": index,
            "data_root": data_root,
            "verified_pairs": [n * 2 for n in checks],
            "clients": 6,
            "verified_tenants": checks,
            "verified_rows": sum(checks) * 2,
            "observed_offline_s": 7,
            "during_checks": checks,
            "pairs_per_second": sum(checks) * 2 / 7,
            "peer_max_probe_gap_s": [1 if n else 0 for n in checks],
            "ready_unix": start,
            "offline_unix": start + 2,
            "confirmed_unix": start + 9,
            "recovered_unix": start + 12,
        }

    def measure(*args, **kwargs):
        challenge = next(
            json.loads(line.split(" ", 1)[1])
            for line in capsys.readouterr().out.splitlines()
            if line.startswith("tenant_controller_challenge ")
        )
        assert json.loads((tmp_path / "challenge.json").read_bytes()) == challenge
        assert (
            challenge["placement_sha256"]
            == hashlib.sha256(placement.read_bytes()).hexdigest()
        )
        records = [
            {
                "host": h,
                "event_id": f"event-{h}",
                "down_unix": start_time + 1 + 20 * i,
                "up_unix": start_time + 10 + 20 * i,
            }
            for i, h in enumerate("abcde", 1)
        ]
        sign(
            events, {"kind": "antfly-tenant-outages-v1", **challenge, "events": records}
        )
        clock[0] = time.time() - 10
        return [
            {
                "round": 0,
                "hot": hot,
                "clients": 6,
                "tenants": 100,
                "rows_per_tenant": 1,
                "reads": 200 if hot else 100,
                "other_reads": 99,
                "verified_rows": 200 if hot else 100,
                "elapsed": 8 if hot else 4,
                "per_endpoint": [66, 68, 66] if hot else [34, 33, 33],
                "other_p99_ms": 110 if hot else 100,
                "other_p99_ratio": 1.1 if hot else 1,
                "qps": 25,
                "retries": 0,
                "per_endpoint_p99_ms": [300] * 3,
            }
            for hot in (False, True)
        ]

    monkeypatch.setattr(runner, "observe_outage", observe)
    monkeypatch.setattr(runner, "measure", measure)
    with pytest.raises(SystemExit):
        runner.main()
    assert not seen and not report.exists()
    argv.extend(["--min-outage-pairs-per-second", "5"])
    with pytest.raises(SystemExit):
        runner.main()
    assert not seen and not report.exists()
    argv.extend(["--min-outage-tenants-per-ingress", "25"])
    runner.main()
    assert seen == [
        (0, None),
        (1, None),
        (2, None),
        *[(None, url) for url in INVENTORY["data_probes"].values()],
    ]
    result = json.loads(report.read_bytes())
    assert secret not in report.read_text()
    assert result["placement"]["source"] == "signed_controller_records"
    assert (
        result["placement"]["records"]["events_sha256"]
        == hashlib.sha256(events.read_bytes()).hexdigest()
    )
    assert [item["operator_event_id"] for item in result["outages"]] == [
        f"event-{h}" for h in "abcde"
    ]

    policy = {
        "revision": "rev1",
        "deployment": "staging",
        "max_age_seconds": 300,
        "rounds": 1,
        "duration_seconds": 10,
        "clients": 6,
        "tenants": 100,
        "rows_per_tenant": 1,
        "min_qps": 20,
        "max_p99_ms": 350,
        "max_retries": 0,
        "max_other_p99_ratio": 1.2,
        "min_offline_seconds": 5,
        "max_peer_gap_seconds": 2,
        "min_outage_pairs_per_second": 10,
        "min_outage_tenants_per_ingress": 25,
    }

    def check(**limits):
        return verify(report, pinned, public, placement, events, {**policy, **limits})

    assert check()["hosts"] == 5
    assert check(inventory=pinned_inventory)["zones"] == 5
    with pytest.raises(ValueError, match="deployment inventory"):
        check(inventory=INVENTORY)
    # The inventory has to cover the run. A release reviewer can verify
    # it later as long as the independent freshness requirement still holds.
    with monkeypatch.context() as later:
        later.setattr(
            "tenant_qualification.time", SimpleNamespace(time=lambda: start_time + 900)
        )
        assert check(max_age_seconds=1000)["hosts"] == 5
        with pytest.raises(ValueError, match="stale"):
            check()
    release = tmp_path / "release.json"
    release.write_text(json.dumps(policy))
    capsys.readouterr()
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "tenant_qualification",
            "--policy",
            str(release),
            "--report",
            str(report),
            "--measurement-key",
            str(pinned),
            "--controller-key",
            str(public),
            "--placement",
            str(placement),
            "--host-events",
            str(events),
        ],
    )
    check_release()
    assert (
        json.loads(capsys.readouterr().out)["report_sha256"]
        == hashlib.sha256(report.read_bytes()).hexdigest()
    )
    for change in (
        {"revision": "different"},
        {"deployment": "wrong"},
        {"max_age_seconds": 1},
        {"tenants": 90},
        {"max_peer_gap_seconds": 0.9},
        {"min_outage_tenants_per_ingress": 26},
        {"min_outage_pairs_per_second": 20},
        {"min_offline_seconds": 10},
        {"max_p99_ms": 200},
        {"max_other_p99_ratio": 1.05},
        {"min_qps": 30},
        {"duration_seconds": 15},
        {"rounds": 2},
        {"min_qps": float("nan")},
    ):
        with pytest.raises((RuntimeError, ValueError)):
            check(**change)

    raw = report.read_bytes()
    report.write_bytes(raw + b" ")
    with pytest.raises(ValueError, match="signature"):
        check()

    def replace_report(obj):
        data = json.dumps(obj).encode()
        report.write_bytes(data)
        Path(str(report) + ".sig").write_bytes(
            key.sign(data, context=obj["kind"].encode("ascii"))
        )

    for key_name in ("outages", "passes"):
        replace_report({**result, key_name: result[key_name][:-1]})
        with pytest.raises(ValueError):
            check()
    for field, value in (
        ("verified_rows", 0),
        ("qps", 30),
        ("other_p99_ratio", 0.1),
        ("rows_per_tenant", True),
        ("round", False),
        ("per_endpoint", [100, 50, 50]),
    ):
        replace_report(
            {
                **result,
                "passes": [result["passes"][0], {**result["passes"][1], field: value}],
            }
        )
        with pytest.raises(ValueError):
            check()
    replace_report({**result, "placement": {**result["placement"], "data_hosts": 999}})
    with pytest.raises(ValueError, match="placement counts"):
        check()
    replace_report(
        {
            **result,
            "outages": [
                {**result["outages"][0], "operator_event_id": "wrong"},
                *result["outages"][1:],
            ],
        }
    )
    with pytest.raises(ValueError, match="event ID"):
        check()
    sign(report, result)
    with pytest.raises(ValueError, match="distinct"):
        verify(report, public, public, placement, events, policy)
    replace_report(result)
    sign(events, {**json.loads(events.read_bytes()), "run_id": "0" * 32})
    with pytest.raises(ValueError, match="run"):
        check()


def test_controller_cli_requires_complete_challenge_bound_log(tmp_path, monkeypatch):
    import tenant_controller
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey

    monkeypatch.chdir(tmp_path)
    key = MLDSA87PrivateKey.generate()
    Path("signer.pem").write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    public = Path("public.pem")
    public.write_bytes(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    placement = Path("inventory.json")
    events = Path("events.json")

    def run(*argv):
        monkeypatch.setattr(
            sys, "argv", ["tenant_controller", "--signing-key", "signer.pem", *argv]
        )
        tenant_controller.main()

    Path("hosts.json").write_text(json.dumps(INVENTORY))
    run(
        "placement",
        "hosts.json",
        str(placement),
        "--deployment",
        "staging",
        "--revision",
        "rev1",
        "--valid-until-unix",
        str(int(time.time()) + 600),
    )
    controller = ControllerRecords(public, placement)
    Path("challenge.json").write_text(json.dumps(controller.challenge))
    args = [
        "events",
        "export.json",
        str(events),
        "--placement",
        str(placement),
        "--controller-key",
        str(public),
        "--challenge",
        "challenge.json",
    ]
    base = controller.start
    monkeypatch.setattr(time, "time", lambda: base + 120)
    entries = [
        {
            "host": host,
            "event_id": str(i),
            "down_unix": base + 10 * i + 1,
            "up_unix": base + 10 * i + 9,
        }
        for i, host in enumerate("abcde")
    ]
    export = {**controller.challenge, "events": entries}
    for change in (
        {"run_id": "1" * 32},
        {"events": entries[:-1]},
        {"events": [{**entries[0], "up_unix": base + 12}, *entries[1:]]},
        {"events": [*entries[:-1], {**entries[-1], "up_unix": base + 121}]},
    ):
        Path("export.json").write_text(json.dumps({**export, **change}))
        with pytest.raises(SystemExit):
            run(*args)
        assert not events.exists()
    Path("export.json").write_text(json.dumps(export))
    run(*args)
    observations = [
        {
            "host": host,
            "ready_unix": base + 10 * i,
            "offline_unix": base + 10 * i + 2,
            "confirmed_unix": base + 10 * i + 7,
            "recovered_unix": base + 10 * i + 10,
        }
        for i, host in enumerate("abcde")
    ]
    assert controller.verify_outages(events, observations)["revision"] == "rev1"


def test_tenant_evidence_binds_expected_kind(tmp_path):
    from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PrivateKey
    import tenant_evidence

    key = MLDSA87PrivateKey.generate()
    path = tmp_path / "inventory.json"
    kind = tenant_evidence.kind("placement")
    tenant_evidence.write_record(path, {"kind": kind}, key)
    signature = Path(str(path) + ".sig")
    assert len(signature.read_bytes()) == 4627
    tenant_evidence.signed_record(key.public_key(), path, kind)
    signature.write_bytes(
        key.sign(
            path.read_bytes(), context=tenant_evidence.kind("outages").encode("ascii")
        )
    )
    with pytest.raises(ValueError, match="signature rejected"):
        tenant_evidence.signed_record(key.public_key(), path, kind)
