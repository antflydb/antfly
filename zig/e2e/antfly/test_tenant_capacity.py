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


def test_outage_counts_only_interior_rounds(monkeypatch):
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
    assert result["during_checks"] == [2, 2, 2]
    assert result["verified_pairs"] == [4, 4, 4]
    assert result["verified_tenants"] == [1, 1, 1]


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
    pytest.importorskip("cryptography")
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    key = Ed25519PrivateKey.generate()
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
        Path(str(path) + ".sig").write_bytes(key.sign(data))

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
    public, placement, events, sign = controller
    report = tmp_path / "report.json"
    secret = secrets.token_hex(32)
    monkeypatch.setenv("ANTFLY_TENANT_CAPACITY_SECRET", secret)
    argv = [
        "tenant_capacity",
        "--qualify-deployment",
        str(public),
        "--placement",
        str(placement),
        "--host-events",
        str(events),
        "--report",
        str(report),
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

    def observe(roots, index, headers, *, data_root, **kwargs):
        assert kwargs["min_tenants_per_ingress"] == 25
        seen.append((index, data_root))
        start = start_time + 20 * len(seen)
        return {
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
        return [
            {
                "round": 0,
                "hot": hot,
                "other_p99_ratio": 1.1,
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
