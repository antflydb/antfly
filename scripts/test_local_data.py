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

"""Local data voter admission, isolated reads and recovery visibility."""

import base64
import errno
import hashlib
import json
import os
import subprocess
import zlib
from http.client import IncompleteRead
from pathlib import Path
from urllib.error import URLError

import pytest
from recovery import local_data as data
from recovery import local_voters as voters
from test_local_receipts import data_cursor, fleet_report


def _drill(tmp_path, binary):
    root = tmp_path.resolve()
    storage = voters.LocalRoots(root, data.DataDrill.voters)
    return data.DataDrill(binary, root, storage)


@pytest.fixture
def drill(tmp_path, monkeypatch):
    # Use the real voter directories without entering the listener context.
    import hosted_catalog_recovery as hosted

    def unexpected(*args, **kwargs):
        pytest.fail("unexpected process or HTTP request")

    monkeypatch.setattr(hosted, "json_response", unexpected)
    monkeypatch.setattr(data, "run", unexpected)
    monkeypatch.setattr(voters, "run", unexpected)
    result = _drill(tmp_path, Path(__file__).resolve())
    monkeypatch.setattr(result.api, "start_process", unexpected)
    return result


def data_stores(nodes):
    return {
        node: {
            "store_id": node,
            "node_id": node,
            "live": True,
            "status_generation": 1,
            "reporter_incarnation": 1,
            "replica_root_incarnation": 2**100 + node,
            "replica_root_public_key": [node] * 32,
        }
        for node in nodes
    }


def test_local_data_waits_for_live_reports_before_create(drill, monkeypatch):
    stores = list(data_stores(data.DATA).values())
    seen = []

    def snapshot(api, node, method, path, body):
        assert (node, method, path, body) == (
            1,
            "POST",
            "/internal/v1/catalog/linearizable-snapshot",
            {},
        )
        seen.append(node)
        assert len(seen) <= 10
        if len(seen) == 1:
            raise TimeoutError
        if len(seen) == 2:
            return 503, b""
        rows = [dict(row) for row in stores]
        if len(seen) == 3:
            rows.pop()
        if len(seen) == 4:
            rows[0]["live"] = False
        if len(seen) == 5:
            rows[0]["status_generation"] = 0
        if len(seen) == 6:
            rows[0]["replica_root_incarnation"] = 0
        if len(seen) >= 8:
            rows[0]["status_generation"] = 2
        if len(seen) >= 9:
            rows[1]["status_generation"] = 2
        if len(seen) >= 10:
            rows[2]["status_generation"] = 2
        return 200, json.dumps(
            {"status": {"metadata_incarnation": drill.incarnation}, "stores": rows}
        )

    monkeypatch.setattr(data, "request", snapshot)
    monkeypatch.setattr(data.time, "sleep", lambda seconds: None)
    assert set(drill.wait_for_registration()) == set(data.DATA)
    assert len(seen) == 10
    monkeypatch.setattr(data, "request", lambda *args: (403, b""))
    with pytest.raises(RuntimeError, match="HTTP 403"):
        drill.wait_for_registration()


@pytest.mark.parametrize("fault", ["catalog", "owner", "duplicate"])
def test_local_data_rejects_unrelated_registration(drill, monkeypatch, fault):
    stores = list(data_stores(data.DATA).values())
    status = {"metadata_incarnation": drill.incarnation}
    if fault == "catalog":
        status["metadata_incarnation"] = "foreign"
    elif fault == "owner":
        stores[0]["node_id"] = data.DATA[1]
    else:
        stores.append(stores[0])
    raw = json.dumps({"status": status, "stores": stores})
    monkeypatch.setattr(data, "request", lambda *args: (200, raw))
    with pytest.raises(RuntimeError, match="unexpected"):
        drill.wait_for_registration()


def test_local_data_enrollment_matches_packaged_root_proof(tmp_path):
    """Check the established identity through the same CLI path as the drill."""
    if not os.environ.get("ANTFLY_BIN"):
        pytest.skip("requires packaged CLI")
    drill = _drill(tmp_path, Path(os.environ["ANTFLY_BIN"]).resolve(strict=True))
    node = data.DATA[0]
    root = drill.storage.paths[node] / "replicas"
    root.mkdir(mode=0o700)
    # Only an explicit replacement may initialize an empty local root.
    replacement = json.loads(
        subprocess.check_output(
            [
                drill.cli,
                "internal",
                "store-root",
                "proof",
                "--replica-root-dir",
                root,
                "--metadata-incarnation",
                drill.incarnation,
                "--node-id",
                str(node),
                "--store-id",
                str(node),
                "--replaces-root",
                "1",
            ],
            timeout=30,
        )
    )
    identity = replacement["identity"]
    store = {
        "replica_root_incarnation": int(identity["root_incarnation"]),
        "replica_root_public_key": list(bytes.fromhex(identity["public_key"])),
    }
    proof = drill.store_root_proof(node, store)
    assert proof["identity"] == identity
    assert not data._owned_root_proof(replacement, node, store, drill.incarnation)


@pytest.fixture
def data_proofs(drill, monkeypatch):
    stores = data_stores(data.DATA)
    # Match the public CLI wire widths. The live enrollment endpoint owns
    # signature verification, so these signatures are synthetic.
    proofs = {}
    for node, store in stores.items():
        verifier = bytes([0xA0 + node]) * 2592
        proofs[node] = {
            "identity": {
                "metadata_incarnation": drill.incarnation,
                "node_id": node,
                "store_id": node,
                "root_incarnation": str(store["replica_root_incarnation"]),
                "public_key": bytes(store["replica_root_public_key"]).hex(),
                "pq_key_id": hashlib.sha256(
                    b"antfly/root-key/v2/ml-dsa-87" + verifier
                ).hexdigest(),
            },
            "signature": "ac" * 64,
            "mldsa87": {"public_key": verifier.hex(), "signature": "cd" * 4627},
        }
    stores[4]["replica_root_public_key"] = chr(4) * 32
    signed = []

    def sign(args):
        node = int(args[-1])
        assert args == [
            drill.cli,
            "internal",
            "store-root",
            "proof",
            "--replica-root-dir",
            drill.storage.paths[node] / "replicas",
            "--metadata-incarnation",
            drill.incarnation,
            "--node-id",
            str(node),
            "--store-id",
            str(node),
        ]
        signed.append(node)
        return json.dumps(proofs[node]).encode()

    monkeypatch.setattr(data, "run", sign)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        data, "request", lambda *args, **kwargs: pytest.fail("unexpected enrollment")
    )
    return drill, stores, proofs, signed


@pytest.mark.parametrize(
    "fault",
    [
        "metadata_incarnation",
        "store_id",
        "node_id",
        "root_incarnation",
        "public_key",
        "pq_key_id",
        "float_id",
        "wrong_binding_fields",
        "wrong_identity_fields",
        "replaces_root",
        "mldsa87",
    ],
)
def test_local_data_rejects_unowned_proof(data_proofs, fault):
    drill, stores, proofs, _ = data_proofs
    if fault == "replaces_root":
        proofs[6][fault] = "123"
    elif fault == "mldsa87":
        del proofs[6][fault]
    elif fault == "pq_key_id":
        proofs[6]["identity"][fault] = proofs[5]["identity"][fault]
    elif fault == "float_id":
        proofs[6]["identity"]["node_id"] = 6.0
    elif fault == "wrong_binding_fields":
        proofs[6]["mldsa87"]["extra"] = "private"
    elif fault == "wrong_identity_fields":
        proofs[6]["identity"]["extra"] = "private"
    else:
        proofs[6]["identity"][fault] = "foreign"
    with pytest.raises(RuntimeError, match="proof"):
        drill.enroll_store_roots(stores)


@pytest.mark.parametrize(
    "field", ["signature", "mldsa87.public_key", "mldsa87.signature"]
)
@pytest.mark.parametrize(
    "fault", ["missing", "short", "long", "uppercase", "nonhex", "type"]
)
def test_local_data_rejects_malformed_binding_before_enrollment(
    data_proofs, field, fault
):
    drill, stores, proofs, _ = data_proofs
    proof = proofs[6]
    section, _, name = field.rpartition(".")
    binding = proof[section] if section else proof
    original = binding.pop(name)
    if fault != "missing":
        binding[name] = {
            "short": original[:-2],
            "long": original + "00",
            "uppercase": original.upper(),
            "nonhex": original[:-1] + "z",
            "type": [original],
        }[fault]
    if name == "public_key" and fault in ("short", "long", "uppercase"):
        # Even a matching fingerprint cannot make a noncanonical key valid.
        proof["identity"]["pq_key_id"] = hashlib.sha256(
            b"antfly/root-key/v2/ml-dsa-87" + bytes.fromhex(binding[name])
        ).hexdigest()
    with pytest.raises(RuntimeError, match="store-root proof for voter 6"):
        drill.enroll_store_roots(stores)


@pytest.mark.parametrize("field", ["root_incarnation", "public_key", "pq_key_id"])
def test_local_data_rejects_duplicate_roots_before_enrollment(data_proofs, field):
    drill, stores, proofs, _ = data_proofs
    if field == "pq_key_id":
        proofs[6]["mldsa87"] = proofs[4]["mldsa87"]
    else:
        registered = (
            "replica_root_public_key"
            if field == "public_key"
            else "replica_root_incarnation"
        )
        stores[6][registered] = stores[4][registered]
    proofs[6]["identity"][field] = proofs[4]["identity"][field]
    with pytest.raises(RuntimeError, match="duplicate voter root"):
        drill.enroll_store_roots(stores)


def test_local_data_confirms_each_root_without_replaying(monkeypatch, data_proofs):
    drill, stores, proofs, signed = data_proofs
    enrolled = {}
    observations = []

    def request(api, node, method, path, body, *, signed, headers, request_deadline):
        assert api is drill.api and node in data.DATA and method == "POST"
        password = drill.api.credentials["ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"]
        assert signed is False
        assert headers == {
            "Authorization": "Basic "
            + base64.b64encode(f"admin:{password}".encode()).decode()
        }
        assert request_deadline > 0
        if path == "/db/v1/store-roots/enroll":
            owner = body["identity"]["node_id"]
            assert owner not in enrolled and body == proofs[owner]
            enrolled[owner] = node
            if owner == 4:
                raise TimeoutError
            if owner == 5:
                return 503, b"MetadataMutationOutcomeUnknown"
            return 200, json.dumps(body["identity"])
        assert path == "/db/v1/store-roots/enrollment-status"
        owner = body["node_id"]
        assert body == proofs[owner]["identity"]
        assert node != enrolled[owner]
        observations.append(owner)
        if len(observations) == 1:
            return 404, b""
        return 200, json.dumps(body)

    monkeypatch.setattr(data, "request", request)
    drill.enroll_store_roots(stores)
    assert signed == list(enrolled) == list(data.DATA)
    assert observations == [4, 4, 5, 6]
    assert drill.data_roots == {
        node: (2**100 + node).to_bytes(16, "little").hex() for node in data.DATA
    }


@pytest.mark.parametrize("action", ["enroll", "enrollment-status"])
@pytest.mark.parametrize(
    "status,change",
    [
        (200, {"metadata_incarnation": "private"}),
        (200, {"store_id": 4.0}),
        (200, {"pq_key_id": "00" * 32}),
        (403, {}),
        (409, {}),
    ],
)
def test_local_data_rejects_conflicting_enrollment(
    monkeypatch, data_proofs, action, status, change
):
    drill, stores, proofs, _ = data_proofs
    identity = proofs[4]["identity"]
    calls = []

    def respond(node, path, body, **kwargs):
        calls.append(path)
        if path == "store-roots/" + action:
            return status, json.dumps(dict(identity, **change))
        return 200, json.dumps(identity)

    monkeypatch.setattr(drill, "public", respond)
    with pytest.raises(RuntimeError, match="identity mismatch|HTTP") as error:
        drill.enroll_store_roots(stores)
    assert "private" not in str(error.value)
    assert len(calls) == (1 if action == "enroll" else 2)


@pytest.mark.parametrize(
    "accepted",
    [
        {"status": "committed_visibility_pending"},
        {"status": "committed_repair_required", "table_id": "41"},
        TimeoutError(),
        ConnectionResetError(),
        URLError("no response"),
        IncompleteRead(b"{"),
    ],
)
def test_local_data_observes_committed_create_once(drill, monkeypatch, accepted):
    drill.table = "fixture"
    observed = {"table_id": 41, "name": drill.table}
    replies = iter(
        [
            (202, accepted),
            (404, {}),
            (503, {}),
            (200, observed),
            (200, dict(observed, statement_ready=False)),
            (200, dict(observed, statement_ready=True)),
        ]
    )
    methods = []

    def request(api, node, method, path, body, **kwargs):
        assert path == "/db/v1/tables/fixture"
        assert body == (None if methods else {"num_shards": 3})
        methods.append(method)
        status, raw = next(replies)
        if isinstance(raw, Exception):
            raise raw
        return status, json.dumps(raw)

    monkeypatch.setattr(data, "request", request)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    assert drill.create_table() == 41
    assert methods == ["POST"] + ["GET"] * 5


@pytest.mark.parametrize(
    "accepted",
    [
        (201, {"table_id": 41, "name": "fixture", "statement_ready": False}),
        (202, {"status": "committed_visibility_pending", "table_id": 41}),
        (202, {"status": "committed_repair_required"}),
        TimeoutError(),
    ],
)
def test_local_data_rejects_changed_table(drill, monkeypatch, accepted):
    drill.table = "fixture"
    replies = iter(
        [
            accepted,
            (200, {"table_id": 41, "name": "fixture", "statement_ready": False}),
            (200, {"table_id": 42, "name": "fixture", "statement_ready": True}),
        ]
    )

    def respond(*args, **kwargs):
        reply = next(replies)
        if isinstance(reply, TimeoutError):
            raise reply
        status, raw = reply
        return status, json.dumps(raw)

    monkeypatch.setattr(drill, "call", respond)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="table identity"):
        drill.create_table()


@pytest.mark.parametrize("status", [202, 401, 403, 409, 503])
def test_local_data_does_not_poll_after_explicit_create_failure(
    drill, monkeypatch, status
):
    drill.table = "fixture"
    calls = []

    def reply(node, path, body, **kwargs):
        calls.append(body)
        return status, b'{"status":"failed"}'

    monkeypatch.setattr(drill, "public", reply)
    with pytest.raises(RuntimeError, match="table create"):
        drill.create_table()
    assert calls == [{"num_shards": drill.shards}]


@pytest.mark.parametrize(
    "phase,limit", [("enrollment", 30), ("create", 90), ("lost_reply", 90)]
)
def test_local_data_pending_has_one_deadline(monkeypatch, data_proofs, phase, limit):
    drill, stores, _, _ = data_proofs
    drill.table = "fixture"
    now = [0]
    attempts = []
    monkeypatch.setattr(data.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(
        data.time, "sleep", lambda seconds: now.__setitem__(0, now[0] + seconds)
    )

    def pending(node, path, body, *, request_deadline):
        if path == "store-roots/enroll":
            attempts.append(path)
            raise TimeoutError
        if path == "tables/fixture" and body is not None:
            attempts.append(path)
            if phase == "lost_reply":
                assert 0 < request_deadline < limit
                now[0] = request_deadline
                raise TimeoutError
            return 202, b'{"status":"committed_visibility_pending"}'
        assert now[0] < request_deadline <= limit
        return 503, b""

    monkeypatch.setattr(drill, "public", pending)
    with pytest.raises(TimeoutError, match="confirmation|statement-ready"):
        if phase == "enrollment":
            drill.enroll_store_roots(stores)
        else:
            drill.create_table()
    assert len(attempts) == 1 and now[0] == limit


def test_local_isolated_read_requires_shard_local_result(drill, monkeypatch):
    drill.shards = 1
    drill.groups = (12,)
    drill.physical = "db/table"
    drill.docs = {"row0": "expected"}
    paths = []

    def wrong_row(api, node, method, path, *, request_deadline):
        assert request_deadline > 0
        paths.append((node, method, path))
        return 200, b'{"body":"wrong"}'

    monkeypatch.setattr(data, "request", wrong_row)
    with pytest.raises(RuntimeError, match="document verification failed"):
        drill.check_rows(4, local=True)
    assert paths == [
        (
            4,
            "GET",
            "/internal/v1/groups/12/tables/db%2Ftable/documents/row0?read_consistency=stale",
        )
    ]


def test_local_write_shares_deadline_and_never_retries_unknown_outcome(
    drill, monkeypatch
):
    import hosted_catalog_recovery as hosted

    drill.docs = {}
    drill.table = "docs"
    drill.api.cluster["4"] = {"orchestration_url": "http://localhost"}
    calls = []
    now = [10]
    monkeypatch.setattr(data.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(data.time, "sleep", lambda _: None)

    def respond(uri, method, body, *, headers, timeout):
        calls.append(timeout)
        if len(calls) == 1:
            now[0] += 6
            return 503, b"write unavailable", {}
        raise TimeoutError("unknown outcome")

    monkeypatch.setattr(hosted, "json_response", respond)
    with pytest.raises(TimeoutError, match="unknown outcome"):
        drill.write(4)
    assert calls == [45, 39]
    assert not drill.docs


@pytest.mark.parametrize(
    "body,expected",
    [
        ({"code": "transaction_precommit_read_unavailable"}, "retry"),
        ({"code": "transaction_precommit_aborted", "status": "aborted"}, "retry"),
        ({"code": "constraint_activation_pending"}, "retry"),
        ({"transaction_id": "unknown"}, "stop"),
        ({"status": "committed_pending"}, "stop"),
        ({"error": "transaction_outcome_unknown"}, "stop"),
        ({"retryable": False}, "stop"),
        ({"retry_after_ms": True}, "stop"),
        ({"retry_after_ms": 45000}, "timeout"),
        ({"retry_after_ms": 1 << 64}, "stop"),
        ({"committed": True}, "stop"),
        (
            b'{"code":"constraint_activation_pending","retryable":false,"retryable":true}',
            "stop",
        ),
        (b"write committed locally", "stop"),
    ],
)
def test_local_precommit_retry_requires_a_definite_rejection(
    drill, monkeypatch, body, expected
):
    drill.docs = {}
    drill.api.processes = {4: object()}
    clock = [2]
    writes = []
    if isinstance(body, dict):
        body = json.dumps(
            {
                "code": "transaction_precommit_read_unavailable",
                "retryable": True,
                "retry_after_ms": 1000,
            }
            | body
        ).encode()

    def call(node, suffix, mutation, *, request_deadline):
        writes.append((node, suffix, json.dumps(mutation), request_deadline))
        return (503, body) if len(writes) == 1 else (200, b"{}")

    monkeypatch.setattr(drill, "call", call)
    monkeypatch.setattr(drill, "check_rows", lambda *args, **kwargs: None)
    monkeypatch.setattr(data.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        data.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay)
    )
    if expected == "retry":
        drill.write(4)
        assert len(writes) == 2 and writes[0] == writes[1]
        assert len(drill.docs) == 3 and clock == [3]
    else:
        with pytest.raises(TimeoutError if expected == "timeout" else RuntimeError):
            drill.write(4)
        assert len(writes) == 1 and not drill.docs and clock == [2]


@pytest.mark.parametrize(
    "receipt,reason",
    [
        (
            b'{"code":"transaction_outcome_unknown","retryable":false,"transaction_id":"private"}',
            "no replay",
        ),
        (b'{"code":"transaction_outcome_unknown","retryable":true}', "no replay"),
        (b'{"code":"conflict","code":"transaction_outcome_unknown"}', "unrecognized"),
        (b"private", "unrecognized"),
    ],
)
def test_local_ambiguous_batch_never_replays_or_logs_receipts(
    drill, monkeypatch, receipt, reason
):
    drill.docs = {}
    writes = []

    def respond(node, suffix, mutation, *, request_deadline):
        writes.append((node, suffix))
        return 409, receipt

    monkeypatch.setattr(drill, "call", respond)
    with pytest.raises(RuntimeError, match=reason) as error:
        drill.write(4)
    assert "private" not in str(error.value)
    assert writes == [(4, "/batch")] and not drill.docs


def test_local_verification_read_uses_remaining_deadline(drill, monkeypatch):
    import hosted_catalog_recovery as hosted

    drill.docs = {"row0": "expected"}
    drill.table = "docs"
    drill.api.cluster["4"] = {"orchestration_url": "http://localhost"}
    now = [10]
    calls = []
    monkeypatch.setattr(data.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(data.time, "sleep", lambda _: None)

    def respond(uri, method, body, *, headers, timeout):
        assert method == "GET"
        calls.append(timeout)
        if len(calls) == 1:
            now[0] += 12
            return 503, b"", {}
        return 200, b'{"body":"expected"}', {}

    monkeypatch.setattr(hosted, "json_response", respond)
    drill.check_rows(4)
    assert calls == [45, 33]


def test_local_drill_checks_every_range_on_every_voter(drill, monkeypatch):
    drill.table_id = 41
    drill.docs = {}
    snapshot = {
        "tables": [{"table_id": 41, "name": "docs"}],
        "ranges": [
            {"table_id": 41, "group_id": group, "start_key": start, "end_key": end}
            for group, start, end in [(9, "6", "c"), (13, "", "6"), (25, "c", None)]
        ],
        "placement_intents": [
            {"record": {"group_id": g, "local_node_id": n}}
            for n in data.DATA
            for g in (13, 9, 25)
        ],
    }
    paths = []

    def request(api, node, method, path, *args, request_deadline=None):
        if method == "POST":
            return 200, json.dumps(snapshot)
        paths.append((node, path))
        key = path.split("/documents/")[1].split("?")[0]
        return 200, json.dumps({"body": drill.docs[key]})

    monkeypatch.setattr(data, "request", request)
    drill.groups = drill.placement()
    assert drill.groups == (13, 9, 25)
    monkeypatch.setattr(drill, "call", lambda *args, **kwargs: (201, b""))
    drill.write(4)
    for node in data.DATA:
        drill.check_rows(node, local=True)
    assert len(paths) == 9
    for node in data.DATA:
        for group, key in ((13, "0:row0"), (9, "8:row0"), (25, "z:row0")):
            assert (
                node,
                f"/internal/v1/groups/{group}/tables/docs/documents/{key}?read_consistency=stale",
            ) in paths
    snapshot["placement_intents"].pop()
    assert drill.placement() is None
    snapshot["ranges"][0]["end_key"] = "f"
    with pytest.raises(RuntimeError, match="ranges"):
        drill.placement()


def test_local_loopback_retry_is_limited_to_address_exhaustion(drill, monkeypatch):
    drill.docs = {"row0": "expected"}
    pauses = []
    monkeypatch.setattr(data.time, "sleep", pauses.append)
    calls = iter([errno.EADDRNOTAVAIL, errno.ECONNREFUSED])

    def unavailable(*args, request_deadline):
        assert request_deadline > 0
        raise data.URLError(OSError(next(calls), "loopback"))

    monkeypatch.setattr(drill, "call", unavailable)
    with pytest.raises(data.URLError) as exc:
        drill.check_rows(4)
    assert exc.value.reason.errno == errno.ECONNREFUSED
    assert pauses == [1]


def test_local_placement_restarts_partial_round_and_pins_generations(
    drill, monkeypatch
):
    drill.shards = 1
    drill.groups = (13,)
    reports = fleet_report("data", binary=drill.binary)["post_recovery_placement"]["13"]
    generation = 1
    calls = []

    def request(api, node, method, path, body, *, request_deadline):
        calls.append(node)
        assert len(calls) <= 9
        voters = [v for v in data.DATA if v != 5]
        if len(calls) == 2:
            voters.remove(4)
        snapshot = {
            "status": {"metadata_incarnation": drill.incarnation},
            "stores": [
                {
                    "store_id": v,
                    "group_statuses": [
                        dict(reports[str(v)], relocation_generation=generation)
                    ],
                }
                for v in voters
            ],
            "placement_intents": [
                {
                    "record": {"group_id": 13, "local_node_id": v},
                    "store_id": v,
                    "peer_node_ids": list(data.DATA),
                    "learner_node_ids": [],
                    "serving_state": "serving",
                    "relocation_generation": generation,
                }
                for v in data.DATA
            ],
        }
        return 200, json.dumps(snapshot)

    monkeypatch.setattr(data, "request", request)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    assert set(drill.observe_placement(offline=5)["13"]) == {"4", "6"}
    assert calls == [1, 2, 3] * 2
    generation = 2
    with pytest.raises(RuntimeError, match="generation changed"):
        drill.observe_placement(offline=5)


def test_local_waits_for_complete_placements_before_first_write(drill, monkeypatch):
    drill.shards = 1
    drill.physical = "docs"
    monkeypatch.setattr(drill, "start", lambda: None)
    monkeypatch.setattr(
        drill,
        "call",
        lambda *args, request_deadline: (
            201,
            json.dumps({"table_id": 41, "name": drill.table, "statement_ready": True}),
        ),
    )
    monkeypatch.setattr(drill, "placement", lambda: (17,))
    monkeypatch.setattr(drill, "snapshot", lambda _: {"docs": 41})
    monkeypatch.setattr(drill, "check", lambda: None)
    monkeypatch.setattr(drill, "write", lambda _: pytest.fail("premature write"))
    now = [0.0]
    deadlines = []
    monkeypatch.setattr(data.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(
        data.time, "sleep", lambda seconds: now.__setitem__(0, now[0] + seconds)
    )

    def pending(*args, request_deadline):
        deadlines.append(request_deadline)
        return 503, b""

    monkeypatch.setattr(data, "request", pending)
    with pytest.raises(TimeoutError, match="placements"):
        drill.exercise()
    assert now[0] == 120 and set(deadlines) == {120}


def test_local_rotation_waits_for_writes_on_every_shard(drill, monkeypatch):
    def reports(**positions):
        return {
            node: {"13": data_cursor(13, 17, a), "25": data_cursor(25, 29, b)}
            for node, (a, b) in positions.items()
        }

    apps = {13: 17, 25: 29}
    before = reports(**{"4": (5, 8), "5": (6, 9), "6": (5, 8)})
    during = reports(**{"4": (7, 11), "6": (8, 10)})
    after = reports(**{"4": (9, 14), "5": (8, 11), "6": (10, 12)})
    pending = iter(
        [
            (5, reports(**{"4": (7, 9), "6": (7, 10)})),
            (5, during),
            (None, reports(**{"4": (9, 12), "5": (8, 10), "6": (9, 11)})),
            (None, after),
        ]
    )

    def observe(*, offline):
        expected, sample = next(pending)
        assert offline == expected
        return sample

    monkeypatch.setattr(drill, "capture_data_checkpoints", observe)
    monkeypatch.setattr(data.time, "sleep", lambda _: None)
    capture = data.DataProgress(apps).prepare_restart(before, 5)
    assert drill.wait_for_checkpoints(capture.during, offline=5) == during
    assert drill.wait_for_checkpoints(capture.after) == after
    data.DataProgress(apps).restart(
        {"before": before, "during": during, "after": after}, 5
    )

    capture = data.DataProgress(apps).prepare_restart(before, 5)
    pending = iter([(5, {"4": during["4"]})])
    with pytest.raises(ValueError, match="voter roster"):
        drill.wait_for_checkpoints(capture.during, offline=5)


@pytest.mark.parametrize(
    "fault", ["none", "local_read", "repair", "count", "float", "duplicate", "unknown"]
)
def test_local_pending_write_requires_complete_receipt_and_local_visibility(
    drill, monkeypatch, fault
):
    drill.docs = {}
    drill.api.processes = {4: object(), 6: object()}
    writes = []
    reads = []

    def write(node, suffix, body, **kwargs):
        writes.append(node)
        receipt = {
            "status": "committed_pending",
            "inserted": 3,
            "deleted": 0,
            "transformed": 0,
        }
        if fault == "repair":
            receipt["status"] = "committed_repair_required"
        elif fault == "count":
            receipt["inserted"] = 2
        elif fault == "float":
            receipt["inserted"] = 3.0
        elif fault == "duplicate":
            return 202, b'{"status":"unknown",' + json.dumps(receipt).encode()[1:]
        elif fault == "unknown":
            return 202, b"accepted"
        return 202, json.dumps(receipt).encode()

    def check(node, *, local=False):
        assert len(drill.docs) == 3
        reads.append((node, local))
        if local and node == 6 and fault == "local_read":
            raise RuntimeError("missing local document")

    monkeypatch.setattr(drill, "call", write)
    monkeypatch.setattr(drill, "check_rows", check)
    if fault == "none":
        drill.write(6)
    elif fault == "local_read":
        with pytest.raises(RuntimeError, match="missing local"):
            drill.write(6)
    else:
        with pytest.raises(RuntimeError, match="batch receipt"):
            drill.write(6)
        assert not reads and not drill.docs
    assert writes == [6]
    if fault in ("none", "local_read"):
        assert reads == [(4, False), (4, True), (6, False), (6, True)]


def _root_checkpoint(identity):
    payload = b"AFROOTI1" + (1).to_bytes(4, "little") + identity
    return payload + zlib.crc32(payload).to_bytes(4, "little")


def _initial_cursor(drill, node):
    replicas = drill.storage.paths[node] / "replicas"
    voter = replicas / f"group-12/node-{node}"
    (voter / "wal").mkdir(parents=True)
    (voter / "wal/directory.key").write_bytes(b"initial")
    root = replicas / "root_identity.checkpoint"
    root.write_bytes(_root_checkpoint(bytes([node]) * 16))
    cursor = voter / "quepaxa-applied.v1"
    cursor.write_bytes(bytes.fromhex(data_cursor(12, 7, 5)))
    return root, cursor


@pytest.mark.parametrize(
    "change,reads",
    [
        ("publish", 2),
        ("stopped", 1),
        ("churn", 3),
        ("in-place", 1),
        ("damaged", 2),
        ("link", 1),
        ("directory", 1),
        ("cancel", 1),
    ],
)
def test_only_live_voters_can_resample_atomic_cursor_publication(
    drill, monkeypatch, change, reads
):
    from contextlib import contextmanager
    from recovery import authority, operation_control

    drill.groups = (12,)
    drill.shards = 1
    _, cursor = _initial_cursor(drill, 4)
    drill.api.processes = {} if change == "stopped" else {4: object()}
    opened = authority.open_pinned
    samples = 0

    def interrupt():
        raise InterruptedError("cancelled")

    @contextmanager
    def publish_after_read(observations):
        nonlocal samples
        with opened(observations) as stream:
            yield stream
            if observations[-1][0] != cursor:
                return
            samples += 1
            if samples > 1 and change != "churn":
                return
            raw = bytes.fromhex(data_cursor(12, 7, 5 + samples))
            if change == "in-place":
                cursor.write_bytes(raw)
                return
            if change == "directory":
                cursor.parent.rename(cursor.parent.with_name("old"))
                cursor.parent.mkdir()
            staged = cursor.with_suffix(".partial")
            staged.write_bytes(
                raw if change != "damaged" else raw[:-1] + bytes([raw[-1] ^ 1])
            )
            if change == "link":
                cursor.unlink()
                cursor.symlink_to(staged)
                return
            staged.replace(cursor)
            if change == "cancel":
                monkeypatch.setattr(operation_control, "check", interrupt)

    monkeypatch.setattr(authority, "open_pinned", publish_after_read)
    if change == "publish":
        capture = {}
        drill.stores(4, capture=capture)
        assert capture == {"4": {"12": data_cursor(12, 7, 6)}}
        assert drill.applied_indexes == {(4, 12): 6}
    else:
        error = InterruptedError if change == "cancel" else ValueError
        with pytest.raises(error):
            drill.stores(4)
        assert not drill.applied_indexes and not drill.wal_pins
    assert samples == reads


def test_local_data_rotation_binds_session_store_to_each_replica(drill):
    drill.groups = (12,)
    drill.shards = 1
    cursors = {}
    roots = {}
    for node in data.DATA:
        roots[node], cursors[node] = _initial_cursor(drill, node)
        identity = bytes([node]) * 16
        stores = drill.stores(node)
        assert len(stores) == 6
        assert (
            "primary",
            "api-transaction-sessions",
            "antfly/data-sessions/v1/" + identity.hex(),
        ) in stores

    cursors[5].write_bytes(bytes.fromhex(data_cursor(12, 7, 5, b"x")))
    with pytest.raises(ValueError, match="conflicting QuePaxa log prefix"):
        drill.stores(5)
    cursors[4].write_bytes(bytes.fromhex(data_cursor(12, 7, 6)))
    drill.stores(4)
    cursors[4].write_bytes(bytes.fromhex(data_cursor(12, 7, 5)))
    with pytest.raises(RuntimeError, match="regressed"):
        drill.stores(4)
    roots[5].write_bytes(roots[4].read_bytes())
    with pytest.raises(RuntimeError, match="voter root"):
        drill.stores(5)


@pytest.mark.parametrize("operation", ["sign", "cold"])
def test_local_data_rejects_replaced_voter_directory(drill, operation):
    home = drill.storage.paths[4]
    home.rename(drill.workspace / "retired")
    home.mkdir(mode=0o700)
    with pytest.raises(ValueError, match="voter directory changed"):
        if operation == "sign":
            drill.store_root_proof(4, data_stores(data.DATA)[4])
        else:
            drill.launch_cold(4, ())


def test_local_voters_keep_independent_auth_across_rotation(drill, monkeypatch):
    drill.api.cluster = {
        str(node): {
            "raft_url": f"http://127.0.0.1:{9000 + node}",
            "orchestration_url": f"http://127.0.0.1:{9100 + node}",
        }
        for node in drill.voters
    }
    launches = []
    monkeypatch.setattr(
        drill.api, "start_process", lambda node, *_: launches.append(node)
    )
    monkeypatch.setattr(drill, "connect", lambda _: None)
    monkeypatch.setattr(drill, "check", lambda: None)
    enrolled = []
    monkeypatch.setattr(drill, "wait_for_registration", lambda: data.DATA)
    monkeypatch.setattr(drill, "enroll_store_roots", enrolled.append)
    drill.start()
    assert enrolled == [data.DATA]
    assert launches == list(drill.voters)
    password = "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"
    for node in drill.voters:
        old, new = (drill.command(node, gen)[1] for gen in (1, 2))
        assert old[password] == drill.api.credentials[password]
        assert password not in new
        auth = "ANTFLY_AUTH_DIRECTORY_KEYRING"
        assert old[auth] == new[auth] == str(drill.rings(node) / "auth")
        assert json.loads(Path(new[auth]).read_text())["active"] == f"{node}-auth"
        roles = voters.CATALOG_STORES if node in voters.NODES else data.ROLES
        for role in roles:
            key = f"ANTFLY_QUEPAXA_{role.upper()}_KEYRING"
            assert Path(old[key]).read_bytes() != Path(new[key]).read_bytes()


def test_local_auth_checks_durable_owner_and_retains_no_credentials(drill, monkeypatch):
    row = fleet_report("data", binary=drill.binary)["rotation_restarts"][0]["auth"]
    owner = row["key_dependency"]["member"]
    root = drill.storage.paths[4] / voters.AUTH_ROOT
    root.mkdir(parents=True)
    (root / "root_identity.checkpoint").write_bytes(
        _root_checkpoint(bytes.fromhex(owner.split("/")[-1]))
    )
    account_reads = []

    def execute(cmd):
        assert cmd == [
            drill.cli,
            "storage",
            "verify-directory-key",
            root / "directory.key",
            owner,
            drill.rings(4) / "auth",
        ]
        return json.dumps(dict(row, secret="discard")).encode()

    monkeypatch.setattr(voters, "run", execute)
    monkeypatch.setattr(
        voters, "verify_account", lambda address, _: account_reads.append(address)
    )
    drill.verify_auth(4, "source")
    drill.verify_auth(4, "restored")
    assert drill.auth[4] == row
    assert account_reads == ["source", "restored"]
    row["sha256"] = "b" * 64
    with pytest.raises(RuntimeError, match="auth enrollment changed"):
        drill.verify_auth(4, "changed")
    assert account_reads == ["source", "restored"]


@pytest.mark.parametrize(
    "anonymous,authorized,user",
    [
        (200, 200, "admin"),
        (403, 302, "admin"),
        (403, 200, "other"),
        (401, 200, "admin"),
        (403, 200, "admin"),
    ],
)
def test_local_account_probe_requires_denial_then_direct_read(
    monkeypatch, anonymous, authorized, user
):
    from types import SimpleNamespace

    requests = []

    class Connection:
        def __init__(self, address, timeout):
            assert address == "127.0.0.1:12345"
            assert timeout > 0

        def request(self, method, path, headers):
            assert (method, path) == ("GET", "/auth/v1/me")
            assert headers == (
                {
                    "Authorization": "Basic "
                    + base64.b64encode(b"admin:fixture").decode()
                }
                if requests
                else {}
            )
            requests.append("Authorization" in headers)

        def getresponse(self):
            return SimpleNamespace(
                status=authorized if requests[-1] else anonymous,
                read=lambda: json.dumps({"username": user}).encode(),
            )

        def close(self):
            pass

    monkeypatch.setattr(voters, "HTTPConnection", Connection)
    if anonymous == 200 or authorized != 200 or user != "admin":
        with pytest.raises(RuntimeError):
            voters.verify_account("127.0.0.1:12345", "fixture")
    else:
        voters.verify_account("127.0.0.1:12345", "fixture")
    assert requests == ([False] if anonymous == 200 else [False, True])
