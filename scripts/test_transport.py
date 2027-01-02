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

"""Qualification checks for trusted, normalized TLS collector evidence."""

import hashlib
import json
import sys
from copy import deepcopy
from datetime import UTC, datetime

import pytest

from recovery.transport import main, verify


NOW = datetime(2026, 12, 17, 12, tzinfo=UTC)
MISSING_PINS = ("0" * 64, hashlib.sha256(b"").hexdigest())


@pytest.fixture
def inputs():
    scope = {"version": 1, "deployment": "gke-dev", "run_id": "drill-7"}
    incoming = {
        "id": "ingress",
        "client": "go-sdk",
        "server": "proxy",
        "channel": "api",
        "endpoint": "edge.example.org:443",
    }
    upstream = {
        "id": "backend",
        "client": "proxy",
        "server": "voter4",
        "channel": "api",
        "endpoint": "internal.example.org:8443",
    }
    plan = {
        **scope,
        "max_age_seconds": 60,
        "proxies": ["proxy"],
        "hops": [
            {**incoming, "policy": "require_hybrid"},
            {**upstream, "policy": "require_mlkem1024_mldsa87"},
        ],
    }
    common = {
        "observed_at": "2026-12-17T11:59:00Z",
        "tls_version": "TLSv1.3",
        "peer_verified": True,
        "classical_kex_rejected": True,
    }
    evidence = {
        **scope,
        "hops": [
            {
                **incoming,
                **common,
                "connection_id": "edge-1",
                "key_exchange": "X25519MLKEM768",
            },
            {
                **upstream,
                **common,
                "connection_id": "backend-1",
                "key_exchange": "SecP384r1MLKEM1024",
                "mlkem768_rejected": True,
                "server_signature": "ML-DSA-87",
                "chain_mldsa87": True,
                "classical_signature_rejected": True,
            },
        ],
    }
    return plan, evidence


def test_pinned_proxy_links(inputs):
    plan, data = inputs
    data["hops"].reverse()
    result = verify(plan, data, NOW)
    assert "verified_requests" not in result
    assert [hop["id"] for hop in result["verified_hops"]] == ["ingress", "backend"]
    for hop, expected in zip(
        result["verified_hops"], reversed(data["hops"]), strict=True
    ):
        for field in ("client", "server", "endpoint", "channel", "connection_id"):
            assert hop[field] == expected[field]
    plan["hops"][1]["policy"] = "require_mlkem1024"
    del data["hops"][0]["server_signature"]
    assert verify(plan, data, NOW)["verified_hops"][1]["policy"] == "require_mlkem1024"


@pytest.mark.parametrize(
    "field,wrong",
    [
        ("observed_at", "2026-12-17T11:58:59Z"),
        ("observed_at", "2026-12-17T12:00:01Z"),
        ("connection_id", "edge-1"),
        ("client", "go-sdk"),
        ("server", "voter5"),
        ("channel", "sql"),
        ("endpoint", "localhost:5432"),
        ("peer_verified", 1),
        ("tls_version", "TLSv1.2"),
        ("classical_kex_rejected", False),
        ("mlkem768_rejected", False),
        ("key_exchange", "X25519MLKEM768"),
        ("key_exchange", "X25519"),
        ("server_signature", "RSA"),
        ("chain_mldsa87", False),
        ("classical_signature_rejected", False),
    ],
)
def test_bad_or_missing_upstream_evidence(inputs, field, wrong):
    plan, data = inputs
    row = data["hops"][1]
    row[field] = wrong
    with pytest.raises(ValueError):
        verify(plan, data, NOW)
    del row[field]
    with pytest.raises(ValueError):
        verify(plan, data, NOW)


@pytest.mark.parametrize(
    "field,wrong", [("version", True), ("deployment", "other"), ("run_id", "old")]
)
def test_stale_scope(inputs, field, wrong):
    plan, data = inputs
    data[field] = wrong
    with pytest.raises(ValueError):
        verify(plan, data, NOW)


def test_conflicting_observation_metadata(inputs):
    plan, data = inputs
    data["hops"][1]["policy"] = "require_hybrid"
    with pytest.raises(ValueError, match="unexpected transport observation fields"):
        verify(plan, data, NOW)


def test_negotiated_group_cannot_also_be_rejected(inputs):
    plan, data = inputs
    ingress = data["hops"][0]
    ingress["mlkem768_rejected"] = True
    with pytest.raises(ValueError, match="negotiated and rejected"):
        verify(plan, data, NOW)
    ingress["mlkem768_rejected"] = False
    verify(plan, data, NOW)
    ingress.update(mlkem768_rejected=True, key_exchange="SecP384r1MLKEM1024")
    verify(plan, data, NOW)


@pytest.mark.parametrize(
    "field,invalid",
    [
        ("mlkem768_rejected", 0),
        ("chain_mldsa87", "false"),
        ("classical_signature_rejected", None),
        ("server_signature", ""),
        ("server_signature", ["ML-DSA-87"]),
    ],
)
def test_optional_evidence_is_typed_even_on_hybrid_links(inputs, field, invalid):
    plan, data = inputs
    data["hops"][0][field] = invalid
    with pytest.raises(ValueError, match=field):
        verify(plan, data, NOW)


@pytest.mark.parametrize("leg", [0, 1], ids=["ingress", "upstream"])
@pytest.mark.parametrize(
    "policy,require_1024,require_pq_auth",
    [
        ("require_hybrid", False, False),
        ("require_mlkem1024", True, False),
        ("require_mlkem1024_mldsa87", True, True),
    ],
)
def test_proxy_rejection_controls_follow_each_leg_policy(
    inputs, leg, policy, require_1024, require_pq_auth
):
    plan, data = inputs
    # Both sessions negotiated the strongest profile. Only the pinned
    # minimum on each leg determines its required negative controls.
    plan["hops"][0]["policy"] = "require_mlkem1024_mldsa87"
    data["hops"][0].update(
        key_exchange="SecP384r1MLKEM1024",
        mlkem768_rejected=True,
        server_signature="ML-DSA-87",
        chain_mldsa87=True,
        classical_signature_rejected=True,
    )
    plan["hops"][leg]["policy"] = policy
    row = data["hops"][leg]
    verify(plan, data, NOW)
    for field, mandatory in (
        ("classical_kex_rejected", True),
        ("mlkem768_rejected", require_1024),
        ("classical_signature_rejected", require_pq_auth),
    ):
        del row[field]
        if mandatory:
            with pytest.raises(ValueError, match=row["id"]):
                verify(plan, data, NOW)
            row[field] = False
            with pytest.raises(ValueError, match=row["id"]):
                verify(plan, data, NOW)
        else:
            verify(plan, data, NOW)
            row[field] = False
            verify(plan, data, NOW)
        row[field] = True


@pytest.mark.parametrize("leg", [0, 1], ids=["ingress", "upstream"])
def test_proxy_rejects_one_sided_session_evidence(inputs, leg):
    plan, data = inputs
    del data["hops"][leg]
    with pytest.raises(ValueError, match="hop inventory mismatch"):
        verify(plan, data, NOW)
    # Dropping the same observation from the route cannot repair the proof.
    del plan["hops"][leg]
    with pytest.raises(ValueError, match="ingress and upstream"):
        verify(plan, data, NOW)


def test_exact_coverage(inputs):
    plan, data = inputs
    data["hops"].append(data["hops"][0])
    with pytest.raises(ValueError):
        verify(plan, data, NOW)
    data["hops"] = data["hops"][:1]
    with pytest.raises(ValueError):
        verify(plan, data, NOW)
    plan["hops"].pop()
    with pytest.raises(ValueError, match="upstream"):
        verify(plan, data, NOW)


def test_cli_fingerprints_and_duplicate_fields(inputs, tmp_path, monkeypatch, capsys):
    plan, data = inputs
    for hop in data["hops"]:
        hop["observed_at"] = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    for doc in inputs:
        doc["hops"][0]["server_build_sha256"] = "e" * 64
        doc["hops"][1]["client_build_sha256"] = "e" * 64
    pins = tmp_path / "plan.json"
    observed = tmp_path / "observation.json"
    pins.write_text(json.dumps(plan))
    observed.write_text(json.dumps(data))
    monkeypatch.setattr(sys, "argv", ["transport", str(pins), str(observed)])
    assert main() == 0
    receipt = json.loads(capsys.readouterr().out)
    assert len(receipt["evidence_sha256"]) == len(receipt["plan_sha256"]) == 64
    assert receipt["verified_hops"][0]["server_build_sha256"] == "e" * 64
    data["hops"][0]["server_build_sha256"] = "d" * 64
    observed.write_text(json.dumps(data))
    assert main() == 1
    failure = capsys.readouterr()
    assert "server_build_sha256" in failure.err and not failure.out
    data["hops"][0]["server_build_sha256"] = "e" * 64
    observed.write_text('{"version":2,' + json.dumps(data)[1:])
    assert main() == 1
    assert not capsys.readouterr().out


@pytest.mark.parametrize(
    "bad",
    [
        "edge.example.org",
        "host:0",
        "user@host:444",
        "https://host:443",
        "host:443/path",
        "ho st:123",
        "host:70000",
        "*.example.org:443",
        "host1,host2:443",
        "%2A.example.org:443",
    ],
)
def test_invalid_pinned_authority(inputs, bad):
    plan, data = inputs
    plan["hops"][0]["endpoint"] = data["hops"][0]["endpoint"] = bad
    with pytest.raises(ValueError):
        verify(plan, data, NOW)


@pytest.mark.parametrize(
    "host", ["127.0.0.1", "[::1]", "[fdac::7]", "edge-1.example.org."]
)
def test_concrete_pinned_authorities(inputs, host):
    plan, data = inputs
    endpoint = host + ":443"
    for doc in inputs:
        doc["hops"][0]["endpoint"] = endpoint
    assert verify(plan, data, NOW)["verified_hops"][0]["endpoint"] == endpoint


def test_closed_proxy_cycle_cannot_replace_a_terminal_server(inputs):
    plan, data = inputs
    plan["proxies"].append("voter4")
    for doc in (plan, data):
        doc["hops"].append(
            {
                **doc["hops"][1],
                "id": "cycle",
                "client": "voter4",
                "server": "proxy",
                "endpoint": "edge.example.org:443",
            }
        )
    data["hops"][-1]["connection_id"] = "other"
    with pytest.raises(ValueError, match="terminal server"):
        verify(plan, data, NOW)


@pytest.fixture
def rotation(inputs):
    plan, data = inputs
    plan["hops"][1]["issuer_rotation"] = {
        "cutover_at": "2026-12-17T11:59:00Z",
        "active_spki_sha256": "a" * 64,
        "retired_spki_sha256": ["b" * 64, "c" * 64],
    }
    data["hops"][1]["issuer_rotation"] = {
        "active_spki_sha256": "a" * 64,
        "rejected_spki_sha256": ["c" * 64, "b" * 64],
    }
    return plan, data


def test_post_cutover_issuer_receipt_is_scoped_to_one_hop(rotation):
    result = verify(*rotation, NOW)
    ingress, backend = result["verified_hops"]
    assert "issuer_rotation" not in ingress
    assert backend["issuer_rotation"] == {
        "cutover_at": "2026-12-17T11:59:00Z",
        "active_spki_sha256": "a" * 64,
        "rejected_spki_sha256": ["b" * 64, "c" * 64],
    }


@pytest.mark.parametrize("missing", MISSING_PINS)
@pytest.mark.parametrize("retired", [True, False])
def test_matching_issuer_placeholders_cannot_prove_rotation(rotation, missing, retired):
    plan, data = rotation
    pins = plan["hops"][1]["issuer_rotation"]
    observations = data["hops"][1]["issuer_rotation"]
    if retired:
        pins["retired_spki_sha256"] = observations["rejected_spki_sha256"] = [missing]
    else:
        pins["active_spki_sha256"] = observations["active_spki_sha256"] = missing
    with pytest.raises(ValueError, match="issuer pin"):
        verify(plan, data, NOW)


def test_only_an_authenticated_active_issuer_binds_its_key_algorithm(rotation):
    plan, data = rotation
    ingress, backend = data["hops"]
    ingress["server_signature"] = "Ed25519"
    # Rejection on one leg says nothing about how this key served another.
    for doc in rotation:
        doc["hops"][0]["server_spki_sha256"] = "b" * 64
    verify(plan, data, NOW)
    # An accepted ML-DSA-87 chain does attest its active issuer's key type.
    for doc in rotation:
        doc["hops"][0]["server_spki_sha256"] = "a" * 64
    with pytest.raises(ValueError, match="SPKI"):
        verify(plan, data, NOW)
    plan["hops"][1]["policy"] = "require_mlkem1024"
    del backend["chain_mldsa87"]
    verify(plan, data, NOW)


@pytest.mark.parametrize(
    "index,field,value",
    [
        (0, "cutover_at", "2026-12-17T11:59:01Z"),
        (0, "cutover_at", None),
        (0, "active_spki_sha256", []),
        (0, "active_spki_sha256", "b" * 64),
        (0, "retired_spki_sha256", []),
        (0, "retired_spki_sha256", ["b" * 64, "b" * 64]),
        (0, "retired_spki_sha256", ["z" * 64]),
        (1, "active_spki_sha256", "b" * 64),
        (1, "rejected_spki_sha256", ["c" * 64]),
        (1, "rejected_spki_sha256", ["b" * 64, "c" * 64, "a" * 64]),
        (1, "rejected_spki_sha256", ["b" * 64, "c" * 64, "b" * 64]),
        (1, "rejected_spki_sha256", True),
        (1, "unplanned", True),
    ],
)
def test_invalid_issuer_rotation(rotation, index, field, value):
    rotation[index]["hops"][1]["issuer_rotation"][field] = value
    with pytest.raises(ValueError):
        verify(*rotation, NOW)


@pytest.mark.parametrize("index", [0, 1])
def test_issuer_rotation_must_be_pinned_and_observed_on_same_hop(rotation, index):
    ingress, upstream = rotation[index]["hops"]
    ingress["issuer_rotation"] = upstream.pop("issuer_rotation")
    with pytest.raises(ValueError, match="paired issuer rotation"):
        verify(*rotation, NOW)


@pytest.mark.parametrize("fault", ["plan", "evidence", "expired", "rollback"])
def test_cli_requires_current_inputs_at_receipt(
    inputs, tmp_path, monkeypatch, capsys, fault
):
    from recovery import transport

    plan, data = inputs
    pins = tmp_path / "plan.json"
    observed = tmp_path / "observation.json"
    pins.write_text(json.dumps(plan))
    observed.write_text(json.dumps(data))
    monkeypatch.setattr(sys, "argv", ["transport", str(pins), str(observed)])
    finish = {
        "rollback": NOW.replace(hour=11),
        "expired": NOW.replace(minute=2),
    }.get(fault, NOW)
    ticks = iter((NOW, finish))

    class Clock:
        @staticmethod
        def now(zone):
            assert zone is UTC
            return next(ticks)

    def replace_after_verification(*args):
        receipt = verify(*args)
        if fault in ("plan", "evidence"):
            path = pins if fault == "plan" else observed
            replacement = tmp_path / "replacement"
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
        return receipt

    monkeypatch.setattr(transport, "datetime", Clock)
    monkeypatch.setattr(transport, "verify", replace_after_verification)
    assert main() == 1
    output = capsys.readouterr()
    assert not output.out
    assert (
        "inputs changed" if fault in ("plan", "evidence") else "clock moved"
    ) in output.err


def test_long_proxy_path_needs_terminal_per_channel(inputs):
    plan, data = inputs
    chain = [f"proxy-{n}" for n in range(1500)]
    plan["proxies"] = chain
    clients = ["client", *chain]
    servers = [*chain, "terminal"]
    for doc in (plan, data):
        template = doc["hops"][0]
        doc["hops"] = []
        for channel in ("api", "pgwire"):
            for i, (client, server) in enumerate(zip(clients, servers, strict=True)):
                name = f"{channel}-{i}"
                hop = dict(
                    template,
                    id=name,
                    channel=channel,
                    client=client,
                    server=server,
                    endpoint=f"{server}.example.org:443",
                )
                if doc is data:
                    hop["connection_id"] = name
                doc["hops"].append(hop)
    assert len(verify(plan, data, NOW)["verified_hops"]) == 3002
    for doc in (plan, data):
        doc["hops"][-1]["server"] = chain[0]
    with pytest.raises(ValueError, match="terminal server"):
        verify(plan, data, NOW)


def test_record_cipher_requires_an_independent_pin_per_hop(inputs):
    plan, data = inputs
    suite = "TLS_AES_256_GCM_SHA384"
    plan["hops"][1]["cipher_suite"] = suite
    data["hops"][1]["cipher_suite"] = suite
    ingress, upstream = verify(plan, data, NOW)["verified_hops"]
    assert "cipher_suite" not in ingress
    assert upstream["cipher_suite"] == suite
    data["hops"][0]["cipher_suite"] = data["hops"][1].pop("cipher_suite")
    with pytest.raises(ValueError, match="cipher_suite"):
        verify(plan, data, NOW)


@pytest.mark.parametrize("side", [0, 1])
@pytest.mark.parametrize("invalid", [None, "", False, [], "TLS_AES_128_GCM_SHA256"])
def test_cipher_must_be_pinned_and_observed(inputs, side, invalid):
    for doc in inputs:
        doc["hops"][1]["cipher_suite"] = "TLS_AES_256_GCM_SHA384"
    hop = inputs[side]["hops"][1]
    hop["cipher_suite"] = invalid
    with pytest.raises(ValueError, match="cipher_suite"):
        verify(*inputs, NOW)
    del hop["cipher_suite"]
    with pytest.raises(ValueError, match="cipher_suite"):
        verify(*inputs, NOW)


def test_tls_termination_binds_each_negotiated_protocol_and_server_key(rotation):
    plan, evidence = rotation
    for doc in rotation:
        ingress, upstream = doc["hops"]
        ingress.update(alpn_protocol="h2", server_spki_sha256="1a" * 32)
        upstream.update(alpn_protocol="http/1.1", server_spki_sha256="2b" * 32)
    evidence["hops"].reverse()
    incoming, outgoing = verify(plan, evidence, NOW)["verified_hops"]
    assert incoming["alpn_protocol"] == "h2"
    assert outgoing["alpn_protocol"] == "http/1.1"
    assert incoming["server_spki_sha256"] == "1a" * 32
    assert outgoing["server_spki_sha256"] == "2b" * 32
    assert "issuer_rotation" in outgoing
    # An approved issuer is insufficient to identify this particular service.
    evidence["hops"][0]["server_spki_sha256"] = outgoing["issuer_rotation"][
        "active_spki_sha256"
    ]
    with pytest.raises(ValueError, match="server_spki_sha256"):
        verify(plan, evidence, NOW)


@pytest.mark.parametrize(
    "field,value",
    [
        ("alpn_protocol", "postgresql"),
        ("server_spki_sha256", "1a" * 32),
    ],
)
@pytest.mark.parametrize("side", [0, 1])
def test_endpoint_pin_cannot_move_between_proxy_legs(inputs, field, value, side):
    for doc in inputs:
        doc["hops"][0][field] = value
    incoming, upstream = verify(*inputs, NOW)["verified_hops"]
    assert incoming[field] == value and field not in upstream
    first, second = inputs[side]["hops"]
    second[field] = first.pop(field)
    with pytest.raises(ValueError, match=field):
        verify(*inputs, NOW)


@pytest.mark.parametrize(
    "field,invalid",
    [
        ("server_spki_sha256", "a" * 63),
        ("server_spki_sha256", "A" * 64),
        ("server_spki_sha256", None),
        ("server_spki_sha256", []),
        ("alpn_protocol", None),
        ("alpn_protocol", ""),
        ("alpn_protocol", ["h2"]),
        ("alpn_protocol", "h2,http/1.1"),
        ("alpn_protocol", "pg wire"),
        ("alpn_protocol", "h2\x00"),
        ("alpn_protocol", "pöstgresql"),
        ("alpn_protocol", "a" * 256),
    ],
)
def test_endpoint_identity_requires_exact_normalized_observation(
    inputs, field, invalid
):
    for doc in inputs:
        doc["hops"][1][field] = invalid
    with pytest.raises(ValueError, match=field):
        verify(*inputs, NOW)


def test_pgwire_route_cannot_use_http_proof_at_same_authority(inputs):
    plan, evidence = inputs
    for doc in inputs:
        for hop in doc["hops"]:
            hop.update(channel="pgwire", alpn_protocol="postgresql")
    evidence["hops"][1]["alpn_protocol"] = "h2"
    with pytest.raises(ValueError, match="alpn_protocol"):
        verify(plan, evidence, NOW)


def test_transport_pins_each_side_of_a_rolling_proxy(inputs):
    plan, data = inputs
    for doc in inputs:
        incoming, upstream = doc["hops"]
        incoming["client_build_sha256"] = "a" * 64
        incoming["server_build_sha256"] = "b" * 64
        upstream["client_build_sha256"] = "b" * 64
    ingress, backend = verify(plan, data, NOW)["verified_hops"]
    assert ingress["client_build_sha256"] == "a" * 64
    assert ingress["server_build_sha256"] == backend["client_build_sha256"] == "b" * 64
    assert "server_build_sha256" not in backend
    data["hops"][1]["client_build_sha256"] = "c" * 64
    with pytest.raises(ValueError, match="client_build_sha256"):
        verify(plan, data, NOW)


@pytest.mark.parametrize("field", ["client_build_sha256", "server_build_sha256"])
@pytest.mark.parametrize("side", [0, 1])
def test_transport_build_pins_require_both_inputs(inputs, field, side):
    for doc in inputs:
        doc["hops"][1][field] = "a" * 64
    del inputs[side]["hops"][1][field]
    with pytest.raises(ValueError, match=field):
        verify(*inputs, NOW)


@pytest.mark.parametrize(
    "field", ["client_build_sha256", "server_build_sha256", "server_spki_sha256"]
)
@pytest.mark.parametrize(
    "bad", [None, [], False, "A" * 64, "g" * 64, "a" * 63, *MISSING_PINS]
)
def test_transport_rejects_even_matching_invalid_endpoint_pins(inputs, field, bad):
    for doc in inputs:
        doc["hops"][1][field] = bad
    with pytest.raises(ValueError, match=field):
        verify(*inputs, NOW)


@pytest.mark.parametrize("missing", ["ingress", "upstream", "mismatch"])
def test_rolling_proxy_needs_both_legs_for_each_build(inputs, missing):
    plan, data = inputs
    for doc in inputs:
        incoming, upstream = doc["hops"]
        incoming["server_build_sha256"] = upstream["client_build_sha256"] = "a" * 64
        for hop, side in ((incoming, "server"), (upstream, "client")):
            replacement = dict(hop, id=hop["id"] + "-next")
            replacement[side + "_build_sha256"] = "b" * 64
            if doc is data:
                replacement["connection_id"] = hop["connection_id"] + "-next"
            doc["hops"].append(replacement)
    data["hops"].reverse()
    assert len(verify(plan, data, NOW)["verified_hops"]) == 4
    for doc in inputs:
        for hop in doc["hops"]:
            if hop["id"] == "ingress-next" and missing == "ingress":
                del hop["server_build_sha256"]
            if hop["id"] == "backend-next":
                if missing == "upstream":
                    del hop["client_build_sha256"]
                if missing == "mismatch":
                    hop["client_build_sha256"] = "c" * 64
    with pytest.raises(ValueError, match="channel and build"):
        verify(plan, data, NOW)


@pytest.mark.parametrize("missing", ["client", "server", "different"])
def test_proxy_replicas_require_independent_paths_even_with_same_binary(
    inputs, missing
):
    for doc in inputs:
        ingress, upstream = doc["hops"]
        ingress["server_build_sha256"] = upstream["client_build_sha256"] = "a" * 64
        ingress["server_instance_id"] = upstream["client_instance_id"] = "pod-1/boot-2"
        for hop, side in ((ingress, "server"), (upstream, "client")):
            replica = dict(hop, id=hop["id"] + "-replica")
            replica[side + "_instance_id"] = "pod-2/boot-1"
            if "connection_id" in hop:
                replica["connection_id"] += "-replica"
            doc["hops"].append(replica)
    rows = verify(*inputs, NOW)["verified_hops"]
    assert (
        rows[0]["server_instance_id"] == rows[1]["client_instance_id"] == "pod-1/boot-2"
    )
    assert (
        rows[2]["server_instance_id"] == rows[3]["client_instance_id"] == "pod-2/boot-1"
    )
    for doc in inputs:
        if missing == "different":
            doc["hops"][3]["client_instance_id"] = "pod-2/boot-2"
        else:
            del doc["hops"][2 if missing == "server" else 3][missing + "_instance_id"]
    with pytest.raises(ValueError, match="each instance"):
        verify(*inputs, NOW)


@pytest.mark.parametrize("side", [0, 1])
@pytest.mark.parametrize("bad", [None, False, "", "other", " padded", "a\nb"])
def test_instance_identity_must_be_printable_and_pinned(inputs, side, bad):
    field = "client_instance_id"
    for doc in inputs:
        doc["hops"][0][field] = "sdk-1"
    inputs[side]["hops"][0][field] = bad
    with pytest.raises(ValueError, match=field):
        verify(*inputs, NOW)
    del inputs[side]["hops"][0][field]
    with pytest.raises(ValueError, match=field):
        verify(*inputs, NOW)


def test_instance_cannot_claim_two_builds_across_channels(inputs):
    for doc in inputs:
        ingress = doc["hops"][0]
        ingress.update(client_instance_id="sdk-1", client_build_sha256="a" * 64)
        other = dict(
            ingress,
            id="direct",
            server="voter",
            channel="pgwire",
            client_build_sha256="b" * 64,
        )
        if "connection_id" in other:
            other["connection_id"] = "direct-1"
        doc["hops"].append(other)
    with pytest.raises(ValueError, match="conflicting builds"):
        verify(*inputs, NOW)


def test_loopback_process_names_are_scoped_to_distinct_services(inputs):
    for doc in inputs:
        ingress, backend = doc["hops"]
        ingress.update(
            endpoint="127.0.0.1:443",
            client_instance_id="worker-1",
            server_instance_id="worker-1",
            client_build_sha256="a" * 64,
            server_build_sha256="b" * 64,
        )
        backend.update(
            endpoint="[::1]:8443",
            client_instance_id="worker-1",
            server_instance_id="worker-1",
            client_build_sha256="b" * 64,
            server_build_sha256="c" * 64,
        )
    assert len(verify(*inputs, NOW)["verified_hops"]) == 2


@pytest.fixture
def mutual_tls(inputs):
    plan, evidence = inputs
    pin = {"client_spki_sha256": "a7" * 32}
    plan["hops"][1]["mutual_tls"] = pin
    evidence["hops"][1]["mutual_tls"] = {
        **pin,
        "client_signature": "ML-DSA-87",
        "client_verified": True,
        "client_chain_mldsa87": True,
        "missing_certificate_rejected": True,
        "classical_client_signature_rejected": True,
    }
    return inputs


def test_mutual_tls_qualifies_only_the_pinned_proxy_leg(mutual_tls):
    plan, evidence = mutual_tls
    incoming, upstream = verify(plan, evidence, NOW)["verified_hops"]
    assert "mutual_tls" not in incoming
    assert upstream["mutual_tls"] == evidence["hops"][1]["mutual_tls"]
    evidence["hops"][1]["chain_mldsa87"] = False
    with pytest.raises(ValueError, match="server|authentication"):
        verify(plan, evidence, NOW)


@pytest.mark.parametrize("role", ["server", "client"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("signature", ["ML-DSA-44", "ML-DSA-65", "Ed25519", "RSA"])
def test_leaf_spki_cannot_claim_incompatible_signatures(
    mutual_tls, role, reverse, signature
):
    plan, evidence = mutual_tls
    edge = evidence["hops"][0]
    for doc in mutual_tls:
        ingress, backend = doc["hops"]
        backend["server_spki_sha256"] = "be" * 32
        ingress["server_spki_sha256"] = (
            backend["server_spki_sha256"]
            if role == "server"
            else backend["mutual_tls"]["client_spki_sha256"]
        )
        if reverse:
            doc["hops"].reverse()
    # Unobserved signatures confer no authentication claim on a hybrid hop.
    assert len(verify(plan, evidence, NOW)["verified_hops"]) == 2
    edge["server_signature"] = "ML-DSA-87"
    assert len(verify(plan, evidence, NOW)["verified_hops"]) == 2
    edge["server_signature"] = signature
    with pytest.raises(ValueError, match="SPKI"):
        verify(plan, evidence, NOW)


def test_compatible_signature_schemes_may_share_a_leaf_key(inputs):
    plan, evidence = inputs
    for doc in inputs:
        for hop in doc["hops"]:
            hop["server_spki_sha256"] = "1a" * 32
    plan["hops"][1]["policy"] = "require_mlkem1024"
    edge, backend = evidence["hops"]
    edge["server_signature"] = "rsa_pss_rsae_sha256"
    backend.update(
        server_signature="rsa_pss_rsae_sha384",
        classical_signature_rejected=False,
        chain_mldsa87=False,
    )
    assert len(verify(plan, evidence, NOW)["verified_hops"]) == 2


@pytest.mark.parametrize("side", [0, 1])
def test_mutual_tls_cannot_borrow_another_legs_identity(mutual_tls, side):
    incoming, upstream = mutual_tls[side]["hops"]
    incoming["mutual_tls"] = upstream.pop("mutual_tls")
    with pytest.raises(ValueError, match="mutual TLS client"):
        verify(*mutual_tls, NOW)


@pytest.mark.parametrize(
    "field,invalid",
    [
        ("client_spki_sha256", "aa" * 32),
        ("client_signature", "Ed25519"),
        ("client_chain_mldsa87", False),
        ("client_verified", 1),
        ("missing_certificate_rejected", False),
        ("classical_client_signature_rejected", "true"),
        ("unplanned", True),
    ],
)
def test_server_proof_cannot_replace_client_proof(mutual_tls, field, invalid):
    proof = mutual_tls[1]["hops"][1]["mutual_tls"]
    proof[field] = invalid
    with pytest.raises(ValueError, match="mutual TLS client"):
        verify(*mutual_tls, NOW)
    if field != "unplanned":
        del proof[field]
        with pytest.raises(ValueError, match="mutual TLS client"):
            verify(*mutual_tls, NOW)


@pytest.mark.parametrize("invalid", [None, "", "A0" * 32, "aa" * 31, [], *MISSING_PINS])
def test_mutual_tls_rejects_matching_invalid_client_pins(mutual_tls, invalid):
    for document in mutual_tls:
        document["hops"][1]["mutual_tls"]["client_spki_sha256"] = invalid
    with pytest.raises(ValueError, match="mutual TLS client"):
        verify(*mutual_tls, NOW)


def test_transport_pins_both_mounts_before_decoding_plan(
    inputs, tmp_path, monkeypatch, capsys
):
    from recovery import transport

    plan, evidence = tmp_path / "plan", tmp_path / "evidence"
    target = tmp_path / "mounted"
    plan.write_text(json.dumps(inputs[0]))
    target.write_text(json.dumps(inputs[1]))
    evidence.symlink_to(target)
    monkeypatch.setattr(sys, "argv", ["transport", str(plan), str(evidence)])
    original = transport.read_bytes

    def replace(pins):
        if pins[0][0] == plan:
            replacement = tmp_path / "replacement"
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)
        else:
            assert [path for path, _ in pins] == [evidence, target]
        return original(pins)

    monkeypatch.setattr(transport, "read_bytes", replace)
    assert main() == 1
    result = capsys.readouterr()
    assert not result.out and "changed before reading" in result.err


@pytest.mark.parametrize(
    "signature", ["RSA", "rsa_pss_rsae_sha256", "ECDSA", "Ed25519"]
)
def test_classical_signature_cannot_also_be_rejected(inputs, signature):
    plan, evidence = inputs
    ingress = evidence["hops"][0]
    ingress.update(server_signature=signature, classical_signature_rejected=False)
    verify(plan, evidence, NOW)
    ingress["classical_signature_rejected"] = True
    with pytest.raises(ValueError, match="signature"):
        verify(plan, evidence, NOW)


@pytest.fixture
def routes(rotation):
    plan, evidence = rotation
    # The same proxy and protocol serve two applications on one listener.
    # The clients and backend authorities differ, as do their TLS sessions.
    for doc in rotation:
        for row in list(doc["hops"]):
            row.update(probe_id="read-docs")
            peer = dict(row, id=row["id"] + "-other", probe_id="read-logs")
            if row["id"] == "ingress":
                peer.update(client="python-sdk")
            else:
                peer.update(server="voter9", endpoint="logs.example.org:8443")
                del peer["issuer_rotation"]
            if doc is evidence:
                peer["connection_id"] += "-other"
            doc["hops"].append(peer)
    return plan, evidence


def test_proxy_route_observations_bind_issuer_transition_to_one_request(routes):
    plan, evidence = routes
    evidence["hops"].reverse()
    verified = verify(plan, evidence, NOW)["verified_hops"]
    assert [row["probe_id"] for row in verified] == ["read-docs"] * 2 + [
        "read-logs"
    ] * 2
    assert "issuer_rotation" in verified[1]
    assert "issuer_rotation" not in verified[3]
    evidence["hops"][0]["probe_id"], evidence["hops"][2]["probe_id"] = (
        evidence["hops"][2]["probe_id"],
        evidence["hops"][0]["probe_id"],
    )
    with pytest.raises(ValueError, match="probe_id"):
        verify(plan, evidence, NOW)


@pytest.mark.parametrize("side", [0, 1])
@pytest.mark.parametrize("bad", [None, False, "  ", "other"])
def test_probe_id_requires_explicit_independent_observation(routes, side, bad):
    hop = routes[side]["hops"][0]
    hop["probe_id"] = bad
    with pytest.raises(ValueError, match="probe_id"):
        verify(*routes, NOW)
    del hop["probe_id"]
    with pytest.raises(ValueError, match="probe_id"):
        verify(*routes, NOW)


@pytest.mark.parametrize("fault", ["partial", "fork", "split", "two_channels"])
def test_proxy_probe_cannot_borrow_a_leg_from_another_route(routes, fault):
    for doc in routes:
        incoming, backend, other, second = doc["hops"]
        if fault == "partial":
            del backend["probe_id"]
        elif fault == "fork":
            second["probe_id"] = backend["probe_id"]
            doc["hops"].remove(other)
        elif fault == "split":
            incoming["probe_id"] = "missing-leg"
        else:
            other["probe_id"] = second["probe_id"] = incoming["probe_id"]
            other["channel"] = second["channel"] = "pgwire"
    with pytest.raises(ValueError, match="proxy|probe"):
        verify(*routes, NOW)


def test_probe_cannot_join_two_direct_paths(inputs):
    plan, evidence = inputs
    plan["proxies"] = []
    for doc in inputs:
        doc["hops"][0]["probe_id"] = "read-docs"
    assert "probe_id" not in verify(plan, evidence, NOW)["verified_hops"][1]
    for doc in inputs:
        doc["hops"][1]["probe_id"] = "read-docs"
    with pytest.raises(ValueError, match="probe"):
        verify(plan, evidence, NOW)


def test_probe_rejects_branch_and_merge_between_proxies(inputs):
    plan, evidence = inputs
    plan["proxies"].append("sidecar")
    for doc in inputs:
        ingress, backend = doc["hops"]
        ingress["probe_id"] = backend["probe_id"] = "read-docs"
        backend["client"] = "sidecar"
        bridge = dict(
            ingress,
            id="bridge",
            client="proxy",
            server="sidecar",
            endpoint="sidecar.example.org:9443",
        )
        if doc is evidence:
            bridge["connection_id"] = "bridge-1"
        doc["hops"].append(bridge)
    assert len(verify(plan, evidence, NOW)["verified_hops"]) == 3
    for doc in inputs:
        duplicate = dict(doc["hops"][-1], id="bridge2")
        if doc is evidence:
            duplicate["connection_id"] = "bridge-2"
        doc["hops"].append(duplicate)
    with pytest.raises(ValueError, match="branching transport probe"):
        verify(plan, evidence, NOW)


@pytest.fixture
def recovery_routes(inputs):
    # Independent synthetic service receipts on a shared terminating proxy.
    plan, evidence = inputs
    services = [
        ("storage.googleapis.com", "storage.objects.get"),
        ("cloudkms.googleapis.com", "Decrypt"),
        ("compute.googleapis.com", "compute.snapshots.get"),
        ("kms.us-east-1.amazonaws.com", "Decrypt"),
    ]
    plan["required_service_probes"] = [host for host, _ in services]
    for document in inputs:
        incoming, upstream = document["hops"]
        document["hops"] = []
        for index, (host, operation) in enumerate(services):
            scope = {
                "authority": host + ":443",
                "operation": operation,
                "resource_sha256": f"{index + 1:064x}",
                "principal_sha256": "ab" * 32,
            }
            client = dict(
                incoming,
                id=host + "-in",
                probe_id=host,
                channel="recovery",
                client="restore-cli",
                client_request=dict(scope),
            )
            server = dict(
                upstream,
                id=host + "-out",
                probe_id=host,
                channel="recovery",
                server=host,
                endpoint=scope["authority"],
                server_request=dict(scope),
            )
            for hop, side in ((client, "client"), (server, "server")):
                if document is evidence:
                    hop["connection_id"] = "session-" + hop["id"]
                    hop[side + "_request"].update(
                        request_id=f"service-request-{index}",
                        succeeded=True,
                        observed_at="2026-12-17T11:59:20Z",
                    )
            document["hops"].extend([client, server])
    return plan, evidence


def test_offline_recovery_requests_bind_terminating_proxy_legs(recovery_routes):
    plan, evidence = recovery_routes
    evidence["hops"].reverse()
    receipt = verify(plan, evidence, NOW)
    assert len(receipt["verified_hops"]) == 8
    assert receipt["verified_requests"] == [
        {
            **hop["client_request"],
            "probe_id": hop["probe_id"],
            "client_hop": hop["id"],
            "server_hop": hop["probe_id"] + "-out",
            "client_observed_at": "2026-12-17T11:59:20Z",
            "server_observed_at": "2026-12-17T11:59:20Z",
            "request_id": f"service-request-{i}",
        }
        for i, hop in enumerate(plan["hops"][::2])
    ]


@pytest.mark.parametrize(
    "change",
    [
        "ingress",
        "service",
        "time",
        "server_signature",
        "chain_mldsa87",
        "classical_signature_rejected",
        "mlkem768_rejected",
    ],
)
def test_archive_route_receipt_keeps_both_tls_legs_and_the_service_observation(
    recovery_routes, change
):
    from recovery.object_transport import route_digests

    plan, evidence = recovery_routes

    def digests():
        return route_digests(verify(plan, evidence, NOW))

    before = digests()
    origin, terminal = evidence["hops"][:2]
    plan["hops"].reverse()
    evidence["hops"].reverse()
    assert digests() == before
    if change == "ingress":
        origin["key_exchange"] = "SecP384r1MLKEM1024"
    elif change == "service":
        terminal["connection_id"] = "another-service-connection"
    elif change == "time":
        terminal["server_request"]["observed_at"] = "2026-12-17T11:59:21Z"
    else:
        origin[change] = "ML-DSA-87" if change == "server_signature" else False
    after = digests()
    assert {key for key in before if before[key] != after[key]} == {
        "storage.googleapis.com"
    }


def shared_proxy_routes(gcs, s3):
    """A single collector plan with two independent downloads on one proxy build."""
    plan = dict(gcs[0], proxies=["proxy"], hops=[])
    plan["required_service_probes"] = [
        probe for route in (gcs, s3) for probe in route[0]["required_service_probes"]
    ]
    events = dict(gcs[1], hops=[])
    for doc, google, amazon in zip((plan, events), gcs, s3):
        for hop in google["hops"] + amazon["hops"]:
            origin = dict(
                hop,
                id=hop["id"] + "-in",
                endpoint="edge.example.org:443",
                server="proxy",
                server_instance_id="egress",
                server_build_sha256="8" * 64,
                server_spki_sha256="9" * 64,
            )
            del origin["server_request"]
            if doc is events:
                origin["connection_id"] = "edge-" + hop["connection_id"]
                origin["server_signature"] = "ML-DSA-87"
            terminal = dict(
                hop,
                client="proxy",
                client_instance_id="egress",
                client_build_sha256="8" * 64,
            )
            del terminal["client_request"]
            doc["hops"].extend([origin, terminal])
    return plan, events


def add_kms_route(route, templates, when, change):
    """Add an independently observed KMS operation alongside an archive GET."""
    plan, events = route
    plan["proxies"] = ["proxy"]
    probe = "key-unwrap" if change else "kms"
    plan["required_service_probes"].append(probe)
    for document, template in zip(route, templates, strict=True):
        origin, terminal = deepcopy(template["hops"][2:4])
        for hop in (origin, terminal):
            hop.update(id=probe + "-" + hop["id"], probe_id=probe)
        client, server = origin["client_request"], terminal["server_request"]
        if document is events:
            client["observed_at"] = server["observed_at"] = when
            if change == "kms_other_request":
                client["request_id"] = server["request_id"] = "other"
            if change == "kms_session":
                origin["connection_id"] = "different-client-session"
        elif change == "kms_policy":
            terminal["policy"] = "require_hybrid"
        if change and change.startswith("kms_window_"):
            # Two requests can reuse a connection. A separate collector's
            # earliest observation of its handshake must cover both.
            if document is events:
                later = "2026-12-17T11:59:25Z"
                client["request_id"] = server["request_id"] = "other"
                client["observed_at"] = server["observed_at"] = later
                leg = terminal if change == "kms_window_terminal" else origin
                leg["observed_at"] = when if change == "kms_window_touch" else later
                if change == "kms_window_distinct":
                    leg["connection_id"] = "other-session"
            if change == "kms_window_link":
                del origin["client_request"], terminal["server_request"]
                if document is plan:
                    plan["required_service_probes"].remove(probe)
        if change == "kms_resource":
            client["resource_sha256"] = server["resource_sha256"] = "bd" * 32
        if change in (
            "kms_principal",
            "kms_other_request",
            "kms_other_run",
            "kms_other_deployment",
        ):
            client["principal_sha256"] = server["principal_sha256"] = "bd" * 32
        if change == "kms_operation":
            client["operation"] = server["operation"] = "Encrypt"
        if change == "kms_authority":
            # A wholly unrelated route can have consistent session claims
            # while assigning a different target to the same request.
            terminal["endpoint"] = "keys.example.org:443"
            client["authority"] = server["authority"] = terminal["endpoint"]
            if document is events:
                terminal["connection_id"] = "other-target"
        document["hops"].extend((origin, terminal))


@pytest.mark.parametrize(
    "claim,conflict",
    [
        ("compatible", False),
        ("shared_proxy", False),
        ("kms_alias", False),
        ("kms_window_origin", True),
        ("kms_window_terminal", True),
        ("kms_window_link", True),
        ("kms_window_distinct", False),
        ("kms_window_touch", False),
        ("kms_other_request", False),
        ("kms_other_run", False),
        ("kms_other_deployment", False),
        ("kms_operation", True),
        ("kms_principal", True),
        ("kms_resource", True),
        ("kms_session", True),
        ("kms_authority", True),
        ("kms_policy", True),
        ("leaf", True),
        ("mutual_tls", True),
        ("issuer_rotation", True),
        ("no_chain_claim", False),
        ("different_key", False),
        ("instance", True),
        ("independent_deployment", False),
        ("later_build", False),
        ("later_signature", True),
        ("same_session", True),
        ("later_session", False),
        ("other_deployment_session", False),
        ("split_leaf", True),
        ("split_both", True),
        ("split_issuer", True),
        ("split_instance", True),
        ("split_compatible", False),
        ("split_control_classical", True),
        ("split_control_permitted", False),
        ("split_control_mldsa", False),
        ("split_control_other_session", False),
        ("split_negative_signature", True),
        ("split_negative_group", True),
        ("split_negative_match", False),
        ("split_different_session", False),
        ("later_split_leaf", False),
    ],
)
def test_fleet_reconciles_tls_identities_across_gcs_and_s3(
    tmp_path, rotation, mutual_tls, recovery_routes, claim, conflict
):
    import verify_key_retirement_evidence as fleet
    from recovery import cloudtrail, gcs_transport
    from recovery.authority import pin_file
    from test_verify_aws_storage_encryption import s3_transport_fixture
    from test_verify_gcs_backup_recovery import gcs_transport_documents

    # The independently approved routes have distinct archives, media
    # request IDs and principals. They may also observe the same KMS call.
    when = "2026-12-17T11:59:10Z"
    scope = dict(deployment="offline", run_id="restore-1")
    reports, results = {}, {}

    def check(provider, verifier, report, plan, events, records=None):
        def pin(label, doc):
            path = tmp_path / f"{provider}-{label}.json"
            path.write_text(json.dumps(doc))
            return path, hashlib.sha256(path.read_bytes()).hexdigest()

        config = dict(
            deployment=plan["deployment"],
            run_id=plan["run_id"],
            inventory_sha256="1" * 64,
            audit_sha256="2" * 64,
        )
        config["plan"], config["plan_sha256"] = pin("plan", plan)
        config["evidence"], config["evidence_sha256"] = pin("events", events)
        if records:
            path, digest = pin("trail", dict(Records=records))
            config["cloudtrail"] = [dict(path=path, sha256=digest)]
        scan = fleet.FleetEvidence([])
        _, report["report_sha256"] = pin("report", report)
        proof = verifier(config, [report], pin_file, NOW, scan.envelope_bindings)
        assert proof["matched_generations"] == 1
        assert "client_instance_id" not in json.dumps(proof)
        reports[provider] = (dict(audit=provider), report, scan)
        results[provider] = dict(status=fleet.CLEAR, recovery_transport=proof)

    key = (
        mutual_tls[0]["hops"][1]["mutual_tls"]["client_spki_sha256"]
        if claim == "mutual_tls"
        else rotation[0]["hops"][1]["issuer_rotation"]["active_spki_sha256"]
    )
    interval = dict(started_at=when, completed_at=when)
    first = (
        dict(scope, run_id="earlier")
        if claim.startswith("later") or claim == "kms_other_run"
        else scope
    )
    if claim in (
        "independent_deployment",
        "other_deployment_session",
        "kms_other_deployment",
    ):
        first = dict(scope, deployment="other")
    gcs = dict(
        environment="gcs",
        bucket="backups",
        object="g",
        generation="7",
        **interval,
        archive=dict(sha256="3" * 64, size_bytes=100),
        media_request=dict(
            **first, **interval, request_id_sha256=gcs_transport.request_digest("media")
        ),
    )
    plan, events = gcs_transport_documents(
        first, when, "storage.googleapis.com:443", "gs://backups/g#7", "media"
    )
    for doc in (plan, events):
        doc["hops"][0].update(
            server_spki_sha256=key,
            client="cli",
            client_instance_id="restore",
            client_build_sha256="4" * 64,
        )
    events["hops"][0]["server_signature"] = (
        "ML-DSA-87"
        if claim in ("compatible", "split_compatible") or claim.startswith("kms_")
        else "ML-DSA-65"
    )
    google_route = plan, events
    connection = events["hops"][0]["connection_id"]

    s3 = dict(
        audit="s3-restore",
        status="verified",
        environment="s3",
        **interval,
        bucket="backups",
        region="us-west-2",
        bucket_owner="123456789012",
        object_key="a",
        version="v8",
        verified_recovery_bytes=200,
        recovery_principal="arn:aws:sts::123456789012:assumed-role/recovery/job",
        recovery_role_id="AROAEXAMPLERECOVERY",
        archive=dict(sha256="5" * 64, size_bytes=200),
        media_request=dict(**scope, **interval),
    )
    fixture = s3_transport_fixture(s3, "s3://backups/a?versionId=v8")
    plan, events = fixture["plan"], fixture["evidence"]
    for index, doc in enumerate((plan, events)):
        hop = doc["hops"][0]
        if claim in (
            "instance",
            "split_instance",
            "later_build",
            "independent_deployment",
        ):
            hop.update(client_instance_id="restore", client_build_sha256="6" * 64)
        elif claim in ("same_session", "later_session", "other_deployment_session"):
            if index:
                hop["connection_id"] = connection
        elif claim == "mutual_tls":
            hop["mutual_tls"] = mutual_tls[index]["hops"][1]["mutual_tls"]
        elif claim in ("issuer_rotation", "no_chain_claim", "split_issuer"):
            hop["issuer_rotation"] = rotation[index]["hops"][1]["issuer_rotation"]
            if index:
                hop["chain_mldsa87"] = claim != "no_chain_claim"
        else:
            hop["server_spki_sha256"] = (
                "7" * 64
                if claim in ("different_key", "shared_proxy")
                or claim.startswith(("split_control_", "split_negative_"))
                else key
            )
            if index:
                hop["server_signature"] = "ML-DSA-87"
    if "split_" in claim:
        # The provider's own plan pins the identity. Only the other
        # collector records the signature, chain or build on that session.
        pin, observation = {
            "split_instance": ("client_instance_id", "client_build_sha256"),
            "split_issuer": ("issuer_rotation", "chain_mldsa87"),
        }.get(claim, ("server_spki_sha256", "server_signature"))

        def split(primary, other):
            for original, overlap in zip(primary, other):
                source = original["hops"][0]
                shared = dict(source)
                for field in ("probe_id", "client_request", "server_request", pin):
                    del shared[field]
                source.pop(observation, None)
                if "connection_id" in shared and claim == "split_different_session":
                    shared["connection_id"] = "independent"
                overlap["hops"].append(shared)

        split((plan, events), google_route)
        if claim.startswith("split_control_"):
            # Only the S3 observer ran the rejection control. The
            # overlapping GCS observation records the actual signature.
            events["hops"][0]["classical_signature_rejected"] = (
                claim != "split_control_permitted"
            )
            overlap = google_route[1]["hops"][-1]
            if claim != "split_control_mldsa":
                overlap["server_signature"] = "Ed25519"
            if claim == "split_control_other_session":
                overlap["connection_id"] = "independent"
        if claim.startswith("split_negative_"):
            # Same negotiated signature and group. Check the independently
            # reported negative controls even on a hybrid-only route.
            field = (
                "mlkem768_rejected"
                if claim == "split_negative_group"
                else "classical_signature_rejected"
            )
            events["hops"][0].update(server_signature="ML-DSA-87")
            events["hops"][0][field] = True
            google_route[1]["hops"][-1][field] = claim == "split_negative_match"
        if claim == "split_both":
            split(google_route, (plan, events))
    if claim.startswith("kms_"):
        add_kms_route(google_route, recovery_routes, when, None)
        add_kms_route((plan, events), recovery_routes, when, claim)
        # Only the other endpoint's time proves the conflict.
        origin, terminal = google_route[1]["hops"][-2:]
        if claim == "kms_window_origin":
            origin["client_request"]["observed_at"] = "2026-12-17T11:59:30Z"
        elif claim == "kms_window_terminal":
            terminal["server_request"]["observed_at"] = "2026-12-17T11:59:30Z"
    if claim == "shared_proxy":
        google_route = shared_proxy_routes(google_route, (plan, events))
        plan, events = google_route
    check(fleet.GCS, gcs_transport.verify, gcs, *google_route)
    check(fleet.S3, cloudtrail.verify_s3_recovery, s3, plan, events, fixture["records"])
    if claim == "shared_proxy":
        google, amazon = (
            results[p]["recovery_transport"] for p in (fleet.GCS, fleet.S3)
        )
        assert google["evidence_sha256"] == amazon["evidence_sha256"]
        read_gcs, read_s3 = google["recoveries"][0], amazon["recoveries"][0]
        assert read_gcs["operation"] == "storage.objects.get"
        assert read_s3["operation"] == "s3:GetObject"
        assert read_gcs["route_sha256"] != read_s3["route_sha256"]

    status = fleet.fleet_status(["retiring"], reports, results)
    expected = fleet.UNVERIFIED if conflict else fleet.CLEAR
    assert status["keys"][0]["status"] == expected
    for row in results.values():
        assert row["status"] == expected
        assert ("recovery_transport" in row) is not conflict


@pytest.mark.parametrize("leg", ["origin", "proxy", "terminal"])
@pytest.mark.parametrize("side", ["client_request", "server_request"])
def test_request_cannot_predate_any_tls_leg(recovery_routes, leg, side):
    plan, evidence = recovery_routes
    plan["proxies"].append("gateway")
    for document in recovery_routes:
        origin, target = document["hops"][:2]
        middle = dict(target, id="middle", server="gateway", endpoint="gateway:443")
        del middle["server_request"]
        target["client"] = "gateway"
        document["hops"].append(middle)
    origin, target = evidence["hops"][:2]
    middle = evidence["hops"][-1]
    middle["connection_id"] = "session-middle"
    late = {"origin": origin, "proxy": middle, "terminal": target}[leg]
    late["observed_at"] = "2026-12-17T11:59:35Z"
    origin["client_request"]["observed_at"] = late["observed_at"]
    target["server_request"]["observed_at"] = late["observed_at"]
    # Other probes have independent windows. The order of evidence is arbitrary.
    evidence["hops"].reverse()
    assert len(verify(plan, evidence, NOW)["verified_requests"]) == 4
    for row in (origin, target):
        if side in row:
            row[side]["observed_at"] = "2026-12-17T11:59:20Z"
    with pytest.raises(ValueError, match="outside TLS observation window"):
        verify(plan, evidence, NOW)


def test_offline_direct_gcs_requires_both_observers(recovery_routes):
    plan, evidence = recovery_routes
    for doc in recovery_routes:
        origin, target = doc["hops"][:2]
        target.update(client=origin["client"], client_request=origin["client_request"])
        doc["hops"] = [target]
    plan["proxies"] = []
    del plan["required_service_probes"]
    receipt = verify(plan, evidence, NOW)["verified_requests"][0]
    assert (
        receipt["client_hop"] == receipt["server_hop"] == "storage.googleapis.com-out"
    )
    for doc in recovery_routes:
        del doc["hops"][0]["server_request"]
    with pytest.raises(ValueError, match="service request"):
        verify(plan, evidence, NOW)


@pytest.mark.parametrize("leg,side", [(0, "client_request"), (1, "server_request")])
@pytest.mark.parametrize(
    "field,bad",
    [
        ("authority", "other.example.org:443"),
        ("principal_sha256", "cd" * 32),
        ("operation", "storage.objects.list"),
        ("resource_sha256", "03" * 32),
        ("succeeded", 1),
        ("succeeded", False),
        ("request_id", "other-request"),
        ("observed_at", "2026-12-17T11:58:59Z"),
        ("observed_at", "2026-12-17T12:00:01Z"),
    ],
)
def test_offline_gcs_rejects_unmatched_service_evidence(
    recovery_routes, leg, side, field, bad
):
    plan, evidence = recovery_routes
    proof = evidence["hops"][leg][side]
    proof[field] = bad
    with pytest.raises(ValueError):
        verify(plan, evidence, NOW)
    del proof[field]
    with pytest.raises(ValueError):
        verify(plan, evidence, NOW)


@pytest.mark.parametrize("field", ["principal_sha256", "resource_sha256"])
@pytest.mark.parametrize("missing", MISSING_PINS)
def test_both_endpoints_must_name_real_service_inputs(recovery_routes, field, missing):
    for doc in recovery_routes:
        first, target = doc["hops"][:2]
        first["client_request"][field] = target["server_request"][field] = missing
    with pytest.raises(ValueError, match="unverified service request"):
        verify(*recovery_routes, NOW)


@pytest.mark.parametrize(
    "fault",
    [
        "cross_route",
        "wrong_authority",
        "different_principal",
        "proxy_as_client",
        "proxy_as_server",
        "no_probe",
        "one_leg",
        "unplanned",
        "unobserved",
        "reused",
        "raw_identity",
        "raw_content",
        "missing_required",
        "partial_inventory",
        "empty_inventory",
        "duplicate_probe",
    ],
)
def test_recovery_service_proof_requires_one_complete_request(recovery_routes, fault):
    plan, evidence = recovery_routes
    for doc in recovery_routes:
        first, target, other, second = doc["hops"][:4]
        if fault == "cross_route":
            target["server_request"], second["server_request"] = (
                second["server_request"],
                target["server_request"],
            )
        elif fault == "wrong_authority":
            target["endpoint"] = "storage.example.org:443"
        elif fault == "different_principal":
            target["server_request"]["principal_sha256"] = "cd" * 32
        elif fault == "proxy_as_client":
            target["client_request"] = first.pop("client_request")
        elif fault == "proxy_as_server":
            first["server_request"] = target.pop("server_request")
        elif fault == "no_probe":
            del first["probe_id"], target["probe_id"]
        elif fault == "one_leg":
            del target["server_request"]
        elif fault == "unplanned" and doc is plan:
            del first["client_request"]
        elif fault == "unobserved" and doc is evidence:
            del target["server_request"]
        elif fault == "reused" and doc is evidence:
            other["client_request"]["request_id"] = second["server_request"][
                "request_id"
            ] = first["client_request"]["request_id"]
        elif fault == "raw_identity":
            first["client_request"]["principal_sha256"] = target["server_request"][
                "principal_sha256"
            ] = "some-account"
        elif fault == "raw_content":
            first["client_request"]["body"] = target["server_request"]["body"] = "data"
        elif fault == "missing_required":
            del first["client_request"], target["server_request"]
        elif fault == "partial_inventory" and doc is plan:
            plan["required_service_probes"].pop()
        elif fault == "empty_inventory" and doc is plan:
            plan["required_service_probes"] = []
        elif fault == "duplicate_probe" and doc is plan:
            plan["required_service_probes"].append(first["probe_id"])
    with pytest.raises(ValueError):
        verify(plan, evidence, NOW)


def test_offline_service_cli_requires_pinned_operations(
    recovery_routes, tmp_path, monkeypatch, capsys
):
    plan, evidence = recovery_routes
    # Two provider authorities share a leaf key. Their TLS minimums differ.
    for doc in recovery_routes:
        doc["hops"][1]["server_spki_sha256"] = "af" * 32
        doc["hops"][3]["server_spki_sha256"] = "af" * 32
    plan["hops"][1]["policy"] = "require_mlkem1024"
    at = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    for hop in evidence["hops"]:
        hop["observed_at"] = at
        for field in ("client_request", "server_request"):
            if field in hop:
                hop[field]["observed_at"] = at
    inventory = tmp_path / "plan.json"
    observed = tmp_path / "evidence.json"
    inventory.write_text(json.dumps(plan))
    observed.write_text(json.dumps(evidence))
    monkeypatch.setattr(sys, "argv", ["transport", str(inventory), str(observed)])
    assert main() == 0
    receipt = json.loads(capsys.readouterr().out)
    assert len(receipt["verified_requests"]) == 4
    # A negative provider observation cannot produce a link-only success.
    evidence["hops"][3]["server_request"]["succeeded"] = False
    observed.write_text(json.dumps(evidence))
    assert main() == 1
    output = capsys.readouterr()
    assert not output.out and "service request" in output.err
    # Successful request IDs cannot reconcile contradictory key observations.
    evidence["hops"][3]["server_request"]["succeeded"] = True
    evidence["hops"][1].update(
        server_signature="Ed25519",
        classical_signature_rejected=False,
        chain_mldsa87=False,
    )
    observed.write_text(json.dumps(evidence))
    assert main() == 1
    output = capsys.readouterr()
    assert not output.out and "SPKI" in output.err
