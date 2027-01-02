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

"""Verify a suspended unique-index build directly against enrolled voters."""

import base64
import hashlib
import json
import struct
import time
from urllib.parse import quote

import pytest
import requests
import test_backup_restore as backups
import test_online_merge_recovery as faults
import test_relational_integrity_recovery as integrity
from blake3 import blake3
from conftest import internal_service_headers, setting_authority_header
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PublicKey
from helpers import execute_distributed_sql, wait_until
from test_released_root_proofs import _checked, _root_digest

three_by_three_backup_cluster = backups.three_by_three_backup_cluster
owner_link_fault = faults.owner_link_fault
faulted_merge_cluster = faults.faulted_merge_cluster


def _fixed(value, size=32):
    # Zig can render fixed byte arrays as UTF-8 strings or JSON arrays.
    assert isinstance(value, (str, list))
    raw = value.encode() if isinstance(value, str) else bytes(value)
    assert len(raw) == size
    return raw


def _physical_head(value):
    if value is None:
        return bytes(84)
    return _checked(
        struct.pack("<4sIQI", b"AIDH", 2, value["revision"], value["schema_version"])
        + _fixed(value["blob_digest"])
    )


def _owner_binding(b):
    """Encode the durable owner_job.Binding, including the topology fence."""
    assert b["authority"] == "raft" and b["phase"] == "reserved"
    f = b["fence"]
    assert f["role"] == "index_build"
    ns = f["namespace"]
    fence = _checked(
        b"AIT1\x0c\0\0\0"
        + struct.pack(
            "<6Q",
            f["transition_id"],
            f["attempt"],
            f["peer_group_id"],
            ns["table_id"],
            ns["shard_id"],
            ns["range_id"],
        )
        + _fixed(f["catalog_digest"])
        + struct.pack("<QQ", f["owner_group_id"], f["admission_epoch"])
    )
    prior = b.get("physical_before")
    owner = _checked(
        b"AIOJ\x04\0\0\0"
        + _fixed(b["id"], 16)
        + _fixed(b["plan_digest"])
        + _fixed(b["owner_digest"])
        + fence
        + struct.pack("<HBBB3x", b["ordinal"], 1, prior is not None, 1)
        + _fixed(b["integrity_before"])
        + _fixed(b["integrity_reserved"])
        + _fixed(b["integrity_candidate"])
        + _fixed(b["schema_before"])
        + _physical_head(prior)
        + _physical_head(b["physical_reserved"])
        + _physical_head(b["physical_candidate"])
        + struct.pack(">QI", b["index"]["generation"], b["index"]["slot"])
        + _fixed(b["inputs_digest"])
    )
    assert len(owner) == 688
    return owner


def _source_digest(observation, status, group, physical, expected_keys):
    assert observation.get("consumed") is None
    assert (
        not observation["replication_pending"] and observation.get("error_name") is None
    )
    b = observation["binding"]
    assert _fixed(b["id"], 16).hex() == status["publication_id"]
    assert _fixed(b["plan_digest"]).hex() == status["plan_digest"]
    assert b["fence"]["owner_group_id"] == group
    assert b["fence"]["namespace"]["table_id"] == int(status["table_id"])
    owner = _owner_binding(b)

    # First unconsumed AICB page. Tie the signed header to actual synthetic
    # rows, independently of the logical digest carried in the countersignature.
    h = _fixed(observation["header"]["bytes"], 320)
    assert h[:8] == b"AICB\x01\0\0\0" and h[8:40] == blake3(owner).digest()
    assert h[288:] == blake3(h[:288]).digest()
    name_len, count, size, ordinal = struct.unpack_from("<IIIQ", h, 92)
    assert ordinal == 1 and h[256:288] == bytes(32)
    assert h[112] == 1 and h[184] in (0, 1)
    position = struct.unpack_from("<QQ", h, 113)
    assert min(position) > 0
    payload = base64.b64decode(observation["payload_b64"], validate=True)
    assert size == len(payload) and h[224:256] == blake3(payload).digest()
    assert payload[:name_len] == physical.encode()
    assert count == len(expected_keys) > 0
    offset = name_len
    actual = []
    for _ in range(count):
        key_len, tuple_len = struct.unpack_from("<II", payload, offset)
        offset += 8
        assert key_len and tuple_len
        actual.append(payload[offset : offset + key_len].decode())
        offset += key_len + tuple_len
    assert offset == size and set(actual) == expected_keys
    return blake3(
        b"antfly/private-unique-source-batch/v1" + owner + h[288:]
    ).digest(), position


def _countersignature(
    encoded,
    pin,
    commitment,
    logical,
    *,
    context=b"antfly/index-source-batch/mldsa87/v1",
):
    assert encoded
    raw = base64.b64decode(encoded + "=" * (-len(encoded) % 4), validate=True)
    assert base64.b64encode(raw).decode().rstrip("=") == encoded
    assert len(raw) == 2592 + 4627 + 32
    public = bytes.fromhex(pin["public_key"])
    key_id = hashlib.sha256(b"antfly/root-key/v2/ml-dsa-87" + public).digest()
    assert key_id.hex() == pin["key_id"]
    assert raw[:2592] == public and raw[-32:] == logical
    message = hashlib.sha384(context + b"\0" + commitment + key_id + logical).digest()
    MLDSA87PublicKey.from_public_bytes(public).verify(
        raw[2592:-32], message, context=context
    )
    return blake3(message).digest()


def _completed_prefix(backend, cut, identity, position):
    if backend == "raft":
        assert cut is None
        return b""
    assert backend == "quepaxa" and cut is not None
    assert cut["incarnation"] == identity["metadata_incarnation"]
    assert cut["configuration"] >= position[0] and cut["index"] >= position[1]
    assert any(_fixed(cut["hash"]))
    return (
        cut["incarnation"].encode("ascii")
        + struct.pack("<QQ", cut["configuration"], cut["index"])
        + _fixed(cut["hash"])
    )


def _root_commitment(
    proof, logical, identity, reporter, replica, generation, *, prefix=b""
):
    assert proof["identity"] == identity
    assert proof["authority"] == {"raft": replica}
    assert proof["reporter_incarnation"] == reporter > 0
    assert proof["root_generation"] == generation > 0
    assert proof.get("native_pin") is None
    if not prefix:
        assert proof.get("quepaxa_prefix") is None
    classical = _fixed(identity["public_key"])
    message = blake3(
        b"antfly/index-build-owner-receipt/v2"
        + _root_digest({**identity, "public_key": classical})
        + logical
        + struct.pack("<QQ", reporter, generation)
        + b"raft"
        + struct.pack("<Q", replica)
        + prefix
    ).digest()
    signature = _fixed(proof["signature"], 64)
    Ed25519PublicKey.from_public_bytes(classical).verify(signature, message)
    return blake3(b"antfly/index-owner-accepted-root/v1" + message + signature).digest()


def _verify_source(
    source, logical, position, *, identity, pin, reporter, replica, backend
):
    assert source.get("signing_failure") is None
    proof = source["signed_source"]
    cut = _completed_prefix(backend, proof.get("quepaxa_prefix"), identity, position)
    commitment = _root_commitment(
        proof,
        logical,
        identity,
        reporter,
        replica,
        source["root_generation"],
        prefix=b"quepaxa-completed-prefix/v1\0" + cut if cut else b"",
    )
    _countersignature(source["source_mldsa87"], pin, commitment, logical)


def _enrollment(cluster, previous=None):
    """Read keys from independent catalog enrollments before asking any signer."""
    owner = cluster.metadata_work_owner_once()
    if owner is None:
        return None
    snapshot = cluster.metadata_snapshot(owner, request_timeout_s=6)
    assert snapshot["status"]["metadata_incarnation"] == cluster.catalog_incarnation
    stores = {}
    roots = {}
    for node in cluster.data_node_ids:
        (store,) = [s for s in snapshot["stores"] if s["node_id"] == node]
        if not store["live"] or not store["reporter_incarnation"]:
            return None
        if previous and previous[node]["reporter"] == store["reporter_incarnation"]:
            return None
        stores[node] = store
        roots[node] = {
            "metadata_incarnation": cluster.catalog_incarnation,
            "node_id": node,
            "store_id": store["store_id"],
            "root_incarnation": store["replica_root_incarnation"],
            "public_key": store["replica_root_public_key"],
        }

    pins = {}
    first, second, third = cluster.data_node_ids
    for peer in (second, third):
        reply = cluster._admin_catalog(
            cluster.metadata_admin_urls[owner],
            {"store_root_pq_pins": [roots[first], roots[peer]]},
        )
        if reply.status_code in (503, 504):
            return None
        assert reply.status_code == 200
        a, b = reply.json()
        first_pin = pins.setdefault(first, a)
        assert a and b and a == first_pin
        pins[peer] = b
    assert len({pin["key_id"] for pin in pins.values()}) == 3
    result = {}
    for node, root in roots.items():
        if previous:
            assert root == previous[node]["identity"]
            assert pins[node] == previous[node]["pin"]
        result[node] = {
            "identity": root,
            "pin": pins[node],
            "reporter": stores[node]["reporter_incarnation"],
        }
    return snapshot, result


def _request_budget(deadline):
    remaining = 6.0 if deadline is None else min(6.0, deadline - time.monotonic())
    if remaining < 0.001:
        pytest.fail("index consumption proof deadline exceeded")
    return remaining, str(min(5000, int(remaining * 1000)))


def _index_owner(cluster, session, table, group, snapshot, status, roots):
    voter = cluster.wait_for_group_work_owner(session, table, group, snapshot=snapshot)
    node = cluster.data_node_ids[voter]
    table_id = int(status["table_id"])
    (physical,) = [
        row["name"] for row in snapshot["tables"] if row["table_id"] == table_id
    ]
    (intent,) = [
        row
        for row in snapshot["placement_intents"]
        if row["record"]["local_node_id"] == node and row["record"]["group_id"] == group
    ]
    assert intent["store_id"] == roots[node]["identity"]["store_id"]
    assert intent["serving_state"] == "serving"

    owner = {
        **roots[node],
        "replica": intent["record"]["replica_id"],
        "backend": cluster.data_backend,
    }

    def control(operation, *, deadline=None, **options):
        timeout, milliseconds = _request_budget(deadline)
        return requests.post(
            f"{cluster.data_urls[voter]}/internal/v1/groups/{group}/tables/"
            f"{quote(physical, safe='')}/relational-index-control",
            headers={
                **internal_service_headers(),
                "X-Antfly-Index-Control-Remaining-Ms": milliseconds,
            },
            json={
                "table_id": table_id,
                "group_id": group,
                "id": list(bytes.fromhex(status["publication_id"])),
                "operation": operation,
                **options,
            },
            timeout=timeout,
            allow_redirects=False,
        )

    return physical, owner, control


def _read_source(
    cluster, session, table, group, snapshot, status, roots, keys, *, pending, previous
):
    physical, owner, control = _index_owner(
        cluster, session, table, group, snapshot, status, roots
    )
    reply = control("source")
    if reply.status_code == 503 and reply.text in {
        "IndexOwnerReceiptChanged",
        "GenerationAdmissionPending",
        "GroupLeaderUnavailable",
        "MetadataReplicationPending",
        "NotLeader",
        "ReadUnavailable",
    }:
        return None
    assert reply.status_code == 200, reply.text[:80]
    result = reply.json()
    assert isinstance(result, dict) and len(result) == 1
    if "raft_recovery" in result:
        # One shard can retry delivery before another has replaced its
        # reservation proof. Only the worker may accept that re-attestation.
        assert previous is not None
        _check_reservation_recovery(
            cluster, result["raft_recovery"], status, group, owner, previous, snapshot
        )
        return None
    assert "raft_source" in result, tuple(result)
    source = result["raft_source"]
    observation = source["observation"]
    if observation.get("header") is None:
        # The worker may have advanced another shard first.
        assert not any(
            source.get(k)
            for k in ("signed_source", "source_mldsa87", "signing_failure")
        )
        assert observation.get("payload_b64") is None
        return None
    logical, position = _source_digest(observation, status, group, physical, keys)
    # Signing takes a second local ownership snapshot. If it cannot be
    # obtained the worker leaves this page pending. Pin its content across
    # attempts but never return it as evidence until both signatures verify.
    assert source["root_generation"] > 0
    if group in pending:
        assert pending[group] == logical
    if source.get("signing_failure") is not None:
        assert source["signing_failure"] in (
            "authority_changed",
            "signing_failed",
            "identity_unavailable",
        )
        assert (
            source.get("signed_source") is None and source.get("source_mldsa87") is None
        )
        pending[group] = logical
        return None
    assert source.get("signed_source") and source.get("source_mldsa87")
    _verify_source(source, logical, position, **owner)
    return logical, _fixed(observation["header"]["bytes"], 320)


def _source_query(status, group):
    return {
        "table_id": int(status["table_id"]),
        "group_id": group,
        "id": list(bytes.fromhex(status["publication_id"])),
    }


def _retained_source(cluster, status, group, batch, *, deadline=None):
    # This read checks the owner-directory hash and the canonical completion
    # proof on the retained source record. Its head does not expose signatures.
    query = _source_query(status, group)
    result = _index_catalog_read(
        cluster, {"relational_index_source_accept_status": query}, deadline=deadline
    )
    returned = result["query"]
    assert returned["table_id"] == query["table_id"]
    assert returned["group_id"] == group
    assert _fixed(returned["id"], 16) == bytes(query["id"])
    assert result["completed"] is True and result["replication_pending"] is False
    head = result["head"]
    assert head["state"] == "ready" and head["rows"] == 1
    assert (
        _fixed(head["metadata_incarnation"]) == status["metadata_incarnation"].encode()
    )
    assert _fixed(head["binding_digest"]) == batch[8:40]
    assert _fixed(head["scope_digest"]) == batch[40:72]
    assert all(
        any(_fixed(head[key]))
        for key in ("logical_digest", "accepted_root", "provenance", "decision_digest")
    )
    sequence = struct.unpack_from("<Q", batch, 121)[0]
    if batch[184] == 1:
        assert head["ordinal"] == 1 and head["source_sequence"] == sequence
        assert head["batch_rows"] == 1 and head["previous_rows"] == 0
        assert _fixed(head["batch_digest"]) == batch[288:]
    else:
        # A bounded producer can stop after the row and prove EOF on a
        # later empty page. Its accepted prefix still contains that row.
        assert batch[184] == 0 and head["ordinal"] > 1
        assert head["source_sequence"] > sequence
        assert head["batch_rows"] == 0 and head["previous_rows"] == 1
    return head


def _consumption_digest(record, head):
    # SourceStream.Consumption retains the original producer header and the
    # later position at which the accepted prefix was consumed.
    assert record["accepted"] == {
        key: value
        for key, value in head.items()
        if key
        not in ("accepted_root", "provenance", "previous_rows", "previous_provenance")
    }
    raw = _fixed(record["header"]["bytes"], 320)
    assert raw[:8] == b"AICB\x01\0\0\0"
    assert raw[8:40] == _fixed(head["binding_digest"])
    assert raw[40:72] == _fixed(head["scope_digest"])
    assert raw[288:] == blake3(raw[:288]).digest() == _fixed(head["batch_digest"])
    assert raw[112] == raw[184] == 1
    assert struct.unpack_from("<Q", raw, 104)[0] == head["ordinal"]
    assert struct.unpack_from("<I", raw, 96)[0] == head["batch_rows"]
    term, index = struct.unpack_from("<QQ", raw, 113)
    cut = record["position"]["raft"]
    assert cut["term"] >= term > 0
    assert cut["index"] > index == head["source_sequence"] > 0
    position = cut["term"], cut["index"]
    logical = blake3(
        b"antfly/private-unique-source-consumed/v1"
        + _fixed(head["metadata_incarnation"])
        + _fixed(head["binding_digest"])
        + _fixed(head["batch_digest"])
        + _fixed(head["decision_digest"])
        + struct.pack("<QQBQQ16x", head["ordinal"], head["rows"], 1, *position)
    ).digest()
    return logical, position


def _committed_consumption(status, group, control, generation, head, deadline):
    # Before requesting a fresh proof, read the exact already-committed
    # consumption on the same held owner. Never supply a position or a grant.
    source_reply = control("source", deadline=deadline)
    assert source_reply.status_code == 200
    result = source_reply.json()
    assert set(result) == {"raft_source"}
    source = result["raft_source"]
    assert (
        type(source["root_generation"]) is int
        and source["root_generation"] == generation
    )
    assert all(
        source.get(k) is None
        for k in ("signing_failure", "signed_source", "source_mldsa87")
    )
    observation = source["observation"]
    assert observation.get("header") is None and observation.get("payload_b64") is None
    assert (
        observation["replication_pending"] is False
        and observation.get("error_name") is None
    )
    binding = observation["binding"]
    assert _fixed(binding["id"], 16).hex() == status["publication_id"]
    assert binding["fence"]["owner_group_id"] == group
    assert binding["fence"]["namespace"]["table_id"] == int(status["table_id"])
    assert blake3(_owner_binding(binding)).digest() == _fixed(head["binding_digest"])
    record = observation["consumed"]
    logical, position = _consumption_digest(record, head)
    return binding, record, logical, position


def _check_consumption(
    cluster, status, group, physical, owner, control, grant, head, batch
):
    deadline = time.monotonic() + 6
    generation = grant[0]
    identity = owner["identity"]
    voter = cluster.data_node_ids.index(identity["node_id"])
    url = (
        f"{cluster.data_urls[voter]}/internal/v1/groups/{group}/tables/"
        f"{quote(physical, safe='')}/relational-index-claims"
    )
    request = {
        **_source_query(status, group),
        "consume": {"ordinal": head["ordinal"], "batch_digest": head["batch_digest"]},
    }
    pinned = _committed_consumption(status, group, control, generation, head, deadline)
    binding, record, logical, position = pinned
    for attempt in range(3):
        if attempt:
            # Only an explicit unsigned result for the committed cut can
            # ask for a new attestation. No transport failure reaches here.
            assert (
                _validation_permission(
                    cluster, status, group, physical, owner, deadline=deadline
                )
                == grant
            )
            assert (
                _retained_source(cluster, status, group, batch, deadline=deadline)
                == head
            )
            assert (
                _committed_consumption(
                    status, group, control, generation, head, deadline
                )
                == pinned
            )
        timeout, milliseconds = _request_budget(deadline)
        reply = requests.post(
            url,
            headers={
                **internal_service_headers(),
                "X-Antfly-Index-Claim-Remaining-Ms": milliseconds,
            },
            json=request,
            allow_redirects=False,
            timeout=timeout,
        )
        _request_budget(deadline)
        assert reply.status_code == 200
        result = reply.json()
        assert set(result) == {"raft_consumed"}
        value = result["raft_consumed"]
        assert set(value) <= {
            "binding",
            "record",
            "root_generation",
            "proof",
            "consumption_mldsa87",
            "signing_failure",
        }
        assert (
            type(value["root_generation"]) is int
            and value["root_generation"] == generation
        )
        assert value["binding"] == binding and value["record"] == record
        failure = value.get("signing_failure")
        if failure is None:
            assert value.get("proof") and value.get("consumption_mldsa87")
            break
        assert failure == "signing_failed"
        assert value.get("proof") is None and value.get("consumption_mldsa87") is None
    else:
        pytest.fail("no signed consumption for the committed source position")
    proof = value["proof"]
    cut = _completed_prefix(
        owner["backend"], proof.get("quepaxa_prefix"), identity, position
    )
    commitment = _root_commitment(
        proof,
        logical,
        identity,
        owner["reporter"],
        owner["replica"],
        generation,
        prefix=b"quepaxa-completed-prefix/v1\0" + cut if cut else b"",
    )
    _countersignature(
        value["consumption_mldsa87"],
        owner["pin"],
        commitment,
        logical,
        context=b"antfly/index-source-consumption/mldsa87/v1",
    )


def _owner_receipt(receipt, action):
    owner = receipt["owner"]
    namespace = owner["namespace"]
    assert receipt["action"] == action and owner["authority"] == "raft"
    cut = receipt["position"]["raft"]
    position = cut["term"], cut["index"]
    assert min(position) > 0
    # publication_progress.Receipt.digest, authority 1 and a 33-byte Raft position.
    logical = blake3(
        b"antfly:index-publication-receipt:v2"
        + _fixed(owner["plan_id"], 16)
        + _fixed(owner["plan_digest"])
        + struct.pack(
            "<H4QBB",
            owner["ordinal"],
            owner["group_id"],
            namespace["table_id"],
            namespace["shard_id"],
            namespace["range_id"],
            {"reserved": 1, "validated": 2}[action],
            1,
        )
        + struct.pack("<BQQ16x", 1, *position)
        + _fixed(owner["fence_digest"])
        + _fixed(receipt["candidate_digest"])
        + _fixed(receipt["reservation_digest"])
        + _fixed(receipt["evidence_digest"])
    ).digest()
    return logical, position


def _verify_owner_ack(
    value, status, group, action, *, identity, pin, reporter, replica, backend
):
    assert value.get("signing_failure") is None
    ack = value["signed_ack"]
    assert ack["table_id"] == int(status["table_id"])
    signed = ack["signed"]
    receipt = signed["receipt"]
    owner = receipt["owner"]
    assert (
        owner["group_id"] == group and owner["namespace"]["table_id"] == ack["table_id"]
    )
    assert _fixed(owner["plan_id"], 16).hex() == status["publication_id"]
    assert _fixed(owner["plan_digest"]).hex() == status["plan_digest"]
    scope = (identity, reporter, replica, value["root_generation"])
    logical, position = _owner_receipt(receipt, action)
    cut = _completed_prefix(backend, signed.get("quepaxa"), identity, position)
    evidence = (
        blake3(b"antfly:index-owner-quepaxa-prefix:v1" + logical + cut).digest()
        if cut
        else logical
    )
    legacy = _root_commitment(signed["proof"], evidence, *scope)
    binding = signed["mldsa87"]
    assert _fixed(binding["key_id"]).hex() == pin["key_id"]
    commitment = _countersignature(
        ack["owner_mldsa87"],
        pin,
        legacy,
        _fixed(binding["evidence"]),
        context=b"antfly/index-build-owner-ack/mldsa87/v1",
    )
    return logical, commitment


def _verify_validation(value, status, group, **owner):
    logical, commitment = _verify_owner_ack(value, status, group, "validated", **owner)
    identity = owner["identity"]
    ack = value["signed_ack"]
    receipt = ack["signed"]["receipt"]
    audit = value["state"]["audit"]
    witness = ack["validation"]
    outcome = audit["outcome"]
    assert witness["outcome"] == outcome
    assert receipt["position"] == audit["seal"]["position"]
    assert audit["seal"]["command"]["binding"] == outcome["binding"]
    assert audit["seal"]["command"]["expected"] == outcome["expected"]
    summary = outcome["audit"]
    assert summary["inventory"]["phase"] == summary["generation"]["phase"] == "ready"
    assert summary["root_incarnation"] == identity["root_incarnation"]
    assert summary["physical_root_incarnation"] and any(
        _fixed(summary["checkpoint_digest"])
    )
    assert (
        outcome["expected"]["metadata_incarnation"] == identity["metadata_incarnation"]
    )

    # The physical signature belongs to the same root. A completed audit
    # nested in a validation ACK has no second detached countersignature.
    physical = witness["signed"]
    assert "audit_mldsa87" not in physical
    scope = (identity, owner["reporter"], owner["replica"], value["root_generation"])
    _root_commitment(physical["proof"], _fixed(physical["outcome_digest"]), *scope)

    return logical, commitment


def _check_reservation_recovery(
    cluster, value, status, group, owner, previous, snapshot
):
    # During building only the existing reservation can need re-attestation.
    # The original proof reference is never a substitute for the new ACK.
    assert value.get("signing_failure") is None
    assert not value.get("terminal_retired")
    assert all(value.get(k) is None for k in ("terminal", "audit", "installation"))
    accepted = value["accepted"]
    ack = value["signed_ack"]
    assert ack and accepted["receipt"] == ack["signed"]["receipt"]
    receipt = accepted["receipt"]
    assert receipt["action"] == "reserved"
    assert value["state"]["reserved"] == receipt["position"]
    logical, replacement = _verify_owner_ack(value, status, group, "reserved", **owner)

    old = accepted["proof"]
    node = old["identity"]["node_id"]
    prior = previous[node]
    (replica,) = [
        intent["record"]["replica_id"]
        for intent in snapshot["placement_intents"]
        if intent["record"]["group_id"] == group
        and intent["record"]["local_node_id"] == node
    ]
    position = receipt["position"]["raft"]
    cut = _completed_prefix(
        owner["backend"],
        accepted.get("quepaxa"),
        prior["identity"],
        (position["term"], position["index"]),
    )
    evidence = (
        blake3(b"antfly:index-owner-quepaxa-prefix:v1" + logical + cut).digest()
        if cut
        else logical
    )
    legacy = _root_commitment(
        old,
        evidence,
        prior["identity"],
        prior["reporter"],
        replica,
        old["root_generation"],
    )
    binding = accepted["mldsa87"]
    key = _fixed(binding["key_id"])
    assert key.hex() == prior["pin"]["key_id"]
    reference = blake3(
        hashlib.sha384(
            b"antfly/index-build-owner-ack/mldsa87/v1\0"
            + legacy
            + key
            + _fixed(binding["evidence"])
        ).digest()
    ).digest()

    # The worker can complete the replacement during this read. Metadata
    # revalidates both our proposed ACK and the actual retained proof.
    observed = _ack_status(cluster, ack)
    assert observed["head"]["phase"] == "building"
    assert _fixed(observed["owner"]["receipts"][1]) == logical
    assert _fixed(observed["owner"]["attestations"][1]) in (reference, replacement)


def _validation_permission(cluster, status, group, physical, owner, *, deadline=None):
    # The metadata read independently authenticates the last accepted cut and
    # derives the frozen target. It does not attest a data page or grant a seal.
    identity = owner["identity"]
    request = {
        "table_id": int(status["table_id"]),
        "group_id": group,
        "id": list(bytes.fromhex(status["publication_id"])),
        "operation": "validate",
        "projection": "permission",
        "raft_reporter": {k: identity[k] for k in ("node_id", "store_id")},
    }
    decision = _index_catalog_read(
        cluster, {"relational_index_owner_decision": request}, deadline=deadline
    )
    assert decision["metadata_incarnation"] == identity["metadata_incarnation"]
    assert (
        decision["disposition"] == "execute" and decision.get("raft_recovery") is None
    )
    assert decision["dispatch"]["table_name"] == physical
    head = decision["head"]
    assert head["phase"] == "building" and head["table_id"] == request["table_id"]
    assert _fixed(head["plan_id"], 16).hex() == status["publication_id"]
    assert _fixed(head["plan_digest"]).hex() == status["plan_digest"]
    assert head["completed_sources"] == head["owner_count"] == status["owner_count"]
    state = decision["owner"]
    assert state["owner"]["group_id"] == group
    for key in ("receipts", "attestations"):
        assert any(_fixed(state[key][1])) and _fixed(state[key][2]) == bytes(32)
    view = decision["raft_signing"]
    assert view["group_id"] == group and view["identity"] == identity
    assert view["reporter_incarnation"] == owner["reporter"]
    assert view["replica_id"] == owner["replica"] and view["root_generation"] > 0
    assert _fixed(view["ack_pq_key_id"]).hex() == owner["pin"]["key_id"]
    target = decision["target_expectation"]
    assert target["metadata_incarnation"] == identity["metadata_incarnation"]
    assert target["completion_revision"] == head["completion_revision"] > 0
    return view["root_generation"], target, state, view.get("quepaxa_configuration")


def _validate_owner(control, budget, permission):
    # Match the worker's bounded validate operation. On ReadUnavailable we
    # cannot infer whether a page committed. Recheck the original grant, then
    # let the owner read its durable cursor and prepare only outstanding work.
    # No page, seal, or previous position is submitted by this client.
    grant = permission()
    generation, target, _, _ = grant
    pending_seal = None
    for _ in range(16):
        response = control("validate", build_budget=budget)
        if response.status_code == 503 and response.text == "ReadUnavailable":
            assert permission() == grant
            continue
        assert response.status_code == 200, response.text[:80]
        result = response.json()
        assert set(result) == {"raft_validation"}
        value = result["raft_validation"]
        assert value["root_generation"] == generation
        failure = value.get("signing_failure")
        state = value["state"]
        if "progress" in state:
            assert pending_seal is None and failure is None
            assert value.get("signed_ack") is None
            assert state["progress"].get("seal") is None
            assert state["progress"]["inventory"] is not None
            for stage in ("inventory", "generation"):
                record = state["progress"].get(stage)
                if record is not None:
                    assert record["expected"] == target
                    assert record["fields"]["phase"] != "failed"
            continue
        audit = state["audit"]
        assert audit["outcome"]["expected"] == target
        for stage in ("inventory", "generation"):
            fields = audit["outcome"]["audit"].get(stage)
            if fields is not None:
                assert fields["phase"] != "failed"
        seal = audit.get("seal")
        if pending_seal is not None:
            assert seal == pending_seal
        if failure is not None:
            # A second scope read can fail after the seal committed. Pin
            # the exact command and cut until a full signed ACK is available.
            assert (
                failure == "signing_failed" and seal and value.get("signed_ack") is None
            )
            pending_seal = seal
            assert permission() == grant
            continue
        if seal is not None:
            assert value.get("signed_ack")
            return value
        assert value.get("signed_ack") is None
    pytest.fail("no completed validation seal for the one-row shard")


def _index_catalog_read(cluster, call, *, deadline=None):
    body = json.dumps(call, separators=(",", ":")).encode()

    def observe():
        timeout, _ = _request_budget(deadline)
        owner = cluster.metadata_work_owner_once(request_timeout_s=min(2, timeout))
        if owner is None:
            return None
        timeout, milliseconds = _request_budget(deadline)
        reply = requests.post(
            cluster.metadata_admin_urls[owner] + "/internal/v1/system-catalog",
            data=body,
            headers={
                **internal_service_headers(),
                **setting_authority_header(body, "read"),
                "Content-Type": "application/json",
                "X-Antfly-Raft-Mutation-Remaining-Ms": milliseconds,
                "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
                "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
            },
            timeout=timeout,
            allow_redirects=False,
        )
        _request_budget(deadline)
        if reply.status_code in (503, 504) and reply.text in {
            "NotLeader",
            "MetadataLeaderUnavailable",
            "ReadUnavailable",
            "DeadlineExceeded",
        }:
            return None
        assert reply.status_code == 200, reply.text[:80]
        return reply.json()

    # A signing recheck has a single budget and cannot wait through a
    # change of authority or mask a transport failure.
    result = wait_until(observe, timeout_s=30) if deadline is None else observe()
    assert result
    return result


def _ack_status(cluster, ack):
    # This read invokes native Ack.validate, which recalculates the canonical
    # logical and physical witness digests. A retained ACK is decoded and
    # verified independently of the supplied receipt.
    result = _index_catalog_read(cluster, {"relational_index_owner_ack_status": ack})
    assert result["owner"]["owner"] == ack["signed"]["receipt"]["owner"]
    assert result["head"]["table_id"] == ack["table_id"]
    assert not result["replication_pending"]
    return result


def _pending_status(cluster, session, table, index, receipt):
    token = receipt["index_publication_token"]
    response = session.get(
        f"{cluster.data_api_urls[0]}/databases/default/namespaces/public/"
        f"tables/{table}/indexes/{index}/publication",
        headers={"X-Antfly-Index-Publication-Token": token},
        timeout=5,
    )
    if response.status_code in (503, 504):
        return None
    assert response.status_code == 200
    status = response.json()
    if status["publication_token"] != token:
        pytest.fail("publication token changed")
    assert status["index_type"] == "relational" and status["index_name"] == index
    assert status["table_id"] == receipt["table_id"]
    assert status["metadata_incarnation"] == cluster.catalog_incarnation
    assert status["owner_count"] == 3
    assert (status["state"], status["phase"]) == ("pending", "building")
    assert not status["replication_pending"]
    return status


def test_index_claim_fault_only_holds_delivery():
    fault = faults.OwnerLinkFault("index_source")
    route = "/internal/v1/groups/27/tables/rows/relational-index-"
    claim = {"_fault_path": route + "claims"}
    assert not fault.block(0, claim)
    fault.hold_index_claims({27, 28}, "rows")
    assert not fault.block(
        0, {"_fault_path": claim["_fault_path"].replace("/rows/", "/other/")}
    )
    assert not fault.block(0, {"_fault_path": route + "control"})
    assert not fault.block(
        0, {"_fault_path": claim["_fault_path"].replace("/27/", "/270/")}
    )
    assert not fault.block(0, {"_fault_path": "/tables/rows/relational-index-claims"})
    assert fault.block(2, claim)
    assert fault.observed() == {2}
    fault.heal()
    assert not fault.block(2, claim)


def test_held_validation_uses_the_exact_publication_and_budget():
    fault = faults.OwnerLinkFault("index_source")
    route = "/internal/v1/groups/27/tables/rows/relational-index-"
    claim = {"_fault_path": route + "claims"}
    fault.hold_index_claims({27, 28}, "rows")
    assert fault.block(2, claim)
    fault.advance_to_validation(16, "rows", 27, b"v" * 16)
    assert not fault.block(2, claim)
    request = {
        "id": [118] * 16,
        "group_id": 27,
        "table_id": 16,
        "operation": "validate",
        "build_budget": {"records": 128, "bytes": 16 << 20, "time_ns": 5000000},
    }

    def blocked(path=route, **changes):
        body = json.dumps({**request, **changes}).encode()
        return fault.block(0, fault.index_control(path + "control", body))

    assert not blocked(route.replace("/27/", "/28/"))
    assert not blocked(route.replace("/rows/", "/other/"))
    assert not blocked(operation="source")
    assert not blocked(table_id=17)
    assert not blocked(group_id=28)
    assert not blocked(id=[19] * 16)
    assert not fault.observed() and fault.validation_budget() is None
    assert blocked()
    assert fault.validation_budget() == request["build_budget"]
    fault.heal()
    assert not blocked()


def test_index_source_requires_fresh_signatures_after_pending(monkeypatch):
    from unittest.mock import Mock

    reply = Mock(status_code=200)
    control = Mock(return_value=reply)
    monkeypatch.setitem(globals(), "_index_owner", lambda *_: ("rows", {}, control))
    digest = b"B" * 32
    content = Mock(return_value=(digest, (1, 2)))
    verify = Mock()
    monkeypatch.setitem(globals(), "_source_digest", content)
    monkeypatch.setitem(globals(), "_verify_source", verify)
    pending = {}

    def probe(**fields):
        reply.json.return_value = {
            "raft_source": {
                "root_generation": 1,
                "observation": {"header": {"bytes": [1] * 320}},
                **fields,
            }
        }
        return _read_source(
            None, None, None, 27, None, None, None, None, pending=pending, previous=None
        )

    assert probe(signing_failure="signing_failed") is None
    with pytest.raises(AssertionError):
        probe(signing_failure="signing_failed", source_mldsa87="partial")
    with pytest.raises(AssertionError):
        probe()
    content.return_value = (b"X" * 32, (1, 2))
    with pytest.raises(AssertionError):
        probe(signed_source={"proof": True}, source_mldsa87="complete")
    verify.assert_not_called()
    content.return_value = (digest, (1, 2))
    assert probe(signed_source={"proof": True}, source_mldsa87="complete") == (
        digest,
        bytes([1]) * 320,
    )
    verify.assert_called_once()


@pytest.fixture
def consumed_page(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock

    status = {
        "table_id": "3",
        "publication_id": "05" * 16,
        "metadata_incarnation": "a" * 32,
    }
    binding = {
        "id": [5] * 16,
        "fence": {"namespace": {"table_id": 3}, "owner_group_id": 7},
    }
    monkeypatch.setitem(globals(), "_owner_binding", lambda _: b"owner")
    batch = bytearray(320)
    batch[:8] = b"AICB\x01\0\0\0"
    batch[8:40] = blake3(b"owner").digest()
    batch[40:72] = b"S" * 32
    struct.pack_into("<IIQBQQ", batch, 96, 1, 32, 1, 1, 2, 7)
    batch[184] = 1
    batch[288:] = blake3(batch[:288]).digest()
    accepted = {
        "metadata_incarnation": status["metadata_incarnation"],
        "binding_digest": list(batch[8:40]),
        "scope_digest": list(batch[40:72]),
        "batch_digest": list(batch[288:]),
        "decision_digest": "D" * 32,
        "logical_digest": "L" * 32,
        "previous_decision": [0] * 32,
        "state": "ready",
        "ordinal": 1,
        "rows": 1,
        "batch_rows": 1,
        "source_sequence": 7,
    }
    head = {
        **accepted,
        "previous_rows": 0,
        "previous_provenance": [0] * 32,
        "provenance": "P" * 32,
        "accepted_root": "R" * 32,
    }
    query = _source_query(status, 7)
    result = {
        "query": query,
        "head": head,
        "completed": True,
        "replication_pending": False,
    }
    catalog = Mock(return_value=result)
    monkeypatch.setitem(globals(), "_index_catalog_read", catalog)
    record = {
        "accepted": accepted,
        "header": {"bytes": list(batch)},
        "position": {"raft": {"term": 2, "index": 8}},
    }
    observation = {"binding": binding, "consumed": record, "replication_pending": False}
    control = Mock(return_value=Mock(status_code=200))
    control.return_value.json.return_value = {
        "raft_source": {"root_generation": 11, "observation": observation}
    }
    cluster = SimpleNamespace(data_node_ids=[9], data_urls=["http://owner.invalid"])
    owner = {
        "identity": {"node_id": 9},
        "backend": "raft",
        "reporter": 15,
        "replica": 2,
        "pin": {"key_id": "pinned"},
    }
    grant = (11, {"completion_revision": 9}, {"source_completed": True}, None)
    permission = Mock(return_value=grant)
    monkeypatch.setitem(globals(), "_validation_permission", permission)
    post = Mock()
    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setitem(globals(), "internal_service_headers", lambda: {})

    def probe():
        _check_consumption(
            cluster, status, 7, "rows", owner, control, grant, head, batch
        )

    def response(**claims):
        item = dict(binding=binding, record=record, root_generation=11)
        return SimpleNamespace(
            status_code=200, json=lambda: {"raft_consumed": item | claims}
        )

    return SimpleNamespace(
        probe=probe,
        response=response,
        post=post,
        control=control,
        catalog=catalog,
        grant=grant,
        permission=permission,
        source=lambda: _retained_source(cluster, status, 7, batch),
        head=head,
        record=record,
        owner=owner,
        query=query,
    )


def test_index_source_completion_checks_prefix_before_single_request(consumed_page):
    page = consumed_page
    page.catalog.return_value["completed"] = False
    with pytest.raises(AssertionError):
        page.source()
    page.catalog.return_value["completed"] = True
    assert page.source() == page.head
    accepted = page.record["accepted"]
    accepted["decision_digest"] = "X" * 32
    with pytest.raises(AssertionError):
        page.probe()
    page.post.assert_not_called()
    accepted["decision_digest"] = page.head["decision_digest"]
    page.post.side_effect = requests.ReadTimeout()
    with pytest.raises(requests.ReadTimeout):
        page.probe()
    page.post.assert_called_once()
    assert not page.post.call_args.kwargs["allow_redirects"]
    assert page.post.call_args.kwargs["json"] == {
        **page.query,
        "consume": {"ordinal": 1, "batch_digest": page.head["batch_digest"]},
    }


@pytest.mark.parametrize("invalid", [None, "root", "countersignature"])
def test_consumption_reproof_keeps_the_committed_cut(
    monkeypatch, consumed_page, invalid
):
    from types import SimpleNamespace
    from unittest.mock import Mock

    page = consumed_page
    clock = Mock(return_value=10.0)
    monkeypatch.setitem(globals(), "time", SimpleNamespace(monotonic=clock))
    root = Mock(return_value=b"commitment")
    pq = Mock()
    if invalid:
        (root if invalid == "root" else pq).side_effect = InvalidSignature
    monkeypatch.setitem(globals(), "_root_commitment", root)
    monkeypatch.setitem(globals(), "_countersignature", pq)
    proof = {"signature": "fresh"}

    def issue(url, **options):
        if page.post.call_count == 1:
            clock.return_value += 2
            return page.response(signing_failure="signing_failed")
        return page.response(proof=proof, consumption_mldsa87="hybrid")

    page.post.side_effect = issue
    if invalid:
        with pytest.raises(InvalidSignature):
            page.probe()
    else:
        page.probe()
    first, second = page.post.call_args_list
    assert first.args == second.args and first.kwargs["json"] == second.kwargs["json"]
    assert (first.kwargs["timeout"], second.kwargs["timeout"]) == (6, 4)
    assert second.kwargs["headers"]["X-Antfly-Index-Claim-Remaining-Ms"] == "4000"
    assert page.control.call_count == 2
    for call in (
        *page.control.call_args_list,
        page.permission.call_args,
        page.catalog.call_args,
    ):
        assert call.kwargs["deadline"] == 16
    logical, _ = _consumption_digest(page.record, page.head)
    root.assert_called_once_with(
        proof, logical, page.owner["identity"], 15, 2, 11, prefix=b""
    )
    if invalid == "root":
        pq.assert_not_called()
    else:
        pq.assert_called_once_with(
            "hybrid",
            page.owner["pin"],
            b"commitment",
            logical,
            context=b"antfly/index-source-consumption/mldsa87/v1",
        )


@pytest.mark.parametrize(
    "fault",
    [
        "partial_root",
        "partial_pq",
        "unsigned",
        "authority_changed",
        "identity_unavailable",
        "grant",
        "head",
        "incomplete",
        "generation",
        "binding",
        "record",
        "position",
        "late",
        "redirect",
        "unavailable",
        "exhausted",
    ],
)
def test_consumption_reproof_rejects_uncertain_evidence(
    monkeypatch, consumed_page, fault
):
    from types import SimpleNamespace

    page = consumed_page
    pending = {"signing_failure": "signing_failed"}
    changed = {**page.record, "position": {"raft": {"term": 2, "index": 9}}}
    if fault == "partial_root":
        pending["proof"] = {}
    elif fault == "partial_pq":
        pending["consumption_mldsa87"] = "partial"
    elif fault == "unsigned":
        pending.clear()
    elif fault in ("authority_changed", "identity_unavailable"):
        pending["signing_failure"] = fault
    elif fault == "grant":
        page.permission.return_value = (
            11,
            {"completion_revision": 10},
            *page.grant[2:],
        )
    elif fault == "head":
        page.catalog.return_value["head"] = {**page.head, "accepted_root": "Z" * 32}
    elif fault == "incomplete":
        page.catalog.return_value["completed"] = False
    elif fault == "generation":
        pending["root_generation"] = 12
    elif fault == "binding":
        pending["binding"] = {}
    elif fault == "record":
        pending["record"] = changed
    elif fault == "position":
        first = page.control.return_value
        source = first.json()["raft_source"]
        observed = {**source["observation"], "consumed": changed}
        page.control.side_effect = [
            first,
            SimpleNamespace(
                status_code=200,
                json=lambda: {"raft_source": {**source, "observation": observed}},
            ),
        ]
    elif fault == "late":
        monkeypatch.setitem(
            globals(),
            "time",
            SimpleNamespace(monotonic=lambda: 10 if not page.post.called else 17),
        )
    reply = page.response(**pending)
    if fault in ("redirect", "unavailable"):
        reply.status_code = 307 if fault == "redirect" else 503
    page.post.return_value = reply
    if fault in ("late", "exhausted"):
        with pytest.raises(
            pytest.fail.Exception,
            match="deadline exceeded" if fault == "late" else "no signed consumption",
        ):
            page.probe()
    else:
        with pytest.raises(AssertionError):
            page.probe()
    assert page.post.call_count == (3 if fault == "exhausted" else 1)


def test_owner_validation_does_not_repeat_an_uncertain_page():
    from unittest.mock import Mock, call

    budget = {"records": 1, "bytes": 4096, "time_ns": 100000}
    page = Mock(status_code=200)
    page.json.return_value = {
        "raft_validation": {
            "root_generation": 1,
            "state": {
                "progress": {
                    "inventory": {"expected": {}, "fields": {"phase": "ready"}}
                }
            },
        }
    }
    permission = Mock(return_value=(1, {}, {}, None))
    control = Mock(side_effect=[page, requests.ReadTimeout()])
    with pytest.raises(requests.ReadTimeout):
        _validate_owner(control, budget, permission)
    assert control.call_args_list == [call("validate", build_budget=budget)] * 2
    permission.assert_called_once()
    control = Mock(
        return_value=Mock(status_code=503, text="InvalidRelationalIndexValidation")
    )
    with pytest.raises(AssertionError):
        _validate_owner(control, budget, permission)
    control.assert_called_once()


def test_owner_validation_resume_pins_frozen_target_and_seal():
    from unittest.mock import Mock

    grant = (3, {"completion_revision": 9}, {"group": 7}, None)
    unavailable = Mock(status_code=503, text="ReadUnavailable")

    def audit(index, failure=None, signed=None):
        reply = Mock(status_code=200)
        reply.json.return_value = {
            "raft_validation": {
                "root_generation": 3,
                "signing_failure": failure,
                "signed_ack": signed,
                "state": {
                    "audit": {
                        "outcome": {
                            "expected": grant[1],
                            "audit": {
                                "inventory": {"phase": "ready"},
                                "generation": {"phase": "ready"},
                            },
                        },
                        "seal": {"position": {"raft": {"term": 2, "index": index}}},
                    }
                },
            }
        }
        return reply

    pending = audit(41, "signing_failed")
    completed = audit(41, signed={"ack": True})
    permission = Mock(return_value=grant)
    control = Mock(side_effect=[unavailable, pending, completed])
    assert (
        _validate_owner(control, {}, permission) == completed.json()["raft_validation"]
    )
    assert permission.call_count == 3
    for changed in ((4, *grant[1:]), (3, {"completion_revision": 10}, *grant[2:])):
        control = Mock(return_value=unavailable)
        with pytest.raises(AssertionError):
            _validate_owner(control, {}, Mock(side_effect=[grant, changed]))
        control.assert_called_once()
    for replies in (
        [pending, audit(42, signed={"ack": True})],
        [audit(41, "signing_failed", {"ack": True})],
    ):
        with pytest.raises(AssertionError):
            _validate_owner(Mock(side_effect=replies), {}, permission)
    control = Mock(return_value=unavailable)
    with pytest.raises(pytest.fail.Exception):
        _validate_owner(control, {}, permission)
    assert control.call_count == 16


def test_index_source_requires_enrolled_countersignature():
    # Synthetic public data. A complete encoding still needs a valid signature.
    public = b"P" * 2592
    logical = b"L" * 32
    pin = {
        "key_id": hashlib.sha256(b"antfly/root-key/v2/ml-dsa-87" + public).hexdigest(),
        "public_key": public.hex(),
    }
    encoded = base64.b64encode(public + bytes(4627) + logical).decode().rstrip("=")
    with pytest.raises(InvalidSignature):
        _countersignature(encoded, pin, bytes(32), logical)
    with pytest.raises(AssertionError):
        _countersignature(None, pin, bytes(32), logical)
    with pytest.raises(AssertionError):
        _countersignature(encoded, pin, bytes(32), b"X" * 32)
    with pytest.raises(AssertionError):
        _countersignature(encoded, {**pin, "key_id": "00" * 32}, bytes(32), logical)


@pytest.mark.parametrize("owner_link_fault", ["index_source"], indirect=True)
@backups._protected_replication_backends(auth_enabled=True, owner_volume=True)
def test_encrypted_index_source_reproof_after_restart(
    faulted_merge_cluster, owner_link_fault
):
    cluster = faulted_merge_cluster
    fault = owner_link_fault
    table, index = "source_rows", "source_serial_idx"
    base = cluster.data_api_urls[0]
    schema = integrity._schema()
    row = schema["document_schemas"]["row"]["schema"]
    row["properties"]["serial_number"] = {"type": "integer"}
    row["required"].append("serial_number")

    with requests.Session() as session:
        session.auth = ("admin", backups.AUTH_BOOTSTRAP_PASSWORD)
        backups._create_cluster_table_when_admitted(
            cluster, session, table, {"num_shards": 3, "schema": schema}
        )
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(table), timeout_s=90
        )
        assert topology
        table_id, groups = topology
        assert backups._wait_for_constraints_enforced(session, base, table)
        keys = {}
        for shard in cluster.last_metadata_snapshots[0]["ranges"]:
            if shard["table_id"] == table_id:
                key = (shard["start_key"] or "0") + ":row"
                assert shard["end_key"] is None or key < shard["end_key"]
                keys[shard["group_id"]] = key
        assert keys.keys() == groups
        rows = {
            key: {"id": n, "serial_number": n + 100}
            for n, key in enumerate(keys.values(), 1)
        }
        backups._seed_cluster_docs_when_writable(cluster, session, table, rows)

        def reopen():
            cluster.restart_cold_majority(metadata=True, voters=(0, 1, 2))
            cluster.restart_cold_majority(metadata=False, voters=(0, 1, 2))
            assert wait_until(
                lambda: cluster.fully_replicated_topology(table) == topology,
                timeout_s=90,
            )

        def observe(previous=None):
            # A blocked delivery proves the real worker reached the claims route.
            # Only repeat read-only observations, never the mutation.
            assert wait_until(fault.observed, timeout_s=90)
            status = wait_until(
                lambda: _pending_status(cluster, session, table, index, receipt),
                timeout_s=30,
            )
            assert status and int(status["table_id"]) == table_id
            enrollment = wait_until(
                lambda: _enrollment(cluster, previous), timeout_s=60
            )
            assert enrollment
            snapshot, roots = enrollment
            batches = {}
            pending = {}
            for group, key in sorted(keys.items()):
                batches[group] = wait_until(
                    lambda group=group, key=key: _read_source(
                        cluster,
                        session,
                        table,
                        group,
                        snapshot,
                        status,
                        roots,
                        {key},
                        pending=pending,
                        previous=previous,
                    ),
                    timeout_s=60,
                )
                assert batches[group], group
            return roots, batches, status, snapshot

        (physical,) = [
            row["name"]
            for row in cluster.last_metadata_snapshots[0]["tables"]
            if row["table_id"] == table_id
        ]
        fault.hold_index_claims(groups, physical)
        try:
            origin = (
                cluster.metadata_leader_public_url()
                if cluster.backend == "raft"
                else cluster.metadata_public_urls[0]
            )
            receipt = execute_distributed_sql(
                cluster,
                session,
                origin,
                f"CREATE UNIQUE INDEX {index} ON {table} (serial_number)",
                timeout_s=60,
            )["ddl_receipt"]
            roots, before, _, _ = observe()
            reopen()
            fault.clear_observed()
            roots, recovered, status, snapshot = observe(roots)
            assert recovered == before

            # Let the worker deliver all claims. Drive one validation using
            # its owner API while the other workers continue normally.
            group = min(groups)
            fault.advance_to_validation(
                table_id, physical, group, bytes.fromhex(status["publication_id"])
            )
            budget = wait_until(fault.validation_budget, timeout_s=90)
            assert budget
            _, owner, control = _index_owner(
                cluster, session, table, group, snapshot, status, roots
            )

            def pinned_sources():
                return {
                    shard: _retained_source(cluster, status, shard, batch)
                    for shard, (_, batch) in recovered.items()
                }

            def permission():
                return _validation_permission(cluster, status, group, physical, owner)

            grant = permission()
            assert grant[2]["source_completed"] is True
            delivery = _fixed(grant[2]["source_delivery"])
            assert any(delivery)
            completed = pinned_sources()
            _check_consumption(
                cluster,
                status,
                group,
                physical,
                owner,
                control,
                grant,
                completed[group],
                recovered[group][1],
            )

            def confirm_permission():
                assert permission() == grant
                return grant

            validation = _validate_owner(control, budget, confirm_permission)
            logical, commitment = _verify_validation(validation, status, group, **owner)
            ack = validation["signed_ack"]
            pending = _ack_status(cluster, ack)
            assert pending["head"]["phase"] == "building"
            assert _fixed(pending["owner"]["source_delivery"]) == delivery
            assert pending.get("validation_digest") is None
            assert _fixed(pending["owner"]["receipts"][2]) == bytes(32)
            assert _fixed(pending["owner"]["attestations"][2]) == bytes(32)
        finally:
            fault.heal()

        def published():
            assert backups._wait_for_relational_index_publication(
                session,
                base,
                table,
                index,
                ("serial_number",),
                receipt,
                cluster=cluster,
            )
            retained = _ack_status(cluster, ack)
            assert retained["head"]["phase"] == "published"
            assert retained["owner"]["source_completed"] is True
            assert _fixed(retained["owner"]["source_delivery"]) == delivery
            assert pinned_sources() == completed
            assert (
                retained["validation_digest"]
                == ack["validation"]["signed"]["outcome_digest"]
            )
            assert _fixed(retained["owner"]["receipts"][2]) == logical
            assert _fixed(retained["owner"]["attestations"][2]) == commitment
            backups._assert_constraint_rejected(
                cluster,
                session,
                table,
                {"z:duplicate": {"id": 4, "serial_number": 101}},
                "UniqueConstraintViolation",
            )
            backups._assert_group_local_rows(cluster, topology, rows)

        published()
        reopen()
        published()
