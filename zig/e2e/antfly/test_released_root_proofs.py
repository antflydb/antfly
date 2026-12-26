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

"""Independently verify the original v0.3.12 committed entries and receipts.

Only the public test vectors pinned by test_zig_scratch_policy.py are inputs.
This reader has no role in admission or recovery of live store data.
"""

import json
import struct
from pathlib import Path

import pytest
from blake3 import blake3
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

RELEASE = (
    Path(__file__).resolve().parents[2] / "pkg/antfly/src/metadata/testdata/v0.3.12"
)


def _committed(name, index, tag):
    # One normal Raft entry at term 1, then a length-prefixed metadata command.
    raw = (RELEASE / name).read_bytes()
    count, term, position, kind, length = struct.unpack_from("<IQQBI", raw)
    assert (count, term, position, kind, length) == (1, 1, index, 0, len(raw) - 25)
    magic, command, size = struct.unpack_from("<5sBI", raw, 25)
    assert (magic, command, size) == (b"afmd1", tag, len(raw) - 35)
    return json.loads(raw[35:])


def _root_digest(identity):
    return blake3(
        b"antfly/store-root-enrollment/v1"
        + identity["metadata_incarnation"].encode("ascii")
        + struct.pack("<QQ", identity["node_id"], identity["store_id"])
        + identity["root_incarnation"].to_bytes(16, "little")
        + bytes(identity["public_key"])
    ).digest()


def _checked(body):
    return body + blake3(body).digest()


def _fk_message(receipt, identity):
    ticket = receipt["ticket"]
    replica = ticket["replica"]
    assert ticket["metadata_incarnation"] == identity["metadata_incarnation"]
    assert replica["node_id"] == identity["node_id"]
    assert replica["store_id"] == identity["store_id"]
    assert replica["store_root_incarnation"] == identity["root_incarnation"]
    assert replica["retirement_authority"] == "canceled_plan"
    assert replica["canceled"] is True and replica["acked"] is False
    work = _checked(
        b"IFRW\x01\x01\x00\x00"
        + replica["plan_id"].encode("ascii")
        + replica["plan_digest"].encode("ascii")
        + struct.pack(
            "<8Q",
            replica["child_table_id"],
            replica["group_id"],
            replica["range_id"],
            replica["node_id"],
            replica["store_id"],
            replica["store_incarnation"],
            replica["replica_id"],
            replica["root_generation"],
        )
        + replica["store_root_incarnation"].to_bytes(16, "little")
        + bytes(8)
    )
    encoded = _checked(
        b"IFRT\x01\x00\x00\x00"
        + ticket["metadata_incarnation"].encode("ascii")
        + struct.pack("<Q", ticket["cancel_revision"])
        + work
    )
    unlinked = blake3(b"IFRI\x01\x02\x00\x00" + encoded).digest()
    assert unlinked == bytes(receipt["unlinked_intent_digest"])
    return b"antfly/initial-fk-retirement-ack/v1\x00" + _checked(
        b"IFRA\x01\x00\x00\x00"
        + encoded
        + struct.pack("<Q", receipt["reporter_incarnation"])
        + unlinked
    )


@pytest.mark.parametrize(("family", "other"), [("child", "fk"), ("fk", "child")])
def test_released_receipts_verify_only_with_original_enrollment(family, other):
    vector = json.loads((RELEASE / f"{family}.json").read_bytes())
    enrollment = _committed(f"{family}-enrollment.batch", 1, 73)
    assert enrollment == vector["enrollment"]
    identity = enrollment["identity"]
    key = Ed25519PublicKey.from_public_bytes(bytes(identity["public_key"]))
    digest = _root_digest(identity)
    signature = bytes(enrollment["signature"])
    key.verify(signature, digest)
    # Keeping the public key while changing the physical root is also invalid.
    with pytest.raises(InvalidSignature):
        key.verify(
            signature,
            _root_digest(
                dict(identity, root_incarnation=identity["root_incarnation"] + 1)
            ),
        )
    if family == "fk":
        proof = _committed("fk-ack.batch", 2, 74)["signed"]
        assert proof == vector["ack"]
        message = _fk_message(proof["receipt"], identity)
    else:
        proof = vector["attestation"]
        assert proof["identity"] == identity
        message = blake3(
            b"antfly/initial-child-root-receipt/v1"
            + digest
            + vector["digest"].encode("ascii")
            + struct.pack(
                "<QQQ",
                proof["reporter_incarnation"],
                proof["replica_id"],
                proof["root_generation"],
            )
        ).digest()
    receipt_signature = bytes(proof["signature"])
    key.verify(receipt_signature, message)
    replacement = _committed(f"{other}-enrollment.batch", 1, 73)
    other_key = Ed25519PublicKey.from_public_bytes(
        bytes(replacement["identity"]["public_key"])
    )
    with pytest.raises(InvalidSignature):
        other_key.verify(receipt_signature, message)
