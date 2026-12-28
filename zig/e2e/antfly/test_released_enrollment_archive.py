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

"""Recover released enrollments alongside a newly signed physical successor.

Checkpoint framing is synthetic. The predecessor enrollments are from
v0.3.12 committed entries and the packaged CLI signs each replacement.
The loopback recorder observes local validation before metadata admission.
"""

import hashlib
import json
import os
import struct
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import conftest as harness
import pytest
import test_checkpoint_verifier_archive as archive_helpers
from blake3 import blake3
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.asymmetric.mldsa import MLDSA87PublicKey
from helpers import start_http_server

storage = archive_helpers.storage
ENROLLMENT_CONTEXT = b"antfly/store-root-enrollment/v2/ml-dsa-87"


def _compact(value):
    return json.dumps(value, separators=(",", ":")).encode()


def _identity_row(identity):
    store, root = identity["store_id"], identity["root_incarnation"]
    key = f"metadata:{21:016x}:store-root-enrollment:{store:016x}:{root:032x}"
    return key.encode(), _compact(identity)


def _verify_replacement(proof, previous, predecessor):
    """Verify both signatures against an independently encoded replacement."""
    identity = proof["identity"]
    assert proof["replaces_root"] == str(predecessor)
    for field in ("metadata_incarnation", "node_id", "store_id"):
        assert identity[field] == previous[field]
    incarnation = int(identity["root_incarnation"])
    assert str(incarnation) == identity["root_incarnation"]
    assert incarnation not in (0, predecessor)
    classical = bytes.fromhex(identity["public_key"])
    assert classical != bytes(previous["public_key"])
    public = bytes.fromhex(proof["mldsa87"]["public_key"])
    pin = hashlib.sha256(b"antfly/root-key/v2/ml-dsa-87" + public).digest()
    assert identity["pq_key_id"] == pin.hex()
    root = blake3(
        ENROLLMENT_CONTEXT
        + pin
        + previous["metadata_incarnation"].encode("ascii")
        + struct.pack("<QQ", previous["node_id"], previous["store_id"])
        + incarnation.to_bytes(16, "little")
        + classical
    ).digest()
    digest = blake3(
        b"antfly/store-root-replacement/v1" + root + predecessor.to_bytes(16, "little")
    ).digest()
    ed = Ed25519PublicKey.from_public_bytes(classical)
    pq = MLDSA87PublicKey.from_public_bytes(public)
    ed_signature = bytes.fromhex(proof["signature"])
    pq_signature = bytes.fromhex(proof["mldsa87"]["signature"])
    ed.verify(ed_signature, digest)
    pq.verify(pq_signature, digest, context=ENROLLMENT_CONTEXT)
    # A replacement and an initial enrollment share the same verifier.
    # Each signature must distinguish the two operations on its own.
    with pytest.raises(InvalidSignature):
        ed.verify(ed_signature, root)
    with pytest.raises(InvalidSignature):
        pq.verify(pq_signature, root, context=ENROLLMENT_CONTEXT)
    with pytest.raises(InvalidSignature):
        pq.verify(pq_signature, digest)


@pytest.mark.parametrize("vector", ["child", "fk"])
def test_released_enrollment_and_hybrid_successor(storage, tmp_path, vector):
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    fixtures = harness.REPO_ROOT / "pkg/antfly/src/metadata/testdata/v0.3.12"
    batch = (fixtures / f"{vector}-enrollment.batch").read_bytes()
    released = json.loads((fixtures / f"{vector}.json").read_bytes())["enrollment"]
    assert batch.endswith(_compact(released))
    previous = released["identity"]
    old_row = _identity_row(previous)

    def issue(predecessor):
        result = subprocess.run(
            [
                binary,
                "--no-agent",
                "--output",
                "json",
                "internal",
                "store-root",
                "proof",
                "--replica-root-dir",
                tmp_path / "replacement",
                "--metadata-incarnation",
                previous["metadata_incarnation"],
                "--node-id",
                str(previous["node_id"]),
                "--store-id",
                str(previous["store_id"]),
                "--replaces-root",
                str(predecessor),
            ],
            check=False,
            capture_output=True,
            timeout=20,
        )
        assert result.returncode == 0, result.stderr
        proof = json.loads(result.stdout)
        _verify_replacement(proof, previous, predecessor)
        return proof

    successor = issue(previous["root_incarnation"])
    identity = successor["identity"]
    public = bytes.fromhex(successor["mldsa87"]["public_key"])
    pin = bytes.fromhex(identity["pq_key_id"])
    new_row = _identity_row(
        {
            **identity,
            "root_incarnation": int(identity["root_incarnation"]),
            "public_key": list(bytes.fromhex(identity["public_key"])),
            "pq_key_id": list(pin),
        }
    )
    verifier = (new_row[0] + b":mldsa87", public)
    marker = (new_row[0] + b":native-restore-mldsa87", pin)
    # The archive contains public verifiers. The private checkpoint must
    # independently authorize both the decoder and the root-specific policy.
    incarnation = previous["metadata_incarnation"].encode()
    activation = archive_helpers._activation(version=339, owner=incarnation)
    public_rows = [old_row, new_row, verifier]
    original = archive_helpers._checkpoint([activation, marker, *public_rows])
    digest = hashlib.sha256(original).hexdigest()
    checkpoint = tmp_path / "checkpoint"
    archive = tmp_path / "public"
    restored = tmp_path / "restored"
    captured = tmp_path / "captured.afver"

    def public_archive(checksum):
        return (
            b"AFVER001"
            + bytes.fromhex(checksum)
            + archive_helpers._checkpoint(public_rows)[8:]
        )

    # Use the digest of each candidate to isolate activation from integrity.
    # Check both export and recovery from an independently encoded archive.
    for private in (
        [marker],
        [archive_helpers._activation(version=338, owner=incarnation), marker],
        [archive_helpers._activation(version=339, owner=b"2" * 32), marker],
        [activation, (old_row[0] + b":native-restore-mldsa87", pin)],
        [activation, (marker[0], bytes([pin[0] ^ 1]) + pin[1:])],
    ):
        candidate = archive_helpers._checkpoint([*private, *public_rows])
        checksum = hashlib.sha256(candidate).hexdigest()
        checkpoint.write_bytes(candidate)
        storage(checkpoint, archive, checksum, reject=True)
        captured.write_bytes(public_archive(checksum))
        checkpoint.write_bytes(archive_helpers._checkpoint(private))
        storage(checkpoint, restored, checksum, archive=captured, reject=True)
    checkpoint.write_bytes(original)
    storage(checkpoint, archive, digest, pq_verifiers=1)
    # Recover exactly the enrolled public keys. The private checkpoint
    # retains sole authority over activation and the decoder version.
    assert archive.read_bytes() == public_archive(digest)

    # Missing activation policy or a conflicting enrollment must block recovery.
    for surviving in ([activation], [marker]):
        checkpoint.write_bytes(archive_helpers._checkpoint(surviving, flags=1))
        storage(checkpoint, restored, digest, archive=archive, reject=True)
    substituted = _identity_row(
        dict(previous, public_key=list(bytes.fromhex(identity["public_key"])))
    )
    checkpoint.write_bytes(
        archive_helpers._checkpoint([activation, substituted, marker])
    )
    storage(checkpoint, restored, digest, archive=archive, reject=True)
    checkpoint.write_bytes(archive_helpers._checkpoint([activation, marker]))
    report = storage(checkpoint, restored, digest, archive=archive, pq_verifiers=1)
    assert report["restored_rows"] == 3
    assert restored.read_bytes() == original

    # Reopen the signing root and require the same verifier as the recovered cut.
    fresh = issue(previous["root_incarnation"])
    assert fresh["identity"] == identity
    assert bytes.fromhex(fresh["mldsa87"]["public_key"]) == public
    historical = {
        "identity": {
            **previous,
            "public_key": bytes(previous["public_key"]).hex(),
            "root_incarnation": str(previous["root_incarnation"]),
        },
        "signature": bytes(released["signature"]).hex(),
    }
    # This second valid signature has the same signer, public key and key
    # ID but commits to replacing a different physical predecessor.
    other = issue(previous["root_incarnation"] + 1)
    assert other["identity"] == identity
    assert other["replaces_root"] != fresh["replaces_root"]
    _check_submission(binary, tmp_path, historical, fresh, other)


def _check_submission(binary, tmp_path, historical, fresh, other):
    calls = []
    reply = None

    class Recorder(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append((self.path, payload))
            status, observed = reply or (200, payload.get("identity", payload))
            body = b"" if status == 204 else _compact(observed)
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def invoke(action, proof, *, reject=False, bad_reply=None):
        nonlocal reply
        reply = bad_reply
        before = len(calls)
        path = tmp_path / "proof.json"
        path.write_bytes(_compact(proof))
        result = subprocess.run(
            [
                binary,
                "--no-agent",
                "--output",
                "json",
                "internal",
                "store-root",
                action,
                "--file",
                path,
            ],
            env={"ANTFLY_URL": f"http://127.0.0.1:{server.server_port}"},
            check=False,
            capture_output=True,
            timeout=20,
        )
        if reject:
            assert len(calls) == before
            assert result.returncode > 0
            assert b"InvalidStoreRootEnrollment" in result.stderr
            return
        # Never replay an enrollment or silently substitute another root.
        assert calls[before:] == [
            ("/db/v1/store-roots/enroll", proof)
            if action == "enroll"
            else ("/db/v1/store-roots/enrollment-status", proof["identity"])
        ]
        if bad_reply is not None:
            assert result.returncode > 0 and not result.stdout
            if action == "enroll":
                assert b"StoreRootEnrollmentOutcomeUnknown" in result.stderr
                assert b"store-root status --file" in result.stderr
            else:
                assert b"InvalidStoreRootEnrollmentResponse" in result.stderr
            return
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == proof["identity"]

    with ThreadingHTTPServer(("127.0.0.1", 0), Recorder) as server:
        worker = start_http_server(server)
        try:
            invoke("status", historical)
            invoke("enroll", historical, reject=True)
            invoke("enroll", dict(fresh, mldsa87=None), reject=True)
            invoke("enroll", dict(fresh, replaces_root=None), reject=True)
            invoke(
                "enroll", dict(fresh, signature=historical["signature"]), reject=True
            )
            invoke("enroll", dict(fresh, signature=other["signature"]), reject=True)
            invoke(
                "enroll",
                dict(fresh, mldsa87=other["mldsa87"]),
                reject=True,
            )
            invoke("enroll", fresh)
            identity = fresh["identity"]
            unpinned = dict(identity)
            pin = unpinned.pop("pq_key_id")
            changed = dict(identity, pq_key_id=f"{int(pin, 16) ^ 1:064x}")
            invoke("enroll", fresh, bad_reply=(200, unpinned))
            invoke("enroll", fresh, bad_reply=(200, changed))
            invoke("enroll", fresh, bad_reply=(204, None))
            # A historical read must remain exact even after PQ enrollment.
            upgraded = dict(historical["identity"], pq_key_id=pin)
            invoke("status", historical, bad_reply=(200, upgraded))
            invoke("status", fresh, bad_reply=(200, unpinned))
            for field, value in (
                ("node_id", identity["node_id"] + 1),
                ("store_id", identity["store_id"] + 1),
                ("root_incarnation", fresh["replaces_root"]),
                (
                    "metadata_incarnation",
                    f"{int(identity['metadata_incarnation'], 16) ^ 1:032x}",
                ),
                ("public_key", historical["identity"]["public_key"]),
            ):
                assert value != identity[field]
                invoke("status", fresh, bad_reply=(200, {**identity, field: value}))
            invoke("status", fresh)
        finally:
            server.shutdown()
            worker.join(timeout=5)
