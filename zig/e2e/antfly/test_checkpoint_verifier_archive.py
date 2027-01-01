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

"""Offline recovery of public store-root enrollments on a packaged CLI."""

import hashlib
import json
import os
import struct
import subprocess
from pathlib import Path

import conftest as harness
import pytest
from blake3 import blake3


def _enrollment(root):
    # Same physical store across two classical root incarnations. Use the
    # public test vector from RFC 8032, section 7.1, without any signing key.
    public = bytes.fromhex(
        "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
    )
    identity = {
        "metadata_incarnation": "0123456789abcdef0123456789abcdef",
        "node_id": 7,
        "store_id": 8,
        "root_incarnation": root,
        "public_key": list(public),
    }
    address = f"metadata:{21:016x}:store-root-enrollment:{8:016x}:{root:032x}"
    return address.encode(), json.dumps(identity, separators=(",", ":")).encode()


def _activation(
    *,
    group=21,
    version=336,
    owner=b"0123456789abcdef0123456789abcdef",
    members=3,
    fingerprint=5,
):
    return (
        b"\0\0__metadata__:topology_activation_v1:" + str(group).encode(),
        json.dumps(
            {
                "version": version,
                "incarnation": owner.decode(),
                "member_count": members,
                "membership_fingerprint": [fingerprint] * 32,
            }
        ).encode(),
    )


def _checkpoint(rows, *, flags=None):
    if flags is None:
        flags = int(any(key.endswith(b":native-restore-mldsa87") for key, _ in rows))
    return f"AFMCHK{flags + 1:02d}".encode() + b"".join(
        struct.pack("<IQ", len(key), len(value)) + key + value
        for key, value in sorted(rows)
    )


@pytest.fixture
def storage(tmp_path):
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    if not Path(binary).is_file():
        pytest.skip("Set ANTFLY_BIN to a built Antfly server")

    def run(checkpoint, output, digest, *, archive=None, reject=False, pq_verifiers=0):
        action = (
            "archive-checkpoint-verifiers"
            if archive is None
            else "restore-checkpoint-verifiers"
        )
        args = [binary, "storage", action, checkpoint]
        if archive is not None:
            args.append(archive)
        before = output.read_bytes() if output.exists() else None
        preview = None
        if archive is not None and before is None:
            files = set(tmp_path.iterdir())
            check = subprocess.run(
                [
                    binary,
                    "storage",
                    "verify-checkpoint-verifiers",
                    checkpoint,
                    archive,
                    digest,
                ],
                capture_output=True,
                check=False,
                timeout=20,
            )
            assert set(tmp_path.iterdir()) == files
            if reject:
                assert check.returncode > 0, check.stdout
            else:
                assert check.returncode == 0, check.stderr
                preview = json.loads(check.stdout)
        result = subprocess.run(
            [*args, output, digest], capture_output=True, check=False, timeout=20
        )
        assert not list(tmp_path.glob("*.partial-*"))
        if reject:
            assert result.returncode > 0, result.stdout
            if before is None:
                assert not output.exists()
            else:
                assert output.read_bytes() == before
            return
        assert result.returncode == 0, result.stderr.decode(errors="replace")
        report = json.loads(result.stdout)
        if preview is not None:
            assert preview == report
        assert report["version"] == 1
        assert report["checkpoint_sha256"] == digest
        assert (
            report["output_sha256"] == hashlib.sha256(output.read_bytes()).hexdigest()
        )
        assert report["size_bytes"] == output.stat().st_size
        assert report["enrollments"] == 2
        assert report["pq_verifiers"] == pq_verifiers
        if os.name == "posix":
            assert output.stat().st_mode & 0o077 == 0
        return report

    return run


def test_checkpoint_verifier_archive_roundtrip(storage, tmp_path):
    first, last = _enrollment(99), _enrollment(100)
    # Both an ordinary key and value cross the streaming buffer boundary.
    # A key sharing the complete enrollment prefix must stay private.
    private = b"private-table-state"
    unrelated = [
        (b"a" * 70000, private * 10000),
        (first[0] + b":application:" + b"x" * 200, private),
    ]
    original = _checkpoint([first, last, *unrelated])
    pin = hashlib.sha256(original).hexdigest()
    source = tmp_path / "original"
    archive = tmp_path / "enrollments"
    source.write_bytes(original)
    assert storage(source, archive, pin)["restored_rows"] == 0
    assert private not in archive.read_bytes()
    assert archive.stat().st_size < 4096
    storage(source, archive, pin, reject=True)
    source.unlink()

    damaged = tmp_path / "incomplete"
    for n, retained in enumerate(([first, last], [last], [])):
        damaged.write_bytes(_checkpoint([*unrelated, *retained]))
        destination = tmp_path / f"recovered-{n}"
        assert storage(damaged, destination, pin, archive=archive)["restored_rows"] == n
        assert destination.read_bytes() == original
        assert damaged.read_bytes() == _checkpoint([*unrelated, *retained])
    destination.write_bytes(b"keep existing output")
    storage(damaged, destination, pin, archive=archive, reject=True)


def test_checkpoint_verifier_archive_requires_original_digest(storage, tmp_path):
    first, last = _enrollment(99), _enrollment(100)
    other = (b"z", b"unrelated")
    source = tmp_path / "original"
    original = _checkpoint([first, last, other])
    source.write_bytes(original)
    pin = hashlib.sha256(original).hexdigest()
    archive = tmp_path / "enrollments"
    storage(source, archive, "0" * 64, reject=True)
    storage(source, archive, pin)
    source.unlink()
    saved = archive.read_bytes()
    damaged = tmp_path / "incomplete"
    output = tmp_path / "repaired"

    # An existing enrollment must agree byte for byte. Missing application
    # records and modified unrelated bytes cannot be repaired by this tool.
    conflict = first[1].replace(b'"node_id":7', b'"node_id":9')
    for rows in (
        [(first[0], conflict), last, other],
        [last],
        [last, (b"z", b"unrelateD")],
    ):
        damaged.write_bytes(_checkpoint(rows))
        storage(damaged, output, pin, archive=archive, reject=True)

    damaged.write_bytes(_checkpoint([last, other]))
    storage(damaged, output, "0" * 64, archive=archive, reject=True)
    for tampered in (saved[:-1], saved + b"x", saved.replace(first[1], conflict)):
        assert tampered != saved
        archive.write_bytes(tampered)
        storage(damaged, output, pin, archive=archive, reject=True)
    archive.write_bytes(saved)
    assert storage(damaged, output, pin, archive=archive)["restored_rows"] == 1
    assert output.read_bytes() == original


def _hybrid_rows(root=100, *, generation=0):
    address, encoded = _enrollment(root)
    # The archive checks the binding of encoded public bytes, without signing.
    label = f"fixture verifier {root}"
    if generation:
        label += f"/{generation}"
    public = hashlib.shake_256(label.encode()).digest(2592)
    fingerprint = hashlib.sha256(b"antfly/root-key/v2/ml-dsa-87" + public).digest()
    identity = json.loads(encoded)
    identity["pq_key_id"] = list(fingerprint)
    return (
        (address, json.dumps(identity, separators=(",", ":")).encode()),
        (address + b":mldsa87", public),
        (address + b":native-restore-mldsa87", fingerprint),
    )


def test_checkpoint_verifier_archive_preserves_activation_boundary(storage, tmp_path):
    identity, verifier, marker = _hybrid_rows()
    activation = _activation(version=339)
    public = [_enrollment(99), identity, verifier]
    original = _checkpoint([activation, *public, marker])
    pin = hashlib.sha256(original).hexdigest()
    source = tmp_path / "checkpoint"
    archive = tmp_path / "archive"
    output = tmp_path / "recovered"
    source.write_bytes(original)
    storage(source, archive, pin, pq_verifiers=1)
    saved = archive.read_bytes()
    assert marker[0] not in saved
    assert activation[0] not in saved

    # Activating a policy can leave every public verifier byte unchanged.
    # Both cuts can then reconstruct the expected output with the wrong
    # archive unless its own header is checked against the trusted digest.
    before = _activation(version=338)
    previous = _checkpoint([before, *public])
    previous_pin = hashlib.sha256(previous).hexdigest()
    previous_archive = tmp_path / "before-activation"
    source.write_bytes(previous)
    storage(source, previous_archive, previous_pin, pq_verifiers=1)
    payload = _checkpoint(public)[8:]
    assert saved == b"AFVER001" + bytes.fromhex(pin) + payload
    assert previous_archive.read_bytes() == (
        b"AFVER001" + bytes.fromhex(previous_pin) + payload
    )
    source.write_bytes(_checkpoint([before]))
    storage(source, output, previous_pin, archive=archive, reject=True)
    prior_output = tmp_path / "recovered-before"
    storage(
        source, prior_output, previous_pin, archive=previous_archive, pq_verifiers=1
    )
    assert prior_output.read_bytes() == previous

    source.write_bytes(_checkpoint([activation, marker]))
    storage(source, output, pin, archive=previous_archive, reject=True)
    unknown = tmp_path / "unknown-version"
    for magic in (b"AFVER000", b"AFVER002"):
        unknown.write_bytes(magic + saved[8:])
        storage(source, output, pin, archive=unknown, reject=True)

    source.write_bytes(_checkpoint([activation]))
    storage(source, output, pin, archive=archive, reject=True)
    # Even an injected marker that would reproduce the exact pinned digest
    # cannot confer activation authority on a public verifier archive.
    archive.write_bytes(saved + _checkpoint([marker])[8:])
    storage(source, output, pin, archive=archive, reject=True)
    archive.write_bytes(saved)
    source.write_bytes(_checkpoint([activation, marker]))
    report = storage(source, output, pin, archive=archive, pq_verifiers=1)
    assert report["restored_rows"] == 3
    assert output.read_bytes() == original


def test_checkpoint_verifier_archive_binds_enrollment_to_membership(storage, tmp_path):
    identity, verifier, marker = _hybrid_rows()
    records = [_enrollment(99), identity, verifier]
    source = tmp_path / "checkpoint"
    archive = tmp_path / "public.afver"
    recovered = tmp_path / "recovered"
    old = tmp_path / "old.afver"
    foreign = b"fedcba9876543210fedcba9876543210"

    # Enrollment and native-restore pins each set their own decoder minimum,
    # even in checkpoints with no managed or replication group floor.
    for policy in (
        [],
        [marker],
        [_activation(version=334)],
        [_activation(group=22)],
        [_activation(owner=foreign)],
        [_activation(fingerprint=0)],
        [_activation(members=0)],
        [_activation(), _activation()],
        [_activation(version=338), marker],
    ):
        data = _checkpoint([*records, *policy])
        pin = hashlib.sha256(data).hexdigest()
        source.write_bytes(data)
        storage(source, archive, pin, reject=True)
        old.write_bytes(b"AFVER001" + bytes.fromhex(pin) + _checkpoint(records)[8:])
        source.write_bytes(_checkpoint(policy))
        storage(source, recovered, pin, archive=old, reject=True)


def test_checkpoint_verifier_archive_rejects_invalid_pairs(storage, tmp_path):
    classical = _enrollment(99)
    identity, verifier, _ = _hybrid_rows()
    key, public = verifier
    source = tmp_path / "checkpoint"
    output = tmp_path / "archive"
    for rows in (
        [classical, classical],
        [classical, (identity[0], classical[1])],
        [classical, verifier],
        [classical, _enrollment(100), verifier],
        [classical, identity],
        [classical, identity, _enrollment(101)],
        [classical, identity, (key, public[:-1])],
        [classical, identity, (key, bytes([public[0] ^ 1]) + public[1:])],
        [classical, identity, verifier, verifier],
    ):
        # Supply the correct digest so the failure must come from row validation.
        data = _checkpoint([_activation(version=335), *rows])
        source.write_bytes(data)
        storage(source, output, hashlib.sha256(data).hexdigest(), reject=True)


def _replacement_authority(storage, tmp_path):
    # Replacement predates PQ enrollment. Both classical verifiers must
    # remain repairable, but their authority links stay in the checkpoint.
    previous, successor = _enrollment(99), _enrollment(100)
    records = (previous, successor)
    links = [
        (
            f"metadata:{21:016x}:store-root-enrollment:authority:{8:016x}:{root:032x}".encode(),
            json.dumps(
                {
                    "origin": 99,
                    "generation": root - 99,
                    "successor": json.loads(successor[1]) if root == 99 else None,
                }
            ).encode(),
        )
        for root in (99, 100)
    ]
    activation = _activation(version=304)
    checkpoint = tmp_path / "classical"
    archive = tmp_path / "classical.afver"
    original = _checkpoint([activation, *links, *records])
    pin = hashlib.sha256(original).hexdigest()
    checkpoint.write_bytes(original)
    storage(checkpoint, archive, pin)
    assert b":authority:" not in archive.read_bytes()
    checkpoint.write_bytes(_checkpoint([activation, *links]))
    output = tmp_path / "classical-restored"
    assert storage(checkpoint, output, pin, archive=archive)["restored_rows"] == 2
    assert output.read_bytes() == original

    # Reproduce each input's digest to distinguish policy checks from
    # ordinary file integrity checks, including when using an old sidecar.
    key, value = links[0]
    for private in (
        links,
        [_activation(version=303), *links],
        [
            activation,
            (key.replace(b":0000000000000015:", b":0000000000000016:"), value),
            links[1],
        ],
        [activation, (key + b"0", value), links[1]],
    ):
        raw = _checkpoint([*private, *records])
        pin = hashlib.sha256(raw).hexdigest()
        checkpoint.write_bytes(raw)
        storage(checkpoint, tmp_path / "invalid-replacement", pin, reject=True)
        archive.write_bytes(b"AFVER001" + bytes.fromhex(pin) + _checkpoint(records)[8:])
        checkpoint.write_bytes(_checkpoint(private))
        storage(
            checkpoint, tmp_path / "invalid-repair", pin, archive=archive, reject=True
        )


def test_checkpoint_verifier_archive_retains_both_root_generations(storage, tmp_path):
    _replacement_authority(storage, tmp_path)
    previous = _hybrid_rows(99)
    successor = _hybrid_rows(100)
    records = (*previous[:2], *successor[:2])
    markers = (_activation(version=339), previous[2], successor[2])
    checkpoint = tmp_path / "checkpoint"
    archive = tmp_path / "public.afver"
    original = _checkpoint([*records, *markers])
    pin = hashlib.sha256(original).hexdigest()
    checkpoint.write_bytes(original)
    storage(checkpoint, archive, pin, pq_verifiers=2)

    # Each incarnation needs its own verifier even when its successor
    # has the same store ID. Keep both activation markers in the seed.
    for mask in range(1 << len(records)):
        remaining = [row for i, row in enumerate(records) if mask & (1 << i)]
        checkpoint.write_bytes(_checkpoint([*remaining, *markers]))
        output = tmp_path / f"recovered-{mask}"
        report = storage(checkpoint, output, pin, archive=archive, pq_verifiers=2)
        assert report["restored_rows"] == len(records) - len(remaining)
        assert output.read_bytes() == original

    for old, new in ((previous, successor), (successor, previous)):
        # An existing verifier, even an enrolled one from this store, must
        # never be silently repaired over an unrelated incarnation.
        checkpoint.write_bytes(_checkpoint([*markers, (old[1][0], new[1][1])]))
        storage(checkpoint, tmp_path / "conflicting", pin, archive=archive, reject=True)
        checkpoint.write_bytes(_checkpoint([markers[0], old[2]]))
        storage(checkpoint, tmp_path / "lost-marker", pin, archive=archive, reject=True)


def test_checkpoint_verifier_archive_pins_one_root_across_promotion(storage, tmp_path):
    # The same classical root can acquire its first PQ key. Each checkpoint
    # must still reconstruct the enrollment that existed at its own cut.
    identity, verifier, _ = _hybrid_rows(100)
    previous = _enrollment(99)
    generations = [(_enrollment(100),), (identity, verifier)]
    checkpoint = tmp_path / "checkpoint"
    archives = []
    for index, rows in enumerate(generations):
        activation = [_activation(version=335)] if index else []
        original = _checkpoint([*activation, previous, *rows])
        checkpoint.write_bytes(original)
        archive = tmp_path / f"archive-{index}"
        pin = hashlib.sha256(original).hexdigest()
        storage(checkpoint, archive, pin, pq_verifiers=index)
        archives.append((original, pin, archive))

    for index, (original, pin, archive) in enumerate(archives):
        activation = [_activation(version=335)] if index else []
        other = 1 - index
        output = tmp_path / f"recovered-{index}"
        checkpoint.write_bytes(_checkpoint([*activation, previous]))
        storage(checkpoint, output, pin, archive=archives[other][2], reject=True)
        # A compatible store and incarnation cannot authorize overwriting
        # the other generation's enrollment in either direction.
        checkpoint.write_bytes(archives[other][0])
        storage(checkpoint, output, pin, archive=archive, reject=True)
        checkpoint.write_bytes(_checkpoint([*activation, previous]))
        report = storage(checkpoint, output, pin, archive=archive, pq_verifiers=index)
        assert report["restored_rows"] == len(generations[index])
        assert output.read_bytes() == original


@pytest.mark.parametrize("index_of_membership", [0, 1])
def test_checkpoint_verifier_archive_pins_same_root_pq_generation(
    storage, tmp_path, index_of_membership
):
    # Both archives are internally valid and have the same classical identity,
    # store, root incarnation and algorithms. Only the PQ enrollment differs.
    previous = _enrollment(99)
    checkpoint = tmp_path / "checkpoint"
    memberships = [
        _activation(version=339),
        _activation(version=339, members=5, fingerprint=6),
    ]
    membership = memberships[index_of_membership]
    other_membership = memberships[1 - index_of_membership]
    generations = []
    for index in range(2):
        identity, verifier, marker = _hybrid_rows(generation=index)
        data = _checkpoint([membership, previous, identity, verifier, marker])
        pin = hashlib.sha256(data).hexdigest()
        archive = tmp_path / f"archive-{index}"
        checkpoint.write_bytes(data)
        storage(checkpoint, archive, pin, pq_verifiers=1)
        generations.append((archive, pin, data, identity, verifier, marker))

    for index, (archive, pin, data, _, _, marker) in enumerate(generations):
        other, _, _, identity, verifier, activation = generations[1 - index]
        output = tmp_path / f"recovered-{index}"
        checkpoint.write_bytes(_checkpoint([membership, previous, marker]))
        storage(checkpoint, output, pin, archive=other, reject=True)
        # Refuse to overwrite even a single surviving row from another cut.
        checkpoint.write_bytes(_checkpoint([other_membership, previous, marker]))
        storage(checkpoint, output, pin, archive=archive, reject=True)
        for retained in ([identity, marker], [verifier, marker], [activation]):
            checkpoint.write_bytes(_checkpoint([membership, previous, *retained]))
            storage(checkpoint, output, pin, archive=archive, reject=True)

        checkpoint.write_bytes(_checkpoint([membership, previous, marker]))
        report = storage(checkpoint, output, pin, archive=archive, pq_verifiers=1)
        assert report["restored_rows"] == 2
        assert output.read_bytes() == data


def test_checkpoint_verifier_archive_requires_matching_policy_rows(storage, tmp_path):
    previous = _enrollment(99)
    identity, verifier, marker = _hybrid_rows()
    records = [previous, identity, verifier]
    source = tmp_path / "checkpoint"
    archive = tmp_path / "public"
    recovered = tmp_path / "recovered"
    prefix = f"metadata:{21:016x}:".encode()
    floors = [
        (2, (prefix + b"replication-bootstrap-mldsa87", b"mldsa87")),
        (4, (prefix + b"initial-child-mldsa87", b"mldsa87")),
        (16, (prefix + b"native-restore-manifest-required", b"v1")),
        (32, (prefix + b"replication-receipts-mldsa87", b"mldsa87")),
    ]
    invalid = [
        (0, [marker]),
        (0, [(b"\x00\x00__metadata__:standalone_ha:outbox", b"pending")]),
        (1, []),
        (1, [marker, marker]),
        (1, [(marker[0], marker[1][1:])]),
        (1, [(marker[0], bytes(32))]),
        (1, [(previous[0] + b":native-restore-mldsa87", marker[1])]),
        (8, []),
        (0, [(prefix + b"managed-checkpoint-proof-floor:0000000000000001", b"x")]),
    ]
    for flag, floor in floors:
        invalid.extend(
            [
                (0, [floor]),
                (flag, []),
                (flag, [floor, floor]),
                (flag, [(floor[0], b"wrong")]),
                (
                    flag,
                    [
                        (
                            floor[0].replace(prefix, b"metadata:000000000000000a:"),
                            floor[1],
                        )
                    ],
                ),
            ]
        )
    saved = tmp_path / "historical.afver"
    invalid = [(flags, [_activation(version=372), *rows]) for flags, rows in invalid]
    for (flag, floor), minimum in zip(floors, (340, 355, 356, 372), strict=True):
        invalid.append((flag, [floor]))
        invalid.append((flag, [_activation(version=minimum - 1), floor]))
    for flags, policy in invalid:
        # Even an independently pinned digest cannot override the policy.
        data = _checkpoint([*records, *policy], flags=flags)
        source.write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        storage(source, archive, digest, reject=True)
        # An archive from an earlier writer can contain valid public rows
        # for a checkpoint whose private policy is inconsistent.
        saved.write_bytes(
            b"AFVER001" + bytes.fromhex(digest) + _checkpoint(records)[8:]
        )
        source.write_bytes(_checkpoint(policy, flags=flags))
        storage(source, recovered, digest, archive=saved, reject=True)

    flags = 1 + sum(flag for flag, _ in floors)
    policy = [_activation(version=372), marker, *(row for _, row in floors)]
    original = _checkpoint([*records, *policy], flags=flags)
    pin = hashlib.sha256(original).hexdigest()
    source.write_bytes(original)
    storage(source, archive, pin, pq_verifiers=1)
    source.write_bytes(_checkpoint(policy, flags=flags))
    storage(source, recovered, pin, archive=archive, pq_verifiers=1)
    assert recovered.read_bytes() == original


def test_checkpoint_verifier_archive_validates_managed_rollouts(storage, tmp_path):
    records = [_enrollment(99), _enrollment(100)]
    cluster = b"0123456789abcdef0123456789abcdef"
    foreign = b"fedcba9876543210fedcba9876543210"
    prefix = f"metadata:{21:016x}:managed-checkpoint-proof-".encode()

    # AFVER001 only checks byte commitments. Standby installation separately
    # verifies the enrollment and signatures of a real three-voter roster.
    def roster(group):
        return (
            b"\0\0__metadata__:managed_replica_cohort:v1:21:"
            + f"{group:016x}".encode(),
            b"private-roster-" + bytes([group]) * (70001 if group == 3 else 64),
        )

    def floor(group, *, owner=cluster, revision=17):
        digest = blake3(b"antfly/managed-durable-replica-cohort/v1" + roster(group)[1])
        return (
            prefix + f"floor:{group:016x}".encode(),
            b"AFCPQF1\0"
            + owner
            + struct.pack(">QQ", group, revision)
            + digest.digest(),
        )

    def intent(group, *, owner=cluster):
        return (
            prefix + f"rollout:{group:016x}:intent".encode(),
            json.dumps(
                {
                    "metadata_incarnation": owner.decode(),
                    "data_group": group,
                    "catalog_revision": 17,
                    "leader_term": 2,
                    "leader": 9,
                    "cohort": [3] * 32,
                    "nonce": [4] * 32,
                }
            ).encode(),
        )

    def approval(group, node):
        # managed_checkpoint_rollout.encodeReceipt persists both signatures
        # after the node and route digest. This test checks the framing and
        # exact byte round trip. The activation tests use enrolled signers.
        hint = struct.pack(">Q", node) + b"d" * 48
        return (
            prefix + f"rollout:{group:016x}:approval:{node:016x}".encode(),
            hint + b"e" * 64 + b"p" * 4627,
        )

    source = tmp_path / "checkpoint"
    archive = tmp_path / "archive"
    recovered = tmp_path / "recovered"
    old = tmp_path / "old.afver"

    def history(group, revision, part=0, metadata=21):
        return (
            f"metadata:{metadata:016x}:managed-checkpoint-archive:v1:"
            f"{group:016x}:{revision:016x}:{part:04x}".encode(),
            b"private-history-" + bytes([group]) * (70001 if part == 2 else 64),
        )

    def publications(group, *revisions, metadata=21):
        # The initial floor has only an outgoing edge at its revision.
        # A later outgoing edge sorts between that index and its roster.
        rows = [history(group, 0, metadata=metadata)]
        for previous, current in zip(revisions[:-1], revisions[1:], strict=True):
            rows.append(history(group, previous, 1, metadata))
            rows.extend(
                history(group, current, part, metadata)
                for part in (0, 2, 3, 4, 5, 0x100, 0x101, 0x102)
            )
        return rows

    def change(group, slot="start:00", metadata=21):
        return (
            f"metadata:{metadata:016x}:managed-checkpoint-change:"
            f"{group:016x}:{slot}".encode(),
            b"private-change",
        )

    invalid = (
        [floor(1, owner=foreign)],
        [floor(1, revision=0)],
        [floor(1), floor(1)],
        [(floor(1)[0], floor(2)[1])],
        [floor(1), intent(1)],
        [intent(1, owner=foreign)],
        [(intent(1)[0], intent(2)[1])],
        [intent(1), intent(1)],
        [approval(1, 7)],
        [approval(1, 7), intent(2)],
        [approval(1, 7), approval(1, 7), intent(1)],
        [(approval(1, 7)[0], approval(1, 9)[1]), intent(1)],
        [(approval(1, 7)[0], b"short"), intent(1)],
        [(approval(1, 7)[0], approval(1, 7)[1][:56]), intent(1)],
        [(approval(1, 7)[0], approval(1, 7)[1][:-1]), intent(1)],
        [(approval(1, 7)[0], approval(1, 7)[1] + b"x"), intent(1)],
        [(prefix + b"floor:garbage", b"x"), floor(2)],
        [(prefix + b"rollout:bad", b"x"), intent(2)],
    )
    first = publications(1, 4, 17)
    repeated = publications(1, 4, 11, 17)
    transitions = (first, [change(1)])
    for rows in transitions:
        # A checkpoint with no proof flag must not silently accept private
        # successor rows even when the independent pin covers those bytes.
        policy = [_activation(version=390), roster(1), *rows]
        data = _checkpoint([*records, *policy], flags=0)
        pin = hashlib.sha256(data).hexdigest()
        source.write_bytes(data)
        storage(source, archive, pin, reject=True)
        old.write_bytes(b"AFVER001" + bytes.fromhex(pin) + _checkpoint(records)[8:])
        source.write_bytes(_checkpoint(policy, flags=0))
        storage(source, recovered, pin, archive=old, reject=True)

    invalid_transitions = (
        first[1:],  # No origin.
        first[:2],  # The first edge has no successor.
        [row for row in first if row != history(1, 4, 1)],
        [*first, history(1, 4)],  # The initial predecessor has no index.
        [*first, history(1, 17, 1)],  # Dangling terminal edge.
        [*first, history(1, 17)],  # Duplicate index.
        [row for row in repeated if row != history(1, 11, 1)],
        [row for row in repeated if row != history(1, 11, 4)],
        [row for row in repeated if row != history(1, 11, 0x101)],
        repeated[:-1],  # A replacement cannot silently shrink the roster.
        publications(1, 4, 16),  # The live floor is at revision 17.
        publications(1, 4, 17, metadata=22),
        publications(2, 4, 17),
        publications(3, 4, 17),
        [change(1, metadata=22)],
        [change(1, "file:00"), change(1)],
        [change(1, "approval:01"), change(1)],
        [change(1, "ballot:00"), change(1)],
        [change(1, "ballot:00"), change(1, "file:02"), change(1)],
        [
            change(1, "approval:03"),
            change(1, "ballot:00"),
            change(1, "file:01"),
            change(1, "file:02"),
            change(1),
        ],
        [*first, change(1, "file:04"), change(1)],
        [
            *first,
            change(1, "ballot:00"),
            change(1, "file:01"),
            change(1, "file:02"),
            change(1),
        ],
        [change(1, "file:01")],
        [change(1), change(1)],
        [(change(1)[0], b"")],
        [change(2)],
        [change(3)],
    )
    for policy in (
        [roster(1), floor(1)],
        [_activation(), floor(1)],
        [_activation(), roster(2), floor(1)],
        [_activation(), roster(1), roster(1), floor(1)],
        [_activation(), (roster(1)[0], roster(2)[1]), floor(1)],
        [_activation(), (roster(3)[0], roster(3)[1][:-1] + b"x"), floor(3)],
        [
            _activation(),
            (roster(1)[0].replace(b":21:", b":22:"), roster(1)[1]),
            floor(1),
        ],
        [_activation(group=22), roster(1), floor(1)],
        [_activation(version=335), roster(1), floor(1)],
        [_activation(owner=foreign), intent(1)],
        [_activation(members=0), intent(1)],
        [_activation(fingerprint=0), roster(1), floor(1)],
        [_activation(), _activation(), roster(1), floor(1)],
        [(_activation()[0], b"x" * 1025), intent(1)],
        *([_activation(), roster(1), roster(2), *rows] for rows in invalid),
        *(
            [_activation(version=389), roster(1), floor(1), *rows]
            for rows in transitions
        ),
        *(
            [_activation(version=390), roster(1), roster(2), floor(2), *rows]
            for rows in transitions
        ),
        *(
            [_activation(version=390), roster(1), roster(2), floor(1), *rows]
            for rows in invalid_transitions
        ),
    ):
        data = _checkpoint([*records, *policy], flags=8)
        pin = hashlib.sha256(data).hexdigest()
        source.write_bytes(data)
        storage(source, archive, pin, reject=True)
        old.write_bytes(b"AFVER001" + bytes.fromhex(pin) + _checkpoint(records)[8:])
        source.write_bytes(_checkpoint(policy, flags=8))
        storage(source, recovered, pin, archive=old, reject=True)

    # A committed group and a partially approved cohort for a different
    # group can share one checkpoint. The public archive never owns either.
    policy = [
        _activation(),
        roster(1),
        roster(2),
        roster(3),
        roster(4),
        floor(1),
        floor(3),
        approval(2, 4),
        approval(2, 6),
        intent(2),
        intent(4),
    ]
    data = _checkpoint([*records, *policy], flags=8)
    pin = hashlib.sha256(data).hexdigest()
    source.write_bytes(data)
    storage(source, archive, pin)
    assert prefix not in archive.read_bytes()
    assert b"private-roster-" not in archive.read_bytes()
    source.write_bytes(_checkpoint(policy, flags=8))
    storage(source, recovered, pin, archive=archive)
    assert recovered.read_bytes() == data

    # Cover the first publication, then a rejoin followed by a sparse
    # pending vote. A different group can stage files in any order before
    # collecting a ballot. Only enrollments belong in the public archive.
    policy[0] = _activation(version=390)
    for name, private in (
        ("first", first),
        (
            "rejoin",
            [
                *repeated,
                change(1, "approval:03"),
                change(1, "ballot:00"),
                change(1, "file:01"),
                change(1, "file:02"),
                change(1, "file:03"),
                change(1),
                change(3, "file:02"),
                change(3),
            ],
        ),
    ):
        rows = [*policy, *private]
        data = _checkpoint([*records, *rows], flags=8)
        pin = hashlib.sha256(data).hexdigest()
        source.write_bytes(data)
        archive = tmp_path / f"{name}.afver"
        recovered = tmp_path / f"{name}-recovered"
        storage(source, archive, pin)
        assert archive.read_bytes() == (
            b"AFVER001" + bytes.fromhex(pin) + _checkpoint(records)[8:]
        )
        source.write_bytes(_checkpoint(rows, flags=8))
        storage(source, recovered, pin, archive=archive)
        assert recovered.read_bytes() == data
