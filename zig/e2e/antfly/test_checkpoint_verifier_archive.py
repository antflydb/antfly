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

import pytest

import conftest as harness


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


def _checkpoint(rows):
    return b"AFMCHK01" + b"".join(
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

    def run(checkpoint, output, digest, *, archive=None, reject=False):
        action = (
            "archive-checkpoint-verifiers"
            if archive is None
            else "restore-checkpoint-verifiers"
        )
        args = [binary, "storage", action, checkpoint]
        if archive is not None:
            args.append(archive)
        before = output.read_bytes() if output.exists() else None
        result = subprocess.run(
            [*args, output, digest], capture_output=True, timeout=20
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
        assert report["version"] == 1
        assert report["checkpoint_sha256"] == digest
        assert (
            report["output_sha256"] == hashlib.sha256(output.read_bytes()).hexdigest()
        )
        assert report["size_bytes"] == output.stat().st_size
        assert report["enrollments"] == 2
        assert report["pq_verifiers"] == 0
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
