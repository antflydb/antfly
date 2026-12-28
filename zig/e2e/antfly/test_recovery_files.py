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

"""Exercise bounded recovery checks without a server."""

import base64
import hashlib
import json
import struct

import pytest

from recovery_files import (
    BLOCK,
    assert_no_cleartext,
    assert_same_contents,
    assert_voter_no_cleartext,
    contains_marker,
    file_sha256,
    marker_windows,
    vector_markers,
)


def test_scan_single_byte_with_bounded_window(tmp_path):
    path = tmp_path / "primary"
    path.write_bytes(bytes(BLOCK * 5))
    with path.open("rb") as stream:
        assert [len(window) for window in marker_windows(stream, 1)] == [BLOCK] * 5
    assert not contains_marker(path, [b"x"])


def test_marker_in_later_file_and_across_blocks(tmp_path):
    (tmp_path / "first").write_bytes(b"unrelated")
    marker = b"x" * (BLOCK + 2)
    (tmp_path / "second").write_bytes(bytes(BLOCK - 1) + marker)
    with pytest.raises(AssertionError, match="second"):
        assert_no_cleartext(tmp_path, iter([b"unrelated-marker", marker]))
    for invalid in ([], [b""], [b"needle", b""]):
        with pytest.raises(ValueError):
            contains_marker(tmp_path / "second", invalid)


def test_retained_copy_checks_all_bytes_and_both_ends(tmp_path):
    first = tmp_path / "primary"
    second = tmp_path / "retained"
    payload = bytes(BLOCK) + b"abc"
    first.write_bytes(payload)
    second.write_bytes(payload)
    assert_same_contents(first, second)
    assert file_sha256(first) == hashlib.sha256(payload).digest()
    for other in (payload[:-1], payload + b"d", payload[:-1] + b"d"):
        second.write_bytes(other)
        with pytest.raises(AssertionError):
            assert_same_contents(first, second)


def test_scan_requires_a_populated_root_and_reads_single_files(tmp_path):
    marker = b"secret"
    with pytest.raises(FileNotFoundError):
        assert_no_cleartext(tmp_path / "missing", [marker])
    with pytest.raises(AssertionError, match="empty recovery scan"):
        assert_no_cleartext(tmp_path, [marker])
    archive = tmp_path / "archive"
    archive.write_bytes(marker)
    with pytest.raises(AssertionError, match="cleartext"):
        assert_no_cleartext(archive, [marker])
    archive.write_bytes(b"sealed")
    assert_no_cleartext(archive, [marker])


@pytest.mark.parametrize("dangling", [True, False])
def test_scan_rejects_symlink_in_retained_generation(tmp_path, dangling):
    (tmp_path / "primary").write_bytes(b"sealed")
    (tmp_path / "history").symlink_to(tmp_path / "missing" if dangling else tmp_path)
    with pytest.raises(AssertionError, match="unsupported recovery scan entry"):
        assert_no_cleartext(tmp_path, [b"secret"])


def test_scan_propagates_nested_enumeration_failure(tmp_path, monkeypatch):
    (tmp_path / "primary").write_bytes(b"sealed")
    retained = tmp_path / "retained"
    retained.mkdir()
    original = type(tmp_path).iterdir

    def iterdir(path):
        if path == retained:
            raise PermissionError("retained generation unavailable")
        return original(path)

    monkeypatch.setattr(type(tmp_path), "iterdir", iterdir)
    with pytest.raises(PermissionError):
        assert_no_cleartext(tmp_path, [b"secret"])


@pytest.mark.parametrize(
    "directory", ["data-4-replicas/.repair-shadow-5", "data-4-split-stage"]
)
@pytest.mark.parametrize("alignment", [None, 0, 1, 2])
def test_voter_scan_detects_private_split_vector_payload(
    tmp_path, directory, alignment
):
    replica = tmp_path / "data-4-replicas"
    replica.mkdir()
    (replica / "wal").write_bytes(b"sealed")
    payload = tmp_path / directory / "partial"
    payload.parent.mkdir(parents=True)
    vector = struct.pack("<4I4f", 5, 19, 32, 87, 1.25, 2.5, 4.75, 8.125)
    markers = tuple(vector_markers(vector))
    for raw in (vector, bytes(reversed(vector))):
        command = json.dumps(
            {"vectors": [{"value": list(b"artifact" + raw + b"suffix")}]},
            separators=(",", ":"),
        ).encode()
        if alignment is not None:
            command = base64.b64encode(bytes(alignment) + command)
        # The vector starts close enough to the scan boundary to straddle it.
        payload.write_bytes(bytes(BLOCK - len(command) // 2) + command)
        if raw == vector:
            with pytest.raises(AssertionError, match="partial"):
                assert_voter_no_cleartext(tmp_path, 4, markers)
        else:
            assert_voter_no_cleartext(tmp_path, 4, markers)


def test_voter_scan_requires_replica_and_checks_new_siblings(tmp_path):
    staging = tmp_path / "data-4-export-stage"
    staging.mkdir()
    markers = (b"protected source",)
    with pytest.raises(FileNotFoundError):
        assert_voter_no_cleartext(tmp_path, 4, markers)
    replica = tmp_path / "data-4-replicas"
    replica.mkdir()
    (replica / "wal").write_bytes(b"sealed")
    (tmp_path / "data-40-replicas").write_bytes(markers[0])
    assert_voter_no_cleartext(tmp_path, 4, markers)
    (staging / "partial").write_bytes(markers[0])
    with pytest.raises(AssertionError, match="partial"):
        assert_voter_no_cleartext(tmp_path, 4, markers)
