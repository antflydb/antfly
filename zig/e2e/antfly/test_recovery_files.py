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

import hashlib

import pytest

from recovery_files import (
    BLOCK,
    assert_no_cleartext,
    assert_same_contents,
    contains_marker,
    file_sha256,
    marker_windows,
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
