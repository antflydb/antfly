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

"""Bounded file checks shared by recovery and encryption fixtures."""

import hashlib

BLOCK = 256 * 1024


def file_sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").digest()


def assert_same_contents(first, second):
    with first.open("rb") as left, second.open("rb") as right:
        while True:
            block = left.read(BLOCK)
            if block != right.read(BLOCK):
                raise AssertionError(f"retained copy differs: {second}")
            if not block:
                return


def marker_windows(stream, width):
    tail = b""
    while block := stream.read(BLOCK):
        window = tail + block
        yield window
        # A one-byte marker requires no overlap.
        if width > 1:
            tail = window[1 - width :]


def contains_marker(path, markers):
    markers = tuple(markers)
    if not markers or not all(markers):
        raise ValueError("expected nonempty recovery markers")
    with path.open("rb") as stream:
        return any(
            marker in window
            for window in marker_windows(stream, max(map(len, markers)))
            for marker in markers
        )


def assert_no_cleartext(root, markers):
    markers = tuple(markers)
    for path in root.rglob("*"):
        if not path.is_symlink() and path.is_file() and contains_marker(path, markers):
            raise AssertionError(f"cleartext found in {path}")
