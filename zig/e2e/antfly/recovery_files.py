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

import base64
import hashlib
import os
import stat
from pathlib import Path

BLOCK = 256 * 1024


def log_positions(logs):
    for log in logs:
        path = Path(log.name if hasattr(log, "fileno") else log)
        try:
            yield path, path.stat()
        except OSError:
            continue


def recent_log_blocks(positions):
    # Never include prior requests or rotated files. Bound retained memory
    # even when verbose storage tracing is enabled.
    for path, start in positions:
        try:
            with path.open("rb") as stream:
                end = os.fstat(stream.fileno())
                if not os.path.samestat(start, end) or start.st_size >= end.st_size:
                    continue
                stream.seek(max(start.st_size, end.st_size - 65536))
                block = stream.read(end.st_size - stream.tell())
        except OSError:
            continue
        yield path, block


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


def embedded_markers(raw):
    """Include complete base64 groups for each possible record alignment."""
    if len(raw) < 16:
        raise ValueError("expected a distinctive recovery marker")
    yield raw
    for offset in range(3):
        complete = (len(raw) - offset) // 3 * 3
        yield base64.b64encode(raw[offset : offset + complete])


def vector_markers(raw):
    """Cover native bytes and the private command's JSON byte-array encoding."""
    yield from embedded_markers(raw)
    # The vector sits inside a longer artifact payload. Omit brackets so
    # the same probe catches it at any offset, including under base64.
    yield from embedded_markers(b",".join(str(byte).encode() for byte in raw))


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
    """Require an actual scan of every supplied file and nested directory."""
    markers = tuple(markers)
    if not markers or not all(markers):
        raise ValueError("expected nonempty recovery markers")
    if not _scan_tree(root, markers):
        raise AssertionError(f"empty recovery scan: {root}")


def assert_voter_no_cleartext(volume, node, markers):
    """Require the replica root and cover any sibling payloads and staging."""
    markers = tuple(markers)
    prefix = f"data-{node}"
    replica = volume / (prefix + "-replicas")
    assert_no_cleartext(replica, markers)
    # An idle voter can have no snapshots yet. Include every materialized
    # sibling for this node, including new staging and generation directories.
    for entry in volume.iterdir():
        if entry != replica and (
            entry.name == prefix or entry.name.startswith(prefix + "-")
        ):
            _scan_tree(entry, markers)


def _scan_tree(root, markers):
    # Path.rglob can silently omit unreadable subtrees. A missing mount,
    # dangling link or special file cannot prove absence of cleartext.
    pending = [root]
    scanned = False
    while pending:
        path = pending.pop()
        mode = path.lstat().st_mode
        if stat.S_ISDIR(mode):
            pending.extend(path.iterdir())
            continue
        if not stat.S_ISREG(mode):
            raise AssertionError(f"unsupported recovery scan entry: {path}")
        if contains_marker(path, markers):
            raise AssertionError(f"cleartext found in {path}")
        scanned = True
    return scanned
