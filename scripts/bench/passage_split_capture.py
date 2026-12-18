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

"""Recover a private matrix plan from a stopped table and capture.

Keep both the digests and the output private. The latter contains raw keys.
This reader accepts only the v6 manifest, v4 blocks and v1 WAL used in the trial.
"""

import argparse
import hashlib
import json
import mmap
import os
import re
import struct
import zlib
from pathlib import Path


def capture(lines, index, expected_loads=8, expected_members=1334):
    if (
        not 1 <= expected_loads <= min(4096, expected_members)
        or expected_members > 65536
    ):
        raise ValueError("invalid expected matrix size")
    pattern = re.compile(
        r"antfly_bench_split_member index="
        + re.escape(index)
        + r" load=(\d+) row=(\d+) count=(\d+) key_sha256=([a-f0-9]{64})(?!\w)"
    )
    plan = []
    load = remaining = 0
    for line in lines:
        match = pattern.search(line)
        if not match:
            continue
        n, i, count = map(int, match.groups()[:3])
        if remaining == 0:
            load += 1
            width = remaining = count
        if (
            n != load
            or width != count
            or i != width - remaining
            or count < 1
            or len(plan) + remaining > expected_members
            or n > expected_loads
        ):
            raise ValueError("out-of-order or incomplete matrix load")
        plan.append((load, match[4]))
        remaining -= 1
    if remaining or load != expected_loads or len(plan) != expected_members:
        raise ValueError("matrix trace disagrees with expected loads or members")
    return plan


def muts(base, root, encoding, select):
    if not __debug__:
        raise RuntimeError("enable Python assertions for format checks")
    b = (base / root / "CURRENT").read_bytes()
    assert (
        b[:8] == b[-8:] == b"AFVBMAN\0"
        and zlib.crc32(b[:-12]) == struct.unpack_from(">I", b, len(b) - 12)[0]
    )
    assert struct.unpack_from(">H", b, 8)[0] == 6
    n = struct.unpack_from(">H", b, 10)[0]
    a = 72 + 48 * n
    for j in range(struct.unpack_from(">I", b, 56)[0]):
        gen, _, shard = struct.unpack_from(">QQI", b, a + j * 40)
        path = root / f"block-{gen}-{shard}.afvb"
        with (
            (base / path).open("rb") as f,
            mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as m,
        ):
            assert m[:8] == m[-8:] == b"AFVBLK\0\0" and struct.unpack_from(
                ">HH", m, 8
            ) == (4, encoding)
            start, count = struct.unpack_from(">QQ", m, len(m) - 60)
            assert (
                start + count * 88 == len(m) - 60
                and zlib.crc32(m[start:-60])
                == struct.unpack_from(">I", m, len(m) - 28)[0]
                and zlib.crc32(m[-60:-12])
                == struct.unpack_from(">I", m, len(m) - 12)[0]
            )
            for i in range(count):
                row = start + i * 88
                k, key_len, kcrc = struct.unpack_from(">QII", m, row + 8)
                key = m[k : k + key_len]
                if not select(key):
                    continue
                assert zlib.crc32(key) == kcrc
                seq, rev, off, dims, flags, crc = struct.unpack_from(
                    ">QQQIII", m, row + 24
                )
                data = (
                    None
                    if flags == 1
                    else m[off : off + (32 if encoding == 2 else 4 * dims)]
                )
                if data is not None:
                    assert flags == 0 and zlib.crc32(data) == crc
                yield key, (gen, seq, rev), data, str(path), off
    ex = [struct.unpack_from(">QQ", b, 72 + i * 48) for i in range(n)]
    gen, total = struct.unpack_from(">QQ", b, 28)
    # CURRENT can lag complete commits in the active WAL. Only accept
    # this stopped fixture when every frame verifies and the last frame
    # commits. Refuse partial tails even if the server could repair them.
    active = base / root / f"wal-{gen}.afvw"
    floor = total - sum(k for _, k in ex)
    length = active.stat().st_size if active.exists() else 0
    if not 0 <= floor <= length <= 512 * 1024 * 1024:
        raise ValueError("invalid active WAL length")
    ex.append((gen, length))
    last_batch, sequence = -1, 0
    for gen, count in ex:
        if not count:
            continue
        path = root / f"wal-{gen}.afvw"
        pos = 0
        with (base / path).open("rb") as f:
            # Mirror vector_block_wal.Replay across extents. A valid frame
            # checksum alone does not associate a mutation with its commit.
            batch = None
            while pos < count:
                header = f.read(64)
                assert len(header) == 64
                magic, ver, h, length, crc = struct.unpack_from(">IHHII", header)
                assert (magic, ver, h) == (0x41465657, 1, 64)
                assert 64 <= length <= min(count - pos, 256 * 1024 * 1024)
                body = f.read(length - 64)
                assert len(body) == length - 64
                assert zlib.crc32(body, zlib.crc32(header[16:])) == crc
                kind = header[16]
                assert kind in (1, 2, 3, 4, 255) and not any(header[17:24])
                current, seq, rev, key_hash, key_len, dims = struct.unpack_from(
                    ">QQQQII", header, 24
                )
                assert seq >= sequence
                sequence = seq
                if kind == 255:
                    assert batch == current
                    last_batch, batch = current, None
                elif batch is None:
                    assert current > last_batch
                    batch = current
                else:
                    assert batch == current

                if kind in (3, 255):
                    assert not (rev or key_hash or key_len or dims or body)
                else:
                    padded = (key_len + 3) // 4 * 4
                    assert key_len and not any(body[key_len:padded])
                    assert (dims == 0) == (kind == 2)
                    assert len(body) == padded + (32 if kind == 4 else dims * 4)
                    key = body[:key_len]
                    if select(key):
                        data = None if kind == 2 else body[padded:]
                        # Native replay breaks sequence/revision ties by
                        # record position, including a final tombstone.
                        order = (2**64, seq, rev, gen, pos)
                        yield key, order, data, str(path), pos + 64 + padded
                pos += length
            assert batch is None


def resolve(table, plan, *, report_pages=False):
    requested = {digest for _, digest in plan}
    refs = {}
    for key, order, value, _, _ in muts(
        table,
        Path("vector-blocks"),
        2,
        lambda k: hashlib.sha256(k).hexdigest() in requested,
    ):
        digest = hashlib.sha256(key).hexdigest()
        if digest in refs and refs[digest][1] != key:
            raise ValueError("ambiguous key digest")
        if digest not in refs or order > refs[digest][0]:
            refs[digest] = (order, key, value)
    if refs.keys() != requested or any(row[2] is None for row in refs.values()):
        raise ValueError("missing or deleted vector reference")
    wanted = {row[2] for row in refs.values()}
    payload = {}
    for key, order, data, path, offset in muts(
        table, Path("source-vectors"), 0, wanted.__contains__
    ):
        if key not in payload or order > payload[key][0]:
            payload[key] = (
                order,
                None
                if data is None or len(data) != 768 * 4
                else hashlib.sha256(data).hexdigest(),
                path,
                offset,
            )
    if payload.keys() != wanted or any(row[1] is None for row in payload.values()):
        raise ValueError("missing or invalid source payload")
    if report_pages:
        distinct = set()
        per_load = set()
        touches = 0
        wal = 0
        for load, digest in plan:
            _, _, path, offset = payload[refs[digest][2]]
            if path.endswith(".afvw"):
                wal += 1
                continue
            for page in range(offset // 4096, (offset + 3071) // 4096 + 1):
                touches += 1
                distinct.add((path, page))
                per_load.add((load, path, page))
        print(
            "payload footprint (4 KiB file pages)",
            f"touches={touches} within_load_distinct={len(per_load)}",
            f"distinct={len(distinct)} wal_vectors_excluded={wal}",
        )
    return [
        dict(load=n, key=refs[h][1].hex(), sha256=payload[refs[h][2]][1])
        for n, h in plan
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table", type=Path)
    parser.add_argument("log", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--index", default="vec")
    parser.add_argument("--loads", type=int, default=8)
    parser.add_argument("--members", type=int, default=1334)
    args = parser.parse_args()
    with args.log.open(errors="replace") as f:
        plan = capture(f, args.index, args.loads, args.members)
    rows = resolve(args.table, plan, report_pages=True)
    with os.fdopen(
        os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
    ) as f:
        json.dump(rows, f)
    print("verified", len(rows), "distinct payloads", len({r["sha256"] for r in rows}))


if __name__ == "__main__":
    main()
