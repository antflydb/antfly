#!/usr/bin/env python3
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Offline check of resident QAT projection GGUF against a merged BF16 shard."""

import argparse
import json
import struct
from pathlib import Path

import numpy as np


def read_string(source):
    length, = struct.unpack("<Q", source.read(8))
    if length > 4096:
        raise ValueError("invalid tensor name")
    return source.read(length).decode()


def directory(source, count):
    if struct.unpack("<4sIQQ", source.read(24)) != (b"GGUF", 3, count, 0):
        raise ValueError("expected a projection-only GGUF v3")
    result = {}
    for _ in range(count):
        name = read_string(source)
        dims, cols, rows, kind, offset = struct.unpack("<IQQIQ", source.read(32))
        if (dims != 2 or kind not in (8, 12) or not rows or not cols
                or cols % (32 if kind == 8 else 256)
                or offset % 32 or name in result):
            raise ValueError(f"invalid QAT matrix {name}")
        result[name] = (offset, cols, rows, kind)
    return result, (source.tell() + 31) // 32 * 32


def decode_q4_k(src, count):
    blocks = np.frombuffer(src.read(count * 144), count=count, dtype=[
        ("d", "<f2"), ("m", "<f2"), ("s", "u1", (12,)), ("q", "u1", (4, 32))])
    lo, hi, extra = np.split(blocks["s"], 3, axis=1)
    scale = np.hstack((lo & 63, (extra & 15) | ((lo >> 6) << 4)))
    offset = np.hstack((hi & 63, (extra >> 4) | ((hi >> 6) << 4)))
    q = np.stack((blocks["q"] & 15, blocks["q"] >> 4), axis=2).reshape(count, 8, 32)
    d = blocks["d"].astype("<f4")[:, None] * scale
    m = blocks["m"].astype("<f4")[:, None] * offset
    return d[:, :, None] * q - m[:, :, None]


def compare(overlay, shard, count, reference=None):
    with overlay.open("rb") as src, shard.open("rb") as dst:
        tensors, start = directory(src, count)
        size, = struct.unpack("<Q", dst.read(8))
        if size > 128 << 20:
            raise ValueError("invalid safetensors header")
        header = json.loads(dst.read(size))
        if reference:
            base_size, = struct.unpack("<Q", reference.read(8))
            if base_size > 128 << 20:
                raise ValueError("invalid base header")
            base = json.loads(reference.read(base_size))
        elements = end = 0
        for name, (offset, cols, rows, kind) in sorted(tensors.items(), key=lambda kv: kv[1]):
            tensor = header[name]
            begin, stop = tensor["data_offsets"]
            if (tensor["dtype"] != "BF16" or tensor["shape"] != [rows, cols]
                    or stop - begin != rows * cols * 2 or offset < end):
                raise ValueError(f"incorrect layout for {name}")
            src.seek(start + offset)
            dst.seek(8 + size + begin)
            if reference:
                other = base[name]
                lo, hi = other["data_offsets"]
                if (other["shape"] != [rows, cols] or other["dtype"] != "BF16"
                        or hi - lo != stop - begin or lo < 0):
                    raise ValueError(f"incorrect reference layout for {name}")
                reference.seek(8 + base_size + lo)
            width, length = (32, 34) if kind == 8 else (256, 144)
            blocks = rows * cols // width
            chunk = (2 << 20) // width
            for pos in range(0, blocks, chunk):
                n = min(blocks - pos, chunk)
                if kind == 12:
                    values = decode_q4_k(src, n)
                else:
                    codes = np.frombuffer(src.read(n * 34), count=n,
                                          dtype=[("scale", "<f2"), ("q", "i1", (32,))])
                    values = codes["scale"].astype("<f4")[:, None] * codes["q"]
                if not np.isfinite(values).all():
                    raise ValueError(f"nonfinite block in {name}")
                bits = values.view("<u4")
                rounded = ((bits + 0x7FFF + ((bits >> 16) & 1)) >> 16).astype("<u2")
                if reference:
                    reference.write(rounded.tobytes())
                if dst.read(2 * width * n) != rounded.tobytes():
                    raise ValueError(f"BF16 mismatch in {name}, blocks {pos}..{pos+n}")
            elements += rows * cols
            end = offset + blocks * length
        if start + end != overlay.stat().st_size:
            raise ValueError("unexpected file length")
        print(f"Verified {count} projections, {elements:,} BF16 weights")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("projections", type=Path)
    parser.add_argument("merged_shard", type=Path)
    parser.add_argument("--count", type=int, required=True, choices=(1, 97, 169))
    parser.add_argument("--base", type=Path, help="original base model directory")
    parser.add_argument("--reference", type=Path, help="new offline reference model directory")
    args = parser.parse_args()
    if args.reference is None and args.base is None:
        compare(args.projections, args.merged_shard, args.count)
    elif not (args.reference and args.base):
        parser.error("--base and --reference must be supplied together")
    else:
        import shutil

        # Rebuild from the frozen original and independent NumPy decode. Never
        # patch an existing file, a link to the base, or a training checkpoint.
        args.reference.mkdir()
        shard = args.merged_shard.name
        with (args.base / shard).open("rb") as src, (args.reference / shard).open("x+b") as ref:
            shutil.copyfileobj(src, ref, 8 << 20)
            ref.seek(0)
            compare(args.projections, args.merged_shard, args.count, ref)
        for entry in args.base.iterdir():
            if entry.name != shard and entry.is_file() and not entry.name.endswith(".safetensors"):
                shutil.copyfile(entry, args.reference / entry.name)
