#!/usr/bin/env python3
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

"""Summarize CUDA prefill or Gemma 4 A4B decode in an Nsight Systems trace.

The Nsight SQLite export reports CUDA API time and device time independently.
Adding those totals is misleading because asynchronous launch work normally
overlaps the kernels already queued on the device. Prefill uses token embedding
and argmax as boundaries. Decode uses the vocabulary-output kernels to select
complete token intervals after the first sampled token.

It intentionally depends only on Python's standard library so a captured
trace can be audited on a CPU-only host.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
from collections import defaultdict
from pathlib import Path
from typing import Iterable


START_KERNEL = "antfly_embedding_lookup_q4_0_f32"
END_KERNEL = "antfly_argmax_last_row_f32"


def _category(name: str) -> str:
    if "gqa_attention_prefill" in name:
        return "attention"
    if "bf16" in name and (name.startswith("ampere_") or "cutlass::Kernel2" in name):
        return "bf16_gemm"
    if name == "antfly_linear_q4_0_activation_slice_last_dim_q8_1_f32_tile4":
        return "ple_gate_q4"
    if name == "antfly_quantize_f32_q8_1_rows":
        return "q8_1_quantize"
    if name == "antfly_activation_multiply_f32":
        return "ffn_activation"
    if name == "antfly_f32_to_bf16":
        return "bf16_staging"
    if "rms_norm" in name or "rope" in name:
        return "norm_and_rope"
    if "embedding_lookup" in name:
        return "embedding"
    if "argmax" in name or "lm_head" in name:
        return "lm_head"
    return "other"


def _merged_duration_ns(intervals: Iterable[tuple[int, int]]) -> int:
    ordered = sorted(intervals)
    if not ordered:
        return 0
    total = 0
    current_start, current_end = ordered[0]
    for start, end in ordered[1:]:
        if start <= current_end:
            current_end = max(current_end, end)
            continue
        total += current_end - current_start
        current_start, current_end = start, end
    return total + current_end - current_start


def _require_tables(connection: sqlite3.Connection) -> None:
    required = {
        "CUPTI_ACTIVITY_KIND_KERNEL",
        "CUPTI_ACTIVITY_KIND_RUNTIME",
        "StringIds",
    }
    present = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        )
    }
    missing = sorted(required - present)
    if missing:
        raise ValueError(
            f"not an Nsight CUDA SQLite export; missing tables: {', '.join(missing)}"
        )


def summarize(path: Path) -> dict[str, object]:
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        _require_tables(connection)
        anchors = connection.execute(
            """
            SELECT
                MIN(CASE WHEN strings.value = ? THEN kernels.start END),
                MAX(CASE WHEN strings.value = ? THEN kernels.end END)
            FROM CUPTI_ACTIVITY_KIND_KERNEL AS kernels
            JOIN StringIds AS strings ON strings.id = kernels.demangledName
            """,
            (START_KERNEL, END_KERNEL),
        ).fetchone()
        request_start, request_end = anchors
        if request_start is None or request_end is None or request_end <= request_start:
            raise ValueError(
                f"could not find a valid {START_KERNEL} -> {END_KERNEL} request window"
            )

        category_ns: dict[str, int] = defaultdict(int)
        category_launches: dict[str, int] = defaultdict(int)
        intervals: list[tuple[int, int]] = []
        for start, end, name in connection.execute(
            """
            SELECT kernels.start, kernels.end, strings.value
            FROM CUPTI_ACTIVITY_KIND_KERNEL AS kernels
            JOIN StringIds AS strings ON strings.id = kernels.demangledName
            WHERE kernels.start >= ? AND kernels.end <= ?
            """,
            (request_start, request_end),
        ):
            category = _category(name)
            category_ns[category] += end - start
            category_launches[category] += 1
            intervals.append((start, end))

        elapsed_ns = request_end - request_start
        busy_ns = _merged_duration_ns(intervals)
        api: dict[str, dict[str, float | int]] = {}
        for name, calls, duration_ns in connection.execute(
            """
            SELECT strings.value, COUNT(*), SUM(runtime.end - runtime.start)
            FROM CUPTI_ACTIVITY_KIND_RUNTIME AS runtime
            JOIN StringIds AS strings ON strings.id = runtime.nameId
            WHERE runtime.start >= ? AND runtime.start < ?
            GROUP BY strings.value
            ORDER BY SUM(runtime.end - runtime.start) DESC
            """,
            (request_start, request_end),
        ):
            api[name] = {"calls": calls, "host_api_ms": duration_ns / 1_000_000}

        categories = {
            category: {
                "launches": category_launches[category],
                "device_ms": duration_ns / 1_000_000,
                "request_fraction": duration_ns / elapsed_ns,
            }
            for category, duration_ns in sorted(
                category_ns.items(), key=lambda item: item[1], reverse=True
            )
        }
        return {
            "schema": "antfly.cuda_prefill_nsys_summary.v1",
            "source": str(path.resolve()),
            "anchors": {"start_kernel": START_KERNEL, "end_kernel": END_KERNEL},
            "request": {
                "elapsed_ms": elapsed_ns / 1_000_000,
                "device_busy_ms": busy_ns / 1_000_000,
                "device_idle_ms_upper_bound": (elapsed_ns - busy_ns) / 1_000_000,
                "device_utilization": busy_ns / elapsed_ns,
                "kernel_launches": len(intervals),
            },
            "device_categories": categories,
            "cuda_api_in_request": api,
            "interpretation": {
                "cuda_api_time_is_not_additive": True,
                "reason": "asynchronous CUDA API calls overlap queued device work",
            },
        }
    finally:
        connection.close()


def summarize_decode(
    path: Path,
    engine: str,
    steps: int,
    expected_anchors: int | None,
    skip_tail: int = 0,
) -> dict[str, object]:
    if steps < 1:
        raise ValueError("decode steps must be positive")
    if skip_tail < 0:
        raise ValueError("decode tail skip must be nonnegative")
    names, grid = {
        "antfly": (
            (
                "antfly_argmax_reduce_rows_pairs_f32_w16",
                "termite_argmax_reduce_rows_pairs_f32_w16",
            ),
            None,
        ),
        "llama.cpp": (("mul_mat_vec_q",), (262144, 1, 1)),
    }[engine]
    source = path.resolve()
    connection = sqlite3.connect(f"{source.as_uri()}?mode=ro", uri=True)
    try:
        kernels = """
            FROM CUPTI_ACTIVITY_KIND_KERNEL AS kernels
            JOIN StringIds AS strings ON strings.id = kernels.shortName
        """
        anchors = connection.execute(
            "SELECT kernels.end, kernels.globalPid, kernels.deviceId, kernels.contextId, strings.value "
            + kernels
            + f"WHERE strings.value IN ({', '.join('?' for _ in names)}) "
            + (
                "AND kernels.gridX = ? AND kernels.gridY = ? AND kernels.gridZ = ? "
                if grid
                else ""
            )
            + "ORDER BY kernels.end",
            (*names, *(grid or ())),
        ).fetchall()
        if expected_anchors is not None and len(anchors) != expected_anchors:
            raise ValueError(
                f"expected {expected_anchors} vocabulary outputs, found {len(anchors)}"
            )
        if len(anchors) <= steps + skip_tail:
            raise ValueError(
                f"{steps} complete intervals and {skip_tail} skipped intervals "
                f"require at least {steps + skip_tail + 1} vocabulary outputs"
            )
        scopes = {tuple(anchor[1:4]) for anchor in anchors}
        if len(scopes) != 1:
            raise ValueError(
                "vocabulary outputs span more than one CUDA process or context"
            )
        last = len(anchors) - 1 - skip_tail
        start, end = anchors[last - steps][0], anchors[last][0]
        if any(a[0] >= b[0] for a, b in zip(anchors, anchors[1:])):
            raise ValueError("vocabulary output timestamps must be strictly increasing")
        durations: dict[tuple[str, int, int, int], int] = defaultdict(int)
        launches: dict[tuple[str, int, int, int], int] = defaultdict(int)
        intervals = []
        for begin, finish, label, x, y, z in connection.execute(
            "SELECT kernels.start, kernels.end, strings.value, kernels.gridX, kernels.gridY, kernels.gridZ "
            + kernels
            + "WHERE kernels.end > ? AND kernels.start < ? "
            + "AND kernels.globalPid = ? AND kernels.deviceId = ? AND kernels.contextId = ?",
            (start, end, *next(iter(scopes))),
        ):
            key = (label, x, y, z)
            begin, finish = max(begin, start), min(finish, end)
            durations[key] += finish - begin
            launches[key] += 1
            intervals.append((begin, finish))
        interval_ms = steps * 1_000_000
        return {
            "schema": "antfly.cuda_gemma4_decode_nsys_summary.v1",
            "source": str(source),
            "engine": engine,
            "anchor": {"kernel": anchors[last][4], "grid": grid, "count": len(anchors)},
            "steps": steps,
            "skipped_tail_steps": skip_tail,
            "elapsed_ms_per_step": (end - start) / interval_ms,
            "captured_kernel_union_ms_per_step": _merged_duration_ns(intervals)
            / interval_ms,
            "kernels": [
                {
                    "name": key[0],
                    "grid": key[1:],
                    "launches": launches[key],
                    "ms_per_step": elapsed / interval_ms,
                }
                for key, elapsed in sorted(
                    durations.items(), key=lambda item: item[1], reverse=True
                )
            ],
        }
    finally:
        connection.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sqlite", type=Path, help="Nsight Systems SQLite export")
    parser.add_argument("--output", type=Path, help="write JSON here instead of stdout")
    parser.add_argument(
        "--decode-engine",
        choices=("antfly", "llama.cpp"),
        help="select Gemma 4 A4B decode",
    )
    parser.add_argument(
        "--decode-steps",
        type=int,
        default=64,
        help="complete token intervals to report",
    )
    parser.add_argument(
        "--decode-skip-tail",
        type=int,
        default=0,
        help="complete intervals to omit from the end",
    )
    parser.add_argument(
        "--decode-anchor-count",
        type=int,
        help="require this many vocabulary-output kernel launches",
    )
    args = parser.parse_args()
    if args.decode_engine:
        summary = summarize_decode(
            args.sqlite,
            args.decode_engine,
            args.decode_steps,
            args.decode_anchor_count,
            args.decode_skip_tail,
        )
    else:
        summary = summarize(args.sqlite)
    encoded = json.dumps(summary, indent=2, sort_keys=True) + "\n"
    if args.output is None:
        print(encoded, end="")
    else:
        args.output.write_text(encoded, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
