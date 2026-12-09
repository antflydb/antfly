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

"""Compare cached Gemma 4 E-series Metal logits with full-prefix recomputation."""

import argparse
from array import array
import math
from pathlib import Path

from benchmark_metal_gemma4_lm_head_repack_quality import (
    PROMPT_IDS_RE,
    clean_environment,
    expected_dump_paths,
    parse_id_line,
    read_logits,
    run_logged,
)


def logits(
    binary: Path,
    model: Path,
    out: Path,
    tokens: int,
    forced: int | None,
    chunk: int = 2048,
) -> tuple[list[int], array]:
    # The ordinary raw prompt contributes one BOS. Each following " sky" is
    # one token in the E-series vocabulary. Verify this with the actual model.
    count = 2 if forced is not None else 1
    env = {"TERMITE_METAL_DUMP_GENERATE_LOGITS_F32": str(out)}
    if forced is not None:
        env["TERMITE_METAL_TEACHER_FORCE_TOKEN_IDS"] = f"{forced},{forced}"
    output, _ = run_logged(
        [
            str(binary),
            "generate",
            str(model),
            " sky" * (tokens - 1),
            "--backend",
            "metal",
            "--cache-dtype",
            "f16",
            "--raw-prompt",
            "--temperature",
            "0",
            "--ignore-eos",
            "--max-tokens",
            str(count),
            "--prefill-chunk-size",
            str(chunk),
            "--print-prompt-token-ids",
        ],
        env=clean_environment(env),
        log_path=out.with_suffix(".log"),
        timeout_seconds=180,
    )
    ids = parse_id_line(PROMPT_IDS_RE, output, "prompt_token_ids")
    if len(ids) != tokens or len(set(ids[1:])) != 1:
        raise ValueError("the checkpoint tokenizer did not produce the window fixture")
    return ids, read_logits(expected_dump_paths(out, count)[-1], 262144)


def check_rms(actual: array, expected: array, case: str) -> None:
    squared_error = math.fsum(
        (x - y) ** 2 for x, y in zip(actual, expected, strict=True)
    )
    rms = math.sqrt(squared_error / len(expected))
    print(f"{case} cached_vs_recomputed_rms={rms:.6f}", flush=True)
    if not math.isfinite(rms) or rms > 0.1:
        raise ValueError(f"{case} exceeded the 0.1 full-vocabulary RMS budget")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--model", required=True, type=Path)
    parser.add_argument("--out-dir", required=True, type=Path)
    args = parser.parse_args()
    binary, model = args.binary.resolve(), args.model.resolve()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    for length in (31, 63, 127, 128, 129, 190, 191, 192, 511, 512, 544, 1024):
        directory = args.out_dir / str(length)
        directory.mkdir(exist_ok=True)
        ids, fresh = logits(binary, model, directory / "recomputed", length + 1, None)
        prefix, cached = logits(binary, model, directory / "cached", length, ids[-1])
        if prefix + [ids[-1]] != ids:
            raise ValueError("cached and recomputed token histories differ")
        check_rms(cached, fresh, f"prompt_tokens={length}")
        if length == 1024:
            chunk_ids, chunked = logits(
                binary, model, directory / "chunked", length + 1, None, chunk=512
            )
            if chunk_ids != ids:
                raise ValueError("chunked and unchunked prompt token IDs differ")
            check_rms(chunked, fresh, "prompt_tokens=1025 chunk=512")


if __name__ == "__main__":
    main()
