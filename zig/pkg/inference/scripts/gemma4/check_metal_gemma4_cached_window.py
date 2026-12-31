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
import os
from pathlib import Path
import re
import subprocess

PROMPT_IDS_RE = re.compile(
    r"^prompt_token_ids:(?P<ids>(?:\s+-?\d+)*)\s*$", re.MULTILINE
)
SAFE_PARENT_ENV = (
    "HOME",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "PATH",
    "TMPDIR",
    "TZ",
)


def clean_environment(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {key: os.environ[key] for key in SAFE_PARENT_ENV if key in os.environ}
    env.setdefault("LC_ALL", "C")
    if extra:
        env.update(extra)
    return env


def run_logged(
    command: list[str],
    *,
    env: dict[str, str],
    log_path: Path,
    timeout_seconds: float,
) -> str:
    try:
        completed = subprocess.run(
            command,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        output = exc.stdout or ""
        if isinstance(output, bytes):
            output = output.decode("utf-8", errors="replace")
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(output, encoding="utf-8")
        raise ValueError(
            f"command timed out after {timeout_seconds}s; output={log_path}"
        ) from exc
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text(completed.stdout, encoding="utf-8")
    if completed.returncode != 0:
        raise ValueError(
            f"command failed with exit {completed.returncode}; output={log_path}"
        )
    return completed.stdout


def parse_id_line(pattern: re.Pattern[str], output: str, label: str) -> list[int]:
    matches = list(pattern.finditer(output))
    if len(matches) != 1:
        raise ValueError(f"expected exactly one {label} line, found {len(matches)}")
    raw = matches[0].group("ids").strip()
    return [int(value) for value in raw.split()] if raw else []


def read_logits(path: Path, expected_count: int) -> array:
    expected_bytes = expected_count * 4
    if path.stat().st_size != expected_bytes:
        raise ValueError(
            f"invalid logit dump size for {path}: {path.stat().st_size} != {expected_bytes}"
        )
    values = array("f")
    with path.open("rb") as source:
        values.fromfile(source, expected_count)
    if len(values) != expected_count or any(
        not math.isfinite(value) for value in values
    ):
        raise ValueError(f"non-finite or incomplete logit dump: {path}")
    return values


def expected_dump_paths(base: Path, count: int) -> list[Path]:
    return [
        Path(f"{base}.{step}.{'prefill' if step == 0 else 'decode'}.f32")
        for step in range(count)
    ]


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
    env = {"ANTFLY_METAL_DUMP_GENERATE_LOGITS_F32": str(out)}
    if forced is not None:
        env["ANTFLY_METAL_TEACHER_FORCE_TOKEN_IDS"] = f"{forced},{forced}"
    output = run_logged(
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
