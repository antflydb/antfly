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

"""Compare local greedy generation and prompt lookup. Each trial is a fresh process."""

import argparse
import hashlib
import json
import math
import os
import statistics
import subprocess
import threading
from pathlib import Path

PASSAGE = (
    "At seven in the morning the survey team boarded a small ferry on the eastern shore. "
    "Each member carried a notebook, a folding ruler, and a sealed packet of maps. "
    "They stopped at the first island to record the high water mark on the stone steps. "
    "The second island had a long wooden pier and a lighthouse with a blue door. "
    "Before noon the team had finished measuring the entire northern channel."
)
PROMPTS = {
    "extract": f"Copy the following passage exactly, without any introduction or quotes.\n\n{PASSAGE}",
    "edit": (
        "Return only this Python code, changing the last return value from None to False.\n\n"
        "def contains_record(records, key, expected_value):\n"
        "    for record in records:\n"
        "        if key not in record:\n"
        "            continue\n"
        "        current_value = record[key]\n"
        "        if current_value == expected_value:\n"
        "            return True\n"
        "    return None\n"
    ),
    "tools": (
        "Repeat this JSON tool call on ten separate lines. No other text.\n"
        '{"name":"get_weather","arguments":{"city":"Oslo","units":"metric","days":3}}'
    ),
    "prose": "Write an original short story about a clockmaker who discovers an unusual bird.",
}
DEFAULT_MODES = ["k2", "k4", "k8", "auto"]
MODES = {"greedy": None, **{f"k{k}": k for k in range(1, 17)}, "auto": 4}


def measure(cmd, env, log, cuda):
    """Collect per-child peak RSS and sample this process's GPU allocation on Linux."""
    samples = []

    def sample_gpu(monitor, pid):
        for line in monitor.stdout:
            process, _, mib = line.strip().partition(", ")
            if process == str(pid) and mib.isdigit():
                samples.append(int(mib))

    with subprocess.Popen(cmd, env=env, stdout=log, stderr=subprocess.STDOUT) as child:
        if cuda:
            monitor = subprocess.Popen(
                [
                    "nvidia-smi",
                    "--query-compute-apps=pid,used_gpu_memory",
                    "--format=csv,noheader,nounits",
                    "--loop-ms=100",
                ],
                stdout=subprocess.PIPE,
                text=True,
            )
            reader = threading.Thread(target=sample_gpu, args=(monitor, child.pid))
            reader.start()
        try:
            _, status, usage = os.wait4(child.pid, 0)
            child.returncode = os.waitstatus_to_exitcode(status)
        finally:
            if cuda:
                monitor.terminate()
                monitor.wait()
                reader.join()
                monitor.stdout.close()
        if child.returncode:
            raise subprocess.CalledProcessError(child.returncode, cmd)
    return usage.ru_maxrss, max(samples, default=None)


def cuda_numerical_overrides(env):
    """Record the numerical switches inherited by both arms, excluding unrelated env."""
    # Keep unset options absent. Defaults are device and binary dependent.
    prefixes = (
        "ANTFLY_INFERENCE_CUDA_Q4_0_",
        "ANTFLY_INFERENCE_CUDA_Q6_K_",
        "ANTFLY_INFERENCE_CUDA_GENERATED_Q4_0",
        "ANTFLY_INFERENCE_CUDA_DISABLE_GENERATED_Q4_0",
    )
    names = {
        "ANTFLY_CUDA_DISABLE_FUSED_QKV",
        "ANTFLY_CUDA_ENABLE_RMSNORM_ADD_FUSION",
        "ANTFLY_CUDA_ENABLE_RMSNORM_ADD_MUL_SCALAR_FUSION",
        "ANTFLY_CUDA_ENABLE_RMSNORM_ADD_OUTPUT_SCALE_FUSION",
        "ANTFLY_GEMMA4_DISABLE_RMSNORM_ADD_FUSION",
        "ANTFLY_INFERENCE_GEMMA4_DISABLE_RMSNORM_ADD_FUSION",
        "ANTFLY_INFERENCE_CUDA_CAPTURE_PERSISTENT_REPLAY",
        "ANTFLY_INFERENCE_CUDA_CUBLASLT",
        "ANTFLY_INFERENCE_CUDA_DECODER_SLOT_OVERRIDE_LEVEL",
        "ANTFLY_INFERENCE_CUDA_F32_LINEAR_TILED",
        "ANTFLY_INFERENCE_CUDA_GATED_BLOCK",
        "ANTFLY_INFERENCE_CUDA_GATED_TOKEN_TENSOR_DECODE",
        "ANTFLY_INFERENCE_CUDA_GEMMA4_RAW_Q4_PREFILL",
        "ANTFLY_INFERENCE_CUDA_GEMMA4_SMALL_DECODE_TILES",
        "ANTFLY_INFERENCE_CUDA_GENERATED_Q6_K_Q8_1_LM_HEAD_ARGMAX",
        "ANTFLY_INFERENCE_CUDA_GREEDY_DEVICE_TOKEN_HANDOFF",
        "ANTFLY_INFERENCE_CUDA_RMS_Q8_1_MIRROR",
        "ANTFLY_INFERENCE_CUDA_RMS_NORM_BF16_MIRROR",
        "ANTFLY_INFERENCE_CUDA_FUSED_GATE_UP_BF16",
        "ANTFLY_INFERENCE_CUDA_PLE_MODEL_PROJ_BF16",
        "ANTFLY_INFERENCE_CUDA_PLE_MODEL_PROJ_F16",
        "ANTFLY_INFERENCE_CUDA_PLE_RMS_EMBED_FUSION",
        "ANTFLY_INFERENCE_CUDA_DISABLE_Q4_0_GATE_UP_ACTIVATION_Q8_1_PRECOMPUTE",
    }
    return {
        key: env[key] for key in sorted(env) if key in names or key.startswith(prefixes)
    }


def run(args, case, mode, trial):
    stem = args.output / f"{case}-{mode}-{trial}"
    timing = stem.with_suffix(".json")
    cmd = [
        args.binary.resolve(),
        "generate",
        args.model,
        PROMPTS[case],
        "--backend",
        args.backend,
        "--mode",
        "eager",
        "--temperature",
        "0",
        "--disable-thinking",
        "--max-tokens",
        str(args.tokens),
        "--print-token-ids",
        "--stream",
        "--json-timing",
        timing,
    ]
    for name in ("backend", "combined", "host"):
        budget = getattr(args, f"{name}_budget_mb")
        if budget is not None:
            cmd.extend([f"--{name}-budget-mb", str(budget)])
    if args.cache_dtype != "default":
        cmd.extend(["--cache-dtype", args.cache_dtype])
    if mode != "greedy":
        width = args.auto_k if mode == "auto" else MODES[mode]
        cmd.extend(
            [
                "--prompt-lookup",
                "--speculative-k",
                str(width),
                "--speculation-policy",
                "auto" if mode == "auto" else "force",
            ]
        )
    env = os.environ.copy()
    if args.backend == "cuda":
        # Both arms need the same numerical route. Automatic Gemma replay
        # can change near-tie choices and cannot verify a multi-row suffix.
        env["ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY"] = "off"
    env["ANTFLY_INFERENCE_JSON_TOKEN_IDS"] = "1"
    env.pop("ANTFLY_INFERENCE_SERVER_URL", None)
    # A successful process that fails to write timing must not reuse a prior trial.
    timing.unlink(missing_ok=True)
    with stem.with_suffix(".log").open("wb") as log:
        rss, gpu_mib = measure(cmd, env, log, args.backend == "cuda")
    data = json.loads(timing.read_text())
    stats = data["speculative"] or {}
    if not data["token_ids"] or data["backend"] != args.backend:
        raise ValueError(f"{stem} missing token IDs or wrong backend")
    if len(data["token_ids"]) != data["tokens"] or data["tokens"] > args.tokens:
        raise ValueError(f"{stem} inconsistent output token count")
    if mode == "greedy" and (stats or data["draft_cuda"]):
        raise ValueError(f"{stem} unexpected speculative baseline")
    if mode != "greedy" and (
        stats.get("draft_source") != "prompt_lookup"
        or stats.get("mtp_enabled")
        or data["draft_cuda"]
    ):
        raise ValueError(f"{stem} unexpected draft source")
    cuda = data.get("cuda_generate") or {}
    if args.backend == "cuda" and cuda.get("graph_capture_replays"):
        raise ValueError(f"{stem} unexpectedly used graph replay")
    times = data["timing_ms"]
    return (data["token_ids"], data["finish_reason"]), {
        "case": case,
        "mode": mode,
        "trial": trial,
        "tokens": data["tokens"],
        "request_ms": times["generate"],
        "total_ms": times["total"],
        "first_visible_ms": times["first_delta_inner"],
        "decode_tok_s": data["decode_tok_per_s"],
        "peak_rss_kib": rss,
        "sampled_gpu_mib": gpu_mib,
        "lookup_attempts": stats.get("lookup_attempts", 0),
        "lookup_hits": stats.get("lookup_hits", 0),
        "passes": stats.get("verification_passes", 0),
        "device_passes": stats.get("device_verification_passes", 0),
        "batched_passes": cuda.get("batched_decode_passes", 0),
        "argmax_downloads": cuda.get("argmax_choice_downloads", 0),
        "mtp_downloads": cuda.get("mtp_verify_commit_choice_downloads", 0),
        "has_batch_counter": "batched_decode_passes" in cuda,
        "proposed": stats.get("drafted", 0),
        "lookup_ns": stats.get("lookup_ns", 0),
        "verification_ns": stats.get("verification_ns", 0),
        "matched": stats.get("matched", 0),
        "accepted": stats.get("accepted", 0),
        "fallback": stats.get("fallback_reason"),
    }


def summarize(rows):
    for case, mode in sorted({(r["case"], r["mode"]) for r in rows}):
        group = [r for r in rows if (r["case"], r["mode"]) == (case, mode)]
        latency = sorted(r["request_ms"] for r in group)
        passes = sum(r["passes"] for r in group)
        summary = {
            "case": case,
            "mode": mode,
            "n": len(group),
            "parity": all(r["parity"] for r in group),
            "p50_ms": statistics.median(latency),
            "p95_ms": latency[math.ceil(0.95 * len(group)) - 1],
            "peak_rss_kib": max(r["peak_rss_kib"] for r in group),
            "peak_rss_delta_kib": max(r["peak_rss_kib"] for r in group)
            - max(
                r["peak_rss_kib"]
                for r in rows
                if r["case"] == case and r["mode"] == "greedy"
            ),
            "passes": passes,
            "device_passes": sum(r["device_passes"] for r in group),
            "batched_passes": sum(r["batched_passes"] for r in group),
            "argmax_downloads": sum(r["argmax_downloads"] for r in group),
            "mtp_downloads": sum(r["mtp_downloads"] for r in group),
            "accepted_per_pass": sum(r["accepted"] for r in group) / passes
            if passes
            else None,
            "fallbacks": sorted({r["fallback"] for r in group if r["fallback"]}),
        }
        gpu = [r["sampled_gpu_mib"] for r in group if r["sampled_gpu_mib"] is not None]
        base = [
            r["sampled_gpu_mib"]
            for r in rows
            if r["case"] == case
            and r["mode"] == "greedy"
            and r["sampled_gpu_mib"] is not None
        ]
        summary["sampled_gpu_mib"] = max(gpu, default=None)
        summary["sampled_gpu_delta_mib"] = (
            max(gpu) - max(base) if gpu and base else None
        )
        for key in ("decode_tok_s", "first_visible_ms", "total_ms"):
            values = [r[key] for r in group if r[key] is not None]
            summary[key] = statistics.median(values) if values else None
        yield summary


def validate(
    rows,
    expected_fallback=None,
    require_device_verification=False,
    require_batched_verification=False,
    require_ordered_verification=False,
):
    require_device = (
        require_device_verification
        or require_batched_verification
        or require_ordered_verification
    )
    for row in rows:
        label = f"{row['case']} {row['mode']} trial {row['trial']}"
        if not row["parity"]:
            raise SystemExit(f"{label} token IDs or finish reason differ from greedy")
        if row.get("mtp_downloads"):
            raise SystemExit(f"{label} unexpected MTP choice downloads")
        if row.get("batched_passes", 0) > row.get("argmax_downloads", 0):
            raise SystemExit(f"{label} missing batched argmax downloads")
        if row["mode"] == "greedy":
            if row.get("batched_passes"):
                raise SystemExit(f"{label} unexpected batched baseline")
            continue
        if not (
            0
            <= row.get("batched_passes", 0)
            <= row["device_passes"]
            <= row["passes"]
            == row["lookup_hits"]
            <= row["lookup_attempts"]
        ):
            raise SystemExit(f"{label} inconsistent lookup and verification counters")
        if require_device and row["device_passes"] != row["passes"]:
            raise SystemExit(f"{label} verification used host logits")
        if (
            require_batched_verification
            and row["passes"]
            and not row.get("batched_passes")
        ):
            raise SystemExit(f"{label} no batched verification executed")
        if require_ordered_verification and (
            not row.get("has_batch_counter") or row["batched_passes"] != 0
        ):
            raise SystemExit(f"{label} expected explicit zero batched passes")
        if expected_fallback is not None:
            if (
                row["fallback"] != expected_fallback
                or row["lookup_attempts"]
                or row["passes"]
                or row["device_passes"]
            ):
                raise SystemExit(f"{label} expected {expected_fallback} before lookup")
        elif not row["passes"]:
            # Auto may stop after misses or reach EOS before the miss limit.
            if (
                row["mode"] == "auto"
                and row["lookup_attempts"]
                and not row["lookup_hits"]
                and row["fallback"] in (None, "no_recent_matches")
            ):
                continue
            raise SystemExit(
                f"{label} no verification executed (fallback={row['fallback']})"
            )
        elif row["mode"] != "auto" and row["fallback"] is not None:
            raise SystemExit(
                f"{label} forced lookup unexpectedly fell back ({row['fallback']})"
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("model", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--backend", choices=("cuda", "native"), default="cuda")
    parser.add_argument(
        "--cache-dtype", choices=("default", "f16", "fp8"), default="f16"
    )
    for name in ("backend", "combined", "host"):
        parser.add_argument(f"--{name}-budget-mb", type=int)
    parser.add_argument("--auto-k", type=int, choices=range(1, 17), default=4)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--tokens", type=int, default=64)
    parser.add_argument("--cases", nargs="+", choices=PROMPTS, default=list(PROMPTS))
    parser.add_argument(
        "--modes", nargs="+", choices=list(MODES)[1:], default=DEFAULT_MODES
    )
    evidence = parser.add_mutually_exclusive_group()
    evidence.add_argument(
        "--expect-fallback",
        help="require this reason and zero attempts in every lookup run",
    )
    evidence.add_argument(
        "--require-device-verification",
        action="store_true",
        help="require CUDA to return device choices for every verified proposal",
    )
    evidence.add_argument(
        "--require-batched-verification",
        action="store_true",
        help="require device choices and at least one batched CUDA pass per active run",
    )
    evidence.add_argument(
        "--require-ordered-verification",
        action="store_true",
        help="require device choices and zero batched CUDA passes",
    )
    args = parser.parse_args()
    if (
        args.require_device_verification
        or args.require_batched_verification
        or args.require_ordered_verification
    ) and args.backend != "cuda":
        parser.error("device verification requires --backend cuda")
    if args.trials < 1 or args.tokens < 2:
        parser.error("need at least one trial and two output tokens")
    args.output.mkdir(parents=True, exist_ok=True)
    revision = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=Path(__file__).parent, text=True
    ).strip()
    metadata = {
        "revision": revision,
        "binary_sha256": hashlib.sha256(args.binary.read_bytes()).hexdigest(),
        "model": str(args.model.resolve()),
        "backend": args.backend,
        "cache_dtype": args.cache_dtype,
        "backend_budget_mb": args.backend_budget_mb,
        "combined_budget_mb": args.combined_budget_mb,
        "host_budget_mb": args.host_budget_mb,
        "tokens": args.tokens,
        "expected_fallback": args.expect_fallback,
        "require_device_verification": args.require_device_verification,
        "require_batched_verification": args.require_batched_verification,
        "require_ordered_verification": args.require_ordered_verification,
        "modes": args.modes,
        "auto_k": args.auto_k,
        "trials": args.trials,
    }
    if args.backend == "cuda":
        metadata["cuda_batched_verify"] = os.environ.get(
            "ANTFLY_INFERENCE_CUDA_BATCHED_VERIFY", "default"
        )
        metadata["cuda_numerical_overrides"] = cuda_numerical_overrides(os.environ)
        metadata["cuda_decode_graph_replay"] = "off"
        metadata["gpu"] = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=name,driver_version", "--format=csv,noheader"],
            text=True,
        ).strip()
    (args.output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    rows = []
    for trial in range(args.trials):
        for case in args.cases:
            reference = None
            for mode in [
                "greedy",
                *(args.modes if trial % 2 == 0 else reversed(args.modes)),
            ]:
                output, row = run(args, case, mode, trial)
                if mode == "greedy":
                    reference = output
                row["parity"] = output == reference
                print(json.dumps(row), flush=True)
                rows.append(row)
                (args.output / "summary.json").write_text(
                    json.dumps(list(summarize(rows)), indent=2) + "\n"
                )
    if (
        hashlib.sha256(args.binary.read_bytes()).hexdigest()
        != metadata["binary_sha256"]
    ):
        raise SystemExit("Benchmark binary changed during the run")
    validate(
        rows,
        args.expect_fallback,
        args.require_device_verification,
        args.require_batched_verification,
        args.require_ordered_verification,
    )


if __name__ == "__main__":
    main()
