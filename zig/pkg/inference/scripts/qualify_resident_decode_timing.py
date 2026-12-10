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

"""Measure exact and SnapKV decode in rotated pairs on a local CUDA worker."""

import argparse
import json
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path


def gpu_pids(device):
    result = subprocess.run(
        [
            "nvidia-smi",
            "-i",
            device,
            "--query-compute-apps=pid",
            "--format=csv,noheader,nounits",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    return {
        int(line) for line in result.stdout.splitlines() if line.strip().isdecimal()
    }


def measure(args):
    modes = ("0", "snapkv")
    campaign_end = time.monotonic() + args.max_seconds
    samples = []
    occupancy = []
    errors = []
    stop = threading.Event()
    gpu_pids(args.device)
    command = [
        str(args.runner.resolve()),
        "bench",
        args.geometry,
        str(args.model_dir),
        str(args.prompt),
        str(args.tokens),
        str(args.attempts),
        "--paced-pair",
    ]
    with subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    ) as worker:

        def poll():
            try:
                while not stop.is_set():
                    others = sorted(gpu_pids(args.device) - {worker.pid})
                    occupancy.append((time.monotonic_ns(), others))
                    stop.wait(0.25)
            except (OSError, subprocess.SubprocessError) as exc:
                errors.append(str(exc))

        thread = threading.Thread(target=poll)
        thread.start()
        complete = False
        reason = None
        try:
            for line in worker.stdout:
                print(line.rstrip(), file=sys.stderr, flush=True)
                if line.startswith("READY "):
                    if complete or errors:
                        worker.stdin.write("q")
                        worker.stdin.flush()
                        break
                    deadline = min(campaign_end, time.monotonic() + args.wait_seconds)
                    while not errors and time.monotonic() < deadline:
                        recent = [
                            ids
                            for t, ids in occupancy
                            if t >= time.monotonic_ns() - 1_400_000_000
                        ]
                        if len(recent) >= 3 and not any(recent):
                            break
                        time.sleep(0.2)
                    else:
                        reason = "No unoccupied GPU window"
                        worker.stdin.write("q")
                        worker.stdin.flush()
                        break
                    worker.stdin.write("\n")
                    worker.stdin.flush()
                if not line.startswith("BENCH "):
                    continue
                row = dict(field.split("=", 1) for field in line.split()[1:])
                if int(row["sample"]) == 0:
                    continue
                if (
                    int(row["tokens"]) != args.tokens
                    or int(row["pieces"]) != args.tokens
                ):
                    raise ValueError("fixed output budget was not reached")
                first = int(row["start_ns"]) + int(row["first_ns"])
                end = int(row["end_ns"])

                def clean(start, stop_at):
                    observed = [
                        ids
                        for t, ids in occupancy
                        if start - 400_000_000 <= t <= stop_at
                    ]
                    return len(observed) >= 2 and not any(observed)

                samples.append(
                    {
                        "mode": row["mode"],
                        "sample": int(row["sample"]),
                        "prompt_tokens": int(row["prompt"]),
                        "tokens": args.tokens,
                        "hash": row["token_hash"],
                        "decode_clean": clean(first, end),
                        "request_clean": clean(int(row["start_ns"]), end),
                        "decode_tps": (args.tokens - 1) * 1e9 / int(row["decode_ns"]),
                        "first_ms": int(row["first_ns"]) / 1e6,
                    }
                )
                complete = all(
                    sum(r["mode"] == m and r["decode_clean"] for r in samples)
                    >= args.samples
                    for m in modes
                )
        finally:
            worker.stdin.close()
            stop.set()
            thread.join()
            try:
                worker.wait(timeout=30)
            except subprocess.TimeoutExpired:
                worker.terminate()
                worker.wait()
    summary = {}
    for mode in modes:
        rows = [r for r in samples if r["mode"] == mode and r["decode_clean"]][
            : args.samples
        ]
        summary[mode] = {
            "clean_samples": len(rows),
            "median_decode_tps": statistics.median(r["decode_tps"] for r in rows)
            if rows
            else None,
        }
    matched = len({r["hash"] for r in samples}) == 1
    return {
        "qualified": complete and matched and not errors and worker.returncode == 0,
        "device": args.device,
        "geometry": args.geometry,
        "command": command,
        "summary": summary,
        "token_hashes_match": matched,
        "samples": samples,
        "occupancy": occupancy,
        "worker_exit": worker.returncode,
        "sampling_errors": errors,
        "stop_reason": reason,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--runner", type=Path, default=Path("zig/zig-out/bin/qualify-resident-decode")
    )
    p.add_argument("--geometry", choices=("qwen4", "inkling2-mini"), required=True)
    p.add_argument("--model-dir", type=Path, required=True)
    p.add_argument("--prompt", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument(
        "--device", default="0", help="nvidia-smi device used by the native runner"
    )
    p.add_argument("--samples", type=int, default=3)
    p.add_argument("--attempts", type=int, default=6)
    p.add_argument("--tokens", type=int, default=128)
    p.add_argument("--wait-seconds", type=float, default=120)
    p.add_argument(
        "--max-seconds",
        type=float,
        default=600,
        help="time budget for releasing new requests",
    )
    args = p.parse_args()
    if not (
        0 < args.samples <= args.attempts
        and args.tokens >= 2
        and args.wait_seconds > 0
        and args.max_seconds > 0
    ):
        p.error(
            "expected 1 <= samples <= attempts, at least two tokens and a positive wait"
        )
    report = measure(args)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report["summary"]))
    return 0 if report["qualified"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
