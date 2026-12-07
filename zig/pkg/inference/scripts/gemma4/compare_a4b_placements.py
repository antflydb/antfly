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

"""Alternate public Metal generation on single hosts and distributed placements.

Pass a JSON file with common keys model_sha256, prompt, prompt_ids (expanded), max_tokens, token_ids,
and arms. Each arm specifies name, host ("local" or an SSH host), binary, model
(the GGUF), and args (additional generation arguments, including --a4b-worker
for distributed placements). For media, set media_sha256 and supply each arm's
--image or --video path in args. Configure cache warming, model export and
backend flags identically on the compared machines. The driver hashes the GGUF
and media before each launch and times the fresh process on its launching host.
Each distributed request starts new workers. The ready-to-last interval begins
after their first ready handshake. This harness measures no worker reuse.
"""

import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import statistics
import struct
import subprocess
import tempfile
import time

from benchmark_a4b_pipeline import on_host


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as source:
        for chunk in iter(lambda: source.read(8 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def measure(payload):
    arm, case = payload["arm"], payload["case"]
    args = arm["args"]
    distributed = "--a4b-worker" in args
    media = next((key for key in ("--image", "--video") if key in args), None)
    if digest(arm["model"]) != case["model_sha256"]:
        raise ValueError("model digest differs from the frozen case")
    if media:
        if digest(args[args.index(media) + 1]) != case["media_sha256"]:
            raise ValueError("media digest differs from the frozen case")
    elif case.get("media_sha256"):
        raise ValueError("missing media input")
    with tempfile.TemporaryDirectory() as root:
        timing = Path(root) / "timing.json"
        model = (
            str(Path(arm["model"]).parent)
            if media and not distributed
            else arm["model"]
        )
        command = [
            arm["binary"],
            "inference",
            "generate",
            model,
            case["prompt"],
            *args,
            "--temperature",
            "0",
            "--max-tokens",
            str(case["max_tokens"]),
            "--json-timing",
            str(timing),
        ]
        env = {
            **os.environ,
            **arm.get("env", {}),
            "ANTFLY_INFERENCE_JSON_TOKEN_IDS": "1",
        }
        env.pop("ANTFLY_INFERENCE_SERVER_URL", None)
        if payload["verify_single"] and not distributed:
            # Expanded vision IDs are available in the diagnostic request. Its
            # output and wall time are excluded from the untraced comparisons.
            diagnostic = subprocess.run(
                command,
                capture_output=True,
                env={**env, "TERMITE_GEN_STAGE_DEBUG": "1"},
            )
            if diagnostic.returncode:
                raise RuntimeError(diagnostic.stderr.decode(errors="replace")[-4096:])
            m = re.search(
                rb"kind=prompt count=(\d+) i64le_sha256=([0-9a-f]{64})",
                diagnostic.stderr,
            )
            if (
                not m
                or int(m[1]) != case["prompt_count"]
                or m[2].decode() != case["prompt_sha256_le_i64"]
            ):
                raise ValueError(
                    "single-Mac expanded prompt differs from the frozen case"
                )
        start = time.monotonic_ns()
        result = subprocess.run(command, capture_output=True, env=env)
        elapsed = (time.monotonic_ns() - start) * 1e-9
        if result.returncode:
            raise RuntimeError(result.stderr.decode(errors="replace")[-4096:])
        row = json.loads(timing.read_text())
    if row["token_ids"] != case["token_ids"]:
        raise ValueError(f"{arm['name']}: frozen native output mismatch")
    if distributed:
        if row["model_sha256"] != case["model_sha256"] or row[
            "media_sha256"
        ] != case.get("media_sha256"):
            raise ValueError("worker digests differ from the frozen case")
        if row["prompt_sha256_le_i32"] != case["prompt_sha256_le_i32"]:
            raise ValueError("worker expanded prompt differs from the frozen case")
        measurements = {
            key: row[key]
            for key in (
                "startup_seconds",
                "verify_seconds",
                "ready_to_last_token_seconds",
                "verify_through_worker_exit_seconds",
                "prefill_seconds",
                "decode_seconds",
            )
        }
        measurements["workers"] = row["workers"]
        measurements["worker_request"] = "first_request_after_ready_handshake"
    else:
        measurements = {
            "prefill_seconds": row["timing_ms"]["prefill_inner"] / 1000,
            "decode_seconds": row["timing_ms"]["decode_inner"] / 1000,
        }
    return dict(
        name=arm["name"],
        host=arm["host"],
        distributed=distributed,
        fresh_seconds=elapsed,
        output_tokens=len(row["token_ids"]),
        **measurements,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=Path)
    parser.add_argument("--pairs", type=int, default=5)
    parser.add_argument("--known-hosts")
    parser.add_argument("--output", type=Path, required=True)
    opts = parser.parse_args()
    config = json.loads(opts.case.read_text())
    arms = config.pop("arms")
    prompt_ids = config.pop("prompt_ids")
    config["prompt_count"] = len(prompt_ids)
    for bits, fmt in ((32, "<i"), (64, "<q")):
        config[f"prompt_sha256_le_i{bits}"] = hashlib.sha256(
            b"".join(struct.pack(fmt, i) for i in prompt_ids)
        ).hexdigest()
    if (
        opts.pairs <= 0
        or not config["token_ids"]
        or len({arm["name"] for arm in arms}) != len(arms)
        or {("--a4b-worker" in arm["args"]) for arm in arms} != {True, False}
    ):
        parser.error(
            "supply unique single and distributed arms, frozen IDs, and a positive pair count"
        )
    # The source sent to a remote host is self-contained and never depends on
    # the remote checkout's Python qualification tools.
    import inspect

    remote = (
        "import hashlib,json,os,re,subprocess,sys,tempfile,time\nfrom pathlib import Path\n"
        + inspect.getsource(digest)
        + "\n"
        + inspect.getsource(measure)
        + "\nprint(json.dumps(measure(json.load(sys.stdin))))"
    )
    runs = []
    with opts.output.open("x") as out:
        for rep in range(opts.pairs):
            for arm in arms if rep % 2 == 0 else reversed(arms):
                payload = {"case": config, "arm": arm, "verify_single": rep == 0}
                if arm["host"] == "local":
                    row = measure(payload)
                else:
                    proc = subprocess.run(
                        on_host(
                            arm["host"], ["python3", "-c", remote], opts.known_hosts
                        ),
                        input=json.dumps(payload),
                        text=True,
                        stdout=subprocess.PIPE,
                        check=True,
                    )
                    row = json.loads(proc.stdout)
                runs.append(dict(rep=rep, **row))
                print(json.dumps(runs[-1]), file=out, flush=True)
        medians = {
            arm["name"]: statistics.median(
                row["fresh_seconds"] for row in runs if row["name"] == arm["name"]
            )
            for arm in arms
        }
        singles = [arm["name"] for arm in arms if "--a4b-worker" not in arm["args"]]
        fastest = min(singles, key=medians.get)
        print(
            json.dumps(
                {
                    "median_fresh_seconds": medians,
                    "fastest_single": fastest,
                    "speedup_vs_fastest_single": {
                        k: medians[fastest] / v for k, v in medians.items()
                    },
                }
            ),
            file=out,
        )


if __name__ == "__main__":
    main()
