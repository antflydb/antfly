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

"""Compare one pre-rendered text prompt, using the same token history on a single idle GB10."""

import argparse
import json
import os
import re
import statistics
import struct
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from run import BUILD, MAX_CONTEXT, SOURCE


def clients():
    raw = subprocess.check_output(
        [
            "nvidia-smi",
            "--query-compute-apps=pid,process_name",
            "--format=csv,noheader",
        ],
        text=True,
    )
    return {
        int(line.split(",", 1)[0]): line.split(",", 1)[1].strip()
        for line in raw.splitlines()
        if line.strip()
    }


def measure(cmd, cwd, env, output):
    if clients():
        raise RuntimeError("Another compute process is using the benchmark GPU.")
    with output.open("w") as log:
        child = subprocess.Popen(
            cmd,
            cwd=cwd,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        samples = []
        errors = []

        def observe():
            try:
                while child.poll() is None:
                    samples.append(
                        (
                            time.monotonic(),
                            {p: n for p, n in clients().items() if p != child.pid},
                        )
                    )
                    time.sleep(0.12)
            except (OSError, subprocess.SubprocessError, ValueError) as exc:
                errors.append(exc)

        monitor = threading.Thread(target=observe)
        monitor.start()
        rows = []
        for line in child.stdout:
            finish = time.monotonic()
            log.write(line)
            f = line.rsplit(maxsplit=7)
            if (
                len(f) == 8
                and re.fullmatch(r"\d+", f[1])
                and Path(f[0]).name in ("stock", "native.ids", "greedy.ids")
            ):
                pp, tg = map(float, f[4:6])
                rows.append(
                    {
                        "trial": int(f[1]),
                        "prompt_tokens": int(f[2]),
                        "decode_steps": int(f[3]),
                        "prefill_seconds": pp,
                        "decode_seconds": tg,
                        "start": finish - pp - tg,
                        "end": finish,
                    }
                )
        rc = child.wait()
        monitor.join()
    if rc:
        raise subprocess.CalledProcessError(rc, cmd)
    if errors:
        raise errors[0]
    for row in rows:
        row["overlap"] = sorted(
            {
                n
                for t, procs in samples
                if row["start"] - 0.35 <= t <= row["end"] + 0.35
                for n in procs.values()
            }
        )
    output.with_suffix(".json").write_text(json.dumps(rows, indent=2))
    clean = [r for r in rows if r["trial"] and not r["overlap"]]
    if len(clean) < 5:
        raise RuntimeError(f"Only {len(clean)} uncontended warm trials in {output}.")
    return {
        "clean_trials": len(clean),
        "prefill_tokens_s": statistics.median(
            r["prompt_tokens"] / r["prefill_seconds"] for r in clean
        ),
        "decode_tokens_s": statistics.median(
            r["decode_steps"] / r["decode_seconds"] for r in clean
        ),
        "total_ms": 1000
        * statistics.median(r["prefill_seconds"] + r["decode_seconds"] for r in clean),
    }


def retrieval_prompt(tokenizer, target):
    """Build an exactly sized rendered text fixture with an early retrieval key."""
    key = {1000: "ORCHID", 2000: "COBALT"}[target]
    prefix = (
        "<|im_start|>system\nReasoning effort is set to off.<|im_end|>\n"
        "<|im_start|>user\nThe original dispatch code is " + key + ".\n"
    )
    suffix = (
        "\nStart your answer with the original dispatch code, then write a paragraph "
        "summarizing the work at the stations.<|im_end|>\n<|im_start|>assistant\n<think></think>"
    )
    stations = ("Alder", "Birch", "Cedar", "Elm", "Maple", "Oak", "Pine")
    reports = (
        "inspected the platform lights",
        "repaired a broken signal",
        "checked radio reception",
        "moved the spare batteries",
        "cleaned the engine filters",
        "updated the timetable",
        "recorded the water level",
        "tested the emergency brakes",
        "replaced a cracked window",
    )
    index = 0
    while True:
        line = f"Shift {index + 1} at {stations[index % len(stations)]} station: the crew {reports[index % len(reports)]}.\n"
        if (
            len(tokenizer.encode(prefix + line + suffix, add_special_tokens=False).ids)
            > target
        ):
            break
        prefix += line
        index += 1
    # The trailing newline can merge with its neighbors; check the rendered IDs.
    for count in range(32):
        text = prefix + " tally" * count + suffix
        if len(tokenizer.encode(text, add_special_tokens=False).ids) == target:
            return text
    raise ValueError("Fixture length differs with this tokenizer")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("model", "tokenizer", "llama-source", "llama-libs"):
        parser.add_argument("--" + flag, type=Path, required=True)
    prompts = parser.add_mutually_exclusive_group(required=True)
    prompts.add_argument("--rendered-prompt", type=Path)
    prompts.add_argument(
        "--prompt-tokens",
        type=int,
        choices=(1000, 2000),
        help="generate a reproducible retrieval prompt",
    )
    parser.add_argument("--decode-steps", type=int, default=16)
    parser.add_argument(
        "--llama-ubatch",
        type=int,
        help="override the llama.cpp physical microbatch size (default uses the release setting)",
    )
    args = parser.parse_args()
    if args.llama_ubatch is not None and not 1 <= args.llama_ubatch <= MAX_CONTEXT:
        parser.error(f"--llama-ubatch must be between 1 and {MAX_CONTEXT}")
    if not 1 <= args.decode_steps <= 96:
        parser.error("decode steps must be between 1 and 96")
    from tokenizers import Tokenizer

    tokenizer = Tokenizer.from_file(str(args.tokenizer))
    text = (
        retrieval_prompt(tokenizer, args.prompt_tokens)
        if args.prompt_tokens
        else args.rendered_prompt.read_text()
    )
    ids = tokenizer.encode(text, add_special_tokens=False).ids
    if not ids or len(ids) + args.decode_steps > MAX_CONTEXT:
        parser.error(f"prompt tokens and decode steps must fit {MAX_CONTEXT} positions")
    out = Path(tempfile.mkdtemp(prefix="comparison-", dir=BUILD))
    prompt = out / "prompt.txt"
    prompt.write_text(text)
    print(out, flush=True)
    model, src, libs = (
        p.resolve() for p in (args.model, args.llama_source, args.llama_libs)
    )
    baseline = out / "stock-run"
    subprocess.run(
        [
            "c++",
            "-O3",
            SOURCE / "stock-run.cpp",
            "-I" + str(src / "include"),
            "-I" + str(src / "ggml/include"),
            "-L" + str(libs),
            "-Wl,-rpath," + str(libs),
            "-l:libllama.so.1",
            "-l:libggml.so.1",
            "-l:libggml-base.so.1",
            "-o",
            baseline,
        ],
        check=True,
    )
    env = os.environ.copy()
    env["LD_LIBRARY_PATH"] = str(libs) + (
        ":" + env["LD_LIBRARY_PATH"] if env.get("LD_LIBRARY_PATH") else ""
    )
    steps = str(args.decode_steps)
    ubatch = ["--ubatch", str(args.llama_ubatch)] if args.llama_ubatch else []
    stock = measure(
        [baseline, model, *ubatch, prompt, "stock", steps], out, env, out / "stock.log"
    )
    packed = struct.pack(f"<{len(ids)}I", *ids)
    if (out / "stock.input").read_bytes() != packed:
        raise RuntimeError("Prompt tokenizers disagree")
    (out / "input.ids").write_bytes(packed)

    def native(mode, filename):
        cmd = [
            BUILD / "native-decoder",
            model,
            out / "input.ids",
            mode,
            steps,
            out / "stock.output" if mode == "matched" else "-",
            out / filename,
        ]
        return measure(cmd, BUILD, os.environ, out / (mode + ".log"))

    fixed = native("matched", "native.ids")
    free = native("greedy", "greedy.ids")
    stock_ids = struct.unpack(
        f"<{args.decode_steps + 1}I", (out / "stock.output").read_bytes()
    )
    pred = struct.unpack(
        f"<{args.decode_steps + 1}I", (out / "native.ids").read_bytes()
    )
    result = {
        "prompt_tokens": len(ids),
        "llama_ubatch_override": args.llama_ubatch,
        "decode_steps": args.decode_steps,
        "stock": stock,
        "native_same_history": fixed,
        "native_greedy": free,
        "matched_history_top1": sum(a == b for a, b in zip(stock_ids, pred)),
        "positions": len(pred),
    }
    if args.prompt_tokens:
        key = {1000: "ORCHID", 2000: "COBALT"}[args.prompt_tokens]
        greedy_ids = struct.unpack(
            f"<{args.decode_steps + 1}I", (out / "greedy.ids").read_bytes()
        )
        result["expected_code"] = key
        # Short decode runs may end partway through the multi-token code.
        if args.decode_steps >= 4:
            for engine, output_ids in (
                ("stock", stock_ids),
                ("native_greedy", greedy_ids),
            ):
                answer = tokenizer.decode(output_ids, skip_special_tokens=True).lstrip()
                result[engine]["completion"] = answer
                if not re.match(rf"{key}\b", answer):
                    raise RuntimeError(
                        f"{engine} missed the retrieval code {key}: {answer!r}"
                    )
    (out / "summary.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
