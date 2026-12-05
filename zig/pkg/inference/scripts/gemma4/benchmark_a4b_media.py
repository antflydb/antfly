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

"""Compare native A4B and the pinned, instrumented llama.cpp multimodal CLI."""

import argparse
import bisect
import hashlib
import json
import os
from pathlib import Path
import re
import selectors
import shutil
import struct
import subprocess
import time

TEMPLATE = """{%- for m in messages -%}
{{ '<|turn>' + m.role + '\\n' + m.content + '<turn|>\\n' }}
{%- endfor -%}
{%- if add_generation_prompt -%}
{{ '<|turn>model\\n<|channel>thought\\n<channel|>' }}
{%- endif -%}
"""
FIXTURES = {
    "image": (
        "Read the invoice and give its invoice number.",
        260,
        "3fa067d8264846d66f8b145023afafb40e47f88e022fdb9816664ba9498cf365",
    ),
    "video": (
        "Describe what happens in this video.",
        70,
        "e7ce2e683b824273b16958fc6e732cae7f994cb82b8cefafeddbdc3fbaeb3a75",
    ),
}


def token_digest(ids):
    return hashlib.sha256(
        b"".join(struct.pack("<q", token) for token in ids)
    ).hexdigest()


def token_lines(log):
    # llama.cpp emits timestamps, severity and message as separate writes.
    # Token IDs can land between any of them, including before a newline.
    log = re.sub(r"\b\d+\.\d+\.\d+\.\d+ ", "", log)
    log = re.sub(r"\b[IWE] ", "", log)
    log = re.sub(
        r"(?:qualify chunk=|qualify sampled=|qualify prompt_us=|qualify language_sync_us=|mtmd batch encoding done|encoding mtmd batch)[^\n]*",
        "",
        log,
    )
    return [
        int(token)
        for line in log.splitlines()
        if re.fullmatch(r"[0-9 ]+", line)
        for token in line.split()
    ]


def llama_receipt(log, modality, expected_prompt_sha256=None):
    header = log.split("qualify expanded_positions", 1)[0]
    ids = token_lines(header)
    expanded = []
    for kind, count in re.findall(r"qualify chunk=\d+ type=(\d+) tokens=(\d+)", log):
        size = int(count)
        if kind == "0":
            expanded.extend(ids[:size])
            del ids[:size]
        elif kind == "1":
            expanded.extend([258880] * size)
        else:
            raise ValueError(f"unexpected chunk type {kind}")
    digest = token_digest(expanded)
    if ids or digest != (expected_prompt_sha256 or FIXTURES[modality][2]):
        raise ValueError(
            f"{modality} decoder input mismatch ({len(expanded)} positions, {digest})"
        )
    sampled = re.search(
        r"qualify sampled=(\d+) first_sample_us=(\d+) decode_us=(\d+)", log
    )
    if sampled is None:
        raise ValueError("missing llama.cpp timing instrumentation")
    generation = log.split("qualify expanded_positions", 1)[1]
    generated = token_lines(generation)
    if len(generated) != int(sampled[1]):
        raise ValueError("llama.cpp sampled count disagrees with generated token IDs")
    stages = re.search(
        r"qualify prompt_us=(\d+) vision_us=(\d+) prompt_eval_ms=([\d.]+) prompt_eval_tokens=(\d+)",
        log,
    )
    stage_timings = {}
    if stages:
        stage_timings = dict(
            prompt_to_sample_us=int(stages[1]),
            vision_encode_us=int(stages[2]),
            prompt_eval_ms=float(stages[3]),
            prompt_eval_tokens=int(stages[4]),
        )
    if language := re.search(r"qualify language_sync_us=(\d+)", log):
        stage_timings["language_sync_us"] = int(language[1])
    return dict(
        tokens=len(generated),
        first_token_id=generated[0] if generated else None,
        output_sha256=token_digest(generated),
        prompt_positions=len(expanded),
        prompt_sha256=digest,
        first_sample_us=int(sampled[2]),
        decode_us=int(sampled[3]),
        **stage_timings,
    )


def command(args, engine, kind, n, timing):
    prompt, limit, _ = FIXTURES[kind]
    if kind == "video" and getattr(args, "video_prompt", None) is not None:
        prompt = args.video_prompt
    media = [f"--{kind}", str(getattr(args, kind))]
    if engine == "llama":
        if args.llama_gpu_layers is not None:
            placement = ["--fit", "off", "-ngl", str(args.llama_gpu_layers)]
        elif args.residency == "streamed":
            placement = ["--fit", "on"]
        else:
            placement = ["-ngl", "999"]
        return [
            str(args.llama),
            "-m",
            str(args.decoder),
            "--mmproj",
            str(args.projector),
            *media,
            "-p",
            (" " if kind == "video" else "") + prompt,
            "--temp",
            "0",
            "--ignore-eos",
            "--seed",
            "1",
            "-n",
            str(n),
            "--jinja",
            "--chat-template",
            TEMPLATE,
            "--video-fps",
            "1",
            "--image-min-tokens",
            str(limit),
            "--image-max-tokens",
            str(limit),
            "-c",
            "4096",
            "-b",
            "2048",
            "-ub",
            "2048",
            *placement,
            "-fa",
            "on",
            "-ctk",
            "f16",
            "-ctv",
            "f16",
            "--perf",
        ]
    mode = (
        ["--mode", "compiled", "--compiled-target", "whole-model"]
        if args.backend == "metal"
        else ["--mode", "eager"]
    )
    entrypoint = getattr(args, "antfly_entrypoint", "auto")
    public = entrypoint == "public" or (
        entrypoint == "auto" and args.antfly.name == "antfly"
    )
    return [
        str(args.antfly),
        *(["inference"] if public else []),
        "generate",
        str(args.decoder.parent),
        prompt,
        "--backend",
        args.backend,
        *mode,
        *media,
        "--disable-thinking",
        "--a4b-residency-mode",
        args.residency,
        "--a4b-memory-budget-mb",
        str(args.memory_mb),
        "--backend-budget-mb",
        str(args.backend_mb),
        "--combined-budget-mb",
        str(args.combined_mb),
        "--temperature",
        "0",
        "--max-tokens",
        str(n),
        "--ignore-eos",
        "--cache-dtype",
        "f16",
        "--print-token-ids",
        "--print-token-count",
        "--print-timing",
        "--json-timing",
        str(timing),
    ]


def warm_model_files(args):
    buffer = bytearray(8 * 1024 * 1024)
    for path in (args.decoder, args.projector):
        with path.open("rb", buffering=0) as source:
            while source.readinto(buffer):
                pass


def run_visible(cmd, logfile, diagnostic, env, kind):
    # These frozen prompts both start with token 818, rendered as "The".
    # Measure at the receiving pipe so buffering and model startup are included.
    ends = [[], []]
    with (
        selectors.DefaultSelector() as poller,
        logfile.open("wb") as out,
        diagnostic.open("wb") as err,
    ):
        files = [out, err]
        start = time.monotonic_ns()
        with subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, bufsize=0
        ) as proc:
            for channel, pipe in enumerate((proc.stdout, proc.stderr)):
                poller.register(pipe, selectors.EVENT_READ, channel)
            while poller.get_map():
                for key, _ in poller.select():
                    data = os.read(key.fd, 65536)
                    at = time.monotonic_ns() - start
                    if data:
                        file = files[key.data]
                        file.write(data)
                        ends[key.data].append((file.tell(), at))
                    else:
                        poller.unregister(key.fileobj)
                        key.fileobj.close()
            status = proc.wait()
            elapsed = (time.monotonic_ns() - start) / 1e9
    if status:
        raise subprocess.CalledProcessError(status, cmd)

    # A Metal diagnostic is sometimes emitted immediately after the first
    # token. Its newline and the next generated word can arrive much later.
    next_word = b"invoice" if kind == "image" else b"video"
    diagnostic_start = rb"metal_[a-z]|\+\d{4}-\d{2}-\d{2}T[0-9:]+Z (?:info|warn|err) "
    pattern = (
        rb"(?m)^The(?= " + next_word + rb"|(?P<diagnostic>" + diagnostic_start + rb"))"
    )
    matches = []
    for channel, path in enumerate((logfile, diagnostic)):
        match = re.search(pattern, path.read_bytes())
        if match:
            index = bisect.bisect_left(ends[channel], (match.end(), 0))
            end, received = ends[channel][index]
            matches.append(
                dict(
                    first_visible_s=received / 1e9,
                    first_visible_stream=("stdout", "stderr")[channel],
                    answer_bytes_in_first_read=(
                        len(match.group())
                        if match.group("diagnostic")
                        else end - match.start()
                    ),
                )
            )
    if len(matches) != 1:
        raise ValueError(
            f"{kind} first visible token could not be located on a unique stream"
        )
    return elapsed, matches[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("antfly", "llama", "decoder", "projector", "image", "video", "output"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--backend", choices=("cuda", "metal"), required=True)
    parser.add_argument(
        "--antfly-entrypoint",
        choices=("auto", "public", "standalone"),
        default="auto",
        help="Auto uses 'inference generate' for antfly and 'generate' for standalone binaries",
    )
    parser.add_argument("--video-prompt", help="Video question to run on both engines")
    parser.add_argument(
        "--video-prompt-sha256",
        help="Expected little-endian int64 ID digest from the native expanded video prompt",
    )
    parser.add_argument(
        "--residency", choices=("resident", "streamed"), default="resident"
    )
    parser.add_argument("--memory-mb", type=int, required=True)
    parser.add_argument("--backend-mb", type=int, default=20480)
    parser.add_argument("--combined-mb", type=int, default=40960)
    parser.add_argument(
        "--llama-gpu-layers",
        type=int,
        help="Explicit llama.cpp layer offload when automatic fit fails",
    )
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument(
        "--output-tokens",
        nargs="+",
        type=int,
        choices=(16, 128, 512),
        default=(16, 128, 512),
        help="Output lengths to compare, in launch order (default: 16 128 512)",
    )
    parser.add_argument(
        "--warm-files",
        action="store_true",
        help="Read the decoder and projector before each timed process launch",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Reuse completed launches with matching commands and settings",
    )
    parser.add_argument(
        "--first-visible-token",
        action="store_true",
        help="Stream the native answer and time delivery of the first rendered token on either pipe",
    )
    args = parser.parse_args()
    if args.video_prompt is not None:
        if not args.video_prompt.strip() or not args.video_prompt_sha256:
            parser.error(
                "--video-prompt needs a question and its expanded --video-prompt-sha256"
            )
        if args.first_visible_token:
            parser.error("--first-visible-token requires the frozen first-word fixture")
    if args.video_prompt_sha256 and not re.fullmatch(
        r"[0-9a-f]{64}", args.video_prompt_sha256
    ):
        parser.error("--video-prompt-sha256 requires 64 lowercase hexadecimal digits")
    if args.llama_gpu_layers is not None and args.llama_gpu_layers < 0:
        parser.error("--llama-gpu-layers must be nonnegative")
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    for executable in ("ffprobe", "ffmpeg"):
        if shutil.which(executable) is None:
            parser.error(f"{executable} must be in PATH for llama.cpp video decoding")
    args.output.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, ANTFLY_INFERENCE_JSON_TOKEN_IDS="1")
    path = args.output / "runs.jsonl"
    completed = {}
    if args.resume:
        for line in path.read_text().splitlines():
            record = json.loads(line)
            if record["case"] in completed:
                raise ValueError(f"duplicate receipt for {record['case']}")
            completed[record["case"]] = record
    with path.open("a" if args.resume else "x") as records:
        for n in dict.fromkeys(args.output_tokens):
            for rep in range(args.rounds):
                for kind in FIXTURES:
                    for engine in (
                        ("antfly", "llama") if rep % 2 == 0 else ("llama", "antfly")
                    ):
                        case = f"{kind}-{n}-{rep}-{engine}"
                        timing = args.output / (case + ".json")
                        cmd = command(args, engine, kind, n, timing)
                        if args.first_visible_token and engine == "antfly":
                            cmd.append("--stream")
                        if case in completed:
                            record = completed[case]
                            if (
                                engine == "llama"
                                and kind == "video"
                                and record["prompt_sha256"]
                                != (args.video_prompt_sha256 or FIXTURES[kind][2])
                            ):
                                raise ValueError(
                                    f"{case} resume prompt digest differs from its receipt"
                                )
                            if (
                                ("first_visible_s" in record)
                                != args.first_visible_token
                                or record["cmd"] != cmd
                                or record["warm_files"] != args.warm_files
                                or record["tokens"] != n
                            ):
                                raise ValueError(
                                    f"{case} resume settings disagree with its receipt"
                                )
                            continue
                        logfile = args.output / (case + ".log")
                        if args.warm_files:
                            warm_model_files(args)
                        # Keep sampled IDs on stderr separate from rendered text.
                        # llama.cpp flushes its logging thread independently.
                        diagnostic = args.output / (case + ".stderr")
                        visibility = {}
                        if args.first_visible_token:
                            elapsed, visibility = run_visible(
                                cmd, logfile, diagnostic, env, kind
                            )
                        else:
                            with logfile.open("w") as out, diagnostic.open("w") as err:
                                start = time.monotonic()
                                run = subprocess.run(
                                    cmd,
                                    stdout=out,
                                    stderr=err if engine == "llama" else out,
                                    env=env,
                                )
                                elapsed = time.monotonic() - start
                            run.check_returncode()
                        log = logfile.read_text(errors="replace")
                        if engine == "llama":
                            metrics = llama_receipt(
                                diagnostic.read_text(errors="replace"),
                                kind,
                                args.video_prompt_sha256 if kind == "video" else None,
                            )
                        else:
                            data = json.loads(timing.read_text())
                            metrics = dict(
                                tokens=len(data["token_ids"]),
                                first_token_id=next(iter(data["token_ids"]), None),
                                timing_ms=data["timing_ms"],
                                output_sha256=token_digest(data["token_ids"]),
                            )
                        if visibility:
                            if metrics["first_token_id"] != 818:
                                raise ValueError(
                                    f"{case} first rendered word disagrees with generated token"
                                )
                            if visibility["first_visible_stream"] == "stderr":
                                log = diagnostic.read_text(errors="replace")
                        if metrics["tokens"] != n or (
                            kind == "image" and "12345" not in log
                        ):
                            raise ValueError(
                                f"{case} failed output length or invoice check"
                            )
                        row = dict(
                            case=case,
                            engine=engine,
                            backend=args.backend,
                            wall_s=elapsed,
                            warm_files=args.warm_files,
                            cmd=cmd,
                            **metrics,
                            **visibility,
                        )
                        print(json.dumps(row), file=records, flush=True)
                        print(case, round(elapsed, 3), flush=True)


if __name__ == "__main__":
    main()
