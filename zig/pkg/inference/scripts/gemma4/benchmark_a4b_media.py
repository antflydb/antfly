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

# Resident GB10 configuration used by the paired 24-second video comparison.
LONG_VIDEO_PROMPT_SHA256 = (
    "706c15898ef02c2764a517170660ac5a759fe3f575274f474efff10fe0f7fdc3"
)
LONG_VIDEO_CUDA_ENV = {
    "ANTFLY_INFERENCE_CUDA_CAPTURE_FORCE_KV_CAPACITY": "2560",
    "ANTFLY_INFERENCE_CUDA_CAPTURE_DEVICE_SCALARS": "1",
    "ANTFLY_INFERENCE_CUDA_CAPTURE_PERSISTENT_REPLAY": "1",
    "ANTFLY_INFERENCE_CUDA_CAPTURE_UPDATE_EXEC": "1",
    "ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY": "required",
    "ANTFLY_INFERENCE_CUDA_TEMP_ARENA_AUTOPLAN": "1",
    "ANTFLY_INFERENCE_CUDA_GENERATED_ATTENTION_SCORE_PREWORK": "1",
    "ANTFLY_INFERENCE_CUDA_TURBOQUANT_SPLIT_ATTENTION": "0",
    "ANTFLY_INFERENCE_CUDA_TURBOQUANT_SPLIT_ATTENTION_CHUNK": "32",
    "ANTFLY_INFERENCE_CUDA_F16_GQA16_WARP_SPLIT": "1",
    "ANTFLY_INFERENCE_CUDA_Q4_0_CUBLAS_PREFILL": "1",
    "ANTFLY_INFERENCE_CUDA_Q4_0_CUBLAS_PREFILL_MIN_ROWS": "256",
    "ANTFLY_INFERENCE_CUDA_Q4_0_WEIGHTS_BF16_PREFILL": "0",
    "ANTFLY_INFERENCE_CUDA_BF16_MIRROR_MIN_ROWS_DIAGNOSTIC": "256",
    "ANTFLY_INFERENCE_CUDA_Q16_FLASH_PREFILL": "both",
    "ANTFLY_INFERENCE_CUDA_VIDEO_BATCH_FOUR": "1",
}


import sys as _sys
from pathlib import Path as _Path

_sys.path.insert(0, str(_Path(__file__).resolve().parent))
import a4b_env  # noqa: E402


def token_digest(ids):
    return hashlib.sha256(
        b"".join(struct.pack("<q", token) for token in ids)
    ).hexdigest()


def token_lines(log):
    # llama.cpp emits timestamps, severity and message as separate writes.
    # Token IDs can land between any of them, including before a newline.
    # A diagnostic can start in the middle of a space-separated token list.
    # Preserve the IDs before its timestamp as a separate token line.
    log = re.sub(
        r"(?m)^((?:[0-9]+ +)+)(?=[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+ [DIWE] )",
        r"\1\n",
        log,
    )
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


def llama_timestamp_us(log, event):
    match = re.search(r"(\d+)\.(\d+)\.(\d+)\.(\d+) I qualify " + event, log)
    if match:
        minutes, seconds, millis, micros = map(int, match.groups())
        return ((60 * minutes + seconds) * 1000 + millis) * 1000 + micros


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
    batch_ms = [
        int(value) for value in re.findall(r"mtmd batch encoding done in (\d+) ms", log)
    ]
    if batch_ms:
        stage_timings["vision_encode_batches"] = len(batch_ms)
        stage_timings["vision_encode_batch_total_ms"] = sum(batch_ms)
    if language := re.search(r"qualify language_sync_us=(\d+)", log):
        stage_timings["language_sync_us"] = int(language[1])
    first_chunk = llama_timestamp_us(log, "chunk=0 ")
    expanded_at = llama_timestamp_us(log, "expanded_positions=")
    if first_chunk is not None and expanded_at is not None:
        stage_timings["vision_prefill_us"] = expanded_at - first_chunk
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
    long_video = getattr(args, "gb10_24_frame_video", False) or getattr(
        args, "metal_24_frame_video", False
    )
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
            "2560" if long_video else "4096",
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
    budget = []
    if long_video:
        budget = [
            "--kv-budget-mb",
            "5120",
            "--a4b-kv-budget-mb",
            "2048",
            "--host-budget-mb",
            "16384",
            "--scratch-budget-mb",
            "16384",
            "--prefill-chunk-size",
            str(getattr(args, "prefill_chunk_size", None) or 2048),
            "--a4b-scratch-reserve-mb",
            "512",
        ]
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
        *budget,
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


def verify_long_video_input(args, env):
    prefix = args.output / "native-video-input"
    cmd = command(args, "antfly", "video", 1, prefix.with_suffix(".json"))
    log = prefix.with_suffix(".log")
    with log.open("w") as target:
        cmd, stage_env = a4b_env.split(cmd, {**env, "ANTFLY_GEN_STAGE_DEBUG": "1"})
        subprocess.run(
            cmd,
            stdout=target,
            stderr=subprocess.STDOUT,
            env=stage_env,
            check=True,
        )
    trace = log.read_text()
    prompt = re.search(
        r"native_work_ids: .*?kind=prompt count=(\d+) i64le_sha256=([a-f0-9]{64})",
        trace,
    )
    frames = re.search(
        r"visual prefill expanded_tokens=(\d+) .*?timestamps_us=\{([^}]+)\}", trace
    )
    if (
        not prompt
        or prompt[2] != args.video_prompt_sha256
        or not frames
        or frames[1] != prompt[1]
        or [int(x) for x in frames[2].split(",")] != [i * 1_000_000 for i in range(24)]
    ):
        raise ValueError(
            f"{log}: native expanded prompt or sampled timestamps differ from the 24-frame fixture"
        )
    return {"prompt_positions": int(prompt[1]), "prompt_sha256": prompt[2]}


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
        cmd, env = a4b_env.split(cmd, env)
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
    for key in ("antfly", "llama", "decoder", "projector", "video", "output"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--image", type=Path)
    parser.add_argument(
        "--reuse-video-batches",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Enable or disable exact native video projection reuse (default: use the backend environment)",
    )
    long_video_modes = parser.add_mutually_exclusive_group()
    long_video_modes.add_argument(
        "--gb10-24-frame-video",
        action="store_true",
        help="Run only the 24-frame resident CUDA fixture, with a 2560-position KV cache and four-frame projection",
    )
    parser.add_argument(
        "--gb10-bf16-video",
        action="store_true",
        help="Use BF16 prefill mirrors, Q16 flash and 896-row chunks on the resident GB10 video fixture",
    )
    long_video_modes.add_argument(
        "--metal-24-frame-video",
        action="store_true",
        help="Compare resident Metal on a 24-frame video and verify the expanded decoder input",
    )
    parser.add_argument("--backend", choices=("cuda", "metal"), required=True)
    parser.add_argument(
        "--split-decode",
        action="store_true",
        help="Use warp-split F16 decode attention for the GB10 24-frame fixture",
    )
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
    parser.add_argument(
        "--prefill-chunk-size",
        type=int,
        help="Native prefill chunk size for the 24-frame comparison (default: 896 with --gb10-bf16-video, otherwise 2048)",
    )
    parser.add_argument("--backend-mb", type=int)
    parser.add_argument("--combined-mb", type=int)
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
    if args.gb10_bf16_video:
        if not args.gb10_24_frame_video:
            parser.error("--gb10-bf16-video requires --gb10-24-frame-video")
        if args.prefill_chunk_size is None:
            args.prefill_chunk_size = 896
        args.split_decode = True
    if args.split_decode and not args.gb10_24_frame_video:
        parser.error("--split-decode requires --gb10-24-frame-video")
    long_video = args.gb10_24_frame_video or args.metal_24_frame_video
    if args.prefill_chunk_size is not None and (
        not long_video or args.prefill_chunk_size < 1
    ):
        parser.error(
            "--prefill-chunk-size requires a 24-frame fixture and a positive count"
        )
    if args.backend_mb is None:
        args.backend_mb = 57344 if args.gb10_24_frame_video else 20480
    if args.combined_mb is None:
        args.combined_mb = 92160 if args.gb10_24_frame_video else 40960
    if long_video:
        expected_backend = "cuda" if args.gb10_24_frame_video else "metal"
        if (
            args.backend != expected_backend
            or args.residency != "resident"
            or args.first_visible_token
        ):
            parser.error(
                f"the selected 24-frame fixture requires resident {expected_backend} with ordinary timing"
            )
        if not args.video_prompt and not args.video_prompt_sha256:
            args.video_prompt_sha256 = LONG_VIDEO_PROMPT_SHA256
    elif not args.image:
        parser.error("--image is required for the image and video fixture suite")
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
    native_env = {**env, **LONG_VIDEO_CUDA_ENV} if args.gb10_24_frame_video else env
    if args.gb10_bf16_video:
        profile = Path(__file__).with_name("gemma4_a4b_qat_gb10_video24.env")
        for line in profile.read_text().splitlines():
            if line.startswith("export "):
                key, value = line.removeprefix("export ").split("=", 1)
                native_env[key] = value
    if args.split_decode:
        native_env.update(
            ANTFLY_INFERENCE_CUDA_GENERATED_ATTENTION_SCORE_PREWORK="0",
            ANTFLY_INFERENCE_CUDA_TURBOQUANT_SPLIT_ATTENTION="1",
        )
    reuse_setting = {
        "cuda": "ANTFLY_INFERENCE_CUDA_VIDEO_REUSE_BATCH",
        "metal": "ANTFLY_INFERENCE_METAL_VIDEO_REUSE_BATCHES",
    }[args.backend]
    if args.reuse_video_batches is not None:
        native_env = {**native_env, reuse_setting: str(int(args.reuse_video_batches))}
    # Identical expanded ID layouts can describe videos with different pixels.
    video_digest = hashlib.sha256()
    with args.video.open("rb") as video:
        while chunk := video.read(1 << 20):
            video_digest.update(chunk)
    video_sha256 = video_digest.hexdigest()
    path = args.output / "runs.jsonl"
    completed = {}
    if args.resume:
        for line in path.read_text().splitlines():
            record = json.loads(line)
            if (
                record["engine"] == "antfly"
                and record["case"].startswith("video-")
                and record.get("bf16_video_profile", False) != args.gb10_bf16_video
            ):
                raise ValueError(
                    f"{record['case']} resumed with a different video weight profile"
                )
            if record["case"] in completed:
                raise ValueError(f"duplicate receipt for {record['case']}")
            completed[record["case"]] = record
    with path.open("a" if args.resume else "x") as records:
        native_input = verify_long_video_input(args, native_env) if long_video else {}
        for n in dict.fromkeys(args.output_tokens):
            for rep in range(args.rounds):
                for kind in ("video",) if long_video else FIXTURES:
                    for engine in (
                        ("antfly", "llama") if rep % 2 == 0 else ("llama", "antfly")
                    ):
                        case = f"{kind}-{n}-{rep}-{engine}"
                        timing = args.output / (case + ".json")
                        cmd = command(args, engine, kind, n, timing)
                        process_env = native_env if engine == "antfly" else env
                        video_settings = {}
                        if kind == "video":
                            video_settings["video_sha256"] = video_sha256
                            if engine == "antfly":
                                if args.gb10_24_frame_video:
                                    video_settings["split_decode"] = args.split_decode
                                    video_settings["bf16_video_profile"] = (
                                        args.gb10_bf16_video
                                    )
                                video_settings["video_reuse_setting"] = native_env.get(
                                    reuse_setting
                                )
                        if args.first_visible_token and engine == "antfly":
                            cmd.append("--stream")
                        if case in completed:
                            record = completed[case]
                            if record.get("split_decode", False) != video_settings.get(
                                "split_decode", False
                            ):
                                raise ValueError(
                                    f"{case} resumed with different decode attention"
                                )
                            if kind == "video" and (
                                record.get("video_sha256", video_sha256) != video_sha256
                                or record.get("video_reuse_setting")
                                != video_settings.get("video_reuse_setting")
                            ):
                                raise ValueError(
                                    f"{case} resume video or projection reuse differs from its receipt"
                                )
                            if (
                                (engine == "llama" or long_video)
                                and kind == "video"
                                and record.get("prompt_sha256")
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
                                cmd, logfile, diagnostic, process_env, kind
                            )
                        else:
                            with logfile.open("w") as out, diagnostic.open("w") as err:
                                start = time.monotonic()
                                cmd, process_env = a4b_env.split(cmd, process_env)
                                run = subprocess.run(
                                    cmd,
                                    stdout=out,
                                    stderr=err if engine == "llama" else out,
                                    env=process_env,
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
                            if args.split_decode:
                                counts = data["cuda_generate"]
                                launches = counts["launch_attention_gqa_decode"]
                                if (
                                    not launches
                                    or counts["launch_attention_gqa_decode_fast"]
                                    != launches
                                    or counts[
                                        "launch_attention_gqa_decode_score_prework"
                                    ]
                                ):
                                    raise ValueError(
                                        f"{case} missed the requested CUDA decode path"
                                    )
                            metrics = dict(
                                **native_input,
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
                            **video_settings,
                            **metrics,
                            **visibility,
                        )
                        print(json.dumps(row), file=records, flush=True)
                        print(case, round(elapsed, 3), flush=True)


if __name__ == "__main__":
    main()
