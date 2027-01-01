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

"""Time one greedy A4B request through contiguous Metal stages over SSH stdio."""

import argparse
import asyncio
import json
import math
from pathlib import Path
import re
import shlex
import shutil
import socket
import struct
import subprocess
import sys
import time
import tempfile
import zipfile


def on_host(host, command, known_hosts=None):
    if host == "local":
        return command
    verify = (
        ["-o", "StrictHostKeyChecking=yes", "-o", f"UserKnownHostsFile={known_hosts}"]
        if known_hosts
        else []
    )
    return [
        "ssh",
        "-T",
        "-o",
        "BatchMode=yes",
        *verify,
        "--",
        host,
        shlex.join(command),
    ]


async def file_digests(host, paths, known_hosts=None):
    proc = await asyncio.create_subprocess_exec(
        *on_host(
            host,
            ["/usr/bin/openssl", "dgst", "-sha256", "-binary", *paths],
            known_hosts,
        ),
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        output, _ = await proc.communicate()
        if proc.returncode or len(output) != 32 * len(paths):
            raise ValueError(f"could not hash {paths} on {host}")
        return [output[i : i + 32].hex() for i in range(0, len(output), 32)]
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def send(proc, data, counts=None):
    if counts is not None:
        start = time.monotonic_ns()
    proc.stdin.write(data)
    await proc.stdin.drain()
    if counts is not None:
        counts["coordinator_send_ns"] += time.monotonic_ns() - start


async def read_stage_headers(workers):
    readers = [asyncio.create_task(worker.stdout.readexactly(64)) for worker in workers]
    try:
        return await asyncio.gather(*readers)
    finally:
        for reader in readers:
            reader.cancel()
        await asyncio.gather(*readers, return_exceptions=True)


async def reap_worker(proc):
    proc.stdin.close()

    def signal(action):
        if proc.returncode is None:
            try:
                action()
            except ProcessLookupError:
                pass

    async def drain_and_wait():
        # A paused reader can keep wait() pending even after process exit.
        while await proc.stdout.read(64 * 1024):
            pass
        await proc.wait()

    signal(proc.terminate)
    try:
        await asyncio.wait_for(drain_and_wait(), timeout=5)
    except asyncio.TimeoutError:
        signal(proc.kill)
        await drain_and_wait()


async def activation_blocks(reader, raw_bytes, compressed, read_ahead=False):
    if read_ahead and not compressed:
        # Let the producer start its next frame before writing to the suffix.
        frame = memoryview(await reader.readexactly(raw_bytes))
        for offset in range(0, raw_bytes, 64 * 1024):
            yield frame[offset : offset + 64 * 1024]
        return
    while raw_bytes:
        size = min(raw_bytes, 64 * 1024)
        raw_bytes -= size
        if compressed:
            prefix = await reader.readexactly(4)
            stored = struct.unpack("<I", prefix)[0]
            if not 0 < stored <= size:
                raise ValueError("invalid stored activation block length")
            yield prefix + await reader.readexactly(stored)
        else:
            yield await reader.readexactly(size)


async def relay_stage(
    workers,
    idx,
    width,
    prompt_len,
    chunk,
    tokens,
    stage_seconds,
    boundaries,
    ready,
    prefill_read_ahead=False,
    compress_prefill=False,
    stopped=None,
    traffic=None,
    decode_frames=None,
    coalesce_decode=False,
):
    proc = workers[idx]
    following = workers[idx + 1] if idx + 1 < len(workers) else None
    position = 0
    generated = []
    first_token = None
    last_output = None
    prefill_frames = []
    while position < prompt_len + tokens - 1:
        rows = min(chunk, prompt_len - position) if position < prompt_len else 1
        position += rows
        counts = None
        if traffic is not None:
            counts = traffic["prefill" if position <= prompt_len else "decode"]
            header_start = time.monotonic_ns()
        whole_row = coalesce_decode and following is not None and position > prompt_len
        try:
            if whole_row:
                packet = await proc.stdout.readexactly(8 + width * 4)
                header = packet[:8]
            else:
                header = await proc.stdout.readexactly(8)
        except asyncio.IncompleteReadError as exc:
            if (
                following is not None
                and not exc.partial
                and stopped is not None
                and stopped.is_set()
            ):
                break
            raise
        if header != struct.pack("<2I", position, rows):
            raise ValueError(f"stage {idx} returned an invalid KV position")
        if counts is not None:
            header_received = time.monotonic_ns()
            if whole_row:
                counts["coordinator_packet_wait_ns"] += header_received - header_start
            else:
                counts["coordinator_header_wait_ns"] += header_received - header_start
            counts["worker_to_coordinator_bytes"] += len(header)
            counts["frames"] += 1
        if position <= prompt_len:
            frame = {
                "position": position,
                "rows": rows,
                "header_seconds": time.monotonic() - ready,
            }
            prefill_frames.append(frame)
        if following is not None:
            prefill = position <= prompt_len
            compressed = compress_prefill and prefill and rows > 1
            read_ahead = prefill and prefill_read_ahead
            wire_bytes = 0
            if not prefill:
                # Gemma 4 sends one activation row per intermediate decode hop.
                payload = (
                    packet if whole_row else await proc.stdout.readexactly(width * 4)
                )
                arrived = time.monotonic()
                stage_seconds[idx] += arrived - boundaries[idx - 1]
                boundaries[idx] = arrived
                if decode_frames is not None:
                    decode_frames[idx].setdefault(position, {})["received_ns"] = (
                        time.monotonic_ns()
                    )
                    decode_frames[idx + 1].setdefault(position, {})["sent_ns"] = (
                        time.monotonic_ns()
                    )
                if not whole_row:
                    following.stdin.write(header)
                await send(following, payload, counts)
                wire_bytes = width * 4
            else:
                blocks = activation_blocks(
                    proc.stdout, rows * width * 4, compressed, read_ahead
                )
                if read_ahead and compressed:
                    buffered = [block async for block in blocks]
                    following.stdin.write(header)
                    for block in buffered:
                        wire_bytes += len(block)
                        await send(following, block, counts)
                    del buffered
                else:
                    async for block in blocks:
                        wire_bytes += len(block)
                        if header:
                            following.stdin.write(header)
                            header = b""
                        await send(following, block, counts)
            if counts is not None:
                # Includes reading the upstream payload and any downstream pipe backpressure.
                counts["activation_forward_ns"] += time.monotonic_ns() - header_received
                counts["worker_to_coordinator_bytes"] += wire_bytes
                counts["coordinator_to_next_bytes"] += 8 + wire_bytes
            if position <= prompt_len:
                frame["raw_payload_bytes"] = rows * width * 4
                frame["wire_payload_bytes"] = wire_bytes
                frame["relay_finished_seconds"] = time.monotonic() - ready
        elif position >= prompt_len:
            token = await proc.stdout.readexactly(4)
            if traffic is not None:
                counts["worker_to_coordinator_bytes"] += 4
            arrived = time.monotonic()
            if decode_frames is not None and position > prompt_len:
                decode_frames[idx].setdefault(position, {})["received_ns"] = (
                    time.monotonic_ns()
                )
            if first_token is None:
                first_token = arrived
            else:
                stage_seconds[idx] += arrived - boundaries[idx - 1]
            # The token starts the next autoregressive step on the first worker.
            boundaries[idx] = arrived
            if stopped is not None and token == b"\xff" * 4:
                stopped.set()
                if position < prompt_len + tokens - 1:
                    if traffic is not None:
                        counts["stop_messages"] += len(workers) - 1
                        counts["coordinator_to_next_bytes"] += 4 * (len(workers) - 1)
                    if counts is not None:
                        stop_start = time.monotonic_ns()
                    await asyncio.gather(*(send(peer, token) for peer in workers[:-1]))
                    if counts is not None:
                        counts["coordinator_send_ns"] += (
                            time.monotonic_ns() - stop_start
                        )
                break
            last_output = arrived
            generated.append(struct.unpack("<I", token)[0])
            if len(generated) < tokens and len(workers) > 1:
                if traffic is not None:
                    counts["token_feedback_messages"] += 1
                    counts["coordinator_to_next_bytes"] += 4
                if decode_frames is not None:
                    decode_frames[0].setdefault(position + 1, {})["sent_ns"] = (
                        time.monotonic_ns()
                    )
                await send(workers[0], token, counts)
    return generated, first_token, last_output, prefill_frames


# Native request limits use the same names on the public command and its workers.
MEMORY_LIMITS = (
    "host_budget_mb",
    "backend_budget_mb",
    "combined_budget_mb",
    "kv_budget_mb",
    "scratch_budget_mb",
)


def add_memory_limits(parser):
    parser.add_argument(
        "--stage-memory-limit",
        action="append",
        nargs=3,
        default=[],
        metavar=("INDEX", "POOL", "MIB"),
        help="Override host, backend, combined, kv or scratch memory for one worker",
    )
    for name in MEMORY_LIMITS:
        parser.add_argument("--" + name.replace("_", "-"), type=int, metavar="MIB")


def worker_boundary_timings(log_path, decode_frames=None):
    pattern = re.compile(
        r"a4b_boundary seq=(?P<seq>\d+) rows=\d+ prefill=(?P<prefill>[01]) "
        r"input_wait_ns=(?P<input_wait_ns>\d+) compute_readback_ns=(?P<compute_readback_ns>\d+) write_ns=(?P<write_ns>\d+)"
    )
    # Host intervals preserve asynchronous GPU execution. A later readback can
    # include device work submitted by forwardA4bStage.
    detail = re.compile(
        r"input_setup_ns=(?P<input_setup_ns>\d+) forward_call_ns=(?P<forward_call_ns>\d+) output_prepare_ns=(?P<output_prepare_ns>\d+)"
    )
    phases = {}
    with log_path.open(errors="replace") as log:
        for line in log:
            match = pattern.search(line)
            if match is None:
                continue
            phase = "prefill" if match["prefill"] == "1" else "decode"
            totals = phases.setdefault(
                phase,
                dict(frames=0, input_wait_ns=0, compute_readback_ns=0, write_ns=0),
            )
            totals["frames"] += 1
            frame = None
            if decode_frames is not None and phase == "decode":
                frame = decode_frames.setdefault(int(match["seq"]), {})
            intervals = {
                name: int(match[name])
                for name in ("input_wait_ns", "compute_readback_ns", "write_ns")
            }
            if extra := detail.search(line, match.end()):
                intervals.update(
                    {name: int(value) for name, value in extra.groupdict().items()}
                )
            for name, cost in intervals.items():
                totals[name] = totals.get(name, 0) + cost
                if frame is not None:
                    frame[name] = cost
    return phases or None


def decode_boundary_percentiles(frames):
    """Report nearest-rank latencies from complete per-hop decode samples."""
    complete = [frame for frame in frames if "outside_compute_readback_ns" in frame]
    percentiles = {}
    for name in ("round_trip_ns", "compute_readback_ns", "outside_compute_readback_ns"):
        values = sorted(frame[name] for frame in complete)
        if values:
            percentiles[name] = {
                "p50": values[math.ceil(0.50 * len(values)) - 1],
                "p95": values[math.ceil(0.95 * len(values)) - 1],
                "max": values[-1],
            }
    return percentiles


async def benchmark(args):
    image_paths = getattr(args, "image", None)
    video_paths = getattr(args, "video", None)
    share_media_prompt = getattr(args, "share_media_prompt", False)
    suffix_device_kv = getattr(args, "suffix_device_kv", False)
    if suffix_device_kv and (
        not (image_paths or video_paths) or [int(w[-1]) for w in args.worker] != [1, 30]
    ):
        raise ValueError("suffix device KV requires a 1:29 image or video placement")
    device_kv_stages = getattr(args, "a4b_device_kv_stage", None) or []
    if device_kv_stages and (
        len(set(device_kv_stages)) != len(device_kv_stages)
        or any(not 0 < index < len(args.worker) for index in device_kv_stages)
    ):
        raise ValueError("device KV requires distinct noninitial stage indices")
    decode_frame_stages = getattr(args, "a4b_decode_frame_stage", None) or []
    if len(set(decode_frame_stages)) != len(decode_frame_stages) or any(
        not 0 <= index < len(args.worker) for index in decode_frame_stages
    ):
        raise ValueError("decode frames require distinct valid stage indices")
    residency = [("resident", args.budget_mb) for _ in args.worker]
    assigned_stages = set()
    for mode in ("streamed", "resident"):
        for index, budget in getattr(args, mode + "_stage", None) or []:
            if (
                index in assigned_stages
                or not 0 <= index < len(args.worker)
                or budget < 1
            ):
                raise ValueError(
                    "stage residency needs a unique zero-based index and positive MiB budget"
                )
            assigned_stages.add(index)
            residency[index] = (mode, budget)
    memory_limits = [
        {
            name: getattr(args, name)
            for name in MEMORY_LIMITS
            if getattr(args, name, None) is not None
        }
        for _ in args.worker
    ]
    overrides = set()
    for stage, pool, value in getattr(args, "stage_memory_limit", []):
        index, budget = int(stage), int(value)
        name = pool + "_budget_mb"
        if (
            not 0 <= index < len(memory_limits)
            or name not in MEMORY_LIMITS
            or budget <= 0
        ):
            raise ValueError(
                "stage memory limit needs a valid worker, memory pool and positive MiB"
            )
        if (index, name) in overrides:
            raise ValueError("duplicate stage memory limit")
        overrides.add((index, name))
        memory_limits[index][name] = budget
    known_hosts = getattr(args, "worker_known_hosts", None)
    text_mode = getattr(args, "generate_text", False)
    launched = {}
    checks = []
    logs = []
    started = time.monotonic()
    try:
        media = image_paths or video_paths
        if media and len(media) != len(args.worker):
            raise ValueError("provide one media path per worker in stage order")
        # Hash both files in one SSH session per worker. OpenSSL emits a
        # 32-byte binary digest for each argument, in command-line order.
        paths = [[worker[2]] for worker in args.worker]
        if media:
            for files, media_path in zip(paths, media):
                files.append(media_path)
        # Each interval includes the SSH launch and hashing the stage's files.
        # The requests overlap, so the longest interval locates a slow worker.
        verify_by_stage = [0.0] * len(paths)

        verified_at = [0.0] * len(paths)
        overlap_startup = getattr(args, "overlap_verified_startup", False)

        media_digest = None

        async def verify_stage(index, worker, files):
            nonlocal media_digest
            before = time.monotonic()
            result = await file_digests(worker[0], files, known_hosts)
            verify_by_stage[index] = time.monotonic() - before
            if result[0] != args.sha256:
                raise ValueError("checkpoint verification failed")
            if media:
                if index == 0:
                    media_digest = result[1]
                else:
                    await checks[0]
                    if result[1] != media_digest:
                        raise ValueError("media bytes differ across workers")
            verified_at[index] = time.monotonic()
            return index

        for index, (worker, files) in enumerate(zip(args.worker, paths)):
            checks.append(asyncio.create_task(verify_stage(index, worker, files)))
        if not overlap_startup:
            await asyncio.gather(*checks)
        # A verified suffix can start loading while an earlier stage hashes.
        # The RUN barrier below still validates every header in layer order.
        for check in asyncio.as_completed(checks) if overlap_startup else checks:
            idx = await check
            host, binary, model, end = args.worker[idx]
            begin = int(args.worker[idx - 1][3]) if idx else 0
            # Resident preparation can pin the entire expert pool on Metal.
            # Clear both switches on a streamed worker, including inherited ones.
            resident_flags = [
                "ANTFLY_METAL_ENABLE_A4B_HIGH_MEMORY_FAST_PATH",
                "ANTFLY_METAL_ENABLE_A4B_PREPARED_DECODE",
            ]
            if residency[idx][0] == "streamed":
                residency_env = [arg for name in resident_flags for arg in ("-u", name)]
            else:
                residency_env = [f"{name}=1" for name in resident_flags]
            command = [
                "env",
                "-u",
                "ANTFLY_INFERENCE_SERVER_URL",
                *residency_env,
                *(
                    ["ANTFLY_METAL_ENABLE_A4B_STAGE_DECODE_FRAME=1"]
                    if idx in decode_frame_stages
                    else []
                ),
                *(
                    ["ANTFLY_A4B_REUSE_DECODE_READBACK=1"]
                    if getattr(args, "reuse_decode_readback", False)
                    else []
                ),
                *(
                    ["ANTFLY_METAL_ENABLE_A4B_SUFFIX_DEVICE_KV=1"]
                    if suffix_device_kv and idx == 1
                    else []
                ),
                binary,
                *(["inference"] if Path(binary).name == "antfly" else []),
                "generate",
                str(Path(model).parent) if media else model,
                args.prompt,
                "--backend",
                "metal",
                "--mode",
                "eager",
                "--cache-dtype",
                "f16",
                *(
                    [
                        "--image" if image_paths else "--video",
                        media[idx],
                        "--disable-thinking",
                        "--a4b-stage-expected-gguf",
                        model,
                    ]
                    if media
                    else (["--raw-prompt"] if not text_mode or args.raw_prompt else [])
                ),
                "--ignore-eos",
                "--temperature",
                "0",
                "--max-tokens",
                str(args.tokens),
            ]
            if text_mode and getattr(args, "disable_thinking", False) and not media:
                command.append("--disable-thinking")
            if idx and share_media_prompt:
                command.append("--a4b-stage-forwarded-prompt")
            if idx in device_kv_stages:
                command.append(
                    "--a4b-media-device-kv" if media else "--a4b-text-device-kv"
                )
            for name, limit in memory_limits[idx].items():
                command.extend(["--" + name.replace("_", "-"), str(limit)])
            if args.prefill_chunk_size is not None:
                command.extend(["--prefill-chunk-size", str(args.prefill_chunk_size)])
            log = (args.out_dir / f"stage-{idx}.log").open("xb")
            logs.append(log)
            # The stage's envelope and layer range are environment settings.
            stage_env = [
                f"ANTFLY_A4B_RESIDENCY={residency[idx][0]}",
                f"ANTFLY_A4B_MEMORY_BUDGET_MB={residency[idx][1]}",
                f"ANTFLY_A4B_PIPELINE_STAGE={begin}:{end}",
            ]
            if getattr(args, "trace_shard_boundaries", False):
                stage_env.append("ANTFLY_A4B_TRACE_BOUNDARIES=1")
            command = ["env", *stage_env, *command]
            proc = await asyncio.create_subprocess_exec(
                *on_host(host, command, known_hosts),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=log,
            )
            launched[idx] = proc
        workers = [launched[idx] for idx in range(len(paths))]
        verified = max(verified_at)
        if share_media_prompt:
            prefix_header = await workers[0].stdout.readexactly(64)
            if prefix_header[:4] != b"AFS1":
                raise ValueError("invalid prefix header")
            # Suffix layers consume activations. They only need the expanded
            # prompt length for KV positions and its digest for the receipt.
            descriptor = b"PFX1" + prefix_header[20:24] + prefix_header[-32:]
            await asyncio.gather(*(send(p, descriptor) for p in workers[1:]))
            headers = [prefix_header, *await read_stage_headers(workers[1:])]
        else:
            headers = await read_stage_headers(workers)
        begin = 0
        for header, spec in zip(headers, args.worker):
            magic, lower, upper, layers, width, prompt_len, chunk, tokens, _ = (
                struct.unpack("<4s7I32s", header)
            )
            if (magic, lower, upper) != (b"AFS1", begin, int(spec[-1])) or header[
                12:
            ] != headers[0][12:]:
                raise ValueError(
                    "stage geometry or tokenized prompt differs across workers"
                )
            begin = upper
        if (
            begin != layers
            or width != 2816
            or not 0 < chunk <= prompt_len
            or tokens != args.tokens
        ):
            raise ValueError("invalid stage contract")
        ready = time.monotonic()
        compress_prefill = getattr(args, "compress_prefill", False)
        stopped = asyncio.Event() if text_mode else None
        run_mode = b"RUNZ" if compress_prefill else b"RUN1"
        if text_mode:
            if compress_prefill:
                run_mode = b"GEZF" if args.ignore_eos else b"GEZ1"
            else:
                run_mode = b"GENF" if args.ignore_eos else b"GEN1"
        await asyncio.gather(*(send(p, run_mode) for p in workers))
        # Each link can accept the next prefill chunk while later stages
        # process earlier chunks. A sampled token still gates every decode step.
        stage_seconds = [0.0] * len(workers)
        boundaries = [0.0] * len(workers)
        traffic = None
        if getattr(args, "trace_shard_boundaries", False):
            traffic = [
                {
                    phase: dict(
                        frames=0,
                        worker_to_coordinator_bytes=0,
                        coordinator_to_next_bytes=0,
                        coordinator_header_wait_ns=0,
                        coordinator_packet_wait_ns=0,
                        activation_forward_ns=0,
                        coordinator_send_ns=0,
                        token_feedback_messages=0,
                        stop_messages=0,
                    )
                    for phase in ("prefill", "decode")
                }
                for _ in workers
            ]
        decode_frames = [{} for _ in workers] if traffic is not None else None
        links = [
            asyncio.create_task(
                relay_stage(
                    workers,
                    idx,
                    width,
                    prompt_len,
                    chunk,
                    tokens,
                    stage_seconds,
                    boundaries,
                    ready,
                    args.prefill_read_ahead,
                    compress_prefill,
                    stopped,
                    traffic[idx] if traffic is not None else None,
                    decode_frames,
                    getattr(args, "coalesce_decode", False),
                )
            )
            for idx in range(len(workers))
        ]
        try:
            results = await asyncio.gather(*links)
        finally:
            for link in links:
                link.cancel()
            await asyncio.gather(*links, return_exceptions=True)
        generated, first_token, last_output, _ = results[-1]
        finished = boundaries[-1]
        response = {}
        if text_mode:
            size = struct.unpack("<Q", await workers[-1].stdout.readexactly(8))[0]
            text = await workers[-1].stdout.readexactly(size)
            response = {
                "text": text.decode("utf-8", errors="replace"),
                "finish_reason": "stop" if stopped.is_set() else "length",
            }
        for proc in workers:
            proc.stdin.close()
        if any(await asyncio.gather(*(p.wait() for p in workers))):
            raise RuntimeError("a worker failed during shutdown")
        workers_exited = time.monotonic()
        if traffic is not None:
            response["shard_verify_seconds"] = verify_by_stage
            response["shard_boundary_traffic"] = traffic
            response["shard_worker_timings"] = [
                worker_boundary_timings(
                    args.out_dir / f"stage-{idx}.log", decode_frames[idx]
                )
                for idx in range(len(workers))
            ]
            # Only the coordinator clock is used for round trips. Worker input
            # wait overlaps the previous stages and is reported independently.
            response["shard_decode_frames"] = []
            response["shard_decode_round_trip_summary"] = []
            for frames in decode_frames:
                rows = []
                paired = dict(
                    frames=0,
                    round_trip_ns=0,
                    compute_readback_ns=0,
                    outside_compute_readback_ns=0,
                )
                for position, frame in sorted(frames.items()):
                    sent = frame.pop("sent_ns", None)
                    received = frame.pop("received_ns", None)
                    if sent is not None and received is not None:
                        round_trip = received - sent
                        frame["round_trip_ns"] = round_trip
                        compute = frame.get("compute_readback_ns")
                        if compute is not None and compute <= round_trip:
                            # This interval includes transport and coordinator
                            # scheduling. Worker input waits span other hops.
                            outside = round_trip - compute
                            frame["outside_compute_readback_ns"] = outside
                            paired["frames"] += 1
                            paired["round_trip_ns"] += round_trip
                            paired["compute_readback_ns"] += compute
                            paired["outside_compute_readback_ns"] += outside
                    rows.append({"position": position, **frame})
                response["shard_decode_frames"].append(rows)
                paired["percentiles"] = decode_boundary_percentiles(rows)
                response["shard_decode_round_trip_summary"].append(paired)
            # A sharded decode step starts after the coordinator returns the
            # previous token. The single worker can compute its next token
            # while the coordinator is still reading the previous one.
            decode_wall_ns = round((finished - first_token) * 1e9)
            decode_compute_ns = 0
            complete_compute = True
            for phase, frames in zip(traffic, decode_frames):
                count = phase["decode"]["frames"]
                observed = [
                    frames.get(position, {}).get("compute_readback_ns")
                    for position in range(prompt_len + 1, prompt_len + count + 1)
                ]
                if any(sample is None for sample in observed):
                    complete_compute = False
                    break
                decode_compute_ns += sum(observed)
            split_available = (
                len(workers) > 1
                and complete_compute
                and decode_compute_ns <= decode_wall_ns
            )
            response["shard_decode_wall_breakdown"] = {
                "wall_ns": decode_wall_ns,
                "worker_compute_readback_ns": (
                    decode_compute_ns if complete_compute else None
                ),
                "outside_worker_compute_readback_ns": (
                    decode_wall_ns - decode_compute_ns if split_available else None
                ),
            }
        return {
            **response,
            "workers": args.worker,
            "model_sha256": args.sha256,
            "stage_memory_limits_mib": memory_limits,
            "stage_residency": [
                {
                    "mode": residency[i][0],
                    "budget_mb": residency[i][1],
                }
                for i in range(len(workers))
            ],
            "prompt": args.prompt,
            "prompt_tokens": prompt_len,
            "prompt_sha256_le_i32": headers[0][-32:].hex(),
            "media_sha256": media_digest,
            "share_media_prompt": share_media_prompt,
            "suffix_device_kv": suffix_device_kv,
            "decode_frame_stages": decode_frame_stages,
            "reuse_decode_readback": getattr(args, "reuse_decode_readback", False),
            "text_device_kv_stages": [] if media else device_kv_stages,
            "media_device_kv_stages": device_kv_stages if media else [],
            "time_to_first_token_seconds": first_token - verified,
            "time_to_last_token_seconds": finished - verified,
            "end_to_end_seconds": workers_exited - verified,
            "verify_through_worker_exit_seconds": workers_exited - started,
            "ready_to_last_token_seconds": finished - ready,
            "last_token_to_worker_exit_seconds": workers_exited - finished,
            "prefill_chunk": chunk,
            "prefill_read_ahead": args.prefill_read_ahead,
            "coalesce_decode": getattr(args, "coalesce_decode", False),
            "compress_prefill": compress_prefill,
            "token_ids": generated,
            "overlap_verified_startup": overlap_startup,
            "verify_seconds": verified - started,
            "startup_seconds": ready - verified,
            "prefill_seconds": first_token - ready,
            "prefill_frames_by_stage": [frames for _, _, _, frames in results],
            # Natural generation may need one more pass to detect EOS after
            # the last output ID. Keep this distinct from generating those IDs.
            "decode_through_last_output_seconds": (
                last_output - first_token if last_output is not None else None
            ),
            "last_output_to_terminal_seconds": (
                finished - last_output if last_output is not None else None
            ),
            "decode_seconds": finished - first_token,
            "decode_stage_and_transport_seconds": stage_seconds,
            "decode_tok_s": (len(generated) - 1) / (finished - first_token)
            if len(generated) > 1 and finished > first_token
            else 0.0,
        }
    finally:
        for check in checks:
            check.cancel()
        await asyncio.gather(*checks, return_exceptions=True)
        try:
            await asyncio.gather(*(reap_worker(proc) for proc in launched.values()))
        finally:
            for log in logs:
                log.close()


def run_on_selected_worker(args):
    host = args.worker[args.coordinator_worker][0]
    original_workers = args.worker
    args.worker = [
        ["local" if worker[0] == host else worker[0], *worker[1:]]
        for worker in original_workers
    ]
    with tempfile.TemporaryDirectory() as tmp:
        args.out_dir = Path(tmp)
        delegated_host_keys = globals().get("_delegated_host_keys")
        if delegated_host_keys is not None:
            host_keys = args.out_dir / "relay-known-hosts"
            host_keys.write_bytes(delegated_host_keys)
            args.worker_known_hosts = host_keys
        try:
            result = asyncio.run(
                asyncio.wait_for(benchmark(args), timeout=args.timeout)
            )
            result["workers"] = original_workers
            result["coordinator_worker"] = args.coordinator_worker
            (args.out_dir / "timing.json").write_text(
                json.dumps(result, indent=2) + "\n"
            )
        finally:
            # Preserve worker stderr on failed requests, too.
            with zipfile.ZipFile(sys.stdout.buffer, "w") as receipt:
                for path in sorted(args.out_dir.iterdir()):
                    if path.name != "relay-known-hosts":
                        receipt.write(path, path.name)


def delegate(args):
    host = args.worker[args.coordinator_worker][0]
    # Feed the exact caller-side coordinator to Python over the authenticated
    # connection. The worker needs no installed coordinator or shared directory.
    started = time.monotonic()
    source = globals().get("_embedded_source")
    code = source.encode() if source is not None else Path(__file__).read_bytes()
    interpreter = ["python3", "-"]
    if args.worker_known_hosts is not None:
        # The caller verifies the relay using its local file. The relay needs
        # the same trust entries under its own filesystem path.
        host_keys = Path(args.worker_known_hosts).read_bytes()
        bootstrap = (
            "import sys\n"
            "_delegated_host_keys = bytes.fromhex(sys.stdin.buffer.readline().decode('ascii'))\n"
            "exec(compile(sys.stdin.buffer.read(), '<a4b coordinator>', 'exec'))\n"
        )
        interpreter = ["python3", "-c", bootstrap]
        code = host_keys.hex().encode("ascii") + b"\n" + code
    command = on_host(
        host,
        [*interpreter, "--return-worker-logs", *sys.argv[1:]],
        args.worker_known_hosts,
    )
    with tempfile.TemporaryFile() as response:
        completed = subprocess.run(
            command,
            input=code,
            stdout=response,
            timeout=None if args.timeout is None else args.timeout + 30,
        )
        response.seek(0)
        with zipfile.ZipFile(response) as receipt:
            names = set(receipt.namelist())
            logs = [f"stage-{i}.log" for i in range(len(args.worker))]
            for name in logs:
                if name in names:
                    with (
                        receipt.open(name) as src,
                        (args.out_dir / name).open("xb") as dest,
                    ):
                        shutil.copyfileobj(src, dest)
            if completed.returncode or not {"timing.json", *logs}.issubset(names):
                raise RuntimeError(f"coordinator on {host} failed; see worker logs")
            with receipt.open("timing.json") as timing:
                result = json.load(timing)
                result["delegated_request_seconds"] = time.monotonic() - started
                return result


def add_media_stage_options(parser):
    parser.add_argument(
        "--overlap-verified-startup",
        action="store_true",
        help="Start each verified worker while later stages finish hashing their files",
    )
    parser.add_argument(
        "--reuse-decode-readback",
        action="store_true",
        help="Download outgoing decode activations directly into a reusable FP32 row",
    )
    parser.add_argument(
        "--suffix-device-kv",
        action="store_true",
        help="Keep the 29-layer image or video suffix KV on Metal",
    )
    parser.add_argument(
        "--share-media-prompt",
        action="store_true",
        help="Prepare the expanded prompt and vision embeddings only on the first worker",
    )


def add_resident_stage_option(parser):
    parser.add_argument(
        "--resident-stage",
        nargs=2,
        type=int,
        action="append",
        default=[],
        metavar=("INDEX", "MIB"),
        help="Set the resident weight budget for one worker",
    )


def add_decode_frame_option(parser):
    parser.add_argument(
        "--a4b-decode-frame-stage",
        action="append",
        type=int,
        metavar="INDEX",
        help="Group local Metal layers into one decode command frame on this stage (repeatable)",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--worker",
        nargs=4,
        action="append",
        required=True,
        metavar=("HOST_OR_LOCAL", "BINARY", "GGUF", "END_LAYER"),
    )
    parser.add_argument(
        "--sha256",
        default="3eca3b8f6d7baf218a7dd6bba5fb59a56ee25fe2d567b6f5f589b4f697eca51d",
    )
    parser.add_argument(
        "--coordinator-worker",
        type=int,
        metavar="INDEX",
        help="Run the relay on this remote worker and return timings and worker logs",
    )
    parser.add_argument(
        "--worker-known-hosts",
        metavar="FILE",
        help="Verify SSH host keys with this file, also when the relay runs remotely",
    )
    parser.add_argument(
        "--return-worker-logs", action="store_true", help=argparse.SUPPRESS
    )
    parser.add_argument("--generate-text", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--raw-prompt", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--ignore-eos", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument(
        "--disable-thinking", action="store_true", help=argparse.SUPPRESS
    )
    parser.add_argument("--tokens", type=int, default=128)
    parser.add_argument("--budget-mb", type=int, default=14500)
    add_resident_stage_option(parser)
    parser.add_argument(
        "--streamed-stage",
        action="append",
        nargs=2,
        type=int,
        metavar=("INDEX", "MIB"),
        help="Stream weights on this zero-based stage with the given memory budget",
    )
    add_memory_limits(parser)
    parser.add_argument(
        "--trace-shard-boundaries",
        action="store_true",
        help="Record per-stage relay bytes, token feedback, worker wait, compute and write times",
    )
    parser.add_argument(
        "--prefill-chunk-size", type=int, help="Prompt rows per stage submission"
    )
    parser.add_argument(
        "--coalesce-decode",
        action="store_true",
        help="Read and forward each intermediate decode activation and its header in one packet",
    )
    parser.add_argument(
        "--prefill-read-ahead",
        action="store_true",
        help="Buffer one activation frame per link during prefill",
    )
    parser.add_argument(
        "--compress-prefill",
        action="store_true",
        help="Use lossless compression for multi-row prefill frames (requires RUNZ-capable workers)",
    )
    parser.add_argument(
        "--a4b-device-kv-stage",
        action="append",
        type=int,
        metavar="INDEX",
        help="Use device KV on this noninitial Metal stage (repeatable)",
    )
    add_media_stage_options(parser)
    add_decode_frame_option(parser)
    parser.add_argument("--timeout", type=float)
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument(
        "--image",
        nargs="+",
        metavar="PATH",
        help="Image path on each worker, in stage order",
    )
    inputs.add_argument(
        "--video",
        nargs="+",
        metavar="PATH",
        help="Video path on each worker, in stage order",
    )
    parser.add_argument("--prompt", required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    args = parser.parse_args()
    if args.timeout is None and not args.generate_text:
        args.timeout = 600.0
    if args.timeout is not None and (
        not math.isfinite(args.timeout) or args.timeout <= 0
    ):
        parser.error("the request timeout must be a finite positive number of seconds")
    if args.prefill_chunk_size is not None and args.prefill_chunk_size < 1:
        parser.error("--prefill-chunk-size must be positive")
    if args.share_media_prompt and not (args.image or args.video):
        parser.error("--share-media-prompt requires --image or --video")
    ends = [int(worker[-1]) for worker in args.worker]
    if (
        ends[-1] != 30
        or any(a >= b for a, b in zip([0] + ends, ends))
        or args.tokens < (1 if args.generate_text else 2)
    ):
        parser.error(
            "workers must cover layers 0 through 30 in order and have a valid output limit"
        )
    if args.coordinator_worker is not None:
        if not 0 <= args.coordinator_worker < len(args.worker):
            parser.error("--coordinator-worker needs a valid zero-based worker index")
        if any(worker[0] == "local" for worker in args.worker):
            parser.error(
                "supply SSH host names for all workers when delegating the coordinator"
            )
    elif args.return_worker_logs:
        parser.error("worker log transfer requires a coordinator worker")
    try:
        if args.return_worker_logs:
            run_on_selected_worker(args)
            return
        args.out_dir.mkdir(parents=True, exist_ok=True)
        if args.coordinator_worker is not None:
            result = delegate(args)
        else:
            result = asyncio.run(
                asyncio.wait_for(benchmark(args), timeout=args.timeout)
            )
    except (
        OSError,
        ValueError,
        RuntimeError,
        asyncio.IncompleteReadError,
        asyncio.TimeoutError,
        subprocess.TimeoutExpired,
        zipfile.BadZipFile,
    ) as exc:
        sys.exit(
            f"pipeline failed ({type(exc).__name__}): {exc}. See {args.out_dir}/stage-*.log"
        )
    (args.out_dir / "timing.json").write_text(json.dumps(result, indent=2) + "\n")
    if args.generate_text:
        return result
    print(
        f"{result['decode_tok_s']:.2f} tok/s, {result['prefill_seconds']:.3f} s prefill"
    )


def public_generate(argv):
    """Adapter for antfly inference generate MODEL PROMPT --a4b-worker ..."""
    parser = argparse.ArgumentParser(prog="antfly inference generate")
    parser.add_argument("model")
    parser.add_argument("prompt", nargs="?")
    parser.add_argument("--prompt-file", type=Path)
    parser.add_argument(
        "--a4b-worker",
        nargs=4,
        action="append",
        required=True,
        metavar=("HOST", "BIN", "GGUF", "END_LAYER"),
    )
    parser.add_argument(
        "--a4b-device-kv-stage",
        action="append",
        type=int,
        metavar="INDEX",
        help="Use device KV on this noninitial Metal stage (repeatable)",
    )
    relay = parser.add_mutually_exclusive_group()
    relay.add_argument("--coordinator-worker", type=int)
    relay.add_argument(
        "--coordinator-profile",
        type=Path,
        help="Use the measured decode relay for this caller and worker ordering",
    )
    parser.add_argument("--worker-known-hosts")
    parser.add_argument(
        "--a4b-sha256",
        default="3eca3b8f6d7baf218a7dd6bba5fb59a56ee25fe2d567b6f5f589b4f697eca51d",
    )
    parser.add_argument("--a4b-out-dir", type=Path)
    parser.add_argument(
        "--a4b-timeout-seconds",
        type=float,
        help="Maximum duration of the distributed request in seconds",
    )
    parser.add_argument("--json-timing", type=Path)
    parser.add_argument("--max-tokens", type=int, default=128)
    parser.add_argument("--temperature", type=float, default=0)
    parser.add_argument("--backend", choices=("auto", "metal"), default="metal")
    parser.add_argument("--mode", choices=("eager",), default="eager")
    parser.add_argument("--cache-dtype", choices=("f16",), default="f16")
    parser.add_argument(
        "--a4b-residency-mode", choices=("resident",), default="resident"
    )
    parser.add_argument("--a4b-memory-budget-mb", type=int, default=14500)
    add_resident_stage_option(parser)
    parser.add_argument(
        "--streamed-stage", nargs=2, type=int, action="append", default=[]
    )
    parser.add_argument("--prefill-chunk-size", type=int)
    parser.add_argument(
        "--compress-prefill",
        action="store_true",
        help="Use a lossless codec for multi-row worker activations",
    )
    parser.add_argument(
        "--coalesce-decode",
        action="store_true",
        help="Read and forward each intermediate decode activation and its header in one packet",
    )
    parser.add_argument(
        "--prefill-read-ahead",
        action="store_true",
        help="Buffer one prefill activation frame per relay link",
    )
    add_media_stage_options(parser)
    add_decode_frame_option(parser)
    add_memory_limits(parser)
    parser.add_argument(
        "--trace-shard-boundaries",
        action="store_true",
        help="Record per-stage relay bytes, token feedback, worker wait, compute and write times",
    )
    parser.add_argument("--raw-prompt", action="store_true")
    parser.add_argument("--ignore-eos", action="store_true")
    parser.add_argument("--disable-thinking", action="store_true")
    parser.add_argument("--print-token-ids", action="store_true")
    parser.add_argument("--print-token-count", action="store_true")
    parser.add_argument("--print-finish-reason", action="store_true")
    parser.add_argument("--print-timing", action="store_true")
    media = parser.add_mutually_exclusive_group()
    media.add_argument("--image")
    media.add_argument("--video")
    opts = parser.parse_args(argv)
    if opts.coordinator_profile is not None:
        try:
            profile = json.loads(opts.coordinator_profile.read_text())
            hosts = [w[0] for w in opts.a4b_worker]
            caller_worker = profile["caller_worker"]
            if caller_worker is not None:
                if type(caller_worker) is not int or not 0 <= caller_worker < len(
                    hosts
                ):
                    raise ValueError("invalid caller worker index")
                if hosts[caller_worker] == "local":
                    hosts[caller_worker] = profile["hosts"][caller_worker]
            if (
                profile["version"] != 1
                or profile["caller"] != socket.gethostname()
                or profile["hosts"] != hosts
            ):
                raise ValueError(
                    "profile does not match this caller and worker ordering"
                )
            selected = profile["coordinator_worker"]
            if selected is not None and (
                type(selected) is not int or not 0 <= selected < len(opts.a4b_worker)
            ):
                raise ValueError("invalid coordinator worker index")
            if opts.worker_known_hosts is None:
                known_hosts = profile.get("worker_known_hosts")
                if known_hosts is not None and not isinstance(known_hosts, str):
                    raise ValueError("invalid known-hosts file in relay profile")
                opts.worker_known_hosts = known_hosts
            coalesce = profile.get("coalesce_decode", False)
            if type(coalesce) is not bool:
                raise ValueError("invalid coalesce_decode in relay profile")
            opts.coalesce_decode = opts.coalesce_decode or coalesce
            opts.coordinator_worker = selected
            if caller_worker is not None:
                opts.a4b_worker[caller_worker][0] = (
                    "local" if selected is None else hosts[caller_worker]
                )
        except (ValueError, KeyError, IndexError, TypeError, OSError) as exc:
            parser.error(f"invalid --coordinator-profile: {exc}")
    if (opts.prompt is None) == (opts.prompt_file is None):
        parser.error("supply exactly one prompt or --prompt-file")
    if opts.temperature != 0:
        parser.error(
            "distributed A4B generation currently supports greedy sampling (--temperature 0)"
        )
    if opts.raw_prompt and (opts.image or opts.video):
        parser.error("visual generation takes a user prompt")
    prompt = (
        opts.prompt
        if opts.prompt_file is None
        else opts.prompt_file.read_text(encoding="utf-8")
    )
    run = [
        "--generate-text",
        "--prompt",
        prompt,
        "--tokens",
        str(opts.max_tokens),
        "--sha256",
        opts.a4b_sha256,
        "--budget-mb",
        str(opts.a4b_memory_budget_mb),
    ]
    if opts.a4b_timeout_seconds is not None:
        run.extend(["--timeout", str(opts.a4b_timeout_seconds)])
    for host, binary, model, end in opts.a4b_worker:
        run.extend(
            ["--worker", host, binary, opts.model if model == "-" else model, end]
        )
    for index in opts.a4b_device_kv_stage or []:
        run.extend(["--a4b-device-kv-stage", str(index)])
    for index in opts.a4b_decode_frame_stage or []:
        run.extend(["--a4b-decode-frame-stage", str(index)])
    for stage, pool, budget in opts.stage_memory_limit:
        run.extend(["--stage-memory-limit", stage, pool, budget])
    for mode in ("streamed", "resident"):
        for index, budget in getattr(opts, mode + "_stage"):
            run.extend(["--" + mode + "-stage", str(index), str(budget)])
    for key in (
        "coordinator_worker",
        "worker_known_hosts",
        "prefill_chunk_size",
        *MEMORY_LIMITS,
    ):
        value = getattr(opts, key)
        if value is not None:
            run.extend(["--" + key.replace("_", "-"), str(value)])
    for key in (
        "raw_prompt",
        "ignore_eos",
        "disable_thinking",
        "trace_shard_boundaries",
        "overlap_verified_startup",
        "reuse_decode_readback",
        "compress_prefill",
        "coalesce_decode",
        "prefill_read_ahead",
        "share_media_prompt",
        "suffix_device_kv",
    ):
        if getattr(opts, key):
            run.append("--" + key.replace("_", "-"))
    for key in ("image", "video"):
        path = getattr(opts, key)
        if path:
            run.extend(["--" + key, *([path] * len(opts.a4b_worker))])
    with tempfile.TemporaryDirectory() as tmp:
        out = opts.a4b_out_dir or Path(tmp)
        sys.argv[1:] = [*run, "--out-dir", str(out)]
        try:
            result = main()
        except SystemExit:
            if opts.a4b_out_dir is None:
                for log in sorted(out.glob("stage-*.log")):
                    sys.stderr.write(log.read_text(errors="replace")[-4096:])
            raise
    if opts.coordinator_profile is not None:
        result["coordinator_profile"] = str(opts.coordinator_profile)
        result["coordinator_worker"] = opts.coordinator_worker
    if opts.json_timing:
        opts.json_timing.write_text(json.dumps(result, indent=2) + "\n")
    print(result["text"])
    if opts.print_token_ids:
        print("token_ids:", *result["token_ids"], file=sys.stderr)
    if opts.print_token_count or opts.print_finish_reason:
        print(
            "finish_reason=" + result["finish_reason"],
            "tokens=" + str(len(result["token_ids"])),
            file=sys.stderr,
        )
    if opts.print_timing:
        print(
            f"prefill={result['prefill_seconds']:.3f} s decode={result['decode_seconds']:.3f} s",
            file=sys.stderr,
        )


if __name__ == "__main__":
    main()
