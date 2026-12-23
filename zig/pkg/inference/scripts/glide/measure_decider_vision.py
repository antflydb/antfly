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

"""Generate balanced image-only Decider fixtures and measure one CUDA job per process."""

import argparse
import filecmp
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path


def tile(path, side, pair, label):
    """The two members of a pair differ only by a red/blue channel swap."""
    from PIL import Image, ImageDraw

    image = Image.new("RGB", (side, side), (235, 235, 235))
    draw = ImageDraw.Draw(image)
    rgb = (185 + 7 * pair, 38 + 3 * pair, 41 + 5 * pair)
    margin = side * (pair + 2) // 64
    box = (margin, margin, side - margin - 1, side - margin - 1)
    draw.rounded_rectangle(
        box, radius=side // (5 + pair), fill=rgb[::-1] if label else rgb
    )
    image.save(path)


def prepare(
    model, directory, side, learning, *, cache_mib=0, timed=False, train_metrics=True
):
    if not 256 <= side <= 1280 or side % 32:
        raise ValueError("Expected a multiple of 32 from 256 through 1280")
    if learning and side != 256:
        raise ValueError("The learning fixture uses 256-pixel tiles")
    if timed and not learning:
        raise ValueError("Use --timed with --learning to disable trajectory capture")
    if not 0 <= cache_mib < 2**32:
        raise ValueError("Invalid activation cache budget")
    directory = directory.resolve()
    directory.mkdir(parents=True)
    for split, first, count in [("train", 0, 8), ("eval", 4, 12)]:
        with (directory / f"{split}.jsonl").open("x") as out:
            for row in range(count if learning else 1):
                pair = first + row // 2
                index = row % 2
                label = (index + pair) % 2
                path = directory / f"{split}-{pair}-{index}.png"
                tile(path, side, pair, label)
                question = {
                    "instruction": "Which processing lane should this tile use?",
                    "options": [{"key": k, "description": "Lane " + k} for k in "AB"],
                    "target": label,
                }
                print(
                    json.dumps({"image_paths": [path.name], "questions": [question]}),
                    file=out,
                )
    job = {
        "model_dir": str(model.resolve()),
        "train_file": str(directory / "train.jsonl"),
        "eval_file": str(directory / "eval.jsonl"),
        "output_dir": str(directory / "run"),
        "method": "lora",
        "target": "vision",
        "batch_size": 2 if learning else 1,
        "rank": 8,
        "alpha": 16,
        "learning_rate": 0.001,
        "capture_trajectory": learning and not timed,
        "epochs": 3 if learning else 1,
    }
    if not train_metrics:
        job["vision_train_metrics"] = False
    if cache_mib:
        job["vision_cache_mib"] = cache_mib
    path = directory / "job.json"
    path.write_text(json.dumps(job, indent=2))
    return path


def delta_counters(report, *, require=False):
    """Validate dispatch evidence without assuming all shapes use tensor cores."""
    names = ("delta_tensor_scans", "delta_tensor_backwards", "delta_tensor_tape_hits")
    counts = {key: report[key] for key in names if key in report}
    if counts:
        if len(counts) != len(names) or any(
            type(x) is not int or x < 0 for x in counts.values()
        ):
            raise ValueError("Invalid tensor delta counters")
        scans, backwards, hits = counts.values()
        if hits > backwards or backwards > scans or (
            scans and report.get("bf16_decoder") is not True
        ):
            raise ValueError("Inconsistent tensor delta counters")
    if require and not counts.get("delta_tensor_backwards"):
        raise ValueError("No tensor delta backward passes recorded")
    return counts


def compare_fp32(run, reference, capture=True):
    """Require identical optimizer states and outputs across FP32 schedules."""
    return _compare_runs(run, reference, capture, changing_eval=False)


def compare_bf16(run, reference, capture=True):
    """Match a native BF16 cache run against the uncached BF16 schedule."""
    return _compare_runs(run, reference, capture, changing_eval=False, bf16=True)


def compare_eval_modes(run, reference):
    """Check the entire optimizer trajectory when only validation has changed."""
    return _compare_runs(run, reference, True, changing_eval=True)


def _compare_runs(run, reference, capture, *, changing_eval, bf16=False):
    current, control = [
        json.loads((path / "report.json").read_text()) for path in (run, reference)
    ]
    modes = (
        current.get("vision_eval", "training"),
        control.get("vision_eval", "training"),
    )
    if changing_eval:
        if modes != ("inference", "training") or current.get(
            "vision_cache_mib", 0
        ) != control.get("vision_cache_mib", 0):
            raise ValueError(
                "Expected inference and training evaluation with the same cache budget"
            )
    elif reference.samefile(run) or control.get("vision_cache_mib", 0):
        raise ValueError("Expected a separate uncached reference run")
    elif modes[0] != modes[1]:
        raise ValueError("Different vision evaluation modes")
    precision = "BF16" if bf16 else "FP32"
    math_mode = "bf16" if bf16 else "f32"
    if control.get("projection_math") != math_mode or control.get("target") != "vision":
        raise ValueError(f"Expected {precision} vision reference")
    if bf16:
        for report in (current, control):
            flags = ("bf16_vision", "bf16_decoder")
            if any(report.get(key) is not True for key in flags):
                raise ValueError("Expected BF16 vision and decoder training")
        # Tape reuse changes the number of scans, never the number of
        # backward calls. Reject a silent fallback on just one side.
        if delta_counters(current).get("delta_tensor_backwards") != delta_counters(
            control
        ).get("delta_tensor_backwards"):
            raise ValueError("Different tensor delta backward counts")
    fields = (
        "projection_math",
        "target",
        "target_weights",
        "rank",
        "alpha",
        "updates",
        "step_nll",
        "initial_train",
        "final_train",
    )
    if not changing_eval:
        fields += ("initial_eval", "final_eval")
    for field in fields:
        if current[field] != control[field]:
            raise ValueError(f"{precision} mismatch in {field}")
    if not current["updates"] or len(current["step_nll"]) != current["updates"]:
        raise ValueError(f"Incomplete {precision} training report")
    names = ["adapter_model.safetensors"]
    if capture:
        names.extend(["eval_logits.safetensors", "initial.safetensors"])
        names.extend(f"step-{i}.safetensors" for i in range(1, current["updates"] + 1))
    for directory in (run, reference):
        if {path.name for path in directory.glob("*.safetensors")} != set(names):
            raise ValueError(f"Unexpected or incomplete {precision} trajectory")
    if changing_eval:
        # This file is independently gated against a fresh merged CUDA reload.
        names.remove("eval_logits.safetensors")
    for name in names:
        if not filecmp.cmp(run / name, reference / name, shallow=False):
            raise ValueError(f"{precision} mismatch in {name}")
    return len(names)


def gpu_sample(processes, pid):
    """Return the trainer's bytes and whether another compute context was visible."""
    own = None
    shared = False
    for entry in processes:
        if entry.pid == pid:
            own = entry.usedGpuMemory
            if own is not None and not 0 <= own < 2**64 - 1:
                raise ValueError("Invalid NVML memory sample for the trainer")
        else:
            shared = True
    return own, shared


def checkpoint_residency(model):
    """Sample Linux page-cache state before launch without touching weight data."""
    if not model or sys.platform != "linux":
        return {}
    import ctypes
    import mmap

    directory = Path(model)
    page = mmap.PAGESIZE
    # mincore defines only the low bit of each result byte.
    low_bit = bytes(value & 1 for value in range(256))
    total = resident = 0
    try:
        mincore = ctypes.CDLL(None).mincore
        mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
        single = directory / "model.safetensors"
        shards = list(directory.glob("model-*-of-*.safetensors"))
        if single.is_file():
            if shards:
                return {}
            shards = [single]
        for path in shards:
            if not path.is_file():
                return {}
            with path.open("rb") as file:
                stat = os.fstat(file.fileno())
                # Linux can return all ones when the caller lacks permission
                # to query residency. Only report our own checkpoints.
                if stat.st_uid != os.geteuid() or not stat.st_size:
                    return {}
                with mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_COPY) as view:
                    pages = (len(view) + page - 1) // page
                    flags = (ctypes.c_ubyte * pages)()
                    address = ctypes.addressof(ctypes.c_char.from_buffer(view))
                    if mincore(address, len(view), flags):
                        return {}
                    total += pages
                    resident += bytes(flags).translate(low_bit).count(1)
    except (AttributeError, OSError, ValueError, OverflowError):
        return {}
    if not total:
        return {}
    return dict(checkpoint_pages=total, resident_pages=resident, page_bytes=page)


def model_load_times(log):
    """Keep older trainer logs usable and reject ambiguous phase timings."""
    times = {}
    for phase, ms in re.findall(
        r"inference_model_load backend=cuda phase=(weight_upload|total) "
        r"(?:weights=\d+ )?elapsed_ms=(\d+)\b",
        log,
    ):
        if phase in times:
            raise ValueError(f"Duplicate model load phase {phase}")
        times[phase] = int(ms)
    if times.get("weight_upload", 0) > times.get("total", float("inf")):
        raise ValueError("Weight upload exceeded total model load time")
    return times


def measure(trainer, job, device=None, *, reference=None):
    """Record CUDA allocations and optionally sample memory and GPU sharing via NVML."""
    config = json.loads(job.read_text())
    if device is not None:
        import pynvml as nvml

        nvml.nvmlInit()
    peak = samples = shared_samples = 0
    try:
        if device is not None:
            handle = nvml.nvmlDeviceGetHandleByIndex(device)
        log = job.parent / "train.log"
        residency = checkpoint_residency(config.get("model_dir"))
        start = time.monotonic_ns()
        with (
            log.open("x") as out,
            subprocess.Popen(
                [trainer, job],
                stdout=out,
                stderr=subprocess.STDOUT,
                env=dict(os.environ, ANTFLY_TRAIN_WINDOW="1"),
            ) as proc,
        ):
            if device is not None:
                while proc.poll() is None:
                    own, shared = gpu_sample(
                        nvml.nvmlDeviceGetComputeRunningProcesses(handle), proc.pid
                    )
                    if own is not None:
                        peak = max(peak, own)
                        samples += 1
                        shared_samples += int(shared)
                    time.sleep(0.05)
            if proc.wait():
                raise RuntimeError(f"Training failed. See {log}")
        wall_ns = time.monotonic_ns() - start
    finally:
        if device is not None:
            nvml.nvmlShutdown()
    text = log.read_text()
    matches = re.findall(
        r"training_window updates=(\d+) elapsed_ns=(\d+) peak_bytes=(\d+)",
        text,
    )
    if len(matches) != 1:
        raise ValueError("Expected one training window")
    updates, elapsed, allocated = map(int, matches[0])
    run = Path(config["output_dir"])
    report = json.loads((run / "report.json").read_text())
    if updates != report["updates"] or min(allocated, elapsed, updates) <= 0:
        raise ValueError("Invalid training measurement")
    result = dict(
        updates=updates, elapsed_ns=elapsed, wall_ns=wall_ns, cuda_peak_bytes=allocated
    )
    result.update(residency)
    result.update(delta_counters(report))
    if times := model_load_times(text):
        result["model_load_ms"] = times
    for counter in ("bf16_forward_projections", "bf16_gradient_projections"):
        if counter in report:
            result[counter] = report[counter]
    if not config.get("vision_train_metrics", True):
        train_keys = ("initial_train", "final_train")
        eval_keys = ("initial_eval", "final_eval")
        if (
            report.get("training_metrics") != "disabled"
            or any(key not in report or report[key] is not None for key in train_keys)
            or not all(isinstance(report.get(key), dict) for key in eval_keys)
            or len(report.get("step_nll", [])) != updates
        ):
            raise ValueError("Invalid report with training metrics disabled")
        result["training_metrics"] = "disabled"
    budget = config.get("vision_cache_mib", 0)
    frozen = report.get("vision_frozen_bytes", 0)
    peak_cache = report.get("vision_cache_peak_bytes", 0)
    if (
        report.get("vision_cache_mib", 0) != budget
        or type(frozen) is not int
        or type(peak_cache) is not int
        or not 0 <= frozen <= peak_cache <= budget * 2**20
    ):
        raise ValueError("Invalid activation cache measurement")
    replay = report.get("decoder_replay_checkpoint_peak_bytes", 0)
    if type(replay) is not int or not 0 <= replay <= 256 * 2**20:
        raise ValueError("Invalid decoder replay workspace measurement")
    result["decoder_replay_checkpoint_peak_bytes"] = replay
    if "vision_frozen_bytes" in report:
        result["vision_frozen_bytes"] = frozen
    if budget:
        result.update(
            {
                key: report[key]
                for key in (
                    "vision_cache_mib",
                    "vision_cache_peak_bytes",
                    "vision_prefix_hits",
                    "decoder_blocks_saved",
                )
            }
        )
    if reference is not None:
        bf16 = config.get("vision_precision") == "bf16"
        compare = compare_bf16 if bf16 else compare_fp32
        result["identical_files"] = compare(
            run, reference, config.get("capture_trajectory", False)
        )
    if device is not None:
        if not peak:
            raise ValueError(
                "No CUDA memory samples for this PID on the requested device"
            )
        result.update(
            nvml_peak_bytes=peak,
            nvml_samples=samples,
            nvml_shared_samples=shared_samples,
        )
    (job.parent / "measurement.json").write_text(json.dumps(result, indent=2))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--trainer", type=Path, required=True)
    parser.add_argument(
        "--cache-mib", type=int, default=0, help="Optional activation cache per GPU"
    )
    parser.add_argument(
        "--timed",
        action="store_true",
        help="Disable trajectory capture for learning timings",
    )
    parser.add_argument(
        "--skip-train-metrics",
        action="store_true",
        help="Skip both full training split scores and retain held-out evaluation",
    )
    parser.add_argument(
        "--reference-run",
        type=Path,
        help="Compare with an uncached run with matching capture and scoring",
    )
    parser.add_argument("--nvml-device", type=int, help="Physical GPU index to sample")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--side", type=int, default=256)
    mode.add_argument(
        "--learning",
        action="store_true",
        help="Train on eight tiles and evaluate twelve unseen tiles",
    )
    args = parser.parse_args()
    job = prepare(
        args.model,
        args.output.resolve(),
        args.side,
        args.learning,
        cache_mib=args.cache_mib,
        timed=args.timed,
        train_metrics=not args.skip_train_metrics,
    )
    print(
        json.dumps(
            measure(
                args.trainer.resolve(),
                job,
                args.nvml_device,
                reference=args.reference_run,
            )
        )
    )
