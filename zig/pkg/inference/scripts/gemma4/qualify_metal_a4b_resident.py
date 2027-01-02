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

"""Screen prefill and decode independently, then qualify a resident M4 Max CLI."""

import argparse
import hashlib
import itertools
import json
import os
from pathlib import Path
import re
import statistics
import struct
import subprocess
import time

from gemma4_metal_long_output import parse_llama_timing
from profile_metal_gemma4_a4b import parse_log


PREFILL = {
    "attention": "ANTFLY_METAL_ENABLE_A4B_FLASH_PREFILL_HD256",
    "rms": "ANTFLY_INFERENCE_METAL_RESIDENT_ORDERED_PREFILL_NORM",
    "scalar32": "ANTFLY_INFERENCE_METAL_SCALAR_NORM_SIMDGROUP",
}
DECODE = {
    "gate": "ANTFLY_INFERENCE_METAL_ROUTED_GATE_FOUR_SIMDGROUPS",
    "down": "ANTFLY_INFERENCE_METAL_ROUTED_DOWN_FOUR_SIMDGROUPS",
}
PHASES = ("prefill_s", "decode_s", "fresh_s")


import sys as _sys
from pathlib import Path as _Path

_sys.path.insert(0, str(_Path(__file__).resolve().parent))
import a4b_env  # noqa: E402


def median_times(runs):
    return {k: statistics.median(r[k] for r in runs) for k in PHASES}


def paired_gaps(native, comparator):
    # Subtract phases within each pair before taking medians. Positive is slower.
    if len(native) != len(comparator):
        raise ValueError("incomplete timing pairs")
    fields = (*PHASES, "outside_phases_s")
    gaps = [
        {key: a[key] - b[key] for key in fields} for a, b in zip(native, comparator)
    ]
    return {
        "native_minus_comparator_s": gaps,
        "median_gap_s": {
            key: statistics.median(g[key] for g in gaps) for key in fields
        },
    }


def configurations(switches):
    return [
        arm
        for n in range(len(switches) + 1)
        for arm in itertools.combinations(switches, n)
    ]


def ns_per_gpu_tick(trace):
    cpu_start, gpu_start, cpu_end, gpu_end, _, _ = trace["calibration"]
    if cpu_end <= cpu_start or gpu_end <= gpu_start:
        raise ValueError("invalid Metal timestamp calibration")
    return (cpu_end - cpu_start) / (gpu_end - gpu_start)


def projection_samples(dest):
    native = parse_log(dest / "profile-native/stderr", 15, True, require_roofline=True)
    native_trace = json.loads((dest / "profile-native/buffers.json").read_text())
    native_scale = ns_per_gpu_tick(native_trace)
    pinned_samples = {"gate-up": [], "down": []}
    trace = json.loads((dest / "profile-fixed/buffers.json").read_text())
    ns_per_tick = ns_per_gpu_tick(trace)
    for buf in trace["buffers"]:
        # Separate gate and up tensors, if present, share the same decode step.
        step = {}
        for encoder in buf["encoders"]:
            label = encoder.get("projection")
            if label in ("a4b-profile-gate-up", "a4b-profile-down"):
                role = label.removeprefix("a4b-profile-")
                if not (
                    encoder["dispatches"]
                    and 0
                    < encoder.get("start_tick", 0)
                    < encoder.get("end_tick", 0)
                    < 2**64 - 1
                ):
                    raise ValueError(f"missing GPU measurement for {label}")
                step[role] = (
                    step.get(role, 0) + encoder["end_tick"] - encoder["start_tick"]
                )
        for role, duration in step.items():
            pinned_samples[role].append(round(duration * ns_per_tick))
    profile = {}
    for role, key in (("gate-up", "moe_gate_up"), ("down", "moe_down")):
        if not pinned_samples[role]:
            raise ValueError(f"pinned layer 15 trace has no {role} samples")
        # The legacy detail record aggregates the entire frame. Compare only
        # the isolated layer-15 encoder counters to the labeled pinned encoders.
        samples = [
            round(int(op["metadata"]["raw_ticks"]) * native_scale)
            for op in native["roofline"]["operations"]
            if op["layer"] == 15 and op["op"] == key
        ]
        if not samples or min(samples) <= 0:
            raise ValueError(f"missing native layer 15 counters for {role}")
        profile[role] = {
            "native_sample_ns": samples,
            "pinned_buffer_ns": pinned_samples[role],
        }
    return profile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "antfly",
        "llama",
        "llama-replay",
        "llama-profile",
        "model",
        "prompt",
        "frozen",
        "prompt-reference",
        "observer",
        "out",
    ):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument(
        "--min-screen-gain-percent",
        type=float,
        default=15,
        help="Minimum phase improvement over the same-package control for full qualification",
    )
    parser.add_argument(
        "--profile-only",
        action="store_true",
        help="Trace the default native and fixed-history pinned paths over 16 output tokens",
    )
    args = parser.parse_args()
    if not 0 <= args.min_screen_gain_percent <= 100:
        parser.error("--min-screen-gain-percent must be between 0 and 100")
    dest = args.out.resolve()
    dest.mkdir(parents=True, exist_ok=False)
    prompt = args.prompt.read_text()
    expected = json.loads(args.frozen.read_text())["token_ids"]
    inputs = json.loads(args.prompt_reference.read_text())["prompt_token_ids"]
    if len(expected) != 512 or len(inputs) != 870:
        raise ValueError(
            "the resident workload requires 870 prompt and 512 frozen output IDs"
        )
    fixed = dest / "history.i32"
    history = expected[:16] if args.profile_only else expected
    fixed.write_bytes(struct.pack(f"<{len(history)}i", *history))
    native = [
        str(args.antfly.resolve()),
        "inference",
        "generate",
        str(args.model),
        prompt,
        "--backend",
        "metal",
        "--mode",
        "eager",
        "--raw-prompt",
        "--ignore-eos",
        "--temperature",
        "0",
        "--max-tokens",
        "512",
        "--a4b-residency-mode",
        "resident",
        "--a4b-memory-budget-mb",
        "14500",
        "--kv-budget-mb",
        "5120",
        "--backend-budget-mb",
        "20480",
        "--combined-budget-mb",
        "40960",
        "--cache-dtype",
        "f16",
        "--print-token-ids",
        "--print-prompt-token-ids",
        "--print-timing",
    ]
    llama = [
        "-m",
        str(args.model),
        "-p",
        prompt,
        "-n",
        "512",
        "--temp",
        "0",
        "--ignore-eos",
        "--no-conversation",
        "-ngl",
        "999",
        "-c",
        "4096",
        "-b",
        "512",
        "-ub",
        "512",
        "-fa",
        "on",
        "-ctk",
        "f16",
        "-ctv",
        "f16",
        "--seed",
        "1",
        "--perf",
        "--no-display-prompt",
        "--no-warmup",
    ]
    clean = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("ANTFLY_", "A4B_", "DYLD_INSERT_LIBRARIES"))
    }
    manifest = {}
    for field in (
        "antfly",
        "llama",
        "llama_replay",
        "llama_profile",
        "model",
        "prompt",
        "frozen",
        "prompt_reference",
        "observer",
    ):
        path = getattr(args, field)
        with path.open("rb") as f:
            h = hashlib.sha256()
            for block in iter(lambda: f.read(8 << 20), b""):
                h.update(block)
        manifest[field] = {"path": str(path.resolve()), "sha256": h.hexdigest()}
    (dest / "inputs.json").write_text(json.dumps(manifest, indent=2))
    switches = PREFILL | DECODE

    def run(
        label, engine, arm=(), profile=False, verify_dispatch=False, output_tokens=512
    ):
        folder = dest / label
        folder.mkdir()
        env = clean.copy()
        if engine == "native":
            env.update({switches[key]: "1" for key in arm})
            env["ANTFLY_INFERENCE_JSON_TOKEN_IDS"] = "1"
            cmd = [*native, "--json-timing", str(folder / "timing.json")]
            cmd[cmd.index("--max-tokens") + 1] = str(output_tokens)
        else:
            binary = args.llama_replay if engine == "fixed" else args.llama
            if profile:
                binary = args.llama_profile
            cmd = [str(binary.resolve()), *llama]
            cmd[cmd.index("-n") + 1] = str(output_tokens)
            if engine == "fixed":
                env.update(
                    ANTFLY_QUALIFICATION_FIXED_RAW_GREEDY="1",
                    ANTFLY_QUALIFICATION_REPLAY_IDS=str(fixed),
                )
        if profile or verify_dispatch:
            env.update(
                DYLD_INSERT_LIBRARIES=str(args.observer.resolve()),
                A4B_METAL_TRACE_PATH=str(folder / "buffers.json"),
            )
            if engine == "native" and profile:
                env.update(
                    ANTFLY_METAL_TRACE_DISPATCH_PROFILE="1",
                    ANTFLY_METAL_STAGE_TIMING="1",
                    ANTFLY_METAL_STAGE_TIMING_A4B_DETAIL="1",
                    ANTFLY_METAL_STAGE_TIMING_ROOFLINE="1",
                    ANTFLY_METAL_STAGE_TIMING_A4B_LAYER="15",
                    ANTFLY_METAL_STAGE_TIMING_DECODE_START="8",
                    ANTFLY_METAL_STAGE_TIMING_DECODE_STRIDE="64",
                    ANTFLY_METAL_STAGE_TIMING_DECODE_MAX="8",
                    ANTFLY_METAL_STAGE_TIMING_LOG_FRAMES="1",
                    ANTFLY_METAL_TRACE_DECODER_RUNTIME_DECODE="1",
                    ANTFLY_GEN_STAGE_DEBUG="1",
                )
        with args.model.open("rb") as f:
            while f.read(8 << 20):
                pass
        with (
            (folder / "stdout").open("wb") as out,
            (folder / "stderr").open("wb") as err,
        ):
            start = time.monotonic()
            cmd, stage_env = a4b_env.split(cmd, env)
            subprocess.run(
                cmd, env=stage_env, stdout=out, stderr=err, timeout=600, check=True
            )
            elapsed = time.monotonic() - start
        log = (folder / "stderr").read_text()
        if engine == "native":
            data = json.loads((folder / "timing.json").read_text())
            got = data["token_ids"]
            observed_inputs = list(
                map(
                    int,
                    re.findall(
                        r"\d+", re.search(r"(?m)^prompt_token_ids: (.+)$", log)[1]
                    ),
                )
            )
            t = data["timing_ms"]
            pre, dec = t["prefill_inner"] / 1000, t["decode_inner"] / 1000
        else:
            t = parse_llama_timing(log, folder / "stderr")
            if (t.prompt_tokens, t.eval_runs) != (870, output_tokens - 1):
                raise ValueError(f"{label}: wrong workload")
            pre, dec = t.prompt_ms / 1000, t.eval_ms / 1000
            got = observed_inputs = None
            if engine == "fixed":
                got = list(map(int, re.findall(r"qualification_output_id (\d+)", log)))
                observed_inputs = list(
                    map(
                        int,
                        re.search(r"(?m)^qualification_prompt_ids: ([\d ]+)$", log)[
                            1
                        ].split(),
                    )
                )
        if observed_inputs is not None and observed_inputs != inputs:
            raise ValueError(f"{label}: prompt IDs changed")
        if engine == "fixed" and got != expected[:output_tokens]:
            raise ValueError(f"{label}: fixed-token replay failed")
        row = dict(
            engine=engine,
            switches=arm,
            output_tokens=output_tokens,
            correct=got == expected[:output_tokens] if got is not None else None,
            prefill_s=pre,
            decode_s=dec,
            fresh_s=elapsed,
            outside_phases_s=elapsed - pre - dec,
        )
        (folder / "receipt.json").write_text(json.dumps(row, indent=2))
        return row

    def trace_projections(selected, output_tokens):
        for engine in ("native", "fixed"):
            row = run(
                f"profile-{engine}",
                engine,
                selected if engine == "native" else (),
                profile=True,
                output_tokens=output_tokens,
            )
            if (
                not row["correct"]
                or not (dest / f"profile-{engine}" / "buffers.json").is_file()
            ):
                raise ValueError(
                    f"{engine}: missing fixed-history trace or incorrect output"
                )
        profile = projection_samples(dest)
        (dest / "layer-15-projections.json").write_text(json.dumps(profile, indent=2))

    if args.profile_only:
        trace_projections((), len(history))
        return

    # Prove the public binary reached each requested launch geometry.
    def inspect_dispatch(label, arm):
        run(label, "native", arm, verify_dispatch=True, output_tokens=2)
        buffers = json.loads((dest / label / "buffers.json").read_text())["buffers"]
        dispatches = [
            d for b in buffers for e in b["encoders"] for d in e["dispatches"]
        ]
        schedules = {}
        for suffix, key in (("gate_up", "gate"), ("down", "down")):
            widths = {
                d[4]
                for d in dispatches
                if d[0] == "antfly_q4_0_linear_id_a4b_" + suffix
            }
            if widths not in ({64}, {128}):
                raise ValueError(
                    f"{label}: ambiguous {key} threadgroup widths {widths}"
                )
            schedules[key] = widths == {128}
        observed_rms = any(
            d[:3] == ["antfly_apply_rms_norm_rows", 32, 870] for d in dispatches
        )
        observed_flash = any(
            d[0] == "antfly_paged_attention_prefill_flash_generated_msl_v1"
            for d in dispatches
        )
        schedules.update(
            rms=observed_rms,
            scalar32=any(
                d[:5] == ["antfly_apply_rms_norm_rows", 870, 1, 1, 32]
                for d in dispatches
            ),
            attention=observed_flash,
        )
        return schedules

    observed = {"dispatch-default": inspect_dispatch("dispatch-default", ())}
    candidates = inspect_dispatch("dispatch-candidates", tuple(switches))
    observed["dispatch-candidates"] = candidates
    # Ordered row normalization takes precedence over the scalar launch.
    # Test the scalar switch alone when that precedence masks its geometry.
    if candidates["rms"] and not candidates["scalar32"]:
        observed["dispatch-scalar32"] = inspect_dispatch(
            "dispatch-scalar32", ("scalar32",)
        )
    (dest / "dispatch.json").write_text(json.dumps(observed, indent=2))
    changed = {
        key
        for key in switches
        if any(schedule[key] for schedule in observed.values())
        and not observed["dispatch-default"][key]
    }
    gains = {}
    first_gains = {}
    selected = ()
    improved_phases = []
    for group, phase, cap in ((PREFILL, "prefill_s", 1), (DECODE, "decode_s", 64)):
        arms = [arm for arm in configurations(group) if set(arm) <= changed]
        if len(arms) == 1:
            continue
        screens = {arm: [] for arm in arms}
        for arm in arms:
            label = f"screen-{phase}-0-{'-'.join(arm) or 'default'}"
            screens[arm].append(run(label, "native", arm, output_tokens=cap))
        baseline = screens[()][0]
        if not baseline["correct"] or baseline[phase] <= 0:
            raise ValueError(f"invalid {phase} control")
        first_gains[phase] = {
            "+".join(arm): 100 * (1 - screens[arm][0][phase] / baseline[phase])
            for arm in arms
            if arm
        }
        contenders = [
            arm
            for arm in arms
            if arm
            and screens[arm][0]["correct"]
            and first_gains[phase]["+".join(arm)] > 0
            and first_gains[phase]["+".join(arm)] >= args.min_screen_gain_percent
        ]
        if not contenders:
            continue
        # HD256 attention previously diverged at token 17. Exercise that prefix
        # during the confirmation we already run for a fast prefill candidate.
        confirmation_cap = 32 if phase == "prefill_s" else cap
        for arm in [*reversed(contenders), ()]:
            label = f"screen-{phase}-1-{'-'.join(arm) or 'default'}"
            screens[arm].append(
                run(label, "native", arm, output_tokens=confirmation_cap)
            )
        if not all(r["correct"] for r in screens[()]):
            raise ValueError("control failed the frozen prefix")
        control = median_times(screens[()])[phase]
        if control <= 0:
            raise ValueError(f"missing {phase} measurement")
        eligible = [
            arm for arm in contenders if all(r["correct"] for r in screens[arm])
        ]
        gains[phase] = {
            "+".join(arm): 100 * (1 - median_times(screens[arm])[phase] / control)
            for arm in eligible
        }
        if eligible:
            best = max(eligible, key=lambda a: gains[phase]["+".join(a)])
            gain = gains[phase]["+".join(best)]
            if gain > 0 and gain >= args.min_screen_gain_percent:
                selected += best
                improved_phases.append(phase)

    screen = dict(
        selected=selected,
        gains_percent=gains,
        first_screen_gains_percent=first_gains,
        min_screen_gain_percent=args.min_screen_gain_percent,
    )

    def finish_screen(status):
        screen["status"] = status
        (dest / "comparison.json").write_text(json.dumps(screen, indent=2))
        print(json.dumps(screen, indent=2))

    if not selected:
        finish_screen("below_screen_threshold")
        return
    pairs = {"native": [], "pinned": []}
    for rep in range(5):
        for engine in ("native", "pinned") if rep % 2 == 0 else ("pinned", "native"):
            r = run(
                f"pair-{rep}-{engine}", engine, selected if engine == "native" else ()
            )
            if engine == "native" and not r["correct"]:
                finish_screen("diverged_at_512")
                return
            pairs[engine].append(r)
        if rep == 0 and not any(
            pairs["native"][0][phase] < pairs["pinned"][0][phase]
            for phase in improved_phases
        ):
            screen["natural"] = paired_gaps(pairs["native"], pairs["pinned"])
            finish_screen("behind_pinned_on_pilot")
            return
        # Three losses put a majority win out of reach in a five-pair trial.
        if all(
            sum(a[phase] >= b[phase] for a, b in zip(pairs["native"], pairs["pinned"]))
            >= 3
            for phase in improved_phases
        ):
            screen["natural"] = paired_gaps(pairs["native"], pairs["pinned"])
            finish_screen("no_target_phase_can_win_majority")
            return
    med = {k: median_times(v) for k, v in pairs.items()}
    result = dict(
        **screen,
        natural=paired_gaps(pairs["native"], pairs["pinned"]),
        medians=med,
        median_wins={k: med["native"][k] < med["pinned"][k] for k in PHASES},
        pair_wins={
            k: sum(a[k] < b[k] for a, b in zip(pairs["native"], pairs["pinned"]))
            for k in PHASES
        },
    )
    (dest / "comparison.json").write_text(json.dumps(result, indent=2))
    replay = {"native": [], "fixed": []}
    for rep in range(3):
        for engine in ("native", "fixed") if rep % 2 == 0 else ("fixed", "native"):
            row = run(
                f"replay-{rep}-{engine}", engine, selected if engine == "native" else ()
            )
            if not row["correct"]:
                raise ValueError("native and replay histories differ")
            replay[engine].append(row)
    result["fixed_history"] = paired_gaps(replay["native"], replay["fixed"])
    (dest / "comparison.json").write_text(json.dumps(result, indent=2))
    trace_projections(selected, 512)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
