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

"""Compare raw routed-FFN state and measure selector-to-scatter Metal submissions."""

import argparse
import hashlib
import json
import struct
from collections import Counter
from pathlib import Path


def compare_snapshots(host, device, rows):
    expected = (host / f"{rows}.bin").read_bytes()
    actual = (device / f"{rows}.bin").read_bytes()
    routes = rows * 8
    sizes = (routes, routes, routes, rows * 2816)
    if len(expected) != 4 * sum(sizes) or len(actual) != len(expected):
        raise ValueError(f"{rows} rows: snapshot size mismatch")
    route_ids = memoryview(expected)[: 4 * routes].cast("I")
    for start in range(0, routes, 8):
        group = route_ids[start : start + 8]
        if max(group) >= 128 or len(set(group)) != 8:
            raise ValueError(
                f"{rows} rows: invalid selected experts in token {start // 8}"
            )
    result = {}
    offset = 0
    for name, words in zip(
        ("expert_ids", "weights", "grouped_scaled_weights", "post_scatter"), sizes
    ):
        end = offset + words * 4
        a, b = memoryview(expected)[offset:end], memoryview(actual)[offset:end]
        if a != b:
            index = next(
                i for i, (x, y) in enumerate(zip(a.cast("I"), b.cast("I"))) if x != y
            )
            raise ValueError(
                f"{rows} rows: {name} differs at word {index}, host={a.cast('I')[index]:08x} device={b.cast('I')[index]:08x}"
            )
        if name == "post_scatter" and not any(a.cast("I")):
            raise ValueError(f"{rows} rows: empty post-scatter output")
        result[name] = {"words": words, "sha256": hashlib.sha256(a).hexdigest()}
        offset = end
    return result


def trace_summary(path, required, paired=False):
    trace = json.loads(path.read_text())
    buffers = sorted(trace["buffers"], key=lambda b: b["gpu_start"])
    c0, g0, c1, g1, _, _ = trace["calibration"]
    seconds_per_tick = (c1 - c0) / (g1 - g0) * 1e-9
    # The package only evaluates the vocabulary for the last prompt chunk.
    # Decode uses the same vocabulary kernel; identify the prompt by its
    # embedding and selector widths before accepting the end marker.
    chunks = []
    selector_rows = Counter()
    last = None
    for i, b in enumerate(buffers):
        for j, e in enumerate(b["encoders"]):
            for name, width, *_ in e["dispatches"]:
                if name == "termite_q6_k_get_rows":
                    chunks.append((i, width))
                if "moe_route_select" in name:
                    selector_rows[width] += 1
                if (
                    name == "termite_q6_k_linear_1x_reduce_nbodd_nr4_nsg1"
                    and width == 65536
                    and selector_rows[166] == 30
                ):
                    last = (i, j)
                    break
            if last is not None:
                break
        if last is not None:
            break
    if (
        last is None
        or [width for _, width in chunks] != [896 * 2816] * 4 + [166 * 2816]
        or selector_rows != {896: 120, 166: 30}
    ):
        raise ValueError(
            "missing expected five prompt chunks or final prefill vocabulary projection"
        )
    first_buffer = chunks[0][0]
    last_buffer, last_encoder = last
    buffers = buffers[first_buffer : last_buffer + 1]
    buffers[-1] = dict(
        buffers[-1], encoders=buffers[-1]["encoders"][: last_encoder + 1]
    )
    end = buffers[0]["gpu_end"]
    gaps = 0.0
    for b in buffers[1:]:
        gaps += max(0.0, b["gpu_start"] - end)
        end = max(end, b["gpu_end"])
    chains = 0
    selectors = 0
    families = Counter()
    measured = Counter()
    missing = Counter()
    for buffer in buffers:
        encoders = buffer["encoders"]
        names = [
            dispatch[0] for encoder in encoders for dispatch in encoder["dispatches"]
        ]
        starts = [i for i, name in enumerate(names) if "moe_route_select" in name]
        selectors += len(starts)
        for i, start in enumerate(starts):
            end = starts[i + 1] if i + 1 < len(starts) else len(names)
            span = names[start:end]
            if "index_expert_routes" not in span:
                continue
            required_stages = (
                "index_expert_routes",
                "compact_expert_runs",
                "scatter_sorted_routes",
                "write_q4_projection_directory",
                "prepare_eight_route_scatter",
                *(
                    ("q4_0_f32_routed_pair_32x64",)
                    if paired
                    else ("q4_0_f32_routed_projection_32x64",) * 2
                ),
                "q4_0_routed_short_pair",
                "q4_0_f32_grouped_projection_32x64",
                "termite_moe_scatter_add",
            )
            cursor = 0
            for stage in required_stages:
                cursor = span.index(stage, cursor) + 1
            chains += 1
        for encoder in encoders:
            names = [d[0] for d in encoder["dispatches"]]
            if not names:
                continue
            if all(
                n
                in {
                    "q4_0_f32_routed_projection_32x64",
                    "q4_0_f32_routed_pair_32x64",
                    "q4_0_f32_grouped_projection_32x64",
                    "q4_0_routed_short_projection",
                    "q4_0_routed_short_pair",
                }
                for n in names
            ):
                group = names[0] if len(set(names)) == 1 else "mixed_expert_projection"
            elif set(names) == {"termite_moe_scatter_add"}:
                group = "expert_scatter"
            else:
                continue
            begin, end = encoder.get("start_tick", 0), encoder.get("end_tick", 0)
            if not 0 < begin < end < 2**64 - 1:
                if (
                    group in {"q4_0_routed_short_projection", "q4_0_routed_short_pair"}
                    and begin == end == 0
                ):
                    missing[group] += 1
                    continue
                raise ValueError(f"missing {group} encoder timestamps")
            families[group] += end - begin
            measured[group] += 1
    if selectors != 150:
        raise ValueError(
            f"{path}: found {selectors} prefill selectors, expected 30 layers in five chunks"
        )
    if chains != required:
        raise ValueError(
            f"{path}: found {chains} complete in-buffer chains, expected {required}"
        )
    return {
        "prefill_selectors": selectors,
        "complete_chains": chains,
        "prefill_command_buffers": len(buffers),
        "inter_buffer_gaps_ms": 1000 * gaps,
        "single_family_encoder_ms": {
            k: v * seconds_per_tick * 1000 for k, v in families.items()
        },
        "single_family_encoder_counts": measured,
        "short_encoders_without_timestamps": missing,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", type=Path, help="host-routing snapshot directory")
    parser.add_argument("device", type=Path, help="device-routing snapshot directory")
    parser.add_argument("--device-trace", type=Path)
    parser.add_argument("--host-trace", type=Path)
    parser.add_argument(
        "--trajectory",
        nargs=3,
        action="append",
        type=Path,
        metavar=("FROZEN", "HOST", "DEVICE"),
        help="compare packaged CLI token IDs to the frozen timing JSON, repeat for each prompt",
    )
    parser.add_argument(
        "--expect-paired",
        action="store_true",
        help="require the paired gate/up matrix dispatch in every device route chain",
    )
    args = parser.parse_args()
    if args.expect_paired and not args.device_trace:
        parser.error("--expect-paired requires --device-trace")
    if struct.pack("=I", 1) != struct.pack("<I", 1):
        raise ValueError("snapshot inspection requires little-endian words")
    result = {str(n): compare_snapshots(args.host, args.device, n) for n in [896, 166]}
    if args.trajectory:
        result["trajectories"] = []
        for frozen, host, device in args.trajectory:
            expected = json.loads(frozen.read_text())["token_ids"]
            if len(expected) != 512:
                raise ValueError(f"{frozen}: expected 512 frozen IDs")
            for path in (host, device):
                actual = json.loads(path.read_text())["token_ids"]
                if actual != expected:
                    index = next(
                        (i for i, (x, y) in enumerate(zip(expected, actual)) if x != y),
                        min(len(expected), len(actual)),
                    )
                    raise ValueError(
                        f"{path}: frozen trajectory differs at zero-based index {index}"
                    )
            result["trajectories"].append(
                {
                    "frozen": str(frozen),
                    "tokens": len(expected),
                    "sha256_i32le": hashlib.sha256(
                        struct.pack("<512i", *expected)
                    ).hexdigest(),
                }
            )
    if args.host_trace:
        result["host_trace"] = trace_summary(args.host_trace, 0)
    if args.device_trace:
        result["device_trace"] = trace_summary(
            args.device_trace, 150, args.expect_paired
        )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
