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

"""Replay one/eight broad and sparse candidate lists with the standalone Zig scorer."""

import argparse
import json
import re
import subprocess
from pathlib import Path

from passage_rerank_oracle import score_plan, verify

OPENING_ARRIVALS_NS = (
    0,
    507116079,
    1077898026,
    1632941008,
    2248468876,
    2866024971,
    3379991055,
    4010811806,
)


def device_stats(lines, device, *, before=False):
    for line in lines:
        fields = line.split()
        if fields and fields[0] == device:
            # Linux can list the throttled device in a new cgroup before
            # accounting its first operation. Reject partial counter records.
            if before and len(fields) == 1:
                return (0, 0)
            values = dict(x.split("=") for x in fields[1:])
            if not {"rios", "rbytes"} <= values.keys():
                raise ValueError(f"incomplete I/O counters for {device}")
            return int(values["rios"]), int(values["rbytes"])
    return None


def device_read_delta(before_lines, after_lines, device):
    prior = device_stats(before_lines, device, before=True)
    after = device_stats(after_lines, device)
    # A fresh cgroup may acquire its first device entry during the cold wave.
    if after is None:
        raise ValueError(f"missing post-wave I/O counters for {device}")
    prior = prior or (0, 0)
    if any(end < start for start, end in zip(prior, after)):
        raise ValueError(f"I/O counters decreased for {device}")
    return after[0] - prior[0], after[1] - prior[1]


def parse_wave(lines, device, ordinal, *, scheduled=False):
    header = (
        re.fullmatch(r"WAVE warm=(?:true|false) ns=(\d+)", lines[0]) if lines else None
    )
    if header is None:
        raise ValueError("missing or invalid wave summary")
    wave_ns = int(header[1])
    first, second = lines.index("BEFORE"), lines.index("AFTER")
    reads, size = device_read_delta(
        lines[first + 1 : second], lines[second + 1 :], device
    )
    queries = [
        dict(p.split("=") for p in line.split()[1:])
        for line in lines
        if line.startswith("QUERY ")
    ]
    # Older standalone binaries only recorded timings and device I/O.
    peaks = [
        int(line.removeprefix("MEMORY peak_rss_bytes="))
        for line in lines
        if line.startswith("MEMORY peak_rss_bytes=")
    ]
    if len(peaks) > 1 or any(value <= 0 for value in peaks):
        raise ValueError("invalid peak RSS receipt")
    elapsed = {int(q["ordinal"]): int(q["ns"]) for q in queries}
    if (
        len(elapsed) != len(queries)
        or ordinal not in elapsed
        or any(not 0 < ns <= wave_ns for ns in elapsed.values())
    ):
        raise ValueError("invalid query duration or ordinal in wave")
    response = elapsed.copy()
    if scheduled:
        arrivals = [
            dict(p.split("=") for p in line.split()[1:])
            for line in lines
            if line.startswith("ARRIVAL ")
        ]
        if (
            len(arrivals) != 8
            or set(elapsed) != set(range(8))
            or {int(a["ordinal"]) for a in arrivals} != set(elapsed)
        ):
            raise ValueError("missing scheduled arrivals")
        for a in arrivals:
            i, planned, actual, latency = (
                int(a[key])
                for key in ("ordinal", "planned_ns", "actual_ns", "response_ns")
            )
            if (
                planned != OPENING_ARRIVALS_NS[i]
                or actual < planned
                or actual + elapsed[i] > wave_ns
                or latency != actual - planned + elapsed[i]
            ):
                raise ValueError("inconsistent scheduled response time")
            response[i] = latency
    return {
        "peak_rss_bytes": peaks[0] if peaks else None,
        "wave_s": wave_ns / 1e9,
        "slowest_s": max(response.values()) / 1e9,
        "slowest_service_s": max(elapsed.values()) / 1e9,
        "same_caller_s": response[ordinal] / 1e9,
        "reads": reads,
        "read_bytes": size,
    }


def reproduces(rows):
    broad = [r for r in rows if r["shape"] == "broad" and r["width"] == 8]
    alone = [
        r["cold"]["same_caller_s"]
        for r in rows
        if r["shape"] == "broad" and r["width"] == 1
    ]
    sparse = [r for r in rows if r["shape"] == "sparse" and r["width"] == 8]
    return (
        len(alone) == len(broad) == len(sparse) == 2
        and all(
            r["cold"]["slowest_s"] > 5
            and r["cold"]["wave_s"] > 5
            and r["cold"]["same_caller_s"] > 2 * max(alone)
            and 3500 <= r["cold"]["reads"] <= 8500
            and r["warm"]["slowest_s" if r.get("scheduled") else "wave_s"] < 1
            and r["warm"]["reads"] <= 16
            for r in broad
        )
        and all(
            r["cold"]["slowest_s" if r.get("scheduled") else "wave_s"] < 1
            and r["cold"]["reads"] <= 16
            for r in sparse
        )
    )


def run(
    binary, fixture, output, device, *, shared_locations=False, opening_arrivals=False
):
    limits = Path("/sys/fs/cgroup/io.max").read_text().splitlines()
    if not any(
        line.split()[0] == device and "riops=300" in line.split()[1:]
        for line in limits
        if line.strip()
    ):
        raise ValueError(f"expected a 300 read IOPS limit on {device}")
    output.mkdir(parents=True, exist_ok=False)
    rows = []
    for shape in ("broad", "sparse"):
        manifest = fixture / (("shared-" if shared_locations else "") + shape + ".json")
        plan = json.loads(manifest.read_text())
        ordinal = plan["queries"][0]["ordinal"]
        for i, width in enumerate((1, 8, 8, 1)):
            scheduled = opening_arrivals and width == 8
            path = output / f"{shape}-{i}-w{width}.log"
            with path.open("x") as f:
                subprocess.run(
                    [
                        str(binary),
                        str(manifest),
                        "native",
                        *([str(ordinal)] if width == 1 else []),
                        *(["--opening-arrivals"] if scheduled else []),
                    ],
                    stdout=f,
                    stderr=subprocess.STDOUT,
                    check=True,
                )
            data = path.read_text().splitlines()
            boundary = next(
                i for i, line in enumerate(data) if line.startswith("WAVE warm=true ")
            )
            row = {
                "shape": shape,
                "width": width,
                "scheduled": scheduled,
                "receipt": path.name,
                "cold": parse_wave(
                    data[:boundary], device, ordinal, scheduled=scheduled
                ),
                "warm": parse_wave(
                    data[boundary:], device, ordinal, scheduled=scheduled
                ),
            }
            rows.append(row)
            print(json.dumps(row), flush=True)
    for shape in ("broad", "sparse"):
        plan = json.loads((fixture / (shape + ".json")).read_text())
        with Path(plan["paths"][0]).open("rb") as f:
            expected = score_plan(plan, f)
        for r in rows:
            if r["shape"] == shape:
                with (output / r["receipt"]).open() as stream:
                    verify(
                        stream,
                        (
                            expected
                            if r["width"] == 8
                            else {
                                plan["queries"][0]["ordinal"]: expected[
                                    plan["queries"][0]["ordinal"]
                                ]
                            }
                        ),
                    )
    return rows


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary", type=Path)
    p.add_argument("fixture", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--device", required=True, help="Linux data device major:minor")
    p.add_argument("--require-slow-control", action="store_true")
    p.add_argument(
        "--shared-locations",
        action="store_true",
        help="use shared opening payload addresses while keeping the original oracle",
    )
    p.add_argument(
        "--opening-arrivals",
        action="store_true",
        help="replay the frozen opening dispatch intervals in eight-reader waves",
    )
    args = p.parse_args()
    rows = run(
        args.binary.resolve(),
        args.fixture,
        args.output,
        args.device,
        shared_locations=args.shared_locations,
        opening_arrivals=args.opening_arrivals,
    )
    result = {"rankings_verified": True, "slow_control_reproduced": reproduces(rows)}
    (args.output / "summary.json").write_text(
        json.dumps(dict(result, waves=rows), indent=2) + "\n"
    )
    print(json.dumps(result), flush=True)
    if args.require_slow_control and not result["slow_control_reproduced"]:
        raise SystemExit(1)
