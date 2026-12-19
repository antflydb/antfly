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

import hashlib
import math
from enum import IntEnum
from pathlib import Path
import re
from random import Random
from statistics import median
import sys

ORDER = (0, 1, 1, 0, 1, 0, 0, 1)


def parse(path, flag):
    lines = path.read_text().splitlines()

    def match(pattern):
        matches = [m for line in lines if (m := re.match(pattern, line))]
        if len(matches) != 1:
            raise ValueError(f"{path}: expected one match for {pattern}")
        return matches[0]

    def field(prefix, key):
        line = match(prefix)[0]
        return int(
            dict(item.split("=", 1) for item in line.split() if "=" in item)[key]
        )

    match(r"^quick_reopen_and_search_us=\d+ ordered_hash=e7906771abc533b0$")
    match(r"^oom_kill 0$")
    raw = len(lines) >= 3 and bool(re.fullmatch(r"\d+ \d+", lines[1]))
    if raw:
        # Direct container receipts concatenate io.max, cpu.max, memory.max,
        # the driver output, memory.peak and memory.events, in that order.
        cpu = re.fullmatch(r"(\d+) (\d+)", lines[1])
        if not cpu or not lines[2].isdigit():
            raise ValueError(f"{path}: invalid cgroup headers")
        limit = int(lines[2])
        peak = int(lines[lines.index(match(r"^low \d+$")[0]) - 1])
    else:
        cpu = match(r"^quota=(\d+) period=(\d+)$")
        limit = int(match(rf"^memory_limit=(\d+) edges={flag}$")[1])
        peak = int(match(r"^peak_bytes=(\d+)$")[1])
    if not int(cpu[2]) or int(cpu[1]) != 4 * int(cpu[2]):
        raise ValueError(f"{path}: expected four CPUs")
    match(r"^\d+:\d+ .*riops=300 ")
    samples = int(match(r"^quick phase=published queries=(2048|16384) ")[1])
    for phase in ("before", "fragmented", "published"):
        match(rf"^quick phase={phase} queries={samples} ")
    match(r"^quick phase=write_batch queries=192 ")
    segments = [s for s in lines if s.startswith("quick_build ")]
    if len(segments) != 2:
        raise ValueError(f"{path}: expected a full and a delta checkpoint")
    size = int(re.search(r" bytes=(\d+)", segments[-1])[1])
    if size <= 8 * 1024 * 1024:
        raise ValueError(f"{path}: segment under small-output threshold")
    hints = int(
        match(
            r"^info: dense posting checkpoint published .*kind=delta .* edge_hint_bytes=(\d+) "
        )[1]
    )
    if bool(hints) != bool(flag):
        raise ValueError(f"{path}: expected retention policy was not exercised")
    metrics = {
        "before p95 us": field(r"^quick phase=before .*", "p95_us"),
        "rows/s": field(r"^quick_ingest .*", "rows_s"),
        "write p99 us": field(r"^quick phase=write_batch .*", "p99_us"),
        "write p95 us": field(r"^quick phase=write_batch .*", "p95_us"),
        "checkpoint ms": field(r"^quick_io stage=checkpoint .*", "elapsed_ns") / 1e6,
        "checkpoint reads": field(r"^quick_io stage=checkpoint .*", "reads"),
        "checkpoint MiB read": field(r"^quick_io stage=checkpoint .*", "read_bytes")
        / 2**20,
        "checkpoint MiB written": field(
            r"^quick_io stage=checkpoint .*", "written_bytes"
        )
        / 2**20,
        "published first ms": field(r"^quick_io stage=published_first .*", "elapsed_ns")
        / 1e6,
        "published repeat ms": field(
            r"^quick_io stage=published_repeat .*", "elapsed_ns"
        )
        / 1e6,
        "reopen ms": int(match(r"^quick_reopen_and_search_us=(\d+) ")[1]) / 1000,
        "peak MiB": peak / 2**20,
        "limit events": int(match(r"^max (\d+)$")[1]),
    }
    if not raw:
        metrics["pages reclaimed"] = int(match(r"^pgsteal (\d+)$")[1])
    if samples == 2048:
        phases = ("ingest", "fragmented", "consolidating", "published")
    else:
        phases = ("fragmented", "published")
        if any(
            re.match(r"^quick phase=(ingest|consolidating) ", line) for line in lines
        ):
            raise ValueError(f"{path}: unexpected concurrent reader")
    for phase in phases:
        metrics[phase + " p95 us"] = field(rf"^quick phase={phase} .*", "p95_us")
    if any(line.startswith("quick_cpu ") for line in lines):
        for phase in ("before", "fragmented", "published"):
            metrics[phase + " CPU us/query"] = field(
                rf"^quick_cpu phase={phase} queries={samples} .*", "cpu_ns"
            ) / (samples * 1000)
    if any(line.startswith("quick_memory ") for line in lines):
        for phase in ("before", "fragmented", "published", "reopened"):
            metrics[phase + " anon MiB"] = (
                field(rf"^quick_memory phase={phase} .*", "anon_kib") / 1024
            )
    return limit, size, metrics


class Decision(IntEnum):
    PASS = 0
    INCONCLUSIVE = 1
    CONFIRMED_REGRESSION = 2

    def exit_code(self):
        return (0, 2, 1)[self.value]


def classify(low, high, *, throughput=False):
    if not math.isfinite(low) or not math.isfinite(high) or low > high:
        raise ValueError("Invalid confidence interval")
    if throughput:
        low, high = -high, -low
    # Subtracting one from a floating point ratio can move an exact tie.
    if high < 0.05 - 1e-12:
        return Decision.PASS
    if low > 0.05 + 1e-12:
        return Decision.CONFIRMED_REGRESSION
    return Decision.INCONCLUSIVE


def paired_order(text):
    order = tuple(map(int, text.split()))
    if (
        len(order) != 40
        or order[::2].count(1) != 10
        or any({a, b} != {0, 1} for a, b in zip(order[::2], order[1::2]))
    ):
        raise ValueError("Expected 20 adjacent pairs, ten in each direction")
    return order


def paired_interval(values, order):
    """Resample whole trials in pairs within each randomized order stratum."""
    if len(values) != len(order) or any(v <= 0 for v in values):
        raise ValueError("Invalid observations")
    strata = [[], []]
    for i in range(0, len(values), 2):
        first = order[i]
        strata[first].append((values[i + first], values[i + 1 - first]))
    rng = Random(20261217)
    ratios = []
    for _ in range(10000):
        pairs = [pair for group in strata for pair in rng.choices(group, k=len(group))]
        off, on = zip(*pairs)
        ratios.append(median(on) / median(off) - 1)
    ratios.sort()
    return ratios[249], ratios[9749]


def validate_trial(text, flag):
    lines = text.splitlines()
    if lines.count("benchmark_exit=0") != 1 or any(
        line.startswith(("quick_live ", "quick_edges ")) for line in lines
    ):
        raise ValueError("Incomplete or instrumented timing trial")
    full = re.findall(
        r"^info: dense posting checkpoint published .*kind=full .* edge_hint_bytes=(\d+) ",
        text,
        re.M,
    )
    if len(full) != 1 or bool(int(full[0])) != bool(flag):
        raise ValueError("Wrong seed retention policy")


def summarize(folder):
    checksums = {}
    for line in (folder / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split(None, 1)
        checksums[name] = digest
    order = ORDER
    if "order" in checksums:
        schedule = (folder / "order").read_bytes()
        if hashlib.sha256(schedule).hexdigest() != checksums["order"]:
            raise ValueError("Order checksum mismatch")
        if tuple(map(int, schedule.split())) != ORDER:
            order = paired_order(schedule.decode())
    elif (folder / "order").exists():
        raise ValueError("Missing order checksum")
    paired = order != ORDER
    if paired:
        binary = folder / "binary.sha256"
        if hashlib.sha256(binary.read_bytes()).hexdigest() != checksums.get(
            binary.name
        ):
            raise ValueError("Binary identity checksum mismatch")
        if not re.fullmatch(r"[a-f0-9]{64}  .+", binary.read_text().strip()):
            raise ValueError("Malformed binary identity")
    policies = set()
    for i, flag in enumerate(order, 1):
        path = folder / f"{i}-{flag}.log"
        if hashlib.sha256(path.read_bytes()).hexdigest() != checksums.get(path.name):
            raise ValueError(f"{path}: missing or invalid checksum")
        if paired:
            validate_trial(path.read_text(), flag)
        policy = re.findall(
            r"^quick_allocator process=(true|false)$", path.read_text(), re.M
        )
        if len(policy) > 1:
            raise ValueError(f"{path}: ambiguous allocator")
        policies.add(policy[0] if policy else "legacy")
    if len(policies) != 1:
        raise ValueError("mixed allocator policies")
    series = [
        parse(folder / f"{i}-{flag}.log", flag) for i, flag in enumerate(order, 1)
    ]
    if len({(limit, size) for limit, size, _ in series}) != 1:
        raise ValueError("Mixed limits or unequal segment sizes")
    if any(row.keys() != series[0][2].keys() for _, _, row in series):
        raise ValueError("mixed instrumentation")
    if paired and (
        policies != {"true"}
        or "ingest p95 us" in series[0][2]
        or series[0][0] != 8 * 2**30
        or "published CPU us/query" not in series[0][2]
    ):
        raise ValueError(
            "Expected steady process-allocator trials with CPU metrics at 8 GiB"
        )
    print("process allocator", policies.pop())
    print(folder, "limit bytes", series[0][0], "segment bytes", series[0][1])
    print("metric                     off         on     change")
    decision = Decision.PASS if paired else Decision.INCONCLUSIVE
    for key in series[0][2]:
        off, on = (
            median(row[key] for (_, _, row), arm in zip(series, order) if arm == flag)
            for flag in (0, 1)
        )
        delta = f"{(on / off - 1):+.1%}" if off else "n/a"
        print(f"{key:24} {off:9.2f} {on:9.2f} {delta:>9}")
    if paired:
        for metric in (
            "before p95 us",
            "fragmented p95 us",
            "before CPU us/query",
            "fragmented CPU us/query",
            "published CPU us/query",
            "published p95 us",
            "rows/s",
        ):
            low, high = paired_interval([row[metric] for _, _, row in series], order)
            print(f"{metric} paired 95% [{low:+.2%}, {high:+.2%}]")
            if metric in ("published p95 us", "rows/s"):
                status = classify(low, high, throughput=metric == "rows/s")
                print(metric, status.name)
                decision = max(decision, status)
    print("paired" if paired else "screen", decision.name)
    return decision


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: summarize_hbc_edges.py SERIES_DIR ...")
    results = [summarize(Path(arg)) for arg in sys.argv[1:]]
    sys.exit(max(results).exit_code())
