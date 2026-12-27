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

"""Validate repeated HBC publication and summarize one observation per trial."""

import hashlib
import re
import sys
from pathlib import Path
from statistics import median

from summarize_hbc_edges import Decision, classify, paired_interval, paired_order


def one(lines, pattern):
    matches = [m for line in lines if (m := re.fullmatch(pattern, line))]
    if len(matches) != 1:
        raise ValueError(f"expected one {pattern}")
    return matches[0]


def parse(text, arm, *, small_delta=False, full=False, parked=False):
    kind = "full" if full else "delta"
    pinned = "quick_publication " in text
    if (
        parked != ("quick_parked " in text)
        or parked
        and (pinned or "phase=consolidating " in text)
    ):
        raise ValueError("mismatched parked reader")
    parts = text.split("quick_cycle start=")
    if len(parts) != 4:
        raise ValueError("expected three cycles")
    header = parts[0].splitlines()
    one(header, r"\d+:\d+ .*riops=300 .*")
    cpu = one(header, r"quota=(\d+) period=(\d+)")
    if not int(cpu[2]) or int(cpu[1]) != 4 * int(cpu[2]):
        raise ValueError("expected four CPUs")
    one(header, "memory_limit=8589934592")
    one(header, "quick_allocator process=true")
    one(
        header,
        rf"(?:quick_edges seed=false delta={str(bool(arm)).lower()}|delta_policy={arm})",
    )
    one(
        header,
        r"info: dense posting checkpoint published .*kind=full .* edge_hint_bytes=0 .*",
    )
    prefix, increment = (25600, 1024) if small_delta else (4096, 8192)
    if small_delta:
        one(
            header,
            "quick_tree prefix=25600 leaf=168 branch=168 rerank=boundary width=1008 epsilon=7",
        )
    elif any(line.startswith("quick_tree ") for line in header):
        raise ValueError("unexpected benchmark tree")
    stamps = []
    metrics = []
    for i, part in enumerate(parts[1:]):
        lines = part.splitlines()
        start = prefix + increment * i
        if lines[0] != f"{start} rows={increment}":
            raise ValueError("unexpected boundary")
        end = start + increment
        stamps.append(one(lines, rf"quick_cycle end={end} ordered_hash=([0-9a-f]+)")[1])
        checkpoint = one(
            lines,
            rf"info: dense posting checkpoint published .*sequence={end} bytes=(\d+) kind={kind} .* edge_hint_bytes=(\d+) .*",
        )
        if bool(int(checkpoint[2])) != bool(arm):
            raise ValueError("wrong retention policy")
        row = {"output bytes": int(checkpoint[1])}
        for phase in (
            "write_batch",
            "ingest",
            "fragmented",
            "consolidating",
            "published",
        ):
            if parked and phase == "consolidating":
                continue
            stat = one(
                lines, rf"quick phase={phase} queries=([1-9]\d*) p95_us=(\d+) .*"
            )
            expected = {
                "write_batch": increment // 128,
                "fragmented": 2048,
                "published": 2048,
            }.get(phase)
            if expected and int(stat[1]) != expected:
                raise ValueError(f"short {phase}")
            row[phase + " p95 us"] = int(stat[2])
        cpu = one(lines, r"quick_cpu phase=published queries=2048 cpu_ns=([1-9]\d*)")
        row["published CPU us/query"] = int(cpu[1]) / 2048000
        for stage in ("capture", "checkpoint"):
            io = one(
                lines,
                rf"quick_io stage={stage} elapsed_ns=(\d+) loads=\d+ reads=(\d+) read_bytes=\d+ writes=\d+ written_bytes=(\d+)",
            )
            row[stage + " ns"] = int(io[1])
            row[stage + " reads"] = int(io[2])
            row[stage + " written"] = int(io[3])
        if parked:
            held = one(
                lines,
                rf"quick_parked pinned=true installed_ns=([1-9]\d*) sequence={end}",
            )
            row["installed ns"] = int(held[1])
            if row["installed ns"] > row["checkpoint ns"]:
                raise ValueError("parked snapshot outlasted checkpoint")
        if pinned:
            publication = one(
                lines,
                r"quick_publication pinned=true installed_ns=([1-9]\d*) drain_ns=(\d+) queries=([1-9]\d*)",
            )
            row["installed ns"], row["drain ns"], row["checkpoint queries"] = map(
                int, publication.groups()
            )
            if row["installed ns"] + row["drain ns"] > row["checkpoint ns"]:
                raise ValueError("reader lifetime exceeds checkpoint measurement")
            sample = one(
                lines,
                rf"quick phase=consolidating queries={publication[3]} p95_us=\d+ max_us=(\d+) .*",
            )
            row["consolidating max us"] = int(sample[1])
        row["insert ns"] = int(
            one(lines, rf"quick_ingest rows={increment} ns=(\d+) rows_s=\d+")[1]
        )
        row["anon MiB"] = (
            int(one(lines, r"quick_memory phase=published .* anon_kib=(\d+) .*")[1])
            / 1024
        )
        metrics.append(row)
    one(lines, "oom_kill 0")
    reopen = one(lines, rf"quick_reopen_and_search_us=(\d+) ordered_hash={stamps[-1]}")
    total = {
        key: sum(m[key] for m in metrics)
        for key in (
            "checkpoint reads",
            "capture reads",
            "output bytes",
            "checkpoint written",
            "capture written",
        )
    }
    # Sum exact counters before unit conversion for reproducible reports
    # across Python versions with different floating-point summation.
    capture_ns = sum(m["capture ns"] for m in metrics)
    checkpoint_ns = sum(m["checkpoint ns"] for m in metrics)
    total["capture ms"] = capture_ns / 1e6
    total["checkpoint ms"] = checkpoint_ns / 1e6
    total["inserts/s"] = 3 * increment * 1e9 / sum(m["insert ns"] for m in metrics)
    total["next inserts/s"] = (
        2 * increment * 1e9 / sum(m["insert ns"] for m in metrics[1:])
    )
    total["incl checkpoint/s"] = 3 * increment * 1e9 / (capture_ns + checkpoint_ns)
    if parked or pinned:
        installed_ns = sum(m["installed ns"] for m in metrics)
        total["to publication ms"] = installed_ns / 1e6
        if pinned:
            total["reader drain ms"] = sum(m["drain ns"] for m in metrics) / 1e6
        total["through publication/s"] = (
            3 * increment * 1e9 / (capture_ns + installed_ns)
        )
        for i, m in enumerate(metrics, 1):
            total[f"{i} installed ms"] = m["installed ns"] / 1e6
            if parked:
                continue
            total[f"{i} reader drain ms"] = m["drain ns"] / 1e6
            total[f"{i} checkpoint queries"] = m["checkpoint queries"]
            total[f"{i} consolidating max us"] = m["consolidating max us"]
    total["reopen ms"] = int(reopen[1]) / 1000
    markers = ("quick_io stage=reopen_and_search ", "quick_reopen ")
    if any(line.startswith(markers) for line in lines):
        restart = one(
            lines,
            r"quick_io stage=reopen_and_search elapsed_ns=([1-9]\d*) loads=(\d+) reads=(\d+) read_bytes=(\d+) writes=(\d+) written_bytes=(\d+)",
        )
        phase = one(lines, r"quick_reopen open_ns=([1-9]\d*) probes_ns=([1-9]\d*)")
        one(lines, r"quick phase=reopened queries=64 .*")
        elapsed, loads, reads, size, writes, written = map(int, restart.groups())
        opened, probes = map(int, phase.groups())
        if opened + probes != elapsed or elapsed // 1000 != int(reopen[1]):
            raise ValueError("inconsistent reopen duration")
        total["reopen open ms"] = opened / 1e6
        total["reopen probes ms"] = probes / 1e6
        total["reopen loads"] = loads
        total["reopen reads"] = reads
        total["reopen bytes"] = size
        total["reopen writes"] = writes
        total["reopen written"] = written
    if "quick_io stage=insert_through_reopen" in text:
        if "reopen reads" not in total:
            raise ValueError("missing reopen scope")
        pattern = r"quick_io stage={} elapsed_ns=([1-9]\d*) loads=(\d+) reads=(\d+) read_bytes=(\d+) writes=(\d+) written_bytes=(\d+)"
        whole = one(text.splitlines(), pattern.format("insert_through_reopen"))
        windows = [restart]
        for part in parts[1:]:
            for stage in (
                "capture",
                "fragmented_first",
                "fragmented_repeat",
                "checkpoint",
                "published_first",
                "published_repeat",
            ):
                windows.append(one(part.splitlines(), pattern.format(stage)))
        for i, name in enumerate(
            ("ns", "loads", "reads", "bytes", "writes", "written"), 1
        ):
            value = int(whole[i])
            outside = value - sum(int(w[i]) for w in windows)
            if outside < 0:
                raise ValueError(f"lifecycle undercounts {name}")
            total["lifecycle " + name] = value
            total["between stages " + name] = outside
    total["peak MiB"] = int(one(lines, r"peak_bytes=(\d+)")[1]) / 2**20
    for i, m in enumerate(metrics, 1):
        for key in (
            "write_batch p95 us",
            "ingest p95 us",
            "fragmented p95 us",
            "consolidating p95 us",
            "published p95 us",
            "published CPU us/query",
            "anon MiB",
            "checkpoint reads",
            "capture reads",
        ):
            if parked and key == "consolidating p95 us":
                continue
            total[f"{i} {key}"] = m[key]
    return stamps, total


def verified_reader(folder):
    manifest = {}
    for line in (folder / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split(None, 1)
        if name in manifest:
            raise ValueError("duplicate entry")
        manifest[name] = digest

    def read(name):
        data = (folder / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != manifest.get(name):
            raise ValueError(f"invalid checksum for {name}")
        return data.decode()

    if not re.fullmatch(r"[0-9a-f]{64}  .+", read("binary.sha256").strip()):
        raise ValueError("invalid binary identity")
    return read


def summarize(folder):
    read = verified_reader(folder)
    schedule = read("order")
    order = tuple(map(int, schedule.split()))
    if len(order) == 8:
        if order[::2].count(1) != 2 or any(
            {a, b} != {0, 1} for a, b in zip(order[::2], order[1::2])
        ):
            raise ValueError("unbalanced screen")
    else:
        paired_order(schedule)
    receipts = [read(f"{i}-{arm}.log") for i, arm in enumerate(order, 1)]
    if len({"delta_policy=" in text for text in receipts}) != 1:
        raise ValueError("mixed driver and engine policy")
    series = [parse(text, arm) for text, arm in zip(receipts, order)]
    if len({"lifecycle reads" in row for _, row in series}) != 1:
        raise ValueError("mixed lifecycle counters")
    if len({"reopen reads" in row for _, row in series}) != 1:
        raise ValueError("mixed reopen counters")
    if len({"reader drain ms" in row for _, row in series}) != 1:
        raise ValueError("mixed publication readers")
    if len({row["output bytes"] for _, row in series}) != 1:
        raise ValueError("different checkpoint sizes")
    if len({tuple(stamps) for stamps, _ in series}) != 1:
        raise ValueError("ordered IDs changed")
    print("ordered digests", *series[0][0])
    decision = Decision.PASS if len(order) == 40 else Decision.INCONCLUSIVE
    for key in series[0][1]:
        values = [m[key] for _, m in series]
        off, on = (
            median(v for v, arm in zip(values, order) if arm == wanted)
            for wanted in (0, 1)
        )
        interval = ""
        if len(order) == 40 and (
            key in ("inserts/s", "next inserts/s") or key.endswith("published p95 us")
        ):
            low, high = paired_interval(values, order)
            interval = f" [{low:+.1%},{high:+.1%}]"
            outcome = classify(low, high, throughput=key.endswith("/s"))
            interval += " " + outcome.name
            decision = max(decision, outcome)
        if key.endswith("published CPU us/query") and len(order) == 40:
            low, high = paired_interval(values, order)
            interval = f" [{low:+.1%},{high:+.1%}]"
        if key == "checkpoint reads" and on >= off:
            print("No checkpoint read saving")
            decision = max(decision, Decision.INCONCLUSIVE)
        change = f"{on / off - 1:+.1%}" if off else "n/a"
        print(f"{key:26} {off:12.2f} {on:12.2f} {change:>9}{interval}")
    print("screen" if len(order) == 8 else "paired", decision.name)
    return decision


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: summarize_hbc_cycles.py DIR")
    sys.exit(summarize(Path(sys.argv[1])).exit_code())
