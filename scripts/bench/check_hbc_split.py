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

"""Check matched quick-HBC control, immediate reuse and rollback receipts."""

import argparse
import random
import re
from pathlib import Path


def read(path, rows):
    text = path.read_text()

    def one(pattern):
        matches = re.findall("^" + pattern + "$", text, re.MULTILINE)
        if len(matches) != 1:
            raise ValueError(f"{path} expected one {pattern}")
        return matches[0]

    one(f"quick_ingest rows={rows} ns=[0-9]+ rows_s=[0-9]+")
    digest = one(r"quick_reopen_and_search_us=\d+ ordered_hash=([a-f0-9]+)")
    loads, reads = one(
        r"quick_io stage=capture elapsed_ns=\d+ loads=(\d+) reads=(\d+|null) .*"
    )
    hits = re.findall(r"^quick_oracle query=(\d+) hits=(\d+)$", text, re.MULTILINE)
    if [int(q) for q, _ in hits] != list(range(256)):
        raise ValueError(f"{path} missing or reordered queries")
    scores = [int(n) for _, n in hits]
    if max(scores) > 10:
        raise ValueError(f"{path} invalid hit count")
    one(f"quick_recall k=10 queries=256 hits={sum(scores)} possible=2560")
    return digest, scores, int(loads), reads


def lifecycle_scores(path, text, phases, seq, reference):
    summaries = re.findall(
        r"^life_recall phase=(\w+) rows=(\d+) queries=(\d+) hits=(\d+) possible=(\d+) ordered_hash=([a-f0-9]+)$",
        text,
        re.MULTILINE,
    )
    if [s[0] for s in summaries] != list(phases):
        raise ValueError(f"{path} incomplete lifecycle")
    proof = rf"^life_debt pass=\d+ durable={seq} applied={seq} searchable={seq} consolidated={seq} segments=1 overlays=0 debt_leaves=0 dirty=0$"
    if len(re.findall(proof, text, re.MULTILINE)) != 1:
        raise ValueError(f"{path} missing settlement proof")
    results = {}
    for phase, visible, count, hits, possible, digest in summaries:
        pairs = re.findall(
            rf"^life_query phase={phase} query=(\d+) hits=(\d+)$", text, re.MULTILINE
        )
        scores = [int(s) for _, s in pairs]
        if (
            int(visible) != phases[phase]
            or not 0 < int(count) <= 256
            or [int(i) for i, _ in pairs] != list(range(int(count)))
            or max(scores) > 10
            or sum(scores) != int(hits)
            or int(possible) != 10 * len(scores)
        ):
            raise ValueError(f"{path} invalid {phase} sample")
        if phase not in ("ingest_pinned", "consolidating") and len(scores) != 256:
            raise ValueError(f"{path} short {phase} sample")
        if (
            phase == "consolidating"
            and scores != results["fragmented"][0][: len(scores)]
        ):
            raise ValueError(f"{path} consolidation changed hits")
        if (
            phase != reference
            and phase in ("published", "settled", "reopened")
            and (scores, digest) != results[reference]
        ):
            raise ValueError(f"{path} changed {phase} results")
        results[phase] = scores, digest
    return results


def verify_cold_checkpoint_plan(path, text, *, direct):
    """Check each predecessor and successor eviction and its published policy."""
    if re.findall(r"^node_budget=(.+)$", text, re.MULTILINE) != [
        f"{int(direct)} node_cache=0"
    ]:
        raise ValueError(f"{path} unexpected node policy")
    cycles = text.split("quick_quality through=")
    if len(cycles) != 4:
        raise ValueError(f"{path} incomplete cold comparison")
    for i, cycle in enumerate(cycles[:-1], 1):
        end = 25600 + i * 1024
        parts = cycle.split("info: dense_checkpoint_page_plan ")
        if len(parts) != 2:
            raise ValueError(f"{path} missing or repeated plan")
        for count, part in enumerate(parts, i):
            segments = re.findall(
                r"^quick_evicted segment=(\d+) pages=[1-9]\d* bytes=[1-9]\d*$",
                part,
                re.MULTILINE,
            )
            if list(map(int, segments)) != list(range(count)):
                raise ValueError(f"{path} unexpected evicted segments")
        plan = re.fullmatch(
            rf"sequence={end} calls=([1-9]\d*) hint_bytes=([1-9]\d*)",
            parts[1].splitlines()[0],
        )
        published = [
            dict(field.split("=", 1) for field in line.split() if "=" in field)
            for line in parts[1].splitlines()
            if line.startswith("info: dense posting checkpoint published ")
        ]
        if not plan or len(published) != 1:
            raise ValueError(f"{path} missing plan or publication")
        row = published[0]
        calls, size = map(int, plan.groups())
        if (
            row["kind"] != "delta"
            or int(row["sequence"]) != end
            or int(row["page_plan_calls"]) != calls
            or int(row["page_plan_bytes"]) != size
            or not calls <= size <= calls * 1024**2
        ):
            raise ValueError(f"{path} inconsistent published plan")
        charged = int(row["direct_node_bytes"])
        if (charged > 0) != direct or not 0 <= charged <= min(
            int(row["wal_prefix_bytes"]) // 16, 64 << 20
        ):
            raise ValueError(f"{path} invalid node charge")


def verify_checkpoint_quality(path, text):
    hashes = re.findall(
        r"^quick_quality through=(\d+) ordered_hash=([a-f0-9]+)$", text, re.MULTILINE
    )
    if [int(row) for row, _ in hashes] != [26624, 27648, 28672]:
        raise ValueError(f"{path} wrong checkpoint boundaries")
    phases = dict.fromkeys(("published", "settled", "reopened"), 28672)
    results = lifecycle_scores(path, text, phases, 28672, "published")
    if results["published"][1] != hashes[-1][1]:
        raise ValueError(f"{path} changed checkpoint results")
    return results["published"]


def lifecycle(path, rows, arm):
    text = path.read_text()
    if not text.rstrip().endswith(f"\nlife_complete immediate={arm}"):
        raise ValueError(f"{path} missing successful exit or wrong arm")
    phases = {
        "ingest_pinned": 4096,
        "ingest_tip": 4096 + rows // 256 * 128,
        **dict.fromkeys(
            ("fragmented", "consolidating", "published", "settled", "reopened"),
            4096 + rows,
        ),
    }
    seq = 4096 + rows
    results = lifecycle_scores(path, text, phases, seq, "fragmented")
    inputs = re.findall(r"^quick_input .*", text, re.MULTILINE)
    if len(inputs) > 1 or ("dims=1536" in text.splitlines()[0] and not inputs):
        raise ValueError(f"{path} missing or repeated input identity")
    dims = re.search(r"\bdims=(\d+)\b", text.splitlines()[0])
    if inputs and (not dims or f" dims={dims[1]} " not in inputs[0]):
        raise ValueError(f"{path} header and input dimensions differ")
    if inputs and not re.fullmatch(
        rf"quick_input rows={seq} dims=(128|1536) queries=256 hash=[a-f0-9]+", inputs[0]
    ):
        raise ValueError(f"{path} invalid input shape")
    policy = re.findall(r"^quick_allocator .*", text, re.MULTILINE)
    if len(policy) > 1 or (
        policy and not re.fullmatch(r"quick_allocator process=(true|false)", policy[0])
    ):
        raise ValueError(f"{path} invalid allocator policy")
    return " ".join([text.splitlines()[0], *inputs, *policy]), results


def paired_interval(left, right):
    # Fixed query order and seed. Resample query identities together.
    differences = [b - a for a, b in zip(left, right)]
    n = len(differences)
    rng = random.Random(1)
    samples = sorted(sum(rng.choices(differences, k=n)) for _ in range(5000))
    return samples[125] * 10 / n, samples[4874] * 10 / n


def compare_lifecycle(args):
    header, control = lifecycle(args.control, args.rows, 0)
    other, candidate = lifecycle(args.candidate, args.rows, 1)
    if header != other or not header.startswith("revision="):
        raise ValueError("mismatched driver, revision or benchmark configuration")
    if args.rollback or not 0 <= args.budget_pp <= 100:
        raise ValueError("use two lifecycle receipts and a valid budget")
    failed = []
    for phase in control:
        a, b = control[phase][0], candidate[phase][0]
        n = min(len(a), len(b))
        left, right = (100 * sum(s[:n]) / (10 * n) for s in (a, b))
        low, high = paired_interval(a[:n], b[:n])
        print(
            f"{phase} paired_queries={n} control={left:.3f}% candidate={right:.3f}% delta_pp={right - left:+.3f} paired_95=[{low:.3f}, {high:.3f}]"
        )
        # The overlapping subsets depend on worker speed, so keep them diagnostic.
        if (
            phase not in ("ingest_pinned", "consolidating")
            and (sum(a) - sum(b)) * 10 > args.budget_pp * n
        ):
            failed.append(phase)
    if failed:
        raise SystemExit(f"Outside recall budget in {', '.join(failed)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rows", type=int)
    parser.add_argument("control", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--rollback", type=Path)
    parser.add_argument("--budget-pp", type=float, default=0.5)
    parser.add_argument("--lifecycle", action="store_true")
    args = parser.parse_args()
    if args.lifecycle:
        return compare_lifecycle(args)
    control = read(args.control, args.rows)
    candidate = read(args.candidate, args.rows)
    if args.rollback and read(args.rollback, args.rows)[:3] != control[:3]:
        raise SystemExit("Rollback changed order, recall or loader count")
    delta = [b - a for a, b in zip(control[1], candidate[1])]
    low, high = paired_interval(control[1], candidate[1])
    scale = 100 / 2560
    for name, (digest, scores, loads, reads) in zip(
        ("control", "reuse"), (control, candidate)
    ):
        print(
            f"{name} hash={digest} recall={sum(scores) * scale:.3f}% loads={loads} reads={reads}"
        )
    print(f"delta_pp={sum(delta) * scale:.3f} paired_95=[{low:.3f}, {high:.3f}]")
    if candidate[2] >= control[2]:
        raise SystemExit("No loader reduction")
    if not (0 <= args.budget_pp <= 100 and sum(delta) * scale >= -args.budget_pp):
        raise SystemExit("Outside recall budget")


if __name__ == "__main__":
    main()
