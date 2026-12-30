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

"""Observe a Linux read-only DB probe on a private fixture mount.

Run only on a disposable copy. This helper never receives credentials. The
request plan, per-query traces and ordered-result hashes stay on the test host.
"""

import argparse
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import time
from pathlib import Path

from passage_tree_probe import child_anon, file_pages

KINDS = {".afps": "posting", ".afvb": "vector", ".tbl": "table", ".seg": "text"}


def files(root):
    grouped = {k: [] for k in KINDS.values()}
    signature = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise ValueError("unexpected fixture link")
        if path.is_file() and path.suffix in KINDS:
            st = path.stat()
            if st.st_size:
                grouped[KINDS[path.suffix]].append(path)
                signature.update(
                    json.dumps(
                        [
                            str(path.relative_to(root)),
                            st.st_dev,
                            st.st_ino,
                            st.st_size,
                            st.st_mtime_ns,
                        ]
                    ).encode()
                )
    if not all(grouped.values()):
        raise ValueError("incomplete file cohort")
    return grouped, signature.hexdigest()


def counters(device):
    def read(name):
        return (Path("/sys/fs/cgroup") / name).read_text().splitlines()

    memory = {k: int(v) for k, v in map(str.split, read("memory.stat"))}
    row = [s.split()[1:] for s in read("io.stat") if s.split()[0] == device]
    if len(row) > 1:
        raise ValueError("ambiguous target device")
    io = dict(v.split("=", 1) for v in row[0]) if row else {}
    return {k: int(io.get(k, 0)) for k in ("rios", "rbytes", "wios", "wbytes")} | {
        k: memory[k] for k in ("anon", "file", "pgmajfault", "workingset_refault_file")
    }


class PageHistory:
    """Keep at most two residency masks per file class, even for long passes."""

    def __init__(self):
        self.masks = {}

    def observe(self, kind, pages, mask):
        old_pages, prev, seen = self.masks.get(kind, (pages, 0, 0))
        if old_pages != pages or mask < 0 or mask.bit_count() > pages:
            raise ValueError("invalid or changed page set")
        self.masks[kind] = (pages, mask, seen | mask)
        return dict(
            pages=pages,
            resident=mask.bit_count(),
            new=(mask & ~seen).bit_count(),
            returned=(mask & seen & ~prev).bit_count(),
            evicted=(prev & ~mask).bit_count(),
        )


def percentile(times, p):
    return sorted(times)[math.ceil(len(times) * p / 100) - 1]


def stage_totals(rows):
    """Require non-overlapping, complete intervals for every traced request."""
    if all(r.get("stage_io") is None for r in rows):
        return None
    keys = ("spans", "reads", "bytes")
    totals = {k: dict.fromkeys(keys, 0) for k in ("other", "rerank", "payload")}
    for row in rows:
        stages = row.get("stage_io")
        if not isinstance(stages, dict) or stages.keys() != totals.keys():
            raise ValueError("incomplete stage counters")
        for name, counts in stages.items():
            if not isinstance(counts, dict) or counts.keys() != totals[name].keys():
                raise ValueError("invalid stage counters")
            for key in keys:
                value = counts[key]
                if (
                    type(value) is not int
                    or value < 0
                    or (value and not counts["spans"])
                ):
                    raise ValueError("invalid stage measurement")
                totals[name][key] += value
        for key in ("reads", "bytes"):
            if sum(stage[key] for stage in stages.values()) != row["io"][key]:
                raise ValueError("stage and request counters disagree")
    return totals


def summarize(rows):
    samples = [r["elapsed_ns"] / 1e6 for r in rows]
    if any(not math.isfinite(v) or v <= 0 for v in samples):
        raise ValueError("invalid duration")
    return dict(
        requests=len(rows),
        stage_io=stage_totals(rows),
        ordered_mismatches=sum(r["matched"] is not True for r in rows),
        latency_ms={str(p): percentile(samples, p) for p in [50, 95, 99, 100]},
        mean={
            k: sum(r[k] for r in rows) / len(rows)
            for k in (
                "leaves",
                "reranked",
                "leaf_ns",
                "metadata_ns",
                "artifact_ns",
                "projection_ns",
            )
        },
        io={
            k: sum(r["io"][k] for r in rows)
            for k in ("reads", "bytes", "writes", "written")
        },
    )


def measure(args):
    root = args.root.resolve(strict=True)
    if args.cold or not os.statvfs(root).f_flag & os.ST_RDONLY:
        # Even query_readonly can need write access for storage open. A
        # writable fixture must be a separate, explicitly designated copy.
        mount = Path("/snapshot")
        marker = mount / ".disposable-retained-probe"
        if (
            not args.disposable
            or not mount.is_mount()
            or root == mount
            or not root.is_relative_to(mount)
            or marker.is_symlink()
            or not marker.is_file()
        ):
            raise ValueError("expected an isolated disposable snapshot")
    if not (
        1 <= args.queries <= 4096
        and 1 <= args.passes <= 8
        and 1 <= args.stride <= args.queries
        and 0 < args.idle <= 120
    ):
        raise ValueError("invalid probe dimensions")
    targets, stamp = files(root)
    dev = os.environ["ANTFLY_BENCH_DENSE_IO_DEVICE"]
    if not re.fullmatch(r"[0-9]+:[0-9]+", dev) or args.iops <= 0:
        raise ValueError("invalid device or cap")
    caps = Path("/sys/fs/cgroup/io.max").read_text().splitlines()
    if not any(
        row.split()[0] == dev and f"riops={args.iops}" in row.split() for row in caps
    ):
        raise ValueError("unverified read cap")
    # Advisory eviction is local to the stopped disposable fixture only.
    if args.cold:
        for path in root.rglob("*"):
            if path.is_file() and not path.is_symlink():
                with path.open("rb") as f:
                    os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    states = PageHistory()

    def sample(phase, n, pid=None):
        start = time.monotonic()
        io = counters(dev)
        groups = {
            k: states.observe(k, *file_pages(paths)) for k, paths in targets.items()
        }
        if (
            args.cold
            and phase == "start"
            and any(v["resident"] * 100 > v["pages"] for v in groups.values())
        ):
            raise ValueError("cold inventory still resident")
        samples.append(
            dict(
                phase=phase,
                completed=n,
                memory_io=io,
                db_anon=child_anon(pid) if pid else None,
                groups=groups,
                observer_s=time.monotonic() - start,
            )
        )

    samples = []
    sample("start", 0)
    runner = dict(
        os.environ,
        ANTFLY_BENCH_RETAINED_SHARD=str(root),
        ANTFLY_BENCH_RETAINED_PLAN=str(args.plan),
        ANTFLY_BENCH_RETAINED_QUERIES=str(args.queries),
        ANTFLY_BENCH_RETAINED_PASSES=str(args.passes),
    )
    with subprocess.Popen(
        [args.binary, "--require-no-skips"],
        env=runner,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    ) as process:
        passes = []
        opened = False
        rows = []
        digest = hashlib.sha256()

        def resume():
            process.stdin.write("+")
            process.stdin.flush()

        try:
            for line in process.stdout:
                if "retained_open " in line:
                    if opened:
                        raise ValueError("multiple database opens")
                    opened = True
                    open_ns = int(line.split("retained_open ", 1)[1])
                    sample("open", 0, process.pid)
                    time.sleep(args.idle)
                    sample("idle", 0, process.pid)
                    resume()
                elif "retained_query " in line:
                    if not opened or len(passes) >= args.passes:
                        raise ValueError("unexpected query marker")
                    row = json.loads(line.split("retained_query ", 1)[1])
                    key = row.pop("digest")
                    if isinstance(key, list):
                        key = bytes(key).decode("ascii")
                    if not re.fullmatch("[a-f0-9]{64}", key):
                        raise ValueError("invalid result digest")
                    digest.update(bytes.fromhex(key))
                    rows.append(row)
                    if len(rows) % args.stride == 0 or len(rows) == args.queries:
                        sample("pass" + str(len(passes) + 1), len(rows), process.pid)
                    if len(rows) == args.queries:
                        passes.append(summarize(rows) | {"digest": digest.hexdigest()})
                        rows = []
                        digest = hashlib.sha256()
                    resume()
                elif match := re.search(r"FAIL \((?:error\.)?([A-Za-z]{3,64})\)", line):
                    print("probe error", match[1], file=sys.stderr)
            rc = process.wait()
        finally:
            if process.poll() is None:
                process.kill()
    if not opened or rows or len(passes) != args.passes:
        raise ValueError(
            f"incomplete probe {rc=} {opened=} passes={len(passes)} partial={len(rows)}"
        )
    if files(root)[1] != stamp:
        raise ValueError("changed snapshot")
    result = dict(
        stamp=stamp,
        samples=samples,
        passes=passes,
        open_ns=open_ns,
        exit_code=rc,
        idle_s=args.idle,
        page_size=os.sysconf("SC_PAGESIZE"),
        stride=args.stride,
    )
    passed = rc == 0 and all(
        x["ordered_mismatches"] == 0 and x["digest"] == passes[0]["digest"]
        for x in passes
    )
    print(json.dumps(result | {"passed": passed}, allow_nan=False))
    return 0 if passed else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "root", "plan"):
        ap.add_argument("--" + name, type=Path, required=True)
    ap.add_argument("--queries", type=int, default=408)
    ap.add_argument("--passes", type=int, default=2)
    ap.add_argument("--stride", type=int, default=8)
    ap.add_argument("--idle", type=int, default=15)
    ap.add_argument("--iops", type=int, default=6000)
    ap.add_argument("--cold", action="store_true")
    ap.add_argument("--disposable", action="store_true")
    sys.exit(measure(ap.parse_args()))
