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

"""Compare native and locked reads from repeated embedded statement tests."""

import argparse
import ctypes
import errno
import os
from pathlib import Path
import re
import stat
from statistics import median
import subprocess
import sys
import tempfile
import time


RESOURCES = (
    "ledger",
    "full_text_statement_visibility",
    "full_text_segment_residency",
    "lite_docstore_snapshot_cache",
    "lsm_wal_retention",
    "lsm_compaction_work",
    "search_aggregation_working_set",
)


STAGES = ("projection", "release", "handoff", "scratch", "unpin", "retire", "policy")


def parse(log, rate, buckets=False, allocator="testing"):
    cases = {}
    if "1 passed; 0 skipped; 0 failed; 0 leaked" not in log or "[err]" in log:
        raise ValueError("expected one clean statement test")
    for line in log.splitlines():
        if "statement lite=" not in line:
            continue
        fields = dict(re.findall(r"(\w+)=(\w+)", line))
        if fields.get("allocator", "testing") != allocator:
            raise ValueError(f"binary did not use {allocator} allocator")
        labels = tuple(fields[k] for k in ("lite", "mixed", "locked"))
        if any(value not in ("true", "false") for value in labels):
            raise ValueError(f"bad workload labels {labels}")
        key = tuple(value == "true" for value in labels)
        _, mixed, locked = key
        if key in cases or int(fields["rate"]) != rate:
            raise ValueError(f"duplicate case or unexpected pacing {labels}")
        row = {
            k: int(fields[k])
            for k in (
                "qps",
                "p99_ns",
                "writes",
                "actual_wps",
                "catchup_us",
                "mismatches",
                "peak_lag",
                "wait_p99_us",
                "gate_p99_us",
                "setup_p99_us",
                "capture_p99_us",
                "cleanup_p99_us",
                "rank_p99_us",
            )
        }
        # Old comparison binaries only reported the combined cleanup cost.
        for stage in STAGES:
            column = f"{stage}_p99_us"
            if column in fields:
                row[column] = int(fields[column])
        for name in RESOURCES:
            peak = int(fields[f"{name}_peak"])
            if name != "ledger" and peak < int(fields[f"{name}_live"]):
                raise ValueError(f"invalid peak for {name} {labels}")
            if name == "search_aggregation_working_set":
                if int(fields[f"{name}_live"]) or (buckets and not peak):
                    raise ValueError(f"unexpected aggregation usage {labels}")
            row[name] = peak
        if not locked and row["mismatches"]:
            raise ValueError(f"native mismatch {labels}")
        if mixed != (row["writes"] > 0):
            raise ValueError(f"unexpected writer progress {labels}")
        cases[key] = row
    if len(cases) != 8:
        raise ValueError(f"expected eight workloads, got {len(cases)}")
    return cases


def schedule(rounds, paired):
    """Alternate execution order to reduce bias from machine load."""
    for index in range(1, rounds + 1):
        if not paired:
            yield index, "candidate"
        elif index % 2:
            yield index, "baseline"
            yield index, "candidate"
        else:
            yield index, "candidate"
            yield index, "baseline"


def disk_usage(root):
    """Count allocated blocks once per inode, including database sidecars."""
    seen = set()
    total = 0
    for directory, _, files in os.walk(root):
        for name in files:
            try:
                st = os.stat(os.path.join(directory, name), follow_symlinks=False)
            except FileNotFoundError:
                # A replay or compaction worker retired this file.
                continue
            key = st.st_dev, st.st_ino
            if key not in seen:
                total += st.st_blocks * 512
                seen.add(key)
    return total


# Darwin sys/proc_info.h, PROC_PIDLISTFDS and PROC_PIDFDVNODEINFO.
# Use the fixed-width vnode_fdinfo ABI. No paths or file contents.
class DarwinDescriptor(ctypes.Structure):
    _fields_ = [("fd", ctypes.c_int32), ("kind", ctypes.c_uint32)]


class DarwinVnode(ctypes.Structure):
    _fields_ = [
        ("file_info", ctypes.c_byte * 24),
        ("device", ctypes.c_uint32),
        ("mode", ctypes.c_uint16),
        ("links", ctypes.c_uint16),
        ("inode", ctypes.c_uint64),
        ("uid_gid", ctypes.c_uint32 * 2),
        ("timestamps", ctypes.c_int64 * 8),
        ("size", ctypes.c_int64),
        ("blocks", ctypes.c_int64),
        ("stat_tail", ctypes.c_byte * 32),
        ("vnode_tail", ctypes.c_byte * 16),
    ]


LIBPROC = (
    ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    if sys.platform == "darwin"
    else None
)


def darwin_open_files(pid):
    """Yield device, inode, mode, link count and blocks for child vnodes."""
    lib = LIBPROC
    size = 128
    while True:
        entries = (DarwinDescriptor * size)()
        count = lib.proc_pidinfo(
            pid, 1, ctypes.c_uint64(0), entries, ctypes.sizeof(entries)
        )
        if count <= 0:
            code = ctypes.get_errno()
            if code == errno.ESRCH:
                return
            raise OSError(code, "cannot sample benchmark descriptors")
        if count < ctypes.sizeof(entries):
            break
        size *= 2
    node = DarwinVnode()
    for entry in entries[: count // ctypes.sizeof(DarwinDescriptor)]:
        if entry.kind != 1:  # PROX_FDTYPE_VNODE
            continue
        n = lib.proc_pidfdinfo(
            pid, entry.fd, 1, ctypes.byref(node), ctypes.sizeof(node)
        )
        if n <= 0 and ctypes.get_errno() in (
            errno.EBADF,
            errno.ENOENT,
            errno.ESRCH,
            errno.EINVAL,
        ):
            continue  # descriptor closed or reused between calls
        if n != ctypes.sizeof(node):
            raise OSError(ctypes.get_errno(), "cannot sample benchmark vnode")
        yield node.device, node.inode, node.mode, node.links, node.blocks


def linux_open_files(pid):
    root = Path("/proc") / str(pid) / "fd"
    try:
        for entry in root.iterdir():
            try:
                info = entry.stat()
            except (FileNotFoundError, ProcessLookupError):
                continue
            yield info.st_dev, info.st_ino, info.st_mode, info.st_nlink, info.st_blocks
    except (FileNotFoundError, ProcessLookupError):
        return


def unlinked_usage(pid):
    """Sample regular files still held by an open descriptor after unlink."""
    inventory = darwin_open_files if sys.platform == "darwin" else linux_open_files
    files = {
        (device, inode): blocks * 512
        for device, inode, mode, links, blocks in inventory(pid)
        if links == 0 and stat.S_ISREG(mode)
    }
    return len(files), sum(files.values())


def measure(command, env, log, path):
    """Run one test process. Neither RSS nor disk peaks are per-case figures."""
    with tempfile.TemporaryDirectory(dir=path.parent) as root:
        peak = samples = unlinked_files = unlinked_bytes = 0
        with subprocess.Popen(
            command, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT
        ) as child:
            while True:
                pid, status, usage = os.wait4(child.pid, os.WNOHANG)
                if pid:
                    child.returncode = os.waitstatus_to_exitcode(status)
                    break
                peak = max(peak, disk_usage(root))
                files, size = unlinked_usage(child.pid)
                unlinked_files = max(unlinked_files, files)
                unlinked_bytes = max(unlinked_bytes, size)
                samples += 1
                time.sleep(0.05)
            if child.returncode:
                raise subprocess.CalledProcessError(child.returncode, command)
        rss = usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024)
        remaining = disk_usage(root)
        summary = (
            f"rss_peak_bytes={rss} disk_sample_peak_bytes={peak} "
            f"disk_final_bytes={remaining} samples={samples} "
            f"unlinked_sample_peak_files={unlinked_files} "
            f"unlinked_sample_peak_bytes={unlinked_bytes}"
        )
        path.with_suffix(".resources").write_text(summary + "\n")
        print(summary, file=sys.stderr)
        if not peak or not rss or remaining:
            raise ValueError("missing resource samples or unreclaimed fixture files")


def statement_environment(parent, rate, allocator, buckets):
    # Historical binaries still interpret retired scheduler overrides. Run
    # both arms with only the controls declared by this workload.
    env = {k: v for k, v in parent.items() if not k.startswith("ANTFLY_")}
    env["ANTFLY_BENCH_STATEMENT"] = "1"
    env["ANTFLY_STATEMENT_WRITES_PER_SECOND"] = str(rate)
    if allocator == "runtime":
        env["ANTFLY_STATEMENT_RUNTIME_ALLOCATOR"] = "1"
    if buckets:
        env["ANTFLY_STATEMENT_BUCKETS"] = "1"
    return env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="built storage test executable")
    parser.add_argument("directory", type=Path, help="new directory for raw logs")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument(
        "--rate", type=int, default=200, help="writes/sec, 0 for unpaced ingestion"
    )
    parser.add_argument(
        "--buckets",
        action="store_true",
        help="verify a payload terms bucket on every read",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        help="alternate this previous executable with the candidate",
    )
    parser.add_argument(
        "--resources",
        action="store_true",
        help="sample fixture blocks, open unlinked files and process peak RSS",
    )
    parser.add_argument(
        "--allocator",
        choices=("testing", "runtime"),
        default="testing",
        help="use the leak-checking test allocator or the Antfly process allocator",
    )
    args = parser.parse_args()
    if args.resources and sys.platform not in ("linux", "darwin"):
        parser.error("--resources requires Linux or macOS")
    if args.rounds < 1 or args.rate < 0:
        parser.error("rounds must be positive and rate must be nonnegative")
    args.directory.mkdir(parents=True)
    env = statement_environment(os.environ, args.rate, args.allocator, args.buckets)
    datasets = {"candidate": []}
    if args.baseline:
        datasets["baseline"] = []
    modes = set()
    for index, name in schedule(args.rounds, args.baseline is not None):
        binary = args.binary if name == "candidate" else args.baseline
        prefix = f"{name}-" if args.baseline else ""
        path = args.directory / f"{prefix}round-{index}.log"
        print(path, file=sys.stderr, flush=True)
        with path.open("w") as log:
            command = [
                binary.resolve(),
                "--suite-filter",
                "published text query pins one document generation",
            ]
            if args.resources:
                measure(command, env, log, path)
            else:
                subprocess.run(
                    command, env=env, stdout=log, stderr=subprocess.STDOUT, check=True
                )
        log_text = path.read_text()
        datasets[name].append(parse(log_text, args.rate, args.buckets, args.allocator))
        modes.update(re.findall(r"\boptimize=(\w+)", log_text))
        if len(modes) > 1:
            raise ValueError(f"inconsistent optimization modes {sorted(modes)}")
    print(f"allocator={args.allocator} optimize={next(iter(modes), 'unknown')}")
    for name, runs in datasets.items():
        if args.baseline:
            print(name)
        report(runs)


def report(datasets):
    print(
        "engine workload executor qps p99_ms actual_wps wait_p99_us "
        "rank_p99_us max_lag max_catchup_us total_mismatches",
        *(f"{name}_peak_bytes" for name in RESOURCES),
        "setup_p99_us gate_p99_us capture_p99_us cleanup_p99_us",
        *(f"{stage}_p99_us" for stage in STAGES),
    )
    for key in sorted(datasets[0]):
        lite, mixed, locked = key
        rows = [data[key] for data in datasets]
        values = {k: median(r[k] for r in rows) for k in rows[0]}
        print(
            "Lite" if lite else "LSM",
            "mixed" if mixed else "read",
            "locked" if locked else "native",
            values["qps"],
            values["p99_ns"] / 1e6,
            values["actual_wps"],
            values["wait_p99_us"],
            values["rank_p99_us"],
            max(r["peak_lag"] for r in rows),
            max(r["catchup_us"] for r in rows),
            sum(r["mismatches"] for r in rows),
            *(max(r[name] for r in rows) for name in RESOURCES),
            values["setup_p99_us"],
            values["gate_p99_us"],
            values["capture_p99_us"],
            values["cleanup_p99_us"],
            *(
                values.get(f"{stage}_p99_us", "-") if not locked else "-"
                for stage in STAGES
            ),
        )


if __name__ == "__main__":
    main()
