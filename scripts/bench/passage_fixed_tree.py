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

"""Measure pressure on one synthetic HBC generation in an isolated Linux VM.

No live database, host cache flush, or externally supplied document data.
The anonymous ballast stands in for retained ingestion allocations. Releasing
it measures the opportunity from freeing memory, not a production change.
"""

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path

import passage_pressure as pressure
from passage_retained_pressure import (
    DEVICE_STAGES,
    SCAN_STAGES,
    PostingActivity,
    posting_profile,
    stage_totals,
)

POLICIES = {
    "control": {},
    "startup": {},
    "no-scan": {},
    "guard": {"INGEST_CACHE_GUARD": 1},
    "counter": {"RANGE_PRIMARY_COUNT": 1},
    "relief": {},
    "return16": {},
    "return32": {},
    "return64": {},
    "return128": {},
    "resident16": {"HOT_POSTING_MIB": 16},
    "resident128": {"HOT_POSTING_MIB": 128},
    "selected": {"SELECTED_POSTING_READS": 1},
    "adaptive": {"ADAPTIVE_POSTING_READS": 1},
    "mapped": {"ORDERED_POSTING_READS": 0},
    "shipping": {},
    "window256": {"WINDOW_POSTING_READS": 1},
    "lsm32": {},
    "lsm16": {},
    "lsm8": {},
    "lsm4": {},
    "lsm16-adaptive": {"ADAPTIVE_POSTING_READS": 1},
}
PROBE = Path(__file__).with_name("passage_tree_probe.py").read_text()


def policy_flags(arm):
    # Keep the original ordered control and all its single-factor variants
    # comparable across the default change. Only shipping inherits the binary.
    flags = {"ANTFLY_EXPERIMENT_" + k: v for k, v in POLICIES[arm].items()}
    if arm != "shipping":
        flags.setdefault("ANTFLY_EXPERIMENT_ORDERED_POSTING_READS", 1)
    return flags


def cache_mib(arm):
    return int(arm[3:].split("-")[0]) if arm.startswith("lsm") else 64


def return_mib(arm):
    return int(arm.removeprefix("return")) if arm.startswith("return") else 0


def check_pages(pages, want, label):
    if [(r["phase"], r["quarter"]) for r in pages] != [("start", 0), *want]:
        raise ValueError(f"missing {label} page samples")
    total = pressure.integer(pages[0]["pages"], 1)
    if pressure.integer(pages[0]["resident"]) * 100 > total:
        raise ValueError(f"{label} files still warm before start")
    previous = absent_seen = 0
    for p in pages:
        resident = pressure.integer(p["resident"])
        evicted = pressure.integer(p["evicted"])
        returned = pressure.integer(p["returned"])
        arrivals = resident - previous + evicted
        if (
            pressure.integer(p["pages"]) != total
            or resident > total
            or evicted > previous
            or returned > min(arrivals, absent_seen)
            or arrivals > total - previous - absent_seen + returned
        ):
            raise ValueError(f"invalid {label} page transitions")
        absent_seen += evicted - returned
        previous = resident


def check_ownership(samples):
    # Text and dense open order can vary. Markers on workers are optional.
    stages = [r["stage"] for r in samples]
    required = [
        "before",
        "primary",
        "core",
        "source_vectors",
        "indexes",
        "before_replay",
        "replayed",
        "journals",
        "launched",
        "optional",
        "workers",
        "synchronized",
        "idle",
        "indexed",
        "repeat",
        "closed",
    ]
    if [s for s in stages if s not in {"hbc", "text", "dense"}] != required:
        raise ValueError("incomplete DB open memory trace")
    for row in samples:
        pressure.integer(row["anon"], 1)
        pressure.integer(row["live"])
        if pressure.integer(row["idle"]) > pressure.integer(row["sampled"]):
            raise ValueError("invalid resident page sample")
        if len(row["by_size"]) != 3:
            raise ValueError("invalid allocation buckets")
        for value in row["by_size"]:
            pressure.integer(value)
    # During worker execution, counters can change between atomic loads.
    # All users of the probe must be gone before its storage is released.
    if samples[-1]["live"] or any(samples[-1]["by_size"]):
        raise ValueError("outstanding DB requests after close")


def measured_stages(events, totals, phases):
    samples = events.get("stages", [])
    if tuple(s["phase"] for s in samples) != phases:
        raise ValueError("missing or duplicate stage measurements")
    result = {}
    for sample in samples:
        phase = sample["phase"]
        interval = totals[phase]
        physical = dict(reads=interval["reads"], bytes=interval["read_bytes"])
        counts = stage_totals([dict(io=physical, stage_io=sample["stage_io"])])
        if counts is None or counts.keys() not in (
            set(DEVICE_STAGES),
            set(SCAN_STAGES),
        ):
            raise ValueError("missing stage breakdown")
        if result and next(iter(result.values())).keys() != counts.keys():
            raise ValueError("inconsistent stage breakdown")
        result[phase] = counts
    return result


def parse(lines, setup, seed):
    events = {}
    for line in lines:
        m = re.search(r"passage_([a-z]+) (\{.*\})$", line)
        if m:
            events.setdefault(m[1], []).append(json.loads(m[2]))
    if events.get("config") != [seed["config"]]:
        raise ValueError("query settings changed")
    (files,) = events["files"]
    for kind in ("tbl", "journal", "log", "afvw", "afpw", "seg"):
        count, size = files[kind]
        pressure.integer(count)
        pressure.integer(size)
    phases = ("indexed", "repeat")
    passes = events["pass"]
    if tuple(p["phase"] for p in passes) != phases:
        raise ValueError("missing probe pass")
    for p in passes:
        if p["ordered"] != seed["ordered"]:
            raise ValueError("ordered ID or score mismatch")
        for k in ("hbc_leaves_explored", "hbc_approx_vectors_scored"):
            pressure.integer(p["work"][k], 1)
        for sample in (p["latency"], p["waves"]):
            values = [
                pressure.integer(sample[k + "_us"], 1)
                for k in ("p50", "p95", "p99", "max")
            ]
            if (
                sorted(values) != values
                or pressure.integer(sample["first_us"], 1) > values[-1]
            ):
                raise ValueError("invalid latency")
    io = events["io"]
    if setup.get("trace_open"):
        check_ownership(events.get("ownership", []))
    elif "ownership" in events:
        raise ValueError("unexpected DB allocator instrumentation")
    pool = None
    if "startup" in events:
        (pool,) = events["startup"]
        peak = pressure.integer(pool["peak"], 1)
        if peak > 64 * 1024**2 or pressure.integer(pool["retained"]) > peak:
            raise ValueError("invalid startup pool usage")
        pressure.integer(pool["misses"])
    want = [("open", 0), ("idle", 0)] + [(p, i) for p in phases for i in range(1, 5)]
    if [(r["phase"], r["quarter"]) for r in io] != want:
        raise ValueError("incomplete intervals")
    for r in io:
        for k in ("reads", "writes", "bytes", "written"):
            pressure.integer(r["device"][k])
        for k in ("refaults", "major_faults", "anon", "file"):
            pressure.integer(r[k])
    if tuple(r["phase"] for r in events["residency"]) != phases:
        raise ValueError("incomplete residency observations")
    (prime,) = events["prime"]
    if type(prime["enabled"]) is not bool:
        raise ValueError("invalid scan flag")
    if type(prime["used_counter"]) is not bool:
        raise ValueError("invalid counter flag")
    audit = None
    if prime["used_counter"]:
        if not prime["enabled"] or len(events.get("audit", [])) != 1:
            raise ValueError("physical count audit missing or incorrect")
        audit = pressure.integer(events["audit"][0]["physical"])
        if audit != seed["config"]["rows"]:
            raise ValueError("physical count audit missing or incorrect")
    elif "audit" in events:
        raise ValueError("unexpected physical count audit")
    for k in ("initial", "after", "elapsed_us", "bypassed"):
        pressure.integer(prime[k])
    (opened,) = events["reopen"]
    (quiet,) = events["quiet"]
    check_pages(events.get("pages", []), want, "posting")
    check_pages(events.get("vectors", []), want, "exact vector")
    rss = events.get("rss", [])
    if [(r["phase"], r["quarter"]) for r in rss] != want:
        raise ValueError("missing DB RSS samples")
    for r in rss:
        if r["anon"] is None and (r["phase"], r["quarter"]) == want[-1]:
            continue
        pressure.integer(r["anon"], 1)
    cache = events["cache"]
    if [r["phase"] for r in cache] != ["idle", *phases]:
        raise ValueError("missing cache samples")
    for i, r in enumerate(cache):
        for k in ("capacity", "entries", "used", "managed", "reclaimed", "bypassed"):
            pressure.integer(r[k])
        if setup.get("trace_stages") or "table_bytes" in r:
            pressure.integer(r["table_bytes"])
            for k in ("table_loads", "table_hits", "table_evictions"):
                if pressure.integer(r[k]) < (cache[i - 1][k] if i else 0):
                    raise ValueError("decreasing SST index counter")
    result = dict(
        setup=setup,
        clone=events.get("clone", []),
        audited_rows=audit,
        prime=prime,
        cache={r["phase"]: r for r in cache},
        posting_pages=events["pages"],
        vector_pages=events["vectors"],
        child_rss=rss,
        ownership=events.get("ownership", []),
        startup=pool,
        files=files,
        config=seed["config"],
        io=io,
        ordered=passes[0]["ordered"],
        open_us=pressure.integer(opened["elapsed_us"]),
        idle_us=pressure.integer(quiet["elapsed_us"], 1_000_000),
        phases={p["phase"]: p["latency"] for p in passes},
        waves={p["phase"]: p["waves"] for p in passes},
        work={p["phase"]: p["work"] for p in passes},
        hot={r["phase"]: pressure.integer(r["hot_bytes"]) for r in events["residency"]},
        locality={p["phase"]: p["locality"] for p in passes},
    )
    # Logical request sizes only. Device counters include read-ahead and
    # background activity. Keep those separate from explicit posting calls.
    posting = PostingActivity()
    for line in lines:
        posting.observe(line)
    result["posting_requests"] = dict(
        **posting.totals(),
        ordered_calls=sum(item["calls"] for item in posting.windows.values()),
        ordered_bytes=sum(item["bytes"] for item in posting.windows.values()),
        spans=sorted(map(int, posting.windows)),
    )
    result["totals"] = {
        k: pressure.phase_totals(result, k) for k in ("open", "idle", *phases)
    }
    if setup.get("trace_stages"):
        result["stage_io"] = measured_stages(events, result["totals"], phases)
        result["posting_profile"] = posting_profile(
            seed["config"]["queries"] * len(phases),
            sum(p["work"]["hbc_leaves_explored"] for p in passes),
            result["stage_io"].values(),
            posting.windows.values(),
        )
    elif "stages" in events:
        raise ValueError("unexpected stage instrumentation")
    result["pressure"] = pressure.pressure(result)
    return result


def docker(*cmd, stdin=None, log=None):
    p = subprocess.run(
        ["docker", *cmd],
        stdin=stdin,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    output = p.stdout.decode(errors="replace")
    if log:
        log.write_text(output)
    if p.returncode:
        raise RuntimeError(
            f"docker {cmd[0]} failed with status {p.returncode}: {output[-1200:]}"
        )
    return output.strip()


def execute(owner, env, cmd, log=None, stdin=None):
    args = ["exec", "-i"]
    for name, value in env.items():
        args.extend(["--env", f"{name}={value}"])
    return docker(*args, owner, "python3", "-c", *cmd, stdin=stdin, log=log)


def save(root, name, result):
    path = root / (name + ".json")
    with path.open("x") as f:
        json.dump(result, f, allow_nan=False)


def check_clone(row, expected):
    if not row["setup"].get("clone_storage"):
        if row["clone"]:
            raise ValueError("unexpected fixture clone")
        return None
    (clone,) = row["clone"]
    actual = clone["digest"]
    if not re.fullmatch("[0-9a-f]{64}", actual) or (
        expected is not None and actual != expected
    ):
        raise ValueError("mutable fixture changed between probes")
    return actual


def failure_receipt(owner, stage, error):
    # The disposable container is still running if only its exec child
    # was killed. Collect cumulative evidence before removing it. A 137
    # exit alone cannot tell us that the kernel ran out of memory.
    result = {"stage": stage, "error": type(error).__name__}
    try:
        events = docker("exec", owner, "cat", "/sys/fs/cgroup/memory.events")
        result["memory_events"] = {
            name: int(value)
            for name, value in (line.split() for line in events.splitlines())
            if name in {"high", "max", "oom", "oom_kill", "oom_group_kill"}
        }
    except (RuntimeError, OSError, ValueError):
        pass
    return result


def exercised(row, control_bypasses=0):
    if row["setup"].get("trace_stages") and any(
        stages["primary_scan"]["spans"] for stages in row["stage_io"].values()
    ):
        return False
    if row["arm"] == "window256":
        if not row.get("stage_io") or not row["posting_requests"]["ordered_calls"]:
            return False
        if any(
            s["ordered_postings"]["spans"] <= row["config"]["queries"]
            for s in row["stage_io"].values()
        ):
            return False
    if row["arm"] in ("mapped", "shipping"):
        if not row.get("stage_io") or row["posting_requests"]["windows"]:
            return False
        if any(
            s["ordered_postings"]["spans"]
            or s["scan_admission"]["spans"] < row["config"]["queries"]
            for s in row["stage_io"].values()
        ):
            return False
    if row["prime"]["used_counter"] != (row["arm"] == "counter"):
        return False
    if (row.get("startup") is not None) != (row["arm"] == "startup"):
        return False
    if row["prime"]["enabled"] != (row["setup"]["prime"] and row["arm"] != "no-scan"):
        return False
    if row["arm"] == "guard" and row["prime"]["bypassed"] <= control_bypasses:
        return False
    if released := return_mib(row["arm"]):
        # The observer releases a private mapping after the indexed pass.
        # Count the intervention only if the cgroup reflects that relief.
        before = row["totals"]["indexed"]["last_anon"]
        after = row["totals"]["repeat"]["last_anon"]
        if before - after < released * 1024**2 * 3 // 4:
            return False
    if "ANTFLY_EXPERIMENT_HOT_POSTING_MIB" in row["flags"]:
        limit = row["flags"]["ANTFLY_EXPERIMENT_HOT_POSTING_MIB"] * 1024**2
        if not all(0 < value <= limit for value in row["hot"].values()):
            return False
    if any(
        r["capacity"] != cache_mib(row["arm"]) * 1024**2 for r in row["cache"].values()
    ):
        return False
    reads = row["posting_requests"]["selected_calls"] > 0
    # Flat adaptive reads can narrow the ordinary 1 MiB window without
    # issuing any individual reads. Require actual work in the narrow window.
    narrow = row["posting_requests"]["windows"].get(str(256 * 1024), {})
    if narrow.get("calls", 0):
        if "ANTFLY_EXPERIMENT_ADAPTIVE_POSTING_READS" not in row["flags"]:
            return False
        reads = True
    hot = any(row["hot"].values())
    selected = any(
        row["flags"].get("ANTFLY_EXPERIMENT_" + name)
        for name in ("ADAPTIVE_POSTING_READS", "SELECTED_POSTING_READS")
    )
    return reads == selected and hot == (
        "ANTFLY_EXPERIMENT_HOT_POSTING_MIB" in row["flags"]
    )


def rejection_reasons(row):
    reasons = list(row["pressure"]["rejected_by"])
    if row["setup"].get("trace_stages"):
        for phase, stages in row["stage_io"].items():
            if stages["primary_scan"]["spans"]:
                reasons.append(f"{phase}_primary_scan")
            if (
                stages["scan_admission"]["spans"] < row["config"]["queries"]
                or not stages["ordered_postings"]["spans"]
            ):
                reasons.append(f"{phase}_missing_flat_path")
        if not row["posting_requests"]["ordered_calls"]:
            reasons.append("no_ordered_reads")
    if not row["totals"]["repeat"]["refaults"] or not row["totals"]["repeat"]["reads"]:
        reasons.append("warm_repeat")
    # Require sampled turnover equivalent to at least one tenth of the
    # posting file on the second pass. A page can return more than once.
    pages = row["posting_pages"]
    if (
        sum(p["returned"] for p in pages if p["phase"] == "repeat") * 10
        < pages[0]["pages"]
    ):
        reasons.append("insufficient_posting_turnover")
    return reasons


def run(args):
    if (
        args.queries < 20
        or args.queries > 512
        or args.queries % (4 * args.callers)
        or not 5120 <= args.rows <= 1_000_000
    ):
        raise ValueError("invalid population or wave")
    if (
        not 0 <= args.hold_mib <= args.limit_mib - 160
        or any(return_mib(arm) > args.hold_mib for arm in args.arms)
        or args.rate <= 0
        or ("relief" in args.arms and not 0 < args.release_mib <= args.hold_mib)
    ):
        raise ValueError("invalid memory or disk cap")
    if (
        not any(a != "control" for a in args.arms)
        or args.arms[0] != "control"
        or args.arms[-1] != "control"
    ):
        raise ValueError("bracket the series with controls")
    if not args.prime and {"counter", "guard", "no-scan"}.intersection(args.arms):
        raise ValueError("counter, guard and no-scan require --prime controls")
    if args.trace_stages and args.callers != 1:
        raise ValueError("stage attribution requires a single caller")
    if {"mapped", "shipping", "window256"}.intersection(
        args.arms
    ) and not args.trace_stages:
        raise ValueError("posting policy comparison requires stage attribution")
    if docker("ps", "-q"):
        raise RuntimeError("benchmark requires an idle VM")
    image = docker("image", "inspect", "-f", "{{.Id}}", args.image)
    setup = dict(
        sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(),
        probe_sha256=hashlib.sha256(PROBE.encode()).hexdigest(),
        driver_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        image=image,
        rows=args.rows,
        queries=args.queries,
        rate=args.rate,
        device=args.device_id,
        limit_mib=args.limit_mib,
        prime=args.prime,
        trace_open=args.trace_open,
        trace_stages=args.trace_stages,
        clone_storage=args.clone_storage,
        schedule="controlled",
        callers=args.callers,
        route="hbc",
        profile_exact=True,
    )
    root = args.output
    root.mkdir()
    limit = f"{args.limit_mib}m"
    env = {
        "ANTFLY_BENCH_PASSAGE_SCHEDULE": "controlled",
        "ANTFLY_BENCH_PASSAGE_ROUTE": "hbc",
        "ANTFLY_BENCH_MEMORY_ROWS": args.rows,
        "ANTFLY_BENCH_PASSAGE_QUERIES": args.queries,
        "ANTFLY_BENCH_PASSAGE_CALLERS": args.callers,
        "ANTFLY_BENCH_DENSE_IO_DEVICE": args.device_id,
        "ANTFLY_BENCH_OPEN_MEMORY": int(args.trace_open),
        "ANTFLY_EXPERIMENT_VECTOR_READ_PROFILE": 1,
        "EXPECTED": setup["sha256"],
    }
    owner = docker(
        "run",
        "-d",
        "--rm",
        "--pull=never",
        "--network=none",
        "--volume",
        "/fixture",
        "--workdir",
        "/fixture",
        "--cpus",
        "4",
        "--memory",
        limit,
        "--memory-swap",
        limit,
        "--device-read-iops",
        f"{args.device}:{args.rate}",
        image,
        "sleep",
        "14400",
    )
    stage = "seed"
    try:
        with args.binary.open("rb") as binary:
            lines = execute(
                owner,
                dict(
                    env,
                    ANTFLY_BENCH_FIXED_TREE="seed",
                    LIMIT_MIB=args.limit_mib,
                    RATE=args.rate,
                    FLAGS=json.dumps({"ANTFLY_EXPERIMENT_VECTOR_READ_PROFILE": "1"}),
                ),
                [pressure.BOOT],
                root / "seed.log",
                binary,
            )
        seed = pressure.summary(lines.splitlines(), setup)
        seed["setup"] = setup
        seed["posting"] = json.loads(execute(owner, {}, [PROBE, "inventory"]))
        save(root, "seed", seed)
        if seed["load"]["skipped"]:
            raise RuntimeError("skipped search during seed")
        print("seed", seed["posting"], flush=True)
        # Recovery may finish one last checkpoint on the first fresh
        # process. Never count that process as a control. Reject changes
        # to any posting or exact-vector files during the actual comparison.
        stage = "setup"
        env["ANTFLY_BENCH_FIXED_STAGE_IO"] = int(args.trace_stages)
        warmup = execute(
            owner,
            dict(env, ANTFLY_BENCH_FIXED_TREE="probe"),
            [PROBE, "settle", "0", seed["posting"]["digest"]],
            root / "setup.log",
        )
        conditioning = parse(warmup.splitlines(), setup, seed)
        frozen = json.loads(execute(owner, {}, [PROBE, "frozen"]))
        conditioning["inventory"] = frozen
        save(root, "setup", conditioning)
        results = []
        clone_digest = None
        for i, arm in enumerate(args.arms):
            name = f"{i:02d}-{arm}"
            stage = name
            hold = args.hold_mib - (args.release_mib if arm == "relief" else 0)
            flags = policy_flags(arm)
            lines = execute(
                owner,
                dict(
                    env,
                    ANTFLY_BENCH_FIXED_TREE="probe",
                    ANTFLY_BENCH_MAINTENANCE_IO=1,
                    ANTFLY_BENCH_FIXED_LSM_MIB=cache_mib(arm),
                    ANTFLY_BENCH_FIXED_PRIME=int(args.prime and arm != "no-scan"),
                    ANTFLY_BENCH_FIXED_STARTUP_POOL=int(arm == "startup"),
                    ANTFLY_BENCH_CLONE_STORAGE=int(args.clone_storage),
                    **flags,
                ),
                [PROBE, frozen["digest"], str(hold), str(return_mib(arm))],
                root / (name + ".log"),
            )
            row = parse(lines.splitlines(), setup, seed)
            clone_digest = check_clone(row, clone_digest)
            row.update(
                arm=arm,
                hold_mib=hold,
                return_mib=return_mib(arm),
                flags=flags,
                posting=seed["posting"],
                inventory=frozen,
            )
            save(root, name, row)
            print(name, row["pressure"], row["hot"], flush=True)
            results.append(row)
        failures = {
            i: rejection_reasons(r)
            for i, r in enumerate(results)
            if r["arm"] == "control" and rejection_reasons(r)
        }
        control_bypasses = max(
            r["prime"]["bypassed"] for r in results if r["arm"] == "control"
        )
        bypass = [
            i for i, r in enumerate(results) if not exercised(r, control_bypasses)
        ]
        save(root, "status", dict(pressure_rejected=failures, policy_bypassed=bypass))
        if failures or bypass:
            raise RuntimeError(
                "diagnostic only, check control pressure and policy coverage"
            )
    except Exception as exc:
        if not (root / "status.json").exists():
            try:
                save(root, "failure", failure_receipt(owner, stage, exc))
            except OSError:
                pass  # Preserve the original failure when the disk is full.
        raise
    finally:
        # The container auto-removes if its owner exits during a failed probe.
        if docker("ps", "--quiet", "--filter", f"id={owner}"):
            docker("stop", "--time", "10", owner)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rows", type=int, default=65536)
    parser.add_argument("--queries", type=int, default=20)
    parser.add_argument("--callers", type=int, choices=(1, 8), default=1)
    parser.add_argument("--rate", type=int, default=300)
    parser.add_argument("--limit-mib", type=int, default=1280)
    parser.add_argument(
        "--clone-storage",
        action="store_true",
        help="verify and reset the mutable database state before each timed open",
    )
    parser.add_argument(
        "--trace-open",
        action="store_true",
        help="instrument DB allocator requests from probe open to teardown",
    )
    parser.add_argument(
        "--prime",
        action="store_true",
        help="scan primary keys before search to measure cache pollution",
    )
    parser.add_argument(
        "--trace-stages",
        action="store_true",
        help="attribute cgroup reads and bytes to single-caller search stages and require flat posting coverage",
    )
    parser.add_argument("--hold-mib", type=int, required=True)
    parser.add_argument("--release-mib", type=int, default=128)
    parser.add_argument("--image", default="python:3.12-alpine")
    parser.add_argument("--device", default="/dev/vdb")
    parser.add_argument("--device-id", default="253:16")
    parser.add_argument(
        "--arms",
        nargs="+",
        choices=POLICIES,
        default=[
            "control",
            "relief",
            "resident16",
            "selected",
            "adaptive",
            "lsm16",
            "control",
        ],
    )
    run(parser.parse_args())


if __name__ == "__main__":
    main()
