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

"""Run the generated-passage memory experiment against an idle Linux Docker VM.

An isolated, direct volume per run avoids both overlay copy-up and reusing a
different arm's page cache. Only the synthetic fixture and sampler enter it.
"""

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

from passage_memory_cycles import transition_summary

# Keep the sampler in the workload cgroup. Reads here are after each marker,
# separate from the exact device intervals printed within Zig.
SAMPLER = r"""
import json, os, pathlib, subprocess
root=pathlib.Path('/sys/fs/cgroup')
def counters(name):
    return {k:int(v) for k,v in (line.split() for line in (root/name).read_text().splitlines())}
def io():
    for line in (root/'io.stat').read_text().splitlines():
        fields=line.split()
        if fields and fields[0]==os.environ['ANTFLY_BENCH_DENSE_IO_DEVICE']:
            if len(fields)==1:  # Device exists before its first charged I/O.
                return None
            items=dict(v.split('=',1) for v in fields[1:])
            return {k:int(items[k]) for k in ('rbytes','wbytes','rios','wios')}
    return None
if (root/'memory.max').read_text().strip()!=str(int(os.environ['LIMIT_MIB'])*1024**2):
    raise ValueError('memory cap mismatch')
if not any(line.split()[0]==os.environ['ANTFLY_BENCH_DENSE_IO_DEVICE'] and
           'riops='+os.environ['RATE'] in line.split() for line in (root/'io.max').read_text().splitlines()):
    raise ValueError('device cap mismatch')
with subprocess.Popen(['/fixture','--require-no-skips'],stdout=subprocess.PIPE,
                      stderr=subprocess.STDOUT,text=True) as proc:
    for line in proc.stdout:
        print(line,end='')
        if 'memory_cycle {' in line or 'memory_transition {' in line:
            kind='memory_cycle' if 'memory_cycle {' in line else 'memory_transition'
            item=json.loads(line.split(kind+' ',1)[1])
            mem=counters('memory.stat')
            print('group_sample', json.dumps(dict(
                phase=item['phase'],kind=kind,peak=int((root/'memory.peak').read_text()),
                **{key:mem[key] for key in ('anon','file','pgmajfault','workingset_refault_file')},
                events=counters('memory.events'),io=io())),flush=True)
    raise SystemExit(proc.wait())
"""


def records(lines, kind):
    label = kind + " "
    return [
        json.loads(line.split(label, 1)[1]) for line in lines if label + "{" in line
    ]


def check(
    lines, queries, *, release, transient, owners, construction=False, storage=False
):
    result = transition_summary(lines, queries, False)
    slab_samples = records(lines, "memory_construction_slabs")
    if len(slab_samples) != int(construction or storage):
        raise ValueError("unexpected construction slab sample count")
    if construction or storage:
        (slab,) = slab_samples
        if (
            type(slab.get("peak")) is not int
            or not 0 < slab["peak"] <= (2048 if storage else 512) * 1024**2
            or slab["peak"] % 32768
            or type(slab.get("fallbacks")) is not int
            or slab["fallbacks"] < 0
        ):
            raise ValueError("unexercised or invalid construction slab pool")
        result["construction_slabs"] = slab
    if not all(i["device"] is not None for i in result["intervals"].values()):
        raise ValueError("missing device counters")
    samples = records(lines, "memory_cycle")
    groups = records(lines, "group_sample")
    releases = records(lines, "memory_block_release")
    origins = records(lines, "memory_origins")
    if (
        not samples
        or samples[-1]["phase"] != "closed"
        or samples[-1]["live"]
        or samples[-1]["blocks"]
    ):
        raise ValueError("fixture failed to release tracked state")
    expected = [
        (name, json.loads(line.split(name + " ", 1)[1])["phase"])
        for line in lines
        for name in ("memory_cycle", "memory_transition")
        if name + " {" in line
    ]
    if [(g["kind"], g["phase"]) for g in groups] != expected or any(
        g["events"]["oom"] or g["events"]["oom_kill"] for g in groups
    ):
        raise ValueError("missing memory samples or cgroup exhaustion")
    if len(releases) != int(release) or (release and releases[0]["bytes"] <= 0):
        raise ValueError("wrong or unexercised release arm")
    (indexed,) = (s for s in samples if s["phase"] == "indexed")
    (resumed,) = (s for s in samples if s["phase"] == "resumed")
    if any(s.get("search_route") != "hbc" for s in (indexed, resumed)):
        raise ValueError("expected filtered HBC searches")
    if transient and indexed["transient_scan"] + indexed["transient_first"] == 0:
        raise ValueError("transient admission never ran")
    if len(origins) != (len(samples) if owners else 0):
        raise ValueError("incomplete allocation ledger")
    for sample, origin in zip(samples if owners else [], origins, strict=True):
        matrix = origin.get("sizes_by_owner")
        if matrix is not None and (
            len(matrix) != len(origin["names"])
            or any(
                len(row) != 3 or any(type(n) is not int or n < 0 for n in row)
                for row in matrix
            )
            or list(map(sum, matrix)) != origin["bytes"]
            or list(map(sum, zip(*matrix, strict=True))) != origin["sizes"]
        ):
            raise ValueError("inconsistent allocation size attribution")
        if (
            sample["phase"] != origin["phase"]
            or sample["cycle"] != origin["cycle"]
            or len(origin["sizes"]) != 3
            or len(set(origin["names"])) != len(origin["names"])
            or any(
                type(n) is not int or n < 0
                for n in origin["sizes"] + origin["blocks"] + origin["bytes"]
            )
            or sum(origin["sizes"]) != sum(origin["bytes"])
            or len(origin["bytes"]) != len(origin["names"])
            or len(origin["blocks"]) != len(origin["names"])
        ):
            raise ValueError("inconsistent ownership sample")
    (progress,) = records(lines, "memory_progress")
    previous = dict.fromkeys(("rbytes", "wbytes", "rios", "wios"), 0)
    for group in groups:
        io = group["io"]
        if io is None and group["phase"] == "baseline":
            continue
        if io is None or any(
            type(io.get(key)) is not int or io[key] < value
            for key, value in previous.items()
        ):
            raise ValueError("missing or decreasing cgroup I/O")
        previous = io
    for s in samples:
        s.pop("ordered_rows", None)
    return dict(
        progress=progress,
        samples=samples,
        groups=groups,
        origins=origins,
        release=releases,
        **result,
    )


HANDOFF = ("control", "replay", "scratch", "trim", "combined")


def handoff_settings(arm, count, *, allocator="ordinary"):
    if arm not in HANDOFF or not 1 <= count <= 512:
        raise ValueError("invalid handoff configuration")
    # Only change the lifetime of construction allocations in a separate
    # comparison against the ordinary handoff control.
    if allocator != "ordinary" and (arm != "control" or allocator != "construction"):
        raise ValueError("isolate construction from handoff reclamation")
    return {
        "ANTFLY_BENCH_MEMORY_HANDOFF_QUERIES": count,
        "ANTFLY_EXPERIMENT_CENTROID_READAHEAD": 1,
        "ANTFLY_EXPERIMENT_COMPACT_VECTOR_REFERENCES": 1,
        "ANTFLY_EXPERIMENT_VECTOR_HASH_PREFIXES": 1,
        "ANTFLY_EXPERIMENT_COMPACT_METADATA_READS": 1,
        "ANTFLY_EXPERIMENT_POST_INGEST_RECLAIM": 1,
        "ANTFLY_EXPERIMENT_POST_REPLAY_RECLAIM": int(arm != "control"),
        "ANTFLY_EXPERIMENT_DRAIN_IDLE_SCRATCH": int(arm in ("scratch", "combined")),
        "ANTFLY_EXPERIMENT_POST_INGEST_READ_TRIM": int(arm in ("trim", "combined")),
    }


def verify_handoff(lines, samples, arm, count, cache_mib):
    events = records(lines, "memory_handoff")
    boundaries = ("caught_up", "before_indexed_search", "indexed", "idle")
    selected = [s for s in samples if s["phase"] in boundaries]
    if len(events) != 1 or tuple(s["phase"] for s in selected) != boundaries:
        raise ValueError("incomplete handoff")
    event = events[0]
    if (
        event["queries"] != count
        or type(event["elapsed_ns"]) is not int
        or event["elapsed_ns"] <= 0
        or type(event["released"]) is not int
        or event["released"] < 0
        or any(s["cache_soft"] != cache_mib * 1024**2 for s in selected)
        or any(type(s["replay_trim_armed"]) is not bool for s in selected)
    ):
        raise ValueError("invalid handoff")
    delta = [s["read_trim_bytes"] for s in selected]
    if any(type(v) is not int or v < 0 for v in delta) or sorted(delta) != delta:
        raise ValueError("invalid trim accounting")
    armed = selected[0]["replay_trim_armed"]
    if (arm == "control" and any(s["replay_trim_armed"] for s in selected)) or (
        arm not in ("trim", "combined") and delta[-1]
    ):
        raise ValueError("unexpected handoff activation")
    # A request for a feature is not evidence it ran. Keep negative controls
    # and blocked attempts distinguishable in the receipt.
    return dict(
        event,
        arm=arm,
        replay_armed_at_catchup=armed,
        cold_bytes_before_dense=delta[1] - delta[0],
        cold_bytes_through_idle=delta[-1] - delta[0],
    )


def compare(control, trial):
    if control["settings"].get("ANTFLY_BENCH_MEMORY_HANDOFF_QUERIES", 0) != trial[
        "settings"
    ].get("ANTFLY_BENCH_MEMORY_HANDOFF_QUERIES", 0):
        raise ValueError("different lexical workload")
    if control["settings"].get("ANTFLY_BENCH_MEMORY_HANDOFF_QUERIES"):
        for key in (
            "ANTFLY_BENCH_MEMORY_CACHE_MIB",
            "ANTFLY_BENCH_MEMORY_IDLE_MS",
            "ANTFLY_BENCH_MEMORY_ORIGINS",
            "ANTFLY_BENCH_DENSE_IO_DEVICE",
            "LIMIT_MIB",
            "RATE",
        ):
            if control["settings"][key] != trial["settings"][key]:
                raise ValueError(f"different {key} in handoff reference")
        if control["sha256"] != trial["sha256"]:
            raise ValueError("different handoff worker")
    for key in ("ROWS", "SEED_OFFSET", "TRANSITION_QUERIES"):
        field = "ANTFLY_BENCH_MEMORY_" + key
        if control["settings"][field] != trial["settings"][field]:
            raise ValueError(f"different {key} in reference")
    if control["recall_at_10"] != trial["recall_at_10"] or any(
        result["ordered"] != control["passes"][0]["ordered"]
        for receipt in (control, trial)
        for result in receipt["passes"]
    ):
        raise ValueError("different recall or ordered results")


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def run(args):
    if (
        not args.binary.is_file()
        or hashlib.sha256(args.binary.read_bytes()).hexdigest() != args.sha256
    ):
        raise ValueError("binary mismatch")
    if docker("ps", "-q"):
        raise RuntimeError("benchmark requires an idle VM")
    if args.output.suffix != ".json":
        raise ValueError("expect a .json receipt path")
    if args.output.exists():
        raise FileExistsError(args.output)
    env = {
        "ROWS": args.rows,
        "CYCLES": 1,
        "SEED_OFFSET": args.seed,
        "TRANSITION_QUERIES": args.queries,
        "IDLE_MS": args.quiet_ms,
        "SYNC": 1,
        "COLLECT": 1,
        "TRUTH": 1,
        "FILTERED": 1,
        "CHECK_ORDER": 1,
        "CACHE_MIB": args.cache_mib,
        "RELEASE_BLOCKS": int(args.release),
        "TRANSIENT_BUILD": int(args.transient),
        "ORIGINS": int(args.owners),
        "SITES": int(args.owners),
        "PAGE_CLASS": {
            "ordinary": 0,
            "slabs": 1,
            "construction": 1,
            "storage": 1,
            "medium": 2,
            "large": 3,
        }[args.allocator],
        "RECYCLE": int(args.allocator in ("slabs", "construction", "storage")),
    }
    settings = {"ANTFLY_BENCH_MEMORY_" + k: v for k, v in env.items()}
    if args.ingest_guard:
        settings["ANTFLY_EXPERIMENT_INGEST_CACHE_GUARD"] = 1
    if args.drain_scratch:
        settings["ANTFLY_EXPERIMENT_DRAIN_IDLE_SCRATCH"] = 1
        settings["ANTFLY_EXPERIMENT_POST_REPLAY_RECLAIM"] = 1
    if args.allocator == "construction":
        settings["ANTFLY_EXPERIMENT_CONSTRUCTION_SLABS"] = 1
    if args.allocator == "storage":
        settings["ANTFLY_EXPERIMENT_STORAGE_SLABS"] = 1
    settings.update(
        ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS=0,
        ANTFLY_BENCH_MAINTENANCE_IO=1,
        ANTFLY_BENCH_DENSE_IO_DEVICE=args.device_id,
        LIMIT_MIB=args.limit_mib,
        RATE=args.rate,
        ANTFLY_EXPERIMENT_LSM_MERGE_READS=int(args.grouped),
        ANTFLY_EXPERIMENT_LSM_MERGE_PACING=int(args.pace_merges),
        ANTFLY_EXPERIMENT_ORDINAL_SCOPE=int(args.ordinal_scope),
        ANTFLY_EXPERIMENT_ORDINAL_COMPACTION=int(args.ordinal_compaction),
        ANTFLY_BENCH_ORDINAL_IO=int(args.trace_ordinals),
        ANTFLY_EXPERIMENT_LSM_MERGE_SCRATCH=int(args.scratch),
        ANTFLY_EXPERIMENT_COMPACT_METADATA_READS=int(args.compact),
        ANTFLY_EXPERIMENT_RETAIN_VECTOR_DIRECTORY=int(args.retain_directory),
        ANTFLY_EXPERIMENT_RETAIN_LEVELED_PAGES=int(args.retain_leveled),
    )
    if args.defer_rewrite:
        settings["ANTFLY_EXPERIMENT_DEFER_SERVING_REWRITE"] = 1
    if args.retain:
        settings.update(
            ANTFLY_EXPERIMENT_RETAIN_POSTING_PAGES=1,
            ANTFLY_EXPERIMENT_RETAIN_TABLE_PAGES=1,
        )
    if args.handoff:
        if args.release or args.transient or args.drain_scratch or args.ingest_guard:
            raise ValueError(
                "isolate the handoff from admission and eviction overrides"
            )
        settings.update(
            handoff_settings(
                args.handoff, args.lexical_queries, allocator=args.allocator
            )
        )
    limit = f"{args.limit_mib}m"
    command = [
        "create",
        "--pull=never",
        "--network=none",
        "--cpus",
        "4",
        "--memory",
        limit,
        "--memory-swap",
        limit,
        "--device-read-iops",
        f"{args.device}:{args.rate}",
        "--volume",
        "/work",
        "--workdir",
        "/work",
    ]
    for key, value in settings.items():
        command.extend(["--env", f"{key}={value}"])
    log = args.output.with_suffix(".log")
    with log.open("x") as receipt:
        cid = docker(*command, args.image, "python3", "-u", "-c", SAMPLER)
        try:
            docker("cp", str(args.binary), cid + ":/fixture")
            subprocess.run(
                ["docker", "start", "-a", cid],
                stdout=receipt,
                stderr=subprocess.STDOUT,
                check=True,
            )
            if docker("inspect", "-f", "{{.State.ExitCode}}", cid) != "0":
                raise RuntimeError("fixture failed")
        finally:
            docker("rm", "-v", cid)
    summary = check(
        log.read_text().splitlines(),
        args.queries,
        release=args.release,
        transient=args.transient,
        owners=args.owners,
        construction=args.allocator == "construction",
        storage=args.allocator == "storage",
    )
    if args.ingest_guard and not any(
        s["transient_first"] for s in summary["samples"] if s["phase"] == "indexed"
    ):
        raise ValueError("no first-use admission bypasses before indexed search")
    if args.handoff:
        summary["handoff"] = verify_handoff(
            log.read_text().splitlines(),
            summary["samples"],
            args.handoff,
            args.lexical_queries,
            args.cache_mib,
        )
    result = dict(sha256=args.sha256, settings=settings, **summary)
    if args.reference:
        compare(json.loads(args.reference.read_text()), result)
    with args.output.open("x") as output:
        json.dump(result, output, allow_nan=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("sha256")
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--reference", type=Path, help="Check order and recall against this receipt"
    )
    parser.add_argument("--image", default="python:3.12-alpine")
    parser.add_argument("--device", default="/dev/vdb")
    parser.add_argument("--device-id", default="253:16")
    parser.add_argument("--rate", type=int, default=300)
    parser.add_argument("--rows", type=int, default=65536)
    parser.add_argument("--queries", type=int, default=128)
    parser.add_argument("--handoff", choices=HANDOFF)
    parser.add_argument("--lexical-queries", type=int, default=128)
    parser.add_argument("--quiet-ms", type=int, default=15000)
    parser.add_argument("--cache-mib", type=int, default=16)
    parser.add_argument("--limit-mib", type=int, default=1024)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument(
        "--allocator",
        choices=("ordinary", "slabs", "construction", "storage", "medium", "large"),
        default="ordinary",
    )
    for name in (
        "release",
        "drain-scratch",
        "owners",
        "retain",
        "retain-directory",
        "retain-leveled",
        "defer-rewrite",
        "grouped",
        "pace-merges",
        "ordinal-scope",
        "ordinal-compaction",
        "trace-ordinals",
        "scratch",
        "compact",
    ):
        parser.add_argument("--" + name, action="store_true")
    admission = parser.add_mutually_exclusive_group()
    admission.add_argument("--transient", action="store_true")
    admission.add_argument("--ingest-guard", action="store_true")
    run(parser.parse_args())
