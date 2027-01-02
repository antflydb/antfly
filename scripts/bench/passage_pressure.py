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

"""Validate a slow filtered-search control before timing any treatment."""

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

PHASES = ("indexed", "settled", "reopened", "repeat")
STUDIES = (
    "baseline",
    "adaptive",
    "guarded",
    "tight75",
    "tight50",
    "certified",
    "routing",
)
POPULATIONS = (256, 512, 1024, 2048, 4096, 8192, 16384)
# Lower envelope of six slow 408-query, 6000-IOPS first dense passes.
MIN_CAP_MS = 1000 * 839041 / (6000 * 408)
MIN_MEDIAN_RATIO = 0.22746964820953283
TABLES = (
    "ALIGN_EXACT_ARENA",
    "EXACT_CACHE",
    "EXACT_LOCALITY",
    "COORDINATE_EXACT",
    "FLOAT16",
    "LSM_MERGE_READS",
    "COMPACT_METADATA_READS",
    "RETAIN_POSTING_PAGES",
    "RETAIN_VECTOR_DIRECTORY",
    "DEFER_SERVING_REWRITE",
    "ORDINAL_COMPACTION",
    "COVERAGE_BATCH_READS",
    "RESERVE_VECTOR_DIRECTORY",
    "RETAIN_LEVELED_PAGES",
    "RETAIN_TABLE_PAGES",
    "SST_NAVIGATION",
    "SST_COMPACT_PREFIXES",
    "FLATTEN_STAGES",
    "FLATTEN_SCAN_INPUTS",
    "FLATTEN_PAGE_PLAN",
)

# Match vdb_scale's policy. This driver runs standalone on the VM.
FLATTEN_STAGES = (
    "DEFER_CHECKPOINT_PATCHES",
    "FLATTEN_SCAN_PLAN",
    "FLATTEN_PAGE_PLAN",
    "FLATTEN_DIRECTORY_PLAN",
)

# Resolve the direct volume's actual block device. Filesystems on a
# partition report the partition ID, while io.max charges its parent.
BOOT = r"""
import hashlib, json, os, pathlib, shutil, sys
Path = pathlib.Path
c = Path('/sys/fs/cgroup')
target = os.environ['ANTFLY_BENCH_DENSE_IO_DEVICE']
dev = os.stat('.').st_dev
actual = f'{os.major(dev)}:{os.minor(dev)}'
p = Path('/sys/dev/block',actual).resolve(strict=True)
if actual != target and (not (p/'partition').is_file() or (p.parent/'dev').read_text().strip() != target):
    sys.exit('fixture is not on the throttled drive')
if not any(line.split()[0] == target and 'riops='+os.environ['RATE'] in line.split()
           for line in (c/'io.max').read_text().splitlines()):
    sys.exit('incorrect IOPS cap')
if int((c/'memory.max').read_text()) != int(os.environ['LIMIT_MIB'])*1024**2 or int((c/'memory.swap.max').read_text()) != 0:
    sys.exit('incorrect memory or swap limit')
quota, period = map(int,(c/'cpu.max').read_text().split())
if quota != 4 * period:
    sys.exit('incorrect CPU quota')
if shutil.disk_usage('.').free < 8*1024**3 + 32768*int(os.environ['ANTFLY_BENCH_MEMORY_ROWS']):
    sys.exit('insufficient free space for synthetic load')
if {k:v for k,v in os.environ.items() if k.startswith('ANTFLY_EXPERIMENT_') or k=='ANTFLY_HBC_VECTOR_BLOCK_ENCODING'} != json.loads(os.environ['FLAGS']):
    sys.exit('unexpected experiment overrides')
with open('bench','xb') as out:
    shutil.copyfileobj(sys.stdin.buffer, out)
with open('bench','rb') as exe:
    if hashlib.file_digest(exe,'sha256').hexdigest() != os.environ['EXPECTED']:
        sys.exit('binary mismatch')
os.chmod('bench',0o700)
os.execv('./bench',['./bench','--require-no-skips'])
"""


def integer(n, minimum=0):
    if type(n) is not int or n < minimum:
        raise ValueError("invalid or missing counter")
    return n


def summary(lines, setup):
    events = {}
    positions = {}
    for index, line in enumerate(lines):
        match = re.search(r"passage_([a-z_]+) (\{.*\})$", line)
        if match:
            positions[match[1]] = index
            events.setdefault(match[1], []).append(json.loads(match[2]))

    def one(key):
        (item,) = events.get(key, [])
        return item

    config = {
        "callers": setup["callers"],
        "schedule": setup["schedule"],
        "route": setup["route"],
        "rows": setup["rows"],
        "queries": setup["queries"],
        "active_rows": 5120,
        "dims": 768,
        "k": 100,
    }
    if one("config") != config:
        raise ValueError("unexpected fixture")
    load = one("load")
    integer(load["completed"], 1)
    integer(load["skipped"])
    if integer(load["ack_us"], 1) > integer(load["searchable_us"], 1):
        raise ValueError("impossible convergence time")
    slots = load["completed"] + load["skipped"]
    serving = integer(
        load.get("serving_us", load["searchable_us"]), load["searchable_us"]
    )
    if not (slots - 1) * 500_000 <= serving <= slots * 500_000:
        raise ValueError("unaccounted serving arrivals")
    seed = setup.get("seed_rows", 0)
    measured = lines
    rewrite = {}
    if seed:
        if one("seed") != {"rows": seed} or one("rewrite_start") != {
            "rows": setup["rows"]
        }:
            raise ValueError("wrong checkpoint boundary")
        tail = one("rewrite")
        start, request, end, stop = (
            positions[k] for k in ("seed", "rewrite_start", "rewrite", "load")
        )
        if not start < request < end < stop:
            raise ValueError("checkpoint markers out of order")
        if integer(tail["elapsed_us"]) > serving - load["searchable_us"]:
            raise ValueError("checkpoint outside serving interval")
        for key in ("reads", "bytes", "writes", "written"):
            integer(tail["device"][key])
        # An automatic publication during catch-up belongs to the measured
        # load, but cannot be credited to the explicit consolidation request.
        measured = lines[start + 1 : stop]
        rewrite["rewrite"] = {
            **tail,
            "publications": publication_activity(lines[request + 1 : end]),
        }
    elif (
        serving != load["searchable_us"]
        or {"seed", "rewrite_start", "rewrite"} & events.keys()
    ):
        raise ValueError("unexpected checkpoint interval")
    publications = publication_activity(measured)
    if seed and not publications["full"]:
        raise ValueError("no full publication after seed")
    if seed:
        inserted = setup["rows"] - seed
        rewrite["ingestion"] = {
            "inserted": inserted,
            "rows_per_searchable_second": inserted * 1_000_000 / load["searchable_us"],
            "checkpoint_bytes_per_insert": sum(
                value for key, value in publications.items() if key.endswith("_bytes")
            )
            / inserted,
        }
    phases = events.get("pass", [])
    if tuple(p["phase"] for p in phases) != PHASES:
        raise ValueError("missing or out-of-order search phase")
    for p in phases:
        integer(p["work"]["hbc_leaves_explored"], 1)
        integer(p["work"]["hbc_approx_vectors_scored"], 1)
        if setup.get("profile_exact"):
            local = p["locality"]
            for key in (
                "windows",
                "blocks",
                "wal",
                "cache_hits",
                "payload_bytes",
                "repeated_payloads",
                "page_touches",
                "distinct_pages",
                "contiguous_ranges",
                "backwards",
                "hints",
                "hints_avoided",
            ):
                integer(local[key])
            if (
                local["cache_hits"] > local["blocks"]
                or local["repeated_payloads"] > local["blocks"] - local["cache_hits"]
                or not local["contiguous_ranges"]
                <= local["distinct_pages"]
                <= local["page_touches"]
            ):
                raise ValueError("invalid locality counters")
    ordered = phases[0]["ordered"]
    if not re.fullmatch("[0-9a-f]{64}", ordered) or any(
        p["ordered"] != ordered for p in phases
    ):
        raise ValueError("ordered results changed on the same tree")
    for lat in [
        load["latency"],
        *(p["latency"] for p in phases),
        *(p["waves"] for p in phases),
    ]:
        quantiles = [integer(lat[k + "_us"], 1) for k in ("p50", "p95", "p99", "max")]
        if (
            sorted(quantiles) != quantiles
            or integer(lat["first_us"], 1) > quantiles[-1]
        ):
            raise ValueError("invalid latency distribution")
    io = events.get("io", [])
    keys = [
        (phase, q)
        for phase in ("load", "indexed", "maintenance", *PHASES[1:])
        for q in (range(1, 5) if phase in PHASES else [0])
    ]
    if [(p["phase"], p["quarter"]) for p in io] != keys:
        raise ValueError("incomplete device and memory intervals")
    for part in io:
        for field in ("reads", "bytes", "writes", "written"):
            integer(part["device"][field])
        for field in ("refaults", "major_faults", "anon", "file"):
            integer(part[field])
    truth = events.get("truth", [])
    if [x["cutoff"] for x in truth] != [20, 100]:
        raise ValueError("missing exhaustive reference")
    for x in truth:
        if (
            x["total"] != config["queries"] * x["cutoff"]
            or integer(x["matches"]) > x["total"]
        ):
            raise ValueError("invalid recall counts")
    return {
        "config": config,
        "publications": publications,
        **rewrite,
        "load": load,
        "phases": {p["phase"]: p["latency"] for p in phases},
        "waves": {p["phase"]: p["waves"] for p in phases},
        "work": {p["phase"]: p["work"] for p in phases},
        "locality": {p["phase"]: p.get("locality", {}) for p in phases},
        "ordered": ordered,
        "io": io,
        "truth": truth,
        "maintenance_us": integer(one("maintenance")["elapsed_us"]),
        "reopen_us": integer(one("reopen")["elapsed_us"]),
    }


def study_evidence(lines, study):
    """Check actual treatment coverage independently of elapsed time."""
    events = {}
    for line in lines:
        match = re.search(r"passage_(probe|unfiltered|route|overlap) (\{.*\})$", line)
        if match:
            events.setdefault(match[1], []).append(json.loads(match[2]))
    probes = events.get("probe", [])
    if tuple(p["phase"] for p in probes) != PHASES:
        raise ValueError("missing study phase")
    scale = {"tight75": 0.75, "tight50": 0.50}.get(study, 1)
    adaptive = study in ("adaptive", "guarded")
    counters = {}
    for p in probes:
        c = p["counters"]
        if (
            p["study"] != study
            or c["four_bit_scale"] != scale
            or c.get("tail_scale", 1) != (2.5 if study == "guarded" else 1)
            or c["adaptive"] is not adaptive
            or bool(integer(c["reordered"])) != adaptive
            or integer(c["outside"]) > integer(c["checked"])
        ):
            raise ValueError("wrong reranking treatment")
        integer(c["refined"], 1 if study in ("tight75", "tight50") else 0)
        counters[p["phase"]] = c
    result = {"name": study, "probes": counters}
    if study in ("baseline", "certified"):
        (broad,) = events.get("unfiltered", [])
        if not re.fullmatch("[0-9a-f]{64}", broad["ordered"]):
            raise ValueError("invalid broad ranking digest")
        integer(broad["work"]["hbc_leaves_explored"], 1)
        result["unfiltered"] = broad
    if study == "routing":
        result["routing"] = route_evidence(events)
    return result


def route_evidence(events):
    routes = events.get("route", [])
    overlaps = events.get("overlap", [])
    if len(routes) != len(POPULATIONS) * 12 or len(overlaps) != len(POPULATIONS) * 2:
        raise ValueError("incomplete routing sweep")
    if any(
        (r["requested"] == "auto") != (i < len(POPULATIONS) * 4)
        for i, r in enumerate(routes)
    ):
        raise ValueError("automatic choices must precede forced scans")
    result = []
    for eligible in POPULATIONS:
        for mode in ("auto", "hbc", "exact"):
            samples = [
                r
                for r in routes
                if r["eligible"] == eligible and r["requested"] == mode
            ]
            if len(samples) != 4 or any(
                type(r["exact"]) is not bool
                or (mode != "auto" and r["exact"] != (mode == "exact"))
                for r in samples
            ):
                raise ValueError("unexpected scorer")
            item = {
                "eligible": eligible,
                "requested": mode,
                "exact": sum(r["exact"] for r in samples),
                "elapsed_us": sum(integer(r["us"], 1) for r in samples),
                "reads": sum(integer(r["reads"]) for r in samples),
                "read_bytes": sum(integer(r["bytes"]) for r in samples),
                "reranked": sum(integer(r["reranked"]) for r in samples),
            }
            if mode != "exact":
                (o,) = [
                    v
                    for v in overlaps
                    if v["eligible"] == eligible and v["requested"] == mode
                ]
                if o["total"] != 400 or integer(o["matches"]) > o["total"]:
                    raise ValueError("invalid overlap")
                item.update(matches=o["matches"], total=o["total"])
            result.append(item)
    return result


def pressure(data):
    """Score only the control. A fix should be allowed to remove pressure."""
    q = integer(data["config"]["queries"], 20)
    rate = integer(data["setup"]["rate"], 1)
    first = data["phases"]["indexed"]
    quarters = [p for p in data["io"] if p["phase"] == "indexed"]
    if [p["quarter"] for p in quarters] != [1, 2, 3, 4]:
        raise ValueError("missing refault intervals")
    reads = [integer(p["device"]["reads"]) for p in quarters]
    cap_ms = 1000 * sum(reads) / (rate * q)
    ratio = integer(first["p50_us"], 1) / integer(first["p95_us"], 1)
    reasons = []
    if cap_ms < MIN_CAP_MS:
        reasons.append("insufficient_device_reads")
    if ratio < MIN_MEDIAN_RATIO:
        reasons.append("first_query_outliers")
    # File refaults distinguish repeatedly displaced data from a cold start.
    # Check disk work as well, so a handful of refaults cannot pass alone.
    for part, count in zip(quarters[2:], reads[2:]):
        if not integer(part["refaults"]) or 4000 * count / (rate * q) < MIN_CAP_MS / 2:
            reasons.append(f"no_sustained_pressure_q{part['quarter']}")
    return {
        "reads_per_query": sum(reads) / q,
        "cap_ms_per_query": cap_ms,
        "median_to_tail": ratio,
        "rejected_by": reasons,
    }


def validate_control(control, setup):
    if control["setup"] != setup or control["flags"]:
        raise ValueError("a matched, unmodified control is required")
    if setup.get("seed_rows") and (
        not control.get("publications", {}).get("full") or not control.get("rewrite")
    ):
        raise ValueError("missing checkpoint control")
    if control.get("study", {}).get("name") != (
        "baseline" if setup.get("study_control") else None
    ):
        raise ValueError("wrong study control")
    if (
        not control["work"]["indexed"]["hbc_leaves_explored"]
        or not control["work"]["indexed"]["hbc_approx_vectors_scored"]
        or control["config"]
        != {
            "callers": setup["callers"],
            "schedule": setup["schedule"],
            "route": setup["route"],
            "rows": setup["rows"],
            "queries": setup["queries"],
            "active_rows": 5120,
            "dims": 768,
            "k": 100,
        }
        or pressure(control)["rejected_by"]
    ):
        raise ValueError("control does not reproduce sustained pressure")


def phase_totals(data, phase):
    periods = [part for part in data["io"] if part["phase"] == phase]
    return {
        "reads": sum(part["device"]["reads"] for part in periods),
        "read_bytes": sum(part["device"]["bytes"] for part in periods),
        "written_bytes": sum(part["device"]["written"] for part in periods),
        "refaults": sum(part["refaults"] for part in periods),
        "major_faults": sum(part["major_faults"] for part in periods),
        "last_anon": periods[-1]["anon"],
        "last_file": periods[-1]["file"],
    }


def compare(control, data):
    validate_control(control, data["setup"])
    same = control["ordered"] == data["ordered"]
    return {
        "ordered_equal": same,
        "truth_equal": control["truth"] == data["truth"],
        "indexed_reads_ratio": (
            phase_totals(data, "indexed")["reads"]
            / phase_totals(control, "indexed")["reads"]
        ),
        "indexed_p95_ratio": (
            data["phases"]["indexed"]["p95_us"] / control["phases"]["indexed"]["p95_us"]
        ),
        "convergence_ratio": data["load"]["searchable_us"]
        / control["load"]["searchable_us"],
    }


def settings_for(enable, guard, io_aware):
    if guard and io_aware:
        raise ValueError("choose one routing policy")
    if "FLOAT16" in enable and len(set(enable)) > 1:
        raise ValueError("test the residual representation independently")
    if "ALIGN_EXACT_ARENA" in enable and len(set(enable)) > 1:
        raise ValueError("test physical placement independently of reader features")
    if "SST_COMPACT_PREFIXES" in enable and "SST_NAVIGATION" not in enable:
        raise ValueError("compact prefixes require SST navigation")
    if "FLATTEN_SCAN_INPUTS" in enable and "FLATTEN_STAGES" not in enable:
        raise ValueError("additional scan inputs require FLATTEN_STAGES")
    if "FLATTEN_PAGE_PLAN" in enable and "FLATTEN_STAGES" in enable:
        raise ValueError("FLATTEN_STAGES already includes FLATTEN_PAGE_PLAN")
    flags = {
        "ANTFLY_EXPERIMENT_" + name: "1"
        for option in enable
        if option != "FLOAT16"
        for name in (FLATTEN_STAGES if option == "FLATTEN_STAGES" else (option,))
    }
    if "FLOAT16" in enable:
        flags["ANTFLY_HBC_VECTOR_BLOCK_ENCODING"] = "float16"
    overrides = {
        **flags,
        "ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS": "0",
        "ANTFLY_EXPERIMENT_VECTOR_READ_PROFILE": "1",
    }
    if guard:
        overrides["ANTFLY_EXPERIMENT_CONSERVATIVE_EXACT"] = "1"
    if io_aware:
        overrides["ANTFLY_EXPERIMENT_IO_AWARE_EXACT"] = "1"
    return sorted(flags), overrides


def publication_activity(lines):
    """Only credit advice issued by a single successfully published full rewrite."""
    counts = {kind: 0 for kind in ("full", "delta", "compact_deltas")}
    costs = {kind + "_bytes": 0 for kind in counts}
    advice = {stage: dict(calls=0, bytes=0) for stage in ("page", "directory", "scan")}
    planned = page_planned = 0
    for line in lines:
        _, marker, tail = line.partition("passage_publication ")
        if not marker:
            continue
        fields = dict(item.split("=", 1) for item in tail.split())
        size = integer(int(fields["bytes"]), 1)
        kind = fields["kind"]
        if kind not in counts:
            raise ValueError("unexpected checkpoint type")
        counts[kind] += 1
        costs[kind + "_bytes"] += size
        if kind != "full":
            continue
        page_planned += (
            int(fields["page_plan_calls"]) > 0 and int(fields["page_plan_bytes"]) > 0
        )
        complete = True
        for stage, counters in advice.items():
            for metric in counters:
                amount = integer(int(fields[stage + "_plan_" + metric]))
                counters[metric] += amount
                complete &= amount > 0
        planned += complete
    return {
        **counts,
        **costs,
        "planned": planned,
        "page_planned": page_planned,
        "advice": advice,
    }


def navigation_activity(lines, flags):
    rows = [
        json.loads(line.split("passage_navigation ", 1)[1])
        for line in lines
        if "passage_navigation " in line
    ]
    if not rows and "ANTFLY_EXPERIMENT_SST_NAVIGATION" not in flags:
        return None
    (row,) = rows
    if row["enabled"] is not ("ANTFLY_EXPERIMENT_SST_NAVIGATION" in flags) or row[
        "compact"
    ] is not ("ANTFLY_EXPERIMENT_SST_COMPACT_PREFIXES" in flags):
        raise ValueError("navigation policy mismatch")
    integer(row["ceiling"], 1)
    for key in ("hits", "loads", "evictions", "bytes"):
        integer(row[key])
    return row


def treatment_evidence(control, data):
    """A cold posting or WAL fallback can silently bypass the treatment."""
    missing = []
    local = data["locality"]["indexed"]
    flags = data["flags"]
    if "ANTFLY_EXPERIMENT_SST_NAVIGATION" in flags and not (
        data.get("navigation") or {}
    ).get("loads"):
        missing.append("no_sst_index_loads")
    publications = data.get("publications", {})
    if "ANTFLY_EXPERIMENT_FLATTEN_DIRECTORY_PLAN" in flags:
        if not publications.get("planned"):
            missing.append("no_planned_full_publication")
    elif "ANTFLY_EXPERIMENT_FLATTEN_PAGE_PLAN" in flags and not publications.get(
        "page_planned"
    ):
        missing.append("no_topology_advice")
    if data.get("study", {}).get("name") == "certified":
        broad = data["study"]["unfiltered"]
        if (
            not broad["work"]["hbc_subgroup_leaves_scored"]
            or not broad["work"]["hbc_traversal_bound_resolutions"]
        ):
            missing.append("certificates_bypassed")
        if not broad.get("refined") or not control["study"]["unfiltered"].get(
            "refined"
        ):
            missing.append("missing_four_bit_refinement")
        if broad["ordered"] != control["study"]["unfiltered"]["ordered"]:
            missing.append("unfiltered_order_changed")
    if "ANTFLY_EXPERIMENT_ALIGN_EXACT_ARENA" in flags:
        baseline = control["locality"]["indexed"]
        before = baseline["blocks"] - baseline["cache_hits"]
        after = local["blocks"] - local["cache_hits"]
        if (
            not before
            or not after
            or local["page_touches"] * before >= baseline["page_touches"] * after
        ):
            missing.append("no_page_alignment_gain")
    if "ANTFLY_EXPERIMENT_EXACT_CACHE" in flags and not local["cache_hits"]:
        missing.append("no_exact_cache_hits")
    if "ANTFLY_EXPERIMENT_EXACT_LOCALITY" in flags and (
        not local["windows"]
        or not control["locality"]["indexed"]["backwards"]
        or local["backwards"]
    ):
        missing.append("no_verified_reordering")
    if "ANTFLY_EXPERIMENT_COORDINATE_EXACT" in flags and not local["hints_avoided"]:
        missing.append("no_suppressed_hints")
    if "ANTFLY_HBC_VECTOR_BLOCK_ENCODING" in flags and not (
        data["work"]["indexed"]["hbc_rerank_vector_projection_reads"]
        and data["work"]["indexed"]["hbc_rerank_vector_residual_reads"]
    ):
        missing.append("no_projection_and_completion")
    return missing


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def run(args):
    if not (
        5120 <= args.rows <= 1_000_000
        and 20 <= args.queries <= 512
        and args.callers in (1, 8)
        and args.queries % (4 * args.callers) == 0
    ):
        raise ValueError("invalid row or query count")
    if args.rate <= 0 or args.limit_mib <= 0:
        raise ValueError("invalid resource cap")
    if args.seed_rows and (
        args.schedule != "controlled"
        or args.route != "hbc"
        or args.study
        or args.callers != 1
        or args.seed_rows % 128
        or not 5120 <= args.seed_rows <= args.rows - 1024
    ):
        raise ValueError(
            "use a batch-aligned seed with single-caller controlled HBC and at least 1024 new rows"
        )
    if (args.guard_exact or args.io_aware) and args.route == "hbc":
        raise ValueError("exact-scan guard requires automatic routing")
    if args.output.exists() or args.output.suffix != ".json":
        raise ValueError("provide a fresh .json receipt path")
    if docker("ps", "-q"):
        raise RuntimeError("benchmark requires an idle VM")
    image = docker("image", "inspect", "-f", "{{.Id}}", args.image)
    setup = {
        "sha256": hashlib.sha256(args.binary.read_bytes()).hexdigest(),
        "image": image,
        "schedule": args.schedule,
        "route": args.route,
        "rows": args.rows,
        "queries": args.queries,
        "rate": args.rate,
        "device": args.device_id,
        "limit_mib": args.limit_mib,
        "guard_exact": args.guard_exact,
        "io_aware": args.io_aware,
        "profile_exact": True,
        "callers": args.callers,
    }
    flags, overrides = settings_for(args.enable, args.guard_exact, args.io_aware)
    if args.seed_rows:
        setup["seed_rows"] = args.seed_rows
    if args.study:
        if (
            args.callers != 1
            or args.schedule != "controlled"
            or args.route != "hbc"
            or args.enable
            or args.rows != 65536
        ):
            raise ValueError(
                "use single-caller controlled HBC at 65,536 rows without storage overrides"
            )
        setup["study_control"] = args.study != "routing"
        if args.study == "certified":
            overrides["ANTFLY_EXPERIMENT_SUBGROUPS_8"] = "1"
            overrides["ANTFLY_EXPERIMENT_CERTIFIED_SUBGROUPS"] = "1"
        if args.study not in ("baseline", "routing"):
            flags = ["study:" + args.study]
    control = None
    if bool(flags) != bool(args.control):
        raise ValueError("treatment flags and a verified control are required together")
    if args.control:
        control = json.loads(args.control.read_text())
        validate_control(control, setup)
    # Keep the route experiment separate from storage treatments. It can
    # alter recall and must match between both sides of a comparison.
    limit = f"{args.limit_mib}m"
    cmd = [
        "docker",
        "run",
        "-i",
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
    ]
    settings = {
        "ANTFLY_BENCH_PASSAGE_SCHEDULE": args.schedule,
        "ANTFLY_BENCH_PASSAGE_ROUTE": args.route,
        "ANTFLY_BENCH_MEMORY_ROWS": args.rows,
        "ANTFLY_BENCH_PASSAGE_QUERIES": args.queries,
        "ANTFLY_BENCH_PASSAGE_CALLERS": args.callers,
        "ANTFLY_BENCH_DENSE_IO_DEVICE": args.device_id,
        "LIMIT_MIB": args.limit_mib,
        "RATE": args.rate,
        "EXPECTED": setup["sha256"],
        "FLAGS": json.dumps(overrides, sort_keys=True),
        **overrides,
    }
    if args.study:
        settings["ANTFLY_BENCH_PASSAGE_STUDY"] = args.study
    if args.seed_rows:
        settings["ANTFLY_BENCH_PASSAGE_SEED_ROWS"] = args.seed_rows
    for key, value in settings.items():
        cmd.extend(["--env", f"{key}={value}"])
    cmd.extend([image, "python3", "-c", BOOT])
    log = args.output.with_suffix(".log")
    with log.open("xb") as output, args.binary.open("rb") as binary:
        status = subprocess.run(
            cmd, check=False, stdin=binary, stdout=output, stderr=subprocess.STDOUT
        )
    if status.returncode:
        raise RuntimeError(f"fixture exited {status.returncode}, inspect {log.name}")
    lines = log.read_text().splitlines()
    data = summary(lines, setup)
    data["navigation"] = navigation_activity(lines, flags)
    if args.study:
        data["study"] = study_evidence(lines, args.study)
    data.update(setup=setup, flags=flags)
    data["totals"] = {
        phase: phase_totals(data, phase) for phase in ("load", "maintenance", *PHASES)
    }
    if control:
        data["comparison"] = compare(control, data)
        data["comparison"]["unverified"] = treatment_evidence(control, data)
    else:
        data["pressure"] = pressure(data)
    with args.output.open("x") as receipt:
        json.dump(data, receipt, allow_nan=False, indent=2)
    if not control and data["pressure"]["rejected_by"]:
        return "insufficient pressure"
    if (
        control
        and args.schedule == "controlled"
        and not (
            data["comparison"]["ordered_equal"] and data["comparison"]["truth_equal"]
        )
    ):
        return "controlled replay mismatch"
    if control and data["comparison"]["unverified"]:
        return "unverified treatment"
    if data["load"]["skipped"]:
        return "skipped serving arrivals"
    return None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--schedule", choices=["live", "controlled"], required=True)
    parser.add_argument(
        "--route",
        choices=["auto", "hbc"],
        default="auto",
        help="Observe normal scoring or pin HBC for small-population storage controls",
    )
    # Ten groups of 22,528 exceed the 16 Mi-component exact scan limit
    # at 768 dimensions. Tiny groups can silently exercise another scorer.
    parser.add_argument("--rows", type=int, default=225280)
    parser.add_argument(
        "--seed-rows",
        type=int,
        default=0,
        help="Build this many rows before timing the remaining inserts and a full checkpoint. --rows includes the seed.",
    )
    parser.add_argument("--queries", type=int, default=40)
    parser.add_argument(
        "--callers",
        type=int,
        choices=(1, 8),
        default=1,
        help="Concurrent queries per wave, with complete waves in each quarter",
    )
    parser.add_argument("--limit-mib", type=int, required=True)
    parser.add_argument("--rate", type=int, default=300)
    parser.add_argument("--device", default="/dev/vdb")
    parser.add_argument("--device-id", default="253:16")
    parser.add_argument("--image", default="python:3.12-alpine")
    parser.add_argument("--control", type=Path)
    parser.add_argument(
        "--study",
        choices=STUDIES,
        help="Four-bit benchmark only. Use baseline as the control except for the standalone routing sweep.",
    )
    parser.add_argument(
        "--guard-exact",
        action="store_true",
        help="Use the experimental speculative exact-scan guard in both arms",
    )
    parser.add_argument(
        "--io-aware",
        action="store_true",
        help="Price large external scans using measured HBC artifact miss costs",
    )
    parser.add_argument("--enable", action="append", choices=TABLES, default=[])
    reason = run(parser.parse_args())
    if reason:
        sys.exit(reason)
