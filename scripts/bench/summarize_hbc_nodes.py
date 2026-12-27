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

"""Compare matched 1536-dimensional HBC node policy screens."""

import json
import re
import sys
from pathlib import Path

from summarize_hbc_cycles import one, parse, verified_reader

ORDER = ["control", "budget", "cache", "cache", "budget", "control"]


def checkpoint_start(rows, sequence, attempt):
    """Seal subtimers are nested. Dispatch can overlap worker execution."""
    trace = one(
        rows,
        rf"info: dense_checkpoint_start sequence={sequence} attempt={attempt} rotated=true "
        r"lock_ns=(\d+) select_ns=(\d+) metadata_ns=(\d+) seal_ns=(\d+) "
        r"sync_ns=(\d+) next_ns=(\d+) current_ns=(\d+) setup_ns=(\d+)",
    )
    bounds = one(
        rows,
        r"quick_boundaries full=false prequeue_ns=(\d+) queued_to_done_ns=(\d+) "
        r"postcompletion_ns=(\d+) start_call_ns=(\d+)",
    )
    total = one(rows, r"quick_checkpoint full=false build_us=(\d+) publish_us=\d+")
    lock, select, metadata, seal, sync, new, current, setup = map(int, trace.groups())
    pre, worker, post, call = map(int, bounds.groups())
    rest = seal - sync - new - current
    outside = pre - lock - select - metadata - seal - setup
    if (
        min(rest, outside) < 0
        or call < pre
        or call > pre + worker + post
        or (pre + worker + post) // 1000 != int(total[1])
    ):
        raise ValueError("invalid checkpoint dispatch timing")
    return {
        "prequeue": pre,
        "lock": lock,
        "select": select,
        "metadata": metadata,
        "sync": sync,
        "next_wal": new,
        "current": current,
        "seal_other": rest,
        "setup": setup,
        "outside": outside,
    }


def worker_io(rows, sequence):
    """Partition checkpoint I/O by elapsed phase, including overlapping reads."""
    events = [line for line in rows if line.startswith("quick_worker ")]
    stages = ("begin", "overlay", "topology", "scans", "directory")
    if len(events) != len(stages):
        raise ValueError("missing or duplicate checkpoint samples")
    counters = ("reads", "bytes", "writes", "written")
    outer = one(
        rows,
        r"quick_io stage=checkpoint elapsed_ns=\d+ loads=(\d+) reads=(\d+) read_bytes=(\d+) writes=(\d+) written_bytes=(\d+)",
    )
    loads, *left = map(int, outer.groups())
    result = {}
    previous = None
    for event, stage in zip(events, stages, strict=True):
        current = list(
            map(
                int,
                one(
                    [event],
                    rf"quick_worker sequence={sequence} phase={stage} reads=(\d+) bytes=(\d+) writes=(\d+) written=(\d+)",
                ).groups(),
            )
        )
        if previous is not None:
            delta = [x - y for x, y in zip(current, previous, strict=True)]
            left = [x - y for x, y in zip(left, delta, strict=True)]
            if min(delta) < 0 or min(left) < 0:
                raise ValueError("inconsistent checkpoint device counters")
            result[stage] = dict(zip(counters, delta, strict=True))
        previous = current
    result["outside"] = dict(zip(counters, left, strict=True))
    return result, loads


def flatten_hints(rows, end, nodes):
    log = one(
        rows, rf"info: dense_flatten_plan sequence={end} calls=(\d+) hint_bytes=(\d+)"
    )
    hints, size = map(int, log.groups())
    if (
        not (0 < hints * 8192 <= size <= hints * 1024**2)
        or size % 4096
        or size > nodes * 8 * 1024**2
    ):
        raise ValueError("inactive or invalid full rewrite planner")
    return {"flatten_calls": hints, "flatten_bytes": size}


def node_trial(
    text,
    policy,
    cold,
    *,
    small_delta=False,
    localized=False,
    refill=False,
    sampled=False,
    prefetch=False,
    start_profile=False,
    direct=False,
    interruption=None,
    reserve=None,
    allow_idle_plan=False,
    cut=False,
    flatten=False,
    reader=None,
    directory_plan=False,
):
    # Early standalone builds escaped the line ending on this marker.
    text = re.sub(r"(quick_evicted segment=\d+ pages=\d+ bytes=\d+)\\n", r"\1\n", text)
    if direct and (policy != "delta" or not prefetch):
        raise ValueError("direct planner requires a delta checkpoint plan")
    expect_budget = direct or policy == "budget"
    full = policy == "full"
    stamps, metrics = parse(
        text,
        int(reserve is not None),
        small_delta=small_delta,
        full=full,
        parked=reader == "parked",
    )
    if (localized or refill) and "reader drain ms" not in metrics:
        raise ValueError("localized trials require a pinned publication reader")
    lines = text.splitlines()
    if reserve is not None:
        one(lines, f"reserve_scan_edges={int(reserve)}")
    elif any(
        line.startswith(("quick_edge_limit ", "reserve_scan_edges=")) for line in lines
    ):
        raise ValueError("unexpected scaled edge budget")
    if reader is not None:
        if (
            reader not in ("active", "parked")
            or not flatten
            or (reader == "active") != ("reader drain ms" in metrics)
        ):
            raise ValueError("wrong reader state")
        metrics["checkpoint_reader"] = reader
        metrics["directory_plan"] = directory_plan
        metrics["sampled_refill"] = sampled
    elif "quick_worker " in text:
        raise ValueError("unexpected worker instrumentation")
    if not directory_plan and "dense_flatten_directory " in text:
        raise ValueError("unexpected directory plan")
    if flatten and (not full or not cut):
        raise ValueError("expected full matrix rewrite")
    if not flatten and "dense_flatten_plan " in text:
        raise ValueError("unexpected full rewrite planner")
    if not prefetch and any("dense_checkpoint_page_plan " in line for line in lines):
        raise ValueError("unexpected checkpoint page plan")
    if sampled:
        if not refill:
            raise ValueError("sampling requires refill")
        one(lines, "sample_residency=1")
    elif any(line.startswith("sample_residency=") for line in lines):
        raise ValueError("unexpected residency sampling")
    if refill:
        one(lines, "refill_evicted=1")
    elif any(line.startswith("refill_evicted=") for line in lines):
        raise ValueError("unexpected eviction refill")
    if policy in ("delta", "full", "window"):
        one(lines, f"quick_layout full={str(full).lower()}")
    elif any(line.startswith("quick_layout ") for line in lines):
        raise ValueError("unexpected layout override")
    one(
        lines,
        f"node_budget={int(expect_budget)} node_cache={int(policy == 'cache')}",
    )
    sample = one(
        lines, r"quick_input rows=28672 dims=1536 queries=256 hash=([0-9a-f]+)"
    )[1]
    encode = quantized_saved = wal_bytes = 0
    cycles = []
    charged = hits = lookup = bases = saved = quantized = read_bytes = 0
    calls = primed = grouped = 0
    for i, section in enumerate(text.split("quick_cycle start=")[1:], 1):
        end = (25600 + 1024 * i) if small_delta else (4096 + 8192 * i)
        rows = section.splitlines()
        evicted = [line for line in rows if line.startswith("quick_evicted ")]
        if len(evicted) != (1 if full else i if cold else 0):
            raise ValueError("unverified checkpoint residency")
        for j, line in enumerate(evicted):
            one([line], rf"quick_evicted segment={j} pages=[1-9]\d* bytes=[1-9]\d*")
        io = one(
            rows,
            r"quick_io stage=checkpoint elapsed_ns=([1-9]\d*) .*read_bytes=(\d+) .*",
        )
        read_bytes += int(io[2])
        publication = one(
            rows,
            rf"info: dense posting checkpoint published .*sequence={end} bytes=([1-9]\d*) .*wal_prefix_bytes=([1-9]\d*) .*",
        )
        if policy in ("full", "delta", "window"):
            kind = "full" if full else "delta"
            start = one(
                rows,
                rf"info: dense posting checkpoint build started generation=(\d+) sequence={end} wal_prefix_bytes={publication[2]} kind={kind} chain_deltas={0 if full else i - 1} .*trigger=explicit .*changed_scan_keys=(\d+) node_count=([1-9]\d*) attempt=(\d+_\d+)",
            )
            one([publication[0]], rf".*generation={start[1]} .*attempt={start[4]} .*")
            changed, nodes = int(start[2]), int(start[3])
            if cut:
                if not changed or nodes <= 1:
                    raise ValueError("missing changed keys for threshold comparison")
                batches = batch_trace(section)
                attach_matrix(section, batches, True)
            elif localized:
                if not 0 < changed < nodes - nodes // 4:
                    raise ValueError("not a localized checkpoint")
            elif changed < nodes - nodes // 4:
                raise ValueError("not a broad checkpoint")
        else:
            changed = nodes = None
        cycles.append(
            {
                "through": end,
                "changed_scan_keys": changed,
                "node_count": nodes,
                "checkpoint_ms": int(io[1]) / 1e6,
                "checkpoint_read_bytes": int(io[2]),
                "output_bytes": int(publication[1]),
                "wal_bytes": int(publication[2]),
                "output_per_wal_byte": int(publication[1]) / int(publication[2]),
            }
        )
        if start_profile:
            cycles[-1]["start_ns"] = checkpoint_start(rows, end, start[4])
        if cut:
            cycles[-1]["coverage"] = changed / nodes
            cycles[-1]["writer_work"] = [
                (b["loads"], b["matrix_rows"], b["splits"]) for b in batches
            ]
        if prefetch:
            plan = one(
                rows,
                rf"info: dense_checkpoint_page_plan sequence={end} calls=(\d+) hint_bytes=(\d+)",
            )
            n, size = map(int, plan.groups())
            if (
                not (allow_idle_plan and not cold and n == size == 0)
                and not 0 < n <= size <= n * 1024**2
            ):
                raise ValueError("inactive or invalid checkpoint page plan")
            cycles[-1].update(plan_calls=n, plan_hint_bytes=size)
            if interruption is not None:
                trace = one(
                    rows,
                    rf"info: dense_checkpoint_hints sequence={end} interrupted=([1-9]\d*) resumed_calls=(\d+)",
                )
                stops, resumed = map(int, trace.groups())
                if (
                    interruption not in ("drop", "resume")
                    or (resumed > 0) != (interruption == "resume")
                    or resumed + stops > n
                ):
                    raise ValueError("invalid interrupted checkpoint planning")
                cycles[-1].update(interrupted=stops, resumed_calls=resumed)
        if full:
            if cut:
                stage = one(
                    rows,
                    rf"info: dense posting checkpoint staging sequence={end} bytes={publication[1]} .*topology_ns=(\d+) scans_ns=(\d+) directory_ns=(\d+) .*",
                )
                topology, scans, directory = map(int, stage.groups())
                cycles[-1].update(
                    topology_ms=topology / 1e6,
                    scans_ms=scans / 1e6,
                    directory_ms=directory / 1e6,
                )
            if flatten:
                cycles[-1].update(flatten_hints(rows, end, nodes))
            if reader is not None:
                if directory_plan:
                    hint = one(
                        rows,
                        rf"info: dense_flatten_directory sequence={end} calls=([1-9]\d*) hint_bytes=([1-9]\d*)",
                    )
                    n, size = map(int, hint.groups())
                    if not n * 8192 <= size <= n * 256 * 1024 or size % 4096:
                        raise ValueError("invalid directory planning budget")
                    cycles[-1].update(directory_calls=n, directory_hint_bytes=size)
                phases, loads = worker_io(rows, end)
                cycles[-1].update(worker_io=phases, checkpoint_loads=loads)
            published = one(
                rows,
                rf"info: dense posting checkpoint published .*sequence={end} .*kind=full "
                r".*wal_prefix_bytes=([1-9]\d*) .*direct_node_bytes=0 .*",
            )
            wal_bytes += int(published[1])
            continue
        output = one(
            rows,
            rf"info: dense posting checkpoint published .*sequence={end} .*kind=delta "
            r".*wal_prefix_bytes=(\d+) attempt=(\d+_\d+) .*direct_node_bytes=(\d+) .*",
        )
        if policy in ("delta", "window"):
            counters = one(
                [output[0]],
                r".* window_calls=(\d+) .* delta_prime_calls=(\d+) .* delta_group_calls=(\d+)(?: .*)?",
            )
            wc, pc, gc = map(int, counters.groups())
            if gc > pc or (i == 1 and pc):
                raise ValueError("impossible patch read counters")
            calls += wc
            primed += pc
            grouped += gc
        wal, attempt, spent = output.groups()
        if reserve is not None:
            one(rows, "quick_edge_limit bytes=1048576")
            edge = one(
                [output[0]],
                r".* edge_hint_bytes=(\d+) .* scan_edge_bytes=(\d+) scan_padding_bytes=0 .*",
            )
            total, scan = map(int, edge.groups())
            if not 0 <= scan <= total <= 2**20 or not total or (reserve and not scan):
                raise ValueError("invalid scaled edge coverage")
            worker = one(
                rows,
                rf"info: dense checkpoint worker generation={start[1]} sequence={end} kind=delta .* success=true readers_staged=true .* attempt={attempt} .* reader_blocks_ns=(\d+) reader_scan_ns=(\d+) .* reader_latest_rows=([1-9]\d*) reader_prior_rows=(\d+) .*",
            )
            blocks_ns, admission_ns, latest, prior = map(int, worker.groups())
            cycles[-1].update(
                edge_bytes=total,
                directory_bytes=scan,
                blocks_ms=blocks_ns / 1e6,
                admission_ms=admission_ns / 1e6,
                latest_rows=latest,
                prior_rows=prior,
            )
        if prefetch and bool(int(spent)) != expect_budget:
            raise ValueError("unexpected planner node charge")
        if int(spent) > min(int(wal) // 16, 64 * 1024 * 1024):
            raise ValueError("direct write budget exceeded")
        charged += int(spent)
        wal_bytes += int(wal)
        costs = one(
            rows,
            rf"info: dense checkpoint patch costs sequence={end} .*node_lookup_ns=(\d+) "
            r"quantized_lookup_ns=(\d+) encode_ns=(\d+) "
            rf".*node_bases=(\d+) .*node_saved=(\d+) .*quantized_saved=(\d+) .*kind=delta attempt={attempt} node_hits=(\d+)",
        )
        ns, quant_ns, encode_ns, count, avoided, q_saved, cached = map(
            int, costs.groups()
        )
        cycles[-1].update(
            node_lookup_ms=ns / 1e6,
            quantized_lookup_ms=quant_ns / 1e6,
            quantized_saved=q_saved,
            node_saved=avoided,
        )
        if cached > count:
            raise ValueError("impossible cache hits")
        encode += encode_ns
        quantized_saved += q_saved
        lookup += ns
        quantized += quant_ns
        hits += cached
        bases += count
        saved += avoided
    if policy == "window" and not (calls and grouped):
        raise ValueError("requested patch read path was inactive")
    if policy == "delta" and (calls or primed):
        raise ValueError("unexpected patch read optimization in control")
    if bool(charged) != expect_budget:
        raise ValueError("unexpected direct node charge")
    metrics.update(
        policy="flatten" if flatten else policy,
        cycles=cycles,
        output_per_wal_byte=metrics["output bytes"] / wal_bytes,
        checkpoint_reads_per_insert=metrics["checkpoint reads"]
        / (3072 if small_delta else 24576),
        window_calls=calls,
        delta_prime_calls=primed,
        delta_group_calls=grouped,
        node_hits=hits,
        encode_ms=encode / 1e6,
        quantized_saved=quantized_saved,
        wal_bytes=wal_bytes,
        node_bases=bases,
        node_saved=saved,
        node_lookup_ms=lookup / 1e6,
        quantized_lookup_ms=quantized / 1e6,
        checkpoint_read_bytes=read_bytes,
        direct_bytes=charged,
    )
    return sample, stamps, metrics


def cycle_signature(metrics, *, include_output=False):
    fields = ("wal_bytes", "changed_scan_keys", "node_count")
    if include_output:
        fields += ("output_bytes",)
    return tuple(tuple(c[field] for field in fields) for c in metrics["cycles"])


def screen(
    folder,
    cold,
    *,
    small_delta=False,
    layouts=False,
    localized=False,
    refill=False,
    cut=False,
    flatten=False,
    worker=False,
    directory_plan=False,
):
    read = verified_reader(folder)
    order = ["delta", "full", "full", "delta"] if layouts else ORDER
    if flatten:
        order = ["full", "flatten", "flatten", "full"]
    if worker:
        order = ["parked", "active", "active", "parked"]
        if directory_plan:
            order = [
                "parked",
                "parked-dir",
                "active",
                "active-dir",
                "active-refill-dir",
            ]
            order += order[::-1]
    if read("order").split() != order:
        raise ValueError("unexpected node trial order")
    sample = read("sample.sha256").strip()
    if not re.fullmatch(r"[0-9a-f]{64}  .+", sample):
        raise ValueError("missing sample identity")
    trials = [
        node_trial(
            read(f"{i}-{arm}.log"),
            "full" if flatten else arm,
            cold,
            flatten=worker or arm == "flatten",
            reader=arm.split("-")[0] if worker else None,
            directory_plan=arm.endswith("-dir"),
            small_delta=small_delta,
            localized=localized,
            refill=refill or arm == "active-refill-dir",
            sampled=arm == "active-refill-dir",
            cut=cut,
            prefetch=cut and arm == "delta",
        )
        for i, arm in enumerate(order, 1)
    ]
    if len({(h, tuple(ids)) for h, ids, _ in trials}) != 1:
        raise ValueError("input or ordered results changed")
    rows = [m for _, _, m in trials]
    if not worker and len({"reader drain ms" in row for row in rows}) != 1:
        raise ValueError("mixed publication readers")
    if cut:
        if any(
            "to publication ms" not in row or "lifecycle reads" not in row
            for row in rows
        ):
            raise ValueError("missing pinned reader or lifecycle accounting")
        if any(
            [c["writer_work"] for c in row["cycles"]]
            != [c["writer_work"] for c in rows[0]["cycles"]]
            for row in rows[1:]
        ):
            raise ValueError("writer work changed across layouts")
    if layouts and len({cycle_signature(m) for m in rows}) != 1:
        raise ValueError("different sealed WAL sizes or mutation breadth")
    if layouts and any(
        len(
            {
                cycle_signature(m, include_output=True)
                for m in rows
                if flatten or m["policy"] == kind
            }
        )
        != 1
        for kind in (("full",) if flatten else ("delta", "full"))
    ):
        raise ValueError("inconsistent layout output")
    if (
        not layouts
        and len({m["output bytes"] for m in rows if m["policy"] != "budget"}) != 1
    ):
        raise ValueError("node caching changed output size")
    return {
        "cold": cold,
        "input_hash": trials[0][0],
        "refill": None if directory_plan else refill,
        "localized": localized if layouts and not cut else None,
        "small_delta": small_delta,
        "binary_sha256": read("binary.sha256")[:64],
        "sample_sha256": sample[:64],
        "ordered": trials[0][1],
        "increased_cache_hits": None
        if layouts
        else min(rows[i]["node_hits"] for i in (2, 3))
        > max(rows[i]["node_hits"] for i in (0, 5)),
        "trials": rows,
        "diagnostic_only": True,
    }


def compare_cut_pairs(full, delta):
    """Pair separately sealed layouts without assuming interleaved timing."""
    for field in ("sample_sha256", "binary_sha256", "input_hash", "ordered"):
        if not full.get(field) or full[field] != delta.get(field):
            raise ValueError("unmatched layout " + field)
    base = [
        m
        for m in full["trials"]
        if m.get("sampled_refill")
        and m.get("directory_plan")
        and m.get("checkpoint_reader") == "active"
    ]
    other = delta["trials"]
    for pair in (base, other):
        if len(pair) != 2 or cycle_signature(
            pair[0], include_output=True
        ) != cycle_signature(pair[1], include_output=True):
            raise ValueError("unstable layout pair")
    reference = base[0]
    for trial in [*base, *other]:
        if not trial.get("lifecycle reads") or "reader drain ms" not in trial:
            raise ValueError("missing lifecycle or reader")
        if cycle_signature(trial) != cycle_signature(reference) or [
            c["writer_work"] for c in trial["cycles"]
        ] != [c["writer_work"] for c in reference["cycles"]]:
            raise ValueError("different checkpoint workload")
    return {
        **delta,
        "full_reference": base,
        "diagnostic_only": True,
        "interleaved": False,
    }


def compare_cut_refill(folder, reference):
    full = screen(
        reference,
        True,
        small_delta=True,
        layouts=True,
        cut=True,
        flatten=True,
        worker=True,
        directory_plan=True,
    )
    read = verified_reader(folder)
    sample = read("sample.sha256").strip()
    if not re.fullmatch(r"[0-9a-f]{64}  .+", sample) or read("order").split() != [
        "coupled",
        "coupled",
    ]:
        raise ValueError("invalid planned delta pair")
    trials = [
        node_trial(
            read(f"{i}-coupled.log"),
            "delta",
            True,
            small_delta=True,
            refill=True,
            sampled=True,
            prefetch=True,
            cut=True,
        )
        for i in (1, 2)
    ]
    if trials[0][:2] != trials[1][:2]:
        raise ValueError("delta input or ordered results changed")
    return compare_cut_pairs(
        full,
        {
            "sample_sha256": sample[:64],
            "binary_sha256": read("binary.sha256")[:64],
            "input_hash": trials[0][0],
            "ordered": trials[0][1],
            "trials": [m for _, _, m in trials],
        },
    )


def append_windows(result, folder, reference, *, comparison_build=False):
    read = verified_reader(folder)
    if read("order").split() != ["window", "window"]:
        raise ValueError("expected two window runs")
    binary = read("binary.sha256")[:64]
    if (binary != result["binary_sha256"]) != comparison_build:
        raise ValueError("unexpected window binary identity")
    if read("sample.sha256")[:64] != result["sample_sha256"]:
        raise ValueError("unmatched sample")
    ref = verified_reader(reference)
    source = one(ref("1-delta.log").splitlines(), r"quick_input .*")[0]
    for i in (1, 2):
        log = read(f"{i}-window.log")
        if one(log.splitlines(), r"quick_input .*")[0] != source:
            raise ValueError("changed input")
        _, stamps, metrics = node_trial(
            log,
            "window",
            True,
            small_delta=True,
            localized=result.get("localized", False),
            refill=result.get("refill", False),
        )
        if ("reader drain ms" in metrics) != ("reader drain ms" in result["trials"][0]):
            raise ValueError("mixed publication readers")
        if stamps != result["ordered"] or cycle_signature(
            metrics, include_output=True
        ) != cycle_signature(result["trials"][0], include_output=True):
            raise ValueError("patch batching changed results or output size")
        metrics["binary_sha256"] = binary
        if comparison_build:
            metrics["policy"] = "window_candidate"
        result["trials"].append(metrics)


def compare_windows(folder, reference, candidate=None, *, localized=False):
    result = screen(
        reference, True, small_delta=True, layouts=True, localized=localized
    )
    append_windows(result, folder, reference)
    if candidate is not None:
        append_windows(result, candidate, reference, comparison_build=True)
    return result


def compare_refill(folder, reference, *, localized=False, windows=None):
    control = screen(
        reference, True, small_delta=True, layouts=True, localized=localized
    )
    candidate = screen(
        folder, True, small_delta=True, layouts=True, localized=localized, refill=True
    )
    for field in ("binary_sha256", "sample_sha256", "ordered"):
        if control[field] != candidate[field]:
            raise ValueError("unmatched refill " + field)
    for old, new in zip(control["trials"], candidate["trials"]):
        if "reader drain ms" not in old or cycle_signature(
            old, include_output=True
        ) != cycle_signature(new, include_output=True):
            raise ValueError("unmatched refill checkpoint boundaries")
    if windows is not None:
        baseline_window, combined = windows
        append_windows(control, baseline_window, reference)
        append_windows(candidate, combined, folder)
    return {"control": control, "candidate": candidate, "diagnostic_only": True}


def publication_io(text):
    # Refill can simply move demand reads forward from the first query
    # against the successor. Compare the same boundaries in every arm.
    reads = size = ns = 0
    cycles = text.split("quick_cycle start=")[1:]
    if len(cycles) != 3:
        raise ValueError("incomplete publication lifecycle")
    for section in cycles:
        rows = section.splitlines()
        for stage in ("checkpoint", "published_first", "published_repeat"):
            io = one(
                rows,
                rf"quick_io stage={stage} elapsed_ns=([1-9]\d*) loads=\d+ reads=(\d+) read_bytes=(\d+) writes=\d+ written_bytes=\d+",
            )
            ns += int(io[1])
            reads += int(io[2])
            size += int(io[3])
    return {"reads": reads, "bytes": size, "stage_ms": ns / 1e6}


def compare_sampling(
    folder,
    *,
    localized=False,
    prefetch=False,
    coupled=None,
    direct=False,
    start_profile=False,
    interrupted=False,
    reservation=False,
):
    read = verified_reader(folder)
    order = (
        ["delta", "prefetch", "prefetch", "delta"]
        if prefetch
        else ["delta", "refill", "sampled", "sampled", "refill", "delta"]
    )
    if direct:
        if prefetch or coupled is not None:
            raise ValueError("direct comparison uses its own matched control")
        order = ["coupled", "direct", "direct", "coupled"]
    if start_profile:
        if direct or prefetch or coupled is not None:
            raise ValueError("dispatch profiling requires isolated trials")
        order = ["coupled", "coupled"]
    if reservation:
        if direct or prefetch or coupled is not None or start_profile or interrupted:
            raise ValueError("scaled edge budget needs its own control")
        order = ["first", "reserved", "reserved", "first"]
    if interrupted:
        if direct or prefetch or coupled is not None or start_profile:
            raise ValueError("interruption requires its own matched control")
        order = ["drop", "resume", "resume", "drop"]
    if read("order").split() != order:
        raise ValueError("unexpected sampling order")
    trials = []
    signatures = set()
    sources = [(read, i, arm) for i, arm in enumerate(order, 1)]
    if coupled is not None:
        if not prefetch:
            raise ValueError("expected a checkpoint planner reference")
        extra = verified_reader(coupled)
        if extra("order").split() != ["coupled", "coupled"]:
            raise ValueError("unexpected combined trial order")
        for name in ("binary.sha256", "sample.sha256"):
            if extra(name)[:64] != read(name)[:64]:
                raise ValueError("changed combined input or binary")
        sources.extend((extra, i, "coupled") for i in (1, 2))
    for source, i, arm in sources:
        text = source(f"{i}-{arm}.log")
        sample, ids, metrics = node_trial(
            text,
            "delta",
            True,
            small_delta=True,
            localized=localized,
            interruption=arm if interrupted else None,
            reserve=(arm == "reserved") if reservation else None,
            prefetch=reservation
            or interrupted
            or arm in ("prefetch", "coupled", "direct"),
            refill=interrupted or arm in ("refill", "sampled", "coupled", "direct"),
            sampled=interrupted or arm in ("sampled", "coupled", "direct"),
            direct=arm == "direct",
            start_profile=start_profile,
        )
        if "reader drain ms" not in metrics:
            raise ValueError("missing pinned publication reader")
        signatures.add(
            (sample, tuple(ids), cycle_signature(metrics, include_output=not direct))
        )
        metrics["policy"] = arm
        metrics["publication_io"] = publication_io(text)
        if reservation and "reopen reads" in metrics:
            metrics["capture_publication_reopen_reads"] = (
                metrics["capture reads"]
                + metrics["publication_io"]["reads"]
                + metrics["reopen reads"]
            )
        trials.append(metrics)
    if reservation:
        if len({"lifecycle reads" in trial for trial in trials}) != 1:
            raise ValueError("mixed lifecycle coverage")
        if len({"reopen reads" in trial for trial in trials}) != 1:
            raise ValueError("mixed reopen coverage")
        if (
            len(
                {
                    tuple((c["latest_rows"], c["prior_rows"]) for c in t["cycles"])
                    for t in trials
                }
            )
            != 1
        ):
            raise ValueError("changed directory populations")
        if min(
            sum(c["directory_bytes"] for c in t["cycles"]) for t in trials[1:3]
        ) <= max(sum(c["directory_bytes"] for c in t["cycles"]) for t in trials[::3]):
            raise ValueError("reservation did not improve coverage")
    if len(signatures) != 1:
        raise ValueError("changed input, ranking or checkpoint boundaries")
    return {
        "diagnostic_only": True,
        "binary_sha256": read("binary.sha256")[:64],
        "sample_sha256": read("sample.sha256")[:64],
        "ordered": ids,
        "localized": localized,
        "trials": trials,
    }


def batch_trace(section):
    lines = section.splitlines()
    rows = [line for line in lines if line.startswith("quick_batch ")]
    phases = [line for line in lines if line.startswith("quick_batch_phases ")]
    if len(rows) != 8 or len(phases) not in (0, 8):
        raise ValueError("incomplete batch trace")
    batches = []
    for i, row in enumerate(rows):
        entry = one(
            [row],
            rf"quick_batch batch={i} ns=([1-9]\d*) mutation_ns=(\d+) persist_ns=(\d+) writer_loads=(\d+) writer_faults=(\d+) leaf_splits=(\d+)",
        )
        elapsed, mutate, persist, loads, faults, splits = map(int, entry.groups())
        if mutate + persist != elapsed:
            raise ValueError("overlapping mutation and persistence")
        batches.append(
            {
                "ns": elapsed,
                "mutation_ns": mutate,
                "persist_ns": persist,
                "loads": loads,
                "faults": faults,
                "splits": splits,
            }
        )
        if phases:
            keys = (
                "capture_ns",
                "capture_faults",
                "apply_faults",
                "persist_faults",
                "routing_ns",
                "mutate_leaf_ns",
                "split_ns",
                "refresh_ns",
                "split_load_ns",
                "split_partition_ns",
                "split_finalize_ns",
            )
            fields = one(
                [phases[i]],
                f"quick_batch_phases batch={i} "
                + " ".join(k + r"=(\d+)" for k in keys),
            )
            data = dict(zip(keys, map(int, fields.groups()), strict=True))
            if (
                data["capture_ns"] > mutate
                or sum(data[k] for k in keys if k.endswith("_faults")) != faults
            ):
                raise ValueError("inconsistent batch phases")
            if not data["routing_ns"] or not data["mutate_leaf_ns"]:
                raise ValueError("missing streaming insert clock")
            batches[-1].update(data)
    ingest = one(lines, r"quick_ingest rows=1024 ns=([1-9]\d*) rows_s=\d+")
    if sum(b["ns"] for b in batches) > int(ingest[1]):
        raise ValueError("batch time exceeds ingest")
    return batches


def attach_persistence(section, batches):
    # Source sequence joins the writer's own capture to its timed insert.
    boundary = int(section.split()[0])
    rows = [line for line in section.splitlines() if "dense capture stages " in line]
    if len(rows) != len(batches):
        raise ValueError("incomplete persistence trace")
    keys = (
        "patch_ns",
        "wal_ns",
        "handoff_ns",
        "publication_ns",
        "cleanup_ns",
        "total_ns",
    )
    for i, (batch, row) in enumerate(zip(batches, rows, strict=True), 1):
        fields = one(
            [row],
            rf".*dense capture stages batch=\d+ sequence={boundary + i * 128} completed=true "
            + " ".join(k + r"=(\d+)" for k in keys),
        )
        stages = dict(zip(keys, map(int, fields.groups()), strict=True))
        if (
            sum(stages[k] for k in keys[:-1]) > stages["total_ns"]
            or stages["total_ns"] > batch["persist_ns"]
        ):
            raise ValueError("inconsistent persistence timers")
        batch["persistence"] = stages


def capture_hints(section, planned):
    boundary = int(section.split()[0])
    rows = [line for line in section.splitlines() if "dense capture plan " in line]
    if len(rows) != (8 if planned else 0):
        raise ValueError("unexpected capture hint schedule")
    total = 0
    for i, row in enumerate(rows, 1):
        fields = one(
            [row],
            rf".*dense capture plan sequence={boundary + i * 128} hints=(\d+) hint_bytes=(\d+)",
        )
        calls, size = map(int, fields.groups())
        if (
            bool(calls) != bool(size)
            or size > 8 * 1024 * 1024
            or size > calls * 1024 * 1024
            or calls * 4096 > size
        ):
            raise ValueError("capture hints outside byte budget")
        total += size
    return total


def attach_matrix(section, batches, enabled):
    rows = [line for line in section.splitlines() if line.startswith("quick_matrix ")]
    if len(rows) != len(batches):
        raise ValueError("incomplete matrix trace")
    for i, (row, batch) in enumerate(zip(rows, batches, strict=True)):
        fields = one(
            [row],
            rf"quick_matrix batch={i} rows=(\d+) metadata_ns=(\d+) external_ns=(\d+)",
        )
        n, meta, payload = map(int, fields.groups())
        if (
            n > batch["loads"]
            or (not enabled and (n or meta or payload))
            or meta + payload > batch["mutation_ns"]
        ):
            raise ValueError("unexpected matrix activity")
        batch.update(matrix_rows=n, matrix_metadata_ns=meta, matrix_external_ns=payload)
    if enabled and not any(b["matrix_rows"] for b in batches):
        raise ValueError("inactive matrix path")


def compare_capture(folder, *, planned=False, matrix=False):
    read = verified_reader(folder)
    order = (
        ["natural", "prime", "prime", "natural"]
        if planned
        else ["natural", "evict", "evict", "natural"]
    )
    if matrix:
        order = ["natural", "matrix", "matrix", "natural"]
    if read("order").split() != order:
        raise ValueError("unexpected capture schedule")
    signatures = set()
    trials = []
    for i, arm in enumerate(order, 1):
        text = read(f"{i}-{arm}.log")
        sample, ids, metrics = node_trial(
            text,
            "delta",
            arm == "evict",
            small_delta=True,
            prefetch=True,
            allow_idle_plan=True,
        )
        if "lifecycle reads" not in metrics or "reader drain ms" not in metrics:
            raise ValueError("missing continuous counters or pinned reader")
        work = []
        for section, cycle in zip(
            text.split("quick_cycle start=")[1:], metrics["cycles"], strict=True
        ):
            batches = batch_trace(section)
            if ("capture_ns" in batches[0]) != ("quick_batch_phases " in text):
                raise ValueError("missing phase cycle")
            if matrix:
                attach_matrix(section, batches, arm == "matrix")
            if (planned or matrix) and "capture_ns" not in batches[0]:
                raise ValueError("missing phase timings")
            cycle["capture hint bytes"] = capture_hints(section, arm == "prime")
            if "capture_ns" in batches[0]:
                attach_persistence(section, batches)
            cycle["batches"] = batches
            work.extend((b["loads"], b["splits"], "capture_ns" in b) for b in batches)
        signatures.add(
            (
                sample,
                tuple(ids),
                cycle_signature(metrics, include_output=True),
                tuple(work),
            )
        )
        if arm == "prime" and not any(
            c["capture hint bytes"] for c in metrics["cycles"]
        ):
            raise ValueError("capture planner inactive")
        trials.append({**metrics, "policy": arm})
    if len(signatures) != 1:
        raise ValueError("changed rankings, input, writer work or checkpoint layout")
    return {"diagnostic_only": True, "ordered": ids, "trials": trials}


def wal_trial(text, arm):
    # Earlier activation lines are from checkpoint preparation. Only count
    # work after all three immutable mappings have been evicted.
    lines = text.splitlines()
    device = one(lines, r"(\d+:\d+) .*riops=300 .*")[1]
    cpu = one(lines, r"quota=(\d+) period=(\d+)")
    if not int(cpu[2]) or int(cpu[1]) != 4 * int(cpu[2]):
        raise ValueError("expected four CPUs")
    one(lines, "memory_limit=8589934592")
    one(lines, "quick_allocator process=true")
    one(lines, "quick_layout full=false")
    one(lines, "delta_policy=0")
    one(lines, "node_budget=0 node_cache=0")
    one(lines, "oom_kill 0")
    sample = one(
        lines, r"quick_input rows=28672 dims=1536 queries=256 hash=([a-f0-9]+)"
    )[1]
    evicted = [line for line in lines if line.startswith("quick_evicted ")]
    if len(evicted) != 3:
        raise ValueError("expected exactly three evictions")
    for i, line in enumerate(evicted):
        size = one(
            [line], rf"quick_evicted segment={i} pages=[1-9]\d* bytes=([1-9]\d*)"
        )[1]
        kind = "delta" if i else "full"
        one(
            lines,
            rf"info: dense posting checkpoint published generation={2 + i} sequence={25600 + i * 1024} bytes={size} kind={kind} wal_tail_bytes=0 chain_deltas={i} .*",
        )
    replay = lines[lines.index(evicted[-1]) + 1 :]
    activation = one(
        replay,
        r"info: dense_posting_activation_profile segments=3 immutable_changed=(\d+) wal_ns=([1-9]\d*) scan_blocks_ns=(\d+) admission_ns=(\d+) .*",
    )
    io = one(
        replay,
        r"quick_io stage=wal_reopen elapsed_ns=([1-9]\d*) loads=0 reads=([1-9]\d*) read_bytes=([1-9]\d*) writes=\d+ written_bytes=\d+",
    )
    recovered = one(
        replay, r"quick_recovery rows=28672 queries=256 ordered_hash=([a-f0-9]+)"
    )
    order = recovered[1]
    if (
        not replay.index(activation[0])
        < replay.index(io[0])
        < replay.index(recovered[0])
    ):
        raise ValueError("wrong reopen order")
    if sum(map(int, activation.groups()[1:])) > int(io[1]):
        raise ValueError("activation exceeds reopen interval")
    hints = hint_bytes = calls = private_bytes = waves = 0
    workers = set()
    for line in replay[replay.index(activation[0]) + 1 :]:
        if line.startswith(
            ("info: dense_wal_patch_reads ", "info: dense_wal_page_plan ")
        ):
            raise ValueError("recovery optimization logged outside replay")
    for line in replay[: replay.index(activation[0])]:
        if line.startswith("info: dense_wal_patch_reads "):
            if arm != "batched":
                raise ValueError("unexpected patch batching")
            lane, n, size, advice, span = map(
                int,
                one(
                    [line],
                    r"info: dense_wal_patch_reads lane=([0-3]) calls=(\d+) bytes=(\d+) warm=\d+ hints=(\d+) hint_bytes=(\d+)",
                ).groups(),
            )
            if lane in workers or size > n * 1024**2 or span > advice * 256 * 1024:
                raise ValueError("invalid recovery lane")
            workers.add(lane)
            calls += n
            private_bytes += size
            hints += advice
            hint_bytes += span
        if arm not in ("planned", "short") and line.startswith(
            "info: dense_wal_page_plan "
        ):
            raise ValueError("unexpected recovery plan")
    if arm in ("planned", "short"):
        for line in replay:
            if not line.startswith("info: dense_wal_page_plan "):
                continue
            ranges, n, size = map(
                int,
                one(
                    [line],
                    r"info: dense_wal_page_plan ranges=(\d+) hints=(\d+) hint_bytes=(\d+)",
                ).groups(),
            )
            if not (
                n <= ranges <= 32768 and n <= size <= min(n * 1024**2, 64 * 1024**2)
            ):
                raise ValueError("invalid recovery plan")
            waves += 1
            hints += n
            hint_bytes += size
    if arm == "short" and waves < 2:
        raise ValueError("expected multiple recovery waves")
    if arm != "control" and not (calls or hints):
        raise ValueError("inactive recovery optimization")
    return (device, sample, tuple(evicted), activation[1], order), {
        "arm": arm,
        "reopen_ms": int(io[1]) / 1e6,
        "wal_ms": int(activation[2]) / 1e6,
        "scan_ms": int(activation[3]) / 1e6,
        "admission_ms": int(activation[4]) / 1e6,
        "reads": int(io[2]),
        "read_bytes": int(io[3]),
        "hints": hints,
        "hint_bytes": hint_bytes,
        "waves": waves,
        "private_reads": calls,
        "private_bytes": private_bytes,
        "peak_bytes": int(one(lines, r"peak_bytes=([1-9]\d*)")[1]),
    }


def compare_wal(folder, planned, *, short=False):
    read = verified_reader(folder)
    sample = one(read("sample.sha256").splitlines(), r"([a-f0-9]{64})  .+")[1]
    arm = "planned" if planned else "batched"
    order = (
        ["planned", "short", "short", "planned"]
        if short
        else ["control", arm, arm, "control"]
    )
    if read("order").split() != order:
        raise ValueError("invalid recovery order")
    trials = [
        wal_trial(read(f"{i}-{name}.log"), name) for i, name in enumerate(order, 1)
    ]
    if short and any(t["waves"] != 1 for _, t in trials if t["arm"] == "planned"):
        raise ValueError("expected single-wave reference")
    if len({signature for signature, _ in trials}) != 1:
        raise ValueError("unmatched recovery input, layout or ranking")
    return {
        "diagnostic_only": True,
        "binary_sha256": read("binary.sha256")[:64],
        "sample_sha256": sample,
        "ordered": trials[0][0][-1],
        "trials": [r for _, r in trials],
    }


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "layouts-cut-refill":
        print(
            json.dumps(
                compare_cut_refill(Path(sys.argv[2]), Path(sys.argv[3])), indent=2
            )
        )
        sys.exit(0)
    if len(sys.argv) == 3 and sys.argv[1] in (
        "layouts-cut",
        "layouts-flatten",
        "layouts-worker",
        "layouts-directory",
    ):
        print(
            json.dumps(
                screen(
                    Path(sys.argv[2]),
                    True,
                    small_delta=True,
                    layouts=True,
                    cut=True,
                    flatten=sys.argv[1]
                    in ("layouts-flatten", "layouts-worker", "layouts-directory"),
                    worker=sys.argv[1] in ("layouts-worker", "layouts-directory"),
                    directory_plan=sys.argv[1] == "layouts-directory",
                ),
                indent=2,
            )
        )
        sys.exit(0)
    if len(sys.argv) == 3 and sys.argv[1] in (
        "layouts-capture",
        "layouts-prime",
        "layouts-matrix",
    ):
        print(
            json.dumps(
                compare_capture(
                    Path(sys.argv[2]),
                    planned=sys.argv[1] == "layouts-prime",
                    matrix=sys.argv[1] == "layouts-matrix",
                ),
                indent=2,
            )
        )
        sys.exit(0)
    if len(sys.argv) == 3 and sys.argv[1] in (
        "layouts-wal",
        "layouts-wal-plan",
        "layouts-wal-short",
    ):
        print(
            json.dumps(
                compare_wal(
                    Path(sys.argv[2]),
                    sys.argv[1] == "layouts-wal-plan",
                    short=sys.argv[1] == "layouts-wal-short",
                ),
                indent=2,
            )
        )
        sys.exit(0)
    localized = "--localized" in sys.argv[1:]
    if localized:
        sys.argv.remove("--localized")
        if sys.argv[1:2] not in (
            ["layouts"],
            ["layouts-window"],
            ["layouts-refill"],
            ["layouts-combined"],
            ["layouts-sampling"],
            ["layouts-plan"],
            ["layouts-plan-refill"],
            ["layouts-direct"],
            ["layouts-start"],
            ["layouts-interrupt"],
            ["layouts-reserve"],
        ):
            sys.exit("expected a layout profile with --localized")
    if len(sys.argv) == 4 and sys.argv[1] == "layouts-plan-refill":
        print(
            json.dumps(
                compare_sampling(
                    Path(sys.argv[2]),
                    localized=localized,
                    prefetch=True,
                    coupled=Path(sys.argv[3]),
                ),
                indent=2,
            )
        )
        sys.exit(0)
    if len(sys.argv) == 3 and sys.argv[1] in (
        "layouts-sampling",
        "layouts-plan",
        "layouts-direct",
        "layouts-start",
        "layouts-interrupt",
        "layouts-reserve",
    ):
        print(
            json.dumps(
                compare_sampling(
                    Path(sys.argv[2]),
                    localized=localized,
                    prefetch=sys.argv[1] == "layouts-plan",
                    direct=sys.argv[1] == "layouts-direct",
                    start_profile=sys.argv[1] == "layouts-start",
                    interrupted=sys.argv[1] == "layouts-interrupt",
                    reservation=sys.argv[1] == "layouts-reserve",
                ),
                indent=2,
            )
        )
        sys.exit(0)
    if len(sys.argv) == 6 and sys.argv[1] == "layouts-combined":
        combined, baseline, refill, window = map(Path, sys.argv[2:])
        print(
            json.dumps(
                compare_refill(
                    refill, baseline, localized=localized, windows=(window, combined)
                ),
                indent=2,
            )
        )
        sys.exit(0)
    if len(sys.argv) == 4 and sys.argv[1] == "layouts-refill":
        print(
            json.dumps(
                compare_refill(
                    Path(sys.argv[2]), Path(sys.argv[3]), localized=localized
                ),
                indent=2,
            )
        )
        sys.exit(0)
    if len(sys.argv) in (4, 5) and sys.argv[1] == "layouts-window":
        print(
            json.dumps(
                compare_windows(*map(Path, sys.argv[2:]), localized=localized), indent=2
            )
        )
        sys.exit(0)
    profiles = ("nodes", "cold-nodes", "small-delta-nodes", "layouts")
    if len(sys.argv) != 3 or sys.argv[1] not in profiles:
        sys.exit("usage: summarize_hbc_nodes.py " + "|".join(profiles) + " DIR")
    profile = sys.argv[1]
    result = screen(
        Path(sys.argv[2]),
        profile != "nodes",
        small_delta=profile in ("small-delta-nodes", "layouts"),
        layouts=profile == "layouts",
        localized=localized,
    )
    print(json.dumps(result, indent=2))
