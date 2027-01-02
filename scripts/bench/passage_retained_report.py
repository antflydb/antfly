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

"""Aggregate-only comparison for verified retained-tree probes."""

import hashlib
import math
import re

from passage_retained_pressure import (
    DEVICE_STAGES,
    KINDS,
    ORDINAL_COUNTS,
    ORDINAL_TIMERS,
    WARM_COUNTERS,
    WARM_TIMERS,
    lookup_totals,
    posting_profile,
    stage_layout,
    stage_totals,
    tail_size,
    validate_admission,
    validate_backing,
    validate_memory,
    validate_navigation,
    validate_turnover,
)


def totals(sample, before, keys):
    out = {k: sample[k] - before[k] for k in keys}
    if any(n < 0 for n in out.values()):
        raise ValueError("counter reset")
    return out


def admission_burst(samples):
    """Count only complete observation intervals before the first bypass."""
    base = samples[0]
    last = base
    for row in samples[1:]:
        if any(row[k] > base[k] for k in ("first", "scan")):
            break
        last = row
    return dict(
        activated=last is not samples[-1],
        **totals(last, base, ("completed", "hits", "misses")),
    )


def verified_warm_profile(sample):
    """Validate the numeric allowlist before returning any profile data."""
    if "warm" not in sample:
        return {}
    n = sample["requests"]
    warm = sample["warm"]
    groups = {"all": n}
    tail = tail_size(n)
    if tail >= 10:
        groups.update(slowest=tail, remainder=n - tail)
    timers = {k.removesuffix("_ns") for k in WARM_TIMERS + ORDINAL_TIMERS}
    timers.update(("elapsed", "leaf", "projection"))

    def check(block, expected):
        if not isinstance(block, dict) or block.keys() != expected:
            raise ValueError("invalid warm summary")

    def check_values(block, expected):
        check(block, expected)
        if any(
            type(v) not in (int, float) or not math.isfinite(v) or v < 0
            for v in block.values()
        ):
            raise ValueError("invalid warm measurement")

    check(warm, {*groups, "thread_cpu_ms", "under_50_ms"})
    if type(warm["under_50_ms"]) is not int or not 0 <= warm["under_50_ms"] <= n:
        raise ValueError("invalid warm count")
    cpu = warm["thread_cpu_ms"]
    check_values(cpu, {"50", "95", "99"})
    if not 0 < cpu["50"] <= cpu["95"] <= cpu["99"]:
        raise ValueError("invalid warm CPU distribution")
    counters = {"requests", "reads", "ordinal_hits", "ordinal_positions"}
    for group, size in groups.items():
        g = warm[group]
        check(g, counters | {"mean_ms", "mean_counts"})
        if (
            any(type(g[k]) is not int or g[k] < 0 for k in counters)
            or g["requests"] != size
            or g["ordinal_hits"] > g["ordinal_positions"]
        ):
            raise ValueError("invalid warm cohort")
        check_values(g["mean_ms"], timers)
        check_values(g["mean_counts"], set(WARM_COUNTERS))
        counts = g["mean_counts"]
        if not (
            counts["predicate_hits"]
            <= counts["predicate_lookups"]
            <= counts["snapshot_cache"]
        ):
            raise ValueError("inconsistent warm predicate counters")
    if warm["all"]["reads"] != sample["io"]["reads"] or (
        tail >= 10
        and any(
            warm["all"][k] != warm["slowest"][k] + warm["remainder"][k]
            for k in counters
        )
    ):
        raise ValueError("inconsistent warm counters")
    return {"warm": warm}


def posting_counts(pass_data):
    """Allow only aggregate counters, including for input from an old worker."""
    posting = pass_data.get("posting_requests")
    if posting is None:
        return None

    def checked(counters, keys):
        if (
            not isinstance(counters, dict)
            or counters.keys() != set(keys)
            or any(type(n) is not int or n < 0 for n in counters.values())
        ):
            raise ValueError("invalid posting counters")

    if not isinstance(posting, dict) or not isinstance(posting.get("windows"), dict):
        raise ValueError("invalid posting counters")
    checked(
        {k: v for k, v in posting.items() if k != "windows"},
        ("selected_calls", "selected_bytes"),
    )
    if bool(posting["selected_calls"]) != bool(posting["selected_bytes"]):
        raise ValueError("invalid selected reads")
    for span, counts in posting["windows"].items():
        if span not in {"262144", "1048576"}:
            raise ValueError("unexpected posting window")
        checked(counts, ("frontiers", "calls", "bytes"))
        if not counts["frontiers"] or bool(counts["calls"]) != bool(counts["bytes"]):
            raise ValueError("invalid ordered reads")
    return posting


def verified_layout(sample, *, by_position=False):
    if by_position:
        return verified_partition(sample, "by_position", "first_quarter", "remainder")
    return verified_partition(sample, "layout", "pair", "triple")


def verified_latency(sample):
    return verified_partition(sample, "by_latency", "slowest", "remainder")


def verified_partition(sample, field, left, right):
    groups = sample.get(field)
    if groups is None:
        return None
    names = {left, right}
    if not isinstance(groups, dict) or groups.keys() != names:
        raise ValueError("incomplete posting layout")
    summed = {
        stage: dict.fromkeys(("bytes", "reads", "spans"), 0) for stage in DEVICE_STAGES
    }
    residuals = tuple("over_without_" + k for k in ORDINAL_TIMERS)
    fields = (
        *ORDINAL_COUNTS,
        *ORDINAL_TIMERS,
        *residuals,
        "requests",
        "leaves",
        "reranked",
        "p95_ns",
        "over_795_ms",
    )
    safe = {}
    instrumented = "turnover" in sample
    if instrumented:
        validate_turnover(sample["turnover"])
    expected = {*fields, "stage_io"}
    if instrumented:
        expected.add("turnover")
    for name, g in groups.items():
        if (
            not isinstance(g, dict)
            or g.keys() != expected
            or any(type(g[k]) is not int or g[k] < 0 for k in fields)
            or g["requests"] < 10
            or g["leaves"] < g["requests"]
            or g["p95_ns"] <= 0
            or g["over_795_ms"] > g["requests"]
            or any(g[k] > g["over_795_ms"] for k in residuals)
            or g["hits"] + g["ranges"] > g["positions"]
            or g["windows"] > g["positions"]
            or stage_layout(g) != DEVICE_STAGES
        ):
            raise ValueError("invalid posting layout counters")
        for stage, counts in g["stage_io"].items():
            if not isinstance(counts, dict) or counts.keys() != summed[stage].keys():
                raise ValueError("invalid layout stage")
            for key, value in counts.items():
                if (
                    type(value) is not int
                    or value < 0
                    or (value and not counts["spans"])
                ):
                    raise ValueError("invalid layout stage value")
                summed[stage][key] += value
        safe[name] = {key: g[key] for key in fields} | {"stage_io": g["stage_io"]}
        if instrumented:
            validate_turnover(g["turnover"])
            if g["turnover"]["over_without_routing_ns"] > g["over_795_ms"]:
                raise ValueError("invalid routing residual")
            safe[name]["turnover"] = g["turnover"]
    if instrumented and any(
        sum(g["turnover"][k] for g in safe.values()) != v
        for k, v in sample["turnover"].items()
    ):
        raise ValueError("inconsistent posting turnover totals")
    if (
        sum(g["requests"] for g in groups.values()) != sample["requests"]
        or summed != sample["stage_io"]
        or (
            field == "by_position"
            and groups["first_quarter"]["requests"] != sample["requests"] // 4
        )
        or (
            field == "by_latency"
            and (
                groups["slowest"]["requests"] != tail_size(sample["requests"])
                or groups["slowest"]["p95_ns"] < groups["remainder"]["p95_ns"]
                or (
                    groups["remainder"]["over_795_ms"]
                    and groups["slowest"]["over_795_ms"]
                    != groups["slowest"]["requests"]
                )
            )
        )
    ):
        raise ValueError("inconsistent layout totals")
    return safe


def verified_repeats(probe):
    """Historical receipts have per-pass percentiles only. Never average them."""
    if "repeat_latency" not in probe:
        return {}
    repeats = probe["passes"][1:]
    pooled = probe["repeat_latency"]
    n = sum(p["requests"] for p in repeats)
    if (
        not repeats
        or not isinstance(pooled, dict)
        or pooled.keys() != {"requests", "under_50_ms", "latency_ms"}
        or type(pooled["requests"]) is not int
        or pooled["requests"] != n
        or type(pooled["under_50_ms"]) is not int
        or not 0 <= pooled["under_50_ms"] <= n
    ):
        raise ValueError("invalid repeat counts")
    under = pooled["under_50_ms"]
    if all("warm" in p for p in repeats) and under != sum(
        p["warm"]["under_50_ms"] for p in repeats
    ):
        raise ValueError("inconsistent repeat counts")
    latencies = pooled["latency_ms"]
    if not isinstance(latencies, dict) or latencies.keys() != {"50", "95", "99", "100"}:
        raise ValueError("invalid repeat percentiles")
    previous = 0
    for pct in (50, 95, 99, 100):
        value = latencies[str(pct)]
        measured = [p["latency_ms"][str(pct)] for p in repeats]
        if (
            type(value) not in (float, int)
            or not math.isfinite(value)
            or value <= 0
            or value < previous
            or not min(measured) <= value <= max(measured)
            or (pct == 100 and value != max(measured))
            or (value < 50) != (under * 100 >= pct * n)
        ):
            raise ValueError("inconsistent repeat percentiles")
        previous = value
    return {"repeat_latency": pooled}


def summarize_probe(probe):
    if probe["passed"] is not True or probe["exit_code"] or probe.get("oom", 0):
        raise ValueError("unverified worker")
    if (
        probe["open_ns"] <= 0
        or probe["page_size"] <= 0
        or probe["idle_s"] <= 0
        or probe["stride"] <= 0
        or not probe["stamp"]
    ):
        raise ValueError("invalid probe parameters")
    rows = probe["samples"]
    if [r["phase"] for r in rows[:3]] != ["start", "open", "idle"]:
        raise ValueError("missing startup boundaries")
    pages = probe.get("released_pages", 0)
    release = probe.get("release_ns", 0)
    if (
        any(type(v) is not int or v < 0 for v in (pages, release))
        or bool(pages) != bool(release)
        or pages > rows[1]["groups"]["vector"]["resident"]
    ):
        raise ValueError("inconsistent validation page release")
    observed = {}
    for name in KINDS.values():
        initial = rows[0]["groups"][name]
        if (
            not 0 <= initial["resident"] <= initial["pages"]
            or initial["pages"] <= 0
            or initial["new"] != initial["resident"]
            or initial["returned"]
            or initial["evicted"]
        ):
            raise ValueError("invalid starting page inventory")
        observed[name] = initial["resident"]
    for a, b in zip(rows, rows[1:]):
        for name in KINDS.values():
            before = a["groups"][name]
            after = b["groups"][name]
            if (
                min(after.values()) < 0
                or after["resident"] > after["pages"]
                or after["pages"] != before["pages"]
                or after["evicted"] > before["resident"]
                or after["returned"] > observed[name] - before["resident"]
                or after["new"] > after["pages"] - observed[name]
                or after["resident"]
                != before["resident"]
                + after["new"]
                + after["returned"]
                - after["evicted"]
            ):
                raise ValueError("invalid page transitions")
            observed[name] += after["new"]
    metrics = (
        "rios",
        "rbytes",
        "wios",
        "wbytes",
        "pgmajfault",
        "workingset_refault_file",
    )
    for key in ("cpu_us", "io_stall_us", "memory_stall_us"):
        series = [r["memory_io"].get(key) for r in rows]
        if all(v is None for v in series):
            continue
        if any(type(v) is not int or v < 0 for v in series) or series != sorted(series):
            raise ValueError("inconsistent cgroup counters")
        metrics += (key,)

    def phase(lo, hi):
        start = rows[lo]["memory_io"]
        end = rows[hi]["memory_io"]
        output = totals(end, start, metrics)
        output.update(
            anonymous_bytes=end["anon"],
            file_bytes=end["file"],
            db_anon_bytes=rows[hi]["db_anon"],
        )
        output["pages"] = {}
        for name in KINDS.values():
            first = rows[lo]["groups"][name]
            last = rows[hi]["groups"][name]
            output["pages"][name] = dict(
                total=last["pages"],
                before=first["resident"],
                after=last["resident"],
                **{
                    key: sum(r["groups"][name][key] for r in rows[lo + 1 : hi + 1])
                    for key in ("new", "returned", "evicted")
                },
            )
        return output

    passes = []
    offset = 2
    memory = probe.get("memory", [])
    admission = probe.get("admission", [])
    validate_admission(admission, memory, probe.get("cache_mib", 0))
    validate_navigation(probe.get("navigation"), probe.get("cache_mib", 0), admission)
    if memory:
        validate_memory(
            memory,
            probe["passes"][0]["requests"],
            len(probe["passes"]),
            probe["stride"],
            memory[0].get("live") is not None,
        )
    for i, p in enumerate(probe["passes"], 1):
        if (
            p["ordered_mismatches"]
            or not p["digest"]
            or p["digest"] != probe["passes"][0]["digest"]
        ):
            raise ValueError("ordering mismatch")
        n = p["requests"]
        if n <= 0 or n != probe["passes"][0]["requests"]:
            raise ValueError("unexpected sample count")
        durations = [p["latency_ms"][str(pct)] for pct in (50, 95, 99, 100)]
        if durations != sorted(durations) or not all(
            math.isfinite(t) and t > 0 for t in durations
        ):
            raise ValueError("invalid latency distribution")
        lo = offset
        for count in range(0, n, probe["stride"]):
            offset += 1
            if (
                offset >= len(rows)
                or rows[offset]["phase"] != f"pass{i}"
                or rows[offset]["completed"] != min(n, count + probe["stride"])
            ):
                raise ValueError("missing pass boundary")
        if "turnover" in p:
            validate_turnover(p["turnover"])
            buckets = lookup_totals([p])
            if (
                not p.get("layout")
                or not buckets
                or (n >= 40 and not p.get("by_position"))
                or (tail_size(n) >= 10 and not p.get("by_latency"))
                or any(
                    p["turnover"][k] != sum(v[k] for v in buckets.values())
                    for k in ("lookups", "major_faults", "charged_bytes")
                )
            ):
                raise ValueError("inconsistent native lookup measurements")
        passes.append(
            dict(
                requests=n,
                turnover=p.get("turnover"),
                latency_ms={
                    str(pct): p["latency_ms"][str(pct)] for pct in [50, 95, 99, 100]
                },
                mean={
                    k: p["mean"][k]
                    for k in (
                        "leaves",
                        "reranked",
                        "leaf_ns",
                        "metadata_ns",
                        "artifact_ns",
                        "projection_ns",
                    )
                },
                request_io={
                    k: p["io"][k] for k in ("reads", "bytes", "writes", "written")
                },
                layout=verified_layout(p),
                by_position=verified_layout(p, by_position=True),
                by_latency=verified_latency(p),
                stage_io=stage_totals([p]),
                lookup_stats=lookup_totals([p]),
                posting_requests=posting_counts(p),
                **verified_warm_profile(p),
                interval=phase(lo, offset),
            )
        )
    if not passes or offset != len(rows) - 1:
        raise ValueError("incomplete measurement")
    # Each sample follows query teardown. Retained cache charges and
    # requested allocator bytes overlap, so expose them separately.
    if memory:
        start = 0
        for summary in passes:
            end = start + math.ceil(summary["requests"] / probe["stride"])
            observed = memory[start : end + 1]
            # Only compare completed requests after teardown. Group the
            # sampling intervals so the report never exports a per-query
            # history. Include the last partial stride in the last band.
            if probe.get("domain") is not None:
                bands = []
                lo = start
                for hi in range(start + 1, end + 1):
                    count = memory[hi]["completed"] - memory[lo]["completed"]
                    remaining = memory[end]["completed"] - memory[hi]["completed"]
                    if count < 10 or (hi != end and (count < 48 or remaining < 10)):
                        continue
                    # Two extra samples at process start and DB open precede
                    # the idle sample paired with memory observation zero.
                    delta = phase(lo + 2, hi + 2)
                    posting = delta["pages"]["posting"]
                    bands.append(
                        {
                            "requests": count,
                            "anonymous_bytes": delta["db_anon_bytes"],
                            "file_refaults": delta["workingset_refault_file"],
                            "reads": delta["rios"],
                            "posting_new": posting["new"],
                            "posting_returned": posting["returned"],
                            "posting_evicted": posting["evicted"],
                            "charged": memory[hi]["charged"],
                            "live": memory[hi]["live"],
                        }
                    )
                    lo = hi
                summary["pressure_bands"] = bands
            summary["allocation"] = dict(
                before=memory[start],
                after=memory[end],
                sampled_peak={
                    key: max(r[key] for r in observed)
                    for key in memory[start]
                    if key not in {"origins", "completed"}
                    and memory[start][key] is not None
                },
            )
            if admission:
                summary["before_bypass"] = admission_burst(admission[start : end + 1])
                summary["admission"] = totals(
                    admission[end],
                    admission[start],
                    admission[start].keys() - {"table"},
                )
                if "table" in admission[start]:
                    first, last = admission[start]["table"], admission[end]["table"]
                    summary["table"] = totals(
                        last, first, ("hits", "misses", "loads", "evictions")
                    ) | {"bytes": last["bytes"], "data_bytes": last["data_bytes"]}
            start = end
    profile = None
    if all(
        p["posting_requests"] is not None
        and p["stage_io"]
        and "ordered_postings" in p["stage_io"]
        for p in passes
    ):
        profile = posting_profile(
            sum(p["requests"] for p in passes),
            sum(p["mean"]["leaves"] * p["requests"] for p in passes),
            (p["stage_io"] for p in passes),
            (w for p in passes for w in p["posting_requests"]["windows"].values()),
        )
    domain = probe.get("domain")
    backing = probe.get("backing", [])
    validate_backing(
        domain,
        backing,
        memory,
        passes[0]["requests"],
        len(passes),
        bool(memory and memory[0].get("live") is not None),
    )
    return dict(
        **({"backing": backing} if domain is not None else {}),
        posting_profile=profile,
        cache_mib=probe.get("cache_mib", 0),
        navigation=probe.get("navigation"),
        release_ns=release,
        released_pages=pages,
        **verified_repeats(probe),
        open_ns=probe["open_ns"],
        idle_s=probe["idle_s"],
        page_size=probe["page_size"],
        stride=probe["stride"],
        open=phase(0, 1),
        idle=phase(1, 2),
        passes=passes,
        observer_s=sum(r["observer_s"] for r in rows),
        ordered=True,
    )


def filter_crossover(two_first, three_first):
    """Compare only the intentional adjacent swaps in two cold runs."""
    for probe, order, labels in (
        (two_first, "two-first", [2, 3]),
        (three_first, "three-first", [3, 2]),
    ):
        if (
            probe.get("pair_order") != order
            or probe.get("cold") is not True
            or probe.get("reversed_plan") is not False
            or not probe.get("passes")
            or not all(
                re.fullmatch("[0-9a-f]{64}", probe.get(k) or "")
                for k in ("pair_digest", "pair_environment")
            )
        ):
            raise ValueError("missing cold paired schedule")
        for sample in probe["passes"]:
            n = sample["requests"]
            if (
                n < 20
                or n % 2
                or n > 4096
                or probe["layout_digest"]
                != hashlib.sha256(bytes(labels * (n // 2))).hexdigest()
                or sample["ordered_mismatches"] != 0
                or sample["digest"] != probe["passes"][0]["digest"]
                or any(
                    sample["layout"][k]["requests"] != n // 2
                    for k in ("pair", "triple")
                )
            ):
                raise ValueError("invalid filter pairs")
    if any(
        two_first[k] != three_first[k]
        for k in ("pair_environment", "iops", "cache_mib", "domain")
    ):
        raise ValueError("different crossover settings")
    # Only the label order differs. The results and selected requests
    # have already been bound in canonical two-then-three order.
    return _compare([two_first, three_first], crossover=True)


def comparison(probes):
    return _compare(probes, crossover=False)


def _compare(probes, *, crossover):
    if not probes:
        raise ValueError("no probes")
    # The first pass includes a concurrent owner's device traffic. Its IO
    # counters cannot establish a per-stage change in the serving index.
    if any("peer_open" in x or "peer_stamp" in x for x in probes):
        raise ValueError("concurrent recovery requires separate device accounting")
    if len({x.get("domain") is not None for x in probes}) != 1:
        raise ValueError("inconsistent backing instrumentation")
    if any(x.get("passed") is not True for x in probes):
        raise ValueError("unverified worker")
    if (
        len({bool(x.get("memory")) for x in probes}) != 1
        or len(
            {x["memory"][0].get("live") is not None for x in probes if x.get("memory")}
        )
        > 1
    ):
        raise ValueError("different allocation instrumentation")
    if len({"table" in s for x in probes for s in x.get("admission", [])}) > 1:
        raise ValueError("different SST instrumentation")
    if len({"turnover" in p for x in probes for p in x["passes"]}) != 1:
        raise ValueError("inconsistent posting turnover sampling")
    if len({stage_layout(p) for x in probes for p in x["passes"]}) != 1:
        raise ValueError("inconsistent stage sampling")
    if (
        len({p.get("by_position") is not None for x in probes for p in x["passes"]})
        != 1
    ):
        raise ValueError("inconsistent position sampling")
    if len({p.get("by_latency") is not None for x in probes for p in x["passes"]}) != 1:
        raise ValueError("inconsistent latency sampling")
    if (
        len({p.get("lookup_stats") is not None for x in probes for p in x["passes"]})
        != 1
    ):
        raise ValueError("inconsistent lookup instrumentation")
    if (
        len(
            {p.get("posting_requests") is not None for x in probes for p in x["passes"]}
        )
        != 1
    ):
        raise ValueError("inconsistent posting instrumentation")
    first = probes[0]
    for item in probes:
        if (
            item["stamp"] != first["stamp"]
            or item.get("reversed_plan", False) != first.get("reversed_plan", False)
            or item.get("pair_digest") != first.get("pair_digest")
            or item.get("iops") != first.get("iops")
            or item.get("cold") != first.get("cold")
            or (
                not crossover
                and (
                    item.get("pair_order") != first.get("pair_order")
                    or item.get("layout_digest") != first.get("layout_digest")
                )
            )
            or any(
                (p.get("layout") is not None) != bool(item.get("layout_digest"))
                for p in item["passes"]
            )
            or item["stride"] != first["stride"]
            or item["idle_s"] != first["idle_s"]
            or item["page_size"] != first["page_size"]
            or [p["requests"] for p in item["passes"]]
            != [p["requests"] for p in first["passes"]]
            or len(item["passes"]) != len(first["passes"])
            or [p["digest"] for p in item["passes"]]
            != [p["digest"] for p in first["passes"]]
        ):
            raise ValueError("different tree, observation schedule or results")
    reports = [summarize_probe(p) for p in probes]
    populations = {
        (
            tuple(p["layout"][key]["requests"] for key in ("pair", "triple"))
            if p["layout"]
            else None
        )
        for r in reports
        for p in r["passes"]
    }
    if len(populations) != 1:
        raise ValueError("inconsistent posting layouts")
    # A primary scope scan can dominate a posting experiment even when all
    # pages are warm and its physical read count is zero. Keep the original
    # probe for diagnosis, but don't rank policies on this access path.
    for report in reports:
        for sample in report["passes"]:
            stages = sample["stage_io"]
            if stages and "primary_scan" in stages and stages["primary_scan"]["spans"]:
                raise ValueError("primary scan during filtered search")
    return reports
