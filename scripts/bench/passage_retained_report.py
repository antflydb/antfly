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

import math

from passage_retained_pressure import KINDS, stage_totals


def totals(sample, before, keys):
    out = {k: sample[k] - before[k] for k in keys}
    if any(n < 0 for n in out.values()):
        raise ValueError("counter reset")
    return out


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
        passes.append(
            dict(
                requests=n,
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
                stage_io=stage_totals([p]),
                interval=phase(lo, offset),
            )
        )
    if not passes or offset != len(rows) - 1:
        raise ValueError("incomplete measurement")
    return dict(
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


def comparison(probes):
    if not probes:
        raise ValueError("no probes")
    if len({p.get("stage_io") is not None for x in probes for p in x["passes"]}) != 1:
        raise ValueError("inconsistent stage sampling")
    first = probes[0]
    for item in probes:
        if (
            item["stamp"] != first["stamp"]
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
    return [summarize_probe(p) for p in probes]
