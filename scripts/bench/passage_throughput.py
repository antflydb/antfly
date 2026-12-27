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

"""Closed-loop passage search measurements, separate from the scheduled availability test."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
from pathlib import Path
import threading
import time


def device_counters(path, device):
    for line in Path(path).read_text().splitlines():
        name, *items = line.split()
        if name == device:
            fields = dict(item.split("=", 1) for item in items)
            return {k: int(fields[k]) for k in ("rios", "wios", "rbytes", "wbytes")}
    raise ValueError("missing benchmark device")


def distribution(samples):
    values = sorted(samples)
    if not values or any(x < 0 or not math.isfinite(x) for x in values):
        raise ValueError("invalid latency samples")
    return {
        f"p{p}": values[math.ceil(p * len(values) / 100) - 1] for p in (50, 95, 99, 100)
    }


def membership_key(tenant, ident, page):
    return hashlib.sha256(
        json.dumps([tenant, ident, page], separators=(",", ":")).encode()
    ).digest()


def load_membership(path, count):
    members = set()
    with Path(path).open("rb") as source:
        for _ in range(count):
            key = source.read(32)
            if len(key) != 32 or key in members:
                raise ValueError("incomplete or duplicate frozen membership")
            members.add(key)
        if source.read(1):
            raise ValueError("unexpected frozen membership")
    return members


def checked_search(
    engine, query, field, policy, filters, depth=100, *, membership=None
):
    if field != "a" and membership is None:
        raise ValueError("missing frozen membership")
    reply = engine.query(query, query[field], "dense", depth)
    hits = [(h["_id"], h["_source"]["page"]) for h in reply["hits"]["hits"]]
    if (
        reply["status"] != 200
        or len(hits) != depth
        or len({h[0] for h in hits}) != depth
    ):
        raise ValueError("failed or incomplete ranking")
    tenant = query["tenant"]
    constraints = filters(query)
    for ident, page in hits:
        resource, sep, num = page.rpartition("#page=")
        metadata = policy.get(resource, {}).get(tenant)
        expected = hashlib.sha256((tenant + "\0" + page).encode()).hexdigest()
        valid_identity = (
            expected == ident
            if membership is None
            else membership_key(tenant, ident, page) in membership
        )
        if not sep or not num.isdecimal() or not valid_identity or metadata is None:
            raise ValueError("invalid identity or scope")
        if any(metadata.get(k) != v for k, v in constraints.items() if k != "tenant"):
            raise ValueError("invalid structured filter")
    return hashlib.sha256(json.dumps(hits, separators=(",", ":")).encode()).hexdigest()


def wave(search, count, width, counters, *, samples=None):
    """Run the same ordinal sequence with a bounded number of outstanding calls."""
    if not 1 <= width <= count:
        raise ValueError("invalid concurrency")
    start = threading.Barrier(width + 1, timeout=30)
    results = [None] * count
    iterator = iter(range(count))
    lock = threading.Lock()

    def worker(i):
        start.wait()
        while i is not None:
            begin = time.monotonic()
            digest = search(i)
            results[i] = (time.monotonic() - begin, digest)
            with lock:
                i = next(iterator, None)

    with ThreadPoolExecutor(width) as pool:
        futures = [pool.submit(worker, next(iterator)) for _ in range(width)]
        before = counters()
        begin = time.monotonic()
        start.wait()
        for f in futures:
            f.result()
        elapsed = time.monotonic() - begin
        after = counters()
    io = {k: after[k] - v for k, v in before.items()}
    if any(v < 0 for v in io.values()):
        raise ValueError("device counters reset")
    latency, order = zip(*results)
    if samples is not None:
        samples.extend(latency)
    return dict(
        width=width,
        count=count,
        seconds=elapsed,
        qps=count / elapsed,
        latency_s=distribution(latency),
        io=io,
        ordered=hashlib.sha256(json.dumps(order).encode()).hexdigest(),
    )


def summarize_arm(root, expected, incremental):
    """Reject incomplete receipts before comparing a matched pair."""
    root = Path(root)

    def lines(name):
        return [
            json.loads(line)
            for line in (root / f"{name}.jsonl").read_text().splitlines()
        ]

    def require(ok, message):
        if not ok:
            raise ValueError(message)

    restart = json.loads((root / "restart.json").read_text())
    require(
        (restart["chunk_rows"] > 0) == incremental
        and (restart["chunk_bytes"] > 0) == incremental,
        "row format not exercised",
    )
    require(restart["capacity_errors"] == 0, "storage pressure")
    account = lines("account")
    marks = {x["stage"]: x for x in account}
    require(len(marks) == len(account), "ambiguous stage")
    scopes = lines("loaded")
    require(
        scopes and sorted(x["ordinal"] for x in scopes) == list(range(len(scopes))),
        "missing scheduled reads",
    )
    require(
        all(
            x["status"] == 200 and x["count"] == 100 and not x["scope_errors"]
            for x in scopes
        ),
        "invalid scheduled reads",
    )
    summary = dict(
        scheduled=len(scopes),
        scheduled_seconds=distribution(x["seconds"] for x in scopes),
        storage=restart["segments"],
        chunk_rows=restart["chunk_rows"],
        chunk_bytes=restart["chunk_bytes"],
        worker_count=restart["worker_count"],
        worker_wall_s=restart["worker_wall_seconds"],
        worker_total_s=restart["worker_total_s"],
        staging_s=restart["stage_seconds"],
        published_bytes=restart["published_bytes"],
        disk_bytes=restart["disk_bytes"],
        restart_with_keys_s=restart["document_including_key_creation_s"],
    )
    waves = lines("throughput")
    for group, rows in expected.items():
        acks = lines(group + "-acks")
        require(
            [(x["offset"], x["count"]) for x in acks]
            == [(i, min(rows, i + 128)) for i in range(0, rows, 128)],
            "wrong batch coverage",
        )
        start, ack, applied = [
            marks[group + "-" + m] for m in ("begin", "ack", "applied")
        ]
        require(start["at"] < ack["at"] <= applied["at"], "invalid coverage time")
        group_waves = sorted(
            (x for x in waves if x["group"] == group), key=lambda x: x["rep"]
        )
        require(
            [(x["rep"], x["width"]) for x in group_waves]
            == list(enumerate((8, 1, 8, 8, 1))),
            "wrong read schedule",
        )
        require(
            all(x["count"] == 408 for x in group_waves)
            and restart[group]["count"] == 408,
            "wrong read count",
        )
        # A self-consistent arm can still disagree with its paired control.
        # Keep the complete-wave digest private to the comparison.
        require(
            isinstance(restart[group]["ordered"], str)
            and restart[group]["ordered"]
            and all(x["ordered"] == restart[group]["ordered"] for x in group_waves),
            "ordered hits changed within arm or on restart",
        )
        timings = distribution(x["latency"] for x in acks)
        written = applied["io"]["wbytes"] - start["io"]["wbytes"]
        require(written > 0, "missing device writes")
        summary[group] = dict(
            ack_rows_s=rows / (ack["at"] - start["at"]),
            applied_rows_s=rows / (applied["at"] - start["at"]),
            drain_s=applied["at"] - ack["at"],
            write_s=timings,
            device_bytes_per_row=written / rows,
            retries=sum(x.get("write_retries", 0) for x in acks),
            stable_order=True,
            _order=restart[group]["ordered"],
            restart_qps=restart[group]["qps"],
            warm={
                str(width): [
                    dict(
                        qps=x["qps"],
                        p95_s=x["latency_s"]["p95"],
                        device_reads=x["io"]["rios"],
                    )
                    for x in group_waves[1:]
                    if x["width"] == width
                ]
                for width in (1, 8)
            },
        )
    return summary


def contrast(control, candidate, groups):
    """Report paired rates. Never infer default eligibility from a single pair."""
    from statistics import mean

    def ratio(a, b):
        if not all(math.isfinite(x) and x > 0 for x in (a, b)):
            raise ValueError("expected positive measurements")
        return b / a

    out = {}
    for group in groups:
        left, right = control[group], candidate[group]
        if not left.get("_order") or left["_order"] != right.get("_order"):
            raise ValueError("ordered hits differ between storage configurations")
        rates = {
            name: ratio(left[name], right[name])
            for name in ("ack_rows_s", "applied_rows_s", "device_bytes_per_row")
        }
        rates["write_p95"] = ratio(left["write_s"]["p95"], right["write_s"]["p95"])
        rates["stable_within_arms"] = left["stable_order"] and right["stable_order"]
        for width in ("1", "8"):
            a, b = left["warm"][width], right["warm"][width]
            rates["qps_" + width] = ratio(
                mean(t["qps"] for t in a), mean(t["qps"] for t in b)
            )
            rates["warm_p95_" + width] = ratio(
                max(t["p95_s"] for t in a), max(t["p95_s"] for t in b)
            )
        rates["stable_across_arms"] = True
        # Ratios are candidate / control. A five percent regression is
        # already outside the strict release budget.
        rates["outside_budget"] = [
            key
            for key in ("ack_rows_s", "applied_rows_s", "qps_1", "qps_8")
            if rates[key] <= 0.95
        ] + [
            key
            for key in ("write_p95", "warm_p95_1", "warm_p95_8")
            if rates[key] >= 1.05
        ]
        out[group] = rates
    return out


def diagnostic_prefix(root, rows):
    """Compare equal replacement row counts, including failed or unfinished arms.

    The loaded reader starts alongside replacement at two arrivals per second.
    Include requests by scheduled ordinal, even if they finish after the mark.
    The client and writer start on separate threads so this is an approximate
    alignment. Never use this view to declare a trial qualified.
    """
    if not 0 < rows <= 1095680 or rows % 16384:
        raise ValueError("expected a recorded replacement checkpoint")

    def records(name):
        with (Path(root) / (name + ".jsonl")).open() as source:
            for line in source:
                if line.endswith("\n"):
                    yield json.loads(line)

    writes = []
    elapsed = 0
    for item in records("b-acks"):
        offset = 128 * len(writes)
        if (item["offset"], item["count"]) != (offset, offset + 128):
            raise ValueError("incomplete write sequence")
        if not math.isfinite(item["elapsed"]) or item["elapsed"] <= elapsed:
            raise ValueError("invalid acknowledgement time")
        elapsed = item["elapsed"]
        writes.append(item["latency"])
        if item["count"] == rows:
            break
    if len(writes) * 128 != rows:
        raise ValueError("write prefix incomplete")

    marks = ["b-begin", f"b-{rows}"]
    start, end = [r for r in records("account") if r["stage"] in marks]
    if [start["stage"], end["stage"]] != marks or end["at"] <= start["at"]:
        raise ValueError("invalid accounting interval")
    io = {
        k: end["io"][k] - start["io"][k] for k in ("rios", "wios", "rbytes", "wbytes")
    }
    if min(io.values()) < 0:
        raise ValueError("device counters reset")

    count = math.ceil(2 * elapsed)
    seen = set()
    good = []
    skipped = 0
    for result in records("loaded"):
        ordinal = result["ordinal"]
        if ordinal >= count:
            continue
        if ordinal < 0 or ordinal in seen:
            raise ValueError("invalid arrival ordinal")
        seen.add(ordinal)
        if result["status"] == "skipped":
            skipped += 1
        elif (
            result["status"] == 200
            and result.get("count") == 100
            and result.get("scope_errors") == 0
        ):
            good.append(result["seconds"])
    if len(seen) != count:
        raise ValueError("outstanding scheduled requests")
    return dict(
        diagnostic_only=True,
        rows=rows,
        seconds=elapsed,
        ack_rows_s=rows / elapsed,
        write_s=distribution(writes),
        scheduled=count,
        skipped=skipped,
        valid=len(good),
        errors=count - skipped - len(good),
        valid_search_s=distribution(good) if good else None,
        io=io,
    )


def compare_row_residency(control, candidate):
    """Report one matched synthetic ingestion pair, never a release verdict."""
    for field in (
        "binary_sha256",
        "preload_sha256",
        "preload_manifest_sha256",
        "preload_experiment_settings",
        "rankings_sha256",
        "batch",
        "rows",
        "preload_per_table",
        "read_burst",
        "read_rate_hz",
        "payload_distribution",
    ):
        if not control.get(field) or control[field] != candidate.get(field):
            raise ValueError(f"unmatched {field}")
    for field in (
        "read_start_after_batches",
        "filtered",
        "source_sharing",
        "vector_metadata",
    ):
        if control[field] != candidate[field]:
            raise ValueError(f"unmatched {field}")
    settings = dict(control["experiment_settings"])
    if (
        settings.get("HOT_ROW_CHUNKS") not in (None, "0")
        or settings.get("POSTING_ROW_DELTAS") != "1"
        or control["preload_experiment_settings"].get("POSTING_ROW_DELTAS") != "1"
        or not 1 <= int(settings.get("HOT_POSTING_MIB") or 0) <= 256
    ):
        raise ValueError("expected mapped row control with a shared posting budget")
    settings["HOT_ROW_CHUNKS"] = "1"
    if settings != candidate["experiment_settings"]:
        raise ValueError("expected only row residency to change")
    out = {}
    for name, arm in (("control", control), ("candidate", candidate)):
        if (
            not arm["complete"]
            or arm.get("error")
            or any(arm["runtime_wire_failures"].values())
        ):
            raise ValueError("incomplete replacement run")
        if (
            arm["verified_rows"] != arm["rows"] + 2 * arm["preload_per_table"]
            or arm["acknowledged_batches"] * arm["batch"] != arm["rows"]
        ):
            raise ValueError("incomplete write or restart verification")
        if len(arm["shutdown_events"]) != 2 or any(
            e["code"] != 0 for e in arm["shutdown_events"]
        ):
            raise ValueError("unclean shutdown")
        witness = arm["continued_read_replacement"]
        if (
            witness["last_ack_rank"] != 1
            or witness["reads"] < 1
            or arm["shutdown_events"][0]["pid"] != witness["pid"]
        ):
            raise ValueError("missing same-process replacement witness")
        for phase in ("serving_only", "during_build"):
            read = arm[phase]
            if read["arrivals"] <= 0 or read["skipped"] or read["errors"]:
                raise ValueError("invalid scheduled reads")
        scans = arm["build_row_cache"]
        hits = scans["resident"]
        if (
            not 0 <= hits <= scans["leaves"]
            or scans["leaves"] <= 0
            or bool(hits) != (name == "candidate")
        ):
            raise ValueError("row scoring path not exercised")
        posting = arm["checkpoint_profile"]["posting"]
        if posting["incomplete"] or posting["failures"] or posting["canceled"]:
            raise ValueError("incomplete posting checkpoint profile")
        out[name] = dict(
            resident_fraction=hits / scans["leaves"],
            rows_s=arm["ingest_rows_per_s"],
            write_p95_ms=arm["write_ms"]["p95"],
            build_read_p95_ms=arm["during_build"]["success_ms"]["p95"],
            control_read_p95_ms=arm["serving_only"]["success_ms"]["p95"],
            catchup_s=arm["catchup_after_last_ack_s"],
            restart_document_ms=arm["restart_probes"]["document"]["first_success_ms"],
            published_bytes=posting["published_bytes"],
            peak_rss_bytes=arm["peak_server_rss_bytes"],
            arrivals=arm["during_build"]["arrivals"],
            process_io=arm["replacement_process_io"],
        )
    out["candidate_over_control"] = {}
    for key in ("rows_s", "write_p95_ms", "build_read_p95_ms", "control_read_p95_ms"):
        values = [out[n][key] for n in ("control", "candidate")]
        if any(not math.isfinite(v) or v <= 0 for v in values):
            raise ValueError(f"invalid {key}")
        out["candidate_over_control"][key] = values[1] / values[0]
    return out


def compare_idle(control, candidate):
    """Compare matched synthetic replacements. One pair cannot qualify defaults."""
    for field in (
        "binary_sha256",
        "preload_sha256",
        "rankings_sha256",
        "rows",
        "preload_per_table",
        "read_burst",
        "read_rate_hz",
        "payload_distribution",
    ):
        if not control[field] or control[field] != candidate[field]:
            raise ValueError(f"unmatched {field}")
    settings = dict(control["experiment_settings"])
    if settings["IDLE_ROW_GC"] not in (None, "0"):
        raise ValueError("expected control without reclamation")
    settings["IDLE_ROW_GC"] = "1"
    if settings != candidate["experiment_settings"]:
        raise ValueError("expected only idle reclamation to change")
    reference = control["replacement_waves"]["before_idle"]
    result = {}
    for label, arm in (("control", control), ("candidate", candidate)):
        if (
            not arm["complete"]
            or arm.get("error")
            or any(arm["runtime_wire_failures"].values())
        ):
            raise ValueError("incomplete replacement run")
        if arm["verified_rows"] != arm["rows"] + 2 * arm["preload_per_table"]:
            raise ValueError("incomplete restart verification")
        for phase in ("serving_only", "during_build"):
            if (
                not arm[phase]["arrivals"]
                or arm[phase]["errors"]
                or arm[phase]["skipped"]
            ):
                raise ValueError("invalid scheduled reads")
        for phase in ("continued_read_replacement", "after_idle_replacement"):
            if arm[phase]["last_ack_rank"] != 1:
                raise ValueError("missing replacement witness")
        posting = arm["checkpoint_profile"]["posting"]
        if posting["incomplete"] or posting["failures"] or posting["canceled"]:
            raise ValueError("unreliable checkpoint profile")
        if label == "candidate":
            if posting["starts"].get("row_space") != 1 or posting["full_rewrites"] != 1:
                raise ValueError("expected one idle full rewrite")
        elif posting["full_rewrites"] or posting["starts"].get("row_space"):
            raise ValueError("unexpected control rewrite")
        metrics = result[label] = dict(
            retained_bytes=arm["storage_after_restart"]["posting_segments"][
                "allocated_bytes"
            ],
            published_bytes=posting["published_bytes"],
            ingest_rows_s=arm["ingest_rows_per_s"],
            write_p95_ms=arm["write_ms"]["p95"],
            idle_io=arm["idle_after_catchup"]["process_io"],
        )
        for phase in ("before_idle", "after_idle", "after_restart"):
            sample = arm["replacement_waves"][phase]
            if (
                not sample["query_sha256"]
                or sample["query_sha256"] != reference["query_sha256"]
            ):
                raise ValueError("replacement queries differ")
            count = reference["first_pass"]["count"]
            order = reference["first_pass"]["ordered"]
            rounds = 1 if phase == "after_restart" else len(reference["warm"]) // 2
            if (
                count < 8
                or not order
                or not rounds
                or len(sample["warm"]) != rounds * 2
            ):
                raise ValueError("incomplete replacement waves")
            if any(
                w["count"] != count or w["ordered"] != order
                for w in [sample["first_pass"], *sample["warm"]]
            ):
                raise ValueError("replacement order or coverage changed")
            for width in (1, 8):
                m = sample["warm_by_width"][str(width)]
                if (
                    sum(w["width"] == width for w in sample["warm"]) != rounds
                    or m["count"] != rounds * count
                ):
                    raise ValueError("missing wave")
                if not all(math.isfinite(m[k]) and m[k] > 0 for k in ("qps", "p95_ms")):
                    raise ValueError("invalid warm metric")
            metrics[phase] = sample["warm_by_width"]
    return result


def main():
    import argparse

    args = argparse.ArgumentParser(
        description="Compare sustained ingestion receipts without exposing individual hits"
    )
    args.add_argument("control", type=Path)
    args.add_argument("incremental", type=Path)
    modes = args.add_mutually_exclusive_group()
    modes.add_argument(
        "--row-residency",
        action="store_true",
        help="Compare verified synthetic native-row ingestion summaries",
    )
    modes.add_argument(
        "--idle-reclamation",
        action="store_true",
        help="Compare control and candidate synthetic summary JSON files",
    )
    modes.add_argument(
        "--diagnostic-prefix",
        type=int,
        metavar="ROWS",
        help="compare an equal row prefix without qualifying either run",
    )
    paths = args.parse_args()
    if paths.idle_reclamation or paths.row_residency:
        compare = compare_idle if paths.idle_reclamation else compare_row_residency
        result = compare(
            json.loads(paths.control.read_text()),
            json.loads(paths.incremental.read_text()),
        )
        print(json.dumps(result, indent=2, allow_nan=False))
        return
    if paths.diagnostic_prefix is not None:
        print(
            json.dumps(
                {
                    name: diagnostic_prefix(
                        getattr(paths, name), paths.diagnostic_prefix
                    )
                    for name in ("control", "incremental")
                },
                indent=2,
                allow_nan=False,
            )
        )
        return
    groups = {"a": 290936, "b": 1095680}
    control = summarize_arm(paths.control, groups, False)
    candidate = summarize_arm(paths.incremental, groups, True)
    ratios = contrast(control, candidate, groups)
    for group in groups:
        for arm in (control, candidate):
            del arm[group]["_order"]
    print(
        json.dumps(
            dict(
                control=control,
                incremental=candidate,
                incremental_over_control=ratios,
            ),
            allow_nan=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
