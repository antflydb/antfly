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

"""Score repeated one- or eight-reader cold waves from the matched VM."""

import argparse
import hashlib
import json
import math
import re
from pathlib import Path


# Receipts can include private HTTP envelopes. Export recognized diagnostic
# tokens only. A token identifies the reported error, not the lock or phase.
ERROR_TOKEN = re.compile(
    r"\b(?:StorageReadTemporarilyUnavailable|ResourceBudgetExceeded|DeadlineExceeded|"
    r"StorageDescriptorPressure|storage_descriptor_pressure|storage_read_temporarily_unavailable)\b"
)


def wave(path, oracle=None, width=8, *, warm=False):
    with path.open() as f:
        rows = [r for r in map(json.loads, f) if r["warm"] is warm]
    ids = [r["ordinal"] for r in rows]
    if width not in (1, 8):
        raise ValueError("expected one or eight callers")
    if len(ids) != width or len(set(ids)) != width:
        raise ValueError(
            f"{path.name} requires {width} distinct {'warm' if warm else 'cold'} ordinals"
        )
    expected = {str(i) for i in ids}
    if oracle is not None and (
        not expected.issubset(oracle) or (width == 8 and set(oracle) != expected)
    ):
        raise ValueError("oracle and wave ordinals differ")
    if oracle is not None and any(
        not isinstance(digest, str)
        or len(digest) != 64
        or any(c not in "0123456789abcdef" for c in digest)
        for digest in oracle.values()
    ):
        raise ValueError("invalid oracle digest")
    timings = [r["seconds"] for r in rows]
    ends = [r["completed_from_wave_start_s"] for r in rows]
    if not all(math.isfinite(t) and t >= 0 for t in timings + ends):
        raise ValueError(f"{path.name} contains an invalid clock")
    if any(end < elapsed for end, elapsed in zip(ends, timings)):
        raise ValueError(f"{path.name} request outlasts its wave clock")
    service_times = timings
    schedule = None
    if any("scheduled_offset_s" in row for row in rows):
        offsets = [row.get("scheduled_offset_s") for row in rows]
        if (
            any(
                type(offset) not in (int, float)
                or not math.isfinite(offset)
                or offset < 0
                or offset > end
                for offset, end in zip(offsets, ends)
            )
            or min(offsets) != 0
        ):
            raise ValueError(f"{path.name} contains an invalid HTTP arrival schedule")
        schedule = dict(zip(ids, offsets))
        timings = [end - offset for end, offset in zip(ends, offsets)]
        if any(
            elapsed + 1e-6 < service for elapsed, service in zip(timings, service_times)
        ):
            raise ValueError(f"{path.name} request started before scheduled arrival")
    failures = []
    for row in rows:
        http = row.get("http_status")
        query = row.get("query_status", row.get("status"))
        if http is not None and http != 200:
            reason = "http_error"
        elif query is not None and query != 200:
            reason = "query_error"
        elif row.get("failure"):
            reason = "request_failure"
        elif query != 200:
            reason = "missing_query_status"
        elif row.get("scope_match") is False:
            reason = "scope_mismatch"
        elif (
            oracle is not None
            and row.get("ordered_digest") != oracle[str(row["ordinal"])]
        ):
            reason = "source_oracle_mismatch"
        elif row.get("rank_and_scope_match") is not True:
            reason = (
                "ranking_mismatch"
                if row.get("scope_match") is True
                else "ranking_or_scope_mismatch"
            )
        else:
            continue
        failures.append(
            {
                "ordinal": row["ordinal"],
                "reason": reason,
                "reported_error_tokens": sorted(
                    set(
                        ERROR_TOKEN.findall(json.dumps(row.get("private_error_fields")))
                    )
                ),
                "http_status": http,
                "query_status": query,
                "seconds": row["seconds"],
            }
        )
    return (
        frozenset(ids),
        timings,
        dict(
            correct=len(rows) - len(failures),
            failures=failures,
            arrival_offsets_s=schedule,
            slowest_service_s=max(service_times),
            completion_spread_s=max(ends) - min(ends),
            slowest_s=max(timings),
            wave_s=max(ends),
        ),
    )


def load_db_plan(path, input_receipt):
    raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    checksums = set()
    for line in input_receipt.read_text().splitlines():
        parts = line.split(None, 1)
        if len(parts) == 2 and Path(parts[1].lstrip("*")).name == path.name:
            checksums.add(parts[0])
    if checksums != {digest}:
        raise ValueError("frozen manifest does not match the campaign input receipt")
    return json.loads(raw)


def projection_image(lines, width):
    """Validate the paired cold and warm image events on the 4 KiB-page VM."""
    markers = [line for line in lines if line.startswith("passage_image_")]
    proofs = [line for line in lines if line.startswith("passage_presence_proof")]
    if not markers and not proofs:
        return None
    if len(markers) != 4:
        raise ValueError("incomplete projection image receipt")
    build = re.fullmatch(
        r"passage_image_build mode=(use|control) count=(\d+) size=(\d+) ns=(\d+) reads=(\d+) bytes=(\d+)",
        markers[0],
    )
    eviction = re.fullmatch(r"passage_image_evicted pages=(\d+)", markers[1])
    if not build or not eviction:
        raise ValueError("invalid projection image preparation")
    count, size, ns, reads, volume = map(int, build.groups()[1:])
    if (
        not 0 < count <= 1 << 20
        or not 4 * (count + 1) < size <= 128 << 20
        or int(eviction[1]) != (size + 4095) // 4096
        or ns == 0
    ):
        raise ValueError("invalid projection image size or eviction")
    used = build[1] == "use"
    if proofs and proofs != [
        f"passage_presence_proof rows={width * 100 if used else 0} warm={phase}"
        for phase in ("false", "true")
    ]:
        raise ValueError("incomplete projection membership proof")
    load = None
    for phase, line in zip(("false", "true"), markers[2:]):
        hit = re.fullmatch(
            r"passage_image_hit rows=(\d+) first_load_ns=(\d+) warm=(false|true)", line
        )
        if (
            not hit
            or hit[3] != phase
            or int(hit[1]) != (100 * width if used else 0)
            or (int(hit[2]) > 0) != used
            or (load is not None and load != int(hit[2]))
        ):
            raise ValueError("projection image served the wrong wave or loaded twice")
        load = int(hit[2])
    return dict(
        mode=build[1],
        rows=count,
        size=size,
        build_ns=ns,
        build_reads=reads,
        build_bytes=volume,
        first_load_ns=load,
        presence_proof=bool(proofs),
    )


def db_wave(path, plan, width, *, warm=False, precision=None):
    """Read a Zig DB receipt whose successful test checked the source digest."""
    original = path.read_text().splitlines()
    # Zig writes its progress prefix without a newline before the first event.
    lines = [
        re.sub(r"^\d+/\d+ [^\n]*?\.\.\.(?=passage_)", "", line) for line in original
    ]
    phase = str(warm).lower()
    records_present = any(
        line.startswith(("passage_db_recall ", "passage_db_rebuild ")) for line in lines
    )
    if records_present != (precision is not None):
        raise ValueError("precision trials require their own scoped recall gate")
    if any(line.startswith("passage_shortlist ") for line in lines):
        raise ValueError(f"{path}: shortlist capture is an untimed diagnostic")
    # The broad Zig suite filter also selects the release-file regression.
    # Accept its exact pair of test names, never arbitrary multi-test logs.
    gate = "1/2 storage.db.db.test.filtered passage page projects top 100 only after a fresh wave release...OK"
    wave = "2/2 storage.db.db.test.filtered passage page projects top 100 with bounded source reads..."
    paired = (
        original[:1] == [gate] and len(original) > 1 and original[1].startswith(wave)
    )
    expected = 2 if paired else 1
    summaries = [line for line in lines if re.match(r"^\d+ passed;", line)]
    if summaries != [f"{expected} passed; 0 skipped; 0 failed; 0 leaked."]:
        raise ValueError(f"{path}: missing standalone test success")
    evictions = re.findall(r"passage_page_eviction pages=(\d+)", "\n".join(lines))
    if len(evictions) != 1 or int(evictions[0]) <= 0:
        raise ValueError(f"{path}: missing verified eviction")

    primary = [line for line in lines if line.startswith("passage_primary_eviction ")]
    primary_pages = None
    if primary:
        match = re.fullmatch(r"passage_primary_eviction pages=(\d+)", primary[0])
        if len(primary) != 1 or not match or not 0 < int(match[1]) <= int(evictions[0]):
            raise ValueError(f"{path}: invalid primary eviction receipt")
        primary_pages = int(match[1])

    open_receipt = None
    opened = [line for line in lines if line.startswith("passage_page_open ")]
    if opened:
        match = re.fullmatch(
            r"passage_page_open ns=(\d+) reads=(\d+) bytes=(\d+)", opened[0]
        )
        if len(opened) != 1 or not match or int(match[1]) == 0:
            raise ValueError(f"{path}: invalid DB open receipt")
        open_receipt = dict(
            seconds=int(match[1]) / 1e9, reads=int(match[2]), bytes=int(match[3])
        )

    def records(*tags):
        result = []
        for line in lines:
            if line.startswith(tuple(tag + " " for tag in tags)):
                fields = dict(part.split("=", 1) for part in line.split()[1:])
                if fields["warm"] == phase:
                    result.append(fields)
        return result

    def only(tag):
        rows = records(tag)
        if len(rows) != 1:
            raise ValueError(f"{path}: expected one {phase=} {tag}")
        return rows[0]

    image = projection_image(lines, width)
    if image is not None and (not primary_pages or precision is None):
        raise ValueError("projection image requires cold primary and precision checks")
    resident = {}
    samples = [line for line in lines if line.startswith("passage_resident ")]
    for line in samples:
        match = re.fullmatch(
            r"passage_resident warm=(true|false) after=(true|false) rss_kib=(\d+) "
            r"anon_kib=(\d+) file_kib=(\d+) peak_kib=(\d+)",
            line,
        )
        if not match:
            raise ValueError(f"{path}: invalid resident memory sample")
        if match[1] != phase:
            continue
        label = "after" if match[2] == "true" else "before"
        if label in resident:
            raise ValueError(f"{path}: duplicate resident memory sample")
        rss, anon, file, high = map(int, match.groups()[2:])
        if not 0 < rss <= high or max(anon, file) > rss:
            raise ValueError(f"{path}: invalid resident memory size")
        resident[label] = dict(rss=rss, anon=anon, file=file, peak=high)
    if samples and list(resident) != ["before", "after"]:
        raise ValueError(f"{path}: missing or reversed resident memory samples")

    preparation = None
    redirects = None
    builds = [line for line in lines if line.startswith("passage_alias_build ")]
    build_io = [line for line in lines if line.startswith("passage_alias_build_io ")]
    if builds or build_io or records("passage_alias_reads"):
        if len(builds) != 1 or len(build_io) > 1:
            raise ValueError(f"{path}: invalid payload alias preparation receipt")
        build = re.fullmatch(
            r"passage_alias_build enabled=(true|false) duplicate_rows=(\d+) files=(\d+) ns=(\d+)",
            builds[0],
        )
        if not build or min(map(int, build.groups()[1:])) <= 0:
            raise ValueError(f"{path}: invalid payload alias preparation")
        enabled = build[1] == "true"
        redirects = int(only("passage_alias_reads")["redirects"])
        if (
            redirects < 0
            or (redirects and not enabled)
            or (enabled and not warm and not redirects)
        ):
            raise ValueError(f"{path}: unexpected payload alias redirects")
        preparation = dict(
            enabled=enabled,
            duplicate_rows=int(build[2]),
            files=int(build[3]),
            seconds=int(build[4]) / 1e9,
            physical_reads=None,
            physical_bytes=None,
            process_peak_rss_kib=None,
        )
        if build_io:
            counters = re.fullmatch(
                r"passage_alias_build_io reads=(\d+) bytes=(\d+) peak_rss_kib=(\d+)",
                build_io[0],
            )
            if not counters or int(counters[3]) == 0:
                raise ValueError(f"{path}: invalid payload alias preparation counters")
            preparation.update(
                physical_reads=int(counters[1]),
                physical_bytes=int(counters[2]),
                process_peak_rss_kib=int(counters[3]),
            )

    summaries = records("PASSAGE_PAGE", "PASSAGE_PAGE_UNPROFILED")
    if len(summaries) != 1:
        raise ValueError(f"{path}: expected one wave summary")
    summary = summaries[0]
    rows = records("passage_frozen_query", "passage_unprofiled_query")
    profiled = records("passage_frozen_query")
    expected = plan[:width]
    ordinals = [row["ordinal"] for row in expected]
    profiled_ids = [int(row["ordinal"]) for row in profiled]
    if (
        width not in (1, 8)
        or len(expected) != width
        or int(summary["callers"]) != width
        or int(summary["hits"]) != 100
        or len(set(ordinals)) != width
        or [int(row["ordinal"]) for row in rows] != ordinals
        or profiled_ids not in (ordinals, [i for i in ordinals if i == 0])
        or any(row["outcome"] != "ok" for row in rows)
    ):
        raise ValueError(f"{path}: frozen workload or result mismatch")
    by_id = {row["ordinal"]: row for row in expected}
    fields = ("eligible", "candidates") if precision is None else ("eligible",)
    for row, ordinal in zip(profiled, profiled_ids):
        if int(row["candidates"]) <= 0 or any(
            int(row[k]) != by_id[ordinal][k] for k in fields
        ):
            raise ValueError(f"{path}: profiled workload mismatch")
    if precision is not None:
        scoped = records("passage_db_recall")
        if [int(r["ordinal"]) for r in scoped] != ordinals or any(
            int(r["bits"]) != precision
            or not 0 <= int(r["overlap"]) <= 100
            or not re.fullmatch("[0-9a-f]{64}", r["digest"])
            for r in scoped
        ):
            raise ValueError("missing or invalid precision oracle receipt")
    wave_ns = int(summary["wave_ns"])
    elapsed = [int(row["from_release_ns"]) for row in rows]
    if any(
        not 0 < int(row["db_ns"]) <= end <= wave_ns for row, end in zip(rows, elapsed)
    ):
        raise ValueError(f"{path}: invalid request or wave clock")
    offsets = [row.get("arrival_offset_ns", 0) for row in expected]
    admission = None
    if records("passage_wave_admission") or any("queue_ns" in r for r in rows):
        gate_row = only("passage_wave_admission")
        limit = int(gate_row["inflight"])
        queues = [int(r.get("queue_ns", -1)) for r in rows]
        if (
            not 1 <= limit <= width
            or min(queues) < 0
            or max(queues) != int(gate_row["max_queue_ns"])
            or any(
                int(r["db_ns"]) + q > end for r, q, end in zip(rows, queues, elapsed)
            )
        ):
            raise ValueError(f"{path}: invalid admission receipt")
        admission = dict(inflight=limit, max_queue_ns=max(queues))
    arrivals = records("passage_arrival")
    max_lateness = None
    if arrivals or any("arrival_offset_ns" in row for row in expected):
        if len(arrivals) != width:
            raise ValueError(f"{path}: incomplete arrival schedule")
        lateness = []
        for row, event, end, offset in zip(rows, arrivals, elapsed, offsets):
            actual = int(event["actual_ns"])
            if (
                type(offset) is not int
                or not 0 <= offset == int(event["planned_ns"]) <= actual
                or actual + int(row.get("queue_ns", 0)) + int(row["db_ns"]) > end
                or event["ordinal"] != row["ordinal"]
            ):
                raise ValueError(f"{path}: invalid arrival receipt")
            lateness.append(actual - offset)
        max_lateness = max(lateness) / 1e9
    io = only("passage_page_io")
    reads, size = int(io["reads"]), int(io["bytes"])
    if (warm and (reads or size)) or (not warm and min(reads, size) <= 0):
        raise ValueError(f"{path}: invalid cold/warm device signature")
    recovery = None
    if records("passage_recovery_io"):
        row = only("passage_recovery_io")
        recovery = {key: int(row[key]) for key in ("reads", "bytes")}
        if min(recovery.values()) < 0:
            raise ValueError(f"{path}: invalid recovery I/O counters")
    peak = int(only("passage_wave_memory")["process_peak_rss_kib"])
    if peak <= 0:
        raise ValueError(f"{path}: missing peak RSS")
    slowest = max(rows, key=lambda row: int(row["db_ns"]))
    profiles = records("passage_frozen_phases")
    if profiles and [int(row["ordinal"]) for row in profiles] != profiled_ids:
        raise ValueError(f"{path}: phase profiles differ from profiled queries")
    profiles_by_ordinal = {
        row["ordinal"]: json.loads(row["profile"]) for row in profiles
    }
    caller_timings = []
    for row in rows:
        profile = profiles_by_ordinal.get(row["ordinal"])
        if profile is not None:
            for name in ("metadata_ns", "artifact_ns", "projected_ns", "queue_ns"):
                if name in row:
                    profile[name] = int(row[name])
        caller_timings.append(
            dict(
                ordinal=int(row["ordinal"]),
                service_ns=int(row["db_ns"]),
                **(dict(queue_ns=int(row["queue_ns"])) if admission else {}),
                profile=profile,
            )
        )
    times = [(end - offset) / 1e9 for end, offset in zip(elapsed, offsets)]
    return (
        frozenset(row["ordinal"] for row in expected),
        times,
        dict(
            correct=width,
            failures=[],
            slowest_s=max(times),
            wave_s=wave_ns / 1e9,
            slowest_service_s=int(slowest["db_ns"]) / 1e9,
            slowest_service_ordinal=int(slowest["ordinal"]),
            slowest_service_profile=profiles_by_ordinal.get(slowest["ordinal"]),
            **(
                dict(
                    overlap=[int(r["overlap"]) for r in scoped],
                    ordered=[r["digest"] for r in scoped],
                    profiled_candidates=[int(r["candidates"]) for r in profiled],
                )
                if precision is not None
                else {}
            ),
            caller_timings=caller_timings,
            **(dict(admission=admission) if admission else {}),
            arrival_offsets_s=[offset / 1e9 for offset in offsets],
            completion_spread_s=(max(elapsed) - min(elapsed)) / 1e9,
            profiled_ordinals=profiled_ids,
            physical_reads=reads,
            physical_bytes=size,
            peak_rss_kib=peak,
            **(dict(projection_image=image) if image else {}),
            **(dict(resident_kib=resident) if resident else {}),
            primary_pages_evicted_by_fixture=primary_pages,
            alias_preparation=preparation if not warm else None,
            alias_redirects=redirects,
            db_open_before_wave=open_receipt if not warm else None,
            concurrent_recovery_io=recovery,
            max_dispatch_lateness_s=max_lateness,
        ),
    )


def ordered_posting_trial(
    path, plan, width, span, rounds=10, *, recovery_metered=True, sparse_cap=None
):
    """Verify a cold 4-bit posting trial with a separate sustained warm phase."""
    cold, warm = [
        db_wave(path, plan, width, warm=w, precision=4)[2] for w in (False, True)
    ]
    if cold["ordered"] != warm["ordered"] or cold["overlap"] != warm["overlap"]:
        raise ValueError("ordered results changed after warming")
    expected_io = {"reads": 0, "bytes": 0} if recovery_metered else None
    for wave in (cold, warm):
        if (
            wave.get("admission", {}).get("inflight") != width
            or wave["concurrent_recovery_io"] != expected_io
            or wave.get("projection_image") is not None
        ):
            raise ValueError("different admission, recovery or projection treatment")
    log = path.read_text()
    if cold["alias_preparation"] is not None or re.search(
        r"passage_(?:filter_cover|cover|projection_served) ", log
    ):
        raise ValueError("posting trial includes an unrelated cache treatment")
    builds = re.findall(r"passage_db_rebuild bits=4 rows=(\d+) ns=\d+$", log, re.M)
    if len(builds) != log.count("passage_db_rebuild ") or len(builds) > 1:
        raise ValueError("invalid posting rebuild receipt")
    if sparse_cap is None:
        traffic = posting_traffic(log, span)
    else:
        # Only the runner can attest the span when selection bypasses the
        # ordered path. Require its container configuration receipt.
        marker = f"passage_sparse_config mid_cap={sparse_cap} span={span}"
        if (
            type(sparse_cap) is not int
            or sparse_cap <= 0
            or span not in (262144, 1048576)
            or log.count("passage_sparse_config ") != 1
            or marker not in log.splitlines()
            or "passage_ordered_reads " in log
        ):
            raise ValueError("invalid sparse posting control")
        for wave in (cold, warm):
            for caller in wave["caller_timings"]:
                leaves = (caller["profile"] or {}).get("hbc_leaves_explored")
                if type(leaves) is not int or not 0 < leaves <= sparse_cap:
                    raise ValueError("missing or excessive sparse leaf count")
        traffic = dict(calls=0, bytes=0, span=span, sparse_cap=sparse_cap)
    warm_runs = re.findall(
        r"^passage_sustained width=(\d+) samples=(\d+) p50_ns=(\d+) "
        r"p95_ns=(\d+) p99_ns=(\d+) max_ns=(\d+) reads=0 bytes=0$",
        log,
        re.M,
    )
    if len(warm_runs) != 1 or log.count("passage_sustained ") != 1:
        raise ValueError("missing clean sustained warm phase")
    w, samples, median, p95, p99, worst = map(int, warm_runs[0])
    if w != width or samples != width * rounds or not 0 < median <= p95 <= p99 <= worst:
        raise ValueError("invalid sustained warm timings")
    return dict(
        cold=cold,
        warm=warm,
        posting=traffic,
        rebuilt_rows=int(builds[0]) if builds else None,
        warm_p95_ns=p95,
        recovery_metered=recovery_metered,
    )


def compare_posting_trials(
    paths, plan, width, oracle, *, recovery_metered=True, sparse_cap=None
):
    """Compare two span sizes in ABBA order against independent shortlist digests."""
    if len(paths) != 4 or len({p.resolve() for p in paths}) != 4:
        raise ValueError("four distinct posting receipts required")
    expected = [oracle.get(str(q["ordinal"])) for q in plan[:width]]
    trials = []
    for path, span in zip(paths, (262144, 1048576, 1048576, 262144)):
        trial = ordered_posting_trial(
            path,
            plan,
            width,
            span,
            recovery_metered=recovery_metered,
            sparse_cap=sparse_cap,
        )
        if trials and trial["rebuilt_rows"] != trials[0]["rebuilt_rows"]:
            raise ValueError("posting rebuild population changed")
        baseline = trials[0]["cold"] if trials else trial["cold"]
        for wave in (trial["cold"], trial["warm"]):
            if wave["ordered"] != expected:
                raise ValueError("posting ranking differs from scoped oracle")
            if any(
                wave[k] != baseline[k]
                for k in ("profiled_ordinals", "profiled_candidates", "overlap")
            ):
                raise ValueError("posting workload changed")
        if not trial["cold"]["primary_pages_evicted_by_fixture"]:
            raise ValueError("missing primary eviction")
        if trials and trial["posting"]["bytes"] != trials[0]["posting"]["bytes"]:
            raise ValueError("ordered posting byte count changed")
        trials.append(trial)
    improvements = {}
    for metric in ("wave_s", "slowest_s", "physical_reads"):
        a, b, c, d = [trial["cold"][metric] for trial in trials]
        improvements[metric] = max(b, c) < min(a, d)
    return {"trials": trials, "improvements": improvements}


def posting_traffic(log, span):
    """Logical ordered read calls are distinct from physical device operations."""
    if "passage_sparse_config " in log:
        raise ValueError("unexpected sparse posting control")
    if span not in (256 * 1024, 1024 * 1024):
        raise ValueError("invalid posting span")
    before, marker, after = log.partition("passage_page_io ")
    if not marker or "passage_ordered_reads " in after:
        raise ValueError("missing cold boundary or late ordered reads")
    samples = re.findall(
        r"^passage_ordered_reads calls=(\d+) bytes=(\d+) span=(\d+)$", before, re.M
    )
    if not samples or len(samples) != before.count("passage_ordered_reads "):
        raise ValueError("missing or malformed ordered reads")
    calls = size = 0
    for entry in samples:
        count, length, reported_span = map(int, entry)
        if reported_span != span or not count <= length <= count * span:
            raise ValueError("invalid ordered read treatment")
        calls += count
        size += length
    if not calls:
        raise ValueError("ordered path inactive")
    return dict(calls=calls, bytes=size, span=span)


def compare(
    control,
    candidate,
    oracle=None,
    width=8,
    *,
    check_warm=False,
    db_plan=None,
    control_tail_s=None,
):
    if db_plan is not None and oracle is not None:
        expected = {str(q["ordinal"]): q["expected_digest"] for q in db_plan}
        if (
            len(expected) != len(db_plan)
            or not expected
            or expected != oracle
            or any(
                not isinstance(v, str) or not re.fullmatch(r"[0-9a-f]{64}", v)
                for v in expected.values()
            )
        ):
            raise ValueError("frozen Zig plan differs from the scoped source oracle")

    def sample(path, warm=False):
        if db_plan is not None:
            return db_wave(path, db_plan, width, warm=warm)
        return wave(path, oracle, width, warm=warm)

    if check_warm and oracle is None and db_plan is None:
        raise ValueError("--check-warm requires --oracle")
    if min(len(control), len(candidate)) < 2:
        raise ValueError("need at least two independent cold starts per revision")
    canonical = None
    profile_mix = None
    fixture_evicts_primary = None
    schedule = None
    groups = []
    for paths in (control, candidate):
        timings = []
        waves = []
        warm_repeats = []
        for path in paths:
            ids, elapsed, metrics = sample(path)
            if canonical is None:
                canonical = ids
                fixture_evicts_primary = (
                    metrics.get("primary_pages_evicted_by_fixture") is not None
                )
                profile_mix = metrics.get("profiled_ordinals")
                schedule = metrics.get("arrival_offsets_s")
            elif ids != canonical:
                raise ValueError("cold waves used different frozen queries")
            if (
                metrics.get("primary_pages_evicted_by_fixture") is not None
            ) != fixture_evicts_primary:
                raise ValueError("cold waves used different primary eviction coverage")
            if metrics.get("profiled_ordinals") != profile_mix:
                raise ValueError("cold waves used different profile mixes")
            if metrics.get("arrival_offsets_s") != schedule:
                raise ValueError("cold waves used different arrival schedules")
            limit = metrics.get("admission", {}).get("inflight")
            if waves and waves[0].get("admission", {}).get("inflight") != limit:
                raise ValueError("different admission limits within a trial arm")
            if check_warm:
                warm_ids, _, repeat = sample(path, warm=True)
                if repeat.get("admission", {}).get("inflight") != limit:
                    raise ValueError(
                        "cold and warm waves used different admission limits"
                    )
                if repeat.get("profiled_ordinals") != profile_mix:
                    raise ValueError("cold and warm waves used different profile mixes")
                if warm_ids != ids:
                    raise ValueError(
                        "cold and warm waves used different frozen queries"
                    )
                if repeat.get("arrival_offsets_s") != schedule:
                    raise ValueError(
                        "cold and warm waves used different arrival schedules"
                    )
                warm_repeats.append(repeat)
            timings.extend(elapsed)
            waves.append(metrics)
        p95 = sorted(timings)[math.ceil(0.95 * len(timings)) - 1]
        group = dict(waves=waves, p95_s=p95)
        if check_warm:
            group["warm_repeats"] = warm_repeats
        groups.append(group)
    old, new = groups
    correct = all(w["correct"] == width for w in new["waves"])
    limits = (
        correct
        and new["p95_s"] <= 2
        and all(w["slowest_s"] <= 5 and w["wave_s"] <= 5 for w in new["waves"])
    )
    # Failed controls may terminate early. Compare durations only when every
    # control completed the same work, and report the individual repetitions.
    comparable = all(w["correct"] == width for w in old["waves"]) and correct
    improved = comparable and all(
        max(w[k] for w in new["waves"]) < min(w[k] for w in old["waves"])
        for k in ("slowest_s", "wave_s")
    )
    # Require a repeatable slow successful request on the predecessor when
    # claiming to reproduce a qualification latency tail.
    if control_tail_s is not None and not (
        math.isfinite(control_tail_s) and control_tail_s > 0
    ):
        raise ValueError("control tail threshold must be finite and positive")
    return dict(
        source_oracle_supplied=oracle is not None,
        control_tail_s=control_tail_s,
        control_tail_reproduced=(
            all(
                w["correct"] == width and w["slowest_service_s"] >= control_tail_s
                for w in old["waves"]
            )
            if control_tail_s is not None
            else None
        ),
        control=old,
        candidate=new,
        cold_latency_passed=limits,
        all_waves_correct=comparable,
        candidate_below_control_range=improved,
        candidate_reads_below_control_range=(
            comparable
            and max(w["physical_reads"] for w in new["waves"])
            < min(w["physical_reads"] for w in old["waves"])
            if db_plan is not None
            else None
        ),
        candidate_warm_latency_passed=(
            all(w["slowest_s"] <= 1 for w in new["warm_repeats"])
            if check_warm
            else None
        ),
        warm_repeats_correct=(
            all(w["correct"] == width for g in groups for w in g["warm_repeats"])
            if check_warm
            else None
        ),
    )


def opening_control_signature(wave, tail_s):
    """Check the profiled opening request that exposed the cold rerank tail."""
    caller = wave["caller_timings"][0]
    profile = caller["profile"] or {}
    metadata = profile.get("metadata_ns", 0) / 1e9
    artifacts = profile.get("artifact_ns", 0) / 1e9
    service = caller["service_ns"] / 1e9
    return dict(
        ordinal=caller["ordinal"],
        service_s=service,
        metadata_s=metadata,
        artifact_s=artifacts,
        physical_reads=wave["physical_reads"],
        matched=(
            caller["ordinal"] == 0
            and service >= tail_s
            and metadata >= 10
            and artifacts >= 4
            and wave["physical_reads"] > 0
        ),
    )


def check_opening_wave(plan, oracle, width):
    """Require the original public opening schedule for the eight-caller tail."""
    if width != 8 or oracle is None or plan is None:
        raise ValueError(
            "opening-tail check requires eight Zig callers and a source oracle"
        )
    opening = plan[:8]
    offsets = [q.get("arrival_offset_ns") for q in opening]
    if (
        [q["ordinal"] for q in opening] != list(range(8))
        or any(type(offset) is not int for offset in offsets)
        or offsets
        != [
            0,
            507116079,
            1077898026,
            1632941008,
            2248468876,
            2866024971,
            3379991055,
            4010811806,
        ]
    ):
        raise ValueError("expected frozen opening ordinals 0–7 and staggered arrivals")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("control", "candidate"):
        parser.add_argument("--" + name, nargs="+", type=Path, required=True)
    parser.add_argument(
        "--oracle", type=Path, help="source-derived ordinal to ordered digest map"
    )
    parser.add_argument(
        "--zig-plan",
        type=Path,
        help="frozen manifest used by the standalone Zig DB binary",
    )
    parser.add_argument(
        "--zig-input-receipt",
        type=Path,
        help="SHA-256 manifest receipt from the same Zig campaign",
    )
    parser.add_argument("--width", type=int, choices=(1, 8), default=8)
    parser.add_argument(
        "--check-warm",
        action="store_true",
        help="require a complete oracle-checked warm repeat for every cold wave",
    )
    parser.add_argument(
        "--require-control-tail-s",
        type=float,
        help="minimum duration inside a dispatched HTTP request or Zig DB search in each successful cold control",
    )
    parser.add_argument(
        "--qualification-opening",
        action="store_true",
        help="check the staggered eight-caller Zig opening with primary eviction, public profiling mix and a repeated 40 s control tail",
    )
    parser.add_argument(
        "--require-fewer-reads",
        action="store_true",
        help="require every candidate cold wave to issue fewer serving reads than the best control",
    )
    args = parser.parse_args()
    if args.require_fewer_reads and (not args.zig_plan or not args.oracle):
        parser.error("--require-fewer-reads requires --zig-plan and --oracle")
    if bool(args.zig_plan) != bool(args.zig_input_receipt):
        parser.error("--zig-plan and --zig-input-receipt must be supplied together")
    paths = [p.resolve() for p in args.control + args.candidate]
    if len(set(paths)) != len(paths):
        parser.error("a receipt may be counted only once")
    oracle = json.loads(args.oracle.read_text()) if args.oracle else None
    plan = (
        load_db_plan(args.zig_plan, args.zig_input_receipt) if args.zig_plan else None
    )
    if args.qualification_opening:
        check_opening_wave(plan, oracle, args.width)
        args.require_control_tail_s = max(40, args.require_control_tail_s or 0)
    result = compare(
        args.control,
        args.candidate,
        oracle,
        args.width,
        control_tail_s=args.require_control_tail_s,
        check_warm=args.check_warm or args.zig_plan is not None,
        db_plan=plan,
    )
    if args.qualification_opening:
        signatures = [
            opening_control_signature(wave, args.require_control_tail_s)
            for wave in result["control"]["waves"]
        ]
        result["opening_control_signatures"] = signatures
        result["opening_control_signature_reproduced"] = all(
            signature["matched"] for signature in signatures
        )
        result["opening_workload_matched"] = all(
            wave["primary_pages_evicted_by_fixture"]
            and wave["profiled_ordinals"] == [0]
            and wave["caller_timings"][0]["profile"] is not None
            for group in ("control", "candidate")
            for wave in result[group]["waves"]
        )
    print(json.dumps(result, indent=2))
    if (args.qualification_opening or args.require_fewer_reads) and not result[
        "candidate_reads_below_control_range"
    ]:
        raise SystemExit(1)
    if (
        result.get("opening_workload_matched") is False
        or result.get("opening_control_signature_reproduced") is False
    ):
        raise SystemExit(1)
    if not (result["cold_latency_passed"] and result["candidate_below_control_range"]):
        raise SystemExit(1)
    if (
        result["candidate_warm_latency_passed"] is False
        or result["warm_repeats_correct"] is False
        or result["control_tail_reproduced"] is False
    ):
        raise SystemExit(1)
