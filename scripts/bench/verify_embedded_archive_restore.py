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

"""Recheck independently pinned encrypted-source and profiled cold restore JSON.

The producer must use --source-sha256, --min-archive-bytes and the three
restore RSS limits. The isolated export can also use --max-export-rss-bytes.
Recompute the recorded checks and apply any independently supplied review
limits without loading an SDK, key or archive.
Use --expected-fixture-sha256 to require an independently chosen workload.
Use --require-native-resources to require current per-table activation and
drain evidence, including the allocator mode observed at each generation open.
"""

import argparse
import hashlib
import json
import math
from pathlib import Path

import embedded_archive_restore as bench
from recovery.authority import PinnedInventory
from recovery.evidence import canonical_json_sha256, unique_fields
from recovery.generations import current_generations
from recovery.key_dependency import valid_nonempty_pin


def _number(value):
    value = float(value)
    if not math.isfinite(value):
        raise ValueError("nonfinite report measurement")
    return value


def _decode(raw):
    report = json.loads(
        raw,
        object_pairs_hook=unique_fields,
        parse_float=_number,
        parse_constant=_number,
    )
    if type(report) is not dict:
        raise ValueError("expected a single benchmark report")
    return report


def _counter(report, key, minimum=0):
    value = report.get(key)
    if type(value) is not int or value < minimum:
        raise ValueError(f"invalid {key} measurement")
    return value


def _match(report, expected):
    # Do not let True or 1.0 stand in for a measured integer in nested receipts.
    for name, value in expected.items():
        if name not in report or canonical_json_sha256(
            report[name]
        ) != canonical_json_sha256(value):
            raise ValueError(f"inconsistent or missing {name}")


def _workload(source, restored):
    # Reconstruct the exact fixture.json written by prepare, independently
    # of the order in which the report fields were saved.
    flags = ("term_only", "graph", "primary_dense", "primary_sparse")
    fields = (
        "rows",
        "value_bytes",
        "without_text",
        *flags,
        "vector_dimensions",
        "index_searches",
        "source_dense_recall",
    )
    info = {key: source[key] for key in fields if key in source}
    for key in ("rows", "value_bytes", "index_searches", "vector_dimensions"):
        if key in info:
            _counter(info, key, 1)
    if type(info.get("without_text")) is not bool or any(
        info[key] is not True for key in flags if key in info
    ):
        raise ValueError("invalid workload flags")
    bench.validate_preparation(info)
    dense_graph = bool(info.get("graph") and info.get("vector_dimensions"))
    if ("source_dense_recall" in info) != dense_graph:
        raise ValueError("inconsistent source recall evidence")
    if "source_dense_recall" in info:
        recall = info["source_dense_recall"]
        info["source_dense_recall"] = {
            key: recall[key] for key in ("probes", "self_hits", "miss_examples")
        }
        _match(source, {"source_dense_recall": info["source_dense_recall"]})
    digest = hashlib.sha256(json.dumps(info).encode()).hexdigest()
    if (
        source.get("fixture_sha256") != digest
        or restored.get("fixture_sha256") != digest
    ):
        raise ValueError("inconsistent fixture digest")
    restored_info = {key: restored[key] for key in fields if key in restored}
    if canonical_json_sha256(restored_info) != canonical_json_sha256(info):
        raise ValueError("unexpected restore workload")
    return info


def _profile(report):
    phases = report.get("restore_phases")
    if not isinstance(phases, list) or report.get("native_errors") != []:
        raise ValueError("missing or failed native restore profile")
    bench.validate_profile(
        phases, initial_peak=_counter(report, "peak_before_restore_bytes", 1)
    )
    if any(phase.get("failed_merges") for phase in phases):
        raise ValueError("failed text merge")
    _match(report, bench.profile_metrics(phases))


def _native_resources(report):
    """Require complete current samples after shared profile and row validation."""
    tables = len(report["verified_table_rows"])
    modes = []
    peak = drains = completed = 0
    active = False
    for event in report["restore_phases"]:
        phase = event["phase"]
        # A manager can span several phases. Report its highest observation
        # across all attempts without adding up peaks from different times.
        if "reservations" in event:
            peak = max(peak, event["reservations"]["reserved"]["peak_bytes"])
        if phase == "open_generation":
            if "low_memory" not in event:
                raise ValueError("missing allocator mode on open_generation")
            modes.append(event["low_memory"])
            # A page overflow can reopen the staged generation partway
            # through activation. Earlier drains cannot qualify the retry.
            completed = 0
            active = False
        elif phase in ("activate_image", "runUntilIdle"):
            if "reservations" not in event:
                raise ValueError(f"missing native reservations on {phase}")
            if phase == "activate_image":
                if not modes or active or completed >= tables:
                    raise ValueError("unexpected table activation in restore profile")
                active = True
                continue
            if not active:
                raise ValueError("missing table activation before drain")
            for key in bench.MERGE_COUNTERS + bench.MERGE_SCHEDULING:
                if key not in event:
                    raise ValueError(f"missing native drain counter {key}")
            if event["pending_segments"]:
                raise ValueError("pending segments after native drain")
            active = False
            completed += 1
            drains += 1
    # The native trace has no table IDs. The final open must contain one
    # ordered activation and drain pair for each independently verified table.
    if active or completed != tables:
        raise ValueError("incomplete table coverage in published generation")
    return {
        "peak_reserved_bytes": peak,
        "drain_count": drains,
        "published_table_count": completed,
        "allocator_low_memory_by_open": modes,
    }


def _limits(source, report):
    # Use the benchmark's candidate checks with the limits in the pinned report.
    def bound(document, name, key="limit_bytes"):
        row = document.get(name)
        if not isinstance(row, dict) or row.get("passed") is not True:
            raise ValueError(f"missing or failed {name}")
        return _counter(row, key, 1)

    if "export_memory_check" in source:
        limit = bound(source, "export_memory_check")
        _match(
            source, {"export_memory_check": bench.export_memory_check(source, limit)}
        )
    checks = bench.measurement_checks(
        report,
        bound(report, "memory_check"),
        minimum=bound(report, "archive_size_check", "minimum_bytes"),
        verification_limit=bound(report, "verification_memory_check"),
        cold_limit=bound(report, "cold_reopen_memory_check"),
        merge_limit=bound(report, "merge_memory_check")
        if "merge_memory_check" in report
        else None,
    )
    _match(report, checks)


def _cold_copy(info, report, cold):
    generation = report["restored_generation"]
    if (
        not isinstance(generation, list)
        or len(generation) != 5
        or any(type(v) is not int for v in generation)
        or generation[2] != _counter(report, "restored_file_bytes", 1)
    ):
        raise ValueError("invalid cold copy generation")
    segments = report["segments"]
    if (
        not isinstance(segments, list)
        or len(segments) != len(report["verified_table_rows"])
        or any(type(n) is not int or n < 0 for n in segments)
        or (info["without_text"] and any(segments))
        or (
            not info["without_text"]
            and any(
                keys and not count
                for keys, count in zip(
                    bench.fixture_table_keys(info).values(), segments, strict=True
                )
            )
        )
    ):
        raise ValueError("invalid restored text segment inventory")
    _match(cold, {"segments": segments})


def _measurements(source, report, library_sha256):
    cold = report.get("cold_reopen")
    if not isinstance(cold, dict):
        raise ValueError("missing cold reader")
    for row in (source, report, cold):
        if row.keys() & {"status", "error", "failed", "trials", "passed"} or row.get(
            "native_errors", []
        ):
            raise ValueError("unexpected or failed benchmark report")
    archive = source.get("archive_sha256")
    if not valid_nonempty_pin(archive) or not valid_nonempty_pin(library_sha256):
        raise ValueError("invalid archive or library digest")
    _match(source, {"library_sha256": library_sha256})
    _match(
        report,
        {
            "library_sha256": library_sha256,
            "archive_sha256": archive,
            "verified_source_sha256": archive,
        },
    )
    info = _workload(source, report)
    size = _counter(source, "archive_bytes", 1)
    _counter(source, "peak_rss_bytes", 1)
    _counter(source, "seed_input_ns")
    _counter(source, "seed_batch_json_ns")
    if info.get("vector_dimensions") or info.get("graph"):
        _counter(source, "seed_run_until_idle_ns")
    elif source["seed_run_until_idle_ns"] is not None:
        raise ValueError("unexpected seed drain")
    seconds = source.get("export_seconds")
    if type(seconds) not in (int, float) or seconds <= 0:
        raise ValueError("invalid export timing")
    _match(
        source,
        {
            **bench.input_rates(info, seconds, "export"),
            "archive_export_bytes_per_second": size / seconds,
        },
    )
    bench.check_restore_measurements(info, report, size, cold_reopen=True)
    _cold_copy(info, report, cold)
    _profile(report)
    _match(report, bench.restore_trial_metrics(info, report, cold_reopen=True))
    timing = [
        report[key] for key in ("create_seconds", "import_seconds", "close_seconds")
    ]
    if any(type(t) not in (float, int) or t < 0 for t in timing) or not math.isclose(
        math.fsum(timing), report["restore_seconds"]
    ):
        raise ValueError("inconsistent restore phase timing")
    _limits(source, report)
    cold_retries = _counter(cold, "worker_retry_warnings")
    retries = _counter(report, "worker_retry_warnings", cold_retries)
    return {
        "archive_sha256": archive,
        "fixture_sha256": source["fixture_sha256"],
        "library_sha256": library_sha256,
        "archive_bytes": size,
        "verified_table_rows": report["verified_table_rows"],
        "restore_worker_retries": retries - cold_retries,
        "cold_worker_retries": cold_retries,
    }


def _review_limits(source, report, **limits):
    """Independently assess the measured samples against the caller's limits."""
    for name, value in limits.items():
        if value is not None and (type(value) is not int or value <= 0):
            raise ValueError(f"expected a positive integer for {name}")
    export_limit = limits.pop("export_limit", None)
    checks = bench.measurement_checks(report, **limits)
    if export_limit is not None:
        checks["export_memory_check"] = bench.export_memory_check(source, export_limit)
    for name, result in checks.items():
        if not result["passed"]:
            raise ValueError(f"independent {name} failed: {result}")
    return checks


def verify(
    prepare_report,
    restore_report,
    *,
    prepare_sha256,
    restore_sha256,
    library_sha256,
    expected_fixture_sha256=None,
    min_archive_bytes=None,
    max_export_rss_bytes=None,
    max_peak_rss_bytes=None,
    max_verification_rss_bytes=None,
    max_cold_reopen_rss_bytes=None,
    max_merge_task_bytes=None,
    require_native_resources=False,
):
    if type(require_native_resources) is not bool:
        raise ValueError("require_native_resources must be a boolean")
    source = PinnedInventory.load(prepare_report, _decode)
    restored = PinnedInventory.load(restore_report, _decode)
    if source.sha256 != prepare_sha256 or restored.sha256 != restore_sha256:
        raise ValueError("benchmark report differs from approved digest")
    if expected_fixture_sha256 is not None:
        if not valid_nonempty_pin(expected_fixture_sha256):
            raise ValueError("invalid expected fixture digest")
        # Reject a different workload before evaluating its row inventory.
        # _workload still reconstructs fixture.json and checks both reports.
        if source.document.get("fixture_sha256") != expected_fixture_sha256:
            raise ValueError("benchmark workload differs from expected fixture digest")
    try:
        metrics = _measurements(source.document, restored.document, library_sha256)
        if require_native_resources:
            metrics["native_resources"] = _native_resources(restored.document)
        checks = _review_limits(
            source.document,
            restored.document,
            minimum=min_archive_bytes,
            export_limit=max_export_rss_bytes,
            limit=max_peak_rss_bytes,
            verification_limit=max_verification_rss_bytes,
            cold_limit=max_cold_reopen_rss_bytes,
            merge_limit=max_merge_task_bytes,
        )
        if checks:
            metrics["review_checks"] = checks
    except (TypeError, AttributeError, KeyError, OverflowError, IndexError) as exc:
        raise ValueError("malformed benchmark measurement") from exc
    if not current_generations((*source.pins, *restored.pins)):
        raise ValueError("benchmark report changed during verification")
    return {
        "status": "consistent",
        "prepare_sha256": source.sha256,
        "restore_sha256": restored.sha256,
        **metrics,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for phase in ("prepare", "restore"):
        parser.add_argument(f"--{phase}-report", type=Path, required=True)
        parser.add_argument(f"--{phase}-sha256", required=True)
    parser.add_argument("--library-sha256", required=True)
    parser.add_argument(
        "--expected-fixture-sha256",
        help="require the lowercase SHA-256 of the expected fixture.json workload",
    )
    review = parser.add_argument_group(
        "independent review limits", "Apply these in addition to the recorded checks."
    )
    review.add_argument(
        "--require-native-resources",
        action="store_true",
        help="require allocator and reservation samples and a drained activation per restored table",
    )
    for option in (
        "min-archive-bytes",
        "max-export-rss-bytes",
        "max-peak-rss-bytes",
        "max-verification-rss-bytes",
        "max-cold-reopen-rss-bytes",
        "max-merge-task-bytes",
    ):
        review.add_argument(f"--{option}", type=int)
    try:
        result = verify(**vars(parser.parse_args()))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
