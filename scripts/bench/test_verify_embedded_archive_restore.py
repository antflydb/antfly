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

"""Offline receipt checks without a native library, database or archive."""

import copy
import hashlib
import json
import sys

import pytest

import embedded_archive_restore as bench
import verify_embedded_archive_restore as audit
from test_embedded_archive_restore import mixed_reader, profile


LIBRARY = "a" * 64
ARCHIVE = "b" * 64
PRIMARY_FIXTURE = hashlib.sha256(
    b'{"rows": 5, "value_bytes": 8, "without_text": true}'
).hexdigest()


def reports(*, indexed=False):
    info = {"rows": 5, "value_bytes": 8, "without_text": True}
    if indexed:
        info = {
            "rows": 33,
            "value_bytes": 8,
            "without_text": False,
            "graph": True,
            "vector_dimensions": 8,
            "index_searches": 8,
            "source_dense_recall": mixed_reader()["default_dense_recall"],
        }

    def reader():
        if indexed:
            return mixed_reader() | {"verified_table_rows": {"default": 33}}
        return {
            "integrity_verified": True,
            "verified_table_rows": {"default": 3, "named": 2},
            "segments": [0, 0],
            "peak_through_verification_bytes": 8,
            "peak_rss_bytes": 10,
        }

    common = info | {
        "archive_bytes": 200,
        "library_sha256": LIBRARY,
        "archive_sha256": ARCHIVE,
        "fixture_sha256": hashlib.sha256(json.dumps(info).encode()).hexdigest(),
    }
    source = common | {
        "export_seconds": 2.0,
        "archive_export_bytes_per_second": 100.0,
        "export_rows_per_second": info["rows"] / 2,
        "raw_value_export_bytes_per_second": info["rows"] * 4.0,
        "peak_rss_bytes": 33,
        "seed_input_ns": 1,
        "seed_batch_json_ns": 2,
        "seed_run_until_idle_ns": 3 if indexed else None,
    }
    phases = bench.parse_profile(profile())
    restore = (
        common
        | reader()
        | bench.profile_metrics(phases)
        | {
            "verified_source_sha256": ARCHIVE,
            "restore_phases": phases,
            "restore_seconds": 4.0,
            "create_seconds": 0.25,
            "import_seconds": 3.5,
            "close_seconds": 0.25,
            "restore_rows_per_second": info["rows"] / 4,
            "raw_value_restore_bytes_per_second": info["rows"] * 2.0,
            "archive_restore_bytes_per_second": 50.0,
            "peak_before_restore_bytes": 8,
            "peak_through_import_bytes": 11,
            "peak_rss_bytes": 12,
            "restore_new_peak_bytes": 4,
            "peak_through_verification_bytes": 20,
            "cold_peak_rss_bytes": 20 if indexed else 10,
            "cold_reopen": reader() | {"worker_retry_warnings": 2},
            "native_errors": [],
            "destination_denials": bench.DESTINATION_DENIALS.copy(),
            "worker_retry_warnings": 3,
            "restored_file_bytes": 8192,
            "restored_generation": [1, 2, 8192, 4, 5],
        }
    )
    if indexed:
        restore.update(bench.restore_trial_metrics(info, restore, cold_reopen=True))
    restore.update(
        bench.measurement_checks(
            restore,
            12,
            minimum=200,
            verification_limit=20,
            cold_limit=restore["cold_peak_rss_bytes"],
        )
    )
    return {"prepare": source, "restore": restore}


def save(directory, documents):
    args = {"library_sha256": LIBRARY}
    for name, document in documents.items():
        path = directory / f"{name}.json"
        raw = (
            document
            if isinstance(document, bytes)
            else (json.dumps(document, sort_keys=True) + "\n").encode()
        )
        path.write_bytes(raw)
        args[f"{name}_report"] = path
        args[f"{name}_sha256"] = hashlib.sha256(raw).hexdigest()
    return args


def test_audit_only_needs_reports_and_three_pins(tmp_path, monkeypatch, capsys):
    args = save(tmp_path, reports())
    command = ["verify_embedded_archive_restore.py"]
    for name, value in args.items():
        command.extend(["--" + name.replace("_", "-"), str(value)])
    monkeypatch.setattr(sys, "argv", command)
    monkeypatch.setitem(sys.modules, "antfly_embedded", None)
    audit.main()
    summary = json.loads(capsys.readouterr().out)
    assert summary["status"] == "consistent"
    assert summary["prepare_sha256"] == args["prepare_sha256"]
    assert summary["restore_sha256"] == args["restore_sha256"]
    assert summary["verified_table_rows"] == {"default": 3, "named": 2}
    assert summary["archive_sha256"] == ARCHIVE
    assert summary["restore_worker_retries"] == 1
    assert summary["cold_worker_retries"] == 2

    assert "review_checks" not in summary
    command.extend(
        [
            "--expected-fixture-sha256",
            PRIMARY_FIXTURE,
            "--min-archive-bytes",
            "200",
            "--max-export-rss-bytes",
            "33",
            "--max-peak-rss-bytes",
            "12",
            "--max-verification-rss-bytes",
            "20",
            "--max-cold-reopen-rss-bytes",
            "10",
        ]
    )
    audit.main()
    checks = json.loads(capsys.readouterr().out)["review_checks"]
    assert checks["archive_size_check"]["min_archive_bytes"] == 200
    assert checks["export_memory_check"] == {
        "limit_bytes": 33,
        "max_peak_rss_bytes": 33,
        "passed": True,
    }
    assert checks["memory_check"]["max_peak_rss_bytes"] == 12
    assert checks["verification_memory_check"]["max_peak_rss_bytes"] == 20
    assert checks["cold_reopen_memory_check"]["max_peak_rss_bytes"] == 10


def test_expected_fixture_rejects_a_different_valid_workload(
    tmp_path, monkeypatch, capsys
):
    pair = reports(indexed=True)
    args = save(tmp_path, pair)
    assert audit.verify(**args)["fixture_sha256"] != PRIMARY_FIXTURE
    command = [
        "verify_embedded_archive_restore.py",
        "--expected-fixture-sha256",
        PRIMARY_FIXTURE,
    ]
    for name, value in args.items():
        command.extend(["--" + name.replace("_", "-"), str(value)])
    monkeypatch.setattr(sys, "argv", command)
    with pytest.raises(SystemExit) as exc:
        audit.main()
    assert exc.value.code == 2
    captured = capsys.readouterr()
    assert not captured.out
    assert "differs from expected fixture digest" in captured.err

    # Even matching labels in two freshly pinned reports cannot substitute
    # for the workload reconstructed from the actual settings.
    for report in pair.values():
        report["fixture_sha256"] = PRIMARY_FIXTURE
    with pytest.raises(ValueError, match="inconsistent fixture digest"):
        audit.verify(**save(tmp_path, pair), expected_fixture_sha256=PRIMARY_FIXTURE)


@pytest.mark.parametrize(
    "pin", [False, "", "a" * 63, "A" * 64, "0" * 64, hashlib.sha256(b"").hexdigest()]
)
def test_expected_fixture_rejects_invalid_pins(tmp_path, pin):
    with pytest.raises(ValueError, match="invalid expected fixture digest"):
        audit.verify(**save(tmp_path, reports()), expected_fixture_sha256=pin)


@pytest.mark.parametrize(
    ("option", "value", "check"),
    [
        ("min_archive_bytes", 201, "archive_size_check"),
        ("max_export_rss_bytes", 32, "export_memory_check"),
        ("max_peak_rss_bytes", 11, "memory_check"),
        ("max_verification_rss_bytes", 19, "verification_memory_check"),
        ("max_cold_reopen_rss_bytes", 9, "cold_reopen_memory_check"),
    ],
)
def test_independent_limits_apply_to_samples_after_verifying_producer(
    tmp_path, option, value, check
):
    args = save(tmp_path, reports())
    with pytest.raises(ValueError, match=f"independent {check} failed"):
        audit.verify(**args, **{option: value})


@pytest.mark.parametrize("limit", [0, -1, True, 1.0, "1"])
def test_review_requires_positive_byte_counts(tmp_path, limit):
    with pytest.raises(ValueError, match="positive integer"):
        audit.verify(**save(tmp_path, reports()), min_archive_bytes=limit)
    with pytest.raises(ValueError, match="positive integer"):
        audit.verify(**save(tmp_path, reports()), max_export_rss_bytes=limit)


def test_isolated_export_limit_recomputed_even_without_an_independent_bound(tmp_path):
    pair = reports()
    source = pair["prepare"]
    source["export_memory_check"] = bench.export_memory_check(source, 33)
    assert audit.verify(**save(tmp_path, pair))["status"] == "consistent"
    source["peak_rss_bytes"] += 1
    with pytest.raises(ValueError, match="export_memory_check"):
        audit.verify(**save(tmp_path, pair))
    source["export_memory_check"] = bench.export_memory_check(source, 33)
    with pytest.raises(ValueError, match="failed export_memory_check"):
        audit.verify(**save(tmp_path, pair), max_export_rss_bytes=1000)


def test_strict_producer_failure_survives_looser_review(tmp_path):
    pair = reports()
    report = pair["restore"]
    report.update(bench.measurement_checks(report, 11))
    with pytest.raises(ValueError, match="failed memory_check"):
        audit.verify(**save(tmp_path, pair), max_peak_rss_bytes=1000)


def test_mixed_index_measurement_needs_both_readers(tmp_path):
    pair = reports(indexed=True)
    assert audit.verify(**save(tmp_path, pair))["verified_table_rows"] == {
        "default": 33
    }
    del pair["restore"]["cold_reopen"]["profiles_search"]["repeat_pass"]
    with pytest.raises(ValueError):
        audit.verify(**save(tmp_path, pair))


def test_indexed_cold_copy_needs_populated_segments_on_both_readers(tmp_path):
    pair = reports(indexed=True)
    for reader in (pair["restore"], pair["restore"]["cold_reopen"]):
        reader["segments"] = [0]
    with pytest.raises(ValueError, match="text segment"):
        audit.verify(**save(tmp_path, pair))


@pytest.mark.parametrize("cold", [False, True])
@pytest.mark.parametrize("phase", ["first_pass", "repeat_pass"])
@pytest.mark.parametrize(
    "field,value",
    [
        ("queries_per_second", 1),
        ("queries_per_second", True),
        ("first_query_ms", 10),
        ("p50_ms", 1.4),
        ("p99_ms", 1.1),
        ("p99_ms", None),
    ],
)
def test_reader_query_claims_must_match_their_own_batch(
    tmp_path, cold, phase, field, value
):
    pair = reports(indexed=True)
    reader = pair["restore"]["cold_reopen"] if cold else pair["restore"]
    reader["terms_search"][phase][field] = value
    with pytest.raises(ValueError, match="search"):
        audit.verify(**save(tmp_path, pair))


def test_zero_peak_growth_and_retries_are_valid(tmp_path):
    pair = reports()
    report = pair["restore"]
    report["worker_retry_warnings"] = report["cold_reopen"]["worker_retry_warnings"] = 0
    report["peak_before_restore_bytes"] = report["peak_through_import_bytes"] = 12
    report["restore_new_peak_bytes"] = 0
    for sample in report["restore_phases"]:
        sample["peak_rss_bytes"] = 12
    report.update(bench.profile_metrics(report["restore_phases"]))
    result = audit.verify(**save(tmp_path, pair))
    assert result["restore_worker_retries"] == result["cold_worker_retries"] == 0


def test_review_cannot_bound_merge_memory_without_completed_work(tmp_path):
    with pytest.raises(ValueError, match="merge"):
        audit.verify(**save(tmp_path, reports()), max_merge_task_bytes=1000)


def profiled_reports(*, indexed=True):
    pair = reports(indexed=indexed)
    counters = " ".join(f"{name}=5 {name}_peak=10" for name in bench.RESERVATIONS)
    trace = (
        profile()
        .replace("open_generation ", "open_generation low_memory=0 ")
        .replace("activate_image ", f"activate_image {counters} ")
        .replace(
            "runUntilIdle ",
            f"runUntilIdle {counters} completed_merges=1 failed_merges=0 pending_segments=0 "
            "skipped_stale_merges=1 deferred_for_pressure=2 merge_input_bytes=200 "
            "merge_output_bytes=180 merge_peak_task_alloc_bytes=9 ",
        )
    )
    pair["restore"]["restore_phases"] = bench.parse_profile(trace)
    return pair


def test_saved_profile_requires_import_peak_to_cover_native_publication(tmp_path):
    pair = profiled_reports()
    report = pair["restore"]
    phases = report["restore_phases"]
    phases[-1]["peak_rss_bytes"] = report["peak_through_import_bytes"]
    report.update(bench.profile_metrics(phases))
    result = audit.verify(**save(tmp_path, pair), require_native_resources=True)
    assert result["status"] == "consistent"

    # Keep the close peak, all derived profile metrics and both report
    # digests consistent so only the import boundary can reject this sample.
    phases[-1]["peak_rss_bytes"] += 1
    report.update(bench.profile_metrics(phases))
    with pytest.raises(ValueError, match="peak_through_import_bytes"):
        audit.verify(**save(tmp_path, pair), require_native_resources=True)


def test_current_native_resources_cover_each_open_and_all_manager_peaks(
    tmp_path, monkeypatch, capsys
):
    pair = profiled_reports()
    report = pair["restore"]
    phases = report["restore_phases"]
    phases[2]["low_memory"] = True
    phases[4]["reservations"]["reserved"]["peak_bytes"] = 23
    phases[6]["reservations"]["reserved"]["peak_bytes"] = 19
    # The maximum can be outside the required activation and drain samples.
    phases.insert(5, {**copy.deepcopy(phases[3]), "phase": "sync"})
    phases[5]["reservations"]["reserved"]["peak_bytes"] = 27
    report.update(bench.profile_metrics(phases))
    args = save(tmp_path, pair)
    assert "native_resources" not in audit.verify(**args)
    command = ["verify_embedded_archive_restore.py", "--require-native-resources"]
    for name, value in args.items():
        command.extend(["--" + name.replace("_", "-"), str(value)])
    monkeypatch.setattr(sys, "argv", command)
    audit.main()
    assert json.loads(capsys.readouterr().out)["native_resources"] == {
        "peak_reserved_bytes": 27,
        "drain_count": 2,
        "published_table_count": 1,
        "allocator_low_memory_by_open": [True, False],
    }


def test_current_profile_accepts_two_tables_without_merges_in_one_open(tmp_path):
    pair = profiled_reports(indexed=False)
    report = pair["restore"]
    phases = report["restore_phases"]
    del phases[5]  # one generation open, two activation and drain pairs
    for phase in phases:
        if phase["phase"] == "runUntilIdle":
            phase.update(
                dict.fromkeys(bench.MERGE_COUNTERS + bench.MERGE_SCHEDULING, 0)
            )
    report.update(bench.profile_metrics(phases))
    result = audit.verify(**save(tmp_path, pair), require_native_resources=True)
    assert result["native_resources"] == {
        "peak_reserved_bytes": 10,
        "drain_count": 2,
        "published_table_count": 2,
        "allocator_low_memory_by_open": [False],
    }


@pytest.mark.parametrize("cut", [3, 4])
def test_current_profile_allows_reopen_during_activation(tmp_path, cut):
    pair = profiled_reports()
    report = pair["restore"]
    phases = report["restore_phases"]
    del phases[cut:5]
    report.update(bench.profile_metrics(phases))
    result = audit.verify(**save(tmp_path, pair), require_native_resources=True)
    assert result["native_resources"]["drain_count"] == 1
    assert result["native_resources"]["allocator_low_memory_by_open"] == [False, False]


def test_current_profile_cannot_combine_drains_from_different_opens(tmp_path):
    # Two open attempts with a single drain each cannot qualify two tables.
    args = save(tmp_path, profiled_reports(indexed=False))
    assert audit.verify(**args)["status"] == "consistent"
    with pytest.raises(ValueError, match="incomplete table coverage"):
        audit.verify(**args, require_native_resources=True)


def test_current_profile_cannot_claim_extra_tables_within_one_open(tmp_path):
    pair = profiled_reports()
    report = pair["restore"]
    phases = report["restore_phases"]
    del phases[5]  # only one verified table, two activation and drain pairs
    report.update(bench.profile_metrics(phases))
    with pytest.raises(ValueError, match="unexpected table activation"):
        audit.verify(**save(tmp_path, pair), require_native_resources=True)


def test_current_profile_option_requires_a_boolean(tmp_path):
    with pytest.raises(ValueError, match="must be a boolean"):
        audit.verify(**save(tmp_path, reports()), require_native_resources=0)


@pytest.mark.parametrize(
    "index,fields,reason",
    [
        (2, ("low_memory",), "allocator mode"),
        (5, ("low_memory",), "allocator mode"),
        (3, ("reservations",), "reservations on activate_image"),
        (7, ("reservations",), "reservations on runUntilIdle"),
        (4, bench.MERGE_SCHEDULING, "drain counter"),
        (7, bench.MERGE_COUNTERS + bench.MERGE_SCHEDULING, "drain counter"),
    ],
)
def test_current_review_requires_optional_baseline_samples(
    tmp_path, index, fields, reason
):
    pair = profiled_reports()
    sample = pair["restore"]["restore_phases"][index]
    for field in fields:
        del sample[field]
    args = save(tmp_path, pair)
    assert audit.verify(**args)["status"] == "consistent"
    with pytest.raises(ValueError, match=reason):
        audit.verify(**args, require_native_resources=True)


@pytest.mark.parametrize("index", [4, 7])
@pytest.mark.parametrize(
    "field,reason",
    [("pending_segments", "pending segments"), ("failed_merges", "failed text merge")],
)
def test_current_profile_rejects_unfinished_work_on_any_drain(
    tmp_path, index, field, reason
):
    pair = profiled_reports()
    pair["restore"]["restore_phases"][index][field] = 1
    with pytest.raises(ValueError, match=reason):
        audit.verify(**save(tmp_path, pair), require_native_resources=True)


def test_current_profile_requires_activation_before_its_drain(tmp_path):
    pair = profiled_reports()
    report = pair["restore"]
    phases = report["restore_phases"]
    phases[6], phases[7] = phases[7], phases[6]
    report.update(bench.profile_metrics(phases))
    with pytest.raises(ValueError, match="activation before drain"):
        audit.verify(**save(tmp_path, pair), require_native_resources=True)


def test_optional_merge_limit_recomputed_from_samples(tmp_path):
    pair = profiled_reports()
    report = pair["restore"]
    args = save(tmp_path, pair)
    result = audit.verify(**args, max_merge_task_bytes=9)
    merge = result["review_checks"]["merge_memory_check"]
    assert merge == {"limit_bytes": 9, "max_peak_task_alloc_bytes": 9, "passed": True}
    with pytest.raises(ValueError, match="independent merge_memory_check failed"):
        audit.verify(**args, max_merge_task_bytes=8)
    report.update(bench.measurement_checks(report, None, merge_limit=9))
    assert audit.verify(**save(tmp_path, pair))["status"] == "consistent"
    report["merge_memory_check"]["limit_bytes"] = 8
    with pytest.raises(ValueError, match="merge_memory_check"):
        audit.verify(**save(tmp_path, pair))


@pytest.mark.parametrize(
    "phase,key,value,reason",
    [
        (2, "low_memory", 0, "allocator mode"),
        (1, "low_memory", False, "allocator mode"),
        (3, "reservations", None, "reservation counter"),
        (3, "reservations.reserved.used_bytes", 11, "reservation counter"),
        (
            3,
            "reservations.dense_apply_working_set.peak_bytes",
            10.0,
            "reservation counter",
        ),
        (3, "reservations.text_merge_buffers.used_bytes", -1, "reservation counter"),
        (4, "pending_segments", False, "merge counter"),
        (4, "merge_peak_task_alloc_bytes", -1, "merge counter"),
        (4, "merge_input_bytes", "1", "merge counter"),
        (7, "completed_merges", 1.0, "merge counter"),
    ],
)
def test_saved_native_resources_match_live_types_and_bounds_without_merge_limit(
    tmp_path, phase, key, value, reason
):
    pair = profiled_reports()
    sample = pair["restore"]["restore_phases"][phase]
    *parts, field = key.split(".")
    for part in parts:
        sample = sample[part]
    sample[field] = value
    with pytest.raises(ValueError, match=reason):
        audit.verify(**save(tmp_path, pair))


def test_saved_profile_rejects_partial_resources_and_merges_outside_drain(tmp_path):
    pair = profiled_reports()
    phases = pair["restore"]["restore_phases"]
    for row, key in (
        (phases[3]["reservations"], "lite_native_link_cache"),
        (phases[3]["reservations"]["reserved"], "peak_bytes"),
        (phases[4], "merge_output_bytes"),
        (phases[7], "skipped_stale_merges"),
    ):
        saved = row.pop(key)
        with pytest.raises(ValueError, match="reservation counter|merge counter"):
            audit.verify(**save(tmp_path, pair))
        row[key] = saved
    phases[3].update({key: phases[4][key] for key in bench.MERGE_COUNTERS})
    with pytest.raises(ValueError, match="merge counter"):
        audit.verify(**save(tmp_path, pair))


@pytest.mark.parametrize("name", ["prepare", "restore", "library"])
def test_requires_external_pins(tmp_path, name):
    args = save(tmp_path, reports())
    if name == "library":
        args["library_sha256"] = "c" * 64
    else:
        path = args[f"{name}_report"]
        path.write_bytes(path.read_bytes() + b"\n")
    with pytest.raises(ValueError):
        audit.verify(**args)


@pytest.mark.parametrize(
    "raw", [b'"rows":5,"rows":5', b'"x":NaN', b'"x":Infinity', b'"x":1e999']
)
def test_strict_json_even_in_extensions(tmp_path, raw):
    pair = reports()
    pair["restore"] = (
        b'{"extra":{' + raw + b"}," + json.dumps(pair["restore"]).encode()[1:]
    )
    with pytest.raises(ValueError):
        audit.verify(**save(tmp_path, pair))


@pytest.mark.parametrize(
    "field,value",
    [
        ("prepare.library_sha256", "c" * 64),
        ("restore.library_sha256", "c" * 64),
        ("prepare.archive_sha256", "c" * 64),
        ("restore.archive_sha256", "c" * 64),
        ("restore.verified_source_sha256", None),
        ("restore.verified_source_sha256", "c" * 64),
        ("prepare.fixture_sha256", "c" * 64),
        ("restore.fixture_sha256", "c" * 64),
        ("prepare.archive_bytes", 201),
        ("restore.archive_bytes", 200.0),
        ("restore.value_bytes", 9),
        ("prepare.rows", 5.0),
        ("restore.rows", 4),
        ("prepare.peak_rss_bytes", 0),
        ("prepare.seed_input_ns", True),
        ("prepare.seed_run_until_idle_ns", 2),
        ("prepare.export_seconds", 0.0),
        ("prepare.export_rows_per_second", 1.0),
        ("prepare.raw_value_export_bytes_per_second", 1.0),
        ("prepare.archive_export_bytes_per_second", 1.0),
        ("restore.restore_seconds", 4.1),
        ("restore.close_seconds", 0.5),
        ("restore.import_seconds", False),
        ("restore.restored_generation", [1, 2, 42, 4, 5]),
        ("restore.segments", [1, 0]),
        ("restore.cold_reopen.segments", [0, False]),
        ("restore.restore_rows_per_second", 1.0),
        ("restore.raw_value_restore_bytes_per_second", 1.0),
        ("restore.archive_restore_bytes_per_second", 1.0),
        ("restore.worker_retry_warnings", 1),
        ("restore.cold_reopen.worker_retry_warnings", -1),
        ("restore.cold_reopen.worker_retry_warnings", True),
        ("restore.verified_table_rows.default", 2),
        ("restore.cold_reopen.verified_table_rows.named", 2.0),
        ("restore.cold_reopen.integrity_verified", 1),
        ("restore.destination_denials.archive_key", "unexpected"),
        ("restore.native_errors", [{"after_phase": "stage_primary"}]),
        ("restore.restore_phases", []),
        ("restore.stage_primary_ns", 7),
        ("restore.restore_new_peak_bytes", 12),
        ("restore.peak_through_import_bytes", 13),
        ("restore.cold_peak_rss_bytes", 8),
        ("restore.cold_reopen.peak_through_verification_bytes", 11),
        ("restore.memory_check.limit_bytes", 11),
        ("restore.memory_check.max_peak_rss_bytes", 12.0),
        ("restore.verification_memory_check.limit_bytes", 19),
        ("restore.cold_reopen_memory_check.limit_bytes", 9),
        ("restore.archive_size_check.minimum_bytes", 201),
        ("restore.archive_size_check.passed", False),
        ("restore.merge_memory_check", {"passed": True, "limit_bytes": 50}),
        ("prepare.status", "failed"),
        ("restore.cold_reopen.failed", True),
    ],
)
def test_rejects_inconsistent_repinned_measurements(tmp_path, field, value):
    pair = reports()
    row = pair
    *parents, key = field.split(".")
    for name in parents:
        row = row[name]
    row[key] = value
    with pytest.raises(ValueError):
        audit.verify(**save(tmp_path, pair))


@pytest.mark.parametrize(
    "field",
    [
        "verified_source_sha256",
        "worker_retry_warnings",
        "memory_check",
        "verification_memory_check",
        "cold_reopen_memory_check",
        "archive_size_check",
        "cold_reopen",
        "destination_denials",
        "restore_rows_per_second",
        "native_errors",
        "restore_phases",
    ],
)
def test_cannot_omit_required_evidence(tmp_path, field):
    pair = reports()
    del pair["restore"][field]
    with pytest.raises(ValueError):
        audit.verify(**save(tmp_path, pair))


def test_matching_digests_must_also_identify_the_actual_workload(tmp_path):
    pair = reports()
    for report in pair.values():
        report["fixture_sha256"] = "c" * 64
    with pytest.raises(ValueError, match="fixture digest"):
        audit.verify(**save(tmp_path, pair))


def test_claimed_graph_cannot_skip_both_readers_searches(tmp_path):
    pair = reports()
    info = {"rows": 5, "value_bytes": 8, "without_text": True, "graph": True}
    pair["prepare"]["seed_run_until_idle_ns"] = 1
    for report in pair.values():
        report["graph"] = True
        report["fixture_sha256"] = hashlib.sha256(json.dumps(info).encode()).hexdigest()
    with pytest.raises(ValueError, match="requires --index-searches"):
        audit.verify(**save(tmp_path, pair))


@pytest.mark.parametrize(
    "field,value",
    [
        ("failed_merges", 1),
        ("ns", False),
        ("peak_rss_bytes", 8),
    ],
)
def test_cannot_hide_failed_or_invalid_native_samples(tmp_path, field, value):
    pair = reports()
    pair["restore"]["restore_phases"][4][field] = value
    with pytest.raises(ValueError):
        audit.verify(**save(tmp_path, pair))


def test_rechecks_report_files_after_measurement_checks(tmp_path, monkeypatch):
    args = save(tmp_path, reports())
    check = audit._measurements

    def replace(*inputs):
        result = check(*inputs)
        args["prepare_report"].write_bytes(b"{}\n")
        return result

    monkeypatch.setattr(audit, "_measurements", replace)
    with pytest.raises(ValueError, match="changed"):
        audit.verify(**args)
