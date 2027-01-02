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

import pytest

from embedded_archive_restore import DESTINATION_DENIALS, parse_profile


def profile(*, rss=4, peak=9):
    events = [
        ("prepare_generation", None),
        ("stage_primary", 4096),
        ("open_generation", None),
        ("activate_image", None),
        ("runUntilIdle", None),
        ("open_generation", None),
        ("activate_image", None),
        ("runUntilIdle", None),
        ("populate_generation", None),
        ("close_generation", 8192),
        ("publish_generation", None),
    ]
    return "\n".join(
        f"antfly_lite_restore phase={name} ns={n} rss_bytes={rss} peak_rss_bytes={peak} file_bytes={size or 'null'}"
        for n, (name, size) in enumerate(events)
    )


def test_profile_preserves_retries_and_forwards_unrelated_diagnostics(capsys):
    events = parse_profile("worker retry\n" + profile())
    assert capsys.readouterr().err == "worker retry\n"
    assert [event["ns"] for event in events if event["phase"] == "runUntilIdle"] == [
        4,
        7,
    ]
    assert events[1]["file_bytes"] == 4096
    assert events[-2]["file_bytes"] == 8192
    assert events[-1] == {
        "phase": "publish_generation",
        "ns": 10,
        "rss_bytes": 4,
        "peak_rss_bytes": 9,
    }


def test_profile_retains_initial_process_high_water_mark():
    assert parse_profile(profile(peak=9), initial_peak=9)
    with pytest.raises(ValueError, match="decreasing native restore RSS"):
        parse_profile(profile(peak=9), initial_peak=10)


@pytest.mark.parametrize("platform,maxrss", [("darwin", 16384), ("linux", 16)])
def test_worker_and_native_profile_compare_peak_rss_in_bytes(
    monkeypatch, platform, maxrss
):
    from types import SimpleNamespace
    import embedded_archive_restore as bench

    # Match processPeakResidentBytes in zig/lib/platform/src/process_memory.zig.
    def usage(who):
        assert who == bench.resource.RUSAGE_SELF
        return SimpleNamespace(ru_maxrss=maxrss)

    monkeypatch.setattr(bench, "sys", SimpleNamespace(platform=platform))
    monkeypatch.setattr(bench.resource, "getrusage", usage)
    assert bench.peak_rss_bytes() == 16384


@pytest.mark.parametrize(
    "stderr",
    [
        "",
        profile().rsplit("\n", 1)[0],
        profile().replace("runUntilIdle", "unknown"),
        profile().replace("file_bytes=4096", "file_bytes=null"),
        profile().replace("rss_bytes=4", "rss_bytes=-1"),
        profile(rss=0),
        profile(peak=0),
        profile().replace("peak_rss_bytes=9", "peak_rss_bytes=10", 1),
        profile().replace("peak_rss_bytes=9", "peak_rss_bytes=10 peak_rss_bytes=9", 1),
    ],
)
def test_profile_rejects_missing_or_invalid_evidence(stderr):
    with pytest.raises(ValueError):
        parse_profile(stderr)


def test_activation_memory_excludes_intervening_work_and_counts_each_peak_once():
    from embedded_archive_restore import activation_memory

    events = parse_profile(profile())
    for event, peak, rss in zip(
        events,
        (9, 10, 10, 30, 80, 80, 84, 90, 90, 90, 90),
        (4, 9, 7, 21, 66, 45, 40, 43, 42, 36, 33),
        strict=True,
    ):
        event.update(peak_rss_bytes=peak, rss_bytes=rss)
    assert activation_memory(events) == {
        "activation_new_peak_bytes": 24,
        "activation_rss_change_bytes": 9,
    }
    events[6]["peak_rss_bytes"] = 80
    assert activation_memory(events)["activation_new_peak_bytes"] == 20
    with pytest.raises(ValueError, match="before image activation"):
        activation_memory(events[3:])


def test_publication_profile_splits_file_handoff_and_activation(monkeypatch, tmp_path):
    import subprocess
    import embedded_archive_restore as bench

    handoff = "antfly_lite_restore phase=adopt_file ns=3 rss_bytes=5 peak_rss_bytes=9 file_bytes=null"
    before, last = profile().rsplit("\n", 1)
    published = last.replace("rss_bytes=4", "rss_bytes=13").replace(
        "peak_rss_bytes=9", "peak_rss_bytes=14"
    )
    for phases, elapsed in [
        ([before, published], 10),
        ([before, handoff, published], 13),
    ]:
        trace = "\n".join(phases)
        monkeypatch.setattr(
            subprocess,
            "run",
            lambda *args, **kw: subprocess.CompletedProcess([], 0, "{}", trace),
        )
        result = bench.profiled_restore(tmp_path)
        assert result["worker_retry_warnings"] == 0
        assert result["publication_ns"] == elapsed
        assert result["publication_rss_change_bytes"] == 9
        assert result["publication_new_peak_bytes"] == 5
    for invalid in [
        [handoff, before, published],
        [before, handoff, handoff, published],
        [before, handoff],
    ]:
        with pytest.raises(ValueError):
            parse_profile("\n".join(invalid))


def test_merge_samples_are_complete_and_scoped_to_each_idle_drain():
    sample = (
        "completed_merges=3 failed_merges=0 merge_input_bytes=4500 "
        "merge_output_bytes=4000 merge_peak_task_alloc_bytes=1234"
    )
    trace = profile().replace("runUntilIdle ns=4", f"runUntilIdle ns=4 {sample}")
    first, second = [e for e in parse_profile(trace) if e["phase"] == "runUntilIdle"]
    assert first["completed_merges"] == 3
    assert first["merge_peak_task_alloc_bytes"] == 1234
    assert "completed_merges" not in second
    scheduling = "skipped_stale_merges=1 deferred_for_pressure=2 pending_segments=4"
    current = trace.replace(sample, f"{sample} {scheduling}")
    event = next(e for e in parse_profile(current) if e["phase"] == "runUntilIdle")
    assert event["skipped_stale_merges"] == 1
    assert event["deferred_for_pressure"] == 2
    assert event["pending_segments"] == 4
    with pytest.raises(ValueError, match="merge counter"):
        parse_profile(current.replace("pending_segments=4", ""))
    for invalid in ("", "failed_merges=-1"):
        with pytest.raises(ValueError, match="merge counter"):
            parse_profile(trace.replace("failed_merges=0", invalid))
    with pytest.raises(ValueError, match="merge counter"):
        parse_profile(trace.replace("runUntilIdle ns=4", "activate_image ns=4"))


def test_compare_alternates_fresh_processes_and_rejects_fixture_drift(
    tmp_path, monkeypatch
):
    import hashlib
    import json
    import subprocess
    from embedded_archive_restore import compare

    baseline, candidate = tmp_path / "baseline", tmp_path / "candidate"
    baseline.write_bytes(b"old")
    candidate.write_bytes(b"new")
    for name in ("backup.afe", "archive-key.json", "restore-key.json"):
        (tmp_path / name).write_text("test")
    info = {"rows": 8, "value_bytes": 4096, "without_text": True}
    fixture = tmp_path / "fixture.json"
    fixture.write_text(json.dumps(info))

    order = []
    observed = []
    pins = []
    emit_mode = False

    def run(command, *, env, **kwargs):
        diagnostics = profile(rss=1, peak=1)
        if emit_mode:
            mode = env["ANTFLY_LITE_RESTORE_LOW_MEMORY"]
            observed.append(mode)
            diagnostics = diagnostics.replace(
                "open_generation ", f"open_generation low_memory={mode} "
            )
        pins.append(
            command[command.index("--source-sha256") + 1]
            if "--source-sha256" in command
            else None
        )
        order.append(env["ANTFLY_LIBRARY"])
        assert env["ANTFLY_LITE_RESTORE_PROFILE"] == "1"
        if len(order) > 4:
            (tmp_path / "backup.afe").write_bytes(b"changed")
        return subprocess.CompletedProcess(
            command,
            0,
            json.dumps(
                dict.fromkeys(
                    (
                        "restore_seconds",
                        "restore_cpu_seconds",
                        "restore_user_seconds",
                        "restore_system_seconds",
                        "restore_minor_faults",
                        "restore_major_faults",
                        "peak_through_import_bytes",
                        "peak_through_verification_bytes",
                        "peak_rss_bytes",
                        "restored_file_bytes",
                    ),
                    len(order),
                )
                | info
                | {
                    "verified_source_sha256": pins[-1],
                    "destination_denials": DESTINATION_DENIALS,
                    "verified_table_rows": {"default": 4, "named": 4},
                    "peak_before_restore_bytes": 1,
                    "restore_new_peak_bytes": len(order) - 1,
                    "archive_bytes": 4,
                    "archive_restore_bytes_per_second": 4 / len(order),
                    "integrity_verified": True,
                }
            ),
            diagnostics,
        )

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(ValueError, match="same library"):
        compare(tmp_path, baseline, candidate, 1, low_memory_candidate=True)
    with pytest.raises(ValueError, match="mode missing"):
        compare(tmp_path, baseline, baseline, 1, low_memory_candidate=True)
    order.clear()
    emit_mode = True
    compare(tmp_path, baseline, baseline, 2, low_memory_candidate=True)
    assert observed == ["0", "1", "1", "0"]

    trusted = hashlib.sha256(b"test").hexdigest()
    order.clear()
    pins.clear()
    observed.clear()
    with pytest.raises(ValueError, match="trusted archive digest"):
        compare(
            tmp_path,
            baseline,
            baseline,
            1,
            low_memory_candidate=True,
            source_sha256="0" * 64,
        )
    with pytest.raises(ValueError, match="both imports pinned"):
        compare(
            tmp_path,
            baseline,
            baseline,
            1,
            pinned_candidate=True,
            source_sha256=trusted,
        )
    assert not order
    result = compare(
        tmp_path,
        baseline,
        baseline,
        2,
        low_memory_candidate=True,
        source_sha256=trusted,
    )
    assert observed == ["0", "1", "1", "0"]
    assert result["trusted_source_sha256"] == trusted
    assert pins == [trusted] * 4
    emit_mode = False
    order.clear()
    with pytest.raises(ValueError, match="distinct"):
        compare(tmp_path, baseline, baseline, 1)
    with pytest.raises(ValueError, match="same library path"):
        compare(tmp_path, baseline, candidate, 1, same_build_control=True)
    with pytest.raises(ValueError, match="identical allocator"):
        compare(
            tmp_path,
            baseline,
            baseline,
            1,
            same_build_control=True,
            low_memory_candidate=True,
        )
    with pytest.raises(ValueError, match="same library"):
        compare(tmp_path, baseline, candidate, 1, pinned_candidate=True)
    with pytest.raises(ValueError, match="identical allocator"):
        compare(
            tmp_path,
            baseline,
            baseline,
            1,
            pinned_candidate=True,
            low_memory_candidate=True,
        )
    pins.clear()
    pinned = compare(tmp_path, baseline, baseline, 2, pinned_candidate=True)
    assert pinned["comparison"] == "source_pin"
    assert pins == [None, pinned["archive_sha256"], pinned["archive_sha256"], None]
    order.clear()
    control = compare(tmp_path, baseline, baseline, 2, same_build_control=True)
    assert control["comparison"] == "control"
    assert order == [str(baseline.resolve())] * 4
    order.clear()
    result = compare(tmp_path, baseline, candidate, 2)
    assert result["comparison"] == "build"
    assert order == [
        str(p.resolve()) for p in (baseline, candidate, candidate, baseline)
    ]
    assert result["median"]["baseline"]["peak_rss_bytes"] == 2.5
    assert result["median"]["baseline"]["restore_new_peak_bytes"] == 1.5
    assert result["trials"]["baseline"][0]["restore_new_peak_bytes"] == 0
    assert result["fixture_sha256"] == hashlib.sha256(fixture.read_bytes()).hexdigest()
    assert result["archive_bytes"] == 4
    assert result["rows"] == 8 and result["raw_value_bytes_per_row"] == 4096
    assert result["payload_encoding"] == "hex"
    # Rates are medians of trial rates, not reciprocals of median times.
    baseline_rates = result["median"]["baseline"]
    assert baseline_rates["archive_restore_bytes_per_second"] == 2.5
    assert baseline_rates["restore_rows_per_second"] == 5
    assert baseline_rates["raw_value_restore_bytes_per_second"] == 5 * 4096
    assert result["max_peak_rss_bytes"] == {
        "baseline": {
            "through_import": 4,
            "through_close": 4,
            "through_verification": 4,
        },
        "candidate": {
            "through_import": 3,
            "through_close": 3,
            "through_verification": 3,
        },
    }
    for metrics in result["median"].values():
        assert metrics["restore_minor_faults"] == 2.5
        assert metrics["restore_major_faults"] == 2.5
        assert metrics["stage_primary_ns"] == 1
        assert metrics["populate_generation_ns"] == 8
        assert metrics["activate_image_ns"] == 3 + 6
        assert metrics["activation_new_peak_bytes"] == 0
        assert metrics["activation_rss_change_bytes"] == 0
        assert metrics["drain_ns"] == 4 + 7
        assert metrics["dense_rebuild_ns"] == metrics["sparse_rebuild_ns"] == 0
        assert metrics["peak_through_primary_bytes"] == 1
        assert metrics["staged_primary_file_bytes"] == 4096
    assert result["run_order"] == ["baseline", "candidate", "candidate", "baseline"]
    order.clear()
    reverse = compare(tmp_path, baseline, candidate, 2, candidate_first=True)
    assert reverse["run_order"] == ["candidate", "baseline", "baseline", "candidate"]
    assert order == [
        str(p.resolve()) for p in (candidate, baseline, baseline, candidate)
    ]
    assert reverse["trials"]["candidate"][0]["peak_rss_bytes"] == 1
    assert reverse["trials"]["candidate"][1]["peak_rss_bytes"] == 4
    with pytest.raises(ValueError, match="fixture changed"):
        compare(tmp_path, baseline, candidate, 1)


@pytest.mark.parametrize(
    "size,indexed,count",
    [
        (2048, True, 64),
        (2048, False, 32),
        (1 << 20, True, 2),
        (1 << 20, False, 2),
        (8 << 20, True, 1),
    ],
)
def test_seed_batches_bound_encoded_payload(size, indexed, count):
    from embedded_archive_restore import seed_table

    batches = []

    class Table:
        def batch_json(self, body):
            batches.append(list(body["inserts"]))

    entries = [(str(i), {}) for i in range(count + 1)]
    seed_table(Table(), entries, size, indexed=indexed)
    assert batches == [[str(i) for i in range(count)], [str(count)]]


def mock_export(tmp_path, monkeypatch, drift=None):
    import sys
    from contextlib import nullcontext
    from types import SimpleNamespace
    import embedded_archive_restore as bench

    library, other = tmp_path / "library", tmp_path / "other"
    library.write_bytes(b"library")
    other.write_bytes(b"other")
    loaded = SimpleNamespace(_name=other if drift == "writer" else library)
    clock = 0

    def tick(delta):
        nonlocal clock
        clock += delta

    def backup(archive, *, keyring):
        tick(2_000_000_000)
        archive.write_bytes(b"export")

    def create(source, **kw):
        source.write_bytes(b"fixture")
        return nullcontext(table)

    table = SimpleNamespace(
        add_index=lambda config: tick(800),
        create_table=lambda *a: tick(600),
        open_table=lambda name: nullcontext(table),
        batch_json=lambda request: tick(100),
        run_until_idle=lambda: tick(300),
        backup_to_file=backup,
    )
    sdk = SimpleNamespace(
        _ffi=SimpleNamespace(get_lib=lambda: loaded),
        create=create,
        open_readonly=lambda *a, **kw: nullcontext(table),
    )
    monkeypatch.setitem(sys.modules, "antfly_embedded", sdk)
    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded._library",
        SimpleNamespace(find_library=lambda: library),
    )
    monkeypatch.setattr(
        bench,
        "time",
        SimpleNamespace(monotonic_ns=lambda: clock, monotonic=lambda: clock / 1e9),
    )
    monkeypatch.setattr(bench, "verify_graph", lambda *a: tick(200))
    monkeypatch.setattr(bench, "document", lambda *a: tick(10))
    monkeypatch.setattr(
        bench,
        "indexed_rows",
        lambda n, *a, **kw: ((str(i), tick(10)) for i in range(n)),
    )

    def submit(fn, source, source_key, archive, archive_key, lib):
        if drift == "exporter":
            loaded._name = other
        report = fn(source, source_key, archive, archive_key, lib)
        paths = {
            "library": lib,
            "source": source,
            "source_key": source_key,
            "archive_key": archive_key,
        }
        if drift in paths:
            target = paths[drift]
            replacement = tmp_path / "replacement"
            replacement.write_bytes(target.read_bytes())
            replacement.replace(target)
        return SimpleNamespace(result=lambda: report)

    monkeypatch.setattr(
        bench,
        "ProcessPoolExecutor",
        lambda **kw: nullcontext(SimpleNamespace(submit=submit)),
    )
    monkeypatch.setattr(bench, "peak_rss_bytes", lambda: 33)


@pytest.mark.parametrize(
    "graph, drift",
    [
        (False, None),
        (True, None),
        (False, "writer"),
        (True, "exporter"),
        (False, "library"),
        (True, "source"),
        (False, "source_key"),
        (True, "archive_key"),
    ],
)
def test_export_identifies_its_writer_and_separates_seed_work(
    tmp_path, monkeypatch, capsys, graph, drift
):
    import hashlib
    import json
    import embedded_archive_restore as bench

    mock_export(tmp_path, monkeypatch, drift)
    root = tmp_path / "prepare"
    args = dict(encrypted_source=True, index_searches=2 if graph else 0, graph=graph)
    if drift:
        with pytest.raises(ValueError, match="pinned library|changed during"):
            bench.prepare(root, 66, 8, **args)
        assert not capsys.readouterr().out
        return
    bench.prepare(root, 66, 8, **args)
    report = json.loads(capsys.readouterr().out)
    assert report["library_sha256"] == hashlib.sha256(b"library").hexdigest()
    assert (
        report["fixture_sha256"]
        == hashlib.sha256((root / "fixture.json").read_bytes()).hexdigest()
    )
    assert report["archive_sha256"] == hashlib.sha256(b"export").hexdigest()
    assert report["seed_input_ns"] == 660
    assert report["seed_batch_json_ns"] == (200 if graph else 400)
    assert report["seed_run_until_idle_ns"] == (300 if graph else None)
    assert report["export_rows_per_second"] == 33
    assert report["raw_value_export_bytes_per_second"] == 264
    assert report["archive_export_bytes_per_second"] == 3
    assert "library_sha256" not in json.loads((root / "fixture.json").read_text())
    assert "export_memory_check" not in report


@pytest.mark.parametrize("limit", [32, 33])
def test_export_limit_reports_the_peak_before_exit(
    tmp_path, monkeypatch, capsys, limit
):
    import json
    import sys
    import embedded_archive_restore as bench

    mock_export(tmp_path, monkeypatch)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "bench",
            "prepare",
            str(tmp_path / "prepare"),
            "--encrypted-source",
            "--rows",
            "2",
            "--max-export-rss-bytes",
            str(limit),
        ],
    )
    if limit < 33:
        with pytest.raises(SystemExit, match="export exceeded --max-export-rss-bytes"):
            bench.main()
    else:
        bench.main()
    assert json.loads(capsys.readouterr().out)["export_memory_check"] == {
        "limit_bytes": limit,
        "max_peak_rss_bytes": 33,
        "passed": limit >= 33,
    }


@pytest.mark.parametrize(
    "options", [["1"], ["0", "--encrypted-source"], ["-1", "--encrypted-source"]]
)
def test_export_limit_requires_isolated_export_and_positive_limit(
    tmp_path, monkeypatch, options
):
    import sys
    import embedded_archive_restore as bench

    root = tmp_path / "prepare"
    monkeypatch.setattr(
        sys,
        "argv",
        ["bench", "prepare", str(root), "--max-export-rss-bytes", *options],
    )
    with pytest.raises(SystemExit, match="2"):
        bench.main()
    assert not root.exists()


def test_distinct_searches_replay_without_materializing_all_probes():
    from itertools import islice
    from lite_backup_encryption import SearchProbes

    probes = SearchProbes(100000, 90000)
    assert len(set(probes)) == len(probes) == 90000
    assert all(0 <= i < 100000 for i in probes)
    assert all(a == b for a, b in zip(probes, probes, strict=True))
    huge = SearchProbes(10**10, 10**10)
    assert len(set(islice(huge, 512))) == 512
    with pytest.raises(ValueError):
        SearchProbes(4, 5)


@pytest.mark.parametrize("mode", ["restore", "profile", "compare"])
def test_cli_peak_limit_gates_each_candidate_and_preserves_json(
    mode, monkeypatch, capsys
):
    import sys
    import json
    import embedded_archive_restore as bench

    def run(*args):
        row = {
            "peak_through_import_bytes": 8,
            "peak_rss_bytes": 10,
            "peak_through_verification_bytes": 30,
            "integrity_verified": True,
        }
        if mode != "compare":
            return row
        return {
            "trials": {
                "baseline": [{"peak_rss_bytes": 100}],
                "candidate": [
                    {
                        "peak_through_import_bytes": 6,
                        "peak_rss_bytes": 8,
                        "peak_through_verification_bytes": 15,
                        "integrity_verified": True,
                    },
                    row,
                    {
                        "peak_through_import_bytes": 6,
                        "peak_rss_bytes": 8,
                        "peak_through_verification_bytes": 14,
                        "integrity_verified": True,
                    },
                ],
            }
        }

    argv = ["bench", "restore", "fixture"]
    if mode == "compare":
        argv = [
            "bench",
            "compare",
            "fixture",
            "--baseline",
            "old",
            "--candidate",
            "new",
        ]
        monkeypatch.setattr(bench, "compare", run)
    elif mode == "profile":
        argv.append("--profile")
        monkeypatch.setattr(bench, "measure_profile", run)
    else:
        monkeypatch.setattr(bench, "restore", run)
    monkeypatch.setattr(sys, "argv", argv + ["--max-peak-rss-bytes", "10"])
    bench.main()
    assert json.loads(capsys.readouterr().out)["memory_check"]["passed"] is True
    sys.argv[-1] = "9"
    with pytest.raises(SystemExit, match="exceeded"):
        bench.main()
    assert json.loads(capsys.readouterr().out)["memory_check"] == {
        "limit_bytes": 9,
        "max_peak_rss_bytes": 10,
        "passed": False,
    }
    sys.argv[-1] = "10"
    sys.argv.extend(["--max-verification-rss-bytes", "29"])
    with pytest.raises(SystemExit, match="verification exceeded"):
        bench.main()
    report = json.loads(capsys.readouterr().out)
    assert report["memory_check"]["passed"]
    assert report["verification_memory_check"] == {
        "limit_bytes": 29,
        "max_peak_rss_bytes": 30,
        "passed": False,
    }
    sys.argv[-1] = "30"
    bench.main()
    assert json.loads(capsys.readouterr().out)["verification_memory_check"]["passed"]
    sys.argv[-1] = "0"
    with pytest.raises(SystemExit) as error:
        bench.main()
    assert error.value.code == 2
    del sys.argv[-2:]
    sys.argv[-1] = "0"
    with pytest.raises(SystemExit) as error:
        bench.main()
    assert error.value.code == 2


@pytest.mark.parametrize(
    "peak,verified", [(10, False), (10, 1), (9, True), (None, True), (True, True)]
)
def test_verification_limit_requires_integrity_and_cumulative_peak(peak, verified):
    from embedded_archive_restore import emit_report

    trial = {
        "peak_through_import_bytes": 8,
        "peak_rss_bytes": 10,
        "peak_through_verification_bytes": peak,
        "integrity_verified": verified,
    }
    with pytest.raises(ValueError, match="verification"):
        emit_report(trial, None, verification_limit=20)


@pytest.mark.parametrize("peak", [0, None, False, "1024"])
def test_missing_measurement_never_passes_limit(peak):
    from embedded_archive_restore import emit_report

    with pytest.raises(ValueError, match="RSS measurement"):
        emit_report({"peak_rss_bytes": peak}, 1024)


@pytest.mark.parametrize("paired", [False, True])
def test_completed_restore_with_worker_error_is_not_qualified(capsys, paired):
    import json
    from embedded_archive_restore import emit_report, native_errors

    log = profile() + "\nerror: text merge worker failed: OutcomeUnknown\n"
    failures = native_errors(log)
    assert failures == [{"after_phase": "publish_generation", "outcome_unknown": True}]
    assert not native_errors("warning: recoverable worker retry")
    trial = {"native_errors": failures, "peak_rss_bytes": 10}
    report = (
        {"trials": {"candidate": [trial], "baseline": [{"native_errors": []}]}}
        if paired
        else trial
    )
    with pytest.raises(SystemExit, match="native errors"):
        emit_report(report, 20, paired=paired)
    assert json.loads(capsys.readouterr().out)["memory_check"]["passed"]


def test_merge_failure_rejects_trial_even_if_retry_succeeded(capsys):
    import json
    from embedded_archive_restore import emit_report

    row = {
        "peak_rss_bytes": 10,
        "restore_phases": [{"failed_merges": 1}, {"failed_merges": 0}],
    }
    with pytest.raises(SystemExit, match="failed text merges"):
        emit_report(row, 10)
    assert json.loads(capsys.readouterr().out)["memory_check"]["passed"] is True


def test_dense_document_field_uses_same_probes_as_external_vectors():
    from embedded_archive_restore import indexed_rows, vector_indexes, vector_request

    assert not vector_indexes(16, primary_dense=True)["profiles"][1]["external"]
    for key, row in indexed_rows(4, 1024, 16, primary_dense=True):
        for name, vector in (
            ("profiles", row["embedding"]),
            ("terms", row["_embeddings"]["terms"]),
        ):
            assert vector_request(name, 16)(int(key))["embeddings"][name] == vector
        assert "profiles" not in row["_embeddings"]


@pytest.mark.parametrize("direct_dense", [False, True])
def test_primary_sparse_fixture_preserves_probe_identity(direct_dense):
    from embedded_archive_restore import indexed_rows, vector_indexes, vector_request

    options = dict(primary_dense=direct_dense, primary_sparse=True)
    assert vector_indexes(16, **options)["terms"][1] == {
        "field": "sparse_embedding",
        "external": False,
    }
    for key, row in indexed_rows(9, 32, 16, **options):
        assert (
            row["sparse_embedding"]
            == vector_request("terms", 16)(int(key))["embeddings"]["terms"]
        )
        if direct_dense:
            assert "_embeddings" not in row
        else:
            assert set(row["_embeddings"]) == {"profiles"}


def test_vector_restore_probes_match_the_seed_and_do_not_change_source_fields():
    from embedded_archive_restore import indexed_rows, vector_request
    from lite_backup_encryption import measure_search_pass

    docs = dict(indexed_rows(5, 32, 128))
    plain = dict(indexed_rows(5, 32))
    for key, doc in docs.items():
        assert {k: v for k, v in doc.items() if k != "_embeddings"} == plain[key]

    class Table:
        def search(self, request):
            (name,) = request["indexes"]
            vector = request["embeddings"][name]
            ids = [k for k, doc in docs.items() if doc["_embeddings"][name] == vector]
            assert request["limit"] == 1
            return {"responses": [{"hits": {"hits": [{"_id": k} for k in ids]}}]}

    for name in ("profiles", "terms"):
        _, report = measure_search_pass(Table(), range(5), vector_request(name, 128))
        assert report["latency_samples"] == 5


@pytest.mark.parametrize(
    "change",
    [
        {"doc_count": 3},
        {"repair_degraded": True},
        {"load_error": "failed"},
        {"kind": "full_text"},
        {"index_repair_id": 42},
        {"name": "terms"},
    ],
)
def test_vector_restore_rejects_incomplete_catalogs(change):
    from embedded_archive_restore import verify_vectors

    class Table:
        def status(self):
            return {
                "stats": {
                    "indexes": [
                        {
                            "name": "profiles",
                            "kind": "dense_vector",
                            "doc_count": 4,
                            "repair_degraded": False,
                            **change,
                        },
                        {
                            "name": "terms",
                            "kind": "sparse_vector",
                            "doc_count": 4,
                            "repair_degraded": False,
                        },
                    ]
                }
            }

    with pytest.raises(ValueError, match="incomplete profiles"):
        verify_vectors(Table(), 4, 128)


@pytest.mark.parametrize("retain", [False, True])
def test_profile_timeout_cleans_only_automatic_destination(
    tmp_path, monkeypatch, retain
):
    from pathlib import Path
    import subprocess
    import embedded_archive_restore as bench

    def stall(command, *, timeout, **kwargs):
        assert timeout == 7
        target = Path(command[command.index("--destination-dir") + 1])
        target.mkdir()
        (target / "partial").write_bytes(b"partial")
        raise subprocess.TimeoutExpired(command, timeout, stderr=b"worker stalled")

    monkeypatch.setattr(subprocess, "run", stall)
    destination = tmp_path / "kept" if retain else None
    with pytest.raises(TimeoutError, match="exceeded 7s"):
        bench.profiled_restore(tmp_path, destination, timeout=7)
    if retain:
        assert (destination / "partial").read_bytes() == b"partial"
    else:
        assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "failure",
    [False, True, "before", "during", "duplicate_restore", "duplicate_reopen"],
)
def test_cold_reopen_isolates_database_and_preserves_restore_measurement(
    tmp_path, monkeypatch, failure
):
    import json
    import subprocess
    from pathlib import Path
    import embedded_archive_restore as bench

    key = tmp_path / "recovery.json"
    retry = "warning: derived worker retrying recoverable failure\n"
    calls = []

    def worker(command, *, env, timeout, **kwargs):
        assert timeout == 9
        assert env["ANTFLY_LIBRARY"] == "test-library"
        calls.append(command[2])
        if failure == "duplicate_" + command[2]:
            return subprocess.CompletedProcess(
                command, 0, '{"peak_rss_bytes":999,"peak_rss_bytes":12}', profile()
            )
        if command[2] == "restore":
            target = Path(command[command.index("--destination-dir") + 1])
            target.mkdir()
            (target / "target.aflite").write_bytes(b"encrypted")
            (target / "sidecar").touch()
            database = target / "target.aflite"
            generation = bench.file_generation(database.stat())
            if failure == "before":
                database.rename(target / "old")
                database.write_bytes(b"encrypted")
            return subprocess.CompletedProcess(
                command,
                0,
                json.dumps(dict(peak_rss_bytes=12, restored_generation=generation)),
                retry + profile(),
            )
        copy = Path(command[3])
        assert list(copy.parent.iterdir()) == [copy]
        assert copy.read_bytes() == b"encrypted"
        assert command[-2:] == ["--file-keyring", str(key)]
        assert "backup.afe" not in str(command)
        if failure == "during":
            copy.rename(copy.parent / "old")
            copy.write_bytes(b"encrypted")
            return subprocess.CompletedProcess(command, 0, "{}", "")
        return subprocess.CompletedProcess(
            command, int(failure), json.dumps({"peak_rss_bytes": 21}), retry * 2
        )

    monkeypatch.setattr(subprocess, "run", worker)

    def run():
        return bench.profiled_restore(
            tmp_path,
            file_keyring=key,
            library="test-library",
            timeout=9,
            cold_reopen=True,
        )

    if failure in ("duplicate_restore", "duplicate_reopen"):
        with pytest.raises(ValueError, match="repeated JSON field"):
            run()
    elif isinstance(failure, str):
        with pytest.raises(ValueError, match=f"database changed {failure} cold reopen"):
            run()
    elif failure:
        with pytest.raises(subprocess.CalledProcessError):
            run()
    else:
        result = run()
        assert result["peak_rss_bytes"] == 12
        assert result["cold_reopen"]["peak_rss_bytes"] == 21
        assert result["worker_retry_warnings"] == 3
        assert result["cold_reopen"]["worker_retry_warnings"] == 2
        assert not result["native_errors"]
    assert calls == (
        ["restore"]
        if failure in ("before", "duplicate_restore")
        else ["restore", "reopen"]
    )
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("paired", [True, False])
def test_cold_reader_limit_checks_every_candidate_separately(paired, capsys):
    import json

    from embedded_archive_restore import emit_report

    row = {
        "peak_rss_bytes": 5,
        "cold_reopen": {
            "peak_rss_bytes": 17,
            "peak_through_verification_bytes": 4,
            "integrity_verified": True,
        },
    }
    report = row
    if paired:
        small = {
            "peak_rss_bytes": 3,
            "cold_reopen": {
                "peak_rss_bytes": 4,
                "peak_through_verification_bytes": 4,
                "integrity_verified": True,
            },
        }
        report = {
            "trials": {
                "baseline": [{"cold_reopen": {"peak_rss_bytes": 999}}],
                "candidate": [small, row, small],
            }
        }
    emit_report(report, None, paired=paired, cold_limit=17)
    assert json.loads(capsys.readouterr().out)["cold_reopen_memory_check"]["passed"]
    with pytest.raises(SystemExit, match="reader exceeded"):
        emit_report(report, 5, paired=paired, cold_limit=16)
    result = json.loads(capsys.readouterr().out)
    assert result["memory_check"]["passed"]
    assert result["cold_reopen_memory_check"] == {
        "passed": False,
        "limit_bytes": 16,
        "max_peak_rss_bytes": 17,
    }
    del row["cold_reopen"]
    with pytest.raises(ValueError, match="RSS measurement"):
        emit_report(report, 5, paired=paired, cold_limit=17)


@pytest.mark.parametrize(
    "extra", [[], ["--cold-reopen", "--max-cold-reopen-rss-bytes", "0"]]
)
def test_cold_limit_requires_positive_budget_and_reader(monkeypatch, extra):
    import embedded_archive_restore as bench

    monkeypatch.setattr(
        bench.sys,
        "argv",
        [
            "bench",
            "restore",
            "fixture",
            "--profile",
            "--max-cold-reopen-rss-bytes",
            "9",
            *extra,
        ],
    )
    with pytest.raises(SystemExit) as error:
        bench.main()
    assert error.value.code == 2


def test_profile_keeps_manager_reservations_separate_from_rss():
    from embedded_archive_restore import RESERVATIONS

    counters = " ".join(f"{key}=5 {key}_peak=10" for key in RESERVATIONS)
    sample = profile().replace(
        "phase=activate_image", f"phase=activate_image {counters}"
    )
    phases = parse_profile(sample)
    assert "reservations" not in phases[1]
    assert phases[3]["peak_rss_bytes"] == 9
    assert phases[3]["reservations"]["dense_apply_working_set"] == {
        "used_bytes": 5,
        "peak_bytes": 10,
    }
    for broken in (
        "",
        "dense_apply_working_set_peak=4",
        "dense_apply_working_set_peak=-1",
    ):
        with pytest.raises(ValueError, match="reservation counter"):
            parse_profile(sample.replace("dense_apply_working_set_peak=10", broken))


@pytest.mark.parametrize(
    "phase,mode", [("open_generation", "2"), ("stage_primary", "1")]
)
def test_invalid_allocator_sample(phase, mode):
    with pytest.raises(ValueError, match="allocator mode"):
        parse_profile(
            profile().replace(f"phase={phase} ", f"phase={phase} low_memory={mode} ")
        )


@pytest.mark.parametrize("indexed", [False, True])
@pytest.mark.parametrize(
    "fault", [None, "extra_table", "extra_row", "omitted", "repeat", "wrong_key"]
)
def test_verify_restored_checks_actual_table_and_key_inventory(
    monkeypatch, indexed, fault
):
    import base64
    import sys
    from contextlib import nullcontext
    from types import SimpleNamespace
    import embedded_archive_restore as bench

    rows = 1025
    info = dict(rows=rows, value_bytes=2, without_text=not indexed)
    if indexed:
        info["index_searches"] = 1
    values = (
        dict(bench.indexed_rows(rows, 2))
        if indexed
        else {str(i): bench.document(i, 2) for i in range(rows)}
    )
    keys = {"default": sorted(values)}
    if not indexed:
        keys = {
            name: sorted(str(i) for i in range(parity, rows, 2))
            for parity, name in enumerate(("default", "named"))
        }
    if fault == "extra_table":
        keys["extra"] = []
    if fault == "extra_row":
        keys["default"].append("unexpected")
    if fault == "omitted":
        keys["default"].pop()
    if fault == "wrong_key":
        keys["default"][0] = "00" if indexed else "1"
    pages = []

    class Table:
        def __init__(self, name):
            self.name = name

        def list_tables(self):
            return list(keys)

        def open_table(self, name):
            return nullcontext(Table(name))

        def scan(self, request):
            assert request["include_documents"] is False
            start = base64.b64decode(request["from_key_b64"]).decode()
            limit = request["limit"]
            assert 0 < limit <= 512
            pages.append((self.name, start))
            page = [key for key in keys[self.name] if key > start][:limit]
            if start and fault == "repeat":
                page = [start]
            return {
                "hashes": [
                    {"id_b64": base64.b64encode(k.encode()).decode()} for k in page
                ]
            }

        def lookup(self, key):
            return values[key]

        def check(self):
            return {"valid": True}

    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded",
        SimpleNamespace(open_readonly=lambda *a, **kw: nullcontext(Table("default"))),
    )
    monkeypatch.setattr(bench, "measure_index_reads", lambda *args: {})
    monkeypatch.setattr(bench, "verify_index", lambda *args: 0)
    if fault is not None:
        with pytest.raises(ValueError, match="inventory"):
            bench.verify_restored(None, None, info)
        return
    report = bench.verify_restored(None, None, info)
    assert report["verified_table_rows"] == {
        name: len(ids) for name, ids in keys.items()
    }
    assert any(start for _, start in pages)


@pytest.mark.parametrize("replace", [False, True])
def test_restore_counts_page_faults_and_cpu_through_close_only(
    tmp_path, monkeypatch, replace
):
    import sys
    from types import SimpleNamespace

    import embedded_archive_restore as bench

    (tmp_path / "fixture.json").write_text('{"rows": 2, "value_bytes": 3}')
    (tmp_path / "backup.afe").write_bytes(b"fixture")
    usage = SimpleNamespace(ru_utime=100, ru_stime=200, ru_minflt=300, ru_majflt=400)

    class Database:
        def __enter__(self):
            usage.ru_minflt += 10
            return self

        def import_encrypted_file(self, *args, **kwargs):
            usage.ru_utime += 2
            usage.ru_minflt += 50

        def __exit__(self, *args):
            usage.ru_stime += 1
            usage.ru_majflt += 3

    def create(path, **kwargs):
        path.touch()
        return Database()

    def verify(*args):
        usage.ru_minflt += 1000
        usage.ru_majflt += 1000
        if replace:
            replacement = tmp_path / "other.afe"
            replacement.write_bytes(b"fixture")
            replacement.replace(tmp_path / "backup.afe")
        return {}

    def denials(path, keyring):
        assert path.name == "target.aflite" and keyring == tmp_path / "archive-key.json"
        assert usage.ru_minflt == 1360
        return DESTINATION_DENIALS

    monkeypatch.setitem(sys.modules, "antfly_embedded", SimpleNamespace(create=create))
    monkeypatch.setattr(bench, "verify_restored", verify)
    monkeypatch.setattr(bench, "verify_destination_keys", denials)
    monkeypatch.setattr(bench, "peak_rss_bytes", iter([100, 150, 190]).__next__)
    monkeypatch.setattr(
        bench,
        "time",
        SimpleNamespace(
            monotonic=iter([10, 10.25, 11, 12]).__next__,
            process_time=bench.time.process_time,
        ),
    )
    monkeypatch.setattr(
        bench.resource, "getrusage", lambda who: SimpleNamespace(**vars(usage))
    )
    if replace:
        with pytest.raises(ValueError, match="archive changed"):
            bench.restore(tmp_path)
        return
    result = bench.restore(tmp_path)
    assert result["restore_rows_per_second"] == 1
    assert result["raw_value_restore_bytes_per_second"] == 3
    assert result["archive_restore_bytes_per_second"] == 3.5
    assert result["peak_before_restore_bytes"] == 100
    assert result["peak_through_import_bytes"] == 150
    assert result["peak_rss_bytes"] == 190
    assert result["restore_new_peak_bytes"] == 90
    assert result["destination_denials"] == DESTINATION_DENIALS
    assert result["restore_user_seconds"] == 2
    assert result["restore_system_seconds"] == 1
    assert result["restore_minor_faults"] == 60
    assert result["restore_major_faults"] == 3


@pytest.mark.parametrize("fault", [None, "plaintext", "archive_access", "unrelated"])
def test_restore_requires_both_specific_destination_denials(
    monkeypatch, tmp_path, fault
):
    import sys
    from types import SimpleNamespace
    from embedded_archive_restore import verify_destination_keys

    class InvalidArgumentError(Exception):
        def __init__(self, message):
            self.message = message

    calls = []
    opened = []
    target, archive = tmp_path / "target.aflite", tmp_path / "archive-key.json"

    def read(path, *, file_keyring):
        assert path == target
        calls.append(file_keyring)
        if fault == "plaintext" or (fault == "archive_access" and file_keyring):
            return SimpleNamespace(close=lambda: opened.append("closed"))
        if file_keyring is None:
            raise InvalidArgumentError("LiteFileKeyRequired")
        reason = (
            "FileNotFound" if fault == "unrelated" else "InvalidLiteFileCredentials"
        )
        raise InvalidArgumentError("credential check: " + reason)

    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded",
        SimpleNamespace(
            open_readonly=read,
            errors=SimpleNamespace(InvalidArgumentError=InvalidArgumentError),
        ),
    )
    if fault is None:
        assert verify_destination_keys(target, archive) == {
            "without_key": "LiteFileKeyRequired",
            "archive_key": "InvalidLiteFileCredentials",
        }
    else:
        with pytest.raises(ValueError, match="destination"):
            verify_destination_keys(target, archive)
    assert calls == ([None] if fault == "plaintext" else [None, archive])
    assert opened == (["closed"] if fault in ("plaintext", "archive_access") else [])


def test_without_text_restore_accepts_no_indexes_or_vectors_only():
    from types import SimpleNamespace
    from embedded_archive_restore import DEFAULT_TEXT_INDEX, verify_index

    indexes = []
    db = SimpleNamespace(status=lambda: {"stats": {"indexes": indexes}})
    assert verify_index(db, None) == 0
    indexes.append({"name": "profiles", "kind": "dense_vector"})
    assert verify_index(db, None) == 0
    for name in (DEFAULT_TEXT_INDEX, "other"):
        indexes.append({"name": name, "kind": "full_text"})
        with pytest.raises(ValueError, match="unexpected restored text index"):
            verify_index(db, None)
        indexes.pop()


@pytest.mark.parametrize(
    ("name", "change"),
    [
        ("full_text_index_v0", {"text_active_segments": 0}),
        ("full_text_index_v0", {"replay_target_sequence": 8}),
        ("full_text_index_v0", {"catch_up_active": True}),
        ("profiles", {"replay_applied_sequence": 6}),
        ("profiles", {"replay_catch_up_required": True}),
        ("terms", {"replay_target_sequence": 8}),
        ("terms", {"catch_up_active": True}),
    ],
)
def test_restore_needs_completed_replay_even_after_matching_searches(
    monkeypatch, name, change
):
    import json
    import sys
    from contextlib import nullcontext
    from types import SimpleNamespace
    import embedded_archive_restore as bench

    info = dict(rows=4, value_bytes=2, index_searches=1, vector_dimensions=8)
    definitions = bench.vector_indexes(8)
    definitions[bench.DEFAULT_TEXT_INDEX] = ("full_text", {})
    indexes = {
        key: dict(
            name=key,
            kind=kind,
            doc_count=4,
            repair_degraded=False,
            replay_applied_sequence=7,
            replay_target_sequence=7,
            replay_catch_up_required=False,
            catch_up_active=False,
        )
        for key, (kind, _) in definitions.items()
    }
    indexes[bench.DEFAULT_TEXT_INDEX]["text_active_segments"] = 2
    table = SimpleNamespace(
        status=lambda: {"stats": {"indexes": list(indexes.values())}},
        list_indexes=lambda: [
            dict(name=key, kind=kind, config_json=json.dumps(config))
            for key, (kind, config) in definitions.items()
        ],
        list_tables=lambda: ["default"],
        lookup=dict(bench.indexed_rows(4, 2)).get,
        check=lambda: {"valid": True},
    )
    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded",
        SimpleNamespace(open_readonly=lambda *a, **kw: nullcontext(table)),
    )
    monkeypatch.setattr(bench, "measure_index_reads", lambda *a, **kw: {})
    monkeypatch.setattr(bench, "verify_table_rows", lambda db, keys: len(keys))
    assert bench.verify_restored(None, None, info)["segments"] == [2]
    indexes[name].update(change)
    with pytest.raises(ValueError, match="incomplete reopened"):
        bench.verify_restored(None, None, info)


def test_term_only_projection_requires_exact_index_config():
    from embedded_archive_restore import DEFAULT_TEXT_INDEX, verify_term_projection

    index = {
        "name": DEFAULT_TEXT_INDEX,
        "kind": "full_text",
        "config_json": '{"field":"term"}',
    }

    class Table:
        def list_indexes(self):
            return indexes

    indexes = [index]
    verify_term_projection(Table())
    for indexes in (
        [],
        [index, index],
        [{**index, "config_json": "{}"}],
        [{**index, "config_json": '{"fields":["term"]}'}],
        [{**index, "kind": "sparse_vector"}],
    ):
        with pytest.raises(ValueError, match="term-only"):
            verify_term_projection(Table())


@pytest.mark.parametrize("options", [[], ["--without-text", "--index-searches", "1"]])
def test_term_only_requires_text_searches(monkeypatch, tmp_path, options):
    import sys
    import embedded_archive_restore as bench

    root = tmp_path / "fixture"
    monkeypatch.setattr(
        sys, "argv", ["bench", "prepare", str(root), "--term-only", *options]
    )
    with pytest.raises(SystemExit, match="2"):
        bench.main()
    assert not root.exists()


def test_merge_budget_requires_comparable_work_and_checks_each_candidate(capsys):
    from embedded_archive_restore import emit_report

    def row(peak, **changes):
        event = dict(
            phase="runUntilIdle",
            pending_segments=0,
            failed_merges=0,
            completed_merges=1,
            merge_input_bytes=200,
            merge_output_bytes=180,
            merge_peak_task_alloc_bytes=peak,
        )
        event.update(changes)
        return {"restore_phases": [event]}

    trials = {"baseline": [row(400), row(410)], "candidate": [row(140), row(150)]}
    report = {"trials": trials}
    emit_report(report, None, paired=True, merge_limit=150)
    assert report["merge_memory_check"]["max_peak_task_alloc_bytes"] == 150
    with pytest.raises(SystemExit, match="max-merge-task"):
        emit_report(report, None, paired=True, merge_limit=149)
    assert '"passed": false' in capsys.readouterr().out
    trials["baseline"][1] = row(410, merge_output_bytes=160)
    with pytest.raises(ValueError, match="differs"):
        emit_report(report, None, paired=True, merge_limit=150)
    for invalid in (
        row(10, pending_segments=1),
        row(10, completed_merges=0),
        row(0),
        {"restore_phases": []},
        {"restore_phases": [{"phase": "runUntilIdle"}]},
    ):
        with pytest.raises(ValueError, match="merge"):
            emit_report(invalid, None, merge_limit=150)


@pytest.mark.parametrize("primary_dense", [False, True])
@pytest.mark.parametrize(
    "name,change",
    [
        ("profiles", {"dims": 256}),
        ("profiles", {"metric": "cosine"}),
        ("profiles", {"field": "other"}),
        ("profiles", {"external": None}),
        ("terms", {"field": "other"}),
        ("terms", {"external": False}),
    ],
)
def test_vector_restore_rejects_changed_projection_with_valid_counts(
    primary_dense, name, change
):
    import json
    from embedded_archive_restore import vector_indexes, verify_vectors

    definitions = vector_indexes(128, primary_dense=primary_dense)

    class Table:
        def status(self):
            return {
                "stats": {
                    "indexes": [
                        dict(name=key, kind=kind, doc_count=4, repair_degraded=False)
                        for key, (kind, _) in definitions.items()
                    ]
                }
            }

        def list_indexes(self):
            return [
                dict(name=key, kind=kind, config_json=json.dumps(config))
                for key, (kind, config) in definitions.items()
            ]

    verify_vectors(Table(), 4, 128, primary_dense=primary_dense)
    definitions[name][1].update(change)
    with pytest.raises(ValueError, match=f"changed {name} projection"):
        verify_vectors(Table(), 4, 128, primary_dense=primary_dense)


@pytest.mark.parametrize(
    ("requested", "reported"),
    [("a" * 64, None), ("a" * 64, "b" * 64), (None, "a" * 64)],
)
def test_restore_rejects_inconsistent_pin_evidence(
    tmp_path, monkeypatch, requested, reported
):
    import json
    import subprocess
    import embedded_archive_restore as bench

    def worker(command, **kwargs):
        if requested is None:
            assert "--source-sha256" not in command
        else:
            assert command[command.index("--source-sha256") + 1] == requested
        evidence = {} if reported is None else {"verified_source_sha256": reported}
        return subprocess.CompletedProcess(command, 0, json.dumps(evidence), "")

    monkeypatch.setattr(subprocess, "run", worker)
    with pytest.raises(ValueError, match="restore source digest missing or unexpected"):
        bench.profiled_restore(tmp_path, source_sha256=requested)


def test_graph_restore_checks_each_cross_batch_and_wraparound_edge(monkeypatch):
    import base64
    import sys
    from types import SimpleNamespace
    from embedded_archive_restore import indexed_rows, verify_graph

    directions = SimpleNamespace(OUT="out", IN="in")
    monkeypatch.setitem(
        sys.modules, "antfly_embedded", SimpleNamespace(GraphDirection=directions)
    )
    rows = 513
    docs = dict(indexed_rows(rows, 32, 8, graph=True))
    index = dict(
        name="links",
        kind="graph",
        doc_count=rows,
        edge_count=rows,
        replay_applied_sequence=4,
        replay_target_sequence=4,
        replay_catch_up_required=False,
        catch_up_active=False,
        repair_degraded=False,
    )
    seen = []

    def edges(name, key, kind, direction):
        assert (name, kind) == ("links", "next")
        seen.append((key, direction))
        source = key if direction == "out" else str((int(key) - 1) % rows)
        edge = docs[source]["_edges"][name][kind][0]
        return [
            dict(
                source_b64=base64.b64encode(source.encode()),
                target_b64=base64.b64encode(edge["target"].encode()),
                edge_type=edge.get("kind", kind),
            )
        ]

    table = SimpleNamespace(status=lambda: {"stats": {"indexes": [index]}}, edges=edges)
    assert verify_graph(table, rows) == {"outgoing": rows, "incoming": rows}
    assert seen == [(str(i), d) for d in ("out", "in") for i in range(rows)]
    index["edge_count"] -= 1
    with pytest.raises(ValueError, match="incomplete"):
        verify_graph(table, rows)
    index["edge_count"] += 1
    docs["512"]["_edges"]["links"]["next"][0]["target"] = "1"
    with pytest.raises(ValueError, match="outgoing edge failed for 512"):
        verify_graph(table, rows)
    docs["512"]["_edges"]["links"]["next"][0]["target"] = "0"
    docs["63"]["_edges"]["links"]["next"][0]["kind"] = "unrelated"
    with pytest.raises(ValueError, match="outgoing edge failed for 63"):
        verify_graph(table, rows)


def test_mixed_dense_self_hits_distinguish_default_recall_from_exact_recovery():
    from embedded_archive_restore import dense_recall, vector_request
    from lite_backup_encryption import measure_search_pass

    request = vector_request("profiles", 8, exact=True)
    assert request(0)["search_effort"] == 1.0
    assert "search_effort" not in vector_request("terms", 8, exact=True)(0)

    class Table:
        def search(self, query):
            assert "search_effort" not in query
            return {"responses": [{"hits": {"hits": [{"_id": "0"}]}}]}

    info = dict(rows=13, index_searches=13, vector_dimensions=8)
    recall = dense_recall(Table(), info)
    assert recall["self_hits"] == 1
    assert recall["probes"] == 13
    assert len(recall["miss_examples"]) == 8
    assert all(i > 0 and j == 0 for i, j in recall["miss_examples"])

    class Stale:
        def search(self, query):
            assert query["search_effort"] == 1.0
            return {"responses": [{"hits": {"hits": [{"_id": "0"}]}}]}

    with pytest.raises(ValueError, match="document 1"):
        measure_search_pass(Stale(), [1], request)


def mixed_reader():
    def sample(seconds, tail):
        return {
            "latency_samples": 8,
            "queries_per_second": 8 / seconds,
            "first_query_ms": 1.1,
            "p50_ms": 0.8,
            "p95_ms": tail,
            "p99_ms": tail,
        }

    result = {
        "graph_verified": {"incoming": 33, "outgoing": 33},
        "dense_search_effort": 1.0,
        "default_dense_recall": {
            "probes": 8,
            "self_hits": 7,
            "miss_examples": [[2, 3]],
        },
        "integrity_verified": True,
        "segments": [2],
        "graph_verify_seconds": 0.2,
        "peak_rss_bytes": 20,
        "peak_through_search_bytes": 20,
        "peak_through_verification_bytes": 20,
    }
    for name in ("search", "profiles_search", "terms_search"):
        result[name] = {
            "queries_per_batch": 8,
            "first_pass": sample(0.009, 1.3),
            "repeat_pass": sample(0.008, 1.2),
            "first_batch_seconds": 0.009,
            "repeat_batch_seconds": 0.008,
        }
    return result


@pytest.mark.parametrize("cold", [False, True])
@pytest.mark.parametrize(
    "path,value",
    [
        ("integrity_verified", False),
        ("dense_search_effort", 0.5),
        ("default_dense_recall.probes", 7),
        ("default_dense_recall.self_hits", 9),
        ("graph_verified.incoming", 32),
        ("graph_verified.outgoing", 34),
        ("segments", [0]),
        ("graph_verify_seconds", float("inf")),
        ("search.queries_per_batch", 7),
        ("profiles_search.first_pass.latency_samples", 7),
        ("terms_search.repeat_pass.p95_ms", float("nan")),
        ("terms_search.repeat_batch_seconds", None),
    ],
)
def test_mixed_measurement_requires_complete_independent_readers(cold, path, value):
    from embedded_archive_restore import mixed_index_metrics

    info = dict(
        rows=33,
        graph=True,
        index_searches=8,
        vector_dimensions=128,
        source_dense_recall={"probes": 8, "self_hits": 8, "miss_examples": []},
    )
    report = {**info, **mixed_reader(), "cold_reopen": mixed_reader()}
    reader = report["cold_reopen"] if cold else report
    *parts, field = path.split(".")
    for part in parts:
        reader = reader[part]
    reader[field] = value
    with pytest.raises(ValueError):
        mixed_index_metrics(info, report)


@pytest.mark.parametrize(
    "field,value",
    [
        ("rows", 2.0),
        ("value_bytes", 512),
        ("restore_seconds", 0),
        ("restore_seconds", float("inf")),
        ("archive_restore_bytes_per_second", float("nan")),
        ("archive_restore_bytes_per_second", 4095),
        ("restore_rows_per_second", True),
        ("raw_value_restore_bytes_per_second", 4096),
        ("peak_through_import_bytes", 13),
        ("restore_phases", parse_profile(profile(peak=11))),
        ("peak_through_verification_bytes", None),
        ("cold_reopen", {"integrity_verified": True, "peak_rss_bytes": 9}),
    ],
)
def test_nonindexed_comparison_requires_matching_work_and_independent_peaks(
    field, value
):
    from embedded_archive_restore import restore_trial_metrics

    info = {"rows": 2, "value_bytes": 1024}
    report = {
        **info,
        "archive_bytes": 8192,
        "restore_seconds": 2,
        "archive_restore_bytes_per_second": 4096,
        "integrity_verified": True,
        "restore_phases": parse_profile(profile(peak=10)),
        "peak_through_import_bytes": 10,
        "peak_rss_bytes": 12,
        "peak_through_verification_bytes": 40,
        "cold_reopen": {
            "integrity_verified": True,
            "peak_through_verification_bytes": 8,
            "peak_rss_bytes": 9,
        },
    }
    assert restore_trial_metrics(info, report, cold_reopen=True) == {
        "restore_rows_per_second": 1,
        "raw_value_restore_bytes_per_second": 1024,
        "cold_peak_rss_bytes": 9,
    }
    report[field] = value
    with pytest.raises(ValueError):
        restore_trial_metrics(info, report, cold_reopen=True)


@pytest.mark.parametrize("cold", [False, True])
@pytest.mark.parametrize(
    "indexes, missing",
    [
        ({}, "search"),
        ({"vector_dimensions": 128, "without_text": True}, "profiles_search"),
        ({"vector_dimensions": 128}, "terms_search"),
    ],
)
def test_indexed_comparison_requires_both_passes_without_mixed_gate(
    cold, indexes, missing
):
    from embedded_archive_restore import restore_trial_metrics

    info = {"rows": 33, "value_bytes": 512, "index_searches": 8, **indexes}

    def reader():
        data = mixed_reader()
        names = ["search"] if not info.get("without_text") else []
        if info.get("vector_dimensions"):
            names.extend(("profiles_search", "terms_search"))
        return {
            "integrity_verified": True,
            "peak_rss_bytes": 20,
            "peak_through_search_bytes": 20,
            "peak_through_verification_bytes": 20,
            **{name: data[name] for name in names},
        }

    report = {
        **info,
        **reader(),
        "archive_bytes": 4096,
        "restore_seconds": 2,
        "archive_restore_bytes_per_second": 2048,
        "peak_through_import_bytes": 18,
    }
    if cold:
        report["cold_reopen"] = reader()
    stage = "cold" if cold else "restore"
    metrics = restore_trial_metrics(info, report, cold_reopen=cold)
    selected = report["cold_reopen"] if cold else report
    del selected[missing]["repeat_pass"]
    with pytest.raises(ValueError, match=missing):
        restore_trial_metrics(info, report, cold_reopen=cold)
    assert metrics[f"{stage}_{missing}_first_p95_ms"] == 1.3
    assert metrics[f"{stage}_{missing}_repeat_seconds"] == 0.008


@pytest.mark.parametrize("cold", [False, True])
@pytest.mark.parametrize(
    "field, value",
    [
        ("graph_verified", {"incoming": 33}),
        ("graph_verified", {"incoming": 33.0, "outgoing": 33}),
        ("graph_verify_seconds", float("nan")),
    ],
)
def test_graph_checks_do_not_depend_on_mixed_index_mode(cold, field, value):
    from embedded_archive_restore import restore_trial_metrics

    info = dict(rows=33, value_bytes=512, index_searches=8, graph=True)
    report = dict(
        **info,
        **mixed_reader(),
        archive_bytes=4096,
        restore_seconds=2,
        archive_restore_bytes_per_second=2048,
        peak_through_import_bytes=18,
    )
    if cold:
        report["cold_reopen"] = mixed_reader()
    metrics = restore_trial_metrics(info, report, cold_reopen=cold)
    stage = "cold" if cold else "restore"
    assert metrics[f"{stage}_graph_verify_seconds"] == 0.2
    reader = report["cold_reopen"] if cold else report
    reader[field] = value
    with pytest.raises(ValueError, match="graph"):
        restore_trial_metrics(info, report, cold_reopen=cold)


def test_paired_mixed_qualification_checks_all_trials(tmp_path, monkeypatch):
    import json
    import embedded_archive_restore as bench

    info = dict(
        rows=33,
        value_bytes=256,
        graph=True,
        index_searches=8,
        vector_dimensions=128,
        source_dense_recall={"probes": 8, "self_hits": 8, "miss_examples": []},
    )
    for name in (
        "backup.afe",
        "archive-key.json",
        "restore-key.json",
        "baseline",
        "candidate",
    ):
        (tmp_path / name).write_text(name)
    fixture = tmp_path / "fixture.json"
    args = (tmp_path, tmp_path / "baseline", tmp_path / "candidate", 2)
    fixture.write_text(json.dumps(info))
    with pytest.raises(ValueError, match="cold-reopen"):
        bench.compare(*args, require_mixed_indexes=True)
    options = dict(require_mixed_indexes=True, cold_reopen=True)
    fixture.write_text(json.dumps(info | {"without_text": True}))
    with pytest.raises(ValueError, match="fixture"):
        bench.compare(*args, **options)
    fixture.write_text(json.dumps(info))
    calls = []

    def run(root, *, library, cold_reopen, **kwargs):
        assert cold_reopen and root == tmp_path
        calls.append(library.name)
        value = len(calls)
        report = dict.fromkeys(
            (
                *bench.RESTORE_TIMINGS,
                "restore_seconds",
                "restore_cpu_seconds",
                "restore_user_seconds",
                "restore_system_seconds",
                "restore_minor_faults",
                "restore_major_faults",
                "peak_through_import_bytes",
                "stage_primary_ns",
                "peak_through_primary_bytes",
                "activation_new_peak_bytes",
                "activation_rss_change_bytes",
                "staged_primary_file_bytes",
                "publication_ns",
                "publication_rss_change_bytes",
                "publication_new_peak_bytes",
                "restored_file_bytes",
            ),
            1,
        )
        report.update(
            info,
            **mixed_reader(),
            destination_denials=DESTINATION_DENIALS,
            verified_table_rows={"default": 33},
            peak_before_restore_bytes=1,
            restore_new_peak_bytes=19,
            archive_bytes=len("backup.afe"),
            archive_restore_bytes_per_second=len("backup.afe"),
            cold_reopen=dict(mixed_reader(), verified_table_rows={"default": 33}),
        )
        report["peak_through_verification_bytes"] += 3 * value
        report["cold_reopen"].update(
            graph_verify_seconds=value,
            peak_through_search_bytes=12,
            peak_through_verification_bytes=14,
            peak_rss_bytes=15 + 2 * value,
        )
        if value == 8:
            report["cold_reopen"]["segments"] = [3]
        return report

    monkeypatch.setattr(bench, "profiled_restore", run)
    pin = bench.pin_inventory_file
    sampled = []

    def fingerprint(path, *args):
        if path.name in ("baseline", "candidate", "backup.afe"):
            sampled.append((path.name, len(calls)))
        return pin(path, *args)

    monkeypatch.setattr(bench, "pin_inventory_file", fingerprint)
    result = bench.compare(*args, **options)
    assert calls == ["baseline", "candidate", "candidate", "baseline"]
    assert sampled == [
        (name, position)
        for position in (0, 4)
        for name in ("backup.afe", "baseline", "candidate")
    ]
    assert result["payload_encoding"] == "base64"
    maxima = result["max_peak_rss_bytes"]
    assert maxima["baseline"]["through_verification"] == 32
    assert maxima["candidate"]["through_verification"] == 29
    assert maxima["baseline"]["cold_reopen"] == 23
    assert maxima["candidate"]["cold_reopen"] == 21
    for values in result["median"].values():
        assert values["cold_graph_verify_seconds"] == 2.5
        assert values["restore_default_dense_self_hits"] == 7
        assert values["cold_default_dense_hit_delta"] == -1
        assert values["restore_profiles_search_first_p95_ms"] == 1.3
        assert values["cold_terms_search_repeat_p95_ms"] == 1.2
        assert values["cold_peak_rss_bytes"] == 20
    with pytest.raises(ValueError, match="cold text segments"):
        bench.compare(*args, **options)


@pytest.mark.parametrize("name", ["backup.afe", "restore-key.json", "candidate"])
def test_comparison_rejects_identical_generation_replacement(
    tmp_path, monkeypatch, name
):
    import embedded_archive_restore as bench

    for filename in (
        "baseline",
        "candidate",
        "backup.afe",
        "fixture.json",
        "archive-key.json",
        "restore-key.json",
    ):
        (tmp_path / filename).write_text(filename)
    (tmp_path / "fixture.json").write_text('{"rows": 8, "value_bytes": 4096}')

    def replace(*args, **kwargs):
        replacement = tmp_path / "replacement"
        replacement.write_text(name)
        replacement.replace(tmp_path / name)
        return {}

    monkeypatch.setattr(bench, "profiled_restore", replace)
    with pytest.raises(ValueError, match="changed during comparison"):
        bench.compare(tmp_path, tmp_path / "baseline", tmp_path / "candidate", 1)


@pytest.fixture
def profile_fixture(tmp_path, monkeypatch):
    import sys
    from types import SimpleNamespace

    library = tmp_path / "libantfly"
    for name in (
        "backup.afe",
        "archive-key.json",
        "recovery.json",
        library.name,
    ):
        (tmp_path / name).write_text(name)
    (tmp_path / "fixture.json").write_text('{"rows":2,"value_bytes":4}')
    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded._library",
        SimpleNamespace(find_library=lambda: library),
    )
    argv = [
        "bench",
        "restore",
        str(tmp_path),
        "--profile",
        "--file-keyring",
        str(tmp_path / "recovery.json"),
        "--cold-reopen",
        "--max-peak-rss-bytes",
        "128",
    ]
    monkeypatch.setattr(sys, "argv", argv)
    return argv


@pytest.mark.parametrize("delta,publish_peak", [(0, 64), (1, 64), (0, 65)])
def test_profile_identifies_inputs_and_qualifies_measured_size(
    profile_fixture, tmp_path, monkeypatch, capsys, delta, publish_peak
):
    import hashlib
    import json
    import subprocess
    import embedded_archive_restore as bench

    archive = tmp_path / "backup.afe"
    digest = hashlib.sha256(b"backup.afe").hexdigest()
    profile_fixture.extend(
        [
            "--min-archive-bytes",
            str(archive.stat().st_size + delta),
            "--source-sha256",
            digest,
        ]
    )
    workers = []
    pin = bench.pin_inventory_file

    def fingerprint(*args):
        assert workers == ["restore", "reopen"]
        return pin(*args)

    monkeypatch.setattr(bench, "pin_inventory_file", fingerprint)

    def run(command, *, env, **kwargs):
        workers.append(command[2])
        assert env["ANTFLY_LIBRARY"] == str((tmp_path / "libantfly").resolve())
        assert command[command.index("--file-keyring") + 1] == str(
            (tmp_path / "recovery.json").resolve()
        )
        report = {
            "peak_rss_bytes": 128,
            "peak_through_verification_bytes": 128,
            "integrity_verified": True,
            "verified_table_rows": {"default": 1, "named": 1},
        }
        if command[2] == "restore":
            assert command[command.index("--source-sha256") + 1] == digest
            target = tmp_path / command[command.index("--destination-dir") + 1]
            target.mkdir()
            output = target / "target.aflite"
            output.write_bytes(b"restored")
            report.update(
                rows=2,
                value_bytes=4,
                restore_seconds=0.5,
                archive_restore_bytes_per_second=archive.stat().st_size / 0.5,
                peak_before_restore_bytes=4,
                restore_new_peak_bytes=124,
                peak_through_import_bytes=64,
                archive_bytes=archive.stat().st_size,
                restored_generation=bench.file_generation(output.lstat()),
                restored_file_bytes=output.stat().st_size,
                verified_source_sha256=digest,
                destination_denials=DESTINATION_DENIALS,
            )
        stderr = ""
        if command[2] == "restore":
            events = profile().splitlines()
            events[-1] = profile(peak=publish_peak).splitlines()[-1]
            stderr = "\n".join(events)
        return subprocess.CompletedProcess(command, 0, json.dumps(report), stderr)

    monkeypatch.setattr(subprocess, "run", run)
    if publish_peak > 64:
        # Still below the through-close limit. The import itself must cover
        # the last native phase, even without a separate verification limit.
        with pytest.raises(ValueError, match="peak_through_import_bytes"):
            bench.main()
        assert not capsys.readouterr().out
        return
    if delta:
        with pytest.raises(SystemExit, match="min-archive-bytes"):
            bench.main()
    else:
        bench.main()
    report = json.loads(capsys.readouterr().out)
    assert workers == ["restore", "reopen"]
    assert report["restore_rows_per_second"] == 4
    assert report["raw_value_restore_bytes_per_second"] == 16
    assert report["cold_peak_rss_bytes"] == 128
    assert report["archive_sha256"] == digest
    assert (
        report["fixture_sha256"]
        == hashlib.sha256((tmp_path / "fixture.json").read_bytes()).hexdigest()
    )
    assert report["library_sha256"] == hashlib.sha256(b"libantfly").hexdigest()
    assert report["archive_size_check"] == {
        "min_archive_bytes": len("backup.afe"),
        "minimum_bytes": len("backup.afe") + delta,
        "passed": not delta,
    }
    assert report["memory_check"]["passed"]


@pytest.mark.parametrize(
    "drift",
    [
        "libantfly",
        "backup.afe",
        "recovery.json",
        "archive-key.json",
        "fixture.json",
        "archive_bytes",
        "restore",
        "reopen",
        "denials_missing",
        "denials_changed",
        "missing_table",
        "wrong_reader_count",
        "wrong_growth",
        "wrong_order",
    ],
)
def test_profile_rejects_stale_or_incomplete_worker_results(
    profile_fixture, tmp_path, monkeypatch, drift
):
    import embedded_archive_restore as bench

    def changed(*args, **kwargs):
        if (tmp_path / drift).is_file():
            replacement = tmp_path / "new"
            replacement.write_text(drift)
            replacement.replace(tmp_path / drift)
        report = {
            "peak_rss_bytes": 80,
            "peak_before_restore_bytes": 55 if drift == "wrong_order" else 20,
            "peak_through_import_bytes": 40,
            "restore_new_peak_bytes": 81 if drift == "wrong_growth" else 60,
            "archive_bytes": len("backup.afe") + (drift == "archive_bytes"),
            "restored_file_bytes": 1,
            "integrity_verified": drift != "restore",
            "verified_table_rows": {"default": 1, "named": 1},
            "cold_reopen": {
                "integrity_verified": drift != "reopen",
                "verified_table_rows": {
                    "default": 1,
                    "named": True if drift == "wrong_reader_count" else 1,
                },
            },
        }
        if drift == "missing_table":
            del report["verified_table_rows"]["named"]
        if drift != "denials_missing":
            report["destination_denials"] = DESTINATION_DENIALS.copy()
            if drift == "denials_changed":
                report["destination_denials"]["archive_key"] = "FileNotFound"
        return report

    monkeypatch.setattr(bench, "profiled_restore", changed)
    with pytest.raises(
        ValueError,
        match="changed|archive size|integrity|destination key denials|inventory|peak growth|high-water",
    ):
        bench.main()


def test_archive_floor_checks_all_trials_at_a_gibibyte(capsys):
    import json
    from embedded_archive_restore import emit_report

    gib = 1 << 30
    report = {
        "trials": {
            "baseline": [{"archive_bytes": gib}],
            "candidate": [{"archive_bytes": gib - 1}, {"archive_bytes": gib + 1}],
        }
    }
    with pytest.raises(SystemExit, match="min-archive-bytes"):
        emit_report(report, None, paired=True, minimum=gib)
    assert (
        json.loads(capsys.readouterr().out)["archive_size_check"]["min_archive_bytes"]
        == gib - 1
    )
    for invalid in (None, True, -1, 0, 2.0):
        with pytest.raises(ValueError, match="byte count"):
            emit_report({"archive_bytes": invalid}, None, minimum=gib)
