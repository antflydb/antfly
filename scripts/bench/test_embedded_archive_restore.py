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

from embedded_archive_restore import parse_profile


def profile():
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
        f"antfly_lite_restore phase={name} ns={n} rss_bytes=4 peak_rss_bytes=9 file_bytes={size or 'null'}"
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


@pytest.mark.parametrize(
    "stderr",
    [
        "",
        profile().rsplit("\n", 1)[0],
        profile().replace("runUntilIdle", "unknown"),
        profile().replace("file_bytes=4096", "file_bytes=null"),
        profile().replace("rss_bytes=4", "rss_bytes=-1"),
    ],
)
def test_profile_rejects_missing_or_invalid_evidence(stderr):
    with pytest.raises(ValueError):
        parse_profile(stderr)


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
    for invalid in ("", "failed_merges=-1"):
        with pytest.raises(ValueError, match="merge counter"):
            parse_profile(trace.replace("failed_merges=0", invalid))
    with pytest.raises(ValueError, match="merge counter"):
        parse_profile(trace.replace("runUntilIdle ns=4", "activate_image ns=4"))


def test_compare_alternates_fresh_processes_and_rejects_fixture_drift(
    tmp_path, monkeypatch
):
    import json
    import subprocess
    from embedded_archive_restore import compare

    baseline, candidate = tmp_path / "baseline", tmp_path / "candidate"
    baseline.write_bytes(b"old")
    candidate.write_bytes(b"new")
    for name in ("backup.afe", "fixture.json", "archive-key.json", "restore-key.json"):
        (tmp_path / name).write_text("test")

    order = []

    def run(command, *, env, **kwargs):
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
                        "peak_through_import_bytes",
                        "peak_through_verification_bytes",
                        "peak_rss_bytes",
                        "archive_restore_bytes_per_second",
                        "restored_file_bytes",
                    ),
                    len(order),
                )
            ),
            profile(),
        )

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(ValueError, match="distinct"):
        compare(tmp_path, baseline, baseline, 1)
    result = compare(tmp_path, baseline, candidate, 2)
    assert order == [
        str(p.resolve()) for p in (baseline, candidate, candidate, baseline)
    ]
    assert result["median"]["baseline"]["peak_rss_bytes"] == 2.5
    for metrics in result["median"].values():
        assert metrics["stage_primary_ns"] == 1
        assert metrics["peak_through_primary_bytes"] == 9
        assert metrics["staged_primary_file_bytes"] == 4096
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
        }
        if mode != "compare":
            return row
        return {
            "trials": {
                "baseline": [{"peak_rss_bytes": 100}],
                "candidate": [{"peak_rss_bytes": 8}, row, {"peak_rss_bytes": 8}],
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
        monkeypatch.setattr(bench, "profiled_restore", run)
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
    sys.argv[-1] = "0"
    with pytest.raises(SystemExit) as error:
        bench.main()
    assert error.value.code == 2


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
