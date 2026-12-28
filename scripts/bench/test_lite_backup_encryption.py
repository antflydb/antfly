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

import json
import sys
from pathlib import Path
from types import SimpleNamespace

import lite_backup_encryption as bench
import pytest
from lite_backup_encryption import DEFAULT_TEXT_INDEX, verified_text_count


def test_archive_rates_use_each_trials_size_and_elapsed_time():
    mib = 1024**2
    samples = {
        "afb": [
            {
                "archive_bytes": 3 * mib,
                "export": {"seconds": 1, "peak_rss_bytes": 120},
                "restore": {
                    "seconds": 2,
                    "peak_rss_bytes": 200,
                    "server_rss_sampled_peak_bytes": 900,
                },
                "verified_replica_rows": 24,
            },
            {
                "archive_bytes": 4 * mib,
                "export": {"seconds": 4, "peak_rss_bytes": 100},
                "restore": {
                    "seconds": 8,
                    "peak_rss_bytes": 220,
                    "server_rss_sampled_peak_bytes": 800,
                },
                "verified_replica_rows": 24,
            },
        ]
    }
    costs = bench.archive_operation_costs(samples, rows=8, value_bytes=mib // 4)
    assert costs["afb"]["export"] == {
        "seconds": 2.5,
        "archive_mib_per_second": 2,
        "rows_per_second": 5,
        "raw_value_mib_per_second": 1.25,
        "peak_rss_bytes": 120,
    }
    assert costs["afb"]["restore"] == {
        "seconds": 5,
        "archive_mib_per_second": 1,
        "rows_per_second": 2.5,
        "raw_value_mib_per_second": 0.625,
        "peak_rss_bytes": 220,
        "server_rss_sampled_peak_bytes": 900,
    }


def test_restore_only_and_archive_metadata_operations_stay_distinct():
    mib = 1024**2
    cost = {"seconds": 2, "peak_rss_bytes": 100}
    samples = {
        "baseline": [{"archive_bytes": mib, "restore": cost}],
        "candidate": [{"archive_bytes": mib, "restore": cost | {"seconds": 1}}],
    }
    costs = bench.archive_operation_costs(samples, rows=8, value_bytes=1024)
    assert set(costs["baseline"]) == {"restore"}
    assert costs["baseline"]["restore"]["rows_per_second"] == 4
    assert costs["candidate"]["restore"]["rows_per_second"] == 8

    archive = {"archive_bytes": mib, "export": cost, "restore": cost, "inspect": cost}
    samples = {"afb": [archive], "aes256-gcm": [archive | {"verify": cost}]}
    costs = bench.archive_operation_costs(samples, rows=8, value_bytes=1024)
    assert "verify" not in costs["afb"]
    assert (
        costs["aes256-gcm"]["verify"]
        == costs["afb"]["inspect"]
        == {
            "seconds": 2,
            "archive_mib_per_second": 0.5,
            "peak_rss_bytes": 100,
        }
    )


@pytest.mark.parametrize(
    "field, bad",
    [
        ("archive_bytes", 0),
        ("seconds", True),
        ("seconds", float("nan")),
        ("seconds", -1),
        ("peak_rss_bytes", 0),
        ("peak_rss_bytes", None),
        ("server_rss_sampled_peak_bytes", False),
    ],
)
def test_aggregate_cannot_hide_invalid_trial(field, bad):
    cost = {"seconds": 1, "peak_rss_bytes": 42, "server_rss_sampled_peak_bytes": 90}
    sample = {"archive_bytes": 4096, "restore": cost}
    invalid = (
        sample | {field: bad}
        if field == "archive_bytes"
        else sample | {"restore": cost | {field: bad}}
    )
    with pytest.raises(ValueError, match="invalid"):
        bench.archive_operation_costs({"afe": [sample, invalid, sample]}, 8, 128)


@pytest.fixture
def healthy_index():
    return {
        "name": DEFAULT_TEXT_INDEX,
        "kind": "full_text",
        "doc_count": 32768,
        "load_error": None,
        "index_repair_id": None,
        "repair_degraded": False,
    }


def test_complete_index_coverage(healthy_index):
    status = {"stats": {"indexes": [healthy_index]}}
    assert verified_text_count(status, 32768) == 32768


@pytest.mark.parametrize(
    "change",
    [
        {"doc_count": 32767},
        {"load_error": "CapacityUnavailable"},
        {"index_repair_id": 1},
        {"repair_degraded": True},
        {"name": "other"},
        {"kind": "dense_vector"},
    ],
)
def test_partial_index_cannot_qualify(healthy_index, change):
    status = {"stats": {"indexes": [healthy_index | change]}}
    with pytest.raises(ValueError, match=DEFAULT_TEXT_INDEX):
        verified_text_count(status, 32768)


class SearchFixture:
    def __init__(self):
        self.calls = 0
        self.ns = 0
        self.invalid = None

    def monotonic_ns(self):
        return self.ns

    def search(self, request):
        index = self.calls
        assert request["full_text_search"]["match"] == bench.index_term(index)
        self.calls += 1
        self.ns += self.calls * 1_000_000
        hits = [{"_id": str(index)}]
        if self.invalid == index:
            hits *= 2
        return {"responses": [{"hits": {"hits": hits}}]}


def test_query_latency_and_validated_throughput(monkeypatch):
    db = SearchFixture()
    monkeypatch.setattr(bench, "time", db)
    seconds, report = bench.measure_search_pass(db, range(100))
    assert seconds == 5.05
    assert report == {
        "queries_per_second": 100 / seconds,
        "first_query_ms": 1,
        "latency_samples": 100,
        "p50_ms": 50,
        "p95_ms": 95,
        "p99_ms": 99,
    }


def test_query_sampling_still_checks_every_result(monkeypatch):
    db = SearchFixture()
    monkeypatch.setattr(bench, "time", db)
    monkeypatch.setattr(bench, "MAX_LATENCY_SAMPLES", 1)
    seconds, report = bench.measure_search_pass(db, range(10))
    assert db.calls == 10
    assert report["queries_per_second"] == 10 / seconds
    assert report["latency_samples"] == 1
    assert report["p50_ms"] == report["p95_ms"] == report["p99_ms"]
    for index in range(10):
        broken = SearchFixture()
        broken.invalid = index
        with pytest.raises(ValueError, match=f"for document {index}"):
            bench.measure_search_pass(broken, range(10))


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "duplicate",
        "missing",
        "value",
        "term",
        "order",
        "extra",
        "alias",
        "unicode",
    ],
)
def test_full_verification_across_scan_boundaries(monkeypatch, fault):
    monkeypatch.setattr(bench, "fixture_page_size", lambda *_: 3)
    keys = sorted(map(str, range(12)))
    if fault == "duplicate":
        keys[3] = keys[2]
    elif fault == "missing":
        keys.pop()
    elif fault == "order":
        keys[2], keys[3] = keys[3], keys[2]
    elif fault == "extra":
        keys.insert(4, "12")
    elif fault == "alias":
        keys[0] = "00"
    elif fault == "unicode":
        keys[-1] = "９"
    cursor = 0

    def fetch(start, limit):
        nonlocal cursor
        assert start == (keys[cursor - 1] if cursor else "")
        page = []
        for key in keys[cursor : cursor + limit]:
            index = int(key)
            page.append(
                dict(
                    _id=key,
                    _source=dict(
                        payload=bench.fixture_payload(index, 15),
                        term=bench.index_term(index),
                    ),
                )
            )
        if cursor == 3 and fault in ("value", "term"):
            page[0]["_source"]["payload" if fault == "value" else "term"] = "changed"
        cursor += len(page)
        return page

    if fault:
        with pytest.raises(ValueError):
            bench.verify_fixture_pages(fetch, 12, 15, True)
    else:
        bench.verify_fixture_pages(fetch, 12, 15, True)
        assert cursor == 12


def test_fixture_pages_limit_large_values_to_one_row():
    assert bench.fixture_page_size(1024, 64) == 64
    assert bench.fixture_page_size(1024 * 1024, 64) == 2
    assert bench.fixture_page_size(8 * 1024 * 1024, 512) == 1


@pytest.fixture
def paired_kit(tmp_path, monkeypatch):
    """Exercise the real CLI orchestration without launching a process."""
    binary = tmp_path / "antfly"
    binary.write_bytes(b"tool")
    argv = [
        "bench",
        "--binary",
        str(binary),
        "--work-dir",
        str(tmp_path),
        "--compare-file-encryption",
        "--rows",
        "1",
        "--value-bytes",
        "4",
        "--repeats",
        "2",
    ]
    monkeypatch.setattr(sys, "argv", argv)
    calls = []

    def run(command, **kwargs):
        if "backup" in command:
            Path(command[command.index("--out") + 1]).write_bytes(b"retained")
        elif "init" in command:
            Path(command[command.index("init") + 1]).touch()
        elif "lookup" in command:
            assert kwargs.get("capture_output")
            reason = (
                "Unavailable" if "--file-keyring" in command else "LiteFileKeyRequired"
            )
            return SimpleNamespace(
                returncode=1,
                stdout=b"",
                stderr=f"antfly lite: failed (error.{reason})\n".encode(),
            )
        else:
            assert "batch" in command or "run-until-idle" in command

    def scan(command):
        assert "scan" in command
        return json.dumps(
            {
                "documents": [
                    {"_id": "0", "_source": {"payload": bench.fixture_payload(0, 4)}}
                ]
            }
        )

    def measure(command):
        assert "restore" in command
        calls.append(command)
        Path(command[command.index("--out") + 1]).write_bytes(b"restored")
        return {"seconds": 1.0, "peak_rss_bytes": 20 if len(calls) == 3 else 10}

    monkeypatch.setattr(bench.subprocess, "run", run)
    monkeypatch.setattr(bench.subprocess, "check_output", scan)
    monkeypatch.setattr(bench, "measure", measure)
    return argv, calls


@pytest.mark.parametrize("probe", ["absent", "source-key.json", "key.json"])
@pytest.mark.parametrize(
    "failure", ["success", "signal", "argument", "output", "other"]
)
def test_destination_requires_actual_key_denial(
    paired_kit, monkeypatch, capsys, probe, failure
):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from recovery.evidence import VerificationError

    run = bench.subprocess.run

    def fault(command, **kwargs):
        result = run(command, **kwargs)
        if "lookup" in command:
            key = (
                Path(command[command.index("--file-keyring") + 1]).name
                if "--file-keyring" in command
                else "absent"
            )
            if key == probe:
                if failure == "output":
                    result.stdout = b"unexpected document"
                elif failure == "other":
                    result.stderr = b"antfly lite: failed (error.CorruptInput)\n"
                else:
                    result.returncode = {"success": 0, "signal": -9, "argument": 2}[
                        failure
                    ]
        return result

    monkeypatch.setattr(bench.subprocess, "run", fault)
    with pytest.raises((ValueError, VerificationError), match="rejection") as caught:
        bench.main()
    assert "unexpected document" not in str(caught.value)
    assert not capsys.readouterr().out


def test_restored_generation_must_survive_verification(paired_kit, monkeypatch):
    scan = bench.subprocess.check_output

    def replace(command):
        result = scan(command)
        target = Path(command[command.index("scan") + 1])
        if target.name == "restored.aflite":
            fresh = target.with_suffix(".new")
            fresh.write_bytes(target.read_bytes())
            fresh.replace(target)
        return result

    monkeypatch.setattr(bench.subprocess, "check_output", replace)
    with pytest.raises(ValueError, match="restored Lite file changed"):
        bench.main()


@pytest.mark.parametrize(
    "drift", [None, "source.aflite", "key.json", "destination-key.json"]
)
def test_archive_formats_use_one_protected_fixture(
    paired_kit, monkeypatch, capsys, drift
):
    argv, calls = paired_kit
    argv[argv.index("--compare-file-encryption")] = "--compare-archive-formats"
    original = bench.measure

    def measure(command, *, stdout=None):
        if "restore" in command:
            return original(command)
        if "verify" in command:
            archive = Path(command[command.index("--input") + 1])
            stdout.write(
                json.dumps(
                    dict(
                        cipher="aes256-gcm",
                        size_bytes=archive.stat().st_size,
                        sha256=bench.archive_sha256(archive),
                    )
                ).encode()
            )
        else:
            assert "backup" in command
            source = Path(command[command.index("backup") + 1])
            archive = Path(command[command.index("--out") + 1])
            archive.write_bytes(b"archive")
            if drift and not calls:
                path = source.parent / drift
                fresh = path.with_suffix(".new")
                fresh.write_bytes(path.read_bytes())
                fresh.replace(path)
        return {"seconds": 1.0, "peak_rss_bytes": 10}

    monkeypatch.setattr(bench, "measure", measure)
    if drift:
        with pytest.raises(ValueError, match="Lite source or keyring changed"):
            bench.main()
        assert not capsys.readouterr().out
        return
    bench.main()
    report = json.loads(capsys.readouterr().out)
    assert report["encrypted_source_and_destination"]
    assert report["verified_values_per_output"] == report["rows"] == 1
    assert [row["format"] for row in report["samples"]] == ["afb", "afe", "afe", "afb"]
    assert ["verify" in row for row in report["samples"]] == [False, True, True, False]


@pytest.mark.parametrize("field", ["restore", "--keyring", "executable"])
def test_pair_rejects_replacement_before_next_restore(paired_kit, monkeypatch, field):
    _, calls = paired_kit
    original = bench.measure

    def swapped(command):
        cost = original(command)
        if len(calls) == 1:
            path = Path(
                command[0 if field == "executable" else command.index(field) + 1]
            )
            replacement = path.with_suffix(".new")
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
        return cost

    monkeypatch.setattr(bench, "measure", swapped)
    with pytest.raises(ValueError, match="changed"):
        bench.main()
    assert len(calls) == 1


@pytest.mark.parametrize("minimum,limit", [(8, 20), (9, 20), (8, 19)])
def test_paired_checks_report_results_even_on_failure(
    paired_kit, capsys, minimum, limit
):
    argv, calls = paired_kit
    argv.extend(
        ["--min-archive-bytes", str(minimum), "--max-peak-rss-bytes", str(limit)]
    )
    if minimum == 8 and limit == 20:
        bench.main()
    else:
        with pytest.raises(SystemExit):
            bench.main()
    report = json.loads(capsys.readouterr().out)
    assert len(calls) == 4
    assert report["archive_size_check"] == {
        "minimum_bytes": minimum,
        "min_archive_bytes": 8,
        "passed": minimum <= 8,
    }
    assert report["memory_check"] == {
        "limit_bytes": limit,
        "max_peak_rss_bytes": 20,
        "passed": limit >= 20,
    }


def test_large_archive_qualification_excludes_companions_and_counts_each_worker():
    gib = 1 << 30
    samples = [
        {
            "archive_file_bytes": gib + n,
            "archive_bytes": gib + n + 200,
            "restore": {"peak_rss_bytes": gib - n},
            "indexed_read": {"process_peak_rss_bytes": gib + n},
        }
        for n in (-1, 0)
    ]
    checks = bench.restore_checks({"samples": samples}, gib, gib, gib)
    assert checks["archive_size_check"] == {
        "minimum_bytes": gib,
        "min_archive_bytes": gib - 1,
        "passed": False,
    }
    assert checks["memory_check"]["max_peak_rss_bytes"] == gib + 1
    assert not checks["memory_check"]["passed"]
    assert checks["cold_reopen_memory_check"]["max_peak_rss_bytes"] == gib
    assert checks["cold_reopen_memory_check"]["passed"]


def test_build_control_does_not_set_candidate_peak():
    report = {
        "archive_bytes": 8,
        "samples": [
            {"build": "candidate", "peak_rss_bytes": 10},
            {"build": "baseline", "peak_rss_bytes": 11},
        ],
    }
    assert bench.restore_checks(report, None, 10, None)["memory_check"]["passed"]


@pytest.mark.parametrize("bad", [None, True, 0, -1, 1.0])
def test_missing_or_invalid_archive_and_reader_evidence(bad):
    trial = {"archive_file_bytes": bad, "indexed_read": {"process_peak_rss_bytes": bad}}
    for thresholds in ((1, None, None), (None, None, 1)):
        with pytest.raises(ValueError, match="byte count"):
            bench.restore_checks({"samples": [trial]}, *thresholds)


@pytest.mark.parametrize(
    "flags",
    [
        ["--min-archive-bytes", "0"],
        ["--max-peak-rss-bytes", "-1"],
        ["--max-cold-reopen-rss-bytes", "1"],
        ["--rotation", "--max-peak-rss-bytes", "1"],
    ],
)
def test_invalid_restore_checks_fail_before_setup(paired_kit, flags):
    argv, calls = paired_kit
    argv.remove("--compare-file-encryption")
    argv.extend(flags)
    with pytest.raises(SystemExit) as error:
        bench.main()
    assert error.value.code == 2
    assert not calls


@pytest.mark.parametrize("incomplete", [False, True])
def test_cold_reader_runs_fingerprinted_sdk(
    paired_kit, healthy_index, monkeypatch, tmp_path, capsys, incomplete
):
    argv, calls = paired_kit
    argv.extend(["--index-searches", "1", "--max-cold-reopen-rss-bytes", "32"])
    library = tmp_path / "reader"
    library.write_bytes(b"library")
    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded._library",
        SimpleNamespace(find_library=lambda: library),
    )
    original_measure, original_scan = bench.measure, bench.subprocess.check_output
    readers = []

    def measure(command, *, env=None, stdout=None):
        if "--index-worker" not in command:
            return original_measure(command)
        readers.append(env["ANTFLY_LIBRARY"])
        receipt = {
            "queries_per_batch": 1,
            "first_batch_seconds": 0.01,
            "repeat_batch_seconds": 0.005,
            "first_pass": {"latency_samples": 1, "p95_ms": 9},
            "repeat_pass": {"latency_samples": 1, "p95_ms": 4},
        }
        if incomplete and len(readers) == 3:
            del receipt["first_pass"]
        stdout.write(json.dumps(receipt).encode())
        return {"peak_rss_bytes": 32}

    def scan(command):
        if "status" in command:
            return json.dumps(
                {"stats": {"indexes": [dict(healthy_index, doc_count=1)]}}
            )
        page = json.loads(original_scan(command))
        page["documents"][0]["_source"]["term"] = bench.index_term(0)
        return json.dumps(page)

    monkeypatch.setattr(bench, "measure", measure)
    monkeypatch.setattr(bench.subprocess, "check_output", scan)
    if incomplete:
        with pytest.raises(ValueError, match="first"):
            bench.main()
        assert len(readers) == 3 and not capsys.readouterr().out
        return
    bench.main()
    report = json.loads(capsys.readouterr().out)
    assert report["reader_library_sha256"] == bench.archive_sha256(library)
    assert readers == [str(library.resolve())] * len(calls) and len(calls) == 4
    assert report["cold_reopen_memory_check"]["passed"]
