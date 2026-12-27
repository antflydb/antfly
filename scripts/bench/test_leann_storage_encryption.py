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

import leann_storage_encryption as bench
import pytest


@pytest.fixture
def trials(tmp_path, monkeypatch):
    binary = tmp_path / "leann-storage-bench"
    binary.write_bytes(b"first build")
    seen = []

    def run(_binary, directory, role, mode, rows, dims, queries):
        assert directory == tmp_path
        seen.append((role, mode))
        return {
            "role": role,
            "mode": mode,
            "rows": rows,
            "dims": dims,
            "queries": queries,
            "k": 10,
            "ranking_sha256": ("a" if role == "local" else "c") * 64,
            "vector_reads": 123 if role == "local" else 147,
            "graph_bytes": 1000 if mode == "plain" else 1100,
            "build_ns": len(seen),
            "sync_ns": 1,
            "reopen_ns": 2,
            "query_ns": 3,
            "peak_rss_bytes": 400,
        }

    monkeypatch.setattr(bench, "run_trial", run)
    return (binary, tmp_path, 2048, 32, 16, 2), seen


def test_balances_order_and_compares_all_processes(trials):
    args, seen = trials
    report = bench.compare(*args)
    assert seen == [
        (role, mode)
        for role in ("local", "replicated")
        for mode in ("plain", "encrypted", "encrypted", "plain")
    ]
    assert [r["build_ns"] for r in report["medians"]] == [2.5, 2.5, 6.5, 6.5]
    assert len(report["trials"]) == 8


@pytest.mark.parametrize(
    "change",
    [
        {"role": "local"},
        {"mode": "plain"},
        {"queries": 1},
        {"queries": 16.0},
        {"ranking_sha256": None},
        {"graph_bytes": 1010},
        {"peak_rss_bytes": 0},
        {"ranking_sha256": "b" * 64},
        {"vector_reads": 124},
    ],
)
def test_rejects_inconsistent_trial(trials, monkeypatch, change):
    args, _ = trials
    run = bench.run_trial

    def substitute(*params):
        result = run(*params)
        return result | change if result["build_ns"] == 6 else result

    monkeypatch.setattr(bench, "run_trial", substitute)
    with pytest.raises(ValueError):
        bench.compare(*args)


def test_rejects_rebuilt_executable(trials, monkeypatch):
    args, _ = trials
    run = bench.run_trial

    def replace(*params):
        args[0].write_bytes(b"rebuilt")
        return run(*params)

    monkeypatch.setattr(bench, "run_trial", replace)
    with pytest.raises(ValueError, match="executable changed"):
        bench.compare(*args)


def test_rejects_identical_binary_replacement_before_next_trial(trials, monkeypatch):
    args, seen = trials
    run = bench.run_trial

    def replace(binary, *rest):
        result = run(binary, *rest)
        if len(seen) == 1:
            replacement = binary.with_suffix(".new")
            replacement.write_bytes(binary.read_bytes())
            replacement.replace(binary)
        return result

    monkeypatch.setattr(bench, "run_trial", replace)
    with pytest.raises(ValueError, match="executable changed"):
        bench.compare(*args)
    assert len(seen) == 1


def test_peak_rss_is_the_largest_process_even_when_median_fits(trials, monkeypatch):
    args, _ = trials
    run = bench.run_trial
    gib = 1 << 30

    def outlier(*params):
        row = run(*params)
        if row["build_ns"] == 7:
            row["peak_rss_bytes"] = gib + 1
        return row

    monkeypatch.setattr(bench, "run_trial", outlier)
    report = bench.compare(*args)
    assert report["medians"][-1]["peak_rss_bytes"] < gib
    assert report["max_peak_rss_bytes"] == {
        "local": {"plain": 400, "encrypted": 400},
        "replicated": {"plain": 400, "encrypted": gib + 1},
    }
