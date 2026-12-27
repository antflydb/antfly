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
