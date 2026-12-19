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
