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

from types import SimpleNamespace

import pytest
from directory_primary_encryption import (
    sample_probes,
    stream_batches,
    verified_segments,
)


@pytest.mark.parametrize("searches", [0, 65])
def test_streamed_fixture_matches_fresh_reader_probes(searches):
    args = SimpleNamespace(rows=65, lookups=65, value_bytes=33, searches=searches)
    batches = list(stream_batches(args))
    assert [len(batch) for batch in batches] == [32, 32, 1]
    rows = {key: doc for batch in batches for key, doc in batch.items()}
    probes, terms = sample_probes(args)
    assert dict(probes) == {k: v["value"] for k, v in rows.items()}
    assert dict(terms) == {k: v["term"] for k, v in rows.items() if "term" in v}


@pytest.mark.parametrize(
    "change",
    [
        {"doc_count": 64},
        {"replay_applied_sequence": 2},
        {"replay_catch_up_required": True},
        {"catch_up_active": True},
        {"repair_degraded": True},
        {"load_error": "CapacityUnavailable"},
        {"index_repair_id": 3},
        {"text_active_segments": 0},
    ],
)
def test_incomplete_reopen_cannot_report_query_timings(change):
    index = {
        "name": "full_text_index_v0",
        "kind": "full_text",
        "doc_count": 65,
        "replay_applied_sequence": 3,
        "replay_target_sequence": 3,
        "replay_catch_up_required": False,
        "catch_up_active": False,
        "repair_degraded": False,
        "text_active_segments": 2,
    }
    db = SimpleNamespace(status=lambda: {"stats": {"indexes": [index]}})
    assert verified_segments(db, 65) == 2
    index.update(change)
    with pytest.raises(ValueError, match="incomplete reopened text index"):
        verified_segments(db, 65)
