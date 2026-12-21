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


def test_recovery_reader_requires_successor_only(tmp_path):
    import directory_primary_encryption as bench

    (tmp_path / "writer.json").write_text("{}")
    with pytest.raises(ValueError, match="writer key still available"):
        bench.recovery_options(tmp_path)


def test_rotation_preserves_index_coverage():
    from directory_primary_encryption import recovery_metrics

    before = {"reopened_segments": 4, "first_searches_ms": 1.2}
    assert recovery_metrics(before, dict(before, first_searches_ms=3.5)) == {
        "recovery_reopened_segments": 4,
        "recovery_first_searches_ms": 3.5,
    }
    for incomplete in ({}, {"reopened_segments": 3}):
        with pytest.raises(ValueError, match="segment count"):
            recovery_metrics(before, incomplete)


def test_rotation_does_not_discard_writer_if_index_bytes_changed(tmp_path, monkeypatch):
    import directory_primary_encryption as bench

    db = tmp_path / "db"
    db.mkdir()
    writer = tmp_path / "writer.json"
    writer.write_text("{}")
    key = db / "directory.key"
    key.write_bytes(b"old")
    segment = db / "segment"
    segment.write_bytes(b"original")
    monkeypatch.setattr(
        bench,
        "storage_options",
        lambda *args, **kwargs: dict(
            directory_keyring=writer, directory_owner="fixture"
        ),
    )

    def rotate(*args, **kwargs):
        key.write_bytes(b"new")
        segment.write_bytes(b"unexpected")

    monkeypatch.setattr(bench.subprocess, "run", rotate)
    with pytest.raises(ValueError, match="unexpected rotation inventory"):
        bench.rewrap(tmp_path, "antfly")
    assert writer.is_file()


def test_successor_repeats_all_probes_after_rewrap(tmp_path, monkeypatch):
    import directory_primary_encryption as bench

    calls = []
    args = SimpleNamespace(
        rows=65, lookups=13, value_bytes=33, searches=17, repeat_reads=2, binary="cli"
    )
    monkeypatch.setattr(
        bench,
        "storage_options",
        lambda *a, **kw: {"directory_keyring": tmp_path / "writer.json"},
    )
    monkeypatch.setattr(bench, "build", lambda *a: {})

    def read(db, opts, probes, repeats, searches, *, profile_rows):
        calls.append(
            (opts["directory_keyring"], probes, repeats, searches, profile_rows)
        )
        return {"reopened_segments": 2, "lookup_ms": len(calls)}

    monkeypatch.setattr(bench, "read", read)
    monkeypatch.setattr(bench, "rewrap", lambda *a: 3)
    probes, searches = sample_probes(args)
    result = bench.trial(
        tmp_path,
        True,
        list(stream_batches(args)),
        probes,
        args.binary,
        args.repeat_reads,
        searches,
    )
    assert calls == [
        (tmp_path / name, probes, 2, searches, 65)
        for name in ("writer.json", "recovery.json")
    ]
    assert (
        result["lookup_ms"] == 1
        and result["recovery_lookup_ms"] == 2
        and result["rewrap_ms"] == 3
    )
