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
    args = SimpleNamespace(
        secondary_searches=0, rows=65, lookups=65, value_bytes=33, searches=searches
    )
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
        {"text_active_segments": True},
        {"replay_target_sequence": None, "replay_applied_sequence": None},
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


def test_reopen_times_reads_before_status_loads_the_catalog(monkeypatch):
    import sys
    from contextlib import nullcontext
    import directory_primary_encryption as bench

    calls = []
    sdk = SimpleNamespace(
        OpenMode=SimpleNamespace(READONLY=1),
        open=lambda *a, **kw: nullcontext(object()),
    )
    monkeypatch.setitem(sys.modules, "antfly_embedded", sdk)
    monkeypatch.setattr(bench, "verify_lookups", lambda *a: calls.append("lookup"))

    def search(db, probes, latencies):
        calls.append("search")
        latencies.append(100)

    def secondary(*args):
        calls.append("secondary")
        return {}

    monkeypatch.setattr(bench, "verify_searches", search)
    monkeypatch.setattr(bench, "measure_secondary", secondary)
    monkeypatch.setattr(
        bench, "verified_segments", lambda *a: calls.append("segments") or 1
    )
    monkeypatch.setattr(bench, "verify_secondary", lambda *a: calls.append("replay"))
    metrics = bench.read(
        "db", {}, [], 1, [(1, "row")], profile_rows=1, secondary_searches=1
    )
    assert calls == [
        "lookup",
        "lookup",
        "search",
        "search",
        "secondary",
        "segments",
        "replay",
    ]
    assert metrics["reopened_segments"] == 1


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
        secondary_searches=0,
        rows=65,
        lookups=13,
        value_bytes=33,
        searches=17,
        repeat_reads=2,
        binary="cli",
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


@pytest.mark.parametrize(
    "managed, binary", [(False, "cli"), (False, None), (True, None)]
)
def test_all_unisolated_controls_require_full_index_coverage(
    tmp_path, monkeypatch, managed, binary
):
    import directory_primary_encryption as bench

    monkeypatch.setattr(bench, "storage_options", lambda *a, **kw: {})
    monkeypatch.setattr(bench, "build", lambda *a: {})

    def read(*args, profile_rows):
        assert profile_rows == 3
        return {"reopened_segments": 2}

    monkeypatch.setattr(bench, "read", read)
    result = bench.trial(
        tmp_path,
        managed,
        [{"a": {}, "b": {}}, {"c": {}}],
        [],
        binary,
        0,
        [("c", "term")],
    )
    assert result["reopened_segments"] == 2


def test_secondary_fixture_reconstructs_both_vectors_and_cross_batch_edges():
    from vector_fixture import vector_request

    args = SimpleNamespace(
        rows=65, value_bytes=8, secondary_searches=5, vector_dimensions=32, searches=0
    )
    batches = list(stream_batches(args))
    assert [len(b) for b in batches] == [32, 32, 1]
    rows = {key: doc for batch in batches for key, doc in batch.items()}
    for i, doc in enumerate(rows.values()):
        assert doc["_edges"]["links"]["next"] == [
            {"target": f"key-{(i + 1) % args.rows:05}"}
        ]
        for name in ("terms", "profiles"):
            assert (
                doc["_embeddings"][name]
                == vector_request(name, 32)(i)["embeddings"][name]
            )


@pytest.mark.parametrize("name", ["profiles", "terms", "links"])
@pytest.mark.parametrize(
    "fault",
    [
        {"catch_up_active": True},
        {"replay_target_sequence": 4},
        {"repair_degraded": True},
        {"load_error": "bad"},
        {"index_repair_id": 7},
        {"doc_count": 64},
    ],
)
def test_secondary_rejects_unready_or_short_indexes(name, fault):
    import json
    from directory_primary_encryption import verify_secondary
    from vector_fixture import vector_indexes

    catalog = [
        dict(name=n, kind=k, config_json=json.dumps(c))
        for n, (k, c) in vector_indexes(32).items()
    ]
    catalog.append(dict(name="links", kind="graph", config_json="{}"))
    indexes = [
        dict(
            **entry,
            doc_count=65,
            edge_count=65,
            replay_catch_up_required=False,
            catch_up_active=False,
            replay_target_sequence=3,
            replay_applied_sequence=3,
            repair_degraded=False,
        )
        for entry in catalog
    ]
    db = SimpleNamespace(
        status=lambda: {"stats": {"indexes": indexes}}, list_indexes=lambda: catalog
    )
    verify_secondary(db, 65, 32)
    target = next(index for index in indexes if index["name"] == name)
    target.update(fault)
    with pytest.raises(ValueError, match="incomplete"):
        verify_secondary(db, 65, 32)


def test_secondary_requires_correct_hits_and_both_edge_endpoints():
    import base64
    from directory_primary_encryption import secondary_pass

    hit = {"_id": "key-00000"}
    edge = {
        "edge_type": "next",
        "source_b64": base64.b64encode(b"key-00002"),
        "target_b64": base64.b64encode(b"key-00000"),
    }
    db = SimpleNamespace(
        search=lambda query: {"responses": [{"hits": {"hits": [hit]}}]},
        edges=lambda *args: [edge],
    )
    for name in ("profiles", "terms"):
        assert len(secondary_pass(db, [0], 3, 32, name)) == 1
        with pytest.raises(ValueError, match="search failed"):
            secondary_pass(db, [1], 3, 32, name)
    for name, i in (("outgoing", 2), ("incoming", 0)):
        assert len(secondary_pass(db, [i], 3, 32, name, 1)) == 1
        with pytest.raises(ValueError, match="edge failed"):
            secondary_pass(db, [1], 3, 32, name, 1)
    edge["source_b64"] = base64.b64encode(b"key-00001")
    with pytest.raises(ValueError, match="edge failed"):
        secondary_pass(db, [0], 3, 32, "incoming", 1)


def test_latency_percentiles_use_nearest_rank():
    from directory_primary_encryption import latency_metrics

    assert latency_metrics("first", [i * 1000000 for i in range(101, 0, -1)]) == {
        "first_p50_ms": 51,
        "first_p95_ms": 96,
        "first_p99_ms": 100,
    }


def test_fixture_keyrings_start_private_and_never_overwrite_existing_keys(tmp_path):
    import os
    from directory_primary_encryption import create_keyring, write_keyring

    path = tmp_path / "writer.json"
    prior = os.umask(0)
    try:
        write_keyring(path, "writer")
    finally:
        os.umask(prior)
    assert path.stat().st_mode & 0o777 == 0o600
    expected = path.read_bytes()
    with pytest.raises(FileExistsError):
        create_keyring(path, b"replacement")
    assert path.read_bytes() == expected


@pytest.mark.parametrize("wrong_pass", [None, "first", "repeat"])
def test_mixed_directory_reads_distinguish_recovery_and_default_recall(
    monkeypatch, wrong_pass
):
    import base64
    import sys
    import directory_primary_encryption as bench
    from vector_fixture import vector_request

    direction = SimpleNamespace(OUT=0, IN=1)
    monkeypatch.setitem(
        sys.modules, "antfly_embedded", SimpleNamespace(GraphDirection=direction)
    )
    n, dims = 3, 8
    calls = []

    def search(query):
        (name,) = query["indexes"]
        exact = query.get("search_effort") == 1.0
        request = vector_request(name, dims, exact=exact)
        i = next(i for i in range(n) if query == request(i))
        if name == "profiles":
            if exact:
                phase = "first" if len(calls) < n else "repeat"
                if phase == wrong_pass:
                    i = (i + 1) % n
            elif i == 0:
                i = 1  # A valid approximate miss, unlike an invalid ID.
        calls.append((name, exact))
        return {"responses": [{"hits": {"hits": [{"_id": bench.directory_key(i)}]}}]}

    def edges(index, key, edge, which):
        assert (index, edge) == ("links", "next")
        i = int(key.removeprefix("key-"))
        origin = i if which == direction.OUT else (i - 1) % n
        calls.append(("graph", which))
        return [
            {
                "edge_type": "next",
                "source_b64": base64.b64encode(bench.directory_key(origin).encode()),
                "target_b64": base64.b64encode(
                    bench.directory_key((origin + 1) % n).encode()
                ),
            }
        ]

    db = SimpleNamespace(search=search, edges=edges)
    if wrong_pass:
        with pytest.raises(ValueError, match="profiles search failed"):
            bench.measure_secondary(db, n, n, dims)
        return
    metrics = bench.measure_secondary(db, n, n, dims)
    assert calls == (
        [("profiles", True)] * (2 * n)
        + [("terms", False)] * (2 * n)
        + [("graph", direction.OUT)] * (2 * n)
        + [("graph", direction.IN)] * (2 * n)
        + [("profiles", False)] * n
    )
    assert metrics["dense_search_effort"] == 1.0
    assert metrics["default_dense_probes"] == n
    assert metrics["default_dense_self_hits"] == n - 1
    for name in ("profiles", "terms", "incoming", "outgoing"):
        for phase in ("first", "repeat"):
            assert metrics[f"{phase}_{name}_ms"] > 0


@pytest.mark.parametrize(
    "key", [None, "key-00003", "key-0", "00000", "key-+0000", "other"]
)
def test_default_recall_rejects_invalid_hits(key):
    from directory_primary_encryption import default_dense_self_hits

    db = SimpleNamespace(
        search=lambda _: {"responses": [{"hits": {"hits": [{"_id": key}]}}]}
    )
    with pytest.raises(ValueError, match="invalid dense result identity"):
        default_dense_self_hits(db, [0], 3, 8)


@pytest.mark.parametrize("changed", [None, "library", "cli", "invalid_peak"])
def test_pairs_pin_library_and_rewrap_cli(tmp_path, monkeypatch, capsys, changed):
    import json
    import sys
    from contextlib import nullcontext
    import directory_primary_encryption as bench

    monkeypatch.chdir(tmp_path)
    library = tmp_path / "library"
    binary = tmp_path / "cli"
    library.write_bytes(b"sdk")
    binary.write_bytes(b"cli")
    monkeypatch.setenv("ANTFLY_LIBRARY", "library")
    monkeypatch.setitem(
        sys.modules,
        "antfly_embedded._library",
        SimpleNamespace(find_library=lambda: bench.Path("library")),
    )
    monkeypatch.setattr(
        sys, "argv", ["bench", "--isolate", "--binary", "cli", "--trials", "2"]
    )
    calls = []

    def submit(worker, root, managed, args, phase):
        assert worker is bench.isolated_worker and args.binary == binary.resolve()
        assert bench.os.environ["ANTFLY_LIBRARY"] == str(library.resolve())
        calls.append((managed, phase))
        if changed in ("library", "cli") and phase == "recovery":
            # A same-content replacement must invalidate this generation too.
            original = tmp_path / changed
            replacement = tmp_path / "replacement"
            replacement.write_bytes(original.read_bytes())
            replacement.replace(original)
        peak = 0 if changed == "invalid_peak" and phase == "recovery" else len(calls)
        return SimpleNamespace(result=lambda: {f"{phase}_peak_rss_bytes": peak})

    monkeypatch.setattr(
        bench,
        "ProcessPoolExecutor",
        lambda **kw: nullcontext(SimpleNamespace(submit=submit)),
    )
    monkeypatch.setattr(bench, "rewrap", lambda root, cli: 3)
    if changed:
        reason = "invalid benchmark" if changed == "invalid_peak" else "changed during"
        with pytest.raises(ValueError, match=reason):
            bench.main()
        assert not capsys.readouterr().out
        return
    bench.main()
    reports = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [r["mode"] for r in reports] == ["plain", "managed"]
    assert reports[0]["worst_peak_rss_bytes"] == {"build": 9, "read": 10}
    assert reports[1]["worst_peak_rss_bytes"] == {"build": 6, "read": 7, "recovery": 8}
    assert reports[1]["median"]["recovery_peak_rss_bytes"] == 6.5
    assert calls == [
        (managed, phase)
        for managed in (False, True, True, False)
        for phase in (["build", "read", "recovery"] if managed else ["build", "read"])
    ]
    for report in reports:
        assert report["library_sha256"] == bench.archive_sha256(library)
        assert report["binary_sha256"] == bench.archive_sha256(binary)
        assert len(report["trials"]) == 2
