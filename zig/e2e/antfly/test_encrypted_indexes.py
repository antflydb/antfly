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

"""Authenticate physical index files on stopped encrypted replicas."""

from pathlib import Path

import pytest

with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
    from recovery import encrypted_indexes


def test_dense_audit_accounts_for_payloads_without_current(tmp_path, monkeypatch):
    active = tmp_path / "live/posting-segments"
    retired = tmp_path / "old/posting-segments"
    for directory in (active, retired):
        directory.mkdir(parents=True)
    (active / "CURRENT").touch()
    segment = retired / "segment-7.afps"
    segment.write_bytes(b"retained")
    (active / "wal-1.afpw").write_bytes(b"live")
    extra = retired / "wal-1.afpw"
    extra.touch()
    seen = []

    def verify(binary, primary, owner, ring, name, command, path, *args):
        seen.append((command, path))
        if command == "index-control":
            return {
                "control_cipher": "aes256-gcm",
                "segments": [],
                "sealed_extents": [],
                "active_extent": {"generation": 1, "committed_bytes": 1},
            }
        if command == "index-wal":
            if path == extra:
                assert args == (
                    "hbc_posting",
                    "1",
                    "--frames-only",
                    "--index-name",
                    "dense",
                )
                return {
                    "format": "directory_index_wal_frames",
                    "aes256_gcm_records": 1,
                    "generation": 1,
                    **extra_fields,
                }
            assert args[2] == "1"
            return {
                "format": "directory_index_wal",
                "committed_bytes": 1,
                "aes256_gcm_records": 1,
            }
        assert args == ("hbc_posting_segment", "7", "dense")
        return {"index_cipher": "aes256-gcm", "artifact_id": 7}

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")
    assert ("index-artifact", segment) in seen
    assert ("index-wal", extra) not in seen
    extra.write_bytes(b"no control")
    extra_fields = {}
    encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")
    assert ("index-wal", extra) in seen
    extra_fields["committed_bytes"] = 1
    with pytest.raises(AssertionError, match="wal-1.afpw"):
        encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")


@pytest.mark.parametrize("field", ["admission_checksum", "segment_checksum"])
def test_dense_audit_binds_authenticated_segment_to_control(
    tmp_path, monkeypatch, field
):
    store = tmp_path / "posting-segments"
    store.mkdir()
    (store / "CURRENT").touch()
    (store / "segment-9.afps").touch()
    descriptor = {"generation": 9, field: 7}

    def verify(binary, primary, owner, ring, name, command, path, *args):
        if command == "index-control":
            return {
                "control_cipher": "aes256-gcm",
                "segments": [descriptor],
                "sealed_extents": [],
                "active_extent": {"generation": 10, "committed_bytes": 0},
            }
        assert command == "index-artifact"
        return {"index_cipher": "aes256-gcm", "artifact_id": 9, field: 7}

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")
    descriptor[field] = 8
    with pytest.raises(AssertionError, match="segment-9.afps"):
        encrypted_indexes.verify_dense_postings(None, tmp_path, None, None, "dense")


def test_text_audit_covers_direct_and_repaired_generations(tmp_path, monkeypatch):
    segments = []
    for root in (tmp_path, tmp_path / ".repair-shadow-123-0"):
        segment = root / "indexes/full_text_index_v0/segments/1.seg"
        segment.parent.mkdir(parents=True)
        segment.touch()
        segments.append(segment)
    seen = []

    def verify(binary, primary, owner, ring, name, command, path, *args):
        assert command == "index-artifact"
        assert args == ("text_segment", "1", "full_text_index_v0")
        seen.append(path)
        return {"index_cipher": "aes256-gcm", "artifact_id": 1}

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    encrypted_indexes.verify_text_segments(None, tmp_path, None, None)
    assert sorted(segments) == seen


def test_replacement_graph_rejects_stale_reverse_entries():
    edge = encrypted_indexes.GraphEdge("source", "new", ("first", "second"))
    queries = edge.query()["graph_queries"]
    assert queries["forward"]["traverse"]["start"]["keys"] == ["source"]
    assert queries["reverse"]["traverse"]["start"]["keys"] == ["new"]
    results = {
        "forward": {"nodes": [{"key": "new"}]},
        "reverse": {"nodes": [{"key": "source"}]},
        "previous0": {"nodes": []},
        "previous1": {"nodes": []},
    }
    body = {"responses": [{"graph_results": results}]}
    assert edge.matches(body)
    for i, key in enumerate(edge.previous):
        name = f"previous{i}"
        assert queries[name]["traverse"]["start"]["keys"] == [key]
        nodes = results[name]["nodes"]
        nodes.append({"key": "source"})
        assert not edge.matches(body)
        nodes.clear()


def test_cleared_field_requires_empty_forward_and_reverse_probes():
    edge = encrypted_indexes.GraphEdge("seed", None, ("other-shard",))
    queries = edge.query(edge_type="parent")["graph_queries"]
    assert set(queries) == {"forward", "previous0"}
    for name, direction, key in (
        ("forward", "out", "seed"),
        ("previous0", "in", "other-shard"),
    ):
        traversal = queries[name]["traverse"]
        assert traversal["direction"] == direction
        assert traversal["start"]["keys"] == [key]
        assert traversal["edge_types"] == ["parent"]
    results = {name: {"nodes": []} for name in queries}
    body = {"responses": [{"graph_results": results}]}
    assert edge.matches(body)
    for name, key in (("forward", "other-shard"), ("previous0", "seed")):
        results[name]["nodes"].append({"key": key})
        assert not edge.matches(body)
        results[name]["nodes"].clear()
    with pytest.raises(ValueError):
        edge.documents()


@pytest.mark.parametrize(
    "field,other",
    [
        ("lane", "change_journal"),
        ("segment", 3),
        ("kind", "text_segment"),
        ("artifact_id", 5),
        ("lsm_scope", "graph_reverse"),
        ("format", "directory_index_control"),
    ],
)
def test_index_lsm_matches_receipt_to_physical_file(
    tmp_path, monkeypatch, field, other
):
    store = tmp_path / "retained/indexes/terms"
    (store / "wal").mkdir(parents=True)
    (store / "runs").mkdir()
    (store / "wal.protection").touch()
    (store / "wal/0002.log").touch()
    (store / "runs/0004.tbl").touch()
    reports = {
        "wal-segment": {
            "format": "directory_wal_segment",
            "lsm_scope": "sparse",
            "lane": "main",
            "segment": 2,
            "aes256_gcm_records": 0,
        },
        "index-artifact": {
            "format": "directory_index_artifact",
            "lsm_scope": "sparse",
            "kind": "lsm_run",
            "artifact_id": 4,
            "index_cipher": "aes256-gcm",
        },
    }

    def verify(binary, primary, owner, ring, name, command, path, *args):
        return reports[command]

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    args = (None, tmp_path, None, None, "terms", "sparse")
    encrypted_indexes.verify_index_lsm(*args)
    for receipt in reports.values():
        if field in receipt:
            receipt[field] = other
    with pytest.raises(AssertionError):
        encrypted_indexes.verify_index_lsm(*args)
