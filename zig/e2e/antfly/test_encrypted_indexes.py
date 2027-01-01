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

import hashlib
import shutil
from pathlib import Path

import pytest

with pytest.MonkeyPatch.context() as patch:
    patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
    from recovery import encrypted_indexes


@pytest.fixture
def probe_args(tmp_path):
    binary, ring = tmp_path / "antfly", tmp_path / "ring"
    binary.touch()
    ring.touch()
    return binary, tmp_path, "primary", ring


def test_dense_audit_accounts_for_payloads_without_current(
    tmp_path, monkeypatch, probe_args
):
    active = tmp_path / "indexes/dense/posting-segments"
    retired = tmp_path / ".repair-shadow-5/indexes/dense/posting-segments"
    for directory in (active, retired):
        directory.mkdir(parents=True)
    (active / "CURRENT").touch()
    (active / "segment-0.afps").touch()
    segment = retired / "segment-7.afps"
    segment.write_bytes(b"retained")
    (active / "wal-1.afpw").write_bytes(b"live")
    extra = retired / "wal-1.afpw"
    extra.touch()
    seen = []
    at_eof = True

    def verify(binary, primary, owner, ring, name, command, path, *args):
        seen.append((command, path))
        if command == "index-control":
            return {
                "kind": "hbc_posting",
                "control_cipher": "aes256-gcm",
                "segments": [{"generation": 0, "admission_checksum": 1}],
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
                    "kind": "hbc_posting",
                    "aes256_gcm_records": 1,
                    "generation": 1,
                    **extra_fields,
                }
            assert args[2:4] == ("--checkpoint-prefix", "1")
            return {
                "format": "directory_index_wal_frames",
                "kind": "hbc_posting",
                "generation": 1,
                "checkpoint_prefix": 1,
                "checkpoint_at_eof": at_eof,
                "aes256_gcm_records": 1,
            }
        generation = 7 if path == segment else 0
        assert args == ("hbc_posting_segment", str(generation), "dense")
        return {
            "kind": "hbc_posting_segment",
            "index_cipher": "aes256-gcm",
            "artifact_id": generation,
            "admission_checksum": 1,
        }

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    encrypted_indexes.verify_dense_postings(*probe_args, "dense")
    assert ("index-artifact", segment) in seen
    assert ("index-wal", extra) not in seen
    extra.write_bytes(b"no control")
    extra_fields = {}
    at_eof = False
    notes = {}
    pending = encrypted_indexes.verify_dense_postings(
        *probe_args, "dense", recovery_notes=notes
    )
    assert pending == {extra, active / "wal-1.afpw"}
    assert notes[extra]["serving_postings"] is False
    assert notes[active / "wal-1.afpw"]["serving_postings"] is True
    assert ("index-wal", extra) in seen
    extra_fields["committed_bytes"] = 1
    with pytest.raises(ValueError, match="wal-1.afpw"):
        encrypted_indexes.verify_dense_postings(*probe_args, "dense")

    # A torn replacement of the serving checkpoint cannot exempt an older
    # generation from authentication or make its WAL a committed extent.
    staged = active / "CURRENT.tmp-905"
    staged.write_bytes(b"partial")
    with pytest.raises(ValueError, match="wal-1.afpw"):
        encrypted_indexes.scan_interrupted_dense_postings(
            *probe_args, "dense", recovery_notes={}
        )
    extra_fields.clear()
    with pytest.raises(ValueError, match="unfinished vector publication"):
        encrypted_indexes.verify_dense_postings(*probe_args, "dense")
    seen.clear()
    interrupted_notes = {}
    interrupted = encrypted_indexes.scan_interrupted_dense_postings(
        *probe_args, "dense", recovery_notes=interrupted_notes
    )
    assert interrupted == set(interrupted_notes) == pending | {staged}
    assert ("index-artifact", segment) in seen
    for wal in pending:
        assert interrupted_notes[wal] == notes[wal]
    assert staged.read_bytes() == b"partial"


def test_dense_postings_use_physical_index_names(tmp_path, monkeypatch, probe_args):
    stores = {
        "dense": tmp_path / "indexes/dense/posting-segments",
        "other": tmp_path / ".repair-shadow-3/indexes/other/posting-segments",
    }
    for store in stores.values():
        store.mkdir(parents=True)
        (store / "CURRENT").touch()
        (store / "segment-0.afps").touch()
        (store / "wal-1.afpw").write_bytes(b"x")
    seen = set()

    def verify(binary, primary, owner, ring, name, command, path, *args):
        assert path.parent == stores[name]
        assert args[-1] == name
        seen.add((name, command))
        if command == "index-control":
            return dict(
                kind="hbc_posting",
                control_cipher="aes256-gcm",
                segments=[dict(generation=0, admission_checksum=1)],
                sealed_extents=[],
                active_extent=dict(generation=1, committed_bytes=1),
            )
        if command == "index-wal":
            return dict(
                kind="hbc_posting",
                generation=1,
                checkpoint_prefix=1,
                checkpoint_at_eof=True,
                aes256_gcm_records=1,
            )
        return dict(
            kind="hbc_posting_segment",
            artifact_id=0,
            admission_checksum=1,
            index_cipher="aes256-gcm",
        )

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    assert not encrypted_indexes.verify_dense_postings(*probe_args, "dense")
    assert seen == {
        (name, command)
        for name in stores
        for command in ("index-control", "index-artifact", "index-wal")
    }
    with pytest.raises(ValueError, match="incomplete vector checkpoint"):
        encrypted_indexes.verify_dense_postings(*probe_args, "dense", "absent")
    with pytest.raises(ValueError, match="missing dense data at canonical"):
        encrypted_indexes.verify_dense_postings(*probe_args, "dense", "other")
    (stores["other"] / "CURRENT").unlink()
    with pytest.raises(ValueError, match="incomplete vector checkpoint"):
        encrypted_indexes.verify_dense_postings(*probe_args, "dense", "other")


def test_dense_postings_require_an_owner_inside_the_primary(tmp_path):
    primary = tmp_path / "indexes/outer"
    store = primary / "posting-segments"
    store.mkdir(parents=True)
    (store / "CURRENT").touch()
    with pytest.raises(ValueError, match="posting index owner"):
        encrypted_indexes.native_vector_files(primary)


@pytest.mark.parametrize("field", ["admission_checksum", "segment_checksum"])
def test_dense_audit_binds_authenticated_segment_to_control(
    tmp_path, monkeypatch, field, probe_args
):
    store = tmp_path / "indexes/dense/posting-segments"
    store.mkdir(parents=True)
    (store / "CURRENT").touch()
    (store / "segment-9.afps").touch()
    descriptor = {"generation": 9, field: 7}

    def verify(binary, primary, owner, ring, name, command, path, *args):
        if command == "index-control":
            return {
                "kind": "hbc_posting",
                "control_cipher": "aes256-gcm",
                "segments": [descriptor],
                "sealed_extents": [],
                "active_extent": {"generation": 10, "committed_bytes": 0},
            }
        assert command == "index-artifact"
        return {
            "kind": "hbc_posting_segment",
            "index_cipher": "aes256-gcm",
            "artifact_id": 9,
            field: 7,
        }

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    encrypted_indexes.verify_dense_postings(*probe_args, "dense")
    descriptor[field] = 8
    with pytest.raises(ValueError, match="segment-9.afps"):
        encrypted_indexes.verify_dense_postings(*probe_args, "dense")


def test_text_audit_covers_direct_and_repaired_generations(
    tmp_path, monkeypatch, probe_args
):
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
        return {"kind": "text_segment", "index_cipher": "aes256-gcm", "artifact_id": 1}

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    encrypted_indexes.verify_text_segments(*probe_args)
    assert sorted(segments) == seen


@pytest.mark.parametrize("index", ["text", "dense"])
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing_selected_payload",
        "stale_pointer",
        "missing_manifest",
        "wrong_format",
        "wrong_generation",
        "retained_only",
    ],
)
def test_serving_payload_is_selected_by_the_authenticated_generation(
    tmp_path, monkeypatch, probe_args, index, fault
):
    canonical = tmp_path / "indexes" / index
    canonical.mkdir(parents=True)
    pointer = canonical / encrypted_indexes.ROOT_POINTER
    shadow = tmp_path / ".repair-shadow-5" / "indexes" / index
    shadow.mkdir(parents=True)
    manifest = shadow / encrypted_indexes.GENERATION
    if fault != "retained_only":
        pointer.touch()
    if fault != "missing_manifest":
        manifest.touch()
    digest = hashlib.sha256(
        shadow.relative_to(tmp_path).as_posix().encode()
    ).hexdigest()
    dense = index == "dense"
    if dense:
        lane = shadow / "posting-segments"
        lane.mkdir()
        (lane / "CURRENT").touch()
        (lane / "segment-1.afps").touch()
        (lane / "AUTHORITY").write_bytes(bytes(32))
    else:
        lane = shadow / "segments"
        lane.mkdir()
        (lane / "1.seg").touch()
    if fault != "retained_only":
        shutil.copytree(lane, canonical / lane.name)
    if fault == "missing_selected_payload":
        shutil.rmtree(lane)

    seen = set()

    def verify(binary, primary, owner, ring, name, command, path, *args):
        assert name == index
        seen.add(path)
        if path == pointer or path == manifest:
            kind = "active_index_root" if path == pointer else "index_generation"
            assert command == "index-artifact" and args == (kind, "0", name)
            wrong = fault == (
                "stale_pointer" if path == pointer else "wrong_generation"
            )
            return dict(
                format="directory_index_artifact",
                kind=kind,
                artifact_id=0,
                native_v2=not dense if fault == "wrong_format" else dense,
                index_cipher="aes256-gcm",
                target_sha256="f" * 64 if wrong else digest,
            )
        if command == "index-control":
            return dict(
                kind="hbc_posting",
                control_cipher="aes256-gcm",
                authority_sha256=hashlib.sha256(bytes(32)).hexdigest(),
                segments=[dict(generation=1, admission_checksum=7)],
                sealed_extents=[],
                active_extent=dict(generation=2, committed_bytes=0),
            )
        return dict(
            kind="hbc_posting_segment" if dense else "text_segment",
            artifact_id=1,
            index_cipher="aes256-gcm",
            admission_checksum=7,
        )

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    probe = (
        encrypted_indexes.verify_dense_postings
        if dense
        else encrypted_indexes.verify_text_segments
    )
    if fault is not None:
        with pytest.raises(ValueError):
            probe(*probe_args, index)
        return
    probe(*probe_args, index)
    member = "segment-1.afps" if dense else "1.seg"
    assert {pointer, manifest, canonical / lane.name / member, lane / member} <= seen
    if dense:
        (lane / "AUTHORITY").write_bytes(b"x" * 32)
        with pytest.raises(ValueError, match="posting authority differs"):
            probe(*probe_args, index)
        (lane / "AUTHORITY").unlink()
        with pytest.raises(ValueError, match="missing posting authority"):
            probe(*probe_args, index)


def _inventory_keys(rows):
    parents = {}
    for row in rows:
        key = Path(row["envelope"])
        if key not in parents:
            key.write_bytes(str(key.parent).encode())
            parents[key] = dict(
                format="directory_key",
                path=str(key),
                owner=str(key.parent),
                sha256=encrypted_indexes.file_sha256(key).hex(),
            )
        parent = parents[key]
        row.update(
            owner=parent["owner"],
            envelope_sha256=parent["sha256"],
            sha256=encrypted_indexes.file_sha256(Path(row["path"])).hex(),
        )
    return list(parents.values())


@pytest.mark.parametrize(
    "fault", ["missing", "duplicate", "owner", "index", "identity", "format", "payload"]
)
def test_text_inventory_requires_exact_replica_and_generation(tmp_path, fault):
    primaries = [tmp_path / node / "table-db" for node in ("a", "b")]
    copies = []
    for primary in primaries:
        for root in (primary, primary / ".repair-shadow-123-0"):
            path = root / "indexes/full_text_index_v0/segments/1.seg"
            path.parent.mkdir(parents=True)
            path.touch()
            copies.append(
                dict(
                    path=str(path),
                    envelope=str(primary / "directory.key"),
                    index_name="full_text_index_v0",
                    format="directory_index_artifact",
                    kind="text_segment",
                    artifact_id=1,
                )
            )
    parents = _inventory_keys(copies)
    encrypted_indexes.verify_text_inventory(primaries, copies + parents)
    if fault == "missing":
        copies.pop()
    elif fault == "duplicate":
        copies.append(copies[-1])
    elif fault == "owner":
        copies[-1]["envelope"] = copies[0]["envelope"]
    elif fault == "index":
        copies[-1]["index_name"] = "other"
    elif fault == "identity":
        copies[-1]["artifact_id"] = True
    elif fault == "payload":
        Path(copies[-1]["path"]).write_bytes(b"new segment")
    else:
        copies[-1]["format"] = "directory_index_control"
    with pytest.raises(ValueError):
        encrypted_indexes.verify_text_inventory(primaries, copies + parents)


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
    with pytest.raises(ValueError, match="graph recovery"):
        edge.matches({"responses": [{"error": "partial", "graph_results": results}]})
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


@pytest.fixture
def sparse_probe(tmp_path, monkeypatch):
    store = tmp_path / "retained/indexes/terms"
    (store / "wal").mkdir(parents=True)
    (store / "runs").mkdir()
    (store / "wal.protection").write_bytes(bytes(64))
    (store / "wal/index").write_bytes(bytes(16) + (1).to_bytes(8, "little") + bytes(44))
    (store / "wal/00000000000000000001.log").touch()
    (store / "runs/0004.tbl").touch()
    reports = {
        "wal-segment": {
            "format": "directory_wal_segment",
            "lsm_scope": "sparse",
            "index_name": "terms",
            "lane": "main",
            "segment": 1,
            "aes256_gcm_records": 0,
        },
        "index-artifact": {
            "format": "directory_index_artifact",
            "lsm_scope": "sparse",
            "index_name": "terms",
            "kind": "lsm_run",
            "artifact_id": 4,
            "index_cipher": "aes256-gcm",
        },
    }

    def verify(binary, primary, owner, ring, name, command, path, *args):
        if command == "manifest":
            return dict(
                format="directory_manifest_artifact",
                kind=args[0],
                index_name=name,
                lsm_scope="sparse",
                sequence=0,
                manifest_id=0,
                aes256_gcm_frames=0,
            )
        return reports[command]

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    return store, reports, verify


@pytest.mark.parametrize(
    "field,other",
    [
        ("aes256_gcm_records", True),
        ("aes256_gcm_records", -1),
        ("lane", "change_journal"),
        ("segment", 3),
        ("kind", "text_segment"),
        ("artifact_id", 5),
        ("lsm_scope", "graph_reverse"),
        ("format", "directory_index_control"),
    ],
)
def test_index_lsm_matches_receipt_to_physical_file(
    sparse_probe, field, other, probe_args
):
    retained, reports, _ = sparse_probe
    shutil.copytree(retained, probe_args[1] / "indexes/terms")
    args = (*probe_args, "terms", "sparse")
    encrypted_indexes.verify_index_lsm(*args)
    for receipt in reports.values():
        if field in receipt:
            receipt[field] = other
    with pytest.raises(ValueError):
        encrypted_indexes.verify_index_lsm(*args)


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "wrong_pointer",
        "wrong_generation",
        "missing_generation",
        "wrong_kind",
        "wrong_format",
        "unprotected_payload",
        "missing_active_payload",
        "missing_pointer",
        "missing_locator",
        "empty_direct",
    ],
)
def test_index_lsm_follows_authenticated_active_generation(
    tmp_path, monkeypatch, probe_args, sparse_probe, fault
):
    retained, _, verify = sparse_probe
    canonical = tmp_path / "indexes/terms"
    if fault == "empty_direct":
        shutil.copytree(retained, canonical)
        (canonical / "runs/0004.tbl").unlink()
    elif fault != "missing_locator":
        (canonical / "wal").mkdir(parents=True)
        (canonical / "runs").mkdir()
    active = tmp_path / ".repair-shadow-5/indexes/terms"
    # An unrelated, completely authenticated retained store must never
    # supply missing evidence for the selected generation.
    shutil.copytree(retained, active)
    pointer = canonical / encrypted_indexes.ROOT_POINTER
    generation = active / encrypted_indexes.GENERATION
    if fault not in ("missing_pointer", "missing_locator", "empty_direct"):
        pointer.touch()
    if fault != "missing_generation":
        generation.touch()
    if fault == "unprotected_payload":
        (canonical / "wal/00000000000000000001.log").write_bytes(b"data")
    if fault == "missing_active_payload":
        (active / "runs/0004.tbl").unlink()
    verified = set()

    def verify_with_controls(binary, primary, owner, ring, name, command, path, *args):
        if path not in (pointer, generation):
            return verify(binary, primary, owner, ring, name, command, path, *args)
        kind = "active_index_root" if path == pointer else "index_generation"
        assert command == "index-artifact" and args == (kind, "0", "terms")
        verified.add(path)
        digest = hashlib.sha256(b".repair-shadow-5/indexes/terms").hexdigest()
        if (fault == "wrong_pointer" and path == pointer) or (
            fault == "wrong_generation" and path == generation
        ):
            digest = "f" * 64
        return {
            "format": "directory_index_artifact",
            "kind": "lsm_run" if fault == "wrong_kind" else kind,
            "artifact_id": 0,
            "native_v2": fault == "wrong_format",
            "target_sha256": digest,
            "index_cipher": "aes256-gcm",
        }

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify_with_controls)
    args = (*probe_args, "terms", "sparse")
    if fault is None:
        encrypted_indexes.verify_index_lsm(*args)
        assert verified == {pointer, generation}
    else:
        with pytest.raises(ValueError):
            encrypted_indexes.verify_index_lsm(*args)


@pytest.mark.parametrize(
    "directory,kind",
    [("source-vectors", "source_vector"), ("vector-blocks", "exact_vector")],
)
@pytest.mark.parametrize(
    "fault",
    [
        None,
        "shard",
        "logical_bytes",
        "admission_checksum",
        "generation",
        "committed_bytes",
        "tail",
        "missing_end",
        "invalid_end",
        "wrong_prefix",
        "missing_prefix",
        "extra_commit",
        "missing",
    ],
)
def test_vector_audit_verifies_sealed_active_and_retained_files(
    tmp_path, monkeypatch, probe_args, directory, kind, fault
):
    posting = tmp_path / "indexes/dense/posting-segments"
    posting.mkdir(parents=True)
    (posting / "CURRENT").touch()
    (posting / "segment-0.afps").touch()
    store = tmp_path / directory
    store.mkdir()
    (store / "CURRENT").touch()
    (store / "block-2-3.afvb").touch()
    if kind == "source_vector":
        for control in ("SOURCE_DIRECTORY", "SOURCE_CHECKPOINT", "GC_DEADLINE"):
            (store / control).touch()
    for generation in (1, 2, 3):
        if generation != 2 or fault != "missing":
            (store / f"wal-{generation}.afvw").write_bytes(b"encrypted")
    seen = set()

    def verify(binary, primary, owner, ring, name, command, path, *args):
        if path.parent == posting:
            assert name == "dense"
            if command == "index-control":
                return dict(
                    kind="hbc_posting",
                    control_cipher="aes256-gcm",
                    segments=[dict(generation=0, admission_checksum=4)],
                    sealed_extents=[],
                    active_extent=dict(generation=1, committed_bytes=0),
                )
            return dict(
                kind="hbc_posting_segment",
                artifact_id=0,
                index_cipher="aes256-gcm",
                admission_checksum=4,
            )
        assert name is None
        seen.add(path.name)
        if command == "source-control":
            assert args == (path.name,)
            return dict(control_name=path.name, control_cipher="aes256-gcm")
        if command == "index-control":
            assert args == (kind,)
            return dict(
                kind=kind,
                control_cipher="aes256-gcm",
                segments=[
                    dict(generation=2, shard=3, admission_checksum=9, logical_bytes=32)
                ],
                sealed_extents=[dict(generation=2, committed_bytes=1)],
                active_extent=dict(generation=3, committed_bytes=8),
            )
        if command == "index-artifact":
            assert args == (kind + "_block", "2", "3")
            report = dict(
                kind=args[0],
                artifact_id=2,
                shard=3,
                admission_checksum=9,
                logical_bytes=32,
                index_cipher="aes256-gcm",
            )
            if fault in report:
                report[fault] += 1
            return report
        generation = int(path.stem.split("-")[1])
        selector = {1: "--frames-only", 2: "1", 3: "8"}[generation]
        if generation == 3:
            assert args == (kind, "3", "--checkpoint-prefix", "8")
            report = dict(
                kind=kind,
                generation=3,
                checkpoint_prefix=8,
                checkpoint_at_eof=fault != "tail",
                aes256_gcm_records=2,
            )
            if fault == "missing_end":
                del report["checkpoint_at_eof"]
            if fault == "invalid_end":
                report["checkpoint_at_eof"] = 1
            if fault == "wrong_prefix":
                report["checkpoint_prefix"] = 7
            if fault == "missing_prefix":
                del report["checkpoint_prefix"]
            if fault == "extra_commit":
                report["committed_bytes"] = 8
            return report
        assert args == (kind, str(generation), selector)
        report = dict(kind=kind, generation=generation, aes256_gcm_records=1)
        if generation != 1:
            report["committed_bytes"] = int(selector)
        if generation == 2 and fault in report:
            report[fault] = True if fault == "committed_bytes" else 3
        return report

    monkeypatch.setattr(encrypted_indexes, "_verify_index_file", verify)
    if fault and fault != "tail":
        with pytest.raises(ValueError, match="member|segment|WAL"):
            encrypted_indexes.verify_dense_postings(*probe_args, "dense")
    else:
        diagnostics = {}
        pending = encrypted_indexes.verify_dense_postings(
            *probe_args, "dense", recovery_notes=diagnostics
        )
        assert (store / "wal-3.afvw" in pending) == (fault == "tail")
        assert set(diagnostics) == pending
        for path, note in diagnostics.items():
            assert note["active_extent"] == {"generation": 3, "committed_bytes": 8}
            assert note["sealed_extents"] == [{"generation": 2, "committed_bytes": 1}]
            assert note["inode"] == path.stat().st_ino
            assert note["size"] == path.stat().st_size
            assert note["checkpoint_at_eof"] == (
                False if note["generation"] == 3 else None
            )
        assert seen == {path.name for path in store.iterdir()}

    # The writer may have died before renaming a complete or torn
    # checkpoint. The recovery scan cannot make an invalid WAL valid.
    staged = store / "CURRENT.tmp-905"
    staged.write_bytes(b"partial")
    with pytest.raises(ValueError, match="unfinished vector publication"):
        encrypted_indexes.verify_dense_postings(*probe_args, "dense")
    notes = {}
    seen.clear()
    if fault and fault != "tail":
        with pytest.raises(ValueError, match="member|segment|WAL"):
            encrypted_indexes.scan_interrupted_dense_postings(
                *probe_args, "dense", recovery_notes=notes
            )
    else:
        interrupted = encrypted_indexes.scan_interrupted_dense_postings(
            *probe_args, "dense", recovery_notes=notes
        )
        assert interrupted == set(notes) == pending | {staged}
        assert seen == {p.name for p in store.iterdir() if p != staged}
    assert staged.read_bytes() == b"partial"


@pytest.mark.parametrize(
    "suffix", ["", "01", "-1", "18446744073709551616", "9.partial"]
)
def test_recovery_rejects_unknown_vector_checkpoint_name(tmp_path, probe_args, suffix):
    store = tmp_path / "vector-blocks"
    store.mkdir()
    (store / ("CURRENT.tmp-" + suffix)).touch()
    with pytest.raises(ValueError, match="invalid vector checkpoint staging file"):
        encrypted_indexes.scan_interrupted_dense_postings(
            *probe_args, "dense", recovery_notes={}
        )


def test_recovery_requires_the_published_vector_checkpoint(tmp_path, probe_args):
    store = tmp_path / "vector-blocks"
    store.mkdir()
    sibling = store / "CURRENT.tmp-0"
    sibling.touch()
    with pytest.raises(ValueError, match="missing published vector checkpoint"):
        encrypted_indexes.scan_interrupted_dense_postings(
            *probe_args, "dense", recovery_notes={}
        )
    (store / "CURRENT").hardlink_to(sibling)
    with pytest.raises(ValueError, match="invalid vector checkpoint staging file"):
        encrypted_indexes.scan_interrupted_dense_postings(
            *probe_args, "dense", recovery_notes={}
        )


def test_stopped_vector_inventory_keeps_retired_segments_and_nonempty_wals(tmp_path):
    table = tmp_path / "table-db"
    envelope = str(table / "directory.key")
    rows = []
    for root in (table, table / ".repair-shadow-5-0"):
        store = root / "indexes/dense/posting-segments"
        store.mkdir(parents=True)
        if root == table:
            (store / "CURRENT").touch()
        (store / "segment-7.afps").write_bytes(b"segment")
        (store / "wal-1.afpw").write_bytes(b"tail")
        (store / "wal-2.afpw").touch()
    for path, identity in encrypted_indexes.native_vector_files(table).items():
        if path.name != "wal-2.afpw":
            rows.append(dict(identity, path=str(path), envelope=envelope))

    parents = _inventory_keys(rows)

    def check(items):
        encrypted_indexes.verify_vector_inventory([table], items + parents)

    check(rows)
    control = next(row for row in rows if Path(row["path"]).name == "CURRENT")
    authority = Path(control["path"]).with_name("AUTHORITY")
    authority.write_bytes(bytes(32))
    with pytest.raises(ValueError, match="digest"):
        check(rows)
    control["authority_sha256"] = encrypted_indexes.file_sha256(authority).hex()
    check(rows)
    authority.write_bytes(b"x" * 32)
    with pytest.raises(ValueError, match="digest"):
        check(rows)
    authority.unlink()
    with pytest.raises(ValueError, match="missing posting authority"):
        check(rows)
    del control["authority_sha256"]
    for index, row in enumerate(rows):
        with pytest.raises(ValueError, match="missing vector member"):
            check(rows[:index] + rows[index + 1 :])
        with pytest.raises(ValueError, match="unexpected vector member"):
            check(rows + [row])
        changed = rows.copy()
        changed[index] = dict(row, envelope=str(tmp_path / "directory.key"))
        with pytest.raises(ValueError, match="unexpected vector member"):
            check(changed)
        changed[index] = dict(row, index_name="other")
        with pytest.raises(ValueError, match="index_name"):
            check(changed)
        changed[index] = dict(row, sha256="00" * 32)
        with pytest.raises(ValueError, match="digest"):
            check(changed)


def test_sparse_inventory_reconciles_retained_generations(tmp_path):
    rows = []
    for root in (tmp_path, tmp_path / ".repair-shadow-1-0"):
        store = root / "indexes/terms"
        store.mkdir(parents=True)
        marker = store / "wal.protection"
        marker.write_bytes(bytes(64))
        rows.append(
            dict(
                format="directory_manifest_artifact",
                kind="wal_protection",
                path=str(marker),
                sequence=0,
                manifest_id=0,
                index_name="terms",
                lsm_scope="sparse",
                envelope=str(tmp_path / "directory.key"),
            )
        )
    parents = _inventory_keys(rows)
    verify = encrypted_indexes.verify_sparse_inventory
    verify([tmp_path], rows + parents)
    for i in range(len(rows)):
        with pytest.raises(ValueError, match="missing retained sparse"):
            verify([tmp_path], [rows[i]] + parents)
        with pytest.raises(ValueError, match="unexpected sparse"):
            verify([tmp_path], rows + [rows[i]] + parents)
    with pytest.raises(ValueError, match="audited primary"):
        verify([tmp_path], [rows[0], dict(rows[1], owner="other"), *parents])
    rows[-1]["lsm_scope"] = "graph_forward"
    with pytest.raises(ValueError, match="native lsm_scope"):
        verify([tmp_path], rows + parents)


def test_vector_inventory_binds_nested_frozen_owner(tmp_path):
    tmp_path = tmp_path / "table-db"
    frozen = tmp_path / ("frozen-archive-" + "ab" * 32)
    rows = []
    for owner in (tmp_path, frozen):
        store = owner / "indexes/vector-blocks"
        store.mkdir(parents=True)
        path = store / "CURRENT"
        path.touch()
        rows.append(
            dict(
                format="directory_index_control",
                kind="exact_vector",
                path=str(path),
                envelope=str(owner / "directory.key"),
            )
        )
    parents = _inventory_keys(rows)
    verify = encrypted_indexes.verify_vector_inventory
    verify([tmp_path, frozen], rows + parents)
    with pytest.raises(ValueError, match="missing frozen vector primary"):
        verify([tmp_path], rows[:1] + parents)
    with pytest.raises(ValueError, match="audited primary"):
        verify(
            [tmp_path, frozen],
            [
                rows[0],
                dict(rows[1], envelope_sha256=rows[0]["envelope_sha256"]),
                *parents,
            ],
        )
    rows[1]["envelope"] = rows[0]["envelope"]
    with pytest.raises(ValueError, match="unexpected vector member"):
        verify([tmp_path, frozen], rows + parents)
