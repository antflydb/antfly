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

import base64
import hashlib
import json
import os
import secrets
import struct
import subprocess
import sys
from pathlib import Path

import pytest
from test_file_encryption import write_ring

import antfly_embedded as af


@pytest.mark.parametrize(
    ("source_protected", "target_protected"),
    [
        pytest.param(False, False, id="ordinary-control"),
        pytest.param(True, True, id="enrolled-directory"),
        pytest.param(False, True, id="plaintext-migration"),
    ],
)
def test_exact_vector_wal_and_manifest_recover_across_directory_owners(
    require_native, tmp_path, source_protected, target_protected
):
    marker = "vector-patient-" + secrets.token_hex(24)
    base_marker = "immutable-base-" + secrets.token_hex(24)
    recovery_marker = "recovery-" + secrets.token_hex(24)
    archive = tmp_path / "snapshot.afe"
    archive_key = write_ring(tmp_path / "archive.json")

    def mount(name, protected):
        opts = {"storage": af.Storage.DIRECTORY}
        if protected:
            opts.update(directory_owner=name, directory_keyring=write_ring(tmp_path / f"{name}.json"))
        return opts

    def vector(i):
        return base64.b64encode(struct.pack("<8f", *(i * (j + 1) + 0.317 for j in range(8)))).decode("ascii")

    def add(table, key, i):
        data = {"title": "measurement", "_embeddings": {"profiles": vector(i)}}
        table.batch([af.WriteIntent(key=key, value=json.dumps(data).encode())], timestamp=i)
        table.run_until_idle()

    def search(table, key, i):
        result = table.search({"embeddings": {"profiles": vector(i)}, "indexes": ["profiles"], "limit": 1})
        assert result["responses"][0]["hits"]["hits"][0]["_id"] == key

    def inspect(directory, key, i, protected):
        roots = [p for p in directory.rglob("vector-blocks") if (p / "CURRENT").is_file()]
        assert len(roots) == 1
        root = roots[0]
        assert (root / "CURRENT").read_bytes().startswith(b"AFVM") is protected
        postings = [p.read_bytes() for p in directory.rglob("*.afps")]
        assert postings
        segments_dir = next(directory.rglob("*.afps")).parent
        assert (segments_dir / "CURRENT").read_bytes().startswith(b"AFPM") is protected
        # A logical restore may retain a compatibility posting projection; only
        # an independently authoritative native generation publishes this receipt.
        authority_path = segments_dir / "AUTHORITY"
        if directory == source or authority_path.exists():
            authority = authority_path.read_bytes()
            assert len(authority) == 32 if protected else authority == b"antfly-hbc-native-v1\n"
        posting_wals = [p.read_bytes() for p in segments_dir.glob("*.afpw") if p.stat().st_size]
        assert all(b.startswith(b"AFPE") is protected for b in posting_wals)
        assert all(b.endswith(b"AFPS") for b in postings) is (not protected)
        assert any(base_marker.encode() in b for b in postings) is (not protected)
        blocks = [p.read_bytes() for p in root.glob("*.afvb")]
        assert blocks
        assert all(b.startswith(b"AFVBLK") for b in blocks) is (not protected)
        assert any(base_marker.encode() in b for b in blocks) is (not protected)
        logs = [p.read_bytes() for p in root.glob("*.afvw") if p.stat().st_size]
        assert logs
        assert all(b.startswith(b"AFVE") for b in logs) is protected
        assert any(key.encode() in b for b in logs) is (not protected)
        assert any(base64.b64decode(vector(i)) in b for b in logs) is (not protected)
        if directory == target:
            compatibility_runs = list(segments_dir.parent.glob("runs/*.tbl"))
            assert compatibility_runs
            assert any(base_marker.encode() in p.read_bytes() for p in compatibility_runs) is (not protected)
            files = [p for p in segments_dir.parent.rglob("*") if p.is_file()]
            if protected:
                assert all(
                    key.encode() not in p.read_bytes() and base_marker.encode() not in p.read_bytes() for p in files
                )

    source, target = tmp_path / "src", tmp_path / "dst"
    src, dst = mount("source", source_protected), mount("recovery", target_protected)
    with af.open(source, **src) as db:
        db.create_table("reports", {})
        with db.open_table("reports") as table:
            table.add_index(
                {
                    "name": "profiles",
                    "kind": "dense_vector",
                    "config_json": json.dumps(
                        {"field": "embedding", "dims": 8, "metric": "l2_squared", "algorithm": "hbc", "external": True}
                    ),
                }
            )
            add(table, base_marker, 1)
            add(table, marker, 2)
            search(table, marker, 2)
            inspect(source, marker, 2, source_protected)
        db.backup_to_file(archive, keyring=archive_key)
    with af.open(source, **src) as db, db.open_table("reports") as table:
        search(table, marker, 2)
    with af.open(target, **dst) as db:
        db.import_encrypted_file(archive, keyring=archive_key)
    if source_protected:
        (tmp_path / "source.json").unlink()
    with af.open(target, **dst) as db, db.open_table("reports") as table:
        search(table, marker, 2)
        add(table, recovery_marker, 3)
        search(table, recovery_marker, 3)
        inspect(target, recovery_marker, 3, target_protected)


def test_large_encrypted_vector_blocks_cold_search_and_restore(require_native, tmp_path):
    # Wide non-half-exact values make an individual row larger than one
    # authenticated page, even when the builder gives it a whole shard.
    dims = 1536
    marker = "immutable-vector-" + secrets.token_hex(24)
    archive = tmp_path / "cut.afe"
    backup_key = write_ring(tmp_path / "backup.json")
    src_key = write_ring(tmp_path / "source.json")
    dst_key = write_ring(tmp_path / "target.json")
    src, dst = tmp_path / "src", tmp_path / "dst"

    def vector(i):
        return base64.b64encode(struct.pack(f"<{dims}f", *((j % 31 + i * 0.317) / 13 for j in range(dims)))).decode()

    def search_and_inspect(path, keyring, owner):
        with af.open(path, storage=af.Storage.DIRECTORY, directory_keyring=keyring, directory_owner=owner) as db:
            with db.open_table("reports") as table:
                result = table.search({"embeddings": {"profiles": vector(3)}, "indexes": ["profiles"], "limit": 1})
                assert result["responses"][0]["hits"]["hits"][0]["_id"] == f"{marker}-3"
            blocks = list(path.rglob("*.afvb"))
            assert any(p.stat().st_size > 4096 for p in blocks)
            assert all(marker.encode() not in p.read_bytes() for p in blocks)
            assert all(not p.read_bytes().startswith(b"AFVBLK") for p in blocks)
            postings = [p.read_bytes() for p in path.rglob("*.afps")]
            assert postings
            assert all(marker.encode() not in b and not b.endswith(b"AFPS") for b in postings)

    with af.open(src, storage=af.Storage.DIRECTORY, directory_keyring=src_key, directory_owner="writer") as db:
        db.create_table("reports", {})
        with db.open_table("reports") as table:
            table.add_index(
                {
                    "name": "profiles",
                    "kind": "dense_vector",
                    "config_json": json.dumps(
                        {
                            "field": "embedding",
                            "dims": dims,
                            "metric": "l2_squared",
                            "algorithm": "hbc",
                            "external": True,
                        }
                    ),
                }
            )
            table.batch(
                [
                    af.WriteIntent(
                        key=f"{marker}-{i}",
                        value=json.dumps({"title": "measurement", "_embeddings": {"profiles": vector(i)}}).encode(),
                    )
                    for i in range(8)
                ],
                timestamp=1,
            )
            table.run_until_idle()
        db.backup_to_file(archive, keyring=backup_key)
    search_and_inspect(src, src_key, "writer")
    with af.open(dst, storage=af.Storage.DIRECTORY, directory_keyring=dst_key, directory_owner="recovery") as db:
        db.import_encrypted_file(archive, keyring=backup_key)
    (tmp_path / "source.json").unlink()
    search_and_inspect(dst, dst_key, "recovery")


def test_paged_vector_metadata_restores_prior_archive(require_native, tmp_path):
    previous = os.environ.get("ANTFLY_PAGED_POSTINGS_LIBRARY")
    if not previous:
        pytest.skip("set ANTFLY_PAGED_POSTINGS_LIBRARY to the v13 embedded library")
    prior = str(Path(previous).resolve())
    src, dst = tmp_path / "source", tmp_path / "destination"
    source_key = write_ring(tmp_path / "writer.json")
    destination_key = write_ring(tmp_path / "target.json")
    archive_key = write_ring(tmp_path / "backup.json")
    archive = tmp_path / "backup.afe"
    env = {**os.environ, "ANTFLY_LIBRARY": prior}
    build = """
import base64, json, struct, sys
import antfly_embedded as af

path, key, archive, archive_key = sys.argv[1:]
with af.open(path, storage=af.Storage.DIRECTORY, directory_keyring=key, directory_owner="writer") as db:
    db.create_table("reports", {})
    with db.open_table("reports") as table:
        config = dict(field="embedding", dims=16, metric="l2_squared", algorithm="hbc", external=True)
        table.add_index(dict(name="profile", kind="dense_vector", config_json=json.dumps(config)))
        writes = []
        for i in range(12):
            vector = base64.b64encode(struct.pack("<16f", *(i + j / 10 for j in range(16)))).decode()
            row = {"title": "measurement", "_embeddings": {"profile": vector}}
            writes.append(af.WriteIntent(key=f"row{i}", value=json.dumps(row).encode()))
        table.batch(writes, timestamp=1)
        table.run_until_idle()
    db.backup_to_file(archive, keyring=archive_key)
"""
    subprocess.run(
        [sys.executable, "-c", build, str(src), str(source_key), str(archive), str(archive_key)],
        env=env,
        check=True,
    )
    source_key.unlink()
    with af.open(
        dst, storage=af.Storage.DIRECTORY, directory_keyring=destination_key, directory_owner="recovery"
    ) as db:
        db.import_encrypted_file(archive, keyring=archive_key)
    archive.unlink()
    archive_key.unlink()
    vector = base64.b64encode(struct.pack("<16f", *(4 + j / 10 for j in range(16)))).decode()
    with af.open(
        dst, storage=af.Storage.DIRECTORY, directory_keyring=destination_key, directory_owner="recovery"
    ) as db:
        with db.open_table("reports") as table:
            result = table.search({"embeddings": {"profile": vector}, "indexes": ["profile"], "limit": 1})
            assert result["responses"][0]["hits"]["hits"][0]["_id"] == "row4"

    def digests():
        return {p.relative_to(dst): hashlib.sha256(p.read_bytes()).digest() for p in dst.rglob("*") if p.is_file()}

    before = digests()
    refuse = """
import sys
import antfly_embedded as af
try:
    with af.open(sys.argv[1], storage=af.Storage.DIRECTORY, directory_keyring=sys.argv[2], directory_owner="recovery"):
        pass
except af.errors.AntflyError as exc:
    assert "InvalidDirectoryCredentials" in str(exc), str(exc)
else:
    raise AssertionError("the previous writer accepted the new directory format")
"""
    subprocess.run([sys.executable, "-c", refuse, str(dst), str(destination_key)], env=env, check=True)
    assert digests() == before
