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
import secrets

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
def test_directory_sparse_index_restore_and_cold_search(require_native, tmp_path, source_protected, target_protected):
    marker = "record-" + secrets.token_hex(24)
    source, target = tmp_path / "src", tmp_path / "dst"
    archive = tmp_path / "backup.afe"
    archive_ring = write_ring(tmp_path / "archive.json")

    def options(name, protected):
        opts = {"storage": af.Storage.DIRECTORY}
        if protected:
            ring = tmp_path / f"{name}.json"
            if not ring.exists():
                write_ring(ring)
            opts.update(directory_keyring=ring, directory_owner=name)
        return opts

    def search(table):
        result = table.search(
            {"embeddings": {"terms": {"indices": [7], "values": [1.0]}}, "indexes": ["terms"], "limit": 2}
        )
        return [hit["_id"] for hit in result["responses"][0]["hits"]["hits"]]

    def check(directory, protected):
        # Include journal and manifest sidecars as well as sealed sorted runs.
        files = [p for p in directory.rglob("*") if p.is_file()]
        exposed = [str(p.relative_to(directory)) for p in files if marker.encode() in p.read_bytes()]
        if protected:
            assert not exposed, exposed
        else:
            assert any("terms" in path for path in exposed), exposed

    src = options("source", source_protected)
    dst = options("target", target_protected)
    with af.open(source, **src) as root:
        root.create_table("reports", {})
        with root.open_table("reports") as table:
            table.add_index(
                {
                    "name": "terms",
                    "kind": "sparse_vector",
                    "config_json": json.dumps({"field": "sparse_embedding", "external": True}),
                }
            )
            table.batch(
                [
                    af.WriteIntent(
                        key=key,
                        value=json.dumps(
                            {"title": "report", "_embeddings": {"terms": {"indices": [7], "values": [weight]}}}
                        ).encode(),
                    )
                    for key, weight in [(marker, 3.0), ("runner-up", 2.0)]
                ],
                timestamp=1,
            )
            table.run_until_idle()
            assert search(table) == [marker, "runner-up"]
        root.backup_to_file(archive, keyring=archive_ring)
    check(source, source_protected)
    assert marker.encode() not in archive.read_bytes()
    with af.open(source, **src) as root, root.open_table("reports") as table:
        assert search(table) == [marker, "runner-up"]
    with af.open(target, **dst) as root:
        root.import_encrypted_file(archive, keyring=archive_ring)
    if source_protected:
        (tmp_path / "source.json").unlink()
    if target_protected:
        with pytest.raises(af.errors.AntflyError):
            af.open(target, storage=af.Storage.DIRECTORY, directory_keyring=archive_ring, directory_owner="target")
    with af.open(target, **dst) as root, root.open_table("reports") as table:
        assert search(table) == [marker, "runner-up"]
    check(target, target_protected)
