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
import json
import secrets
import struct

import pytest
from test_file_encryption import DirectoryOptions, write_ring

import antfly_embedded as af


@pytest.mark.parametrize(
    ("source_protected", "target_protected", "profile"),
    [
        pytest.param(False, False, af.Profile.NATIVE, id="ordinary-control"),
        pytest.param(True, True, af.Profile.NATIVE, id="enrolled-directory"),
        pytest.param(False, True, af.Profile.HOSTED, id="hosted-plaintext-migration"),
        pytest.param(True, True, af.Profile.HOSTED, id="hosted-independent-keyrings"),
    ],
)
@pytest.mark.parametrize("name", ["default", "reports"])
@pytest.mark.parametrize("stream", [True, False], ids=["encrypted-stream", "memory"])
def test_directory_leann_store_restore_and_cold_search(
    require_native, tmp_path, source_protected, target_protected, profile, name, stream
):
    marker = "predicate-" + secrets.token_hex(24)
    archive = tmp_path / "backup.afe"
    image = None
    archive_ring = write_ring(tmp_path / "archive.json")

    def mount(owner, protected):
        opts: DirectoryOptions = {"storage": af.Storage.DIRECTORY, "profile": profile}
        if protected:
            opts.update(directory_owner=owner, directory_keyring=write_ring(tmp_path / f"{owner}.json"))
        return opts

    def vector(i):
        raw = struct.pack("<8f", *(float((i * (j + 3)) % 17) + (i % 5) * 0.01 for j in range(7)), i * 0.05)
        return base64.b64encode(raw).decode("ascii")

    def search(table):
        result = table.search({"embeddings": {"profiles": vector(7)}, "indexes": ["profiles"], "limit": 1})
        assert result["responses"][0]["hits"]["hits"][0]["_id"] == marker

    def check(directory, protected):
        graphs = list(directory.rglob("leann.store"))
        assert len(graphs) == 1
        persisted = graphs[0].read_bytes()
        assert persisted.startswith(b"LEANNSTR") is (not protected)
        assert (marker.encode() in persisted) is (not protected)

    source, target = tmp_path / "source", tmp_path / "target"
    src, dst = mount("writer", source_protected), mount("recovery", target_protected)
    with af.open(source, **src) as db:
        if name != "default":
            db.create_table(name, {})
        with db.open_table(name) as table:
            table.add_index(
                {
                    "name": "profiles",
                    "kind": "dense_vector",
                    "config_json": json.dumps(
                        {
                            "field": "embedding",
                            "dims": 8,
                            "metric": "l2_squared",
                            "external": True,
                            "algorithm": "leann",
                        }
                    ),
                }
            )
            table.batch(
                [
                    af.WriteIntent(
                        key=marker if i == 7 else f"row-{i}",
                        value=json.dumps({"title": "report", "_embeddings": {"profiles": vector(i)}}).encode(),
                    )
                    for i in range(270)
                ],
                timestamp=1,
            )
            table.run_until_idle()
            search(table)
        if stream:
            db.backup_to_file(archive, keyring=archive_ring)
        else:
            image = db.backup()
    check(source, source_protected)
    with af.open(source, **src) as db, db.open_table(name) as table:
        search(table)
    with af.open(target, **dst) as db:
        if stream:
            db.import_encrypted_file(archive, keyring=archive_ring)
            archive.unlink()
            archive_ring.unlink()
        else:
            assert image is not None
            db.import_backup(image)
            del image
    if source_protected:
        (tmp_path / "writer.json").unlink()
    with af.open(target, **dst) as db, db.open_table(name) as table:
        search(table)
    check(target, target_protected)
