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
import secrets

import pytest
from test_file_encryption import write_ring

import antfly_embedded as af


@pytest.mark.parametrize("profile", [af.Profile.NATIVE, af.Profile.HOSTED])
@pytest.mark.parametrize("encrypted_source", [True, False], ids=["independent-keyrings", "plaintext-migration"])
def test_directory_graph_encryption_and_portable_restore(require_native, tmp_path, encrypted_source, profile, capfd):
    source = tmp_path / "source"
    destination = tmp_path / "restored"
    archive = tmp_path / "backup.afe"
    archive_ring = write_ring(tmp_path / "archive.json")
    source_opts = {"storage": af.Storage.DIRECTORY, "profile": profile}
    if encrypted_source:
        source_opts.update(directory_owner="source", directory_keyring=write_ring(tmp_path / "source.json"))
    target_opts = {
        "profile": profile,
        "storage": af.Storage.DIRECTORY,
        "directory_owner": "restored",
        "directory_keyring": write_ring(tmp_path / "restored.json"),
    }
    start = "source-" + secrets.token_hex(24)
    end = "target-" + secrets.token_hex(24)

    def verify_edges(table):
        outgoing = table.edges("links", start, "cites", af.GraphDirection.OUT)
        incoming = table.edges("links", end, "cites", af.GraphDirection.IN)
        assert [base64.b64decode(e["target_b64"]).decode() for e in outgoing] == [end]
        assert [base64.b64decode(e["source_b64"]).decode() for e in incoming] == [start]

    def verify_disk(directory, protected):
        for lane in ("forward", "reverse"):
            stores = list(directory.rglob(f"indexes/links/{lane}"))
            assert stores, lane
            files = [f for store in stores for f in store.rglob("*") if f.is_file()]
            assert files
            exposed = [f for f in files if any(key.encode() in f.read_bytes() for key in (start, end))]
            if protected:
                assert not exposed, exposed
                assert all((store / "wal.protection").is_file() for store in stores)
            else:
                assert exposed, lane
        if protected:
            for f in directory.rglob("*"):
                if f.is_file():
                    data = f.read_bytes()
                    for key in (start.encode(), end.encode()):
                        assert key not in data and base64.b64encode(key) not in data, f

    with af.open(source, **source_opts) as root:
        root.create_table("people", {})
        with root.open_table("people") as table:
            table.add_index({"name": "links", "kind": "graph", "config_json": "{}"})
            table.batch_json(
                {
                    "inserts": {start: {}, end: {}},
                    "graph_writes": [{"index_name": "links", "source": start, "target": end, "edge_type": "cites"}],
                    "sync_level": "full_index",
                }
            )
            verify_edges(table)
        root.backup_to_file(archive, keyring=archive_ring)
    verify_disk(source, encrypted_source)
    with af.open(source, **source_opts) as root, root.open_table("people") as table:
        verify_edges(table)
    if encrypted_source:
        (tmp_path / "source.json").unlink()
    with af.open(destination, **target_opts) as root:
        root.import_encrypted_file(archive, keyring=archive_ring)
    archive_ring.unlink()
    with af.open(destination, **target_opts) as root, root.open_table("people") as table:
        table.run_until_idle()
        verify_edges(table)
    verify_disk(destination, True)
    if profile == af.Profile.HOSTED:
        # Manual replay must work without trying to start resident workers
        # on the filesystem-only runtime, even after generation adoption.
        assert "MissingBackendRuntimeIo" not in capfd.readouterr().err
