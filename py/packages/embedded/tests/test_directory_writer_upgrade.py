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

"""Run a published v0.3.12 writer independently of the frozen archive suite."""

import base64
import hashlib
import os
import platform
import shutil
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest
from directory_writer_fixture import HISTORICAL_DIRECTORY_ABI, stage_directory_replacement_with_live_writer
from test_file_encryption import write_ring

import antfly_embedded

pytestmark = pytest.mark.usefixtures("require_native")


# Digests of the extracted library, independently of the runner's input pin.
# Each Linux architecture has both a GNU and a default release archive.
PUBLISHED_LIBRARIES = {
    ("darwin", "arm64"): ("f08d60b9c5b66ac586fdfa7bee59790be61eccf62392c7b7ee5c76620eb7d1e0",),
    ("linux", "aarch64"): (
        "7dd6b5bd42187d096711e4b6a4bc2ad965d0a05ceb93a61a3938466c2ec7225b",
        "64c3d1a81f5fcb29d551f2ca6e81d7eaa6b6c5552c7ddecb4486d6e11abc9b56",
    ),
    ("linux", "x86_64"): (
        "3a3e1b4f2dd618dfc98d668532aa7765f637b977f10cb9befd9b2a63da6c89fb",
        "aeaff73f859c971357c17b4b5944dc728358dccef7e9edb47f87f623f2dd9e51",
    ),
}


def library_digest(path):
    with path.open("rb") as binary:
        return hashlib.file_digest(binary, "sha256").hexdigest()


@pytest.fixture
def previous():
    previous = os.environ.get("ANTFLY_EMBEDDED_V0312_LIBRARY")
    if not previous:
        pytest.skip("set ANTFLY_EMBEDDED_V0312_LIBRARY to the v0.3.12 embedded library")
    previous = Path(previous).resolve(strict=True)
    target = (sys.platform, platform.machine().lower())
    if target not in PUBLISHED_LIBRARIES:
        pytest.fail(f"no pinned v0.3.12 library for {target}")
    digest = library_digest(previous)
    if digest not in PUBLISHED_LIBRARIES[target]:
        pytest.fail(f"expected a published v0.3.12 library for {target}")
    yield previous
    assert library_digest(previous) == digest


def assert_writer_fenced(previous, live):
    # v0.3.12 understands graph replacement, but writes a separate v1
    # counter. The permanent floor must also survive the end of the job.
    released_writer = (
        HISTORICAL_DIRECTORY_ABI
        + r"""
lib.antfly_last_error_detail.restype = ctypes.c_char_p
code = lib.antfly_db_open_with_options(sys.argv[2].encode(), options, ctypes.byref(handle))
assert code != 0 and not handle.value, "released writer admitted after revision conversion"
detail = lib.antfly_last_error_detail()
assert detail == b"UnsupportedDatabaseReaderVersion", (code, detail)
"""
    )

    subprocess.run([sys.executable, "-c", released_writer, previous, live], check=True, timeout=30)


def test_v0312_directory_graph_encrypted_upgrade(tmp_path, previous):
    """Fence a released writer and recover its final write through index replacement and encryption."""
    live = tmp_path / "released"
    original = "releasedgraphmarigold0312"
    updated = "currentgraphcerulean"
    # Force at least two conversion commits and retain a released tombstone.
    options = stage_directory_replacement_with_live_writer(previous, live, original, extra_rows=257)
    assert_writer_fenced(previous, live)

    def verify(db, target):
        db.run_until_idle()
        assert db.lookup("source") == {"links": [target]}
        assert db.lookup("row-256") == {"ordinal": 256}
        with pytest.raises(antfly_embedded.NotFoundError):
            db.lookup("row-0")
        edges = db.edges("new", "source", "R", antfly_embedded.GraphDirection.OUT)
        assert [base64.b64decode(edge["target_b64"]).decode() for edge in edges] == [target]
        reverse = db.edges("new", target, "R", antfly_embedded.GraphDirection.IN)
        assert [base64.b64decode(edge["source_b64"]).decode() for edge in reverse] == ["source"]

    def assert_protected(path):
        payload = path.read_bytes()
        for marker in (original.encode(), updated.encode()):
            assert marker not in payload and base64.b64encode(marker) not in payload, path

    transfer = write_ring(tmp_path / "transfer.json")
    archive = tmp_path / "graph.afe"
    with antfly_embedded.open_with_options(live, options) as db:
        verify(db, original)
        db.backup_to_file(archive, keyring=transfer)
    assert_writer_fenced(previous, live)
    assert_protected(archive)
    shutil.rmtree(live)
    restored = tmp_path / "protected"
    directory_keyring = write_ring(tmp_path / "directory.json")
    target = antfly_embedded.OpenOptions(
        storage=antfly_embedded.Storage.DIRECTORY,
        profile=antfly_embedded.Profile.HOSTED,
        directory_owner="graph-upgrade",
        directory_keyring=directory_keyring,
    )
    with antfly_embedded.open_with_options(restored, target) as db:
        with pytest.raises(antfly_embedded.InvalidArgumentError, match="encrypted archive or wrapping key is invalid"):
            db.import_encrypted_file(archive, keyring=directory_keyring)
        with pytest.raises(antfly_embedded.NotFoundError):
            db.lookup("source")
        db.import_encrypted_file(archive, keyring=transfer)
    transfer.unlink()
    archive.unlink()
    with antfly_embedded.open_with_options(restored, target) as db:
        verify(db, original)
        db.batch_json({"inserts": {"source": {"links": [updated]}}})
        verify(db, updated)
    for wrong in (
        replace(target, directory_keyring=write_ring(tmp_path / "wrong.json")),
        replace(target, directory_owner="other-owner"),
    ):
        with pytest.raises(antfly_embedded.InvalidArgumentError, match="InvalidDirectoryCredentials"):
            antfly_embedded.open_with_options(restored, wrong).close()
    with antfly_embedded.open_with_options(restored, target) as db:
        verify(db, updated)
        assert not db.edges("new", original, "R", antfly_embedded.GraphDirection.IN)
    for path in restored.rglob("*"):
        if path.is_file():
            assert_protected(path)


@pytest.mark.parametrize("kind", ["document", "relational"])
def test_v0312_named_table_upgrade_fences_an_untouched_root(tmp_path, previous, kind):
    writer = (
        HISTORICAL_DIRECTORY_ABI
        + r"""
lib.antfly_db_create_table_json.argtypes = [ctypes.c_void_p, Slice, Slice]
lib.antfly_db_open_table.argtypes = [ctypes.c_void_p, Slice, ctypes.POINTER(ctypes.c_void_p)]
lib.antfly_db_sql_json.argtypes = [ctypes.c_void_p, Slice, ctypes.POINTER(Buffer)]
assert lib.antfly_db_open_with_options(sys.argv[2].encode(), options, ctypes.byref(handle)) == 0
buffers = []
def request(data):
    buffers.append(ctypes.create_string_buffer(data))
    return Slice(ctypes.cast(buffers[-1], ctypes.c_void_p), len(data))
def call(fn, db, payload):
    out = Buffer()
    try:
        code = fn(db, request(json.dumps(payload).encode()), ctypes.byref(out))
        assert code == 0, code
    finally:
        if out.ptr: lib.antfly_buffer_free(ctypes.byref(out))
try:
    if sys.argv[3] == "document":
        name = request(b"notes")
        assert lib.antfly_db_create_table_json(handle, name, request(b"{}")) == 0
        child = ctypes.c_void_p()
        assert lib.antfly_db_open_table(handle, name, ctypes.byref(child)) == 0
        try:
            call(lib.antfly_db_batch_json, child, {"inserts":{"only":{"label":"releasednamedhazel"}}})
        finally:
            lib.antfly_db_close(child)
    else:
        call(lib.antfly_db_sql_json, handle, {"statement":"CREATE TABLE entries (id BIGINT PRIMARY KEY, code TEXT)"})
finally:
    lib.antfly_db_close(handle)
"""
    )
    live = tmp_path / "named"
    subprocess.run([sys.executable, "-c", writer, previous, live, kind], check=True, timeout=45)
    options = antfly_embedded.OpenOptions(
        storage=antfly_embedded.Storage.DIRECTORY, profile=antfly_embedded.Profile.HOSTED
    )
    table_name = "notes" if kind == "document" else "entries"
    with antfly_embedded.open_with_options(live, replace(options, mode=antfly_embedded.OpenMode.READONLY)) as db:
        assert db.capabilities()["minimum_reader_version"] == 1
        archive = db.backup()
        assert archive.count(b"document_mutation_revision_v1:") == (1 if kind == "document" else 0)
    with antfly_embedded.open_with_options(live, options) as db:
        with db.open_table(table_name) as table:
            assert table.capabilities()["minimum_reader_version"] == 35
            if kind == "document":
                assert table.lookup("only") == {"label": "releasednamedhazel"}
        if kind == "relational":
            db.sql("INSERT INTO entries (_id,id,code) VALUES ('first',1,'newamber')")
        assert b"document_mutation_revision_v1:" not in db.backup()
    # Open only the root. The child owner and its runtime are gone.
    assert_writer_fenced(previous, live)
    with antfly_embedded.open_with_options(live, options) as db:
        assert db.capabilities()["minimum_reader_version"] == 35
        if kind == "document":
            with db.open_table(table_name) as table:
                assert table.lookup("only") == {"label": "releasednamedhazel"}
        else:
            assert db.sql("SELECT code FROM entries WHERE id=1")["rows"] == [["newamber"]]
