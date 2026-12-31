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

"""Concurrency and threading-contract tests, mirroring
go/pkg/embedded/concurrency_cgo_test.go.

libantfly is ANTFLY_THREADING_SERIALIZED: any thread may call any function
on a handle concurrently. Writes on one handle queue behind each other
instead of failing with Busy; Close waits for in-flight calls; calls after
Close raise InvalidArgumentError.
"""

from __future__ import annotations

import os
import queue
import random
import shutil
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path

import pytest

import antfly_embedded
from antfly_embedded._sql import SQLStateError

pytestmark = pytest.mark.usefixtures("require_native")


def test_threading_mode_is_serialized(tmp_path: Path) -> None:
    assert antfly_embedded.threading_mode() == antfly_embedded.THREADING_SERIALIZED
    with antfly_embedded.create(tmp_path / "threading.aflite", no_sync=True) as db:
        caps = db.capabilities()
        assert caps["threading"] == "serialized"


@pytest.mark.parametrize("manual", [True, False])
def test_encrypted_first_ranked_snapshot_admission(tmp_path: Path, manual: bool) -> None:
    from test_file_encryption import write_ring

    create = antfly_embedded.create_hosted if manual else antfly_embedded.create
    query = {"full_text_search": {"match": {"field": "body", "text": "first publication"}}, "limit": 5}
    published = {**query, "consistency": {"mode": "published"}}
    with create(tmp_path / "first.aflite", file_keyring=write_ring(tmp_path / "first.keys")) as db:
        db.batch([antfly_embedded.WriteIntent("doc:first", b'{"body":"first publication"}')], 1)
        if manual:
            # No worker can advance this connection. Neither request is
            # allowed to manufacture an empty result while replay is pending.
            for request in (query, published):
                with pytest.raises(antfly_embedded.BusyError, match="IndexRebuilding"):
                    db.search(request)
            db.run_until_idle()
        # The native connection has to give its publisher a chance to
        # acquire the gate. The caller does not drain it or poll for success.
        for request in (query, published):
            (response,) = db.search(request)["responses"]
            assert response["consistency"] == {"mode": "published", "read_revision": 1}
            assert response["freshness"] == {"target_revision": 1, "caught_up": True}
            (hit,) = response["hits"]["hits"]
            assert hit["_id"] == "doc:first" and hit["_source"] == {"body": "first publication"}
        # A later generation may legitimately have no matches. Admission
        # waits for a usable publication, never for a nonempty result.
        db.batch([antfly_embedded.WriteIntent("doc:first", delete=True)], 2)
        db.run_until_idle()
        (empty,) = db.search(published)["responses"]
        assert empty["consistency"] == {"mode": "published", "read_revision": 2}
        assert empty["freshness"] == {"target_revision": 2, "caught_up": True}
        assert empty["hits"]["hits"] == []


def test_concurrent_calls_on_one_handle(tmp_path: Path) -> None:
    db = antfly_embedded.create(tmp_path / "concurrent.aflite", no_sync=True)
    try:
        writers, writes_per_writer, readers = 4, 25, 4
        errors_q: queue.Queue[str] = queue.Queue()
        stop = threading.Event()
        counter_lock = threading.Lock()
        counter = {"value": 0}

        def next_timestamp() -> int:
            with counter_lock:
                counter["value"] += 1
                return counter["value"]

        def run_writer(w: int) -> None:
            for i in range(writes_per_writer):
                key = f"doc:w{w}:{i}"
                value = f'{{"body":"concurrent writer {w} item {i}"}}'.encode()
                try:
                    db.batch([antfly_embedded.WriteIntent(key=key, value=value)], next_timestamp())
                except Exception as exc:  # noqa: BLE001
                    errors_q.put(f"batch {key}: {exc!r}")
                    return

        search_request = {"full_text_search": {"match": {"field": "body", "text": "concurrent writer"}}, "limit": 5}
        scan_request = {"from": "doc:w", "to": "doc:x", "include_documents": True, "limit": 20}

        def run_reader() -> None:
            while not stop.is_set():
                try:
                    db.search(search_request)
                    db.stats()
                    db.scan(scan_request)
                    try:
                        db.lookup("doc:w0:0")
                    except antfly_embedded.NotFoundError:
                        pass
                except Exception as exc:  # noqa: BLE001
                    errors_q.put(f"reader: {exc!r}")
                    return

        def run_maintainer() -> None:
            while not stop.is_set():
                try:
                    db.run_until_idle()
                    db.delete_index("no_such_index")
                except Exception as exc:  # noqa: BLE001
                    errors_q.put(f"maintainer: {exc!r}")
                    return

        writer_threads = [threading.Thread(target=run_writer, args=(w,)) for w in range(writers)]
        reader_threads = [threading.Thread(target=run_reader) for _ in range(readers)]
        maintainer_thread = threading.Thread(target=run_maintainer)

        for t in writer_threads:
            t.start()
        for t in reader_threads:
            t.start()
        maintainer_thread.start()

        for t in writer_threads:
            t.join()
        stop.set()
        for t in reader_threads:
            t.join()
        maintainer_thread.join()

        collected = []
        while not errors_q.empty():
            collected.append(errors_q.get())
        assert not collected, "\n".join(collected)

        db.run_until_idle()
        for w in range(writers):
            for i in range(writes_per_writer):
                key = f"doc:w{w}:{i}"
                got = db.lookup(key, raw=True)
                assert f"item {i}".encode() in got, f"lookup {key} = {got!r}"
    finally:
        db.close()


def test_close_races_in_flight_calls(tmp_path: Path) -> None:
    db = antfly_embedded.create(tmp_path / "close-race.aflite", no_sync=True)
    db.batch([antfly_embedded.WriteIntent(key="doc:close", value=b'{"body":"close race"}')], 1)

    closed_seen = {"count": 0}
    seen_lock = threading.Lock()
    unexpected: list[str] = []

    def run_reader() -> None:
        while True:
            try:
                db.lookup("doc:close")
            except antfly_embedded.InvalidArgumentError:
                with seen_lock:
                    closed_seen["count"] += 1
                return
            except Exception as exc:  # noqa: BLE001
                unexpected.append(repr(exc))
                return

    reader_threads = [threading.Thread(target=run_reader) for _ in range(8)]
    for t in reader_threads:
        t.start()
    time.sleep(0.02)

    closer_threads = [threading.Thread(target=db.close) for _ in range(3)]
    for t in closer_threads:
        t.start()
    for t in closer_threads:
        t.join()
    for t in reader_threads:
        t.join()

    assert not unexpected, "\n".join(unexpected)
    assert closed_seen["count"] == 8, f"{closed_seen['count']} of 8 readers observed the closed handle"
    with pytest.raises(antfly_embedded.InvalidArgumentError):
        db.stats()


def test_validation_only_batch_leaves_documents_unchanged(tmp_path: Path) -> None:
    with antfly_embedded.create(tmp_path / "seed-plan.aflite") as db:
        db.batch_json({"inserts": {"existing": {"body": "before"}}})
        result = db.batch_json(
            {
                "validate_only": True,
                "inserts": {"new": {"body": "planned"}},
                "deletes": ["existing"],
            }
        )
        assert result == {"seeds": []}
        assert db.lookup("existing")["body"] == "before"
        with pytest.raises(antfly_embedded.NotFoundError):
            db.lookup("new")


def test_undeclared_artifact_seed_is_a_client_error(tmp_path: Path) -> None:
    with antfly_embedded.create(tmp_path / "invalid-seed.aflite", no_sync=True) as db:
        with pytest.raises(antfly_embedded.InvalidArgumentError, match="UnknownArtifactSeed"):
            db.batch_json({"inserts": {"doc": {"body": "x", "_artifacts": {"undeclared": {"value": "y"}}}}})


@pytest.mark.parametrize("remote_template", [False, True])
def test_chunk_counts_follow_the_current_source(tmp_path: Path, remote_template: bool) -> None:
    with antfly_embedded.create(tmp_path / "chunk-origins.aflite", no_sync=True) as db:
        source = {"template": "{{remoteText url=body}}"} if remote_template else {"field": "body"}
        first, changed = "first input", "a changed input"
        if remote_template:
            first, changed = "data:text/plain;base64,Zmlyc3QgaW5wdXQ=", "data:text/plain;base64,Y2hhbmdlZA=="
        db.add_enrichment({"kind": "chunk", "name": "pieces", **source, "chunk_size": 8})
        db.add_index({"name": "text", "kind": "full_text", "config_json": '{"chunk_name":"pieces"}'})
        for document, origin in [
            ({"body": first, "_chunks": {"pieces": []}}, "seeded"),
            ({"body": first, "other": True}, "seeded"),
            ({"body": changed}, "generated"),
        ]:
            db.batch_json({"inserts": {"doc": document}})
            db.run_until_idle()
            counts = next(entry for entry in db.artifact_origin_counts()["enrichments"] if entry["name"] == "pieces")
            assert counts[origin] == 1
            assert counts["seeded"] + counts["generated"] == 1


@pytest.mark.parametrize("no_sync", [False, True])
def test_independent_writable_connections(tmp_path: Path, no_sync: bool) -> None:
    path = tmp_path / "connections.aflite"
    with antfly_embedded.create(path, no_sync=no_sync) as first:
        with antfly_embedded.open(path, no_sync=no_sync) as second:
            first.batch_json({"inserts": {"first": {"body": "first"}}})
            assert second.lookup("first")["body"] == "first"
            second.batch_json({"inserts": {"second": {"body": "second"}}})
            assert first.lookup("second")["body"] == "second"
            first.close()
            second.batch_json({"inserts": {"after": {"body": "still open"}}})
            assert second.lookup("first")["body"] == "first"


def test_readonly_connection_observes_new_commits(tmp_path: Path) -> None:
    path = tmp_path / "readonly.aflite"
    with antfly_embedded.create(path, no_sync=True) as writer:
        writer.batch_json({"inserts": {"item": {"body": "before"}}})
        with antfly_embedded.open(path, mode=antfly_embedded.OpenMode.READONLY) as reader:
            assert reader.lookup("item")["body"] == "before"
            writer.batch_json({"inserts": {"item": {"body": "after"}}})
            assert reader.lookup("item")["body"] == "after"
            writer.create_table("new_table", {})
            assert "new_table" in reader.list_tables()


def test_readonly_snapshot_without_sidecar_in_readonly_directory(tmp_path: Path) -> None:
    source = tmp_path / "source.aflite"
    with antfly_embedded.create(source, no_sync=True) as db:
        db.sql("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)")
        db.sql("INSERT INTO items (id,name) VALUES (1, 'before')")
        db.run_until_idle()
    directory = tmp_path / "readonly"
    directory.mkdir()
    snapshot = directory / "snapshot.aflite"
    shutil.copyfile(source, snapshot)
    directory.chmod(0o555)
    try:
        with antfly_embedded.open(snapshot, mode=antfly_embedded.OpenMode.READONLY) as reader:
            assert reader.sql("SELECT name FROM items")["rows"] == [["before"]]
            assert list(directory.iterdir()) == [snapshot]
            cursor = reader.sql_cursor("SELECT name FROM items")
            try:
                # Installing a sidecar must respect existing inode readers
                # when the snapshot subsequently becomes writable.
                directory.chmod(0o755)
                with antfly_embedded.open(snapshot, no_sync=True) as writer:
                    with pytest.raises(antfly_embedded.BusyError):
                        writer.sql("UPDATE items SET name = 'after' WHERE id = 1")
                    # A second reader must not switch lock authorities while
                    # the first reader still owns the fallback inode fence.
                    with antfly_embedded.open(snapshot, mode=antfly_embedded.OpenMode.READONLY) as second:
                        assert second.sql("SELECT name FROM items")["rows"] == [["before"]]
                        # The old per-inode flock sidecar (`<db>.lock`) and
                        # its writer FIFO ticket directory (`<sidecar>.q`)
                        # are both replaced by the single shared lock
                        # region (`<db>.aflite-lock`, design doc §8.1/§8.7);
                        # neither of the old names is ever created anymore.
                        # The writer's own open above made the directory
                        # writable again, so it is this process -- not the
                        # second reader -- that lazily creates the region
                        # the moment it needs cross-process coordination;
                        # that file is now the legitimate lock authority.
                        assert not (directory / f"{snapshot.name}.lock").exists()
                        assert not (directory / f"{snapshot.name}.lock.q").exists()
                        assert set(directory.iterdir()) <= {snapshot, directory / f"{snapshot.name}.aflite-lock"}
                        with pytest.raises(antfly_embedded.BusyError):
                            writer.sql("UPDATE items SET name = 'after' WHERE id = 1")
                    assert cursor.fetch(10)["result"]["rows"] == [["before"]]
                    cursor.close()
                    reader.close()
                    writer.sql("UPDATE items SET name = 'after' WHERE id = 1")
                    with antfly_embedded.open(snapshot, mode=antfly_embedded.OpenMode.READONLY) as reopened:
                        assert reopened.sql("SELECT name FROM items")["rows"] == [["after"]]
            finally:
                cursor.close()
    finally:
        directory.chmod(0o755)


def test_table_handle_rebinds_and_rejects_recreated_table(tmp_path: Path) -> None:
    path = tmp_path / "table-connections.aflite"
    with antfly_embedded.create(path, no_sync=True) as first:
        first.create_table("items", {})
        with first.open_table("items") as table:
            with antfly_embedded.open(path, no_sync=True) as second:
                with second.open_table("items") as other:
                    other.batch_json({"inserts": {"item": {"body": "external"}}})
                assert table.lookup("item")["body"] == "external"
                table.batch_json({"inserts": {"local": {"body": "local"}}})
                with second.open_table("items") as other:
                    assert other.lookup("local")["body"] == "local"
                second.drop_table("items")
                second.create_table("items", {})
                with pytest.raises(antfly_embedded.InvalidArgumentError):
                    table.lookup("item")


def test_stale_table_handle_does_not_block_unrelated_drop(tmp_path: Path) -> None:
    path = tmp_path / "table-drop-identity.aflite"
    # Manual maintenance keeps refreshes driven by the calls below.
    options = antfly_embedded.OpenOptions(no_sync=True, profile=antfly_embedded.Profile.HOSTED)
    with antfly_embedded.create_with_options(path, options) as first:
        first.create_table("foo", {})
        with first.open_table("foo") as foo:
            with antfly_embedded.open_with_options(path, options) as second:
                second.create_table("bar", {})
                first.list_tables()
                second.batch_json({"inserts": {"touch": {"version": 1}}})
                first.list_tables()
                # Do not call foo before DROP: its cached DB pointer still
                # names the original generation, which has now been retired.
                first.drop_table("bar")
                assert first.list_tables() == ["default", "foo"]
                with pytest.raises(SQLStateError) as error:
                    first.sql("DROP TABLE foo")
                assert error.value.sqlstate == "53300"
                foo.stats()
        first.drop_table("foo")
        assert first.list_tables() == ["default"]


def test_idle_connections_allow_vacuum_and_refresh_replacement(tmp_path: Path) -> None:
    path = tmp_path / "vacuum-connections.aflite"
    with antfly_embedded.create(path, no_sync=True) as first:
        first.batch_json({"inserts": {"item": {"body": "before"}}})
        with antfly_embedded.open(path, no_sync=True) as second:
            with antfly_embedded.open(path, mode=antfly_embedded.OpenMode.READONLY) as reader:
                assert reader.lookup("item")["body"] == "before"
                first.vacuum()
                assert second.lookup("item")["body"] == "before"
                second.batch_json({"inserts": {"item": {"body": "after"}}})
                assert first.lookup("item")["body"] == "after"
                assert reader.lookup("item")["body"] == "after"


def _child_environment() -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(Path(__file__).parent.parent / "src")
    return env


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX kernel lock fixture")
def test_busy_timeout_applies_to_operations_not_open(tmp_path: Path) -> None:
    path = tmp_path / "busy-timeout.aflite"
    with antfly_embedded.create(path, no_sync=True):
        pass
    locker = subprocess.Popen(
        [
            sys.executable,
            "-u",
            "-c",
            "import fcntl,sys; f=open(sys.argv[1], 'r+'); "
            "fcntl.flock(f, fcntl.LOCK_EX); print('locked', flush=True); sys.stdin.readline()",
            str(path) + ".lock",
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    stdin, stdout = locker.stdin, locker.stdout
    assert stdin is not None and stdout is not None
    try:
        assert stdout.readline().strip() == "locked"
        with antfly_embedded.open(path, no_sync=True) as immediate:
            with pytest.raises(antfly_embedded.BusyError):
                immediate.batch_json({"inserts": {"blocked": {"body": "blocked"}}})
        with antfly_embedded.open(path, no_sync=True, busy_timeout=0.15) as timed:
            start = time.monotonic()
            with pytest.raises(antfly_embedded.BusyError):
                timed.batch_json({"inserts": {"blocked": {"body": "blocked"}}})
            assert time.monotonic() - start >= 0.14
        with antfly_embedded.open(path, no_sync=True, busy_timeout=5.0) as waiting:

            def release() -> None:
                time.sleep(0.1)
                stdin.write("release\n")
                stdin.flush()

            release_thread = threading.Thread(target=release)
            release_thread.start()
            waiting.batch_json({"inserts": {"after": {"body": "committed"}}})
            release_thread.join()
            assert waiting.lookup("after")["body"] == "committed"
    finally:
        if locker.poll() is None:
            stdin.close()
        locker.wait(timeout=5)


def test_cross_process_connections_refresh_documents_and_search(tmp_path: Path) -> None:
    path = tmp_path / "processes.aflite"
    with antfly_embedded.create(path, no_sync=True, busy_timeout=5.0) as parent:
        parent.batch_json({"inserts": {"parent": {"body": "parent initial"}}})
        script = (
            "import antfly_embedded,sys; "
            "db=antfly_embedded.open(sys.argv[1], no_sync=True, busy_timeout=5.0); "
            "assert db.lookup('parent')['body']=='parent initial'; "
            "db.batch_json({'inserts':{'child':{'body':'child publication'}}}); "
            "db.run_until_idle(); db.close()"
        )
        subprocess.run([sys.executable, "-c", script, str(path)], env=_child_environment(), check=True, timeout=60)
        assert parent.lookup("child")["body"] == "child publication"
        parent.batch_json({"inserts": {"after": {"body": "parent after child"}}})
        parent.run_until_idle()
        assert parent.lookup("parent")["body"] == "parent initial"
        assert parent.lookup("child")["body"] == "child publication"
        result = parent.search({"full_text_search": {"match": {"field": "body", "text": "publication"}}, "limit": 10})
        assert "child" in str(result)


@pytest.mark.parametrize("table_name", ["default", "named"])
@pytest.mark.parametrize("open_kind", ["cold", "refresh", "deferred"])
def test_background_enrichment_resumes_durable_work(tmp_path: Path, table_name: str, open_kind: str) -> None:
    path = tmp_path / "enrichment-recovery.aflite"
    options = antfly_embedded.OpenOptions(no_sync=True, local_runtime_configured=True, busy_timeout=5.0)
    with antfly_embedded.create_with_options(path, options) as db:
        if table_name != "default":
            db.create_table(table_name, {})
    # Keep an existing generation for the refresh case. Otherwise reopen only
    # after the producer exits, exercising recovery on a cold connection.
    parent = antfly_embedded.open_with_options(path, options) if open_kind == "refresh" else None
    locker = None
    script = """
import antfly_embedded as af, json, os, sys
db = af.open_with_options(sys.argv[1], af.OpenOptions(no_sync=True, local_runtime_configured=True, busy_timeout=5.0))
table = db if sys.argv[2] == 'default' else db.open_table(sys.argv[2])
table.add_index({'name': 'semantic', 'kind': 'dense_vector', 'config_json': json.dumps({
    'field': 'embedding', 'dims': 3, 'metric': 'l2_squared',
    'generator': {'kind': 'dense_embedding', 'source_field': 'body', 'embedding_name': 'dense_v1'},
})})
table.batch_json({'inserts': {'doc': {'body': 'durable generated work'}}, 'sync_level': 'write'})
# Preserve the durable journal without relying on graceful drain/close.
os._exit(0)
"""
    try:
        subprocess.run(
            [sys.executable, "-c", script, str(path), table_name], env=_child_environment(), check=True, timeout=60
        )
        if open_kind == "deferred":
            locker = subprocess.Popen(
                [
                    sys.executable,
                    "-u",
                    "-c",
                    "import fcntl,sys; f=open(sys.argv[1], 'r+'); "
                    "fcntl.flock(f, fcntl.LOCK_EX); print('locked', flush=True); sys.stdin.readline()",
                    str(path) + ".lock",
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            stdin, stdout = locker.stdin, locker.stdout
            assert stdin is not None and stdout is not None
            assert stdout.readline().strip() == "locked"
            parent = antfly_embedded.open_with_options(path, options)
            stdin.close()
            locker.wait(timeout=5)
        elif parent is None:
            parent = antfly_embedded.open_with_options(path, options)
        # Observe through a read-only connection: calling the parent would
        # initialize a deferred generation and hide an idle worker regression.
        observer_options = antfly_embedded.OpenOptions(
            no_sync=True, local_runtime_configured=True, mode=antfly_embedded.OpenMode.READONLY, busy_timeout=5.0
        )
        with antfly_embedded.open_with_options(path, observer_options) as observer:
            deadline = time.monotonic() + 10
            while True:
                table = observer if table_name == "default" else observer.open_table(table_name)
                try:
                    enrichment = table.stats()["enrichment"]
                finally:
                    if table is not observer:
                        table.close()
                if enrichment["applied_sequence"] >= 1:
                    break
                assert time.monotonic() < deadline, enrichment
                time.sleep(0.05)
            assert enrichment["applied_sequence"] >= enrichment["target_sequence"]
    finally:
        if locker is not None:
            if locker.poll() is None and locker.stdin is not None:
                locker.stdin.close()
            locker.wait(timeout=5)
        if parent is not None:
            parent.close()


def test_cross_process_dense_checkpoints_refresh_search(tmp_path: Path) -> None:
    path = tmp_path / "dense-processes.aflite"
    with antfly_embedded.create(path, no_sync=True, busy_timeout=5.0) as parent:
        parent.add_index(
            {
                "name": "dv",
                "kind": "dense_vector",
                "config_json": '{"field":"embedding","dims":2,"metric":"l2_squared","external":true}',
            }
        )
        parent.batch(
            [antfly_embedded.WriteIntent(key="east", value=b'{"title":"east","_embeddings":{"dv":[1,0]}}')],
            timestamp=1,
        )
        parent.run_until_idle()
        script = (
            "import antfly_embedded,sys; "
            "db=antfly_embedded.open(sys.argv[1], no_sync=True, busy_timeout=5.0); "
            "db.batch([antfly_embedded.WriteIntent(key='north', "
            'value=b\'{"title":"north","_embeddings":{"dv":[0,1]}}\')],timestamp=2); '
            "db.run_until_idle(); db.close()"
        )
        subprocess.run([sys.executable, "-c", script, str(path)], env=_child_environment(), check=True, timeout=60)
        result = parent.search({"embeddings": {"dv": [0.1, 0.9]}, "indexes": ["dv"], "limit": 1})
        assert "north" in str(result)
        parent.batch(
            [antfly_embedded.WriteIntent(key="middle", value=b'{"title":"middle","_embeddings":{"dv":[0.5,0.5]}}')],
            timestamp=3,
        )
        parent.run_until_idle()
        result = parent.search({"embeddings": {"dv": [0.5, 0.5]}, "indexes": ["dv"], "limit": 3})
        assert all(key in str(result) for key in ("east", "north", "middle"))


def test_cursors_retain_snapshots_across_external_commits_and_refresh(tmp_path: Path) -> None:
    path = tmp_path / "cursor.aflite"
    with antfly_embedded.create(path, no_sync=True, busy_timeout=5.0) as first:
        with antfly_embedded.open(path, no_sync=True, busy_timeout=5.0) as second:
            first.sql("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)")
            first.sql("INSERT INTO items (id,name) VALUES (1, 'before'), (2, 'second')")
            cursor = first.sql_cursor("SELECT id, name FROM items")
            try:
                second.sql("UPDATE items SET name = 'after' WHERE id = 1")
                assert first.sql("SELECT name FROM items WHERE id = 1")["rows"] == [["after"]]
                # first has reopened, but this cursor borrows its old runtime.
                old_rows = cursor.fetch(1)["result"]["rows"]
                assert len(old_rows) == 1
                second.sql("INSERT INTO items (id,name) VALUES (3, 'new')")
                old_rows.extend(cursor.fetch(10)["result"]["rows"])
                assert sorted(old_rows) == [["1", "before"], ["2", "second"]]
            finally:
                cursor.close()
            assert len(first.sql("SELECT id FROM items")["rows"]) == 3


def test_sql_sessions_keep_uncommitted_rows_private_across_reopen(tmp_path: Path) -> None:
    path = tmp_path / "transactions.aflite"
    with antfly_embedded.create(path, no_sync=True, busy_timeout=5.0) as first:
        with antfly_embedded.open(path, no_sync=True, busy_timeout=5.0) as second:
            first.sql("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)")
            session = first.sql_session()
            try:
                session.execute("BEGIN")
                session.execute("INSERT INTO items (id,name) VALUES (1, 'pending')")
                assert second.sql("SELECT id FROM items")["rows"] == []
                second.sql("INSERT INTO items (id,name) VALUES (2, 'other')")
                # Reopening first's cache must preserve its session postimages.
                assert len(session.execute("SELECT id FROM items")["rows"]) == 2
                session.execute("COMMIT")
                assert len(second.sql("SELECT id FROM items")["rows"]) == 2
                session.execute("BEGIN")
                session.execute("INSERT INTO items (id,name) VALUES (3, 'aborted')")
                session.execute("ROLLBACK")
                assert len(second.sql("SELECT id FROM items")["rows"]) == 2
            finally:
                session.close()


def test_session_cannot_commit_into_recreated_table(tmp_path: Path) -> None:
    path = tmp_path / "session-identity.aflite"
    with antfly_embedded.create(path, no_sync=True) as first:
        with antfly_embedded.open(path, no_sync=True) as second:
            first.sql("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)")
            session = first.sql_session()
            try:
                session.execute("BEGIN")
                session.execute("INSERT INTO items (id,name) VALUES (1, 'old table')")
                second.sql("DROP TABLE items")
                second.sql("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)")
                with pytest.raises(SQLStateError) as error:
                    session.execute("COMMIT")
                assert error.value.sqlstate == "40001"
                session.execute("ROLLBACK")
                assert second.sql("SELECT id FROM items")["rows"] == []
            finally:
                session.close()


@pytest.mark.parametrize("streaming", [False, True])
def test_session_cannot_read_staged_rows_into_recreated_table(tmp_path: Path, streaming: bool) -> None:
    path = tmp_path / "session-read-identity.aflite"
    with antfly_embedded.create(path, no_sync=True) as first:
        with antfly_embedded.open(path, no_sync=True) as second:
            first.sql("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)")
            session = first.sql_session()
            try:
                session.execute("BEGIN")
                session.execute("INSERT INTO items (id,name) VALUES (1, 'old table')")
                second.sql("DROP TABLE items")
                second.sql("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)")
                with pytest.raises(SQLStateError) as error:
                    if streaming:
                        cursor = session.open_cursor("SELECT id, name FROM items")
                        try:
                            cursor.fetch(10)
                        finally:
                            cursor.close()
                    else:
                        session.execute("SELECT id, name FROM items")
                assert error.value.sqlstate == "40001"
                session.execute("ROLLBACK")
                assert session.execute("SELECT id, name FROM items")["rows"] == []
            finally:
                session.close()


def test_runtime_full_text_index_keeps_overwrites_through_background_merges(tmp_path: Path) -> None:
    # Large values on a runtime-added index make the maintenance snapshot
    # merge segments while this connection keeps indexing inline. Neither may
    # publish over the other's index state: every live version stays
    # searchable and no overwritten one comes back.
    path = tmp_path / "merges.aflite"
    writes, keys = 300, 128

    def text(sequence: int) -> str:
        return (f"tokx{sequence} common" + " filler alpha beta" * 60)[:1024]

    with antfly_embedded.create(path, no_sync=True, busy_timeout=30.0) as db:
        assert db.delete_index("full_text_index_v0")
        db.add_index({"name": "matched_text", "type": "full_text", "config_json": {"field": "text"}})
        for sequence in range(writes):
            db.batch_json({"inserts": {f"k{sequence % keys}": {"text": text(sequence)}}, "sync_level": "full_index"})
    with antfly_embedded.open(path, no_sync=True, busy_timeout=30.0) as db:
        wrong = []
        for sequence in range(writes):
            found = db.search({"full_text_search": {"match": {"field": "text", "text": f"tokx{sequence}"}}, "limit": 4})
            hits = [hit["_id"] for hit in found["responses"][0]["hits"]["hits"]]
            expected = [f"k{sequence % keys}"] if sequence >= writes - keys else []
            if hits != expected:
                wrong.append((sequence, hits))
        assert wrong == []


# Maintenance folds single-write (level-0) segments only in batches of at least
# this many; fewer wait (`level0_fold_min_records`).
LEVEL0_FOLD_MIN = 32


def test_unrelated_busy_index_does_not_starve_maintenance(tmp_path: Path) -> None:
    # Maintenance fences publications per index: inline writes to one table's
    # index must not keep rejecting another index's merges.
    def text_merge(stats):
        if isinstance(stats, dict):
            if "text_merge" in stats:
                return stats["text_merge"]
            for value in stats.values():
                found = text_merge(value)
                if found is not None:
                    return found
        return None

    path = tmp_path / "busy.aflite"
    stop = threading.Event()
    with antfly_embedded.create(path, no_sync=True, busy_timeout=30.0) as db:
        assert db.delete_index("full_text_index_v0")
        db.add_index({"name": "quiet_text", "type": "full_text", "config_json": {"field": "b"}})
        db.create_table("busy", {})
        busy = db.open_table("busy")
        busy.add_index({"name": "busy_text", "type": "full_text", "config_json": {"field": "a"}})
        for i in range(LEVEL0_FOLD_MIN + 8):
            db.batch_json({"inserts": {f"b{i}": {"b": f"quietdoc{i} " + "w " * 200}}, "sync_level": "full_index"})
        writes = [0]

        def write_busy() -> None:
            while not stop.is_set():
                busy.batch_json(
                    {
                        "inserts": {f"a{writes[0] % 4}": {"a": f"busydoc{writes[0]} " + "filler " * 120}},
                        "sync_level": "full_index",
                    }
                )
                writes[0] += 1

        writer = threading.Thread(target=write_busy)
        writer.start()
        try:
            deadline = time.monotonic() + 30
            merged = text_merge(db.stats())
            assert merged is not None
            while time.monotonic() < deadline and merged["active_segments"] > 4:
                time.sleep(0.1)
                merged = text_merge(db.stats())
                assert merged is not None
            still_busy = writer.is_alive()
        finally:
            stop.set()
            writer.join()
    assert still_busy
    assert merged["active_segments"] <= 4, (merged, writes[0])


@pytest.mark.parametrize("same_table", [False, True], ids=["other-table", "same-table"])
def test_busy_index_in_another_process_does_not_starve_maintenance(tmp_path: Path, same_table: bool) -> None:
    # Another process's index commits reach this one by replay, and its large
    # values fill the redo log, so its folds move the physical catalog root
    # and maintenance admission rebases. Changes to the busy index, in this
    # table or another, must not keep rejecting the quiet index's merges.
    def quiet_segments(handle):
        # Fold eligibility counts only level-0 inputs. Completed merge
        # outputs remain active and do not contribute to the next batch.
        return next(i["text_active_level0_segments"] for i in handle.stats()["indexes"] if i["name"] == "quiet_text")

    def peer_progress():
        writes, folds = (progress.read_text() if progress.exists() else "0 0").split()
        return int(writes), int(folds)

    path = tmp_path / "busy-peer.aflite"
    stop = tmp_path / "stop"
    progress = tmp_path / "progress"

    def join_peer(peer):
        try:
            peer.wait(timeout=60)
        except subprocess.TimeoutExpired:
            peer.kill()
            peer.wait()
            raise

    # Release the local runtime and its maintenance leases before joining the
    # peer, including when a failed assertion cuts the sampling loop short.
    with ExitStack() as peers, antfly_embedded.create(path, no_sync=True, busy_timeout=30.0) as db:
        assert db.delete_index("full_text_index_v0")
        db.add_index({"name": "quiet_text", "type": "full_text", "config_json": {"field": "b"}})
        if not same_table:
            db.create_table("busy", {})
        busy = db if same_table else db.open_table("busy")
        busy.add_index({"name": "busy_text", "type": "full_text", "config_json": {"field": "a"}})
        # The peer reports the folds its own process published, so a fold
        # it reports is the peer's, not this process's.
        script = (
            "import antfly_embedded as af, os, sys\n"
            "db = af.open(sys.argv[1], no_sync=True, busy_timeout=30.0)\n"
            + ("busy = db\n" if same_table else "busy = db.open_table('busy')\n")
            + "n = folds = last = 0\n"
            "while not os.path.exists(sys.argv[2]):\n"
            "    try:\n"
            "        busy.batch_json({'inserts': {f'a{n % 4}': {'a': f'busydoc{n} ' + 'filler ' * 4000}}, 'sync_level': 'full_index'})\n"
            "    except af.BusyError:\n"
            "        continue\n"
            "    n += 1\n"
            # The counter belongs to the serving runtime and restarts when
            # it is replaced; accumulate it into a monotonic total.
            "    now = db.status()['storage']['reclamation']['allocator_work']['redo_checkpoint_folds']\n"
            "    folds += now - last if now >= last else now; last = now\n"
            "    open(sys.argv[3] + '.tmp', 'w').write(f'{n} {folds}'); os.replace(sys.argv[3] + '.tmp', sys.argv[3])\n"
            "db.close()"
        )
        peer = subprocess.Popen(
            [sys.executable, "-c", script, str(path), str(stop), str(progress)], env=_child_environment()
        )
        peers.callback(join_peer, peer)
        try:
            started = time.monotonic() + 60
            while time.monotonic() < started and peer_progress()[0] < 20:
                time.sleep(0.05)
            writes_before = peer_progress()[0]
            # Sample while the backlog builds and drains. The peer's fold
            # count is taken once the backlog is first seen pending, and must
            # advance at a later sample where it still is.
            backlog = 0
            folds_at_backlog = None
            overlapped = False

            def sample():
                nonlocal backlog, folds_at_backlog, overlapped
                # A peer can hold the writer lease through the observation
                # deadline. A missed sample proves neither a backlog nor a fold.
                try:
                    pending = quiet_segments(db)
                except antfly_embedded.BusyError:
                    return None
                folds = peer_progress()[1]
                backlog = max(backlog, pending)
                if pending > 4:
                    if folds_at_backlog is None:
                        folds_at_backlog = folds
                    elif folds > folds_at_backlog:
                        overlapped = True
                return pending

            for i in range(120):
                batch = {"inserts": {f"b{i}": {"b": f"quietdoc{i} " + "w " * 200}}, "sync_level": "full_index"}
                try:
                    db.batch_json(batch)
                except antfly_embedded.BusyError:
                    # BUSY is a refused primary write. A committed visibility
                    # failure is STALLED and an uncertain commit is OUTCOME_UNKNOWN.
                    # Allow one more admission window while the peer is live.
                    assert peer.poll() is None
                    db.batch_json(batch)
                sample()
            deadline = time.monotonic() + 30
            segments = sample()
            while time.monotonic() < deadline and (segments is None or segments >= LEVEL0_FOLD_MIN):
                time.sleep(0.05)
                segments = sample()
            # Taken before the stop request: the peer kept writing.
            time.sleep(0.5)
            writes_after = peer_progress()[0]
            still_busy = peer.poll() is None
        finally:
            stop.touch()
    assert peer.returncode == 0
    assert backlog >= LEVEL0_FOLD_MIN, backlog
    assert overlapped, (backlog, folds_at_backlog, peer_progress())
    assert still_busy and writes_after > writes_before >= 20, (writes_before, writes_after)
    assert segments is not None and segments < LEVEL0_FOLD_MIN, (backlog, segments)


def test_writes_proceed_while_a_peer_keeps_invalidating_allocator_proofs(tmp_path: Path) -> None:
    # Each peer commit invalidates this process's page-reuse proof. Proving
    # again before every write lost each proof to the next peer commit and
    # ran out the busy timeout; writes now fall back to append-only.
    path = tmp_path / "proof-churn.aflite"
    stop = tmp_path / "stop"
    progress = tmp_path / "progress"
    with antfly_embedded.create(path, no_sync=True, busy_timeout=30.0) as db:
        db.create_table("busy", {})
        db.open_table("busy").add_index({"name": "busy_text", "type": "full_text", "config_json": {"field": "a"}})
        # The peer runs no background maintenance, so this process's
        # reclamation keeps a reusable pool for its proofs to cover.
        script = (
            "import antfly_embedded as af, os, sys\n"
            "db = af.open_with_options(sys.argv[1], af.OpenOptions(profile=af.Profile.HOSTED, no_sync=True, busy_timeout=30.0))\n"
            "busy = db.open_table('busy'); n = 0\n"
            "while not os.path.exists(sys.argv[2]):\n"
            "    busy.batch_json({'inserts': {f'a{n % 4}': {'a': f'busydoc{n} ' + 'filler ' * 1000}}, 'sync_level': 'full_index'}); n += 1\n"
            "    open(sys.argv[3] + '.tmp', 'w').write(str(n)); os.replace(sys.argv[3] + '.tmp', sys.argv[3])\n"
            "db.close()"
        )
        peer = subprocess.Popen(
            [sys.executable, "-c", script, str(path), str(stop), str(progress)], env=_child_environment()
        )
        try:
            started = time.monotonic() + 60
            while time.monotonic() < started and int((progress.read_text() if progress.exists() else "") or 0) < 20:
                time.sleep(0.05)
            slowest = 0.0
            for i in range(120):
                began = time.monotonic()
                db.batch_json({"inserts": {f"b{i}": {"b": f"doc{i} " + "w " * 200}}, "sync_level": "full_index"})
                slowest = max(slowest, time.monotonic() - began)
            still_busy = peer.poll() is None
        finally:
            stop.touch()
            peer.wait(timeout=60)
    assert peer.returncode == 0
    assert still_busy
    assert slowest < 10, slowest


def test_cross_process_overwrites_keep_full_text_deletes(tmp_path: Path) -> None:
    # Regression: overwrites from several processes, each waiting for
    # full-text visibility, lost earlier deletes. A writer rewrote a
    # segment's whole delete bitmap from a stale view: a maintenance commit
    # forwarded without the writer lease, a refresh that kept a root whose
    # indexes predated another process's change, or overlay versions older
    # than another process's fold shadowing the folded tree.
    path = tmp_path / "overwrites.aflite"
    processes, writes, keys = 6, 80, 8
    with antfly_embedded.create(path, no_sync=True, busy_timeout=30.0) as db:
        db.batch_json({"inserts": {"seed": {"text": "seed"}}, "sync_level": "full_index"})
    script = """
import antfly_embedded, sys
worker, writes, keys = int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
with antfly_embedded.open(sys.argv[1], no_sync=True, busy_timeout=30.0) as db:
    for s in range(writes):
        db.batch_json({'inserts': {f'k{s % keys}-{worker}': {'text': f'tok{worker}x{s} common'}}, 'sync_level': 'full_index'})
"""
    workers = [
        subprocess.Popen(
            [sys.executable, "-c", script, str(path), str(w), str(writes), str(keys)], env=_child_environment()
        )
        for w in range(processes)
    ]
    try:
        for worker in workers:
            assert worker.wait(timeout=600) == 0
    finally:
        for worker in workers:
            if worker.poll() is None:
                worker.terminate()
                worker.wait(timeout=5)
    with antfly_embedded.open(path, no_sync=True, busy_timeout=30.0) as db:
        db.run_until_idle()
        wrong = []
        for w in range(processes):
            for s in range(writes):
                result = db.search(
                    {"full_text_search": {"match": {"field": "text", "text": f"tok{w}x{s}"}}, "limit": 4}
                )
                hits = len(result["responses"][0]["hits"]["hits"])
                if hits != (1 if s >= writes - keys else 0):
                    wrong.append((w, s, hits))
        assert wrong == []


def test_cross_process_writers_do_not_lose_each_others_rows(tmp_path: Path) -> None:
    path = tmp_path / "writers.aflite"
    with antfly_embedded.create(path, no_sync=True, busy_timeout=10.0) as parent:
        script = """
import antfly_embedded, sys
with antfly_embedded.open(sys.argv[1], no_sync=True, busy_timeout=10.0) as db:
    for i in range(8):
        db.batch_json({'inserts': {f'{sys.argv[2]}:{i}': {'body': f'writer {sys.argv[2]} item {i}'}}})
"""
        workers = [
            subprocess.Popen([sys.executable, "-c", script, str(path), str(i)], env=_child_environment())
            for i in range(2)
        ]
        try:
            for worker in workers:
                assert worker.wait(timeout=90) == 0
            for writer in range(2):
                for i in range(8):
                    assert parent.lookup(f"{writer}:{i}")["body"] == f"writer {writer} item {i}"
        finally:
            for worker in workers:
                if worker.poll() is None:
                    worker.terminate()
                    worker.wait(timeout=5)


def test_sql_sessions_own_native_arrays_and_numeric_pages_across_reopen(tmp_path: Path) -> None:
    from contextlib import closing
    from decimal import Decimal

    path = tmp_path / "native-transactions.aflite"
    with antfly_embedded.create(path, no_sync=True, busy_timeout=5.0) as first:
        with antfly_embedded.open(path, no_sync=True, busy_timeout=5.0) as second:
            first.sql("CREATE TABLE items (id BIGINT PRIMARY KEY,n NUMERIC,tags TEXT[])")
            with closing(first.sql_session()) as session:
                session.execute("BEGIN")
                session.execute("INSERT INTO items (id,n,tags) VALUES (1,CAST('1.25' AS NUMERIC),ARRAY['pending'])")
                second.sql("INSERT INTO items (id,n,tags) VALUES (2,CAST('2.5' AS NUMERIC),ARRAY['committed'])")
                rows = session.execute("SELECT id,n,tags FROM items ORDER BY id")["rows"]
                assert [(row[0], Decimal(row[1]), row[2]["values"]) for row in rows] == [
                    ("1", Decimal("1.25"), ["pending"]),
                    ("2", Decimal("2.5"), ["committed"]),
                ]
                assert session.execute("SELECT id FROM items WHERE n>CAST('2' AS NUMERIC)")["rows"] == [["2"]]
                assert session.execute("SELECT id FROM items WHERE tags=ARRAY['pending']")["rows"] == [["1"]]
                session.execute("COMMIT")
                assert len(second.sql("SELECT id,n,tags FROM items")["rows"]) == 2


@pytest.mark.parametrize("filename_bytes", [247, 250])
def test_long_database_filename_with_reader_epochs(tmp_path: Path, filename_bytes: int) -> None:
    path = tmp_path / ("d" * (filename_bytes - len(".aflite")) + ".aflite")
    assert len(path.name.encode()) == filename_bytes
    with antfly_embedded.create(path, no_sync=True) as db:
        db.batch_json({"inserts": {"doc": {"text": "alpha", "value": 1}}})
        db.run_until_idle()
        assert db.lookup("doc")["value"] == 1
    with antfly_embedded.open(path, no_sync=True) as db:
        assert db.lookup("doc")["value"] == 1
        db.batch_json({"inserts": {"doc": {"text": "beta", "value": 2}}})
        db.run_until_idle()
        assert db.lookup("doc")["value"] == 2
        assert db.check()["valid"] is True


def test_portable_restore_retains_reader_epoch_page_reuse(tmp_path: Path) -> None:
    with antfly_embedded.create(tmp_path / "source.aflite", no_sync=True) as source:
        source.batch_json({"inserts": {"doc": {"payload": "x" * 8192, "value": 0}}})
        backup = source.backup()
    path = tmp_path / "restored.aflite"
    antfly_embedded.restore(path, backup, storage=antfly_embedded.Storage.LITE)
    with antfly_embedded.open(path, no_sync=True) as restored:
        # Distinct pages fill the redo log and force a checkpoint. Rewriting
        # the same compressible payload can finish entirely in the overlay.
        rng = random.Random(1912)
        saw_reuse = False
        for value in range(80):
            payload = rng.randbytes(16 * 1024).hex()
            restored.batch_json({"inserts": {"doc": {"payload": payload, "value": value}}})
            # The active allocator's counters can reset during reclamation.
            # Observe a physical reuse while this restored database is writing.
            if not saw_reuse:
                saw_reuse = restored.status()["storage"]["reclamation"]["reused_pages"] > 0
        restored.run_until_idle()
        assert saw_reuse
        assert restored.lookup("doc")["value"] == 79
        assert restored.check()["valid"] is True
    with antfly_embedded.open(path, no_sync=True) as restored:
        assert restored.lookup("doc")["value"] == 79
