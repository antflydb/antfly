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
import os
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

import antfly_embedded as af
from antfly_embedded import dbapi
from antfly_embedded._sql import SQLStateError

CASES = Path(__file__).resolve().parents[4] / "zig/pkg/antfly-embedded/capi-conformance/sql/cases.json"


def canonical(rows):
    return [
        [str(value) if isinstance(value, int) and not isinstance(value, bool) else value for value in row]
        for row in rows
    ]


def test_sql_conformance(require_native, aflite_path):
    fixture = json.loads((CASES.parent / "search-fixture.json").read_text())
    with af.create(aflite_path, no_sync=True) as database:
        database.create_table(fixture["table"], fixture["schema"])
        database.create_table("history_items", fixture["history"])
        with database.open_table(fixture["table"]) as table:
            for index in fixture["indexes"]:
                table.add_index(index)
            table.batch_json(fixture["batch"])
            table.run_until_idle()
    with closing(dbapi.connect(aflite_path, autocommit=True, no_sync=True)) as connection:
        cursor = connection.cursor()
        for case in json.loads(CASES.read_text()):
            if "sqlstate" in case:
                with pytest.raises(dbapi.DatabaseError) as raised:
                    cursor.execute(case["statement"], case.get("parameters", ()))
                assert raised.value.sqlstate == case["sqlstate"]
            else:
                cursor.execute(case["statement"], case.get("parameters", ()))
                if "rows" in case:
                    assert canonical(cursor.fetchall()) == case["rows"]
        connection.close()


def test_numeric_parameters_and_type_categories(require_native, aflite_path):
    with closing(dbapi.connect(aflite_path, autocommit=True, no_sync=True)) as connection:
        c = connection.cursor()
        c.execute("SELECT CAST(:1 AS BIGINT) AS n, ':2' AS literal -- :3\n", (9007199254740993,))
        assert c.fetchall() == [(9007199254740993, ":2")]
        description = c.description
        assert description is not None
        assert description[0][1] == dbapi.NUMBER
        assert description[1][1] == dbapi.STRING
        with pytest.raises(dbapi.DataError):
            c.execute("SELECT :1", (float("nan"),))
        with pytest.raises(dbapi.DataError):
            c.execute("SELECT :1", (1 << 63,))


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ("(1,2),(2,4),(3,6)", ["6.0000000000000000", "1.00000000000000000000", "1.00000000000000000000", "18"]),
        ("(-1,-1),(-3,-2),(NULL,3)", ["-3.5000000000000000", "1.00000000000000000000", "-3.0000000000000000", "-7"]),
    ],
    ids=["integer", "negative-null"],
)
def test_integer_expression_averages(require_native, aflite_path, values, expected):
    # The expression averages skip NULL inputs while the constant sees every row.
    with af.create(aflite_path, no_sync=True) as database:
        query = f"SELECT avg(a+b),avg(1),avg(a-1),sum(a+b) FROM (VALUES {values}) s(a,b)"
        assert database.sql(query)["rows"] == [expected]


def test_sessions_streaming_and_reopen(require_native, aflite_path):
    a = dbapi.connect(aflite_path, no_sync=True)
    b = dbapi.connect(aflite_path, no_sync=True)
    try:
        c = a.cursor()
        c.execute("CREATE TABLE numbers (n BIGINT)")
        c.execute("INSERT INTO numbers (_id,n) VALUES ($1,$2)", ("keep", 1))
        c.execute("SAVEPOINT point")
        c.execute("INSERT INTO numbers (_id,n) VALUES ($1,$2)", ("discard", 2))
        c.execute("ROLLBACK TO SAVEPOINT point")
        assert c.execute("SELECT n FROM numbers").fetchall() == [(1,)]
        assert b.cursor().execute("SELECT n FROM numbers").fetchall() == []
        b.rollback()
        a.commit()
        assert b.cursor().execute("SELECT n FROM numbers").fetchall() == [(1,)]
        b.rollback()
        c.executemany("INSERT INTO numbers (_id,n) VALUES ($1,$2)", [(f"row:{i:04}", i) for i in range(300)])
        a.commit()
        assert len(c.execute("SELECT n FROM numbers ORDER BY _id").fetchall()) == 301
        a.rollback()
        c.execute("INSERT INTO numbers (_id,n) VALUES ('uncommitted',99)")
    finally:
        a.close()
        b.close()
    connection = dbapi.connect(aflite_path, autocommit=True, no_sync=True)
    try:
        assert len(connection.cursor().execute("SELECT n FROM numbers").fetchall()) == 301
        connection.cursor().execute("DROP TABLE numbers")
        connection.cursor().execute("CREATE TABLE numbers (n BIGINT)")
        assert connection.cursor().execute("SELECT n FROM numbers").fetchall() == []
    finally:
        connection.close()


def test_tables_document_handles(require_native, aflite_path):
    with af.create_with_options(aflite_path, af.OpenOptions(no_sync=True)) as db:
        db.create_table("one", {})
        db.create_table("two", {})
        one = db.open_table("one")
        two = db.open_table("two")
        try:
            one.batch_json({"inserts": {"same": {"name": "one"}}})
            two.batch_json({"inserts": {"same": {"name": "two"}}})
            assert one.lookup("same")["name"] == "one"
            assert two.lookup("same")["name"] == "two"
            assert db.list_tables() == ["default", "one", "two"]
        finally:
            one.close()
            two.close()
        db.drop_table("one")
        db.create_table("one", {})
        with db.open_table("one") as recreated:
            with pytest.raises(af.NotFoundError):
                recreated.lookup("same")


def test_multi_table_stable_snapshot(require_native, aflite_path, tmp_path):
    snapshot = tmp_path / "snapshot.aflite"
    with af.create_with_options(aflite_path, af.OpenOptions(no_sync=True)) as database:
        for name, value in (("one", 1), ("two", 2)):
            database.create_table(name, {})
            with database.open_table(name) as table:
                table.batch_json({"inserts": {"same": {"value": value}}})
                with pytest.raises(af.InvalidArgumentError):
                    table.backup()
        backup = database.backup()
        database.copy_stable_snapshot(str(snapshot))
    with af.open_with_options(snapshot, af.OpenOptions(no_sync=True)) as database:
        assert database.list_tables() == ["default", "one", "two"]
        for name, value in (("one", 1), ("two", 2)):
            with database.open_table(name) as table:
                assert table.lookup("same") == {"value": value}

    for storage, suffix in ((af.Storage.LITE, ".aflite"), (af.Storage.DIRECTORY, "")):
        path = tmp_path / f"portable{suffix}"
        af.restore(path, backup, storage=storage)
        with af.open_with_options(path, af.OpenOptions(storage=storage, no_sync=True)) as database:
            assert database.list_tables() == ["default", "one", "two"]
            for name, value in (("one", 1), ("two", 2)):
                with database.open_table(name) as table:
                    assert table.lookup("same") == {"value": value}


@pytest.mark.parametrize("delete_action", ["", " ON DELETE CASCADE"])
def test_issue_1141_fk_insert_subquery_delete_commit(require_native, aflite_path, delete_action):
    # The native regression forces the refresh race without background timing.
    # Keep the complete reported stress workload available without slowing every
    # binding test lane or accumulating hundreds of MiB of maintenance output.
    stress = os.environ.get("ANTFLY_EMBEDDED_SQL_STRESS") == "1"
    iterations = 400 if stress else 2
    children = 1 if stress else 9
    # Nine children cross OFFSET 8: the normal binding regression exercises
    # actual subquery deletion, not 32 repetitions of an empty deletion. Two
    # commit/drain cycles cover reuse after maintenance; the native regression
    # forces a generation refresh *between* the delete and commit.
    with closing(dbapi.connect(aflite_path, autocommit=True)) as connection:
        cursor = connection.cursor()
        cursor.execute("CREATE TABLE parent (id TEXT PRIMARY KEY)")
        cursor.execute(
            f"CREATE TABLE child (id TEXT PRIMARY KEY, parent_id TEXT NOT NULL REFERENCES parent (id){delete_action})"
        )
        for i in range(iterations):
            connection.autocommit = True
            cursor.execute("INSERT INTO parent (id) VALUES ($1)", (f"p{i}",))
            connection.autocommit = False
            values = ",".join(f"(${2 * n + 1}, ${2 * n + 2})" for n in range(children))
            parameters = tuple(value for n in range(children) for value in (f"c{i}:{n}", f"p{i}"))
            cursor.execute(f"INSERT INTO child (id, parent_id) VALUES {values}", parameters)
            cursor.execute(
                "DELETE FROM child WHERE id IN (SELECT id FROM child WHERE parent_id = $1 ORDER BY id DESC OFFSET 8)",
                (f"p{i}",),
            )
            connection.commit()
            # Bound unrelated text-index debt between committed transactions.
            if not stress or (i + 1) % 16 == 0:
                connection._database.run_until_idle()
            if not stress:
                connection.autocommit = True
                cursor.execute("SELECT COUNT(*) FROM child WHERE parent_id = $1", (f"p{i}",))
                assert cursor.fetchall() == [(8,)]
                cursor.execute("SELECT id FROM child WHERE parent_id = $1 ORDER BY id", (f"p{i}",))
                assert cursor.fetchall() == [(f"c{i}:{n}",) for n in range(1, 9)]
        connection.autocommit = True
        cursor.execute("SELECT COUNT(*) FROM child")
        assert cursor.fetchall() == [(iterations * min(children, 8),)]
    # Keep real synchronous commits and verify persistence on an independent
    # connection; this test does not opt out of the durability path.
    with closing(dbapi.connect(aflite_path, autocommit=True)) as reopened:
        assert reopened.cursor().execute("SELECT COUNT(*) FROM child").fetchall() == [(iterations * min(children, 8),)]


def test_cross_table_foreign_keys_and_failed_transaction(require_native, aflite_path):
    connection = dbapi.connect(aflite_path, autocommit=True, no_sync=True)
    try:
        c = connection.cursor()
        c.execute("CREATE TABLE parents (id BIGINT PRIMARY KEY, name TEXT)")
        c.execute(
            "CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES parents(id) ON DELETE CASCADE)"
        )
        c.execute("BEGIN")
        c.execute("INSERT INTO parents (_id,id,name) VALUES ('parent',1,'name')")
        c.execute("INSERT INTO children (_id,id,parent_id) VALUES ('child',1,1)")
        c.execute("COMMIT")
        assert c.execute("SELECT p.name,c.id FROM parents p JOIN children c ON p.id=c.parent_id").fetchall() == [
            ("name", 1)
        ]
        c.execute("BEGIN")
        c.execute("SAVEPOINT before_delete")
        c.execute("DELETE FROM parents WHERE id=1")
        assert c.execute("SELECT id FROM children").fetchall() == []
        c.execute("ROLLBACK TO SAVEPOINT before_delete")
        assert c.execute("SELECT id FROM children").fetchall() == [(1,)]
        c.execute("DELETE FROM parents WHERE id=1")
        c.execute("COMMIT")
        with pytest.raises(dbapi.IntegrityError) as raised:
            c.execute("INSERT INTO children (_id,id,parent_id) VALUES ('orphan',2,42)")
        assert raised.value.sqlstate == "23503"
        c.execute("BEGIN")
        with pytest.raises(dbapi.ProgrammingError):
            c.execute("SELECT n FROM nonexistent")
        with pytest.raises(dbapi.DatabaseError) as raised:
            c.execute("SELECT id FROM children")
        assert raised.value.sqlstate == "25P02"
        c.execute("ROLLBACK")
    finally:
        connection.close()


def test_immediate_unique_constraints_and_upsert(require_native, aflite_path):
    with closing(dbapi.connect(aflite_path, autocommit=True, no_sync=True)) as connection:
        c = connection.cursor()
        c.execute("CREATE TABLE accounts (email TEXT UNIQUE, visits BIGINT)")
        c.execute("BEGIN")
        c.execute("INSERT INTO accounts (_id,email,visits) VALUES ('one','one@example.com',1)")
        c.execute(
            "INSERT INTO accounts (_id,email,visits) VALUES ('two','one@example.com',2) "
            "ON CONFLICT (email) DO UPDATE SET visits=excluded.visits"
        )
        assert c.execute("SELECT visits FROM accounts").fetchall() == [(2,)]

        c.execute("SAVEPOINT valid")
        with pytest.raises(dbapi.IntegrityError) as raised:
            c.execute("INSERT INTO accounts (_id,email,visits) VALUES ('three','one@example.com',3)")
        assert raised.value.sqlstate == "23505"
        c.execute("ROLLBACK TO SAVEPOINT valid")
        c.execute("COMMIT")
        assert c.execute("SELECT visits FROM accounts").fetchall() == [(2,)]


def test_concurrent_updates_report_serialization_failure(require_native, aflite_path):
    first = dbapi.connect(aflite_path, autocommit=True, no_sync=True)
    second = dbapi.connect(aflite_path, autocommit=True, no_sync=True)
    try:
        a, b = first.cursor(), second.cursor()
        a.execute("CREATE TABLE counters (n BIGINT)")
        a.execute("INSERT INTO counters (_id,n) VALUES ('counter',0)")
        a.execute("BEGIN")
        b.execute("BEGIN")
        a.execute("UPDATE counters SET n=n+1 WHERE _id='counter'")
        b.execute("UPDATE counters SET n=n+1 WHERE _id='counter'")
        a.execute("COMMIT")
        with pytest.raises(dbapi.OperationalError) as raised:
            b.execute("COMMIT")
        assert raised.value.sqlstate == "40001"
        b.execute("ROLLBACK")
        assert b.execute("SELECT n FROM counters").fetchall() == [(1,)]
    finally:
        first.close()
        second.close()


def test_directory_database_transactions(require_native, tmp_path):
    path = tmp_path / "directory"
    options = af.OpenOptions(storage=af.Storage.DIRECTORY, no_sync=True)
    with af.open_with_options(path, options) as database:
        database.sql("CREATE TABLE first_table (n BIGINT)")
        database.sql("CREATE TABLE second_table (n BIGINT)")
        session = database.sql_session()
        try:
            session.execute("BEGIN")
            session.execute("INSERT INTO first_table (_id,n) VALUES ('first',1)")
            session.execute("INSERT INTO second_table (_id,n) VALUES ('second',2)")
            session.execute("COMMIT")
        finally:
            session.close()
    with af.open_with_options(path, options) as database:
        assert database.sql("SELECT n FROM first_table")["rows"] == [["1"]]
        assert database.sql("SELECT n FROM second_table")["rows"] == [["2"]]


@pytest.mark.parametrize("encrypted", [False, True], ids=["plaintext", "encrypted"])
def test_hosted_directory_constrained_transactions(require_native, tmp_path, encrypted):
    from test_file_encryption import write_ring

    path = tmp_path / "directory"
    options = af.OpenOptions(storage=af.Storage.DIRECTORY, profile=af.Profile.HOSTED)
    if encrypted:
        options.directory_owner = "hosted-sql"
        options.directory_keyring = write_ring(tmp_path / "directory.json")
    marker = "hostedwillowcedar"
    joined = "SELECT p.note,c.parent_id FROM parents p JOIN children c ON p.id=c.parent_id"
    with af.open_with_options(path, options) as db:
        db.sql("CREATE TABLE parents (id BIGINT PRIMARY KEY, note TEXT)")
        db.sql("CREATE TABLE children (parent_id BIGINT)")
        db.sql("ALTER TABLE children ADD CONSTRAINT owner_fk FOREIGN KEY(parent_id) REFERENCES parents(id)")
        # A manually maintained owner still supplies synchronous transaction
        # IDs, generated row keys and the deadline for a multi-table read.
        db.sql("INSERT INTO parents (_id,id,note) VALUES ('explicit',1,'first')")
        with closing(db.sql_session()) as session:
            session.execute("BEGIN")
            session.execute(f"INSERT INTO parents (id,note) VALUES (2,'{marker}')")
            session.execute("INSERT INTO children (_id,parent_id) VALUES ('child',2)")
            session.execute("COMMIT")
        with pytest.raises(SQLStateError) as duplicate:
            db.sql("INSERT INTO parents (_id,id,note) VALUES ('other',2,'duplicate')")
        assert duplicate.value.sqlstate == "23505"
        db.run_until_idle()
        generated = db.sql("SELECT _id FROM parents WHERE id=2")["rows"]
        assert len(generated) == 1 and generated[0][0] and generated[0][0] != "explicit"
        assert db.sql(joined)["rows"] == [[marker, "2"]]

    with af.open_with_options(path, options) as db:
        assert db.sql("SELECT _id FROM parents WHERE id=2")["rows"] == generated
        assert db.sql(joined)["rows"] == [[marker, "2"]]
        with pytest.raises(SQLStateError) as missing:
            db.sql("INSERT INTO children (_id,parent_id) VALUES ('bad',9)")
        assert missing.value.sqlstate == "23503"
    if encrypted:
        for artifact in path.rglob("*"):
            if artifact.is_file():
                assert marker.encode() not in artifact.read_bytes(), artifact


def test_interrupted_multi_table_commit_recovers_atomically(require_native, tmp_path):
    # Kill separate writers across the prepare/decision window. Reopening must
    # abort an undecided preparation or finish every decided participant.
    child = """
import sys
from antfly_embedded import dbapi
c = dbapi.connect(sys.argv[1], autocommit=True)
q = c.cursor()
q.execute('BEGIN')
for table in ('first_table', 'second_table'):
    q.executemany('INSERT INTO '+table+' (_id,n) VALUES ($1,$2)',
                  [(str(i),i) for i in range(200)])
print('prepared', flush=True)
q.execute('COMMIT')
c.close()
"""
    for attempt, delay in enumerate((0, 0.002, 0.02, 0.1)):
        path = tmp_path / f"recovery-{attempt}.aflite"
        with closing(dbapi.connect(path, autocommit=True)) as connection:
            c = connection.cursor()
            c.execute("CREATE TABLE first_table (n BIGINT)")
            c.execute("CREATE TABLE second_table (n BIGINT)")
        process = subprocess.Popen(
            [sys.executable, "-c", child, str(path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert process.stdout is not None
            assert process.stderr is not None
            assert process.stdout.readline().strip() == "prepared", process.stderr.read()
            try:
                process.communicate(timeout=delay)
                assert process.returncode == 0
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate(timeout=10)
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=10)
        with closing(dbapi.connect(path, autocommit=True)) as connection:
            c = connection.cursor()
            first = c.execute("SELECT n FROM first_table").fetchall()
            second = c.execute("SELECT n FROM second_table").fetchall()
            assert len(first) in (0, 200)
            assert len(second) == len(first)


@pytest.mark.parametrize("source_storage", [af.Storage.LITE, af.Storage.DIRECTORY])
@pytest.mark.parametrize("destination_storage", [af.Storage.LITE, af.Storage.DIRECTORY])
def test_database_backup_preserves_catalog_constraints_and_atomic_restore(
    require_native, tmp_path, source_storage, destination_storage
):
    from antfly_embedded._sql import SQLStateError

    source_path = tmp_path / ("source.aflite" if source_storage == af.Storage.LITE else "source")
    destination_path = tmp_path / ("restored.aflite" if destination_storage == af.Storage.LITE else "restored")
    options = af.OpenOptions(storage=source_storage, no_sync=True)
    opener = af.create_with_options if source_storage == af.Storage.LITE else af.open_with_options
    with opener(source_path, options) as source:
        source.sql("CREATE TABLE parents (id BIGINT PRIMARY KEY, name TEXT UNIQUE)")
        source.sql(
            "CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES parents(id) ON DELETE CASCADE)"
        )
        source.sql("CREATE TABLE discarded (n BIGINT)")
        source.drop_table("discarded")
        source.sql("INSERT INTO parents (_id,id,name) VALUES ('parent',1,'first')")
        source.sql("INSERT INTO children (_id,id,parent_id) VALUES ('child',1,1)")
        with closing(source.sql_session()) as session:
            session.execute("BEGIN")
            session.execute("INSERT INTO parents (_id,id,name) VALUES ('pending',2,'pending')")
            backup = source.backup()
            session.execute("ROLLBACK")
        backup_file = tmp_path / "database.afb"
        source.backup_to_file(backup_file)
    af.restore_file(destination_path, backup_file, storage=destination_storage)
    destination_options = af.OpenOptions(storage=destination_storage, no_sync=True)
    readonly_options = af.OpenOptions(storage=destination_storage, mode=af.OpenMode.READONLY)
    with af.open_with_options(destination_path, readonly_options) as readonly:
        assert readonly.list_tables() == ["children", "default", "parents"]
        assert readonly.sql("SELECT id FROM parents")["rows"] == [["1"]]
    with af.open_with_options(destination_path, destination_options) as restored:
        assert restored.list_tables() == ["children", "default", "parents"]
        assert restored.sql("SELECT p.name,c.id FROM parents p JOIN children c ON p.id=c.parent_id")["rows"] == [
            ["first", "1"]
        ]
        with pytest.raises(SQLStateError) as duplicate:
            restored.sql("INSERT INTO parents (_id,id,name) VALUES ('duplicate',3,'first')")
        assert duplicate.value.sqlstate == "23505"
        with pytest.raises(SQLStateError) as orphan:
            restored.sql("INSERT INTO children (_id,id,parent_id) VALUES ('orphan',2,99)")
        assert orphan.value.sqlstate == "23503"
        restored.sql("DELETE FROM parents WHERE id=1")
        assert restored.sql("SELECT id FROM children")["rows"] == []
        restored.sql("CREATE TABLE discarded (n BIGINT)")
        assert restored.sql("SELECT n FROM discarded")["rows"] == []
    # Corruption must leave the previously published database untouched.
    with pytest.raises(af.InvalidArgumentError):
        af.restore(destination_path, backup[:-1] + bytes([backup[-1] ^ 1]), storage=destination_storage, replace=True)
    with af.open_with_options(destination_path, destination_options) as restored:
        assert "discarded" in restored.list_tables()
    empty_path = tmp_path / ("imported.aflite" if destination_storage == af.Storage.LITE else "imported")
    opener = af.create_with_options if destination_storage == af.Storage.LITE else af.open_with_options
    with opener(empty_path, destination_options) as imported:
        imported.import_backup(backup)
        assert imported.list_tables() == ["children", "default", "parents"]
        assert imported.sql("SELECT name FROM parents")["rows"] == [["first"]]


@pytest.mark.parametrize("archive_format", ["afb", "afe"])
@pytest.mark.parametrize("destination_storage", [af.Storage.LITE, af.Storage.DIRECTORY])
def test_database_backup_rebuilds_indexes_and_enrichments_before_readonly_open(
    require_native, tmp_path, destination_storage, archive_format
):
    source_path = tmp_path / "indexed.aflite"
    backup_path = tmp_path / f"indexed.{archive_format}"
    archive_key = tmp_path / "archive-key.json" if archive_format == "afe" else None
    if archive_key:
        with os.fdopen(os.open(archive_key, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as ring:
            json.dump({"active": "fixture", "keys": [{"id": "fixture", "key": "ab" * 32}]}, ring)
    with af.create(source_path, no_sync=True) as source:
        source.create_table("named", {})
        for name in ("default", "named"):
            with source.open_table(name) as table:
                table.batch([af.WriteIntent(key="initial", value=b'{"title":"initial"}')], timestamp=1)
                table.set_schema(
                    {
                        "version": 1,
                        "default_type": "doc",
                        "document_schemas": {"doc": {"schema": {"type": "object", "required": ["title"]}}},
                    }
                )
                table.add_enrichment(
                    {"name": "chunks", "kind": "chunk", "field": "body", "chunk_size": 8, "chunk_overlap": 2}
                )
                for index, kind, config in (
                    ("ft", "full_text", {}),
                    ("dv", "dense_vector", {"field": "embedding", "dims": 2, "metric": "l2_squared", "external": True}),
                    ("sv", "sparse_vector", {"field": "sparse_embedding", "external": True}),
                    ("gr", "graph", {}),
                ):
                    table.add_index({"name": index, "kind": kind, "config_json": json.dumps(config)})
                document = {
                    "title": name,
                    "body": "full text search hybrid alpha",
                    "_embeddings": {"dv": [1.0, 0.0], "sv": {"indices": [7, 42], "values": [1.5, 0.5]}},
                    "_edges": {"gr": {"links": [{"target": "related", "weight": 1.0}]}},
                }
                table.batch(
                    [
                        af.WriteIntent(key="indexed", value=json.dumps(document).encode()),
                        af.WriteIntent(key="related", value=b'{"title":"related"}'),
                    ],
                    timestamp=2,
                )
                table.run_until_idle()
        txn_id = b"0123456789abcdef"
        source.begin_transaction(txn_id, 3)
        source.write_transaction(txn_id, [af.WriteIntent(key="pending", value=b'{"title":"pending"}')])
        source.backup_to_file(backup_path, keyring=archive_key)
        source.resolve_transaction(txn_id, af.TxnStatus.ABORTED, 0)
    destination = tmp_path / ("indexed-copy.aflite" if destination_storage == af.Storage.LITE else "indexed-copy")
    if archive_key:
        opener = af.create if destination_storage == af.Storage.LITE else af.open
        with opener(destination, storage=destination_storage) as target:
            target.import_encrypted_file(backup_path, keyring=archive_key)
    else:
        af.restore_file(destination, backup_path, storage=destination_storage)
    with af.open_with_options(
        destination, af.OpenOptions(storage=destination_storage, mode=af.OpenMode.READONLY)
    ) as restored:
        for name in ("default", "named"):
            with restored.open_table(name) as table:
                assert table.lookup("indexed")["title"] == name
                with pytest.raises(af.NotFoundError):
                    table.lookup("pending")
                assert "chunks" in json.dumps(table.list_enrichments())
                for index, query in (("dv", [1.0, 0.0]), ("sv", {"indices": [7, 42], "values": [1.5, 0.5]})):
                    result = table.search({"embeddings": {index: query}, "indexes": [index], "limit": 1})
                    assert result["responses"][0]["hits"]["hits"][0]["_id"] == "indexed"
                result = table.search(
                    {
                        "mode": "full_text",
                        "index_name": "ft",
                        "text_query_type": "match",
                        "field": "body",
                        "text": "hybrid alpha",
                        "limit": 5,
                    }
                )
                assert result["total_hits"] >= 1


@pytest.mark.parametrize("storage", [af.Storage.LITE, af.Storage.DIRECTORY])
@pytest.mark.parametrize("mode", [af.OpenMode.READONLY, af.OpenMode.STATUS_ONLY])
def test_import_backup_rejects_non_writable_handles(require_native, tmp_path, storage, mode):
    with af.create(tmp_path / "source.aflite", no_sync=True) as source:
        source.sql("CREATE TABLE imported (n BIGINT)")
        source.sql("INSERT INTO imported (n) VALUES (7)")
        backup = source.backup()
    path = tmp_path / ("empty.aflite" if storage == af.Storage.LITE else "empty")
    options = af.OpenOptions(storage=storage, no_sync=True)
    opener = af.create_with_options if storage == af.Storage.LITE else af.open_with_options
    with opener(path, options):
        pass
    with af.open_with_options(path, af.OpenOptions(storage=storage, mode=mode)) as destination:

        def contents():
            files = [path] if path.is_file() else sorted(p for p in path.rglob("*") if p.is_file())
            return [(str(p.relative_to(path.parent)), p.read_bytes()) for p in files]

        before = contents()
        with pytest.raises(af.InvalidArgumentError):
            destination.import_backup(backup)
        assert contents() == before
        assert destination.list_tables() == ["default"]
        destination.stats()  # Rejection must also leave the open handle usable.
    with af.open_with_options(path, options) as destination:
        assert destination.list_tables() == ["default"]
        destination.import_backup(backup)
        assert destination.sql("SELECT n FROM imported")["rows"] == [["7"]]


@pytest.mark.parametrize("recovery", ["ROLLBACK", "ROLLBACK TO SAVEPOINT before_write"])
def test_materialized_syntax_errors_abort_transactions(require_native, aflite_path, recovery):
    from antfly_embedded._sql import SQLStateError

    with af.create(aflite_path, no_sync=True) as database:
        database.sql("CREATE TABLE numbers (n BIGINT)")
        with closing(database.sql_session()) as session:
            session.execute("BEGIN")
            session.execute("SAVEPOINT before_write")
            session.execute("INSERT INTO numbers (_id,n) VALUES ('discarded',1)")
            with pytest.raises(SQLStateError) as syntax:
                session.execute("INSERT INTO")
            assert syntax.value.sqlstate == "42601"
            for statement in ("SELECT n FROM numbers", "COMMIT"):
                with pytest.raises(SQLStateError) as aborted:
                    session.execute(statement)
                assert aborted.value.sqlstate == "25P02"
            session.execute(recovery)
            assert session.execute("SELECT n FROM numbers")["rows"] == []
            session.execute("INSERT INTO numbers (_id,n) VALUES ('kept',2)")
            session.execute("COMMIT")
        assert database.sql("SELECT n FROM numbers")["rows"] == [["2"]]


@pytest.mark.parametrize("storage", [af.Storage.LITE, af.Storage.DIRECTORY])
@pytest.mark.parametrize("staged_insert", [False, True])
def test_repeated_cascading_updates_in_transaction(require_native, tmp_path, storage, staged_insert):
    path = tmp_path / ("cascade.aflite" if storage == af.Storage.LITE else "cascade")
    options = af.OpenOptions(storage=storage, no_sync=True)
    opener = af.create_with_options if storage == af.Storage.LITE else af.open_with_options
    with opener(path, options) as database:
        database.sql("CREATE TABLE parents (id BIGINT PRIMARY KEY)")
        database.sql(
            "CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES parents(id) ON UPDATE CASCADE)"
        )
        with closing(database.sql_session()) as session:
            if staged_insert:
                session.execute("BEGIN")
            session.execute("INSERT INTO parents (_id,id) VALUES ('parent',1)")
            session.execute("INSERT INTO children (_id,id,parent_id) VALUES ('child',1,1)")
            if not staged_insert:
                session.execute("BEGIN")
            session.execute("UPDATE parents SET id=2 WHERE id=1")
            assert session.execute("SELECT parent_id FROM children")["rows"] == [["2"]]
            session.execute("SAVEPOINT second")
            session.execute("UPDATE parents SET id=3 WHERE id=2")
            assert session.execute("SELECT parent_id FROM children")["rows"] == [["3"]]
            session.execute("ROLLBACK TO SAVEPOINT second")
            assert session.execute("SELECT parent_id FROM children")["rows"] == [["2"]]
            session.execute("UPDATE parents SET id=3 WHERE id=2")
            session.execute("COMMIT")
    with af.open_with_options(path, options) as database:
        assert database.sql("SELECT id FROM parents")["rows"] == [["3"]]
        assert database.sql("SELECT parent_id FROM children")["rows"] == [["3"]]


@pytest.mark.parametrize("rollback", ["ROLLBACK /* back to start */", "ROLLBACK -- back to start\n"])
def test_commented_rollback_preserves_manual_transactions(require_native, aflite_path, rollback):
    with closing(dbapi.connect(aflite_path, no_sync=True)) as connection:
        cursor = connection.cursor()
        cursor.execute("CREATE TABLE numbers (n BIGINT)")
        cursor.execute("INSERT INTO numbers (n) VALUES (1)")
        cursor.execute(rollback)
        cursor.execute("INSERT INTO numbers (n) VALUES (2)")
        connection.rollback()
        assert cursor.execute("SELECT n FROM numbers").fetchall() == []
        cursor.execute("INSERT INTO numbers (n) VALUES (3)")
        cursor.execute("SAVEPOINT point")
        cursor.execute("INSERT INTO numbers (n) VALUES (4)")
        cursor.execute("ROLLBACK /* to is a comment */ TO /* start */ SAVEPOINT point")
        assert cursor.execute("SELECT n FROM numbers").fetchall() == [(3,)]
        connection.rollback()
        assert cursor.execute("SELECT n FROM numbers").fetchall() == []


def test_issue_1057_not_null_identifies_public_column(require_native, aflite_path):
    with af.create(aflite_path, no_sync=True) as database:
        database.sql(
            "CREATE TABLE p (id TEXT PRIMARY KEY, board TEXT NOT NULL, n BIGINT NOT NULL, body TEXT NOT NULL, note TEXT NOT NULL)"
        )
        for statement, parameters in [
            ("INSERT INTO p (id, board, n, body) VALUES ('z','b1',3,'no note')", ()),
            ("INSERT INTO p (id, board, n, body, note) VALUES ('z','b1',3,'no note',$1)", (None,)),
            ("INSERT INTO p (id, board, n, body, note) VALUES ('z','b1',3,'no note',NULL)", ()),
        ]:
            with pytest.raises(SQLStateError) as raised:
                database.sql(statement, parameters)
            assert raised.value.sqlstate == "23502"
            assert raised.value.diagnostic["column_name"] == "note"
        assert database.sql("SELECT id FROM p")["rows"] == []


@pytest.mark.parametrize("size_mib", [2, 3, 4, 6, 8, 12])
def test_issue_1057_large_autocommit_statement(require_native, aflite_path, size_mib):
    with af.create(aflite_path, no_sync=True) as database:
        database.sql("CREATE TABLE large_payloads (id TEXT PRIMARY KEY, body TEXT NOT NULL)")
        payload = "x" * (size_mib * 1024 * 1024)
        database.sql("INSERT INTO large_payloads (id,body) VALUES ('bound',$1)", (payload,))
        database.sql("INSERT INTO large_payloads (id,body) VALUES ('literal','" + payload + "')")
        assert database.sql("SELECT id,octet_length(body) FROM large_payloads ORDER BY id")["rows"] == [
            ["bound", str(len(payload))],
            ["literal", str(len(payload))],
        ]


def test_issue_1057_large_transaction(require_native, aflite_path):
    with af.create(aflite_path, no_sync=True) as database:
        database.sql("CREATE TABLE txn_payloads (id TEXT PRIMARY KEY, body TEXT NOT NULL)")
        session = database.sql_session()
        try:
            session.execute("BEGIN")
            for index in range(4):
                session.execute("INSERT INTO txn_payloads (id,body) VALUES ($1,$2)", (str(index), "x" * 1024 * 1024))
            session.execute("COMMIT")
            assert database.sql("SELECT count(*) FROM txn_payloads")["rows"] == [["4"]]
        finally:
            session.close()


def test_issue_1057_oversized_request_has_sql_diagnostic(require_native, aflite_path):
    with af.create(aflite_path, no_sync=True) as database:
        with pytest.raises(SQLStateError) as raised:
            database.sql("SELECT $1", ("x" * (64 * 1024 * 1024),))
        assert raised.value.sqlstate == "54000"
        assert "67108864" in raised.value.diagnostic["message"]
        assert database.sql("SELECT 1")["rows"] == [["1"]]


def test_issue_1057_not_null_preserves_default_and_empty_source(require_native, aflite_path):
    with af.create(aflite_path, no_sync=True) as database:
        database.sql("CREATE TABLE defaults_test (id TEXT PRIMARY KEY, note TEXT NOT NULL DEFAULT 'ready')")
        database.sql("INSERT INTO defaults_test (id) VALUES ('ok')")
        assert database.sql("SELECT note FROM defaults_test")["rows"] == [["ready"]]
        database.sql("CREATE TABLE required_test (id TEXT PRIMARY KEY, note TEXT NOT NULL)")
        database.sql("INSERT INTO required_test (id) SELECT 'skip' WHERE false")
        assert database.sql("SELECT id FROM required_test")["rows"] == []


def test_shared_storage_drop_respects_other_connection_streams(require_native, aflite_path):
    # Keep the cursor on the current runtime. Automatic maintenance can retire
    # it between calls, in which case its immutable snapshot safely permits DDL.
    with af.create_hosted(aflite_path) as first, af.open_hosted(aflite_path) as second:
        first.sql("CREATE TABLE numbers (n BIGINT)")
        first.sql("INSERT INTO numbers (_id,n) VALUES ('row',7)")
        with closing(second.sql_cursor("SELECT n FROM numbers")) as cursor:
            with pytest.raises(SQLStateError) as blocked:
                first.sql("DROP TABLE numbers")
            assert blocked.value.sqlstate == "53300"
            assert cursor.fetch()["result"]["rows"] == [["7"]]
        first.sql("DROP TABLE numbers")
        second.sql("CREATE TABLE numbers (n BIGINT)")
        assert second.sql("SELECT n FROM numbers")["rows"] == []


def test_shared_storage_retired_stream_survives_drop_and_recreate(require_native, aflite_path):
    with af.create_hosted(aflite_path) as first, af.open_hosted(aflite_path) as second:
        first.sql("CREATE TABLE numbers (n BIGINT)")
        first.sql("INSERT INTO numbers (_id,n) VALUES ('row',7)")
        with closing(second.sql_cursor("SELECT n FROM numbers")) as cursor:
            # A different durability policy owns a separate runtime. Its
            # vacuum replaces the inode without updating this owner's file
            # view, forcing refresh to retire the cursor's entire runtime.
            with af.open_with_options(aflite_path, af.OpenOptions(profile=af.Profile.HOSTED, no_sync=True)) as peer:
                peer.vacuum()
            first.sql("DROP TABLE numbers")
            first.sql("CREATE TABLE numbers (n BIGINT)")
            first.sql("INSERT INTO numbers (_id,n) VALUES ('row',99)")
            assert cursor.fetch()["result"]["rows"] == [["7"]]
            assert second.sql("SELECT n FROM numbers")["rows"] == [["99"]]


def test_shared_storage_cursor_survives_other_connection_close(require_native, aflite_path):
    first = af.create(aflite_path, no_sync=True)
    try:
        first.sql("CREATE TABLE numbers (n BIGINT)")
        first.sql("INSERT INTO numbers (_id,n) VALUES ('row',7)")
        with af.open(aflite_path, no_sync=True) as second:
            with closing(second.sql_cursor("SELECT n FROM numbers")) as cursor:
                first.close()
                assert cursor.fetch()["result"]["rows"] == [["7"]]
            second.sql("INSERT INTO numbers (_id,n) VALUES ('next',8)")
            assert second.sql("SELECT n FROM numbers ORDER BY n")["rows"] == [["7"], ["8"]]
    finally:
        first.close()


@pytest.mark.parametrize(
    "kind,value",
    [
        ("TEXT", "prefix\x00suffix"),
        ("JSONB", {"output": ["prefix\x00suffix"]}),
        ("JSONB", {"prefix\x00suffix": "value"}),
    ],
)
def test_sql_nul_diagnostic_and_atomicity(require_native, aflite_path, kind, value):
    with af.create(aflite_path, no_sync=True) as database:
        database.sql(f"CREATE TABLE items (id BIGINT PRIMARY KEY, item {kind})")
        statement = "INSERT INTO items (id,item) VALUES ($1,$2) ON CONFLICT (id) DO UPDATE SET item=excluded.item"
        with pytest.raises(SQLStateError) as raised:
            database.sql(statement, [1, value])
        assert raised.value.sqlstate == "22P05"
        assert raised.value.diagnostic["parameter_index"] == 2
        assert "parameter $2" in str(raised.value)
        assert "NUL" in str(raised.value)
        detail = json.loads(database._lib.antfly_last_error_detail())
        assert detail["error"]["parameter_index"] == 2
        assert "parameter $2" in detail["error"]["message"]
        assert database.sql("SELECT id FROM items")["rows"] == []
        database.sql(statement, [1, "clean" if kind == "TEXT" else {"output": "clean"}])
        with pytest.raises(SQLStateError) as update:
            database.sql("UPDATE items SET item=$1 WHERE id=1", [value])
        assert update.value.sqlstate == "22P05"
        assert update.value.diagnostic["parameter_index"] == 1
        # Cursor preparation uses the same parameter validation and diagnostics.
        with pytest.raises(SQLStateError) as cursor:
            database.sql_cursor(f"SELECT $1::{kind}", [value])
        assert cursor.value.sqlstate == "22P05"
        assert cursor.value.diagnostic["parameter_index"] == 1


@pytest.mark.parametrize("payload", ['{"v":"\\u0000"}', '{"\\u0000":"v"}'])
@pytest.mark.parametrize("bound", [False, True])
def test_sql_jsonb_cast_rejects_nul(require_native, aflite_path, payload, bound):
    expression = "$1::text::jsonb" if bound else f"'{payload}'::jsonb"
    parameters = [payload] if bound else []
    with af.create(aflite_path, no_sync=True) as database:
        database.sql("CREATE TABLE items (id BIGINT PRIMARY KEY, item JSONB)")
        for statement in [f"SELECT {expression}", f"INSERT INTO items (id,item) VALUES (1,{expression})"]:
            with pytest.raises(SQLStateError) as raised:
                database.sql(statement, parameters)
            assert raised.value.sqlstate == "22P05"
            assert "NUL" in str(raised.value)
        assert database.sql("SELECT id FROM items")["rows"] == []
        database.sql("INSERT INTO items (id,item) VALUES (1,'{}'::jsonb)")
        with pytest.raises(SQLStateError) as raised:
            with closing(database.sql_cursor(f"SELECT {expression} FROM items", parameters)) as cursor:
                cursor.fetch()
        assert raised.value.sqlstate == "22P05"


@pytest.mark.parametrize("storage", [af.Storage.LITE, af.Storage.DIRECTORY])
def test_streamed_file_restore_checks_tail_before_replacement(require_native, tmp_path, storage):
    path = tmp_path / ("live.aflite" if storage == af.Storage.LITE else "live")
    archive = tmp_path / "portable.afb"
    payload = {"data": "abcd" * 200_000}
    with af.create(tmp_path / "source.aflite") as source:
        source.delete_index("full_text_index_v0")
        source.batch_json({"inserts": {"large": payload}})
        source.backup_to_file(archive)
    original = archive.read_bytes()
    assert len(original) > 2 * 256 * 1024
    options = af.OpenOptions(storage=storage)
    opener = af.create_with_options if storage == af.Storage.LITE else af.open_with_options
    with opener(path, options) as live:
        live.batch_json({"inserts": {"old": {"keep": True}}})
    for damaged in (
        original[:-1],
        original[:-1] + bytes([original[-1] ^ 1]),
        original + b"extra",
        original.replace(b"ANTFLYDBAFB\x00\x01", b"ANTFLYDBAFB\x00\x02", 1),
    ):
        archive.write_bytes(damaged)
        with pytest.raises(af.InvalidArgumentError):
            af.restore_file(path, archive, storage=storage, replace=True)
        with af.open_with_options(path, options) as live:
            assert live.lookup("old") == {"keep": True}
    archive.write_bytes(original)
    af.restore_file(path, archive, storage=storage, replace=True)
    with af.open_with_options(path, options) as live:
        assert live.lookup("large") == payload
