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

"""Ordinary schema migration must preserve the single-file Lite handoff."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import shutil
import struct
import subprocess
import zlib
from pathlib import Path

import conftest as harness
import pytest
import requests
from conftest import DEFAULT_ANTFLY_BIN, StandaloneAntflyServer, resolve_binary_path
from helpers import wait_until
from port_reservations import LoopbackPortReservations


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("migrate", [False, True], ids=["fresh", "migrated"])
def test_standalone_lite_file_encryption_through_pgwire(tmp_path, monkeypatch, migrate):
    psycopg = pytest.importorskip("psycopg")
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    keyring = tmp_path / "file-keys.json"
    wrong_keyring = tmp_path / "wrong-file-keys.json"

    def new_keyring(path, name):
        path.write_text(
            json.dumps(
                {"active": name, "keys": [{"id": name, "key": secrets.token_hex(32)}]}
            )
        )
        path.chmod(0o600)

    new_keyring(keyring, "disk")
    passphrase = secrets.token_hex(32)
    encrypted_file = tmp_path / "service.aflite"
    file = tmp_path / "legacy-service.aflite" if migrate else encrypted_file
    document, row, sample = (secrets.token_hex(32) for _ in range(3))
    make_config = harness._write_remote_content_e2e_config
    use_config_keyring = not migrate

    def config(root, **kwargs):
        path = make_config(root, **kwargs)
        settings = json.loads(path.read_text())
        settings.update(
            deployment_mode="standalone",
            disable_shard_alloc=True,
            storage={
                "engine": "lite",
                "lite": {"path": str(file)},
            },
        )
        if use_config_keyring:
            settings["storage"]["lite"]["file_keyring"] = str(keyring)
        path.write_text(json.dumps(settings))
        return path

    monkeypatch.setattr(harness, "_write_remote_content_e2e_config", config)
    server = StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    auth = ("admin", harness.AUTH_BOOTSTRAP_PASSWORD)
    connection = dict(
        host=server.host,
        port=server.pgwire_port,
        dbname="default",
        user=auth[0],
        password=auth[1],
        autocommit=True,
        sslmode="disable",
    )
    failed = True
    try:
        with psycopg.connect(**connection) as pg:
            pg.execute(
                "CREATE TABLE visits(id BIGINT PRIMARY KEY, notes TEXT NOT NULL, "
                "value256 TEXT NOT NULL, value512 TEXT NOT NULL, secret BYTEA NOT NULL)"
            )
            values = pg.execute(
                "SELECT crypt(%s,gen_salt('sha256crypt',1000)), "
                "crypt(%s,gen_salt('sha512crypt',1000))",
                (sample, sample),
                prepare=True,
            ).fetchone()
            assert values[0].startswith("$5$") and values[1].startswith("$6$")
            pg.execute(
                "INSERT INTO visits VALUES (1, %s, %s, %s, "
                "pgp_sym_encrypt(%s, %s, 'cipher-algo=aes256'))",
                (row, *values, sample, passphrase),
            )
            sealed = pg.execute("SELECT secret FROM visits WHERE id=1").fetchone()[0]
            assert sealed and sample.encode() not in sealed
            pg.execute("CREATE INDEX visits_notes ON visits(notes)")
        url = server.api_url + "/tables/patients"
        requests.post(
            url, json={"num_shards": 1}, auth=auth, timeout=30
        ).raise_for_status()
        requests.post(
            url + "/batch",
            json={"inserts": {"p1": {"note": document}}, "sync_level": "full_text"},
            auth=auth,
            timeout=30,
        ).raise_for_status()
        if migrate:
            server.pause(crash=True)
            source_bytes = file.read_bytes()
            assert all(value.encode() in source_bytes for value in values)
            assert sample.encode() not in source_bytes
            assert passphrase.encode() not in source_bytes
            assert row.encode() in source_bytes and document.encode() in source_bytes
            encrypt = [
                binary,
                "lite",
                "encrypt",
                file,
                "--out",
                encrypted_file,
                "--new-keyring",
                keyring,
                "--cipher",
                "aes256-gcm",
            ]
            subprocess.run(encrypt, check=True, capture_output=True, timeout=45)
            output_digest = hashlib.sha256(encrypted_file.read_bytes()).digest()
            duplicate = subprocess.run(encrypt, capture_output=True, timeout=45)
            assert duplicate.returncode != 0, duplicate.stdout
            assert hashlib.sha256(encrypted_file.read_bytes()).digest() == output_digest
            assert file.read_bytes() == source_bytes
            file.unlink()
            file = encrypted_file
        use_config_keyring = False
        command = harness._standalone_stateful_command
        monkeypatch.setattr(
            harness,
            "_standalone_stateful_command",
            lambda *args, **kwargs: [
                *command(*args, **kwargs),
                "--file-keyring",
                str(keyring),
            ],
        )
        server.restart()

        def search_hits(term):
            search = requests.post(
                url + "/query",
                json={"full_text_search": {"query": term}, "limit": 1},
                auth=auth,
                timeout=30,
            )
            search.raise_for_status()
            return search.json()["responses"][0]["hits"]["hits"]

        def verify_reopen(previous=None):
            with psycopg.connect(**connection) as pg:
                assert pg.execute(
                    "SELECT id FROM visits WHERE notes=%s", (row,)
                ).fetchone() == (1,)
                if previous:
                    assert (
                        pg.execute(
                            "SELECT id FROM visits WHERE notes=%s", (previous[0],)
                        ).fetchall()
                        == []
                    )
                assert pg.execute("SELECT notes FROM visits WHERE id=1").fetchone() == (
                    row,
                )
                assert pg.execute(
                    "SELECT value256, value512, crypt(%s,value256), crypt(%s,value512) "
                    "FROM visits WHERE id=1",
                    (sample, sample),
                    prepare=True,
                ).fetchone() == (*values, *values)
                assert pg.execute(
                    "SELECT secret, pgp_sym_decrypt(secret, %s) FROM visits WHERE id=1",
                    (passphrase,),
                    prepare=True,
                ).fetchone() == (sealed, sample)
            response = requests.get(url + "/documents/p1", auth=auth, timeout=30)
            response.raise_for_status()
            assert response.json() == {"note": document}
            assert search_hits(document)[0]["_id"] == "p1"
            if previous:
                assert not search_hits(previous[1])

        def protected_bytes(target):
            data = target.read_bytes()
            assert data and sealed not in data
            for marker in (*markers, sample, passphrase, *values):
                assert marker.encode() not in data
            return data

        def inspect_protection(target, ring):
            result = subprocess.run(
                [
                    binary,
                    "backup",
                    "inspect",
                    "--input",
                    target,
                    "--file-keyring",
                    ring,
                    "--staging-dir",
                    tmp_path,
                ],
                check=True,
                capture_output=True,
                timeout=45,
            )
            report = json.loads(result.stdout)
            assert report["completeness"]["scan_complete"], report
            assert report["inventory"]["documents"] == 2
            return report["source"]["file_protection"]

        markers = [row, document]
        verify_reopen()
        # Only the successor keyring is present on each restart. The rotated
        # copy contains both storage models and their derived indexes.
        for action in ("rewrap", "rekey"):
            server.pause(crash=True)
            before = inspect_protection(file, keyring)
            source_digest = hashlib.sha256(protected_bytes(file)).digest()
            successor = tmp_path / f"{action}.json"
            new_keyring(successor, action)
            output = tmp_path / f"{action}.aflite"
            subprocess.run(
                [
                    binary,
                    "lite",
                    "--file-keyring",
                    keyring,
                    action,
                    file,
                    "--out",
                    output,
                    "--new-keyring",
                    successor,
                ],
                check=True,
                capture_output=True,
                timeout=45,
            )
            protected_bytes(output)
            after = inspect_protection(output, successor)
            assert after["wrapping_key_id"] == action
            assert after["cipher"] == "aes256-gcm"
            assert (before["file_id"] == after["file_id"]) == (action == "rewrap")
            assert hashlib.sha256(file.read_bytes()).digest() == source_digest
            refused = subprocess.run(
                [binary, "lite", "--file-keyring", keyring, "check", output],
                capture_output=True,
                timeout=45,
            )
            assert refused.returncode != 0
            file.unlink()
            keyring.unlink()
            file, keyring = output, successor
            server.resume()
            verify_reopen()

            # New durable writes must update both indexes under the successor.
            previous = (row, document)
            row, document = secrets.token_hex(32), secrets.token_hex(32)
            markers.extend((row, document))
            with psycopg.connect(**connection) as pg:
                pg.execute("UPDATE visits SET notes=%s WHERE id=1", (row,))
            requests.post(
                url + "/batch",
                json={"inserts": {"p1": {"note": document}}, "sync_level": "full_text"},
                auth=auth,
                timeout=30,
            ).raise_for_status()
            server.pause(crash=True)
            server.resume()
            verify_reopen(previous)
        failed = False
    finally:
        server.stop(test_failed=failed)

    stored = protected_bytes(file)
    # The negative restart also uses the current key ID with different bytes.
    new_keyring(wrong_keyring, "rekey")
    subprocess.run(
        [binary, "lite", "--file-keyring", keyring, "check", file],
        check=True,
        capture_output=True,
        timeout=45,
    )
    inspected = subprocess.run(
        [
            binary,
            "backup",
            "inspect",
            "--input",
            file,
            "--file-keyring",
            keyring,
            "--staging-dir",
            keyring,
        ],
        check=True,
        capture_output=True,
        timeout=45,
    )
    inventory = json.loads(inspected.stdout)
    assert inventory["completeness"]["scan_complete"], inventory
    assert inventory["inventory"]["documents"] == 2, inventory
    assert inventory["compatibility"]["verdict"] == "blocked", inventory
    assert inventory["compatibility"]["restore_blocker"] == (
        "coordinated_portable_export_required"
    ), inventory
    assert hashlib.sha256(file.read_bytes()).digest() == hashlib.sha256(stored).digest()
    plain = tmp_path / "plain.aflite"
    subprocess.run(
        [binary, "lite", "init", plain], check=True, capture_output=True, timeout=45
    )
    data_dir = tmp_path / "bad-restart"
    data_dir.mkdir()
    for target, flags in (
        (file, []),
        (file, ["--file-keyring", wrong_keyring]),
        (plain, ["--file-keyring", keyring]),
    ):
        digest = hashlib.sha256(target.read_bytes()).digest()
        refused = subprocess.run(
            [
                binary,
                "standalone",
                "--storage-engine",
                "lite",
                "--storage-path",
                target,
                "--data-dir",
                data_dir,
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--health",
                "false",
                *flags,
            ],
            capture_output=True,
            timeout=45,
        )
        assert refused.returncode != 0, refused.stdout
        assert hashlib.sha256(target.read_bytes()).digest() == digest


def write_pre_enrollment_lite(binary: str, directory: Path) -> Path:
    db = directory / "legacy.aflite"
    schema = directory / "legacy-schema.json"
    schema.write_text(json.dumps({"managed_encryption": {"field": "notes"}}))
    batch = directory / "legacy-batch.json"
    batch.write_text(json.dumps({"inserts": {"patient-1": {"notes": "legacy-note"}}}))
    for args in (
        ["init", db],
        ["schema", "set", db, "--file", schema],
        ["batch", db, "--file", batch],
    ):
        subprocess.run(
            [binary, "lite", *args], check=True, capture_output=True, timeout=90
        )
    return db


def test_pre_enrollment_lite_schema_refuses_cold_row_access_after_upgrade(tmp_path):
    old = os.environ.get("ANTFLY_BASELINE_BIN")
    new = os.environ.get("ANTFLY_BIN")
    if not old or not new:
        pytest.skip(
            "Set ANTFLY_BASELINE_BIN and ANTFLY_BIN to qualify the Lite upgrade"
        )
    old = resolve_binary_path(old)
    new = resolve_binary_path(new)
    assert not os.path.samefile(old, new)
    db = write_pre_enrollment_lite(old, tmp_path)
    lookup = ["lite", "lookup", db, "--key", "patient-1"]
    original = subprocess.run(
        [old, *lookup], check=True, capture_output=True, timeout=90
    )
    assert b"legacy-note" in original.stdout
    refused = subprocess.run([new, *lookup], capture_output=True, timeout=90)
    assert refused.returncode != 0, refused.stdout
    assert b"InvalidSchemaUpdateRequest" in refused.stderr
    assert b"legacy-note" not in refused.stdout + refused.stderr
    recovered = subprocess.run(
        [old, *lookup], check=True, capture_output=True, timeout=90
    )
    assert recovered.stdout == original.stdout


class SeededLiteServer(StandaloneAntflyServer):
    def __init__(self, binary: str, seed: Path):
        self.seed = seed
        super().__init__(binary, "127.0.0.1", 0, storage_engine="lite")

    def _start_process(self, *, truncate_logs: bool) -> None:
        destination = self.root / "db.aflite"
        if not destination.exists():
            shutil.copy2(self.seed, destination)
        super()._start_process(truncate_logs=truncate_logs)


def write_binary_schema_archive(path: Path):
    """A valid released ASCH v11 schema, with no public JSON contract."""

    def u32(value):
        return struct.pack("<I", value)

    def string(value):
        return u32(len(value)) + value

    schema = (
        b"ASCH"
        + u32(11)
        + u32(1)
        + string(b"doc")
        + struct.pack("<Q", 1_000_000_000)
        + string(b"_timestamp")
        + b"\0"
        + u32(0) * 3
    )
    entries = [
        (b"\0\0__metadata__:schema", schema),
        (b"\0\0__metadata__:schema_v1", schema),
    ]
    metadata = u32(len(entries)) + b"".join(
        string(key) + string(value) for key, value in entries
    )
    header = bytearray(64)
    header[:8] = b"ANTFLYB\n"
    struct.pack_into("<IIq", header, 8, 1, 0, 0)
    struct.pack_into("<II", header, 40, 1, 1)
    struct.pack_into("<I", header, 48, zlib.crc32(header[:48]))
    blocks = [
        (2, b"{}"),
        (3, string(b"default") + u32(0) + string(b"") + string(b"")),
        (24, metadata),
        (240, struct.pack("<IQQQQ", 0, 0, 0, 0, 0)),
        (255, struct.pack("<IIQQ", 1, 1, 0, 0)),
    ]

    def block(kind, payload):
        framed = struct.pack("<BBI", kind, 0, len(payload)) + payload
        return framed + u32(zlib.crc32(framed))

    path.write_bytes(
        header + b"".join(block(kind, payload) for kind, payload in blocks)
    )


def test_binary_schema_adoption_refuses_transfer_and_allows_embedded_repair(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    archive = tmp_path / "typed.afb"
    seed = tmp_path / "typed.aflite"
    write_binary_schema_archive(archive)
    subprocess.run(
        [binary, "lite", "restore", str(archive), "--out", str(seed)],
        capture_output=True,
        check=True,
        timeout=60,
    )
    # Neither transfer entry point may invent a public default for a binary-only
    # schema, or publish an artifact before the source owner repairs its contract.
    with LoopbackPortReservations() as ports:
        target = f"http://127.0.0.1:{ports.reserve()}"
        for source in (archive, seed):
            stage = tmp_path / ("stage-" + source.suffix[1:])
            stage.mkdir()
            transfer = subprocess.run(
                [
                    binary,
                    "--no-agent",
                    "restore",
                    "--input",
                    str(source),
                    "--table",
                    "binary_only",
                    "--connection",
                    "unused",
                    "--location",
                    stage.as_uri(),
                    "--url",
                    target,
                ],
                text=True,
                capture_output=True,
                timeout=30,
            )
            assert transfer.returncode != 0, transfer.stdout
            assert not list(stage.iterdir()), transfer.stdout + transfer.stderr
    refused = subprocess.run(
        [
            binary,
            "standalone",
            "--storage-engine",
            "lite",
            "--storage-path",
            str(seed),
            "--data-dir",
            str(tmp_path / "refused"),
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--health",
            "false",
        ],
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert refused.returncode != 0, refused.stdout
    assert "binary-only schema" in refused.stderr, refused.stderr
    schema = {
        "version": 2,
        "default_type": "doc",
        "ttl": {"duration": "1h"},
        "document_schemas": {
            "doc": {"schema": {"type": "object", "additionalProperties": True}}
        },
    }
    public = tmp_path / "schema.json"
    public.write_text(json.dumps(schema))
    # This must still be permitted after refusal: no adoption alias or owner
    # marker may have escaped from the failed transfer.
    subprocess.run(
        [binary, "lite", "schema", "set", str(seed), "--file", str(public)],
        capture_output=True,
        check=True,
        timeout=30,
    )
    server = SeededLiteServer(binary, seed)
    failed = True
    try:
        response = requests.get(server.api_url + "/tables/default", timeout=30)
        assert response.ok, response.text
        assert response.json()["schema"] == schema
        response = requests.post(
            server.api_url + "/tables/default/batch",
            json={"inserts": {"repaired": {"body": "portable"}}, "sync_level": "write"},
            timeout=30,
        )
        assert response.ok, response.text
        failed = False
    finally:
        server.stop(test_failed=failed)


def test_lite_schema_migration_and_document_survive_file_only_handoff(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    seed = tmp_path / "embedded.aflite"
    subprocess.run([binary, "lite", "init", str(seed)], capture_output=True, check=True)
    servers = []
    failed = True
    try:
        first = SeededLiteServer(binary, seed)
        servers.append(first)
        table_url = first.api_url + "/tables/default"
        response = requests.put(
            table_url + "/schema",
            json={
                "default_type": "doc",
                "document_schemas": {
                    "doc": {
                        "schema": {
                            "type": "object",
                            "properties": {"body": {"type": "string"}},
                        }
                    }
                },
            },
            timeout=30,
        )
        assert response.ok, response.text
        assert response.json()["schema"]["version"] == 1

        def current_table():
            response = requests.get(table_url, timeout=30)
            assert response.ok, response.text
            return response.json()

        completed = wait_until(
            current_table,
            timeout_s=60,
            interval_s=0.2,
            ready_when=lambda table: table is not None and not table.get("migration"),
        )
        assert completed is not None and not completed.get("migration"), completed
        response = requests.post(
            table_url + "/batch",
            json={
                "inserts": {"after-migration": {"body": "portable"}},
                "sync_level": "write",
            },
            timeout=30,
        )
        assert response.ok, response.text
        first.pause()

        # Copy only the file into a fresh server directory. No predecessor
        # identities, journals, or directory-owned root proofs are transferred.
        second = SeededLiteServer(binary, first.root / "db.aflite")
        servers.append(second)
        response = requests.get(second.api_url + "/tables/default", timeout=30)
        assert response.ok, response.text
        assert response.json()["schema"]["version"] == 1
        assert not response.json().get("migration")
        response = requests.get(
            second.api_url + "/tables/default/documents/after-migration", timeout=30
        )
        assert response.ok, response.text
        assert response.json() == {"body": "portable"}
        second.pause()

        # Serving the returned file again must retain the same property.
        third = SeededLiteServer(binary, second.root / "db.aflite")
        servers.append(third)
        response = requests.get(
            third.api_url + "/tables/default/documents/after-migration", timeout=30
        )
        assert response.ok, response.text
        assert response.json() == {"body": "portable"}
        failed = False
    finally:
        for server in reversed(servers):
            server.stop(test_failed=failed)


def test_embedded_text_segments_survive_standalone_adoption(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    seed = tmp_path / "search.aflite"
    subprocess.run([binary, "lite", "init", str(seed)], capture_output=True, check=True)
    batch = tmp_path / "batch.json"
    batch.write_text(
        json.dumps({"inserts": {"a": {"title": "alpha"}, "b": {"title": "beta"}}})
    )
    for args in [
        ["batch", str(seed), "--file", str(batch)],
        ["run-until-idle", str(seed)],
    ]:
        subprocess.run(
            [binary, "lite", *args], capture_output=True, check=True, timeout=60
        )
    server = SeededLiteServer(binary, seed)
    failed = True
    try:
        url = server.api_url + "/tables/default/query"

        def ready():
            for search, count in [({"match_all": {}}, 2), ({"query": "alpha"}, 1)]:
                response = requests.post(
                    url, json={"full_text_search": search}, timeout=10
                )
                if response.status_code == 503:
                    return False
                assert response.ok, response.text
                hits = response.json()["responses"][0]["hits"]
                assert hits["total"]["value"] == count, response.text
            return True

        assert wait_until(ready, timeout_s=60), server.log_path.read_text()[-20000:]
        failed = False
    finally:
        server.stop(test_failed=failed)


def test_offline_schema_setter_rejects_unenrolled_field_policy(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    db = tmp_path / "records.aflite"
    schema_file = tmp_path / "schema.json"

    def lite(*args, check=True):
        return subprocess.run(
            [binary, "lite", *args],
            cwd=tmp_path,
            capture_output=True,
            timeout=90,
            check=check,
        )

    lite("init", db)
    ordinary = {"storage_mode": "document"}
    initial = json.loads(lite("schema", "get", db).stdout)
    policy = {
        "field": "notes",
        "read_role": "reader",
        "write_role": "author",
        "decrypt_role": "clinician",
    }
    for declaration in (
        {"managed_encryption": policy},
        {"schema": {"managed_encryption": policy}},
    ):
        schema_file.write_text(json.dumps(declaration))
        assert lite("schema", "set", db, "--file", schema_file, check=False).returncode
        assert json.loads(lite("schema", "get", db).stdout) == initial
    schema_file.write_text(json.dumps(ordinary))
    lite("schema", "set", db, "--file", schema_file)
    assert json.loads(lite("schema", "get", db).stdout) == ordinary
