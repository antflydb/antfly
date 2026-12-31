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

"""Exercise coordinated SQL writes with stock PostgreSQL logical replication."""

import hashlib
import json
import os
import shutil
import subprocess
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path
from urllib.parse import quote

import conftest as harness
import pytest
import requests
from helpers import wait_until
from port_reservations import find_free_port
from publication_rollout import publication_catalog_read as _publication_catalog_read
from store_root_fixture import registered_local_incarnation
from test_backup_restore import (
    PgwireBackupCluster,
    _admit_metadata_transition,
    _assert_markers_absent,
    _assert_table_protection,
    _enroll_store_root_once,
    _placement_rosters,
    _retained_row_markers,
    _session_directory,
    _verify_directory_key,
    _wait_for_constraints_enforced,
)
from test_standalone_trusted_principal import _token


def _journal_client(server, psql, port):
    env = {
        **os.environ,
        "PGPASSWORD": harness.AUTH_BOOTSTRAP_PASSWORD,
        "PGSSLMODE": "disable",
        "PGGSSENCMODE": "disable",
        "PGCONNECT_TIMEOUT": "5",
    }

    def sql(*statements):
        return subprocess.run(
            [
                psql,
                "-XAt",
                "--dbname",
                f"host=127.0.0.1 port={port} user=admin dbname=default",
                "-v",
                "ON_ERROR_STOP=1",
                "-v",
                "VERBOSITY=verbose",
                *(arg for statement in statements for arg in ("-c", statement)),
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
        )

    def eventually(statement, *, expect_unenrolled=False):
        last_error = None

        def ready():
            nonlocal last_error
            result = sql(statement)
            if result.returncode == 0:
                assert not expect_unenrolled, "owner admitted without its signer"
                return True
            if expect_unenrolled and "ERROR:  55000:" in result.stderr:
                assert "physical store root is not enrolled" in result.stderr, result
                return True
            last_error = result.stderr
            # Roster activation changes the write's catalog cut. Only a
            # definite pre-commit rejection may retry this fixture write.
            assert (
                "ERROR:  53300:" in result.stderr
                or "ERROR:  40001: The table or policy definition changed"
                in result.stderr
            ), result.stderr
            return False

        assert wait_until(ready, timeout_s=30), (last_error, server.debug_logs())

    return sql, eventually


def _enroll_native_owner(binary, server):
    incarnation = registered_local_incarnation(server)
    proof = subprocess.check_output(
        [
            binary,
            "internal",
            "store-root",
            "proof",
            "--replica-root-dir",
            str(server.replica_root),
            "--metadata-incarnation",
            incarnation,
            "--node-id",
            "2",
            "--store-id",
            "2",
        ],
        timeout=10,
    )
    request = json.loads(proof)
    assert request["identity"]["pq_key_id"] and request["mldsa87"]["signature"]
    _enroll_store_root_once(requests, server.api_url, request)


@pytest.mark.e2e_resource("antfly_process")
def test_schema_validation_enrolled_owner_recovery():
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    psql = os.environ.get("ANTFLY_TEST_PSQL_BIN") or shutil.which("psql")
    if not psql:
        pytest.skip("requires psql")
    port = find_free_port()
    server = harness.StatefulAntflyServer(
        binary,
        "127.0.0.1",
        0,
        auth_enabled=True,
        enroll_store_root=False,
        data_config={"pgwire": {"enabled": True, "bind_port": port}},
    )
    sql, eventually = _journal_client(server, psql, port)
    try:
        eventually("CREATE TABLE schema_probe (id BIGINT PRIMARY KEY, label TEXT)")
        eventually("INSERT INTO schema_probe VALUES (1, 'preserved')")

        ddl = "ALTER TABLE schema_probe ALTER COLUMN label SET NOT NULL"
        eventually(ddl, expect_unenrolled=True)
        _enroll_native_owner(binary, server)
        eventually(
            "CREATE TABLE historical_probe (id BIGINT PRIMARY KEY, label TEXT, detail TEXT)"
        )
        eventually("INSERT INTO historical_probe VALUES (1, 'historical', 'original')")
        eventually("ALTER TABLE historical_probe ALTER COLUMN label SET NOT NULL")

        with _withhold_publication_signer(server.replica_root):
            eventually(ddl, expect_unenrolled=True)
        eventually("INSERT INTO schema_probe VALUES (2, NULL)")
        eventually("UPDATE schema_probe SET label = 'fixed' WHERE id = 2")
        eventually(ddl)
        server.pause(crash=True)
        server.resume()
        expected = "preserved\nfixed"

        def recovered():
            rows = sql("SELECT label FROM schema_probe ORDER BY id")
            return rows.returncode == 0 and rows.stdout.strip() == expected

        assert wait_until(recovered, timeout_s=45), server.debug_logs()
        violation = sql("INSERT INTO schema_probe VALUES (3, NULL)")
        assert violation.returncode != 0 and "23502" in violation.stderr, violation
        legacy = sql("SELECT label FROM historical_probe WHERE id = 1")
        assert legacy.returncode == 0 and legacy.stdout.strip() == "historical", legacy
        rejected = sql("INSERT INTO historical_probe VALUES (2, NULL, 'detail')")
        assert rejected.returncode != 0 and "23502" in rejected.stderr, rejected

        # The older constraint survives, but a fresh validation on that
        # same table must use the newly enrolled signer after recovery.
        new_ddl = "ALTER TABLE historical_probe ALTER COLUMN detail SET NOT NULL"
        with _withhold_publication_signer(server.replica_root):
            eventually(new_ddl, expect_unenrolled=True)
        eventually("INSERT INTO historical_probe VALUES (3, 'later', NULL)")
        eventually("UPDATE historical_probe SET detail = 'updated' WHERE id = 3")
        eventually(new_ddl)
        violation = sql("INSERT INTO historical_probe VALUES (4, 'later', NULL)")
        assert violation.returncode != 0 and "23502" in violation.stderr, violation
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_journal_publication_requires_enrolled_root():
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    psql = os.environ.get("ANTFLY_TEST_PSQL_BIN") or shutil.which("psql")
    if not psql:
        pytest.skip("requires psql")
    port = find_free_port()
    server = harness.StatefulAntflyServer(
        binary,
        "127.0.0.1",
        0,
        auth_enabled=True,
        enroll_store_root=False,
        data_config={"pgwire": {"enabled": True, "bind_port": port}},
    )
    sql, eventually = _journal_client(server, psql, port)
    try:
        eventually("CREATE TABLE publication_probe (id BIGINT PRIMARY KEY)")
        eventually("INSERT INTO publication_probe VALUES (1)")
        ddl = "CREATE PUBLICATION changes FOR TABLE publication_probe"
        rejected = sql(ddl)
        assert rejected.returncode != 0
        assert "ERROR:  55000:" in rejected.stderr
        assert "physical store root is not enrolled" in rejected.stderr
        eventually("INSERT INTO publication_probe VALUES (2)")

        _enroll_native_owner(binary, server)
        # The catalog can create the draft without owner evidence. An
        # enrolled owner with no signing seed must leave it unbound.
        with _withhold_publication_signer(server.replica_root):
            admitted = sql(ddl)
            assert admitted.returncode != 0, admitted.stdout
            assert "ERROR:  40003:" in admitted.stderr, admitted.stderr
            draft = _publication_catalog_read(
                server.metadata_admin_url,
                {"sql_publication_capture_work": {"after": None}},
            )
            assert draft["revision"] == 0 and draft["action"]["observe"], draft

        def restart():
            server.pause(crash=True)
            server.resume()

        _check_collection_signer_recovery(
            server,
            sql,
            server.metadata_admin_url,
            [server.replica_root],
            "INSERT INTO publication_probe VALUES (73)",
            restart,
        )
        eventually("INSERT INTO publication_probe VALUES (3)")
        duplicate = sql(ddl)
        assert duplicate.returncode != 0 and "ERROR:  42710:" in duplicate.stderr
    finally:
        server.stop()


@contextmanager
def _withhold_publication_signer(root):
    key = root / "root_signing_identity.v2.checkpoint"
    saved = key.with_suffix(".withheld")
    assert not saved.exists()
    key.rename(saved)
    try:
        yield
    finally:
        assert not key.exists()
        saved.rename(key)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("trusted", [False, True], ids=["ordinary", "trusted"])
def test_offline_session_encryption(monkeypatch, trusted):
    from encrypted_volumes import encrypted_image

    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    psql = os.environ.get("ANTFLY_TEST_PSQL_BIN") or shutil.which("psql")
    if not psql:
        pytest.skip("requires psql")
    if trusted:
        monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", os.urandom(32).hex())
        monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", "session-upgrade")
    with encrypted_image("session-upgrade") as work:
        monkeypatch.setenv("TMPDIR", str(work))
        monkeypatch.setenv(
            "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", harness.AUTH_BOOTSTRAP_PASSWORD
        )
        server = PgwireBackupCluster(binary, {}, backend="raft", root_parent=work)
        try:
            ring = server.root / "primary.json"
            wrong = server.root / "wrong.json"
            _write_spool_keyring(ring, "sessions")
            _write_spool_keyring(wrong, "sessions")
            sql, eventually = _journal_client(server, psql, server.pgwire_ports[0])
            result = sql("BEGIN", "SELECT 1", "ROLLBACK")
            assert result.returncode == 0, result.stderr

            def encrypt(root, keyring):
                return subprocess.run(
                    [binary, "storage", "encrypt-session-store", root, keyring],
                    capture_output=True,
                    timeout=30,
                )

            def migrate():
                ids = set()
                for node, volume in zip(
                    server.data_node_ids, server.data_volumes, strict=True
                ):
                    root = volume / f"data-{node}-replicas"
                    identity = (root / "root_identity.checkpoint").read_bytes()
                    path, owner = _session_directory(root, identity)
                    envelope = path / "directory.key"
                    assert not envelope.exists()
                    first = encrypt(root, ring)
                    assert first.returncode == 0, first.stderr
                    original = envelope.read_bytes()
                    receipt = _verify_directory_key(
                        binary, path, owner, ring, "sessions"
                    )
                    assert json.loads(first.stdout) == receipt
                    assert encrypt(root, wrong).returncode > 0
                    repeated = encrypt(root, ring)
                    assert repeated.returncode == 0, repeated.stderr
                    assert json.loads(repeated.stdout) == receipt
                    assert envelope.read_bytes() == original
                    ids.add(receipt["store_id"])
                assert len(ids) == len(server.data_node_ids)

            live = server.data_volumes[0] / "data-4-replicas"
            refused = encrypt(live, ring)
            assert refused.returncode > 0
            assert b"GenerationTransitionActive" in refused.stderr, refused.stderr
            server.process_env["ANTFLY_RAFT_PRIMARY_KEYRING"] = str(ring)
            server.restart_cold_majority(
                metadata=False, voters=(0, 1, 2), inspect_stopped=migrate
            )

            # HTTP status can precede pgwire authentication after a cold start.
            def ready():
                probe = sql("SELECT 1")
                return probe.returncode == 0 and probe.stdout.strip() == "1"

            assert wait_until(ready, timeout_s=45), server.debug_logs()
            eventually("CREATE TABLE session_upgrade (id BIGINT PRIMARY KEY)")
            eventually("INSERT INTO session_upgrade VALUES (73)")
            result = sql("SELECT id FROM session_upgrade")
            assert result.returncode == 0 and result.stdout.strip() == "73", result
        finally:
            server.stop()


@contextmanager
def _encrypted_raft_owner_cluster(monkeypatch, name):
    from encrypted_volumes import encrypted_image

    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    psql = os.environ.get("ANTFLY_TEST_PSQL_BIN") or shutil.which("psql")
    if not psql:
        pytest.skip("requires psql")
    with encrypted_image(name) as work:
        monkeypatch.setenv("TMPDIR", str(work))
        monkeypatch.setenv(
            "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", harness.AUTH_BOOTSTRAP_PASSWORD
        )
        server = PgwireBackupCluster(
            binary,
            {},
            backend="raft",
            root_parent=work,
            protect_primary=True,
            protect_raft_transfer=True,
            protect_raft_wal=True,
        )
        try:
            yield server, psql
        except Exception:
            print(server.debug_logs())
            raise
        finally:
            server.stop()


@pytest.mark.e2e_resource("antfly_process")
def test_encrypted_raft_schema_validation_recovery(monkeypatch):
    with _encrypted_raft_owner_cluster(monkeypatch, "raft-schema") as (server, psql):
        _, eventually = _journal_client(server, psql, server.pgwire_ports[0])
        eventually("CREATE TABLE schema_probe (id BIGINT PRIMARY KEY, label TEXT)")
        secret = os.urandom(24).hex()
        eventually(f"INSERT INTO schema_probe VALUES (1, '{secret}')")
        leader = server.metadata_stable_leader_id(timeout_s=30)
        assert leader is not None, server.debug_logs()
        groups = server.metadata_snapshot(leader - 1)["ranges"]
        assert len(groups) == 1, groups
        group = int(groups[0]["group_id"])
        node = int(server.wait_for_group_leader(group)["leader_store_id"])
        leader_read, eventually = _journal_client(
            server, psql, server.pgwire_ports[server.data_node_ids.index(node)]
        )
        eventually("ALTER TABLE schema_probe ALTER COLUMN label SET NOT NULL")

        def recovered(read):
            rows = read("SELECT label FROM schema_probe WHERE id = 1")
            return rows.returncode == 0 and rows.stdout.strip() == secret

        # Metadata must reopen accepted evidence with public enrollment
        # alone. Restore the private keys before restarting data owners.
        with ExitStack() as withheld:
            for owner, volume in zip(
                server.data_node_ids, server.data_volumes, strict=True
            ):
                root = volume / f"data-{owner}-replicas"
                withheld.enter_context(_withhold_publication_signer(root))
            server.restart_cold_majority(metadata=True, voters=(0, 1, 2))
            assert server.metadata_stable_leader_id(timeout_s=45) is not None, (
                server.debug_logs()
            )
            assert wait_until(lambda: recovered(leader_read), timeout_s=45), (
                server.debug_logs()
            )
        server.restart_cold_majority(
            metadata=False,
            voters=(0, 1, 2),
            inspect_stopped=lambda: _assert_table_protection(
                server, [group], _retained_row_markers({"label": secret})
            ),
        )
        for port in server.pgwire_ports:
            read, _ = _journal_client(server, psql, port)

            assert wait_until(lambda read=read: recovered(read), timeout_s=45), (
                server.debug_logs()
            )
            violation = read("INSERT INTO schema_probe VALUES (2, NULL)")
            assert violation.returncode != 0 and "23502" in violation.stderr, violation


@pytest.mark.e2e_resource("antfly_process")
def test_encrypted_raft_journal_publication_recovery(monkeypatch):
    with _encrypted_raft_owner_cluster(monkeypatch, "raft-journal") as (server, psql):
        sql, eventually = _journal_client(server, psql, server.pgwire_ports[0])
        eventually(
            "CREATE TABLE publication_probe (id BIGINT PRIMARY KEY, secret TEXT)"
        )
        eventually("INSERT INTO publication_probe VALUES (1, 'seed')")
        admitted = sql("CREATE PUBLICATION changes FOR TABLE publication_probe")
        if admitted.returncode:
            assert "ERROR:  40003:" in admitted.stderr, admitted.stderr
        roots = [
            volume / f"data-{node}-replicas"
            for node, volume in zip(
                server.data_node_ids, server.data_volumes, strict=True
            )
        ]
        leader = server.metadata_stable_leader_id(timeout_s=30)
        assert leader is not None, server.debug_logs()
        groups = server.metadata_snapshot(leader - 1)["ranges"]
        assert len(groups) == 1, groups
        status = server.wait_for_group_leader(int(groups[0]["group_id"]))
        node = int(status["leader_store_id"])
        sql, eventually = _journal_client(
            server, psql, server.pgwire_ports[server.data_node_ids.index(node)]
        )
        aborted, committed = (os.urandom(24).hex() for _ in range(2))
        capture = _check_collection_signer_recovery(
            server,
            sql,
            server.metadata_admin_urls[leader - 1],
            roots,
            f"INSERT INTO publication_probe VALUES (73, '{aborted}')",
        )
        server.assert_processes_alive()
        eventually(f"INSERT INTO publication_probe VALUES (74, '{committed}')")
        server.restart_cold_majority(
            metadata=False,
            voters=(0, 1, 2),
            inspect_stopped=lambda: _assert_table_protection(
                server,
                [int(capture["group_id"])],
                _retained_row_markers({"aborted": aborted, "committed": committed}),
            ),
        )
        for port in server.pgwire_ports:
            read, _ = _journal_client(server, psql, port)

            def recovered():
                result = read("SELECT id, secret FROM publication_probe ORDER BY id")
                return (
                    result.returncode == 0
                    and result.stdout.strip() == f"1|seed\n74|{committed}"
                )

            assert wait_until(recovered, timeout_s=45), server.debug_logs()


def _check_collection_signer_recovery(server, sql, url, roots, insert, restart=None):
    ready = requests.post(
        url + "/internal/v1/catalog/store-root-readiness",
        headers=harness.internal_service_headers(),
        timeout=5,
    )
    ready.raise_for_status()
    # Collection requires decoder 378. The terminal receipt that precedes
    # the purge requires 379. Check both before preparing the transaction.
    assert ready.json()["activated_version"] >= 379

    def read(request):
        return _publication_catalog_read(url, request)

    def pending():
        return read({"sql_publication_capture_work": {"collection": {"next": None}}})

    def record():
        records = read({"sql_prepared_read": {"gid": "collection_signer_recovery"}})[
            "records"
        ]
        return records[0] if records else None

    assert pending() is None
    assert wait_until(
        lambda: read({"sql_publication_capture_work": {"after": None}}) is None,
        timeout_s=45,
    ), server.debug_logs()
    result = sql(
        "BEGIN",
        insert,
        "PREPARE TRANSACTION 'collection_signer_recovery'",
    )
    assert result.returncode == 0, (result.stderr, server.debug_logs())
    prepared = record()
    assert prepared and prepared.get("publication_captures")
    # No owner may discharge the debt with only a classical receipt.
    with ExitStack() as withheld:
        for root in roots:
            withheld.enter_context(_withhold_publication_signer(root))
        result = sql("ROLLBACK PREPARED 'collection_signer_recovery'")
        # The abort decision is durable, but decoder 379 requires the
        # terminal proof before metadata can hand off to collection. Never
        # replay ROLLBACK on the indeterminate pgwire result.
        assert result.returncode != 0 and "ERROR:  40003:" in result.stderr, result

        def blocked():
            current = record()
            assert current and current["decision"]["status"] == "aborted", current
            assert current["publication_captures"] == prepared["publication_captures"]
            assert not current.get("publication_terminals")
            assert not current.get("publication_abort_fences")
            assert pending() is None
            return current["phase"] == "resolved"

        assert wait_until(blocked, timeout_s=20), server.debug_logs()
        if restart:
            restart()
        until = time.monotonic() + 5
        while time.monotonic() < until:
            assert blocked()
            time.sleep(0.4)
    # HTTP health can precede owner replay, and native boot itself can
    # require the withheld signer. Verify the restarted data path once keys
    # are back, within the same recovery deadline as collection. Only retry
    # reads. A successful read with a missing or aborted row is a failure.
    replayed = restart is None
    last_read_error = None

    def recovered():
        nonlocal replayed, last_read_error
        if not replayed:
            rows = sql("SELECT id FROM publication_probe ORDER BY id")
            if rows.returncode:
                last_read_error = rows.stderr
                return False
            assert rows.stdout.splitlines() == ["1", "2"], rows
            replayed = True
        return record() is None and pending() is None

    assert wait_until(recovered, timeout_s=60), (
        replayed,
        last_read_error,
        record(),
        pending(),
        server.debug_logs(),
    )
    return prepared["publication_captures"][0]


def _write_spool_keyring(path, key_id):
    path.write_text(
        json.dumps(
            {"active": key_id, "keys": [{"id": key_id, "key": os.urandom(32).hex()}]}
        )
    )
    path.chmod(0o600)


@pytest.mark.e2e_resource("antfly_process")
def test_protected_spool_provision_and_rewrap(tmp_path):
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    spool = tmp_path / "protected"
    old = tmp_path / "old.json"
    new = tmp_path / "new.json"
    _write_spool_keyring(old, "one")
    _write_spool_keyring(new, "two")

    def storage(*args, succeeds=True):
        result = subprocess.run(
            [binary, "storage", *map(str, args)],
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert (result.returncode == 0) == succeeds, result.stderr
        return result.stdout.strip()

    namespace = storage("provision-pgwire-spool", spool, "--keyring", old)
    assert len(bytes.fromhex(namespace)) == 32
    before = (spool / "artifact.key").read_bytes()
    storage("provision-pgwire-spool", spool, succeeds=False)
    storage("provision-pgwire-spool", spool, "--keyring", old, succeeds=False)
    storage("rewrap-pgwire-spool", spool, "01" * 32, old, new, succeeds=False)
    assert (spool / "artifact.key").read_bytes() == before
    storage("rewrap-pgwire-spool", spool, namespace, old, new)
    after = (spool / "artifact.key").read_bytes()
    assert before != after
    storage("rewrap-pgwire-spool", spool, namespace, old, new, succeeds=False)
    assert (spool / "artifact.key").read_bytes() == after
    storage("rewrap-pgwire-spool", spool, namespace, new, old)


@pytest.mark.e2e_resource("antfly_process")
def test_spool_offline_copy_and_rekey(tmp_path):
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )

    def storage(*args, reject=False):
        result = subprocess.run(
            [binary, "storage", *args], capture_output=True, text=True, timeout=30
        )
        assert (result.returncode != 0) == reject, (args, result.stderr)
        return result.stdout.strip()

    source, first, second = (tmp_path / name for name in ("plain", "first", "second"))
    old, new = tmp_path / "one.json", tmp_path / "two.json"
    _write_spool_keyring(old, "one")
    _write_spool_keyring(new, "two")
    source.mkdir()
    logical = storage("provision-pgwire-spool", source)
    payload = b"private-spool-content-" * 40000
    digest = hashlib.sha256(payload).hexdigest()
    relative = Path("sha256") / digest[:2] / digest[2:]
    path = source / relative
    path.parent.mkdir(parents=True)
    path.write_bytes(payload)
    encrypt = ("encrypt-pgwire-spool", source, logical, first, old)
    storage("encrypt-pgwire-spool", source, "00" * 32, first, old, reject=True)
    storage(*encrypt, "--max-input-bytes", str(len(payload) - 1), reject=True)
    path.write_bytes(payload[:-1])
    storage(*encrypt, reject=True)
    assert not first.exists()
    path.write_bytes(payload)
    initial = json.loads(storage(*encrypt))
    assert initial["logical_bytes"] == len(payload)
    assert initial["object_cipher_counts"] == {"aes256-gcm": 1}
    assert initial["verified_object_count"] == 1
    assert initial["namespace"] != logical
    assert path.read_bytes() == payload
    ciphertext = (first / relative).read_bytes()
    assert payload[:64] not in ciphertext
    storage(*encrypt, reject=True)
    rekey = ("rekey-pgwire-spool", first, initial["namespace"], old, second, new)
    (first / relative).write_bytes(bytes([ciphertext[0] ^ 1]) + ciphertext[1:])
    storage(*rekey, reject=True)
    assert not second.exists()
    (first / relative).write_bytes(ciphertext)
    updated = json.loads(storage(*rekey))
    assert updated["namespace"] not in (logical, initial["namespace"])
    assert updated["data_key_id"] != initial["data_key_id"]
    assert updated["logical_bytes"] == len(payload)
    assert (second / relative).read_bytes() != ciphertext
    identity = Path(".upload-inventory/.spool-identity-v1")
    record = (second / identity).read_bytes()
    assert record[:4] == b"ASI3" and record[4:36].hex() == logical
    verify = ("verify-pgwire-spool", second, updated["namespace"], new)
    storage("verify-pgwire-spool", second, initial["namespace"], new, reject=True)
    for bad in ((first / identity).read_bytes(), record[:4] + bytes(32) + record[36:]):
        (second / identity).write_bytes(bad)
        storage(*verify, reject=True)
    (second / identity).write_bytes(record)
    assert json.loads(storage(*verify)) == updated
    storage("rewrap-pgwire-spool", second, updated["namespace"], new, old)
    final = json.loads(
        storage("verify-pgwire-spool", second, updated["namespace"], old)
    )
    assert final["data_key_id"] == updated["data_key_id"]
    assert final["wrapping_key_id"] == "one"


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("backend", ["raft", "quepaxa"])
def test_plaintext_spool_listener_checks_protection_markers(tmp_path, backend):
    """Exercise the separately linked listener even without pg_recvlogical."""
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    spool = tmp_path / "spool"
    spool.mkdir()
    namespace = subprocess.check_output(
        [binary, "storage", "provision-pgwire-spool", spool], text=True, timeout=15
    ).strip()
    server = PgwireBackupCluster(
        binary,
        {
            "replication_publication": "changes",
            "replication_spool": {"directory": str(spool), "namespace": namespace},
        },
        backend=backend,
    )
    try:
        server.assert_processes_alive()
        server.data_procs[0].kill()
        server.data_procs[0].wait(timeout=15)

        # Only missing markers mean plaintext. An interrupted key installation
        # must block admission even when the configured namespace still matches.
        lock = spool / "artifact.key.lock"
        lock.touch(exist_ok=False)
        offset = server.data_log_paths[0].stat().st_size
        with pytest.raises(AssertionError):
            server.restart_crashed_node(metadata=False, index=0, startup_timeout_s=8)
        assert server.data_procs[0].wait(timeout=5) != 0
        failure = server.data_log_paths[0].read_bytes()[offset:]
        assert b"error.ArtifactKeyRequired" in failure, failure

        lock.unlink()
        server.restart_crashed_node(metadata=False, index=0)
        server.assert_processes_alive()
    finally:
        server.stop()


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("rekey", [False, True], ids=["rewrap", "rekey"])
def test_quepaxa_protected_spool_cold_mount(tmp_path, rekey):
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    spool = tmp_path / "protected"
    current = tmp_path / "current.json"
    successor = tmp_path / "next.json"
    _write_spool_keyring(current, "first")
    _write_spool_keyring(successor, "second")
    namespace = subprocess.check_output(
        [binary, "storage", "provision-pgwire-spool", spool, "--keyring", current],
        text=True,
        timeout=15,
    ).strip()
    server = PgwireBackupCluster(
        binary,
        {
            "replication_publication": "changes",
            "replication_spool": {
                "directory": str(spool),
                "namespace": namespace,
                "keyring_path": str(current),
            },
        },
        backend="quepaxa",
        protect_quepaxa_replica=True,
    )
    try:
        for node in server.data_procs:
            node.kill()
            node.wait(timeout=15)
        if rekey:
            replacement = tmp_path / "replacement"
            report = json.loads(
                subprocess.check_output(
                    [
                        binary,
                        "storage",
                        "rekey-pgwire-spool",
                        spool,
                        namespace,
                        current,
                        replacement,
                        successor,
                    ],
                    timeout=15,
                )
            )
            assert report["namespace"] != namespace
            for path in server.data_configs:
                config = json.loads(path.read_text())
                config["pgwire"]["replication_spool"].update(
                    directory=str(replacement), keyring_path=str(successor)
                )
                path.write_text(json.dumps(config))
        else:
            subprocess.run(
                [
                    binary,
                    "storage",
                    "rewrap-pgwire-spool",
                    spool,
                    namespace,
                    current,
                    successor,
                ],
                check=True,
                timeout=15,
            )
        # Stale mount pins or keyrings must fail even with no active slot.
        offset = server.data_log_paths[0].stat().st_size
        with pytest.raises(AssertionError):
            server.restart_crashed_node(metadata=False, index=0, startup_timeout_s=8)
        assert server.data_procs[0].wait(timeout=5) != 0
        failure = server.data_log_paths[0].read_bytes()[offset:]
        if rekey:
            assert b"error.PgSpoolStorageUnsupported" in failure, failure
            for path in server.data_configs:
                config = json.loads(path.read_text())
                config["pgwire"]["replication_spool"]["namespace"] = report["namespace"]
                path.write_text(json.dumps(config))
        else:
            assert b"error.Unavailable" in failure, failure
            successor.replace(current)
        server.restart_crashed_node(metadata=False, index=0)
        server.restart_crashed_nodes(
            metadata=False, indices=range(1, len(server.data_procs))
        )
        server.assert_processes_alive()
    finally:
        server.stop()


@contextmanager
def _detached_spool(spool):
    """Expose an empty mountpoint in this test's private directory."""
    detached = spool.with_name("detached-spool")
    spool.rename(detached)
    spool.mkdir()
    try:
        yield
        assert not list(spool.iterdir()), "the missing mount was provisioned locally"
    finally:
        # Preserve any unexpected writes separately from the original tree.
        spool.rename(spool.with_name("unmounted-spool"))
        detached.rename(spool)


def _verify_stopped_spool(server, spool, namespace, keyring, samples, *, cold_loss):
    def verify():
        report = json.loads(
            subprocess.check_output(
                [
                    server.cli_binary,
                    "storage",
                    "verify-pgwire-spool",
                    spool,
                    namespace,
                    keyring,
                ],
                timeout=30,
            )
        )

        assert report["format"] == "pgwire_spool"
        assert report["namespace"] == namespace
        assert report["wrapping_key_id"] == "first"
        # Acknowledged rows may already have been collected. Verify every
        # remaining object and independently scan payloads and staging files.
        assert report["object_cipher_counts"] == {
            "aes256-gcm": report["verified_object_count"]
        }
        _assert_markers_absent(spool, samples)
        return report

    before = verify()
    if cold_loss:
        with _detached_spool(spool):
            offset = server.data_log_paths[1].stat().st_size
            with pytest.raises(AssertionError):
                server.restart_crashed_node(
                    metadata=False, index=1, startup_timeout_s=8
                )
            assert server.data_procs[1].wait(timeout=5) != 0
            failure = server.data_log_paths[1].read_bytes()[offset:]
            assert b"error.FileNotFound" in failure, failure
        assert verify() == before


def _publication_table_id(server, gateway, token):
    catalog = requests.get(
        f"{server.data_api_urls[gateway]}/tables",
        headers={"X-Antfly-Trusted-Principal": token},
        timeout=10,
    )
    assert catalog.ok, catalog.text
    tables = catalog.json()
    names = {"smoke", "public.smoke", "default.public.smoke"}
    ids = [int(table["table_id"]) for table in tables if table["name"] in names]
    assert len(ids) == 1, [table["name"] for table in tables]
    return ids[0]


def _publication_voters(server, token):
    table_id = _publication_table_id(server, 0, token)

    def placement():
        snapshots = server.metadata_snapshots(annotate_names=False)
        if len(snapshots) != len(server.metadata_admin_urls) or not all(snapshots):
            return None
        cuts = []
        for snapshot in snapshots:
            groups = [
                int(record["group_id"])
                for record in snapshot["ranges"]
                if int(record["table_id"]) == table_id
            ]
            if len(groups) != 1:
                return None
            (group,) = groups
            voters = _placement_rosters(snapshot, groups)[group]
            if len(voters) != 3:
                return None
            cuts.append((group, voters))
        return cuts[0] if all(cut == cuts[0] for cut in cuts) else None

    observed = wait_until(placement, timeout_s=45)
    assert observed, server.debug_logs()
    group, original = observed
    (incoming,) = set(server.data_node_ids) - original
    new_replica = server._data_volume(incoming) / f"data-{incoming}-replicas"
    assert not (new_replica / f"group-{group}").exists()
    return group, original, incoming


def _replace_publication_voter(server, group, original, incoming):
    # Keep the stream open on the lowest voter while replacing the highest.
    retiring = max(original)
    successors = original - {retiring} | {incoming}
    roots = server._replacement_roots(original | successors)
    url = f"{server.metadata_admin_urls[0]}/internal/v1/nodes/{retiring}/shutdown"
    response = requests.put(
        url,
        headers=harness.internal_service_headers(),
        json={"type": "remove", "reason": "e2e"},
        timeout=10,
    )
    assert response.status_code == 202, response.text

    def admitted():
        snapshots = server.metadata_snapshots(annotate_names=False)
        if len(snapshots) != len(server.metadata_admin_urls) or not all(
            snapshot and _placement_rosters(snapshot, [group])[group] == successors
            for snapshot in snapshots
        ):
            return False
        if not all(
            (
                server._data_volume(node)
                / f"data-{node}-replicas"
                / f"quepaxa-data-admitted-{group}-epoch-2"
            ).is_file()
            for node in successors
        ):
            return False
        status = requests.get(
            url, headers=harness.internal_service_headers(), timeout=5
        )
        if status.status_code == 503:
            return False
        status.raise_for_status()
        return status.json()["safe_to_terminate"]

    assert wait_until(admitted, timeout_s=90), server.debug_logs()
    server._assert_activation(group, original, successors, roots)
    return successors


_MERGE_KEYS = (("0", "donor"), ("8", "receiver"), ("z", "control"))


def _merge_publication_ranges(server, token):
    """Merge two independently created shards, leaving a third root untouched."""
    table_id = _publication_table_id(server, 0, token)

    def ranges(snapshot):
        return sorted(
            (row for row in snapshot["ranges"] if int(row["table_id"]) == table_id),
            key=lambda row: row["start_key"],
        )

    def read(index, remaining):
        response = server.metadata_snapshot_response(
            index, request_timeout_s=min(5, remaining)
        )
        if response.status_code in (503, 504):
            return None
        response.raise_for_status()
        return response.json()

    initial = wait_until(lambda: read(0, 5), timeout_s=30)
    assert initial, server.debug_logs()
    physical = next(
        row["name"] for row in initial["tables"] if int(row["table_id"]) == table_id
    )
    shards = ranges(initial)
    for row, (prefix, _) in zip(shards, _MERGE_KEYS, strict=True):
        group = int(row["group_id"])
        # Initial ranges default to the group ID. A split child could
        # still be bound to its sibling's physical namespace.
        assert (int(row.get("doc_identity_shard_id") or 0) or group) == group
        key = f"{prefix}:before"
        assert row["start_key"] <= key and (not row["end_key"] or key < row["end_key"])
    donor, receiver, control = (int(row["group_id"]) for row in shards)
    assert len({donor, receiver, control}) == 3
    route = 0

    def submit(remaining):
        nonlocal route
        admin = server.metadata_admin_urls[route]
        route = (route + 1) % len(server.metadata_admin_urls)
        return requests.post(
            f"{admin}/internal/v1/tables/{quote(physical, safe='')}/merge",
            headers=harness.internal_service_headers(),
            json={
                "donor_group_id": donor,
                "receiver_group_id": receiver,
                "allow_doc_identity_reassignment": True,
            },
            timeout=min(20, remaining),
        )

    def transition(snapshot):
        return next(
            (
                row
                for row in snapshot.get("merge_transitions", [])
                if int(row["donor_group_id"]) == donor
                and int(row["receiver_group_id"]) == receiver
            ),
            None,
        )

    def installed(snapshot):
        observed = ranges(snapshot)
        if [int(row["group_id"]) for row in observed] != [receiver, control]:
            return False
        for row, start, end in (
            (observed[0], shards[0]["start_key"], shards[1]["end_key"]),
            (observed[1], shards[2]["start_key"], shards[2]["end_key"]),
        ):
            assert (row["start_key"], row["end_key"]) == (start, end)
        return True

    def accepted(remaining):
        nonlocal route
        snapshot = read(route, remaining)
        route = (route + 1) % len(server.metadata_admin_urls)
        return snapshot and (transition(snapshot) is not None or installed(snapshot))

    def finished():
        snapshots = server.metadata_snapshots(annotate_names=False)
        if len(snapshots) != len(server.metadata_admin_urls):
            return False
        for snapshot in snapshots:
            if not snapshot:
                return False
            record = transition(snapshot)
            if record:
                assert record["phase"] != "rolled_back", record.get("rollback_reason")
                online = record.get("online")
                if not online or online["phase"] != "complete":
                    return False
            if not installed(snapshot):
                return False
        return True

    _admit_metadata_transition(submit, accepted)
    assert wait_until(finished, timeout_s=180, interval_s=0.5), server.debug_logs()
    return receiver, control


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "export_snapshot, multi_table, cross_node, topology, protected_spool",
    [
        (False, False, False, False, False),
        (True, False, False, False, False),
        (False, True, False, False, False),
        (True, True, False, False, False),
        (False, False, True, False, False),
        (False, False, True, True, False),
        (False, False, False, False, True),
        (False, False, False, False, "encrypt"),
        (False, False, False, False, "rekey"),
        (False, False, True, False, True),
        (False, False, True, True, True),
        (False, False, True, False, "quepaxa"),
        (False, False, True, True, "quepaxa"),
        (False, False, True, False, "quepaxa-mount-loss"),
        (False, False, True, False, "quepaxa-live-mount-loss"),
        (False, False, True, False, "quepaxa-replacement"),
        (False, False, True, False, "quepaxa-merge"),
    ],
    ids=[
        "stream-only",
        "exported-snapshot",
        "multi-table",
        "multi-table-snapshot",
        "cross-node",
        "split-merge",
        "protected-spool",
        "encrypt-spool",
        "rekey-spool",
        "protected-cross-node",
        "protected-split-merge",
        "protected-quepaxa-cross-node",
        "protected-quepaxa-split",
        "protected-quepaxa-mount-loss",
        "protected-quepaxa-live-mount-loss",
        "protected-quepaxa-replacement",
        "protected-quepaxa-merge",
    ],
)
def test_pg_recvlogical_resume_after_restart(
    tmp_path,
    monkeypatch,
    export_snapshot,
    multi_table,
    cross_node,
    topology,
    protected_spool,
):
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    assert Path(binary).is_file(), f"Antfly binary not found: {binary}"
    client = os.environ.get("ANTFLY_TEST_PG_RECVLOGICAL") or shutil.which(
        "pg_recvlogical"
    )
    psql = os.environ.get("ANTFLY_TEST_PSQL_BIN") or shutil.which("psql")
    if not client or not psql:
        pytest.skip("requires pg_recvlogical and psql")
    version = subprocess.check_output([client, "--version"], text=True, timeout=10)
    clients = ("18.6", "18.7") if protected_spool else ("18.6",)
    if version.split()[2] not in clients:
        pytest.skip(f"requires pg_recvlogical {clients}, found {version.strip()}")

    spool = tmp_path / "spool"
    provision = [binary, "storage", "provision-pgwire-spool", str(spool)]
    replace_voter = protected_spool == "quepaxa-replacement"
    cold_loss = protected_spool == "quepaxa-mount-loss"
    live_loss = protected_spool == "quepaxa-live-mount-loss"
    merge_ranges = protected_spool == "quepaxa-merge"
    quepaxa = isinstance(protected_spool, str) and protected_spool.startswith("quepaxa")
    split_by_size = quepaxa and topology
    migrating = protected_spool in ("encrypt", "rekey")
    starts_encrypted = protected_spool and protected_spool != "encrypt"
    if starts_encrypted:
        keyring = tmp_path / "current.json"
        _write_spool_keyring(keyring, "first")
        provision.extend(["--keyring", str(keyring)])
    else:
        spool.mkdir()
    namespace = subprocess.check_output(provision, text=True, timeout=10).strip()
    port = find_free_port()
    env = {
        **os.environ,
        "PGPASSWORD": harness.AUTH_BOOTSTRAP_PASSWORD,
        "PGSSLMODE": "disable",
        "PGGSSENCMODE": "disable",
        "PGCONNECT_TIMEOUT": "5",
    }
    connection = ["-h", "127.0.0.1", "-p", str(port), "-U", "admin", "-d", "default"]

    def writer_connection():
        return [*connection[:5], "admin", *connection[6:]]

    def writer_env():
        return {**env, "PGPASSWORD": harness.AUTH_BOOTSTRAP_PASSWORD}

    def sql(
        *statements,
        retry_uncommitted=False,
        publication_owner=False,
        wait_for_catalog=False,
    ):
        args = [
            psql,
            *(connection if publication_owner else writer_connection()),
            "-X",
            "-v",
            "ON_ERROR_STOP=1",
            "-v",
            "VERBOSITY=verbose",
            *(arg for statement in statements for arg in ("-c", statement)),
        ]
        expires = time.monotonic() + 12
        while True:
            result = subprocess.run(
                args,
                env=env if publication_owner else writer_env(),
                text=True,
                capture_output=True,
                timeout=40,
            )
            if result.returncode == 0:
                return
            if (
                quepaxa
                and len(statements) == 1
                and statements[0].startswith("CREATE TABLE ")
                and "ERROR:  55000: DDL operation was durably admitted" in result.stderr
                and "Table creation committed; constraint activation is not yet confirmed"
                in result.stderr
            ):
                # Observe the committed table without replaying CREATE.
                table = statements[0].split()[2]
                with requests.Session() as session:
                    session.auth = ("admin", harness.AUTH_BOOTSTRAP_PASSWORD)
                    assert _wait_for_constraints_enforced(
                        session, server.data_api_urls[0], table
                    ), result.stderr
                return
            if (
                wait_for_catalog
                and len(statements) == 1
                and "ERROR:  53300: The relation catalog publication is not ready to authorize this DDL. No schema change was admitted."
                in result.stderr
                and time.monotonic() < expires
            ):
                time.sleep(0.2)
                continue
            if (
                retry_uncommitted
                and (
                    "ERROR:  53300: A consistent SQL statement read" in result.stderr
                    or "ERROR:  55P03: The database was busy with competing work; the statement was not applied."
                    in result.stderr
                    or (
                        len(statements) == 1
                        and "ERROR:  40001: The mutation conflicted with a concurrent change and was not committed."
                        in result.stderr
                    )
                )
                and (
                    len(statements) == 1
                    or len(result.stdout.splitlines()) < len(statements) - 1
                )
                and time.monotonic() < expires
            ):
                # ON_ERROR_STOP ends this psql connection before COMMIT can be sent.
                time.sleep(0.2)
                continue
            raise AssertionError(result.stdout + result.stderr)

    def slot(*action, name="smoke_slot"):
        subprocess.run(
            [client, *connection, f"--slot={name}", *action],
            env=env,
            check=True,
            timeout=40,
        )

    def catalog_publication():
        return subprocess.check_output(
            [
                psql,
                *connection,
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "SELECT puballtables, pubinsert, pubupdate, pubdelete, pubtruncate "
                "FROM pg_publication WHERE pubname = 'changes'",
            ],
            text=True,
            env=env,
            timeout=40,
        ).splitlines()

    def catalog_slot(name="smoke_slot", plugin="pgoutput"):
        result = subprocess.check_output(
            [psql, *connection, "-XAt", "-v", "ON_ERROR_STOP=1"],
            input=(
                "SELECT * FROM pg_replication_slots WHERE slot_name = $1 AND database = $2 AND plugin = $3 "
                f"\\bind {name} default {plugin}\n\\g\n"
            ),
            text=True,
            env=env,
            timeout=40,
        ).splitlines()
        columns = (0, 1, 6, 10, 11, 12)
        return [
            [fields[column] for column in columns]
            for fields in (line.split("|") for line in result)
        ]

    def lsn_value(lsn):
        high, low = lsn.split("/")
        return (int(high, 16) << 32) | int(low, 16)

    def confirmed_delivery(reader, path, expected, prior):
        def received_and_flushed():
            assert reader.poll() is None
            if expected.encode() not in path.read_bytes():
                return None
            (current,) = catalog_slot()
            assert current[2] == "t"
            return current if lsn_value(current[4]) > lsn_value(prior[4]) else None

        current = wait_until(received_and_flushed, timeout_s=60)
        assert current, server.debug_logs()
        return current

    def publish_merge_rows(reader, path, phase, start, prior):
        # Distinguish all three original key intervals, including the
        # surviving range that did not participate in the handoff.
        delivered = []
        for offset, (prefix, role) in enumerate(_MERGE_KEYS):
            marker = f"quepaxa-pgwire-physical-merge-{phase}-{role}"
            sql(
                "INSERT INTO smoke (_id, id, content) VALUES "
                f"('{prefix}:{phase}', {start + offset}, '{marker}')",
                retry_uncommitted=True,
            )
            prior = confirmed_delivery(reader, path, marker, prior)
            delivered.append(marker)
        return prior, delivered

    def stream_command(output):
        return [
            client,
            *connection,
            "--slot=smoke_slot",
            "--start",
            "--no-loop",
            "--status-interval=1",
            "--fsync-interval=1",
            "-o",
            "proto_version=1",
            "-o",
            "publication_names=changes",
            "-o",
            "messages=true",
            "-f",
            str(output),
        ]

    @contextmanager
    def stream(output, *, expect_disconnect=False, expect_forbidden=False):
        with output.with_suffix(".log").open("wb") as log:
            reader = subprocess.Popen(stream_command(output), env=env, stderr=log)
            try:
                yield reader
            except Exception as exc:
                exc.add_note(output.with_suffix(".log").read_text())
                raise
            finally:
                if reader.poll() is None:
                    reader.terminate()
                try:
                    reader.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    reader.kill()
                    reader.wait()
            output_log = output.with_suffix(".log").read_text()
            if expect_forbidden:
                assert reader.returncode != 0 and "forbidden" in output_log.lower(), (
                    output_log
                )
            elif expect_disconnect:
                assert reader.returncode != 0 and "disconnected" in output_log
            else:
                assert reader.returncode == 0, output_log

    spool_config = {"directory": str(spool), "namespace": namespace}
    if starts_encrypted:
        spool_config["keyring_path"] = str(keyring)
    if cross_node:
        secret = "pgwire-failover-principal-authority-secret-v1"
        issuer = "pgwire-failover"
        monkeypatch.setenv(
            "ANTFLY_BOOTSTRAP_ADMIN_PASSWORD", harness.AUTH_BOOTSTRAP_PASSWORD
        )
        monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_SECRET", secret)
        monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", issuer)
        server = PgwireBackupCluster(
            binary,
            {"replication_publication": "changes", "replication_spool": spool_config},
            backend="quepaxa" if quepaxa else "raft",
            protect_quepaxa_replica=quepaxa,
            automatic_split_bytes=32 * 1024 if split_by_size else None,
            data_voters=4 if replace_voter else 3,
            default_shards_per_table=1 if replace_voter else 3,
            repair_placements=replace_voter,
        )
        first_owner, next_owner = 0, 1
        connection[3] = str(server.pgwire_ports[0])
        connection[5] = "__antfly_trusted_principal__"
        env["PGPASSWORD"] = _token(secret, issuer=issuer, subject="admin", admin=True)
    else:
        server = harness.StatefulAntflyServer(
            binary,
            "127.0.0.1",
            0,
            auth_enabled=True,
            metadata_config={"pgwire": {"replication_spool": spool_config}}
            if protected_spool
            else None,
            data_config={
                "pgwire": {
                    "enabled": True,
                    "bind_port": port,
                    "replication_publication": "changes",
                    "replication_spool": spool_config,
                }
            },
        )

    def check_catalog_discovery():
        memberships = (
            "ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m "
            "JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid)"
        )
        role_query = (
            "SELECT oid, rolname, rolsuper, rolinherit, rolcreaterole, rolcreatedb, "
            "rolcanlogin, rolreplication FROM pg_roles "
            "WHERE pg_has_role('admin', oid, 'member')"
        )
        membership_query = (
            "SELECT r.rolcanlogin, r.rolreplication, "
            + ", ".join(
                f"CAST(array_position({memberships}, '{role}') AS BOOL) IS TRUE"
                for role in (
                    "rds_superuser",
                    "rdsadmin",
                    "rdsrepladmin",
                    "rds_replication",
                )
            )
            + " FROM pg_roles r WHERE r.rolname = current_user"
        )
        namespace_query = (
            "SELECT n.oid, n.nspname, t.typname FROM pg_catalog.pg_namespace n "
            "JOIN pg_catalog.pg_type t ON n.oid = t.typnamespace WHERE t.oid = 23"
        )
        type_query = (
            "SELECT oid, typname, typelem, typarray, typinput = 'array_in'::regproc "
            "FROM pg_catalog.pg_type WHERE oid IN (23, 1007) ORDER BY oid"
        )
        type_search_path_query = (
            "SELECT DISTINCT ON (typname) typname, typinput = 'array_in'::regproc, typtype, sp.r, pg_type.oid "
            "FROM pg_catalog.pg_type LEFT JOIN "
            "(SELECT ns.oid AS nspoid, ns.nspname, r.r FROM pg_namespace ns JOIN "
            "(SELECT s.r, (current_schemas(false))[s.r] AS nspname "
            "FROM generate_series(1, array_upper(current_schemas(false), 1)) s(r)) r USING (nspname)) sp "
            "ON sp.nspoid = typnamespace WHERE pg_type.oid IN (23, 1007) ORDER BY typname, sp.r, pg_type.oid"
        )
        type_registry_query = (
            "SELECT t.oid, t.typname, t.typelem, t.typbasetype, t.typtypmod, t.typcategory, e.values "
            "FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON t.typnamespace = n.oid "
            "LEFT JOIN (SELECT t.enumtypid AS id, array_agg(t.enumlabel) AS values FROM pg_catalog.pg_enum t "
            "GROUP BY id) e ON t.oid = e.id WHERE n.nspname != 'pg_toast' AND t.oid IN (23,1007) ORDER BY t.oid"
        )
        discovery = subprocess.check_output(
            [
                psql,
                *connection,
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "SHOW wal_level",
                "-c",
                "SELECT version(), current_user, current_database(), current_catalog",
                "-c",
                type_query,
                "-c",
                role_query,
                "-c",
                "SELECT pg_has_role('other', oid, 'member') FROM pg_catalog.pg_roles",
                "-c",
                membership_query,
            ],
            env=env,
            text=True,
            timeout=40,
        ).splitlines()
        assert discovery[:4] == [
            "logical",
            "PostgreSQL 16.0 compatibility (Antfly)|admin|default|default",
            "23|int4|0|1007|f",
            "1007|_int4|23|0|t",
        ]
        oid, *role = discovery[4].split("|")
        assert int(oid) >= 16_384
        assert role == ["admin", "f", "f", "f", "f", "t", "t"]
        assert discovery[5:] == ["f", "t|t|f|f|f|f"]
        extended = subprocess.check_output(
            [psql, *connection, "-XAt", "-v", "ON_ERROR_STOP=1"],
            input="".join(
                f"{query} \\bind\n\\g\n"
                for query in (
                    role_query,
                    membership_query,
                    namespace_query,
                    "SELECT pg_is_in_recovery(), pg_catalog.pg_is_in_recovery()",
                    type_query,
                    type_search_path_query,
                    type_registry_query,
                    "SELECT current_schemas(false), pg_catalog.current_schemas(true), current_schemas(NULL)",
                    "SELECT (ARRAY['pg_catalog', 'public'])[oid - 2198] "
                    "FROM pg_catalog.pg_namespace WHERE oid = 2200",
                    "SELECT (ARRAY['public', 'app'])[s.r] "
                    "FROM pg_catalog.generate_series(1, array_upper(ARRAY['public', 'app'], 1)) s(r) ORDER BY s.r",
                    "SELECT oid,nspname FROM pg_catalog.pg_namespace WHERE nspname = 'public'",
                )
            ),
            env=env,
            text=True,
            timeout=40,
        ).splitlines()
        assert extended == [
            discovery[4],
            discovery[6],
            "11|pg_catalog|int4",
            "f|f",
            *discovery[2:4],
            "_int4|t|b||1007",
            "int4|f|b||23",
            "23|int4|0|0|-1|N|",
            "1007|_int4|23|0|-1|A|",
            "{public}|{pg_catalog,public}|",
            "public",
            "public",
            "app",
            "2200|public",
        ]

    try:
        if not cross_node:
            check_catalog_discovery()
        tablespace = ""
        if merge_ranges:
            policy = {"min_ranges": 3, "desired_replica_count": 3}
            requests.post(
                f"{server.data_api_urls[0]}/tablespaces/stream_merge",
                auth=("admin", harness.AUTH_BOOTSTRAP_PASSWORD),
                json={"placement_policy_json": json.dumps(policy)},
                timeout=30,
            ).raise_for_status()
            tablespace = " TABLESPACE stream_merge"
        # QuePaxa currently splits tables without coordinated constraints.
        # Keep the primary key in the independent node-loss drill.
        id_constraint = "NOT NULL" if split_by_size or merge_ranges else "PRIMARY KEY"
        sql(
            f"CREATE TABLE smoke (id BIGINT {id_constraint}, content TEXT, "
            f"computed BIGINT GENERATED ALWAYS AS (id + 314159265) STORED){tablespace}",
            wait_for_catalog=True,
        )
        if multi_table:
            sql("CREATE TABLE smoke_other (id BIGINT PRIMARY KEY, content TEXT)")
        if export_snapshot or split_by_size or merge_ranges:
            sql("ALTER TABLE smoke REPLICA IDENTITY FULL", wait_for_catalog=True)
        replica_identity = subprocess.check_output(
            [
                psql,
                *writer_connection(),
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "SELECT c.relreplident FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid "
                "WHERE n.nspname='public' AND c.relname='smoke'",
            ],
            env=writer_env(),
            text=True,
            timeout=40,
        )
        assert replica_identity.strip() == (
            "f" if export_snapshot or split_by_size or merge_ranges else "d"
        )
        names = subprocess.check_output(
            [
                psql,
                *writer_connection(),
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "SELECT n.nspname, c.relname, c.relkind, d.description "
                "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "LEFT JOIN pg_catalog.pg_description d ON c.oid = d.objoid "
                "AND d.classoid = 'pg_catalog.pg_class'::regclass AND d.objsubid = 0 "
                "WHERE n.nspname = 'public' AND c.relname = 'smoke'",
            ],
            text=True,
            env=writer_env(),
            timeout=40,
        ).splitlines()
        columns = subprocess.check_output(
            [
                psql,
                *writer_connection(),
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "SELECT a.attname, t.typname, a.attnum, a.attnotnull, a.attgenerated, "
                "pg_catalog.pg_get_expr(d.adbin,d.adrelid) "
                "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid "
                "JOIN pg_catalog.pg_type t ON a.atttypid = t.oid "
                "LEFT JOIN pg_catalog.pg_attrdef d ON a.attrelid = d.adrelid AND a.attnum = d.adnum "
                "WHERE c.relname = 'smoke' AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
            ],
            text=True,
            env=writer_env(),
            timeout=40,
        ).splitlines()
        assert columns == [
            "id|int8|1|t||",
            "content|text|2|f||",
            "computed|int8|3|f|s|",
        ]
        assert names == ["public|smoke|r|"]
        sql(
            "CREATE TABLE catalog_key_order (first_key BIGINT, second_key TEXT, "
            "CONSTRAINT ordered_primary PRIMARY KEY (second_key, first_key))"
        )
        primary_key = subprocess.check_output(
            [
                psql,
                *writer_connection(),
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "SELECT ci.relname, ci.relkind, i.indnkeyatts, i.indkey[0], i.indkey[1] "
                "FROM pg_catalog.pg_class ct JOIN pg_catalog.pg_index i ON ct.oid = i.indrelid "
                "JOIN pg_catalog.pg_class ci ON ci.oid = i.indexrelid "
                "WHERE ct.relname = 'catalog_key_order' AND i.indisprimary",
            ],
            text=True,
            env=writer_env(),
            timeout=40,
        ).splitlines()
        assert primary_key == ["ordered_primary|i|2|2|1"]
        jdbc_keys = subprocess.check_output(
            [
                psql,
                *writer_connection(),
                "-XAt",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "SELECT r.column_name, r.key_seq, r.pk_name FROM "
                "(SELECT a.attname AS column_name, (information_schema._pg_expandarray(i.indkey)).n AS key_seq, "
                "ci.relname AS pk_name, information_schema._pg_expandarray(i.indkey) AS keys, "
                "a.attnum AS a_attnum, i.indnkeyatts AS key_count FROM pg_catalog.pg_class ct "
                "JOIN pg_catalog.pg_attribute a ON ct.oid = a.attrelid "
                "JOIN pg_catalog.pg_index i ON a.attrelid = i.indrelid "
                "JOIN pg_catalog.pg_class ci ON ci.oid = i.indexrelid "
                "WHERE ct.relname = 'catalog_key_order' AND i.indisprimary) r "
                "WHERE r.a_attnum = (r.keys).x AND r.key_seq <= key_count ORDER BY r.key_seq",
            ],
            text=True,
            env=writer_env(),
            timeout=40,
        ).splitlines()
        assert jdbc_keys == [
            "second_key|1|ordered_primary",
            "first_key|2|ordered_primary",
        ]
        assert catalog_publication() == []
        published = "smoke, smoke_other" if multi_table else "smoke"
        sql(f"CREATE PUBLICATION changes FOR TABLE {published}", publication_owner=True)
        assert catalog_publication() == ["f|t|t|t|f"]
        assert catalog_slot() == []
        if replace_voter:
            group, original, incoming = _publication_voters(server, env["PGPASSWORD"])
            first_owner = server.data_node_ids.index(min(original))
            next_owner = server.data_node_ids.index(incoming)
            connection[3] = str(server.pgwire_ports[first_owner])
        if export_snapshot:
            sql("INSERT INTO smoke (id, content) VALUES (6, 'snapshot-before-cut')")
            if multi_table:
                sql(
                    "INSERT INTO smoke_other (id, content) VALUES (5, 'other-before-cut')"
                )
            exporter_connection = [
                *connection[:-1],
                "dbname=default replication=database",
            ]
            exported = subprocess.check_output(
                [
                    psql,
                    *exporter_connection,
                    "-XAt",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-c",
                    "CREATE_REPLICATION_SLOT smoke_slot LOGICAL pgoutput EXPORT_SNAPSHOT",
                ],
                env=env,
                text=True,
                timeout=40,
            )
            name, point, snapshot, plugin = exported.strip().split("|")
            assert name == "smoke_slot"
            assert point and point != "0/0"
            assert snapshot.startswith("antfly_v1_")
            assert plugin == "pgoutput"
            sql("UPDATE smoke SET content = 'snapshot-after-cut' WHERE id = 6")
            second_table = []
            if multi_table:
                sql("UPDATE smoke_other SET content = 'other-after-cut' WHERE id = 5")
                second_table = ["-c", "SELECT content FROM smoke_other"]
            copied = subprocess.run(
                [
                    psql,
                    *connection,
                    "-XAt",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-v",
                    "VERBOSITY=verbose",
                    "-c",
                    "BEGIN",
                    "-c",
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                    "-c",
                    f"SET TRANSACTION SNAPSHOT '{snapshot}'",
                    "-c",
                    "SELECT CASE pg_is_in_recovery() WHEN 't' THEN pg_last_wal_receive_lsn() "
                    "ELSE pg_current_wal_lsn() END",
                    "-c",
                    "SELECT CASE pg_is_in_recovery() WHEN 't' THEN '0'::xid8 ELSE pg_current_xact_id() END",
                    "-c",
                    "SELECT pg_catalog.pg_current_xact_id()",
                    "-c",
                    "SELECT CURRENT_TIMESTAMP",
                    "-c",
                    "SELECT CURRENT_TIMESTAMP",
                    "-c",
                    "SELECT content FROM smoke",
                    *second_table,
                    "-c",
                    "COMMIT",
                ],
                env=env,
                text=True,
                capture_output=True,
                timeout=40,
            )
            assert copied.returncode == 0, copied.stdout + copied.stderr
            copied_lines = copied.stdout.splitlines()
            xid = int(copied_lines[4])
            timestamp = copied_lines[6]
            assert "T" not in timestamp and timestamp.endswith("+00")
            assert timestamp == copied_lines[7]
            assert 3 <= xid <= (1 << 63) - 1
            assert copied_lines == [
                "BEGIN",
                "SET",
                "SET",
                point,
                str(xid),
                str(xid),
                timestamp,
                timestamp,
                "snapshot-before-cut",
                *(["other-before-cut"] if multi_table else []),
                "COMMIT",
            ]
        else:
            slot("--create-slot", "--plugin=pgoutput")
        (created,) = catalog_slot()
        assert created[:3] == ["smoke_slot", "pgoutput", "f"]
        assert created[3] == created[4] and "/" in created[4]
        assert created[5] == "reserved"
        assert catalog_slot(plugin="wrong_plugin") == []
        if not export_snapshot and not multi_table and not cross_node:
            for options in (
                "proto_version '2'",
                "proto_version '1', binary 'true'",
                "proto_version '1', streaming 'parallel'",
                "proto_version '1', two_phase 'true'",
            ):
                rejected = subprocess.run(
                    [
                        psql,
                        *connection[:-1],
                        "dbname=default replication=database",
                        "-X",
                        "-v",
                        "VERBOSITY=verbose",
                        "-c",
                        "START_REPLICATION SLOT smoke_slot LOGICAL 0/0 "
                        f"({options}, publication_names 'changes')",
                    ],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                assert rejected.returncode != 0
                assert "ERROR:  0A000:" in rejected.stderr, rejected.stderr
                assert catalog_slot() == [created]
        first = tmp_path / "first.bin"
        with stream(first, expect_disconnect=cross_node and not topology) as reader:
            content = "retained-stream-smoke"
            if quepaxa:
                content += "-protected-quepaxa-publication"
            # The size-based split can pick any physical document boundary,
            # including the first two rows. Keep all pre-split keys between
            # the later left and right probes instead of using random IDs.
            insert = (
                f"INSERT INTO smoke (_id, id, content) VALUES ('m-initial', 7, '{content}')"
                if split_by_size
                else f"INSERT INTO smoke (id, content) VALUES (7, '{content}')"
            )
            # pgoutput text tuple field for the stored generated value of id 7.
            markers = [content.encode(), b"t\x00\x00\x00\x09314159272"]
            mixed_ingress = not (
                export_snapshot or multi_table or cross_node or topology
            )
            if mixed_ingress:
                # The last row also detects a stalled retained-history frontier.
                def http_insert(row_id, marker):
                    reply = requests.post(
                        f"{server.api_url}/sql",
                        json={
                            "statement": f"INSERT INTO smoke (id, content) VALUES "
                            f"({row_id}, '{marker}')"
                        },
                        auth=("admin", harness.AUTH_BOOTSTRAP_PASSWORD),
                        timeout=40,
                    )
                    assert reply.ok, reply.text
                    markers.append(marker.encode())

                http_insert(70, "retained-http-before")
                sql(insert)
                http_insert(71, "retained-http-after")
            elif multi_table:
                sql(
                    "BEGIN",
                    "INSERT INTO smoke (id, content) VALUES (8, 'retained-rolled-back-transaction')",
                    "ROLLBACK",
                    "BEGIN",
                    insert,
                    "SAVEPOINT discarded",
                    "INSERT INTO smoke_other (id, content) VALUES (10, 'retained-rolled-back-savepoint')",
                    "ROLLBACK TO SAVEPOINT discarded",
                    "INSERT INTO smoke_other (id, content) VALUES (9, 'retained-stream-other')",
                    "COMMIT",
                    retry_uncommitted=True,
                )
                markers.append(b"retained-stream-other")
            else:
                sql(insert, retry_uncommitted=True)
            deadline = time.monotonic() + 30
            payload = b""
            while time.monotonic() < deadline and reader.poll() is None:
                if first.exists():
                    payload = first.read_bytes()
                    if all(marker in payload for marker in markers):
                        break
                time.sleep(0.2)
            assert all(payload.count(marker) == 1 for marker in markers), {
                marker: payload.count(marker) for marker in markers
            }
            if mixed_ingress:
                assert (
                    payload.index(b"retained-http-before")
                    < payload.index(b"retained-stream-smoke")
                    < payload.index(b"retained-http-after")
                )
            if multi_table:
                assert b"retained-rolled-back-" not in payload
            if export_snapshot:
                payload = first.read_bytes()
                assert payload.count(b"snapshot-after-cut") == 1
                assert payload.count(b"snapshot-before-cut") == 1
                assert payload.index(b"snapshot-before-cut") < payload.index(
                    b"snapshot-after-cut"
                )

            # Give the client time to flush and report the complete frame.
            time.sleep(12)
            if cross_node:
                (checkpointed,) = catalog_slot()
                assert checkpointed[2] == "t"
                assert checkpointed[4] != created[4]
                if replace_voter:
                    successors = _replace_publication_voter(
                        server, group, original, incoming
                    )
                    assert reader.poll() is None
                    moved = "published-after-quepaxa-voter-replacement"
                    sql(
                        f"INSERT INTO smoke (id, content) VALUES (8, '{moved}')",
                        retry_uncommitted=True,
                    )
                    markers.append(moved.encode())
                    checkpointed = confirmed_delivery(
                        reader, first, moved, checkpointed
                    )
                if merge_ranges:
                    checkpointed, before = publish_merge_rows(
                        reader, first, "before", 8, checkpointed
                    )
                    merged = _merge_publication_ranges(server, env["PGPASSWORD"])
                    checkpointed, after = publish_merge_rows(
                        reader, first, "after", 11, checkpointed
                    )
                    markers.extend(value.encode() for value in before + after)
                if replace_voter or merge_ranges:
                    payload = first.read_bytes()
                    assert all(payload.count(marker) == 1 for marker in markers)
                if not topology:
                    failed = server.data_procs[first_owner]
                    failed.kill()
                    failed.wait(timeout=25)
                    reader.wait(timeout=10)
                    if quepaxa:
                        # Inspect a stopped voter so compaction cannot race the scan.
                        node = server.data_node_ids[first_owner]
                        replica = server._data_volume(node) / f"data-{node}-replicas"
                        assert (replica / "root_identity.checkpoint").is_file()
                        _assert_markers_absent(
                            replica, _retained_row_markers({"content": content})
                        )

        if cross_node:
            if cold_loss or merge_ranges or replace_voter:
                values = [content]
                voters = (0, 1, 2)
                if merge_ranges:
                    values.extend(before + after)
                if replace_voter:
                    # This cold data quorum requires the replacement. Only
                    # one original voter rejoins, and the old reader stays off.
                    majority = successors - {min(original)}
                    assert len(majority) == 2 and incoming in majority
                    voters = tuple(
                        server.data_node_ids.index(n) for n in sorted(majority)
                    )
                    values.append(moved)
                samples = _retained_row_markers(dict(enumerate(values)))

                def inspect():
                    _verify_stopped_spool(
                        server, spool, namespace, keyring, samples, cold_loss=cold_loss
                    )
                    if merge_ranges:
                        _assert_table_protection(server, merged, samples)
                    if replace_voter:
                        _assert_table_protection(
                            server,
                            [group],
                            samples,
                            selected_nodes=successors,
                            quepaxa_epoch=2,
                        )
                        retiring = max(original)
                        _assert_markers_absent(
                            server._data_volume(retiring) / f"data-{retiring}-replicas",
                            samples,
                        )

                server.restart_cold_majority(
                    metadata=False, voters=voters, inspect_stopped=inspect
                )
            connection[3] = str(server.pgwire_ports[next_owner])
            rejected = subprocess.run(
                [psql, *connection, "-XAt", "-c", "SELECT 1"],
                env={**env, "PGPASSWORD": "invalid-failover-password"},
                capture_output=True,
                text=True,
                timeout=10,
            )
            assert rejected.returncode != 0
            assert "authentication failed" in rejected.stderr.lower()
            wrong_owner = subprocess.run(
                stream_command(tmp_path / "wrong-owner.bin"),
                env={
                    **env,
                    "PGPASSWORD": _token(
                        secret, issuer=issuer, subject="other", admin=True
                    ),
                },
                capture_output=True,
                text=True,
                timeout=10,
            )
            assert wrong_owner.returncode != 0
            assert "Permission denied for this SQL operation." in wrong_owner.stderr
            env["PGPASSWORD"] = _token(
                secret, issuer=issuer, subject="admin", admin=True
            )
        elif mixed_ingress:
            sql(
                "BEGIN",
                "INSERT INTO smoke (id, content) VALUES (72, 'retained-prepared-after-crash')",
                "PREPARE TRANSACTION 'retained_spool_restart'",
            )
            assert b"retained-prepared-after-crash" not in first.read_bytes()
            server.pause(crash=True)
            if migrating:
                new_root = tmp_path / "replacement"
                new_ring = tmp_path / "replacement.json"
                _write_spool_keyring(new_ring, "replacement")
                migration = [
                    binary,
                    "storage",
                    f"{protected_spool}-pgwire-spool",
                    spool,
                    namespace,
                ]
                if starts_encrypted:
                    migration.append(keyring)
                report = json.loads(
                    subprocess.check_output(
                        [*migration, new_root, new_ring], timeout=30
                    )
                )
                assert report["namespace"] != namespace
                assert report["wrapping_key_id"] == "replacement"
                assert report["format"] == "pgwire_spool"
                for path in (server.metadata_config_path, server.data_config_path):
                    config = json.loads(path.read_text())
                    config["pgwire"]["replication_spool"] = {
                        "directory": str(new_root),
                        "namespace": report["namespace"],
                        "keyring_path": str(new_ring),
                    }
                    path.write_text(json.dumps(config))
                spool.rename(tmp_path / "offline")
                if starts_encrypted:
                    keyring.unlink()
            elif protected_spool:
                from retained_root import check_retained_root

                old = check_retained_root(
                    binary, spool, namespace, keyring, "first", spool=True
                )
                successor = tmp_path / "successor.json"
                _write_spool_keyring(successor, "second")
                subprocess.run(
                    [
                        binary,
                        "storage",
                        "rewrap-pgwire-spool",
                        str(spool),
                        namespace,
                        str(keyring),
                        str(successor),
                    ],
                    check=True,
                    timeout=15,
                )
                successor.replace(keyring)
                new = check_retained_root(
                    binary, spool, namespace, keyring, "second", spool=True
                )
                assert old["object_cipher_counts"] == new["object_cipher_counts"]
                assert old["sha256"] != new["sha256"]
            server.resume()
        else:
            server.restart()
        assert catalog_publication() == ["f|t|t|t|f"]
        (recovered,) = catalog_slot()
        if cross_node:
            deadline = time.monotonic() + 65
            while recovered[2] == "t" and time.monotonic() < deadline:
                time.sleep(0.5)
                (recovered,) = catalog_slot()
            assert recovered[4] == checkpointed[4]

            def row_matches(statement, expected):
                result = subprocess.run(
                    [
                        psql,
                        *connection,
                        "-XAt",
                        "-v",
                        "ON_ERROR_STOP=1",
                        "-c",
                        statement,
                    ],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                if result.returncode == 0:
                    return result.stdout.strip() == expected
                # Each probe is a complete autocommit SELECT. Cold voters
                # may invalidate the snapshot while read service converges.
                if "A consistent SQL statement read" in result.stderr or (
                    "The retained read snapshot is no longer available" in result.stderr
                    and '"retryable":true' in result.stderr
                ):
                    return False
                raise AssertionError(result.stderr)

            query = "SELECT content FROM smoke"
            expected = content
            if replace_voter:
                query += " ORDER BY id"
                expected = f"{content}\n{moved}"
            if merge_ranges:
                query += " ORDER BY id"
                expected = "\n".join([content, *before, *after])
            assert wait_until(
                lambda: row_matches(query, expected),
                timeout_s=30,
                interval_s=0.5,
            )
        assert recovered[:3] == ["smoke_slot", "pgoutput", "f"]
        assert recovered[4] != created[4]
        if live_loss:
            unavailable = tmp_path / "missing-spool.bin"
            with _detached_spool(spool):
                rejected = subprocess.run(
                    stream_command(unavailable),
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=20,
                )
                assert rejected.returncode != 0
                assert "The replication spool is unavailable." in rejected.stderr, (
                    rejected.stderr
                )
                assert not unavailable.exists() or not unavailable.read_bytes()
            assert catalog_slot() == [recovered]
        resumed = tmp_path / "resumed.bin"
        with stream(resumed) as reader:
            time.sleep(4)
            assert reader.poll() is None
            assert resumed.is_file()
            assert resumed.read_bytes() == b""
            if mixed_ingress:
                sql("COMMIT PREPARED 'retained_spool_restart'")
                marker = b"retained-prepared-after-crash"
                wait_until(
                    lambda: resumed.read_bytes().count(marker) == 1,
                    timeout_s=30,
                    interval_s=0.2,
                )
                assert all(previous not in resumed.read_bytes() for previous in markers)
            if cross_node:
                sql(
                    "BEGIN",
                    (
                        "INSERT INTO smoke (_id, id, content) VALUES ('m-resumed', 101, 'after-node-failover')"
                        if split_by_size
                        else "INSERT INTO smoke (id, content) VALUES (101, 'after-node-failover')"
                    ),
                    "COMMIT",
                    retry_uncommitted=True,
                )
                assert wait_until(
                    lambda: row_matches(
                        "SELECT content FROM smoke WHERE id = 101",
                        "after-node-failover",
                    ),
                    timeout_s=15,
                    interval_s=0.3,
                )
                deadline = time.monotonic() + 60
                while time.monotonic() < deadline and reader.poll() is None:
                    if b"after-node-failover" in resumed.read_bytes():
                        break
                    time.sleep(0.2)
                assert resumed.read_bytes().count(b"after-node-failover") == 1
                assert all(marker not in resumed.read_bytes() for marker in markers)
                if merge_ranges:
                    advanced = confirmed_delivery(
                        reader, resumed, "after-node-failover", recovered
                    )
                    _, later = publish_merge_rows(
                        reader, resumed, "resumed", 102, advanced
                    )
                    delivered = resumed.read_bytes()
                    assert all(marker not in delivered for marker in markers)
                    assert all(
                        delivered.count(marker.encode()) == 1
                        for marker in ["after-node-failover", *later]
                    )
                    assert wait_until(
                        lambda: row_matches(
                            query,
                            "\n".join([expected, "after-node-failover", *later]),
                        ),
                        timeout_s=30,
                    )
                if topology:
                    smoke_table_id = _publication_table_id(
                        server, next_owner, env["PGPASSWORD"]
                    )

                    def topology_snapshot():
                        if quepaxa:
                            # Any voter can serve a linearizable catalog cut.
                            leader = server.quepaxa_metadata_work_owner_once() or 1
                        else:
                            leader = server.metadata_stable_leader_id(timeout_s=30)
                            assert leader is not None
                        snapshot = server.metadata_snapshot(
                            leader - 1, request_timeout_s=5
                        )
                        table = next(
                            table
                            for table in snapshot["tables"]
                            if int(table["table_id"]) == smoke_table_id
                        )
                        ranges = sorted(
                            (
                                item
                                for item in snapshot["ranges"]
                                if int(item["table_id"]) == int(table["table_id"])
                            ),
                            key=lambda item: item.get("start_key") or "",
                        )
                        return leader, quote(table["name"], safe=""), ranges

                    def has_range_count(count):
                        try:
                            return len(topology_snapshot()[2]) == count
                        except (requests.Timeout, requests.ConnectionError):
                            # Leadership and catalog reads can briefly stall
                            # while the topology command is being applied.
                            return False

                    def request_topology(operation, body):
                        leader, physical_name, _ = topology_snapshot()
                        response = requests.post(
                            f"{server.metadata_admin_urls[leader - 1]}/internal/v1/tables/{physical_name}/{operation}",
                            headers=harness.internal_service_headers(),
                            json=body,
                            timeout=20,
                        )
                        assert response.ok, response.text

                    def expect_markers(pairs, previous):
                        def complete_batch():
                            data = resumed.read_bytes()
                            return reader.poll() is None and all(
                                marker in data for marker in pairs
                            )

                        if not wait_until(complete_batch, timeout_s=60, interval_s=0.2):
                            data = resumed.read_bytes()
                            raise AssertionError(
                                {
                                    "reader_exit": reader.poll(),
                                    "log": resumed.with_suffix(".log").read_text(),
                                    "stream_bytes": len(data),
                                    "received": sum(marker in data for marker in pairs),
                                    "expected": len(pairs),
                                    "groups": [
                                        row["group_id"]
                                        for row in topology_snapshot()[2]
                                    ],
                                    "split_phases": [
                                        row.get("phase")
                                        for row in server.metadata_snapshot(
                                            0, request_timeout_s=5
                                        ).get("split_transitions", [])
                                    ],
                                }
                            )
                        data = resumed.read_bytes()
                        assert all(data.count(marker) == 1 for marker in pairs)
                        assert wait_until(
                            lambda: lsn_value(catalog_slot()[0][4]) > previous,
                            timeout_s=30,
                            interval_s=0.2,
                        )
                        return lsn_value(catalog_slot()[0][4])

                    floor = lsn_value(recovered[4])
                    floor = expect_markers([b"after-node-failover"], floor)
                    if quepaxa:
                        # Drive the size-based planner with one committed batch.
                        assert has_range_count(1)
                        seeds = [
                            f"split-seed-{i:03d}-"
                            + hashlib.shake_256(str(i).encode()).hexdigest(768)
                            for i in range(48)
                        ]
                        values = ", ".join(
                            f"('m-{i:03d}', {1000 + i}, '{seed}')"
                            for i, seed in enumerate(seeds)
                        )
                        sql(
                            "INSERT INTO smoke (_id, id, content) VALUES " + values,
                            retry_uncommitted=True,
                        )
                        floor = expect_markers([seed.encode() for seed in seeds], floor)
                    else:
                        # This internal endpoint takes a physical document key.
                        request_topology("split", {"split_key": "doc:m"})
                    assert wait_until(
                        lambda: has_range_count(2),
                        timeout_s=180,
                        interval_s=0.5,
                    ), server.debug_logs()
                    if quepaxa:
                        _, _, (lower, upper) = topology_snapshot()
                        assert "a-left" < upper["start_key"] <= "z-right", (
                            lower,
                            upper,
                        )
                    sql(
                        "INSERT INTO smoke (_id, id, content) VALUES ('a-left', 102, 'after-split-left')",
                        retry_uncommitted=True,
                    )
                    sql(
                        "INSERT INTO smoke (_id, id, content) VALUES ('z-right', 103, 'after-split-right')",
                        retry_uncommitted=True,
                    )
                    floor = expect_markers(
                        [b"after-split-left", b"after-split-right"], floor
                    )
                    slot("--create-slot", "--plugin=pgoutput", name="post_split")
                    slot("--drop-slot", name="post_split")
                    # Split siblings share a physical namespace. QuePaxa's
                    # online merge requires distinct source and target namespaces.
                    if not quepaxa:
                        _, _, (left, right) = topology_snapshot()
                        request_topology(
                            "merge",
                            {
                                "donor_group_id": int(right["group_id"]),
                                "receiver_group_id": int(left["group_id"]),
                                "allow_doc_identity_reassignment": False,
                            },
                        )
                        assert wait_until(
                            lambda: has_range_count(1),
                            timeout_s=180,
                            interval_s=0.5,
                        ), server.debug_logs()
                        sql(
                            "INSERT INTO smoke (_id, id, content) VALUES ('z-merged', 104, 'after-merge')",
                            retry_uncommitted=True,
                        )
                        expect_markers([b"after-merge"], floor)
                    delivered = resumed.read_bytes()
                    assert all(marker not in delivered for marker in markers)
                    if split_by_size:
                        assert all(
                            delivered.count(seed.encode()) == 1 for seed in seeds
                        )
                        for marker in (
                            b"after-node-failover",
                            b"after-split-left",
                            b"after-split-right",
                        ):
                            assert delivered.count(marker) == 1
        if not export_snapshot and not multi_table and not cross_node:
            (previous_slot,) = catalog_slot()
            previous_lsn = previous_slot[4]
            sql("ALTER TABLE smoke REPLICA IDENTITY FULL")
            rejected_output = tmp_path / "rejected-identity.bin"
            rejected = subprocess.run(
                stream_command(rejected_output),
                env=env,
                text=True,
                capture_output=True,
                timeout=20,
            )
            assert rejected.returncode != 0
            assert "The retained position is no longer available." in rejected.stderr
            assert not rejected_output.exists() or not rejected_output.read_bytes()
            slot("--drop-slot")
            assert catalog_slot() == []
            sql("DROP PUBLICATION changes", publication_owner=True)
            sql("CREATE PUBLICATION changes FOR TABLE smoke", publication_owner=True)
            recreation_errors = set()

            def recreate_slot():
                result = subprocess.run(
                    [
                        client,
                        *connection,
                        "--slot=smoke_slot",
                        "--create-slot",
                        "--plugin=pgoutput",
                    ],
                    env=env,
                    text=True,
                    capture_output=True,
                    timeout=40,
                )
                if result.returncode != 0:
                    recreation_errors.add(result.stderr.strip())
                    assert any(
                        reason in result.stderr
                        for reason in (
                            "The replication slot is active in another operation.",
                            "Prepared transactions still own history required by this replication operation.",
                        )
                    ), result.stderr
                    return False
                return True

            assert wait_until(recreate_slot, timeout_s=60), sorted(recreation_errors)
            (recreated_slot,) = catalog_slot()
            previous_position = tuple(int(part, 16) for part in previous_lsn.split("/"))
            recreated_position = tuple(
                int(part, 16) for part in recreated_slot[4].split("/")
            )
            assert recreated_position > previous_position
            stale_output = tmp_path / "stale-slot.bin"
            stale = subprocess.run(
                [*stream_command(stale_output), f"--startpos={previous_lsn}"],
                env=env,
                text=True,
                capture_output=True,
                timeout=20,
            )
            assert stale.returncode != 0
            assert "The retained position is no longer available." in stale.stderr
            assert not stale_output.exists() or not stale_output.read_bytes()
            sql("INSERT INTO smoke (id, content) VALUES (16, 'pre-schema-value')")
            sql("ALTER TABLE smoke ADD COLUMN additional TEXT")
            evolved = tmp_path / "evolved.bin"
            with stream(evolved) as reader:
                sql(
                    "INSERT INTO smoke (id, content, additional) "
                    "VALUES (17, 'post-schema-content', 'post-schema-added-value')"
                )
                assert wait_until(
                    lambda: (
                        reader.poll() is None
                        and evolved.exists()
                        and b"post-schema-added-value" in evolved.read_bytes()
                    ),
                    timeout_s=25,
                )
                payload = evolved.read_bytes()
                assert (
                    payload.index(b"pre-schema-value")
                    < payload.index(b"additional\x00")
                    < payload.index(b"post-schema-added-value")
                )
            with pytest.raises(AssertionError, match="42601"):
                sql(
                    "CREATE PUBLICATION truncates FOR TABLE smoke WITH (publish = 'truncate')"
                )
            with pytest.raises(
                AssertionError, match="42501.*durable credential no longer authorizes"
            ):
                sql("TRUNCATE TABLE smoke")

            coordinator = f"{server.metadata_admin_url}/db/v1"
            truncate = requests.post(
                f"{coordinator}/sql",
                json={"statement": "TRUNCATE TABLE smoke"},
                timeout=20,
            )
            assert truncate.status_code == 202, truncate.text
            receipt = truncate.json()["ddl_receipt"]
            assert receipt["state"] == "pending"

            def truncate_published():
                job = requests.get(
                    f"{coordinator}/restore/jobs/{receipt['restore_job_id']}",
                    timeout=5,
                )
                job.raise_for_status()
                phase = job.json()["phase"]
                assert phase not in ("failed", "canceled"), job.text
                return phase == "succeeded"

            assert wait_until(truncate_published, timeout_s=60), server.debug_logs()

            def empty_generation_readable():
                count = subprocess.run(
                    [
                        psql,
                        *connection,
                        "-XAt",
                        "-v",
                        "VERBOSITY=verbose",
                        "-c",
                        "SELECT count(*) FROM smoke",
                    ],
                    env=env,
                    text=True,
                    capture_output=True,
                    timeout=10,
                )
                if count.returncode != 0:
                    assert "ERROR:  53300:" in count.stderr, count.stderr
                    return False
                assert count.stdout.strip() == "0"
                return True

            assert wait_until(empty_generation_readable, timeout_s=30)
            discarded = tmp_path / "truncated-generation.bin"
            invalidated = subprocess.run(
                stream_command(discarded),
                env=env,
                text=True,
                capture_output=True,
                timeout=20,
            )
            assert invalidated.returncode != 0
            assert "The retained position is no longer available." in invalidated.stderr
            assert not discarded.exists() or not discarded.read_bytes()
            slot("--drop-slot")
            sql("DROP PUBLICATION changes", publication_owner=True)
            sql("CREATE PUBLICATION changes FOR TABLE smoke", publication_owner=True)
            recreation_errors.clear()
            assert wait_until(recreate_slot, timeout_s=60), sorted(recreation_errors)
            replacement = tmp_path / "replacement-generation.bin"
            rule = f"{server.url}/auth/v1/users/admin/row-filters/smoke"
            admin_auth = ("admin", harness.AUTH_BOOTSTRAP_PASSWORD)
            filter_installed = False
            try:
                with stream(replacement, expect_forbidden=True) as reader:
                    sql(
                        "INSERT INTO smoke (id, content) VALUES (18, 'post-truncate-generation')",
                        retry_uncommitted=True,
                    )
                    assert wait_until(
                        lambda: (
                            reader.poll() is None
                            and replacement.exists()
                            and b"post-truncate-generation" in replacement.read_bytes()
                        ),
                        timeout_s=25,
                    )
                    requests.put(
                        rule,
                        auth=admin_auth,
                        json={"term": {"id": 18}},
                        timeout=15,
                    ).raise_for_status()
                    filter_installed = True
                    assert wait_until(lambda: reader.poll() is not None, timeout_s=20)
                filtered_output = tmp_path / "filtered-slot.bin"
                filtered = subprocess.run(
                    stream_command(filtered_output),
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=20,
                )
                assert filtered.returncode != 0
                assert "Permission denied for this SQL operation." in filtered.stderr
                assert not filtered_output.exists() or not filtered_output.read_bytes()
            finally:
                if filter_installed:
                    requests.delete(
                        rule, auth=admin_auth, timeout=15
                    ).raise_for_status()
        slot("--drop-slot")
        assert catalog_slot() == []
        sql("DROP PUBLICATION changes", publication_owner=True)
        assert catalog_publication() == []
        if split_by_size:
            # Include both sides of the split boundary in the physical scan.
            samples = _retained_row_markers(
                {"first": content, "left": seeds[0], "right": seeds[-1]},
                prefix_length=48,
            )
            samples.extend([b"after-split-left", b"after-split-right"])
            server.restart_cold_majority(
                metadata=False,
                voters=(0, 1, 2),
                inspect_stopped=lambda: _assert_table_protection(
                    server,
                    [int(group["group_id"]) for group in (lower, upper)],
                    samples,
                ),
            )
            assert wait_until(
                lambda: row_matches("SELECT count(*) FROM smoke", str(len(seeds) + 4)),
                timeout_s=30,
                interval_s=0.5,
            )
    except Exception:
        print(server.debug_logs())
        raise
    finally:
        server.stop()
