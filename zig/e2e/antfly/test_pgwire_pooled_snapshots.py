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

"""Cancellation of queued work while two native-table portals are suspended."""

import os
import socket
import struct
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

import conftest as harness
import pytest

from test_pgwire_transactions import _pool_client, _wait_for_pool


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize("mode", ["cancel", "statement_timeout"])
def test_queued_cancel_preserves_native_portals(mode):
    psycopg = pytest.importorskip("psycopg")
    from bench_pgwire_density import frame, read_portal

    server = harness.StandaloneAntflyServer(
        harness.resolve_binary_path(
            os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
        ),
        "127.0.0.1",
        0,
        metrics=True,
        pgwire_options={
            "max_transactions": 2,
            "max_transaction_waiters": 2,
            "transaction_wait_timeout_ms": 30000,
        },
    )
    try:
        with ExitStack() as stack:
            queued = stack.enter_context(_pool_client(psycopg, server.pgwire_port))
            sql = stack.enter_context(psycopg.ClientCursor(queued))
            sql.execute("CREATE TABLE pooled_rows (id TEXT PRIMARY KEY, body TEXT)")
            keys = [f"{i:03}" for i in range(320)]
            body = b"retained payload"
            rows = ",".join(f"('{key}','{body.decode()}')" for key in keys)
            # Schema publication can overlap the first write on a fresh server.
            for attempt in range(5):
                try:
                    sql.execute(f"INSERT INTO pooled_rows VALUES {rows}")
                    break
                except psycopg.errors.SerializationFailure:
                    if attempt == 4:
                        raise
                    time.sleep(0.05 * 2**attempt)
            if mode == "statement_timeout":
                sql.execute("SET statement_timeout = 12000")
            portals = []
            for _ in range(2):
                client = stack.enter_context(_pool_client(psycopg, server.pgwire_port))
                wire = stack.enter_context(
                    socket.fromfd(client.fileno(), socket.AF_INET, socket.SOCK_STREAM)
                )
                wire.settimeout(30)
                reader = stack.enter_context(wire.makefile("rb"))
                wire.sendall(
                    frame(b"P", b"\0SELECT id, body FROM pooled_rows\0\0\0")
                    + frame(b"B", b"p\0\0" + struct.pack("!HHH", 0, 0, 0))
                    + frame(b"E", b"p\0" + struct.pack("!I", 1))
                    + frame(b"H")
                )
                first = read_portal(reader, b"s", body)
                assert len(first) == 1
                portals.append((wire, reader, first))
            with ThreadPoolExecutor(1) as worker:
                query = worker.submit(sql.execute, "SELECT 1")
                _wait_for_pool(
                    server, transaction_slots_in_use=2, transaction_waiters=1
                )
                if mode == "cancel":
                    queued.cancel()
                with pytest.raises(psycopg.errors.QueryCanceled) as canceled:
                    query.result(timeout=20)
                assert canceled.value.sqlstate == "57014"
            for i, (wire, reader, first) in enumerate(portals):
                wire.sendall(frame(b"E", b"p\0" + struct.pack("!I", 0)) + frame(b"S"))
                assert sorted(first + read_portal(reader, b"Z", body)) == keys
                if i == 0:
                    if mode == "statement_timeout":
                        sql.execute("RESET statement_timeout")
                    assert sql.execute("SELECT 1").fetchone() == (1,)
                    # The scan is unordered. Delete a key the second portal
                    # still owes its reader, regardless of its first row.
                    deleted = next(
                        key for key in reversed(keys) if key not in portals[1][2]
                    )
                    sql.execute("DELETE FROM pooled_rows WHERE id = %s", (deleted,))
                    assert sql.execute(
                        "SELECT COUNT(*) FROM pooled_rows"
                    ).fetchone() == (319,)
        _wait_for_pool(
            server,
            connected_clients=0,
            transaction_slots_in_use=0,
            transaction_waiters=0,
        )
    finally:
        server.stop()
