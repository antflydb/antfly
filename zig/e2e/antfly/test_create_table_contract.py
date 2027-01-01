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

"""Table creation admission and client observation of committed tables."""

import json
import os
from types import SimpleNamespace

import conftest
import pytest


@pytest.mark.e2e_resource("antfly_process")
def test_pgwire_create_requires_a_managed_storage_owner():
    psycopg = pytest.importorskip("psycopg")
    binary = conftest.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(conftest.DEFAULT_ANTFLY_BIN))
    )
    grants = json.dumps(
        {
            "field": "notes",
            "read_role": "1" * 32,
            "write_role": "2" * 32,
            "decrypt_role": "3" * 32,
        }
    )
    server = conftest.StandaloneAntflyServer(binary, "127.0.0.1", 0, pgwire=True)
    try:
        with psycopg.connect(
            host=server.host,
            port=server.pgwire_port,
            dbname="default",
            user="admin",
            password=conftest.AUTH_BOOTSTRAP_PASSWORD,
            sslmode="disable",
            autocommit=True,
        ) as connection:
            for mode, columns in (
                ("protected_document", ""),
                ("protected_relational", "notes BYTEA NOT NULL"),
            ):
                name = f"unmounted_{mode}"
                with pytest.raises(psycopg.errors.FeatureNotSupported):
                    connection.execute(
                        f"CREATE TABLE {name}({columns}) WITH ("
                        f"antfly.storage_mode='{mode}', "
                        f"antfly.managed_encryption='{grants}')"
                    )
                with pytest.raises(psycopg.errors.UndefinedTable):
                    connection.execute(f"SELECT * FROM {name}")
    finally:
        server.stop()


def test_ordinary_create_rejects_managed_policies_on_both_routes(stateful_api):
    for prefix in ("/tables", "/databases/default/namespaces/public/tables"):
        for shape, body in enumerate(
            (
                {"managed_encryption": {"field": "notes"}},
                {"storage_mode": "protected_document"},
                {"schema": {"storage_mode": "document", "managed_encryption": {}}},
                {"schema": {"storage_mode": "protected_relational"}},
            )
        ):
            path = f"{prefix}/managed_policy_admission_{shape}"
            rejected = stateful_api._request("POST", path, body)
            assert rejected.status_code == 400, (path, rejected.text)
            absent = stateful_api._request("GET", path)
            assert absent.status_code == 404, (path, absent.text)


def test_serverless_create_rejects_managed_read_and_write_schemas(serverless_api):
    url = serverless_api.url + "/tables/managed_policy_admission"
    for body in (
        {"schema": {"managed_encryption": {"field": "notes"}}},
        {"schema_json": '{"managed_encryption":{"field":"notes"}}'},
        {"read_schema_json": '{"storage_mode":"protected_relational"}'},
        {"schema_json": "{}", "schema": {"managed_encryption": {}}},
    ):
        rejected = serverless_api.s.put(url, json=body, timeout=30)
        assert rejected.status_code == 400, rejected.text
        absent = serverless_api.s.get(url, timeout=30)
        assert absent.status_code == 404, absent.text


class Client:
    def __init__(self, replies=()):
        self._created_tables = set()
        self.replies = iter(replies)
        self.calls = []

    def _check(self, response):
        assert response.status_code < 400
        return response.body

    def _request(self, method, path):
        self.calls.append((method, path))
        return next(self.replies)


def response(status, body):
    return SimpleNamespace(status_code=status, body=body)


@pytest.mark.parametrize(
    "status", ["committed_repair_required", "committed_visibility_pending"]
)
def test_committed_create_observes_without_resubmitting(monkeypatch, status):
    monkeypatch.setattr(conftest.time, "sleep", lambda _: None)
    client = Client([response(404, {}), response(200, {"name": "table"})])
    assert conftest.finish_create_table(
        client, "table", response(202, {"status": status})
    ) == {"name": "table"}
    assert client.calls == [("GET", "/tables/table")] * 2
    assert client._created_tables == {"table"}


@pytest.mark.parametrize(
    "fields,failure",
    [
        ({"table_id": 8, "statement_ready": True}, None),
        ({"table_id": "9", "statement_ready": True}, "changed identity"),
        ({"table_id": "9", "statement_ready": False}, "changed identity"),
        ({"table_id": "8"}, "lost its statement readiness marker"),
        ({"table_id": "8", "statement_ready": 1}, "invalid statement readiness"),
        ({"statement_ready": True}, "invalid physical table ID"),
    ],
)
@pytest.mark.parametrize("status", [201, 202])
def test_pending_create_requires_the_same_table(monkeypatch, status, fields, failure):
    monkeypatch.setattr(conftest.time, "sleep", lambda _: None)
    pending = {"name": "table", "table_id": "8", "statement_ready": False}
    last = {"name": "table", **fields}
    replies = [response(503, {}), response(200, pending), response(200, last)]
    if status == 202:
        replies.insert(0, response(200, pending))
        created = {"status": "committed_visibility_pending"}
    else:
        created = pending
    client = Client(replies)
    receipt = response(status, created)
    if failure:
        with pytest.raises(AssertionError, match=failure):
            conftest.finish_create_table(client, "table", receipt)
    else:
        assert conftest.finish_create_table(client, "table", receipt) == last
    assert client.calls == [("GET", "/tables/table")] * len(replies)
    assert client._created_tables == {"table"}


@pytest.mark.parametrize("table_id", [None, "", 0, False, "01", 2**64])
def test_pending_create_requires_physical_identity(table_id):
    client = Client()
    pending = {"name": "table", "table_id": table_id, "statement_ready": False}
    with pytest.raises(AssertionError, match="invalid physical table ID"):
        conftest.finish_create_table(client, "table", response(201, pending))
    assert client.calls == []


def test_synchronous_create_needs_no_polling():
    client = Client()
    assert conftest.finish_create_table(
        client, "table", response(200, {"name": "table"})
    ) == {"name": "table"}
    assert client.calls == []


def test_committed_create_timeout_remains_registered_for_cleanup():
    client = Client()
    with pytest.raises(AssertionError, match="did not become visible"):
        conftest.finish_create_table(
            client,
            "table",
            response(202, {"status": "committed_repair_required"}),
            timeout_s=0,
        )
    assert client.calls == []
    assert client._created_tables == {"table"}


def test_unavailable_repair_is_not_treated_as_success():
    client = Client()
    with pytest.raises(AssertionError, match="needs intervention"):
        conftest.finish_create_table(
            client, "table", response(202, {"status": "committed_repair_unavailable"})
        )
    assert client.calls == []
