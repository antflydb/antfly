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

from types import SimpleNamespace

import conftest
import pytest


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
