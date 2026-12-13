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

"""Public document mutations and recovery assertions shared by the replication fixtures."""

import requests
from conftest import lookup_key_path
from helpers import wait_until

INITIAL_ROWS = {
    "doc:first": {"title": "first"},
    "doc:deleted": {"title": "delete this"},
}
UPDATED_ROWS = {
    "doc:first": {"title": "first updated"},
    "doc:second": {"title": "second"},
}
DELETED_KEYS = ("doc:deleted",)


def assert_workload_state(
    session: requests.Session,
    api_url: str,
    table: str,
    table_id: int,
    *,
    rows: dict,
    deleted_keys: tuple[str, ...] = (),
    timeout_s: float = 30,
) -> None:
    def read(path, **params):
        last = None

        def attempt():
            nonlocal last
            try:
                response = session.get(f"{api_url}{path}", params=params, timeout=5)
            except (requests.ConnectionError, requests.Timeout) as err:
                last = str(err)
                return None
            last = (response.status_code, response.text)
            return None if response.status_code in (503, 504) else response

        response = wait_until(
            attempt,
            timeout_s=timeout_s,
            interval_s=0.2,
            ready_when=lambda value: value is not None,
        )
        assert response is not None, (f"recovery read timed out: {api_url}{path}", last)
        return response

    catalog = read(f"/tables/{table}")
    assert catalog.status_code == 200, (catalog.url, catalog.text)
    assert int(catalog.json()["table_id"]) == table_id, catalog.json()
    for key, expected in rows.items():
        row = read(lookup_key_path(table, key), consistency="read_index")
        assert row.status_code == 200 and row.json() == expected, (row.url, row.text)
    for key in deleted_keys:
        row = read(lookup_key_path(table, key), consistency="read_index")
        assert row.status_code == 404, (row.url, row.status_code, row.text)
