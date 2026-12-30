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

"""SQL release checks shared by the authenticated voter and standby drills."""

import requests

from encryption_qualification import MODES, Workload
from test_context_sources_auth import _assert_query_withheld


def cases():
    return tuple(Workload(mode, f"retained_{mode}") for mode in MODES)


def definition(case):
    table = case.definition()
    if case.mode == "document":
        # A named SQL projection needs a declared document field.
        table["schema"] = {
            "default_type": "doc",
            "document_schemas": {
                "doc": {
                    "schema": {
                        "type": "object",
                        "properties": {"body": {"type": "string"}},
                        "required": ["body"],
                    }
                }
            },
        }
    return table


def grant(case):
    return {"resource": case.table, "resource_type": "table", "type": "read"}


def withdraw(api, permissions, case):
    response = api.request_raw(
        "DELETE", f"{permissions}?resource={case.table}&resourceType=table"
    )
    assert response.status_code == 204, response.status_code


def fetch(api, case, credential):
    # Leave the admin session free to withdraw the key while the remote
    # reader waits for the intercepted page. No retry across a policy edit.
    return requests.post(
        f"{api.url}/sql",
        json={"statement": f'SELECT "body" FROM "{case.table}"'},
        headers={"Authorization": f"Bearer {credential['encoded']}"},
        timeout=30,
    )


def allowed(case, response, *, streamed=False):
    assert response.status_code == 200, (case.mode, response.status_code)
    expected = [[value["body"]] for value in case.rows.values()]
    if streamed:
        expected.append([case.later["body"]])
    assert sorted(response.json()["rows"]) == sorted(expected)
    return response


def denied(case, response, status):
    private = (
        '"rows"',
        '"columns"',
        '"sql_nulls"',
        '"resolved_indexes"',
        *case.rows,
        *(row["body"] for row in case.rows.values()),
        case.later["body"],
    )
    _assert_query_withheld(response, private, (status,))
    if status == 403:
        assert response.json()["code"] == "42501"
    return response
