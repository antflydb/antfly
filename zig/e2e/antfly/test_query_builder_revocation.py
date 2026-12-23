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

"""The query builder must retain the original admission across tool turns."""

import json

import pytest
import requests
from test_context_sources import echo_generator as _echo_generator
from test_context_sources_auth import (
    AUTH_BOOTSTRAP_PASSWORD,
    _as,
    _create_user,
    derived_artifact_auth_api as _derived_artifact_auth_api,
)

echo_generator = _echo_generator
derived_artifact_auth_api = _derived_artifact_auth_api


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-raft", "encrypted-volume"], indirect=True
)
def test_query_builder_revocation_across_tool_turns(
    derived_artifact_auth_api, echo_generator
):
    api = derived_artifact_auth_api
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    table = "restricted_plans"
    reader = "plan_reader"
    marker = "nebula-secret"
    api.create_table(table, {"num_shards": 1})
    api.batch_write(
        table, {"inserts": {"doc:a": {"title": marker}}, "sync_level": "full_index"}
    )
    _create_user(api, reader, [(table, "read")])
    permissions = f"/auth/v1/users/{reader}/permissions"
    calls = []
    revoke_on = None
    keys = f"/auth/v1/users/{reader}/api-keys"
    credential = None

    def reply(payload):
        turn = "submit_query" if calls else "describe_table"
        calls.append(turn)
        assert turn in json.dumps(payload["tools"])
        args = {}
        if turn == "submit_query":
            assert any(
                m["role"] == "tool" and table in m["content"]
                for m in payload["messages"]
            )
            args = {
                "query_request": {
                    "full_text_search": {"match": marker, "field": "title"}
                }
            }
        if turn == revoke_on and credential is not None:
            api.delete(f"{keys}/{credential['key_id']}")
        elif turn == revoke_on:
            result = api.request_raw(
                "DELETE", f"{permissions}?resource={table}&resourceType=table"
            )
            assert result.status_code == 204, result.text
            api.post(
                permissions,
                {"resource": table, "resource_type": "table", "type": "read"},
            )
        message = {
            "role": "assistant",
            "content": "",
            "tool_calls": [
                {
                    "id": turn,
                    "type": "function",
                    "function": {"name": turn, "arguments": json.dumps(args)},
                }
            ],
        }
        return json.dumps(
            {"choices": [{"message": message, "finish_reason": "tool_calls"}]}
        ).encode()

    echo_generator.reply = reply

    def run():
        calls.clear()
        response = requests.post(
            api.url + "/agents/query-builder",
            auth=(reader, reader) if credential is None else None,
            headers=(
                {"Authorization": f"Bearer {credential['encoded']}"}
                if credential is not None
                else {}
            ),
            json={
                "table": table,
                "schema_fields": ["title"],
                "intent": "find nebula",
                "mode": "full_text",
                "max_internal_iterations": 4,
                "generator": {
                    "provider": "openai",
                    "model": "gpt-4.1",
                    "url": echo_generator.url,
                    "api_key": "fixture-key",
                },
            },
            timeout=30,
        )
        assert not echo_generator.errors, echo_generator.errors
        return response

    def check_allowed():
        result = run()
        assert result.status_code == 200, result.text
        assert calls == ["describe_table", "submit_query"]
        assert result.json()["status"] == "completed", result.text
        assert marker in json.dumps(result.json()["query_request"])

    check_allowed()
    turns = ["describe_table", "submit_query"]
    for count, turn in enumerate(turns, start=1):
        revoke_on = turn
        denied = run()
        assert denied.status_code == 403, denied.text
        assert calls == turns[:count]
        assert marker not in denied.text and table not in denied.text
        assert "query_request" not in denied.text
        revoke_on = None
        check_allowed()

    # Withdraw just the credential during tool selection or final submission.
    # The owner's unchanged access must not authorize another tool turn or
    # release the generated query. A retry must never reach the generator.
    for count, turn in enumerate(turns, start=1):
        credential = api.post(keys, {"name": f"plan-{turn}"})
        check_allowed()
        revoke_on = turn
        denied = run()
        assert denied.status_code in (401, 403), denied.text
        assert calls == turns[:count]
        assert marker not in denied.text and table not in denied.text
        assert "query_request" not in denied.text
        revoke_on = None
        retry = run()
        assert retry.status_code == 401, retry.text
        assert calls == []
        credential = None
        check_allowed()
