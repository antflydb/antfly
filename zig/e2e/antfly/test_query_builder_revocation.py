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
import os
import subprocess
import sys
from pathlib import Path

import pytest
import requests
from test_auth import AuthApi
from test_context_sources import echo_generator as _echo_generator
from test_context_sources_auth import (
    AUTH_BOOTSTRAP_PASSWORD,
    _as,
    _create_user,
    _retrieval_ingress,
    derived_artifact_auth_api as _derived_artifact_auth_api,
)

echo_generator = _echo_generator
derived_artifact_auth_api = _derived_artifact_auth_api


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api",
    ["encrypted-raft", "encrypted-volume", "encrypted-quepaxa"],
    indirect=True,
)
def test_query_builder_revocation_across_tool_turns(
    derived_artifact_auth_api, echo_generator
):
    _exercise_query_builder(derived_artifact_auth_api, echo_generator)


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "derived_artifact_auth_api", ["encrypted-quepaxa"], indirect=True
)
def test_query_builder_coordinated_revocation(
    derived_artifact_auth_api, echo_generator, tmp_path
):
    """Withdraw each listener's own grant with a reviewed coordinator plan."""
    _exercise_query_builder(
        derived_artifact_auth_api, echo_generator, plan=tmp_path / "table-plan.json"
    )


def _run_policy(origins, reader, table, *args):
    script = Path(__file__).resolve().parents[3] / "scripts/revoke_cluster_access.py"
    result = subprocess.run(
        [
            sys.executable,
            script,
            "--admin",
            "admin",
            "--user",
            reader,
            "--table",
            table,
            *(arg for url in origins for arg in ("--coordinator", url)),
            *args,
        ],
        env={**os.environ, "ANTFLY_POLICY_ADMIN_PASSWORD": AUTH_BOOTSTRAP_PASSWORD},
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert set(report["coordinators"]) == set(origins)
    return report


def _exercise_query_builder(api, echo_generator, *, plan=None):
    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
    table = "restricted_plans"
    reader = "plan_reader"
    marker = "nebula-secret"
    api.create_table(table, {"num_shards": 1})
    api.batch_write(
        table, {"inserts": {"doc:a": {"title": marker}}, "sync_level": "full_index"}
    )
    # QuePaxa grants are listener-local. Use a different ingress from the
    # writer and enroll the other listeners only for coordinated withdrawal.
    api = _retrieval_ingress(api)
    listeners = [api]
    if plan is not None:
        listeners.extend(
            AuthApi(url, api._server)
            for url in api._server.data_api_urls
            if url != api.url
        )
        origins = [listener.url.removesuffix("/db/v1") for listener in listeners]
        assert len(listeners) == len(set(origins)) == 3
    for listener in listeners:
        _as(listener, "admin", AUTH_BOOTSTRAP_PASSWORD)
        _create_user(listener, reader, [(table, "read")])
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
        if turn == revoke_on and plan is not None:
            applied = _run_policy(origins, reader, table, "--apply", plan)
            assert applied["verified"] is True
            assert all(not item["present"] for item in applied["coordinators"].values())
        elif turn == revoke_on and credential is not None:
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

    def run(listener=api):
        calls.clear()
        response = requests.post(
            listener.url + "/agents/query-builder",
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

    def check_allowed(listener=api):
        result = run(listener)
        assert result.status_code == 200, result.text
        assert calls == ["describe_table", "submit_query"]
        assert result.json()["status"] == "completed", result.text
        assert marker in json.dumps(result.json()["query_request"])

    turns = ["describe_table", "submit_query"]
    for listener in listeners:
        check_allowed(listener)
    for count, turn in enumerate(turns, start=1):
        if plan is not None:
            reviewed = _run_policy(origins, reader, table)
            assert all(item["present"] for item in reviewed["coordinators"].values())
            plan.write_text(json.dumps(reviewed))
        revoke_on = turn
        denied = run(listeners[count - 1] if plan is not None else api)
        assert denied.status_code == 403, denied.text
        assert calls == turns[:count]
        assert marker not in denied.text and table not in denied.text
        assert "query_request" not in denied.text
        revoke_on = None
        if plan is not None:
            # Independently exercise actual requests before regranting any
            # listener. A denial must precede dispatch to the model.
            for listener in listeners:
                retry = run(listener)
                assert retry.status_code == 403, retry.text
                assert calls == []
                assert marker not in retry.text and table not in retry.text
                assert "query_request" not in retry.text
            for listener in listeners:
                listener.post(
                    permissions,
                    {"resource": table, "resource_type": "table", "type": "read"},
                )
        for listener in listeners:
            check_allowed(listener)

    if plan is not None:
        return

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
