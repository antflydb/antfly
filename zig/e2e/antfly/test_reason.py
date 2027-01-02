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

"""The experimental retrieval-agent `reason` tool through the public API.

A scripted chat-completions endpoint stands in for the model, so the test
exercises the real tool policy, graph catalog, Cypher execution and proof
reporting without a language model.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import requests
from conftest import DEFAULT_ANTFLY_BIN, resolve_binary_path
from helpers import start_http_server
from port_reservations import LoopbackPortReservations

pytestmark = pytest.mark.e2e_resource("antfly_process")

WRITE = "CREATE (n:Node {id: 'intruder'})"
UNKNOWN_LABEL = "MATCH (p:Missing) RETURN p.name LIMIT 5"
PEOPLE = "MATCH (p:Node) RETURN p.name LIMIT 10"
LEADER = (
    "MATCH (p:Node)-[:LEADS]->(t:Node) WHERE t.id = 'payments' RETURN p.name LIMIT 5"
)
COMPUTED = "MATCH (p:Node)-[:LEADS]->(t:Node) WHERE t.id = 'payments' RETURN p.name, size(p.name) AS letters LIMIT 5"
NO_MATCH = (
    "MATCH (p:Node)-[:LEADS]->(t:Node) WHERE t.id = 'absent' RETURN p.name LIMIT 5"
)


@pytest.fixture
def reason_runtime(tmp_path):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file():
        pytest.skip("Build Antfly or set ANTFLY_BIN")
    # The model's turns: each entry is a Cypher statement to submit through
    # the tool; once they are used up it answers in prose.
    state = {"script": [], "answer": "Dana Li leads payments.", "generations": []}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.path != "/v1/chat/completions":
                self.send_error(404)
                return
            state["generations"].append(payload)
            done = len([m for m in payload["messages"] if m["role"] == "tool"])
            if done < len(state["script"]):
                message = {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": f"call-reason-{done}",
                            "type": "function",
                            "function": {
                                "name": "reason",
                                "arguments": json.dumps(_call(state["script"][done])),
                            },
                        }
                    ],
                }
            else:
                message = {"role": "assistant", "content": state["answer"]}
            encoded = json.dumps(
                {
                    "id": "test-completion",
                    "object": "chat.completion",
                    "created": 1,
                    "model": "test-model",
                    "choices": [
                        {"index": 0, "message": message, "finish_reason": "stop"}
                    ],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 5,
                        "total_tokens": 15,
                    },
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            try:
                self.wfile.write(encoded)
            except BrokenPipeError:
                pass

        def log_message(self, *_args):
            pass

    provider = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = start_http_server(provider)
    provider_url = f"http://127.0.0.1:{provider.server_port}"
    ports = LoopbackPortReservations()
    port = ports.reserve()
    url = f"http://127.0.0.1:{port}/db/v1"
    log_path = tmp_path / "server.log"
    proc = None
    with log_path.open("w") as log:
        try:
            proc = ports.handoff_to(
                (port,),
                lambda: subprocess.Popen(
                    [
                        binary,
                        "standalone",
                        "--host",
                        "127.0.0.1",
                        "--port",
                        str(port),
                        "--health",
                        "false",
                        "--data-dir",
                        str(tmp_path / "data"),
                        "--models-dir",
                        str(tmp_path / "models"),
                        "--ml-dir",
                        str(tmp_path / "ml"),
                    ],
                    stdout=log,
                    stderr=log,
                    cwd=tmp_path,
                ),
            )
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                assert proc.poll() is None, log_path.read_text()
                try:
                    if requests.get(url + "/tables", timeout=1).status_code == 200:
                        break
                except requests.RequestException:
                    pass
                time.sleep(0.1)
            else:
                pytest.fail("Antfly startup timed out: " + log_path.read_text())

            def accepted(response):
                assert response.status_code in (200, 201, 202, 204), response.text
                return response.json()

            def sql(statement):
                # A server that has just started answers DDL with a retryable
                # 503 until its relation catalog is published, and its first
                # statements can run out their deadline on a loaded machine.
                deadline = time.monotonic() + 30
                while True:
                    response = requests.post(
                        url + "/sql", json={"statement": statement}, timeout=30
                    )
                    starting = response.status_code == 503 or (
                        response.status_code == 400 and '"57014"' in response.text
                    )
                    if not starting or time.monotonic() > deadline:
                        return accepted(response)
                    time.sleep(0.1)

            sql("CREATE TABLE nodes (id TEXT, name TEXT, leads TEXT)")
            accepted(
                requests.post(
                    url + "/tables/nodes/indexes/links",
                    json={
                        "type": "graph",
                        "edge_types": [{"name": "leads", "field": "leads"}],
                    },
                    timeout=30,
                )
            )
            sql(
                "INSERT INTO nodes (_id,id,name,leads) VALUES "
                "('dana','dana','Dana Li','payments'),"
                "('payments','payments','Payments',NULL)"
            )
            accepted(
                requests.post(
                    url + "/graphs/org",
                    json={
                        "labels": [{"name": "Node", "table": "nodes"}],
                        "relationships": [
                            {
                                "name": "LEADS",
                                "index": "links",
                                "source_label": "Node",
                                "target_label": "Node",
                                "stored_type": "leads",
                            }
                        ],
                    },
                    timeout=30,
                )
            )
            # The edge index is asynchronous; wait until the statement the
            # scripted model will submit is answerable directly.
            deadline = time.monotonic() + 30
            while True:
                direct = requests.post(
                    url + "/graphs/org/query", json={"query": LEADER}, timeout=30
                )
                if direct.status_code == 200 and direct.json()["rows"]:
                    break
                assert time.monotonic() < deadline, direct.text
                time.sleep(0.1)
            payload = {
                "query": "Who leads the payments team?",
                "queries": [],
                "stream": False,
                "max_internal_iterations": 5,
                "generator": {
                    "provider": "openai",
                    "model": "test-model",
                    "api_key": "test-openai-key",
                    "url": provider_url + "/v1",
                },
                "steps": {"generation": {}},
                "tools": {
                    "enabled_tools": ["reason"],
                    "reason_config": {"graph": "org", "grounding": "catalog"},
                },
            }
            yield url, payload, state, sql
        finally:
            if proc is not None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            ports.close()
            provider.shutdown()
            provider.server_close()
            thread.join(timeout=5)


def _call(entry):
    """A script entry is an answer query, or a (query, purpose) pair."""
    query, purpose = (entry, "answer") if isinstance(entry, str) else entry
    return {"query": query, "purpose": purpose}


def _events(text):
    events = []
    for frame in text.strip().split("\n\n"):
        fields = dict(
            line.split(": ", 1) for line in frame.splitlines() if ": " in line
        )
        if "event" in fields and "data" in fields:
            events.append((fields["event"], json.loads(fields["data"])))
    return events


@pytest.mark.parametrize("stream", [False, True])
def test_reason_repairs_rejected_queries_and_reports_a_proof(reason_runtime, stream):
    url, payload, state, sql = reason_runtime
    state["script"] = [WRITE, UNKNOWN_LABEL, (PEOPLE, "explore"), LEADER]
    payload["stream"] = stream
    response = requests.post(url + "/agents/retrieval", json=payload, timeout=60)
    assert response.status_code == 200, response.text

    # The model was offered only the opted-in tool, with the graph definition.
    first = state["generations"][0]
    assert [t["function"]["name"] for t in first["tools"]] == ["reason"]
    system = " ".join(m["content"] for m in first["messages"] if m["role"] == "system")
    assert '"type":"LEADS"' in system and '"label":"Node"' in system
    # The label lists the columns its table declares, so the model does not
    # need a query to discover them.
    for column in ("id", "name", "leads"):
        assert f'{{"name":"{column}","type":"keyword"}}' in system
    # No table scope is authorized, so the prompt names no table tools.
    assert "build_query" not in system

    # A write and a statement naming an unknown label both come back as
    # repair feedback, and the write changed nothing.
    history = state["generations"][-1]["messages"]
    feedback = [m["content"] for m in history if m["role"] == "tool"]
    assert len(feedback) == 4
    assert "ReadOnlyQueryRequired" in feedback[0]
    assert json.loads(feedback[1])["status"] == "rejected"
    # Exploration returns rows to the model without claiming a proof.
    explored = json.loads(feedback[2])
    assert explored["status"] == "explored" and explored["row_count"] == 2
    assert json.loads(feedback[3])["status"] == "proven"
    assert "Dana Li" in feedback[3]
    assert sql("SELECT id FROM nodes ORDER BY id")["rows"] == [["dana"], ["payments"]]

    if stream:
        events = _events(response.text)
        proofs = [data for name, data in events if name == "proof"]
        # One event per executed statement: exploration leaves the proof
        # unestablished, the answer query establishes it.
        assert [p["status"] for p in proofs] == ["not_proven", "proven"]
        assert sum(name == "done" for name, _ in events) == 1
        return
    result = response.json()
    assert result["status"] == "completed", result
    assert result["generation"] == "Dana Li leads payments."
    assert result["tool_calls_made"] == 4
    proof = result["proof"]
    assert proof["status"] == "proven"
    assert proof["graph"] == "org"
    assert proof["query"] == LEADER
    assert proof["columns"] == ["p.name"]
    assert proof["bindings"] == [[{"type": "string", "value": "Dana Li"}]]
    assert proof["attempts"] == 4
    assert proof["answer_in_bindings"] is True
    outcomes = [
        (s["status"], s.get("details", {}).get("outcome"))
        for s in result["steps"]
        if s["name"] == "reason"
    ]
    assert outcomes == [
        ("error", None),
        ("error", None),
        ("success", "explored"),
        ("success", "proven"),
    ]


def test_reason_exploration_alone_is_evidence_but_not_a_proof(reason_runtime):
    url, payload, state, _sql = reason_runtime
    state["script"] = [(PEOPLE, "explore"), (LEADER, "explore")]
    response = requests.post(url + "/agents/retrieval", json=payload, timeout=60)
    assert response.status_code == 200, response.text
    result = response.json()
    # The rows are evidence, so the answer is returned, but no query was run
    # in support of it and the result says so.
    assert result["generation"] == "Dana Li leads payments."
    assert result["proof"]["status"] == "not_proven"
    assert result["proof"]["attempts"] == 2
    assert "query" not in result["proof"]
    assert "answer_in_bindings" not in result["proof"]


@pytest.mark.parametrize(
    ("answer", "restated"),
    [("The name has 7 letters.", True), ("The name has 8 letters.", False)],
)
def test_reason_reports_whether_the_answer_restates_a_computed_value(
    reason_runtime, answer, restated
):
    url, payload, state, _sql = reason_runtime
    # The engine does the derivation, so the proof row states the result and
    # an answer that disagrees with every returned value is flagged.
    state["script"] = [COMPUTED]
    state["answer"] = answer
    response = requests.post(url + "/agents/retrieval", json=payload, timeout=60)
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["generation"] == answer
    proof = result["proof"]
    assert proof["status"] == "proven"
    assert proof["columns"] == ["p.name", "letters"]
    assert proof["bindings"] == [
        [{"type": "string", "value": "Dana Li"}, {"type": "integer", "value": "7"}]
    ]
    assert proof["answer_in_bindings"] is restated
    prompt = "\n".join(
        m["content"]
        for m in state["generations"][0]["messages"]
        if m["role"] == "system"
    )
    assert "do the derivation in the answer query" in prompt


def test_reason_without_bound_rows_is_not_proven_and_not_an_answer(reason_runtime):
    url, payload, state, _sql = reason_runtime
    state["script"] = [NO_MATCH]
    state["answer"] = "Nobody leads it."
    payload["max_internal_iterations"] = 3
    response = requests.post(url + "/agents/retrieval", json=payload, timeout=60)
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["proof"]["status"] == "not_proven"
    assert result["proof"]["attempts"] == 1
    assert "query" not in result["proof"]
    # The model's unsupported prose is never returned as a grounded answer.
    assert result.get("generation") is None
    feedback = [
        m["content"]
        for m in state["generations"][-1]["messages"]
        if m["role"] == "tool"
    ]
    assert json.loads(feedback[0])["status"] == "not_proven"


def test_reason_is_never_enabled_by_default(reason_runtime):
    url, payload, _state, _sql = reason_runtime
    # Listing the tool without a graph, or a graph without the tool, is a
    # request error instead of a silently different tool set.
    for tools in (
        {"enabled_tools": ["reason"]},
        {"reason_config": {"graph": "org"}},
    ):
        response = requests.post(
            url + "/agents/retrieval", json=dict(payload, tools=tools), timeout=30
        )
        assert response.status_code == 400, response.text
    # An unknown graph is a request failure, not something the model repairs.
    missing = dict(
        payload,
        tools={"enabled_tools": ["reason"], "reason_config": {"graph": "nope"}},
    )
    response = requests.post(url + "/agents/retrieval", json=missing, timeout=30)
    assert response.status_code == 404, response.text


def test_reason_uses_predicates_derived_by_request_rules(reason_runtime):
    url, payload, state, _sql = reason_runtime
    rules = "leader_of(Team, P) :- 'LEADS'(P, Team).\nleader(P) :- 'LEADS'(P, _)."
    payload["tools"]["reason_config"]["rules"] = rules
    state["script"] = [
        "MATCH (t)-[r:leader_of]->(p) RETURN p.name LIMIT 5",
        "MATCH (t)-[:leader_of]->(p:leader) WHERE t.id = 'payments' RETURN p.name LIMIT 5",
    ]
    response = requests.post(url + "/agents/retrieval", json=payload, timeout=60)
    assert response.status_code == 200, response.text

    # The model is shown the derived predicates, how to use each, and the rules.
    system = " ".join(
        m["content"]
        for m in state["generations"][0]["messages"]
        if m["role"] == "system"
    )
    assert (
        '{"name":"leader_of","use_as":"relationship","uses_negation":false}' in system
    )
    assert '{"name":"leader","use_as":"label","uses_negation":false}' in system
    assert "leader_of(Team, P) :- " in system
    assert "derived predicates" in system

    # A use the engine cannot expand comes back as repair feedback, and the
    # corrected query proves the answer through the derived predicates.
    feedback = [
        m["content"]
        for m in state["generations"][-1]["messages"]
        if m["role"] == "tool"
    ]
    assert json.loads(feedback[0])["status"] == "rejected"
    assert "no variable or properties" in feedback[0]
    assert json.loads(feedback[1])["status"] == "proven"
    proof = response.json()["proof"]
    assert proof["status"] == "proven"
    assert proof["bindings"][0][0]["value"] == "Dana Li"

    # Rules the graph does not admit are a request error.
    payload["tools"]["reason_config"]["rules"] = "leader(P) :- heads(P, T)."
    state["script"] = []
    rejected = requests.post(url + "/agents/retrieval", json=payload, timeout=60)
    assert rejected.status_code == 400, rejected.text
