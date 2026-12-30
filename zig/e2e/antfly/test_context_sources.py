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

"""Cross-table context sources on multi-shard tables over the public API.

The producer echoes its rendered input, so each artifact shows exactly which
context it was built from. Source notices cross replication groups
and tables. Resolution uses routed reads and the shard worker rebuilds
the dependent artifact.
"""

from __future__ import annotations

import json
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

import pytest
import requests
from helpers import start_http_server, wait_until
from test_backup_restore import (
    _batch_cluster_docs_when_writable,
    _create_cluster_table_when_admitted,
    _quepaxa_backend,
    both_replication_backends,
)
from test_backup_restore import (
    three_by_three_backup_cluster as backup_cluster_fixture,
)

three_by_three_backup_cluster = backup_cluster_fixture

NUM_SHARDS = 3


class EchoGenerator:
    """OpenAI-compatible structured generator echoing each item's input."""

    def __init__(self) -> None:
        self.statement_prefix = ""
        self.inputs: list[str] = []
        self.errors: list[Exception] = []
        self.first_reply_sent = threading.Event()
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_POST(self):
                try:
                    payload = outer.reply(
                        json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    )
                    self.send_response(200)
                except Exception as exc:  # noqa: BLE001 - surfaced by the test
                    outer.errors.append(exc)
                    payload = repr(exc).encode()
                    self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                self.wfile.flush()
                outer.first_reply_sent.set()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = start_http_server(self.server)
        self.url = f"http://127.0.0.1:{self.server.server_port}/v1"

    def reply(self, body: dict) -> bytes:
        prompt = json.loads(body["messages"][1]["content"])
        items = []
        with self.lock:
            for item in prompt["items"]:
                self.inputs.append(item["input"])
                items.append(
                    {
                        "item": item["id"],
                        "value": {
                            "kind": "fact",
                            "statement": self.statement_prefix + item["input"],
                        },
                    }
                )
        call = {
            "id": f"call_{len(self.inputs)}",
            "type": "function",
            "function": {
                "name": "antfly_output",
                "arguments": json.dumps({"items": items}),
            },
        }
        return json.dumps(
            {
                "choices": [{"message": {"content": None, "tool_calls": [call]}}],
                "usage": {"prompt_tokens": 20, "completion_tokens": 10},
            }
        ).encode()

    def calls_for(self, source_body: str) -> int:
        with self.lock:
            # The first line is the source body. Appended context can itself
            # contain another producer's echoed body.
            return sum(value.partition("\n")[0] == source_body for value in self.inputs)

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


@pytest.fixture
def echo_generator():
    generator = EchoGenerator()
    yield generator
    generator.stop()


def _enrichment(generator: EchoGenerator, context_sources: dict) -> dict:
    return {
        "kind": "asset",
        "field": "body",
        "content_type": "application/json",
        "producer": {
            "type": "generator",
            "config": {
                "generator": {
                    "provider": "openai",
                    "api_key": "fixture-key",
                    "model": "gpt-4.1",
                    "url": generator.url,
                },
                "output": "auto",
                "batch": {"max_items_per_call": 8},
                "output_schema": {
                    "type": "object",
                    "properties": {
                        "kind": {"type": "string", "enum": ["fact"]},
                        "statement": {"type": "string"},
                    },
                    "required": ["kind", "statement"],
                    "additionalProperties": False,
                },
            },
        },
        "context_sources": context_sources,
    }


def _statement(api, table: str, key: str, artifact: str) -> str | None:
    try:
        row = api.get(f"/tables/{table}/documents/{key}?fields=_artifacts.{artifact}")
    except Exception:  # noqa: BLE001 - polling until the artifact exists
        return None
    return _statement_from_row(row, artifact)


def _statement_from_row(row, artifact: str) -> str | None:
    value = row.get("_artifacts", {}).get(artifact, {}).get("value")
    if isinstance(value, str):
        value = json.loads(value)
    return value.get("statement") if isinstance(value, dict) else None


def _statement_containing(api, table, key, artifact, *needles, absent=()):
    def ready():
        statement = _statement(api, table, key, artifact)
        if statement is None:
            return None
        if all(n in statement for n in needles) and not any(
            a in statement for a in absent
        ):
            return statement
        return None

    return ready


def _status(response) -> int:
    if isinstance(response, requests.Response):
        return response.status_code
    return getattr(response, "status_code", 0)


@both_replication_backends
def test_hosted_enrichment_rejects_late_result_after_worker_handoff(
    three_by_three_backup_cluster, echo_generator, monkeypatch
):
    _check_late_result(three_by_three_backup_cluster, echo_generator, monkeypatch)


@both_replication_backends
def test_hosted_enrichment_rejects_prior_generation_on_same_node(
    three_by_three_backup_cluster, echo_generator, monkeypatch
):
    _check_late_result(
        three_by_three_backup_cluster,
        echo_generator,
        monkeypatch,
        return_to_author=True,
    )


def _check_late_result(cluster, echo_generator, monkeypatch, *, return_to_author=False):
    table = "enrichment_handoff"
    cluster._enroll_store_roots()
    started = threading.Event()
    replacement = threading.Event()
    release_first = threading.Event()
    release_next = threading.Event()
    cold = threading.Event()
    original = echo_generator.reply

    def hold_result(body):
        with echo_generator.lock:
            first = not started.is_set()
            (started if first else replacement).set()
        assert (release_first if first else release_next).wait(60)
        content = body["messages"][1]
        prompt = json.loads(content["content"])
        for item in prompt["items"]:
            if first:
                item["input"] = "former worker"
            else:
                item["input"] = "cold worker" if cold.is_set() else "current worker"
        content["content"] = json.dumps(prompt)
        return original(body)

    monkeypatch.setattr(echo_generator, "reply", hold_result)
    with requests.Session() as session:
        _create_cluster_table_when_admitted(cluster, session, table, {"num_shards": 1})
        topology = wait_until(
            lambda table=table: cluster.fully_replicated_topology(table, shard_count=1),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        (group,) = topology[1]
        path = f"/tables/{table}"
        config = _enrichment(echo_generator, {})
        del config["context_sources"]
        session.put(
            f"{cluster.data_api_urls[0]}{path}/artifacts/brief/enrichment",
            json=config,
            timeout=30,
        ).raise_for_status()
        snapshot = cluster.metadata_snapshot(0, request_timeout_s=10)

        def wait_owner(excluded=None):
            return cluster.wait_for_group_work_owner(
                session, table, group, snapshot=snapshot, excluded=excluded
            )

        former = wait_owner()
        if return_to_author:
            identity, initial = cluster.group_work_assignment(
                session, table, group, snapshot, former
            )
        try:
            _batch_cluster_docs_when_writable(
                cluster, session, table, inserts={"row": {"body": "same revision"}}
            )
            assert started.wait(30), cluster.debug_logs()
            assert wait_owner() == former
            process = cluster.data_procs[former]
            process.send_signal(signal.SIGSTOP)
            try:
                successor = wait_owner(former)
                assert replacement.wait(25), cluster.debug_logs()
                assert not echo_generator.first_reply_sent.is_set()
            finally:
                process.send_signal(signal.SIGCONT)
            if return_to_author:
                successor = cluster.return_group_work_to(
                    session, table, group, snapshot, former, successor
                )
                current_identity, renewed = cluster.group_work_assignment(
                    session, table, group, snapshot, former, previous=initial
                )
                assert identity == current_identity
                assert initial < renewed
                assert not echo_generator.first_reply_sent.is_set()
            release_first.set()
            assert echo_generator.first_reply_sent.wait(5)
            assert not echo_generator.errors
            assert wait_owner() == successor

            def matches(voter, expected, *, client=session, row="row"):
                response = client.get(
                    f"{cluster.data_api_urls[voter]}{path}/documents/{row}",
                    params={"fields": "_artifacts.brief", "consistency": "read_index"},
                    timeout=10,
                )
                if response.status_code in (503, 504):
                    return False
                response.raise_for_status()
                value = (
                    response.json().get("_artifacts", {}).get("brief", {}).get("value")
                )
                if isinstance(value, str):
                    value = json.loads(value)
                statement = value.get("statement") if isinstance(value, dict) else None
                assert statement != "former worker", response.text
                if row == "row":
                    assert statement != "cold worker", response.text
                return statement == expected

            # The input revision never changes. Only ownership can invalidate
            # the old result. Observe the row before allowing a fresh result.
            for voter in range(len(cluster.data_procs)):
                assert wait_until(
                    lambda voter=voter: matches(voter, None), timeout_s=10
                ), cluster.debug_logs()
            release_next.set()
            for voter in range(len(cluster.data_procs)):
                assert wait_until(
                    lambda voter=voter: matches(voter, "current worker"), timeout_s=60
                ), (echo_generator.errors, cluster.debug_logs())
            if return_to_author:
                # Recover without the node that held both generations. An
                # inference after restart must not stand in for the durable
                # output observed before the crash.
                survivors = tuple(
                    i for i in range(len(cluster.data_procs)) if i != former
                )
                cluster.restart_cold_majority(
                    metadata=False, voters=survivors, inspect_stopped=cold.set
                )
                with requests.Session() as recovered:
                    for voter in survivors:
                        assert wait_until(
                            lambda voter=voter: matches(
                                voter, "current worker", client=recovered
                            ),
                            timeout_s=60,
                        ), cluster.debug_logs()
                    _batch_cluster_docs_when_writable(
                        cluster,
                        recovered,
                        table,
                        inserts={"fresh": {"body": "new revision"}},
                        offline_data=(former,),
                    )
                    for voter in survivors:
                        assert wait_until(
                            lambda voter=voter: matches(
                                voter, "cold worker", client=recovered, row="fresh"
                            ),
                            timeout_s=60,
                        ), (echo_generator.errors, cluster.debug_logs())
                        assert matches(voter, "current worker", client=recovered)
                cluster.assert_processes_alive(offline_data=(former,))
                assert not echo_generator.errors
        finally:
            release_first.set()
            release_next.set()


@both_replication_backends
@pytest.mark.parametrize("cold", [False, True], ids=["live", "cold-majority"])
def test_hosted_context_maintenance_rebuilds_from_another_shard(
    three_by_three_backup_cluster, echo_generator, cold
):
    cluster = three_by_three_backup_cluster
    source = "context_source"
    dependent = "context_dependent"
    base = cluster.data_api_urls[0]
    cluster._enroll_store_roots()
    with requests.Session() as session, requests.Session() as recovered_session:
        # Exercise a document outside the first range. A control routed
        # by its empty key instead of the document would land there.
        for table, shards in ((source, 1), (dependent, 1 if cold else 3)):
            _create_cluster_table_when_admitted(
                cluster, session, table, {"num_shards": shards}
            )
            topology = wait_until(
                lambda table=table, shards=shards: cluster.fully_replicated_topology(
                    table, shard_count=shards
                ),
                timeout_s=90,
            )
            assert topology is not None, cluster.debug_logs()
            if shards > 1:
                assert any(
                    row["table_id"] == topology[0]
                    and "" < row["start_key"] <= "person"
                    and (row["end_key"] is None or "person" < row["end_key"])
                    for row in cluster.last_metadata_snapshots[0]["ranges"]
                )
        registered = session.put(
            f"{base}/tables/{dependent}/artifacts/brief/enrichment",
            json=_enrichment(
                echo_generator,
                {
                    "orgs": {
                        "query": {
                            "table": source,
                            "filter_query": {
                                "field": "org",
                                "term": {"$source": "/org"},
                            },
                        },
                        "fields": ["title"],
                        "max_documents": 10,
                    }
                },
            ),
            timeout=30,
        )
        registered.raise_for_status()

        def write_title(title, *, recovered=False):
            _batch_cluster_docs_when_writable(
                cluster,
                session,
                source,
                inserts={"org": {"org": "acme", "title": title}},
                offline_data=(0,) if recovered else (),
                offline_metadata=0 if recovered else None,
            )

        last_output = {}

        def output_contains(origin, title, *, excludes=""):
            try:
                response = session.get(
                    f"{origin}/tables/{dependent}/documents/person",
                    params={"fields": "_artifacts.brief", "consistency": "read_index"},
                    timeout=10,
                )
            except requests.ConnectionError as exc:
                if session is not recovered_session:
                    raise
                # Only the read-only convergence probe can retry a reset.
                # An unexpected process exit must fail immediately.
                cluster.assert_processes_alive(offline_metadata=0, offline_data=(0,))
                last_output[origin] = str(exc)
                return False
            if response.status_code in (404, 503, 504):
                last_output[origin] = (response.status_code, response.text[:256])
                return False
            response.raise_for_status()
            value = response.json().get("_artifacts", {}).get("brief", {}).get("value")
            if isinstance(value, str):
                value = json.loads(value)
            statement = value.get("statement", "") if isinstance(value, dict) else ""
            last_output[origin] = (response.status_code, statement[:512])
            return title in statement and (not excludes or excludes not in statement)

        write_title("Acme Alpha")
        _batch_cluster_docs_when_writable(
            cluster,
            session,
            dependent,
            inserts={"person": {"org": "acme", "body": "person one"}},
        )
        assert wait_until(lambda: output_contains(base, "Acme Alpha"), timeout_s=90), (
            last_output,
            echo_generator.inputs,
            echo_generator.errors,
            cluster.debug_logs(),
        )
        if cold:
            # The new source mutation must discover the original dependency
            # without another write to the dependent or the original gateway.
            # Drop connections to the old processes before reusing their ports.
            session.close()
            cluster.restart_cold_majority(metadata=True)
            cluster.restart_cold_majority(metadata=False)
            session = recovered_session
            base = cluster.data_api_urls[1]

        # The publisher can be current while another voter missed promotion
        # of the dependency intent. Check every surviving gateway.
        survivors = cluster.data_api_urls[1:] if cold else cluster.data_api_urls
        write_title("Acme Beta", recovered=cold)
        last_output.clear()

        def all_updated():
            # Observe every survivor on each poll even when the first one
            # is stale. Only results from the same poll can satisfy the check.
            updated = [
                output_contains(origin, "Acme Beta", excludes="Acme Alpha")
                for origin in survivors
            ]
            return all(updated)

        assert wait_until(all_updated, timeout_s=90), (
            last_output,
            echo_generator.inputs,
            echo_generator.errors,
            cluster.debug_logs(),
        )

        artifacts = f"{base}/tables/{dependent}/artifacts"

        def listed():
            response = session.get(artifacts, timeout=10)
            response.raise_for_status()
            catalog = response.json()
            assert catalog["table_name"] == dependent
            return {item["name"]: item["kind"] for item in catalog["artifacts"]}

        assert listed()["brief"] == "asset"
        last_pending = {}

        def current_dependencies(origin):
            response = session.get(
                f"{origin}/tables/{dependent}/documents/person/artifacts/brief/dependencies",
                params={"freshness": "require_current", "wait_timeout_ms": 5000},
                timeout=10,
            )
            if (
                response.status_code == 503
                and response.text.strip()
                == "dependency state temporarily unavailable; retry"
            ):
                last_pending[origin] = response.text
                return None
            if response.status_code == 409:
                last_pending[origin] = response.json()
                assert last_pending[origin]["error"] == "artifact_not_current"
                return None
            response.raise_for_status()
            return response.json()

        fingerprints = set()
        # A metadata gateway has no local shard. Its dependency controls
        # must reach the same range as the document even after a cold cut.
        for voter in [*survivors, cluster.metadata_public_urls[1]]:
            current = wait_until(
                lambda voter=voter: current_dependencies(voter), timeout_s=60
            )
            assert current is not None, (
                voter,
                last_pending.get(voter),
                cluster.debug_logs(),
            )
            assert current["current"] is True
            freshness = current["freshness"]
            assert freshness["state"] == "current"
            # Both generations were served. A voter that skipped the first
            # promotion must not pass by publishing Beta as its first version.
            assert freshness["version"] >= 2, (voter, freshness)
            fingerprint = freshness["input_fingerprint"]
            assert any(
                version["version"] == freshness["version"]
                and version["input_fingerprint"] == fingerprint
                for version in current["versions"]
            ), (voter, current)
            fingerprints.add(fingerprint)
            assert [
                (item["name"], item["tracking"]) for item in current["sources"]
            ] == [("orgs", "live")]
        assert len(fingerprints) == 1, fingerprints
        for origin in (base, cluster.metadata_public_urls[1]):
            impact = session.post(
                f"{origin}/tables/{source}/dependencies/impact",
                json={"key": "org", "limit": 50},
                timeout=30,
            )
            impact.raise_for_status()
            assert any(
                row.get("table") == dependent
                and row["key"] == "person"
                and row["artifact"] == "brief"
                for row in impact.json()["dependents"]
            ), (origin, impact.text)
        removed = session.delete(f"{artifacts}/brief/enrichment", timeout=30)
        removed.raise_for_status()
        assert wait_until(lambda: "brief" not in listed(), timeout_s=30)


def test_cross_table_context_sources_follow_source_changes(
    stateful_api, echo_generator
):
    suffix = uuid4().hex[:8]
    orgs = f"ctx_orgs_{suffix}"
    people = f"ctx_people_{suffix}"
    stateful_api.create_table(orgs, num_shards=NUM_SHARDS)
    stateful_api.create_table(people, num_shards=NUM_SHARDS)
    stateful_api.batch_write(
        orgs,
        inserts={
            "org:acme": {"org": "acme", "title": "Acme Alpha"},
            "org:globex": {"org": "globex", "title": "Globex One"},
        },
        sync_level="full_index",
    )

    registered = stateful_api.put(
        f"/tables/{people}/artifacts/brief/enrichment",
        _enrichment(
            echo_generator,
            {
                "peers": {
                    "query": {
                        "table": orgs,
                        "filter_query": {"field": "org", "term": {"$source": "/org"}},
                    },
                    "fields": ["title"],
                    "max_documents": 10,
                }
            },
        ),
    )
    # Registration reports each source's effective tracking.
    assert registered["context_sources"]["peers"] == {
        "kind": "query",
        "tracking": "live",
    }, registered
    stateful_api.batch_write(
        people,
        inserts={
            "person:1": {"org": "acme", "body": "person one"},
            "person:2": {"org": "globex", "body": "person two"},
        },
        sync_level="enrichments",
    )

    first = wait_until(
        _statement_containing(
            stateful_api, people, "person:1", "brief", "person one", "Acme Alpha"
        ),
        timeout_s=60,
        interval_s=0.25,
    )
    assert first is not None, _statement(stateful_api, people, "person:1", "brief")
    assert "Globex" not in first
    assert not echo_generator.errors, echo_generator.errors

    # A consumed field change on another table and Raft group rebuilds the
    # dependent through notice delivery, inbox apply and leader maintenance.
    stateful_api.batch_write(
        orgs,
        inserts={"org:acme": {"org": "acme", "title": "Acme Beta"}},
        sync_level="full_index",
    )
    updated = wait_until(
        _statement_containing(
            stateful_api,
            people,
            "person:1",
            "brief",
            "Acme Beta",
            absent=("Acme Alpha",),
        ),
        timeout_s=60,
        interval_s=0.25,
    )
    assert updated is not None, _statement(stateful_api, people, "person:1", "brief")

    # Dependency state over HTTP: the read barrier clears once every source
    # group delivered its notices and the dependent's state is current.
    deps_path = f"/tables/{people}/documents/person%3A1/artifacts/brief/dependencies"
    current = None
    for _ in range(40):
        response = stateful_api._request(
            "GET", f"{deps_path}?freshness=require_current&wait_timeout_ms=5000"
        )
        if _status(response) == 200:
            current = response.json()
            break
        assert _status(response) == 409, getattr(response, "text", response)
        assert response.json()["error"] == "artifact_not_current"
    assert current is not None
    assert current["current"] is True
    assert current["freshness"]["state"] == "current"
    assert current["versions"], current
    plain = stateful_api.get(deps_path)
    assert plain["freshness"]["state"] == "current"
    assert "current" not in plain
    assert plain["sources"] == [
        {
            "name": "peers",
            "kind": "query",
            "tracking": "live",
            "ranked": False,
            "traversal": False,
        }
    ], plain

    # Reverse lineage: the source row's dependents across tables.
    impact = stateful_api.post(
        f"/tables/{orgs}/dependencies/impact", {"key": "org:acme", "limit": 50}
    )
    assert impact["complete"] is True, impact
    assert not any(row["key"] == "person:2" for row in impact["dependents"]), impact
    # Both retained publications consumed this source key. Only the latest
    # publication should be marked current, even if the hint keys sort it last.
    versions = [
        row
        for row in impact["dependents"]
        if row.get("table") == people
        and row["key"] == "person:1"
        and row["artifact"] == "brief"
    ]
    retained = {entry["version"] for entry in plain["versions"]}
    assert len(retained) >= 2, plain
    assert {row["version"] for row in versions} == retained, impact
    assert len(versions) == len(retained)
    assert [row["version"] for row in versions if not row["historical"]] == [
        max(retained)
    ]

    # Transitive impact crosses tables: a third table reads the dependents'
    # generated briefs, so its digest is a (via) dependent of the org row.
    teams = f"ctx_teams_{suffix}"
    stateful_api.create_table(teams, num_shards=NUM_SHARDS)
    stateful_api.put(
        f"/tables/{teams}/artifacts/digest/enrichment",
        _enrichment(
            echo_generator,
            {
                "members": {
                    "query": {
                        "table": people,
                        "filter_query": {"field": "org", "term": {"$source": "/org"}},
                    },
                    "fields": ["_artifacts.brief"],
                    "max_documents": 10,
                }
            },
        ),
    )
    stateful_api.batch_write(
        teams,
        inserts={"team:acme": {"org": "acme", "body": "team acme"}},
        sync_level="enrichments",
    )
    assert (
        wait_until(
            _statement_containing(
                stateful_api, teams, "team:acme", "digest", "team acme"
            ),
            timeout_s=60,
            interval_s=0.25,
        )
        is not None
    ), _statement(stateful_api, teams, "team:acme", "digest")
    transitive = stateful_api.post(
        f"/tables/{orgs}/dependencies/impact",
        {"key": "org:acme", "traversal": "transitive", "max_depth": 4, "limit": 50},
    )
    downstream = [
        row
        for row in transitive["dependents"]
        if row["table"] == teams and row["key"] == "team:acme"
    ]
    assert transitive["complete"] is True, transitive
    for page in (impact, transitive):
        assert "evidence" not in page
        assert all("evidence_ref" not in row for row in page["dependents"])
    assert downstream, transitive
    assert len({r["version"] for r in downstream}) == len(downstream), downstream
    assert downstream[0]["via"][0] == {
        "table": people,
        "key": "person:1",
        "artifact": "brief",
    }, downstream
    shallow = stateful_api.post(
        f"/tables/{orgs}/dependencies/impact",
        {"key": "org:acme", "traversal": "transitive", "max_depth": 1},
    )
    assert shallow["complete"] is False, shallow
    assert all(row["table"] == people for row in shallow["dependents"]), shallow
    limited = stateful_api.post(
        f"/tables/{orgs}/dependencies/impact", {"key": "org:acme", "limit": 1}
    )
    assert limited["complete"] is False and len(limited["dependents"]) == 1, limited
    direct_only = stateful_api.post(
        f"/tables/{orgs}/dependencies/impact", {"key": "org:acme", "limit": 50}
    )
    assert not any(row["table"] == teams for row in direct_only["dependents"]), (
        direct_only
    )
    bad = stateful_api._request(
        "POST",
        f"/tables/{orgs}/dependencies/impact",
        {"key": "org:acme", "traversal": "sideways"},
    )
    assert _status(bad) == 400, getattr(bad, "text", bad)

    # Membership: a new matching row joins the dependent's context.
    stateful_api.batch_write(
        orgs,
        inserts={"org:acme-west": {"org": "acme", "title": "Acme West"}},
        sync_level="full_index",
    )
    joined = wait_until(
        _statement_containing(
            stateful_api, people, "person:1", "brief", "Acme Beta", "Acme West"
        ),
        timeout_s=60,
        interval_s=0.25,
    )
    assert joined is not None, _statement(stateful_api, people, "person:1", "brief")

    # Deletion leaves the matching set.
    stateful_api.batch_write(orgs, deletes=["org:acme-west"], sync_level="full_index")
    left = wait_until(
        _statement_containing(
            stateful_api,
            people,
            "person:1",
            "brief",
            "Acme Beta",
            absent=("Acme West",),
        ),
        timeout_s=60,
        interval_s=0.25,
    )
    assert left is not None, _statement(stateful_api, people, "person:1", "brief")

    # An unrelated row does not rebuild person:1; the related dependent does.
    acme_calls = echo_generator.calls_for("person one")
    assert acme_calls > 0
    stateful_api.batch_write(
        orgs,
        inserts={"org:globex": {"org": "globex", "title": "Globex Two"}},
        sync_level="full_index",
    )
    rebuilt = wait_until(
        _statement_containing(stateful_api, people, "person:2", "brief", "Globex Two"),
        timeout_s=60,
        interval_s=0.25,
    )
    assert rebuilt is not None, _statement(stateful_api, people, "person:2", "brief")
    time.sleep(2.0)
    assert echo_generator.calls_for("person one") == acme_calls
    assert not echo_generator.errors, echo_generator.errors


@pytest.mark.parametrize(
    "three_by_three_backup_cluster",
    [
        pytest.param({"backend": "raft"}, id="raft"),
        _quepaxa_backend(data_voters=4),
    ],
    indirect=True,
)
@pytest.mark.parametrize(
    "caller_timeout_ms", [2500, None], ids=["caller-deadline", "forwarding-deadline"]
)
def test_forwarded_enrichment_wait_reports_committed_pending(
    three_by_three_backup_cluster, echo_generator, monkeypatch, caller_timeout_ms
):
    cluster = three_by_three_backup_cluster
    table = f"forwarded_visibility_{uuid4().hex[:8]}"
    base = cluster.data_api_urls[0]
    with requests.Session() as client:
        _create_cluster_table_when_admitted(cluster, client, table, {"num_shards": 1})
        topology = wait_until(
            lambda: cluster.fully_replicated_topology(
                table, shard_count=1, replica_count=3
            ),
            timeout_s=90,
        )
        assert topology, cluster.debug_logs()
        _, groups = topology
        (group,) = groups
        enrichment = _enrichment(echo_generator, {})
        del enrichment["context_sources"]
        registered = client.put(
            f"{base}/tables/{table}/artifacts/brief/enrichment",
            json=enrichment,
            timeout=30,
        )
        assert registered.ok, registered.text
        _batch_cluster_docs_when_writable(
            cluster, client, table, inserts={"warm": {"body": "warm"}}
        )
        if cluster.backend == "quepaxa":
            snapshot = cluster.metadata_snapshot(0, request_timeout_s=5)
            proposing_nodes = {
                int(intent["record"]["local_node_id"])
                for intent in snapshot["placement_intents"]
                if int(intent["record"]["group_id"]) == group
            }
            assert len(proposing_nodes) == 3
        else:
            leader = cluster.wait_for_group_leader(group)
            proposing_nodes = {int(leader["leader_store_id"])}
        forwarder = next(
            index
            for index, node in enumerate(cluster.data_node_ids)
            if node not in proposing_nodes
        )
        forwarder_url = cluster.data_api_urls[forwarder]

        def visible(key, statement):
            observed = client.get(
                f"{forwarder_url}/tables/{table}/documents/{key}",
                params={"fields": "_artifacts.brief", "consistency": "read_index"},
                timeout=10,
            )
            if observed.status_code in (503, 504):
                return False
            observed.raise_for_status()
            value = observed.json().get("_artifacts", {}).get("brief", {}).get("value")
            if isinstance(value, str):
                value = json.loads(value)
            return isinstance(value, dict) and value.get("statement") == statement

        # A generator call precedes publication. Finish the warm-up through
        # this forwarder before blocking the next call and starting its clock.
        assert wait_until(lambda: visible("warm", "warm"), timeout_s=60), (
            cluster.debug_logs()
        )
        assert echo_generator.calls_for("warm")
        release = threading.Event()
        original_reply = echo_generator.reply

        def blocked_reply(body):
            assert release.wait(timeout=20), "test did not release the generator"
            return original_reply(body)

        monkeypatch.setattr(echo_generator, "reply", blocked_reply)
        try:
            response = client.post(
                f"{forwarder_url}/tables/{table}/batch",
                # With no shorter caller deadline the peer's own forwarding
                # timeout must still leave room for the applied receipt.
                headers=(
                    {"X-Antfly-Timeout-Ms": str(caller_timeout_ms)}
                    if caller_timeout_ms is not None
                    else {}
                ),
                json={
                    "inserts": {"pending": {"body": "blocked"}},
                    "sync_level": "enrichments",
                },
                timeout=10,
            )
            assert response.status_code == 202, (response.text, cluster.debug_logs())
            assert response.json()["status"] == "committed_pending"
        finally:
            release.set()
        row = client.get(f"{base}/tables/{table}/documents/pending", timeout=10)
        row.raise_for_status()
        assert row.json()["body"] == "blocked"

        # Visibility must converge without a second submission.
        assert wait_until(lambda: visible("pending", "blocked"), timeout_s=60), (
            cluster.debug_logs()
        )
        assert not echo_generator.errors, echo_generator.errors


def test_distributed_context_source_admission(stateful_api, echo_generator):
    suffix = uuid4().hex[:8]
    left = f"ctx_left_{suffix}"
    right = f"ctx_right_{suffix}"
    stateful_api.create_table(left, num_shards=NUM_SHARDS)
    stateful_api.create_table(right, num_shards=NUM_SHARDS)

    def peers(table: str, fields: list[str]) -> dict:
        return {
            "peers": {
                "query": {
                    "table": table,
                    "filter_query": {"field": "org", "term": {"$source": "/org"}},
                },
                "fields": fields,
                "max_documents": 10,
            }
        }

    # Unknown source tables are rejected at admission.
    response = stateful_api._request(
        "PUT",
        f"/tables/{left}/artifacts/brief/enrichment",
        _enrichment(echo_generator, peers(f"ctx_missing_{suffix}", ["title"])),
    )
    assert _status(response) == 400, getattr(response, "text", response)
    assert "context_source_table_not_found" in getattr(response, "text", ""), getattr(
        response, "text", response
    )

    # A downstream consumer of another table's generated output is admitted;
    # closing the loop back through generated inputs is a cycle.
    stateful_api.put(
        f"/tables/{left}/artifacts/brief/enrichment",
        _enrichment(echo_generator, peers(right, ["title", "_artifacts.parts"])),
    )
    stateful_api.put(
        f"/tables/{right}/artifacts/digest/enrichment",
        _enrichment(echo_generator, peers(left, ["_artifacts.brief"])),
    )
    response = stateful_api._request(
        "PUT",
        f"/tables/{left}/artifacts/brief/enrichment",
        _enrichment(echo_generator, peers(right, ["_artifacts.digest"])),
    )
    assert _status(response) == 400, getattr(response, "text", response)
    assert "context_source_cycle" in getattr(response, "text", ""), getattr(
        response, "text", response
    )

    # The derived stream would close parts -> digest -> brief -> parts.
    # A serializer that sends an explicit null must get the same rejection.
    for optional in ({}, {"context_sources": None}):
        response = stateful_api._request(
            "PUT",
            f"/tables/{right}/artifacts/parts/enrichment",
            {
                "kind": "chunk",
                "source_artifact_name": "digest",
                "field": "text",
                "chunk_size": 64,
                **optional,
            },
        )
        assert _status(response) == 400, getattr(response, "text", response)
        assert "context_source_cycle" in response.text, response.text

    # A ranking clause makes a query a snapshot; asserting live is refused
    # rather than silently downgraded, and the default reports the reason.
    ranked = {
        "related": {
            "query": {
                "table": right,
                "full_text_search": {"query": "acme"},
                "limit": 5,
            },
            "fields": ["title"],
        }
    }
    pinned = {name: dict(spec, tracking="live") for name, spec in ranked.items()}
    response = stateful_api._request(
        "PUT",
        f"/tables/{left}/artifacts/related/enrichment",
        _enrichment(echo_generator, pinned),
    )
    assert _status(response) == 400, getattr(response, "text", response)
    assert "context_source_requires_snapshot" in getattr(response, "text", ""), getattr(
        response, "text", response
    )
    registered = stateful_api.put(
        f"/tables/{left}/artifacts/related/enrichment",
        _enrichment(echo_generator, ranked),
    )
    assert registered["context_sources"]["related"] == {
        "kind": "query",
        "tracking": "snapshot",
        "reason": "full_text_search",
    }, registered

    # Graph traversal is a query: one plain bounded traverse (here with a
    # filter on the reached rows) is live; an edge filter makes it a snapshot.
    def traversal(extra: dict) -> dict:
        return {
            "cited": {
                "query": {
                    "table": right,
                    "graph_queries": {
                        "refs": {
                            "index": "refs",
                            "traverse": {
                                "edge_types": ["cites"],
                                "max_depth": 2,
                                **extra,
                            },
                        }
                    },
                    "filter_query": {"field": "status", "term": "published"},
                },
                "fields": ["title"],
            }
        }

    registered = stateful_api.put(
        f"/tables/{left}/artifacts/cited/enrichment",
        _enrichment(echo_generator, traversal({})),
    )
    assert registered["context_sources"]["cited"] == {
        "kind": "query",
        "tracking": "live",
    }, registered
    # The query engine runs a filtered walk as a snapshot whose members are
    # its graph results; a top-level filter does not scope those, so it is
    # refused rather than silently ignored.
    filtered_walk = traversal({"edge_filter": {"types": ["cites"]}})
    response = stateful_api._request(
        "PUT",
        f"/tables/{left}/artifacts/cited/enrichment",
        _enrichment(echo_generator, filtered_walk),
    )
    assert _status(response) == 400, getattr(response, "text", response)
    del filtered_walk["cited"]["query"]["filter_query"]
    registered = stateful_api.put(
        f"/tables/{left}/artifacts/cited/enrichment",
        _enrichment(echo_generator, filtered_walk),
    )
    assert registered["context_sources"]["cited"] == {
        "kind": "query",
        "tracking": "snapshot",
        "reason": "graph_queries",
    }, registered


@pytest.mark.parametrize("num_shards", [1, NUM_SHARDS])
def test_cypher_writes_rebuild_and_cypher_sources_resolve(
    stateful_api, echo_generator, num_shards
):
    """Graph statements are both writers and readers of context.

    A Cypher `SET` on a row a live traversal reached, and a relationship
    `CREATE` on a node it walks from, rebuild the dependent through the same
    notices as document writes. A `cypher` query source runs a read-only
    statement as its declarer; its members are the source table's nodes the
    statement returns.
    """
    suffix = uuid4().hex[:8]
    docs = f"ctx_docs_{suffix}"
    notes = f"ctx_notes_{suffix}"
    graph = f"ctx_graph_{suffix}"
    stateful_api.create_table(docs, num_shards=num_shards)
    stateful_api.create_table(notes, num_shards=num_shards)
    stateful_api.post(
        f"/tables/{docs}/indexes/links",
        {"type": "graph", "edge_types": [{"name": "cites"}]},
    )
    stateful_api.batch_write(
        docs,
        inserts={
            key: {"id": key, "title": title}
            for key, title in (("a", "Alpha"), ("b", "Bravo"), ("c", "Charlie"))
        },
        sync_level="full_index",
    )
    stateful_api.post(
        f"/graphs/{graph}",
        {
            "labels": [{"name": "Document", "table": docs}],
            "relationships": [
                {
                    "name": "CITES",
                    "index": "links",
                    "source_label": "Document",
                    "target_label": "Document",
                    "stored_type": "cites",
                }
            ],
        },
    )

    def cypher(statement: str) -> dict:
        def run():
            response = stateful_api._request(
                "POST", f"/graphs/{graph}/query", {"query": statement}
            )
            if response.status_code in (409, 503):
                return None
            assert response.status_code == 200, response.text
            return response.json()

        result = wait_until(run, timeout_s=30, interval_s=0.2)
        assert result is not None, statement
        # A successful HTTP response may still carry an unknown transaction
        # outcome. Check the write before waiting for a dependent rebuild.
        assert result["complete"] is True, (result, stateful_api.debug_logs())
        assert result["commit"]["status"] in (
            "committed",
            "committed_pending",
            "committed_repair_required",
        ), result
        return result

    cypher(
        "MATCH (a:Document {id:'a'}), (b:Document {id:'b'}) CREATE (a)-[:CITES]->(b)"
    )

    traversal = {
        "cited": {
            "query": {
                "table": docs,
                "graph_queries": {
                    "w": {
                        "index": "links",
                        "traverse": {
                            "start": {"keys": [{"$source": "/doc"}]},
                            "edge_types": ["cites"],
                            "max_depth": 1,
                        },
                    }
                },
            },
            "fields": ["title"],
            "max_documents": 10,
        }
    }
    registered = stateful_api.put(
        f"/tables/{notes}/artifacts/brief/enrichment",
        _enrichment(echo_generator, traversal),
    )
    assert registered["context_sources"]["cited"]["tracking"] == "live", registered

    neighbors = {
        "neighbors": {
            "query": {
                "table": docs,
                "cypher": {
                    "graph": graph,
                    "query": "MATCH (:Document {id: $id})-[:CITES]->(n:Document) RETURN n",
                    "parameters": {"id": {"$source": "/doc"}},
                },
            },
            "fields": ["title"],
        }
    }
    # Context statements only read.
    writing = {
        "neighbors": {
            **neighbors["neighbors"],
            "query": {
                "table": docs,
                "cypher": {
                    "graph": graph,
                    "query": "MATCH (n:Document) SET n.title = 'x' RETURN n",
                },
            },
        }
    }
    response = stateful_api._request(
        "PUT",
        f"/tables/{notes}/artifacts/neighbors/enrichment",
        _enrichment(echo_generator, writing),
    )
    assert _status(response) == 400, getattr(response, "text", response)
    registered = stateful_api.put(
        f"/tables/{notes}/artifacts/neighbors/enrichment",
        _enrichment(echo_generator, neighbors),
    )
    assert registered["context_sources"]["neighbors"] == {
        "kind": "query",
        "tracking": "snapshot",
        "reason": "cypher",
    }, registered

    stateful_api.batch_write(
        notes,
        inserts={"note:1": {"doc": "a", "body": "note one"}},
        sync_level="enrichments",
    )
    first = wait_until(
        _statement_containing(
            stateful_api, notes, "note:1", "brief", "note one", "Bravo"
        ),
        timeout_s=60,
        interval_s=0.25,
    )
    assert first is not None, _statement(stateful_api, notes, "note:1", "brief")
    assert "Charlie" not in first
    via_cypher = wait_until(
        _statement_containing(
            stateful_api, notes, "note:1", "neighbors", "note one", "Bravo"
        ),
        timeout_s=60,
        interval_s=0.25,
    )
    assert via_cypher is not None, _statement(
        stateful_api, notes, "note:1", "neighbors"
    )
    assert "Alpha" not in via_cypher and "Charlie" not in via_cypher, via_cypher

    # A Cypher SET on a reached row rebuilds the dependent.
    cypher("MATCH (n:Document {id:'b'}) SET n.title = 'Bravo Two' RETURN n")
    renamed = wait_until(
        _statement_containing(stateful_api, notes, "note:1", "brief", "Bravo Two"),
        timeout_s=60,
        interval_s=0.25,
    )
    assert renamed is not None, _statement(stateful_api, notes, "note:1", "brief")

    # A relationship created on the walked node changes its adjacency.
    cypher(
        "MATCH (a:Document {id:'a'}), (c:Document {id:'c'}) CREATE (a)-[:CITES]->(c)"
    )
    widened = wait_until(
        _statement_containing(
            stateful_api, notes, "note:1", "brief", "Bravo Two", "Charlie"
        ),
        timeout_s=60,
        interval_s=0.25,
    )
    assert widened is not None, _statement(stateful_api, notes, "note:1", "brief")
    assert not echo_generator.errors, echo_generator.errors


def test_sql_sources_resolve_members_from_the_id_column(stateful_api, echo_generator):
    """A `sql` query source runs a read-only SELECT as its declarer; its
    members are the source table's rows its `_id` column names."""
    suffix = uuid4().hex[:8]
    orgs = f"ctx_sql_orgs_{suffix}"
    people = f"ctx_sql_people_{suffix}"

    def insert_org(key: str, org: str, title: str) -> None:
        body = {
            "statement": f"INSERT INTO {orgs} (_id, org, title) VALUES ($1, $2, $3)",
            "parameters": [key, org, title],
        }

        def insert():
            response = stateful_api._request("POST", "/sql", body)
            # A freshly created Raft group may still be electing its leader.
            # Retry only a busy statement that returned to idle without applying.
            if response.status_code == 503:
                error = response.json()
                if (
                    error.get("code") == "55P03"
                    and error.get("retryable") is True
                    and error.get("transaction_status") == "idle"
                ):
                    return False
            assert response.ok, response.text
            return True

        assert wait_until(insert, timeout_s=20, interval_s=0.2), key

    stateful_api.post(
        "/sql", {"statement": f"CREATE TABLE {orgs} (org TEXT, title TEXT)"}
    )
    insert_org("org:1", "acme", "Acme Alpha")
    insert_org("org:2", "acme", "Acme Beta")
    insert_org("org:3", "globex", "Globex One")
    stateful_api.create_table(people, num_shards=NUM_SHARDS)

    peers = {
        "peers": {
            "query": {
                "table": orgs,
                "sql": {
                    "statement": f"SELECT _id FROM {orgs} WHERE org = $1 ORDER BY _id DESC",
                    "parameters": [{"$source": "/org"}],
                },
                "limit": 10,
            },
            "fields": ["title"],
        }
    }
    # Context statements only read.
    writing = {
        "peers": {
            **peers["peers"],
            "query": {"table": orgs, "sql": {"statement": f"DELETE FROM {orgs}"}},
        }
    }
    response = stateful_api._request(
        "PUT",
        f"/tables/{people}/artifacts/peers/enrichment",
        _enrichment(echo_generator, writing),
    )
    assert _status(response) == 400, getattr(response, "text", response)
    registered = stateful_api.put(
        f"/tables/{people}/artifacts/peers/enrichment",
        _enrichment(echo_generator, peers),
    )
    assert registered["context_sources"]["peers"] == {
        "kind": "query",
        "tracking": "snapshot",
        "reason": "sql",
    }, registered

    stateful_api.batch_write(
        people,
        inserts={"person:1": {"org": "acme", "body": "person one"}},
        sync_level="enrichments",
    )
    statement = wait_until(
        _statement_containing(
            stateful_api,
            people,
            "person:1",
            "peers",
            "person one",
            "Acme Alpha",
            "Acme Beta",
        ),
        timeout_s=60,
        interval_s=0.25,
    )
    assert statement is not None, _statement(stateful_api, people, "person:1", "peers")
    assert "Globex" not in statement, statement
    # Result order is member order.
    assert statement.index("Acme Beta") < statement.index("Acme Alpha"), statement
    assert not echo_generator.errors, echo_generator.errors
