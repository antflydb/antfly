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

"""Catalog writes retain at-most-once behavior across authority loss."""

import json

import catalog_mutations as mutations
import pytest
import requests


def response(status, body=None, headers=None):
    result = requests.Response()
    result.status_code = status
    result._content = json.dumps(body or {}).encode()
    result.headers.update(headers or {})
    return result


def harness(monkeypatch, reads, writes):
    clock = [0.0]
    monkeypatch.setattr(mutations.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        mutations.time,
        "sleep",
        lambda seconds: clock.__setitem__(0, clock[0] + seconds),
    )
    events = []

    class Session:
        def get(self, url, **kwargs):
            events.append("GET")
            value = reads.pop(0) if reads else response(404)
            if isinstance(value, Exception):
                raise value
            return value

        def request(self, method, url, **kwargs):
            events.append(method)
            value = writes.pop(0)
            if isinstance(value, Exception):
                raise value
            return value

    return Session(), events


def run(session, method="POST"):
    def verify(value):
        assert value == {"name": "owned", "database_id": 7}

    mutations.mutate_owned_resource(
        session,
        "http://cluster/databases/owned",
        method=method,
        verify=verify,
        assert_alive=lambda: None,
        timeout_s=3,
    )


@pytest.mark.parametrize(
    "write",
    [
        response(503, headers={"X-Antfly-Raft-Mutation-Outcome": "unknown-v1"}),
        response(409, headers={"X-Antfly-Raft-Mutation-Outcome": "unknown-v1"}),
        requests.Timeout("reply lost"),
    ],
)
def test_uncertain_create_only_observes_and_checks_owned_resource(monkeypatch, write):
    session, events = harness(
        monkeypatch,
        [
            response(404),
            response(404),
            response(503),
            response(200, {"name": "owned", "database_id": 7}),
        ],
        [write],
    )
    run(session)
    assert events == ["GET", "POST", "GET", "GET", "GET"]


def test_alias_swap_retains_identity_when_catalog_supersedes_it(monkeypatch):
    from collections import Counter
    from unittest.mock import Mock

    from index_alias_qualification import swap

    harness(monkeypatch, [], [])
    session = Mock()
    session.put.side_effect = [
        response(503, headers={"X-Antfly-Raft-Mutation-Outcome": "not-applied-v1"}),
        response(409, {"error": "IndexAliasTargetNotReady"}),
        response(200, {"index": "new"}),
    ]
    admission = Counter()
    swap(session, "http://cluster", "docs", "new", "publish", "old", admission)
    assert admission == {"MetadataMutationNotApplied": 1, "IndexAliasTargetNotReady": 1}
    assert session.put.call_count == 3
    for call in session.put.call_args_list:
        assert call.kwargs["json"] == {
            "index": "new",
            "expected_index": "old",
            "idempotency_key": "publish",
            "require": "queryable",
        }
    assert mutations.time.monotonic() == 1.05


@pytest.mark.parametrize(
    "rejection",
    [
        response(503, {"error": "MetadataMutationNotApplied"}),
        response(503, headers={"X-Antfly-Raft-Mutation-Outcome": "unknown-v1"}),
        response(
            409,
            {"error": "TableGenerationChanged"},
            {"X-Antfly-Raft-Mutation-Outcome": "unknown-v1"},
        ),
        response(500, headers={"X-Antfly-Raft-Mutation-Outcome": "not-applied-v1"}),
        requests.Timeout("reply lost"),
    ],
)
def test_alias_swap_requires_definite_nonapplication(rejection):
    from unittest.mock import Mock

    from index_alias_qualification import swap

    session = Mock()
    session.put.side_effect = [rejection, response(200, {"index": "new"})]
    with pytest.raises((AssertionError, requests.Timeout)):
        swap(session, "http://cluster", "docs", "new", "publish")
    session.put.assert_called_once()


def test_proven_non_admission_permits_replay(monkeypatch):
    session, events = harness(
        monkeypatch,
        [response(404), response(200, {"name": "owned", "database_id": 7})],
        [
            response(
                503,
                headers={
                    "X-Antfly-Metadata-Mutation-Not-Admitted": "true",
                    "X-Antfly-Raft-Mutation-Outcome": "not-proposed-v1",
                },
            ),
            response(201),
        ],
    )
    run(session)
    assert events == ["GET", "POST", "POST", "GET"]


def test_superseded_delete_can_retry_with_explicit_nonapplication(monkeypatch):
    session, events = harness(
        monkeypatch,
        [response(200, {"name": "owned", "database_id": 7}), response(404)],
        [
            response(503, headers={"X-Antfly-Raft-Mutation-Outcome": "not-applied-v1"}),
            response(201),
        ],
    )
    run(session, "DELETE")
    assert events == ["GET", "DELETE", "DELETE", "GET"]


def test_unknown_outcome_overrides_non_admission_header(monkeypatch):
    session, events = harness(
        monkeypatch,
        [response(404), response(200, {"name": "owned", "database_id": 7})],
        [
            response(
                503,
                headers={
                    "X-Antfly-Metadata-Mutation-Not-Admitted": "true",
                    "X-Antfly-Raft-Mutation-Outcome": "unknown-v1",
                },
            )
        ],
    )
    run(session)
    assert events.count("POST") == 1


def test_unmarked_availability_failure_is_not_replayed(monkeypatch):
    session, events = harness(monkeypatch, [response(404)], [response(503)])
    with pytest.raises(AssertionError, match="catalog mutation rejected"):
        run(session)
    assert events == ["GET", "POST"]


def test_uncertain_absence_never_authorizes_another_create(monkeypatch):
    session, events = harness(
        monkeypatch, [response(404)], [requests.Timeout("lost reply")]
    )
    with pytest.raises(AssertionError, match="deadline exceeded.*submission.*Timeout"):
        run(session)
    assert events.count("POST") == 1


def test_preexisting_resource_is_not_borrowed_as_our_creation(monkeypatch):
    session, events = harness(
        monkeypatch, [response(200, {"name": "owned", "database_id": 7})], []
    )
    with pytest.raises(AssertionError, match="initial catalog state"):
        run(session)
    assert events == ["GET"]


def test_unknown_delete_observes_absence_without_replay(monkeypatch):
    session, events = harness(
        monkeypatch,
        [
            response(200, {"name": "owned", "database_id": 7}),
            response(200, {"name": "owned", "database_id": 7}),
            response(404),
        ],
        [response(409, headers={"X-Antfly-Raft-Mutation-Outcome": "unknown-v1"})],
    )
    run(session, "DELETE")
    assert events == ["GET", "DELETE", "GET", "GET"]


def test_observed_definition_mismatch_fails(monkeypatch):
    session, _ = harness(
        monkeypatch,
        [response(404), response(200, {"name": "wrong", "database_id": 7})],
        [response(201)],
    )
    with pytest.raises(AssertionError):
        run(session)


def test_create_table_retries_only_proven_refusals(monkeypatch):
    rejected = response(503, headers={mutations._NOT_ADMITTED: "true"})
    for terminal in (
        response(202),
        response(503),
        response(
            503,
            headers={mutations._NOT_ADMITTED: "true", mutations._OUTCOME: "unknown-v1"},
        ),
    ):
        session, events = harness(monkeypatch, [], [rejected, terminal])
        assert mutations.create_catalog_table(session, "/tables/t", {}) is terminal
        assert events == ["POST", "POST"]
    session, events = harness(monkeypatch, [], [rejected])
    assert mutations.create_catalog_table(session, "/tables/t", {}, 1) is rejected
    assert events == ["POST"]
    session, events = harness(monkeypatch, [], [requests.Timeout()])
    with pytest.raises(requests.Timeout):
        mutations.create_catalog_table(session, "/tables/t", {})
    assert events == ["POST"]
