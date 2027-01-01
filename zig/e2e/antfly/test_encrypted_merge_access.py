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

"""Check listener-local row grants through a certified mixed merge and cold rejoin."""

import json
import os
from urllib.parse import quote

import pytest
import requests
from conftest import AUTH_BOOTSTRAP_PASSWORD
from e2e_scheduler import e2e_resource
from test_auth import AuthApi
from test_context_sources_auth import _as, _create_user
from test_encrypted_mixed_merge import _run_mixed_merge
from test_hourly_statement import query_failure_diagnostics
from test_index_lifecycle import _leann_vector

_DONOR = "0:small"
_RECEIVER = "8:base"
_READER = "merge_reader"


def _check_ranking(result, expected):
    assert not result.get("error")
    ids = [hit["_id"] for hit in result["hits"]["hits"]]
    assert sorted(ids) == sorted(expected)


def _ranking_failure_code(body):
    """Only report known API classifications. Error bodies may contain row data."""
    if len(body) > 2048:
        return "unclassified"
    if body.strip() == b"query failed":
        return "query_failed"
    try:
        payload = json.loads(body)
    except (ValueError, RecursionError):
        return "unclassified"
    if not isinstance(payload, dict):
        return "unclassified"
    code = payload.get("code", payload.get("error"))
    if code in (
        "table_storage_unreadable",
        "query_timeout",
        "distributed_query_unavailable",
        "storage_read_temporarily_unavailable",
        "index_rebuilding",
        "retained_query_snapshot_unavailable",
        "unsupported_query_request",
        "forbidden",
    ):
        return code
    return "unclassified"


def _check_reader(api, table, documents, allowed, *, listener_log=None):
    # The same query scores all three source documents, including the
    # transferred donor as its strongest candidate. No caller-side filter.
    expected = [_DONOR, _RECEIVER, "z:untouched"] if not allowed else [allowed]
    with requests.Session() as reader:
        reader.auth = (_READER, _READER)
        base = f"{api}/tables/{table}"

        @query_failure_diagnostics(listener_log, table)
        def rank(index, vector, visible):
            response = reader.post(
                f"{base}/query",
                json={
                    "embeddings": {index: vector},
                    "indexes": [index],
                    "limit": 4,
                },
                timeout=30,
                allow_redirects=False,
            )
            if response.status_code != 200:
                grant = "filtered" if allowed else "unrestricted"
                raise AssertionError(
                    f"{index} ranking ({grant}) HTTP {response.status_code} "
                    f"code={_ranking_failure_code(response.content)}"
                )
            (result,) = response.json()["responses"]
            _check_ranking(result, visible)
            return response.content

        content = rank("generated", [1.0, 0.5, 0.25], expected)
        if allowed:
            # The admin check just ranked each profile, including the
            # replacement. None of those authored rows has an allowed tier.
            rank("profiles", _leann_vector(7), [])
        for key in (_DONOR, _RECEIVER):
            point = reader.get(
                f"{base}/documents/{quote(key, safe='')}",
                timeout=30,
                allow_redirects=False,
            )
            if key in expected:
                assert point.status_code == 200
                assert point.json()["content"] == documents[key]["content"]
            else:
                assert point.status_code == 404
                marker = documents[key]["content"].encode()
                assert marker not in point.content and marker not in content


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
def test_encrypted_guarded_merge_row_grants(
    monkeypatch, protected_index_cluster, rate_limited_openai_embedder
):
    stages = []

    def observe(cluster, table, documents, voters):
        # QuePaxa authorizes at each ingress. Install the same grant on
        # every listener while all are online. Never re-enroll after restart.
        if len(stages) < 2:
            assert voters == (0, 1, 2)
            for voter, url in enumerate(cluster.data_api_urls):
                api = AuthApi(url, cluster)
                with api.s:
                    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
                    if not stages:
                        _create_user(api, _READER, [(table, "read")])
                    # Warm the unrestricted grant before cutover. After
                    # cutover prove the donor is still the only visible row,
                    # then withdraw it before interrupting voter 6.
                    _check_reader(
                        url,
                        table,
                        documents,
                        _DONOR if stages else None,
                        listener_log=cluster.data_log_paths[voter],
                    )
                    allowed = _RECEIVER if stages else _DONOR
                    predicate = {"term": {"tier": documents[allowed]["tier"]}}
                    stored = api.put(
                        f"/auth/v1/users/{_READER}/row-filters/{table}", predicate
                    )
                    assert stored["filter"] == predicate
        for voter in voters:
            _check_reader(
                cluster.data_api_urls[voter],
                table,
                documents,
                _RECEIVER if stages else _DONOR,
                listener_log=cluster.data_log_paths[voter],
            )
        stages.append(voters)

    _run_mixed_merge(
        monkeypatch,
        protected_index_cluster,
        rate_limited_openai_embedder,
        "quepaxa-atomic",
        row_access=observe,
    )
    assert stages[:2] == [(0, 1, 2)] * 2
    assert (0, 1) in stages and (1, 2) in stages
    assert stages[-1] == (0, 1, 2)


@pytest.mark.parametrize(
    "case",
    [
        "exact",
        "unrestricted",
        "empty",
        "duplicate",
        "extra",
        "stale",
        "point",
        "body",
        "profile",
    ],
)
def test_merge_grant_evidence(monkeypatch, case):
    from unittest.mock import MagicMock

    docs = {_DONOR: {"content": "hidden donor"}, _RECEIVER: {"content": "visible"}}
    ids = {
        "unrestricted": [_DONOR, _RECEIVER, "z:untouched"],
        "empty": [],
        "duplicate": [_RECEIVER, _RECEIVER],
        "extra": [_DONOR, _RECEIVER],
        "stale": [_DONOR],
    }.get(case, [_RECEIVER])
    session = MagicMock()
    session.__enter__.return_value = session
    monkeypatch.setattr(requests, "Session", lambda: session)
    ranking = MagicMock()
    ranking.status_code = 200
    ranking.json.return_value = {
        "responses": [{"hits": {"hits": [{"_id": key} for key in ids]}}]
    }
    ranking.content = b"hidden donor" if case == "body" else b"visible"
    profiles = MagicMock(status_code=200, content=b"")
    profiles.json.return_value = {
        "responses": [
            {"hits": {"hits": [{"_id": "private"}] if case == "profile" else []}}
        ]
    }
    session.post.side_effect = [ranking, profiles]
    hidden = MagicMock(
        status_code=200 if case in ("point", "unrestricted") else 404, content=b""
    )
    hidden.json.return_value = docs[_DONOR]
    visible = MagicMock(status_code=200)
    visible.json.return_value = docs[_RECEIVER]
    session.get.side_effect = [hidden, visible]

    def check():
        allowed = None if case == "unrestricted" else _RECEIVER
        _check_reader("http://fixture/db/v1", "table", docs, allowed)

    if case in ("exact", "unrestricted"):
        check()
        assert session.auth == (_READER, _READER)
        assert session.get.call_count == 2
        assert session.post.call_count == (1 if case == "unrestricted" else 2)
        for call in session.post.call_args_list:
            assert "filter_query" not in call.kwargs["json"]
    else:
        with pytest.raises(AssertionError):
            check()


@pytest.mark.parametrize(
    ("body", "code"),
    [
        (b"query failed", "query_failed"),
        (
            b'{"code":"table_storage_unreadable","message":"private"}',
            "table_storage_unreadable",
        ),
        (b'{"error":"forbidden","message":"private"}', "forbidden"),
        (b'{"code":"private"}', "unclassified"),
        (b"private", "unclassified"),
        (b'{"code":"query_timeout"}' + b" " * 2048, "unclassified"),
    ],
)
def test_merge_ranking_failure_is_bounded(monkeypatch, body, code):
    from unittest.mock import MagicMock

    session = MagicMock()
    session.__enter__.return_value = session
    session.post.return_value = MagicMock(status_code=500, content=body)
    monkeypatch.setattr(requests, "Session", lambda: session)
    with pytest.raises(AssertionError) as failure:
        _check_reader("http://fixture/db/v1", "table", {}, None)
    assert (
        str(failure.value) == f"generated ranking (unrestricted) HTTP 500 code={code}"
    )
    assert session.post.call_count == 1
    session.get.assert_not_called()
