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

"""Keep one listener-local row grant across a split, revoke it and rejoin cold."""

import os
from urllib.parse import quote

import pytest
import requests
from conftest import AUTH_BOOTSTRAP_PASSWORD
from e2e_scheduler import e2e_resource
from test_auth import AuthApi
from test_context_sources_auth import _as, _create_user
from test_encrypted_merge_access import _check_ranking
from test_encrypted_mixed_split import _owned, _run_mixed_split
from test_index_lifecycle import _leann_vector

_READER = "split_reader"
_ALL = (0, 1, 2)


def _read(url, table, generated, rows, terms, tier):
    # Use identical unfiltered searches for every grant. Each query scores
    # both ranges. Include retired sparse terms in the cold majority probe.
    def visible(sources):
        return [
            key for key, row in sources.items() if tier is None or row["tier"] == tier
        ]

    sources = visible(generated)
    authored = visible(rows)
    assert len(sources) == len(authored) == (2 if tier is None else 1)
    base = f"{url}/tables/{table}"
    with requests.Session() as reader:
        reader.auth = (_READER, _READER)
        for key, doc in generated.items():
            point = reader.get(
                f"{base}/documents/{quote(key, safe='')}",
                timeout=30,
                allow_redirects=False,
            )
            if key in sources:
                assert point.status_code == 200
                assert point.json()["content"] == doc["content"]
            else:
                assert point.status_code == 404
                assert doc["content"].encode() not in point.content

        for index, vector, expected in (
            ("generated", [1.0, 1.0, 0.0], sources),
            ("profiles", _leann_vector(7), authored),
            ("terms", {"indices": terms, "values": [1.0] * len(terms)}, authored),
        ):
            response = reader.post(
                f"{base}/query",
                json={"embeddings": {index: vector}, "indexes": [index], "limit": 4},
                timeout=30,
                allow_redirects=False,
            )
            assert response.status_code == 200
            (result,) = response.json()["responses"]
            _check_ranking(result, expected)
            for doc in (*generated.values(), *rows.values()):
                if tier is not None and doc["tier"] != tier:
                    assert doc["tier"].encode() not in response.content
                    assert (
                        doc.get("content", doc.get("body")).encode()
                        not in response.content
                    )


@e2e_resource("antfly_process")
@pytest.mark.skipif(
    os.environ.get("ANTFLY_E2E_QUEPAXA") != "1",
    reason="set ANTFLY_E2E_QUEPAXA=1 to run QuePaxa qualification",
)
def test_encrypted_split_row_grants(
    request, monkeypatch, encrypted_owner_workspace, rate_limited_openai_embedder
):
    stages = []

    def observe(cluster, table, voters, ranges, generated, rows, probes):
        left, right = sorted(generated)
        if not stages:
            assert len(ranges) == 1
        else:
            parent, child = ranges.values()
            assert _owned(generated, parent) == {left}
            assert _owned(generated, child) == {right}
        terms = sorted({v["indices"][0] for n, v, _ in probes if n == "terms"})
        allowed = generated[left if stages else right]["tier"]
        if len(stages) < 2:
            assert voters == _ALL
            # Grants are local to each listener. Warm both ranges on the
            # parent, narrow to the future child, then prove the same
            # reader sees only transferred rows after the split. Switch to
            # the left range before interrupting the right-hand journal.
            for url in cluster.data_api_urls:
                api = AuthApi(url, cluster)
                with api.s:
                    _as(api, "admin", AUTH_BOOTSTRAP_PASSWORD)
                    if not stages:
                        _create_user(api, _READER, [(table, "read")])
                    previous = generated[right]["tier"] if stages else None
                    _read(url, table, generated, rows, terms, previous)
                    predicate = {"term": {"tier": allowed}}
                    stored = api.put(
                        f"/auth/v1/users/{_READER}/row-filters/{table}", predicate
                    )
                    assert stored["filter"] == predicate
        # A restarted listener must enforce the grant it persisted, including
        # on the replacement row it did not see until rejoining.
        for voter in voters:
            _read(cluster.data_api_urls[voter], table, generated, rows, terms, allowed)
        stages.append(voters)

    _run_mixed_split(
        request,
        monkeypatch,
        encrypted_owner_workspace,
        rate_limited_openai_embedder,
        backend="quepaxa",
        rejoin=True,
        row_access=observe,
    )
    assert stages[:4] == [_ALL, _ALL, (0, 1), (1, 2)]
    assert stages[4:] and all(voters == _ALL for voters in stages[4:])


@pytest.mark.parametrize(
    "case", ["exact", "point", "body", "generated", "profiles", "terms"]
)
def test_split_grant_evidence(monkeypatch, case):
    from unittest.mock import MagicMock

    generated = {
        "1:a": {"tier": "left", "content": "allowed"},
        "y:b": {"tier": "right", "content": "revoked"},
    }
    rows = {
        "0:c": {"tier": "left", "body": "visible"},
        "z:d": {"tier": "right", "body": "replacement"},
    }
    session = MagicMock()
    session.__enter__.return_value = session
    monkeypatch.setattr(requests, "Session", lambda: session)
    point = MagicMock(status_code=200)
    point.json.return_value = generated["1:a"]
    hidden = MagicMock(status_code=200 if case == "point" else 404, content=b"")
    session.get.side_effect = [point, hidden]

    def query(url, *, json, **kwargs):
        (index,) = json["indexes"]
        assert "filter_query" not in json
        expected, denied = generated if index == "generated" else rows
        hits = [{"_id": expected}]
        if case == index:
            hits.append({"_id": denied})
        result = MagicMock(
            status_code=200, content=b"revoked" if case == "body" else b""
        )
        result.json.return_value = {"responses": [{"hits": {"hits": hits}}]}
        return result

    session.post.side_effect = query

    def check():
        _read(
            "http://fixture/db/v1", "table", generated, rows, [701, 1301, 3101], "left"
        )

    if case == "exact":
        check()
        assert session.auth == (_READER, _READER)
        assert session.post.call_count == 3 and session.get.call_count == 2
    else:
        with pytest.raises(AssertionError):
            check()
