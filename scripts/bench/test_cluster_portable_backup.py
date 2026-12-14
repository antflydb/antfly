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

from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

from cluster_portable_backup import seed_identified_batch


def response(status, body):
    result = requests.Response()
    result.status_code = status
    result._content = body.encode()
    return result


@pytest.fixture
def cluster():
    return SimpleNamespace(
        assert_processes_alive=lambda: None,
        data_api_urls=["http://first-fixture", "http://second-fixture"],
    )


@pytest.mark.parametrize(
    "interrupted",
    [
        requests.ConnectionError("response lost"),
        response(503, "DeadlineExceeded"),
        response(409, "write outcome unknown"),
        response(500, '{"error":"Timeout","message":"batch failed"}'),
        response(500, '{"error":"DeadlineExceeded","message":"batch failed"}'),
    ],
)
def test_identified_seed_retries_keep_the_identity_and_body(
    cluster, monkeypatch, interrupted
):
    monkeypatch.setattr("cluster_portable_backup.time.sleep", lambda _: None)
    committed = response(201, '{"status":"committed","inserted":2}')
    session = SimpleNamespace(post=Mock(side_effect=[interrupted, committed]))
    documents = {"a": {"value": 1}, "b": {"value": 2}}

    assert seed_identified_batch(cluster, session, "source", 17, 32, documents) == 1
    assert session.post.call_count == 2
    for coordinator, call in zip(
        cluster.data_api_urls, session.post.call_args_list, strict=True
    ):
        assert call.args == (f"{coordinator}/tables/source/batch",)
        assert call.kwargs["headers"] == {
            "Idempotency-Key": "17:portable-benchmark-seed-32"
        }
        assert call.kwargs["json"] == {"sync_level": "write", "inserts": documents}


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        (
            response(409, "Idempotency-Key was already used for a different batch"),
            "already used for a different batch",
        ),
        (
            response(500, '{"error":"InternalFailure","message":"batch failed"}'),
            "InternalFailure",
        ),
    ],
)
def test_identified_seed_surfaces_permanent_failures(cluster, failure, message):
    session = SimpleNamespace(post=Mock(return_value=failure))
    with pytest.raises(RuntimeError, match=message):
        seed_identified_batch(cluster, session, "source", 17, 32, {"a": {"value": 1}})
    assert session.post.call_count == 1
