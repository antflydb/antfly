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

"""Model replacement against the replicated publication owner."""

import pytest
from helpers import wait_until
from test_artifacts import (
    _document_artifact_path,
    _rotation_generator,
    _rotation_reader,
    _table_artifact_path,
)
from test_backup_restore import _seed_cluster_docs_when_writable
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture

three_by_three_backup_cluster = _cluster_fixture
pytestmark = pytest.mark.e2e_resource("antfly_process")


@pytest.fixture
def replicated_api(three_by_three_backup_cluster, monkeypatch, request):
    monkeypatch.setenv(
        "ANTFLY_STATEFUL_URL", three_by_three_backup_cluster.data_urls[0]
    )
    monkeypatch.setenv("ANTFLY_STATEFUL_API_ROOT", "/db/v1")
    return request.getfixturevalue("stateful_api")


def test_distributed_extraction_replay_rejected_before_rotation(
    replicated_api, pdf_ocr_e2e_server
):
    _, _, _, _, _, _, change = _rotation_reader(replicated_api, pdf_ocr_e2e_server)
    response = change("b", reprocess={"selection": "all"})
    assert response.status_code == 405, response.text
    # The requested binding must still be inactive. A repeat must again
    # reject replay, rather than returning the already-current 200.
    response = change("b", reprocess={"selection": "previous_model"})
    assert response.status_code == 405, response.text
    assert change("b").status_code == 200


def _advance_rotation(api, path, response, cluster, count=1):
    assert response.status_code == 202, response.text
    job = response.json()
    endpoint = path + f"/reprocess-jobs/{job['job_id']}/advance"

    scanned = 0

    def advance():
        nonlocal scanned
        result = api.post(endpoint, {})
        assert 0 <= result["scanned"] - scanned <= job["limit"], result
        scanned = result["scanned"]
        assert result["reprocessed"] == scanned and result["failed"] == 0, result
        if result["phase"] == "queued":
            # Installing the binding can defer the shard before admission.
            # A larger shard can also make partial progress on each advance.
            assert result["pending_shards"] == 1 and scanned <= count, result
            return None
        assert result["phase"] == "succeeded" and scanned == count, result
        return result

    assert wait_until(advance, timeout_s=30, interval_s=0.25), cluster.debug_logs()


@pytest.mark.parametrize("mirror", [False, True], ids=["leaf", "downstream"])
def test_distributed_generator_rotation(
    three_by_three_backup_cluster, replicated_api, pdf_ocr_e2e_server, mirror
):
    cluster = three_by_three_backup_cluster
    api, server, table, path, model, calls, rotate, _, _ = _rotation_generator(
        replicated_api, pdf_ocr_e2e_server
    )
    outputs = ["advice"]
    if mirror:
        api.put(
            _table_artifact_path(table, "mirror") + "/enrichment",
            {
                "kind": "asset",
                "source_artifact_name": "advice",
                "content_type": "text/plain",
                "producer": {"type": "copy"},
            },
        )
        outputs.append("mirror")

    docs = {key: {"body": "example " + key} for key in ("one", "two", "three")}

    def published(revision, *, replay=None):
        observed = {}

        def ready():
            for key in docs:
                expected = replay if replay and key == "one" else revision
                for name in outputs:
                    path = _document_artifact_path(table, key, name) + "?detail=raw"
                    response = api._request("GET", path)
                    if response.status_code in (404, 503, 504):
                        return False
                    response.raise_for_status()
                    observed[key, name] = response.json().get("manifest_json")
                    if observed[key, name] != f"suggestion {expected}":
                        return False
            return model(revision) in calls()

        assert wait_until(ready, timeout_s=60), (
            observed,
            calls(),
            cluster.debug_logs(),
        )

    server.generator_text = "suggestion a"
    _seed_cluster_docs_when_writable(cluster, api.s, table, docs)
    published("a")
    # The original catalog can predate invocation receipts. Establish the
    # first attributed result, then select it by its recorded model.
    for revision, selection in (("b", "all"), ("c", "previous_model")):
        server.generator_model = model(revision)
        server.generator_text = f"suggestion {revision}"
        response = rotate(revision, reprocess={"selection": selection, "limit": 2})
        _advance_rotation(api, path, response, cluster, count=len(docs))
        published(revision)

    # A manual request for a single key must run the current model again
    # and update its dependents without replaying the rest of the shard.
    server.generator_text = "suggestion d"
    endpoint = _document_artifact_path(table, "one", "advice") + "/reprocess"
    replay = api._request("POST", endpoint, {})
    assert replay.status_code == 202, (replay.text, cluster.debug_logs())
    assert replay.json()["accepted_sequence"] > 0, replay.text
    published("c", replay="d")
