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

"""Exercise both sides of the journal rollout check without starting a voter."""

from types import SimpleNamespace

import publication_rollout as rollout
import pytest


@pytest.mark.parametrize(
    "activated, fault",
    [
        (False, None),
        (False, "unsupported-route"),
        (False, "unknown-outcome"),
        (False, "wrong-error"),
        (False, "open-collection"),
        (True, None),
        (True, "missing-pin"),
        (True, "wrong-pin"),
        (True, "boolean-byte"),
        (True, "foreign-catalog"),
        (True, "unexpected-debt"),
    ],
)
def test_publication_gate(monkeypatch, activated, fault):
    identity = {
        "node_id": 11,
        "store_id": 11,
        "metadata_incarnation": "a" * 32,
        "root_incarnation": str(2**100 + 19),
        "public_key": "2b" * 32,
        "pq_key_id": "00" + "ef" * 31,
    }
    original = dict(identity)
    queries = []

    def response(url, query):
        assert url == "leader"
        queries.append(query)
        signing = "signing" in query["sql_publication_capture_work"]
        admitted = activated or (fault == "open-collection" and not signing)
        outcome = "committed-v1" if admitted else "not-proposed-v1"
        result = None
        if signing and admitted:
            result = list(bytes.fromhex(original["pq_key_id"]))
            if fault == "missing-pin":
                result = None
            elif fault == "wrong-pin":
                result[1] += 1
            elif fault == "boolean-byte":
                result[0] = False
        if not signing and fault == "unexpected-debt":
            result = {"pending": True}
        return SimpleNamespace(
            status_code=404
            if fault == "unsupported-route"
            else 200
            if admitted
            else 426,
            text="unknown"
            if fault == "wrong-error"
            else "TableTopologyProtocolUpgradeRequired",
            headers={
                "X-Antfly-Raft-Mutation-Outcome": "unknown"
                if fault == "unknown-outcome"
                else outcome,
                "X-Antfly-Catalog-Metadata-Incarnation": "b" * 32
                if fault == "foreign-catalog"
                else original["metadata_incarnation"],
            },
            json=lambda: result,
        )

    monkeypatch.setattr(rollout, "_catalog_response", response)
    if fault:
        with pytest.raises(AssertionError):
            rollout.verify_publication_gate("leader", identity, activated=activated)
        return
    rollout.verify_publication_gate("leader", identity, activated=activated)
    assert identity == original
    assert queries == [
        {
            "sql_publication_capture_work": {
                "signing": {
                    "node_id": 11,
                    "store_id": 11,
                    "metadata_incarnation": "a" * 32,
                    "root_incarnation": 2**100 + 19,
                    "public_key": [0x2B] * 32,
                }
            }
        },
        {"sql_publication_capture_work": {"collection": {"next": None}}},
    ]
