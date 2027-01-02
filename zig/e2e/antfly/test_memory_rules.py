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

"""Pattern recall and rule derivation in a memory space, over HTTP."""

from uuid import uuid4

import pytest

pytestmark = pytest.mark.e2e_resource("antfly_process")

RULES = """owner(Svc, P) :- part_of(Svc, Team), leads(P, Team).
escalation(Svc, Boss) :- owner(Svc, P), reports_to(P, Boss)."""


def test_pattern_recall_and_derivation(stateful_api):
    root = stateful_api.url.removesuffix("/db/v1") + "/memory/v1/spaces"
    name = f"rules_{uuid4().hex[:8]}"
    url = f"{root}/{name}"

    def post(endpoint, data, status=200):
        response = stateful_api.s.post(
            endpoint, json=data, headers={"Idempotency-Key": uuid4().hex}, timeout=30
        )
        assert response.status_code == status, response.text
        return response.json()

    bad = stateful_api.s.post(
        root,
        json={
            "space": f"bad_{uuid4().hex[:8]}",
            "config": {"rules": "owner(S, P) :- leads(P, _)."},
        },
        headers={"Idempotency-Key": uuid4().hex},
        timeout=30,
    )
    assert bad.status_code == 400, bad.text
    post(
        root,
        {
            "space": name,
            "config": {
                "predicates": [
                    {"name": "part_of", "inverse": "has_part"},
                    {"name": "reports_to", "properties": ["transitive"]},
                ],
                "rules": RULES,
            },
        },
        201,
    )

    def claim(key, subject, predicate, value):
        return {
            "id": key,
            "subject": subject,
            "predicate": predicate,
            "value": value,
            "statement": f"{subject} {predicate} {value}",
            "evidence": [{"id": "ev"}],
        }

    post(
        url + "/observations",
        {
            "evidence": [{"id": "ev", "source_id": "org", "text": "Org chart."}],
            "assertions": [
                claim("c-part", "billing", "part_of", "payments"),
                claim("c-leads", "dana", "leads", "payments"),
                claim("c-r1", "dana", "reports_to", "fay"),
                claim("c-r2", "fay", "reports_to", "gus"),
            ],
        },
    )

    def recall(body):
        response = stateful_api.s.post(
            url + "/recall", json=dict(body, token_budget=8192), timeout=30
        )
        assert response.status_code == 200, response.text
        return response.json()

    joined = recall(
        {"pattern": [["?svc", "part_of", "?team"], ["?who", "leads", "?team"]]}
    )
    assert joined["retrieval"] == "pattern"
    assert joined["pattern"]["variables"] == ["svc", "team", "who"]
    assert [b["values"] for b in joined["pattern"]["bindings"]] == [
        ["billing", "payments", "dana"]
    ]
    assert sorted(joined["pattern"]["bindings"][0]["memory_ids"]) == [
        "c-leads",
        "c-part",
    ]
    bosses = recall({"pattern": [["billing", "escalation", "?boss"]]})
    assert [b["values"] for b in bosses["pattern"]["bindings"]] == [["fay"], ["gus"]]
    assert all(b["inferred"] for b in bosses["pattern"]["bindings"])
    assert "pattern" not in recall({})

    receipt = post(url + "/derivations", {})
    assert len(receipt["derived_ids"]) == 5
    assert post(url + "/derivations", {}).get("derived_ids", []) == []
    stored = recall({"predicate": "escalation"})["items"]
    assert sorted(item["memory"]["assertion"]["value"] for item in stored) == [
        "fay",
        "gus",
    ]
    for item in stored:
        assertion = item["memory"]["assertion"]
        assert assertion["role"] == "inferred"
        assert assertion["derivation"]["rule"].startswith("escalation(")
        assert assertion["depends_on"]

    revision = stateful_api.s.get(url + "/memories/c-leads", timeout=30).json()[
        "revision"
    ]
    post(
        url + "/corrections",
        {
            "id": "c-leads",
            "expected_revision": revision,
            "lifecycle": "retracted",
            "reason": "Dana moved teams",
        },
    )
    assert recall({"predicate": "escalation"})["items"] == []
    assert (
        recall({"pattern": [["billing", "owner", "?who"]]})["pattern"]["bindings"] == []
    )
