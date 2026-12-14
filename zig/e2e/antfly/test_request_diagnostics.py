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

import base64
from pathlib import Path
from uuid import uuid4

import pytest

pytestmark = pytest.mark.e2e_resource("antfly_process")


def test_assertion_write_diagnostics(stateful_api):
    root = stateful_api.url.removesuffix("/db/v1") + "/memory/v1/spaces"
    name = f"claims_{uuid4().hex[:8]}"
    url = f"{root}/{name}"

    def post(endpoint, data, status):
        response = stateful_api.s.post(
            endpoint, json=data, headers={"Idempotency-Key": uuid4().hex}, timeout=30
        )
        assert response.status_code == status, response.text
        return response.json()

    post(
        root,
        {
            "space": name,
            "config": {"predicates": [{"name": "stage", "cardinality": "one"}]},
        },
        201,
    )
    claim = {
        "id": "first",
        "subject": "customer:one",
        "predicate": "stage",
        "value": "pilot",
        "statement": "Customer is in pilot.",
        "valid_from": 1772409600000,
        "evidence": [{"id": "ev"}],
    }
    post(
        url + "/observations",
        {
            "evidence": [
                {"id": "ev", "source_id": "notes", "text": "Customer is in pilot."}
            ],
            "assertions": [claim],
        },
        200,
    )
    second = dict(claim, id="second", subject="customer:two")
    conflict = post(
        url + "/assertions", {"assertions": [second, dict(claim, value="live")]}, 409
    )
    assert conflict["assertion_index"] == 1
    assert conflict["conflicting_id"] == "first"
    assert stateful_api.s.get(url + "/memories/second", timeout=30).status_code == 404
    for key in ["kind", "confidense"]:
        problem = post(
            url + "/assertions",
            {"assertions": [dict(second, **{key: "quantity"})]},
            400,
        )
        assert problem["path"] == f"/assertions/0/{key}"
        if key == "kind":
            assert "semantic" in problem["allowed_values"]


def test_read_page_metadata(stateful_api):
    url = stateful_api.url.removesuffix("/db/v1") + "/ai/v1/read"
    pdf = Path(__file__).parents[2] / "lib/documents/src/testdata/two-pages.pdf"
    source = {
        "id": "d",
        "media_type": "application/pdf",
        "url": "data:application/pdf;base64,"
        + base64.b64encode(pdf.read_bytes()).decode(),
    }
    for pages, metadata, status in [
        ([1], False, 200),
        (None, True, 200),
        ([2, 3], False, 400),
    ]:
        body = {
            "model": "antfly/native-document",
            "metadata_only": metadata,
            "documents": [dict(source, pages=pages) if pages else source],
        }
        response = stateful_api.s.post(url, json=body, timeout=30)
        assert response.status_code == status, response.text[:500]
        data = response.json()
        if status == 400:
            assert data["page_count"] == 2
        else:
            assert data["document"]["sources"][0]["page_count"] == 2
            assert data["usage"]["visited_pages"] == (0 if metadata else 1)


def test_fixed_chunk_boundaries(stateful_api):
    url = stateful_api.url.removesuffix("/db/v1") + "/ai/v1/chunk"
    text = "Alpha beta.\n\nGamma delta."
    options = {"target_tokens": 20, "separator": "\n", "hard_separator": True}
    body = {"input": text, "config": {"text": options}}
    response = stateful_api.s.post(url, json=body, timeout=30)
    assert response.status_code == 200, response.text
    chunks = response.json()["data"]
    assert [c["section_index"] for c in chunks] == [0, 2]
    assert [text[c["start_char"] : c["end_char"]] for c in chunks] == [
        "Alpha beta.",
        "Gamma delta.",
    ]
    for target in (1, 50, 51):
        options["target_tokens"] = target
        response = stateful_api.s.post(url, json=body, timeout=30)
        assert response.status_code == 200, response.text
        assert all("\n" not in chunk["text"] for chunk in response.json()["data"])
    options["target_tokens"] = 20
    options["hard_separator"] = False
    assert len(stateful_api.s.post(url, json=body, timeout=30).json()["data"]) == 1
    options["hard_separator"] = True
    body["input"] = "Alpha beta. " * 30 + "\nGamma delta."
    chunks = stateful_api.s.post(url, json=body, timeout=30).json()["data"]
    assert len(chunks) > 2
    assert all(c["section_index"] == 0 and "\n" not in c["text"] for c in chunks[:-1])
    assert chunks[-1]["section_index"] == 1
    assert chunks[-1]["text"] == "Gamma delta."
    body["input"] = "one two\nthree four\nfive six"
    options.update(target_tokens=4, overlap_tokens=1, hard_separator=False)
    chunks = stateful_api.s.post(url, json=body, timeout=30).json()["data"]
    assert chunks[1]["text"] == "four\nfive six"
    assert chunks[1]["section_index"] == 1
    options["overlap_tokens"] = 20
    assert stateful_api.s.post(url, json=body, timeout=30).status_code == 400


def test_decision_question_paths(stateful_api):
    url = stateful_api.url.removesuffix("/db/v1") + "/ai/v1/decisions"
    question = {"type": "choice", "name": "vote", "instructions": "How did they vote?"}
    for extra, field in [
        ({"choices": ["yes", "no"]}, "choices/0"),
        ({"choices": []}, "choices"),
        ({"choices": [{"value": "a"}, {"x/y~": "b"}]}, "choices/1/x~1y~0"),
        ({"choices": [{"value": "a", "description": 1}, {}]}, "choices/0/description"),
        ({"choices": [{"value": "yes"}, {}]}, "choices/1/value"),
        ({"type": "score", "levels": [{}, {"label": "ok"}]}, "levels/0/label"),
        ({"type": "bad"}, "type"),
        ({"labels": ["yes", "no"]}, "labels"),
        (
            {"instructions": "", "choices": [{"value": "yes"}, {"value": "no"}]},
            "instructions",
        ),
    ]:
        body = {
            "model": "fastino/GLiNER2.5-Decide",
            "inputs": [{"input": "Aye"}],
            "questions": [question | extra],
        }
        if field == "instructions":
            del body["questions"][0]["instructions"]
        response = stateful_api.s.post(url, json=body, timeout=30)
        assert response.status_code == 400, response.text
        assert response.json()["path"] == f"/questions/0/{field}"
