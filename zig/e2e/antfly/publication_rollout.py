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

"""Read the SQL publication catalog at a specific metadata leader."""

import json

import conftest as harness
import requests


def _catalog_response(url, request):
    body = json.dumps(request).encode()
    return requests.post(
        url + "/internal/v1/system-catalog",
        data=body,
        headers={
            **harness.internal_service_headers(),
            **harness.setting_authority_header(body, "admin"),
            "Content-Type": "application/json",
            "X-Antfly-Raft-Mutation-Remaining-Ms": "3000",
            "X-Antfly-Raft-Mutation-Forwards-Remaining": "0",
            "X-Antfly-Raft-Mutation-Campaign-Allowed": "false",
        },
        timeout=5,
    )


def publication_catalog_read(url, request):
    response = _catalog_response(url, request)
    assert response.ok, response.text
    return response.json()


def verify_publication_gate(url, identity, *, activated):
    """A released voter keeps capture signing and the purge queue unavailable."""
    # Use the same physical root claim as the data owner. Only the metadata
    # enrollment can supply the signing pin. Never send the expected result.
    claim = dict(identity)
    expected = bytes.fromhex(claim.pop("pq_key_id"))
    assert len(expected) == 32
    claim["public_key"] = list(bytes.fromhex(claim["public_key"]))
    claim["root_incarnation"] = int(claim["root_incarnation"])
    for request in ({"signing": claim}, {"collection": {"next": None}}):
        response = _catalog_response(url, {"sql_publication_capture_work": request})
        outcome = response.headers.get("X-Antfly-Raft-Mutation-Outcome")
        if not activated:
            # A failure to route or decode the request proves no admission rule.
            assert response.status_code == 426, response.status_code
            assert response.text.strip() == "TableTopologyProtocolUpgradeRequired"
            assert outcome == "not-proposed-v1"
            continue
        assert response.status_code == 200, response.status_code
        assert outcome == "committed-v1"
        assert (
            response.headers.get("X-Antfly-Catalog-Metadata-Incarnation")
            == claim["metadata_incarnation"]
        )
        result = response.json()
        if "signing" in request:
            # Zig serializes byte arrays containing valid UTF-8 as strings.
            if isinstance(result, str):
                result = list(result.encode())
            assert isinstance(result, list) and all(type(v) is int for v in result)
            assert result == list(expected)
        else:
            # The released writer has no publication debt. A successful read
            # must observe an empty queue, without scheduling a cleanup.
            assert result is None
