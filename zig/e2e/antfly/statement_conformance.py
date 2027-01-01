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

"""One public query must see a complete replacement, including its aggregates."""

import time
from concurrent.futures import ThreadPoolExecutor

import requests
from helpers import read_during_write

_KEYS = ("statement:a", "statement:b", "statement:c", "statement:d")
_PAGE = _KEYS[:2]
_QUERY = {
    "query": {"match_all": {}},
    "order_by": [{"field": "_id"}],
    "limit": len(_PAGE),
    "fields": ["epoch", "title"],
    "aggregations": {
        "total": {"type": "sum", "field": "amount"},
        "page": {"type": "sum", "field": "amount", "from": "$hits"},
    },
}


def _replacement(epoch):
    return {
        key: {"epoch": epoch, "title": f"{key}/{epoch}", "amount": 10 * epoch + i}
        for i, key in enumerate(_KEYS, 1)
    }


def _observed_epoch(response):
    assert response.status_code == 200, (response.status_code, response.text[:512])
    (result,) = response.json()["responses"]
    assert result.get("status", 200) == 200, result
    assert result["hits"]["total"]["value"] == len(_KEYS), result
    hits = result["hits"]["hits"]
    assert [hit["_id"] for hit in hits] == list(_PAGE), result
    epoch = hits[0]["_source"]["epoch"]
    rows = _replacement(epoch)
    for key, hit in zip(_PAGE, hits, strict=True):
        assert hit["_source"] == {"epoch": epoch, "title": rows[key]["title"]}, result
    # Both reductions consume a field excluded from the visible projection.
    # The two off-page rows must contribute only to the complete-domain sum.
    for name, keys in (("total", _KEYS), ("page", _PAGE)):
        expected = sum(rows[key]["amount"] for key in keys)
        assert result["aggregations"][name]["value"] == expected, result
    return epoch


def assert_concurrent_statement_consistency(
    session, api_root, table, *, timeout=30, confirm_write=None
):
    """Exercise a fresh table using distinct reader and writer connections."""
    url = f"{api_root}/tables/{table}"
    query = session.prepare_request(
        requests.Request("POST", f"{url}/query", json=_QUERY)
    )

    def read():
        return session.send(query, timeout=timeout)

    with requests.Session() as writer:
        writer.headers.update(session.headers)
        writer.auth = session.auth
        writer.cookies.update(session.cookies)

        def replace(epoch, barrier=None):
            batch = writer.prepare_request(
                requests.Request(
                    "POST",
                    f"{url}/batch",
                    json={"inserts": _replacement(epoch), "sync_level": "full_index"},
                )
            )
            if barrier is not None:
                barrier.wait(timeout=timeout)
            start = time.monotonic_ns()
            response = writer.send(batch, timeout=timeout)
            end = time.monotonic_ns()
            if response.status_code == 503 and confirm_write is not None:
                # A locally committed batch may still owe the standby ACK.
                # Prove durability of that exact write without resubmission.
                assert response.text == (
                    "write committed locally; standby durability acknowledgment pending"
                ), response.text[:512]
                confirm_write(response)
            else:
                assert response.status_code == 201, response.text[:512]
                result = response.json()
                assert result["status"] == "committed", result
                assert result["inserted"] == len(_KEYS), result
            return start, end

        replace(1)
        assert _observed_epoch(read()) == 1
        overlaps = 0
        with ThreadPoolExecutor(max_workers=1) as pool:
            for epoch in range(2, 8):
                reply, overlap = read_during_write(pool, replace, epoch, read)
                overlaps += int(overlap)
                seen = _observed_epoch(reply)
                assert seen in (epoch - 1, epoch), (seen, epoch)
                # A published read may still see the prior complete image.
                # Every response must be valid, even while publication catches up.
                deadline = time.monotonic() + timeout
                while (seen := _observed_epoch(read())) != epoch:
                    assert seen == epoch - 1, (seen, epoch)
                    assert time.monotonic() < deadline, (seen, epoch)
                    time.sleep(0.02)
        assert overlaps, "no replacement request overlapped a query"
