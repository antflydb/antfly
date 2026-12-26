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

"""Public document mutations and recovery assertions shared by the replication fixtures."""

import json
from collections.abc import Callable
from typing import TypeVar

import pytest
import requests
from conftest import lookup_key_path
from helpers import wait_until

INITIAL_ROWS = {
    "doc:first": {"title": "first"},
    "doc:deleted": {"title": "delete this"},
}
UPDATED_ROWS = {
    "doc:first": {"title": "first updated"},
    "doc:second": {"title": "second"},
}
DELETED_KEYS = ("doc:deleted",)
RECOVERY_INDEX = "recovery_text"
RECOVERY_SCHEMA = {
    "default_type": "doc",
    "document_schemas": {
        "doc": {
            "schema": {
                "type": "object",
                "properties": {"title": {"type": "string"}},
                "required": ["title"],
            }
        }
    },
}


def withhold_batch_reply(
    session: requests.Session,
    api_url: str,
    table: str,
    batch: dict,
    *,
    headers: dict[str, str] | None = None,
) -> requests.Response:
    """Send the batch once and let only the test harness observe the response."""

    class ReplyLost(requests.ConnectionError):
        def __init__(self, response: requests.Response):
            super().__init__("batch reply withheld from caller", response=response)

    def withhold(response, **_kwargs):
        # Buffer the response for the test oracle before losing the connection.
        _ = response.content
        response.close()
        raise ReplyLost(response)

    with pytest.raises(ReplyLost) as lost:
        session.post(
            f"{api_url}/tables/{table}/batch",
            json=batch,
            headers=headers,
            hooks={"response": withhold},
            timeout=30,
        )
    return lost.value.response


def withhold_recovery_batch_reply(
    session: requests.Session, api_url: str, table: str
) -> requests.Response:
    return withhold_batch_reply(
        session,
        api_url,
        table,
        {
            "sync_level": "write",
            "inserts": UPDATED_ROWS,
            "deletes": list(DELETED_KEYS),
        },
    )


_Proof = TypeVar("_Proof")


def establish_recovery_prefix(
    session: requests.Session,
    api_url: str,
    table: str,
    table_id: int,
    confirm: Callable[[requests.Response], _Proof],
) -> _Proof:
    """Lose one reply, confirm the backend's durability boundary, then check
    the same prefix that must survive the fixture's failure and recovery.
    Never retry the mutation, including when standby acknowledgement lags.
    """
    proof = confirm(withhold_recovery_batch_reply(session, api_url, table))
    assert_workload_state(
        session, api_url, table, table_id, rows=UPDATED_ROWS, deleted_keys=DELETED_KEYS
    )
    return proof


def read_recovery_sql(
    session: requests.Session, api_url: str, table: str
) -> requests.Response:
    return session.post(
        f"{api_url}/sql",
        json={"statement": f'SELECT "title" FROM "{table}" ORDER BY "title"'},
        headers={"X-Antfly-Timeout-Ms": "5000"},
        timeout=10,
    )


def assert_recovery_sql_rows(
    session: requests.Session, api_url: str, table: str, rows: dict
) -> None:
    reply = read_recovery_sql(session, api_url, table)
    assert reply.status_code == 200, (reply.url, reply.text)
    titles = sorted(row["title"] for row in rows.values())
    assert reply.json()["rows"] == [[title] for title in titles], reply.text


def create_recovery_index(session: requests.Session, api_url: str, table: str) -> None:
    response = session.post(
        f"{api_url}/tables/{table}/indexes/{RECOVERY_INDEX}",
        json={"type": "full_text"},
        timeout=30,
    )
    assert response.status_code == 201, (response.url, response.text)


def assert_recovery_index(
    session: requests.Session,
    api_url: str,
    table: str,
    *,
    expected: dict[str, list[str]],
) -> None:
    index_url = f"{api_url}/tables/{table}/indexes/{RECOVERY_INDEX}"
    query_url = f"{api_url}/tables/{table}/query"
    last = None

    def searchable():
        nonlocal last
        try:
            detail = session.get(index_url, timeout=5)
            last = (detail.status_code, detail.text)
            if detail.status_code in (503, 504):
                return False
            assert detail.status_code == 200, last
            index = detail.json()
            config = index["config"]
            assert config["name"] == RECOVERY_INDEX and config["type"] == "full_text", (
                config
            )
            if not index["status"]["milestones"]["queryable"]["reached"]:
                return False

            for term, keys in expected.items():
                query = session.post(
                    query_url,
                    json={
                        "full_text_index": RECOVERY_INDEX,
                        "full_text_search": {"field": "title", "match": term},
                        "limit": max(10, len(keys) + 1),
                    },
                    timeout=5,
                )
                last = (term, query.status_code, query.text, index["status"])
                if query.status_code in (503, 504):
                    return False
                assert query.status_code == 200, last
                result = query.json()["responses"][0]
                if result["status"] in (503, 504):
                    return False
                assert result["status"] == 200, last
                hits = (result.get("hits") or {}).get("hits", [])
                if sorted(hit["_id"] for hit in hits) != sorted(keys):
                    return False
            return True
        except (requests.ConnectionError, requests.Timeout) as err:
            last = str(err)
            return False

    assert wait_until(searchable, timeout_s=60), (index_url, last)


def assert_strong_document_reads_unavailable(
    session: requests.Session, api_url: str, table: str, key: str
) -> None:
    headers = {"X-Antfly-Timeout-Ms": "5000"}
    lookup = session.get(
        f"{api_url}{lookup_key_path(table, key)}",
        params={"consistency": "read_index"},
        headers=headers,
        timeout=10,
    )
    assert lookup.status_code in (503, 504), (lookup.url, lookup.text)
    scan = session.post(
        f"{api_url}/tables/{table}/documents",
        json={"limit": 10, "fields": ["title"]},
        headers=headers,
        timeout=10,
    )
    assert scan.status_code in (503, 504), (scan.url, scan.text)
    search = session.post(
        f"{api_url}/tables/{table}/query",
        json={
            "full_text_index": RECOVERY_INDEX,
            "full_text_search": {"field": "title", "match": "updated"},
            "limit": 10,
            "execution": {"timeout_ms": 5000},
        },
        headers=headers,
        timeout=10,
    )
    if search.status_code == 200:
        (result,) = search.json()["responses"]
        assert result["status"] in (503, 504), (search.url, search.text)
        assert not (result.get("hits") or {}).get("hits"), search.text
    else:
        assert search.status_code in (503, 504), (search.url, search.text)


def assert_strong_scan(
    session: requests.Session, api_url: str, table: str, rows: dict
) -> None:
    url = f"{api_url}/tables/{table}/documents"

    def check_page(options, keys):
        last = None

        def visible():
            nonlocal last
            try:
                scan = session.post(
                    url, json={"fields": ["title"], **options}, timeout=5
                )
            except (requests.ConnectionError, requests.Timeout) as err:
                last = type(err).__name__
                return False
            last = scan.status_code
            if last in (503, 504):
                return False
            assert last == 200, last
            documents = [json.loads(line) for line in scan.text.splitlines() if line]
            assert documents == [
                {"_id": key, "title": rows[key]["title"]} for key in keys
            ]
            return True

        assert wait_until(visible, timeout_s=30), (url, options, last)

    keys = sorted(rows)
    check_page({"limit": 10}, keys)
    if len(keys) >= 3:
        # Force the router to carry one limit across the first two shards,
        # then resume exclusively across the second shard boundary.
        check_page({"limit": 2}, keys[:2])
        check_page({"from": keys[1], "limit": 1}, keys[2:3])


def assert_recovered_scan_pages(
    session: requests.Session, api_url: str, table: str
) -> None:
    """Verify the recovered primary-key order and projection at each page boundary."""
    url = f"{api_url}/tables/{table}/documents"

    def scan(**options):
        def read():
            response = session.post(url, json=options, timeout=10)
            if response.status_code in (503, 504):
                return None
            assert response.status_code == 200, response.text
            return [json.loads(line) for line in response.text.splitlines() if line]

        page = wait_until(read, timeout_s=30, ready_when=lambda rows: rows is not None)
        assert page is not None, (url, options)
        return page

    first, last = sorted(UPDATED_ROWS)
    # The deleted key sorts before both survivors. It must not consume the
    # first page, and a cursor names the last returned key exclusively.
    assert scan(limit=1) == [{"_id": first}]
    assert scan(**{"from": first, "to": last}, fields=["title"], limit=1) == [
        {"_id": last, **UPDATED_ROWS[last]}
    ]
    assert scan(**{"from": last}, limit=1) == []
    assert scan(
        **{"from": first, "to": last}, inclusive_from=True, exclusive_to=True
    ) == [{"_id": first}]


def assert_workload_state(
    session: requests.Session,
    api_url: str,
    table: str,
    table_id: int,
    *,
    rows: dict,
    deleted_keys: tuple[str, ...] = (),
    timeout_s: float = 30,
) -> None:
    def read(path, **params):
        last = None

        def attempt():
            nonlocal last
            try:
                response = session.get(f"{api_url}{path}", params=params, timeout=5)
            except (requests.ConnectionError, requests.Timeout) as err:
                last = str(err)
                return None
            last = (response.status_code, response.text)
            return None if response.status_code in (503, 504) else response

        response = wait_until(
            attempt,
            timeout_s=timeout_s,
            interval_s=0.2,
            ready_when=lambda value: value is not None,
        )
        assert response is not None, (f"recovery read timed out: {api_url}{path}", last)
        return response

    catalog = read(f"/tables/{table}")
    assert catalog.status_code == 200, (catalog.url, catalog.text)
    assert int(catalog.json()["table_id"]) == table_id, catalog.json()
    for key, expected in rows.items():
        row = read(lookup_key_path(table, key), consistency="read_index")
        assert row.status_code == 200 and row.json() == expected, (row.url, row.text)
    for key in deleted_keys:
        row = read(lookup_key_path(table, key), consistency="read_index")
        assert row.status_code == 404, (row.url, row.status_code, row.text)


def assert_recovered_workload(
    session: requests.Session,
    api_url: str,
    table: str,
    table_id: int,
    *,
    extra_deleted_keys: tuple[str, ...] = (),
) -> None:
    assert_workload_state(
        session,
        api_url,
        table,
        table_id,
        rows=UPDATED_ROWS,
        deleted_keys=(*DELETED_KEYS, *extra_deleted_keys),
    )
    assert_strong_scan(session, api_url, table, UPDATED_ROWS)
    assert_recovered_scan_pages(session, api_url, table)
    assert_recovery_index(
        session,
        api_url,
        table,
        expected={"updated": ["doc:first"], "delete": [], "intermediate": []},
    )
