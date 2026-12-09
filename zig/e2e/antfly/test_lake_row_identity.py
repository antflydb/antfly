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

"""Verified native index relocation against independent Parquet/Iceberg writers."""

import hashlib
import json
import os
import struct
import time

import pytest
import requests
from helpers import PhaseTimings
from conftest import (
    AUTH_BOOTSTRAP_PASSWORD,
    DEFAULT_ANTFLY_BIN,
    StandaloneAntflyServer,
    resolve_binary_path,
)

pytestmark = [
    pytest.mark.fresh_antfly_process,
    pytest.mark.e2e_resource("antfly_process"),
]


def _wait_for_native_indexes_ready(raw, call, debug_logs, name, text, after=None):
    deadline = time.monotonic() + 90

    def probe(*, bounded=True):
        # A fresh-source query schedules publication without changing
        # the definition, preserving the reuse-versus-rebuild proof.
        # Bound only readiness traffic. The original full-budget query below
        # decides success once the published indexes are queryable.
        response = raw(
            "POST",
            f"/tables/{name}/query",
            {**text, "timeout_ms": 1000} if bounded else text,
        )
        deadline_expired = (
            bounded
            and response.status_code == 504
            and response.json().get("code") == "query_timeout"
            and response.json().get("retryable") is True
        )
        assert response.ok or response.status_code in (409, 503) or deadline_expired, (
            response.text + debug_logs()
        )
        return response

    if after is not None:
        probe()
    while True:
        # Pending queries can hold coherent-read admission for seconds.
        # Poll published readiness while the owner builds, then confirm
        # the new revision with the same query instead of continuously
        # competing with publication for owner admission.
        indexes = call("GET", f"/tables/{name}/indexes")
        assert all(i["status"]["readiness_state"] != "failed" for i in indexes), (
            json.dumps(indexes) + debug_logs()
        )
        revision = next(
            i["status"].get("published_revision")
            for i in indexes
            if i["config"]["name"] == "text"
        )
        if (
            revision is not None
            and revision != after
            and all(i["status"]["milestones"]["queryable"]["reached"] for i in indexes)
        ):
            if probe(bounded=False).ok:
                return revision
        assert time.monotonic() < deadline, str(indexes) + debug_logs()
        time.sleep(0.1)


@pytest.mark.parametrize(
    "file_format",
    ["parquet", pytest.param("iceberg", marks=pytest.mark.iceberg_integration)],
)
@pytest.mark.parametrize("native_ordering", [False, True])
def test_logical_identity_reuses_reordered_native_indexes(
    tmp_path, file_format, native_ordering
):
    if not os.environ.get("ANTFLY_E2E_FULL_LAKE"):
        pytest.importorskip("pyarrow")
        if file_format == "iceberg":
            pytest.importorskip("pyiceberg")
            pytest.importorskip("fastavro")
    import pyarrow as pa
    import pyarrow.parquet as pq

    timings = PhaseTimings(f"lake-row-identity-{file_format}-{native_ordering}")
    count, base = 257, 9007199254740993
    root = tmp_path / "lake"
    objects = root / "buckets" / "antfly" / "objects"
    objects.mkdir(parents=True)
    iceberg = None
    if file_format == "iceberg":
        from pyiceberg.catalog.sql import SqlCatalog
        from pyiceberg.schema import Schema
        from pyiceberg.types import LongType, NestedField, StringType
        from test_iceberg_sql import _export_table

        catalog = SqlCatalog(
            "logical",
            uri=f"sqlite:///{tmp_path}/catalog.db",
            warehouse=(tmp_path / "warehouse").as_uri(),
        )
        catalog.create_namespace("e2e")
        iceberg = catalog.create_table(
            "e2e.logical",
            schema=Schema(
                NestedField(1, "id", LongType(), required=False),
                NestedField(7, "rank", LongType(), required=False),
                *[
                    NestedField(i, name, StringType(), required=False)
                    for i, name in enumerate(
                        ("body", "label", "dense_native", "sparse_native", "extra"),
                        start=2,
                    )
                ],
            ),
        )

    def write(step):
        order = (
            list(range(count)) if step == 0 else [i * 73 % count for i in range(count)]
        )
        if step == 2:
            order.reverse()
        # Separate the top sparse scores despite per-block 8-bit quantization
        # changing scales across physical and logical fragment layouts.
        docs = [
            {
                "id": base + i,
                "rank": -1 if step in (3, 6) and i == 17 else i // 64,
                "body": (
                    "changed word" if step in (3, 6) and i == 17 else "needle same text"
                ),
                "label": f"updated-{i}" if step == 5 else f"row-{i}",
                "dense_native": json.dumps(
                    [0, 1] if step == 6 and i == 17 else [1, i / count]
                ),
                "sparse_native": json.dumps(
                    {"1": (count - 20) ** 2 if step == 6 and i == 17 else (i + 1) ** 2}
                ),
                "extra": f"source-extra-{i}",
            }
            for i in order
        ]
        if step == 7:
            docs = [doc for doc in docs if doc["id"] != base + 17]
        if step == 4:
            docs = [
                {
                    "id": base + count,
                    "rank": count // 64,
                    "body": "needle same text",
                    "label": f"row-{count}",
                    "dense_native": json.dumps([1, 1]),
                    "sparse_native": json.dumps({"1": (count + 1) ** 2}),
                    "extra": f"source-extra-{count}",
                }
            ]
        if iceberg is not None:
            table = pa.Table.from_pylist(docs)
            if step in (0, 4):
                iceberg.append(table)
            else:
                iceberg.overwrite(table)
            _export_table(iceberg, root)
        else:
            if step != 4:
                for old in objects.glob("*.parquet"):
                    old.unlink()
            for part, begin in enumerate(range(0, len(docs), 129)):
                path = tmp_path / (
                    "added-first.parquet"
                    if step == 4
                    else f"part-{step}-{part}.parquet"
                )
                pq.write_table(
                    pa.Table.from_pylist(docs[begin : begin + 129]),
                    path,
                    row_group_size=17,
                    compression="snappy",
                    use_dictionary=True,
                    write_page_index=True,
                    data_page_version="2.0",
                )
                payload = path.read_bytes()
                (objects / path.name).write_bytes(
                    b"AFOBJ001"
                    + struct.pack("<QI", len(payload), 0)
                    + hashlib.sha256(payload).hexdigest().encode()
                    + payload
                )

    write(0)
    timings.mark("initial-source-fixture")
    server = StandaloneAntflyServer(
        resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))),
        "127.0.0.1",
        0,
    )
    failed = True
    try:

        def raw(method, path, body=None):
            return requests.request(
                method,
                server.api_url + path,
                json=body,
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=60,
            )

        def call(method, path, body=None):
            response = raw(method, path, body)
            assert response.ok, response.text + server.debug_logs()
            value = response.json() if response.content else None
            return (
                value.get("responses", [value])[0] if isinstance(value, dict) else value
            )

        def attach(name, logical):
            source = {
                "kind": "external",
                "table_id": "logical-source",
                "format": file_format,
                "uri": root.as_uri(),
            }
            if logical:
                source["row_identity"] = {"key_columns": ["id"]}
            call(
                "POST",
                f"/tables/{name}",
                {
                    "schema": {
                        "storage_mode": "relational",
                        "base_source": source,
                        "default_type": "row",
                        **(
                            {
                                "index_sort": [
                                    {"field": "rank", "order": "asc"},
                                    {"field": "_id", "order": "asc"},
                                ]
                            }
                            if native_ordering
                            else {}
                        ),
                        "document_schemas": {
                            "row": {
                                "schema": {
                                    "type": "object",
                                    "additionalProperties": False,
                                    "properties": {
                                        "id": {
                                            "type": "integer",
                                            "x-antfly-field": {
                                                "type": "number",
                                                "sortable": True,
                                            },
                                        },
                                        "rank": {
                                            "type": "integer",
                                            "x-antfly-field": {
                                                "type": "number",
                                                "sortable": True,
                                            },
                                        },
                                        "body": {
                                            "type": "string",
                                            "x-antfly-field": {"type": "text"},
                                        },
                                        "label": {"type": "string"},
                                        "dense_native": {"type": "string"},
                                        "sparse_native": {"type": "string"},
                                    },
                                }
                            }
                        },
                        "relational_indexes": [
                            {
                                "name": f"{name}_id_idx",
                                "keys": [{"column": "id"}],
                                "include_columns": ["body", "label"],
                            }
                        ],
                    },
                    "indexes": {
                        "text": {"type": "full_text", "field": "body"},
                        "all_text": {"type": "full_text"},
                        "dense_native": {
                            "type": "embeddings",
                            "external": True,
                            "dimension": 2,
                        },
                        "sparse_native": {
                            "type": "embeddings",
                            "external": True,
                            "sparse": True,
                        },
                        "stats": {
                            "type": "algebraic",
                            "derive_from_schema": True,
                            "aggregates": (
                                [
                                    {"name": "rows", "op": "count"},
                                    {
                                        "name": "body_rows",
                                        "op": "count",
                                        "group_by": ["body"],
                                    },
                                ]
                                + [
                                    {
                                        "name": f"body_{op}",
                                        "op": op,
                                        "measure": "id",
                                        "group_by": ["body"],
                                    }
                                    for op in ("sum", "min", "max")
                                ]
                            ),
                        },
                    },
                },
            )

        text = {
            "full_text_search": {"match": "needle", "field": "body"},
            "full_text_index": "text",
            "limit": 7,
            "fields": ["id", "label"],
            "highlight": {"fields": ["body"]},
        }

        def ready(name, after=None):
            return _wait_for_native_indexes_ready(
                raw, call, server.debug_logs, name, text, after
            )

        def states():
            # Check the serving cut returned by the real query. Builders also
            # upload private checkpoint proofs; filesystem order/mtime never
            # makes those proofs published index authority.
            result = call("POST", "/tables/logical/query", text)
            token = result["remote_snapshot"]
            assert token.startswith("lake2:"), token

            def artifact(artifact_id):
                checksum = artifact_id.split(":")[1]
                paths = list((server.root / "artifacts").rglob(checksum))
                assert paths, artifact_id
                payload = paths[0].read_bytes()
                if payload.startswith(b"AFOBJ001"):
                    payload = payload[84 + struct.unpack_from("<I", payload, 16)[0] :]
                assert hashlib.sha256(payload).hexdigest() == checksum, artifact_id
                return json.loads(payload)

            envelope = artifact(token.removeprefix("lake2:"))
            state = artifact(envelope["state"]["id"])
            reference = state["publication"]["row_identity"]
            assert reference is not None, state
            value = artifact(reference["artifact_id"])
            if value.get("version") == 2:
                spaces = {view["id"]: view for view in value["coordinate_spaces"]}
                value["reused"] = [
                    {
                        "name": binding["name"],
                        **{
                            k: v
                            for k, v in spaces[binding["space"]].items()
                            if k != "id"
                        },
                    }
                    for binding in value["index_bindings"]
                ]
            return [value]

        attach("logical", True)
        revision = ready("logical")
        timings.mark("initial-publication")
        first = states()
        assert first, "Logical identity state was not published"
        original = next(root for root in first if root.get("indexes") is None)
        if native_ordering:
            assert original.get("native_space") is not None, original
        assert original["values_format"] == 3
        assert original["current"]["compact"]
        assert original["current"]["by_location"] == original["current"]["by_file"]
        original_spaces = {
            entry["name"]: entry["space"] for entry in original["reused"]
        }

        text_after_body_update = None
        for step in (1, 2, 5, 3, 6, 4, 7):
            write(step)
            timings.mark(f"transition-{step}-source-fixture")
            revision = ready("logical", revision)
            timings.mark(f"transition-{step}-logical-publication")
            candidates = states()
            current = candidates[-1]
            reused = {
                entry["name"]: entry["space"] for entry in current.get("reused", [])
            }
            if step in (1, 2):
                text_space = current.get("indexes") or reused.get("text")
                assert text_space is not None, current
                assert current["artifacts"] == original["artifacts"], {
                    "reused": list(reused),
                    "inputs": current["current"].get("input_recipes"),
                    "original_inputs": original["current"].get("input_recipes"),
                }
                assert text_space["snapshot"] == original["current"]["snapshot"], (
                    current
                )
            elif step == 5:
                assert "text" in reused, current
                # Value-only updates change cohort evidence; stable membership
                # and coordinate maps remain reusable across those updates.
                assert current.get("native_space") is not None, {
                    "step": step,
                    "root": current,
                }
                assert (
                    current["native_space"]["by_id"]
                    == original["native_space"]["by_id"]
                )
                assert (
                    reused["all_text"]["navigation"]
                    != original_spaces["all_text"]["navigation"]
                ), current
                assert current["artifacts"] != original["artifacts"], current
                assert reused["text"]["snapshot"] == original["current"]["snapshot"]
            elif step == 3:
                assert (
                    reused["text"]["navigation"]
                    != original_spaces["text"]["navigation"]
                ), current
                assert (
                    reused["all_text"]["navigation"]
                    != original_spaces["all_text"]["navigation"]
                ), current
                assert "dense_native" in reused and "sparse_native" in reused, current
                if native_ordering:
                    # A rank mutation can move the shared native layout without
                    # rebuilding unchanged vector inputs in their old space.
                    for name in ("dense_native", "sparse_native"):
                        assert (
                            reused[name]["navigation"]
                            == original_spaces[name]["navigation"]
                        ), current
                text_after_body_update = reused["text"]
            elif step == 6:
                assert "text" in reused and "dense_native" in reused, current
                # Stable private keys keep their original coordinate space;
                # input-only mutations replace each affected index's navigation.
                assert (
                    reused["text"]["navigation"] == text_after_body_update["navigation"]
                ), current
                assert (
                    reused["dense_native"]["navigation"]
                    != original_spaces["dense_native"]["navigation"]
                ), current
                assert (
                    reused["text"]["snapshot"] == text_after_body_update["snapshot"]
                ), current
            else:
                assert current.get("native_space") is not None, current
                assert current["native_space"]["rows"] == count + (
                    1 if step == 4 else -1
                )
                assert (
                    current["native_space"]["file_count"]
                    == original["native_space"]["file_count"]
                )
                assert {"text", "dense_native", "sparse_native"} <= reused.keys()
                assert current["artifacts"] != original["artifacts"], current
            oracle = f"oracle{step}"
            attach(oracle, False)
            timings.mark(f"transition-{step}-fresh-oracle-admission")
            ready(oracle)
            timings.mark(f"transition-{step}-fresh-oracle-publication")
            requests_ = [
                dict(
                    text,
                    full_text_index="all_text",
                    order_by=[{"field": "rank"}],
                    profile=True,
                ),
                dict(
                    text,
                    full_text_index="all_text",
                    order_by=[{"field": "rank", "desc": True}],
                    profile=True,
                ),
                dict(
                    text,
                    full_text_index="all_text",
                    order_by=[{"field": "_id"}],
                    profile=True,
                ),
                text,
                dict(text, filter_query={"term": {"path": "/id", "value": base + 17}}),
                dict(
                    text,
                    filter_query={"range": {"path": "/id", "gte": base + 17}},
                ),
                dict(
                    text,
                    full_text_index="all_text",
                    order_by=[{"field": "id", "desc": True}],
                ),
                {
                    "embeddings": {"dense_native": [1, 0]},
                    "indexes": ["dense_native"],
                    "fields": ["id", "label"],
                    "limit": 7,
                },
                {
                    "embeddings": {"sparse_native": {"indices": [1], "values": [2]}},
                    "indexes": ["sparse_native"],
                    "fields": ["id", "label"],
                    "limit": 7,
                },
            ]
            # Exercise native vector admission in original index coordinates,
            # including include-minus-exclude and a broad ordered predicate.
            for vector in requests_[-2:]:
                requests_.extend(
                    [
                        dict(
                            vector,
                            filter_query={"term": {"path": "/id", "value": base + 17}},
                        ),
                        dict(
                            vector,
                            filter_query={"range": {"path": "/id", "gte": base + 17}},
                            exclusion_query={
                                "term": {"path": "/id", "value": base + 23}
                            },
                        ),
                    ]
                )
            for request in requests_:
                actual = call("POST", "/tables/logical/query", request)
                expected = call("POST", f"/tables/{oracle}/query", request)

                def normalize(response):
                    return [
                        (h["_id"], h["_source"], h.get("_highlights"))
                        for h in response["hits"]["hits"]
                    ]

                assert normalize(actual) == normalize(expected), json.dumps(
                    {
                        "step": step,
                        "request": request,
                        "actual": actual,
                        "expected": expected,
                    }
                )
                # Sparse posting blocks quantize weights to 8 bits. Rebuilding
                # a different physical layout can choose different scales;
                # identity, values and membership must still agree exactly.
                score_error = (
                    2 * (count + 1) ** 2 / 255 + 1e-4
                    if request.get("indexes") == ["sparse_native"]
                    else 0
                )
                assert [h["_score"] for h in actual["hits"]["hits"]] == pytest.approx(
                    [h["_score"] for h in expected["hits"]["hits"]],
                    rel=1e-6,
                    abs=score_error,
                )
            page_orders = (
                [
                    [{"field": "rank"}],
                    [{"field": "rank", "desc": True}],
                    [{"field": "_id"}],
                ]
                if native_ordering
                else [
                    [{"field": "_score", "desc": True}, {"field": "_id", "desc": False}]
                ]
            )
            for page_order in page_orders:
                pages = []
                for name in ("logical", oracle):
                    ordered = dict(
                        text,
                        full_text_index="all_text" if native_ordering else "text",
                        order_by=page_order,
                        limit=5,
                    )
                    first = call("POST", f"/tables/{name}/query", ordered)
                    second = call(
                        "POST",
                        f"/tables/{name}/query",
                        dict(
                            ordered,
                            search_after=first["hits"]["hits"][-1]["_sort"],
                            remote_snapshot=first["remote_snapshot"],
                        ),
                    )
                    previous = call(
                        "POST",
                        f"/tables/{name}/query",
                        dict(
                            ordered,
                            search_before=second["hits"]["hits"][0]["_sort"],
                            remote_snapshot=first["remote_snapshot"],
                        ),
                    )
                    assert normalize(previous) == normalize(first)
                    pages.append([normalize(first), normalize(second)])
                assert pages[0] == pages[1]
            for statement in (
                "SELECT id, label FROM {table} WHERE id >= "
                + str(base + 17)
                + " ORDER BY id DESC LIMIT 9",
                "SELECT COUNT(*) FROM {table}",
                (
                    "SELECT body, COUNT(*), SUM(id), MIN(id), MAX(id) "
                    "FROM {table} GROUP BY body ORDER BY body"
                ),
            ):
                actual = call(
                    "POST", "/sql", {"statement": statement.format(table="logical")}
                )["rows"]
                expected = call(
                    "POST", "/sql", {"statement": statement.format(table=oracle)}
                )["rows"]
                assert actual == expected
            timings.mark(f"transition-{step}-query-comparisons")
            if step != 7:
                # Each oracle proves this transition against a fresh physical
                # build. Retiring it now prevents later source changes and
                # restarts from rebuilding every obsolete oracle as well.
                call("DELETE", f"/tables/{oracle}")
                timings.mark(f"transition-{step}-oracle-retirement")
            if step in (2, 6, 7):
                before = call("POST", "/tables/logical/query", text)
                server.restart()
                ready("logical")
                assert normalize(
                    call("POST", "/tables/logical/query", text)
                ) == normalize(before)
                timings.mark(f"transition-{step}-restart")
        # A new projection verifies its own cohort against the retained key
        # census; both external formats keep membership while publishing it.
        membership = states()[-1]["current"]["by_id"]
        added = {"type": "full_text", "field": "label", "store_source": False}
        for name in ("logical", oracle):
            call("POST", f"/tables/{name}/indexes/label_text", added)
            ready(name, revision if name == "logical" else None)
        assert states()[-1]["current"]["by_id"] == membership
        label_query = {
            "full_text_search": {"match": "row-42", "field": "label"},
            "full_text_index": "label_text",
            "fields": ["id", "label"],
            "limit": 5,
        }
        expected = call("POST", f"/tables/{oracle}/query", label_query)
        actual = call("POST", "/tables/logical/query", label_query)
        assert normalize(actual) == normalize(expected)
        assert [hit["_score"] for hit in actual["hits"]["hits"]] == pytest.approx(
            [hit["_score"] for hit in expected["hits"]["hits"]], rel=1e-6
        )
        server.restart()
        ready("logical")
        assert normalize(
            call("POST", "/tables/logical/query", label_query)
        ) == normalize(expected)
        # Exposing an existing nullable source field keeps selected input cohorts
        # and native coordinate spaces, while whole-row consumers reverify.
        # Iceberg column identity remains authoritative in its source schema.
        revision = ready("logical")
        before = states()[-1]
        reused_before = {item["name"]: item["space"] for item in before["reused"]}
        call(
            "PATCH",
            "/tables/logical/schema",
            {
                "document_schemas": {
                    "row": {"schema": {"properties": {"extra": {"type": "string"}}}}
                }
            },
        )
        ready("logical", revision)
        after = states()[-1]
        reused_after = {item["name"]: item["space"] for item in after["reused"]}
        for name in ("text", "label_text", "dense_native", "sparse_native"):
            assert reused_after[name] == reused_before[name], name
        assert call(
            "POST",
            "/sql",
            {"statement": "SELECT id, extra FROM logical ORDER BY id LIMIT 1"},
        )["rows"] == [[str(base), "source-extra-0"]]
        assert normalize(
            call("POST", "/tables/logical/query", label_query)
        ) == normalize(expected)
        failed = False
    finally:
        server.stop(test_failed=failed)


def test_logical_identity_mixed_parquet_decimal_precision(tmp_path):
    """Optional identity accepts compatible decimal types across physical files."""
    from decimal import Decimal

    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    root = tmp_path / "lake"
    objects = root / "buckets" / "antfly" / "objects"
    objects.mkdir(parents=True)
    expected = {}
    for part, precision in enumerate((18, 20)):
        ids = list(range(part * 65, (part + 1) * 65))
        price = Decimal("90071992547409.93" if part == 0 else "-123456789012345678.90")
        expected.update(dict.fromkeys(ids, price))
        path = tmp_path / f"part-{part}.parquet"
        pq.write_table(
            pa.table(
                {
                    "id": pa.array(ids, pa.int64()),
                    "body": pa.array(["needle"] * len(ids)),
                    "price": pa.array([price] * len(ids), pa.decimal128(precision, 2)),
                }
            ),
            path,
            row_group_size=17,
            write_page_index=True,
        )
        payload = path.read_bytes()
        (objects / path.name).write_bytes(
            b"AFOBJ001"
            + struct.pack("<QI", len(payload), 0)
            + hashlib.sha256(payload).hexdigest().encode()
            + payload
        )
    server = StandaloneAntflyServer(
        resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))),
        "127.0.0.1",
        0,
    )
    failed = True
    try:

        def call(method, path, body=None):
            response = requests.request(
                method,
                server.api_url + path,
                json=body,
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=60,
            )
            assert response.ok, response.text + server.debug_logs()
            return response.json(parse_float=Decimal) if response.content else None

        call(
            "POST",
            "/tables/decimals",
            {
                "schema": {
                    "storage_mode": "relational",
                    "base_source": {
                        "kind": "external",
                        "table_id": "decimals",
                        "format": "parquet",
                        "uri": root.as_uri(),
                        "row_identity": {"key_columns": ["id"]},
                    },
                    "default_type": "row",
                    "document_schemas": {
                        "row": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": False,
                                "properties": {
                                    "id": {"type": "integer"},
                                    "body": {"type": "string"},
                                    "price": {
                                        "type": "number",
                                        "x-antfly-sql-type": "numeric",
                                    },
                                },
                            }
                        }
                    },
                    "relational_indexes": [
                        {
                            "name": "decimal_id",
                            "keys": [{"column": "id"}],
                            "include_columns": ["price"],
                        }
                    ],
                },
                "indexes": {"text": {"type": "full_text", "field": "body"}},
            },
        )
        deadline = time.monotonic() + 90
        while True:
            indexes = call("GET", "/tables/decimals/indexes")
            assert all(i["status"]["readiness_state"] != "failed" for i in indexes), (
                json.dumps(indexes) + server.debug_logs()
            )
            if all(i["status"]["milestones"]["queryable"]["reached"] for i in indexes):
                break
            assert time.monotonic() < deadline, (
                json.dumps(indexes) + server.debug_logs()
            )
            time.sleep(0.1)
        for restart in (False, True):
            if restart:
                server.restart()
            actual = {}
            # Keep each response below the SQL default of 128 result rows.
            for begin in (0, 65):
                result = call(
                    "POST",
                    "/sql",
                    {
                        "statement": f"SELECT id, price FROM decimals WHERE id >= {begin} AND id < {begin + 65} ORDER BY id LIMIT 65"
                    },
                )
                actual.update(
                    {int(row[0]): Decimal(str(row[1])) for row in result["rows"]}
                )
            assert actual == expected
            result = call(
                "POST",
                "/tables/decimals/query",
                {
                    "full_text_search": {"match": "needle", "field": "body"},
                    "full_text_index": "text",
                    "filter_query": {"term": {"path": "/id", "value": 66}},
                    "fields": ["id", "price"],
                },
            )
            hits = result["responses"][0]["hits"]["hits"]
            assert len(hits) == 1, result
            assert hits[0]["_source"]["id"] == 66
            assert Decimal(str(hits[0]["_source"]["price"])) == expected[66]
        failed = False
    finally:
        server.stop(test_failed=failed)


def test_parquet_covering_search_preserves_declared_type(tmp_path):
    """Adding a covering index cannot change physical _type values or nulls."""
    if not os.environ.get("ANTFLY_E2E_FULL_LAKE"):
        pytest.importorskip("pyarrow")
    import pyarrow as pa
    import pyarrow.parquet as pq

    root = tmp_path / "lake"
    objects = root / "buckets" / "antfly" / "objects"
    objects.mkdir(parents=True)
    path = tmp_path / "types.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"id": 1, "body": "needle story", "_type": "story"},
                {"id": 2, "body": "needle comment", "_type": "comment"},
                {"id": 3, "body": "needle missing", "_type": None},
            ]
        ),
        path,
        row_group_size=2,
        write_page_index=True,
    )
    payload = path.read_bytes()
    (objects / path.name).write_bytes(
        b"AFOBJ001"
        + struct.pack("<QI", len(payload), 0)
        + hashlib.sha256(payload).hexdigest().encode()
        + payload
    )
    server = StandaloneAntflyServer(
        resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))),
        "127.0.0.1",
        0,
    )
    failed = True
    try:
        expected = {1: "story", 2: "comment", 3: None}
        for name, include in (
            ("physical", None),
            ("covered", ["body", "_type"]),
            ("fallback", ["body"]),
        ):
            schema = {
                "storage_mode": "relational",
                "base_source": {
                    "kind": "external",
                    "table_id": "type-source",
                    "format": "parquet",
                    "uri": root.as_uri(),
                },
                "default_type": "story",
                "document_schemas": {
                    "story": {
                        "schema": {
                            "type": "object",
                            "additionalProperties": False,
                            "properties": {
                                "id": {"type": "integer"},
                                "body": {"type": "string"},
                                "_type": {"type": "string"},
                            },
                        }
                    }
                },
            }
            if include is not None:
                schema["relational_indexes"] = [
                    {
                        "name": f"{name}_id_idx",
                        "keys": [{"column": "id"}],
                        "include_columns": include,
                    }
                ]
            response = requests.post(
                server.api_url + f"/tables/{name}",
                json={
                    "schema": schema,
                    "indexes": {"text": {"type": "full_text", "field": "body"}},
                },
                auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                timeout=60,
            )
            assert response.ok, response.text + server.debug_logs()
            deadline = time.monotonic() + 90
            while True:
                response = requests.post(
                    server.api_url + f"/tables/{name}/query",
                    json={
                        "full_text_search": {"match": "needle", "field": "body"},
                        "full_text_index": "text",
                        "fields": ["id", "_type"],
                        "limit": 10,
                    },
                    auth=("admin", AUTH_BOOTSTRAP_PASSWORD),
                    timeout=60,
                )
                if (
                    response.ok
                    or response.status_code not in (409, 503)
                    or time.monotonic() >= deadline
                ):
                    break
                time.sleep(0.1)
            assert response.ok, response.text + server.debug_logs()
            value = response.json()
            value = value.get("responses", [value])[0]
            hits = value["hits"]["hits"]
            assert {
                hit["_source"]["id"]: hit["_source"]["_type"] for hit in hits
            } == expected, response.text
        failed = False
    finally:
        server.stop(test_failed=failed)
