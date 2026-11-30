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
import json
import os
from contextlib import ExitStack
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import conftest as harness
import pytest
import requests

from helpers import start_http_server, wait_until


def read_units(query, key, expected):
    def ready():
        response = query(
            {
                "fields": [
                    "unit_id",
                    "text",
                    "source_path",
                    "tables",
                    "blocks",
                    "findings",
                    "extraction_warning",
                ],
                "hierarchy": {
                    "children": {
                        "parent": {"level": "source", "id": key},
                        "level": "unit",
                    }
                },
                "order_by": [{"field": "_hierarchy.position"}],
                "limit": 5,
            },
        )
        units = [hit["_source"] for hit in response["responses"][0]["hits"]["hits"]]
        return units if len(units) == expected else None

    return wait_until(ready, timeout_s=60, interval_s=0.2)


def test_document_table_units_retrieve_native_csv_and_workbook(stateful_api):
    api = stateful_api
    table = "inventory_files"
    api.create_table(table)
    api.put(
        f"/tables/{table}/artifacts/units/enrichment",
        {
            "kind": "asset",
            "field": "url",
            "content_type": "application/json",
            "producer_json": json.dumps(
                {
                    "type": "document_extraction",
                    "config": {
                        "source": {
                            "filename_field": "filename",
                            "content_type_field": "mime_type",
                        }
                    },
                }
            ),
        },
    )
    fixtures = Path(__file__).resolve().parents[2] / "lib/documents/src/testdata"
    inputs = {}
    for ext, mime in [
        ("csv", "text/csv; header=present"),
        ("xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
    ]:
        name = f"inventory.{ext}"
        data = base64.b64encode((fixtures / name).read_bytes()).decode()
        inputs[ext] = {
            "filename": name,
            "mime_type": mime,
            "url": f"data:{mime.split(';')[0]};base64,{data}",
        }
    inputs["html-cell"] = {
        "filename": "markup.csv",
        "mime_type": "text/csv",
        "url": "data:text/csv;base64,"
        + base64.b64encode(b"<html>,count\nA,4").decode(),
    }
    api.batch_write(table, inserts=inputs, sync_level="write")
    (markup,) = read_units(partial(api.query_table, table), "html-cell", 1)
    assert markup["tables"][0]["cells"][0]["text"] == "<html>"

    (csv,) = read_units(partial(api.query_table, table), "csv", 1)
    (grid,) = csv["tables"]
    assert (grid["origin"], grid["rows"], grid["columns"]) == ("native", 2, 4)
    assert [(c["column"], c["text"]) for c in grid["cells"] if c["row"] == 1] == [
        (0, "0012"),
        (1, 'Bolts, "large"\r\npack'),
        (2, ""),
        (3, ""),
    ]
    assert all(c["header"] for c in grid["cells"][:4])

    items, notes = read_units(partial(api.query_table, table), "xlsx", 2)
    assert [items["source_path"], notes["source_path"]] == ["Line Items", "Notes"]
    (grid,) = items["tables"]
    cells = {(c["row"], c["column"]): c for c in grid["cells"]}
    assert cells[0, 0]["column_span"] == 3
    assert (cells[6, 2]["text"], cells[6, 2]["value"]) == ("0012", 12)
    assert (cells[6, 5]["formula"], cells[6, 5]["value"]) == ("3*4", 12)
    assert cells[6, 6]["formula"] == "A2" and "value" not in cells[6, 6]
    assert [cells[row, 0]["shared_formula_id"] for row in (7, 8, 9)] == [0, 0, 0]
    assert cells[7, 0]["formula"] == "C8*2"
    assert cells[8, 0]["value"] == 12 and "formula" not in cells[8, 0]
    assert "value" not in cells[9, 0]
    assert "shared_formula_reference" in items["findings"]
    assert "Inventory" in items["text"]


@pytest.mark.skipif(
    not os.environ.get("ANTFLY_E2E_LIGHTON_MODEL"),
    reason="requires an installed LightOnOCR reader on the target server",
)
def test_stored_ocr_table_matches_live_reader(stateful_api):
    api = stateful_api
    table = "scanned_inventory"
    reader = {
        "provider": "antfly",
        "model": os.environ["ANTFLY_E2E_LIGHTON_MODEL"],
        "max_tokens": 512,
    }
    api.create_table(table)
    api.put(
        f"/tables/{table}/artifacts/units/enrichment",
        {
            "kind": "asset",
            "field": "url",
            "content_type": "application/json",
            "producer_json": json.dumps(
                {"type": "document_extraction", "config": {"ocr": {"reader": reader}}}
            ),
        },
    )
    image = (
        Path(__file__).resolve().parents[2]
        / "pkg/inference/scripts/qwen3vl/fixtures/ocr/landscape_table.png"
    )
    url = "data:image/png;base64," + base64.b64encode(image.read_bytes()).decode()
    api.batch_write(table, inserts={"scan": {"url": url}}, sync_level="write")
    (unit,) = read_units(partial(api.query_table, table), "scan", 1)
    response = api.s.post(
        api.url.removesuffix("/db/v1") + "/ai/v1/read",
        json={"model": reader["model"], "images": [{"url": url}], "max_tokens": 512},
        timeout=180,
    )
    response.raise_for_status()
    (page,) = response.json()["data"]
    assert page["status"] == "complete"
    (grid,) = page["tables"]
    assert (grid["rows"], grid["columns"], grid["origin"]) == (5, 3, "transcription")
    doc_response = api.s.post(
        api.url.removesuffix("/db/v1") + "/ai/v1/read",
        json={
            "model": reader["model"],
            "documents": [{"id": "scan", "url": url, "media_type": "image/png"}],
            "max_tokens": 512,
        },
        timeout=180,
    )
    doc_response.raise_for_status()
    (doc_page,) = doc_response.json()["data"]
    assert doc_page["status"] == "complete"
    for key in ("text", "tables", "blocks", "findings"):
        assert unit[key] == page[key] == doc_page[key]


@pytest.mark.e2e_resource("antfly_process")
def test_hosted_deployment_alias_matches_stored_ocr(tmp_path):
    fixtures = Path(__file__).resolve().parents[2] / "lib/documents/src/testdata"
    markup = (fixtures / "inventory-ocr.md").read_text().replace("Stock", "R&D &euro;5")
    models = []

    class Provider(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/v1/chat/completions":
                return self.send_error(404)
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            models.append(body["model"])
            choice = {
                "message": {"role": "assistant", "content": markup},
                "finish_reason": "stop",
            }
            payload = json.dumps({"choices": [choice]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_args):
            pass

    with ExitStack() as stack:
        provider = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Provider))
        thread = start_http_server(provider)
        stack.callback(thread.join)
        stack.callback(provider.shutdown)
        reader = {
            "provider": "openai",
            "model": "vendor-private-deployment",
            "base_url": f"http://127.0.0.1:{provider.server_port}/v1",
            "max_tokens": 512,
        }
        config = tmp_path / "config.json"
        config.write_text(
            json.dumps(
                {
                    "public_inference": {"enabled": True},
                    "readers": {"invoice-reader": reader},
                }
            )
        )
        server = harness.StandaloneAntflyServer(
            os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN)),
            "127.0.0.1",
            0,
            config_path=config,
        )
        stack.callback(server.stop)

        def call(method, path, body):
            response = requests.request(
                method, server.url + path, json=body, timeout=30
            )
            response.raise_for_status()
            return response.json()

        image = (
            Path(__file__).resolve().parents[2]
            / "pkg/inference/src/models/testdata/lightonocr3/invoice.png"
        )
        url = "data:image/png;base64," + base64.b64encode(image.read_bytes()).decode()
        (page,) = call(
            "POST",
            "/ai/v1/read",
            {
                "model": "readers/invoice-reader",
                "images": [{"url": url}],
            },
        )["data"]
        table = "/db/v1/tables/scans"
        call("POST", table, {"num_shards": 1})
        call(
            "PUT",
            table + "/artifacts/units/enrichment",
            {
                "kind": "asset",
                "field": "url",
                "content_type": "application/json",
                "producer_json": json.dumps(
                    {
                        "type": "document_extraction",
                        "config": {"ocr": {"reader": reader}},
                    }
                ),
            },
        )
        call(
            "POST",
            table + "/batch",
            {"inserts": {"scan": {"url": url}}, "sync_level": "write"},
        )
        (unit,) = read_units(partial(call, "POST", table + "/query"), "scan", 1)
        assert models == ["vendor-private-deployment"] * 2
        assert page["status"] == "complete" and len(page["tables"]) == 2
        assert page["tables"][0]["cells"][0]["text"] == "R&D €5"
        for field in ("text", "tables", "blocks", "findings"):
            assert page[field] == unit[field]
