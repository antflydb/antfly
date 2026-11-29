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
from pathlib import Path

from helpers import wait_until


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
    api.batch_write(table, inserts=inputs, sync_level="write")

    def read_units(key, expected):
        def ready():
            response = api.query_table(
                table,
                {
                    "fields": [
                        "unit_id",
                        "text",
                        "source_path",
                        "tables",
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

    (csv,) = read_units("csv", 1)
    (grid,) = csv["tables"]
    assert (grid["origin"], grid["rows"], grid["columns"]) == ("native", 2, 4)
    assert [(c["column"], c["text"]) for c in grid["cells"] if c["row"] == 1] == [
        (0, "0012"),
        (1, 'Bolts, "large"\r\npack'),
        (2, ""),
        (3, ""),
    ]
    assert all(c["header"] for c in grid["cells"][:4])

    items, notes = read_units("xlsx", 2)
    assert [items["source_path"], notes["source_path"]] == ["Line Items", "Notes"]
    (grid,) = items["tables"]
    cells = {(c["row"], c["column"]): c for c in grid["cells"]}
    assert cells[0, 0]["column_span"] == 3
    assert (cells[6, 2]["text"], cells[6, 2]["value"]) == ("0012", 12)
    assert (cells[6, 5]["formula"], cells[6, 5]["value"]) == ("3*4", 12)
    assert cells[6, 6]["formula"] == "A2" and "value" not in cells[6, 6]
    assert "Inventory" in items["text"]
