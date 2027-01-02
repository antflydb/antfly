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

"""Shared graph and document schema for embedded storage checks."""


def seed_graph(db):
    db.sql("CREATE TABLE docs (id TEXT,score BIGINT)")
    with db.open_table("docs") as table:
        table.add_index({"name": "links", "kind": "graph", "config_json": "{}"})
    db.graph_catalog_json(
        {
            "action": "put",
            "name": "g",
            "definition": {
                "labels": [{"name": name, "table": "docs"} for name in ("D", "Other")],
                "relationships": [
                    {"name": "R", "index": "links", "source_label": "D", "target_label": "D", "stored_type": "link"}
                ],
            },
        }
    )
