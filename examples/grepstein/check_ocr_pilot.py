#!/usr/bin/env python3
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

"""Check single-page /read evidence. Prints no page content."""

import argparse
import hashlib
import json
import re
from html.parser import HTMLParser
from pathlib import Path

ALIAS = "readers/document/ocr-"
ROLES = ("fast", "accurate", "fallback", "verifier")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def page(response):
    require(
        not response.get("error") and len(response["data"]) == 1, "expected one result"
    )
    item = response["data"][0]
    require(
        item.get("status") == "complete"
        and not item.get("error")
        and not item.get("truncated")
        and "unresolved_table_markup" not in (item.get("findings") or [])
        and item["text"].strip(),
        "incomplete page",
    )
    return item


class FlatTable(HTMLParser):
    """Require one explicit rectangular grid for a known flat source page."""

    def __init__(self, columns):
        super().__init__()
        self.columns = columns
        self.stack = []
        self.rows = self.cells = self.tables = 0

    def handle_starttag(self, tag, attrs):
        parent = self.stack[-1] if self.stack else None
        if tag == "table":
            self.tables += 1
            require(self.tables == 1, "unexpected table")
        elif tag in ("thead", "tbody", "tfoot"):
            require(parent == "table", "unexpected table section")
        elif tag == "tr":
            require(
                parent in ("thead", "tbody", "tfoot", "table"), "unexpected table row"
            )
            self.cells = 0
        elif tag in ("th", "td"):
            require(parent == "tr", "unexpected table cell")
            require(
                all(k not in ("rowspan", "colspan") or v == "1" for k, v in attrs),
                "merged table cell",
            )
            self.cells += 1
        else:
            return
        self.stack.append(tag)

    def handle_endtag(self, tag):
        if tag not in ("table", "thead", "tbody", "tfoot", "tr", "th", "td"):
            return
        require(self.stack and self.stack.pop() == tag, "unbalanced table")
        if tag == "tr":
            if self.columns is None:
                self.columns = self.cells
            require(
                self.cells > 0 and self.cells == self.columns, "unexpected table width"
            )
            self.rows += 1


def audit(response):
    """Return positions to inspect in a saved /read image batch."""
    items = response.get("data")
    require(
        isinstance(items, list) and items and not response.get("error"), "invalid batch"
    )
    for position, item in enumerate(items):
        try:
            text = page({"data": [item]})["text"]
            if re.search(r"<table(?=[\s>])", text, re.I):
                grid = FlatTable(None)
                grid.feed(text)
                grid.close()
                require(not grid.stack and grid.rows, "unexpected table structure")
        except ValueError as exc:
            yield {"position": position, "reason": str(exc)}


def check(image, response, required, rows=0, columns=0):
    item = page(response)
    digest = hashlib.sha256(image).hexdigest()
    doc = response["document"]
    require(
        response["model"] == "antfly/grepstein-ocr" and doc["status"] == "complete",
        "wrong or incomplete coordinator",
    )
    require(
        len(doc["sources"]) == 1 and doc["sources"][0]["sha256"] == digest,
        "source does not match the submitted image",
    )
    identities = {m["model"]: m["identity"] for m in doc["models"]}
    require(
        len(doc["models"]) == len(ROLES)
        and set(identities) == {ALIAS + r for r in ROLES}
        and len(set(identities.values())) == len(ROLES)
        and all(re.fullmatch("[0-9a-f]{64}", v) for v in identities.values()),
        "missing or duplicated reader identity",
    )
    usage = response["usage"]
    require(
        usage["completed_pages"] == usage["visited_pages"] == 1
        and usage["physical_model_calls"] >= 1,
        "missing page accounting",
    )
    text = item["text"]
    require(all(value in text for value in required), "missing expected page content")
    if rows or columns:
        require(rows > 0 and columns > 0, "expected positive table dimensions")
        grid = FlatTable(columns)
        grid.feed(text)
        grid.close()
        require(not grid.stack and grid.rows == rows, "unexpected table structure")
    events = response["events"]
    require(
        any(e["phase"] == "reading" and e["model"] == ALIAS + "fast" for e in events),
        "missing fast pass",
    )
    model = item["model"]
    require(model in {ALIAS + r for r in ROLES[:3]}, "unexpected producer")
    actions = [e["action"] for e in events if e["phase"] == "decision"]
    if model != ALIAS + "fast":
        require(
            model.removeprefix(ALIAS) in actions
            and usage["physical_model_calls"] >= 3
            and any(
                e["phase"] == "verification" and e["model"] == model for e in events
            ),
            "missing replacement evidence",
        )
    return dict(
        image_sha256=digest,
        runtime=doc["runtime_version"],
        calls=usage["physical_model_calls"],
        actions=actions,
        producer=model,
        characters=len(text),
        definition=doc["definition_sha256"],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--audit",
        type=Path,
        nargs="+",
        help="Screen saved image responses for manual review",
    )
    parser.add_argument("image", type=Path, nargs="?")
    parser.add_argument("response", type=Path, nargs="?")
    parser.add_argument("--require", action="append")
    parser.add_argument("--rows", type=int, default=0)
    parser.add_argument("--columns", type=int, default=0)
    args = parser.parse_args()
    if args.audit:
        if args.image or args.response or args.require or args.rows or args.columns:
            parser.error("--audit takes only saved response paths")
        flagged = False
        for path in args.audit:
            for finding in audit(json.loads(path.read_text())):
                print(json.dumps({"file": str(path), **finding}))
                flagged = True
        raise SystemExit(int(flagged))
    if not args.image or not args.response or not args.require:
        parser.error("qualification requires image, response and --require")
    print(
        json.dumps(
            check(
                args.image.read_bytes(),
                json.loads(args.response.read_text()),
                args.require,
                args.rows,
                args.columns,
            )
        )
    )
