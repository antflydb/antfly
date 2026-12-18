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


class InvalidEvidence(ValueError):
    """A diagnostic that contains no response content."""


def require(ok, reason):
    if not ok:
        raise InvalidEvidence(reason)


def page(response):
    require(
        isinstance(response, dict)
        and not response.get("error")
        and isinstance(response.get("data"), list)
        and len(response["data"]) == 1,
        "expected one result",
    )
    item = response["data"][0]
    require(
        isinstance(item, dict)
        and item.get("status") == "complete"
        and not item.get("error")
        and not item.get("truncated")
        and isinstance(item.get("findings") or [], list)
        and "unresolved_table_markup" not in (item.get("findings") or [])
        and isinstance(item.get("text"), str)
        and item["text"].replace("\ufeff", "").replace("\u200b", "").strip(),
        "incomplete page",
    )
    return item


class FlatTable(HTMLParser):
    """Require one explicit rectangular grid for a known flat source page."""

    def __init__(self, columns):
        super().__init__()
        self.columns = columns
        self.stack = []
        self.layout = []
        self.grid = []
        self.words = []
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
            self.grid.append([])
        elif tag in ("th", "td"):
            require(parent == "tr", "unexpected table cell")
            require(
                all(k not in ("rowspan", "colspan") or v == "1" for k, v in attrs),
                "merged table cell",
            )
            self.cells += 1
            self.grid[-1].append("")
        else:
            require(tag == "br", "unsupported HTML markup")
            if parent in ("td", "th"):
                self.grid[-1][-1] += " "
            return
        self.stack.append(tag)
        self.layout.append(tag)

    def handle_data(self, data):
        words = data.split()
        if words and self.stack:
            require(self.stack[-1] in ("td", "th"), "text outside table cell")
            self.layout.append(tuple(words))
        if self.stack and self.stack[-1] in ("td", "th"):
            self.grid[-1][-1] += data
        self.words.extend(words)

    def handle_endtag(self, tag):
        if tag not in ("table", "thead", "tbody", "tfoot", "tr", "th", "td"):
            return
        require(self.stack and self.stack.pop() == tag, "unbalanced table")
        self.layout.append("/" + tag)
        if tag == "tr":
            if self.columns is None:
                self.columns = self.cells
            require(
                self.cells > 0 and self.cells == self.columns, "unexpected table width"
            )
            self.rows += 1


def markdown_fields(line):
    body = line.strip().removeprefix("|")
    fields = []
    start = i = 0
    while i < len(body):
        if body[i] == "\\":
            i += 2
            continue
        if body[i] == "|":
            fields.append(body[start:i].strip())
            start = i + 1
        i += 1
    if start < len(body) or not fields:
        fields.append(body[start:].strip())
    return fields


def prose_words(lines):
    for line in lines:
        yield from re.sub(r"^#{1,6}[ \t]+", "", line).split()


def markdown_tables(text, words=None):
    """Check widths and preserve cell boundaries for comparisons."""
    tables = []
    lines = text.splitlines()
    last = 0
    i = 0
    while i + 1 < len(lines):
        header = lines[i].strip()
        i += 1
        fence = re.match(r"^(\x60{3,}|~{3,})", header)
        if fence:
            while i < len(lines) and not lines[i].strip().startswith(fence[0]):
                i += 1
            i += 1
            continue
        if "|" not in header:
            continue
        if not lines[i].strip():
            continue
        divider = markdown_fields(lines[i])
        if not all(re.fullmatch(r":?-+:?", cell) for cell in divider):
            continue
        start = i - 1
        width = len(divider)
        table = [markdown_fields(header)]
        tables.append(table)
        require(len(table[0]) == width, "unexpected Markdown header width")
        i += 1
        while i < len(lines):
            row = lines[i].strip()
            if not row or re.match(
                r"^(?:>|#{1,6}(?:\s|$)|[-+*](?:\s|$)|-{3,}$|\*{3,}$|_{3,}$|\d{1,9}[.)]\s|!\[[^\]]+\]\(\s*\d+\s*(?:,\s*\d+\s*){3}\)$|\x60{3}|~~~|<table(?=[\s>/]|$))",
                row,
                re.IGNORECASE,
            ):
                break
            fields = markdown_fields(row)
            require(len(fields) == width, "unexpected Markdown row width")
            table.append(fields)
            i += 1
        if words is not None:
            words.extend(prose_words(lines[last:start]))
            words.extend(
                word for fields in table for field in fields for word in field.split()
            )
            last = i
    if words is not None:
        words.extend(prose_words(lines[last:]))
    return tables


def flat_grid(text, columns=None):
    grid = FlatTable(columns)
    if re.search(r"<table(?=[\s>/]|$)", text, re.IGNORECASE):
        try:
            grid.feed(text)
            grid.close()
        except InvalidEvidence:
            raise
        except (AssertionError, ValueError, OverflowError):
            raise InvalidEvidence("invalid HTML table") from None
        require(not grid.stack and grid.rows, "unexpected table structure")
    return grid


def score_grid(image, response, reference):
    """Compare a single flat table by position. Never emit cell content."""
    digest = hashlib.sha256(image).hexdigest()
    require(
        isinstance(reference, dict) and reference.get("image_sha256") == digest,
        "reference image mismatch",
    )
    expected = reference.get("cells")
    require(
        isinstance(expected, list)
        and expected
        and all(
            isinstance(row, list)
            and row
            and len(row) == len(expected[0])
            and all(cell is None or isinstance(cell, str) for cell in row)
            for row in expected
        ),
        "invalid reference grid",
    )
    text = page(response)["text"]
    bound = source_hash(response)
    require(bound is None or bound == digest, "response image mismatch")
    tables = markdown_tables(text)
    html = flat_grid(text)
    require(len(tables) + html.tables == 1, "expected a single table")
    actual = html.grid if html.tables else tables[0]
    require(
        len(actual) == len(expected) and len(actual[0]) == len(expected[0]),
        "table dimensions differ",
    )
    checked = mismatches = 0
    for row, values in zip(expected, actual, strict=True):
        for label, value in zip(row, values, strict=True):
            if label is None:
                continue
            checked += 1
            mismatches += label.split() != value.split()
    require(checked > 0, "reference has no checked cells")
    total = len(expected) * len(expected[0])
    return {
        "image_sha256": digest,
        "response_bound": bound is not None,
        "checked": checked,
        "unchecked": total - checked,
        "mismatches": mismatches,
        "exact": bound is not None and checked == total and mismatches == 0,
    }


def comparison_view(text):
    # Keep plain text (including literal redaction markers) out of HTMLParser.
    words = []
    tables = markdown_tables(text, words)
    grid = flat_grid(re.sub(r"^#{1,6}[ \t]+", "", text, flags=re.MULTILINE))
    require(not (tables and grid.tables), "mixed table markup")
    if grid.tables:
        return grid.words, grid.layout
    return words, tables


def source_hash(response):
    doc = response.get("document")
    if not doc:
        return None
    require(
        isinstance(doc, dict) and doc.get("status") == "complete", "incomplete document"
    )
    sources = doc.get("sources")
    require(
        isinstance(sources, list)
        and len(sources) == 1
        and isinstance(sources[0], dict),
        "invalid sources",
    )
    digest = sources[0].get("sha256")
    require(
        isinstance(digest, str) and re.fullmatch("[0-9a-f]{64}", digest),
        "invalid source hash",
    )
    return digest


def compare(candidate, verifier):
    try:
        left, right = (page(response)["text"] for response in (candidate, verifier))
        a, b = source_hash(candidate), source_hash(verifier)
        if a and b and a != b:
            return "needs_review"
        left_words, left_layout = comparison_view(left)
        right_words, right_layout = comparison_view(right)
    except ValueError:
        return "needs_review"
    if left.strip(" \t\r\n") == right.strip(" \t\r\n"):
        return "exact_text"
    if not left_words or left_words != right_words:
        return "different_text"
    if left_layout != right_layout:
        return "same_words_different_cells"
    return "same_words_and_cells"


def audit(response):
    """Return positions to inspect in a saved /read image batch."""
    items = response.get("data") if isinstance(response, dict) else None
    require(
        isinstance(items, list) and items and not response.get("error"), "invalid batch"
    )
    for position, item in enumerate(items):
        try:
            if isinstance(item, dict) and (
                item.get("status") == "truncated" or item.get("truncated")
            ):
                text = item.get("text")
                tail = text[-512:].encode()[-512:] if isinstance(text, str) else b""
                if len(tail) == 512 and any(
                    tail[n:] == tail[:-n] for n in range(1, 65)
                ):
                    raise InvalidEvidence(
                        "truncated with repeating suffix, review orientation and crops"
                    )
            text = page({"data": [item]})["text"]
            markdown_tables(text)
            flat_grid(text)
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
        source_hash(response) == digest,
        "source does not match the submitted image",
    )
    identities = {m["model"]: m["identity"] for m in doc["models"]}
    roles = ROLES[:2] if len(doc["models"]) == 2 else ROLES
    require(
        len(doc["models"]) == len(roles)
        and set(identities) == {ALIAS + r for r in roles}
        and len(set(identities.values())) == len(roles)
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
    markdown = markdown_tables(text)
    require(
        required and all(value.strip() and value in text for value in required),
        "missing expected page content",
    )
    grid = flat_grid(text, columns or None)
    if rows or columns:
        require(rows > 0 and columns > 0, "expected positive table dimensions")
        require(not grid.stack and grid.rows == rows, "unexpected table structure")
    events = [e for e in response["events"] if e.get("region_id") is None]
    require(
        any(e["phase"] == "reading" and e["model"] == ALIAS + "fast" for e in events),
        "missing fast pass",
    )
    model = item["model"]
    require(model in {ALIAS + r for r in ROLES[:3]}, "unexpected producer")
    actions = [e["action"] for e in events if e["phase"] == "decision"]
    require(
        all(
            action in ("accept", "accurate", "fallback", "table", "unresolved")
            for action in actions
        ),
        "unexpected decision",
    )
    require(
        re.fullmatch("[0-9a-f]{64}", doc["definition_sha256"])
        and re.fullmatch(r"[A-Za-z0-9.+_-]{1,128}", doc["runtime_version"]),
        "invalid coordinator version",
    )
    if model == ALIAS + "fast":
        require(
            "accept" in actions and any(e["phase"] == "accepted" for e in events),
            "missing fast acceptance",
        )
    if len(roles) == 2:
        require(model in identities, "producer missing from reader definitions")
        if model == ALIAS + "fast":
            require(
                not (grid.rows or markdown or item.get("tables")), "missing table retry"
            )
        expected = [("reading", ALIAS + "fast")]
        if model == ALIAS + "accurate":
            expected.extend([("decision", "accurate"), ("reading", model)])
        expected.extend([("decision", "accept"), ("accepted", None)])
        # The executor accepts the selection. The service can then report
        # completion of that same page before completing the document.
        if [e["phase"] for e in events[-3:]] == ["accepted", "accepted", "complete"]:
            selection, completion, terminal = events[-3:]
            source = doc["sources"][0].get("id")
            require(
                source
                and all(
                    e.get("source_id") == source
                    and e.get("page_number") == 1
                    and all(e.get(k) is None for k in ("action", "model", "finding"))
                    for e in (selection, completion)
                )
                and selection.get("status") is None
                and completion.get("status") == terminal.get("status") == "complete",
                "invalid page completion",
            )
            expected.append(("accepted", None))
        observed = [
            (
                e["phase"],
                e.get("action")
                if e["phase"] == "decision"
                else e.get("model")
                if e["phase"] == "reading"
                else None,
            )
            for e in events
            if e["phase"]
            in ("reading", "decision", "accepted", "unresolved", "verification")
        ]
        require(
            model in identities
            and observed == expected
            and usage["physical_model_calls"]
            == (2 if model == ALIAS + "accurate" else 1),
            "invalid full-page selection",
        )
    elif model != ALIAS + "fast":
        # A verification event is emitted before the verifier runs. A later
        # rejection must invalidate that attempt, even when another model succeeds.
        state = None
        for event in events:
            phase = event["phase"]
            if phase == "reading" and event.get("model") == ALIAS + "fast":
                state = "read"
            elif phase == "decision" and state is not None:
                state = (
                    "selected"
                    if event.get("action") == model.removeprefix(ALIAS)
                    else "read"
                )
            elif (
                phase == "verification"
                and state == "selected"
                and event.get("model") == model
            ):
                state = "verified"
            elif phase == "unresolved" and event.get("model") in (None, model):
                state = "read" if state else None
            elif phase == "accepted" and state == "verified":
                state = "accepted"
        require(
            usage["physical_model_calls"] >= 3 and state == "accepted",
            "missing replacement evidence",
        )
    return {
        "image_sha256": digest,
        "runtime": doc["runtime_version"],
        "calls": usage["physical_model_calls"],
        "actions": actions,
        "producer": model,
        "characters": len(text),
        "definition": doc["definition_sha256"],
    }


def load_response(path):
    try:
        return json.loads(path.read_bytes())
    except (ValueError, RecursionError, OSError):
        return None


def score_content(image, response, reference):
    """Score independent labels. Return counts only, never source or candidate text."""
    digest = hashlib.sha256(image).hexdigest()
    require(
        isinstance(reference, dict)
        and reference.get("image_sha256") == digest
        and source_hash(response) == digest,
        "content image mismatch",
    )
    for key in ("reviewer", "source_generation", "transcript"):
        require(
            isinstance(reference.get(key), str) and reference[key].strip(),
            "missing reviewed content",
        )
    expected = reference["transcript"]
    actual = page(response)["text"]
    from collections import Counter

    omitted = Counter(expected.split()) - Counter(actual.split())
    added = Counter(actual.split()) - Counter(expected.split())
    identifiers = reference.get("identifiers", [])
    barcodes = reference.get("barcodes", [])
    for items in (identifiers, barcodes):
        require(
            isinstance(items, list)
            and all(isinstance(v, str) and v and v.strip() == v for v in items),
            "invalid identifier evidence",
        )

    def contains(text, value):
        return bool(re.search(r"(?<!\w)" + re.escape(value) + r"(?!\w)", text))

    require(all(contains(expected, v) for v in identifiers), "unbound identifier")
    conflicts = sum(not contains(actual, v) for v in barcodes)
    marker = reference.get("redaction_marker", "[REDACTED]")
    require(isinstance(marker, str) and marker.strip(), "invalid marker")
    return {
        "literal_exact": expected == actual,
        "omitted_tokens": omitted.total(),
        "added_tokens": added.total(),
        "identifier_count": len(identifiers),
        "identifier_matches": sum(contains(actual, v) for v in identifiers),
        "identifier_disagreement": conflicts,
        "missing_redactions": max(0, expected.count(marker) - actual.count(marker)),
        "exact": expected == actual and not conflicts,
    }


def main():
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
    parser.add_argument("--reference-grid", type=Path)
    parser.add_argument("--rows", type=int)
    parser.add_argument("--columns", type=int)
    parser.add_argument(
        "--compare",
        nargs=2,
        action="append",
        type=Path,
        metavar=("CANDIDATE", "VERIFIER"),
        help="Compare paired single-image responses for the same input",
    )
    parser.add_argument("--reference-content", type=Path)
    args = parser.parse_args()
    if args.reference_content:
        if (
            not args.image
            or not args.response
            or any(
                x is not None
                for x in (
                    args.audit,
                    args.compare,
                    args.require,
                    args.reference_grid,
                    args.rows,
                    args.columns,
                )
            )
        ):
            parser.error("--reference-content takes only an image and response")
        try:
            report = score_content(
                args.image.read_bytes(),
                load_response(args.response),
                load_response(args.reference_content),
            )
        except InvalidEvidence as exc:
            parser.error(str(exc))
        print(json.dumps(report))
        raise SystemExit(int(not report["exact"]))
    if args.reference_grid:
        if (
            not args.image
            or not args.response
            or args.compare
            or args.audit
            or args.require
            or args.rows is not None
            or args.columns is not None
        ):
            parser.error("--reference-grid takes only an image and response")
        try:
            report = score_grid(
                args.image.read_bytes(),
                load_response(args.response),
                load_response(args.reference_grid),
            )
        except InvalidEvidence as exc:
            parser.error(str(exc))
        print(json.dumps(report))
        raise SystemExit(int(not report["exact"]))
    if (args.rows is not None or args.columns is not None) and min(
        args.rows or 0, args.columns or 0
    ) <= 0:
        parser.error("supply both positive dimensions or neither")
    if args.compare:
        if (
            args.audit
            or args.image
            or args.response
            or args.require
            or args.rows
            or args.columns
        ):
            parser.error("--compare takes only paired response paths")
        counts = {}
        for pair in args.compare:
            result = compare(*(load_response(path) for path in pair))
            counts[result] = counts.get(result, 0) + 1
        print(json.dumps({"pairs": len(args.compare), "counts": counts}))
        raise SystemExit(0)
    if args.audit:
        if args.image or args.response or args.require or args.rows or args.columns:
            parser.error("--audit takes only saved response paths")
        flagged = False
        for path in args.audit:
            try:
                for finding in audit(load_response(path)):
                    print(json.dumps({"file": str(path), **finding}))
                    flagged = True
            except InvalidEvidence as exc:
                print(json.dumps({"file": str(path), "reason": str(exc)}))
                flagged = True
        raise SystemExit(int(flagged))
    if not args.image or not args.response or not args.require:
        parser.error("qualification requires image, response and --require")
    print(
        json.dumps(
            check(
                args.image.read_bytes(),
                load_response(args.response),
                args.require,
                args.rows,
                args.columns,
            )
        )
    )


if __name__ == "__main__":
    try:
        main()
    except InvalidEvidence as exc:
        raise SystemExit(str(exc)) from None
    except (KeyError, AttributeError, TypeError, ValueError, OSError):
        raise SystemExit("Invalid pilot input or response") from None
