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

"""Prepare a conditional transaction or grep binding for reviewed fragments of an incomplete PDF."""

import argparse
import hashlib
import json
import math
from pathlib import Path
import re
import sys


def canonical(value):
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()


def prepare(record, review, pdf, *, manifest=None):
    if set(review) != {"document", "source_version", "page", "reviewer", "fragments"}:
        raise ValueError(
            "expected document, source_version, page, reviewer and fragments"
        )
    doc = record["document"]
    key = record["id"]
    version = doc["version"]
    if not isinstance(record["row_version"], str) or not re.fullmatch(
        r"[1-9][0-9]*", record["row_version"]
    ):
        raise ValueError("expected the X-Antfly-Version from the source lookup")
    if not isinstance(record["table"], str) or not record["table"].strip():
        raise ValueError("missing physical source table")
    if not key or review["document"] != key or review["source_version"] != version:
        raise ValueError("review belongs to a different source record or version")
    if doc["mime_type"] != "application/pdf" or not re.fullmatch(
        r"[0-9a-f]{64}:[1-9][0-9]*", version
    ):
        raise ValueError(
            "expected a published PDF with a content hash and GCS generation"
        )
    with pdf.open("rb") as fp:
        if fp.read(5) != b"%PDF-":
            raise ValueError("expected PDF bytes")
        fp.seek(0)
        digest = hashlib.sha256()
        for block in iter(lambda: fp.read(1024 * 1024), b""):
            digest.update(block)
        if digest.hexdigest() != version.split(":")[0]:
            raise ValueError("review PDF differs from the published window")
    meta = doc["metadata"]
    first, last = meta["page_start"], meta["page_end"]
    if first == last == 0:
        first, last = 1, meta["original_pages"]
    page = review["page"]
    if (
        type(page) is not int
        or not 1 <= first <= page <= last <= meta["original_pages"]
    ):
        raise ValueError("original page lies outside the published window")
    reviewer = review["reviewer"]
    if (
        not isinstance(reviewer, str)
        or not reviewer.strip()
        or len(reviewer) > 256
        or (manifest is not None and len(reviewer.encode("utf-8")) > 256)
    ):
        raise ValueError(
            "expected the person or review process responsible for these readings"
        )
    fragments = review["fragments"]
    if (
        not isinstance(fragments, list)
        or len(fragments) > 256
        or (not fragments and manifest is None)
    ):
        raise ValueError(
            "expected up to 256 reviewed fragments (withdrawal requires a native manifest)"
        )
    lines, regions = [], []
    end = 0
    for fragment in fragments:
        if set(fragment) != {"text", "bbox"}:
            raise ValueError("each reviewed fragment needs text and bbox")
        line, box = fragment["text"], fragment["bbox"]
        if (
            not isinstance(line, str)
            or not line.strip()
            or any(ord(c) < 32 for c in line)
        ):
            raise ValueError("each fragment must be a single legible line")
        if (
            not isinstance(box, list)
            or len(box) != 4
            or not all(
                type(v) in (float, int) and math.isfinite(v) and 0 <= v <= 1
                for v in box
            )
            or box[0] >= box[2]
            or box[1] >= box[3]
        ):
            raise ValueError("expected a nonempty normalized top-left page rectangle")
        start = end + bool(lines)
        end = start + len(line.encode())
        if end > 64 * 1024:
            raise ValueError("page review exceeds 64 KiB")
        regions.append({"span": [start, end], "bbox": box})
        lines.append(line)
    location = {
        "page_number": page - first + 1,
        "original_page": page,
        "coverage": "partial",
        "reviewer": reviewer,
        "source_version": version,
        "coordinate_space": "normalized_display_top_left",
        "regions": regions,
    }
    value = {"text": "\n".join(lines), "location": location}
    # Revisions cannot alias, even if the source is later rolled back. The
    # transaction's read fence serializes corrections to the same page.
    path = f"ocr_reviews.v{hashlib.sha256(version.encode()).hexdigest()}.p{page}"
    if manifest is not None:
        if (
            manifest.get("document_id") != key
            or not manifest.get("artifact_name")
            or manifest.get("merge_status") != "converged"
            or type(manifest.get("generation")) is not int
            or manifest["generation"] < 1
            or not isinstance(manifest.get("source_fingerprint"), str)
            or not manifest["source_fingerprint"]
        ):
            raise ValueError(
                "expected this source's converged document artifact manifest"
            )
        path = f"_artifacts.{manifest['artifact_name']}"
        seed = {
            "repair": {
                "generation": manifest["generation"],
                "source_fingerprint": manifest["source_fingerprint"],
            },
            "units": [
                {
                    "page_number": location["page_number"],
                    "review": {
                        "pdf_sha256": version.split(":")[0],
                        "reviewer": reviewer,
                        "fragments": fragments,
                    },
                }
            ],
        }
        return {
            "sync_level": "write",
            "transforms": [
                {
                    "key": key,
                    "expected_version": record["row_version"],
                    "operations": [
                        {"op": "$set", "path": path, "value": {"value": seed}}
                    ],
                }
            ],
        }, path
    batch = {
        "transforms": [
            {
                "key": key,
                "upsert": False,
                "operations": [{"op": "$set", "path": path, "value": value}],
            }
        ],
    }
    return {
        "sync_level": "write",
        "tables": {record["table"]: batch},
        "read_set": [
            {"table": record["table"], "key": key, "version": record["row_version"]}
        ],
    }, path


def with_review_binding(config, record, review, path):
    parent = next(t for t in config["tables"] if t["name"] == "grepstein")
    key = record["id"]
    name = "review-" + hashlib.sha256(canonical([key, review["page"]])).hexdigest()
    if parent.get("table", parent["name"]) != record["table"]:
        raise ValueError("grep binding selects a different table")
    if (
        parent["fields"]["revision"] != "version"
        or parent["fields"]["permissions"] != "permissions"
    ):
        raise ValueError(
            "expected the published PDF revision and permissions field mappings"
        )
    scope = {"ids": [key]}
    if parent.get("source_filter") is not None:
        scope = {"conjuncts": [parent["source_filter"], scope]}
    binding = {
        **parent,
        "name": name,
        "source_filter": scope,
        "table": parent.get("table", parent["name"]),
        "scan_only": True,
        "expected_source_revision": review["source_version"],
        "streams": [
            {
                "name": "reviewed",
                "boundary": "record",
                "field": path + ".text",
                "location_field": path + ".location",
                "purpose": "reviewed-fragment",
                "default": True,
            }
        ],
    }
    binding.pop("alias", None)
    return {
        **config,
        "tables": [t for t in config["tables"] if t["name"] != name] + [binding],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "record",
        type=Path,
        help="current source lookup wrapped with table, id, row_version and document",
    )
    parser.add_argument(
        "pdf", type=Path, help="original bytes of the published PDF window"
    )
    parser.add_argument("review", type=Path)
    outputs = parser.add_mutually_exclusive_group()
    outputs.add_argument(
        "--native-manifest",
        type=Path,
        help="produce a conditional artifact seed batch for this published manifest",
    )
    outputs.add_argument(
        "--grep-config",
        type=Path,
        help="emit an extended binding instead of a transaction",
    )
    args = parser.parse_args()
    try:
        record, review = (json.loads(p.read_text()) for p in (args.record, args.review))
        manifest = (
            json.loads(args.native_manifest.read_text())
            if args.native_manifest
            else None
        )
        batch, path = prepare(record, review, args.pdf, manifest=manifest)
        result = (
            with_review_binding(
                json.loads(args.grep_config.read_text()), record, review, path
            )
            if args.grep_config
            else batch
        )
    except (OSError, ValueError, KeyError, TypeError, StopIteration) as exc:
        parser.error(f"invalid review inputs: {exc}")
    json.dump(result, sys.stdout, ensure_ascii=False, indent=2)
    print()


if __name__ == "__main__":
    main()
