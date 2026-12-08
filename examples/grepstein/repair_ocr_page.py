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

"""Run a reader on one page or its ordered crops and emit a reviewed-write candidate."""

import argparse
import base64
import json
import math
import os
import re
from pathlib import Path
import sys
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def box(value):
    if (
        not isinstance(value, list)
        or len(value) != 4
        or not all(type(x) in (float, int) and math.isfinite(x) for x in value)
        or value[0] >= value[2]
        or value[1] >= value[3]
    ):
        raise ValueError("expected a nonempty box in PDF page points")
    return value


def make_batch(plan, result):
    selector = plan["reader"]
    model, delimiter, revision = selector.rpartition("@")
    if delimiter and (not model or not revision):
        raise ValueError("invalid model revision")
    if result["model"] != selector:
        raise ValueError("unexpected reader in response")
    items = sorted(result["data"], key=lambda item: item["index"])
    images = plan["images"]
    if not images or [item["index"] for item in items] != list(range(len(images))):
        raise ValueError("missing, duplicate or unexpected reader result")
    text = []
    regions = []
    end = 0
    served_by = None
    evidence_sources = (
        ("verified_installation", "configured")
        if delimiter
        else ("verified_installation",)
    )
    for image, item in zip(images, items):
        # Raw-reader usage can estimate tokens from text. Only the per-item
        # terminal status can distinguish EOS from an exhausted output budget.
        if "status" not in item and "finish_reason" not in item:
            raise ValueError("reader omitted crop completion status")
        if item.get("status", "complete") != "complete" or item.get(
            "finish_reason", "stop"
        ) not in ("stop", "complete"):
            raise ValueError("incomplete OCR output")
        proof = item.get("reader_attribution")
        if proof is None and delimiter:
            identity = (model, revision)
        elif (
            not isinstance(proof, dict)
            or proof.get("revision_source") not in evidence_sources
            or not isinstance(proof.get("model"), str)
            or not proof["model"]
            or not isinstance(proof.get("revision"), str)
            or not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", proof["revision"])
        ):
            raise ValueError("reader omitted a verified serving revision")
        else:
            identity = (proof["model"], proof["revision"])
            if delimiter and identity[1] != revision:
                raise ValueError("reader served a different revision than requested")
        if served_by is not None and identity != served_by:
            raise ValueError("crops were served by different model revisions")
        served_by = identity
        line = item["text"].strip()
        if not line:
            raise ValueError("empty OCR output")
        start = end + int(bool(text))
        end = start + len(line.encode("utf-8"))
        text.append(line)
        if "bbox" in image:
            x0, y0, x1, y1 = box(image["bbox"])
            left, bottom, right, top = box(plan["page_bbox"])
            if not (left <= x0 < x1 <= right and bottom <= y0 < y1 <= top):
                raise ValueError("crop outside the published page box")
            regions.append({"span": [start, end], "bbox": image["bbox"]})
        elif len(images) != 1:
            raise ValueError("each crop needs its source-page bbox")
    page = {
        "page_number": plan["page_number"],
        "text": "\n".join(text),
        "reader_model": served_by[0],
        "reader_revision": served_by[1],
    }
    if regions:
        page.update(page_bbox=plan["page_bbox"], text_regions=regions)
    return {
        "sync_level": "write",
        "transforms": [
            {
                "key": plan["document"],
                "expected_version": str(plan["document_version"]),
                "operations": [
                    {
                        "op": "$set",
                        "path": "_artifacts." + plan["artifact"],
                        "value": {
                            "value": {
                                "repair": {
                                    "generation": plan["generation"],
                                    "source_fingerprint": plan["source_fingerprint"],
                                },
                                "units": [page],
                            }
                        },
                    }
                ],
            }
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("--read-url", required=True, help="full HTTPS /read URL")
    args = parser.parse_args()
    plan = json.loads(args.plan.read_text())
    url = urlsplit(args.read_url)
    if url.scheme != "https" or not url.hostname or url.username or url.password:
        parser.error(
            "--read-url must be an HTTPS endpoint without embedded credentials"
        )
    if not isinstance(plan.get("reader"), str) or not plan["reader"].strip():
        parser.error("reader must name a model")
    images = []
    for entry in plan["images"]:
        data = (args.plan.parent / entry["file"]).read_bytes()
        if not data.startswith(b"\x89PNG\r\n\x1a\n"):
            parser.error("expected a rendered PNG page or crop")
        images.append(
            {"url": "data:image/png;base64," + base64.b64encode(data).decode("ascii")}
        )
    body = {"model": plan["reader"], "images": images, "max_tokens": plan["max_tokens"]}
    headers = {"Content-Type": "application/json"}
    if token := os.environ.get("ANTFLY_INFERENCE_TOKEN"):
        headers["Authorization"] = "Bearer " + token
    request = Request(args.read_url, data=json.dumps(body).encode(), headers=headers)
    with build_opener(NoRedirect).open(request, timeout=600) as response:
        result = json.load(response)
    json.dump(make_batch(plan, result), sys.stdout, ensure_ascii=False, indent=2)
    print()


if __name__ == "__main__":
    main()
