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

"""Bounded, page-oriented detection and grounded reading."""

import base64
import hashlib
import io
import json
import math
import re
from dataclasses import asdict, dataclass

from antfly.exceptions import InferenceAPIError

Box = tuple[int, int, int, int]


@dataclass(frozen=True)
class Detection:
    box: Box
    confidence: float
    polygon: tuple[tuple[int, int], ...] = ()


VISUAL = {"image", "header_image", "footer_image"}
LITERAL = {
    "text",
    "title",
    "list",
    "header",
    "footer",
    "page_number",
    "footnote",
    "caption",
    "formula",
    "code",
    "table",
    "aside_text",
}
MARK = re.compile(
    r"^!\[([a-z_]+\+?)\]\((\d{1,4}), *(\d{1,4}), *(\d{1,4}), *(\d{1,4})\)(?=\s|$)",
    re.MULTILINE | re.ASCII,
)


@dataclass(frozen=True)
class Block:
    label: str
    box: Box
    text: str
    origin: str
    model: str


def parse_grounding(raw, model, frame):
    """Project normalized reader coordinates into the original page's pixels."""
    if not raw or len(raw.encode()) > 262144:
        raise ValueError("empty or excessive grounding")
    markers = list(MARK.finditer(raw))
    if not markers or len(markers) > 1024 or raw[: markers[0].start()].strip():
        raise ValueError("unstructured grounding")
    left, top, right, bottom = frame
    blocks = []
    for i, m in enumerate(markers):
        label = m[1].removesuffix("+")
        x, y, u, v = map(int, m.groups()[1:])
        if not (0 <= x < u <= 1000 and 0 <= y < v <= 1000):
            raise ValueError("invalid grounding coordinates")
        text = raw[
            m.end() : markers[i + 1].start() if i + 1 < len(markers) else None
        ].strip()
        if not text or "![" in text or label not in LITERAL | VISUAL | {"chart"}:
            raise ValueError("ambiguous grounding")
        origin = (
            "literal"
            if label in LITERAL
            else "chart"
            if label == "chart"
            else "description"
        )
        box = (
            left + x * (right - left) // 1000,
            top + y * (bottom - top) // 1000,
            left + math.ceil(u * (right - left) / 1000),
            top + math.ceil(v * (bottom - top) / 1000),
        )
        blocks.append(Block(m[1], box, text, origin, model))
    return blocks


def _url(image):
    out = io.BytesIO()
    image.save(out, format="PNG")
    return {
        "url": "data:image/png;base64,"
        + base64.b64encode(out.getvalue()).decode("ascii")
    }


def _read(client, model, images, prompt, budget):
    if (
        not 1 <= len(images) <= 4
        or sum(im.width * im.height for im in images) > 8_388_608
    ):
        raise ValueError("invalid image batch")
    request = {"model": model, "images": [_url(im) for im in images], "prompt": prompt}
    if budget is not None:
        request["max_tokens"] = budget
    payload = client.read(request).to_dict()
    data = sorted(payload["data"], key=lambda item: item["index"])
    if [row["index"] for row in data] != list(range(len(images))):
        raise ValueError("unpaired reader response")
    return data


def detect(client, model, images):
    """Use a multistage Antfly reader with the recognizer disabled."""
    pages = []
    for row, image in zip(
        _read(client, model, images, "detect", None), images, strict=True
    ):
        if row.get("status", "complete") != "complete" or row["text"].strip():
            raise ValueError("incompatible detector")
        regions = []
        for r in row.get("regions", []):
            if r.get("coordinate_space") != "image_pixels_top_left" or r["text"]:
                raise ValueError("invalid detection")
            x, y, u, v = r["bbox"]
            score = r["confidence"]
            if not (
                0 <= x < u <= image.width
                and 0 <= y < v <= image.height
                and 0 <= score <= 1
            ):
                raise ValueError("invalid detection bounds")
            regions.append(
                Detection(
                    (math.floor(x), math.floor(y), math.ceil(u), math.ceil(v)), score
                )
            )
        pages.append(tuple(regions))
    return pages


class ReaderDetector:
    """Use an independent Antfly reader on a separate local or remote client."""

    def __init__(self, client, model):
        self.client = client
        self.model = model

    def __call__(self, image):
        return detect(self.client, self.model, [image])[0]


def _overlap(a, b):
    return max(0, min(a[2], b[2]) - max(a[0], b[0])) * max(
        0, min(a[3], b[3]) - max(a[1], b[1])
    )


def _area(box):
    return (box[2] - box[0]) * (box[3] - box[1])


def _covered(box, blocks):
    # DB expands its detected polygons beyond the ink. A tighter matching
    # transcription can cover a line even when it occupies half its height.
    for block in blocks:
        if block.origin not in ("literal", "native"):
            continue
        b = block.box
        overlap = _overlap(box, b)
        if overlap >= 0.85 * _area(box):
            return True
        if (
            overlap >= 0.85 * _area(b)
            and b[2] - b[0] >= 0.85 * (box[2] - box[0])
            and b[3] - b[1] >= 0.45 * (box[3] - box[1])
        ):
            return True
    return False


def _quality(b):
    words = b.text.casefold().split()
    return (
        "\ufffd" not in b.text
        and not any(
            words[i] == words[i + 1] == words[i + 2] == words[i + 3]
            for i in range(len(words) - 3)
        )
        and (
            b.origin != "description"
            or (len(b.text) <= 2048 and b.text.casefold() != "none")
        )
        and (
            not b.text.lower().startswith("<table")
            or b.text.lower().endswith("</table>")
        )
    )


@dataclass(frozen=True)
class Page:
    digest: str
    route: str
    blocks: tuple[Block, ...]
    issues: tuple[str, ...]
    calls: tuple[str, ...]
    detector: str | None
    detections: int

    def document(self):
        return {
            "page_sha256": self.digest,
            "route": self.route,
            "reader_calls": list(self.calls),
            "detector": self.detector,
            "detections": self.detections,
            "issues": list(self.issues),
            "blocks": [asdict(b) for b in self.blocks],
            "literal": "\n".join(
                b.text for b in self.blocks if b.origin in ("literal", "native")
            ),
            "descriptions": [b.text for b in self.blocks if b.origin == "description"],
            "charts": [b.text for b in self.blocks if b.origin == "chart"],
        }

    def publish(self, client, table, *, source_sha256, page_number):
        """Write to a dedicated candidate table. Never overwrite a source or review."""
        if self.issues:
            raise ValueError("review required")

        if not re.fullmatch("[a-f0-9]{64}", source_sha256) or page_number < 1:
            raise ValueError("invalid source binding")
        doc = {
            **self.document(),
            "source_sha256": source_sha256,
            "page_number": page_number,
        }
        key = hashlib.sha256(json.dumps(doc, sort_keys=True).encode()).hexdigest()
        return client.batch(table, inserts={key: doc})


def route_page(
    image,
    reader,
    model,
    *,
    recovery=None,
    detector=None,
    native=(),
    native_complete=False,
    force=False,
    max_tokens=8192,
    max_regions=4,
    check=lambda: None,
):
    """Route one rendered page. Reader is an Antfly client or a compatible local adapter."""
    check()
    if (
        image.mode not in ("RGB", "RGBA")
        or image.width * image.height > 4194304
        or not 0 <= max_regions <= 4
        or not 1 <= max_tokens <= 8192
    ):
        raise ValueError("invalid page or limits")
    if image.mode == "RGBA" and image.getextrema()[3] != (255, 255):
        raise ValueError("flatten transparency before routing")
    digest = hashlib.sha256(
        f"{image.size}:{image.mode}:".encode() + image.tobytes()
    ).hexdigest()
    frame = (0, 0, image.width, image.height)
    native = tuple(native)
    for b in native:
        x, y, u, v = b.box
        if (
            b.origin != "native"
            or not b.text.strip()
            or not (0 <= x < u <= image.width and 0 <= y < v <= image.height)
        ):
            raise ValueError("expected trusted native evidence in page pixels")
    if not force and native and native_complete:
        return Page(digest, "native", native, (), (), None, 0)
    if (
        not force
        and not native
        and all(pair == (255, 255) for pair in image.getextrema())
    ):
        return Page(digest, "blank", (), (), (), None, 0)
    hints = ()
    detector_name = None
    if detector and not force:
        detector_name = detector.model
        try:
            hints = detector(image)
        except (TimeoutError, ConnectionError):
            detector_name += ":unavailable"
        check()
        if len(hints) > 1000:
            raise ValueError("too many detections")
        for hint in hints:
            x, y, u, v = hint.box
            if not (
                0 <= x < u <= image.width
                and 0 <= y < v <= image.height
                and 0 <= hint.confidence <= 1
            ):
                raise ValueError("out of bounds detection")
    calls = []

    def run(source, name, box):
        check()
        calls.append(name)
        try:
            item = _read(reader, name, [source], "grounding", max_tokens)[0]
        except InferenceAPIError as exc:
            if exc.code != "OUTPUT_TRUNCATED":
                raise
            check()
            return None
        check()
        if item.get("status", "complete") != "complete":
            return None
        try:
            return parse_grounding(item["text"], item.get("model") or name, box)
        except ValueError:
            return None

    blocks = run(image, model, frame)
    if blocks is None and recovery:
        blocks = run(image, recovery, frame)
    if blocks is None:
        return Page(
            digest,
            "full",
            native,
            ("incomplete",),
            tuple(calls),
            detector_name,
            len(hints),
        )
    issues = []
    # Never overwrite trusted native spans or treat visual prose as transcription.
    if len(native) > 1024:
        raise ValueError("excessive native evidence")
    for n in native:
        for b in list(blocks):
            if b.origin == "literal" and _covered(b.box, [n]):
                if b.text.strip() != n.text.strip():
                    issues.append("native_conflict")
                blocks.remove(b)
    good = [b for b in blocks if _quality(b)]

    tasks = [(b.box, b.origin) for b in blocks if not _quality(b)]
    initial = [*native, *good]
    for hint in sorted(hints, key=lambda x: -x.confidence):
        if not _covered(hint.box, initial) and not any(
            _overlap(hint.box, box) > 0 and origin == "literal" for box, origin in tasks
        ):
            tasks.append((hint.box, "literal"))
        if len(tasks) > max_regions:
            break
    for i, (box, origin) in enumerate(tasks):
        if i >= max_regions or not recovery:
            issues.append("region_unresolved")
            break
        x, y, u, v = box
        crop = (
            max(0, x - 32),
            max(0, y - 32),
            min(image.width, u + 32),
            min(image.height, v + 32),
        )
        with image.crop(crop) as part:
            recovered = run(part, recovery, crop)
        usable = [
            b
            for b in recovered or []
            if b.origin == origin
            and _quality(b)
            and _overlap(box, b.box) > 0
            and not _covered(b.box, native)
        ]
        if not usable:
            issues.append("region_unresolved")
        else:
            for candidate in usable:
                match = next(
                    (
                        b
                        for b in good
                        if b.origin == origin
                        and _overlap(b.box, candidate.box)
                        >= 0.5 * min(_area(b.box), _area(candidate.box))
                    ),
                    None,
                )
                if match is None:
                    good.append(candidate)
                elif candidate.text != match.text:
                    issues.append("overlapping_recovery")
    if not any(b.origin == "literal" for b in good) and not native:
        issues.append("no_literal_evidence")
    coverage = [*native, *good]
    if hints and any(not _covered(h.box, coverage) for h in hints):
        issues.append("uncovered_detection")
    # Preserve the reader's order for columns. Restored blocks lack an
    # authoritative insertion point and retain their explicit page geometry.
    ordered = (*good, *native)
    return Page(
        digest,
        "regional_recovery" if tasks and len(calls) > 1 else "full",
        ordered,
        tuple(dict.fromkeys(issues)),
        tuple(calls),
        detector_name,
        len(hints),
    )
