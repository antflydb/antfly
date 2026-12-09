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

"""Run synthetic OCR routing and tagged-order experiments on native page analysis."""

import argparse
import hashlib
import io
import json
import subprocess
from pathlib import Path

from page_fixtures import BODY, COLUMNS, HEADER, MIXED, cid_page, tagged_page
from pypdf import PdfReader
from tagged_order_trial import tagged_order

TAGGED = (
    "complete",
    "sparse",
    "duplicate",
    "wrong-owner",
    "dangling",
    "loose",
    "form",
    "rotation",
    "remapped",
    "invalid-tree",
    "leaf-replacement",
    "tagged-artifact",
    "artifact",
    "replacement",
)


def image_rect(page):
    # This trial accepts a single isolated, axis-aligned image placement.
    # Abstain on clipping, multiple placements, nested graphics state and forms.
    placements = []
    active = False
    matrix = None
    for args, op in page.get_contents().operations:
        if op == b"q":
            if active:
                return None
            active, matrix = True, None
        elif op == b"Q":
            active, matrix = False, None
        elif op == b"cm":
            if not active or matrix is not None:
                return None
            matrix = [float(x) for x in args]
        elif op == b"Do":
            obj = page["/Resources"]["/XObject"][args[0]]
            if not matrix or obj.get("/Subtype") != "/Image":
                return None
            w, b, c, h, x, y = matrix
            if b or c or w <= 0 or h <= 0:
                return None
            box = page.cropbox
            placements.append(
                (
                    max(float(box.left), x),
                    max(float(box.bottom), y),
                    min(float(box.right), x + w),
                    min(float(box.top), y + h),
                )
            )
        elif op in (b"W", b"W*", b"INLINE IMAGE"):
            return None
    return placements[0] if len(placements) == 1 and not active else None


def extra_ocr_candidate(page, native):
    """Independent evidence for an extra OCR call on otherwise readable pages."""
    diagnostics = native["diagnostics"]
    counts = diagnostics["glyph_mappings"]
    loss = None
    if counts is not None and not diagnostics["actual_text_incomplete"]:
        total = sum(counts.values())
        loss = counts["unresolved"] / total if total else 0
        if counts["unresolved"] >= 8 and loss >= 0.10:
            return "unmapped", loss, None
    rect = image_rect(page)
    if not rect:
        return None, loss, None
    x0, y0, x1, y1 = rect
    fraction = (
        max(0, x1 - x0)
        * max(0, y1 - y0)
        / float(page.cropbox.width * page.cropbox.height)
    )
    for run in native["runs"]:
        box = run["bbox"]
        if box and box[2] > x0 and box[0] < x1 and box[3] > y0 and box[1] < y1:
            return None, loss, fraction
    return ("image" if fraction >= 0.4 else None), loss, fraction


def analyze(binary, output, case, data):
    path = output / f"{case}.pdf"
    path.write_bytes(data)
    analysis = path.with_suffix(".json")
    subprocess.run(
        [binary, "dump-analysis", path, analysis, "page"], check=True, timeout=30
    )
    [native] = json.loads(analysis.read_text())["pages"]
    return PdfReader(io.BytesIO(data)), native


def run(binary, output):
    output.mkdir(exist_ok=True, parents=True)
    report = {}
    for case in MIXED:
        checked_in = (
            Path(__file__).resolve().parents[3]
            / "zig/lib/pdf/testdata/page-quality"
            / (case + ".pdf")
        )
        reader, native = analyze(binary, output, case, checked_in.read_bytes())
        reason, ratio, fraction = extra_ocr_candidate(reader.pages[0], native)
        assert reason == {
            "glyph-loss": "unmapped",
            "masked-loss": "unmapped",
            "mixed": "image",
            "decoration": "image",
        }.get(case), (case, reason, native)
        text = native["text"]
        assert ("Agenda" if case == "title" else HEADER) in text
        assert (BODY in text) == (case == "hidden")
        report[case] = {
            "extra_call_reason": reason,
            "glyph_loss_ratio": ratio,
            "image_area_fraction": fraction,
            "body_in_native": BODY in text,
            "native_text": text,
        }
    for case in TAGGED:
        reader, native = analyze(binary, output, "tag-" + case, tagged_page(case))
        before = hashlib.sha256(json.dumps(native, sort_keys=True).encode()).digest()
        candidate, reason = tagged_order(reader, reader.pages[0], native)
        assert (reason == "accepted") == (case == "complete"), (case, reason)
        if reason == "accepted":
            assert candidate["text"].splitlines() == list(COLUMNS)
            for run in candidate["runs"]:
                span = run["span"]
                assert (
                    candidate["text"].encode()[span["start"] : span["end"]].decode()
                    == run["text"]
                )
                assert run["bbox"] == next(
                    r["bbox"] for r in native["runs"] if r["text"] == run["text"]
                )
        else:
            assert (
                candidate is native
                and hashlib.sha256(
                    json.dumps(candidate, sort_keys=True).encode()
                ).digest()
                == before
            )
        report["tag-" + case] = {
            "verdict": reason,
            "baseline": native["text"],
            "result": candidate["text"],
        }
    spanning = output / "tag-spanning.pdf"
    spanning.write_bytes(tagged_page("spanning"))
    analysis = spanning.with_suffix(".json")
    subprocess.run(
        [binary, "dump-analysis", spanning, analysis, "page"], check=True, timeout=30
    )
    reader = PdfReader(spanning)
    pages = json.loads(analysis.read_text())["pages"]
    assert len(pages) == len(reader.pages) == 2
    for page, native in zip(reader.pages, pages, strict=True):
        candidate, reason = tagged_order(reader, page, native)
        assert candidate is native and reason != "accepted"
    assert "Continued balance 29" in pages[1]["text"]
    report["tag-spanning"] = {"fallback_pages": len(pages)}
    cmap_pages = []
    rasters = []
    for flattened in (False, True):
        case = "cid-flat" if flattened else "cid-inherited"
        _, page = analyze(binary, output, case, cid_page(flattened))
        path = output / (case + ".pdf")
        subprocess.run(
            [binary, "sampling-report", path, "72", "1", output / case],
            check=True,
            capture_output=True,
            timeout=45,
        )
        from PIL import Image

        with Image.open(output / (case + "-auto.png")) as im:
            gray = im.convert("L")
            assert gray.getextrema()[0] < 128
            rasters.append((gray.size, gray.tobytes()))
        cmap_pages.append(page)
    assert cmap_pages[0] == cmap_pages[1]
    assert "".join(cmap_pages[0]["text"].split()) == "fi漢"
    assert rasters[0] == rasters[1]
    report["cid-inheritance"] = {
        "text": cmap_pages[0]["text"],
        "identical_native_rasters": True,
    }
    return report


def recognize(binary, output, tessdata, reference_images=None):
    # Score what the reference can actually read in Antfly's rendered pixels.
    import tesserocr
    from PIL import Image

    trained = (tessdata / "eng.traineddata").read_bytes()
    if (
        hashlib.sha256(trained).hexdigest()
        != "7d4322bd2a7749724879683fc3912cb542f19906c83bcc1a52132556427170b2"
    ):
        raise ValueError("expected English tessdata_fast 4.1.0")
    results = {}
    with tesserocr.PyTessBaseAPI(
        path=str(tessdata), lang="eng", psm=tesserocr.PSM.SPARSE_TEXT
    ) as api:
        for case in ("mixed", "hidden", "decoration"):
            subprocess.run(
                [
                    binary,
                    "sampling-report",
                    output / (case + ".pdf"),
                    "150",
                    "1",
                    output / case,
                ],
                capture_output=True,
                check=True,
                timeout=60,
            )
            images = {"antfly": output / (case + "-auto.png")}
            if reference_images is not None:
                images["pdfbox"] = reference_images[case]
            results[case] = {}
            for engine, path in images.items():
                with Image.open(path) as image:
                    api.SetImage(image)
                    text = api.GetUTF8Text()
                expected = HEADER if case == "decoration" else f"{HEADER} {BODY}"
                assert " ".join(text.split()) == expected, (
                    case,
                    engine,
                    text,
                )
                results[case][engine] = text
                api.Clear()
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--tessdata", type=Path)
    args = parser.parse_args()
    report = run(args.binary.resolve(), args.output)
    if args.tessdata:
        report["recognized"] = recognize(
            args.binary.resolve(), args.output, args.tessdata
        )
    print(json.dumps(report, indent=2))
