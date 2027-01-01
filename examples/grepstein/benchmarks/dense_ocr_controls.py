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

"""Build the two raster-only dense OCR controls and their reference readings.

Run with ReportLab and the Poppler command-line tools. The output directory
must be new. Reference arrays exclude the search probes above the page body.
"""

import argparse
import hashlib
import io
import json
import random
import subprocess
from pathlib import Path


def draw_grid(page, rng):
    columns = (45, 136, 247, 348, 450, 566)
    rows = [["Item", "Location", "Quantity", "Cost", "Balance"]]
    for i in range(24):
        # Draw every sample before duplicating to keep the remaining rows stable.
        row = [
            str(25300 + i),
            rng.choice(["Lima", "Dallas", "Oslo", "Paris", "Rome", "Dover"]),
            str(rng.randrange(100, 900)),
            str(rng.randrange(1100, 8800)),
            str(rng.randrange(10000, 99000)),
        ]
        rows.append(rows[-1].copy() if 9 <= i <= 14 else row)

    bottom = 723 - len(rows) * 25
    for x in columns:
        page.line(x, 723, x, bottom)
    for j, row in enumerate(rows):
        y = 723 - 25 * j
        page.line(45, y, 566, y)
        for x, text in zip(columns[:-1], row, strict=True):
            page.drawString(x + 9, y - 17, text)
    page.line(45, bottom, 566, bottom)
    return rows


def draw_prose(page, rng):
    lines = []
    for i in range(30):
        name = rng.choice(["Cedar", "Pine", "Maple", "Cypress", "Walnut", "Birch"])
        location = rng.choice(["west dock", "south gate", "north depot", "east yard"])
        shipment = rng.randrange(2100, 9900)
        count = rng.randrange(20, 90)
        line = (
            f"{name} Freight sent shipment {shipment} with {count} crates "
            f"to the {location} on March {i + 1}."
        )
        lines.append(line)
        page.drawString(45, 712 - i * 21, line)
    return lines


def control(probe, draw):
    from reportlab.lib.utils import ImageReader
    from reportlab.pdfgen.canvas import Canvas

    source = io.BytesIO()
    page = Canvas(source, pagesize=(612, 792), invariant=True)
    page.setFont("Helvetica-Bold", 15)
    page.drawString(45, 748, probe)
    page.setFont("Helvetica", 11)
    reference = draw(page, random.Random(92301))
    page.showPage()
    page.save()

    # Rasterize the whole page so the native PDF reader cannot supply an answer.
    png = subprocess.check_output(
        ["pdftoppm", "-r", "150", "-singlefile", "-png", "-"],
        input=source.getvalue(),
        timeout=30,
    )
    output = io.BytesIO()
    scan = Canvas(output, pagesize=(612, 792), invariant=True)
    scan.drawImage(ImageReader(io.BytesIO(png)), 0, 0, 612, 792)
    scan.showPage()
    scan.save()
    pdf = output.getvalue()
    if subprocess.check_output(["pdftotext", "-", "-"], input=pdf, timeout=30).strip():
        raise ValueError("control unexpectedly contains native text")
    return pdf, reference


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    args.directory.mkdir()
    for name, probe, draw in (
        ("grid", "FALCON28351", draw_grid),
        ("prose", "HARBOR96384", draw_prose),
    ):
        pdf, reference = control(probe, draw)
        (args.directory / f"{name}.pdf").write_bytes(pdf)
        (args.directory / f"{name}.json").write_text(
            json.dumps(reference, indent=2) + "\n", encoding="utf-8"
        )
        print(name, probe, hashlib.sha256(pdf).hexdigest())


if __name__ == "__main__":
    main()
