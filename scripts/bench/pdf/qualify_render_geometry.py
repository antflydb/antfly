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

"""Check native and PDFBox OCR rasters against a physical page-space oracle."""

import subprocess

from page_fixtures import pdf
from PIL import Image, ImageStat
from xref_fixtures import stream


def compare(binary, java, jar, out):
    # Crop [10 20 110 100], then rotate clockwise. Image is nominally white
    # with its lower half black after /Decode inversion. Rule is 1.5 points.
    data = pdf(
        [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 140 120] /CropBox [10 20 110 100] /Rotate 90 /Resources << /XObject << /I 5 0 R >> >> /Contents 4 0 R >>",
            stream(b"q 30 0 0 30 25 40 cm /I Do Q 0 G 1.5 w 70 30 m 70 90 l S"),
            stream(
                bytes([0, 0, 255, 255]),
                b"/Type /XObject /Subtype /Image /Width 1 /Height 4 /ColorSpace /DeviceGray /BitsPerComponent 8 /Decode [1 0]",
            ),
        ]
    )
    path = out / "render-geometry.pdf"
    path.write_bytes(data)
    prefix = out / "geometry"
    subprocess.run(
        [binary, "sampling-report", path, "144", "1", prefix],
        check=True,
        stdout=subprocess.DEVNULL,
        timeout=30,
    )
    subprocess.run(
        [
            java,
            "-Djava.awt.headless=true",
            "-Xmx256m",
            "-jar",
            jar,
            "render",
            "-page=1",
            "-dpi=144",
            "-format=png",
            "-color=RGB",
            f"-prefix={out}/reference",
            f"-i={path}",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        timeout=60,
    )
    results = {}
    # Coordinates in displayed points from the top left, after crop and rotation.
    for label, img in (
        ("pdfbox", out / "reference-1.png"),
        ("antfly", out / "geometry-auto.png"),
    ):
        with Image.open(img) as raw:
            image = raw.convert("L")
            if image.size != (160, 200):
                raise ValueError(
                    f"{label}: wrong cropped and rotated dimensions {image.size}"
                )

            def mean(box, image=image):
                return ImageStat.Stat(
                    image.crop(tuple(round(v * 2) for v in box))
                ).mean[0]

            values = {
                "black": mean((23, 20, 30, 35)),
                "white": mean((40, 20, 47, 35)),
                "rule": mean((16, 59.5, 65, 60.5)),
                "beside_rule": mean((16, 62, 65, 65)),
            }
            results[label] = dict(
                values,
                passed=values["black"] < 32
                and values["white"] > 220
                and values["rule"] < 100
                and values["beside_rule"] > 220,
            )
    return results
