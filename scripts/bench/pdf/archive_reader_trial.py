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

"""Compare full scans and fixed regions using a warm, local LightOnOCR server."""

import argparse
import base64
import hashlib
import io
import json
import re
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from PIL import Image
from qualify_reader_routes import scores

# Bounds and labels were transcribed from the scans before running the reader.
PAGES = {
    "civil-rights": (
        "da300fa91f09fb7ae126c59b7afb828a39818ab2725d4bd223270781afb6b2de",
        [[48, 25, 445, 141], [57, 239, 447, 281]],
        ["AT THE SECOND SESSION", "VOTING RIGHTS"],
        ["7152", "88-352", "1964"],
    ),
    "voting-rights": (
        "88eb0154f5918ee10d3a2b72dd10d75373e3938a1521d44069d63ab8503c11c3",
        [[50, 10, 445, 142], [48, 192, 440, 248]],
        ["AT THE FIRST SESSION", "Voting Rights Act"],
        ["1564", "89-110", "1965"],
    ),
}


def read(image, port, model, cap, log):
    buf = io.BytesIO()
    image.save(buf, format="PNG")
    body = {
        "model": model,
        "max_tokens": cap,
        "images": [
            {
                "url": "data:image/png;base64,"
                + base64.b64encode(buf.getvalue()).decode()
            }
        ],
    }
    req = Request(
        f"http://127.0.0.1:{port}/ai/v1/read",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    with log.open("rb") as stream:
        stream.seek(0, 2)
        started = time.monotonic()
        try:
            with urlopen(req, timeout=240) as res:
                [item] = json.load(res)["data"]
        except HTTPError as e:
            item = {"status": f"HTTP {e.code}: {e.read(500).decode()}", "text": ""}
        elapsed = time.monotonic() - started
        frames = [
            int(ns)
            for count, ns in re.findall(
                rb"runtime_frames=(\d+) frame_gpu_ns=(\d+)", stream.read()
            )
            if int(count)
        ]
    return item, elapsed, sum(frames) / 1e9 if frames else None


def prepare_pdf(path, image, heading, partial):
    from page_fixtures import FONT, pdf
    from xref_fixtures import stream

    w, h = image.size
    color = {"RGB": "/DeviceRGB", "L": "/DeviceGray"}[image.mode]
    operations = f"q {w} 0 0 {h} 0 0 cm /Scan Do Q\n".encode()
    if partial:
        operations += f"BT /F1 9 Tf 3 Tr 195 {h - 121} Td ({heading}) Tj ET\n".encode()
    return pdf(
        [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Count 1 /Kids [3 0 R] >>",
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {w} {h}] /Resources << /XObject << /Scan 4 0 R >> /Font << /F1 6 0 R >> >> /Contents 5 0 R >>".encode(),
            stream(
                path.read_bytes(),
                f"/Type /XObject /Subtype /Image /Width {w} /Height {h} /BitsPerComponent 8 /ColorSpace {color} /Filter /DCTDecode".encode(),
            ),
            stream(operations),
            FONT,
        ]
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    p.add_argument(
        "--prepare-pdfs",
        action="store_true",
        help="wrap the original JPEG and also generate a partially searchable control",
    )
    p.add_argument("--port", type=int)
    p.add_argument("--server-log", type=Path)
    p.add_argument("--model", default="lightonai/LightOnOCR-3-0.8B")
    p.add_argument("--cap", type=int, default=512)
    args = p.parse_args()
    if not args.prepare_pdfs and not (args.port and args.server_log):
        p.error("warm reads require --port and --server-log")
    fixtures = []
    for name, (digest, regions, body, numbers) in PAGES.items():
        path = args.directory / (name + ".jpg")
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError(f"unexpected scan for {name}")
        with Image.open(path) as image:
            if args.prepare_pdfs:
                for partial in (False, True):
                    key = name + ("-partial" if partial else "")
                    target = args.directory / (key + ".pdf")
                    target.write_bytes(prepare_pdf(path, image, body[0], partial))
                    fixtures.append(
                        {"id": key, "pdf": target.name, "observed_auto_route": "full"}
                    )
                continue
            for route, boxes in (("full", [None]), ("regions", regions)):
                outputs = [
                    read(
                        image if box is None else image.crop(box),
                        args.port,
                        args.model,
                        args.cap,
                        args.server_log,
                    )
                    for box in boxes
                ]
                texts = [item["text"] for item, _, _ in outputs]
                times = [gpu for _, _, gpu in outputs]
                print(
                    json.dumps(
                        {
                            "page": name,
                            "route": route,
                            "calls": len(outputs),
                            "statuses": [item.get("status") for item, _, _ in outputs],
                            "wall_s": round(sum(t for _, t, _ in outputs), 2),
                            "decoder_gpu_s": round(sum(times), 2)
                            if all(t is not None for t in times)
                            else None,
                            "scores": scores(
                                "\n".join(texts), {"body": body, "numbers": numbers}
                            )
                            if all(
                                item.get("status") == "complete"
                                for item, _, _ in outputs
                            )
                            else None,
                            "partial_native_plus_regions": scores(
                                "\n".join([body[0], *texts]),
                                {"body": body, "numbers": numbers},
                            )
                            if route == "regions"
                            and all(
                                item.get("status") == "complete"
                                for item, _, _ in outputs
                            )
                            else None,
                        }
                    ),
                    flush=True,
                )

    if args.prepare_pdfs:
        (args.directory / "routes.json").write_text(
            json.dumps({"pages": fixtures}, indent=2) + "\n"
        )


if __name__ == "__main__":
    main()
