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
        "097",
        [[48, 25, 445, 141], [57, 239, 447, 281]],
        ["AT THE SECOND SESSION", "VOTING RIGHTS"],
        ["7152", "88-352", "1964"],
    ),
    "voting-rights": (
        "88eb0154f5918ee10d3a2b72dd10d75373e3938a1521d44069d63ab8503c11c3",
        "100",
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


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--server-log", type=Path, required=True)
    p.add_argument("--model", default="lightonai/LightOnOCR-3-0.8B")
    p.add_argument("--cap", type=int, default=512)
    args = p.parse_args()
    for name, (digest, _, regions, body, numbers) in PAGES.items():
        path = args.directory / (name + ".jpg")
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError(f"unexpected scan for {name}")
        with Image.open(path) as image:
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
                            **scores(
                                "\n".join(texts), {"body": body, "numbers": numbers}
                            ),
                        }
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
