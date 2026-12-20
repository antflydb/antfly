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

"""Time a warm, offline Paddle DB detector on already rendered page images."""

import argparse
import json
import statistics
import time

from antfly.paddle_detection import PaddleDetector
from PIL import Image


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("weights")
    parser.add_argument("pages", nargs="+")
    parser.add_argument("--side", type=int, default=512)
    parser.add_argument("--threads", type=int, default=4)
    args = parser.parse_args()
    detector = PaddleDetector(args.weights, side=args.side, threads=args.threads)
    durations = []
    counts = []
    for path in args.pages:
        with Image.open(path) as page:
            if page.width * page.height > 4194304:
                raise ValueError("rendered page exceeds pixel limit")
            page.load()
            if not durations:
                detector(page)
            start = time.perf_counter()
            boxes = detector(page)
            durations.append((time.perf_counter() - start) * 1000)
            counts.append(len(boxes))
    print(
        json.dumps(
            {
                "detector": detector.model,
                "threads": args.threads,
                "pages": len(counts),
                "regions": sum(counts),
                "median_ms": statistics.median(durations),
                "max_ms": max(durations),
            }
        )
    )


if __name__ == "__main__":
    main()
