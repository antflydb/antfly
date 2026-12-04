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

"""Compare full PDF open and extraction on identical input at two revisions."""

import argparse
import hashlib
import json
import re
import statistics
import subprocess
from pathlib import Path

from page_fixtures import many_pages


def compare(baseline, candidate, out, rounds):
    out.mkdir(parents=True, exist_ok=True)
    report = {}
    binaries = {"baseline": baseline.resolve(), "candidate": candidate.resolve()}
    for n in (32, 128, 512):
        for layout in ("dense", "padded", "sparse"):
            data = many_pages(
                n, 32768 if layout == "padded" else 0, sparse=layout == "sparse"
            )
            path = out / f"{layout}-{n}.pdf"
            path.write_bytes(data)
            runs = {name: [] for name in binaries}
            texts = {}
            for name, binary in binaries.items():
                text = out / f"{name}.txt"
                subprocess.run(
                    [binary, "dump-text", path, text, "page"], check=True, timeout=120
                )
                texts[name] = text.read_bytes()
            expected = [
                f"Searchable text from distinct page {i}.".encode()
                for i in range(1, n + 1)
            ]
            if (
                texts["baseline"] != texts["candidate"]
                or texts["candidate"].splitlines() != expected
            ):
                raise ValueError(f"extraction mismatch on {path}")
            for i in range(rounds):
                order = list(binaries) if i % 2 == 0 else list(reversed(binaries))
                for name in order:
                    result = subprocess.run(
                        [binaries[name], "extract-text", path, "5"],
                        capture_output=True,
                        text=True,
                        check=True,
                        timeout=120,
                    )
                    runs[name].append(
                        int(
                            re.search(
                                r"\bns_per_iter=(\d+)", result.stdout + result.stderr
                            )[1]
                        )
                    )
            report[path.stem] = {
                "sha256": hashlib.sha256(data).hexdigest(),
                "ns": runs,
                "median_ms": {k: statistics.median(v) / 1e6 for k, v in runs.items()},
            }
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    print(
        json.dumps(
            compare(args.baseline, args.candidate, args.output, args.rounds), indent=2
        )
    )
