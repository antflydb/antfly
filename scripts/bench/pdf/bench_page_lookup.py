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
    iterations = 5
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
                    [binary, "dump-text", path, text, "source"], check=True, timeout=120
                )
                texts[name] = text.read_bytes()
            expected = "".join(
                f"Searchable text from distinct page {i}.\n" for i in range(1, n + 1)
            ).encode()
            if any(text != expected for text in texts.values()):
                raise ValueError(f"extraction mismatch on {path}")
            for i in range(rounds):
                order = list(binaries) if i % 2 == 0 else list(reversed(binaries))
                for name in order:
                    result = subprocess.run(
                        [binaries[name], "extract-text", path, str(iterations)],
                        capture_output=True,
                        text=True,
                        check=True,
                        timeout=120,
                    )
                    timing = re.search(
                        r"\biterations=(\d+) total_ns=(\d+) ns_per_iter=(\d+) "
                        r"input_bytes_per_sec=\d+ output_bytes_per_sec=(\d+)$",
                        (result.stdout + result.stderr).strip(),
                    )
                    if not timing:
                        raise ValueError(
                            f"missing extraction timing for {name} on {path}"
                        )
                    count, elapsed, per_iter, output_rate = map(int, timing.groups())
                    # The timed plain-text API can skip a failed page. Compare its
                    # reported throughput using the benchmark's integer rounding.
                    if (
                        count != iterations
                        or not elapsed
                        or output_rate != len(expected) * count * 10**9 // elapsed
                    ):
                        raise ValueError(
                            f"incomplete timed extraction for {name} on {path}"
                        )
                    runs[name].append(per_iter)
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
