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

"""Summarize time_rows.sh results.

usage: summary.py <tag> <case>...

For each phase of each case prints, per run (b1 n1 r1 r2 n2 b2: base, new and
reference binaries in both orders), the median of the last ten of thirteen
request times in ms, the footprint and peak after the phase, and the response
hash. Equal hashes between a base and a new run mean identical outputs.
Reads $OUT (default ~/metalmem/out)."""

import sys, re, glob, os, statistics

tag = sys.argv[1]
for c in sys.argv[2:]:
    rows = {}
    for f in sorted(
        glob.glob(
            os.path.join(
                os.environ.get("OUT", os.path.expanduser("~/metalmem/out")),
                f"{tag}-??-*-{c}.txt",
            )
        )
    ):
        run = re.search(rf"{tag}-(..)-(\w+)-{c}", f)
        key = run.group(1)
        for line in open(f):
            m = re.match(
                rf"{c} \w+ (\w+): footprint=([\d.]+ \wB) peak=([\d.]+ \wB) .*?ms=\[([\d, ]+)\](.*)",
                line,
            )
            if not m:
                continue
            ms = [int(x) for x in m.group(4).split(",")]
            med = statistics.median(ms[-10:]) if len(ms) >= 13 else None
            a = re.search(r"all=(\w+)", m.group(5))
            rows.setdefault(m.group(1), []).append(
                f"{key}:{med if med is not None else ms} fp={m.group(2).replace(' ', '')}/pk={m.group(3).replace(' ', '')} {a.group(1) if a else ''}"
                + (" ERR" if "http_error" in m.group(5) else "")
            )
    for ph, v in rows.items():
        print(f"{c:8s} {ph:10s} " + "  ".join(v))
