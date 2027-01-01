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

"""usage: fpsum.py <file.fp>... : footprint, peak and the largest categories (dirty / clean)."""

import sys, re


def mib(s):
    m = re.match(r"([0-9.]+) ([KMG])B", s)
    return float(m[1]) * {"K": 1 / 1024, "M": 1, "G": 1024}[m[2]] if m else 0.0


for p in sys.argv[1:]:
    t = open(p).read()
    rows = []
    for l in t.splitlines():
        m = re.match(
            r"\s*([0-9.]+ [KMG]B|0 B)\s+([0-9.]+ [KMG]B|0 B)\s+([0-9.]+ [KMG]B|0 B)\s+(\d+)\s+(.+)$",
            l,
        )
        if m and m[5] != "TOTAL":
            rows.append((mib(m[1]), mib(m[2]), m[5].strip()))
    g = lambda k: (re.search(k + r":\s*([0-9.]+ [KMG]B)", t) or [None, "?"])[1]
    top = sorted(rows, key=lambda r: -(r[0] + r[1]))[:7]
    print(
        p.split("/")[-1],
        "fp",
        g("phys_footprint"),
        "peak",
        g("phys_footprint_peak"),
        "|",
        "; ".join(f"{n} {d:.0f}/{c:.0f}" for d, c, n in top),
    )
