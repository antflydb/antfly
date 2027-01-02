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

"""Total variation distance between vllm_first_token.py references, over
the first reference's top k (a token absent from another's top k counts as
probability 0 there), per prompt. With --out, writes the first reference
with each prompt's `drift`: the largest distance to the others
(chunk-64, chunk-256 and eager against the default). The release test's
per-prompt bound is that drift plus our own wide-against-8-row spread.

    first_token_drift.py A.json B.json [C.json ...] [--out OUT.json]
"""

import json
import math
import os
import sys

args = sys.argv[1:]
out = None
if "--out" in args:
    i = args.index("--out")
    out = args[i + 1]
    del args[i : i + 2]
a = json.load(open(args[0]))
others = [json.load(open(p)) for p in args[1:]]


def tvd(x, y):
    q = {int(i): lp for i, lp in y["top"]}
    return (
        sum(
            abs(math.exp(lp) - math.exp(q.get(int(i), -math.inf))) for i, lp in x["top"]
        )
        / 2
    )


worst = 0.0
for n, x in enumerate(a):
    drifts = []
    for name, other in zip(args[1:], others):
        y = other[n]
        assert x["image"] == y["image"] and x["prompt_tokens"] == y["prompt_tokens"]
        d = tvd(x, y)
        drifts.append(d)
        print(
            "%s tokens=%d against=%s winners=%d/%d tvd=%.4f"
            % (
                os.path.basename(x["image"]),
                x["prompt_tokens"],
                os.path.basename(name),
                x["top"][0][0],
                y["top"][0][0],
                d,
            )
        )
    x["drift"] = max(drifts)
    worst = max(worst, x["drift"])
print("max tvd=%.4f" % worst)
if out:
    with open(out, "w") as f:
        json.dump(a, f)
