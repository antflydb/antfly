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

"""Tensor bytes of a GGUF by role and type, from the header alone.

    gguf_inventory.py <model.gguf>

Roles: the per-layer token table (a lookup), the token table (lookup and
output head), dense block projections, routed experts, the projector towers
and the rest. This is the single-copy floor a device placement is compared
with (`ANTFLY_INFERENCE_CUDA_GEMMA4_MEMORY_STATS=1` prints what is resident).
"""

import sys, struct, collections, re

f = open(sys.argv[1], "rb")


def rd(fmt):
    s = struct.calcsize(fmt)
    return struct.unpack("<" + fmt, f.read(s))


def rstr():
    (n,) = rd("Q")
    return f.read(n).decode("utf8", "replace")


magic = f.read(4)
(ver,) = rd("I")
(nt,) = rd("Q")
(nkv,) = rd("Q")
SZ = {0: 1, 1: 1, 2: 2, 3: 2, 4: 4, 5: 4, 6: 4, 7: 1, 10: 8, 11: 8, 12: 8}


def skipval(t):
    if t == 8:
        rstr()
    elif t == 9:
        (et,) = rd("I")
        (n,) = rd("Q")
        if et == 8:
            for _ in range(n):
                rstr()
        else:
            f.seek(SZ[et] * n, 1)
    else:
        f.seek(SZ[t], 1)


for _ in range(nkv):
    rstr()
    (t,) = rd("I")
    skipval(t)
# bytes per element*32 block: type -> (block elems, block bytes)
BL = {
    0: (1, 4),
    1: (1, 2),
    2: (32, 18),
    3: (32, 20),
    6: (32, 22),
    7: (32, 24),
    8: (32, 34),
    9: (32, 36),
    10: (256, 84),
    11: (256, 110),
    12: (256, 144),
    13: (256, 176),
    14: (256, 210),
    15: (256, 292),
    30: (1, 2),
    24: (1, 1),
    25: (1, 2),
    26: (1, 4),
    27: (1, 8),
    28: (1, 8),
}
NM = {
    0: "F32",
    1: "F16",
    2: "Q4_0",
    3: "Q4_1",
    6: "Q5_0",
    7: "Q5_1",
    8: "Q8_0",
    12: "Q4_K",
    13: "Q5_K",
    14: "Q6_K",
    30: "BF16",
}
cats = collections.OrderedDict()


def cat(name):
    if name.startswith("per_layer_token_embd"):
        return "per_layer_token_embd (lookup)"
    if name.startswith("token_embd"):
        return "token_embd (lookup+head)"
    if re.match(r"^(v\.|a\.|mm\.|vision|audio)", name):
        return "vision/audio/projector"
    if (
        "ffn_gate_exps" in name
        or "ffn_up_exps" in name
        or "ffn_down_exps" in name
        or "ffn_gate_up_exps" in name
    ):
        return "routed experts"
    if re.search(r"attn_(q|k|v|output)\.weight|ffn_(gate|up|down)\.weight", name):
        return "dense blk matmul"
    return "other"


tot = 0
big = []
for _ in range(nt):
    name = rstr()
    (nd,) = rd("I")
    dims = rd("Q" * nd)
    (tt,) = rd("I")
    (off,) = rd("Q")
    n = 1
    for d in dims:
        n *= d
    be, bb = BL.get(tt, (1, 4))
    b = n // be * bb
    c = cat(name)
    k = (c, NM.get(tt, str(tt)))
    e = cats.setdefault(k, [0, 0, 0])
    e[0] += 1
    e[1] += b
    e[2] += n
    tot += b
    if (
        c in ("other",)
        and b > (8 << 20)
        or c.endswith("(lookup)")
        or c.startswith("token_embd")
    ):
        big.append((name, dims, NM.get(tt, tt), b >> 20))
for (c, t), (cnt, b, n) in cats.items():
    print(f"{c:32s} {t:5s} n={cnt:4d} MiB={b / 2**20:9.1f} elems={n / 1e6:9.1f}M")
print("total MiB", round(tot / 2**20, 1))
for x in big:
    print("  ", x)
