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

"""Emit offline width-256 Flash precision substitutes and the untouched control.

The query arm corrects the half-input dot product. The probability arm
corrects half probability rounding through a second value MMA.
Run with an output directory for the five Metal sources.
"""

import ast
from itertools import product
from pathlib import Path
import re
import sys

if len(sys.argv) != 2:
    raise SystemExit(f"usage: {Path(sys.argv[0]).name} output-directory")
root = Path(sys.argv[1])
root.mkdir(parents=True, exist_ok=True)
inference = Path(__file__).resolve().parents[3]
source = (inference / "src/backends/metal_kernels.m").read_text()
start = source.index(
    '           "kernel void antfly_paged_attention_prefill_flash_generated_msl_v1('
)
end = source.index(
    '           "kernel void antfly_paged_attention_prefill_flash_generated_msl_v1_paired_heads(',
    start,
)
original = "".join(
    ast.literal_eval(line.strip()) for line in source[start:end].splitlines()
)
(root / "flash-residual-original.msl").write_text(original)


def replace(body, before, after):
    assert body.count(before) == 1, before
    return body.replace(before, after)


def query_residual(body):
    body = replace(
        body,
        "    threadgroup half *sq = (threadgroup half *)shmem;",
        "    threadgroup half *sq = (threadgroup half *)shmem;\n"
        "    threadgroup half sq_residual[8u * 256u];",
    )
    before = re.search(
        r"^    for \(uint i = uint\(tid\); i < 8u \* 256u; i \+= 128u\).*", body, re.M
    )[0]
    after = """    for (uint i = uint(tid); i < 8u * 256u; i += 128u) {
        const uint qi = q0 + i / 256u;
        const float x = qi < p.q_len ? q[qi * q_stride + h * 256u + i % 256u] * scale : 0.0f;
        const half high = half(x);
        sq[i] = high;
        sq_residual[i] = half(x - float(high));
    }"""
    body = replace(body, before, after)
    before = "simdgroup_multiply_accumulate(ms, mq, mk, ms);"
    return replace(
        body,
        before,
        before + " simdgroup_load(mq, sq_residual + d, 256u); "
        "simdgroup_multiply_accumulate(ms, mq, mk, ms);",
    )


def probability_residual(body):
    body = replace(
        body,
        "    threadgroup float *so = (threadgroup float *)(fb + 2016u);",
        "    threadgroup float *so = (threadgroup float *)(fb + 2016u);\n"
        "    // Tail result scratch is idle until the last key tile finishes.\n"
        "    threadgroup half *sp_residual = reinterpret_cast<threadgroup half *>(so);",
    )
    body = replace(
        body,
        """            float m_old; float m_new; float corr; float row_sum;
            antfly_attention_online_row32(sc, sM, j, sp, j * 32u + kk, m_old, m_new, corr, row_sum);""",
        """            const float m_old = sM[j];
            const float m_new = max(m_old, simd_max(sc));
            float corr = 1.0f;
            float e = 0.0f;
            if (m_new > -3.0e+38f) {
                corr = m_old > -3.0e+38f ? exp(m_old - m_new) : 0.0f;
                e = sc > -3.0e+38f ? exp(sc - m_new) : 0.0f;
            }
            const uint index = j * 32u + kk;
            const half high = half(e);
            sp[index] = high;
            sp_residual[index] = half(e - float(high));
            const float row_sum = simd_sum(e);""",
    )
    body = replace(
        body,
        "simdgroup_load(mp, sp + kk8 * 8u, 32u);",
        "simdgroup_load(mp, sp + kk8 * 8u, 32u); "
        "simdgroup_half8x8 mp_residual; simdgroup_load(mp_residual, sp_residual + kk8 * 8u, 32u);",
    )
    before = "simdgroup_multiply_accumulate(mo[dt], mp, mv, mo[dt]);"
    return replace(
        body,
        before,
        before + " simdgroup_multiply_accumulate(mo[dt], mp_residual, mv, mo[dt]);",
    )


for q, p in product((False, True), repeat=2):
    name = (
        "_".join(
            part for part, enabled in (("query", q), ("probability", p)) if enabled
        )
        or "control"
    )
    body = query_residual(original) if q else original
    if p:
        body = probability_residual(body)
    (root / f"flash-residual-{name}.msl").write_text(body)
