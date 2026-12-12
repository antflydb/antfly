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

"""Emit the generated Metal functions used in the split-head qualification.

From this directory on an Apple GPU, run

    python3 a4b-metal-prefill-heads.py > heads.metal
    clang++ -std=c++17 -fobjc-arc -O2 -framework Metal -framework Foundation a4b-metal-prefill-heads.mm -o heads-replay
    ./heads-replay heads.metal

The optional CLI observer takes this same source through QUAL_HEAD_MSL.
QUAL_HEAD_VERIFY compares words on the real model. QUAL_HEAD_CONTROL forwards
the original dispatches. Timing runs use a separate process for each arm.
"""

import ast
import re
from pathlib import Path

root = Path(__file__).resolve().parents[3]
source = (root / "src/backends/metal_kernels.m").read_text()
msl = "".join(
    ast.literal_eval(line.strip())
    for line in source.splitlines()
    if re.fullmatch(r'\s*"(?:[^"\\]|\\.)*"', line)
)


def body(signature):
    start = msl.index(signature)
    return msl[start : msl.index("\n}\n", start) + 3]


print("""
#include <metal_stdlib>
using namespace metal;
struct antfly_metal_head_rms_rope_params {
    uint total_heads, head_dim, rope_dim, position;
    float theta, freq_scale, eps, value_scale;
    uint consecutive_pairs, heads_per_row, position_period;
};
struct antfly_metal_apply_row_norm_params { uint rows, hidden_size; float eps; };
struct antfly_metal_paged_f32_kv_seed_params {
    uint total_tokens, suffix_tokens, values_per_row, page_size, key_row_floats, v_row_stride;
};
""")
for signature in [
    "template<typename Input, bool Precomputed>\n__attribute__((always_inline)) inline float antfly_rms_tree_inverse",
    "__attribute__((always_inline)) inline bool antfly_rope_pair_indices",
    "kernel void antfly_apply_head_rms_rope(",
    "kernel void antfly_apply_rms_norm_rows(",
    "template<typename Out> __attribute__((always_inline)) inline void antfly_paged_kv_seed",
]:
    print(body(signature))

print(
    body("template<bool weighted, typename Output>\ninline void antfly_split_head_to")
)
print("""

kernel void control_seed(device const float *k, device const float *v, device half *ko,
    device half *vo, device const uint *pages, constant antfly_metal_paged_f32_kv_seed_params &p,
    uint i [[thread_position_in_grid]]) {
    antfly_paged_kv_seed(k,v,ko,vo,pages,p,i);
}
""")
print("struct antfly_qkv_head_params { antfly_metal_head_rms_rope_params q, k, v; };")
print(body("kernel void antfly_prefill_split_heads_f16_pages"))
print("""
kernel void compare_prefill_words(device const float *q, device const float *q_ref,
    device const half *k, device const half *v, device const float *k_ref, device const float *v_ref,
    device const uint *pages, constant antfly_metal_paged_f32_kv_seed_params &cache,
    device atomic_uint *errors, constant uint &q_count, uint i [[thread_position_in_grid]]) {
    if (i < q_count && as_type<uint>(q[i]) != as_type<uint>(q_ref[i]))
        atomic_fetch_add_explicit(errors,1u,memory_order_relaxed);
    if (i >= cache.suffix_tokens * cache.values_per_row) return;
    uint row=i/cache.values_per_row, col=i%cache.values_per_row;
    uint logical=cache.total_tokens-cache.suffix_tokens+row;
    uint physical=pages[logical/cache.page_size] + logical%cache.page_size;
    if (as_type<ushort>(k[physical*cache.key_row_floats+col]) != as_type<ushort>(half(k_ref[i])))
        atomic_fetch_add_explicit(errors+1,1u,memory_order_relaxed);
    if (as_type<ushort>(v[physical*cache.v_row_stride+col]) != as_type<ushort>(half(v_ref[i])))
        atomic_fetch_add_explicit(errors+2,1u,memory_order_relaxed);
}
""")

print("""
kernel void copy_validation_input(device const uint *input, device uint *output, uint i [[thread_position_in_grid]]) {
    output[i]=input[i];
}
""")
print("""
kernel void snapshot_paged_head_words(device const uint *q, device const ushort *k,
    device const ushort *v, device const uint *pages, constant antfly_metal_paged_f32_kv_seed_params &cache,
    constant uint &q_count, device uint *words, uint i [[thread_position_in_grid]]) {
    if (i<q_count) words[i]=q[i];
    if (i>=cache.suffix_tokens*cache.values_per_row) return;
    uint logical=cache.total_tokens-cache.suffix_tokens+i/cache.values_per_row;
    uint physical=pages[logical/cache.page_size]+logical%cache.page_size;
    uint col=i%cache.values_per_row;
    words[q_count+i]=uint(k[physical*cache.key_row_floats+col])|(uint(v[physical*cache.v_row_stride+col])<<16u);
}
""")
