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

"""SM121 causal GQA prefill with token-major paged F16 K/V and F32 output."""

import argparse
import triton
import triton.language as tl


@triton.jit
def antfly_paged_causal_prefill_f16_d256(
    output,
    query,
    key,
    value,
    block_table,
    rows,
    heads,
    capacity,
    block_count,
    query_start,
    M: tl.constexpr,
    N: tl.constexpr,
):
    block = tl.program_id(0)
    head = tl.program_id(1)
    queries = block * M + tl.arange(0, M)
    keys = tl.arange(0, N)
    dim = tl.arange(0, 256)
    indices = (queries[:, None] * heads + head) * 256 + dim[None, :]
    q = tl.load(query + indices, queries[:, None] < rows, 0.0).to(tl.float16)
    # A finite seed also handles empty page tables and fully masked tiles.
    maximum = tl.full((M,), -3.402823466e38, tl.float32)
    denominator = tl.full((M,), 0.0, tl.float32)
    accumulator = tl.full((M, 256), 0.0, tl.float32)
    visible = query_start + rows
    for start in range(0, query_start + tl.minimum((block + 1) * M, rows), N):
        token = start + keys
        if block_count != 0:
            page = tl.load(
                block_table + token // 16,
                (token < visible) & (token // 16 < block_count),
                0xFFFFFFFF,
            )
            physical = page.to(tl.int64) * 16 + token % 16
        else:
            physical = token.to(tl.int64)
        valid = (token < visible) & (physical < capacity)
        offsets = ((physical * (heads // 4) + head // 4) * 256)[:, None] + dim[None, :]
        k = tl.load(key + offsets, valid[:, None], 0.0)
        scores = tl.dot(q, tl.trans(k)) * 0.0625
        scores = tl.where(
            valid[None, :] & (token[None, :] <= query_start + queries[:, None]),
            scores,
            -float("inf"),
        )
        updated = tl.maximum(maximum, tl.max(scores, 1))
        scale = tl.exp(maximum - updated)
        weights = tl.exp(scores - updated[:, None])
        v = tl.load(value + offsets, valid[:, None], 0.0)
        accumulator = tl.dot(weights.to(tl.float16), v, accumulator * scale[:, None])
        denominator = denominator * scale + tl.sum(weights, 1)
        maximum = updated
    normalized = accumulator / tl.where(denominator > 0.0, denominator, 1.0)[:, None]
    tl.store(output + indices, normalized, queries[:, None] < rows)


def generate(output):
    from producer_support import compile_program, emit, profiles, write_manifest

    # The m128n64 schedule shares the family prefix but has its own producer.
    (spec,) = [
        p
        for p in profiles("paged_causal_prefill_f16")
        if p["producer"] == "paged_causal_prefill_f16.py"
    ]
    signature = dict(
        output="*fp32",
        query="*fp32",
        key="*fp16",
        value="*fp16",
        block_table="*u32",
        rows="i32",
        heads="i32",
        capacity="u32",
        block_count="u32",
        query_start="i32",
    )
    data = compile_program(
        antfly_paged_causal_prefill_f16_d256,
        signature,
        dict(M=64, N=64),
        range(4),
        spec,
        dict(num_stages=1),
    )
    write_manifest(output, [emit(output, spec, data)])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    generate(parser.parse_args().output)
