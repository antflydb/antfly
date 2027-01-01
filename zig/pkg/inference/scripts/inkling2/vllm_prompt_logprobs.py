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

"""vLLM's teacher-forced top-k log-probabilities for the chunks of an
`antfly-inference-inkling2-logits` dump, for `kl_divergence.py vllm`.

  vllm_prompt_logprobs.py MODEL_DIR DUMP OUT.npz [--k 20] [--gpu-memory-utilization 0.4]

Each chunk is one prompt of the dump's token ids (no special tokens added);
prompt_logprobs[i] scores token i after tokens 0..i-1, which is the dump's
row i-1. Writes tokens [chunks, context], topk_ids and topk_logprobs
[chunks, context-1, k] (descending) and actual_logprobs [chunks, context-1].
"""

import argparse
import struct

import numpy as np


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("model")
    parser.add_argument("dump")
    parser.add_argument("out")
    parser.add_argument("--k", type=int, default=20)
    parser.add_argument("--gpu-memory-utilization", type=float, default=0.4)
    args = parser.parse_args()
    with open(args.dump, "rb") as f:
        head = f.read(24)
    assert head[:8] == b"INK2LGT1"
    context, vocab, chunks, rows = struct.unpack("<4I", head[8:24])
    tokens = np.fromfile(
        args.dump, dtype="<i4", count=chunks * context, offset=24
    ).reshape(chunks, context)

    from vllm import LLM, SamplingParams
    from vllm.inputs import TokensPrompt

    llm = LLM(
        model=args.model,
        max_model_len=2 * context,
        max_num_seqs=4,
        max_logprobs=args.k,
        gpu_memory_utilization=args.gpu_memory_utilization,
        enable_prefix_caching=False,
        # Text only, as the speed references run it: no vision profile.
        limit_mm_per_prompt={"image": 0},
    )
    params = SamplingParams(
        max_tokens=1, temperature=0.0, prompt_logprobs=args.k, detokenize=False
    )
    outputs = llm.generate(
        [TokensPrompt(prompt_token_ids=[int(t) for t in row]) for row in tokens], params
    )
    topk_ids = np.zeros((chunks, rows, args.k), dtype=np.int32)
    topk_lp = np.zeros((chunks, rows, args.k), dtype=np.float32)
    actual = np.zeros((chunks, rows), dtype=np.float32)
    for c, output in enumerate(outputs):
        scored = output.prompt_logprobs
        assert len(scored) == context and scored[0] is None
        for i in range(1, context):
            entry = scored[i]
            actual[c, i - 1] = entry[int(tokens[c, i])].logprob
            ranked = sorted(
                (
                    (v.rank, t, v.logprob)
                    for t, v in entry.items()
                    if v.rank is not None and v.rank <= args.k
                )
            )
            assert len(ranked) >= args.k, (c, i, len(ranked))
            for j, (_, t, lp) in enumerate(ranked[: args.k]):
                topk_ids[c, i - 1, j] = t
                topk_lp[c, i - 1, j] = lp
    np.savez(
        args.out,
        tokens=tokens,
        topk_ids=topk_ids,
        topk_logprobs=topk_lp,
        actual_logprobs=actual,
    )
    print(f"wrote {args.out}: chunks={chunks} context={context} k={args.k}")


if __name__ == "__main__":
    main()
