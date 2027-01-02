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

"""Run the vLLM CLI with the vision tower's varlen flash attention replaced by
PyTorch SDPA, one sequence at a time.

On a GB10 with driver 580 (CUDA 13.0) vllm_flash_attn's FA2 kernels fail with
"PTX was compiled with an unsupported toolchain", so vLLM 0.35 cannot run the
Inkling 2 vision encoder there. The Inkling 2 text path does not use these
kernels. This patch applies only to vllm.vllm_flash_attn.flash_attn_varlen_func
(the vision encoder's call); the replacement computes the same exact softmax
attention (non-causal, per cu_seqlens segment) in bf16 with torch's own
fused kernels. The patch runs at import, so forked and spawned workers get it.

    python -I vllm_sdpa_launch.py serve <model> ...
"""

import sys

import torch
import torch.nn.functional as F
import vllm.vllm_flash_attn as _fa


def _sdpa_varlen(
    q,
    k,
    v,
    cu_seqlens_q=None,
    cu_seqlens_k=None,
    max_seqlen_q=None,
    max_seqlen_k=None,
    softmax_scale=None,
    causal=False,
    **_ignored,
):
    assert cu_seqlens_q is not None and torch.equal(cu_seqlens_q, cu_seqlens_k)
    out = torch.zeros_like(q)
    bounds = cu_seqlens_q.tolist()
    for start, end in zip(bounds[:-1], bounds[1:]):
        if end <= start:
            continue
        qs, ks, vs = (t[start:end].transpose(0, 1).unsqueeze(0) for t in (q, k, v))
        o = F.scaled_dot_product_attention(
            qs, ks, vs, scale=softmax_scale, is_causal=causal
        )
        out[start:end] = o[0].transpose(0, 1)
    return out


_fa.flash_attn_varlen_func = _sdpa_varlen

if __name__ == "__main__":
    from vllm.entrypoints.cli.main import main

    sys.argv = ["vllm", *sys.argv[1:]]
    main()
