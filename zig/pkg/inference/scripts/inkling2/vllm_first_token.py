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

"""vLLM's first-token log-probabilities for Inkling 2 image prompts, the
reference of the release test "Inkling 2 ops image prompts agree with
vLLM's first token" (ANTFLY_INKLING2_VLLM_FIRST_TOKEN=OUT.json).

    vllm_first_token.py MODEL_DIR OUT.json IMAGE.png[:TEXT]... [--k 20]

Each prompt is one user turn of the image then the text, continued from an
empty assistant message with reasoning effort 0 (image_bench.py's vLLM
request). Writes a list of {image, text, prompt_tokens, top: [[id,
logprob], ...]} with the top k descending. Runs the vision tower's varlen
attention through SDPA (vllm_sdpa_launch.py).
"""

import argparse
import base64
import importlib.util
import json
import os

DEFAULT_TEXT = "Describe this image in two sentences. What number is on the sign?"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("model")
    parser.add_argument("out")
    parser.add_argument("cases", nargs="+")
    parser.add_argument("--k", type=int, default=20)
    parser.add_argument("--gpu-memory-utilization", type=float, default=0.5)
    # A second reference for reference-against-reference drift: the same
    # model and prompts with another prefill schedule.
    parser.add_argument("--max-num-batched-tokens", type=int, default=None)
    parser.add_argument("--enforce-eager", action="store_true")
    args = parser.parse_args()

    here = os.path.dirname(os.path.abspath(__file__))
    spec = importlib.util.spec_from_file_location(
        "vllm_sdpa_launch", os.path.join(here, "vllm_sdpa_launch.py")
    )
    spec.loader.exec_module(importlib.util.module_from_spec(spec))

    from vllm import LLM, SamplingParams

    llm = LLM(
        model=args.model,
        max_model_len=32768,
        max_num_seqs=1,
        gpu_memory_utilization=args.gpu_memory_utilization,
        enable_prefix_caching=False,
        limit_mm_per_prompt={"image": 1},
        enforce_eager=args.enforce_eager,
        **(
            {
                "max_num_batched_tokens": args.max_num_batched_tokens,
                "enable_chunked_prefill": True,
            }
            if args.max_num_batched_tokens
            else {}
        ),
    )
    params = SamplingParams(max_tokens=1, temperature=0, logprobs=args.k)
    results = []
    for case in args.cases:
        image, _, text = case.partition(":")
        text = text or DEFAULT_TEXT
        with open(image, "rb") as f:
            data = base64.b64encode(f.read()).decode()
        messages = [
            {
                "role": "user",
                "content": [
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:image/png;base64,{data}"},
                    },
                    {"type": "text", "text": text},
                ],
            },
            {"role": "assistant", "content": ""},
        ]
        out = llm.chat(
            messages,
            params,
            continue_final_message=True,
            add_generation_prompt=False,
            chat_template_kwargs={"reasoning_effort": 0},
        )[0]
        first = out.outputs[0].logprobs[0]
        top = sorted(
            ((int(i), float(lp.logprob)) for i, lp in first.items()),
            key=lambda p: -p[1],
        )[: args.k]
        results.append(
            {
                "image": os.path.abspath(image),
                "text": text,
                "prompt_tokens": len(out.prompt_token_ids),
                "top": top,
            }
        )
        print(
            "case %s prompt_tokens=%d top=%s"
            % (image, len(out.prompt_token_ids), top[:3]),
            flush=True,
        )
    with open(args.out, "w") as f:
        json.dump(results, f)


if __name__ == "__main__":
    main()
