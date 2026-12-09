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

"""Measure vLLM prefill and decode on the prompt IDs from one native text run."""

import argparse
import hashlib
import json
import re
import statistics
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    weights = parser.add_mutually_exclusive_group(required=True)
    weights.add_argument(
        "--gguf",
        type=Path,
        help="Decoder-only GGUF in a directory without a projector",
    )
    weights.add_argument(
        "--safetensors",
        type=Path,
        help="Local Hugging Face checkpoint in its published dtype",
    )
    parser.add_argument(
        "--metadata",
        type=Path,
        help="Matching Hugging Face config and tokenizer directory",
    )
    parser.add_argument(
        "--native-log",
        required=True,
        type=Path,
        help="Text generation log from --print-prompt-token-ids",
    )
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--max-tokens", type=int, default=64)
    parser.add_argument("--context", type=int, default=1024)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--gpu-memory-utilization", type=float, default=0.28)
    args = parser.parse_args()
    if args.gguf and not args.metadata:
        parser.error("--gguf requires --metadata")
    matches = re.findall(
        r"^prompt_token_ids:((?: [0-9]+)+)$", args.native_log.read_text(), re.MULTILINE
    )
    if len(matches) != 1:
        parser.error(
            "the native log must contain exactly one complete prompt_token_ids line"
        )
    ids = [int(token) for token in matches[0].split()]
    if (
        args.max_tokens < 2
        or args.repeats < 1
        or args.context < len(ids) + args.max_tokens
    ):
        parser.error(
            "require at least two output tokens, one repeat, and context for the full request"
        )

    import vllm

    checkpoint = args.gguf or args.safetensors
    metadata = args.metadata or checkpoint
    engine_options = {}
    if args.gguf:
        with args.gguf.open("rb") as source:
            identity = {
                "gguf_sha256": hashlib.file_digest(source, "sha256").hexdigest()
            }
        engine_options.update(config_format="gguf", load_format="gguf", dtype="half")
    else:
        shards = sorted(checkpoint.glob("*.safetensors"))
        if not shards:
            parser.error("expected safetensors weights in the checkpoint directory")
        digests = {}
        for shard in shards:
            with shard.open("rb") as source:
                digests[shard.name] = hashlib.file_digest(source, "sha256").hexdigest()
        identity = {"safetensors_sha256": digests}
        engine_options.update(load_format="safetensors", dtype="auto")
    model = vllm.LLM(
        model=str(checkpoint.absolute()),
        hf_config_path=str(metadata.resolve()),
        tokenizer=str(metadata.resolve()),
        kv_cache_dtype="auto",
        **engine_options,
        language_model_only=True,
        disable_log_stats=False,
        enable_prefix_caching=False,
        max_num_seqs=1,
        max_model_len=args.context,
        gpu_memory_utilization=args.gpu_memory_utilization,
        generation_config="vllm",
    )
    sampling = vllm.SamplingParams(
        temperature=0, max_tokens=args.max_tokens, ignore_eos=True, detokenize=False
    )
    samples = []
    for iteration in range(1 + args.repeats):
        (result,) = model.generate(
            [{"prompt_token_ids": ids}], sampling, use_tqdm=False
        )
        tokens = list(result.outputs[0].token_ids)
        if (
            result.prompt_token_ids != ids
            or len(tokens) != args.max_tokens
            or result.num_cached_tokens
        ):
            raise ValueError("vLLM did not execute the full requested workload")
        timing = result.metrics
        if (
            timing is None
            or not timing.last_token_ts
            > timing.first_token_ts
            > timing.scheduled_ts
            > 0
        ):
            raise ValueError("vLLM did not return ordered engine phase timestamps")
        prefill_s = timing.first_token_ts - timing.scheduled_ts
        decode_s = timing.last_token_ts - timing.first_token_ts
        samples.append(
            {
                "warmup": iteration == 0,
                "prefill_ms": prefill_s * 1000,
                "decode_ms": decode_s * 1000,
                "prefill_tok_s": len(ids) / prefill_s,
                "decode_tok_s": (len(tokens) - 1) / decode_s,
                "output_ids": tokens,
            }
        )

    report = {
        "vllm": vllm.__version__,
        **identity,
        "context": args.context,
        "gpu_memory_utilization": args.gpu_memory_utilization,
        "prompt_ids": ids,
        "samples": samples,
        "medians": {
            key: statistics.median(sample[key] for sample in samples[1:])
            for key in ("prefill_ms", "decode_ms", "prefill_tok_s", "decode_tok_s")
        },
    }
    args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
