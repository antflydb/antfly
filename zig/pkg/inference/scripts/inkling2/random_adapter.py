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

"""A seeded random PEFT LoRA adapter for Inkling 2 Mini, for comparing the
ops session's merged adapter with the resident Metal adapter path:

    uv run --with numpy --with safetensors random_adapter.py MODEL_DIR OUT_DIR [--rank 8] [--std 0.02] [--head]

Targets every layer's q, k, v and o projections (and lm_head with --head),
F32 factors, B nonzero so the adapter changes the outputs.
"""

import argparse
import json
import os

import numpy as np
from safetensors.numpy import save_file

parser = argparse.ArgumentParser()
parser.add_argument("model")
parser.add_argument("out")
parser.add_argument("--rank", type=int, default=8)
parser.add_argument("--std", type=float, default=0.02)
parser.add_argument("--head", action="store_true")
parser.add_argument("--seed", type=int, default=7)
args = parser.parse_args()
text = json.load(open(os.path.join(args.model, "config.json")))["text_config"]
hidden = text["hidden_size"]
q = text["num_attention_heads"] * text["head_dim"]
kv = text["num_key_value_heads"] * text["head_dim"]
rng = np.random.default_rng(args.seed)
tensors = {}
modules = []
for layer in range(text["num_hidden_layers"]):
    for name, (inp, out) in {
        "q_proj": (hidden, q),
        "k_proj": (hidden, kv),
        "v_proj": (hidden, kv),
        "o_proj": (q, hidden),
    }.items():
        module = "model.language_model.layers.%d.self_attn.%s.linear" % (layer, name)
        modules.append(module)
        tensors["base_model.model.%s.lora_A.weight" % module] = (
            rng.standard_normal((args.rank, inp)) * args.std
        ).astype(np.float32)
        tensors["base_model.model.%s.lora_B.weight" % module] = (
            rng.standard_normal((out, args.rank)) * args.std
        ).astype(np.float32)
if args.head:
    vocab = text.get("unpadded_vocab_size") or text["vocab_size"]
    modules.append("lm_head")
    tensors["base_model.model.lm_head.lora_A.weight"] = (
        rng.standard_normal((args.rank, hidden)) * args.std
    ).astype(np.float32)
    tensors["base_model.model.lm_head.lora_B.weight"] = (
        rng.standard_normal((vocab, args.rank)) * args.std
    ).astype(np.float32)
os.makedirs(args.out, exist_ok=True)
save_file(tensors, os.path.join(args.out, "adapter_model.safetensors"))
json.dump(
    {
        "base_model_name_or_path": "thinkingmachines/Inkling-2-Mini",
        "peft_type": "LORA",
        "task_type": "CAUSAL_LM",
        "inference_mode": True,
        "r": args.rank,
        "lora_alpha": 2.0 * args.rank,
        "lora_dropout": 0.0,
        "bias": "none",
        "target_modules": modules,
    },
    open(os.path.join(args.out, "adapter_config.json"), "w"),
    indent=1,
)
print("wrote %d modules to %s" % (len(modules), args.out))
