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

"""Capture a text first pass with upstream Transformers layers and streamed BF16 weights."""

import argparse
import json
from pathlib import Path
from types import SimpleNamespace

from capture_diffusiongemma_refinement import capture_layer_modules

import numpy as np
import torch
from safetensors import safe_open
from safetensors.torch import save_file
from transformers import DiffusionGemmaConfig
from transformers.models.diffusion_gemma import modeling_diffusion_gemma as model


TENSOR_NAMES = {
    "experts.down_proj": "ffn_down_exps.weight",
    "experts.gate_up_proj": "ffn_gate_up_exps.weight",
    "input_layernorm.weight": "attn_norm.weight",
    "layer_scalar": "layer_output_scale.weight",
    "post_attention_layernorm.weight": "post_attention_norm.weight",
    "post_feedforward_layernorm.weight": "post_ffw_norm.weight",
    "pre_feedforward_layernorm.weight": "ffn_norm.weight",
    "post_feedforward_layernorm_1.weight": "post_ffw_norm_1.weight",
    "post_feedforward_layernorm_2.weight": "post_ffw_norm_2.weight",
    "pre_feedforward_layernorm_2.weight": "pre_ffw_norm_2.weight",
    "router.per_expert_scale": "ffn_down_exps.scale",
    "router.proj.weight": "ffn_gate_inp.weight",
    "router.scale": "ffn_gate_inp.scale",
    "self_attn.o_proj.weight": "attn_output.weight",
    **{f"mlp.{p}_proj.weight": f"ffn_{p}.weight" for p in ("gate", "up", "down")},
    **{f"self_attn.{p}_proj.weight": f"attn_{p}.weight" for p in ("q", "k", "v")},
    **{f"self_attn.{p}_norm.weight": f"attn_{p}_norm.weight" for p in ("q", "k")},
}


class PrefixCache:
    is_compileable = False

    def __init__(self, layer_count):
        self.layers = [None] * layer_count

    def update(self, keys, values, layer_idx, **kwargs):
        self.layers[layer_idx] = SimpleNamespace(keys=keys, values=values)
        return keys, values


def as_bf16(tensor):
    if tensor.tensor_type.name == "BF16":
        return torch.from_numpy(tensor.data.view(np.uint16)).view(torch.bfloat16)
    if tensor.tensor_type.name == "F32":
        # GGUF expands the checkpoint's BF16 norms, router and scalar tensors.
        return torch.from_numpy(tensor.data).to(torch.bfloat16)
    raise ValueError(f"{tensor.name}: unsupported type {tensor.tensor_type.name}")


def weight_reader(path):
    if path.is_dir():
        shards = json.loads((path / "model.safetensors.index.json").read_text())[
            "weight_map"
        ]

        def read_checkpoint(_gguf_name, name):
            with safe_open(path / shards[name], framework="pt") as shard:
                return shard.get_tensor(name).to(torch.bfloat16)

        return read_checkpoint

    from gguf import GGUFReader

    tensors = {t.name: t for t in GGUFReader(path, mode="c").tensors}
    return lambda gguf_name, _name: as_bf16(tensors[gguf_name])


@torch.inference_mode()
def capture(
    config,
    weight,
    ids,
    device,
    layer_output_dir=None,
    layer_index=None,
    media=None,
    hidden_output_dir=None,
):
    config._attn_implementation = "eager"
    config._experts_implementation = "grouped_mm"
    if any(t.ndim != 2 or t.shape[0] != 1 or t.dtype != torch.int64 for t in ids):
        raise ValueError("expected one unpadded int64 prompt and one canvas")
    if sum(t.numel() for t in ids) > config.sliding_window:
        raise ValueError("fixture exceeds the sliding window")
    embedding = weight("token_embd.weight", "model.decoder.embed_tokens.weight")
    scale = torch.tensor(config.hidden_size**0.5, device=device, dtype=torch.bfloat16)
    hidden = [embedding[t].to(device) * scale for t in ids]
    hidden[1] = model.DiffusionGemmaRMSNorm(
        config.hidden_size, config.rms_norm_eps, with_scale=False
    ).to(device)(hidden[1])
    prompt_length = ids[0].numel()
    positions = [
        torch.arange(t.numel(), device=device)[None, :] + offset
        for t, offset in zip(ids, (0, prompt_length), strict=True)
    ]
    rotary = model.DiffusionGemmaTextRotaryEmbedding(config).to(device)
    embeddings = [
        {kind: rotary(h, pos, kind) for kind in set(config.layer_types)}
        for h, pos in zip(hidden, positions, strict=True)
    ]
    mask = torch.triu(
        torch.full(
            (1, 1, prompt_length, prompt_length),
            torch.finfo(torch.bfloat16).min,
            device=device,
            dtype=torch.bfloat16,
        ),
        diagonal=1,
    )
    if media is not None:
        placeholder, rows = media
        slots = (ids[0] == placeholder).to(device)
        count = int(slots.sum())
        if not count or rows.shape != (count, config.hidden_size):
            raise ValueError(
                "projected rows must match every media placeholder in order"
            )
        hidden[0][slots] = rows.to(device=device, dtype=hidden[0].dtype)
        if config.use_bidirectional_attention == "vision":
            groups = model.get_block_sequence_ids_for_mask(slots.long(), device)
            same_span = (groups[:, :, None] == groups[:, None, :]) & (
                groups[:, :, None] >= 0
            )
            mask.masked_fill_(same_span[:, None], 0)
    if hidden_output_dir is not None:
        hidden_output_dir.mkdir(parents=True, exist_ok=True)
    cache = PrefixCache(config.num_hidden_layers)
    for i, kind in enumerate(config.layer_types):
        with torch.device("meta"):
            encoder = model.DiffusionGemmaEncoderTextLayer(config, i)
            decoder = model.DiffusionGemmaDecoderTextLayer(config, i)
        prefix = f"blk.{i}."
        state = {
            name: weight(
                prefix + TENSOR_NAMES[name], f"model.decoder.layers.{i}.{name}"
            ).to(device)
            for name in decoder.state_dict()
        }
        decoder.load_state_dict(state, assign=True)
        state["layer_scalar"] = weight(
            prefix + "enc_layer_output_scale.weight",
            f"model.encoder.language_model.layers.{i}.layer_scalar",
        ).to(device)
        encoder.load_state_dict(state, assign=True)
        # Decoder layer i consumes only its own prefix KV. Interleaving the two
        # sides keeps the shared expert banks resident for one layer at a time.
        directory = layer_output_dir if i == layer_index else None
        with capture_layer_modules((encoder, decoder), config, directory, i):
            for side, net in enumerate((encoder, decoder)):
                hidden[side] = net.eval()(
                    hidden[side],
                    position_embeddings=embeddings[side][kind],
                    attention_mask=None if side else mask,
                    position_ids=positions[side],
                    cache=cache,
                )
                if hidden_output_dir is not None:
                    name = ("encoder", "decoder")[side]
                    hidden[side].float().cpu().numpy().astype("<f4", copy=False).tofile(
                        hidden_output_dir / f"{name}-{i:02d}.f32"
                    )
        cache.layers[i] = None
        del encoder, decoder, net, state
        if device.type == "mps":
            torch.mps.synchronize()
            torch.mps.empty_cache()

    norm = model.DiffusionGemmaRMSNorm(config.hidden_size, config.rms_norm_eps)
    norm.load_state_dict(
        {
            "weight": weight("output_norm.weight", "model.decoder.norm.weight").to(
                device
            )
        },
        assign=True,
    )
    logits = torch.nn.functional.linear(norm(hidden[1]), embedding.to(device)).float()
    cap = config.final_logit_softcapping
    return ((logits / cap).tanh() * cap).cpu()


def compare_native_logits(path, expected):
    reference = expected.numpy().reshape(-1, expected.shape[-1])
    if path.stat().st_size != reference.nbytes:
        raise ValueError("native logit file length differs from the reference")
    native = np.memmap(path, mode="r", dtype=np.float32, shape=reference.shape)
    matches = 0
    differences = 0
    maximum = 0.0
    squared_error = 0.0
    squared_norm = 0.0
    for observed, wanted in zip(native, reference, strict=True):
        delta = observed.astype(np.float64) - wanted
        squared_error += np.sum(delta * delta)
        squared_norm += np.sum(np.square(wanted, dtype=np.float64))
        maximum = max(maximum, float(np.max(np.abs(delta))))
        matches += int(np.argmax(observed) == np.argmax(wanted))
        differences += int(
            np.count_nonzero(observed.view(np.uint32) != wanted.view(np.uint32))
        )
    relative = float(np.sqrt(squared_error / squared_norm))
    print(
        json.dumps(
            dict(
                positions=len(native),
                logits=native.size,
                argmax_matches=matches,
                different_elements=differences,
                max_abs=maximum,
                relative_l2=relative,
            )
        )
    )
    if not relative < 0.03:
        raise ValueError("first-refinement relative L2 exceeds the 0.03 gate")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="Directory containing config.json")
    parser.add_argument(
        "weights",
        type=Path,
        help="Full BF16 text GGUF or sharded Google checkpoint directory",
    )
    parser.add_argument(
        "fixture",
        type=Path,
        help="Safetensors fixture or native CLI diffusion-ids.json with prompt_ids and canvas_ids",
    )
    parser.add_argument("output", type=Path)
    parser.add_argument("--device", default="mps")
    parser.add_argument(
        "--hidden-output-dir",
        type=Path,
        help="Write each layer output as raw FP32 for the native layer dump comparison",
    )
    parser.add_argument(
        "--native-logits",
        type=Path,
        help="Check raw FP32 first-pass logits from the same native invocation",
    )
    parser.add_argument(
        "--layer-output-dir", type=Path, help="Write native layer fixture files"
    )
    parser.add_argument(
        "--layer-output-index", type=int, help="Encoder and decoder layer to capture"
    )
    parser.add_argument(
        "--media-embeddings",
        type=Path,
        help="Safetensors with projected vision embeddings in prompt order",
    )
    parser.add_argument(
        "--media-token-id",
        type=int,
        help="Image or video placeholder ID emitted by the processor",
    )
    args = parser.parse_args()
    if (args.media_embeddings is None) != (args.media_token_id is None):
        parser.error("supply --media-embeddings and --media-token-id together")
    if (args.layer_output_dir is None) != (args.layer_output_index is None):
        parser.error("supply --layer-output-dir and --layer-output-index together")
    config = DiffusionGemmaConfig.from_pretrained(args.config, local_files_only=True)
    if (
        args.layer_output_index is not None
        and not 0 <= args.layer_output_index < config.text_config.num_hidden_layers
    ):
        parser.error("--layer-output-index is outside the checkpoint layer range")
    names = ("prompt_ids", "canvas_ids")
    if args.fixture.suffix == ".json":
        document = json.loads(args.fixture.read_text())
        ids = [torch.tensor([document[name]], dtype=torch.long) for name in names]
    else:
        with safe_open(args.fixture, framework="pt") as reader:
            ids = [reader.get_tensor(name) for name in names]
    if ids[1].numel() != config.canvas_length:
        parser.error("fixture must contain one complete canvas")
    media = None
    if args.media_embeddings is not None:
        with safe_open(args.media_embeddings, framework="pt") as reader:
            if "prompt_ids" in reader.keys() and not torch.equal(
                reader.get_tensor("prompt_ids"), ids[0]
            ):
                parser.error("projected media was captured for different prompt IDs")
            media = args.media_token_id, reader.get_tensor("embeddings")
    logits = capture(
        config.text_config,
        weight_reader(args.weights),
        ids,
        torch.device(args.device),
        args.layer_output_dir,
        args.layer_output_index,
        media,
        args.hidden_output_dir,
    )
    save_file(
        dict(prompt_ids=ids[0], canvas_ids=ids[1], first_logits=logits), args.output
    )
    if args.native_logits is not None:
        compare_native_logits(args.native_logits, logits)


if __name__ == "__main__":
    main()
