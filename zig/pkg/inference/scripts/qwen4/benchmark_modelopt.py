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

"""Offline PyTorch benchmark fixture for the pinned 35B-A3B ModelOpt release."""

import json
from contextlib import ExitStack
from copy import deepcopy

import torch
from safetensors import safe_open
from torch import nn
from torch.utils.checkpoint import checkpoint


class FrozenShards(nn.Module):
    """Map just the selected E4M3 embedding rows, keeping the large table on disk."""

    def __init__(self, shards, scale, shape):
        super().__init__()
        if (
            not shards
            or scale.numel() != 1
            or not torch.isfinite(scale).all()
            or scale.item() <= 0
        ):
            raise ValueError("Invalid embedding shards or scale")
        self.shards = shards
        self.scale = scale
        self.rows, self.width = shards[0].shape
        if (len(shards) * self.rows, self.width) != tuple(shape) or any(
            x.shape != shards[0].shape or x.dtype != torch.float8_e4m3fn for x in shards
        ):
            raise ValueError("Invalid sharded FP8 table")
        # Transformers uses weight.device to place indices.
        self.register_buffer("weight", torch.empty(0), persistent=False)

    def forward(self, ids):
        index = ids.flatten().cpu()
        if index.min() < 0 or index.max() >= self.rows * len(self.shards):
            raise ValueError("Embedding index out of range")
        out = torch.empty((len(index), self.width), dtype=torch.uint8)
        parts = index // self.rows
        for part in parts.unique().tolist():
            mask = parts == part
            out[mask] = self.shards[part].view(torch.uint8)[index[mask] % self.rows]
        return (
            (out.view(torch.float8_e4m3fn).float() * self.scale)
            .bfloat16()
            .view(*ids.shape, self.width)
        )


# Lookup both nibbles at once. One I32 index per packed byte avoids
# allocating two I64 indices for every byte in a wide expert bank.
def pair_table(device):
    levels = (0.0, 0.5, 1.0, 1.5, 2.0, 3.0, 4.0, 6.0)
    levels += tuple(-x for x in levels)
    return torch.tensor(
        [(levels[byte & 15], levels[byte >> 4]) for byte in range(256)],
        dtype=torch.float32,
        device=device,
    )


def unpack(packed, scales, multiplier, table=None):
    # ModelOpt stores adjacent E2M1 codes with the first element in the low nibble.
    if (
        packed.ndim != 3
        or multiplier.shape != (packed.shape[0],)
        or packed.dtype != torch.uint8
        or scales.dtype != torch.float8_e4m3fn
        or packed.shape[:-1] != scales.shape[:-1]
        or packed.size(-1) != 8 * scales.size(-1)
    ):
        raise ValueError("Invalid NVFP4 layout")
    table = pair_table(packed.device) if table is None else table
    weights = table.index_select(0, packed.flatten().int()).view(*scales.shape, 16)
    weights.mul_(scales.float().unsqueeze(-1))
    weights.mul_(multiplier.view(-1, 1, 1, 1))
    return weights.flatten(-2).bfloat16()


class PackedExperts(nn.Module):
    """Keep frozen MoE banks packed. Recompute only the visited rows on backward."""

    def __init__(self, bank, prefix, read, device, *, recompute=True):
        super().__init__()
        # The meta module provides the library operator and has no physical weights.
        object.__setattr__(self, "template", bank)
        self.recompute = recompute
        self.register_buffer("pairs", pair_table(device), persistent=False)
        for proj in ("gate", "up", "down"):
            for suffix in ("weight", "weight_scale", "weight_scale_2"):
                rows = [
                    read(f"{prefix}.{i}.{proj}_proj.{suffix}")
                    for i in range(bank.num_experts)
                ]
                data = torch.stack(rows).to(device)
                if suffix == "weight_scale":
                    if data.dtype != torch.float8_e4m3fn:
                        raise ValueError("Expected E4M3 scales")
                    data = data.view(torch.uint8)
                self.register_buffer(proj + "_" + suffix, data, persistent=False)

    def expand(self, proj, ids):
        def select(suffix):
            return getattr(self, proj + "_" + suffix).index_select(0, ids)

        return unpack(
            select("weight"),
            select("weight_scale").view(torch.float8_e4m3fn),
            select("weight_scale_2"),
            self.pairs,
        )

    def apply_bank(self, x, indices, weights):
        active, remap = indices.unique(return_inverse=True)
        bank = deepcopy(self.template)
        bank.num_experts = len(active)
        bank.gate_up_proj = nn.Parameter(
            torch.cat(
                [self.expand(p, active) for p in ("gate", "up")], dim=1
            ),
            requires_grad=False,
        )
        bank.down_proj = nn.Parameter(
            self.expand("down", active), requires_grad=False
        )
        return bank(x, remap, weights)

    def forward(self, x, indices, weights):
        if self.recompute and torch.is_grad_enabled() and (x.requires_grad or weights.requires_grad):
            return checkpoint(
                self.apply_bank,
                x,
                indices,
                weights,
                use_reentrant=False,
                preserve_rng_state=False,
            )
        return self.apply_bank(x, indices, weights)


@torch.no_grad()
def load_model(path, device="cuda", *, recompute=True):
    from transformers.models.qwen4_exp.modeling_qwen4_exp import (
        Qwen4ExpConfig,
        Qwen4ExpForConditionalGeneration,
    )

    raw = json.loads((path / "config.json").read_text())
    if (
        raw["model_type"] != "qwen4_moe"
        or raw["text_config"]["num_hidden_layers"] != 40
        or raw["quantization_config"]["quant_method"] != "modelopt"
    ):
        raise ValueError("Expected the Qwen4 35B-A3B ModelOpt release")
    config = Qwen4ExpConfig.from_dict(raw)
    config._attn_implementation = "eager"
    config._experts_implementation = "grouped_mm"
    with torch.device("meta"):
        model = Qwen4ExpForConditionalGeneration(config)
    model.requires_grad_(False)
    for tower, name in [
        (model.model.language_model, "rotary_emb"),
        (model.model.visual, "rotary_pos_emb"),
    ]:
        setattr(tower, name, type(getattr(tower, name))(tower.config).to(device))
    index = json.loads((path / "model.safetensors.index.json").read_text())[
        "weight_map"
    ]
    with ExitStack() as stack:
        handles = {}
        root = path.resolve()

        def read(name):
            shard = index[name]
            if shard not in handles:
                file = (root / shard).resolve()
                if not file.is_relative_to(root):
                    raise ValueError("Invalid checkpoint shard path")
                handles[shard] = stack.enter_context(safe_open(file, framework="pt"))
            return handles[shard].get_tensor(name)

        for name, tensor in model.state_dict().items():
            key, attr = name.rsplit(".", 1)
            parent = model.get_submodule(key)
            if ".mlp.experts." in name:
                if attr not in ("gate_up_proj", "down_proj"):
                    raise ValueError(name)
                continue
            elif name.endswith(".ngram_embedding.weight"):
                count = sum(n.startswith(key + ".shard_") for n in index)
                shards = [read(f"{key}.shard_{i}.weight") for i in range(count)]
                model.set_submodule(
                    key, FrozenShards(shards, read(key + ".weight_scale"), tensor.shape)
                )
                continue
            else:
                value = read(name)
                if value.shape != tensor.shape:
                    raise ValueError(f"{name} {value.shape} != {tensor.shape}")
                value = value.to(device)
            if isinstance(getattr(parent, attr), nn.Parameter):
                value = nn.Parameter(value, requires_grad=False)
            setattr(parent, attr, value)
        for i, layer in enumerate(model.model.language_model.layers):
            layer.mlp.experts = PackedExperts(
                layer.mlp.experts,
                f"model.language_model.layers.{i}.mlp.experts",
                read,
                device,
                recompute=recompute,
            )
            if i % 5 == 4:
                print(f"Loaded {i + 1} decoder blocks", flush=True)
    if any(t.is_meta for t in [*model.parameters(), *model.buffers()]):
        raise ValueError("Unbound checkpoint tensor")
    return model.eval()


class Chat:
    """The release's reasoning-off prompt with one optional user image."""

    def __init__(self, path, model):
        from tokenizers import Tokenizer
        from transformers.models.qwen2_vl.image_processing_pil_qwen2_vl import (
            Qwen2VLImageProcessorPil,
        )

        self.model = model
        self.device = model.device
        self.tokens = Tokenizer.from_file(str(path / "tokenizer-compat/tokenizer.json"))
        cfg = json.loads((path / "preprocessor_config.json").read_text())
        self.processor = Qwen2VLImageProcessorPil(
            **{
                k: cfg[k]
                for k in (
                    "size",
                    "patch_size",
                    "temporal_patch_size",
                    "merge_size",
                    "image_mean",
                    "image_std",
                )
            }
        )

    def encode(self, text):
        ids = self.tokens.encode(text, add_special_tokens=False).ids
        if any(i >= 248044 for i in ids):
            raise ValueError("Unexpected control token in training text")
        return ids

    def prepare(self, record, root, image):
        from PIL import Image

        messages = record["messages"]
        if (
            len(messages) < 2
            or messages[-1]["role"] != "assistant"
            or not messages[-1]["content"].strip()
        ):
            raise ValueError("Missing assistant target")
        if image != ("image" in record):
            raise ValueError("Image presence disagrees with training plan")
        ids = [248045, *self.encode("system\nReasoning effort is set to off."), 248046]
        inputs = {}
        for i, turn in enumerate(messages[:-1]):
            role = turn["role"]
            if role not in ("user", "assistant", "system"):
                raise ValueError("Unsupported chat role")
            ids.extend([*self.encode("\n"), 248045])
            if image and i == len(messages) - 2:
                if role != "user":
                    raise ValueError("Expected a final image question")
                file = (root / record["image"]).resolve()
                if not file.is_relative_to(root.resolve()):
                    raise ValueError("Expected an image within the dataset directory")
                with Image.open(file) as im:
                    pixels = self.processor(
                        images=im.convert("RGB"), return_tensors="pt"
                    )
                patches = int(pixels.image_grid_thw.prod().item())
                if patches > 768:
                    raise ValueError("Image exceeds the native training limit")
                count = patches // self.processor.merge_size**2
                ids.extend(self.encode("user\n"))
                ids.extend([248053, *([248056] * count), 248054])
                ids.extend(self.encode(turn["content"]))
                inputs.update(
                    pixel_values=pixels.pixel_values.to(self.device),
                    image_grid_thw=pixels.image_grid_thw.to(self.device),
                )
            elif role == "assistant":
                ids.extend(
                    [
                        *self.encode("assistant\n"),
                        248068,
                        248069,
                        *self.encode(turn["content"].strip()),
                    ]
                )
            else:
                ids.extend(self.encode(role + "\n" + turn["content"]))
            ids.append(248046)
        ids.extend(
            [*self.encode("\n"), 248045, *self.encode("assistant\n"), 248068, 248069]
        )
        target = [*self.encode(messages[-1]["content"].strip()), 248046]
        ids.extend(target[:-1])
        if len(ids) > 256 or len(target) > 32:
            raise ValueError("Training input exceeds the qualified context")
        inputs["input_ids"] = torch.tensor([ids], device=self.device)
        if image:
            inputs["mm_token_type_ids"] = (inputs["input_ids"] == 248056).int()
        return inputs, torch.tensor(target, device=self.device)

    def reference(self, inputs, count):
        return self.model(**inputs, use_cache=False, logits_to_keep=count).logits
