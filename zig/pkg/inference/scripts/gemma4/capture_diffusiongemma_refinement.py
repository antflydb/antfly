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

"""Capture deterministic BF16 model outputs for native canvas refinement comparisons."""

import argparse
import json
from contextlib import ExitStack, contextmanager
from pathlib import Path
from unittest.mock import patch


@contextmanager
def capture_decoder_attention(directory):
    if directory is None:
        yield
        return

    from safetensors.torch import save_file
    from transformers.models.diffusion_gemma import modeling_diffusion_gemma as model

    directory.mkdir(parents=True, exist_ok=True)
    reference = model.eager_attention_forward
    captured = set()

    def record(layer, q, k, v, mask, *args, **kwargs):
        result = reference(layer, q, k, v, mask, *args, **kwargs)
        if isinstance(layer, model.DiffusionGemmaDecoderTextAttention):
            kind = layer.layer_type
            if kind not in captured:
                if mask is not None or layer.scaling != 1 or q.shape[0] != 1:
                    raise ValueError(
                        "expected one unpadded decoder canvas and unit QK scale"
                    )
                tensors = dict(q=q[0], k=k[0], v=v[0], expected=result[0][0])
                save_file(
                    {
                        key: tensor.float().cpu().contiguous()
                        for key, tensor in tensors.items()
                    },
                    str(directory / (kind + ".safetensors")),
                )
                captured.add(kind)
        return result

    with patch.object(model, "eager_attention_forward", record):
        yield
    if captured != {"full_attention", "sliding_attention"}:
        raise RuntimeError(f"incomplete decoder attention capture: {captured}")


@contextmanager
def capture_decoder_projections(directory):
    if directory is None:
        yield
        return

    from safetensors.torch import save_file
    from transformers.models.diffusion_gemma import modeling_diffusion_gemma as model

    directory.mkdir(parents=True, exist_ok=True)
    attention = model.DiffusionGemmaDecoderTextAttention
    forward = attention.forward
    captured = set()
    encoder = model.DiffusionGemmaEncoderTextAttention
    encoder_forward = encoder.forward
    encoder_inputs = {}

    def record_encoder(layer, hidden_states, *args, **kwargs):
        if layer.layer_type not in encoder_inputs:
            encoder_inputs[layer.layer_type] = (
                layer.layer_idx,
                hidden_states[0].float().cpu().contiguous(),
            )
        return encoder_forward(layer, hidden_states, *args, **kwargs)

    def record(layer, hidden_states, position_embeddings, *args, **kwargs):
        result = forward(layer, hidden_states, position_embeddings, *args, **kwargs)
        if layer.layer_type not in captured:
            cos, sin = position_embeddings
            encoder_layer, encoder_hidden = encoder_inputs[layer.layer_type]
            if encoder_layer != layer.layer_idx:
                raise ValueError("encoder and decoder projection layers differ")
            tensors = {
                "encoder_hidden": encoder_hidden,
                "hidden": hidden_states[0],
                "cos": cos[0],
                "sin": sin[0],
                "projected": result[0][0],
            }
            save_file(
                {k: v.float().cpu().contiguous() for k, v in tensors.items()},
                str(directory / (layer.layer_type + ".safetensors")),
                metadata={"layer": str(layer.layer_idx)},
            )
            captured.add(layer.layer_type)
        return result

    with (
        patch.object(attention, "forward", record),
        patch.object(encoder, "forward", record_encoder),
    ):
        yield
    if captured != {"full_attention", "sliding_attention"}:
        raise RuntimeError(f"incomplete decoder projection capture: {captured}")


def capture_layer_outputs(network, directory, layer_index=None):
    return capture_layer_modules(
        network.modules(), network.config.text_config, directory, layer_index
    )


@contextmanager
def capture_layer_modules(layers, text_config, directory, layer_index=None):
    if directory is None:
        yield
        return

    from safetensors.torch import save_file
    from transformers.models.diffusion_gemma import modeling_diffusion_gemma as model

    directory.mkdir(parents=True, exist_ok=True)
    types = {
        model.DiffusionGemmaEncoderTextLayer: "encoder",
        model.DiffusionGemmaDecoderTextLayer: "decoder",
    }
    captures = {}

    def record_layer(layer, tensors, stack):
        def save(name, value):
            if name in tensors:
                raise ValueError(
                    f"layer executed twice during first refinement: {name}"
                )
            tensors[name] = value.detach().cpu().contiguous()

        def save_attention(module, inputs, output):
            save("attention", output[0][0].float())

        def save_router_logits(module, inputs, output):
            save("router_logits", output.float())

        def save_router(module, inputs, output):
            save("residual", inputs[0].float())
            save("topk_ids", output[2].long())
            save("topk_weights", output[1].float())

        def save_shared(module, inputs, output):
            save("shared_output", output[0].float())

        def save_routed(module, inputs, output):
            save("routed_output", output[0].float())

        def save_input(module, inputs):
            save("input", inputs[0][0].float())

        def save_output(module, inputs, output):
            save("output", output[0].float())

        stack.enter_context(layer.input_layernorm.register_forward_pre_hook(save_input))
        stack.enter_context(layer.self_attn.register_forward_hook(save_attention))
        stack.enter_context(layer.router.proj.register_forward_hook(save_router_logits))
        stack.enter_context(layer.router.register_forward_hook(save_router))
        stack.enter_context(
            layer.post_feedforward_layernorm_1.register_forward_hook(save_shared)
        )
        stack.enter_context(
            layer.post_feedforward_layernorm_2.register_forward_hook(save_routed)
        )
        stack.enter_context(layer.register_forward_hook(save_output))

    with ExitStack() as stack:
        for layer in layers:
            side = types.get(type(layer))
            if side is None or (
                layer_index is not None and layer.self_attn.layer_idx != layer_index
            ):
                continue
            key = (side, layer.self_attn.layer_type)
            if key not in captures:
                tensors = {}
                captures[key] = (layer.self_attn.layer_idx, tensors)
                record_layer(layer, tensors, stack)
        yield

    expected_kinds = (
        ("sliding_attention", "full_attention")
        if layer_index is None
        else (text_config.layer_types[layer_index],)
    )
    if set(captures) != {
        (side, kind) for side in types.values() for kind in expected_kinds
    }:
        raise ValueError("incomplete encoder/decoder layer coverage")
    for (side, kind), (index, tensors) in captures.items():
        if set(tensors) != {
            "input",
            "attention",
            "residual",
            "router_logits",
            "topk_ids",
            "topk_weights",
            "shared_output",
            "routed_output",
            "output",
        }:
            raise ValueError(f"incomplete {side} {kind} layer capture")
        save_file(
            tensors,
            str(directory / f"{side}_{kind}.safetensors"),
            metadata={"layer": str(index)},
        )


@contextmanager
def capture_first_expert_sums(directory):
    if directory is None:
        yield
        return

    import torch
    from safetensors.torch import save_file
    from transformers.integrations import moe
    from transformers.models.diffusion_gemma import modeling_diffusion_gemma as model

    directory.mkdir(parents=True, exist_ok=True)
    grouped_linear = moe._grouped_linear
    captured = set()

    def wrap(layer_type, side):
        forward = layer_type.forward

        def record(layer, *args, **kwargs):
            if layer.self_attn.layer_idx != 0 or side in captured:
                return forward(layer, *args, **kwargs)
            down = None

            def linear(hidden, weights, *extra, **options):
                nonlocal down
                down = grouped_linear(hidden, weights, *extra, **options)
                return down

            def save(module, inputs, output):
                _, ids, weights = inputs
                if down is None or down.shape != (ids.numel(), output.shape[-1]):
                    raise ValueError("expected a grouped expert down projection")
                # Transformers sorts the flattened expert IDs before grouped_mm.
                # Restore token/rank order before preserving its weighted FP32 rows.
                permutation = torch.sort(ids.flatten()).indices
                ungrouped = down[permutation.argsort()].reshape(*ids.shape, -1)
                products = ungrouped * weights.unsqueeze(-1)
                save_file(
                    {
                        "products": products.float().cpu().contiguous(),
                        "sum": output.float().cpu().contiguous(),
                    },
                    str(directory / f"{side}.safetensors"),
                )
                captured.add(side)

            with (
                patch.object(moe, "_grouped_linear", linear),
                layer.experts.register_forward_hook(save),
            ):
                return forward(layer, *args, **kwargs)

        return record

    with ExitStack() as stack:
        for layer_type, side in (
            (model.DiffusionGemmaEncoderTextLayer, "encoder"),
            (model.DiffusionGemmaDecoderTextLayer, "decoder"),
        ):
            stack.enter_context(
                patch.object(layer_type, "forward", wrap(layer_type, side))
            )
        yield
    if captured != {"encoder", "decoder"}:
        raise ValueError("missing first-layer expert sum")


@contextmanager
def capture_router_tables(network, directory):
    if directory is None:
        yield
        return

    from safetensors.torch import save_file
    from transformers.models.diffusion_gemma import modeling_diffusion_gemma as model

    directory.mkdir(parents=True, exist_ok=True)
    sides = {
        model.DiffusionGemmaEncoderTextLayer: "encoder",
        model.DiffusionGemmaDecoderTextLayer: "decoder",
    }
    expected = {
        f"{side}-{index}"
        for side in sides.values()
        for index in range(network.config.text_config.num_hidden_layers)
    }
    captured = set()
    current = None

    def enter_layer(layer, inputs):
        nonlocal current
        current = f"{sides[type(layer)]}-{layer.self_attn.layer_idx}"

    def record_router(module, inputs, output):
        if current not in expected or current in captured:
            raise ValueError(f"unexpected first-pass router invocation: {current}")
        probabilities, weights, ids = output
        save_file(
            {
                "probabilities": probabilities.detach().float().cpu().contiguous(),
                "ids": ids.detach().long().cpu().contiguous(),
                "weights": weights.detach().float().cpu().contiguous(),
            },
            str(directory / f"{current}.safetensors"),
            metadata={"device": str(probabilities.device)},
        )
        captured.add(current)

    with ExitStack() as stack:
        for module in network.modules():
            if type(module) in sides:
                stack.enter_context(module.register_forward_pre_hook(enter_layer))
            elif isinstance(module, model.DiffusionGemmaTextRouter):
                stack.enter_context(module.register_forward_hook(record_router))
        yield
    if captured != expected:
        raise ValueError(
            f"missing first-pass router tables: {sorted(expected - captured)}"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--device", default="cuda:0")
    parser.add_argument(
        "--conditioning-output",
        type=Path,
        help="Save four canvas rows and the conditioning MLP weights for native backend qualification",
    )
    parser.add_argument(
        "--soft-embedding-output",
        type=Path,
        help="Save the entire second-pass conditioning input for the native CUDA comparison",
    )
    parser.add_argument(
        "--attention-output-dir",
        type=Path,
        help="Capture the first sliding and full decoder attention operations",
    )
    parser.add_argument(
        "--projection-output-dir",
        type=Path,
        help="Save each attention type's hidden input, rotary tables and output projection",
    )
    parser.add_argument(
        "--layer-output-dir",
        type=Path,
        help="Capture encoder and decoder residuals, expert routing, branch outputs and final hidden states",
    )
    parser.add_argument(
        "--layer-output-index",
        type=int,
        help="Capture this layer in both stacks (default: first sliding and full layers)",
    )
    parser.add_argument(
        "--expert-sum-output-dir",
        type=Path,
        help="Save ordered FP32 weighted expert contributions and the grouped BF16 sum for each first layer",
    )
    parser.add_argument(
        "--router-output-dir",
        type=Path,
        help="Save first-pass router probabilities, selected experts and scaled weights for every layer",
    )
    parser.add_argument("--seed", type=int, default=17)
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument(
        "--prompt", default="Explain how a log-structured merge tree stores writes."
    )
    inputs.add_argument(
        "--input-ids",
        type=Path,
        help="Use the exact prompt_ids and canvas_ids from a native first-pass JSON dump",
    )
    args = parser.parse_args()

    import torch
    import transformers
    from safetensors.torch import save_file
    from transformers import AutoTokenizer, DiffusionGemmaForBlockDiffusion

    model = DiffusionGemmaForBlockDiffusion.from_pretrained(
        args.checkpoint,
        dtype=torch.bfloat16,
        device_map=args.device,
        attn_implementation="eager",
        experts_implementation="grouped_mm",
        local_files_only=True,
    ).eval()
    if args.layer_output_index is not None:
        if args.layer_output_dir is None:
            parser.error("--layer-output-index requires --layer-output-dir")
        if (
            not 0
            <= args.layer_output_index
            < model.config.text_config.num_hidden_layers
        ):
            parser.error("--layer-output-index is outside the checkpoint layer range")
    vocab_size = model.config.text_config.vocab_size
    if args.input_ids:
        document = json.loads(args.input_ids.read_text())
        for key in ("prompt_ids", "canvas_ids"):
            ids = document.get(key)
            if (
                not isinstance(ids, list)
                or not ids
                or not all(type(i) is int and 0 <= i < vocab_size for i in ids)
            ):
                parser.error(f"{key} must be a nonempty sequence of vocabulary IDs")
        if len(document["canvas_ids"]) != model.config.canvas_length:
            parser.error("canvas_ids must cover exactly one refinement block")
        prompt, canvas = (
            torch.tensor([document[key]], device=args.device, dtype=torch.long)
            for key in ("prompt_ids", "canvas_ids")
        )
    else:
        tokenizer = AutoTokenizer.from_pretrained(
            args.checkpoint, local_files_only=True
        )
        prompt = tokenizer(args.prompt, return_tensors="pt").input_ids.to(args.device)
        canvas = torch.randint(
            vocab_size,
            (1, model.config.canvas_length),
            generator=torch.Generator().manual_seed(args.seed),
        ).to(args.device)
    conditioning_rows = {}
    if args.conditioning_output:
        module = model.model.decoder.self_conditioning
        positions = [0, 1, 127, 255]

        def capture_conditioning(_module, inputs, output):
            label = "second" if "first" in conditioning_rows else "first"
            conditioning_rows[label] = inputs[0][0, positions].float().cpu()
            conditioning_rows[label + "_expected"] = output[0, positions].float().cpu()
            if label == "second":
                conditioning_rows["signal"] = inputs[1][0, positions].float().cpu()

        handle = module.register_forward_hook(capture_conditioning)
    with torch.inference_mode():
        with (
            capture_layer_outputs(
                model, args.layer_output_dir, args.layer_output_index
            ),
            capture_router_tables(model, args.router_output_dir),
            capture_first_expert_sums(args.expert_sum_output_dir),
            capture_decoder_attention(args.attention_output_dir),
            capture_decoder_projections(args.projection_output_dir),
        ):
            first = model(input_ids=prompt, decoder_input_ids=canvas)
        cache = first.cache
        expected_length = prompt.shape[1]
        if cache.get_seq_length() != expected_length:
            raise RuntimeError("first canvas refinement modified the cached prefix")
        config = model.generation_config
        step = config.max_denoising_steps
        processed = model._prepare_logits_processor(config)(
            prompt, first.logits, cur_step=step
        )
        sampler = model._prepare_sampler(config)
        torch.manual_seed(args.seed)
        probs = processed.softmax(dim=-1, dtype=torch.float32)
        sampled = torch.multinomial(probs.flatten(0, 1), 1).reshape_as(canvas)
        accepted = sampler.accept_canvas(canvas, sampled, processed, step)
        next_canvas = sampler.renoise_canvas(accepted, step)
        conditioning = processed.to(model.model.decoder.embed_tokens.weight.dtype)
        full_signal = {}
        full_hook = None
        if args.soft_embedding_output:
            temperature = config.t_max if config.t_max is not None else 1.0
            if not torch.equal(
                (first.logits / temperature).to(conditioning.dtype), conditioning
            ):
                raise ValueError("First-step logits differ from temperature scaling")

            def capture_soft_embeddings(_module, inputs):
                full_signal["soft_embeddings"] = (
                    inputs[1].squeeze(0).float().cpu().contiguous()
                )

            full_hook = model.model.decoder.self_conditioning.register_forward_pre_hook(
                capture_soft_embeddings
            )
        try:
            second = model(
                cache=cache,
                decoder_input_ids=next_canvas,
                self_conditioning_logits=conditioning,
            )
        finally:
            if full_hook is not None:
                full_hook.remove()
        if args.soft_embedding_output:
            if "soft_embeddings" not in full_signal:
                raise RuntimeError("Missing second-pass conditioning input")
            full_signal["temperature"] = torch.tensor(
                [temperature], dtype=torch.float32
            )
            save_file(full_signal, str(args.soft_embedding_output))
        if second.cache.get_seq_length() != expected_length:
            raise RuntimeError("self-conditioned refinement modified the cached prefix")
        if args.conditioning_output:
            handle.remove()
            if "second_expected" not in conditioning_rows:
                raise RuntimeError("missing second self-conditioning activation")
            conditioning_rows.update(
                {
                    key: value.detach().float().cpu()
                    for key, value in module.state_dict().items()
                }
            )
            save_file(
                conditioning_rows,
                str(args.conditioning_output),
                metadata={"rows": str(positions), "dtype": "bf16"},
            )
        tensors = {
            "prompt_ids": prompt,
            "canvas_ids": canvas,
            "first_logits": first.logits,
            "sampled_ids": sampled,
            "accepted_mask": sampler.accepted_token_mask,
            "second_canvas_ids": next_canvas,
            "second_logits": second.logits,
        }
        save_file(
            {key: value.contiguous().cpu() for key, value in tensors.items()},
            str(args.output),
            metadata={
                "device": str(first.logits.device),
                "torch": str(torch.__version__),
                "transformers": transformers.__version__,
                "seed": str(args.seed),
                **(
                    {"input_ids": args.input_ids.name}
                    if args.input_ids
                    else {"prompt": args.prompt}
                ),
                "attention": model.config.text_config._attn_implementation,
                "experts": model.config.text_config._experts_implementation,
            },
        )


if __name__ == "__main__":
    main()
