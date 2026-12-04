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
from contextlib import contextmanager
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
        "--attention-output-dir",
        type=Path,
        help="Capture the first sliding and full decoder attention operations",
    )
    parser.add_argument(
        "--projection-output-dir",
        type=Path,
        help="Save each attention type's hidden input, rotary tables and output projection",
    )
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument(
        "--prompt", default="Explain how a log-structured merge tree stores writes."
    )
    args = parser.parse_args()

    import torch
    import transformers
    from safetensors.torch import save_file
    from transformers import AutoTokenizer, DiffusionGemmaForBlockDiffusion

    tokenizer = AutoTokenizer.from_pretrained(args.checkpoint, local_files_only=True)
    model = DiffusionGemmaForBlockDiffusion.from_pretrained(
        args.checkpoint,
        dtype=torch.bfloat16,
        device_map=args.device,
        attn_implementation="eager",
        local_files_only=True,
    ).eval()
    prompt = tokenizer(args.prompt, return_tensors="pt").input_ids.to(args.device)
    generator = torch.Generator().manual_seed(args.seed)
    canvas = torch.randint(
        model.config.text_config.vocab_size,
        (1, model.config.canvas_length),
        generator=generator,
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
        second = model(
            cache=cache,
            decoder_input_ids=next_canvas,
            self_conditioning_logits=conditioning,
        )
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
                "torch": str(torch.__version__),
                "transformers": transformers.__version__,
                "seed": str(args.seed),
                "prompt": args.prompt,
                "attention": "eager",
            },
        )


if __name__ == "__main__":
    main()
