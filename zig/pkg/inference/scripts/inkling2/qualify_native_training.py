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

"""Compare native Inkling 2 training with independent PyTorch autograd."""

import argparse
import json
import math
import os
from pathlib import Path
import time
from types import MethodType

from packed_experts import TrainingKernels, load_packed_inkling, use_frozen_depthwise
from qualify_finetune import use_efficient_attention
from safetensors.torch import load_file
import torch
from torch import nn
from torch.nn import functional as F
from transformers import AutoModelForMultimodalLM


ATTENTION_GRADIENT_RELATIVE_L2_LIMIT = 0.01
PROJECTION_GRADIENT_RELATIVE_L2_LIMIT = 0.02


class FrozenLinear(torch.autograd.Function):
    @staticmethod
    def forward(ctx, x, weight, f32_output):
        ctx.save_for_backward(weight)
        x = x.bfloat16().reshape(-1, x.shape[-1])
        if f32_output:
            return torch.mm(x, weight.T, out_dtype=torch.float32)
        return F.linear(x, weight).float()

    @staticmethod
    def backward(ctx, dy):
        (weight,) = ctx.saved_tensors
        dx = torch.mm(dy.bfloat16(), weight, out_dtype=torch.float32)
        return dx, None, None


class AdaptedLinear(nn.Module):
    def __init__(self, layer, a, b, f32_output=False):
        super().__init__()
        self.register_buffer("weight", layer.weight.detach())
        self.a = nn.Parameter(a.clone())
        self.b = nn.Parameter(b.clone())
        self.f32_output = f32_output

    def forward(self, x):
        x32 = x.reshape(-1, x.shape[-1]).float()
        result = FrozenLinear.apply(x32, self.weight, self.f32_output)
        result = result + F.linear(F.linear(x32, self.a), self.b)
        return result.reshape(*x.shape[:-1], self.weight.shape[0]).to(
            torch.float32 if self.f32_output else x.dtype
        )


def read(path, name, dtype):
    return torch.frombuffer(bytearray((path / name).read_bytes()), dtype=dtype).cuda()


def error(actual, expected):
    a = actual.float().reshape(-1)
    b = expected.float().reshape(-1)
    difference = a - b
    return {
        "relative_l2": (difference.norm() / b.norm().clamp_min(1e-30)).item(),
        "max_absolute": difference.abs().max().item(),
    }


def captured_step(path, step, kind):
    return {
        name: read(path, f"step-{step}-{name}_{kind}.f32", torch.float32)
        for name in ("attention", "head_a", "head_b")
    }


def adapter_state(parameters, *, gradient=False):
    values = [(p.grad if gradient else p).detach().flatten() for p in parameters]
    return {
        "attention": torch.cat(values[:-2]),
        "head_a": values[-2],
        "head_b": values[-1],
    }


def attention_update_sign_error(
    native_gradient, reference_gradient, native_weights, reference_weights
):
    opposite = ((native_gradient > 0) & (reference_gradient < 0)) | (
        (native_gradient < 0) & (reference_gradient > 0)
    )
    update_error = (native_weights - reference_weights).square()
    return {
        "count": int(opposite.count_nonzero()),
        "squared_error_fraction": (
            update_error[opposite].sum() / update_error.sum().clamp_min(1e-30)
        ).item(),
    }


def worst_projection_gradient(actual, expected, projections):
    difference = actual - expected
    errors = []
    for _, _, _, offset, a_size, b_size in projections:
        span = slice(offset, offset + a_size + b_size)
        errors.append(difference[span].norm() / expected[span].norm().clamp_min(1e-30))
    worst, index = torch.stack(errors).max(dim=0)
    layer, name, *_ = projections[index.item()]
    return {"layer": layer, "projection": name, "relative_l2": worst.item()}


def failed_gradient_steps(steps):
    failures = []
    for row in steps:
        gradient = row["gradient"]
        passed = (
            gradient["attention"]["relative_l2"] <= ATTENTION_GRADIENT_RELATIVE_L2_LIMIT
            and row["worst_attention_projection_gradient"]["relative_l2"]
            <= PROJECTION_GRADIENT_RELATIVE_L2_LIMIT
            and all(
                gradient[name]["relative_l2"] <= PROJECTION_GRADIENT_RELATIVE_L2_LIMIT
                for name in ("head_a", "head_b")
            )
        )
        if not passed:
            failures.append(row["step"])
    return failures


def compare_matched_steps(path, recorded, rate, initial, projections, head, loss):
    """Recompute gradients at native weights, then compare AdamW with a common gradient."""
    parameters = [p for _, _, layer, _, _, _ in projections for p in (layer.a, layer.b)]
    parameters.extend((head.a, head.b))
    optimizer = torch.optim.AdamW(parameters, lr=rate, weight_decay=0, fused=True)

    def set_parameters(values, *, gradient=False):
        pieces = []
        for _, _, _, offset, a_size, b_size in projections:
            middle = offset + a_size
            pieces.extend(
                (
                    values["attention"][offset:middle],
                    values["attention"][middle : middle + b_size],
                )
            )
        pieces.extend((values["head_a"], values["head_b"]))
        with torch.no_grad():
            for parameter, value in zip(parameters, pieces, strict=True):
                if gradient:
                    parameter.grad = value.reshape_as(parameter).clone()
                else:
                    parameter.copy_(value.reshape_as(parameter))

    results = []
    previous = initial
    for step, native_loss in enumerate(recorded, 1):
        set_parameters(previous)
        optimizer.zero_grad(set_to_none=True)
        expected_loss = loss()
        expected_loss.backward()
        expected_gradient = adapter_state(parameters, gradient=True)
        native_gradient = captured_step(path, step, "gradient")
        gradient_error = {
            name: error(native_gradient[name], expected_gradient[name])
            for name in initial
        }
        opposite = native_gradient["attention"] * expected_gradient["attention"] < 0
        reference_attention = expected_gradient["attention"]
        sign_mismatch = {
            "count": int(opposite.count_nonzero()),
            "reference_gradient_norm_fraction": (
                reference_attention[opposite].norm()
                / reference_attention.norm().clamp_min(1e-30)
            ).item(),
        }
        set_parameters(native_gradient, gradient=True)
        optimizer.step()
        updated = captured_step(path, step, "weights")
        expected_update = adapter_state(parameters)
        results.append(
            {
                "step": step,
                "loss_absolute_error": abs(expected_loss.item() - native_loss),
                "gradient": gradient_error,
                "worst_attention_projection_gradient": worst_projection_gradient(
                    native_gradient["attention"], reference_attention, projections
                ),
                "attention_sign_mismatch": sign_mismatch,
                "same_gradient_update": {
                    name: error(
                        updated[name] - previous[name],
                        expected_update[name] - previous[name],
                    )
                    for name in initial
                },
            }
        )
        previous = updated
    return results


def capture_projection_visits(projections, visits):
    """Capture the inputs to the two LoRA contractions during the first backward."""

    def hook(name):
        def capture(module, inputs, result):
            source = inputs[0].detach().reshape(-1, module.a.shape[1])
            features = F.linear(source.float(), module.a.detach())
            entry = {"module": module, "source": source, "features": features}
            visits.setdefault(name, []).append(entry)

            def save(gradient):
                dy = gradient.detach().reshape(-1, module.b.shape[0]).float()
                entry["upstream"] = dy
                entry["rank_gradient"] = dy @ module.b.detach()

            result.register_hook(save)

        return capture

    return [
        module.register_forward_hook(hook(name))
        for _, name, module, _, _, _ in projections
    ]


def factor_sign_report(native, reference, visits):
    """For each visit, dW = upstream.T @ inputs. Sum partials in backward order."""
    flipped = native.sign() * reference.sign() < 0
    count = int(flipped.sum())
    largest = None
    if count:
        index = int((native - reference).abs().masked_fill(~flipped, -1).argmax())
        row, column = divmod(index, reference.shape[1])
        largest = {
            "row": row,
            "column": column,
            "native": float(native[row, column]),
            "reference": float(reference[row, column]),
            "visits": [],
        }

    sums = {
        key: torch.zeros_like(reference)
        for key in ("native", "reference", "reference_upstream", "reference_inputs")
    }
    different_inputs = 0
    for ordinal, actual_partial, actual_up, actual_x, expected_up, expected_x in visits:
        expected_partial = expected_up.T @ expected_x
        sums["native"].add_(actual_partial)
        sums["reference"].add_(expected_partial)
        sums["reference_upstream"].add_(expected_up.T @ actual_x)
        sums["reference_inputs"].add_(actual_up.T @ expected_x)
        different_inputs += int((actual_x != expected_x).sum())
        if largest is not None:
            actual_terms = actual_up[:, row] * actual_x[:, column]
            expected_terms = expected_up[:, row] * expected_x[:, column]
            token = int((actual_terms - expected_terms).abs().argmax())
            largest["visits"].append(
                {
                    "visit": ordinal,
                    "native_sum": float(actual_partial[row, column]),
                    "reference_sum": float(expected_partial[row, column]),
                    "largest_error_token": token,
                    "native_term": float(actual_terms[token]),
                    "reference_term": float(expected_terms[token]),
                }
            )
    return {
        "opposite_signs": count,
        "different_inputs": different_inputs,
        "opposite_with_reference_upstream": int(
            (sums["reference_upstream"].sign() * reference.sign() < 0).sum()
        ),
        "opposite_with_reference_inputs": int(
            (sums["reference_inputs"].sign() * reference.sign() < 0).sum()
        ),
        "native_reconstruction_error": error(sums["native"], native),
        "reference_reconstruction_error": error(sums["reference"], reference),
        "largest_sign_change": largest,
    }


def projection_sign_report(fixture, projections, native_gradient, visits):
    report = []
    for layer, name, module, offset, a_size, b_size in projections:
        native_key = {"q_proj": "q", "k_proj": "k", "v_proj": "v", "o_proj": "out"}[
            name
        ]
        a_visits, b_visits = [], []
        for ordinal in reversed(range(len(visits[name]))):
            entry = visits[name][ordinal]
            if entry["module"] is not module:
                continue
            prefix = f"visit-{ordinal}-{native_key}-"
            dy, features, source = entry["upstream"], entry["features"], entry["source"]
            source_label = "heads" if native_key == "out" else f"{native_key}-source"
            native_source = (
                read(fixture, f"visit-{ordinal}-{source_label}.bf16", torch.bfloat16)
                .reshape_as(source)
                .float()
            )
            native_dy = read(
                fixture, prefix + "output-gradient.f32", torch.float32
            ).reshape_as(dy)
            native_features = read(
                fixture, prefix + "rank-features.f32", torch.float32
            ).reshape_as(features)
            native_dz = read(
                fixture, prefix + "rank-gradient.f32", torch.float32
            ).reshape_as(features)
            partial_a = read(
                fixture, prefix + "a-gradient.f32", torch.float32
            ).reshape_as(module.a)
            partial_b = read(
                fixture, prefix + "b-gradient.f32", torch.float32
            ).reshape_as(module.b)
            a_visits.append(
                (
                    ordinal,
                    partial_a,
                    native_dz,
                    native_source,
                    entry["rank_gradient"],
                    source.float(),
                )
            )
            b_visits.append(
                (ordinal, partial_b, native_dy, native_features, dy, features)
            )

        start_b = offset + a_size
        native_a = native_gradient[offset:start_b].reshape_as(module.a)
        native_b = native_gradient[start_b : start_b + b_size].reshape_as(module.b)
        report.append(
            {
                "layer": layer,
                "projection": name,
                "a": factor_sign_report(native_a, module.a.grad.detach(), a_visits),
                "b": factor_sign_report(native_b, module.b.grad.detach(), b_visits),
            }
        )
    return report


def trace_attention(model, trace):
    hooks = []

    def collect(name, fn=lambda _, y: y):
        def capture(_, args, result):
            trace.setdefault(name, []).append(fn(args, result).detach())

        return capture

    for block in model.model.language_model.layers:
        attention = block.self_attn
        for key in ("q", "k", "v"):
            projection = getattr(attention, key + "_proj")
            hooks.append(
                projection.linear.register_forward_hook(
                    collect(key + "-source", lambda args, _: args[0])
                )
            )
            hooks.append(projection.linear.register_forward_hook(collect(key + "-raw")))
            hooks.append(
                projection.register_forward_hook(
                    collect(key, lambda _, y: y.transpose(1, 2))
                )
            )
        hooks.append(
            attention.relative_position_bias.linear.register_forward_hook(
                collect("r-raw")
            )
        )
        hooks.append(
            attention.relative_position_bias.norm.register_forward_hook(collect("r"))
        )
        hooks.append(attention.sink_proj.register_forward_hook(collect("sink")))
        hooks.append(attention.o_proj.gate_proj.register_forward_hook(collect("gate")))
        hooks.append(
            attention.o_proj.linear.register_forward_hook(
                collect("heads", lambda args, _: args[0])
            )
        )
        hooks.append(attention.o_proj.register_forward_hook(collect("attn-projected")))
        hooks.append(
            block.post_attention_convolution.register_forward_hook(
                collect("attn-stencil")
            )
        )
        hooks.append(block.mlp.register_forward_hook(collect("ffn-raw")))
    return hooks


def trace_report(fixture, attention, ffn, residuals, routers):
    report = []
    with torch.no_grad():
        for visit, (hidden, residual, router) in enumerate(
            zip(ffn, residuals, routers)
        ):
            ffn_input = read(
                fixture, f"visit-{visit}-ffn.bf16", torch.bfloat16
            ).reshape_as(hidden)
            width = hidden.shape[-1]
            logits, _, actual_ids = router(hidden.reshape(-1, width))
            native_logits, _, native_ids = router(ffn_input.reshape(-1, width))
            changed = (
                actual_ids.sort(dim=1).values != native_ids.sort(dim=1).values
            ).any(dim=1)
            scores = native_logits.sigmoid() + router.e_score_correction_bias
            boundary = scores.topk(native_ids.shape[1] + 1, dim=-1).values
            margins = (boundary[:, -2] - boundary[:, -1])[changed]
            phases = {"ffn": hidden, "residual": residual}
            phases.update({name: values[visit] for name, values in attention.items()})
            comparisons = {}
            for name, expected in phases.items():
                if (
                    name in ("ffn-raw", "attn-projected")
                    and not (fixture / f"visit-{visit}-{name}.bf16").is_file()
                ):
                    continue
                actual = read(fixture, f"visit-{visit}-{name}.bf16", torch.bfloat16)
                differs = (
                    (actual.reshape(-1) != expected.reshape(-1)).count_nonzero().item()
                )
                comparisons[name] = {
                    "different_elements": differs,
                    **error(actual, expected),
                }
            entry = {
                "visit": visit,
                "phases": comparisons,
                "ffn_input": comparisons["ffn"],
                "residual": comparisons["residual"],
                "tokens_with_changed_experts": changed.count_nonzero().item(),
                "native_input_router_score_margins": margins.tolist(),
                "router_logits": error(native_logits, logits),
            }
            route_file = f"visit-{visit}-expert-ids.u32"
            if (fixture / route_file).is_file():
                selected = read(fixture, route_file, torch.int32).reshape_as(native_ids)
                native_sorted = selected.sort(dim=1).values
                entry["tokens_with_different_native_experts"] = (
                    (native_sorted != actual_ids.sort(dim=1).values)
                    .any(dim=1)
                    .count_nonzero()
                    .item()
                )
                entry["tokens_with_router_disagreement_on_native_input"] = (
                    (native_sorted != native_ids.sort(dim=1).values)
                    .any(dim=1)
                    .count_nonzero()
                    .item()
                )
            report.append(entry)
    return report


def use_float_attention(model, dtype):
    """Use explicit scores and delay BF16 publication until after the gate."""
    from transformers.masking_utils import ALL_MASK_ATTENTION_FUNCTIONS, eager_mask
    from transformers.modeling_utils import ALL_ATTENTION_FUNCTIONS
    from transformers.models.inkling2_loop.modeling_inkling2_loop import (
        eager_attention_forward,
        repeat_kv,
    )

    def attention(
        module,
        query,
        key,
        value,
        attention_mask,
        scaling,
        dropout=0.0,
        position_bias=None,
        sinks=None,
        **kwargs,
    ):
        if sinks is None:
            return eager_attention_forward(
                module,
                query,
                key,
                value,
                attention_mask,
                scaling,
                dropout,
                position_bias,
                **kwargs,
            )
        key = repeat_kv(key, module.num_key_value_groups).to(dtype)
        value = repeat_kv(value, module.num_key_value_groups).to(dtype)
        # Native metadata stores the configured scale as an FP32 scalar.
        scale = torch.tensor(scaling, dtype=torch.float32).item()
        scores = (query.to(dtype) @ key.transpose(-1, -2)) * scale + position_bias.to(
            dtype
        )
        if attention_mask is not None:
            scores = scores + attention_mask.to(dtype)
        probabilities = torch.cat((scores, sinks.to(dtype)), dim=-1).softmax(dim=-1)[
            ..., :-1
        ]
        return (probabilities @ value).transpose(1, 2).contiguous(), None

    def project(module, attention, hidden):
        gate = module.gate_proj(hidden).to(dtype).sigmoid()
        return module.linear((attention.to(dtype) * gate).to(hidden.dtype))

    backend = "antfly_inkling_f32_attention_reference"
    ALL_ATTENTION_FUNCTIONS.register(backend, attention)
    ALL_MASK_ATTENTION_FUNCTIONS.register(backend, eager_mask)
    model.config.text_config._attn_implementation = backend
    for block in model.model.language_model.layers:
        projection = block.self_attn.o_proj
        projection.forward = MethodType(project, projection)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("fixture", type=Path)
    parser.add_argument("--expert-chunk", type=int, default=32)
    parser.add_argument(
        "--kernel", type=Path, help="load a previously built packed training kernel"
    )
    parser.add_argument(
        "--fp32-projection-reductions",
        action="store_true",
        help="disable PyTorch's reduced-precision accumulation for BF16 GEMMs",
    )
    parser.add_argument(
        "--deterministic-reference",
        action="store_true",
        help="require deterministic PyTorch operations, including attention backward",
    )
    precision = parser.add_mutually_exclusive_group()
    precision.add_argument(
        "--float-attention",
        action="store_true",
        help="use explicit F32 attention and publish after the gate",
    )
    precision.add_argument(
        "--double-attention",
        action="store_true",
        help="use explicit FP64 attention and publish after the gate",
    )
    replay = parser.add_mutually_exclusive_group()
    replay.add_argument(
        "--replay-activations",
        action="store_true",
        help="replay the first step with the saved native residuals and FFN inputs",
    )
    replay.add_argument(
        "--replay-routes",
        action="store_true",
        help="fix the first step's expert IDs while recomputing all activations and routing weights",
    )
    replay.add_argument(
        "--replay-ffn-visit",
        type=int,
        choices=range(48),
        metavar="VISIT",
        help="replace one FFN input and let the rest of the decoder recompute",
    )
    parser.add_argument(
        "--trace-attention",
        action="store_true",
        help="compare each saved attention operand and report changed expert selections",
    )
    parser.add_argument(
        "--trace-projection-signs",
        action="store_true",
        help="attribute first-step attention LoRA gradient sign differences by factor, visit and token",
    )
    parser.add_argument(
        "--trace-backward",
        action="store_true",
        help="compare captured cotangents at each decoder visit",
    )
    parser.add_argument(
        "--export-backward-trace",
        type=Path,
        help="save the PyTorch cotangents as F32 files for isolated CUDA replay",
    )
    parser.add_argument(
        "--seed-native-visits",
        action="store_true",
        help="with activation replay and backward tracing, seed each visit with its native residual cotangent",
    )
    parser.add_argument(
        "--seed-native-stage",
        action="append",
        default=[],
        choices=("ffn_output", "attention_projected"),
        help="replay the selected stage with its native cotangent",
    )
    parser.add_argument(
        "--control-fixture",
        type=Path,
        help="compare a second native run against the same PyTorch gradients",
    )
    parser.add_argument(
        "--export-reference-gradient",
        type=Path,
        help="write the first PyTorch attention gradient as F32",
    )
    parser.add_argument(
        "--require-unrestricted-parity",
        action="store_true",
        help="fail an independent full-step comparison outside the gradient error limits",
    )
    parser.add_argument(
        "--require-multistep-gradient-parity",
        action="store_true",
        help="require the gradient limits at every independent and matched-weight step",
    )
    parser.add_argument(
        "--compare-trajectory",
        action="store_true",
        help="compare every recorded step and any captured held-out NLL",
    )
    parser.add_argument(
        "--matched-step-captures",
        type=Path,
        help="report independent and matched-weight gradients and updates for each captured CLI step",
    )
    args = parser.parse_args()
    if args.deterministic_reference:
        os.environ.setdefault("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
        torch.use_deterministic_algorithms(True)
    if args.require_multistep_gradient_parity and not args.matched_step_captures:
        parser.error(
            "--require-multistep-gradient-parity requires --matched-step-captures"
        )
    if args.matched_step_captures and not args.compare_trajectory:
        parser.error("--matched-step-captures requires --compare-trajectory")
    if args.export_backward_trace and not args.trace_backward:
        parser.error("--export-backward-trace requires --trace-backward")
    local_backward = args.seed_native_visits or bool(args.seed_native_stage)
    if local_backward and not (args.replay_activations and args.trace_backward):
        parser.error(
            "native cotangent replay requires --replay-activations and --trace-backward"
        )
    if (
        args.require_unrestricted_parity or args.require_multistep_gradient_parity
    ) and any(
        (args.replay_activations, args.replay_routes, args.replay_ffn_visit is not None)
    ):
        parser.error(
            "gradient qualification requires independent activations and expert routes"
        )
    fixture = args.fixture
    if (
        args.trace_projection_signs
        and not (fixture / "visit-0-q-rank-gradient.f32").is_file()
    ):
        parser.error(
            "--trace-projection-signs requires a native fixture captured with "
            "ANTFLY_INKLING2_FULL_TRAINING_PROJECTION_TRACE=1 and ANTFLY_INKLING2_FULL_TRAINING_BACKWARD_TRACE=1"
        )
    single_ffn = args.replay_ffn_visit
    if (
        single_ffn is not None
        and not (fixture / f"visit-{single_ffn}-ffn.bf16").is_file()
    ):
        parser.error("--replay-ffn-visit requires the requested native FFN input")
    if args.trace_backward and not (fixture / "d-features.f32").is_file():
        parser.error("--trace-backward requires the native backward trace")
    if args.export_backward_trace and args.export_backward_trace.exists():
        parser.error("--export-backward-trace requires a new directory")
    native = json.loads((fixture / "native.json").read_text())
    native_replay = native.get("first_step_cotangent_replay")
    if native_replay and (
        args.require_unrestricted_parity
        or args.require_multistep_gradient_parity
        or args.compare_trajectory
    ):
        parser.error(
            "native cotangent replay fixtures are for isolated backward comparisons"
        )
    if args.require_multistep_gradient_parity and len(native["loss"]) < 2:
        parser.error(
            "--require-multistep-gradient-parity requires at least two recorded native updates"
        )
    if args.matched_step_captures:
        for name in ("attention", "head_a", "head_b"):
            captured = args.matched_step_captures / f"step-1-{name}_gradient.f32"
            if captured.read_bytes() != (fixture / f"{name}_gradient.f32").read_bytes():
                parser.error(
                    f"the first {name} gradient does not match the native fixture"
                )
    if args.control_fixture:
        for name in (
            "tokens.u32",
            "targets.u32",
            "attention_initial.f32",
            "head_a_initial.f32",
            "head_b_initial.f32",
        ):
            if (fixture / name).read_bytes() != (
                args.control_fixture / name
            ).read_bytes():
                parser.error(f"the control fixture has different {name}")
    if args.compare_trajectory and any(
        (
            args.replay_activations,
            args.replay_routes,
            single_ffn is not None,
            args.trace_attention,
            args.trace_backward,
            (fixture / "visit-0-residual.bf16").is_file(),
        )
    ):
        parser.error(
            "--compare-trajectory requires a fixture without replay or per-visit tracing"
        )
    rate = native.get("learning_rate", 2e-4)
    rank = native["rank"]
    active_lora = native.get("active_lora", False)
    torch.set_num_threads(6)
    torch.backends.cuda.matmul.allow_tf32 = False
    torch.backends.cuda.matmul.allow_bf16_reduced_precision_reduction = (
        not args.fp32_projection_reductions
    )
    kernel = (
        TrainingKernels(args.kernel) if args.kernel else TrainingKernels.build(fixture)
    )
    torch.cuda.reset_peak_memory_stats()
    model = load_packed_inkling(
        AutoModelForMultimodalLM, str(args.checkpoint), kernel, args.expert_chunk
    )
    use_frozen_depthwise(kernel)
    if args.float_attention or args.double_attention:
        use_float_attention(
            model, torch.float64 if args.double_attention else torch.float32
        )
    else:
        use_efficient_attention(model)
    model.requires_grad_(False)
    model.eval()
    original = read(fixture, "attention_initial.f32", torch.float32)
    native_gradient = read(fixture, "attention_gradient.f32", torch.float32)
    native_updated = read(fixture, "attention_updated.f32", torch.float32)
    parts = []
    at = 0
    for layer, block in enumerate(model.model.language_model.layers):
        for name in ("q_proj", "k_proj", "v_proj", "o_proj"):
            projection = getattr(block.self_attn, name)
            width, hidden = projection.linear.weight.shape
            na, nb = rank * hidden, rank * width
            adapted = AdaptedLinear(
                projection.linear,
                original[at : at + na].view(rank, hidden),
                original[at + na : at + na + nb].view(width, rank),
            )
            projection.linear = adapted
            parts.append((layer, name, adapted, at, na, nb))
            at += na + nb
    assert at == original.numel()
    width, hidden = model.lm_head.weight.shape
    head_a = read(fixture, "head_a_initial.f32", torch.float32).view(rank, hidden)
    head_b = read(fixture, "head_b_initial.f32", torch.float32).view(width, rank)
    model.lm_head = AdaptedLinear(model.lm_head, head_a, head_b, f32_output=True)
    ids = read(fixture, "tokens.u32", torch.int32).long()[None]
    targets = read(fixture, "targets.u32", torch.int32).long()
    positions = torch.arange(
        ids.shape[1] - targets.numel(), ids.shape[1], device="cuda"
    )
    opt = torch.optim.AdamW(
        [p for p in model.parameters() if p.requires_grad],
        lr=rate,
        weight_decay=0,
        fused=True,
    )
    steps = []
    mode = (
        "native_cotangent_replay"
        if native_replay
        else "local_backward"
        if local_backward
        else "activation_replay"
        if args.replay_activations
        else "route_replay"
        if args.replay_routes
        else "single_ffn_replay"
        if single_ffn is not None
        else "unrestricted"
    )
    report = {
        "mode": mode,
        "tokens": ids.numel(),
        "supervised_tokens": targets.numel(),
        "native": native,
        "pytorch_bf16_reduced_precision_reduction": not args.fp32_projection_reductions,
    }
    if local_backward:
        report["seeded_backward_stages"] = (
            ["residual"] if args.seed_native_visits else []
        ) + args.seed_native_stage
    visit_ffn, visit_residual, visit_router = [], [], []
    hooks = []
    attention_trace = {}
    backward_trace = {}
    embeddings = []
    trace = (fixture / "visit-0-residual.bf16").is_file()
    if args.replay_activations and not trace:
        parser.error("--replay-activations requires a native visit trace")
    captured_ffn = (
        [read(fixture, f"visit-{i}-ffn.bf16", torch.bfloat16) for i in range(48)]
        if args.replay_activations
        else []
    )
    captured_residual = (
        [read(fixture, f"visit-{i}-residual.bf16", torch.bfloat16) for i in range(48)]
        if args.replay_activations
        else []
    )
    single_input = (
        None
        if single_ffn is None
        else read(fixture, f"visit-{single_ffn}-ffn.bf16", torch.bfloat16)
    )

    def anchor(x, value):
        return value.reshape_as(x) + (x - x.detach())

    def register_cotangent(stage, value, seed=None):
        if not args.trace_backward:
            return
        capture = backward_trace.setdefault(stage, [])
        index = len(capture)
        capture.append(None)
        if not value.requires_grad:
            return
        if stage in args.seed_native_stage:
            seed = read(fixture, f"visit-{index}-d-{stage}.f32", torch.float32)

        def record(gradient):
            capture[index] = gradient.detach().clone()
            return (
                None if seed is None else seed.reshape_as(gradient).to(gradient.dtype)
            )

        value.register_hook(record)

    def record_output_cotangent(stage):
        def forward_hook(_, inputs, result):
            register_cotangent(stage, result)

        return forward_hook

    def record_attention_sources(_, inputs, keywords):
        query = keywords["hidden_states"] if "hidden_states" in keywords else inputs[0]
        key = keywords.get("key_hidden_states")
        value = keywords.get("value_hidden_states")
        register_cotangent("query_source", query)
        register_cotangent("key_source", query if key is None else key)
        register_cotangent("value_source", query if value is None else value)

    def ffn_input(module, inputs):
        hidden = inputs[0]
        index = len(visit_ffn)
        visit_ffn.append(hidden.detach())
        visit_router.append(module.gate)
        if args.replay_activations:
            hidden = anchor(hidden, captured_ffn[index])
        elif index == single_ffn:
            report["replayed_ffn_input"] = {
                "visit": index,
                "changed_elements": (hidden.detach().flatten() != single_input)
                .count_nonzero()
                .item(),
                **error(single_input, hidden),
            }
            hidden = anchor(hidden, single_input)
        register_cotangent("ffn_input", hidden)
        if args.replay_activations or index == single_ffn:
            return (hidden, *inputs[1:])

    def residual_output(_, inputs, result):
        index = len(visit_residual)
        visit_residual.append(result.detach())
        if args.replay_activations:
            result = anchor(result, captured_residual[index])
        seed = (
            read(fixture, f"visit-{index}-d-residual.f32", torch.float32)
            if args.seed_native_visits
            else None
        )
        register_cotangent("residual", result, seed)
        if args.replay_activations:
            return result

    if trace:
        for block in model.model.language_model.layers:
            hooks.append(block.mlp.register_forward_pre_hook(ffn_input))
            hooks.append(block.register_forward_hook(residual_output))
            if args.trace_backward:
                hooks.append(
                    block.mlp.register_forward_hook(
                        record_output_cotangent("ffn_output")
                    )
                )
                hooks.append(
                    block.post_attention_convolution.register_forward_hook(
                        record_output_cotangent("attention_stencil")
                    )
                )
                hooks.append(
                    block.self_attn.o_proj.register_forward_hook(
                        record_output_cotangent("attention_projected")
                    )
                )
                if (fixture / "visit-1-d-query_source.f32").is_file():
                    hooks.append(
                        block.self_attn.register_forward_pre_hook(
                            record_attention_sources, with_kwargs=True
                        )
                    )
    if args.replay_routes:
        route_paths = [fixture / f"visit-{i}-expert-ids.u32" for i in range(48)]
        if not all(path.is_file() for path in route_paths):
            parser.error("--replay-routes requires all 48 native expert-ID captures")
        route_ids = iter(
            [read(fixture, path.name, torch.int32).long() for path in route_paths]
        )

        def fixed_routes(router, _, result):
            logits, _, indices = result
            selected = next(route_ids).reshape_as(indices)
            weights = router.score_fn(logits).gather(1, selected)
            weights = weights / (weights.sum(dim=-1, keepdim=True) + 1e-20)
            return logits, weights * router.routed_scaling_factor, selected

        hooks.extend(
            block.mlp.gate.register_forward_hook(fixed_routes)
            for block in model.model.language_model.layers
        )
    if args.trace_attention:
        if not trace or not (fixture / "visit-0-q-source.bf16").is_file():
            parser.error("--trace-attention requires the per-operand native trace")
        hooks.extend(trace_attention(model, attention_trace))
        if (fixture / "embedding.bf16").is_file():
            hooks.append(
                model.model.language_model.embed_tokens.register_forward_hook(
                    lambda _, inputs, result: embeddings.append(result.detach())
                )
            )
    # Check the native optimizer independently of the decoder's cross-runtime
    # publication differences. The first AdamW update has zero initial moments.
    analytic_delta = -rate * native_gradient / (native_gradient.abs() + 1e-8)
    report["native_adamw_update"] = error(native_updated - original, analytic_delta)
    assert report["native_adamw_update"]["relative_l2"] < 1e-5, report[
        "native_adamw_update"
    ]
    cap = model.config.text_config.final_logit_softcapping
    heldout_file = fixture / "heldout_tokens.json"
    heldout = (
        json.loads(heldout_file.read_text())
        if args.compare_trajectory and heldout_file.is_file()
        else []
    )

    @torch.no_grad()
    def heldout_nll():
        total = 0
        count = 0
        for example in heldout:
            inputs = torch.tensor(example["inputs"], device="cuda", dtype=torch.long)[
                None
            ]
            labels = torch.tensor(example["targets"], device="cuda", dtype=torch.long)
            features = model.model.language_model(
                input_ids=inputs, use_cache=False
            ).last_hidden_state
            logits = model.lm_head(features[:, -labels.numel() :])[0]
            total += F.cross_entropy(
                (logits / cap).tanh() * cap, labels, reduction="sum"
            ).item()
            count += labels.numel()
        return total / count

    # A trajectory capture has no replay or trace hooks. Clear trace hooks
    # only after the first backward in the single-step diagnostics.
    compare_eval = bool(heldout)
    initial_eval = heldout_nll() if compare_eval else None
    projection_visits = {}
    if args.trace_projection_signs:
        hooks.extend(capture_projection_visits(parts, projection_visits))
    step_count = (
        len(native["loss"])
        if args.compare_trajectory
        else (2 if mode == "unrestricted" else 1)
    )
    initial_adapters = {
        "attention": original,
        "head_a": head_a.flatten(),
        "head_b": head_b.flatten(),
    }
    if args.matched_step_captures:
        parameters = [p for _, _, layer, _, _, _ in parts for p in (layer.a, layer.b)]
        parameters.extend((model.lm_head.a, model.lm_head.b))
        report["independent_steps"] = []
    for i in range(step_count):
        opt.zero_grad(set_to_none=True)
        torch.cuda.synchronize()
        start = time.monotonic()
        outputs = model.model.language_model(input_ids=ids, use_cache=False)
        features = outputs.last_hidden_state
        if args.replay_activations:
            features = anchor(features, read(fixture, "features.bf16", torch.bfloat16))
        if i == 0:
            register_cotangent("features", features)
        logits = model.lm_head(features[:, positions])[0]
        loss = F.cross_entropy((logits / cap).tanh() * cap, targets)
        loss.backward()
        opt.step()
        torch.cuda.synchronize()
        steps.append({"loss": loss.item(), "seconds": time.monotonic() - start})
        if args.matched_step_captures:
            actual_gradient = captured_step(
                args.matched_step_captures, i + 1, "gradient"
            )
            actual_weights = captured_step(args.matched_step_captures, i + 1, "weights")
            expected_gradient = adapter_state(parameters, gradient=True)
            expected_weights = adapter_state(parameters)
            independent_step = {
                "step": i + 1,
                "loss_absolute_error": abs(steps[-1]["loss"] - native["loss"][i]),
                "gradient": {
                    name: error(actual_gradient[name], expected_gradient[name])
                    for name in initial_adapters
                },
                "different_gradient_bits": {
                    name: torch.count_nonzero(
                        actual_gradient[name].view(torch.int32)
                        != expected_gradient[name].view(torch.int32)
                    ).item()
                    for name in initial_adapters
                },
                "different_weight_bits": {
                    name: torch.count_nonzero(
                        actual_weights[name].view(torch.int32)
                        != expected_weights[name].view(torch.int32)
                    ).item()
                    for name in initial_adapters
                },
                "worst_attention_projection_gradient": worst_projection_gradient(
                    actual_gradient["attention"], expected_gradient["attention"], parts
                ),
                "cumulative_update": {
                    name: error(
                        actual_weights[name] - initial, expected_weights[name] - initial
                    )
                    for name, initial in initial_adapters.items()
                },
            }
            if i == 0:
                # Only the first independent update starts at identical weights.
                independent_step["attention_update_error_on_sign_disagreement"] = (
                    attention_update_sign_error(
                        actual_gradient["attention"],
                        expected_gradient["attention"],
                        actual_weights["attention"],
                        expected_weights["attention"],
                    )
                )
            report["independent_steps"].append(independent_step)

        if i == 0:
            for handle in hooks:
                handle.remove()
            if args.trace_projection_signs:
                factors = projection_sign_report(
                    fixture, parts, native_gradient, projection_visits
                )
                report["first_step_projection_signs"] = factors
                report["first_step_projection_sign_totals"] = {
                    factor: {
                        metric: sum(row[factor][metric] for row in factors)
                        for metric in (
                            "opposite_signs",
                            "different_inputs",
                            "opposite_with_reference_upstream",
                            "opposite_with_reference_inputs",
                        )
                    }
                    for factor in ("a", "b")
                }
                projection_visits.clear()
            if trace:
                assert len(visit_ffn) == len(visit_residual) == 48
                report["visits"] = trace_report(
                    fixture, attention_trace, visit_ffn, visit_residual, visit_router
                )
            if embeddings:
                report["embeddings"] = error(
                    read(fixture, "embedding.bf16", torch.bfloat16), embeddings[0]
                )
            if args.trace_backward:
                report["backward"] = {}
                if args.export_backward_trace:
                    args.export_backward_trace.mkdir(parents=True)
                for stage, capture in backward_trace.items():
                    assert len(capture) == (1 if stage == "features" else 48)
                    for visit, expected in enumerate(capture):
                        if visit == 0 and stage in (
                            "query_source",
                            "key_source",
                            "value_source",
                        ):
                            continue
                        assert expected is not None, (stage, visit)
                        name = (
                            "d-features.f32"
                            if stage == "features"
                            else f"visit-{visit}-d-{stage}.f32"
                        )
                        if args.export_backward_trace:
                            expected.float().cpu().numpy().tofile(
                                args.export_backward_trace / name
                            )
                        actual = read(fixture, name, torch.float32)
                        report["backward"].setdefault(stage, []).append(
                            {
                                "visit": visit,
                                "native_f32": error(actual, expected),
                                "native_at_reference_dtype": error(
                                    actual.to(expected.dtype), expected
                                ),
                            }
                        )
            report["features"] = error(
                read(fixture, "features.bf16", torch.bfloat16), features
            )
            report["head_b_gradient"] = error(
                read(fixture, "head_b_gradient.f32", torch.float32),
                model.lm_head.b.grad,
            )
            report["head_a_gradient"] = error(
                read(fixture, "head_a_gradient.f32", torch.float32),
                model.lm_head.a.grad,
            )
            report["projections"] = []
            expected = torch.zeros_like(original)
            for layer, name, adapted, at, na, nb in parts:
                span = slice(at, at + na + nb)
                a_span = slice(at, at + na)
                b_span = slice(at + na, at + na + nb)
                if not active_lora:
                    assert native_gradient[a_span].count_nonzero() == 0
                    assert adapted.a.grad.count_nonzero() == 0
                expected[a_span] = adapted.a.grad.flatten()
                expected[b_span] = adapted.b.grad.flatten()
                native_delta = native_updated[span] - original[span]
                torch_delta = (
                    torch.cat(
                        (adapted.a.detach().flatten(), adapted.b.detach().flatten())
                    )
                    - original[span]
                )
                report["projections"].append(
                    {
                        "layer": layer,
                        "projection": name,
                        "gradient": error(native_gradient[span], expected[span]),
                        "gradient_a": error(native_gradient[a_span], expected[a_span]),
                        "gradient_b": error(native_gradient[b_span], expected[b_span]),
                        "update": error(native_delta, torch_delta),
                    }
                )
            report["all_attention_gradients"] = error(native_gradient, expected)
            if args.export_reference_gradient:
                args.export_reference_gradient.write_bytes(
                    expected.detach().cpu().numpy().tobytes()
                )
            if args.control_fixture:
                control = read(
                    args.control_fixture, "attention_gradient.f32", torch.float32
                )
                reference = json.loads(
                    (args.control_fixture / "native.json").read_text()
                )
                report["control"] = {
                    "native": reference,
                    "all_attention_gradients": error(control, expected),
                    "max_projection_gradient_relative_l2": max(
                        error(control[at : at + na + nb], expected[at : at + na + nb])[
                            "relative_l2"
                        ]
                        for _, _, _, at, na, nb in parts
                    ),
                }
    report["pytorch"] = {
        "steps": steps,
        "peak_bytes": torch.cuda.max_memory_allocated(),
        "deterministic": torch.are_deterministic_algorithms_enabled(),
    }
    if compare_eval:
        final_eval = heldout_nll()
        report["heldout_nll"] = {
            "native_before": native["heldout_nll_before"],
            "native_after": native["heldout_nll_after"],
            "reference_before": initial_eval,
            "reference_after": final_eval,
            "absolute_error_before": abs(initial_eval - native["heldout_nll_before"]),
            "absolute_error_after": abs(final_eval - native["heldout_nll_after"]),
        }
    if args.compare_trajectory:
        adapter = load_file(fixture / "adapter_model.safetensors")
        native_delta = torch.empty_like(original)
        reference_delta = torch.empty_like(original)
        projection_errors = []
        for layer, name, adapted, at, na, nb in parts:
            prefix = f"base_model.model.model.language_model.layers.{layer}.self_attn.{name}.linear"
            a_span = slice(at, at + na)
            b_span = slice(at + na, at + na + nb)
            span = slice(at, at + na + nb)
            native_delta[a_span] = (
                adapter[f"{prefix}.lora_A.weight"].cuda().flatten() - original[a_span]
            )
            native_delta[b_span] = (
                adapter[f"{prefix}.lora_B.weight"].cuda().flatten() - original[b_span]
            )
            reference_delta[a_span] = adapted.a.detach().flatten() - original[a_span]
            reference_delta[b_span] = adapted.b.detach().flatten() - original[b_span]
            projection_errors.append(
                error(native_delta[span], reference_delta[span])["relative_l2"]
            )
        report["final_adapter_updates"] = {
            "all_attention": error(native_delta, reference_delta),
            "max_projection_relative_l2": max(projection_errors),
            "head_a": error(
                adapter["base_model.model.lm_head.lora_A.weight"].cuda() - head_a,
                model.lm_head.a.detach() - head_a,
            ),
            "head_b": error(
                adapter["base_model.model.lm_head.lora_B.weight"].cuda() - head_b,
                model.lm_head.b.detach() - head_b,
            ),
        }
    if args.matched_step_captures:

        def supervised_loss():
            features = model.model.language_model(
                input_ids=ids, use_cache=False
            ).last_hidden_state
            logits = model.lm_head(features[:, positions])[0]
            return F.cross_entropy((logits / cap).tanh() * cap, targets)

        report["matched_steps"] = compare_matched_steps(
            args.matched_step_captures,
            native["loss"],
            rate,
            initial_adapters,
            parts,
            model.lm_head,
            supervised_loss,
        )
        failures = {
            name: failed_gradient_steps(report[name])
            for name in ("independent_steps", "matched_steps")
        }
        report["multistep_gradient_parity"] = {
            "steps": len(steps),
            "attention_gradient_relative_l2_limit": ATTENTION_GRADIENT_RELATIVE_L2_LIMIT,
            "projection_gradient_relative_l2_limit": PROJECTION_GRADIENT_RELATIVE_L2_LIMIT,
            "failed_steps": failures,
            "passed": len(steps) >= 2 and not any(failures.values()),
        }
    report["loss_error"] = [abs(a - b["loss"]) for a, b in zip(native["loss"], steps)]
    maximum = max(row["gradient"]["relative_l2"] for row in report["projections"])
    report["max_projection_gradient_relative_l2"] = maximum
    report["mean_projection_gradient_relative_l2"] = sum(
        row["gradient"]["relative_l2"] for row in report["projections"]
    ) / len(parts)
    if mode == "unrestricted":
        aggregate = report["all_attention_gradients"]["relative_l2"]
        head = max(
            report["head_a_gradient"]["relative_l2"],
            report["head_b_gradient"]["relative_l2"],
        )
        report["unrestricted_parity"] = {
            "attention_gradient_relative_l2_limit": ATTENTION_GRADIENT_RELATIVE_L2_LIMIT,
            "projection_gradient_relative_l2_limit": PROJECTION_GRADIENT_RELATIVE_L2_LIMIT,
            "max_head_factor_gradient_relative_l2": head,
            "passed": (
                aggregate <= ATTENTION_GRADIENT_RELATIVE_L2_LIMIT
                and maximum <= PROJECTION_GRADIENT_RELATIVE_L2_LIMIT
                and head <= PROJECTION_GRADIENT_RELATIVE_L2_LIMIT
            ),
        }
    filename = (
        "comparison-native-cotangent-replay.json"
        if native_replay
        else "comparison-local-backward.json"
        if local_backward
        else "comparison-replay.json"
        if args.replay_activations
        else "comparison-replay-routes.json"
        if args.replay_routes
        else f"comparison-replay-ffn-{single_ffn}.json"
        if single_ffn is not None
        else "comparison-double-attention.json"
        if args.double_attention
        else "comparison-float-attention.json"
        if args.float_attention
        else "comparison.json"
    )
    if args.trace_projection_signs:
        filename = filename.removesuffix(".json") + "-projection-signs.json"
    if args.fp32_projection_reductions:
        filename = filename.removesuffix(".json") + "-fp32-projection-reductions.json"
    (fixture / filename).write_text(json.dumps(report, indent=2) + "\n")
    print(
        json.dumps(
            {
                k: v
                for k, v in report.items()
                if k
                not in (
                    "projections",
                    "visits",
                    "backward",
                    "first_step_projection_signs",
                )
            },
            indent=2,
        ),
        flush=True,
    )
    if not (
        math.isfinite(maximum) and all(math.isfinite(step["loss"]) for step in steps)
    ):
        raise RuntimeError("Optimizer comparison returned a non-finite result")
    if (
        args.require_multistep_gradient_parity
        and not report["multistep_gradient_parity"]["passed"]
    ):
        raise RuntimeError(
            f"Multi-step gradient parity failed: {report['multistep_gradient_parity']['failed_steps']}"
        )
    if args.require_unrestricted_parity and not report["unrestricted_parity"]["passed"]:
        raise RuntimeError(
            f"Unrestricted gradient parity failed "
            f"(attention {aggregate:.4%}, worst attention projection {maximum:.4%}, head {head:.4%})"
        )
    if args.replay_activations and not local_backward:
        assert report["loss_error"][0] < 2e-5, report["loss_error"]
        assert report["head_b_gradient"]["relative_l2"] < 1e-5, report[
            "head_b_gradient"
        ]
        assert (
            report["all_attention_gradients"]["relative_l2"]
            < ATTENTION_GRADIENT_RELATIVE_L2_LIMIT
        ), report["all_attention_gradients"]
        assert maximum < PROJECTION_GRADIENT_RELATIVE_L2_LIMIT, maximum


if __name__ == "__main__":
    main()
