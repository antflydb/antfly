#!/usr/bin/env python3
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Compare one released-checkpoint native optimizer step with PyTorch autograd."""
import argparse
import json
import math
from pathlib import Path
import time
from types import MethodType

from packed_experts import TrainingKernels, load_packed_inkling, use_frozen_depthwise
from qualify_finetune import use_efficient_attention
import torch
from torch import nn
from torch.nn import functional as F
from transformers import AutoModelForMultimodalLM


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
        weight, = ctx.saved_tensors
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
        return result.reshape(*x.shape[:-1], self.weight.shape[0]).to(torch.float32 if self.f32_output else x.dtype)


def read(path, name, dtype):
    return torch.frombuffer(bytearray((path / name).read_bytes()), dtype=dtype).cuda()


def error(actual, expected):
    a = actual.float().reshape(-1)
    b = expected.float().reshape(-1)
    difference = a - b
    return {"relative_l2": (difference.norm() / b.norm().clamp_min(1e-30)).item(),
            "max_absolute": difference.abs().max().item()}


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
            hooks.append(projection.linear.register_forward_hook(collect(key + "-source", lambda args, _: args[0])))
            hooks.append(projection.linear.register_forward_hook(collect(key + "-raw")))
            hooks.append(projection.register_forward_hook(collect(key, lambda _, y: y.transpose(1, 2))))
        hooks.append(attention.relative_position_bias.linear.register_forward_hook(collect("r-raw")))
        hooks.append(attention.relative_position_bias.norm.register_forward_hook(collect("r")))
        hooks.append(attention.sink_proj.register_forward_hook(collect("sink")))
        hooks.append(attention.o_proj.gate_proj.register_forward_hook(collect("gate")))
        hooks.append(attention.o_proj.linear.register_forward_hook(collect("heads", lambda args, _: args[0])))
        hooks.append(attention.o_proj.register_forward_hook(collect("attn-projected")))
        hooks.append(block.post_attention_convolution.register_forward_hook(collect("attn-stencil")))
        hooks.append(block.mlp.register_forward_hook(collect("ffn-raw")))
    return hooks


def trace_report(fixture, attention, ffn, residuals, routers):
    report = []
    with torch.no_grad():
        for visit, (hidden, residual, router) in enumerate(zip(ffn, residuals, routers)):
            ffn_input = read(fixture, f"visit-{visit}-ffn.bf16", torch.bfloat16).reshape_as(hidden)
            width = hidden.shape[-1]
            logits, _, actual_ids = router(hidden.reshape(-1, width))
            native_logits, _, native_ids = router(ffn_input.reshape(-1, width))
            changed = (actual_ids.sort(dim=1).values != native_ids.sort(dim=1).values).any(dim=1)
            scores = native_logits.sigmoid() + router.e_score_correction_bias
            boundary = scores.topk(native_ids.shape[1] + 1, dim=-1).values
            margins = (boundary[:, -2] - boundary[:, -1])[changed]
            phases = {"ffn": hidden, "residual": residual}
            phases.update({name: values[visit] for name, values in attention.items()})
            comparisons = {}
            for name, expected in phases.items():
                if name in ("ffn-raw", "attn-projected") and not (fixture / f"visit-{visit}-{name}.bf16").is_file():
                    continue
                actual = read(fixture, f"visit-{visit}-{name}.bf16", torch.bfloat16)
                differs = (actual.reshape(-1) != expected.reshape(-1)).count_nonzero().item()
                comparisons[name] = {"different_elements": differs, **error(actual, expected)}
            entry = {"visit": visit, "phases": comparisons, "ffn_input": comparisons["ffn"], "residual": comparisons["residual"],
                     "tokens_with_changed_experts": changed.count_nonzero().item(),
                     "native_input_router_score_margins": margins.tolist(),
                     "router_logits": error(native_logits, logits)}
            route_file = f"visit-{visit}-expert-ids.u32"
            if (fixture / route_file).is_file():
                selected = read(fixture, route_file, torch.int32).reshape_as(native_ids)
                native_sorted = selected.sort(dim=1).values
                entry["tokens_with_different_native_experts"] = (
                    (native_sorted != actual_ids.sort(dim=1).values).any(dim=1).count_nonzero().item())
                entry["tokens_with_router_disagreement_on_native_input"] = (
                    (native_sorted != native_ids.sort(dim=1).values).any(dim=1).count_nonzero().item())
            report.append(entry)
    return report


def use_float_attention(model, dtype):
    """Use explicit scores and delay BF16 publication until after the gate."""
    from transformers.masking_utils import ALL_MASK_ATTENTION_FUNCTIONS, eager_mask
    from transformers.modeling_utils import ALL_ATTENTION_FUNCTIONS
    from transformers.models.inkling2_loop.modeling_inkling2_loop import eager_attention_forward, repeat_kv

    def attention(module, query, key, value, attention_mask, scaling, dropout=0.0, position_bias=None, sinks=None, **kwargs):
        if sinks is None:
            return eager_attention_forward(module, query, key, value, attention_mask, scaling, dropout, position_bias, **kwargs)
        key = repeat_kv(key, module.num_key_value_groups).to(dtype)
        value = repeat_kv(value, module.num_key_value_groups).to(dtype)
        # Native metadata stores the configured scale as an FP32 scalar.
        scale = torch.tensor(scaling, dtype=torch.float32).item()
        scores = (query.to(dtype) @ key.transpose(-1, -2)) * scale + position_bias.to(dtype)
        if attention_mask is not None:
            scores = scores + attention_mask.to(dtype)
        probabilities = torch.cat((scores, sinks.to(dtype)), dim=-1).softmax(dim=-1)[..., :-1]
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
    parser.add_argument("--kernel", type=Path, help="load a previously built packed training kernel")
    parser.add_argument("--fp32-projection-reductions", action="store_true",
                        help="disable PyTorch's reduced-precision accumulation for BF16 GEMMs")
    precision = parser.add_mutually_exclusive_group()
    precision.add_argument("--float-attention", action="store_true", help="use explicit F32 attention and publish after the gate")
    precision.add_argument("--double-attention", action="store_true", help="use explicit FP64 attention and publish after the gate")
    replay = parser.add_mutually_exclusive_group()
    replay.add_argument("--replay-activations", action="store_true", help="replay the first step with the saved native residuals and FFN inputs")
    replay.add_argument("--replay-routes", action="store_true", help="fix the first step's expert IDs while recomputing all activations and routing weights")
    replay.add_argument("--replay-ffn-visit", type=int, choices=range(48), metavar="VISIT",
                        help="replace one FFN input and let the rest of the decoder recompute")
    parser.add_argument("--trace-attention", action="store_true", help="compare each saved attention operand and report changed expert selections")
    parser.add_argument("--trace-backward", action="store_true", help="compare captured cotangents at each decoder visit")
    parser.add_argument("--seed-native-visits", action="store_true",
                        help="with activation replay and backward tracing, seed each visit with its native residual cotangent")
    parser.add_argument("--control-fixture", type=Path, help="compare a second native run against the same PyTorch gradients")
    parser.add_argument("--export-reference-gradient", type=Path, help="write the first PyTorch attention gradient as F32")
    args = parser.parse_args()
    if args.seed_native_visits and not (args.replay_activations and args.trace_backward):
        parser.error("--seed-native-visits requires --replay-activations and --trace-backward")
    fixture = args.fixture
    single_ffn = args.replay_ffn_visit
    if single_ffn is not None and not (fixture / f"visit-{single_ffn}-ffn.bf16").is_file():
        parser.error("--replay-ffn-visit requires the requested native FFN input")
    if args.trace_backward and not (fixture / "d-features.f32").is_file():
        parser.error("--trace-backward requires the native backward trace")
    native = json.loads((fixture / "native.json").read_text())
    if args.control_fixture:
        for name in ("tokens.u32", "targets.u32", "attention_initial.f32", "head_a_initial.f32", "head_b_initial.f32"):
            if (fixture / name).read_bytes() != (args.control_fixture / name).read_bytes():
                parser.error(f"the control fixture has different {name}")
    rank = native["rank"]
    active_lora = native.get("active_lora", False)
    torch.set_num_threads(6)
    torch.backends.cuda.matmul.allow_tf32 = False
    torch.backends.cuda.matmul.allow_bf16_reduced_precision_reduction = not args.fp32_projection_reductions
    kernel = TrainingKernels(args.kernel) if args.kernel else TrainingKernels.build(fixture)
    torch.cuda.reset_peak_memory_stats()
    model = load_packed_inkling(AutoModelForMultimodalLM, str(args.checkpoint), kernel, args.expert_chunk)
    use_frozen_depthwise(kernel)
    if args.float_attention or args.double_attention:
        use_float_attention(model, torch.float64 if args.double_attention else torch.float32)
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
            adapted = AdaptedLinear(projection.linear, original[at:at + na].view(rank, hidden),
                                    original[at + na:at + na + nb].view(width, rank))
            projection.linear = adapted
            parts.append((layer, name, adapted, at, na, nb))
            at += na + nb
    assert at == original.numel()
    width, hidden = model.lm_head.weight.shape
    model.lm_head = AdaptedLinear(model.lm_head,
                                  read(fixture, "head_a_initial.f32", torch.float32).view(rank, hidden),
                                  read(fixture, "head_b_initial.f32", torch.float32).view(width, rank),
                                  f32_output=True)
    ids = read(fixture, "tokens.u32", torch.int32).long()[None]
    targets = read(fixture, "targets.u32", torch.int32).long()
    positions = torch.arange(ids.shape[1] - targets.numel(), ids.shape[1], device="cuda")
    opt = torch.optim.AdamW([p for p in model.parameters() if p.requires_grad], lr=2e-4, weight_decay=0, fused=True)
    steps = []
    mode = ("local_backward" if args.seed_native_visits else "activation_replay" if args.replay_activations
            else "route_replay" if args.replay_routes else "single_ffn_replay" if single_ffn is not None
            else "unrestricted")
    report = {"mode": mode, "tokens": ids.numel(), "supervised_tokens": targets.numel(), "native": native,
              "pytorch_bf16_reduced_precision_reduction": not args.fp32_projection_reductions}
    visit_ffn, visit_residual, visit_router = [], [], []
    hooks = []
    attention_trace = {}
    backward_trace = {}
    embeddings = []
    trace = (fixture / "visit-0-residual.bf16").is_file()
    if args.replay_activations and not trace:
        parser.error("--replay-activations requires a native visit trace")
    captured_ffn = [read(fixture, f"visit-{i}-ffn.bf16", torch.bfloat16) for i in range(48)] if args.replay_activations else []
    captured_residual = [read(fixture, f"visit-{i}-residual.bf16", torch.bfloat16) for i in range(48)] if args.replay_activations else []
    single_input = None if single_ffn is None else read(fixture, f"visit-{single_ffn}-ffn.bf16", torch.bfloat16)

    def anchor(x, value):
        return value.reshape_as(x) + (x - x.detach())

    def register_cotangent(stage, value, seed=None):
        if not args.trace_backward:
            return
        capture = backward_trace.setdefault(stage, [])
        index = len(capture)
        capture.append(None)

        def record(gradient):
            capture[index] = gradient.detach().clone()
            return None if seed is None else seed.reshape_as(gradient).to(gradient.dtype)

        value.register_hook(record)

    def record_output_cotangent(stage):
        def forward_hook(_, inputs, result):
            register_cotangent(stage, result)
        return forward_hook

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
                "changed_elements": (hidden.detach().flatten() != single_input).count_nonzero().item(),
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
        seed = read(fixture, f"visit-{index}-d-residual.f32", torch.float32) if args.seed_native_visits else None
        register_cotangent("residual", result, seed)
        if args.replay_activations:
            return result

    if trace:
        for block in model.model.language_model.layers:
            hooks.append(block.mlp.register_forward_pre_hook(ffn_input))
            hooks.append(block.register_forward_hook(residual_output))
            if args.trace_backward:
                hooks.append(block.mlp.register_forward_hook(record_output_cotangent("ffn_output")))
                hooks.append(block.post_attention_convolution.register_forward_hook(record_output_cotangent("attention_stencil")))
                hooks.append(block.self_attn.o_proj.register_forward_hook(record_output_cotangent("attention_projected")))
    if args.replay_routes:
        route_paths = [fixture / f"visit-{i}-expert-ids.u32" for i in range(48)]
        if not all(path.is_file() for path in route_paths):
            parser.error("--replay-routes requires all 48 native expert-ID captures")
        route_ids = iter([read(fixture, path.name, torch.int32).long() for path in route_paths])

        def fixed_routes(router, _, result):
            logits, _, indices = result
            selected = next(route_ids).reshape_as(indices)
            weights = router.score_fn(logits).gather(1, selected)
            weights = weights / (weights.sum(dim=-1, keepdim=True) + 1e-20)
            return logits, weights * router.routed_scaling_factor, selected

        hooks.extend(block.mlp.gate.register_forward_hook(fixed_routes)
                     for block in model.model.language_model.layers)
    if args.trace_attention:
        if not trace or not (fixture / "visit-0-q-source.bf16").is_file():
            parser.error("--trace-attention requires the per-operand native trace")
        hooks.extend(trace_attention(model, attention_trace))
        if (fixture / "embedding.bf16").is_file():
            hooks.append(model.model.language_model.embed_tokens.register_forward_hook(
                lambda _, inputs, result: embeddings.append(result.detach())))
    # Check the native optimizer independently of the decoder's cross-runtime
    # publication differences. The first AdamW update has zero initial moments.
    analytic_delta = -2e-4 * native_gradient / (native_gradient.abs() + 1e-8)
    report["native_adamw_update"] = error(native_updated - original, analytic_delta)
    assert report["native_adamw_update"]["relative_l2"] < 1e-5, report["native_adamw_update"]
    for i in range(2 if mode == "unrestricted" else 1):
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
        cap = model.config.text_config.final_logit_softcapping
        loss = F.cross_entropy((logits / cap).tanh() * cap, targets)
        loss.backward()
        opt.step()
        torch.cuda.synchronize()
        steps.append({"loss": loss.item(), "seconds": time.monotonic() - start})
        if i == 0:
            for handle in hooks:
                handle.remove()
            if trace:
                assert len(visit_ffn) == len(visit_residual) == 48
                report["visits"] = trace_report(fixture, attention_trace, visit_ffn, visit_residual, visit_router)
            if embeddings:
                report["embeddings"] = error(read(fixture, "embedding.bf16", torch.bfloat16), embeddings[0])
            if args.trace_backward:
                report["backward"] = {}
                for stage, capture in backward_trace.items():
                    assert len(capture) == (1 if stage == "features" else 48)
                    for visit, expected in enumerate(capture):
                        assert expected is not None, (stage, visit)
                        name = "d-features.f32" if stage == "features" else f"visit-{visit}-d-{stage}.f32"
                        actual = read(fixture, name, torch.float32)
                        report["backward"].setdefault(stage, []).append({
                            "native_f32": error(actual, expected),
                            "native_at_reference_dtype": error(actual.to(expected.dtype), expected),
                        })
            report["features"] = error(read(fixture, "features.bf16", torch.bfloat16), features)
            report["head_b_gradient"] = error(read(fixture, "head_b_gradient.f32", torch.float32), model.lm_head.b.grad)
            report["head_a_gradient"] = error(read(fixture, "head_a_gradient.f32", torch.float32), model.lm_head.a.grad)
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
                torch_delta = torch.cat((adapted.a.detach().flatten(), adapted.b.detach().flatten())) - original[span]
                report["projections"].append({"layer": layer, "projection": name,
                                              "gradient": error(native_gradient[span], expected[span]),
                                              "gradient_a": error(native_gradient[a_span], expected[a_span]),
                                              "gradient_b": error(native_gradient[b_span], expected[b_span]),
                                              "update": error(native_delta, torch_delta)})
            report["all_attention_gradients"] = error(native_gradient, expected)
            if args.export_reference_gradient:
                args.export_reference_gradient.write_bytes(expected.detach().cpu().numpy().tobytes())
            if args.control_fixture:
                control = read(args.control_fixture, "attention_gradient.f32", torch.float32)
                reference = json.loads((args.control_fixture / "native.json").read_text())
                report["control"] = {
                    "native": reference,
                    "all_attention_gradients": error(control, expected),
                    "max_projection_gradient_relative_l2": max(
                        error(control[at:at + na + nb], expected[at:at + na + nb])["relative_l2"]
                        for _, _, _, at, na, nb in parts),
                }
    report["pytorch"] = {"steps": steps, "peak_bytes": torch.cuda.max_memory_allocated()}
    report["loss_error"] = [abs(a - b["loss"]) for a, b in zip(native["loss"], steps)]
    maximum = max(row["gradient"]["relative_l2"] for row in report["projections"])
    report["max_projection_gradient_relative_l2"] = maximum
    report["mean_projection_gradient_relative_l2"] = sum(row["gradient"]["relative_l2"] for row in report["projections"]) / len(parts)
    filename = ("comparison-local-backward.json" if args.seed_native_visits else
                "comparison-replay.json" if args.replay_activations else
                "comparison-replay-routes.json" if args.replay_routes else
                f"comparison-replay-ffn-{single_ffn}.json" if single_ffn is not None else
                "comparison-double-attention.json" if args.double_attention else
                "comparison-float-attention.json" if args.float_attention else "comparison.json")
    if args.fp32_projection_reductions:
        filename = filename.removesuffix(".json") + "-fp32-projection-reductions.json"
    (fixture / filename).write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k not in ("projections", "visits", "backward")}, indent=2), flush=True)
    if not (math.isfinite(maximum) and all(math.isfinite(step["loss"]) for step in steps)):
        raise RuntimeError("Optimizer comparison returned a non-finite result")
    if args.replay_activations and not args.seed_native_visits:
        assert report["loss_error"][0] < 2e-5, report["loss_error"]
        assert report["head_b_gradient"]["relative_l2"] < 1e-5, report["head_b_gradient"]
        assert report["all_attention_gradients"]["relative_l2"] < 0.01, report["all_attention_gradients"]
        assert maximum < 0.02, maximum


if __name__ == "__main__":
    main()
