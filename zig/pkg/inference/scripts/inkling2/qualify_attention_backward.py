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

"""Generate offline gradient oracles for native causal relative GQA."""

import argparse
import json
import math
from pathlib import Path
from statistics import median

import torch
from torch.nn import functional as F
from torch.nn.attention import SDPBackend, sdpa_kernel


def attention(values, case, efficient):
    q, k, v, rel, sinks, gate = values
    groups = q.shape[1] // k.shape[1]
    q = q.transpose(0, 1).unsqueeze(0)
    k = k.repeat_interleave(groups, dim=1).transpose(0, 1).unsqueeze(0)
    v = v.repeat_interleave(groups, dim=1).transpose(0, 1).unsqueeze(0)
    pos = torch.arange(case["q_start"], case["q_start"] + case["rows"], device=q.device)
    key = torch.arange(case["k_start"], case["k_start"] + case["keys"], device=q.device)
    distance = pos[:, None] - key
    valid = distance >= 0
    if case["window"]:
        valid = valid & (distance < case["window"])
    extent = case["extent"]
    if extent:
        index = distance.clamp(0, extent - 1)[:, None, :].expand(-1, q.shape[1], -1)
        bias = rel.gather(-1, index).masked_fill((distance >= extent)[:, None, :], 0)
    else:
        bias = q.new_zeros((case["rows"], q.shape[1], case["keys"]))
    bias = bias.masked_fill(~valid[:, None, :], -torch.inf).transpose(0, 1).unsqueeze(0)
    bias = torch.cat((bias, sinks.transpose(0, 1)[None, :, :, None]), dim=-1)
    scale = case["score_scale"]
    if efficient:
        padding = -bias.shape[-1] % 8
        bias = F.pad(bias, (0, padding), value=-torch.inf)
        k = F.pad(k, (0, 0, 0, 1 + padding))
        v = F.pad(v, (0, 0, 0, 1 + padding))
        with sdpa_kernel(SDPBackend.EFFICIENT_ATTENTION):
            output = F.scaled_dot_product_attention(
                q, k, v, attn_mask=bias, scale=scale
            )
    else:
        score = q @ k.transpose(-1, -2) * scale
        score = torch.cat((score, score.new_zeros(score.shape[:-1] + (1,))), dim=-1)
        output = (score + bias).softmax(dim=-1)[..., :-1] @ v
    return output.squeeze(0).transpose(0, 1).float() * gate.float().sigmoid()


def write(tensor, path, bf16=False):
    data = tensor.detach().cpu().contiguous()
    if bf16:
        data = data.to(torch.bfloat16).view(torch.uint16)
    else:
        data = data.float()
    path.write_bytes(data.numpy().tobytes())


def generate(
    root, name, rows, keys, q_start, k_start, heads, kv_heads, window, extent, timed
):
    out = root / name
    out.mkdir()
    case = dict(
        rows=rows,
        keys=keys,
        q_start=q_start,
        k_start=k_start,
        q_heads=heads,
        kv_heads=kv_heads,
        window=window,
        extent=extent,
        score_scale=1 / math.sqrt(128),
        fp32_reference=not timed or rows <= 512,
        deterministic_sdpa=torch.are_deterministic_algorithms_enabled(),
    )
    generator = torch.Generator().manual_seed(700 + rows + window)
    shapes = (
        (rows, heads, 128),
        (keys, kv_heads, 128),
        (keys, kv_heads, 128),
        (rows, heads, extent),
        (rows, heads),
        (rows, heads, 128),
    )
    names = ("q", "k", "v", "relative", "sinks", "gate")
    base = [
        (torch.randn(shape, generator=generator) * (0.35 if i < 3 else 1.0)).bfloat16()
        for i, shape in enumerate(shapes)
    ]
    upstream = (torch.randn(shapes[0], generator=generator) * 0.1).bfloat16()
    for part, value in zip(names, base):
        write(value, out / f"{part}.bf16", bf16=True)
    write(upstream, out / "upstream.f32")

    for label, dtype, efficient in (
        ("fp32", torch.float32, False),
        ("sdpa", torch.bfloat16, True),
    ):
        # The explicit dense oracle serves the correctness fixtures. The
        # larger hardware cases use the original efficient training policy.
        if not case["fp32_reference"] and not efficient:
            continue
        values = [v.to(device="cuda", dtype=dtype).requires_grad_(True) for v in base]
        dy = upstream.to(device="cuda", dtype=torch.float32)

        def submit():
            result = attention(values, case, efficient)
            if efficient:
                result = result.bfloat16()
            gradients = torch.autograd.grad(
                result, values, dy.to(result.dtype), allow_unused=True
            )
            return result, gradients

        result, gradients = submit()
        write(result, out / f"{label}.output.bf16", bf16=True)
        for part, value, grad in zip(names, values, gradients):
            write(
                torch.zeros_like(value) if grad is None else grad,
                out / f"{label}.d{part}.f32",
            )
        if timed and efficient:
            for _ in range(3):
                submit()
            samples = []
            for _ in range(7):
                start, end = (
                    torch.cuda.Event(enable_timing=True),
                    torch.cuda.Event(enable_timing=True),
                )
                start.record()
                submit()
                end.record()
                end.synchronize()
                samples.append(start.elapsed_time(end))
            case["torch_sdpa_median_ms"] = median(samples)
    (out / "geometry.json").write_text(json.dumps(case, indent=2) + "\n")
    print(name, json.dumps(case), flush=True)


def full_attention_readout(visit, geometry, text, checkpoint, compare):
    """Independent VJP with native BF16 publication and frozen dense boundaries."""
    rows, heads, kv_heads = geometry["rows"], geometry["q_heads"], geometry["kv_heads"]
    hidden, extent = text["hidden_size"], geometry["extent"]
    dim, drel = text["head_dim"], text["d_rel"]
    q_width, kv_width = heads * dim, kv_heads * dim
    local = geometry["window"] != 0
    prefix = f"model.llm.layers.{geometry['weight_layer']}.attn."

    def tensor(name, dtype, *shape):
        return (
            torch.frombuffer(bytearray((visit / name).read_bytes()), dtype=dtype)
            .to(device="cuda", dtype=torch.float32)
            .reshape(shape)
        )

    def weight(name, *shape):
        return (
            checkpoint.get_tensor(prefix + name)
            .to(device="cuda", dtype=torch.float32)
            .reshape(shape)
        )

    class FrozenDense(torch.autograd.Function):
        @staticmethod
        def forward(ctx, x, matrix, captured):
            ctx.save_for_backward(matrix)
            return (x @ matrix.T).bfloat16().float() if captured is None else captured

        @staticmethod
        def backward(ctx, dy):
            (matrix,) = ctx.saved_tensors
            return dy.bfloat16().float() @ matrix, None, None

    class Publish(torch.autograd.Function):
        @staticmethod
        def forward(ctx, x, raw):
            return x.bfloat16().float() if raw is None else raw

        @staticmethod
        def backward(ctx, dy):
            return dy, None

    def bf16(name, *shape):
        return tensor(name + ".bf16", torch.bfloat16, *shape)

    def f32(name, *shape):
        return tensor(name + ".f32", torch.float32, *shape)

    parameters = {}
    projection_errors = {}

    def adapted(key, x, matrix, captured):
        a = f32(f"full_{key}_a", -1, x.shape[-1]).requires_grad_()
        b = f32(f"full_{key}_b", matrix.shape[0], a.shape[0]).requires_grad_()
        parameters[f"{key}_a"] = a
        parameters[f"{key}_b"] = b
        full = FrozenDense.apply(x, matrix, None) + (x @ a.T) @ b.T
        projection_errors[key] = compare(captured, full.bfloat16())
        return Publish.apply(full, captured)

    def clip(x, threshold):
        return x * (
            threshold / (x.norm(dim=-1, keepdim=True) + text["rms_norm_eps"])
        ).clamp(max=1)

    xq, xk, xv = (
        bf16(f"{name}_source", rows, hidden).requires_grad_(True)
        for name in ("query", "key", "value")
    )
    q = adapted(
        "q",
        xq,
        weight("wq_du.weight", q_width, hidden),
        bf16("query_projection", rows, q_width),
    )
    q = clip(
        q.reshape(rows, heads, dim) * weight("q_l2_clip.scale", heads, dim),
        text["qk_l2_clip_threshold"],
    )
    relative = FrozenDense.apply(
        xq,
        weight("wr_du.weight", heads * drel, hidden),
        bf16("relative_projection", rows, heads * drel),
    )
    relative = clip(
        relative.reshape(rows, heads, drel) * weight("rel_l2_clip.scale", heads, drel),
        text["rel_l2_clip_threshold"],
    )
    relative = FrozenDense.apply(
        Publish.apply(relative, None),
        weight("rel_logits_proj.proj", drel, extent).T,
        None,
    )
    relative = Publish.apply(relative, bf16("relative", rows, heads, extent))

    def key_value(key, name, x):
        raw = adapted(
            key,
            x,
            weight(f"w{key}_dv.weight", kv_width, hidden),
            bf16(name + "_projection", rows, kv_width),
        )
        raw = raw.reshape(rows, kv_heads, dim)
        if local:
            static = weight(f"{key}_sconv.weight", kv_heads, dim, 4).flip(-1)
            taps = static.permute(2, 0, 1)[:, None]
            scale = 1 / math.sqrt(5)
        else:
            static = weight(f"{key}_sconv.static_w", 4, kv_heads, dim)[:, None]
            dynamic = FrozenDense.apply(
                x, weight(f"{key}_sconv.weight_proj", kv_heads * 4, hidden), None
            )
            taps = (
                static + dynamic.reshape(rows, kv_heads, 4).permute(2, 0, 1)[..., None]
            )
            scale = 1 / 3
        padded = F.pad(raw, (0, 0, 0, 0, 3, 0))
        conv = Publish.apply(
            (
                raw
                + sum(padded[3 - lag : 3 - lag + rows] * taps[lag] for lag in range(4))
            )
            * scale,
            None,
        )
        normalized = (
            clip(conv, text["qk_l2_clip_threshold"])
            if key == "k"
            else conv
            * (conv.square().mean(dim=-1, keepdim=True) + text["rms_norm_eps"]).rsqrt()
        )
        return Publish.apply(normalized, bf16(key, rows, kv_heads, dim))

    k, v = key_value("k", "key", xk), key_value("v", "value", xv)
    sinks = FrozenDense.apply(
        xq, weight("attn_sink_proj.weight", heads, hidden), bf16("sinks", rows, heads)
    )
    gate = FrozenDense.apply(
        xq, weight("gate_attn.weight", q_width, hidden), bf16("gate", rows, q_width)
    ).reshape(rows, heads, dim)
    q = Publish.apply(q, bf16("q", rows, heads, dim))
    mixed = attention((q, k, v, relative, sinks, gate), geometry, False).reshape(
        rows, q_width
    )
    output = adapted(
        "out",
        Publish.apply(mixed, bf16("full_attention", rows, q_width)),
        weight("wo_ud.weight", hidden, q_width),
        bf16("projected_output", rows, hidden),
    )
    names = ("query_source", "key_source", "value_source", *parameters.keys())
    expected = torch.autograd.grad(
        output, (xq, xk, xv, *parameters.values()), f32("full_upstream", rows, hidden)
    )
    gradients = {
        name: compare(f32("full_d" + name, *delta.shape), delta)
        for name, delta in zip(names, expected)
    }
    return projection_errors, gradients


def readout(root, model):
    from safetensors import safe_open

    native = json.loads((root / "native.json").read_text())
    text = json.loads((model / "config.json").read_text())["text_config"]
    rows, sources = native["rows"], native["sources"]
    width, vocab = text["hidden_size"], text["unpadded_vocab_size"]

    def tensor(name, dtype, shape):
        return (
            torch.frombuffer(bytearray((root / name).read_bytes()), dtype=dtype)
            .to("cuda")
            .reshape(shape)
        )

    def compare(actual, expected):
        delta = actual.float() - expected.float()
        return {
            "absolute_max": delta.abs().max().item(),
            "relative_l2": (
                delta.norm() / expected.float().norm().clamp_min(1e-30)
            ).item(),
        }

    with safe_open(
        model / "model-00001-of-00001.safetensors", framework="pt", device="cpu"
    ) as checkpoint:
        query = (
            checkpoint.get_tensor("model.llm.attn_res.output_query")
            .cuda()
            .float()
            .reshape(width)
        )
        gamma = (
            checkpoint.get_tensor("model.llm.norm.weight").cuda().float().reshape(width)
        )
        head = checkpoint.get_slice("model.llm.unembed.weight")[:vocab].to(
            device="cuda", dtype=torch.float32
        )

    blocks = (
        tensor("blocks.bf16", torch.bfloat16, (sources, rows, width))
        .float()
        .requires_grad_(True)
    )
    actual_features = tensor("features.bf16", torch.bfloat16, (rows, width))
    actual_dx = tensor("dfeatures.f32", torch.float32, (rows, width))
    actual_blocks = tensor("dblocks.f32", torch.float32, (sources, rows, width))
    targets = tensor("targets.u32", torch.uint32, (rows,)).to(torch.int64)

    normalized = blocks * (blocks.square().mean(dim=-1, keepdim=True) + 1e-6).rsqrt()
    weights = ((normalized * query).sum(dim=-1) / math.sqrt(width)).softmax(dim=0)
    mix = (normalized * weights[..., None]).sum(dim=0)
    expected_features = (
        mix
        * (mix.square().mean(dim=-1, keepdim=True) + text["rms_norm_eps"]).rsqrt()
        * gamma
    )
    cap = text["final_logit_softcapping"]
    logits = (actual_features.float() @ head.T).requires_grad_(True)
    loss = F.cross_entropy(cap * (logits / cap).tanh(), targets)
    (dlogits,) = torch.autograd.grad(loss, logits)
    expected_dx = dlogits.bfloat16().float() @ head
    (expected_blocks,) = torch.autograd.grad(expected_features, blocks, actual_dx)
    report = {
        "loss": loss.item(),
        "native_loss": native["loss"],
        "loss_error": abs(loss.item() - native["loss"]),
        "features": compare(actual_features, expected_features.bfloat16()),
        "feature_vjp": compare(actual_dx, expected_dx),
        "residual_vjp": compare(actual_blocks, expected_blocks),
    }
    names = ("q", "k", "v", "relative", "sinks", "gate")
    visits = []
    shared_gradients = []
    for visit in sorted(root.glob("visit-*")):
        geometry = json.loads((visit / "geometry.json").read_text())
        r, k = geometry["rows"], geometry["keys"]
        h, hk = geometry["q_heads"], geometry["kv_heads"]
        shapes = (
            (r, h, 128),
            (k, hk, 128),
            (k, hk, 128),
            (r, h, geometry["extent"]),
            (r, h),
            (r, h, 128),
        )
        inputs = [
            torch.frombuffer(
                bytearray((visit / f"{name}.bf16").read_bytes()), dtype=torch.bfloat16
            )
            .to(device="cuda", dtype=torch.float32)
            .reshape(shape)
            .requires_grad_(True)
            for name, shape in zip(names, shapes)
        ]
        upstream = (
            torch.frombuffer(
                bytearray((visit / "upstream.f32").read_bytes()), dtype=torch.float32
            )
            .cuda()
            .reshape(shapes[0])
        )
        expected = attention(inputs, geometry, False)
        gradients = torch.autograd.grad(expected, inputs, upstream)
        actual = (
            torch.frombuffer(
                bytearray((visit / "output.bf16").read_bytes()), dtype=torch.bfloat16
            )
            .cuda()
            .reshape(shapes[0])
        )
        output_error = compare(actual, expected.bfloat16())
        errors = {}
        for name, grad, shape in zip(names, gradients, shapes):
            actual_grad = (
                torch.frombuffer(
                    bytearray((visit / f"d{name}.f32").read_bytes()),
                    dtype=torch.float32,
                )
                .cuda()
                .reshape(shape)
            )
            errors[name] = compare(actual_grad, grad)
        case_report = {"visit": visit.name, "output": output_error, "gradients": errors}
        projection_path = visit / "query_projection.bf16"
        if projection_path.is_file():
            with safe_open(
                model / "model-00001-of-00001.safetensors", framework="pt", device="cpu"
            ) as checkpoint:
                name = (
                    f"model.llm.layers.{geometry['weight_layer']}.attn.q_l2_clip.scale"
                )
                scale = checkpoint.get_tensor(name).cuda().float().reshape(h, 128)
            raw = torch.frombuffer(
                bytearray(projection_path.read_bytes()), dtype=torch.bfloat16
            )
            raw = (
                raw.to(device="cuda", dtype=torch.float32)
                .reshape(shapes[0])
                .requires_grad_(True)
            )
            scaled = raw * scale
            clip = text["qk_l2_clip_threshold"]
            normalized_q = scaled * (
                clip / (scaled.norm(dim=-1, keepdim=True) + text["rms_norm_eps"])
            ).clamp(max=1)
            (expected_raw_grad,) = torch.autograd.grad(normalized_q, raw, gradients[0])
            dq = (
                torch.frombuffer(
                    bytearray((visit / "dquery_projection.f32").read_bytes()),
                    dtype=torch.float32,
                )
                .cuda()
                .reshape(shapes[0])
            )
            x = torch.frombuffer(
                bytearray((visit / "query_source.bf16").read_bytes()),
                dtype=torch.bfloat16,
            )
            x = x.to(device="cuda", dtype=torch.float32).reshape(r, width)
            adapter_a = (
                torch.frombuffer(
                    bytearray((visit / "query_adapter_a.f32").read_bytes()),
                    dtype=torch.float32,
                )
                .cuda()
                .reshape(-1, width)
            )
            actual_b = torch.frombuffer(
                bytearray((visit / "dquery_adapter_b.f32").read_bytes()),
                dtype=torch.float32,
            ).cuda()
            expected_b = expected_raw_grad.reshape(r, h * 128).T @ (x @ adapter_a.T)
            if geometry["weight_layer"] == 10:
                shared_gradients.append(expected_b)
            case_report["query_normalization_vjp"] = compare(dq, expected_raw_grad)
            case_report["query_adapter_b_vjp"] = compare(
                actual_b.reshape_as(expected_b), expected_b
            )
            assert case_report["query_normalization_vjp"]["relative_l2"] < 0.00002
            assert case_report["query_adapter_b_vjp"]["relative_l2"] < 0.00002
        if (visit / "active").is_dir():
            with safe_open(
                model / "model-00001-of-00001.safetensors", framework="pt", device="cpu"
            ) as checkpoint:
                projections, full = full_attention_readout(
                    visit / "active", geometry, text, checkpoint, compare
                )
            case_report["active_lora_projection"] = projections
            case_report["active_attention_vjp"] = full
            assert (
                max(error["relative_l2"] for error in projections.values()) < 0.001
            ), projections
            assert max(error["relative_l2"] for error in full.values()) < 0.001, full
        visits.append(case_report)
        assert output_error["relative_l2"] < 0.001
        assert max(error["relative_l2"] for error in errors.values()) < 0.00002
    report["attention_visits"] = visits
    shared_path = root / "shared_query_adapter_b.f32"
    if shared_path.is_file():
        assert len(shared_gradients) == 3
        expected_shared = sum(shared_gradients)
        actual_shared = (
            torch.frombuffer(bytearray(shared_path.read_bytes()), dtype=torch.float32)
            .cuda()
            .reshape_as(expected_shared)
        )
        report["shared_query_adapter_b_vjp"] = compare(actual_shared, expected_shared)
        assert report["shared_query_adapter_b_vjp"]["relative_l2"] < 0.00002
    (root / "comparison.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    assert report["loss_error"] < 0.0002
    assert report["features"]["relative_l2"] < 0.003
    assert report["feature_vjp"]["relative_l2"] < 0.004
    assert report["residual_vjp"]["relative_l2"] < 0.00001


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--benchmark", action="store_true")
    parser.add_argument(
        "--deterministic",
        action="store_true",
        help="generate the deterministic SDPA backward oracle for reference training",
    )
    parser.add_argument(
        "--readout-model",
        type=Path,
        help="compare an exported native readout against the released weights",
    )
    args = parser.parse_args()
    torch.set_float32_matmul_precision("highest")
    if args.readout_model is not None:
        readout(args.output, args.readout_model)
        return
    if args.deterministic:
        torch.use_deterministic_algorithms(True)
    args.output.mkdir()
    generate(args.output, "global-prefix", 9, 12, 3, 0, 6, 2, 0, 4, False)
    generate(args.output, "sliding-prefix", 9, 13, 13, 11, 6, 2, 3, 6, False)
    generate(args.output, "no-relative", 4, 4, 0, 0, 2, 1, 0, 0, False)
    if args.benchmark:
        if args.deterministic:
            generate(args.output, "model-1024", 1024, 1024, 0, 0, 24, 8, 0, 1024, True)
        for rows in (128, 512, 2048):
            generate(
                args.output, f"model-{rows}", rows, rows, 0, 0, 24, 8, 1024, 1024, True
            )


if __name__ == "__main__":
    main()
