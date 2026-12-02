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

"""Check raw checkpoint dequantization and frozen expert input adjoints."""

import argparse
import json
from pathlib import Path

from safetensors import safe_open
import torch
import torch.nn.functional as F

from packed_experts import (
    FrozenDepthwise4,
    FrozenPackedLinear,
    PackedProjection,
    SoftcappedSwiGLU,
    TrainingKernels,
)


class Subset:
    def __init__(self, reader, count):
        self.reader = reader
        self.count = count

    def keys(self):
        return self.reader.keys()

    def get_tensor(self, name):
        raw = self.reader.get_slice(name)
        return raw[:] if name.endswith("_denominator") else raw[: self.count]


def reference(reader, name, split, expert=None):
    def read(key):
        if expert is None or key.endswith("_denominator"):
            return reader.get_tensor(key)
        return reader.get_slice(key)[expert : expert + 1]

    packed = read(name)
    scales = read(name + "_scale").float()
    if packed.dtype == torch.uint8:
        table = torch.tensor(
            [0, 0.5, 1, 1.5, 2, 3, 4, 6, -0.0, -0.5, -1, -1.5, -2, -3, -4, -6]
        )
        code = packed.long()
        weight = torch.stack((table[code % 16], table[code // 16]), dim=-1)
        weight = weight.reshape(*scales.shape, 16) * scales[..., None]
        factor = read(name + "_amax") / read(name + "_outer_scale_denominator")
        weight = weight * factor[:, None, None, None]
    else:
        weight = packed.float().reshape(*scales.shape, 32)
        weight = weight * torch.exp2(scales - 127)[..., None]
    weight = weight.flatten(-2)
    if split:
        weight = torch.cat((weight[:, 0::2], weight[:, 1::2]), dim=1)
    return weight.to(torch.bfloat16)


def verify_route_vjp(reader, text, path, layer):
    prefix = f"model.llm.layers.{layer}.mlp"
    hidden = text["hidden_size"]
    topk = text["num_experts_per_tok"]
    scale = text["route_scale"]

    def load(name, dtype, width):
        return (
            torch.frombuffer(bytearray((path / name).read_bytes()), dtype=dtype)
            .reshape(-1, width)
            .cuda()
        )

    x = load("input.bf16", torch.bfloat16, hidden)
    dy = load("upstream.f32", torch.float32, hidden)
    dx = load("input_gradient.f32", torch.float32, hidden)
    native_ids = load("selected_experts.u32", torch.int32, topk).long()
    router_input = x.float().requires_grad_()
    router = reader.get_tensor(f"{prefix}.gate.weight").float().cuda()
    bias = reader.get_tensor(f"{prefix}.gate.bias").float().cuda()
    scores = F.linear(router_input, router).sigmoid()
    ids = (scores + bias.flatten()).topk(topk, dim=-1).indices
    torch.testing.assert_close(
        native_ids.sort(dim=-1).values, ids.sort(dim=-1).values, rtol=0, atol=0
    )
    picked = scores.gather(dim=-1, index=native_ids)
    weights = picked / picked.sum(dim=-1, keepdim=True) * scale
    routes = native_ids.flatten()
    route_inputs = x.repeat_interleave(topk, dim=0).requires_grad_()
    route_upstream = dy.repeat_interleave(topk, dim=0)
    route_gradients = []
    route_indices = []
    weighted_outputs = []
    router_loss = router_input.new_zeros(())
    gate_cap = text["mlp_gate_softcap"]
    up_cap = text["mlp_up_softcap"]
    for expert in routes.unique().tolist():
        route = (routes == expert).nonzero(as_tuple=True)[0]
        w13 = reference(reader, f"{prefix}.experts.w13_weight", True, expert)[0].cuda()
        w2 = reference(reader, f"{prefix}.experts.w2_weight", False, expert)[0].cuda()
        selected = route_inputs[route]
        gate, up = F.linear(selected, w13).float().chunk(2, dim=-1)
        activation = (
            gate_cap
            * (gate / gate_cap).tanh()
            * gate.sigmoid()
            * up_cap
            * (up / up_cap).tanh()
        ).bfloat16()
        projected = F.linear(activation, w2)
        route_weight = weights.flatten()[route, None]
        (expert_grad,) = torch.autograd.grad(
            projected, selected, (route_weight * route_upstream[route]).bfloat16()
        )
        route_gradients.append(expert_grad)
        route_indices.append(route)
        weighted_outputs.append(projected.detach().float() * route_weight.detach())
        router_loss = (
            router_loss
            + (projected.detach().float() * route_upstream[route] * route_weight).sum()
        )
    expert_dx = torch.empty_like(route_inputs)
    indices = torch.cat(route_indices)
    expert_dx[indices] = torch.cat(route_gradients)
    predictions = torch.empty_like(route_inputs, dtype=torch.float32)
    predictions[indices] = torch.cat(weighted_outputs)
    expected_output = predictions.reshape(-1, topk, hidden).sum(dim=1).bfloat16()
    output = load("output.bf16", torch.bfloat16, hidden)
    forward_error = (
        (output.float() - expected_output.float()).norm()
        / expected_output.float().norm()
    ).item()
    assert forward_error < 0.001, (layer, forward_error)
    (expected,) = torch.autograd.grad(router_loss, router_input)
    expected += expert_dx.float().reshape(-1, topk, hidden).sum(dim=1)
    difference = dx - expected
    relative_l2 = (difference.norm() / expected.norm()).item()
    assert relative_l2 < 0.001, (layer, relative_l2)
    return {
        "layer": layer,
        "tokens": x.shape[0],
        "topk": topk,
        "route_ids_match": True,
        "forward_relative_l2": forward_error,
        "input_gradient_relative_l2": relative_l2,
        "input_gradient_max_error": difference.abs().max().item(),
    }


def verify(reader, layer, projection, split, kernel):
    name = f"model.llm.layers.{layer}.mlp.experts.{projection}_weight"
    expected = reference(reader, name, split).cuda()
    op = PackedProjection(reader, name, kernel, 2, split_pairs=split)
    actual = torch.empty_like(expected)
    kernel(actual, op.values, op.scales, op.outer, op.split_pairs)
    torch.testing.assert_close(actual, expected, rtol=0, atol=0)
    assert torch.equal(actual.view(torch.uint16), expected.view(torch.uint16))

    # Include an empty chunk, skipped experts inside a chunk, and a short tail.
    counts = (0, 0, 21, 0, 3)
    boundaries = [0]
    for count in counts:
        boundaries.append(boundaries[-1] + count)
    offsets = torch.tensor(boundaries[1:], device="cuda", dtype=torch.int32)
    x = torch.randn(
        sum(counts), op.columns, device="cuda", dtype=torch.bfloat16, requires_grad=True
    )
    actual = FrozenPackedLinear.apply(x, offsets, tuple(boundaries), op)
    dense = torch.cat(
        [
            F.linear(x[begin:end], expected[i])
            for i, (begin, end) in enumerate(zip(boundaries, boundaries[1:]))
            if begin < end
        ]
    )
    dz = torch.randn_like(actual)
    (dx,) = torch.autograd.grad(actual, x, dz)
    (dx_ref,) = torch.autograd.grad(dense, x, dz)
    torch.testing.assert_close(actual, dense, rtol=0.008, atol=2e-4)
    torch.testing.assert_close(dx, dx_ref, rtol=0.008, atol=2e-4)
    return {
        "layer": layer,
        "projection": projection,
        "decoded_exact": True,
        "forward_max_error": (actual.float() - dense.float()).abs().max().item(),
        "input_gradient_max_error": (dx.float() - dx_ref.float()).abs().max().item(),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--routed-vjp",
        action="store_true",
        help="Compare native routed VJP dumps in the output directory",
    )
    args = parser.parse_args()
    shard = args.checkpoint / "model-00001-of-00001.safetensors"
    if args.routed_vjp:
        config = json.loads((args.checkpoint / "config.json").read_text())[
            "text_config"
        ]
        with safe_open(shard, framework="pt") as reader:
            rows = [
                verify_route_vjp(reader, config, args.output / f"layer-{layer}", layer)
                for layer in (0, 20)
            ]
        report = json.dumps(rows, indent=2)
        (args.output / "comparison.json").write_text(report + "\n")
        print(report)
        raise SystemExit
    args.output.mkdir(parents=True, exist_ok=False)
    torch.manual_seed(42)
    torch.set_num_threads(4)
    kernel = TrainingKernels.build(args.output)
    with safe_open(shard, framework="pt") as reader:
        sample = Subset(reader, 5)
        rows = [
            verify(sample, layer, proj, split, kernel)
            for layer in (0, 20)
            for proj, split in (("w13", True), ("w2", False))
        ]
    values = torch.randn(
        256, 2304, dtype=torch.bfloat16, device="cuda", requires_grad=True
    )
    gate, up = values.float().chunk(2, dim=-1)
    reference_out = (
        (7 * torch.tanh(gate / 7)) * torch.sigmoid(gate) * (9 * torch.tanh(up / 9))
    ).bfloat16()
    actual = SoftcappedSwiGLU.apply(values, kernel, 7.0, 9.0)
    dy = torch.randn_like(actual)
    (grad,) = torch.autograd.grad(actual, values, dy)
    (ref_grad,) = torch.autograd.grad(reference_out, values, dy)
    torch.testing.assert_close(actual, reference_out, rtol=0.008, atol=2e-5)
    torch.testing.assert_close(grad, ref_grad, rtol=0.008, atol=2e-5)
    rows.append(
        {
            "softcapped_swiglu_forward_max_error": (
                actual.float() - reference_out.float()
            )
            .abs()
            .max()
            .item(),
            "softcapped_swiglu_gradient_max_error": (grad.float() - ref_grad.float())
            .abs()
            .max()
            .item(),
        }
    )
    torch.backends.cudnn.allow_tf32 = False
    values = torch.randn(2, 1025, 128, device="cuda", requires_grad=True)
    weights = torch.randn(128, 4, device="cuda")
    actual = FrozenDepthwise4.apply(values, weights, kernel)
    expected = F.conv1d(
        values.transpose(1, 2), weights.unsqueeze(1), groups=128, padding=3
    )[..., :1025].transpose(1, 2)
    dy = torch.randn_like(actual)
    (dx,) = torch.autograd.grad(actual, values, dy)
    (dx_ref,) = torch.autograd.grad(expected, values, dy)
    torch.testing.assert_close(actual, expected, rtol=1e-6, atol=2e-6)
    torch.testing.assert_close(dx, dx_ref, rtol=1e-6, atol=2e-6)
    rows.append(
        {
            "causal_depthwise4_forward_max_error": (actual - expected)
            .abs()
            .max()
            .item(),
            "causal_depthwise4_gradient_max_error": (dx - dx_ref).abs().max().item(),
        }
    )
    report = json.dumps(rows, indent=2)
    (args.output / "result.json").write_text(report + "\n")
    print(report)
