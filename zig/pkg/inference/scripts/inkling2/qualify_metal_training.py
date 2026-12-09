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

"""Independent M4 PyTorch MPS reference for a Zig --capture-trajectory run."""

import argparse
import contextlib
import contextvars
import json
import math
import statistics
import time
from pathlib import Path

import torch
from packed_experts import load_packed_inkling
from safetensors.torch import load_file, save_file
from torch import nn
from torch.nn import functional as F
from transformers import AutoModelForMultimodalLM
from transformers import __version__ as transformers_version


class PackedWeight:
    """CPU-mapped checkpoint with bounded on-device BF16 decode for torch.bmm."""

    def __init__(self, reader, name):
        self.values = reader.get_tensor(name).view(torch.uint8)
        self.scales = reader.get_tensor(name + "_scale").view(torch.uint8)
        available = set(reader.keys())
        self.fp4 = name + "_amax" in available
        self.outer = (
            (
                reader.get_tensor(name + "_amax").float()
                / reader.get_tensor(name + "_outer_scale_denominator").float()
            )
            if self.fp4
            else None
        )
        self.columns = self.values.shape[-1] * (2 if self.fp4 else 1)
        self.rows = self.values.shape[1]

    def decode(self, ids, device, lut, shader):
        raw = self.values.index_select(0, ids).to(device)
        scales = self.scales.index_select(0, ids).to(device)
        outer = self.outer.index_select(0, ids).to(device) if self.fp4 else lut
        out = torch.empty(
            (ids.numel(), self.rows, self.columns), device=device, dtype=torch.bfloat16
        )
        shader.unpack(
            raw,
            scales,
            outer,
            lut,
            out,
            self.columns,
            self.rows,
            int(self.fp4),
            threads=out.numel(),
        )
        return out


def check_packed_decode(model, lut, shader):
    """Compare native MPS unpacking to independent CPU scalar-indexed torch operations."""
    mag = torch.tensor([0.0, 0.5, 1.0, 1.5, 2.0, 3.0, 4.0, 6.0])
    cpu_lut = lut.cpu()
    checked = 0
    for layer_index, layer in enumerate(model.model.language_model.layers):
        for weight in (layer.mlp.experts.up, layer.mlp.experts.down):
            expert = layer_index % weight.values.shape[0]
            ids = torch.tensor([expert])
            indices = torch.linspace(0, weight.rows * weight.columns - 1, 1025).long()
            gpu = (
                weight.decode(ids, "mps", lut, shader).view(-1)[indices.to("mps")].cpu()
            )
            raw = weight.values[expert].flatten()
            scale = weight.scales[expert].flatten()
            if weight.fp4:
                nibble = (raw[indices // 2].long() >> (4 * (indices % 2))) & 15
                reference = torch.where(nibble < 8, 1, -1) * mag[nibble & 7]
                reference = (
                    reference
                    * cpu_lut[scale[indices // 16].long()]
                    * weight.outer[expert]
                )
            else:
                reference = cpu_lut[raw[indices].long()] * torch.exp2(
                    scale[indices // 32].float() - 127
                )
            if not torch.equal(gpu, reference.bfloat16()):
                raise ValueError(
                    f"packed weight reference mismatch in layer {layer_index}"
                )
            checked += indices.numel()
    return checked


class RouteLinear(torch.autograd.Function):
    @staticmethod
    def project(x, groups, weight, lut, shader, transpose):
        result = x.new_empty((x.shape[0], weight.columns if transpose else weight.rows))
        for experts, positions, gather, mask in groups:
            weights = weight.decode(experts, x.device, lut, shader)
            dab = x[gather].reshape(*gather.shape, -1)
            block = torch.bmm(dab, weights if transpose else weights.transpose(1, 2))
            result.index_copy_(0, positions, block.flatten(0, 1).index_select(0, mask))
        return result

    @staticmethod
    def forward(ctx, x, groups, weight, lut, shader):
        ctx.args = groups, weight, lut, shader
        return RouteLinear.project(x, *ctx.args, False)

    @staticmethod
    def backward(ctx, dy):
        return RouteLinear.project(dy, *ctx.args, True), None, None, None, None


class Experts(nn.Module):
    def __init__(self, reader, name, original, kernel, expert_chunk):
        super().__init__()
        self.up = PackedWeight(reader, name + ".w13_weight")
        self.down = PackedWeight(reader, name + ".w2_weight")
        self.act = original.act_fn
        self.lut, self.shader = kernel
        self.chunk = expert_chunk

    def forward(self, hidden, indices, routing):
        ids = indices.flatten().cpu().tolist()
        by_expert = {}
        for i, e in enumerate(ids):
            by_expert.setdefault(e, []).append(i)
        ordered = sorted(by_expert, key=lambda e: len(by_expert[e]))
        groups = []
        for start in range(0, len(ordered), self.chunk):
            experts = ordered[start : start + self.chunk]
            count = len(by_expert[experts[-1]])
            gather, mask, pos = [], [], []
            for j, e in enumerate(experts):
                seq = by_expert[e]
                pos.extend(seq)
                gather.append(seq + [0] * (count - len(seq)))
                mask.extend(range(j * count, j * count + len(seq)))
            groups.append(
                (
                    torch.tensor(experts),
                    *(
                        torch.tensor(v, device=hidden.device)
                        for v in (pos, gather, mask)
                    ),
                )
            )
        x = hidden.repeat_interleave(indices.shape[-1], dim=0)
        pair = RouteLinear.apply(x, groups, self.up, self.lut, self.shader)
        y = self.act(pair[:, 0::2], pair[:, 1::2])
        z = RouteLinear.apply(y, groups, self.down, self.lut, self.shader)
        return (
            (z.reshape(*indices.shape, -1).float() * routing.float().unsqueeze(-1))
            .sum(1)
            .to(hidden.dtype)
        )


class FrozenReadout(nn.Module):
    def __init__(self, weight):
        super().__init__()
        self.register_buffer("weight", weight.float())

    def forward(self, x):
        return F.linear(x.float(), self.weight)


class Adapter(nn.Module):
    def __init__(self, weight, a, b, head):
        super().__init__()
        self.weight = weight
        self.a = nn.Parameter(a.to("mps"))
        self.b = nn.Parameter(b.to("mps"))
        self.head = head

    def forward(self, x):
        # The native head retains F32 logits. The released HF head has padded rows.
        w = self.weight[: self.b.shape[0]]
        base = (
            F.linear(x.float(), w.float())
            if self.head
            else F.linear(x.to(w.dtype), w).float()
        )
        y = base + F.linear(F.linear(x.float(), self.a), self.b)
        return y if self.head else y.to(x.dtype)


def check_optimizer_trajectory(trajectory, initial, deployed, steps, learning_rate):
    """Replay native gradients in Torch CPU AdamW to isolate the update rule."""
    params = {k: nn.Parameter(v.clone()) for k, v in initial.items()}
    optimizer = torch.optim.AdamW(params.values(), lr=learning_rate, weight_decay=0)
    for step in range(1, steps + 1):
        grads = load_file(trajectory / f"gradient-{step}.safetensors")
        for name, parameter in params.items():
            parameter.grad = grads[name]
        optimizer.step()
    reference = torch.cat([(params[k].detach() - initial[k]).flatten() for k in params])
    native = torch.cat([(deployed[k] - initial[k]).flatten() for k in params])
    difference = reference - native
    return {
        "update_relative_l2": (
            difference.norm() / reference.norm().clamp_min(1e-30)
        ).item(),
        "max_absolute_weight_error": difference.abs().max().item(),
    }


@torch.no_grad()
def cached_token_nll(model, tokens, targets, prefill_chunks):
    prefix = tokens.shape[1] - targets.numel()
    if (
        targets.numel() == 0
        or not isinstance(prefill_chunks, list)
        or any(type(n) is not int or n <= 0 for n in prefill_chunks)
        or sum(prefill_chunks) != prefix
    ):
        raise ValueError("prefill chunks must consume exactly the unsupervised prefix")
    cache = None
    pos = 0
    for n in prefill_chunks:
        cache = model(
            input_ids=tokens[:, pos : pos + n],
            use_cache=True,
            cache=cache,
            logits_to_keep=1,
        ).cache
        pos += n
    losses = []
    for label in targets.split(1):
        out = model(
            input_ids=tokens[:, pos : pos + 1],
            cache=cache,
            use_cache=True,
            logits_to_keep=1,
        )
        losses.append(F.cross_entropy(out.logits[0].float(), label, reduction="none"))
        cache = out.cache
        pos += 1
    return torch.cat(losses).cpu()


@torch.no_grad()
def score_deployed(model, receipt, tolerance):
    """Compare like-for-like cached forwards and retain the full-sequence control."""
    model.eval()
    examples = []
    for row in json.loads(receipt.read_text()):
        tokens = torch.tensor([row["inputs"]], device="mps")
        targets = torch.tensor(row["targets"], device="mps")
        positions = torch.arange(
            tokens.shape[1] - targets.numel(), tokens.shape[1], device="mps"
        )
        logits = (
            model(input_ids=tokens, use_cache=False, logits_to_keep=positions)
            .logits[0]
            .float()
        )
        full = F.cross_entropy(logits, targets, reduction="none").cpu().double()
        prefix = tokens.shape[1] - targets.numel()
        chunks = row.get("prefill_chunks")
        if chunks is None:
            # Both historical prefill policies (16 and 256 rows) consumed a
            # prefix of at most 16 rows in one call.
            if prefix > 16:
                raise ValueError(
                    "re-score this legacy input to record its native prefill chunks"
                )
            chunks = [prefix] if prefix else []
        nll = cached_token_nll(model, tokens, targets, chunks).double()
        serving = torch.tensor(row["serving_nll"], dtype=torch.float64)
        if (
            nll.shape != serving.shape
            or not torch.isfinite(nll).all()
            or not torch.isfinite(full).all()
            or not torch.isfinite(serving).all()
        ):
            raise ValueError("invalid serving NLL capture")
        examples.append(
            {
                "prefill_chunks": chunks,
                "pytorch_nll": nll.tolist(),
                "full_sequence_pytorch_nll": full.tolist(),
                "max_full_sequence_error": (full - serving).abs().max().item(),
                "native_nll": serving.tolist(),
                "max_token_error": (nll - serving).abs().max().item(),
            }
        )
    if not examples:
        raise ValueError("expected at least one scored example")
    worst = max(e["max_token_error"] for e in examples)
    return {
        "mode": "identical_deployed_adapter",
        "serving_reference": "cached_matched_chunks",
        "max_full_sequence_error": max(e["max_full_sequence_error"] for e in examples),
        "examples": examples,
        "max_token_error": worst,
        "nll_tolerance": tolerance,
        "passes_token_nll_gate": worst <= tolerance,
    }


@torch.no_grad()
def check_reference_shapes(model, examples, expert_chunk):
    """Measure stock MPS variability on the same supervised causal prefix."""
    model.eval()
    rows = []
    experts = [layer.mlp.experts for layer in model.model.language_model.layers]
    for example in examples:
        ids = torch.tensor([example["inputs"]], device="mps")
        labels = torch.tensor(example["targets"], device="mps")
        first = ids.shape[1] - labels.numel()
        positions = torch.arange(first, ids.shape[1], device="mps")

        def loss(logits, labels=labels):
            return F.cross_entropy(logits[0].float(), labels, reduction="none").cpu()

        def score(tokens, positions=positions):
            return loss(
                model(
                    input_ids=tokens, use_cache=False, logits_to_keep=positions
                ).logits
            )

        original = score(ids)
        repeat = score(ids)
        extended = score(torch.cat([ids, ids[:, -1:]], dim=1))
        cached = cached_token_nll(model, ids, labels, [first] if first else [])
        try:
            for layer in experts:
                layer.chunk = 1
            single_expert = score(ids)
        finally:
            for layer in experts:
                layer.chunk = expert_chunk
        scores = {
            "identical_repeat": repeat,
            "one_future_token": extended,
            "cached_decode": cached,
            "one_expert_per_batch": single_expert,
        }
        if any(
            not torch.isfinite(values).all() for values in (original, *scores.values())
        ):
            raise ValueError("nonfinite MPS reference control")
        rows.append(
            {
                "input_tokens": ids.shape[1],
                "reference_nll": original.tolist(),
                "controls": {
                    k: {
                        "nll": v.tolist(),
                        "max_token_nll_error": float((v - original).abs().max()),
                    }
                    for k, v in scores.items()
                },
            }
        )
    return rows


class RoutingReplay:
    """Pin the native MoE operands for one diagnostic step, including checkpoint recomputation."""

    def __init__(self, directory, visits, rows, config):
        self.records = []
        self.stats = []
        self.context = contextvars.ContextVar("routing_checkpoint")
        for i in range(visits):

            def read(suffix, dtype, width, visit=i):
                raw = (directory / f"expert-{visit}-{suffix}").read_bytes()
                value = torch.frombuffer(bytearray(raw), dtype=dtype).reshape(
                    rows, width
                )
                return value.to("mps")

            self.records.append(
                (
                    read("input.bf16", torch.bfloat16, config.hidden_size),
                    read("ids.u32", torch.int32, config.num_experts_per_tok).long(),
                    read("weights.f32", torch.float32, config.num_experts_per_tok),
                )
            )

    def checkpoint_context(self):
        record = {}

        @contextlib.contextmanager
        def enter():
            token = self.context.set(record)
            try:
                yield
            finally:
                self.context.reset(token)

        return enter(), enter()

    def install(self, model):
        for layer in model.model.language_model.layers:
            mlp = layer.mlp

            def forward(hidden, module=mlp):
                checkpoint = self.context.get()
                first = "visit" not in checkpoint
                if first:
                    checkpoint["visit"] = len(self.stats)
                visit = checkpoint["visit"]
                source, ids, weights = self.records[visit]
                x = hidden.reshape_as(source)
                if first:
                    with torch.no_grad():
                        _, _, natural_ids = module.gate(x)
                        _, _, exact_ids = module.gate(source)
                        native_set = ids.sort(dim=-1).values

                        def different(observed):
                            return int(
                                (observed.sort(dim=-1).values != native_set)
                                .any(dim=-1)
                                .sum()
                            )

                        self.stats.append(
                            {
                                "visit": visit,
                                "rows": len(x),
                                "different_expert_sets": different(natural_ids),
                                "different_on_identical_moe_input": different(
                                    exact_ids
                                ),
                            }
                        )
                x = source + (x - x.detach())
                logits = F.linear(x.float(), module.gate.weight)
                selected = module.gate.score_fn(logits).gather(1, ids)
                normalized = (
                    selected
                    / (selected.sum(dim=-1, keepdim=True) + 1e-20)
                    * module.gate.routed_scaling_factor
                )
                w = weights + (normalized - normalized.detach())
                return module.experts(x, ids, w).reshape_as(hidden)

            mlp.forward = forward


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model", type=Path)
    parser.add_argument("trajectory", type=Path)
    parser.add_argument("result", type=Path)
    parser.add_argument(
        "--score-native",
        type=Path,
        help="score the final native adapter on tokens from a deployed score receipt",
    )
    parser.add_argument("--steps", type=int, default=3)
    parser.add_argument("--learning-rate", type=float, required=True)
    parser.add_argument(
        "--attention",
        choices=("eager", "float"),
        default="eager",
        help="stock HF eager or explicit F32 attention matching Metal's fused policy",
    )
    parser.add_argument("--native-result", type=Path, required=True)
    parser.add_argument(
        "--trace-visits",
        type=Path,
        help="write untimed FP32 residuals for the first example at each decoder visit",
    )
    parser.add_argument(
        "--replay-visits",
        type=Path,
        help="diagnose the first backward step from captured native visit outputs",
    )
    parser.add_argument(
        "--trace-only",
        action="store_true",
        help="capture a reference forward without timing training",
    )
    parser.add_argument(
        "--replay-routing",
        action="store_true",
        help="use the MoE inputs, expert IDs and weights recorded alongside visit residuals",
    )
    parser.add_argument(
        "--reference-shapes",
        action="store_true",
        help="measure MPS prefix sensitivity from the initial adapter and exit",
    )
    parser.add_argument("--max-token-nll-error", type=float, default=0.01)
    parser.add_argument("--require-parity", action="store_true")
    parser.add_argument("--expert-chunk", type=int, default=8)
    args = parser.parse_args()
    if not math.isfinite(args.max_token_nll_error) or args.max_token_nll_error < 0:
        parser.error("expected finite nonnegative token NLL tolerance")
    if args.require_parity and args.max_token_nll_error > 0.01:
        parser.error(
            "release parity requires a token NLL tolerance of at most 0.01 nat"
        )
    if args.require_parity and args.attention != "eager":
        parser.error("release parity requires the stock eager attention reference")
    if not torch.backends.mps.is_available() or args.steps < 1 or args.expert_chunk < 1:
        raise RuntimeError("MPS and positive steps and chunk size required")
    if args.trace_only and (args.trace_visits is None or args.require_parity):
        parser.error(
            "trace-only requires an output trace directory and cannot qualify a release"
        )
    if args.replay_routing and args.replay_visits is None:
        parser.error("routing replay requires visits captured using --trace-routing")
    if args.reference_shapes and (
        args.require_parity
        or args.trace_visits
        or args.replay_visits
        or args.score_native
    ):
        parser.error(
            "reference shape controls run separately from parity gates and traces"
        )
    torch.set_num_threads(4)
    native = json.loads(args.native_result.read_text())
    if native.get("resumed_steps", 0):
        parser.error(
            "a fresh native run is required to compare AdamW from identical optimizer state"
        )
    if args.replay_visits is not None and (args.steps != 1 or args.require_parity):
        parser.error(
            "residual replay is a single-step diagnostic and cannot qualify a release"
        )
    # Older native receipts stored the optimizer rate after conversion to FP32.
    expected_rate = args.learning_rate
    if not native.get("training_version", "").startswith("metal-sequence-routed-lora-"):
        expected_rate = float(torch.tensor(expected_rate, dtype=torch.float32))
    if (
        args.replay_visits is None and args.steps != len(native["step_seconds"])
    ) or expected_rate != native["learning_rate"]:
        parser.error("native and reference runs need identical steps and learning rate")
    shader = torch.mps.compile_shader("""
        using namespace metal;
        kernel void unpack(device const uchar *raw, device const uchar *sc, device const float *outer,
            device const float *lut, device bfloat *dst, constant long &width, constant long &rows,
            constant long &fp4, uint i [[thread_position_in_grid]]) {
            const float mag[8] = {0, .5, 1, 1.5, 2, 3, 4, 6};
            if (fp4) {
                uint n = (raw[i/2] >> (4*(i%2))) & 15;
                dst[i] = bfloat(((n&8 ? -1.f : 1.f) * mag[n&7] * lut[sc[i/16]]) * outer[i/(width*rows)]);
            } else dst[i] = bfloat(lut[raw[i]] * exp2(float(sc[i/32])-127.f));
        }""")
    lut = (
        torch.arange(256, dtype=torch.uint8).view(torch.float8_e4m3fn).float().to("mps")
    )
    model = load_packed_inkling(
        AutoModelForMultimodalLM,
        args.model,
        (lut, shader),
        args.expert_chunk,
        device="cpu",
        experts_cls=Experts,
    ).to("mps")
    verified_elements = check_packed_decode(model, lut, shader)
    if args.attention == "float":
        from qualify_native_training import use_float_attention

        use_float_attention(model, torch.float32)
    model.requires_grad_(False)
    weights = load_file(
        args.native_result.parent / "adapter_model.safetensors"
        if args.score_native
        else args.trajectory / "initial.safetensors"
    )
    params = {}
    for name, a in weights.items():
        if not name.endswith(".lora_A.weight"):
            continue
        key = name.removeprefix("base_model.model.").removesuffix(".lora_A.weight")
        b_name = name.replace("lora_A.weight", "lora_B.weight")
        mod = Adapter(
            model.get_submodule(key).weight, a, weights[b_name], key == "lm_head"
        )
        model.set_submodule(key, mod)
        params[name], params[b_name] = mod.a, mod.b
    if native["targets"] == "attention":
        # Frozen head follows the same unpadded FP32 contract as head LoRA.
        config = json.loads((args.model / "config.json").read_text())["text_config"]
        model.lm_head = FrozenReadout(
            model.lm_head.weight[: config["unpadded_vocab_size"]]
        )
    if args.score_native:
        report = score_deployed(model, args.score_native, args.max_token_nll_error)
        report.update(
            attention=args.attention,
            torch=torch.__version__,
            transformers=transformers_version,
            packed_elements_verified=verified_elements,
        )
        args.result.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
        if args.require_parity and not report["passes_token_nll_gate"]:
            raise SystemExit("deployed token NLL parity gate failed")
        return
    examples = json.loads((args.trajectory / "fixture.json").read_text())
    if args.reference_shapes:
        report = {
            "mode": "reference_shape_control",
            "torch": torch.__version__,
            "transformers": transformers_version,
            "expert_chunk": args.expert_chunk,
            "examples": check_reference_shapes(model, examples, args.expert_chunk),
        }
        args.result.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
        return
    if args.trace_visits is not None:
        args.trace_visits.mkdir(parents=True, exist_ok=False)
        visits = []

        def save_visit(_module, _inputs, output):
            tensor = output.detach().float().cpu().contiguous()
            tensor.numpy().tofile(args.trace_visits / f"visit-{len(visits)}.f32")
            visits.append(tuple(tensor.shape))

        hooks = [
            layer.register_forward_hook(save_visit)
            for layer in model.model.language_model.layers
        ]
        layer = model.model.language_model.layers[0]
        stages = [
            model.model.language_model.embed_tokens,
            layer.input_layernorm,
            layer.self_attn.o_proj.linear,
            layer.self_attn,
            layer.post_attention_convolution,
            layer.post_attention_layernorm,
            layer.mlp,
            layer.self_attn.q_proj,
            layer.self_attn.k_proj,
            layer.self_attn.v_proj,
            layer.self_attn.relative_position_bias.norm,
            layer.self_attn.sink_proj,
            layer.self_attn.o_proj.gate_proj,
            layer.self_attn.k_proj.linear,
            layer.self_attn.v_proj.linear,
            layer.self_attn.q_proj.linear,
        ]
        for index, module in enumerate(stages):

            def record_first(_mod, inputs, output, idx=index):
                val = (
                    inputs[0]
                    if idx == 2
                    else (output[0] if isinstance(output, tuple) else output)
                )
                # The decoder casts the F32 norm results before attention and MoE.
                if idx in (7, 8, 9):
                    val = val.transpose(1, 2)
                if idx == 10:
                    val = val @ layer.self_attn.relative_position_bias.proj
                if idx in (1, 5):
                    val = val.bfloat16()
                val.detach().float().cpu().contiguous().numpy().tofile(
                    args.trace_visits / f"first-{idx}.f32"
                )

            hooks.append(module.register_forward_hook(record_first))
        try:
            with torch.no_grad():
                model(
                    input_ids=torch.tensor([examples[0]["inputs"]], device="mps"),
                    use_cache=False,
                    logits_to_keep=1,
                )
        finally:
            for hook in hooks:
                hook.remove()
        (args.trace_visits / "shapes.json").write_text(json.dumps(visits))
    if args.trace_only:
        args.result.write_text(
            json.dumps(
                {"packed_elements_verified": verified_elements, "visits": len(visits)}
            )
            + "\n"
        )
        return
    model.train()
    checkpoint_kwargs = {"use_reentrant": False}
    routing = None
    if args.replay_routing:
        config = model.config.text_config
        routing = RoutingReplay(
            args.replay_visits,
            config.total_num_hidden_layers,
            len(examples[0]["inputs"]),
            config,
        )
        routing.install(model)
        checkpoint_kwargs["context_fn"] = routing.checkpoint_context
    model.gradient_checkpointing_enable(gradient_checkpointing_kwargs=checkpoint_kwargs)
    replay_errors = []
    if args.replay_visits is not None:
        captures = list(args.replay_visits.glob("teacher-forced-*.f32"))
        if not captures:
            captures = list(args.replay_visits.glob("serving-*.f32"))
        native_visits = sorted(
            captures,
            key=lambda p: int(p.stem.split("-")[-1]),
        )
        if len(native_visits) != model.config.text_config.total_num_hidden_layers:
            raise ValueError("missing native visit residuals")
        residuals = [
            torch.frombuffer(bytearray(p.read_bytes()), dtype=torch.float32).to("mps")
            for p in native_visits
        ]
        visit_index = 0

        def replay(_module, _inputs, output):
            nonlocal visit_index
            if visit_index == len(residuals):
                return output
            target = residuals[visit_index].view_as(output).to(output.dtype)
            with torch.no_grad():
                reference = output.detach().float()
                difference = target.float() - reference
                replay_errors.append(
                    {
                        "visit": visit_index,
                        "relative_l2": (
                            difference.norm() / reference.norm().clamp_min(1e-30)
                        ).item(),
                        "max_abs": difference.abs().max().item(),
                    }
                )
            visit_index += 1
            return target + (output - output.detach())

        for layer in model.model.language_model.layers:
            layer.register_forward_hook(replay)
    optimizer = torch.optim.AdamW(
        params.values(), lr=args.learning_rate, weight_decay=0
    )
    report = {
        "packed_elements_verified": verified_elements,
        "residual_replay": args.replay_visits is not None,
        "attention": args.attention,
        "input_tokens": [len(ex["inputs"]) for ex in examples],
        "supervised_tokens": [len(ex["targets"]) for ex in examples],
        "torch": torch.__version__,
        "transformers": transformers_version,
        "training_version": native.get("training_version"),
        "device": "mps",
        "expert_chunk": args.expert_chunk,
        "steps": [],
    }
    for i in range(args.steps):
        e = examples[i % len(examples)]
        tokens = torch.tensor([e["inputs"]], device="mps")
        targets = torch.tensor(e["targets"], device="mps")
        positions = torch.arange(
            tokens.shape[1] - targets.numel(), tokens.shape[1], device="mps"
        )
        optimizer.zero_grad(set_to_none=True)
        torch.mps.synchronize()
        tick = time.perf_counter()
        logits = (
            model(input_ids=tokens, use_cache=False, logits_to_keep=positions)
            .logits[0]
            .float()
        )
        nll = F.cross_entropy(logits, targets, reduction="none")
        nll.mean().backward()
        optimizer.step()
        torch.mps.synchronize()
        elapsed = time.perf_counter() - tick
        grads = {
            k: v.grad.detach().float().cpu().contiguous() for k, v in params.items()
        }
        save_file(grads, args.result.with_suffix(f".step-{i + 1}.safetensors"))
        expected = load_file(args.trajectory / f"gradient-{i + 1}.safetensors")
        if set(grads) != set(expected) or any(
            grads[k].shape != expected[k].shape for k in grads
        ):
            raise ValueError("adapter names or gradient shapes differ")

        def relative(keys, grads=grads, expected=expected):
            if not keys:
                return 0.0
            r = torch.cat([grads[k].flatten() for k in keys])
            n = torch.cat([expected[k].flatten() for k in keys])
            return ((n - r).norm() / r.norm().clamp_min(1e-30)).item()

        attn = [k for k in params if ".lm_head." not in k]
        native_nll = torch.frombuffer(
            bytearray((args.trajectory / f"nll-{i + 1}.f32").read_bytes()),
            dtype=torch.float32,
        )
        if (
            native_nll.numel() != targets.numel()
            or not torch.isfinite(native_nll).all()
            or not torch.isfinite(nll).all()
            or not all(
                torch.isfinite(v).all() for v in (*grads.values(), *expected.values())
            )
        ):
            raise ValueError("invalid reference capture")
        worst = max(
            relative([k.replace("lora_B", "lora_A"), k]) for k in attn if "lora_B" in k
        )
        record = {
            "seconds": elapsed,
            "native_seconds": native["step_seconds"][i],
            "worst_projection_grad_relative_l2": worst,
            "max_token_nll_error": (native_nll - nll.detach().cpu()).abs().max().item(),
            "per_token_nll": nll.detach().cpu().tolist(),
            "attention_gradient_relative_l2": relative(attn),
            "head_gradient_relative_l2": relative([k for k in params if k not in attn]),
        }
        print(json.dumps(record), flush=True)
        report["steps"].append(record)
        args.result.write_text(json.dumps(report, indent=2) + "\n")

    if args.replay_visits is None:
        deployed = load_file(args.native_result.parent / "adapter_model.safetensors")
        report["matched_gradient_adamw"] = check_optimizer_trajectory(
            args.trajectory, weights, deployed, args.steps, args.learning_rate
        )
        if deployed.keys() != params.keys():
            raise ValueError("native deployment adapter differs from training targets")
        torch_update = torch.cat(
            [(v.detach().cpu() - weights[k]).flatten() for k, v in params.items()]
        )
        native_update = torch.cat(
            [(deployed[k] - weights[k]).flatten() for k in params]
        )
        report["adapter_update_relative_l2"] = (
            (torch_update - native_update).norm() / torch_update.norm().clamp_min(1e-30)
        ).item()
        report["passes_update_gate"] = report["adapter_update_relative_l2"] <= 0.01
    if args.steps >= 2:
        report["warm_native_over_torch"] = statistics.median(
            native["step_seconds"][1:]
        ) / statistics.median(s["seconds"] for s in report["steps"][1:])
    if args.replay_visits is not None:
        if len(replay_errors) != len(residuals):
            raise ValueError("incomplete native visit replay")
        report["visit_output_errors_with_fixed_inputs"] = replay_errors
        if routing is not None:
            if len(routing.stats) != len(residuals):
                raise ValueError("incomplete native expert replay")
            report["routing_replay"] = routing.stats
    report["passes_gradient_gate"] = all(
        s["attention_gradient_relative_l2"] <= 0.01
        and s["head_gradient_relative_l2"] <= 0.01
        and s["worst_projection_grad_relative_l2"] <= 0.02
        for s in report["steps"]
    )
    report["max_token_nll_tolerance"] = args.max_token_nll_error
    report["passes_token_nll_gate"] = all(
        s["max_token_nll_error"] <= args.max_token_nll_error for s in report["steps"]
    )
    report["passes_performance_gate"] = (
        report.get("warm_native_over_torch", float("inf")) <= 1.0
    )
    args.result.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    if args.require_parity and not all(
        report[k]
        for k in (
            "passes_gradient_gate",
            "passes_update_gate",
            "passes_token_nll_gate",
            "passes_performance_gate",
        )
    ):
        raise SystemExit(
            "native gradient, token NLL, or warm step-time parity gate failed"
        )


if __name__ == "__main__":
    main()
