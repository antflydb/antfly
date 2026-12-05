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

"""Frozen ModelOpt expert weights with bounded BF16 forward/backward scratch."""

import ctypes
import shutil
import subprocess
from pathlib import Path
from unittest.mock import patch

import torch
from safetensors import safe_open
from torch import nn
from torch.nn.functional import grouped_mm


class TrainingKernels:
    def __init__(self, path):
        self.library = ctypes.CDLL(str(path.resolve()))
        self.decode = self.library.antfly_block_scaled_weight_decode_bf16
        pointer = ctypes.c_void_p
        self.decode.argtypes = [
            pointer,
            pointer,
            pointer,
            pointer,
            pointer,
            ctypes.c_int,
            ctypes.c_uint,
            ctypes.c_uint,
            ctypes.c_uint,
            ctypes.c_int,
            pointer,
        ]
        self.decode.restype = ctypes.c_int
        self.swiglu = self.library.antfly_softcapped_swiglu_bf16
        self.swiglu.argtypes = [
            pointer,
            pointer,
            pointer,
            ctypes.c_uint,
            ctypes.c_uint,
            ctypes.c_float,
            ctypes.c_float,
            pointer,
        ]
        self.swiglu.restype = ctypes.c_int
        self.depthwise4 = self.library.antfly_causal_depthwise4_f32
        self.depthwise4.argtypes = [
            pointer,
            pointer,
            pointer,
            ctypes.c_uint,
            ctypes.c_uint,
            ctypes.c_uint,
            ctypes.c_int,
            pointer,
        ]
        self.depthwise4.restype = ctypes.c_int

    @classmethod
    def build(cls, directory):
        sources = Path(__file__).resolve().parents[2] / "src/ops/cuda/kernels"
        nvcc = shutil.which("nvcc") or "/usr/local/cuda/bin/nvcc"
        major, minor = torch.cuda.get_device_capability()
        path = directory / "packed_expert_training.so"
        subprocess.run(
            [
                nvcc,
                f"-arch=sm_{major}{minor}",
                "-O3",
                "-shared",
                "-Xcompiler",
                "-fPIC",
                str(sources / "block_scaled_weight_decode_bf16.cu"),
                str(sources / "softcapped_swiglu_bf16.cu"),
                str(sources / "causal_depthwise4_f32_train.cu"),
                "-o",
                str(path),
            ],
            check=True,
        )
        return cls(path)

    def __call__(
        self, output, values, scales, outer, split_pairs, offsets=None, first_row=0
    ):
        experts, rows, columns = output.shape
        stream = torch.cuda.current_stream(output.device)
        status = self.decode(
            output.data_ptr(),
            values.data_ptr(),
            scales.data_ptr(),
            None if outer is None else outer.data_ptr(),
            None if offsets is None else offsets.data_ptr(),
            first_row,
            experts,
            rows,
            columns,
            split_pairs,
            stream.cuda_stream,
        )
        if status:
            raise RuntimeError(
                f"Packed expert weight decode failed with CUDA error {status}"
            )

    def activation(self, gate_up, gate_cap, up_cap, gradient=None):
        rows, pair_width = gate_up.shape
        columns = pair_width // 2
        result = gate_up.new_empty((rows, columns if gradient is None else pair_width))
        stream = torch.cuda.current_stream(gate_up.device)
        status = self.swiglu(
            result.data_ptr(),
            gate_up.data_ptr(),
            None if gradient is None else gradient.data_ptr(),
            rows,
            columns,
            gate_cap,
            up_cap,
            stream.cuda_stream,
        )
        if status:
            raise RuntimeError(f"Softcapped SwiGLU failed with CUDA error {status}")
        return result

    def causal_depthwise(self, values, weight, *, backward):
        batch, steps, channels = values.shape
        result = torch.empty_like(values)
        stream = torch.cuda.current_stream(values.device)
        status = self.depthwise4(
            result.data_ptr(),
            values.data_ptr(),
            weight.data_ptr(),
            batch,
            steps,
            channels,
            backward,
            stream.cuda_stream,
        )
        if status:
            raise RuntimeError(
                f"Causal depthwise FP32 convolution failed with CUDA error {status}"
            )
        return result


class PackedProjection(nn.Module):
    def __init__(self, reader, name, kernel, expert_chunk, *, split_pairs):
        super().__init__()
        self.kernel = kernel
        self.expert_chunk = expert_chunk
        self.split_pairs = split_pairs
        keys = reader.keys()
        fp4 = f"{name}_amax" in keys
        values = reader.get_tensor(name)
        scales = reader.get_tensor(f"{name}_scale")
        self.experts, self.rows, packed_columns = values.shape
        self.columns = packed_columns * (2 if fp4 else 1)
        expected = (self.experts, self.rows, self.columns // (16 if fp4 else 32))
        if (
            values.dtype != (torch.uint8 if fp4 else torch.float8_e4m3fn)
            or scales.dtype != (torch.float8_e4m3fn if fp4 else torch.uint8)
            or scales.shape != expected
            or self.columns % 32
            or (split_pairs and self.rows % 2)
        ):
            raise ValueError(f"Invalid packed projection {name}")
        self.register_buffer(
            "values", values.view(torch.uint8).to("cuda"), persistent=False
        )
        self.register_buffer(
            "scales", scales.view(torch.uint8).to("cuda"), persistent=False
        )
        outer = None
        if fp4:
            amax = reader.get_tensor(f"{name}_amax")
            denominator = reader.get_tensor(f"{name}_outer_scale_denominator")
            if amax.shape != (self.experts,) or denominator.shape != (1,):
                raise ValueError(f"Invalid NVFP4 expert scales for {name}")
            outer = (amax.float() / denominator.float()).to("cuda")
        self.register_buffer("outer", outer, persistent=False)

    def project(self, activations, offsets, boundaries, transpose):
        output_width = self.columns if transpose else self.rows
        chunk_size = min(self.experts, self.expert_chunk)
        weights = activations.new_empty((chunk_size, self.rows, self.columns))
        if chunk_size == self.experts:
            self.kernel(
                weights, self.values, self.scales, self.outer, self.split_pairs, offsets
            )
            rhs = weights if transpose else weights.transpose(-1, -2)
            return grouped_mm(activations, rhs, offs=offsets)
        output = activations.new_empty((activations.size(0), output_width))
        for first in range(0, self.experts, self.expert_chunk):
            end = min(first + self.expert_chunk, self.experts)
            begin_row, end_row = boundaries[first], boundaries[end]
            if begin_row == end_row:
                continue
            chunk = weights[: end - first]
            expert_offsets = offsets[first:end]
            self.kernel(
                chunk,
                self.values[first:end],
                self.scales[first:end],
                None if self.outer is None else self.outer[first:end],
                self.split_pairs,
                expert_offsets,
                begin_row,
            )
            rhs = chunk if transpose else chunk.transpose(-1, -2)
            result = grouped_mm(
                activations[begin_row:end_row],
                rhs,
                offs=expert_offsets - begin_row,
            )
            output[begin_row:end_row].copy_(result)
        return output


class FrozenPackedLinear(torch.autograd.Function):
    @staticmethod
    def forward(ctx, activations, offsets, boundaries, projection):
        ctx.save_for_backward(offsets)
        ctx.boundaries = boundaries
        ctx.projection = projection
        return projection.project(activations, offsets, boundaries, transpose=False)

    @staticmethod
    @torch.autograd.function.once_differentiable
    def backward(ctx, gradient):
        (offsets,) = ctx.saved_tensors
        return (
            ctx.projection.project(
                gradient.contiguous(), offsets, ctx.boundaries, transpose=True
            ),
            None,
            None,
            None,
        )


class SoftcappedSwiGLU(torch.autograd.Function):
    @staticmethod
    def forward(ctx, gate_up, kernel, gate_cap, up_cap):
        gate_up = gate_up.contiguous()
        ctx.save_for_backward(gate_up)
        ctx.kernel = kernel
        ctx.caps = (gate_cap, up_cap)
        return kernel.activation(gate_up, *ctx.caps)

    @staticmethod
    @torch.autograd.function.once_differentiable
    def backward(ctx, gradient):
        (gate_up,) = ctx.saved_tensors
        dx = ctx.kernel.activation(gate_up, *ctx.caps, gradient=gradient.contiguous())
        return dx, None, None, None


class FrozenDepthwise4(torch.autograd.Function):
    @staticmethod
    def forward(ctx, values, weight, kernel):
        ctx.save_for_backward(weight)
        ctx.kernel = kernel
        return kernel.causal_depthwise(values, weight, backward=False)

    @staticmethod
    @torch.autograd.function.once_differentiable
    def backward(ctx, gradient):
        (weight,) = ctx.saved_tensors
        dx = ctx.kernel.causal_depthwise(gradient.contiguous(), weight, backward=True)
        return dx, None, None


class PackedExperts(nn.Module):
    def __init__(self, reader, name, original, kernel, expert_chunk):
        super().__init__()
        self.gate_up = PackedProjection(
            reader, f"{name}.w13_weight", kernel, expert_chunk, split_pairs=True
        )
        self.down = PackedProjection(
            reader, f"{name}.w2_weight", kernel, expert_chunk, split_pairs=False
        )
        self.kernel = kernel
        self.gate_cap = original.act_fn.gate_softcap.softcap
        self.up_cap = original.act_fn.up_softcap.softcap
        self.num_experts = original.num_experts
        if (self.gate_up.experts, self.gate_up.rows, self.gate_up.columns) != (
            self.num_experts,
            2 * original.intermediate_dim,
            original.hidden_dim,
        ) or (self.down.experts, self.down.rows, self.down.columns) != (
            self.num_experts,
            original.hidden_dim,
            original.intermediate_dim,
        ):
            raise ValueError(f"Unexpected expert dimensions for {name}")

    def forward(self, hidden, indices, routing):
        tokens, top_k = indices.shape
        sorted_indices, order = indices.flatten().sort()
        counts = torch.histc(
            sorted_indices.int(), bins=self.num_experts, min=0, max=self.num_experts - 1
        )
        offsets = counts.cumsum(0, dtype=torch.int32)
        # The fixed Inkling router always produces in-range routes. Only the
        # chunked schedule needs host boundaries for variable-length views.
        boundaries = None
        if self.gate_up.expert_chunk < self.num_experts:
            boundaries = (0, *offsets.tolist())
            if boundaries[-1] != indices.numel():
                raise ValueError("Packed experts require in-range routes")
        selected = hidden[order // top_k]
        gate_up = FrozenPackedLinear.apply(selected, offsets, boundaries, self.gate_up)
        active = SoftcappedSwiGLU.apply(
            gate_up, self.kernel, self.gate_cap, self.up_cap
        )
        projected = FrozenPackedLinear.apply(active, offsets, boundaries, self.down)
        weighted = projected * routing.flatten()[order, None]
        inverse = torch.empty_like(order)
        inverse[order] = torch.arange(order.numel(), device=order.device)
        return weighted[inverse].reshape(tokens, top_k, -1).sum(dim=1).to(hidden.dtype)


def load_packed_inkling(
    model_class,
    checkpoint,
    kernel,
    expert_chunk,
    *,
    device=0,
    experts_cls=PackedExperts,
):
    from transformers.models.inkling2_loop.modeling_inkling2_loop import (
        Inkling2LoopSparseMoeBlock,
    )

    original = Inkling2LoopSparseMoeBlock.__init__

    def init_without_dense_weights(module, config):
        original(module, config)
        # The loader only materializes converted tensors with a destination.
        # Drop these meta placeholders before it expands any packed tensor.
        experts = module.experts
        placeholder = nn.Module()
        placeholder.act_fn = experts.act_fn
        placeholder.num_experts = experts.num_experts
        placeholder.intermediate_dim = experts.intermediate_dim
        placeholder.hidden_dim = experts.hidden_dim
        module.experts = placeholder

    with patch.object(
        Inkling2LoopSparseMoeBlock, "__init__", init_without_dense_weights
    ):
        model, info = model_class.from_pretrained(
            checkpoint,
            local_files_only=True,
            device_map={"": device},
            dtype=torch.bfloat16,
            attn_implementation="eager",
            experts_implementation="grouped_mm",
            output_loading_info=True,
        )
    if info["missing_keys"] or info["mismatched_keys"]:
        raise RuntimeError(f"Incomplete Inkling checkpoint load: {info}")
    shard = Path(checkpoint) / "model-00001-of-00001.safetensors"
    with safe_open(shard, framework="pt") as reader:
        for index, layer in enumerate(model.model.language_model.layers):
            name = f"model.llm.layers.{index}.mlp.experts"
            layer.mlp.experts = experts_cls(
                reader, name, layer.mlp.experts, kernel, expert_chunk
            )
    return model


def use_frozen_depthwise(kernel):
    from transformers.models.inkling2_loop import modeling_inkling2_loop

    original = modeling_inkling2_loop.causal_conv1d_fn

    def convolution(values, weight, bias=None, activation=None, **kwargs):
        if (
            values.is_cuda
            and values.dtype == weight.dtype == torch.float32
            and weight.size(-1) == 4
            and (not torch.is_grad_enabled() or not weight.requires_grad)
            and bias is None
            and activation is None
            and kwargs.get("seq_idx") is None
        ):
            output = FrozenDepthwise4.apply(
                values.transpose(1, 2).contiguous(), weight.contiguous(), kernel
            )
            return output.transpose(1, 2)
        return original(values, weight, bias, activation, **kwargs)

    modeling_inkling2_loop.causal_conv1d_fn = convolution
