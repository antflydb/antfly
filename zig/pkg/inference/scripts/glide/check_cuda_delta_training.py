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

"""Offline autograd oracle for the FP32 gated delta training kernels."""

import ctypes as C
from pathlib import Path

import torch
from torch.nn import functional as F


def check(code):
    if code:
        raise RuntimeError(f"CUDA driver error {code}")


def qualify(launch, n, kh, group, stripe):
    vh = kh * group
    channels = (2 * kh + vh) * 128

    def rand(*shape):
        return torch.randn(*shape, device="cuda") * 0.35

    x = rand(n, channels).requires_grad_()
    z = rand(n, vh, 128).requires_grad_()
    a = rand(n, vh).requires_grad_()
    b = rand(n, vh).requires_grad_()
    taps = rand(channels, 4)
    log_a, bias, w = rand(vh), rand(vh), rand(128)
    dy = rand(n, vh, 128)
    # Separate convolutions, normalization, recurrence and gating. No reuse
    # of the CUDA backward's residual or state reconstruction.
    y = F.silu(sum(F.pad(x, (0, 0, 3 - i, 0))[:n] * taps[:, i] for i in range(4)))
    q, k, v = y.view(n, -1, 128).split((kh, kh, vh), 1)
    q, k = [
        (t * torch.rsqrt(t.square().sum(-1, keepdim=True) + 1e-6)).repeat_interleave(
            group, 1
        )
        for t in (q, k)
    ]
    decay = torch.exp(-log_a.exp() * F.softplus(a + bias))
    state = torch.zeros((vh, 128, 128), device="cuda")
    outputs = []
    for t in range(n):
        state = state * decay[t, :, None, None]
        pred = (state * k[t, :, :, None]).sum(1)
        update = (v[t] - pred) * b[t, :, None].sigmoid()
        state = state + k[t, :, :, None] * update[:, None, :]
        outputs.append((state * q[t, :, :, None]).sum(1) / 128**0.5)
    ref = F.rms_norm(torch.stack(outputs), (128,), w, 1e-6) * F.silu(z)
    ref.backward(dy)

    qkv, dx, grad = (torch.empty_like(x) for _ in range(3))
    core, residual, norm, out, dz, dn, dc, dg = (torch.empty_like(z) for _ in range(8))
    gates = torch.empty(n, vh, 2, device="cuda")
    da, db = torch.empty_like(a), torch.empty_like(b)
    ds = torch.empty(n, stripe * group, 128, 128, device="cuda")
    count = n * vh * 128
    launch(
        "causal_depthwise4_l2_f32_vjp",
        n * (2 * kh + vh),
        128,
        x,
        taps,
        qkv,
        None,
        kh,
        vh,
    )
    launch(
        "delta_gates_f32",
        (n * vh + 255) // 256,
        256,
        a,
        b,
        log_a,
        bias,
        gates,
        vh,
        n * vh,
    )
    launch(
        "delta128_innovation_f32", vh * 128, 32, qkv, gates, core, residual, n, kh, vh
    )
    launch("row_norm_f32_vjp", n * vh, 256, core, w, None, None, norm, 128, 1e-6, 0.0)
    launch(
        "activation_product_f32_vjp",
        (count + 255) // 256,
        256,
        z,
        norm,
        None,
        out,
        None,
        count,
        0,
    )
    launch(
        "activation_product_f32_vjp",
        (count + 255) // 256,
        256,
        z,
        norm,
        dy,
        dz,
        dn,
        count,
        0,
    )
    launch("row_norm_f32_vjp", n * vh, 256, core, w, None, dn, dc, 128, 1e-6, 0.0)
    for start in range(0, kh, stripe):
        heads = min(stripe, kh - start)
        launch(
            "delta128_value_adjoint_f32",
            heads * group * 128,
            32,
            qkv,
            gates,
            dc,
            ds,
            grad,
            n,
            kh,
            vh,
            start * group,
        )
        launch(
            "delta128_key_adjoint_f32",
            heads * 128,
            128,
            qkv,
            gates,
            dc,
            residual,
            ds,
            grad,
            dg,
            n,
            kh,
            vh,
            start * group,
        )
    launch(
        "delta128_gate_adjoint_f32",
        n * vh,
        128,
        a,
        log_a,
        bias,
        gates,
        residual,
        dg,
        grad,
        da,
        db,
        kh,
        vh,
    )
    launch(
        "causal_depthwise4_l2_f32_vjp",
        n * (2 * kh + vh),
        128,
        x,
        taps,
        qkv,
        grad,
        kh,
        vh,
    )
    launch(
        "causal_depthwise4_f32_adjoint",
        (n * channels + 255) // 256,
        256,
        grad,
        taps,
        dx,
        channels,
        n * channels,
    )
    for name, result, expected in zip(
        ("y", "x", "z", "a", "b"),
        (out, dx, dz, da, db),
        (ref, x.grad, z.grad, a.grad, b.grad),
    ):
        torch.testing.assert_close(result, expected, atol=2e-5, rtol=2e-4)
        print(n, kh, group, name, (result - expected).abs().max().item())


def compare(name, actual, expected):
    torch.testing.assert_close(actual, expected, atol=2e-5, rtol=2e-4)
    print(name, (actual - expected).abs().max().item())


def qualify_rotary(launch, vision):
    n, heads, group, dim, rotary = (
        (17, 16, 1, 72, 72) if vision else (131, 4, 6, 256, 64)
    )
    theta = 10000.0 if vision else 10000000.0
    x = torch.randn(n, heads, dim, device="cuda", requires_grad=True)
    p = torch.randint(0, 64, (2 if vision else 3, n), device="cuda", dtype=torch.int)
    freq = torch.arange(rotary // 2, device="cuda")
    if vision:
        axes = freq // (rotary // 4)
        freq = freq % (rotary // 4)
        angles = p[axes].T * theta ** (-4.0 * freq / rotary)
    else:
        axes = freq % 3
        axes[(axes == 2) & (freq >= 30)] = 0
        angles = p[axes].T * theta ** (-2.0 * freq / rotary)
    left, right = x[..., :rotary].chunk(2, dim=-1)
    c, s = angles.cos()[:, None, :], angles.sin()[:, None, :]
    ref = torch.cat([left * c - right * s, right * c + left * s, x[..., rotary:]], -1)
    ref = ref.transpose(0, 1).repeat_interleave(group, 0)
    seed = torch.randn_like(ref).contiguous()
    ref.backward(seed)
    y = torch.empty_like(seed)
    dx = torch.empty_like(x)
    for src, dst, inverse in [(x, y, 0), (seed, dx, 1)]:
        launch(
            "rotary_grouped_heads_f32",
            (x.numel() + 255) // 256,
            256,
            src,
            dst,
            p,
            n,
            heads,
            group,
            dim,
            rotary,
            theta,
            -1 if vision else 11,
            10,
            inverse,
        )
    compare("rotary", y, ref)
    compare("rotary adjoint", dx, x.grad)


def qualify_pointwise(launch):
    x = torch.randn(13, 1152, device="cuda", requires_grad=True)
    seed = torch.randn_like(x)
    w, b = torch.randn_like(x[0]), torch.randn_like(x[0])
    ref = F.layer_norm(x, (1152,), w, b, 1e-6)
    dx = torch.empty_like(x)
    y = torch.empty_like(x)
    launch("row_norm_f32_vjp", 13, 256, x, w, b, None, y, 1152, 1e-6, 0.0)
    launch("row_norm_f32_vjp", 13, 256, x, w, b, seed, dx, 1152, 1e-6, 0.0)
    compare("layer norm", y, ref)
    compare("layer norm adjoint", dx, torch.autograd.grad(ref, x, seed)[0])
    for op, kind in [(2, "tanh"), (3, "none")]:
        ref = F.gelu(x, approximate=kind)
        for grad, dst in [(None, y), (seed, dx)]:
            launch(
                "activation_product_f32_vjp",
                (x.numel() + 255) // 256,
                256,
                x,
                None,
                grad,
                dst,
                None,
                x.numel(),
                op,
            )
        compare("GELU", y, ref)
        compare("GELU adjoint", dx, torch.autograd.grad(ref, x, seed)[0])
    ref = F.softmax(x * 0.125, dim=1)
    y.copy_(x.detach())
    dx.copy_(seed)
    launch("softmax_rows_scaled_f32_vjp", 13, 256, y, None, 1152, 0.125)
    launch("softmax_rows_scaled_f32_vjp", 13, 256, dx, y, 1152, 0.125)
    compare("softmax", y, ref)
    compare("softmax adjoint", dx, torch.autograd.grad(ref, x, seed)[0])


def main():
    torch.manual_seed(2881)
    torch.cuda.init()
    torch.empty(1, device="cuda")
    driver = C.CDLL("libcuda.so.1")
    module = C.c_void_p()
    path = (
        Path(__file__).resolve().parents[2]
        / "src/ops/cuda/bidirectional_delta_training.ptx"
    )
    check(driver.cuModuleLoadData(C.byref(module), path.read_bytes()))

    def launch(name, grid, threads, *values):
        function = C.c_void_p()
        check(driver.cuModuleGetFunction(C.byref(function), module, name.encode()))
        args = [
            C.c_void_p(v.data_ptr())
            if isinstance(v, torch.Tensor)
            else C.c_void_p()
            if v is None
            else C.c_float(v)
            if isinstance(v, float)
            else C.c_int(v)
            for v in values
        ]
        params = (C.c_void_p * len(args))(*(C.addressof(v) for v in args))
        stream = C.c_void_p(torch.cuda.current_stream().cuda_stream)
        check(
            driver.cuLaunchKernel(
                function, grid, 1, 1, threads, 1, 1, 0, stream, params, None
            )
        )

    try:
        for dims in [(1, 1, 1, 1), (7, 3, 3, 2), (131, 16, 3, 5)]:
            qualify(launch, *dims)
        qualify_rotary(launch, True)
        qualify_rotary(launch, False)
        qualify_pointwise(launch)
    finally:
        check(driver.cuModuleUnload(module))


if __name__ == "__main__":
    main()
