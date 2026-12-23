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

"""Check CUDA training against autograd with efficient and Flash BF16 SDPA."""

import ctypes as C
import math
import re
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
    b = rand(n, vh)
    if group == 1 and n == 71:
        # Zero beta on both sides of a tile boundary. Reconstructing the
        # prediction error by dividing the update by beta would fail here.
        b[13:15] = -1000
    b.requires_grad_()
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
        0,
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
        0,
    )
    launch(
        "delta128_innovation_f32", vh * 128, 32, qkv, gates, core, residual, n, kh, vh
    )
    launch(
        "row_norm_f32_vjp", n * vh, 256, core, w, None, None, norm, 128, 1e-6, 0.0, 0, 0
    )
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
        0,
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
        0,
        0,
    )
    launch("row_norm_f32_vjp", n * vh, 256, core, w, None, dn, dc, 128, 1e-6, 0.0, 0, 0)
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
    if group == 1 and n >= 64:
        check_delta_replay(launch, qkv, gates, dc, residual, grad, dg, stripe)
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
        0,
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
        0,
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


def check_delta_replay(launch, qkv, gates, dc, residual, grad, dg, stripe):
    # At this point the tokenwise kernels have produced all the inputs to
    # the gate and depthwise adjoints, before either can overwrite grad.
    n, heads, _ = gates.shape
    width, tile, guard = 128, 14, 64
    edges = (n - 1) // tile
    size = stripe * (2 * edges * width + n) * width
    storage = qkv.new_full((size + 2 * guard,), float("nan"))
    expected = (residual, grad, dg)
    error, replay_grad, replay_dg = [
        torch.full_like(x, float("nan")) for x in expected
    ]
    for start in range(0, heads, stripe):
        count = min(heads - start, stripe)
        # The host allocates one stripe. A partial final stripe keeps the
        # same update offset and must leave its unused slots untouched.
        boundary_end = guard + count * 2 * edges * width * width
        split = guard + stripe * 2 * edges * width * width
        end = split + count * n * width
        storage.fill_(float("nan"))
        boundary = storage[guard:boundary_end]
        updates = storage[split:end]
        launch(
            "antfly_delta_f32_d128_t14_c8_boundaries_update4",
            count * (width // 8) * 2,
            32,
            qkv,
            gates,
            dc,
            error,
            replay_grad,
            boundary,
            updates,
            n,
            heads,
            start,
        )
        assert torch.isfinite(boundary).all()
        # One vector per replay lane, four columns eight values apart.
        region = slice(start, start + count)
        delta = residual.view(n, heads, width)[:, region] * gates[:, region, 1:]
        packed = delta.reshape(n, count, 4, 4, 8).permute(1, 0, 2, 4, 3)
        assert torch.equal(updates.view(torch.int32), packed.flatten().view(torch.int32))
        launch(
            "antfly_delta_f32_d128_t14_update4_warp_replay",
            count * width * (edges + 1),
            32,
            qkv,
            gates,
            dc,
            updates,
            boundary,
            replay_grad,
            replay_dg,
            n,
            heads,
            start,
        )
        assert storage[boundary_end:split].isnan().all()
        assert storage[:guard].isnan().all() and storage[end:].isnan().all()
    for result, original in zip((error, replay_grad, replay_dg), expected, strict=True):
        assert torch.isfinite(result).all()
        torch.testing.assert_close(
            result.view(torch.int32), original.view(torch.int32), rtol=0, atol=0
        )
    print("delta replay bitwise match", n, heads, stripe)


def qualify_tensor_delta(launch, n, kh, group, *, repeated=None):
    """Exercise the packed producer and consumers, including inactive rows."""
    vh = kh * group
    width = (2 * kh + vh) * 128
    chunks = (n + 63) // 64
    tiles = chunks * vh
    prefix = "antfly_delta_bf16_d128_t64_m16_"

    def rand(*shape):
        return 0.35 * torch.randn(*shape, device="cuda")

    def packed(*shape):
        # Poison the suffix so missing stores cannot silently pass.
        return torch.full(shape, torch.nan, dtype=torch.bfloat16, device="cuda")

    x = rand(n, width).bfloat16().requires_grad_()
    z = rand(n, vh, 128).bfloat16().requires_grad_()
    a = rand(n, vh).requires_grad_()
    b = rand(n, vh)
    b[63:65, 0] = -1000
    b.requires_grad_()
    taps = rand(width, 4)
    log_a, bias, w = rand(vh), rand(vh), rand(128)
    dy = rand(n, vh, 128).bfloat16()

    if repeated is not None:
        # Nearly parallel keys with slow decay exercise cancellation in
        # both the triangular solve and the log-decay derivative.
        with torch.no_grad():
            keys = x[repeated, 128:256]
            keys.copy_(keys[:1].clone().expand_as(keys))
            log_a.zero_()
            bias.zero_()
            a.fill_(-4)
            b.fill_(2)

    conv = sum(F.pad(x.float(), (0, 0, 3 - i, 0))[:n] * taps[:, i] for i in range(4))
    y = F.silu(conv.bfloat16().float()).bfloat16()
    q, k, v = y.view(n, -1, 128).split((kh, kh, vh), 1)
    q, k = [
        (p.float() * torch.rsqrt(p.float().square().sum(-1, keepdim=True) + 1e-6))
        .repeat_interleave(group, 1)
        for p in (q, k)
    ]
    decay = torch.exp(-log_a.exp() * F.softplus(a + bias))
    beta = b.sigmoid().bfloat16()
    state = torch.zeros((vh, 128, 128), device="cuda")
    outputs = []
    for t in range(n):
        state = state * decay[t, :, None, None]
        pred = (state * k[t, :, :, None]).sum(1)
        update = (v[t].float() - pred) * beta[t, :, None].float()
        state = state + k[t, :, :, None] * update[:, None, :]
        outputs.append((state * (q[t, :, :, None] / math.sqrt(128))).sum(1))
    core = torch.stack(outputs).bfloat16().float()
    norm = (core * torch.rsqrt(core.square().mean(-1, keepdim=True) + 1e-6)).bfloat16()
    result = ((norm * w).bfloat16() * F.silu(z.float())).bfloat16()
    ref = [result, *torch.autograd.grad(result, (x, z, a, b), dy)]

    qkv = packed(tiles, 3, 64, 128)
    gates = torch.empty(n, vh, 2, device="cuda")
    g = torch.empty(tiles, 64, device="cuda")
    tape = packed(tiles, 64 * 128 + 2)
    u, out, seed, dv = [packed(tiles, 64, 128) for _ in range(4)]
    state, dh = [packed(tiles, 128, 128) for _ in range(2)]
    y, dz = packed(n, vh, 128), packed(n, vh, 128)
    pairs = packed(tiles, 2, 64, 64)
    grad = packed(tiles, 2, 64, 128)
    partial = torch.empty(tiles, 65, 8, 2, device="cuda")
    da, db = torch.empty_like(a), torch.empty_like(b)
    local, dx = packed(n, width), packed(n, width)
    launch(prefix + "depthwise_l2_vjp", tiles * 64 * (2 * kh + vh) // vh, 32,
           x, taps, qkv, None, None, kh, vh, n)
    launch("antfly_delta_f32_d128_t64_prefix", tiles, 32, a, b, log_a, bias, gates, g, n, vh)
    launch(prefix + "triangular", tiles, 128, qkv, g, gates, tape, n, vh)
    launch(prefix + "state", vh * 8, 32, qkv, g, tape, u, state, out, chunks, vh, gates, n)
    launch(prefix + "silu_rms_vjp", tiles * 64, 32, out, w, z, None, y, None, n, vh, 1e-6)
    launch(prefix + "silu_rms_vjp", tiles * 64, 32, out, w, z, dy, seed, dz, n, vh, 1e-6)
    launch(prefix + "state_vjp", vh * 8, 32, qkv, g, tape, seed, dv, dh, chunks, vh, gates, n, out, partial)
    launch(prefix + "pairs_vjp", tiles * 4, 128, seed, u, dv, g, pairs)
    launch(prefix + "qk_vjp", tiles * 4, 256, qkv, g, seed, u, dv, state, dh,
           pairs, grad, partial, chunks, vh, tape)
    launch(prefix + "gates_vjp", tiles, 64, partial, gates, da, db, a, log_a, bias, n, vh)
    launch(prefix + "depthwise_l2_vjp", n * (2 * kh + vh), 32, x, taps, local, grad, dv, kh, vh, n)
    launch(prefix + "depthwise_input_vjp", (n * width + 255) // 256, 256,
           local, taps, dx, width, n * width)
    assert torch.isfinite(qkv).all() and torch.isfinite(seed).all()
    flags = tape.flatten()[tiles * 64 * 128:].view(torch.int32).view(chunks, vh)
    if repeated is None:
        assert not torch.count_nonzero(db[63:65, 0])
        assert not flags.any()
    else:
        # Exercise mixed schedules and the padded tail in one scan.
        for i, block in enumerate(flags):
            # A three-row tail has too few pairs to trigger the guard.
            start = i * 64
            guarded = repeated.start <= start and start + 16 <= repeated.stop
            assert block.eq(int(guarded)).all(), (n, repeated, i, block)
    errors = {}
    for key, actual, expected in zip(("output", "x", "z", "a", "b"), (y, dx, dz, da, db), ref, strict=True):
        rel = (actual.float() - expected.detach().float()).norm() / expected.detach().float().norm()
        assert rel < 0.025, (n, kh, group, key, float(rel))
        errors[key] = round(float(rel), 7)
    print("tensor delta", n, kh, group, repeated, errors)


def qualify_chunk_scan(launch, n):
    # Compare every output with a tokenwise recurrence. Use slow decay to
    # carry state across both boundaries and include beta=0 at a boundary.
    kh, vh, dim = 2, 6, 128
    tile = 64
    chunks = (n + tile - 1) // tile
    qkv = torch.randn(n, 2 * kh + vh, dim, device="cuda")
    q, k, v = qkv.split((kh, kh, vh), 1)
    q.copy_(F.normalize(q, dim=-1) / dim**0.5)
    k.copy_(F.normalize(k, dim=-1))
    a, b = torch.randn(2, n, vh, device="cuda").bfloat16()
    b[min(n - 1, 64)] = -100
    log_a = torch.full((vh,), -4.0, device="cuda")
    bias = torch.zeros_like(log_a)
    decay = (-log_a.exp() * F.softplus(a.float() + bias)).exp()
    beta = b.sigmoid().float()
    state = torch.zeros(vh, dim, dim, device="cuda")
    expected = []
    for t in range(n):
        qt, kt = (x[t].repeat_interleave(vh // kh, 0) for x in (q, k))
        state *= decay[t, :, None, None]
        update = (v[t] - (state * kt[:, :, None]).sum(1)) * beta[t, :, None]
        state += kt[:, :, None] * update[:, None, :]
        expected.append((state * qt[:, :, None]).sum(1))

    def empty(*shape):
        return torch.empty(*shape, device="cuda")

    gates, prefix = empty(n, vh, 2), empty(chunks, vh, tile)
    launch(
        "antfly_delta_f32_d128_t64_prefix",
        vh * chunks,
        32,
        a.float(),
        b.float(),
        log_a,
        bias,
        gates,
        prefix,
        n,
        vh,
    )
    out = torch.full((chunks * tile, vh, dim), -1.0, device="cuda")
    state.fill_(float("nan"))
    storage = torch.full((6, vh), -1, device="cuda", dtype=torch.int64)
    tables = storage[1:-1]
    query, key, kb, vb = empty(4, vh, tile, dim)
    system = empty(vh, tile, tile)
    for j in range(chunks):
        start = j * tile
        launch(
            "antfly_delta_f32_d128_t64_pack_pair",
            vh * tile,
            dim,
            qkv,
            gates,
            query,
            key,
            kb,
            vb,
            state,
            system,
            tables,
            start,
            n,
            kh,
            vh,
        )
        assert tables.tolist() == [
            [mat.data_ptr() for mat in batch] for batch in (system, system, kb, vb)
        ]
        torch.bmm(kb, key.mT, out=system)
        att = query @ key.mT
        launch(
            "antfly_delta_f32_d128_t64_decay",
            vh * tile,
            dim,
            prefix[j],
            query,
            key,
            kb,
            system,
            att,
        )
        for rhs in ((kb, vb) if j else (vb,)):
            rhs.copy_(
                torch.linalg.solve_triangular(
                    system, rhs, upper=False, unitriangular=True
                )
            )
        if j:
            launch("antfly_delta_f32_d128_t64_innovation", vh * tile, dim, vb, kb @ state)
        last = j == chunks - 1
        if last:
            saved = state.clone()
        launch(
            "antfly_delta_f32_d128_t64_update",
            vh * tile,
            dim,
            query @ state if j else torch.full_like(query, float("nan")),
            att @ vb,
            prefix[j],
            torch.full_like(state, float("nan")) if last else key.mT @ vb,
            state,
            out,
            start,
            n,
            vh,
        )
    assert (out[n:] == -1).all()
    assert torch.equal(state, saved)
    assert (storage[[0, -1]] == -1).all()
    compare("chunk scan", out[:n], torch.stack(expected))


def qualify_chunk_prefix(launch):
    # Exercise both scan orders, a full chunk, and a one-token tail. Keep
    # padding in the log prefix but guard the unpadded gate array.
    heads = 16
    for n in (64, 65, 129):
        chunks = (n + 63) // 64
        x = torch.arange(n * heads, device="cuda").view(n, heads)
        a = ((x % 179 - 89) / 8).bfloat16().float()
        b = ((x % 59 - 29) / 4).bfloat16()
        log_a = torch.arange(heads, device="cuda").float() / 8 - 2
        bias = log_a + 0.5
        g = -log_a.exp() * F.softplus(a + bias)
        expected = (
            F.pad(g, (0, 0, 0, chunks * 64 - n))
            .T.contiguous()
            .view(heads, chunks, 64)
            .cumsum(-1)
            .transpose(0, 1)
        )
        prefix = torch.empty_like(expected, memory_format=torch.contiguous_format)
        gates = torch.full((chunks * 64 + 1, heads, 2), -1.0, device="cuda")
        launch(
            "antfly_delta_f32_d128_t64_prefix",
            heads * chunks,
            32,
            a,
            b.float(),
            log_a,
            bias,
            gates,
            prefix,
            n,
            heads,
        )
        torch.testing.assert_close(prefix, expected, atol=0, rtol=0)
        torch.testing.assert_close(gates[:n, :, 0], g.exp(), atol=0, rtol=0)
        torch.testing.assert_close(gates[:n, :, 1], b.sigmoid().float(), atol=0, rtol=0)
        assert (gates[n:] == -1).all()
        print("chunk prefix", n, heads)


def qualify_vector_norm(launch):
    # Use BF16 inputs with sparse outliers to expose reduction order. Reuse
    # one FP32 cast so autograd combines both RMS paths before publication.
    for width, gated in ((128, True), (256, False), (2560, False), (5120, False)):
        rows = 192
        idx = torch.arange(width * rows, device="cuda").view(rows, width)
        x = ((idx * 17 % 251 - 125) / 64).bfloat16()
        x[:, ::97] *= 512
        x.requires_grad_()
        w = ((idx[0] * 3 % 43 + 8) / 32).bfloat16()
        dy = ((idx * 11 % 379 - 189) / 64).bfloat16()
        xf = x.float()
        normalized = xf * torch.rsqrt(xf.square().mean(-1, keepdim=True) + 1e-6)
        z = torch.randn_like(x, requires_grad=True) if gated else None
        if gated:
            out = (normalized.bfloat16() * w * F.silu(z.float())).bfloat16()
            dx, dz = torch.autograd.grad(out, (x, z), dy)
        else:
            out = (normalized * (1 + w.float())).bfloat16()
            (dx,) = torch.autograd.grad(out, (x,), dy)
        for backward in (False, True):
            dst = torch.empty_like(xf)
            gate_grad = torch.empty_like(dst) if gated and backward else None
            launch(
                "antfly_rms_bf16_vec4_warp_vjp",
                rows,
                32,
                xf,
                w.float(),
                dy.float() if backward else None,
                dst,
                width,
                1e-6,
                float(not gated),
                z.float() if gated else None,
                gate_grad,
            )
            torch.testing.assert_close(
                dst, (dx if backward else out).float(), rtol=0, atol=0
            )
            if gate_grad is not None:
                torch.testing.assert_close(gate_grad, dz.float(), rtol=0, atol=0)
        print("BF16 vector RMS", width, "gated", gated, "exact")

    # Exercise shared forward keys and both grouped backward layouts.
    for n, kh, vh, copies in (
        (1, 1, 1, 1),
        (131, 2, 6, 1),
        (65, 2, 4, 2),
        (131, 2, 6, 3),
    ):
        width = (2 * kh + vh) * 128
        x = torch.randn(n, width, device="cuda", dtype=torch.bfloat16)
        taps = torch.randn(width, 4, device="cuda", dtype=torch.bfloat16)
        conv = F.conv1d(x.T[None], taps[:, None], padding=3, groups=width)
        conv = conv[0, :, :n].T.contiguous().requires_grad_()
        act = F.silu(conv).view(n, -1, 128)
        q, k, v = act.split((kh, kh, vh), dim=1)
        q, k = [h.repeat_interleave(copies, 1).float() for h in (q, k)]
        q, k = [
            h * torch.rsqrt(h.square().sum(-1, keepdim=True) + 1e-6) for h in (q, k)
        ]
        expected = torch.cat((q * 128**-0.5, k, v.float()), dim=1)
        seed = torch.randn_like(expected)
        (ref,) = torch.autograd.grad(expected, (conv,), seed)
        actual, grad = torch.empty_like(expected), torch.empty_like(ref.float())
        for dst, g in ((actual, None), (grad, seed)):
            launch(
                "antfly_causal_depthwise4_l2_d128_bf16_vec4_warp_vjp",
                n * (2 * kh + vh),
                32,
                x.float(),
                taps.float(),
                dst,
                g,
                kh,
                vh,
                copies,
            )
        torch.testing.assert_close(actual, expected, atol=0, rtol=0)
        torch.testing.assert_close(grad, ref.float(), atol=0, rtol=0)
        print("BF16 vector depthwise L2", n, kh, vh, copies, "exact")


def online_vjp(launch, q, k, v, output, lse, seed):
    """Replay the graph contractions around the generated score VJP."""
    _, heads, n, dim = q.shape

    def dot(left, right):
        padding = -dim % 16
        if padding:
            left = F.pad(left, (0, padding))
            right = F.pad(right, (0, padding))
        return torch.bmm(left, right.mT, out_dtype=torch.float32)

    scores = dot(q[0], k[0])
    dp = dot(seed[0], v[0])
    storage = torch.full((2, scores.numel() + 32), 71, device=q.device, dtype=q.dtype)
    prob, ds = storage[:, 16:-16].view(2, heads, n, n)
    flash = dim in (64, 72)
    extra = (dim, math.log2(math.e) / math.sqrt(dim)) if flash else ()
    launch(
        "antfly_sdpa_hsd_bf16_flash_score_vjp"
        if flash
        else "antfly_sdpa_hsd_bf16_d256_score_vjp",
        heads * n,
        128 if flash else dim,
        prob,
        ds,
        scores,
        dp,
        output,
        seed,
        lse,
        n,
        *extra,
    )
    if not (storage[:, :16].eq(71).all() and storage[:, -16:].eq(71).all()):
        raise AssertionError("Attention score VJP guard changed")
    if flash:
        # Match the F32 GEMM alpha before the BF16 output conversion.
        def scaled(x, y):
            z = torch.bmm(x, y, out_dtype=torch.float32)
            return (z * (1 / math.sqrt(dim))).bfloat16()[None]

        dv = prob * seed if n == 1 else prob.mT @ seed
        return scaled(ds, k[0]), scaled(ds.mT, q[0]), dv
    if n == 1:  # Avoid a Triton JIT dependency for a scalar product.
        return ds * k, ds * q, prob * seed
    return ds @ k, ds.mT @ q, prob.mT @ seed


def qualify_bf16_encoder(launch):
    from torch.nn.attention import SDPBackend, sdpa_kernel

    for dim, keys in ((64, 128), (72, 64)):
        width = dim * 16
        x = torch.randn(1024, width, device="cuda").bfloat16()
        w, b = torch.randn(2, width, device="cuda").bfloat16()
        expected = F.layer_norm(x, (width,), w, b, 1e-6)
        actual = torch.empty_like(x, dtype=torch.float32)
        launch(
            "antfly_affine_layer_norm_bf16_vec4_block128", len(x), 128,
            actual, x.float(), w.float(), b.float(), width, 1e-6,
        )
        torch.testing.assert_close(actual, expected.float(), atol=0, rtol=0)

        heads, n = 16, 320
        pos = torch.arange(n, device="cuda", dtype=torch.int32)
        positions = torch.stack((pos // 16, pos % 16))
        inv = (10000.0 ** (torch.arange(dim // 4).float() / (dim // 4))).reciprocal()
        angle = (positions.T.float()[:, :, None] * inv.cuda()).reshape(n, 1, -1)
        x = x[:n].view(n, heads, dim).float().requires_grad_()
        left, right = x.chunk(2, -1)
        cos, sin = angle.cos(), angle.sin()
        rotated = torch.cat((left * cos - right * sin, right * cos + left * sin), -1)
        expected = rotated.transpose(0, 1).bfloat16()
        seed = torch.randn_like(expected).contiguous()
        (ref,) = torch.autograd.grad(expected, x, seed)
        for inverse, src, want in ((0, x, expected), (1, seed, ref.bfloat16())):
            actual = torch.empty(want.shape, device="cuda")
            launch(
                "antfly_rotary_grouped_heads_bf16", (src.numel() + 255) // 256, 256,
                src.float(), actual, positions, n, heads, 1, dim, dim, 10000.0, -1, 0, inverse,
            )
            torch.testing.assert_close(actual, want.float(), atol=0, rtol=0)

        # Cover partial MMA fragments, split-KV boundaries and multiple
        # online rescales. Check the compact saved tape through autograd.
        with sdpa_kernel(SDPBackend.FLASH_ATTENTION):
            for n in (1, 17, 64, 65, 128, 129, 160, 192, 193, 320, 384):
                q, k, v = torch.randn(
                    3, 1, heads, n, dim, dtype=torch.bfloat16, device="cuda"
                )
                for operand in (q, k, v):
                    operand.requires_grad_()
                expected = F.scaled_dot_product_attention(q, k, v)
                split = (
                    dim == 72
                    and 128 < n <= 192
                    and torch.cuda.get_device_capability() == (12, 1)
                )
                suffix = "128_split2" if split else str(keys)
                normalizers = torch.full((heads * n + 32,), 71.0, device=q.device)
                lse = normalizers[16:-16]
                storage = torch.full((q.numel() + 32,), 71.0, device=q.device, dtype=q.dtype)
                actual = storage[16:-16].view_as(q)
                launch(
                    f"antfly_sdpa_hsd_bf16_d{dim}_m64n{suffix}", 1, 128,
                    actual, q, k, v, n, lse, grid_y=(n + 63) // 64, grid_z=heads,
                )
                torch.testing.assert_close(actual, expected, atol=0, rtol=0)
                if not (storage[:16].eq(71).all() and storage[-16:].eq(71).all()):
                    raise AssertionError("Flash attention output guard changed")
                if not (
                    normalizers[:16].eq(71).all() and normalizers[-16:].eq(71).all()
                ):
                    raise AssertionError("Flash attention LSE guard changed")
                seed = torch.randn_like(expected).contiguous()
                reference = torch.autograd.grad(expected, (q, k, v), seed)
                with torch.no_grad():
                    grads = online_vjp(launch, q, k, v, actual, lse, seed)
                errors = []
                for grad, ref in zip(grads, reference, strict=True):
                    error = (
                        grad.float() - ref.float()
                    ).norm() / ref.float().norm().clamp_min(1)
                    if not error <= 0.0005:
                        raise AssertionError(f"Flash VJP error {error} at D{dim} N{n}")
                    errors.append(float(error))
                print("BF16 Flash VJP", dim, n, errors)
        print(f"BF16 encoder D{dim} normalization, rotary and attention passed")


def qualify_online_attention(launch):
    # Retain the explicit mask. Omitting it selects a different probability
    # schedule even when every key is valid.
    from torch.nn.attention import SDPBackend, sdpa_kernel

    with sdpa_kernel(SDPBackend.EFFICIENT_ATTENTION):
        for heads, n in ((1, 1), (4, 17), (16, 128), (24, 129), (4, 574)):
            q, k, v = torch.randn(
                3, 1, heads, n, 256, dtype=torch.bfloat16, device="cuda"
            )
            mask = torch.ones((1, 1, 1, n), device=q.device, dtype=torch.bool)
            for operand in (q, k, v):
                operand.requires_grad_()
            expected = F.scaled_dot_product_attention(q, k, v, attn_mask=mask)
            normalizers = torch.full((heads * n + 32,), 71.0, device=q.device)
            lse = normalizers[16:-16]
            storage = torch.full(
                (q.numel() + 32,), 71.0, device=q.device, dtype=q.dtype
            )
            actual = storage[16:-16].view_as(q)
            launch(
                "antfly_sdpa_hsd_bf16_d256_m16n128",
                1,
                128,
                actual,
                q,
                k,
                v,
                n,
                lse,
                grid_y=(n + 15) // 16,
                grid_z=heads,
                shared=20864,
            )
            torch.testing.assert_close(actual, expected, atol=0, rtol=0)
            if not (storage[:16].eq(71).all() and storage[-16:].eq(71).all()):
                raise AssertionError("Attention output guard changed")
            if not (normalizers[:16].eq(71).all() and normalizers[-16:].eq(71).all()):
                raise AssertionError("Attention normalizer guard changed")
            seed = torch.randn_like(actual)
            reference = torch.autograd.grad(expected, (q, k, v), seed)
            with torch.no_grad():
                grads = online_vjp(launch, q, k, v, actual, lse, seed)
            errors = []
            for grad, ref in zip(grads, reference, strict=True):
                # A single key gives a nearly zero score gradient.
                error = (
                    grad.float() - ref.float()
                ).norm() / ref.float().norm().clamp_min(1)
                if not error <= 0.0005:
                    raise AssertionError(f"Attention VJP error {error} at {heads}x{n}")
                errors.append(float(error))
            print(
                "BF16 efficient attention",
                heads,
                n,
                "exact, Q/K/V gradient errors",
                errors,
            )


def qualify_mixer_order():
    # Mirror the independent projections in the publisher's forward order.
    # The Zig mixerInputGrad test checks native accumulation. Keep the Torch
    # side here so a change in autograd scheduling is visible on upgrades.
    for widths in ((128, 16, 16), (160, 96, 3, 3)):
        x = torch.randn(17, 64, device="cuda", dtype=torch.bfloat16, requires_grad=True)
        weights = [torch.randn(d, 64, device=x.device, dtype=x.dtype) for d in widths]
        outputs = [F.linear(x, w) for w in weights]
        seeds = [torch.randn_like(y) for y in outputs]
        (expected,) = torch.autograd.grad(outputs, x, seeds)
        parts = [g @ w for g, w in zip(seeds, weights, strict=True)]
        torch.testing.assert_close(sum(reversed(parts)), expected, atol=0, rtol=0)
        if torch.equal(sum(parts), expected):
            raise AssertionError(
                "Fixture failed to distinguish BF16 accumulation orders"
            )
        print("BF16 mixer branches", len(parts), "reverse order matches autograd")


def qualify_bf16_rotary(launch):
    # A negative power instead of the reciprocal changes the published
    # cosine at position 64 and sine at 299 for this frequency grid.
    n, heads, group, dim, rotary = 301, 2, 4, 256, 64
    theta = 10_000_000.0
    f = torch.arange(rotary // 2, dtype=torch.float32)
    inv = (theta ** (2 * f / rotary)).reciprocal().cuda()
    pos = torch.arange(n, device="cuda", dtype=torch.int32)
    positions = torch.stack((pos, pos % 17, pos % 23))
    axes = (f.long() % 3).cuda()
    angle = positions[axes].T.float() * inv
    cos, sin = [fn(angle).bfloat16()[:, None] for fn in (torch.cos, torch.sin)]
    x = torch.randn(n, heads, dim, device="cuda", dtype=torch.bfloat16)
    x[:, 0, : rotary // 2] = 1
    x[:, 0, rotary // 2 : rotary] = 0
    x.requires_grad_()
    a, b = x[..., :rotary].chunk(2, -1)
    rotated = torch.cat((a * cos - b * sin, b * cos + a * sin, x[..., rotary:]), -1)
    expected = rotated.transpose(0, 1).repeat_interleave(group, 0)
    seed = torch.randn_like(expected).contiguous()
    (ref,) = torch.autograd.grad(expected, x, seed)
    for inverse, src, want in ((0, x, expected), (1, seed, ref)):
        actual = torch.empty(want.shape, device="cuda")
        launch(
            "antfly_rotary_grouped_heads_bf16",
            x.numel() // 256,
            256,
            src.float(),
            actual,
            positions,
            n,
            heads,
            group,
            dim,
            rotary,
            theta,
            11,
            10,
            inverse,
        )
        torch.testing.assert_close(actual, want.float(), atol=0, rtol=0)
    print("BF16 grouped rotary and adjoint exact")


def qualify_rotary(launch, vision, dim, group):
    n, heads, rotary = (17, 16, dim) if vision else (131, 4, 64)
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
            0,
        )
    compare("rotary", y, ref)
    compare("rotary adjoint", dx, x.grad)


def qualify_compact_mlp(launch):
    # Exercise a partial block of pairs and a full projection row. The old
    # kernels expose BF16 values in F32 storage on both sides of the VJP.
    for n in (2, 514, 9216):
        x, up, seed = [
            torch.randn(n, device="cuda", dtype=torch.bfloat16) for _ in range(3)
        ]
        x.requires_grad_()
        up.requires_grad_()
        reference = F.silu(x) * up
        dx, du = torch.autograd.grad(reference, (x, up), seed)
        guard = 2
        for backward in (False, True):
            g = seed if backward else None
            out, other = [
                torch.full((n + guard,), torch.nan, device="cuda", dtype=x.dtype)
                for _ in range(2)
            ]
            launch(
                "antfly_silu_product_bf16_pair_vjp",
                (n // 2 + 255) // 256, 256, x, up, g, out,
                other if backward else None, n // 2,
            )
            old, old_other = torch.empty_like(x.float()), torch.empty_like(up.float())
            launch(
                "activation_product_f32_vjp", (n + 255) // 256, 256,
                x.float(), up.float(), seed.float() if backward else None,
                old, old_other if backward else None, n, 0, 1, 0,
            )
            results = [(out, old, dx if backward else reference)]
            if backward:
                results.append((other, old_other, du))
            for actual, previous, expected in results:
                assert actual[n:].isnan().all()
                torch.testing.assert_close(
                    actual[:n].view(torch.int16), previous.bfloat16().view(torch.int16),
                    rtol=0, atol=0,
                )
                torch.testing.assert_close(actual[:n], expected)
        left, right = [torch.randn(n + 1, device="cuda") for _ in range(2)]
        summed = torch.full_like(left, torch.nan)
        launch(
            "antfly_add_round_bf16_f32", (n + 256) // 256, 256,
            left, right, summed, n + 1,
        )
        torch.testing.assert_close(summed, (left + right).bfloat16().float(), rtol=0, atol=0)
        print("compact MLP bitwise match", n)


def qualify_pointwise(launch):
    x = torch.randn(13, 1152, device="cuda", requires_grad=True)
    seed = torch.randn_like(x)
    w, b = torch.randn_like(x[0]), torch.randn_like(x[0])
    ref = F.layer_norm(x, (1152,), w, b, 1e-6)
    dx = torch.empty_like(x)
    y = torch.empty_like(x)
    launch("row_norm_f32_vjp", 13, 256, x, w, b, None, y, 1152, 1e-6, 0.0, 0, 0)
    launch("row_norm_f32_vjp", 13, 256, x, w, b, seed, dx, 1152, 1e-6, 0.0, 0, 0)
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
                0,
                0,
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
    ptx = path.read_text()
    # cuLaunchKernel gets a pointer array without a length. Reject a stale
    # host signature before the driver can read past the argument list.
    signatures = {
        name: re.findall(r"\.param\s+\.(\w+)", params)
        for name, params in re.findall(r"\.entry\s+(\w+)\s*\(([^)]*)\)", ptx)
    }
    check(driver.cuModuleLoadData(C.byref(module), ptx.encode()))

    def launch(name, grid, threads, *values, grid_y=1, grid_z=1, shared=0):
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
        types = {C.c_void_p: "u64", C.c_float: "f32", C.c_int: "u32"}
        actual = [types[type(arg)] for arg in args]
        if actual != signatures[name]:
            raise ValueError(f"{name} expects {signatures[name]}, got {actual}")
        params = (C.c_void_p * len(args))(*(C.addressof(v) for v in args))
        stream = C.c_void_p(torch.cuda.current_stream().cuda_stream)
        check(
            driver.cuLaunchKernel(
                function,
                grid,
                grid_y,
                grid_z,
                threads,
                1,
                1,
                shared,
                stream,
                params,
                None,
            )
        )

    try:
        for dims in [(1, 1, 1, 1), (7, 3, 3, 2), (131, 16, 3, 5), (131, 16, 2, 5)]:
            qualify(launch, *dims)
        # Internal boundary at the end of a full tile, a one-row tail,
        # and a partial final stripe. Preserve the other fixtures' seed.
        with torch.random.fork_rng(devices=[torch.cuda.current_device()]):
            for n in (64, 65, 69, 70, 71, 73, 131):
                qualify(launch, n, 5, 1, 3)
        for width in (72, 64):
            qualify_rotary(launch, True, width, 1)
        for group in (6, 4):
            qualify_rotary(launch, False, 256, group)
        with torch.random.fork_rng(devices=[torch.cuda.current_device()]):
            qualify_compact_mlp(launch)
        qualify_pointwise(launch)
        qualify_mixer_order()
        qualify_online_attention(launch)
        qualify_vector_norm(launch)
        qualify_chunk_prefix(launch)
        for n in (1, 64, 65, 128, 131):
            qualify_chunk_scan(launch, n)
        qualify_bf16_rotary(launch)
        qualify_bf16_encoder(launch)
        for dims in [(64, 2, 1), (65, 3, 2), (131, 2, 3), (275, 16, 2), (275, 16, 3)]:
            qualify_tensor_delta(launch, *dims)
        for n, start, stop in [(64, 0, 64), (131, 0, 64), (131, 0, 131), (117, 64, 117)]:
            torch.manual_seed(75)
            qualify_tensor_delta(launch, n, 1, 2, repeated=slice(start, stop))
    finally:
        check(driver.cuModuleUnload(module))


if __name__ == "__main__":
    main()
