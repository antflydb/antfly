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

"""Check activation and RMS projection inputs against separate CUDA operations."""

import argparse
import json
from pathlib import Path

import torch
from check_cuda_recurrent import Driver
from check_cuda_recurrent_batch import pointer


def check_attention_inputs(gpu, records):
    def check(name, source, expected, *args):
        rows, width = expected.shape
        storage = torch.full(
            (rows * width + 16,), 4321, dtype=expected.dtype, device="cuda"
        )
        out = storage[:-16].reshape_as(expected)
        tensors = [x for x in (source, *args) if isinstance(x, torch.Tensor)]
        originals = [x.clone() for x in tensors]
        torch.cuda.synchronize()
        gpu.launch(
            name,
            (rows, 1),
            min(width, 256),
            pointer(out),
            pointer(source),
            *(pointer(x) if isinstance(x, torch.Tensor) else x for x in args),
        )
        torch.cuda.synchronize()
        torch.testing.assert_close(
            out,
            expected,
            rtol=0.001 if out.dtype == torch.float16 else 1e-5,
            atol=1e-7 if out.dtype == torch.float16 else 1e-5,
        )
        assert torch.all(storage[-16:] == 4321)
        assert all(torch.equal(x, y) for x, y in zip(tensors, originals, strict=True))
        records.append(
            {
                "kind": name,
                "dim": width,
                "rows": rows,
                "max_abs": (out - expected).abs().max().item(),
                "readonly": True,
                "canaries": True,
            }
        )
        return out

    for keys in [1024, 1025, 2048, 4093, 4096, 4097, 6144, 8191, 8192]:
        stride = (keys + 15) // 16 * 16
        scores = torch.randn(19, stride, device="cuda") * 23
        scores[:, keys:] = 1e6
        ref = torch.zeros_like(scores, dtype=torch.float16)
        ref[:, :keys] = torch.softmax(scores[:, :keys] / 16, dim=-1)
        got = check(
            f"antfly_softmax_strided_f16_{4096 if stride <= 4096 else 8192}",
            scores,
            ref,
            keys,
            stride,
            0.0625,
        )
        assert not got[:, keys:].count_nonzero()

    eps = 1e-6
    x, z = torch.randn(2, 67, 128, device="cuda")
    w = torch.randn(128, device="cuda")
    normed = torch.nn.functional.rms_norm(x, (128,), w, eps)
    check(
        "antfly_head_rms_silu_f16_d128",
        x,
        (normed * torch.nn.functional.silu(z)).half(),
        z,
        w,
        eps,
    )
    tokens, heads = 17, 4
    pair = torch.randn(tokens * heads, 512, device="cuda")
    values = torch.randn(tokens * heads, 256, device="cuda")
    check(
        "antfly_head_sigmoid_product_f16_d256",
        values,
        (values * pair[:, 256:].sigmoid()).half(),
        pair,
    )
    positions = torch.randint(0, 32, (3, tokens), device="cuda", dtype=torch.int32)
    w = torch.randn(256, device="cuda")
    dim = torch.arange(32, device="cuda")
    axes = torch.where(dim < 30, dim % 3, 0)
    theta = 1e7
    angles = positions[axes].T.repeat_interleave(heads, dim=0) / theta ** (
        dim.float() / 32
    )
    for data, offset in [(pair, 1.0), (values, 0.0)]:
        ref = torch.nn.functional.rms_norm(data[:, :256], (256,), w + offset, eps)
        a, b = ref[:, :64].clone().chunk(2, dim=1)
        ref[:, :32] = a * angles.cos() - b * angles.sin()
        ref[:, 32:64] = b * angles.cos() + a * angles.sin()
        check(
            "antfly_head_rms_partial_rope_d256",
            data,
            ref,
            w,
            positions,
            tokens,
            heads,
            data.size(1),
            64,
            10,
            10,
            theta,
            eps,
            offset,
        )


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--artifact", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    torch.set_num_threads(4)
    torch.manual_seed(965)
    torch.cuda.init()
    gpu = Driver(args.artifact)
    records = []
    try:
        for dim in [3584, 9216]:
            for rows in [1, 129, 1728, 2592, 6912, 10368]:
                n = rows * dim
                guards = []

                def output(n=n, guards=guards):
                    t = torch.full((n + 16,), 4321, device="cuda", dtype=torch.uint16)
                    guards.append(t)
                    return t[:n]

                backing = torch.full((rows * dim * 2 + 16,), 4321.0, device="cuda")
                joined = backing[: rows * dim * 2]
                joined.normal_(std=0.3)
                joined[:8] = torch.tensor(
                    [0.0, -0.0, -100.0, -20.0, 20.0, 100.0, 1.00390625, -1.00390625],
                    device="cuda",
                )
                original = joined.clone()
                gate = joined.reshape(rows, 2 * dim)[:, :dim].contiguous().view(-1)
                up = joined.reshape(rows, 2 * dim)[:, dim:].contiguous().view(-1)
                gate_before = gate.clone()
                up_before = up.clone()
                scratch = torch.empty((n,), device="cuda")
                gold = output()
                packed = output()
                separate = output()
                gold_separate = output()
                torch.cuda.synchronize()
                gpu.launch(
                    "antfly_activation_multiply_fused_gate_up_f32",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(scratch),
                    pointer(joined),
                    rows,
                    dim,
                    2,
                )
                gpu.launch(
                    "antfly_f32_to_bf16",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(gold),
                    pointer(scratch),
                    n,
                )
                gpu.launch(
                    "antfly_packed_silu_product_f32_bf16",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(packed),
                    pointer(joined),
                    rows,
                    dim,
                )
                gpu.launch(
                    "antfly_silu_multiply_f32",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(scratch),
                    pointer(gate),
                    pointer(up),
                    n,
                )
                gpu.launch(
                    "antfly_f32_to_bf16",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(gold_separate),
                    pointer(scratch),
                    n,
                )
                gpu.launch(
                    "antfly_silu_product_f32_bf16",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(separate),
                    pointer(gate),
                    pointer(up),
                    n,
                )
                gpu.call("cuCtxSynchronize")
                assert torch.equal(packed, gold), (
                    "packed",
                    dim,
                    rows,
                    int((packed != gold).sum()),
                )
                assert torch.equal(separate, gold_separate), (
                    "separate",
                    dim,
                    rows,
                    int((separate != gold_separate).sum()),
                )
                assert torch.equal(gold, gold_separate)
                for x, y in [(joined, original), (gate, gate_before), (up, up_before)]:
                    assert torch.equal(x.view(torch.int32), y.view(torch.int32))
                assert torch.all(backing[-16:] == 4321.0)
                for t in guards:
                    assert torch.all(t[-16:] == 4321)
                # The compact BF16 profile has a separate reference: original
                # F32 SiLU/multiply applied to exactly widened BF16 operands.
                bf_gate = torch.full(
                    (n + 16,), 8.0, device="cuda", dtype=torch.bfloat16
                )
                bf_up = torch.full_like(bf_gate, 8.0)
                bf_gate[:n] = gate.to(torch.bfloat16)
                bf_up[:n] = up.to(torch.bfloat16)
                bf_gate_before, bf_up_before = bf_gate.clone(), bf_up.clone()
                widened_gate, widened_up = bf_gate[:n].float(), bf_up[:n].float()
                compact, compact_gold = output(), output()
                residual_backing = torch.full((n + 16,), 4321.0, device="cuda")
                residual = residual_backing[:n]
                residual_gold = widened_gate + up
                torch.cuda.synchronize()
                gpu.launch(
                    "antfly_silu_multiply_f32",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(scratch),
                    pointer(widened_gate),
                    pointer(widened_up),
                    n,
                )
                gpu.launch(
                    "antfly_f32_to_bf16",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(compact_gold),
                    pointer(scratch),
                    n,
                )
                gpu.launch(
                    "antfly_silu_product_bf16",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(compact),
                    pointer(bf_gate),
                    pointer(bf_up),
                    n,
                )
                gpu.launch(
                    "antfly_bf16_residual_add_f32",
                    ((n + 255) // 256, 1),
                    256,
                    pointer(residual),
                    pointer(bf_gate),
                    pointer(up),
                    n,
                )
                gpu.call("cuCtxSynchronize")
                assert torch.equal(compact, compact_gold), ("compact_bf16", dim, rows)
                assert torch.equal(
                    residual.view(torch.int32), residual_gold.view(torch.int32)
                )
                assert torch.equal(
                    bf_gate.view(torch.int16), bf_gate_before.view(torch.int16)
                )
                assert torch.equal(
                    bf_up.view(torch.int16), bf_up_before.view(torch.int16)
                )
                assert torch.equal(up.view(torch.int32), up_before.view(torch.int32))
                assert torch.all(bf_gate[-16:] == 8.0) and torch.all(bf_up[-16:] == 8.0)
                assert torch.all(residual_backing[-16:] == 4321.0)
                for t in guards:
                    assert torch.all(t[-16:] == 4321)
                row = {
                    "dim": dim,
                    "rows": rows,
                    "compact_bf16_bitwise": True,
                    "bf16_residual_bitwise": True,
                    "packed_bitwise": True,
                    "separate_bitwise": True,
                    "readonly": True,
                    "canaries": True,
                }
                records.append(row)
                print(json.dumps(row), flush=True)
        # Compare independent F32 SiLU/multiply and F16 conversion with
        # publication inside a wider row, including partial final warps.
        for cols in [1, 257, 511, 512, 768, 1024, 1536]:
            for rows in [1, 17, 363, 753, 2048]:
                n = rows * cols
                stride = cols + 37
                gate = torch.randn(n, device="cuda")
                up = torch.randn_like(gate)
                gate[0] = -0.0
                if n > 2:
                    gate[1], gate[2] = -100.0, 100.0
                before = gate.clone(), up.clone()
                temp = torch.empty_like(gate)
                expected = torch.empty(n, device="cuda", dtype=torch.uint16)
                bank = torch.full(
                    (rows, stride), 4321, device="cuda", dtype=torch.uint16
                )
                torch.cuda.synchronize()
                grid = ((n + 255) // 256, 1)
                gpu.launch(
                    "antfly_silu_multiply_f32",
                    grid,
                    256,
                    pointer(temp),
                    pointer(gate),
                    pointer(up),
                    n,
                )
                gpu.launch(
                    "antfly_f32_to_f16", grid, 256, pointer(expected), pointer(temp), n
                )
                gpu.launch(
                    "antfly_silu_product_strided_f16",
                    ((cols + 255) // 256, rows),
                    256,
                    pointer(bank[:, 11:]),
                    pointer(gate),
                    pointer(up),
                    cols,
                    stride,
                )
                gpu.call("cuCtxSynchronize")
                assert torch.equal(bank[:, 11 : 11 + cols], expected.view(rows, cols))
                assert torch.all(bank[:, :11] == 4321)
                assert torch.all(bank[:, 11 + cols :] == 4321)
                for x, y in zip((gate, up), before, strict=True):
                    assert torch.equal(x.view(torch.int32), y.view(torch.int32))
                records.append(
                    {
                        "kind": "silu_product_strided_f16",
                        "rows": rows,
                        "cols": cols,
                        "bitwise": True,
                        "canaries": True,
                        "readonly": True,
                    }
                )
        for dim in [1024, 2048, 2560, 5120]:
            for rows in [1, 7, 32, 64, 129, 2316]:
                for offset in [0.0, 1.0]:
                    n = rows * dim
                    values = torch.randn((n + 16,), device="cuda")
                    values[-16:] = 4321.0
                    source = values[:n]
                    source_before = source.clone()
                    weight = torch.randn((dim + 16,), device="cuda") * 0.1
                    weight[-16:] = 4321.0
                    weight[0] = -0.0
                    raw = weight[:dim]
                    raw_before = raw.clone()
                    adjusted = torch.empty_like(raw)
                    norm = torch.empty_like(source)
                    gold_backing = torch.full(
                        (n + 16,), 4321, device="cuda", dtype=torch.uint16
                    )
                    got_backing = torch.full_like(gold_backing, 4321)
                    gold, got = gold_backing[:n], got_backing[:n]
                    torch.cuda.synchronize()
                    if offset:
                        gpu.launch(
                            "antfly_add_scalar_f32",
                            ((dim + 255) // 256, 1),
                            256,
                            pointer(adjusted),
                            pointer(raw),
                            dim,
                            offset,
                        )
                    else:
                        adjusted = raw
                    gpu.launch(
                        "antfly_rms_norm_f32",
                        (rows, 1),
                        256,
                        pointer(norm),
                        pointer(source),
                        pointer(adjusted),
                        rows,
                        dim,
                        1e-6,
                    )
                    for dtype in ("bf16", "f16"):
                        gpu.launch(
                            f"antfly_f32_to_{dtype}",
                            ((n + 255) // 256, 1),
                            256,
                            pointer(gold),
                            pointer(norm),
                            n,
                        )
                        gpu.launch(
                            f"antfly_rms_tree_{dtype}",
                            (rows, 1),
                            256,
                            pointer(got),
                            pointer(source),
                            pointer(raw),
                            rows,
                            dim,
                            1e-6,
                            offset,
                        )
                        gpu.call("cuCtxSynchronize")
                        assert torch.equal(gold, got), (
                            "rms",
                            dtype,
                            dim,
                            rows,
                            offset,
                            int((gold != got).sum()),
                        )
                        assert torch.equal(
                            source.view(torch.int32), source_before.view(torch.int32)
                        )
                        assert torch.equal(
                            raw.view(torch.int32), raw_before.view(torch.int32)
                        )
                        assert torch.all(values[-16:] == 4321.0) and torch.all(
                            weight[-16:] == 4321.0
                        )
                        assert torch.all(gold_backing[-16:] == 4321) and torch.all(
                            got_backing[-16:] == 4321
                        )
                        row = {
                            "kind": f"rms_{dtype}_input",
                            "dim": dim,
                            "rows": rows,
                            "offset": offset,
                            "bitwise": True,
                            "readonly": True,
                            "canaries": True,
                        }
                        records.append(row)
                        print(json.dumps(row), flush=True)
        check_attention_inputs(gpu, records)
    finally:
        gpu.close()
    args.output.write_text(
        json.dumps({"status": "ok", "cases": records}, indent=2) + "\n"
    )


if __name__ == "__main__":
    main()
