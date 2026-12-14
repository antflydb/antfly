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

"""Differential check of chunked CUDA DeltaNet against its FP32 recurrence."""

import argparse
import ctypes as C
from pathlib import Path
from statistics import median
import torch


class Params(C.Structure):
    _fields_ = [
        (name, C.c_uint64)
        for name in (
            "conv",
            "gates",
            "w",
            "attention",
            "scaled_k",
            "u",
            "decay",
            "state",
            "out",
        )
    ] + [("tokens", C.c_uint32), ("heads", C.c_uint32)]


def compare_vllm(launch, conv, g, beta, out, state, key_heads):
    # vLLM 0.29's GB10 Qwen GDN prefill backend uses the bundled Triton FLA op.
    from vllm.third_party.flash_linear_attention.ops import chunk_gated_delta_rule

    q, k, v = [
        t.half().unsqueeze(0).contiguous()
        for t in conv.split([key_heads, key_heads, out.shape[1]], dim=1)
    ]
    log_decay = g.log().unsqueeze(0).contiguous()
    beta = beta.half().unsqueeze(0).contiguous()
    out_buffer = torch.empty_like(v)

    def run_vllm():
        return chunk_gated_delta_rule(
            q=q,
            k=k,
            v=v,
            g=log_decay,
            beta=beta,
            scale=1.0,
            initial_state=None,
            output_final_state=True,
            use_qk_l2norm_in_kernel=False,
            core_attn_out=out_buffer,
        )

    def run_vllm_f32():
        output, final_state = run_vllm()
        return output.float(), final_state

    def measure(runners):
        intervals = [[] for _ in runners]
        for run in runners:
            for _ in range(5):
                run()
        # Rotate the first implementation to reduce thermal/clock bias.
        for group in range(12):
            for offset in range(len(runners)):
                index = (group + offset) % len(runners)
                start, stop = (torch.cuda.Event(enable_timing=True) for _ in range(2))
                start.record()
                for _ in range(8):
                    runners[index]()
                stop.record()
                intervals[index].append((start, stop))
        torch.cuda.synchronize()
        return [median(a.elapsed_time(b) / 8 for a, b in spans) for spans in intervals]

    with torch.inference_mode():
        other_out, other_state = run_vllm()
        # vLLM stores the matrix as [V, K]; native stores [K, V].
        other_state = other_state.squeeze(0).transpose(-1, -2)
        other_out = other_out.squeeze(0).float()
        torch.testing.assert_close(out, other_out, atol=5e-4, rtol=4e-3)
        torch.testing.assert_close(state, other_state, atol=4e-3, rtol=4e-3)
        native_ms, vllm_ms, vllm_f32_ms = measure([launch, run_vllm, run_vllm_f32])
        print(
            f"VLLM_GDN tokens={out.shape[0]} antfly_ms={native_ms:.5f} "
            f"vllm_fp16_ms={vllm_ms:.5f} vllm_cast_fp32_ms={vllm_f32_ms:.5f} "
            f"max_output={(out - other_out).abs().max().item():.7f} "
            f"max_state={(state - other_state).abs().max().item():.7f}",
            flush=True,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--bench", action="store_true", help="Benchmark against native exact recurrence"
    )
    mode.add_argument(
        "--vllm",
        action="store_true",
        help="Compare against vLLM 0.29's Triton GDN operator",
    )
    parser.add_argument("--ptx", type=Path)
    parser.add_argument("--tokens", help="Comma-separated token counts")
    parser.add_argument("--heads", type=int)
    parser.add_argument("--value-heads-per-key", type=int, choices=(1, 3), default=1)
    parser.add_argument("--scan-threads", type=int, default=256)
    args = parser.parse_args()
    torch.manual_seed(1649)
    torch.backends.cuda.matmul.allow_tf32 = False
    torch.empty(1, device="cuda")
    driver = C.CDLL("libcuda.so.1")

    def check(code):
        if code:
            raise RuntimeError(f"CUDA driver error {code}")

    module = C.c_void_p()
    image = C.create_string_buffer(
        (
            args.ptx
            or Path(__file__).resolve().parents[2]
            / "src/ops/cuda/families/qwen35/glide/delta.ptx"
        ).read_bytes()
    )
    check(driver.cuModuleLoadDataEx(C.byref(module), image, 0, None, None))
    funcs = []
    exact_module = C.c_void_p()
    try:
        if args.value_heads_per_key == 1:
            names = ("glide_delta_prepare", "glide_delta_scan")
        else:
            names = (
                "grouped_delta_prepare_f16_k128_chunk32_g3",
                "grouped_delta_scan_f16_k128_chunk32_g3",
            )
        for name in names:
            f = C.c_void_p()
            check(driver.cuModuleGetFunction(C.byref(f), module, name.encode()))
            funcs.append(f)
        if args.bench:
            exact = C.c_void_p()
            exact_ptx = (
                Path(__file__).resolve().parents[2]
                / "src/ops/cuda/lighton_recurrent.ptx"
            )
            exact_image = C.create_string_buffer(exact_ptx.read_bytes())
            check(
                driver.cuModuleLoadDataEx(
                    C.byref(exact_module), exact_image, 0, None, None
                )
            )
            check(
                driver.cuModuleGetFunction(
                    C.byref(exact), exact_module, b"lighton_recurrent_cached_gates"
                )
            )
        if args.tokens:
            lengths = list(map(int, args.tokens.split(",")))
        elif args.vllm:
            lengths = [256, 753, 2088]
        elif args.bench:
            lengths = [106, 5129]
        else:
            lengths = [1, 31, 32, 33, 65, 129, 513]
        for n in lengths:
            h = (
                args.heads
                or (16 if args.bench or args.vllm else 2) * args.value_heads_per_key
            )
            if h % args.value_heads_per_key:
                parser.error("--heads must be divisible by --value-heads-per-key")
            key_heads = h // args.value_heads_per_key
            q, k = [
                torch.nn.functional.normalize(
                    torch.randn(n, key_heads, 128, device="cuda"), dim=-1
                )
                for _ in range(2)
            ]
            q /= 128**0.5
            v = torch.randn(n, h, 128, device="cuda")
            g = torch.rand(n, h, device="cuda") * 0.2 + 0.8
            beta = torch.rand(n, h, device="cuda")
            if args.vllm:
                # Both operators see identical values. vLLM's interface consumes
                # half Q/K/V, whereas the native service stores post-conv data in FP32.
                q, k, v, beta = [t.half().float() for t in (q, k, v, beta)]
            elif n > 32:
                g[32] = 0  # exact reset; no division by cumulative decay
            conv = torch.cat([q, k, v], dim=1).contiguous()
            gates = torch.zeros(n, h, 128, device="cuda")
            gates[:, :, 0] = g
            gates[:, :, 1] = beta
            chunks = (n + 31) // 32
            w = torch.empty(chunks, h, 32, 128, device="cuda", dtype=torch.float16)
            attention = torch.empty(
                chunks, h, 32, 32, device="cuda", dtype=torch.float16
            )
            scaled_k = torch.empty_like(w)
            u = torch.empty_like(w, dtype=torch.float32)
            decay = torch.empty(chunks, h, 32, device="cuda")
            state = torch.empty(h, 128, 128, device="cuda")
            out = torch.empty(n, h, 128, device="cuda")
            p = Params(
                *(
                    t.data_ptr()
                    for t in (conv, gates, w, attention, scaled_k, u, decay, state, out)
                ),
                n,
                h,
            )
            packet = (C.c_void_p * 1)(C.addressof(p))

            def launch():
                for index, (f, gx) in enumerate(zip(funcs, [chunks, 4])):
                    check(
                        driver.cuLaunchKernel(
                            f,
                            gx,
                            h,
                            1,
                            128 if index == 0 else args.scan_threads,
                            1,
                            1,
                            0,
                            C.c_void_p(torch.cuda.current_stream().cuda_stream),
                            packet,
                            None,
                        )
                    )

            launch()
            if args.vllm:
                compare_vllm(launch, conv, g, beta, out, state, key_heads)
                continue
            if args.bench:
                exact_state = torch.empty_like(state)
                exact_out = torch.empty_like(out)
                # Cached gates mean the four uncached gate operands are unused.
                exact_args = [
                    C.c_uint64(t.data_ptr())
                    for t in (conv, beta, beta, beta, beta, exact_state, exact_out)
                ]
                exact_args.extend(C.c_int(x) for x in (n, key_heads, h, 0))
                exact_args.append(C.c_uint64(gates.data_ptr()))
                exact_packet = (C.c_void_p * len(exact_args))(
                    *(C.addressof(arg) for arg in exact_args)
                )

                def launch_exact():
                    check(
                        driver.cuLaunchKernel(
                            exact,
                            4,
                            h,
                            1,
                            128,
                            1,
                            1,
                            0,
                            C.c_void_p(torch.cuda.current_stream().cuda_stream),
                            exact_packet,
                            None,
                        )
                    )

                launch_exact()
                torch.testing.assert_close(out, exact_out, atol=3e-4, rtol=3e-3)
                torch.testing.assert_close(state, exact_state, atol=3e-3, rtol=3e-3)

                def measure(run):
                    for _ in range(5):
                        run()
                    begin, end = (
                        torch.cuda.Event(enable_timing=True) for _ in range(2)
                    )
                    begin.record()
                    for _ in range(10):
                        run()
                    end.record()
                    end.synchronize()
                    return begin.elapsed_time(end) / 10

                chunk_ms, exact_ms = measure(launch), measure(launch_exact)
                print(
                    f"BENCH tokens={n} heads={h} ms={chunk_ms:.3f} "
                    f"key_heads={key_heads} exact_ms={exact_ms:.3f}",
                    flush=True,
                )
                continue
            q = q.repeat_interleave(args.value_heads_per_key, dim=1)
            k = k.repeat_interleave(args.value_heads_per_key, dim=1)
            expected_state = torch.zeros_like(state)
            expected = []
            for t in range(n):
                expected_state *= g[t, :, None, None]
                delta = (
                    v[t] - torch.einsum("hk,hkv->hv", k[t], expected_state)
                ) * beta[t, :, None]
                expected_state += k[t, :, :, None] * delta[:, :, None].transpose(1, 2)
                expected.append(torch.einsum("hk,hkv->hv", q[t], expected_state))
            expected = torch.stack(expected)
            torch.testing.assert_close(out, expected, atol=3e-4, rtol=3e-3)
            torch.testing.assert_close(state, expected_state, atol=3e-3, rtol=3e-3)
            print(
                f"PASS tokens={n} max_output={(out - expected).abs().max().item():.3g} max_state={(state - expected_state).abs().max().item():.3g}",
                flush=True,
            )
    finally:
        torch.cuda.synchronize()
        if args.bench and exact_module.value:
            check(driver.cuModuleUnload(exact_module))
        check(driver.cuModuleUnload(module))


if __name__ == "__main__":
    main()
