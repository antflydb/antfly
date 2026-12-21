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
from time import perf_counter_ns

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


@torch.inference_mode()
def compare_decider(library, launch, conv, g, beta, out, state, key_heads):
    """Compare complete recurrence operators with prepacked, equivalent inputs."""
    from fla.ops.gated_delta_rule import chunk_gated_delta_rule

    n, heads, width = out.shape
    q, k, v = conv.split([key_heads, key_heads, heads], dim=1)
    log_g = g.log()
    packed = [t.half().unsqueeze(0).contiguous() for t in (q, k, v, beta)]
    log_decay = log_g.unsqueeze(0).contiguous()

    def run_fla():
        return chunk_gated_delta_rule(
            q=packed[0],
            k=packed[1],
            v=packed[2],
            beta=packed[3],
            g=log_decay,
            scale=1.0,
            output_final_state=True,
        )

    # ggml shares k across heads via h % key_heads. Its public ABI scales
    # q by 1/sqrt(width) internally and stores the state transposed.
    order = torch.arange(heads).view(key_heads, -1).T.flatten()
    undo = order.argsort()
    data = [
        t.contiguous().cpu()
        for t in (
            q * width**0.5,
            k,
            v[:, order],
            log_g[:, order],
            beta[:, order],
            torch.zeros_like(state),
        )
    ]
    lib = C.CDLL(str(library.resolve()))
    lib.prepare.argtypes = [C.c_int, C.c_int, C.c_int, C.c_int, C.POINTER(C.c_void_p)]
    lib.prepare.restype = C.c_void_p
    lib.launch_graph.argtypes = [C.c_void_p]
    lib.launch_graph.restype = C.c_bool
    lib.read_result.argtypes = [C.c_void_p, C.c_void_p]
    lib.read_result.restype = None
    lib.release_graph.argtypes = [C.c_void_p]
    lib.release_graph.restype = None
    pointers = (C.c_void_p * 6)(*(t.data_ptr() for t in data))
    graph = lib.prepare(torch.cuda.current_device(), n, key_heads, heads, pointers)
    if not graph:
        raise RuntimeError("ggml CUDA backend unavailable for GDN")

    def run_ggml():
        if not lib.launch_graph(graph):
            raise RuntimeError("ggml CUDA graph failed")

    try:
        run_ggml()
        buf = torch.empty(out.numel() + state.numel(), dtype=torch.float32)
        lib.read_result(graph, buf.data_ptr())
        gg_out = buf[: out.numel()].view_as(out)[:, undo]
        gg_state = buf[out.numel() :].view_as(state)[undo].transpose(-1, -2)
        fla_out, fla_state = run_fla()
        for name, actual, final in (
            ("ggml", gg_out, gg_state),
            ("fla", fla_out[0].float().cpu(), fla_state[0].cpu()),
        ):
            print(
                f"CHECK {name} heads={heads} tokens={n} max_out={(out.cpu() - actual).abs().max().item():.6g} "
                f"max_state={(state.cpu() - final).abs().max().item():.6g}",
                flush=True,
            )
            torch.testing.assert_close(out.cpu(), actual, atol=5e-4, rtol=4e-3)
            torch.testing.assert_close(state.cpu(), final, atol=4e-3, rtol=4e-3)

        runners = [launch, run_ggml, run_fla]
        samples = [[] for _ in runners]
        for run in runners:
            for _ in range(5):
                run()
        torch.cuda.synchronize()
        # ggml owns a distinct stream. Measure wall time with synchronization
        # at the edges of each block, cycling through all six orderings.
        from itertools import permutations

        for indices in list(permutations(range(3))) * 2:
            for index in indices:
                start = perf_counter_ns()
                for _ in range(10):
                    runners[index]()
                torch.cuda.synchronize()
                samples[index].append((perf_counter_ns() - start) / 1e7)
        for name, values in zip(("antfly", "ggml", "fla"), samples, strict=True):
            print(
                f"GDN {name} heads={heads} tokens={n} median_ms={median(values):.5f} samples={values}",
                flush=True,
            )
    finally:
        lib.release_graph(graph)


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
    mode.add_argument(
        "--compare-decider",
        type=Path,
        metavar="GGML_GDN_SO",
        help="Benchmark ggml CUDA and PyTorch FLA",
    )
    parser.add_argument(
        "--fused",
        action="store_true",
        help="Use the single-block grouped 16-token schedule",
    )
    parser.add_argument("--ptx", type=Path)
    parser.add_argument("--tokens", help="Comma-separated token counts")
    parser.add_argument("--heads", type=int)
    parser.add_argument("--value-heads-per-key", type=int, choices=(1, 2, 3), default=1)
    parser.add_argument("--scan-threads", type=int, default=256)
    args = parser.parse_args()
    if args.fused and args.value_heads_per_key == 1:
        parser.error("--fused requires a grouped head layout")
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
        if args.fused:
            names = (
                f"grouped_delta_fused_f16_k128_chunk16_g{args.value_heads_per_key}",
            )
        elif args.value_heads_per_key == 1:
            names = ("glide_delta_prepare", "glide_delta_scan")
        else:
            names = (
                f"grouped_delta_prepare_f16_k128_chunk32_g{args.value_heads_per_key}",
                f"grouped_delta_scan_f16_k128_chunk32_g{args.value_heads_per_key}",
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
                or (16 if args.bench or args.vllm or args.compare_decider else 2)
                * args.value_heads_per_key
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
            if args.vllm or args.compare_decider:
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
            if args.fused:
                p.w = p.attention = p.scaled_k = p.u = p.decay = 0
            packet = (C.c_void_p * 1)(C.addressof(p))

            def launch(chunks=chunks, h=h, packet=packet):
                schedule = (
                    [(1, 512)]
                    if args.fused
                    else [(chunks, 128), (4, args.scan_threads)]
                )
                for f, (gx, threads) in zip(funcs, schedule, strict=True):
                    check(
                        driver.cuLaunchKernel(
                            f,
                            gx,
                            h,
                            1,
                            threads,
                            1,
                            1,
                            0,
                            C.c_void_p(torch.cuda.current_stream().cuda_stream),
                            packet,
                            None,
                        )
                    )

            launch()
            if args.compare_decider:
                compare_decider(
                    args.compare_decider, launch, conv, g, beta, out, state, key_heads
                )
                continue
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

                def launch_exact(h=h, exact_packet=exact_packet):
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

                # Alternate AB/BA pairs to reduce sensitivity to shared GPU load.
                chunk_samples, exact_samples = [], []
                for _ in range(3):
                    chunk_samples.append(measure(launch))
                    exact_samples.append(measure(launch_exact))
                    exact_samples.append(measure(launch_exact))
                    chunk_samples.append(measure(launch))
                chunk_ms, exact_ms = median(chunk_samples), median(exact_samples)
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
