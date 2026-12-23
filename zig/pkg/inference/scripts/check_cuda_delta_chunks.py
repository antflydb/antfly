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

"""Check the generated BF16 D128 gated-delta VJP against FLA and autograd.

Run on an idle CUDA device with torch and flash-linear-attention 0.5.2.
Both programs start with normalized, scaled inputs and local log prefixes
in their native layouts. Timings exclude external packing and L2/RMS.
"""

import argparse
import ctypes as c
import hashlib
import json
import random
import re
import statistics
from pathlib import Path

import fla
import torch
from fla.ops.gated_delta_rule.chunk import (
    chunk_gated_delta_rule_bwd,
    chunk_gated_delta_rule_fwd,
)

PTX = Path(__file__).resolve().parents[1] / "src/ops/cuda/bidirectional_delta_training.ptx"
PREFIX = "antfly_delta_bf16_d128_t64_m16_"


class Module:
    def __init__(self):
        self.driver = c.CDLL("libcuda.so.1")
        self.module = c.c_void_p()
        self.image = PTX.read_bytes()
        self.signatures = {
            name: re.findall(r"\.param\s+\.(\w+)", params)
            for name, params in re.findall(r"\.entry\s+(\w+)\s*\(([^)]*)\)", self.image.decode())
        }
        self.call("cuModuleLoadData", c.byref(self.module), self.image)

    def call(self, name, *args):
        status = getattr(self.driver, name)(*args)
        if status:
            raise RuntimeError(f"{name} returned {status}")

    def bind(self, name, grid, threads, *args):
        stream = c.c_void_p(torch.cuda.current_stream().cuda_stream)
        kernel = c.c_void_p()
        self.call("cuModuleGetFunction", c.byref(kernel), self.module, (PREFIX + name).encode())
        # The driver consumes an uncounted argument list. Fail closed if
        # the generated signature no longer matches the launch below.
        values = []
        for x in args:
            if x is None:
                values.append(c.c_void_p())
            elif torch.is_tensor(x):
                values.append(c.c_void_p(x.data_ptr()))
            else:
                values.append(c.c_int(x))
        signature = ["u32" if isinstance(v, c.c_int) else "u64" for v in values]
        if self.signatures[PREFIX + name] != signature:
            raise ValueError(f"Stale PTX signature for {name}")
        params = (c.c_void_p * len(values))(*(c.addressof(v) for v in values))

        def launch():
            # Keep both the arguments and their device allocations alive.
            _ = args, values
            self.call("cuLaunchKernel", kernel, grid, 1, 1, threads, 1, 1, 0, stream, params, None)

        return launch


def capture(fn):
    for _ in range(5):
        fn()
    graph = torch.cuda.CUDAGraph()
    with torch.cuda.graph(graph, stream=torch.cuda.current_stream()):
        outputs = fn()
    return graph, outputs


def bench(functions, repeats, iterations):
    graphs = {key: capture(fn) for key, fn in functions.items()}
    samples = {key: [] for key in graphs}
    order = list(graphs)
    for _ in range(repeats):
        random.shuffle(order)
        for name in order:
            graph = graphs[name][0]
            graph.replay()
            start, stop = (torch.cuda.Event(enable_timing=True) for _ in range(2))
            start.record()
            for _ in range(iterations):
                graph.replay()
            stop.record()
            stop.synchronize()
            samples[name].append(round(start.elapsed_time(stop) * 1000 / iterations, 3))
    return {key: {"median_us": statistics.median(times), "samples_us": times}
            for key, times in samples.items()}


def oracle(inputs, seed):
    # Independent sequential FP64 CPU graph. No triangular solve or manual VJP.
    q, k, v, beta, g = [x.detach().double().cpu().requires_grad_() for x in inputs]
    state = 0
    output = []
    for t in range(q.shape[1]):
        key = k[:, t, :, :, None]
        prior = state * g[:, t, :, None, None].exp()
        error = v[:, t, :, None, :] - (key * prior).sum(-2, keepdim=True)
        state = prior + key * (beta[:, t, :, None, None] * error)
        output.append((state * q[:, t, :, :, None]).sum(-2))
    y = torch.stack(output, 1)
    return [y, *torch.autograd.grad(y, (q, k, v, beta, g), seed.double().cpu())]


def compare(values, reference):
    errors = {}
    for name, x, y in zip(("y", "dq", "dk", "dv", "dbeta", "dg"), values, reference, strict=True):
        diff = (x.detach().float() - y.detach().to(x.device).float()).norm()
        rel = float(diff / y.detach().float().norm().clamp_min(1e-10).to(x.device))
        if not rel < 0.025:
            raise AssertionError((name, rel))
        errors[name] = round(rel, 7)
    return errors


def check(module, n, h, args, *, small=False, repeated=False):
    chunks = (n + 63) // 64
    tiles = chunks * h

    def pack(x):
        padded = torch.nn.functional.pad(x, (0, 0, 0, 0, 0, chunks * 64 - n))
        return (padded.reshape(chunks, 4, 2, 8, h, 8, 2, 4, 2)
                .permute(0, 4, 1, 5, 3, 7, 6, 2, 8).contiguous())

    def unpack(x):
        result = (x.reshape(chunks, h, 4, 8, 8, 4, 2, 2, 2)
                  .permute(0, 2, 7, 4, 1, 3, 6, 5, 8))
        return result.reshape(1, chunks * 64, h, 128)[:, :n]

    def rand(*shape):
        return torch.randn(*shape, device="cuda")

    def buf(*shape):
        return torch.empty(*shape, device="cuda", dtype=torch.bfloat16)

    shape = (1, n, h, 128)
    q, k = [torch.nn.functional.normalize(rand(*shape), dim=-1).bfloat16() for _ in range(2)]
    v, do = [rand(*shape).bfloat16() for _ in range(2)]
    g = -0.035 * rand(*shape[:-1]).abs()
    beta = rand(*shape[:-1]).sigmoid().bfloat16()
    if small:
        g[:, :, 0] = 0
        g[:, ::17, 1] = -20
        beta[:, ::7, 0] = 1

    if repeated:
        # The triangular powers used to diverge on this well-conditioned
        # rank-one recurrence. Compare directly to the sequential oracle.
        q.zero_()
        k.zero_()
        q[..., 0] = k[..., 0] = 1
        g.fill_(-0.01)
        beta.fill_(0.8984375)

    x = torch.stack([pack(z) for z in (q, k, v)], 2)
    gates = torch.stack([g.exp(), beta.float()], -1)
    padded = torch.nn.functional.pad(g, (0, 0, 0, chunks * 64 - n))
    prefix = padded.reshape(chunks, 64, h).transpose(1, 2).contiguous().cumsum(-1)
    seed = pack(do)
    tape = buf(tiles, 64 * 128 + 2)
    u, out, dv = [buf(tiles, 64, 128) for _ in range(3)]
    state, dh = [buf(tiles, 128, 128) for _ in range(2)]
    pairs = buf(tiles, 2, 64, 64)
    grad = buf(tiles, 2, 64, 128)
    partial = torch.empty(tiles, 65, 8, 2, device="cuda")
    dg, db = torch.empty_like(g), torch.empty_like(g)
    solve = module.bind("triangular", tiles, 128, x, prefix, gates, tape, n, h)
    scan = module.bind("state", h * 8, 32, x, prefix, tape, u, state, out, chunks, h, gates, n)
    reverse = module.bind("state_vjp", h * 8, 32, x, prefix, tape, seed, dv, dh, chunks, h, gates, n, out, partial)
    causal = module.bind("pairs_vjp", tiles * 4, 128, seed, u, dv, prefix, pairs)
    finish = module.bind("qk_vjp", tiles * 4, 256, x, prefix, seed, u, dv, state, dh,
                         pairs, grad, partial, chunks, h, tape)
    gates_vjp = module.bind("gates_vjp", tiles, 64, partial, gates, dg, db, None, None, None, n, h)

    def native_forward():
        solve()
        scan()

    def native_backward():
        reverse()
        causal()
        finish()
        gates_vjp()

    def recompute():
        native_forward()
        native_backward()

    if repeated:
        # Inspect B before the guarded scan reuses its storage for the
        # low part of Y. Identical keys have unit pairwise dot product.
        solve()
        b = (tape.flatten()[:4096].reshape(4, 4, 8, 4, 2, 2, 2)
             .permute(0, 5, 2, 1, 4, 3, 6).reshape(64, 64).double().cpu())
        p = prefix[0, 0].double().cpu()
        lower = torch.tril(torch.exp(p[:, None] - p[None, :]), diagonal=-1)
        eye = torch.eye(64, dtype=torch.float64)
        weight = float(beta[0, 0, 0])
        residual = float(((eye + weight * lower) @ b - weight * eye).abs().max())
        if not residual < 0.025:
            raise AssertionError(("repeated-key inverse residual", residual))

    recompute()
    actual = [unpack(out), unpack(grad[:, 0]), unpack(grad[:, 1]), unpack(dv), db, dg]
    if repeated:
        exact = oracle((q, k, v, beta, g), do)
        return {"tokens": n, "heads": h, "inverse_max_abs_residual": residual,
                "relative_l2_vs_fp64": compare(actual, exact)}

    def forward():
        return chunk_gated_delta_rule_fwd(q, k, v, g, beta, 1.0, None, False)

    log2_prefix, y, inverse, *_ = forward()

    def backward():
        return chunk_gated_delta_rule_bwd(q, k, v, log2_prefix, beta, inverse, 1.0, None, do, None)

    reference = [y, *backward()[:5]]
    result = {"tokens": n, "heads": h, "relative_l2_vs_fla": compare(actual, reference)}
    if small:
        exact = oracle((q, k, v, beta, g), do)
        result["relative_l2_vs_fp64"] = compare(actual, exact)
        result["fla_relative_l2_vs_fp64"] = compare(reference, exact)
    else:
        result["native_tape_bytes"] = sum(t.nbytes for t in (tape, state, u, out))
        result["fla_inverse_bytes"] = inverse.nbytes
        result["events"] = bench(dict(fla_forward=forward, fla_backward=backward,
                                      native_forward=native_forward, native_backward=native_backward,
                                      native_recompute_backward=recompute), args.rounds, args.iterations)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=11)
    parser.add_argument("--iterations", type=int, default=25)
    args = parser.parse_args()
    if args.rounds < 1 or args.iterations < 1:
        parser.error("Round and iteration counts must be positive")
    torch.manual_seed(75)
    random.seed(75)
    torch.set_num_threads(1)
    torch.cuda.set_stream(torch.cuda.Stream())
    module = Module()
    results = {"device": torch.cuda.get_device_name(), "torch": torch.__version__,
               "fla": fla.__version__, "ptx_sha256": hashlib.sha256(module.image).hexdigest(),
               "rounds": args.rounds, "iterations": args.iterations, "cases": []}
    for n, h in [(64, 3), (65, 3), (131, 3), (275, 32), (275, 48), (512, 32), (1024, 32)]:
        case = check(module, n, h, args, small=h == 3)
        results["cases"].append(case)
        print(n, h, case["relative_l2_vs_fla"], {k: v["median_us"] for k, v in case.get("events", {}).items()}, flush=True)
    torch.manual_seed(75)
    results["repeated_keys"] = check(module, 64, 3, args, repeated=True)
    torch.cuda.synchronize()
    module.call("cuModuleUnload", module.module)
    args.output.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
