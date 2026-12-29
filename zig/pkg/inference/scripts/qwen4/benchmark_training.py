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

"""Replay one native Qwen4 head run with fused PyTorch AdamW on its frozen rows."""

import argparse
import hashlib
import json
import math
import re
import statistics
import subprocess
import time
from pathlib import Path

import blake3
import numpy as np
import torch
import torch.nn.functional as F
from safetensors import safe_open
from safetensors.torch import load_file


# Qwen4 chat turn terminator, excluded from content accuracy.
TURN_END = 248046


class SplitProjection(torch.autograd.Function):
    """Give PyTorch the same 128-way dY @ B reduction as native SM121."""

    @staticmethod
    def forward(ctx, z, b):
        ctx.save_for_backward(z, b)
        return F.linear(z, b)

    @staticmethod
    def backward(ctx, dy):
        z, b = ctx.saved_tensors
        left = dy.view(len(dy), 128, -1).transpose(0, 1)
        right = b.view(128, -1, b.shape[1])
        return torch.bmm(left, right).sum(0), dy.T @ z


def read(path):
    return json.loads(path.read_text())


def features(path, width, expected, vocab):
    raw = path.read_bytes()
    if blake3.blake3(raw).digest() != bytes(expected):
        raise ValueError(f"Feature digest mismatch: {path}")
    rows = np.frombuffer(raw, dtype="<f4").reshape(-1, width + 1)
    labels = rows[:, 0].view("<i4")
    if (
        not len(rows)
        or labels.min() < 0
        or labels.max() >= vocab
        or not np.isfinite(rows[:, 1:]).all()
    ):
        raise ValueError("Invalid training rows")
    return torch.tensor(rows[:, 1:], device="cuda"), torch.tensor(
        labels, device="cuda", dtype=torch.long
    )


def orders(binary, report, rank, width):
    n = report["train_tokens"]
    batch = report["batch_size"]
    epochs = math.ceil(report["steps"] / math.ceil(n / batch))
    raw = subprocess.check_output(
        [binary, *map(str, (report["seed"], rank, width, n, epochs))]
    )
    initial = np.frombuffer(raw, dtype=np.float32, count=rank * width).reshape(
        rank, width
    )
    order = np.frombuffer(raw, dtype=np.uintp, offset=initial.nbytes).reshape(epochs, n)
    if not (np.sort(order, axis=1) == np.arange(n)).all():
        raise ValueError("Invalid shuffle")
    indices = torch.tensor(order.astype(np.int64), device="cuda")
    batches = [chunk for row in indices for chunk in row.split(batch)]
    return torch.tensor(initial, device="cuda"), batches[: report["steps"]]


def benchmark(args):
    report = read(args.run / "result.json")
    cfg = read(args.run / "adapter_config.json")
    cache = read(args.cache / "manifest.json")
    if (
        report["world_size"] != 1
        or not report["eval_tokens"]
        or report["qat"]
        or report["resumed_steps"]
        or cache["shards"] != 1
        or bytes(cache["train"]).hex() != report["features_blake3"]
        or cfg["r"] != cfg["lora_alpha"]
    ):
        raise ValueError(
            "Expected an unquantized, single-rank, fresh native run and matching cache"
        )
    if args.no_cache != (report["logit_cache_bytes"] == 0):
        raise ValueError("Match --no-cache to the native logit cache configuration")
    torch.set_float32_matmul_precision("highest")
    key = "lm_head.weight"
    index = read(args.model / "model.safetensors.index.json")
    with safe_open(args.model / index["weight_map"][key], framework="pt") as f:
        raw = f.get_tensor(key)
        if (
            hashlib.sha256(raw.view(torch.uint8).numpy()).hexdigest()
            != report["base_head_sha256"]
        ):
            raise ValueError("Head fingerprint mismatch")
        weight = raw.cuda().float()
    vocab, width = weight.shape
    x, y = features(args.cache / "train-0.bin", width, cache["train"], vocab)
    xe, ye = features(args.cache / "eval.bin", width, cache["eval"], vocab)
    if len(x) != report["train_tokens"] or len(xe) != report["eval_tokens"]:
        raise ValueError("Token count mismatch")
    initial, batches = orders(args.inputs, report, cfg["r"], width)
    native = load_file(args.run / "adapter_model.safetensors", device="cuda")
    prefix = "base_model.model.lm_head.lora_"
    ref_a, ref_b = (native[prefix + k + ".weight"] for k in ("A", "B"))
    a = torch.nn.Parameter(initial.clone())
    b = torch.nn.Parameter(torch.zeros_like(ref_b))
    opt = torch.optim.AdamW(
        [a, b],
        lr=report["learning_rate"],
        weight_decay=0,
        fused=True,
        capturable=args.graph,
    )
    # Both engines can reuse projections from the initial evaluation.
    projected = None if args.no_cache else F.linear(x, weight)
    eval_base = F.linear(xe, weight)

    projection = SplitProjection.apply if args.split_k else F.linear

    def update(ids):
        opt.zero_grad(set_to_none=True)
        features = x.index_select(0, ids)
        frozen = (
            F.linear(features, weight)
            if projected is None
            else projected.index_select(0, ids)
        )
        logits = frozen + projection(F.linear(features, a), b)
        loss = F.cross_entropy(logits, y.index_select(0, ids))
        loss.backward()
        norm = torch.linalg.vector_norm(
            torch.stack(torch._foreach_norm([a.grad, b.grad]))
        )
        opt.step()
        return torch.stack((loss.detach(), norm))

    def reset():
        with torch.no_grad():
            a.copy_(initial)
            b.zero_()
            for state in opt.state.values():
                for value in state.values():
                    value.zero_()

    graphs = {}
    for ids in batches[: min(len(batches), 8)]:
        update(ids)
    if args.graph:
        for ids in batches:
            if len(ids) in graphs:
                continue
            static = ids.clone()
            update(static)
            graph = torch.cuda.CUDAGraph()
            with torch.cuda.graph(graph):
                metrics = update(static)
            graphs[len(ids)] = graph, static, metrics

    measurements = []
    history = torch.empty((len(batches), 2), device="cuda")
    for _ in range(args.repeats):
        reset()
        torch.cuda.synchronize()
        start = time.perf_counter()
        for batch, dest in zip(batches, history.unbind(), strict=True):
            if args.graph:
                graph, static, metrics = graphs[len(batch)]
                static.copy_(batch)
                graph.replay()
            else:
                metrics = update(batch)
            dest.copy_(metrics)
        torch.cuda.synchronize()
        measurements.append(1000 * (time.perf_counter() - start) / len(batches))
        if not torch.isfinite(history).all().item():
            raise ValueError("Non-finite training metrics")

    trace_error = None
    if args.native_log:
        trace = re.findall(
            r"^step=(\d+) tokens=(\d+) nll=(\S+) grad_norm=(\S+)",
            args.native_log.read_text(),
            re.MULTILINE,
        )
        if [int(row[0]) for row in trace] != list(range(1, len(batches) + 1)):
            raise ValueError("Missing or out-of-order native updates")
        if [int(row[1]) for row in trace] != [len(batch) for batch in batches]:
            raise ValueError("Mismatched token counts")
        ref = np.array([row[2:] for row in trace], dtype=np.float64)
        observed = history.cpu().numpy()
        np.testing.assert_allclose(observed, ref, rtol=1e-3, atol=1e-4, equal_nan=False)
        trace_error = np.abs(observed - ref).max(axis=0).tolist()

    @torch.no_grad()
    def score(left, right):
        logits = (
            eval_base
            if left is None
            else eval_base + F.linear(F.linear(xe, left), right)
        )
        predicted = logits.argmax(-1)
        correct = predicted == ye
        return predicted, dict(
            nll=F.cross_entropy(logits, ye).item(),
            correct=correct.sum().item(),
            content_correct=(correct & (ye != TURN_END)).sum().item(),
        )

    _, base = score(None, None)
    expected, zig = score(ref_a, ref_b)
    actual, replay = score(a, b)
    delta = [
        torch.linalg.vector_norm(now.detach() - ref).item()
        / max(torch.linalg.vector_norm(ref).item(), 1e-20)
        for now, ref in [(a, ref_a), (b, ref_b)]
    ]
    result = dict(
        torch=str(torch.__version__),
        gpu=torch.cuda.get_device_name(),
        graph=args.graph,
        split_k=args.split_k,
        max_abs_loss_norm_error=trace_error,
        content_tokens=(ye != TURN_END).sum().item(),
        cached=projected is not None,
        step_ms=measurements,
        median_ms=statistics.median(measurements),
        eval_tokens=len(ye),
        base=base,
        native_adapter=zig,
        torch_adapter=replay,
        relative_l2=delta,
        first_update=history[0].tolist(),
        last_update=history[-1].tolist(),
    )
    print(json.dumps(result, allow_nan=False), flush=True)
    if (
        abs(base["nll"] - report["eval_nll_before"]) > 1e-3
        or abs(zig["nll"] - report["eval_nll_after"]) > 1e-3
        or abs(zig["nll"] - replay["nll"]) > 1e-3
        or not torch.equal(expected, actual)
        or max(delta) > 1e-3
    ):
        raise ValueError("Held-out mismatch")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("model", "cache", "run", "inputs"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--native-log", type=Path)
    parser.add_argument("--split-k", action="store_true")
    parser.add_argument("--graph", action="store_true")
    parser.add_argument("--no-cache", action="store_true")
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("Expected a positive repeat count")
    with torch.cuda.stream(torch.cuda.Stream()):
        benchmark(args)
