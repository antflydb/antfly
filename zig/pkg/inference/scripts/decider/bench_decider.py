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

"""Benchmark the publisher's BF16 Decider API on the same cases as test-decider-cuda.

On a Mac, ``--device mps`` runs the publisher's reference path (transformers'
eager Qwen3.5, whose linear attention falls back to its torch chunked
recurrence without flash-linear-attention); ``--dtype bfloat16`` loads the
backbone in BF16, which the package otherwise keeps for CUDA only.
"""

import argparse
import json
import time
from pathlib import Path

import torch
from pplx_decider.model import Decider, FastOptions


def synchronize(device):
    if device == "cuda":
        torch.cuda.synchronize()
    elif device == "mps":
        torch.mps.synchronize()


def benchmark(model, cases, engine, runs, device="cuda"):
    if engine != "reference":
        from pplx_decider.fast import FastPath

        graphs = engine == "graph"
        # Give CUDA graphs exact buckets, so no filler tokens are charged.
        lengths = [len(case["ids"]) for case in cases]
        model.fast = FastPath(
            model,
            FastOptions(
                compile="layer" if graphs else None,
                cuda_graphs=graphs,
                buckets=tuple(sorted({*lengths, sum(lengths)})),
            ),
        )
    else:
        model.fast = None
    batches = [[case] for case in cases]
    if len(cases) > 1:
        batches.append(cases)
    for batch in batches:
        requests = [item["request"] for item in batch]
        tokens = sum(len(item["ids"]) for item in batch)
        samples = []
        for i in range(3 + runs):
            synchronize(device)
            start = time.perf_counter_ns()
            results = model.decide(requests)
            synchronize(device)
            elapsed = time.perf_counter_ns() - start
            if i >= 3:
                samples.append(elapsed)
        assert sum(r["usage"]["input_tokens"] for r in results) == tokens
        error, flips = 0.0, 0
        for result, case in zip(results, batch, strict=True):
            for name, logits in zip(
                case["request"]["questions"], case["logits"], strict=True
            ):
                answer = result["answers"][name]
                got = (
                    [1 - answer["noul"], answer["noul"]]
                    if answer["type"] == "noul"
                    else list(answer["probabilities"].values())
                )
                expected = (torch.tensor(logits) / model.temperature).softmax(-1)
                error = max(error, (torch.tensor(got) - expected).abs().max().item())
                flips += int(torch.tensor(got).argmax() != expected.argmax())
        print(
            "DECIDER_BENCH",
            json.dumps(
                {
                    "engine": engine,
                    "batch": len(batch),
                    "tokens": tokens,
                    "decisions": sum(len(item["markers"]) for item in batch),
                    "ns": samples,
                    "max_dprob": error,
                    "flips": flips,
                }
            ),
            flush=True,
        )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("checkpoint", type=Path)
    p.add_argument("fixture", type=Path)
    p.add_argument("--runs", type=int, default=9)
    p.add_argument("--device", default="cuda", choices=("cuda", "mps", "cpu"))
    p.add_argument(
        "--dtype",
        choices=("bfloat16", "float16", "float32"),
        help="Backbone dtype (default: the package's, BF16 on CUDA, F32 elsewhere)",
    )
    p.add_argument(
        "--engine",
        nargs="+",
        choices=("reference", "packed", "graph"),
        default=["reference", "packed", "graph"],
    )
    fixtures = p.add_mutually_exclusive_group()
    fixtures.add_argument(
        "--long",
        type=Path,
        help="Write and benchmark long inputs, then the packed batch if applicable",
    )
    p.add_argument(
        "--lengths",
        type=int,
        nargs="+",
        choices=range(2048, 262145, 2048),
        help="Exact lengths for --long (default 2048 4096); one length may go to"
        " the backbone's 262,144 positions (Antfly refuses inputs past 40,000"
        " tokens, so 38912 is the last length both engines take)",
    )
    fixtures.add_argument(
        "--extend", type=Path, help="Write the fixture with a fourth, 2048-token state"
    )
    args = p.parse_args()
    if args.lengths and not args.long:
        p.error("--lengths requires --long")
    if (
        args.lengths
        and len(args.lengths) > 1
        and len(args.lengths) * max(args.lengths) > 16384
    ):
        p.error("padded batch exceeds the 16384-token benchmark budget")
    cases = json.loads(args.fixture.read_text())
    if args.dtype:
        from transformers.models.qwen3_5 import modeling_qwen3_5

        load = modeling_qwen3_5.Qwen3_5Model.from_pretrained.__func__
        dtype = getattr(torch, args.dtype)

        def from_pretrained(cls, *a, **kw):
            kw["dtype"] = dtype
            return load(cls, *a, **kw)

        modeling_qwen3_5.Qwen3_5Model.from_pretrained = classmethod(from_pretrained)
    model = Decider(args.checkpoint, device=args.device, fast=False)
    if args.dtype:
        model.readout.to(getattr(torch, args.dtype))
    if args.extend or args.long:
        template = cases[-1]["request"]
        if args.long:
            cases = []
        lengths = (args.lengths or [2048, 4096]) if args.long else [2048]
        for length in lengths:
            request = dict(template)
            prefix = ("We like the product. " * 409 + "It works. ") * (
                length // 2048 - 1
            )
            request["state"] = (
                prefix
                + "We like the product. " * 379
                + "Can you send us a quote for ten more seats?"
            )
            chunk = model.encoder.encode(request)
            assert chunk.length == length, chunk.length
            cases.append(
                {
                    "request": request,
                    "ids": chunk.input_ids.tolist(),
                    "markers": chunk.markers.tolist(),
                    "logits": model.reference_logits([chunk])[0],
                }
            )
        (args.long or args.extend).write_text(json.dumps(cases, indent=2) + "\n")
    for case in cases:
        chunk = model.encoder.encode(case["request"])
        assert (
            chunk.input_ids.tolist() == case["ids"]
            and chunk.markers.tolist() == case["markers"]
        )
    for engine in args.engine:
        benchmark(model, cases, engine, args.runs, args.device)


if __name__ == "__main__":
    main()
