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

"""Check serving SM121 head PTX against independent IEEE F32 PyTorch logits.

Weights and inputs are BF16-rounded exactly as in native projection. This tests
winning-score error and exact suppressed top1, not just a repeated kernel oracle.
Supply the original 0.8B or 4B checkpoint and matching generated PTX.
"""

import argparse
import ctypes as c
import hashlib
import json
import statistics
import time
from pathlib import Path

import torch
from safetensors import safe_open

from check_cuda_recurrent import Driver


def fingerprint(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def prepare_launch(driver, name, pointers, scalars, grid, threads, shared):
    fn = c.c_void_p()
    driver.call(
        "cuModuleGetFunction", c.byref(fn), driver.module, c.c_char_p(name.encode())
    )
    values = [c.c_uint64(t.data_ptr()) for t in pointers]
    values += [c.c_uint32(v) for v in scalars]
    # Both sizes are zero in the pinned generator. These ABI pointers are null.
    values += [c.c_uint64(0), c.c_uint64(0)]
    arguments = (c.c_void_p * len(values))(*[c.addressof(v) for v in values])

    def submit():
        driver.call(
            "cuLaunchKernel",
            fn,
            c.c_uint(grid),
            1,
            1,
            c.c_uint(threads),
            1,
            1,
            c.c_uint(shared),
            c.c_void_p(),
            arguments,
            c.c_void_p(),
        )
        # Keep ctypes' scalar storage alive until the driver copied its arguments.
        return values

    return submit


def timings(arms, rounds):
    samples = {name: [] for name in arms}
    first = {}
    # Event time includes stream idle time if the host cannot keep it occupied.
    for repetition in range(rounds + 1):
        order = list(arms)
        if repetition % 2:
            order.reverse()
        for name in order:
            start, end = (torch.cuda.Event(enable_timing=True) for _ in range(2))
            start.record()
            arms[name]()
            end.record()
            end.synchronize()
            elapsed = start.elapsed_time(end)
            if repetition == 0:
                first[name] = elapsed
            else:
                samples[name].append(elapsed)
    return {
        name: dict(first_ms=first[name], warm_median_ms=statistics.median(values))
        for name, values in samples.items()
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--partial-ptx", type=Path, required=True)
    parser.add_argument("--finish-ptx", type=Path, required=True)
    parser.add_argument(
        "--reference-dir", type=Path, help="optional externally pinned fixed-K partials"
    )
    parser.add_argument("--timing-rounds", type=int, default=0)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--rows", type=int, nargs="+", default=[1, 7, 8, 16, 17, 21, 64, 65, 85, 128]
    )
    args = parser.parse_args()
    if (
        args.output.exists()
        or args.timing_rounds < 0
        or any(n < 1 or n > 128 for n in args.rows)
    ):
        parser.error("output must be new and every row count must be in 1..128")
    torch.set_num_threads(4)
    torch.set_float32_matmul_precision("highest")
    torch.backends.cuda.matmul.allow_tf32 = False
    torch.cuda.init()
    assert torch.cuda.get_device_capability() == (12, 1)
    assert torch.cuda.current_stream().cuda_stream == 0
    config = json.loads((args.model_dir / "config.json").read_text())
    tied = config.get("tie_word_embeddings") or config.get("text_config", {}).get(
        "tie_word_embeddings"
    )
    candidates = {}
    for path in sorted(args.model_dir.glob("*.safetensors")):
        with safe_open(str(path), framework="pt", device="cpu") as source:
            for key in source.keys():
                if key.endswith("lm_head.weight") or (
                    tied and key.endswith("embed_tokens.weight")
                ):
                    candidates[key] = (path, source.get_tensor(key))
    keys = [key for key in candidates if key.endswith("lm_head.weight")]
    if not keys:
        keys = [key for key in candidates if key.endswith("embed_tokens.weight")]
    assert len(keys) == 1, keys
    key = keys[0]
    path, host = candidates[key]
    vocab, hidden = host.shape
    assert vocab == 248320 and hidden in (1024, 2560) and host.dtype == torch.bfloat16
    text = config.get("text_config", config)
    assert text["hidden_size"] == hidden and text["vocab_size"] == vocab
    catalog = (
        Path(__file__).resolve().parents[2]
        / "src/ops/cuda/generated/standalone_programs.json"
    )
    profiles = {item["file"]: item for item in json.loads(catalog.read_text())}
    weight = host.cuda().contiguous()
    unchanged_weight = weight.clone()
    reference_weight = weight.float()
    cold_load_ms = {}

    def load_image(path, spec):
        start = time.perf_counter()
        driver = Driver(path)
        cold_load_ms[path.name] = (time.perf_counter() - start) * 1e3
        return driver, spec

    def load(path, family):
        spec = profiles[path.name]
        assert spec["family"] == family
        if family != "projection_top1_finish":
            assert spec["hidden"] in (0, hidden) and spec["wide"] == vocab
        return load_image(path, spec)

    wide = load(args.partial_ptx, "projection_top1_partial")
    finish, finish_spec = load(args.finish_ptx, "projection_top1_finish")
    # Reference PTXs are recovered from the documented fixed-K commit.
    reference_hashes = {
        1024: "41210d0d65426e2aa30a990429637b3d0e55a10fd08623a13fb84c541e09b794",
        2560: "15220f8d6e8093206684991f06d627a94d52cfd06643c271a75023adb2405c44",
    }
    fixed = None
    if args.reference_dir:
        ref = args.reference_dir / f"projection_top1_bf16_k{hidden}_n248320_partial.ptx"
        if fingerprint(ref) != reference_hashes[hidden]:
            raise ValueError(f"Unexpected fixed-K image digest: {ref.name}")
        fixed = load_image(
            ref, dict(wide[1], hidden=hidden, entry="lighton_head_top1_partial")
        )
    records = []
    tiles = (vocab + 255) // 256
    for rows in args.rows:
        torch.manual_seed(714 + rows)
        x = (torch.randn(rows * hidden + 1, device="cuda") * 0.3)[1:].reshape(
            rows, hidden
        )
        if rows > 1:
            x[-1].zero_()
        original = x.clone()
        expected_logits = x.bfloat16().float() @ reference_weight.T
        winners = expected_logits.argmax(dim=1).tolist()
        for suppressed in [
            [],
            sorted(set(winners + [0, 2, 17, vocab - 1, -1, 300000])),
        ]:
            suppress = torch.tensor(suppressed, device="cuda", dtype=torch.int32)
            logits = expected_logits.clone()
            valid = [token for token in suppressed if 0 <= token < vocab]
            logits[:, valid] = float("-inf")
            expected = torch.argmax(logits, dim=1).to(torch.int32)
            peak = logits.max(dim=1).values
            cases, arms = {}, {}

            def prepare_partial(name, image):
                driver, spec = image
                values = torch.full((rows * tiles + 32,), 123456.0, device="cuda")
                ids = torch.full(
                    (rows * tiles + 32,), 123456, device="cuda", dtype=torch.int32
                )
                bank = torch.full(
                    (rows + 33,), 123456, device="cuda", dtype=torch.int32
                )
                partial = values[16:-16].reshape(rows, tiles)
                indices = ids[16:-16].reshape(rows, tiles)
                output = bank[17:-16]
                partial_launch = prepare_launch(
                    driver,
                    spec["entry"],
                    [x, weight, partial, indices, suppress],
                    [rows, len(suppressed)] + ([hidden] if spec["hidden"] == 0 else []),
                    tiles,
                    spec["threads"],
                    spec["shared"],
                )
                finish_launch = prepare_launch(
                    finish,
                    finish_spec["entry"],
                    [partial, indices, output],
                    [],
                    rows,
                    finish_spec["threads"],
                    finish_spec["shared"],
                )

                def submit():
                    partial_launch()
                    finish_launch()

                arms[name] = submit
                cases[name] = (partial, output, values, ids, bank)

            prepare_partial("wide", wide)
            if fixed:
                prepare_partial("fixed", fixed)

            def dense():
                # Same BF16 operands, F32 destination and GPU top1 as the
                # native cuBLASLt projection. This is a library control.
                scores = torch.mm(x.bfloat16(), weight.T, out_dtype=torch.float32)
                if valid:
                    scores[:, valid] = float("-inf")
                return torch.argmax(scores, dim=1).to(torch.int32)

            arms["dense_torch"] = dense
            measurements = (
                timings(arms, args.timing_rounds) if args.timing_rounds else {}
            )
            assert torch.equal(dense(), expected), ("dense", hidden, rows, suppressed)
            for name, (partial, output, values, ids, bank) in cases.items():
                arms[name]()
                torch.cuda.synchronize()
                error = float((partial.max(dim=1).values - peak).abs().max())
                assert error <= 2e-4, (hidden, rows, name, suppressed, error)
                assert torch.equal(output, expected), (
                    hidden,
                    rows,
                    name,
                    output.tolist(),
                    expected.tolist(),
                )
                for guarded, leading in [(values, 16), (ids, 16), (bank, 17)]:
                    assert bool(torch.all(guarded[:leading] == 123456))
                    assert bool(torch.all(guarded[-16:] == 123456))
                records.append(
                    dict(
                        rows=rows,
                        program=name,
                        suppressed=suppressed,
                        exact_tokens=True,
                        max_abs_winning_score=error,
                        output_alignment=output.data_ptr() % 16,
                        input_alignment=x.data_ptr() % 16,
                        timings=measurements,
                    )
                )
            if fixed:
                candidate, reference = cases["wide"], cases["fixed"]
                assert torch.equal(
                    candidate[0].view(torch.int32), reference[0].view(torch.int32)
                )
                assert torch.equal(candidate[3], reference[3]) and torch.equal(
                    candidate[1], reference[1]
                )
            assert torch.equal(x.view(torch.int32), original.view(torch.int32))
    assert torch.equal(weight.view(torch.int16), unchanged_weight.view(torch.int16))
    report = dict(
        status="ok",
        hidden=hidden,
        vocab=vocab,
        exact_fixed_partials=bool(fixed),
        fixed_reference_sha256=reference_hashes[hidden] if fixed else None,
        cold_module_load_ms=cold_load_ms,
        scope="Independent IEEE F32 PyTorch logits with original BF16 operands; exact top1 and unchanged 2e-4 winning-score budget, readonly/canaries. No throughput claim.",
        gpu=torch.cuda.get_device_name(),
        torch_version=torch.__version__,
        checkpoint_file=path.name,
        checkpoint_file_sha256=fingerprint(path),
        weight_key=key,
        partial_ptx_sha256=fingerprint(args.partial_ptx),
        finish_ptx_sha256=fingerprint(args.finish_ptx),
        checker_sha256=fingerprint(Path(__file__)),
        cases=records,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(f"Independent head oracle passed {len(records)} real-checkpoint cases")


if __name__ == "__main__":
    main()
