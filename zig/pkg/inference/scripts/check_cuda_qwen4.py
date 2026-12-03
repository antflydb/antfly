# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Check the shipped Qwen4 CUDA PTX against independent CPU oracles."""

import ctypes
import json
from pathlib import Path

import torch
from benchmark_cuda_gqa_decode_splitk_online_prototype import Cuda, ptr


def stream_cases(check):
    rng = torch.Generator().manual_seed(33626)
    for rows, streams, width in [(1, 2, 1), (3, 4, 129), (2, 3, 1025)]:
        shape = (rows, streams, width)
        normalized, residual, gates = (
            torch.randn(shape, generator=rng) for _ in range(3)
        )
        update = torch.randn(rows, width, generator=rng)
        inject = torch.randn(rows, streams, generator=rng)
        inject[0, 0] = 0
        gates[:, 0, 0] = -100
        gates[:, 1, 0] = 100
        tiles = (width + 127) // 128
        mixed = (normalized.double() * gates.double().sigmoid()).mean(dim=1)
        check(
            "antfly_stream_gated_mean_f32",
            [normalized, gates],
            shape,
            (rows + 1, tiles, 1),
            mixed.float(),
        )
        scattered = (
            residual.double()
            + update.double()[:, None, :] * (2 * inject.double().sigmoid())[:, :, None]
        )
        check(
            "antfly_stream_gated_add_f32",
            [residual, update, inject],
            shape,
            (rows + 1, tiles, streams + 1),
            scattered.float(),
        )


def mask_reference(scores, members, tails, cells, budget):
    mask = torch.full((len(scores), cells), -torch.inf, dtype=torch.float16)
    for row, values in enumerate(scores.tolist()):
        # Sorting by pool ID breaks ties independently of the GPU radix schedule.
        live = sorted(
            (i for i, s in enumerate(values) if s >= 0), key=lambda i: (-values[i], i)
        )
        ids = members[live[:budget]].flatten().tolist() + tails[row].tolist()
        for cell in ids:
            if 0 <= cell < cells:
                mask[row, cell] = 0
    return mask


def pooled_cases(check, pools, size, heads, dim):
    rows = 4
    cells = pools * size + size - 1
    rng = torch.Generator().manual_seed(126)
    members_and_tail = torch.randperm(cells, generator=rng, dtype=torch.int32)
    members = members_and_tail[: pools * size].reshape(pools, size).clone()
    tail = members_and_tail[pools * size :].repeat(rows, 1)
    tail[0, -1] = cells  # tail-only decode
    tail[1, :] = cells
    members[-1] = cells  # padded pool, even if its representative is missing

    # Two planes per physical cache row, with unrelated data in the second.
    cache = torch.randn(cells, 2 * dim, generator=rng)
    means = torch.zeros(pools, dim)
    means[:-1] = cache[members[:-1].long(), :dim].double().mean(dim=1).float()
    check(
        "antfly_indexed_block_mean_f32",
        [cache, members],
        (pools, size, cells, dim, 2 * dim),
        (pools + 1, (dim + 127) // 128, 1),
        means,
    )

    # Q and representative K are the outputs of the indexer's norm and RoPE.
    # Give K the physical cache stride and a nonzero plane offset.
    query = torch.randn(rows, heads, dim, generator=rng)
    reps = members[:, 0].contiguous()
    visibility = torch.zeros(rows, pools, dtype=torch.float16)
    visibility[0] = -torch.inf
    visibility[1, 2:] = -torch.inf
    visibility[2, ::2] = -torch.inf
    dots = torch.einsum(
        "rhd,pd->rph", query.double(), cache[reps[:-1].long(), dim:].double()
    )
    expected = torch.full((rows, pools), -torch.inf)
    expected[:, :-1] = (dots.relu().sum(dim=-1) / dim**0.5).float()
    expected += visibility
    actual_scores = check(
        "antfly_pooled_relu_dot_f32_warp32",
        [query, cache.flatten()[dim:], reps, visibility],
        (rows, pools, heads, dim, cells, 2 * dim),
        ((rows * pools + 3) // 4 + 1, 1, 1),
        expected,
    )

    # Ties span multiple tiles of candidates. Row zero sees no pools,
    # row one has fewer visible pools than the budget. The other rows prune.
    tied = torch.arange(pools).remainder(3).float().repeat(rows, 1) + visibility
    # Adjacent F32 values force selection down to the last radix pass.
    near = (0x3F800000 + torch.arange(pools, dtype=torch.int32)).view(torch.float32)
    for scores, reference in [
        (actual_scores, expected),
        (tied, tied),
        (visibility.float(), visibility.float()),
        (near + visibility, near + visibility),
    ]:
        scores[:, -1] = reference[:, -1] = -torch.inf
        for budget in [0, 1, 16, pools // 2, pools, pools + 1]:
            mask = mask_reference(reference, members, tail, cells, budget)
            check(
                "antfly_top_block_tail_mask_f16_block128",
                [scores, members, tail],
                (rows, pools, size, cells, budget),
                (rows + 1, 1, 1),
                mask,
            )


def main():
    root = Path(__file__).resolve().parents[1] / "src/ops/cuda"
    specs = json.loads((root / "generated/standalone_programs.json").read_text())
    cuda = Cuda(require_sm89=False)
    checks = 0
    try:
        functions = {}
        for spec in specs:
            if spec["family"] in ("gated_residual_streams_f32", "pooled_key_selection"):
                module = cuda.load_module(root / spec["file"])
                functions.update(
                    (name, (cuda.function(module, name), spec["threads"]))
                    for name in spec["exports"]
                )

        def check(name, inputs, params, grid, expected):
            nonlocal checks
            allocations = []
            try:

                def upload(data):
                    pointer = cuda.alloc(max(len(data), 1))
                    allocations.append(pointer)
                    if data:
                        cuda.upload(pointer, data)
                    return pointer

                args = [ptr(upload(t.contiguous().numpy().tobytes())) for t in inputs]
                # Check both ends of the output, including over-dispatched blocks.
                guard = b"\xa5" * 64
                size = expected.numel() * expected.element_size()
                output = upload(guard + b"\xff" * size + guard)
                args.extend(
                    [ptr(output + len(guard)), (ctypes.c_uint32 * len(params))(*params)]
                )
                function, threads = functions[name]
                cuda.launch(function, grid, (threads, 1, 1), args)
                cuda.synchronize()
                got = cuda.download(output, size + 2 * len(guard))
                if not (got.startswith(guard) and got.endswith(guard)):
                    raise AssertionError(f"{name} overwrote its guard")
                actual = torch.frombuffer(
                    bytearray(got[len(guard) : -len(guard)]), dtype=expected.dtype
                ).reshape_as(expected)
                atol, rtol = (0, 0) if expected.dtype == torch.float16 else (3e-5, 3e-6)
                torch.testing.assert_close(actual, expected, atol=atol, rtol=rtol)
                checks += 1
                return actual
            finally:
                for pointer in allocations:
                    cuda.free(pointer)

        stream_cases(check)
        pooled_cases(check, pools=71, size=3, heads=4, dim=97)
        pooled_cases(check, pools=521, size=4, heads=8, dim=128)
        # Before the first complete block, only valid tail cells are visible.
        check(
            "antfly_top_block_tail_mask_f16_block128",
            [
                torch.empty(0),
                torch.empty(0, dtype=torch.int32),
                torch.tensor([3, 0, 4], dtype=torch.int32),
            ],
            (1, 0, 4, 4, 128),
            (1, 1, 1),
            torch.tensor([[0, -torch.inf, -torch.inf, 0]], dtype=torch.float16),
        )
        print(
            f"{checks} numerical and guard checks passed on {cuda.device_name} (SM {cuda.compute_capability})."
        )
    finally:
        cuda.close()


if __name__ == "__main__":
    main()
