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

"""Check the shipped Qwen4 CUDA PTX against independent CPU oracles."""

import argparse
import ctypes
import json
from pathlib import Path
from statistics import median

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

        # Upstream's merged projection is [down | inject] for every token.
        down = torch.full((rows, 5), 12.0)
        packed = torch.cat((down, inject), dim=1)
        check(
            "antfly_stream_gated_add_strided_f32",
            [residual, update, (packed, down.size(1))],
            (*shape, packed.stride(0)),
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
    reps = members[:, -1].contiguous()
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
        [query, (cache, dim), reps, visibility],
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


def multistream_case(check):
    # Global raw rows 0..3 and 4..7 belong to distinct streams. Both masks
    # address local cells 0..3. The padded pool uses a real, invisible dummy.
    members = torch.tensor([[0, 1], [4, 5]], dtype=torch.int32)
    cache = torch.full((8, 2), -99.0)
    cache[:, 0] = torch.arange(8, dtype=torch.float32) * 2
    means = check(
        "antfly_indexed_block_mean_f32",
        [cache, members],
        (2, 2, 8, 1, 2),
        (2, 1, 1),
        torch.tensor([[1.0], [9.0]]),
    )
    reps = torch.tensor([1, 5, 0], dtype=torch.int32)
    cache[reps[:2].long(), 1] = means.flatten()
    hidden = -torch.inf
    visibility = torch.tensor(
        [[0, hidden, hidden], [hidden, 0, hidden]], dtype=torch.float16
    )
    scores = check(
        "antfly_pooled_relu_dot_f32_warp32",
        [torch.ones(2, 1, 1), (cache, 1), reps, visibility],
        (2, 3, 1, 1, 8, 2),
        (2, 1, 1),
        torch.tensor([[1, hidden, hidden], [hidden, 9, hidden]]),
    )
    local = torch.tensor([[0, 1], [0, 1], [4, 4]], dtype=torch.int32)
    tails = torch.tensor([[4], [2]], dtype=torch.int32)
    check(
        MASK,
        [scores, local, tails],
        (2, 3, 2, 4, 1),
        (2, 1, 1),
        torch.tensor([[0, 0, hidden, hidden], [0, 0, 0, hidden]], dtype=torch.float16),
    )


MASK = "antfly_top_block_tail_mask_f16_block128"
HIST = "antfly_pool_score_histogram_radix256"
CUTOFF = "antfly_pool_score_cutoff_radix256"
SCATTER = "antfly_top_block_tail_scatter_f16_block128"


def tile_count(pools):
    return max(1, min(128, (pools + 255) // 256))


def wide_launches(buffers, params, scratch):
    scores, members, tail, output = buffers
    rows, pools, _, _, keep = params
    tiles = tile_count(pools)
    prune = 0 < keep < pools
    for shift in (24, 16, 8, 0) if prune else (24,):
        shape = (*params, tiles, shift)
        yield HIST, (tiles, rows, 1), [scores, scratch, output], shape
        if prune:
            yield CUTOFF, (rows, 1, 1), [scratch], shape
    yield SCATTER, (tiles, rows, 1), [scores, members, tail, scratch, output], shape


def long_mask_cases(check):
    pools, size = 32771, 2
    cells = pools * size + 1
    members = torch.arange(pools * size, dtype=torch.int32).reshape(pools, size)
    tails = torch.tensor([[cells - 1]], dtype=torch.int32)
    ids = torch.arange(pools)
    scores = (0x3F800000 + ids.remainder(5).int()).view(torch.float32)
    scores[::11] = -torch.inf
    scores[::17] = -0.0
    scores[::29] = torch.inf
    scores[::37] = torch.nan
    for keep in (127, pools // 2, pools - 1):
        row = scores.unsqueeze(0)
        check(
            MASK,
            [row, members, tails],
            (1, pools, size, cells, keep),
            (1, 1, 1),
            mask_reference(row, members, tails, cells, keep),
        )


def make_launch(cuda, functions, name, grid, buffers, params):
    function, threads = functions[name]
    args = [*(ptr(addr) for addr in buffers), (ctypes.c_uint32 * len(params))(*params)]
    return lambda: cuda.launch(function, grid, (threads, 1, 1), args)


def benchmark_mask(cuda, functions):
    # Same resident inputs and output for each schedule. Include every stage.
    for pools in (1024, 4096, 8192, 16384, 65536):
        cells = 4 * pools
        scores = ((torch.arange(pools) * 101) % 773).float()
        members = torch.arange(cells, dtype=torch.int32)
        tail = torch.full((3,), cells, dtype=torch.int32)
        buffers = []
        try:
            for tensor in (scores, members, tail):
                data = tensor.numpy().tobytes()
                buffers.append(cuda.alloc(len(data)))
                cuda.upload(buffers[-1], data)
            buffers.append(cuda.alloc(cells * 2))
            workspace = cuda.alloc((2 + 256 * tile_count(pools)) * 4)
            buffers.append(workspace)
            for keep in (0, 128, pools):
                params = (1, pools, 4, cells, keep)
                direct = make_launch(
                    cuda, functions, MASK, (1, 1, 1), buffers[:4], params
                )
                stages = [
                    make_launch(cuda, functions, *step)
                    for step in wide_launches(buffers[:4], params, workspace)
                ]

                def tiled(stages=stages):
                    for stage in stages:
                        stage()

                direct()
                cuda.synchronize()
                reference = cuda.download(buffers[3], cells * 2)
                tiled()
                cuda.synchronize()
                assert cuda.download(buffers[3], cells * 2) == reference
                samples = {direct: [], tiled: []}
                for pair in ((direct, tiled), (tiled, direct)) * 3:
                    for run in pair:
                        samples[run].append(cuda.time(32, run))
                print(
                    f"{pools} pools, keep {keep}: single {median(samples[direct]):.1f} us, "
                    f"parallel {median(samples[tiled]):.1f} us"
                )
        finally:
            for address in buffers:
                cuda.free(address)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--benchmark-mask", action="store_true")
    options = parser.parse_args()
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

                buffers = []
                for item in inputs:
                    tensor, offset = item if isinstance(item, tuple) else (item, 0)
                    address = upload(tensor.contiguous().numpy().tobytes())
                    buffers.append(address + offset * tensor.element_size())
                # Check both ends of the output, including over-dispatched blocks.
                guard = b"\xa5" * 64
                size = expected.numel() * expected.element_size()
                output = upload(guard + b"\xff" * size + guard)
                buffers.append(output + len(guard))
                steps = [[(name, grid, buffers, params)]]
                if name == MASK:
                    rows, pools, _, _, keep = params
                    scratch_size = (
                        4 * rows * (2 + 256 * tile_count(pools))
                        if 0 < keep < pools
                        else 0
                    )
                    scratch = upload(guard + bytes(scratch_size) + guard)
                    steps.append(
                        list(
                            wide_launches(
                                buffers,
                                params,
                                scratch + len(guard) if scratch_size else 0,
                            )
                        )
                    )
                for schedule in steps:
                    cuda.upload(output, guard + b"\xff" * size + guard)
                    for step in schedule:
                        make_launch(cuda, functions, *step)()
                    cuda.synchronize()
                    got = cuda.download(output, size + 2 * len(guard))
                    if not (got.startswith(guard) and got.endswith(guard)):
                        raise AssertionError(f"{name} overwrote its guard")
                    actual = torch.frombuffer(
                        bytearray(got[len(guard) : -len(guard)]), dtype=expected.dtype
                    ).reshape_as(expected)
                    atol, rtol = (
                        (0, 0) if expected.dtype == torch.float16 else (3e-5, 3e-6)
                    )
                    torch.testing.assert_close(actual, expected, atol=atol, rtol=rtol)
                    checks += 1
                if name == MASK:
                    raw = cuda.download(scratch, scratch_size + 2 * len(guard))
                    assert raw.startswith(guard) and raw.endswith(guard), (
                        "radix workspace overrun"
                    )
                return actual
            finally:
                for pointer in allocations:
                    cuda.free(pointer)

        stream_cases(check)
        multistream_case(check)
        long_mask_cases(check)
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
        if options.benchmark_mask:
            benchmark_mask(cuda, functions)
    finally:
        cuda.close()


if __name__ == "__main__":
    main()
