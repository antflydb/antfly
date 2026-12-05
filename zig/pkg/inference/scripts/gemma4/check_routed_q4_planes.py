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

"""Check native CUDA Q4 expert-plane packing and projection against a Q4_0 GGUF."""

import argparse
import ctypes as ct
import math
from pathlib import Path

import numpy as np

Ptr = ct.c_uint64
U32 = ct.c_uint32
Size = ct.c_size_t
MATRIX = 2816 * 704 // 32 * 18
EXPERTS = 128


class Driver:
    def __init__(self, image):
        self.lib = ct.CDLL("libcuda.so.1")
        self.buffers = []
        self.check(self.lib.cuInit(0))
        context = ct.c_void_p()
        self.check(self.lib.cuDevicePrimaryCtxRetain(ct.byref(context), 0))
        self.check(self.lib.cuCtxSetCurrent(context))
        self.module = ct.c_void_p()
        self.check(self.lib.cuModuleLoad(ct.byref(self.module), bytes(image)))

    @staticmethod
    def check(result):
        if result:
            raise RuntimeError(f"CUDA returned {result}")

    def allocate(self, size):
        device = Ptr()
        self.check(self.lib.cuMemAlloc_v2(ct.byref(device), Size(size)))
        self.buffers.append(device)
        return device

    def upload(self, data):
        device = self.allocate(data.nbytes)
        self.check(
            self.lib.cuMemcpyHtoD_v2(
                device, ct.c_void_p(data.ctypes.data), Size(data.nbytes)
            )
        )
        return device

    def download(self, data, device):
        self.check(
            self.lib.cuMemcpyDtoH_v2(
                ct.c_void_p(data.ctypes.data), device, Size(data.nbytes)
            )
        )

    def launch(self, name, grid, threads, *args):
        handle = ct.c_void_p()
        self.check(
            self.lib.cuModuleGetFunction(ct.byref(handle), self.module, name.encode())
        )
        params = (ct.c_void_p * len(args))(*(ct.addressof(arg) for arg in args))
        self.check(
            self.lib.cuLaunchKernel(handle, *grid, *threads, 0, None, params, None)
        )

    def close(self):
        for buffer in reversed(self.buffers):
            self.check(self.lib.cuMemFree_v2(buffer))
        self.check(self.lib.cuModuleUnload(self.module))
        self.check(self.lib.cuDevicePrimaryCtxRelease_v2(0))


def read_banks(model, gate_up_offset, down_offset):
    with model.open("rb") as stream:
        stream.seek(gate_up_offset)
        paired = np.fromfile(
            stream, dtype=np.uint8, count=EXPERTS * 2 * MATRIX
        ).reshape(EXPERTS, 2, MATRIX)
        stream.seek(down_offset)
        down = np.fromfile(stream, dtype=np.uint8, count=EXPERTS * MATRIX).reshape(
            EXPERTS, MATRIX
        )
    return paired, down


def cpu_dot(weight, x):
    scale = weight[:, :2].copy().view("<f2").ravel().astype(np.float64)
    scale *= x[:, :2].copy().view("<f2").ravel().astype(np.float64)
    nibbles = (
        np.concatenate((weight[:, 2:] & 15, weight[:, 2:] >> 4), axis=1).astype(
            np.int32
        )
        - 8
    )
    return np.dot(
        scale, (nibbles * x[:, 4:].view(np.int8).astype(np.int32)).sum(axis=1)
    )


def verify_scope(gpu, scope, paired, down):
    rng = np.random.default_rng(78177)
    layout = {"gate_up": [0, 1], "down": [2], "both": [0, 1, 2]}[scope]
    bank_stride = len(layout) * MATRIX
    bank = gpu.allocate(EXPERTS * bank_stride)
    device_pair = gpu.upload(paired)
    device_down = gpu.upload(down)
    plane = {}
    for slot, proj in enumerate(layout):
        cols, blocks = (2816, 22) if proj == 2 else (704, 88)
        src = device_down if proj == 2 else Ptr(device_pair.value + proj * MATRIX)
        plane[proj] = Ptr(bank.value + slot * MATRIX)
        src_stride = MATRIX if proj == 2 else 2 * MATRIX
        gpu.launch(
            "antfly_pack_routed_q4_0_planes8",
            ((cols // 8 * blocks + 7) // 8, EXPERTS, 1),
            (256, 1, 1),
            plane[proj],
            src,
            Size(bank_stride),
            Size(src_stride),
            U32(cols),
            U32(blocks),
        )

    packed = np.empty((EXPERTS, len(layout), MATRIX), dtype=np.uint8)
    gpu.download(packed, bank)
    for slot, proj in enumerate(layout):
        cols, blocks = (2816, 22) if proj == 2 else (704, 88)
        original = down if proj == 2 else paired[:, proj]
        source = original.reshape(EXPERTS, cols // 8, 8, blocks, 18).transpose(
            0, 1, 3, 2, 4
        )
        payload = cols * blocks * 16
        for begin, end, lo, hi in [(0, payload, 2, 18), (payload, MATRIX, 0, 2)]:
            dest = packed[:, slot, begin:end].reshape(
                EXPERTS, cols // 8, blocks, 8, hi - lo
            )
            if not np.array_equal(dest, source[..., lo:hi]):
                raise ValueError(f"layout mismatch at projection {proj}")
    del packed
    routes = rng.permutation(EXPERTS * 29).astype(np.uint32).reshape(EXPERTS, 29)
    tags = np.full((EXPERTS * 2 + 1, 16), 0xFFFFFFFF, dtype=np.uint32)
    tags[:-1].reshape(EXPERTS, 32)[:, :29] = (
        routes * 256 + np.arange(EXPERTS, dtype=np.uint32)[:, None]
    )
    tiles = gpu.upload(tags)
    for is_down in [False, True]:
        if (2 if is_down else 0) not in layout:
            continue
        cols, blocks = (2816, 22) if is_down else (704, 88)
        rows = routes.size // 8
        x = rng.integers(
            0, 256, size=(routes.size if is_down else rows, blocks, 36), dtype=np.uint8
        )
        x[:, :, :2] = (
            rng.uniform(0.007, 0.025, size=x.shape[:2])
            .astype("<f2")
            .view(np.uint8)
            .reshape(*x.shape[:2], 2)
        )
        activations = gpu.upload(x)
        output = np.full((routes.size, cols), np.nan, dtype=np.float32)
        dst = gpu.upload(output)
        dimensions = [U32(rows), U32(8), U32(blocks * 32), U32(cols)]
        if is_down:
            name = "antfly_routed_down_q4_0_planes8_q8_1_mma16x16_f32"
            args = [dst, activations, plane[2], tiles, Size(bank_stride), *dimensions]
        else:
            name = "antfly_routed_gate_up_q4_0_planes8_q8_1_mma16x16_f32"
            args = [
                dst,
                activations,
                plane[0],
                plane[1],
                tiles,
                Size(bank_stride),
                Size(bank_stride),
                *dimensions,
                U32(1),
            ]
        gpu.launch(name, (len(tags), cols // 64, 1), (32, 4, 1), *args)
        gpu.download(output, dst)
        if not np.isfinite(output).all():
            raise ValueError(f"{name} left nonfinite output")
        weights = (down[:, None] if is_down else paired).reshape(
            EXPERTS, -1, cols, blocks, 18
        )
        reference, errors = [], []
        for expert in range(EXPERTS):
            for route in routes[expert, [0, 14, 28]]:
                row = x[route if is_down else route // 8]
                for col in (0, 1, cols // 2, cols - 1):
                    value = cpu_dot(weights[expert, 0, col], row)
                    if not is_down:
                        gelu = (
                            0.5
                            * value
                            * (
                                1
                                + math.tanh(
                                    0.7978845608028654 * (value + 0.044715 * value**3)
                                )
                            )
                        )
                        value = gelu * cpu_dot(weights[expert, 1, col], row)
                    reference.append(value)
                    errors.append(float(output[route, col]) - value)
        rel = np.linalg.norm(errors) / np.linalg.norm(reference)
        if rel >= 2e-5:
            raise ValueError(f"projection relative L2 {rel}")
        print(
            f"{scope},{name},{bank_stride * EXPERTS},{len(errors)},{rel:.9g},{max(map(abs, errors)):.9g}",
            flush=True,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("module", type=Path)
    parser.add_argument("gguf", type=Path)
    parser.add_argument("--gate-up-offset", type=int, required=True)
    parser.add_argument("--down-offset", type=int, required=True)
    args = parser.parse_args()
    paired, down = read_banks(args.gguf, args.gate_up_offset, args.down_offset)
    print("scope,kernel,verified_packed_bytes,fp64_samples,relative_l2,max_abs")
    for scope in ("down", "gate_up", "both"):
        gpu = Driver(args.module)
        try:
            verify_scope(gpu, scope, paired, down)
        finally:
            gpu.close()


if __name__ == "__main__":
    main()
