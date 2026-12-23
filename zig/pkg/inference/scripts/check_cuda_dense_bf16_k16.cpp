// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//
// The Q4_0 K16 register tiles (`lib/tile` dense_bf16_projection.cuda_k16_tiles)
// against the staged Q4_0 BF16 tensor-core tiles they replace.
//
//   check_cuda_dense_bf16_k16 <inference_cuda_kernels.fatbin> <dense_bf16_projection_k16.ptx> [gguf offset]
//
// Both staged kernels (split scales | nibbles and GGUF blocks) and the
// activation conversion come from the packaged module, so the comparison
// covers the operands production feeds the tiles. Weights are random Q4_0
// blocks, or blocks read from a checkpoint at `offset`. Every output must
// match bit for bit at each row count and shape, on both weight layouts.
// Prints one CHECK line a case and the best of five launches for each
// kernel, each after a write that evicts its weights from the caches.

#include <cuda.h>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <random>
#include <vector>
#include <time.h>

static void check(CUresult status) {
    if (status != CUDA_SUCCESS) {
        const char *message = nullptr;
        cuGetErrorString(status, &message);
        std::fprintf(stderr, "CUDA error %d: %s\n", int(status), message ? message : "unknown");
        std::exit(1);
    }
}
struct Buffer {
    CUdeviceptr ptr;
    explicit Buffer(size_t size) { check(cuMemAlloc(&ptr, size ? size : 1)); }
    Buffer(const Buffer &) = delete;
    ~Buffer() { cuMemFree(ptr); }
};
static CUfunction entry(CUmodule module, const char *name) {
    CUfunction f;
    check(cuModuleGetFunction(&f, module, name));
    return f;
}
static double now() {
    timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec * 1e3 + t.tv_nsec * 1e-6;
}
static uint16_t half_bits(float f) { // normal, in range
    uint32_t u;
    std::memcpy(&u, &f, 4);
    const uint32_t s = u >> 31, m = u & 0x7fffff;
    uint32_t h = (uint32_t(int((u >> 23) & 255) - 112) << 10) | (m >> 13);
    const uint32_t rem = m & 0x1fff;
    if (rem > 0x1000 || (rem == 0x1000 && (h & 1))) h++;
    return uint16_t((s << 15) | h);
}

int main(int argc, char **argv) {
    if (argc < 3) {
        std::fprintf(stderr, "usage: %s <fatbin> <k16 ptx> [gguf offset]\n", argv[0]);
        return 2;
    }
    check(cuInit(0));
    CUdevice device;
    check(cuDeviceGet(&device, 0));
    CUcontext ctx;
    check(cuDevicePrimaryCtxRetain(&ctx, device));
    check(cuCtxSetCurrent(ctx));
    CUmodule packaged, tiles;
    check(cuModuleLoad(&packaged, argv[1]));
    check(cuModuleLoad(&tiles, argv[2]));
    const CUfunction frozen_packed = entry(packaged, "antfly_linear_q4_0_f32_tc_hmma_bf16"),
                     frozen_raw = entry(packaged, "antfly_linear_gemma4_q4_0_bf16_raw"),
                     to_bf16 = entry(packaged, "antfly_f32_to_bf16"),
                     q4_short = entry(tiles, "antfly_dense_q4_0_bf16_projection_k16_m16n32"),
                     q4_tall = entry(tiles, "antfly_dense_q4_0_bf16_projection_k16_m48n32");
    // Written before every timed launch so no kernel finds its weights cached.
    Buffer flush(size_t(256) << 20);
    struct Shape { unsigned in_dim, out_dim; };
    const Shape shapes[] = {{2816, 2816}, {2816, 704}, {2560, 10240}, {10240, 2560}, {1536, 6144}, {2816, 2112}, {256, 80}, {256, 2560}, {2560, 256}, {256, 1536}};
    // The last three only run on small weights, where a long packet's row tiles can each decode the weight again.
    const unsigned row_counts[] = {2, 3, 15, 16, 17, 28, 35, 47, 48, 49, 64, 79, 101, 127, 1425, 2048, 3481};
    std::mt19937 rng(20261222);
    std::normal_distribution<float> normal(0, 1);
    size_t failures = 0;
    for (const Shape &shape : shapes) {
        const unsigned blocks = shape.in_dim / 32;
        const size_t block_count = size_t(shape.out_dim) * blocks;
        std::vector<uint8_t> raw(block_count * 18), packed(block_count * 18);
        if (argc > 4) {
            std::ifstream model(argv[3], std::ios::binary);
            model.seekg(std::strtoull(argv[4], nullptr, 10));
            model.read(reinterpret_cast<char *>(raw.data()), raw.size());
            if (!model) { std::fprintf(stderr, "short checkpoint read\n"); return 1; }
        } else {
            for (size_t b = 0; b < block_count; ++b) {
                const uint16_t d = half_bits(0.002f + 0.03f * std::fabs(normal(rng)));
                std::memcpy(&raw[b * 18], &d, 2);
                for (int i = 0; i < 16; ++i) raw[b * 18 + 2 + i] = uint8_t(rng());
            }
        }
        for (size_t b = 0; b < block_count; ++b) {
            std::memcpy(&packed[b * 2], &raw[b * 18], 2);
            std::memcpy(&packed[block_count * 2 + b * 16], &raw[b * 18 + 2], 16);
        }
        Buffer d_raw(raw.size()), d_packed(packed.size());
        check(cuMemcpyHtoD(d_raw.ptr, raw.data(), raw.size()));
        check(cuMemcpyHtoD(d_packed.ptr, packed.data(), packed.size()));
        for (unsigned rows : row_counts) {
            if (rows > 127 && size_t(shape.in_dim) * shape.out_dim > (size_t(1) << 20)) continue;
            const unsigned padded = (rows + 47) / 48 * 48;
            std::vector<float> x(size_t(rows) * shape.in_dim);
            // Wide dynamic range, as residual-stream activations have.
            for (auto &v : x) v = normal(rng) * std::exp(3.0f * normal(rng));
            const size_t out_bytes = size_t(rows) * shape.out_dim * 4;
            Buffer d_x(x.size() * 4), d_xb(size_t(padded) * shape.in_dim * 2), d_out(out_bytes);
            check(cuMemcpyHtoD(d_x.ptr, x.data(), x.size() * 4));
            check(cuMemsetD8(d_xb.ptr, 0, size_t(padded) * shape.in_dim * 2));
            {
                unsigned count = unsigned(x.size());
                void *args[] = {&d_xb.ptr, &d_x.ptr, &count};
                check(cuLaunchKernel(to_bf16, (count + 255) / 256, 1, 1, 256, 1, 1, 0, nullptr, args, nullptr));
            }
            unsigned r = rows, k = shape.in_dim, n = shape.out_dim;
            std::vector<float> reference(size_t(rows) * shape.out_dim), got(reference.size());
            // 0, 1: the staged tile on the split and GGUF layouts; 2, 3: the register tiles on the GGUF and split layouts.
            double times[4] = {1e30, 1e30, 1e30, 1e30};
            size_t mismatches[3] = {0, 0, 0};
            for (int which = 0; which < 4; ++which) {
                check(cuMemsetD8(d_out.ptr, 0xff, out_bytes));
                for (int repeat = 0; repeat < 5; ++repeat) {
                    check(cuMemsetD8(flush.ptr, repeat, size_t(256) << 20));
                    check(cuCtxSynchronize());
                    const double t0 = now();
                    if (which >= 2) {
                        CUdeviceptr scales = which == 2 ? d_raw.ptr : d_packed.ptr;
                        CUdeviceptr nibbles = which == 2 ? d_raw.ptr + 2 : d_packed.ptr + block_count * 2;
                        unsigned scale_stride = which == 2 ? 18 : 2, nibble_stride = which == 2 ? 18 : 16;
                        void *args[] = {&d_out.ptr, &d_xb.ptr, &scales, &nibbles, &scale_stride, &nibble_stride, &r, &k, &n};
                        const unsigned height = rows > 16 ? 48 : 16;
                        check(cuLaunchKernel(rows > 16 ? q4_tall : q4_short, ((n + 31) / 32 + 7) / 8, (r + height - 1) / height, 1, 256, 1, 1, 0, nullptr, args, nullptr));
                    } else {
                        void *args[] = {&d_out.ptr, &d_x.ptr, which == 0 ? &d_packed.ptr : &d_raw.ptr, &r, &k, &n};
                        check(cuLaunchKernel(which == 0 ? frozen_packed : frozen_raw, (n + 31) / 32, (r + 63) / 64, 1, 256, 1, 1, 0, nullptr, args, nullptr));
                    }
                    check(cuCtxSynchronize());
                    times[which] = std::min(times[which], now() - t0);
                }
                check(cuMemcpyDtoH(which == 0 ? reference.data() : got.data(), d_out.ptr, out_bytes));
                if (which > 0)
                    for (size_t i = 0; i < got.size(); ++i) mismatches[which - 1] += std::memcmp(&got[i], &reference[i], 4) != 0;
            }
            failures += mismatches[0] + mismatches[1] + mismatches[2];
            std::printf("CHECK rows=%u K=%u N=%u staged_blocks_vs_staged=%zu tiles_blocks_vs_staged=%zu tiles_split_vs_staged=%zu "
                        "ms staged=%.3f staged_blocks=%.3f tiles_blocks=%.3f tiles_split=%.3f\n", rows, k, n,
                        mismatches[0], mismatches[1], mismatches[2], times[0], times[1], times[2], times[3]);
        }
        if (argc > 4) break;
    }
    check(cuModuleUnload(tiles));
    check(cuModuleUnload(packaged));
    check(cuDevicePrimaryCtxRelease(device));
    std::printf("%s mismatches=%zu\n", failures ? "FAILED" : "PASSED", failures);
    return failures ? 1 : 0;
}
