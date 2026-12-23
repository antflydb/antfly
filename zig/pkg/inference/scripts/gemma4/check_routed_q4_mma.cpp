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
// Run against the packaged CUDA module and the Q4_0 checkpoint. The two
// offsets select layer-zero gate/up and down bank data from its GGUF catalog.
#include <cuda.h>
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fstream>
#include <numeric>
#include <random>
#include <vector>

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
    explicit Buffer(size_t size) { check(cuMemAlloc(&ptr, size)); }
    Buffer(const Buffer &) = delete;
    ~Buffer() { cuMemFree(ptr); }
};

static CUfunction entry(CUmodule module, const char *name) {
    CUfunction f;
    check(cuModuleGetFunction(&f, module, name));
    return f;
}

static bool verify(CUmodule module, std::ifstream &model, uint64_t offset, bool paired) {
    const unsigned experts = 128, tile = 4096, top_k = 8;
    unsigned width = paired ? 2816 : 704, columns = paired ? 704 : 2816, activation = 1;
    const size_t matrix_bytes = size_t(columns) * (width / 32) * 18;
    size_t stride = matrix_bytes * (paired ? 2 : 1);
    std::vector<uint8_t> host_weights(stride * experts);
    model.seekg(offset);
    if (!model.read(reinterpret_cast<char *>(host_weights.data()), host_weights.size())) return false;
    Buffer bank(host_weights.size());
    check(cuMemcpyHtoD(bank.ptr, host_weights.data(), host_weights.size()));
    CUdeviceptr second = bank.ptr + matrix_bytes;
    CUfunction pack = entry(module, "antfly_group_routes_u32_tile4096_pad16");
    CUfunction control = entry(module, paired ? "antfly_gemma4_a4b_q4_0_gate_up_rows_q8_1_f32"
                                             : "antfly_gemma4_a4b_q4_0_down_rows_q8_1_f32");
    CUfunction candidate = entry(module, paired ? "antfly_routed_gate_up_q4_0_q8_1_mma16x8_f32"
                                               : "antfly_routed_down_q4_0_q8_1_mma16x8_f32");
    std::mt19937 rng(17);
    for (unsigned rows : {256u, 511u, 512u, 513u, 870u, 3750u}) {
        unsigned routes = rows * top_k;
        unsigned groups = (routes + tile - 1) / tile;
        unsigned tiles = (routes + groups * experts * 15 + 15) / 16;
        std::vector<uint32_t> ids(routes), order(tiles * 16);
        std::vector<uint8_t> input(size_t(paired ? rows : routes) * (width / 32) * 36);
        for (size_t i = 0; i < input.size(); i += 36) {
            const uint16_t scale = uint16_t(0x2000u + rng() % 0x1000u);
            std::memcpy(&input[i], &scale, sizeof(scale));
            for (unsigned j = 4; j < 36; ++j) input[i + j] = uint8_t(rng());
        }
        Buffer x(input.size()), raw(routes * 4), packed(order.size() * 4);
        check(cuMemcpyHtoD(x.ptr, input.data(), input.size()));
        size_t count = size_t(routes) * columns;
        Buffer y(count * 4);
        std::vector<uint32_t> reference(count), actual(count), permutation(experts);
        std::iota(permutation.begin(), permutation.end(), 0);
        for (bool skewed : {false, true}) {
            for (unsigned row = 0; row < rows; ++row) {
                if (!skewed) std::shuffle(permutation.begin(), permutation.end(), rng);
                for (unsigned k = 0; k < top_k; ++k) ids[row * top_k + k] = skewed ? k : permutation[k];
            }
            check(cuMemcpyHtoD(raw.ptr, ids.data(), ids.size() * 4));
            void *pack_args[] = {&raw.ptr, &packed.ptr, &routes};
            check(cuLaunchKernel(pack, groups, 1, 1, 256, 1, 1, 0, nullptr, pack_args, nullptr));
            check(cuMemcpyDtoH(order.data(), packed.ptr, order.size() * 4));
            std::vector<bool> seen(routes, false);
            for (size_t i = 0; i < order.size(); ++i) {
                if (order[i] == UINT32_MAX) continue;
                const unsigned route = order[i] >> 8, expert = order[i] & 255;
                if (route >= routes || seen[route] || ids[route] != expert || (order[i & ~size_t(15)] & 255) != expert) return false;
                seen[route] = true;
            }
            if (std::count(seen.begin(), seen.end(), true) != routes) return false;
            for (bool use_mma : {false, true}) {
                CUdeviceptr table = use_mma ? packed.ptr : raw.ptr;
                unsigned k = top_k;
                void *gate_args[] = {&y.ptr, &x.ptr, &bank.ptr, &second, &table, &stride, &stride, &rows, &k, &width, &columns, &activation};
                void *down_args[] = {&y.ptr, &x.ptr, &bank.ptr, &table, &stride, &rows, &k, &width, &columns};
                check(cuMemsetD32(y.ptr, use_mma ? 0x7fc00001 : 0x7fc00002, count));
                check(cuLaunchKernel(use_mma ? candidate : control, use_mma ? tiles : routes,
                                     columns / (use_mma ? 32 : (paired ? 16 : 64)), 1,
                                     32, 4, 1, 0, nullptr, paired ? gate_args : down_args, nullptr));
                check(cuMemcpyDtoH((use_mma ? actual : reference).data(), y.ptr, count * 4));
            }
            const auto mismatch = std::mismatch(reference.begin(), reference.end(), actual.begin());
            if (mismatch.first != reference.end()) {
                std::fprintf(stderr, "rows=%u index=%zu expected=%08x observed=%08x\n",
                             rows, size_t(mismatch.first - reference.begin()), *mismatch.first, *mismatch.second);
                return false;
            }
            std::printf("%s,%u,%s,%zu\n", paired ? "gate_up" : "down", rows, skewed ? "skewed" : "uniform", count);
        }
    }
    return true;
}

// The block projections on the GGUF banks against the packed-plane
// projections: the same single-MMA sums, so every float must match.
static bool verify_blocks(CUmodule module, std::ifstream &model, uint64_t offset, bool paired) {
    const unsigned experts = 128, top_k = 8;
    unsigned width = paired ? 2816 : 704, columns = paired ? 704 : 2816, activation = 1;
    const unsigned blocks = width / 32;
    const size_t matrix_bytes = size_t(columns) * blocks * 18;
    size_t stride = matrix_bytes * (paired ? 2 : 1);
    std::vector<uint8_t> host_weights(stride * experts);
    model.clear();
    model.seekg(offset);
    if (!model.read(reinterpret_cast<char *>(host_weights.data()), host_weights.size())) return false;
    Buffer bank(host_weights.size()), planes(stride * experts);
    check(cuMemcpyHtoD(bank.ptr, host_weights.data(), host_weights.size()));
    CUdeviceptr second = bank.ptr + matrix_bytes, second_plane = planes.ptr + matrix_bytes;
    CUfunction pack_planes = entry(module, "antfly_pack_routed_q4_0_planes8");
    for (unsigned part = 0; part < (paired ? 2u : 1u); ++part) {
        CUdeviceptr dest = planes.ptr + part * matrix_bytes, source = bank.ptr + part * matrix_bytes;
        unsigned c = columns, b = blocks;
        void *args[] = {&dest, &source, &stride, &stride, &c, &b};
        check(cuLaunchKernel(pack_planes, (columns / 8 * blocks + 7) / 8, experts, 1, 256, 1, 1, 0, nullptr, args, nullptr));
    }
    CUfunction group16 = entry(module, "antfly_group_routes_u32_tile4096_pad16");
    CUfunction group64 = entry(module, "antfly_group_routes_u32_tile16384_pad64");
    CUfunction control = entry(module, paired ? "antfly_routed_gate_up_q4_0_planes8_q8_1_mma16x16_f32"
                                             : "antfly_routed_down_q4_0_planes8_q8_1_mma16x16_f32");
    CUfunction candidate = entry(module, paired ? "antfly_routed_gate_up_q4_0_q8_1_mma64x16_f32"
                                               : "antfly_routed_down_q4_0_q8_1_mma64x32_f32");
    CUfunction narrow = entry(module, paired ? "antfly_routed_gate_up_q4_0_q8_1_mma16x16_f32"
                                            : "antfly_routed_down_q4_0_q8_1_mma16x32_f32");
    std::mt19937 rng(23);
    for (unsigned rows : {64u, 128u, 202u, 256u, 511u, 870u, 2048u, 2049u, 3750u}) {
        unsigned routes = rows * top_k;
        const unsigned groups16 = (routes + 4095) / 4096, tiles16 = (routes + groups16 * experts * 15 + 15) / 16;
        const unsigned groups64 = (routes + 16383) / 16384, tiles64 = (routes + groups64 * experts * 63 + 63) / 64 * 4;
        std::vector<uint32_t> ids(routes), order(size_t(tiles64) * 16);
        std::vector<uint8_t> input(size_t(paired ? rows : routes) * blocks * 36);
        for (size_t i = 0; i < input.size(); i += 36) {
            const uint16_t scale = uint16_t(0x2000u + rng() % 0x1000u);
            std::memcpy(&input[i], &scale, sizeof(scale));
            input[i + 2] = input[i + 3] = 0;
            for (unsigned j = 4; j < 36; ++j) input[i + j] = uint8_t(rng());
        }
        Buffer x(input.size()), raw(routes * 4), packed16(size_t(tiles16) * 64), packed64(size_t(tiles64) * 64);
        check(cuMemcpyHtoD(x.ptr, input.data(), input.size()));
        const size_t count = size_t(routes) * columns;
        Buffer y(count * 4);
        std::vector<uint32_t> reference(count), actual(count), permutation(experts);
        std::iota(permutation.begin(), permutation.end(), 0);
        for (bool skewed : {false, true}) {
            for (unsigned row = 0; row < rows; ++row) {
                if (!skewed) std::shuffle(permutation.begin(), permutation.end(), rng);
                for (unsigned k = 0; k < top_k; ++k) ids[row * top_k + k] = skewed ? k : permutation[k];
            }
            check(cuMemcpyHtoD(raw.ptr, ids.data(), ids.size() * 4));
            void *args16[] = {&raw.ptr, &packed16.ptr, &routes}, *args64[] = {&raw.ptr, &packed64.ptr, &routes};
            check(cuLaunchKernel(group16, groups16, 1, 1, 256, 1, 1, 0, nullptr, args16, nullptr));
            check(cuLaunchKernel(group64, groups64, 1, 1, 256, 1, 1, 0, nullptr, args64, nullptr));
            check(cuMemcpyDtoH(order.data(), packed64.ptr, order.size() * 4));
            std::vector<bool> seen(routes, false);
            for (size_t i = 0; i < order.size(); ++i) {
                if (order[i] == UINT32_MAX) continue;
                const unsigned route = order[i] >> 8, expert = order[i] & 255;
                // Every live slot shares its four-tile block's expert, and no tile has a gap before it.
                if (route >= routes || seen[route] || ids[route] != expert || (order[i & ~size_t(63)] & 255) != expert ||
                    order[i & ~size_t(15)] == UINT32_MAX) return false;
                seen[route] = true;
            }
            if (std::count(seen.begin(), seen.end(), true) != routes) return false;
            double times[3] = {1e30, 1e30, 1e30};
            // 0: planes, 1: four-tile blocks, 2: one-tile blocks on the pad16 grouping.
            for (unsigned variant = 0; variant < 3; ++variant) {
                const bool use_blocks = variant != 0;
                CUdeviceptr table = variant == 1 ? packed64.ptr : packed16.ptr;
                CUdeviceptr first = use_blocks ? bank.ptr : planes.ptr, other = use_blocks ? second : second_plane;
                unsigned k = top_k;
                void *gate_args[] = {&y.ptr, &x.ptr, &first, &other, &table, &stride, &stride, &rows, &k, &width, &columns, &activation};
                void *down_args[] = {&y.ptr, &x.ptr, &first, &table, &stride, &rows, &k, &width, &columns};
                for (int repeat = 0; repeat < 4; ++repeat) {
                    check(cuMemsetD32(y.ptr, 0x7fc00001 + variant, count));
                    check(cuCtxSynchronize());
                    timespec t0, t1;
                    clock_gettime(CLOCK_MONOTONIC, &t0);
                    check(cuLaunchKernel(variant == 0 ? control : variant == 1 ? candidate : narrow,
                                         variant == 1 ? tiles64 / 4 : tiles16,
                                         columns / (use_blocks ? (paired ? 64 : 128) : 64), 1, 32, 4, 1, 0, nullptr,
                                         paired ? gate_args : down_args, nullptr));
                    check(cuCtxSynchronize());
                    clock_gettime(CLOCK_MONOTONIC, &t1);
                    times[variant] = std::min(times[variant], (t1.tv_sec - t0.tv_sec) * 1e3 + (t1.tv_nsec - t0.tv_nsec) * 1e-6);
                }
                check(cuMemcpyDtoH((use_blocks ? actual : reference).data(), y.ptr, count * 4));
                if (!use_blocks) continue;
                const auto mismatch = std::mismatch(reference.begin(), reference.end(), actual.begin());
                if (mismatch.first != reference.end()) {
                    std::fprintf(stderr, "blocks variant=%u rows=%u index=%zu expected=%08x observed=%08x\n", variant,
                                 rows, size_t(mismatch.first - reference.begin()), *mismatch.first, *mismatch.second);
                    return false;
                }
            }
            std::printf("%s_blocks,%u,%s,%zu,planes_ms=%.3f,blocks64_ms=%.3f,blocks16_ms=%.3f\n", paired ? "gate_up" : "down", rows,
                        skewed ? "skewed" : "uniform", count, times[0], times[1], times[2]);
        }
    }
    return true;
}

int main(int argc, char **argv) {
    if (argc != 5) {
        std::fprintf(stderr, "usage: %s FATBIN GGUF GATE_UP_OFFSET DOWN_OFFSET\n", argv[0]);
        return 2;
    }
    check(cuInit(0));
    CUdevice device;
    check(cuDeviceGet(&device, 0));
    CUcontext ctx;
    check(cuDevicePrimaryCtxRetain(&ctx, device));
    check(cuCtxSetCurrent(ctx));
    CUmodule module;
    check(cuModuleLoad(&module, argv[1]));
    std::ifstream model(argv[2], std::ios::binary);
    std::puts("projection,prompt_rows,routing,bitwise_matched_floats");
    const bool ok = verify(module, model, std::strtoull(argv[3], nullptr, 10), true) &&
                    verify(module, model, std::strtoull(argv[4], nullptr, 10), false) &&
                    verify_blocks(module, model, std::strtoull(argv[3], nullptr, 10), true) &&
                    verify_blocks(module, model, std::strtoull(argv[4], nullptr, 10), false);
    check(cuModuleUnload(module));
    check(cuDevicePrimaryCtxRelease(device));
    return ok ? 0 : 1;
}
