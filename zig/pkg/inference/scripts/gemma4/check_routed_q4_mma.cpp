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
    CUfunction control = entry(module, paired ? "termite_gemma4_a4b_q4_0_gate_up_rows_q8_1_f32"
                                             : "termite_gemma4_a4b_q4_0_down_rows_q8_1_f32");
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
                    verify(module, model, std::strtoull(argv[4], nullptr, 10), false);
    check(cuModuleUnload(module));
    check(cuDevicePrimaryCtxRelease(device));
    return ok ? 0 : 1;
}
