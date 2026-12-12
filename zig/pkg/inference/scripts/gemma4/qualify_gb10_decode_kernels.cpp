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
// Build with c++ -O2 -std=c++17 -I/usr/local/cuda/include qualify_gb10_decode_kernels.cpp -lcuda.
// Pass the frozen and candidate inference_cuda_kernels.fatbin paths, in that order.
#include <cuda.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <numeric>
#include <string>
#include <vector>

static void check(CUresult result) {
    if (result == CUDA_SUCCESS) return;
    const char* name = nullptr;
    cuGetErrorName(result, &name);
    std::fprintf(stderr, "CUDA error %s\n", name ? name : "unknown");
    std::exit(1);
}

struct Buffer {
    CUdeviceptr ptr;
    explicit Buffer(size_t bytes) { check(cuMemAlloc(&ptr, bytes)); }
    ~Buffer() { cuMemFree(ptr); }
    Buffer(const Buffer&) = delete;
    Buffer& operator=(const Buffer&) = delete;
};

// Images built before the rename export termite_ entry points. Resolve the
// spelling separately for each module.
static CUfunction resolve(CUmodule module, const char* name) {
    CUfunction function;
    const CUresult current = cuModuleGetFunction(&function, module, name);
    if (current != CUDA_ERROR_NOT_FOUND || std::strncmp(name, "antfly_", 7) != 0) {
        check(current);
        return function;
    }
    const std::string legacy = std::string("termite_") + (name + 7);
    check(cuModuleGetFunction(&function, module, legacy.c_str()));
    return function;
}

template<class... Args>
static void launch(CUmodule module, const char* name, unsigned grid, unsigned threads, Args... args) {
    CUfunction function = resolve(module, name);
    void* params[] = {static_cast<void*>(&args)...};
    check(cuLaunchKernel(function, grid, 1, 1, threads, 1, 1, 0, nullptr, params, nullptr));
}

struct Outputs {
    size_t count;
    Buffer frozen, candidate;
    explicit Outputs(size_t n) : count(n), frozen(n * 4), candidate(n * 4) {
        check(cuMemsetD32(frozen.ptr, 0x7fc00001, n));
        check(cuMemsetD32(candidate.ptr, 0x7fc00002, n));
    }
    void compare(const char* name) const {
        std::vector<uint32_t> a(count), b(count);
        check(cuMemcpyDtoH(a.data(), frozen.ptr, count * 4));
        check(cuMemcpyDtoH(b.data(), candidate.ptr, count * 4));
        for (size_t i = 0; i < count; ++i) {
            if (a[i] == b[i]) continue;
            std::fprintf(stderr, "%s differs at %zu: %08x vs %08x\n", name, i, a[i], b[i]);
            std::exit(1);
        }
    }
};

static uint32_t state = 76431;
static unsigned randomByte() {
    state = 1664525u * state + 1013904223u;
    return state >> 24;
}

static void projections(CUmodule frozen, CUmodule candidate, unsigned k, unsigned n, bool qkv) {
    const unsigned blocks = k / 32;
    std::vector<uint8_t> x(blocks * 36), w(size_t(n) * blocks * 18);
    for (auto& byte : x) byte = randomByte();
    for (auto& byte : w) byte = randomByte();
    for (size_t i = 0; i < x.size(); i += 36) { x[i] = randomByte(); x[i+1] = 0x34; }
    for (size_t i = 0; i < w.size(); i += 18) { w[i] = randomByte(); w[i+1] = 0x30; }
    Buffer input(x.size()), weights(w.size());
    check(cuMemcpyHtoD(input.ptr, x.data(), x.size()));
    check(cuMemcpyHtoD(weights.ptr, w.data(), w.size()));
    Outputs out(n);
    for (bool fast : {false, true}) {
        const auto module = fast ? candidate : frozen;
        const auto dst = fast ? out.candidate.ptr : out.frozen.ptr;
        if (qkv) {
            const auto stride = size_t(blocks) * 18;
            launch(module, fast ? "antfly_linear_q4_0_qkv_q8_1_f32_tile2_w4" :
                "antfly_linear_q4_0_qkv_nobias_q8_1_f32_tile8", n / (fast ? 2 : 8), 128,
                dst, dst + 4096*4, dst + 6144*4, input.ptr, weights.ptr, weights.ptr + 4096*stride,
                weights.ptr + 6144*stride, 1u, k, 4096u, 2048u);
        } else {
            launch(module, fast ? "antfly_linear_q4_0_q8_1_f32_tile2_w8" :
                "antfly_linear_q4_0_q8_1_f32_tile4_w8", n / (fast ? 2 : 4), 256,
                dst, input.ptr, weights.ptr, 1u, k, n);
        }
    }
    out.compare(qkv ? "QKV" : "Q4 linear");
}

static void rowPrograms(CUmodule frozen, CUmodule candidate) {
    constexpr unsigned n = 2816, experts = 128;
    constexpr float eps = 1.e-6f;
    std::vector<float> data(size_t(n) * experts);
    Buffer memory(data.size() * 4);
    const auto x = memory.ptr;
    const size_t step = n * 4;
    for (unsigned seed = 0; seed < 32; ++seed) {
        for (auto& v : data) v = (int(randomByte()) - 128) / 95.0f;
        if (seed == 0) std::fill_n(data.begin(), experts, 0.0f);
        check(cuMemcpyHtoD(x, data.data(), data.size() * 4));
        Outputs triple(3*n), post(n), plain(n), add(n), router(experts), top(16);
        for (bool fast : {false, true}) {
            const auto mod = fast ? candidate : frozen;
            const auto dst = [&](const Outputs& o) { return fast ? o.candidate.ptr : o.frozen.ptr; };
            launch(mod, fast ? "antfly_rms_norm_triple_f32_register_2816" : "antfly_gemma4_a4b_rms_norm_triple_f32",
                1, 256, dst(triple), dst(triple)+step, dst(triple)+2*step, x, x+step, x+2*step, x+3*step, 1u, n, eps);
            launch(mod, fast ? "antfly_parallel_ffn_post_residual_f32_register_2816" : "antfly_gemma4_a4b_parallel_ffn_post_residual_f32",
                1, 256, dst(post), x, x+step, x+2*step, x+3*step, x+4*step, x+5*step, 1u, n, eps);
            launch(mod, fast ? "antfly_rms_norm_f32_register_2816" : "antfly_rms_norm_f32",
                1, 256, dst(plain), x, x+step, 1u, n, eps);
            launch(mod, fast ? "antfly_rms_norm_add_f32_register_2816" : "antfly_rms_norm_add_f32",
                1, 256, dst(add), x, x+step, x+2*step, 1u, n, eps);
            launch(mod, fast ? "antfly_linear_f32_tree_k2816" : "antfly_linear_f32_tiled",
                experts, 256, dst(router), x, x, 1u, n, experts);
            launch(mod, fast ? "antfly_top8_f32_warp_128" : "antfly_gemma4_a4b_topk_rows_f32",
                1, fast ? 32 : 128, dst(top), dst(top)+32, x, x+step, 1u, experts, 8u, 0.75f);
        }
        triple.compare("triple RMS"); post.compare("parallel FFN"); plain.compare("RMS");
        add.compare("residual RMS"); router.compare("router dot"); top.compare("top eight");
        std::array<unsigned, experts> order;
        std::iota(order.begin(), order.end(), 0u);
        std::stable_sort(order.begin(), order.end(), [&](unsigned a, unsigned b) { return data[a] > data[b]; });
        std::array<unsigned, 8> ids;
        check(cuMemcpyDtoH(ids.data(), top.candidate.ptr, sizeof(ids)));
        if (!std::equal(ids.begin(), ids.end(), order.begin())) {
            std::fprintf(stderr, "independent route selection failed at seed %u\n", seed);
            std::exit(1);
        }
    }
}

int main(int argc, char** argv) {
    if (argc != 3) { std::fprintf(stderr, "usage: %s FROZEN_FATBIN CANDIDATE_FATBIN\n", argv[0]); return 2; }
    check(cuInit(0));
    CUdevice device;
    CUcontext context;
    check(cuDeviceGet(&device, 0));
    check(cuDevicePrimaryCtxRetain(&context, device));
    check(cuCtxSetCurrent(context));
    CUmodule frozen, candidate;
    check(cuModuleLoad(&frozen, argv[1]));
    check(cuModuleLoad(&candidate, argv[2]));
    for (auto shape : {std::array<unsigned,2>{2816,2112}, {2112,2816}, {4096,2816},
                       {8192,2816}, {2816,8192}, {2816,1024}})
        projections(frozen, candidate, shape[0], shape[1], false);
    projections(frozen, candidate, 2816, 8192, true);
    rowPrograms(frozen, candidate);
    check(cuModuleUnload(candidate));
    check(cuModuleUnload(frozen));
    check(cuDevicePrimaryCtxRelease(device));
    std::puts("Passed six dense shapes, fused QKV and 32 complete comparisons for each row program.");
}
