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

// Build with nvcc -O2 qualify_hd72_values.cu -lcuda and pass the two fatbins.
#include <cuda.h>
#include <cuda_runtime.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <vector>
#include <string>

// Images built before the rename export termite_ entry points. Resolve the
// spelling separately for each module.
static CUresult getFunction(CUfunction* function, CUmodule module, const char* name) {
    const CUresult current = cuModuleGetFunction(function, module, name);
    if (current != CUDA_ERROR_NOT_FOUND || std::strncmp(name, "antfly_", 7) != 0) return current;
    const std::string legacy = std::string("termite_") + (name + 7);
    return cuModuleGetFunction(function, module, legacy.c_str());
}

static void check(cudaError_t status) {
    if (status != cudaSuccess) {
        std::fprintf(stderr, "%s\n", cudaGetErrorString(status));
        std::exit(1);
    }
}

static void check(CUresult status) {
    if (status != CUDA_SUCCESS) {
        const char *reason = nullptr;
        cuGetErrorString(status, &reason);
        std::fprintf(stderr, "%s\n", reason);
        std::exit(1);
    }
}

static CUfunction load(const char *path, const char *name) {
    CUmodule module;
    CUfunction kernel;
    check(cuModuleLoad(&module, path));
    check(getFunction(&kernel, module, name));
    return kernel;
}

struct Buffer {
    float *ptr;
    explicit Buffer(size_t count) { check(cudaMalloc(&ptr, count * sizeof(float))); }
    ~Buffer() { check(cudaFree(ptr)); }
};

static bool measure(CUfunction frozen, CUfunction candidate, unsigned keys, unsigned rows) {
    unsigned heads = 16, first = 7;
    const size_t width = heads * 72;
    std::vector<float> values(keys * width), scores(rows * heads * keys);
    std::vector<float> reference((first + rows + 1) * width), actual(reference.size());
    std::mt19937 rng(613);
    std::uniform_real_distribution<float> uniform(-2.f, 2.f);
    for (auto &v : values) v = uniform(rng);
    for (auto &s : scores) s = uniform(rng) * 20.f;
    Buffer v(values.size()), s(scores.size()), dst(actual.size());
    check(cudaMemcpy(v.ptr, values.data(), values.size() * sizeof(float), cudaMemcpyHostToDevice));
    check(cudaMemcpy(s.ptr, scores.data(), scores.size() * sizeof(float), cudaMemcpyHostToDevice));
    void *args[] = {&dst.ptr, &v.ptr, &s.ptr, &keys, &heads, &first, &rows};
    std::array<std::vector<float>, 2> times;
    cudaEvent_t start, finish;
    check(cudaEventCreate(&start));
    check(cudaEventCreate(&finish));
    for (unsigned rep = 0; rep < 7; ++rep) {
        for (unsigned slot = 0; slot < 2; ++slot) {
            const unsigned wide = (rep + slot) % 2;
            check(cudaMemset(dst.ptr, 0, actual.size() * sizeof(float)));
            check(cudaEventRecord(start));
            check(cuLaunchKernel(wide ? candidate : frozen, wide ? (rows + 31) / 32 : rows * heads,
                                 wide ? heads : 1, 1, 128, 1, 1, wide ? 0 : keys * 4, nullptr, args, nullptr));
            check(cudaEventRecord(finish));
            check(cudaEventSynchronize(finish));
            float ms;
            check(cudaEventElapsedTime(&ms, start, finish));
            if (rep) times[wide].push_back(ms);
            if (!rep) {
                auto &result = wide ? actual : reference;
                check(cudaMemcpy(result.data(), dst.ptr, result.size() * sizeof(float), cudaMemcpyDeviceToHost));
            }
        }
    }
    check(cudaEventDestroy(start));
    check(cudaEventDestroy(finish));
    for (auto &values : times) std::sort(values.begin(), values.end());
    size_t unequal = 0;
    for (size_t i = 0; i < actual.size(); ++i)
        unequal += std::memcmp(&actual[i], &reference[i], sizeof(float)) != 0;
    double worst = 0;
    for (unsigned row : {0u, rows / 2, rows - 1}) {
        for (unsigned head : {0u, heads - 1}) {
            for (unsigned channel : {0u, 31u, 64u, 71u}) {
                const float *logits = scores.data() + (row * heads + head) * keys;
                const double peak = *std::max_element(logits, logits + keys);
                double sum = 0, numerator = 0;
                for (unsigned k = 0; k < keys; ++k) {
                    const double weight = std::exp(double(logits[k]) - peak);
                    sum += weight;
                    numerator += weight * values[(k * heads + head) * 72 + channel];
                }
                worst = std::max(worst, std::abs(numerator / sum - actual[((first + row) * heads + head) * 72 + channel]));
            }
        }
    }
    std::printf("%u,%u,%.6f,%.6f,%zu,%.9g\n", keys, rows, (times[0][2] + times[0][3]) / 2,
                (times[1][2] + times[1][3]) / 2, unequal, worst);
    return unequal == 0 && worst < 1e-5;
}

int main(int argc, char **argv) {
    if (argc != 3) return 2;
    check(cudaFree(nullptr));
    auto frozen = load(argv[1], "antfly_sdpa_f32_hd72_values_ordered");
    auto candidate = load(argv[2], "antfly_sdpa_f32_hd72_values_ordered_q8");
    bool valid = true;
    std::puts("keys,rows,frozen_ms,candidate_ms,unequal,max_sampled_fp64_error");
    for (unsigned keys : {513u, 567u, 2250u, 2430u, 4096u})
        for (unsigned rows : {23u, 55u, 126u, 127u, 128u, 139u, 225u, 256u})
            valid &= measure(frozen, candidate, keys, rows);
    return valid ? 0 : 1;
}
