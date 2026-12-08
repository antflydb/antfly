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

// Compile beside the built-in Metal BF16 provider with FP contraction disabled.
#include "bf16_mps.mm"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <numeric>
#include <random>
#include <vector>

static float roundBf16(float value) {
    uint32_t bits;
    std::memcpy(&bits, &value, sizeof(bits));
    if ((bits & 0x7fffffffu) > 0x7f800000u)
        bits = (bits & 0xffff0000u) | 0x00400000u;
    else
        bits = (bits + 0x7fffu + ((bits >> 16) & 1u)) & 0xffff0000u;
    std::memcpy(&value, &bits, sizeof(value));
    return value;
}

static bool check(id<MTLDevice> device, size_t rows) {
    constexpr size_t width = 2816, prefix = 256;
    const size_t routes = rows * 8;
    const size_t elements = rows * width;
    auto input = [device newBufferWithLength:prefix + routes * width * sizeof(float)
                                      options:MTLResourceStorageModeShared];
    auto output = [device newBufferWithLength:prefix + elements * sizeof(float) + prefix
                                       options:MTLResourceStorageModeShared];
    if (!input || !output) return false;
    auto data = reinterpret_cast<float *>((uint8_t *)input.contents + prefix);
    auto gpu = reinterpret_cast<float *>((uint8_t *)output.contents + prefix);
    std::mt19937 engine(7401 + uint32_t(rows));
    std::vector<uint32_t> slots(routes);
    std::vector<float> weights(routes), source(routes * width), ranked(routes * width), expected(elements);
    std::iota(slots.begin(), slots.end(), 0);
    std::shuffle(slots.begin(), slots.end(), engine);
    for (auto &w : weights) w = float(engine() & 0x3ffffu) * 0x1p-21f;
    for (size_t i = 0; i < routes * width; ++i) {
        const uint32_t raw = engine();
        uint32_t bits = (raw & 0x807fffffu) | ((110u + raw % 29u) << 23u);
        if (i % 257 == 0) bits = 0x3f808000u;
        if (i % 263 == 0) bits = 0x80000000u;
        if (i % 269 == 0) bits = 0x3f818000u;
        std::memcpy(data + i, &bits, sizeof(bits));
    }
    auto cpu = [&] {
        std::memcpy(source.data(), data, source.size() * sizeof(float));
        for (size_t route = 0; route < routes; ++route)
            for (size_t column = 0; column < width; ++column)
                ranked[route * width + column] =
                    roundBf16(source[slots[route] * width + column]) * weights[route];
        for (size_t row = 0; row < rows; ++row) {
            for (size_t column = 0; column < width; ++column) {
                float sum = 0.0f;
                for (size_t rank = 0; rank < 8; ++rank)
                    sum += ranked[(row * 8 + rank) * width + column];
                expected[row * width + column] = roundBf16(sum);
            }
        }
    };
    auto run = [&](size_t in, size_t out) {
        return antfly_metal_indexed_weighted_bf16_fold8_f32(
            (__bridge void *)input, in, (__bridge void *)output, out,
            slots.data(), weights.data(), rows, width);
    };
    std::memset(output.contents, 0xa5, output.length);
    cpu();
    if (run(prefix, prefix)) {
        std::fprintf(stderr, "GPU failed at %zu rows\n", rows);
        return false;
    }
    if (std::memcmp(gpu, expected.data(), elements * sizeof(float))) {
        for (size_t i = 0; i < elements; ++i)
            if (std::memcmp(gpu+i, expected.data()+i, sizeof(float))) {
                std::fprintf(stderr, "Mismatch at %zu/%zu: %a vs %a\n", i, elements, gpu[i], expected[i]);
                break;
            }
        return false;
    }
    if (!run(prefix + 1, prefix) || !run(prefix, output.length)) return false;
    const uint32_t saved = slots[0];
    slots[0] = uint32_t(routes);
    if (!run(prefix, prefix)) return false;
    slots[0] = saved;
    auto bytes = (uint8_t *)output.contents;
    for (size_t i = 0; i < prefix; ++i)
        if (bytes[i] != 0xa5 || bytes[output.length - 1 - i] != 0xa5) return false;

    auto now = [] { return std::chrono::steady_clock::now(); };
    for (int sample = 0; sample < 10; ++sample) {
        double cpuTime = 0, gpuTime = 0;
        auto timeCpu = [&] {
            const auto start = now();
            cpu();
            cpuTime = std::chrono::duration<double, std::milli>(now() - start).count();
        };
        auto timeGpu = [&] {
            const auto start = now();
            const auto status = run(prefix, prefix);
            gpuTime = std::chrono::duration<double, std::milli>(now() - start).count();
            return status == 0;
        };
        if (sample % 2) {
            if (!timeGpu()) return false;
            timeCpu();
        } else {
            timeCpu();
            if (!timeGpu()) return false;
        }
        if (std::memcmp(gpu, expected.data(), elements * sizeof(float))) return false;
        std::printf("%zu,%zu,%d,%.6f,%.6f\n",rows,elements,sample,cpuTime,gpuTime);
    }
    return true;
}

int main() {
    @autoreleasepool {
        auto device = MTLCreateSystemDefaultDevice();
        if (!device) return 1;
        std::puts("rows,exact_words,sample,cpu_ms,gpu_ms");
        for (size_t rows : {1, 22, 256, 287, 307})
            if (!check(device, rows)) return 2;
        return 0;
    }
}
