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
// The dense Q4_0 int8 activation tile kernels (`lib/tile`
// dense_q4_0_i8_projection) against their scalar definition.
//
//   g++ -O2 -std=c++17 -ffp-contract=off -I/usr/local/cuda/include \
//       check_cuda_dense_q4_0_i8.cpp -o check_cuda_dense_q4_0_i8 -L/usr/local/cuda/lib64 -lcuda
//   check_cuda_dense_q4_0_i8 <src/ops/cuda/dense_q4_0_i8_projection.ptx> [time]
//
// For each shape and row count: the quantized tiles must equal the host's
// byte for byte; every projection tile must equal the host fma chain bit for
// bit (on long packets of large weights, where the host sum is too slow, the
// tiles must equal the m16n32 tile, which the short packets tie to the
// host); the gated pair with ReLU must equal the host's records byte for
// byte, and with the tanh GELU must be within one step of the host's (the
// device tanhf is not the host's). With `time`, also prints the best of
// seven launches of each entry on hot weights.

#include <cuda.h>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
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
static float half_value(uint16_t h) { // normal
    const uint32_t u = (uint32_t(h >> 15) << 31) | (uint32_t(((h >> 10) & 31) + 112) << 23) | (uint32_t(h & 0x3ff) << 13);
    float f;
    std::memcpy(&f, &u, 4);
    return f;
}

static const unsigned record_bytes = 576;
static size_t byte_index(unsigned row, unsigned input) {
    return ((row % 8) * 4 + (input % 16) / 4) * 16 + (row / 8 + 2 * (input / 16)) * 4 + input % 4;
}
static size_t scale_index(unsigned row) { return 512 + ((row % 8) * 2 + row / 8) * 4; }

// Tiles of `rows` rows of `width` values.
static std::vector<uint8_t> quantize(const std::vector<float> &x, unsigned rows, unsigned width) {
    const unsigned blocks = width / 32, tiles = (rows + 15) / 16;
    std::vector<uint8_t> out(size_t(tiles) * blocks * record_bytes, 0);
    for (unsigned row = 0; row < rows; ++row)
        for (unsigned block = 0; block < blocks; ++block) {
            const float *v = &x[size_t(row) * width + block * 32];
            uint8_t *record = &out[(size_t(row / 16) * blocks + block) * record_bytes];
            float amax = 0;
            for (unsigned i = 0; i < 32; ++i) amax = std::fmax(amax, std::fabs(v[i]));
            const float scale = amax / 127.0f, inverse = scale != 0 ? 1.0f / scale : 0.0f;
            std::memcpy(record + scale_index(row % 16), &scale, 4);
            for (unsigned i = 0; i < 32; ++i)
                record[byte_index(row % 16, i)] = uint8_t(int8_t(std::max(-127, std::min(127, int(std::nearbyintf(v[i] * inverse))))));
        }
    return out;
}

static float project(const std::vector<uint8_t> &tiles, unsigned row, unsigned blocks, const uint8_t *column) {
    float acc = 0;
    for (unsigned block = 0; block < blocks; ++block) {
        const uint8_t *record = &tiles[(size_t(row / 16) * blocks + block) * record_bytes], *w = column + block * 18;
        uint16_t h;
        std::memcpy(&h, w, 2);
        float input_scale;
        std::memcpy(&input_scale, record + scale_index(row % 16), 4);
        int dot = 0;
        for (unsigned i = 0; i < 32; ++i)
            dot += int(int8_t(record[byte_index(row % 16, i)])) * (int(i < 16 ? w[2 + i] & 15 : w[2 + i - 16] >> 4) - 8);
        acc = std::fmaf(half_value(h) * input_scale, float(dot), acc);
    }
    return acc;
}

struct Tile { const char *name; unsigned row_tiles, column_tiles, warps; };
static const Tile projection_tiles[] = {
    {"antfly_dense_q4_0_i8_projection_m16n32", 1, 4, 4}, {"antfly_dense_q4_0_i8_projection_m32n32", 2, 4, 4},
    {"antfly_dense_q4_0_i8_projection_m48n64", 3, 8, 8}, {"antfly_dense_q4_0_i8_projection_m64n48", 4, 6, 4},
    {"antfly_dense_q4_0_i8_projection_m80n32", 5, 4, 4}};
static const Tile pair_tiles[] = {{"antfly_gated_pair_q4_0_i8_row_tiles_m16", 1, 4, 4}, {"antfly_gated_pair_q4_0_i8_row_tiles_m64", 4, 4, 4}};

int main(int argc, char **argv) {
    if (argc < 2) {
        std::fprintf(stderr, "usage: %s <dense_q4_0_i8_projection.ptx> [time]\n", argv[0]);
        return 2;
    }
    const bool timing = argc > 2;
    check(cuInit(0));
    CUdevice device;
    check(cuDeviceGet(&device, 0));
    CUcontext ctx;
    check(cuDevicePrimaryCtxRetain(&ctx, device));
    check(cuCtxSetCurrent(ctx));
    CUmodule module;
    check(cuModuleLoad(&module, argv[1]));
    CUfunction quantize_entry, projections[5], pairs[2];
    check(cuModuleGetFunction(&quantize_entry, module, "antfly_quantize_f32_i8_row_tiles"));
    for (int i = 0; i < 5; ++i) check(cuModuleGetFunction(&projections[i], module, projection_tiles[i].name));
    for (int i = 0; i < 2; ++i) check(cuModuleGetFunction(&pairs[i], module, pair_tiles[i].name));

    struct Shape { unsigned in_dim, out_dim; };
    const Shape shapes[] = {{2560, 10240}, {10240, 2560}, {1536, 6144}, {6144, 1536}, {2560, 2048}, {2048, 2560}, {2560, 512}, {2816, 2112}, {256, 80}, {256, 2560}, {2560, 256}, {64, 32}, {128, 96}};
    const unsigned row_counts[] = {2, 3, 15, 16, 17, 31, 33, 47, 48, 49, 64, 79, 81, 127, 200, 512, 2048, 3481};
    std::mt19937 rng(20261223);
    std::normal_distribution<float> normal(0, 1);
    size_t failures = 0;
    for (const Shape &shape : shapes) {
        const unsigned blocks = shape.in_dim / 32;
        const size_t weight_bytes = size_t(shape.out_dim) * blocks * 18;
        std::vector<uint8_t> weights[2];
        Buffer d_gate(weight_bytes), d_up(weight_bytes);
        for (int side = 0; side < 2; ++side) {
            weights[side].resize(weight_bytes);
            for (size_t b = 0; b < weight_bytes / 18; ++b) {
                const uint16_t d = half_bits((rng() & 1 ? 1.0f : -1.0f) * (0.002f + 0.03f * std::fabs(normal(rng))));
                std::memcpy(&weights[side][b * 18], &d, 2);
                for (int i = 0; i < 16; ++i) weights[side][b * 18 + 2 + i] = uint8_t(rng());
            }
            check(cuMemcpyHtoD(side ? d_up.ptr : d_gate.ptr, weights[side].data(), weight_bytes));
        }
        for (unsigned rows : row_counts) {
            const bool host = rows <= 127 || size_t(shape.in_dim) * shape.out_dim <= (size_t(1) << 20);
            if (!host && !timing && rows > 2048) continue;
            std::vector<float> x(size_t(rows) * shape.in_dim);
            // Wide dynamic range, as residual-stream activations have; one row of zeros.
            for (auto &v : x) v = normal(rng) * std::exp(3.0f * normal(rng));
            if (rows > 1) std::fill(x.begin() + shape.in_dim, x.begin() + 2 * size_t(shape.in_dim), 0.0f);
            const unsigned row_tiles = (rows + 15) / 16;
            const size_t tile_bytes = size_t(row_tiles) * blocks * record_bytes, out_bytes = size_t(rows) * shape.out_dim * 4;
            const size_t pair_bytes = size_t(row_tiles) * (shape.out_dim / 32) * record_bytes;
            Buffer d_x(x.size() * 4), d_tiles(tile_bytes), d_out(out_bytes), d_pair(pair_bytes);
            check(cuMemcpyHtoD(d_x.ptr, x.data(), x.size() * 4));
            check(cuMemsetD8(d_tiles.ptr, 0xa5, tile_bytes));
            unsigned r = rows, k = shape.in_dim, n = shape.out_dim;
            double quantize_ms = 1e30;
            for (int repeat = 0; repeat < (timing ? 7 : 1); ++repeat) {
                void *args[] = {&d_tiles.ptr, &d_x.ptr, &r, &k};
                check(cuCtxSynchronize());
                const double t0 = now();
                check(cuLaunchKernel(quantize_entry, (row_tiles * blocks + 7) / 8, 1, 1, 256, 1, 1, 0, nullptr, args, nullptr));
                check(cuCtxSynchronize());
                quantize_ms = std::min(quantize_ms, now() - t0);
            }
            const std::vector<uint8_t> tiles = quantize(x, rows, shape.in_dim);
            std::vector<uint8_t> got_tiles(tile_bytes);
            check(cuMemcpyDtoH(got_tiles.data(), d_tiles.ptr, tile_bytes));
            size_t tile_mismatches = 0;
            for (size_t i = 0; i < tile_bytes; ++i) tile_mismatches += tiles[i] != got_tiles[i];

            std::vector<float> reference(size_t(rows) * shape.out_dim), got(reference.size());
            if (host)
                for (unsigned row = 0; row < rows; ++row)
                    for (unsigned col = 0; col < shape.out_dim; ++col)
                        reference[size_t(row) * shape.out_dim + col] = project(tiles, row, blocks, &weights[0][size_t(col) * blocks * 18]);
            size_t projection_mismatches = 0;
            double projection_ms[5] = {0, 0, 0, 0, 0};
            for (int which = 0; which < 5; ++which) {
                const Tile &tile = projection_tiles[which];
                if (shape.out_dim < tile.column_tiles * 8) continue;
                check(cuMemsetD8(d_out.ptr, 0xff, out_bytes));
                projection_ms[which] = 1e30;
                for (int repeat = 0; repeat < (timing ? 7 : 1); ++repeat) {
                    void *args[] = {&d_out.ptr, &d_tiles.ptr, &d_gate.ptr, &r, &k, &n};
                    const unsigned column_tiles = (n + tile.column_tiles * 8 - 1) / (tile.column_tiles * 8);
                    check(cuCtxSynchronize());
                    const double t0 = now();
                    check(cuLaunchKernel(projections[which], (row_tiles + tile.row_tiles - 1) / tile.row_tiles, (column_tiles + tile.warps - 1) / tile.warps, 1,
                                         32 * tile.warps, 1, 1, 0, nullptr, args, nullptr));
                    check(cuCtxSynchronize());
                    projection_ms[which] = std::min(projection_ms[which], now() - t0);
                }
                check(cuMemcpyDtoH(which == 0 && !host ? reference.data() : got.data(), d_out.ptr, out_bytes));
                if (which > 0 || host)
                    for (size_t i = 0; i < got.size(); ++i) projection_mismatches += std::memcmp(&got[i], &reference[i], 4) != 0;
            }

            size_t pair_mismatches = 0, pair_far = 0;
            double pair_ms[2] = {0, 0};
            if (shape.out_dim % 32 == 0) {
                std::vector<float> up(host ? reference.size() : 0);
                if (host)
                    for (unsigned row = 0; row < rows; ++row)
                        for (unsigned col = 0; col < shape.out_dim; ++col)
                            up[size_t(row) * shape.out_dim + col] = project(tiles, row, blocks, &weights[1][size_t(col) * blocks * 18]);
                std::vector<uint8_t> first(pair_bytes), got_pair(pair_bytes);
                for (unsigned activation : {3u, 1u})
                    for (int which = 0; which < 2; ++which) {
                        const Tile &tile = pair_tiles[which];
                        check(cuMemsetD8(d_pair.ptr, 0x5a, pair_bytes));
                        pair_ms[which] = 1e30;
                        for (int repeat = 0; repeat < (timing ? 7 : 1); ++repeat) {
                            void *args[] = {&d_pair.ptr, &d_tiles.ptr, &d_gate.ptr, &d_up.ptr, &r, &k, &n, &activation};
                            check(cuCtxSynchronize());
                            const double t0 = now();
                            check(cuLaunchKernel(pairs[which], (row_tiles + tile.row_tiles - 1) / tile.row_tiles, (n / 32 + tile.warps - 1) / tile.warps, 1,
                                                 32 * tile.warps, 1, 1, 0, nullptr, args, nullptr));
                            check(cuCtxSynchronize());
                            pair_ms[which] = std::min(pair_ms[which], now() - t0);
                        }
                        check(cuMemcpyDtoH(which == 0 ? first.data() : got_pair.data(), d_pair.ptr, pair_bytes));
                        // Both tiles hold the same records.
                        if (which == 1)
                            for (size_t i = 0; i < pair_bytes; ++i) pair_mismatches += first[i] != got_pair[i];
                        if (which == 1 || !host) continue;
                        std::vector<float> product(reference.size());
                        for (size_t i = 0; i < product.size(); ++i) {
                            const float g = reference[i];
                            const float a = activation == 3 ? std::fmax(g, 0.0f) : 0.5f * g * (1.0f + std::tanh(0.7978845608028654f * (g + 0.044715f * g * g * g)));
                            product[i] = a * up[i];
                        }
                        const std::vector<uint8_t> expected = quantize(product, rows, shape.out_dim);
                        if (activation == 3) {
                            for (size_t i = 0; i < pair_bytes; ++i) pair_mismatches += first[i] != expected[i];
                        } else {
                            for (size_t record = 0; record < pair_bytes / record_bytes; ++record) {
                                const uint8_t *a = &first[record * record_bytes], *b = &expected[record * record_bytes];
                                for (unsigned i = 0; i < 512; ++i) pair_far += std::abs(int(int8_t(a[i])) - int(int8_t(b[i]))) > 1;
                                for (unsigned i = 0; i < 16; ++i) {
                                    float sa, sb;
                                    std::memcpy(&sa, a + 512 + i * 4, 4);
                                    std::memcpy(&sb, b + 512 + i * 4, 4);
                                    pair_far += std::fabs(sa - sb) > 1e-5f * std::fabs(sb);
                                }
                            }
                        }
                    }
            }
            failures += tile_mismatches + projection_mismatches + pair_mismatches + pair_far;
            std::printf("CHECK rows=%u K=%u N=%u reference=%s tiles=%zu projections=%zu pair=%zu pair_gelu_far=%zu", rows, k, n, host ? "host" : "m16n32",
                        tile_mismatches, projection_mismatches, pair_mismatches, pair_far);
            if (timing)
                std::printf(" ms quantize=%.3f m16n32=%.3f m32n32=%.3f m48n64=%.3f m64n48=%.3f m80n32=%.3f pair_m16=%.3f pair_m64=%.3f", quantize_ms,
                            projection_ms[0], projection_ms[1], projection_ms[2], projection_ms[3], projection_ms[4], pair_ms[0], pair_ms[1]);
            std::printf("\n");
        }
    }
    check(cuModuleUnload(module));
    check(cuDevicePrimaryCtxRelease(device));
    std::printf("%s mismatches=%zu\n", failures ? "FAILED" : "PASSED", failures);
    return failures ? 1 : 0;
}
