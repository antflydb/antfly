// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <numeric>
#include <stdexcept>
#include <thread>
#include <unistd.h>
#include <vector>
using Clock = std::chrono::steady_clock;
struct Plane {
  uint32_t rows, in, out, blocks, weight_offset, second, start, id;
};
struct Tile {
  uint32_t expert, row;
};
static void require(bool valid, const char *msg) {
  if (!valid)
    throw std::runtime_error(msg);
}
static void readAt(const char *path, uint64_t offset, void *dst, size_t n) {
  int fd = open(path, O_RDONLY);
  require(fd >= 0, "open");
  while (n) {
    ssize_t got = pread(fd, dst, std::min(n, size_t(16u << 20)), offset);
    require(got > 0, "read");
    dst = (uint8_t *)dst + got;
    offset += got;
    n -= got;
  }
  close(fd);
}
int main(int argc, char **argv) {
  @autoreleasepool {
    const bool first_use_order = argc == 8 && strcmp(argv[7], "--first-use-order") == 0;
    require(argc == 7 || first_use_order, "usage: qualify shader.metal route.u32 hidden.f32 "
                       "model.gguf tensor_offset gate|up|down [--first-use-order]");
    id<MTLDevice> dev = MTLCreateSystemDefaultDevice();
    require(dev != nil, "device");
    NSError *err = nil;
    auto src = [NSString stringWithContentsOfFile:@(argv[1])
                                         encoding:NSUTF8StringEncoding
                                            error:&err];
    auto lib = [dev newLibraryWithSource:src options:nil error:&err];
    if (!lib) {
      fprintf(stderr, "%s\n", err.localizedDescription.UTF8String);
      return 1;
    }
    auto pipe = [&](NSString *n) {
      auto state =
          [dev newComputePipelineStateWithFunction:[lib newFunctionWithName:n]
                                             error:&err];
      require(state != nil, "pipeline");
      return state;
    };
    auto single = pipe(@"single_expert"),
         group = pipe(@"q4_0_f32_grouped_projection_32x64");
    if (const char *ready = getenv("ANTFLY_ROUTE_BENCH_READY")) {
      std::ofstream(ready).put('1');
      if (const char *go = getenv("ANTFLY_ROUTE_BENCH_GO"))
        while (!std::ifstream(go).good())
          std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    auto buf = [&](size_t n) {
      auto buffer = [dev newBufferWithLength:n
                                     options:MTLResourceStorageModeShared];
      require(buffer != nil, "allocation");
      return buffer;
    };
    constexpr unsigned rows = 896, topk = 8, routes = rows * topk,
                       experts = 128;
    const bool down = strcmp(argv[6], "down") == 0,
               up = strcmp(argv[6], "up") == 0;
    require(down || up || strcmp(argv[6], "gate") == 0, "unknown projection");
    const unsigned in = down ? 704 : 2816, out = down ? 2816 : 704;
    const uint32_t weight_stride = (down ? 1u : 2u) * out * (in / 32u) * 18u;
    const size_t weights_bytes = size_t(experts) * weight_stride;
    const size_t projection_offset = up ? weight_stride / 2u : 0;
    std::vector<uint32_t> ids(routes), perm(routes);
    readAt(argv[2], 0, ids.data(), routes * 4);
    std::iota(perm.begin(), perm.end(), 0);
    std::array<unsigned, experts> rank;
    rank.fill(experts);
    std::vector<unsigned> order;
    for (auto e : ids) {
      require(e < experts, "expert index");
      if (rank[e] == experts) {
        rank[e] = unsigned(order.size());
        order.push_back(e);
      }
    }
    if (!first_use_order) {
      std::sort(order.begin(), order.end());
      for (auto e : order) rank[e] = e;
    }
    std::stable_sort(perm.begin(), perm.end(),
                     [&](auto a, auto b) { return rank[ids[a]] < rank[ids[b]]; });
    std::vector<float> hidden(size_t(down ? routes : rows) * in);
    readAt(argv[3], 0, hidden.data(), hidden.size() * 4);
    auto input = buf(size_t(routes) * in * 4);
    std::array<Plane, 128> params{};
    std::vector<Tile> tiles;
    for (size_t k = 0; k < perm.size(); k++) {
      const auto route = perm[k], e = ids[route];
      require(e < experts, "id");
      if (!params[e].rows)
        params[e] = {0, in, out, in / 32, 0, 0, uint32_t(k), e};
      params[e].rows++;
      memcpy((float *)input.contents + k * in,
             hidden.data() + (down ? route : route / topk) * in, in * 4);
    }
    unsigned active = 0, used = 0;
    for (auto id : order) {
      const auto &e = params[id];
      if (e.rows >= 9) {
        active++;
        used += e.rows;
        for (unsigned t = 0; t < (e.rows + 31) / 32; ++t)
          tiles.push_back({e.id, t});
      }
    }
    auto weights = buf(weights_bytes);
    readAt(argv[4], strtoull(argv[5], nullptr, 10), weights.contents,
           weights_bytes);
    auto paramsBuffer = buf(sizeof(params)),
         tileBuffer = buf(tiles.size() * sizeof(Tile));
    memcpy(paramsBuffer.contents, params.data(), sizeof(params));
    memcpy(tileBuffer.contents, tiles.data(), tileBuffer.length);
    size_t outputBytes = size_t(routes) * out * 4;
    auto ref = buf(outputBytes), result = buf(outputBytes);
    memset(ref.contents, 0, outputBytes);
    memset(result.contents, 0, outputBytes);
    auto queue = [dev newCommandQueue];
    fprintf(stderr,
            "device=%s active_matrix_experts=%u matrix_routes=%u "
            "total_routes=%u tiles=%zu\n",
            dev.name.UTF8String, active, used, routes, tiles.size());
    puts("projection,rep,arm,enqueue_us,gpu_us,wall_us");
    for (unsigned rep = 0; rep < 12; ++rep) {
      for (unsigned j = 0; j < 2; ++j)
        @autoreleasepool {
          bool grouped = (j + rep) % 2;
          auto start = Clock::now();
          auto cb = [queue commandBuffer];
          auto enc = [cb computeCommandEncoder];
          [enc setComputePipelineState:grouped ? group : single];
          [enc setThreadgroupMemoryLength:8192 atIndex:0];
          [enc setBuffer:input offset:0 atIndex:0];
          [enc setBuffer:weights offset:projection_offset atIndex:1];
          [enc setBuffer:grouped ? result : ref offset:0 atIndex:2];
          [enc setBuffer:paramsBuffer offset:0 atIndex:3];
          if (grouped) {
            [enc setBuffer:tileBuffer offset:0 atIndex:4];
            [enc setBytes:&weight_stride
                   length:sizeof(weight_stride)
                  atIndex:5];
            [enc dispatchThreadgroups:MTLSizeMake(out / 64, tiles.size(), 1)
                threadsPerThreadgroup:MTLSizeMake(128, 1, 1)];
          } else
            for (auto e : params)
              if (e.rows >= 9) {
                [enc setBufferOffset:size_t(e.start) * in * 4 atIndex:0];
                [enc setBufferOffset:size_t(e.id) * weight_stride +
                                     projection_offset
                             atIndex:1];
                [enc setBufferOffset:size_t(e.start) * out * 4 atIndex:2];
                [enc setBytes:&e length:sizeof(e) atIndex:3];
                [enc dispatchThreadgroups:MTLSizeMake(out / 64,
                                                      (e.rows + 31) / 32, 1)
                    threadsPerThreadgroup:MTLSizeMake(128, 1, 1)];
              }
          [enc endEncoding];
          [cb commit];
          auto issued = Clock::now();
          [cb waitUntilCompleted];
          require(!cb.error, "submission");
          auto done = Clock::now();
          if (rep >= 2)
            printf("%s,%u,%s,%.3f,%.3f,%.3f\n", argv[6], rep - 1,
                   grouped ? "grouped" : "per_expert",
                   std::chrono::duration<double, std::micro>(issued - start)
                       .count(),
                   (cb.GPUEndTime - cb.GPUStartTime) * 1e6,
                   std::chrono::duration<double, std::micro>(done - start)
                       .count());
        }
      require(!memcmp(ref.contents, result.contents, outputBytes),
              "projection bytes differ");
    }
    const float *actual = (const float *)result.contents;
    double sum = 0;
    for (const auto &expert : params) {
      for (size_t row = 0; row < expert.rows; ++row) {
        double rowSum = 0;
        const float *values = actual + (expert.start + row) * out;
        for (size_t column = 0; column < out; ++column)
          rowSum += fabs(values[column]);
        require(std::isfinite(rowSum), "nonfinite projection");
        require(expert.rows >= 9 ? rowSum > 0 : rowSum == 0,
                "projection did not cover the expected matrix rows");
        sum += rowSum;
      }
    }
    // Independently decode one GGUF Q4_0 dot product for each matrix run.
    // The tiled kernel rounds activations to half before F32 accumulation.
    double max_abs_error = 0;
    for (const auto &e : params) {
      if (e.rows < 9)
        continue;
      const size_t row = e.start + e.rows / 2, column = e.id * 73u % out;
      const uint8_t *blocks = (const uint8_t *)weights.contents +
                              e.id * size_t(weight_stride) + projection_offset +
                              column * (in / 32) * 18;
      const float *values = (const float *)input.contents + row * in;
      double expected = 0, magnitude = 0;
      for (size_t k = 0; k < in; ++k) {
        const uint8_t *block = blocks + (k / 32) * 18;
        _Float16 scale;
        memcpy(&scale, block, sizeof(scale));
        const unsigned packed = block[2 + k % 16];
        const int quant = int((k % 32 < 16 ? packed : packed >> 4) & 15u) - 8;
        const double term = double((_Float16)(float(scale) * quant)) *
                            double((_Float16)values[k]);
        expected += term;
        magnitude += fabs(term);
      }
      const double err = fabs(expected - actual[row * out + column]);
      require(err <= 2e-4 * std::max(1.0, magnitude),
              "independent Q4_0 scalar dot");
      max_abs_error = std::max(max_abs_error, err);
    }
    fprintf(stderr, "absolute_sum=%.6f max_scalar_dot_abs_error=%.9f\n", sum,
            max_abs_error);
  }
}
