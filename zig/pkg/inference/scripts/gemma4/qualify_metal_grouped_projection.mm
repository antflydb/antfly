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
#include <initializer_list>
#include <numeric>
#include <stdexcept>
#include <sys/stat.h>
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
    const bool device_directory = argc == 8 && strcmp(argv[7], "--device-directory") == 0;
    const bool first_use_order = device_directory || (argc == 8 && strcmp(argv[7], "--first-use-order") == 0);
    require(argc == 7 || first_use_order, "usage: qualify shader.metal route.u32 hidden.f32 "
                       "model.gguf tensor_offset gate|up|down [--first-use-order|--device-directory]");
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
    constexpr unsigned topk = 8, experts = 128;
    struct stat route_file{};
    require(stat(argv[2], &route_file) == 0 && route_file.st_size > 0 &&
            route_file.st_size <= 896 * topk * sizeof(uint32_t) &&
            route_file.st_size % (topk * sizeof(uint32_t)) == 0,
            "expected one to 896 complete top-eight route rows");
    const unsigned routes = unsigned(route_file.st_size / sizeof(uint32_t));
    const unsigned rows = routes / topk;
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
         tileBuffer = buf(std::max(size_t(1), tiles.size()) * sizeof(Tile));
    memcpy(paramsBuffer.contents, params.data(), sizeof(params));
    if (!tiles.empty()) memcpy(tileBuffer.contents, tiles.data(), tiles.size() * sizeof(Tile));
    id<MTLComputePipelineState> index = nil, compact = nil, scatter = nil,
                                publish = nil, gather = nil, indexed = nil,
                                indexedShort = nil, indexedRouted = nil, matrixRouted = nil;
    id<MTLBuffer> gpuIds = nil, ranks = nil, counts = nil, runs = nil,
                  scheduleTiles = nil, forward = nil, inverse = nil,
                  gpuPlanes = nil, gpuTiles = nil, grid = nil, downPlanes = nil, downGrid = nil,
                  sourceInput = nil, gpuInput = nil, zeroIds = nil,
                  shortRows = nil;
    const size_t blocks = (routes + 127u) / 128u;
    const size_t tileCapacity = routes / 32u + experts;
    if (device_directory) {
      index = pipe(@"index_expert_routes");
      compact = pipe(@"compact_expert_runs");
      scatter = pipe(@"scatter_sorted_routes");
      publish = pipe(@"write_q4_projection_directory");
      gather = pipe(@"gather_projection_rows");
      gpuIds = buf(routes * 4);
      ranks = buf(routes * 4);
      counts = buf(blocks * experts * 4);
      runs = buf(experts * 16);
      scheduleTiles = buf(tileCapacity * sizeof(Tile));
      forward = buf(routes * 4);
      inverse = buf(routes * 4);
      gpuPlanes = buf(sizeof(params));
      gpuTiles = buf(tileCapacity * sizeof(Tile));
      grid = buf(6 * sizeof(uint32_t));
      downPlanes = buf(sizeof(params));
      downGrid = buf(6 * sizeof(uint32_t));
      shortRows = buf(experts * 8 * sizeof(Tile));
      zeroIds = buf(8 * sizeof(uint32_t));
      memset(zeroIds.contents, 0, zeroIds.length);
      indexed = pipe(@"antfly_q4_0_linear_id");
      indexedShort = pipe(@"q4_0_routed_short_projection");
      indexedRouted = indexedShort;
      matrixRouted = pipe(@"q4_0_f32_routed_projection_32x64");
      sourceInput = buf(hidden.size() * 4);
      gpuInput = buf(input.length);
      memcpy(sourceInput.contents, hidden.data(), sourceInput.length);
      memcpy(gpuIds.contents, ids.data(), gpuIds.length);
    }
    const uint32_t routeShape[4] = {rows, experts, topk, 32};
    const uint32_t projectionShape[4] = {in, out, routes, down ? 1u : topk};
    auto encodeDirectory = [&](id<MTLCommandBuffer> cb,
                               id<MTLBuffer> selected, bool gather_inputs) {
      auto encode = [&](id<MTLComputePipelineState> state,
                        std::initializer_list<id<MTLBuffer>> buffers,
                        const uint32_t *shape, size_t groups,
                        std::initializer_list<id<MTLBuffer>> outputs = {}) {
        auto e = [cb computeCommandEncoder];
        [e setComputePipelineState:state];
        unsigned slot = 0;
        for (auto b : buffers)
          [e setBuffer:b offset:0 atIndex:slot++];
        [e setBytes:shape length:16 atIndex:slot++];
        for (auto b : outputs)
          [e setBuffer:b offset:0 atIndex:slot++];
        [e dispatchThreadgroups:MTLSizeMake(groups, 1, 1)
            threadsPerThreadgroup:MTLSizeMake(128, 1, 1)];
        [e endEncoding];
      };
      encode(index, {selected, ranks, counts}, routeShape, blocks);
      encode(compact, {counts, runs, scheduleTiles}, routeShape, 1);
      encode(scatter, {selected, ranks, counts, runs, forward, inverse},
             routeShape, blocks);
      encode(publish, {runs, gpuPlanes, gpuTiles, grid, shortRows},
             projectionShape, 1, {downPlanes, downGrid});
      if (gather_inputs) encode(gather, {forward, sourceInput, gpuInput}, projectionShape,
             (routes * size_t(in) / 4 + 127) / 128);
    };
    size_t outputBytes = size_t(routes) * out * 4;
    auto ref = buf(outputBytes), result = buf(outputBytes);
    memset(ref.contents, 0, outputBytes);
    memset(result.contents, 0, outputBytes);
    auto queue = [dev newCommandQueue];
    fprintf(stderr,
            "device=%s active_matrix_experts=%u matrix_routes=%u "
            "total_routes=%u tiles=%zu\n",
            dev.name.UTF8String, active, used, routes, tiles.size());
    const unsigned arms = device_directory ? 4 : 2;
    auto readback = device_directory ? buf(routes * 4) : nil;
    auto hostForward = device_directory ? buf(routes * 4) : nil;
    auto hostPlanes = device_directory ? buf(sizeof(params)) : nil;
    auto hostTiles = device_directory ? buf(tileCapacity * sizeof(Tile)) : nil;
    auto hostInput = device_directory ? buf(input.length) : nil;
    auto routedResult = device_directory ? buf(outputBytes) : nil;
    auto hostResult = device_directory ? buf(outputBytes) : nil;
    // The production selector publishes shared route IDs, then waits for its
    // command to complete. Both timed arms start from an identical GPU copy.
    auto publishIds = [&](id<MTLCommandBuffer> cb, id<MTLBuffer> target) {
      auto e = [cb blitCommandEncoder];
      [e copyFromBuffer:gpuIds
               sourceOffset:0
                   toBuffer:target
          destinationOffset:0
                       size:gpuIds.length];
      [e endEncoding];
    };
    auto devicePublished = device_directory ? buf(routes * 4) : nil;
    auto hostDirectory = [&]() {
      const auto *selected = (const uint32_t *)readback.contents;
      auto *plane = (Plane *)hostPlanes.contents;
      auto *map = (uint32_t *)hostForward.contents;
      auto *tile = (Tile *)hostTiles.contents;
      memset(plane, 0, sizeof(params));
      std::array<unsigned, experts> visits{}, cursor{};
      unsigned n = 0, start = 0, nt = 0;
      for (size_t route = 0; route < routes; ++route) {
        auto id = selected[route];
        if (!plane[id].rows++)
          visits[n++] = id;
      }
      for (unsigned i = 0; i < n; ++i) {
        unsigned id = visits[i], count = plane[id].rows;
        plane[id] = {count, in, out, in / 32, 0, 0, start, id};
        cursor[id] = start;
        start += count;
        if (count > 8)
          for (unsigned t = 0; t < (count + 31) / 32; ++t)
            tile[nt++] = {id, t};
      }
      for (unsigned route = 0; route < routes; ++route)
        map[cursor[selected[route]]++] = route;
      return nt;
    };
    puts("projection,rep,arm,enqueue_us,gpu_us,wall_us");
    for (unsigned rep = 0; rep < 12; ++rep) {
      for (unsigned j = 0; j < arms; ++j)
        @autoreleasepool {
          const auto arm = (j + rep) % arms;
          const bool routed_input = arm == 3;
          const bool grouped = arm == 1 || routed_input;
          const bool host_plan = arm == 2;
          auto start = Clock::now();
          auto cb = [queue commandBuffer];
          const bool device_plan = grouped && device_directory;
          double producerGpu = 0;
          size_t directTiles = tiles.size();
          if (device_plan) {
            publishIds(cb, devicePublished);
            encodeDirectory(cb, devicePublished, !routed_input);
          } else if (host_plan) {
            publishIds(cb, readback);
            [cb commit];
            [cb waitUntilCompleted];
            require(!cb.error, "host route publication");
            producerGpu = cb.GPUEndTime - cb.GPUStartTime;
            directTiles = hostDirectory();
            cb = [queue commandBuffer];
            auto e = [cb computeCommandEncoder];
            [e setComputePipelineState:gather];
            [e setBuffer:hostForward offset:0 atIndex:0];
            [e setBuffer:sourceInput offset:0 atIndex:1];
            [e setBuffer:hostInput offset:0 atIndex:2];
            [e setBytes:projectionShape
                 length:sizeof(projectionShape)
                atIndex:3];
            [e dispatchThreads:MTLSizeMake(routes * size_t(in) / 4, 1, 1)
                threadsPerThreadgroup:MTLSizeMake(128, 1, 1)];
            [e endEncoding];
          }
          id<MTLBuffer> activeInput =
              routed_input ? sourceInput : host_plan ? hostInput : (device_plan ? gpuInput : input);
          id<MTLBuffer> activeOutput =
              routed_input ? routedResult : host_plan ? hostResult : (grouped ? result : ref);
          auto enc = [cb computeCommandEncoder];
          [enc setComputePipelineState:routed_input ? matrixRouted : (grouped || device_directory) ? group
                                                                     : single];
          [enc setThreadgroupMemoryLength:8192 atIndex:0];
          [enc setBuffer:activeInput offset:0 atIndex:0];
          [enc setBuffer:weights offset:projection_offset atIndex:1];
          [enc setBuffer:activeOutput offset:0 atIndex:2];
          [enc setBuffer:host_plan ? hostPlanes
                                   : (device_plan ? gpuPlanes : paramsBuffer)
                  offset:0
                 atIndex:3];
          if (grouped || device_directory) {
            [enc setBuffer:host_plan ? hostTiles
                                     : (device_plan ? gpuTiles : tileBuffer)
                    offset:0
                   atIndex:4];
            [enc setBytes:&weight_stride
                   length:sizeof(weight_stride)
                  atIndex:5];
            if (routed_input) {
              [enc setBuffer:forward offset:0 atIndex:6];
              [enc setBytes:&projectionShape[3] length:sizeof(uint32_t) atIndex:7];
            }
            if (device_plan)
              [enc dispatchThreadgroupsWithIndirectBuffer:grid
                                     indirectBufferOffset:0
                                    threadsPerThreadgroup:MTLSizeMake(128, 1,
                                                                      1)];
            else
              [enc dispatchThreadgroups:MTLSizeMake(out / 64, directTiles, 1)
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
          if (device_directory) {
            auto small = [cb computeCommandEncoder];
            [small
                setComputePipelineState:routed_input ? indexedRouted : device_plan ? indexedShort : indexed];
            [small setBuffer:activeInput offset:0 atIndex:0];
            [small setBuffer:weights offset:projection_offset atIndex:1];
            [small setBuffer:activeOutput offset:0 atIndex:2];
            [small setBuffer:device_plan ? shortRows : zeroIds
                      offset:0
                     atIndex:3];
            uint32_t values[] = {
                routes, in,      out, in / 32u, down ? out : 2u * out,
                0,      experts, 0};
            if (device_plan) {
              [small setBuffer:forward offset:0 atIndex:5];
              if (routed_input) {
                values[7] = projectionShape[3];
              }
              [small setBytes:values length:sizeof(values) atIndex:4];
              [small
                  dispatchThreadgroupsWithIndirectBuffer:grid
                                    indirectBufferOffset:3 * sizeof(uint32_t)
                                   threadsPerThreadgroup:MTLSizeMake(64, 1, 1)];
            } else {
              for (unsigned id = 0; id < experts; ++id) {
                const auto &e = host_plan
                                    ? ((const Plane *)hostPlanes.contents)[id]
                                    : params[id];
                if (e.rows == 0 || e.rows > 8)
                  continue;
                values[0] = e.rows;
                values[6] = 1;
                [small setBufferOffset:size_t(e.start) * in * 4 atIndex:0];
                [small setBufferOffset:size_t(e.id) * weight_stride +
                                       projection_offset
                               atIndex:1];
                [small setBufferOffset:size_t(e.start) * out * 4 atIndex:2];
                [small setBytes:values length:sizeof(values) atIndex:4];
                [small dispatchThreadgroups:MTLSizeMake(out / 8, e.rows, 1)
                      threadsPerThreadgroup:MTLSizeMake(64, 1, 1)];
              }
            }
            [small endEncoding];
          }
          [cb commit];
          auto issued = Clock::now();
          [cb waitUntilCompleted];
          require(!cb.error, "submission");
          auto done = Clock::now();
          if (rep >= 2)
            printf("%s,%u,%s,%.3f,%.3f,%.3f\n", argv[6], rep - 1,
                   device_directory
                       ? (routed_input ? "device_direct_input" : device_plan ? "device_directory_and_gather"
                                      : (host_plan ? "host_directory_and_gather"
                                                   : "prepared_grouped"))
                       : (grouped ? "grouped" : "per_expert"),
                   std::chrono::duration<double, std::micro>(issued - start)
                       .count(),
                   (producerGpu + cb.GPUEndTime - cb.GPUStartTime) * 1e6,
                   std::chrono::duration<double, std::micro>(done - start)
                       .count());
        }
      if (device_directory) {
        require(!memcmp(routedResult.contents, ref.contents, outputBytes),
                "direct input projection");
        require(!memcmp(hostResult.contents, ref.contents, outputBytes),
                "host routing projection");
        require(
            !memcmp(paramsBuffer.contents, gpuPlanes.contents, sizeof(params)),
            "GPU plane ABI");
        require(
            !memcmp(tileBuffer.contents, gpuTiles.contents, tiles.size() * sizeof(Tile)),
            "GPU tile ABI");
        require(!memcmp(input.contents, gpuInput.contents, input.length),
                "GPU gathered input");
        const uint32_t expectedGrid[] = {out / 64u, uint32_t(tiles.size()), 1,
                                         out / 8u,  routes - used,          1};
        require(!memcmp(grid.contents, expectedGrid, sizeof(expectedGrid)),
                "GPU indirect grid");
        const uint32_t expectedDownGrid[] = {in / 64u, uint32_t(tiles.size()), 1,
                                             in / 8u, routes - used, 1};
        require(!memcmp(downGrid.contents, expectedDownGrid, sizeof(expectedDownGrid)),
                "GPU down projection grid");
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
        require((device_directory || expert.rows >= 9) ? rowSum > 0
                                                       : rowSum == 0,
                "projection did not cover the expected matrix rows");
        sum += rowSum;
      }
    }
    // Sample a physical GGUF row from every active expert. The matrix path
    // rounds both operands to half. The small-run SIMD path consumes FP32 input.
    double max_abs_error = 0;
    for (const auto &e : params) {
      const bool tiled = e.rows >= 9;
      if (!e.rows || (!tiled && !device_directory))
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
        const float weight = float(scale) * quant;
        const double term = tiled ? double((_Float16)weight) * double((_Float16)values[k])
                                  : double(weight) * double(values[k]);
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
