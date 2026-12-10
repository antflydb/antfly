// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
// Build with clang++ -std=c++17 -fobjc-arc -framework Foundation -framework
// Metal.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <numeric>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;
using Words = std::vector<uint32_t>;
struct Shape {
  uint32_t rows, experts, top_k, tile_rows;
};
struct Run {
  uint32_t start, count, tile_start, tiles;
};
struct Plan {
  std::vector<Run> runs;
  Words forward, inverse;
  std::vector<std::array<uint32_t, 2>> tiles;
  Plan(Shape s)
      : runs(s.experts), forward(s.rows * s.top_k), inverse(forward.size()),
        tiles((forward.size() + s.tile_rows - 1) / s.tile_rows + s.experts) {}
};
static bool tiledShortRuns() {
  return getenv("ANTFLY_INFERENCE_METAL_TILED_SHORT_EXPERT_RUNS") != nullptr;
}
static uint32_t matrixTiles(uint32_t count, Shape s, uint32_t short_limit) {
  return count <= short_limit ? 0 : (count + s.tile_rows - 1) / s.tile_rows;
}
static void cpuPlan(const uint32_t *ids, Shape s, Plan &out) {
  std::array<uint32_t, 128> counts{}, cursors{};
  std::array<uint32_t, 128> order{};
  unsigned active = 0;
  for (size_t route = 0; route < out.forward.size(); ++route) {
    unsigned expert = ids[route];
    if (counts[expert]++ == 0) order[active++] = expert;
  }
  for (unsigned e = 0; e < s.experts; ++e)
    if (counts[e] == 0) order[active++] = e;
  const uint32_t short_limit = tiledShortRuns() ? 0 : 8;
  uint32_t start = 0, tile = 0;
  for (auto e : order) {
    auto n = counts[e], tiles = matrixTiles(n, s, short_limit);
    out.runs[e] = {start, n, tile, tiles};
    for (unsigned t = 0; t < tiles; ++t)
      out.tiles[tile + t] = {e, t * s.tile_rows};
    cursors[e] = start;
    start += n;
    tile += tiles;
  }
  for (uint32_t route = 0; route < out.forward.size(); ++route) {
    auto ix = cursors[ids[route]]++;
    out.forward[ix] = route;
    out.inverse[route] = ix;
  }
}
static void check(bool ok, const char *msg) {
  if (!ok)
    throw std::runtime_error(msg);
}
static double us(Clock::time_point start) {
  return std::chrono::duration<double, std::micro>(Clock::now() - start)
      .count();
}
static id<MTLComputePipelineState>
pipeline(id<MTLDevice> device, id<MTLLibrary> library, NSString *name) {
  NSError *error = nil;
  auto state = [device
      newComputePipelineStateWithFunction:[library newFunctionWithName:name]
                                    error:&error];
  if (!state)
    throw std::runtime_error(error.localizedDescription.UTF8String);
  check(state.threadExecutionWidth == 32 &&
            state.maxTotalThreadsPerThreadgroup >= 128,
        "unsupported SIMD shape");
  return state;
}
static Words fixture(Shape s, bool skew) {
  std::mt19937 random(s.rows);
  Words ids(s.rows * s.top_k);
  for (unsigned row = 0; row < s.rows; ++row) {
    std::array<bool, 128> seen{};
    for (unsigned k = 0; k < s.top_k; ++k) {
      unsigned e;
      do {
        e = random() % (skew && k < 5 ? 12 : s.experts);
      } while (seen[e]);
      seen[e] = true;
      ids[row * s.top_k + k] = e;
    }
  }
  return ids;
}
static void trial(id<MTLDevice> device, id<MTLCommandQueue> queue,
                  id<MTLComputePipelineState> index,
                  id<MTLComputePipelineState> compact,
                  id<MTLComputePipelineState> scatter,
                  id<MTLComputePipelineState> gather,
                  id<MTLComputePipelineState> weightedScatter,
                  id<MTLComputePipelineState> scatterBaseline,
                  id<MTLComputePipelineState> scatterFixed, const Words &ids,
                  Shape s, const char *name) {
  const auto bytes = ids.size() * sizeof(uint32_t);
  auto shared = [&](size_t n) {
    auto b = [device newBufferWithLength:n
                                 options:MTLResourceStorageModeShared];
    check(b != nil, "allocation");
    return b;
  };
  auto src = [device newBufferWithBytes:ids.data()
                                 length:bytes
                                options:MTLResourceStorageModeShared];
  auto device_ids = [device newBufferWithLength:bytes
                                        options:MTLResourceStorageModePrivate];
  auto upload = [queue commandBuffer];
  auto blit = [upload blitCommandEncoder];
  [blit copyFromBuffer:src
           sourceOffset:0
               toBuffer:device_ids
      destinationOffset:0
                   size:bytes];
  [blit endEncoding];
  [upload commit];
  [upload waitUntilCompleted];
  check(!upload.error, "upload");
  Plan reference(s), host(s);
  cpuPlan(ids.data(), s, reference);
  Words oracle(ids.size());
  std::iota(oracle.begin(), oracle.end(), 0);
  std::array<size_t, 128> first;
  first.fill(ids.size());
  for (size_t i = 0; i < ids.size(); ++i)
    first[ids[i]] = std::min(first[ids[i]], i);
  std::stable_sort(oracle.begin(), oracle.end(),
                   [&](auto a, auto b) { return first[ids[a]] < first[ids[b]]; });
  check(oracle == reference.forward, "stable reference");
  auto ranks = shared(bytes),
       counts = shared(((ids.size() + 127) / 128) * 128 * sizeof(uint32_t));
  auto activations = shared(s.rows * 2816 * sizeof(uint32_t));
  auto packed = shared(ids.size() * 2816 * sizeof(uint32_t));
  auto input = (uint32_t *)activations.contents;
  for (size_t i = 0; i < activations.length / 4; ++i)
    input[i] = uint32_t(i) * 2654435761u;
  auto runs = shared(s.experts * sizeof(Run)), forward = shared(bytes),
       inverse = shared(bytes);
  auto tiles = shared(reference.tiles.size() * sizeof(reference.tiles[0])),
       readback = shared(bytes);
  auto verify = [&] {
    size_t used_tiles = 0;
    for (auto run : reference.runs)
      used_tiles += run.tiles;
    check(!memcmp(runs.contents, reference.runs.data(), runs.length),
          "expert runs");
    check(!memcmp(forward.contents, oracle.data(), bytes), "stable routes");
    check(!memcmp(inverse.contents, reference.inverse.data(), bytes),
          "inverse routes");
    check(!memcmp(tiles.contents, reference.tiles.data(),
                  used_tiles * sizeof(reference.tiles[0])),
          "projection tiles");
  };
  // Exercise signed expert scales and non-uniform route weights on the device.
  auto weights = shared(bytes), scales = shared(s.experts * sizeof(float));
  auto groupedWeights = shared(bytes),
       scatterTable = shared(bytes + 4 * (s.rows + 1));
  std::vector<float> expectedWeights(ids.size());
  Words expectedTable(s.rows + 1 + ids.size()), next(s.rows);
  for (unsigned row = 0; row <= s.rows; ++row)
    expectedTable[row] = row * s.top_k;
  for (unsigned row = 0; row < s.rows; ++row)
    next[row] = expectedTable[row];
  for (unsigned e = 0; e < s.experts; ++e)
    ((float *)scales.contents)[e] = (int(e % 17) - 8) * 0.125f;
  for (size_t k = 0; k < ids.size(); ++k)
    ((float *)weights.contents)[k] = float((k % 23) + 1) / 23.f;
  for (size_t grouped = 0; grouped < oracle.size(); ++grouped) {
    auto slot = oracle[grouped];
    expectedTable[s.rows + 1 + next[slot / s.top_k]++] = grouped;
    expectedWeights[grouped] = ((float *)weights.contents)[slot] *
                               ((float *)scales.contents)[ids[slot]];
  }
  const MTLSize threads = MTLSizeMake(128, 1, 1);
  auto encodeGather = [&](id<MTLCommandBuffer> cb) {
    auto e = [cb computeCommandEncoder];
    [e setComputePipelineState:gather];
    [e setBuffer:forward offset:0 atIndex:0];
    [e setBuffer:activations offset:0 atIndex:1];
    [e setBuffer:packed offset:0 atIndex:2];
    [e setBytes:&s length:sizeof(s) atIndex:3];
    [e dispatchThreads:MTLSizeMake(ids.size() * (2816 / 4), 1, 1)
        threadsPerThreadgroup:threads];
    [e endEncoding];
  };
  for (bool consume : {false, true})
    for (unsigned rep = 0; rep < 12; ++rep) {
      for (unsigned arm = 0; arm < 2; ++arm)
        @autoreleasepool {
          const bool on_device = (arm + rep) % 2 == 0;
          auto start = Clock::now();
          auto cb = [queue commandBuffer];
          if (on_device) {
            auto e = [cb computeCommandEncoder];
            [e setComputePipelineState:index];
            [e setBuffer:device_ids offset:0 atIndex:0];
            [e setBuffer:ranks offset:0 atIndex:1];
            [e setBuffer:counts offset:0 atIndex:2];
            [e setBytes:&s length:sizeof(s) atIndex:3];
            [e dispatchThreadgroups:MTLSizeMake((ids.size() + 127) / 128, 1, 1)
                threadsPerThreadgroup:threads];
            [e endEncoding];
            e = [cb computeCommandEncoder];
            [e setComputePipelineState:compact];
            [e setBuffer:counts offset:0 atIndex:0];
            [e setBuffer:runs offset:0 atIndex:1];
            [e setBuffer:tiles offset:0 atIndex:2];
            [e setBytes:&s length:sizeof(s) atIndex:3];
            [e dispatchThreadgroups:MTLSizeMake(1, 1, 1)
                threadsPerThreadgroup:threads];
            [e endEncoding];
            e = [cb computeCommandEncoder];
            [e setComputePipelineState:scatter];
            id<MTLBuffer> buffers[] = {device_ids, ranks,   counts,
                                       runs,       forward, inverse};
            for (unsigned i = 0; i < 6; ++i)
              [e setBuffer:buffers[i] offset:0 atIndex:i];
            [e setBytes:&s length:sizeof(s) atIndex:6];
            [e dispatchThreads:MTLSizeMake(ids.size(), 1, 1)
                threadsPerThreadgroup:threads];
            [e endEncoding];
            if (consume)
              encodeGather(cb);
          } else {
            auto b = [cb blitCommandEncoder];
            [b copyFromBuffer:device_ids
                     sourceOffset:0
                         toBuffer:readback
                destinationOffset:0
                             size:bytes];
            [b endEncoding];
          }
          [cb commit];
          [cb waitUntilCompleted];
          check(!cb.error, "GPU submission");
          const auto ready = us(start);
          double gpu = (cb.GPUEndTime - cb.GPUStartTime) * 1e6;
          if (!on_device) {
            cpuPlan((uint32_t *)readback.contents, s, host);
            memcpy(runs.contents, host.runs.data(), runs.length);
            memcpy(forward.contents, host.forward.data(), bytes);
            memcpy(inverse.contents, host.inverse.data(), bytes);
            size_t used_tiles = 0;
            for (auto run : host.runs) used_tiles += run.tiles;
            memcpy(tiles.contents, host.tiles.data(),
                   used_tiles * sizeof(host.tiles[0]));
            if (consume) {
              auto next = [queue commandBuffer];
              encodeGather(next);
              [next commit];
              [next waitUntilCompleted];
              check(!next.error, "gather submission");
              gpu += (next.GPUEndTime - next.GPUStartTime) * 1e6;
            }
          }
          const auto wall = us(start);
          verify();
          if (consume && rep == 0) {
            auto dst = (const uint32_t *)packed.contents;
            for (size_t i = 0; i < oracle.size(); ++i)
              check(!memcmp(dst + i * 2816,
                            input + (oracle[i] / s.top_k) * 2816,
                            2816 * sizeof(uint32_t)),
                    "gather row");
          }
          if (rep >= 2)
            printf("%s,%u,%u,%s,%s,%.3f,%.3f,%.3f\n", name, s.rows, rep - 1,
                   on_device ? "device" : "host",
                   consume ? "gather" : "schedule", wall, ready, gpu);
        }
    }
  auto cb = [queue commandBuffer];
  auto enc = [cb computeCommandEncoder];
  [enc setComputePipelineState:weightedScatter];
  id<MTLBuffer> arguments[] = {inverse, src,          weights,
                               scales,  scatterTable, groupedWeights};
  for (unsigned i = 0; i < 6; ++i)
    [enc setBuffer:arguments[i] offset:0 atIndex:i];
  [enc setBytes:&s.rows length:sizeof(s.rows) atIndex:6];
  [enc dispatchThreads:MTLSizeMake(s.rows, 1, 1) threadsPerThreadgroup:threads];
  [enc endEncoding];
  [cb commit];
  [cb waitUntilCompleted];
  check(!cb.error && !memcmp(scatterTable.contents, expectedTable.data(),
                             scatterTable.length),
        "scatter order");
  check(!memcmp(groupedWeights.contents, expectedWeights.data(), bytes),
        "grouped weights");
  if (scatterFixed) {
    constexpr uint32_t width = 64;
    auto updates = shared(ids.size() * width * sizeof(float));
    auto baseline = shared(s.rows * width * sizeof(float));
    auto fixed = shared(baseline.length);
    auto values = static_cast<float *>(updates.contents);
    for (size_t i = 0; i < updates.length / sizeof(float); ++i)
      values[i] = float(int(i % 53) - 26) / 23.f;
    const uint32_t params[] = {s.rows, uint32_t(ids.size()), width, 1};
    auto reduction = [queue commandBuffer];
    auto encode = [&](id<MTLComputePipelineState> state, id<MTLBuffer> output) {
      auto e = [reduction computeCommandEncoder];
      [e setComputePipelineState:state];
      id<MTLBuffer> buffers[] = {baseline, updates, scatterTable, groupedWeights, output};
      for (unsigned i = 0; i < 5; ++i)
        [e setBuffer:buffers[i] offset:0 atIndex:i];
      [e setBytes:params length:sizeof(params) atIndex:5];
      [e dispatchThreads:MTLSizeMake(s.rows * width, 1, 1) threadsPerThreadgroup:threads];
      [e endEncoding];
    };
    encode(scatterBaseline, baseline);
    encode(scatterFixed, fixed);
    [reduction commit];
    [reduction waitUntilCompleted];
    check(!reduction.error && !memcmp(baseline.contents, fixed.contents, baseline.length),
          "fixed-eight post-scatter output");
  }
}
int main(int argc, const char **argv) {
  @autoreleasepool {
    if (argc != 2 && argc != 3) {
      fprintf(stderr, "usage: %s SOURCE.metal [top8-route-ids.u32]\n", argv[0]);
      return 2;
    }
    NSError *error = nil;
    auto device = MTLCreateSystemDefaultDevice();
    check(device != nil, "Metal device");
    auto url = [NSURL fileURLWithPath:[NSString stringWithUTF8String:argv[1]]];
    auto source = [NSString stringWithContentsOfURL:url
                                           encoding:NSUTF8StringEncoding
                                              error:&error];
    if (!source) {
      fprintf(stderr, "%s\n", error.localizedDescription.UTF8String);
      return 1;
    }
    source = [@"#include <metal_stdlib>\nusing namespace metal;\n" stringByAppendingString:source];
    const char *scatter_path = getenv("ANTFLY_ROUTE_BENCH_SCATTER_SOURCE");
    if (scatter_path) {
      auto scatter_source = [NSString stringWithContentsOfFile:@(scatter_path)
                                                       encoding:NSUTF8StringEncoding
                                                          error:&error];
      check(scatter_source != nil, "scatter source");
      source = [source stringByAppendingString:scatter_source];
      source = [source stringByAppendingString:@"\n#define ANTFLY_FIXED_EIGHT_ROUTE_SCATTER 1\n"];
      source = [source stringByAppendingString:[scatter_source
          stringByReplacingOccurrencesOfString:@"termite_moe_scatter_add"
                                     withString:@"qualify_fixed_eight_route_scatter"]];
    }
    auto options = [MTLCompileOptions new];
    if (tiledShortRuns())
      options.preprocessorMacros = @{@"ANTFLY_TILED_SHORT_EXPERT_RUNS" : @1};
    auto library = [device newLibraryWithSource:source
                                        options:options
                                          error:&error];
    if (!library) {
      fprintf(stderr, "%s\n", error.localizedDescription.UTF8String);
      return 1;
    }
    auto index = pipeline(device, library, @"index_expert_routes"),
         compact = pipeline(device, library, @"compact_expert_runs");
    auto scatter = pipeline(device, library, @"scatter_sorted_routes"),
         gather = pipeline(device, library, @"gather_expert_inputs"),
         weightedScatter = pipeline(device, library, @"prepare_eight_route_scatter");
    id<MTLComputePipelineState> scatterBaseline = nil, scatterFixed = nil;
    if (scatter_path) {
      scatterBaseline = pipeline(device, library, @"termite_moe_scatter_add");
      scatterFixed = pipeline(device, library, @"qualify_fixed_eight_route_scatter");
    }
    if (const char *ready = getenv("ANTFLY_ROUTE_BENCH_READY")) {
      std::ofstream(ready).put('1');
      if (const char *go = getenv("ANTFLY_ROUTE_BENCH_GO")) {
        while (!std::ifstream(go).good())
          std::this_thread::sleep_for(std::chrono::milliseconds(250));
      }
    }
    auto queue = [device newCommandQueue];
    fprintf(stderr, "device=%s\n", device.name.UTF8String);
    printf(
        "fixture,rows,rep,scheduler,phase,wall_us,command_ready_us,gpu_us\n");
    if (argc == 3) {
      std::ifstream stream(argv[2], std::ios::binary | std::ios::ate);
      auto n = stream.tellg();
      check(n > 0 && n <= 8 * 4096 * 4 && n % (8 * 4) == 0,
            "recorded route size");
      Words ids(size_t(n) / 4);
      stream.seekg(0);
      stream.read((char *)ids.data(), n);
      check(bool(stream), "recorded route read");
      for (size_t i = 0; i < ids.size(); i += 8) {
        std::array<bool, 128> seen{};
        for (int k = 0; k < 8; ++k) {
          auto id = ids[i + k];
          check(id < 128 && !seen[id], "invalid recorded routes");
          seen[id] = true;
        }
      }
      trial(device, queue, index, compact, scatter, gather, weightedScatter, scatterBaseline, scatterFixed, ids,
            {uint32_t(ids.size() / 8), 128, 8, 32}, "recorded");
    } else {
      const std::vector<uint32_t> shapes = getenv("ANTFLY_ROUTE_BENCH_PILOT")
          ? std::vector<uint32_t>{1u, 166u, 896u}
          : std::vector<uint32_t>{1u, 29u, 128u, 166u, 896u, 1875u};
      for (uint32_t rows : shapes)
        for (bool skew : {false, true}) {
          Shape s{rows, 128, 8, 32};
          trial(device, queue, index, compact, scatter, gather, weightedScatter,
                scatterBaseline, scatterFixed, fixture(s, skew), s, skew ? "skew" : "uniform");
        }
    }
  }
}
