// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// Offline replay. Compile with clang++ -fobjc-arc -O2 -framework Foundation
// -framework Metal.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include <algorithm>
#include <cmath>
#include <cstdio>
#include <vector>

struct Head {
  unsigned heads, width, rotary, pos;
  float theta, freq, eps, scale;
  unsigned consecutive, perRow, period;
};
struct Cache {
  unsigned total, rows, cols, page, kStride, vStride;
};
struct Norm {
  unsigned heads, width;
  float eps;
};

int main(int argc, char **argv) {
  @autoreleasepool {
    if (argc != 2)
      return 2;
    NSError *err = nil;
    auto source = [NSString stringWithContentsOfFile:@(argv[1])
                                            encoding:NSUTF8StringEncoding
                                               error:&err];
    auto dev = MTLCreateSystemDefaultDevice();
    if (!dev || !source)
      return 2;
    auto queue = [dev newCommandQueue];
    auto options = [MTLCompileOptions new];
    options.mathMode = MTLMathModeSafe;
    auto lib = [dev newLibraryWithSource:source options:options error:&err];
    if (!lib) {
      NSLog(@"%@", err);
      return 2;
    }
    auto ordinary = [dev newLibraryWithSource:source
                                      options:[MTLCompileOptions new]
                                        error:&err];
    if (!ordinary) {
      NSLog(@"%@", err);
      return 2;
    }
    auto pipeline = [&](id<MTLLibrary> owner, NSString *name) {
      auto pipe = [dev
          newComputePipelineStateWithFunction:[owner newFunctionWithName:name]
                                        error:&err];
      if (!pipe) {
        NSLog(@"%@", err);
        exit(2);
      }
      return pipe;
    };
    auto rope = pipeline(lib, @"antfly_apply_head_rms_rope");
    auto norm = pipeline(ordinary, @"antfly_apply_rms_norm_rows");
    auto seed = pipeline(lib, @"control_seed");
    auto fused = pipeline(lib, @"antfly_prefill_split_heads_f16_pages");
    bool exact = true;
    for (unsigned rows : {166u, 870u, 896u})
      for (unsigned width : {256u, 512u}) {
        @autoreleasepool {
          unsigned kh = width == 256 ? 8 : 2, cols = kh * width,
                   pos = rows == 166 ? 3584 : 0;
          Cache cache = {pos + rows + 3, rows, cols, 16, cols + 8, cols};
          unsigned pages = (cache.total + 15) / 16, slots = pages * 16;
          auto buf = [&](size_t size) {
            return [dev newBufferWithLength:size
                                    options:MTLResourceStorageModeShared];
          };
          auto floats = [&](unsigned n, unsigned salt) {
            auto b = buf(n * 4);
            unsigned state = salt;
            for (unsigned i = 0; i < n; ++i) {
              state = state * 1664525u + 1013904223u;
              ((float *)b.contents)[i] =
                  (int(state >> 9) - 4194304) / 2097152.f;
            }
            return b;
          };
          auto q = floats(rows * 16 * width, 1), k = floats(rows * cols, 2);
          auto v = width == 512 ? k : floats(rows * cols, 3);
          auto qw = floats(width, 4), kw = floats(width, 5),
               ones = buf(width * 4);
          std::fill_n((float *)ones.contents, width, 1.f);
          auto kt = buf(k.length), vt = buf(v.length), table = buf(pages * 4);
          for (unsigned i = 0; i < pages; ++i)
            ((unsigned *)table.contents)[i] = (pages - i - 1) * 16;
          auto qo = buf(q.length), ko = buf(slots * cache.kStride * 2),
               vo = buf(slots * cols * 2);
          auto qr = buf(q.length), kr = buf(ko.length), vr = buf(vo.length);
          for (id<MTLBuffer> b in @[ qo, ko, vo, qr, kr, vr ])
            memset(b.contents, 0xbc, b.length);
          Head h[] = {{rows * 16, width, width == 256 ? width : width / 4, pos,
                       10000, 1, 0, sqrtf(float(width)), 0, 16, 0},
                      {rows * kh, width, width == 256 ? width : width / 4, pos,
                       10000, 1, 0, 1, 0, kh, 0},
                      {rows * kh, width, 0, pos, 0, 0, 1e-6f, 1, 0, kh, 0}};
          Norm n = {rows * kh, width, 1e-6f};
          std::vector<double> ms[2];
          for (int i = 0; i < 8; ++i) {
            bool candidate = i % 4 == 1 || i % 4 == 2;
            auto cb = [queue commandBuffer];
            auto enc = [cb computeCommandEncoder];
            auto bind = [&](id<MTLComputePipelineState> p,
                            NSArray<id<MTLBuffer>> *buffers) {
              [enc setComputePipelineState:p];
              for (NSUInteger j = 0; j < buffers.count; ++j)
                [enc setBuffer:buffers[j] offset:0 atIndex:j];
            };
            auto grid = [&](unsigned groups, unsigned threads) {
              [enc dispatchThreadgroups:MTLSizeMake(groups, 1, 1)
                  threadsPerThreadgroup:MTLSizeMake(threads, 1, 1)];
            };
            if (candidate) {
              bind(fused, @[ q, k, v, qw, kw, qo, ko, vo, table ]);
              [enc setBytes:h length:sizeof(h) atIndex:9];
              [enc setBytes:&cache length:sizeof(cache) atIndex:10];
              grid((h[0].heads + h[1].heads + (h[2].heads + 31) / 32 + 3) / 4,
                   128);
            } else {
              for (unsigned j = 0; j < 2; ++j) {
                bind(rope, j == 0 ? @[ q, qw, qr ] : @[ k, kw, kt ]);
                [enc setBytes:&h[j] length:sizeof(Head) atIndex:3];
                [enc setThreadgroupMemoryLength:1024 atIndex:0];
                grid(h[j].heads, 256);
              }
              bind(norm, @[ v, ones, vt ]);
              [enc setBytes:&n length:sizeof(n) atIndex:3];
              [enc dispatchThreads:MTLSizeMake(n.heads, 1, 1)
                  threadsPerThreadgroup:MTLSizeMake(std::min(1024u, n.heads), 1,
                                                    1)];
              [enc memoryBarrierWithScope:MTLBarrierScopeBuffers];
              bind(seed, @[ kt, vt, kr, vr, table ]);
              [enc setBytes:&cache length:sizeof(cache) atIndex:5];
              [enc dispatchThreads:MTLSizeMake(rows * cols, 1, 1)
                  threadsPerThreadgroup:MTLSizeMake(1024, 1, 1)];
            }
            [enc endEncoding];
            [cb commit];
            [cb waitUntilCompleted];
            if (cb.error) {
              NSLog(@"%@", cb.error);
              return 2;
            }
            if (i >= 2)
              ms[candidate].push_back((cb.GPUEndTime - cb.GPUStartTime) * 1e3);
          }
          auto different = [](id<MTLBuffer> a, id<MTLBuffer> b, size_t word) {
            size_t count = 0;
            for (size_t i = 0; i < a.length; i += word)
              count += memcmp((char *)a.contents + i, (char *)b.contents + i,
                              word) != 0;
            return count;
          };
          auto qe = different(qo, qr, 4), ke = different(ko, kr, 2),
               ve = different(vo, vr, 2);
          // Check one head per row using a separate double-precision CPU
          // calculation. Check the physical K and V offsets independently of
          // the GPU-to-GPU comparison.
          double squaredError = 0, squaredReference = 0;
          for (unsigned kind = 0; kind < 3; ++kind)
            for (unsigned row = 0; row < rows; ++row) {
              const Head &params = h[kind];
              const unsigned column = (row % params.perRow) * width;
              const unsigned base = row * params.perRow * width + column;
              const float *in = (const float *)(kind == 0   ? q
                                                : kind == 1 ? k
                                                            : v)
                                    .contents +
                                base;
              const float *weight =
                  (const float *)(kind == 0 ? qw : kw).contents;
              double squares = 0;
              for (unsigned j = 0; j < width; ++j)
                squares += double(in[j]) * in[j];
              double scale =
                  params.scale / std::sqrt(squares / width + params.eps);
              unsigned logical = cache.total - rows + row;
              unsigned physical =
                  (pages - 1 - logical / 16) * 16 + logical % 16;
              for (unsigned j = 0; j < width; ++j) {
                double value =
                    double(in[j]) * scale * (kind == 2 ? 1 : weight[j]);
                unsigned pair = j % (width / 2);
                if (kind != 2 && pair < params.rotary / 2) {
                  double angle =
                      (pos + row) * std::pow(double(params.theta),
                                             -2.0 * pair / params.rotary);
                  double x = in[pair] * scale * weight[pair];
                  double y =
                      in[pair + width / 2] * scale * weight[pair + width / 2];
                  value = j < width / 2
                              ? x * std::cos(angle) - y * std::sin(angle)
                              : x * std::sin(angle) + y * std::cos(angle);
                }
                double actual =
                    kind == 0 ? ((float *)qo.contents)[base + j]
                    : kind == 1
                        ? ((__fp16 *)ko
                               .contents)[physical * cache.kStride + column + j]
                        : ((__fp16 *)vo.contents)[physical * cache.vStride +
                                                  column + j];
                squaredError += (actual - value) * (actual - value);
                squaredReference += value * value;
              }
            }
          double relativeError = std::sqrt(squaredError / squaredReference);
          exact &= relativeError < 0.001;
          exact &= !qe && !ke && !ve;
          for (auto &times : ms)
            std::sort(times.begin(), times.end());
          printf("%s rows=%u width=%u q_diff=%zu k_diff=%zu v_diff=%zu "
                 "cpu_rel_l2=%.8f control_ms=%.4f fused_ms=%.4f\n",
                 dev.name.UTF8String, rows, width, qe, ke, ve, relativeError,
                 ms[0][1], ms[1][1]);
        }
      }
    return exact ? 0 : 1;
  }
}
