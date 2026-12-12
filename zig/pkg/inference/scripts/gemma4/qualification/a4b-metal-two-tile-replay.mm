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

#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
static void require(bool x, const char *s) {
  if (!x) {
    fprintf(stderr, "%s\n", s);
    exit(1);
  }
}
int main(int argc, char **argv) {
  @autoreleasepool {
    id<MTLDevice> device = MTLCreateSystemDefaultDevice();
    id<MTLCommandQueue> queue = [device newCommandQueue];
    require(
        argc == 4,
        "usage: replay captured-pair.bin dense-Q4.metal ordered-pair.metal");
    FILE *file = fopen(argv[1], "rb");
    uint32_t h[3];
    require(file && fread(h, 4, 3, file) == 3, "fixture header");
    uint32_t rows = h[0], width = h[1], cols = h[2], blocks = width / 32,
             params[] = {rows, width, cols, blocks, 0, 0};
    require(rows == 870 && width == 2816 && cols == 2048, "fixture shape");
    auto buf = [&](size_t bytes) {
      return [device newBufferWithLength:bytes
                                 options:MTLResourceStorageModeShared];
    };
    std::array<id<MTLBuffer>, 5> data;
    size_t sz[] = {4ul * rows * width, 18ul * cols * blocks,
                   18ul * cols * blocks, 4ul * rows * cols, 4ul * rows * cols};
    for (int i = 0; i < 5; i++) {
      data[i] = buf(sz[i]);
      require(fread(data[i].contents, 1, sz[i], file) == sz[i],
              "short fixture");
    }
    require(fgetc(file) == EOF, "oversize fixture");
    fclose(file);

    auto load = [](NSString *name) {
      return [NSString stringWithContentsOfFile:name
                                       encoding:NSUTF8StringEncoding
                                          error:NULL];
    };
    NSString *src = [NSString
        stringWithFormat:@"%@\n%@", load(@(argv[2])), load(@(argv[3]))];
    NSError *err = nil;
    MTLCompileOptions *opt = [MTLCompileOptions new];
    opt.mathMode = MTLMathModeFast;
    auto lib = [device newLibraryWithSource:src options:opt error:&err];
    if (!lib)
      fprintf(stderr, "%s", err.localizedDescription.UTF8String);
    require(lib, "library");
    auto pipeline = [&](NSString *n) {
      return [device
          newComputePipelineStateWithFunction:[lib newFunctionWithName:n]
                                        error:NULL];
    };
    auto exact = pipeline(@"antfly_q4_0_pair_linear"),
         tile = pipeline(@"antfly_q4_0_linear_mm_sg_aligned_tail");
    require(exact && tile, "pipeline");
    auto castInput = buf(sz[0]);
    for (size_t i = 0; i < sz[0] / 4; i++)
      ((float *)castInput.contents)[i] =
          (float)(_Float16)((float *)data[0].contents)[i];
    std::array<std::array<id<MTLBuffer>, 2>, 3> outputs;
    for (auto &pair : outputs)
      for (auto &out : pair) {
        out = buf(sz[3]);
        require(out != nil, "output allocation");
        memset(out.contents, 0x7f, out.length);
      }
    const char *arms[] = {"control", "two_tiles", "cast_control"};
    puts("rotation,arm,gpu_ms");
    for (int rep = 0; rep < 9; rep++)
      for (int i = 0; i < 3; i++) {
        @autoreleasepool {
          int ix = (rep + i) % 3;
          auto a = outputs[ix][0], b = outputs[ix][1];
          auto cm = [queue commandBuffer];
          auto e = [cm computeCommandEncoder];
          [e setBuffer:ix == 2 ? castInput : data[0] offset:0 atIndex:0];
          if (ix == 1) {
            [e setComputePipelineState:tile];
            [e setThreadgroupMemoryLength:8192 atIndex:0];
            [e setBytes:params length:sizeof(params) atIndex:3];
            for (int k = 0; k < 2; k++) {
              [e setBuffer:data[1 + k] offset:0 atIndex:1];
              [e setBuffer:k ? b : a offset:0 atIndex:2];
              [e dispatchThreadgroups:MTLSizeMake(cols / 64, (rows + 31) / 32,
                                                  1)
                  threadsPerThreadgroup:MTLSizeMake(128, 1, 1)];
            }
          } else {
            [e setComputePipelineState:exact];
            [e setBuffer:data[1] offset:0 atIndex:1];
            [e setBuffer:data[2] offset:0 atIndex:2];
            [e setBuffer:a offset:0 atIndex:3];
            [e setBuffer:b offset:0 atIndex:4];
            [e setBytes:params length:sizeof(params) atIndex:5];
            [e dispatchThreads:MTLSizeMake(cols, (rows + 3) / 4, 1)
                threadsPerThreadgroup:MTLSizeMake(8, 8, 1)];
          }
          [e endEncoding];
          [cm commit];
          [cm waitUntilCompleted];
          require(cm.status == MTLCommandBufferStatusCompleted, "GPU failed");
          printf("%d,%s,%.6f\n", rep, arms[ix],
                 1000 * (cm.GPUEndTime - cm.GPUStartTime));
        }
      }
    // Read each result once so CPU comparisons do not idle the GPU between
    // trials.
    for (size_t arm = 0; arm < outputs.size(); arm++) {
      double delta = 0, norm = 0;
      size_t mismatches = 0;
      for (size_t k = 0; k < 2; k++) {
        const auto actual =
            static_cast<const float *>(outputs[arm][k].contents);
        const auto ref = static_cast<const float *>(data[3 + k].contents);
        for (size_t i = 0; i < (size_t)rows * cols; i++) {
          mismatches += memcmp(actual + i, ref + i, sizeof(float)) != 0;
          const double difference = static_cast<double>(actual[i]) - ref[i];
          delta += difference * difference;
          norm += static_cast<double>(ref[i]) * ref[i];
        }
      }
      fprintf(stderr, "%s: mismatches=%zu/%zu relative_l2=%.9g\n", arms[arm],
              mismatches, 2ul * rows * cols, std::sqrt(delta / norm));
      require(arm != 0 || mismatches == 0,
              "ordered control differs from capture");
    }
    size_t diff = 0;
    for (int k = 0; k < 2; k++) {
      auto t = (uint32_t *)outputs[1][k].contents,
           c = (uint32_t *)outputs[2][k].contents;
      for (size_t i = 0; i < (size_t)rows * cols; i++)
        diff += t[i] != c[i];
    }
    fprintf(stderr, "tile_vs_rounded_input_ordered %zu/%zu\n", diff,
            2ul * rows * cols);
  }
}
