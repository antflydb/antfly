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
#import <MetalPerformanceShaders/MetalPerformanceShaders.h>
#import <MetalPerformanceShadersGraph/MetalPerformanceShadersGraph.h>
#include <cstdint>
#include <cstdlib>
#include <cstring>
// Round FP32 to the nearest BF16 value, with ties to even.
static void convert(uint16_t *d, const float *v, size_t n) {
  for (size_t i = 0; i < n; i++) {
    uint32_t x;
    memcpy(&x, v + i, 4);
    d[i] = (x + (0x7fff + ((x >> 16) & 1))) >> 16;
  }
}
extern "C" int antfly_reference_bf16_matrix(const float *x, const float *w,
                                            float *y, size_t m, size_t k,
                                            size_t n) {
  @autoreleasepool {
    static id<MTLDevice> device = MTLCreateSystemDefaultDevice();
    static id<MTLCommandQueue> queue = [device newCommandQueue];
    if (!queue)
      return 1;
    @try {
      id<MTLBuffer> a =
          [device newBufferWithLength:m * k * 2
                              options:MTLResourceStorageModeShared];
      id<MTLBuffer> b =
          [device newBufferWithLength:n * k * 2
                              options:MTLResourceStorageModeShared];
      id<MTLBuffer> c =
          [device newBufferWithLength:m * n * 2
                              options:MTLResourceStorageModeShared];
      if (!a || !b || !c)
        return 2;
      convert((uint16_t *)a.contents, x, m * k);
      convert((uint16_t *)b.contents, w, n * k);
      static MPSGraph *graph = [[MPSGraph alloc] init];
      static MPSGraphTensor *left =
          [graph placeholderWithShape:@[ @(-1), @(-1) ]
                             dataType:MPSDataTypeBFloat16
                                 name:@"input"];
      static MPSGraphTensor *right =
          [graph placeholderWithShape:@[ @(-1), @(-1) ]
                             dataType:MPSDataTypeBFloat16
                                 name:@"weight"];
      static MPSGraphTensor *trans = [graph transposeTensor:right
                                                  dimension:0
                                              withDimension:1
                                                       name:nil];
      static MPSGraphTensor *out =
          [graph matrixMultiplicationWithPrimaryTensor:left
                                       secondaryTensor:trans
                                                  name:@"result"];
      MPSGraphTensorData *input =
          [[MPSGraphTensorData alloc] initWithMTLBuffer:a
                                                  shape:@[ @(m), @(k) ]
                                               dataType:MPSDataTypeBFloat16];
      MPSGraphTensorData *weight =
          [[MPSGraphTensorData alloc] initWithMTLBuffer:b
                                                  shape:@[ @(n), @(k) ]
                                               dataType:MPSDataTypeBFloat16];
      NSDictionary *outputs =
          [graph runWithMTLCommandQueue:queue
                                  feeds:@{left : input, right : weight}
                          targetTensors:@[ out ]
                       targetOperations:nil];
      MPSGraphTensorData *output = outputs[out];
      if (!output || output.dataType != MPSDataTypeBFloat16)
        return 3;
      [output.mpsndarray readBytes:c.contents strideBytes:nullptr];
      const uint16_t *z = (const uint16_t *)c.contents;
      for (size_t i = 0; i < m * n; i++) {
        uint32_t bits = ((uint32_t)z[i]) << 16;
        memcpy(y + i, &bits, 4);
      }
      return 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 4;
    }
  }
}

extern "C" int antfly_reference_bf16_bmm(const float *x, const float *weights,
                                         float *y, size_t heads,
                                         size_t grouped_heads, size_t rows,
                                         size_t keys, size_t width,
                                         bool value) {
  @autoreleasepool {
    @try {
      static id<MTLDevice> device = MTLCreateSystemDefaultDevice();
      static id<MTLCommandQueue> queue = [device newCommandQueue];
      const size_t input_width = value ? keys : width,
                   columns = value ? width : keys;
      id<MTLBuffer> a = [device
                        newBufferWithLength:heads * rows * input_width * 2
                                    options:MTLResourceStorageModeShared],
                    b = [device
                        newBufferWithLength:heads * keys * width * 2
                                    options:MTLResourceStorageModeShared],
                    c = [device
                        newBufferWithLength:heads * rows * columns * 2
                                    options:MTLResourceStorageModeShared];
      if (!a || !b || !c || !queue)
        return 1;
      convert((uint16_t *)a.contents, x, heads * rows * input_width);
      for (size_t h = 0; h < heads; h++)
        convert((uint16_t *)b.contents + h * keys * width,
                weights + (h / (heads / grouped_heads)) * keys * width,
                keys * width);
      static MPSGraph *graph = [[MPSGraph alloc] init];
      static MPSGraphTensor *l =
          [graph placeholderWithShape:@[ @(-1), @(-1), @(-1) ]
                             dataType:MPSDataTypeBFloat16
                                 name:@"lhs"];
      static MPSGraphTensor *r =
          [graph placeholderWithShape:@[ @(-1), @(-1), @(-1) ]
                             dataType:MPSDataTypeBFloat16
                                 name:@"rhs"];
      static MPSGraphTensor *t = [graph transposeTensor:r
                                              dimension:1
                                          withDimension:2
                                                   name:nil];
      static MPSGraphTensor *scores =
          [graph matrixMultiplicationWithPrimaryTensor:l
                                       secondaryTensor:t
                                                  name:@"scores"];
      static MPSGraphTensor *mixed =
          [graph matrixMultiplicationWithPrimaryTensor:l
                                       secondaryTensor:r
                                                  name:@"mixed"];
      MPSGraphTensor *out = value ? mixed : scores;
      MPSGraphTensorData *ld = [[MPSGraphTensorData alloc]
          initWithMTLBuffer:a
                      shape:@[ @(heads), @(rows), @(input_width) ]
                   dataType:MPSDataTypeBFloat16];
      MPSGraphTensorData *rd = [[MPSGraphTensorData alloc]
          initWithMTLBuffer:b
                      shape:@[ @(heads), @(keys), @(width) ]
                   dataType:MPSDataTypeBFloat16];
      NSDictionary *table = [graph runWithMTLCommandQueue:queue
                                                    feeds:@{l : ld, r : rd}
                                            targetTensors:@[ out ]
                                         targetOperations:nil];
      MPSGraphTensorData *result = table[out];
      if (!result || result.dataType != MPSDataTypeBFloat16)
        return 2;
      [result.mpsndarray readBytes:c.contents strideBytes:nullptr];
      uint16_t *raw = (uint16_t *)c.contents;
      for (size_t i = 0; i < heads * rows * columns; i++) {
        uint32_t bits = ((uint32_t)raw[i]) << 16;
        memcpy(y + i, &bits, 4);
      }
      return 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 3;
    }
  }
}

extern "C" int antfly_reference_softmax(const float *input, float *output,
                                        size_t heads, size_t rows,
                                        size_t width) {
  @autoreleasepool {
    @try {
      static id<MTLDevice> dev = MTLCreateSystemDefaultDevice();
      static id<MTLCommandQueue> queue = [dev newCommandQueue];
      static MPSGraph *g = [[MPSGraph alloc] init];
      static MPSGraphTensor *x = [g placeholderWithShape:nil
                                                dataType:MPSDataTypeFloat32
                                                    name:nil];
      static MPSGraphTensor *attention = [g softMaxWithTensor:x
                                                         axis:3
                                                         name:nil];
      static MPSGraphTensor *routing = [g softMaxWithTensor:x axis:1 name:nil];
      MPSGraphTensor *y = heads ? attention : routing;
      NSArray *shape =
          heads ? @[ @1, @(heads), @(rows), @(width) ] : @[ @(rows), @(width) ];
      const size_t n = (heads ? heads : 1) * rows * width;
      id<MTLBuffer> buf = [dev newBufferWithBytes:input
                                           length:n * sizeof(float)
                                          options:MTLResourceStorageModeShared];
      MPSGraphTensorData *t =
          [[MPSGraphTensorData alloc] initWithMTLBuffer:buf
                                                  shape:shape
                                               dataType:MPSDataTypeFloat32];
      MPSGraphTensorData *result = [g runWithMTLCommandQueue:queue
                                                       feeds:@{x : t}
                                               targetTensors:@[ y ]
                                            targetOperations:nil][y];
      if (!result || result.dataType != MPSDataTypeFloat32)
        return 1;
      [result.mpsndarray readBytes:output strideBytes:nullptr];
      return 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 2;
    }
  }
}

static int reference_vector(id<MTLBuffer> a, id<MTLBuffer> b, id<MTLBuffer> c,
                            size_t k, size_t n) {
  @autoreleasepool {
    @try {
      id<MTLDevice> dev = a.device;
      static id<MTLCommandQueue> queue = [dev newCommandQueue];
      static id<MTLComputePipelineState> pso;
      if (!pso) {
        NSString *shader = @R"MSL(
#include <metal_stdlib>
using namespace metal;
kernel void bf16_gemv_simd32_vec8(device const float *x [[buffer(0)]],
                                  device const float *w [[buffer(1)]],
                                  device float *y [[buffer(2)]],
                                  constant uint2 &dims [[buffer(3)]],
                                  uint group [[threadgroup_position_in_grid]],
                                  uint simd [[simdgroup_index_in_threadgroup]],
                                  uint lane [[thread_index_in_simdgroup]]) {
  uint row = group * 4 + simd;
  if (row >= dims.y)
    return;
  uint k = lane * 8;
  float acc = 0.0f;
  for (; k + 3 * 256 + 8 <= dims.x; k += 1024) {
    for (uint i = 0; i < 8; i++) {
      for (uint j = 0; j < 4; j++) {
        uint col = k + j * 256 + i;
        acc += float(bfloat(x[col])) * float(bfloat(w[row * dims.x + col]));
      }
    }
  }
  for (; k + 8 <= dims.x; k += 256) {
    for (uint i = 0; i < 8; i++) {
      uint col = k + i;
      acc += float(bfloat(x[col])) * float(bfloat(w[row * dims.x + col]));
    }
  }
  float s = simd_sum(acc);
  if (lane == 0)
    y[row] = float(bfloat(s));
}
)MSL";
        MTLCompileOptions *opts = [MTLCompileOptions new];
        opts.languageVersion = MTLLanguageVersion3_1;
        opts.mathMode = MTLMathModeSafe;
        NSError *err = nil;
        id<MTLLibrary> lib = [dev newLibraryWithSource:shader
                                               options:opts
                                                 error:&err];
        if (!lib) {
          fprintf(stderr, "%s\n", err.localizedDescription.UTF8String);
          return 2;
        }
        pso = [dev newComputePipelineStateWithFunction:
                       [lib newFunctionWithName:@"bf16_gemv_simd32_vec8"]
                                                 error:&err];
        if (!pso) {
          fprintf(stderr, "%s\n", err.localizedDescription.UTF8String);
          return 3;
        }
      }
      if (!queue || queue.device != dev || !a || !b || !c || k % 8 ||
          pso.threadExecutionWidth != 32)
        return 4;
      id<MTLCommandBuffer> cb = [queue commandBuffer];
      id<MTLComputeCommandEncoder> e = [cb computeCommandEncoder];
      unsigned int dims[2] = {(unsigned)k, (unsigned)n};
      [e setComputePipelineState:pso];
      [e setBuffer:a offset:0 atIndex:0];
      [e setBuffer:b offset:0 atIndex:1];
      [e setBuffer:c offset:0 atIndex:2];
      [e setBytes:dims length:sizeof(dims) atIndex:3];
      [e dispatchThreadgroups:MTLSizeMake((n + 3) / 4, 1, 1)
          threadsPerThreadgroup:MTLSizeMake(128, 1, 1)];
      [e endEncoding];
      [cb commit];
      [cb waitUntilCompleted];
      if (cb.error)
        return 5;
      return 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 6;
    }
  }
}

extern "C" int antfly_reference_bf16_vector(const float *x, const float *w,
                                            float *y, size_t k, size_t n) {
  @autoreleasepool {
    id<MTLDevice> dev = MTLCreateSystemDefaultDevice();
    id<MTLBuffer> a = [dev newBufferWithBytes:x
                                       length:k * 4
                                      options:MTLResourceStorageModeShared],
                  b = [dev newBufferWithBytes:w
                                       length:n * k * 4
                                      options:MTLResourceStorageModeShared],
                  c = [dev newBufferWithLength:n * 4
                                       options:MTLResourceStorageModeShared];
    int status = reference_vector(a, b, c, k, n);
    if (status == 0)
      memcpy(y, c.contents, n * 4);
    return status;
  }
}

static id<MTLLibrary> conversionLibrary(id<MTLDevice> device) {
  static id<MTLLibrary> library = [&] {
    MTLCompileOptions *options = [MTLCompileOptions new];
    options.languageVersion = MTLLanguageVersion3_1;
    NSError *error = nil;
    id<MTLLibrary> result = [device newLibraryWithSource:@R"MSL(
#include <metal_stdlib>
using namespace metal;
kernel void pack_bf16(device const float *input [[buffer(0)]],
                      device ushort *output [[buffer(1)]],
                      uint i [[thread_position_in_grid]]) {
  uint bits = as_type<uint>(input[i]);
  output[i] = (bits + 0x7fff + ((bits >> 16) & 1)) >> 16;
}
kernel void widen_bf16(device const ushort *input [[buffer(0)]],
                       device float *output [[buffer(1)]],
                       uint i [[thread_position_in_grid]]) {
  output[i] = as_type<float>(uint(input[i]) << 16);
}
)MSL"
                                                 options:options
                                                   error:&error];
    if (error)
      fprintf(stderr, "%s\n", error.localizedDescription.UTF8String);
    return result;
  }();
  return library;
}
static id<MTLComputePipelineState> conversion(id<MTLDevice> device,
                                              NSString *name) {
  NSError *error = nil;
  return
      [device newComputePipelineStateWithFunction:[conversionLibrary(device)
                                                      newFunctionWithName:name]
                                            error:&error];
}
static void encodeConversion(id<MTLCommandBuffer> cmd, id<MTLBuffer> a,
                             id<MTLBuffer> b, size_t count,
                             id<MTLComputePipelineState> pipeline) {
  auto encoder = [cmd computeCommandEncoder];
  [encoder setComputePipelineState:pipeline];
  [encoder setBuffer:a offset:0 atIndex:0];
  [encoder setBuffer:b offset:0 atIndex:1];
  [encoder dispatchThreads:MTLSizeMake(count, 1, 1)
      threadsPerThreadgroup:MTLSizeMake(256, 1, 1)];
  [encoder endEncoding];
}
extern "C" int antfly_reference_device_bf16_matrix(void *input, void *weight,
                                                   void *output, size_t m,
                                                   size_t k, size_t n) {
  @autoreleasepool {
    @try {
      id<MTLBuffer> x = (__bridge id<MTLBuffer>)input,
                    w = (__bridge id<MTLBuffer>)weight,
                    y = (__bridge id<MTLBuffer>)output;
      if (!x || !w || !y || x.device != w.device || x.device != y.device)
        return 1;
      if (x.length / 4 < m * k || w.length / 4 < n * k || y.length / 4 < m * n)
        return 2;
      if (m == 1)
        return reference_vector(x, w, y, k, n);
      id<MTLDevice> device = x.device;
      static id<MTLCommandQueue> queue = [device newCommandQueue];
      static auto pack = conversion(device, @"pack_bf16");
      static auto widen = conversion(device, @"widen_bf16");
      auto a = [device newBufferWithLength:m * k * 2
                                   options:MTLResourceStorageModeShared];
      auto b = [device newBufferWithLength:n * k * 2
                                   options:MTLResourceStorageModeShared];
      auto c = [device newBufferWithLength:m * n * 2
                                   options:MTLResourceStorageModeShared];
      if (!a || !b || !c || !pack || !widen)
        return 3;
      static const bool bound_result = [] {
        const char *value = std::getenv("ANTFLY_DIFFUSIONGEMMA_MPS_BOUND_RESULT");
        return value && std::strcmp(value, "1") == 0;
      }();
      MPSCommandBuffer *command = bound_result
          ? [MPSCommandBuffer commandBufferFromCommandQueue:queue] : nil;
      id<MTLCommandBuffer> prep = bound_result ? command : [queue commandBuffer];
      if (!prep)
        return 4;
      encodeConversion(prep, x, a, m * k, pack);
      encodeConversion(prep, w, b, n * k, pack);
      if (!bound_result) {
        [prep commit];
        [prep waitUntilCompleted];
        if (prep.error)
          return 4;
      }
      static MPSGraph *graph = [[MPSGraph alloc] init];
      static MPSGraphTensor *left =
          [graph placeholderWithShape:@[ @(-1), @(-1) ]
                             dataType:MPSDataTypeBFloat16
                                 name:@"input"];
      static MPSGraphTensor *right =
          [graph placeholderWithShape:@[ @(-1), @(-1) ]
                             dataType:MPSDataTypeBFloat16
                                 name:@"weight"];
      static auto trans = [graph transposeTensor:right
                                       dimension:0
                                   withDimension:1
                                            name:nil];
      static auto out = [graph matrixMultiplicationWithPrimaryTensor:left
                                                     secondaryTensor:trans
                                                                name:@"result"];
      MPSGraphTensorData *xt =
          [[MPSGraphTensorData alloc] initWithMTLBuffer:a
                                                  shape:@[ @(m), @(k) ]
                                               dataType:MPSDataTypeBFloat16];
      MPSGraphTensorData *wt =
          [[MPSGraphTensorData alloc] initWithMTLBuffer:b
                                                  shape:@[ @(n), @(k) ]
                                               dataType:MPSDataTypeBFloat16];
      id<MTLCommandBuffer> finish = command;
      if (bound_result) {
        MPSGraphTensorData *yt =
            [[MPSGraphTensorData alloc] initWithMTLBuffer:c
                                                    shape:@[ @(m), @(n) ]
                                                 dataType:MPSDataTypeBFloat16];
        if (!yt)
          return 5;
        // MPSGraph may commit and continue. Keep encoding on the wrapper so
        // widening consumes the graph's write to the supplied BF16 buffer.
        [graph encodeToCommandBuffer:command
                               feeds:@{left : xt, right : wt}
                    targetOperations:nil
                   resultsDictionary:@{out : yt}
                 executionDescriptor:nil];
      } else {
        MPSGraphTensorData *result =
            [graph runWithMTLCommandQueue:queue
                                    feeds:@{left : xt, right : wt}
                            targetTensors:@[ out ]
                         targetOperations:nil][out];
        if (!result || result.dataType != MPSDataTypeBFloat16)
          return 5;
        finish = [queue commandBuffer];
        [result.mpsndarray exportDataWithCommandBuffer:finish
                                              toBuffer:c
                                   destinationDataType:MPSDataTypeBFloat16
                                                offset:0
                                            rowStrides:nullptr];
      }
      encodeConversion(finish, c, y, m * n, widen);
      [finish commit];
      [finish waitUntilCompleted];
      if (finish.error)
        return 6;

      return 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 7;
    }
  }
}

extern "C" int antfly_reference_device_rms(void *input, void *weights,
                                           void *output, size_t rows,
                                           size_t width, float eps) {
  @autoreleasepool {
    @try {
      auto x = (__bridge id<MTLBuffer>)input,
           w = (__bridge id<MTLBuffer>)weights,
           y = (__bridge id<MTLBuffer>)output;
      if (!x || !y || x.device != y.device || (w && w.device != x.device) ||
          (width != 256 && width != 512 && width != 2816))
        return 1;
      if (x.length / 4 < rows * width || y.length / 4 < rows * width ||
          (w && w.length / 4 < width))
        return 2;
      auto device = x.device;
      static auto queue = [device newCommandQueue];
      static id<MTLComputePipelineState> pipeline = [&] {
        MTLCompileOptions *options = [MTLCompileOptions new];
        options.languageVersion = MTLLanguageVersion3_1;
        options.mathMode = MTLMathModeSafe;
        NSError *error = nil;
        auto library = [device newLibraryWithSource:@R"MSL(
#include <metal_stdlib>
using namespace metal;
struct RmsArgs {
  uint rows, width, weighted;
  float epsilon;
};
kernel void rms_partial_simd32(device const float *x [[buffer(0)]],
                               device const float *w [[buffer(1)]],
                               device float *y [[buffer(2)]],
                               constant RmsArgs &p [[buffer(3)]],
                               uint row [[threadgroup_position_in_grid]],
                               uint lane [[thread_index_in_simdgroup]]) {
#pragma clang fp contract(off)
  uint width = p.width;
  uint base = row * width;
  float val = 0;
  if (width == 2816) {
    uint parts = min(44u, (8192 + p.rows - 1) / p.rows),
         chunk = (width + parts - 1) / parts;
    uint count = (width + chunk - 1) / chunk;
    threadgroup float partial[44];
    for (uint j = 0; j < count; j++) {
      float s = 0;
      uint lo = j * chunk, hi = min(width, lo + chunk);
      for (uint k = lo + lane; k < hi; k += 32) {
        float v = x[base + k];
        s = s + v * v;
      }
      for (uint step = 16; step; step /= 2) {
        float b = simd_shuffle_down(s, step);
        if (lane < step)
          s += b;
      }
      if (lane == 0)
        partial[j] = s;
    }
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint j = lane; j < count; j += 32)
      val += partial[j];
    for (uint step = 1; step < 32; step *= 2) {
      float b = simd_shuffle_down(val, step);
      if ((lane % (2 * step)) == 0)
        val += b;
    }
  } else if (width == 256 && p.rows * width >= 65536) {
    if (lane < 16)
      for (uint block = 0; block < 4; block++)
        for (uint c = 0; c < 4; c++) {
          float v = x[base + (lane + block * 16) * 4 + c];
          val += v * v;
        }
    for (uint step = 8; step; step /= 2) {
      float b = simd_shuffle_down(val, step);
      if (lane < step)
        val += b;
    }
  } else {
    float accum[8] = {};
    for (uint block = 0; block < width / 256; block++)
      for (uint c = 0; c < 8; c++) {
        float v = x[base + block * 256 + lane * 8 + c];
        accum[c] += v * v;
      }
    for (uint c = 0; c < 8; c++)
      val += accum[c];
    for (uint step = 1; step < 32; step *= 2) {
      float b = simd_shuffle_down(val, step);
      if (lane % (2 * step) == 0)
        val += b;
    }
  }
  float inv = 1.0f / precise::sqrt(simd_broadcast_first(val) / float(width) +
                                   p.epsilon);
  for (uint i = lane; i < width; i += 32)
    y[base + i] = (x[base + i] * inv) * (p.weighted ? w[i] : 1.0f);
}
)MSL"
                                            options:options
                                              error:&error];
        if (!library) {
          fprintf(stderr, "%s\n", error.localizedDescription.UTF8String);
          return (id<MTLComputePipelineState>)nil;
        }
        auto result =
            [device newComputePipelineStateWithFunction:
                        [library newFunctionWithName:@"rms_partial_simd32"]
                                                  error:&error];
        return result;
      }();
      if (!pipeline || pipeline.threadExecutionWidth != 32)
        return 3;
      auto command = [queue commandBuffer];
      auto encoder = [command computeCommandEncoder];
      struct Params {
        uint32_t rows, width, weighted;
        float eps;
      } p{(uint32_t)rows, (uint32_t)width, (uint32_t)!!w, eps};
      [encoder setComputePipelineState:pipeline];
      [encoder setBuffer:x offset:0 atIndex:0];
      [encoder setBuffer:w ? w : x offset:0 atIndex:1];
      [encoder setBuffer:y offset:0 atIndex:2];
      [encoder setBytes:&p length:sizeof(p) atIndex:3];
      [encoder dispatchThreadgroups:MTLSizeMake(rows, 1, 1)
              threadsPerThreadgroup:MTLSizeMake(32, 1, 1)];
      [encoder endEncoding];
      [command commit];
      [command waitUntilCompleted];
      return command.error ? 4 : 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 5;
    }
  }
}
