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

#include <dispatch/dispatch.h>
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#import <MetalPerformanceShaders/MetalPerformanceShaders.h>
#import <MetalPerformanceShadersGraph/MetalPerformanceShadersGraph.h>
#include <cerrno>
#include <cstdint>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <cstdlib>
#include <cstring>
#include <mutex>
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

struct BatchedProducts {
  MPSGraph *graph;
  MPSGraphTensor *lhs, *rhs, *scores, *mixed;
};

static const BatchedProducts &batchedProducts() {
  static const BatchedProducts plan = [] {
    MPSGraph *g = [[MPSGraph alloc] init];
    NSArray *shape = @[ @(-1), @(-1), @(-1) ];
    MPSGraphTensor *l = [g placeholderWithShape:shape dataType:MPSDataTypeBFloat16 name:@"lhs"];
    MPSGraphTensor *r = [g placeholderWithShape:shape dataType:MPSDataTypeBFloat16 name:@"rhs"];
    MPSGraphTensor *t = [g transposeTensor:r dimension:1 withDimension:2 name:nil];
    return BatchedProducts{g, l, r,
        [g matrixMultiplicationWithPrimaryTensor:l secondaryTensor:t name:@"scores"],
        [g matrixMultiplicationWithPrimaryTensor:l secondaryTensor:r name:@"mixed"]};
  }();
  return plan;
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
      const auto &plan = batchedProducts();
      MPSGraph *graph = plan.graph;
      MPSGraphTensor *l = plan.lhs, *r = plan.rhs, *out = value ? plan.mixed : plan.scores;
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

struct SoftmaxGraph {
  MPSGraph *graph;
  MPSGraphTensor *input;
  MPSGraphTensor *attention;
  MPSGraphTensor *routing;
};

static const SoftmaxGraph &softmaxGraphPlan() {
  static const SoftmaxGraph plan = [] {
    MPSGraph *g = [[MPSGraph alloc] init];
    MPSGraphTensor *x = [g placeholderWithShape:nil dataType:MPSDataTypeFloat32 name:nil];
    return SoftmaxGraph{g, x, [g softMaxWithTensor:x axis:3 name:nil],
                        [g softMaxWithTensor:x axis:1 name:nil]};
  }();
  return plan;
}

extern "C" int antfly_reference_softmax(const float *input, float *output,
                                        size_t heads, size_t rows,
                                        size_t width) {
  @autoreleasepool {
    @try {
      static id<MTLDevice> dev = MTLCreateSystemDefaultDevice();
      static id<MTLCommandQueue> queue = [dev newCommandQueue];
      const auto &plan = softmaxGraphPlan();
      MPSGraph *g = plan.graph;
      MPSGraphTensor *x = plan.input, *y = heads ? plan.attention : plan.routing;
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

// The caller retains both spans and synchronizes the producing queue before
// entry. The graph writes FP32 directly to the consumer's Metal allocation.
extern "C" int antfly_reference_device_softmax(void *input, void *output,
                                               size_t heads, size_t rows,
                                               size_t width) {
  @autoreleasepool {
    @try {
      id<MTLBuffer> src = (__bridge id<MTLBuffer>)input;
      id<MTLBuffer> dst = (__bridge id<MTLBuffer>)output;
      const size_t batches = heads ? heads : 1;
      if (!src || !dst || !rows || !width || batches > SIZE_MAX / rows ||
          batches * rows > SIZE_MAX / width / sizeof(float)) return 1;
      const size_t bytes = batches * rows * width * sizeof(float);
      if (src.length < bytes || dst.length < bytes || src.device != dst.device) return 1;
      static id<MTLCommandQueue> queue = [MTLCreateSystemDefaultDevice() newCommandQueue];
      if (!queue || queue.device != src.device) return 1;
      NSArray *shape = heads ? @[ @1, @(heads), @(rows), @(width) ] : @[ @(rows), @(width) ];
      MPSGraphTensorData *x = [[MPSGraphTensorData alloc] initWithMTLBuffer:src shape:shape dataType:MPSDataTypeFloat32];
      MPSGraphTensorData *y = [[MPSGraphTensorData alloc] initWithMTLBuffer:dst shape:shape dataType:MPSDataTypeFloat32];
      MPSCommandBuffer *cmd = [MPSCommandBuffer commandBufferFromCommandQueue:queue];
      if (!x || !y || !cmd) return 2;
      const auto &plan = softmaxGraphPlan();
      MPSGraphTensor *node = heads ? plan.attention : plan.routing;
      [plan.graph encodeToCommandBuffer:cmd feeds:@{plan.input : x} targetOperations:nil
                      resultsDictionary:@{node : y} executionDescriptor:nil];
      [cmd commit];
      [cmd waitUntilCompleted];
      return cmd.error ? 3 : 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 4;
    }
  }
}

template<bool PackedWeight = false>
static int reference_vector(id<MTLBuffer> a, id<MTLBuffer> b, id<MTLBuffer> c,
                            size_t k, size_t n, size_t weightOffset = 0,
                            size_t inputOffset = 0, size_t outputOffset = 0,
                            NSMutableArray<id<MTLCommandBuffer>> *pending = nil,
                            id<MTLCommandBuffer> batch = nil) {
  @autoreleasepool {
    @try {
      id<MTLDevice> dev = a.device;
      static id<MTLCommandQueue> queue = [dev newCommandQueue];
      static id<MTLComputePipelineState> pso = [&]() -> id<MTLComputePipelineState> {
        NSString *shader = @R"MSL(
#include <metal_stdlib>
using namespace metal;
#if PACKED_WEIGHT
typedef bfloat weight_element;
#else
typedef float weight_element;
#endif
kernel void bf16_gemv_simd32_vec8(device const float *x [[buffer(0)]],
                                  device const weight_element *w [[buffer(1)]],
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
        opts.preprocessorMacros = @{@"PACKED_WEIGHT": @(PackedWeight ? 1 : 0)};
        NSError *err = nil;
        id<MTLLibrary> lib = [dev newLibraryWithSource:shader
                                               options:opts
                                                 error:&err];
        if (!lib) {
          fprintf(stderr, "%s\n", err.localizedDescription.UTF8String);
          return nil;
        }
        auto pipeline = [dev newComputePipelineStateWithFunction:
                       [lib newFunctionWithName:@"bf16_gemv_simd32_vec8"]
                                                   error:&err];
        if (!pipeline)
          fprintf(stderr, "%s\n", err.localizedDescription.UTF8String);
        return pipeline;
      }();
      if (!queue || queue.device != dev || !a || !b || !c || !k || k % 8 ||
          !n || n > UINT32_MAX / k || pso.threadExecutionWidth != 32)
        return 4;
      id<MTLCommandBuffer> cb = batch ?: [queue commandBuffer];
      id<MTLComputeCommandEncoder> e = [cb computeCommandEncoder];
      if (!cb || !e)
        return 4;
      unsigned int dims[2] = {(unsigned)k, (unsigned)n};
      [e setComputePipelineState:pso];
      [e setBuffer:a offset:inputOffset atIndex:0];
      [e setBuffer:b offset:weightOffset atIndex:1];
      [e setBuffer:c offset:outputOffset atIndex:2];
      [e setBytes:dims length:sizeof(dims) atIndex:3];
      [e dispatchThreadgroups:MTLSizeMake((n + 3) / 4, 1, 1)
          threadsPerThreadgroup:MTLSizeMake(128, 1, 1)];
      [e endEncoding];
      if (batch) return 0;
      [cb commit];
      if (pending) {
        [pending addObject:cb];
        return 0;
      }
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
                             id<MTLComputePipelineState> pipeline,
                             size_t inputOffset = 0, size_t outputOffset = 0) {
  auto encoder = [cmd computeCommandEncoder];
  [encoder setComputePipelineState:pipeline];
  [encoder setBuffer:a offset:inputOffset atIndex:0];
  [encoder setBuffer:b offset:outputOffset atIndex:1];
  [encoder dispatchThreads:MTLSizeMake(count, 1, 1)
      threadsPerThreadgroup:MTLSizeMake(256, 1, 1)];
  [encoder endEncoding];
}
extern "C" int antfly_reference_device_bf16_bmm(void *input, void *weights,
    void *output, size_t heads, size_t groups, size_t rows, size_t keys,
    size_t width, bool value) {
  @autoreleasepool {
    @try {
      id<MTLBuffer> x = (__bridge id<MTLBuffer>)input;
      id<MTLBuffer> w = (__bridge id<MTLBuffer>)weights;
      id<MTLBuffer> y = (__bridge id<MTLBuffer>)output;
      if (!x || !w || !y || !groups || !heads || heads % groups || !rows ||
          !keys || !width || x.device != w.device || x.device != y.device) return 1;
      const size_t in = value ? keys : width, out = value ? width : keys;
      // The conversion kernels index with uint. Bound each complete span
      // before multiplication, including repeated K/V heads.
      if (heads > UINT32_MAX / rows / in || heads > UINT32_MAX / keys / width ||
          heads > UINT32_MAX / rows / out) return 1;
      const size_t nx = heads * rows * in, bank = keys * width, ny = heads * rows * out;
      if (nx > x.length / 4 || groups * bank > w.length / 4 || ny > y.length / 4) return 1;
      id<MTLDevice> device = x.device;
      static id<MTLCommandQueue> queue = [device newCommandQueue];
      static auto pack = conversion(device, @"pack_bf16"), widen = conversion(device, @"widen_bf16");
      if (queue.device != device || !pack || !widen) return 2;
      // Heads belonging to one KV group are contiguous in [head,row,column].
      // Folding them into the graph's row dimension permits one compact KV
      // operand for both score and value products, with no repeated-head blits.
      static const bool fold_heads = [] {
        const char *option = std::getenv("ANTFLY_DIFFUSIONGEMMA_METAL_COMPACT_KV");
        return option && std::strcmp(option, "1") == 0;
      }();
      const size_t batches = fold_heads ? groups : heads;
      const size_t graph_rows = rows * (heads / batches);
      auto a = [device newBufferWithLength:nx * 2 options:MTLResourceStorageModePrivate];
      auto b = [device newBufferWithLength:batches * bank * 2 options:MTLResourceStorageModePrivate];
      auto c = [device newBufferWithLength:ny * 2 options:MTLResourceStorageModePrivate];
      auto compact = groups == batches ? b :
          [device newBufferWithLength:groups * bank * 2 options:MTLResourceStorageModePrivate];
      MPSCommandBuffer *cmd = [MPSCommandBuffer commandBufferFromCommandQueue:queue];
      if (!a || !b || !c || !compact || !cmd) return 2;
      encodeConversion(cmd, x, a, nx, pack);
      encodeConversion(cmd, w, compact, groups * bank, pack);
      if (groups != batches) {
        auto blit = [cmd blitCommandEncoder];
        for (size_t h = 0; h < heads; ++h)
          [blit copyFromBuffer:compact sourceOffset:h / (heads / groups) * bank * 2
                      toBuffer:b destinationOffset:h * bank * 2 size:bank * 2];
        [blit endEncoding];
      }
      auto data = [](id<MTLBuffer> buf, NSArray *shape) {
        return [[MPSGraphTensorData alloc] initWithMTLBuffer:buf shape:shape dataType:MPSDataTypeBFloat16];
      };
      auto lhs = data(a, @[ @(batches), @(graph_rows), @(in) ]);
      auto rhs = data(b, @[ @(batches), @(keys), @(width) ]);
      auto dst = data(c, @[ @(batches), @(graph_rows), @(out) ]);
      const auto &plan = batchedProducts();
      MPSGraphTensor *node = value ? plan.mixed : plan.scores;
      [plan.graph encodeToCommandBuffer:cmd feeds:@{plan.lhs : lhs, plan.rhs : rhs}
                       targetOperations:nil resultsDictionary:@{node : dst} executionDescriptor:nil];
      encodeConversion(cmd, c, y, ny, widen);
      [cmd commit];
      [cmd waitUntilCompleted];
      return cmd.error ? 3 : 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 4;
    }
  }
}

static int readBf16Weight(id<MTLBuffer> b, int fd, uint64_t offset, size_t bytes) {
  if (bytes > b.length || offset > INT64_MAX || bytes > INT64_MAX - offset)
    return 2;
  size_t done = 0;
  while (done < bytes) {
    const ssize_t count = pread(fd, (uint8_t *)b.contents + done,
                                bytes - done, (off_t)(offset + done));
    if (count < 0 && errno == EINTR)
      continue;
    if (count <= 0)
      return 8;
    done += (size_t)count;
  }
  return 0;
}

// Keep a GGUF slice mapped until its synchronous GPU consumer finishes.
// Bind the expert at its byte offset within the first mapped page.
static id<MTLBuffer> mappedBf16Buffer(id<MTLDevice> device, int fd, uint64_t offset,
                                      size_t bytes, size_t *offsetInBuffer) {
  struct stat st;
  if (offset % sizeof(uint16_t) || fstat(fd, &st) || !S_ISREG(st.st_mode) ||
      st.st_size < 0 || offset > (uint64_t)st.st_size ||
      bytes > (uint64_t)st.st_size - offset)
    return nil;
  const size_t page = (size_t)getpagesize();
  size_t prefix = offset % page;
  if (bytes > SIZE_MAX - prefix - (page - 1)) return nil;
  size_t length = ((bytes + prefix + page - 1) / page) * page;
  if (length > device.maxBufferLength) return nil;
  void *pages = mmap(nullptr, length, PROT_READ | PROT_WRITE, MAP_PRIVATE,
                     fd, (off_t)(offset - prefix));
  if (pages == MAP_FAILED) return nil;
  id<MTLBuffer> buffer = [device newBufferWithBytesNoCopy:pages length:length
      options:MTLResourceStorageModeShared deallocator:^(void *ptr, NSUInteger size) {
        munmap(ptr, size);
      }];
  if (!buffer) {
    munmap(pages, length);
    return nil;
  }
  *offsetInBuffer = prefix;
  return buffer;
}

static MPSGraphTensorData *mappedBf16WeightView(id<MTLBuffer> buffer,
                                                size_t offset, size_t n, size_t k) {
  if (@available(macOS 15.0, *)) {
    if (!buffer) return nil;
    auto desc = [MPSNDArrayDescriptor descriptorWithDataType:MPSDataTypeBFloat16
                                                       shape:@[ @(n), @(k) ]];
    @try {
      auto array = [[MPSNDArray alloc] initWithBuffer:buffer offset:offset descriptor:desc];
      if (array) return [[MPSGraphTensorData alloc] initWithMPSNDArray:array];
    } @catch (NSException *) {
      // A device may require stricter alignment for this matrix view.
    }
  }
  return nil;
}

static MPSGraphTensorData *mappedBf16Weight(id<MTLDevice> device, int fd,
                                            uint64_t offset, size_t n, size_t k) {
  if (@available(macOS 15.0, *)) {
    size_t prefix = 0;
    id<MTLBuffer> buffer = mappedBf16Buffer(device, fd, offset, n * k * sizeof(uint16_t), &prefix);
    return mappedBf16WeightView(buffer, prefix, n, k);
  }
  return nil;
}

// The file contents are read on every call. Only a completed projection can
// return its staging allocation, and concurrent calls never share live storage.
struct Bf16WeightStaging {
  std::mutex mutex;
  id<MTLBuffer> spare = nil;

  id<MTLBuffer> take(id<MTLDevice> device, size_t bytes) {
    std::lock_guard<std::mutex> lock(mutex);
    if (spare.device != device || spare.length < bytes) return nil;
    id<MTLBuffer> result = spare;
    spare = nil;
    return result;
  }

  void put(id<MTLBuffer> buffer) {
    std::lock_guard<std::mutex> lock(mutex);
    if (buffer.length >= spare.length || buffer.device != spare.device) spare = buffer;
  }
};

// The canonical checkpoint profile was qualified on the M4 Max.
extern "C" bool antfly_mps_bf16_matches_qualified_device() {
  if (@available(macOS 15.0, *)) {
    static const bool qualified = [] {
      @autoreleasepool {
        id<MTLDevice> device = MTLCreateSystemDefaultDevice();
        return [device.name isEqualToString:@"Apple M4 Max"] == YES;
      }
    }();
    return qualified;
  }
  return false;
}

static thread_local bool native_bf16_defaults = false;

extern "C" void antfly_mps_set_native_bf16_defaults(bool enabled) {
  native_bf16_defaults = enabled;
}

static id<MTLCommandQueue> bf16MatrixQueue(id<MTLDevice> device) {
  static id<MTLCommandQueue> queue = [device newCommandQueue];
  return queue.device == device ? queue : nil;
}

static int deviceBf16Matrix(void *input, void *weight, void *output, size_t m,
                            size_t k, size_t n, int fd, uint64_t offset,
                            size_t inputOffset = 0, size_t outputOffset = 0,
                            NSMutableArray<id<MTLCommandBuffer>> *pending = nil,
                            id<MTLBuffer> mappedRun = nil, size_t mappedOffset = 0,
                            MPSCommandBuffer *batch = nil, id<MTLBuffer> preloaded = nil) {
  @autoreleasepool {
    @try {
      id<MTLBuffer> x = (__bridge id<MTLBuffer>)input,
                    w = (__bridge id<MTLBuffer>)weight,
                    y = (__bridge id<MTLBuffer>)output;
      if (!x || !y || (fd < 0 && (!w || x.device != w.device)) || x.device != y.device)
        return 1;
      if (inputOffset % 4 || outputOffset % 4 || inputOffset > x.length || outputOffset > y.length ||
          (x.length - inputOffset) / 4 < m * k || (fd < 0 && w.length / 4 < n * k) ||
          (y.length - outputOffset) / 4 < m * n)
        return 2;
      static Bf16WeightStaging staging;
      static const bool reuseFileStaging = [] {
        const char *value = std::getenv("ANTFLY_INFERENCE_METAL_REUSE_BF16_FILE_STAGING");
        return value && std::strcmp(value, "1") == 0;
      }();
      const size_t weightBytes = n * k * sizeof(uint16_t);
      const bool reuse = reuseFileStaging && fd >= 0 && weightBytes <= (8u << 20);
      auto weightBuffer = [&]() -> id<MTLBuffer> {
        if (preloaded) return preloaded;
        id<MTLBuffer> buffer = reuse ? staging.take(x.device, weightBytes) : nil;
        if (buffer) return buffer;
        return [x.device newBufferWithLength:weightBytes options:MTLResourceStorageModeShared];
      };
      if (m == 1) {
        if (fd < 0)
          return reference_vector(x, w, y, k, n);
        const char *asyncVectors = std::getenv("ANTFLY_DIFFUSIONGEMMA_METAL_ASYNC_EXPERT_VECTORS");
        auto vectorCommands = pending && asyncVectors && std::strcmp(asyncVectors, "1") == 0
            ? pending : nil;
        if (mappedRun && mappedOffset % 4 == 0)
          return reference_vector<true>(x, mappedRun, y, k, n, mappedOffset,
                                         inputOffset, outputOffset, vectorCommands, batch);
        const char *mapVector = std::getenv("ANTFLY_DIFFUSIONGEMMA_METAL_MAP_EXPERT_VECTOR");
        if (!preloaded && mapVector && std::strcmp(mapVector, "1") == 0 && offset % 4 == 0) {
          size_t prefix = 0;
          auto mapped = mappedBf16Buffer(x.device, fd, offset, n * k * sizeof(uint16_t), &prefix);
          if (mapped) return reference_vector<true>(x, mapped, y, k, n, prefix,
                                                     inputOffset, outputOffset, vectorCommands, batch);
        }
        auto packed = weightBuffer();
        if (!packed) return 3;
        if (!preloaded) {
          if (int status = readBf16Weight(packed, fd, offset, weightBytes)) return status;
        }
        int status = reference_vector<true>(x, packed, y, k, n, 0, inputOffset,
                                            outputOffset, vectorCommands, batch);
        // A pending command retains the buffer until the batch drains.
        if (!status && reuse && !vectorCommands && !batch) staging.put(packed);
        return status;
      }
      id<MTLDevice> device = x.device;
      id<MTLCommandQueue> queue = bf16MatrixQueue(device);
      static auto pack = conversion(device, @"pack_bf16");
      static auto widen = conversion(device, @"widen_bf16");
      auto a = [device newBufferWithLength:m * k * 2
                                   options:MTLResourceStorageModeShared];
      MPSGraphTensorData *wt = mappedRun ? mappedBf16WeightView(mappedRun, mappedOffset, n, k) : nil;
      const char *mapped = std::getenv("ANTFLY_DIFFUSIONGEMMA_METAL_MAP_EXPERT_MATRIX");
      if (!preloaded && !wt && fd >= 0 && mapped && std::strcmp(mapped, "1") == 0)
        wt = mappedBf16Weight(device, fd, offset, n, k);
      auto b = wt ? nil : weightBuffer();
      auto c = [device newBufferWithLength:m * n * 2
                                   options:MTLResourceStorageModeShared];
      if (!a || (!wt && !b) || !c || !pack || !widen)
        return 3;
      if (fd >= 0 && !wt && !preloaded) {
        if (int status = readBf16Weight(b, fd, offset, n * k * sizeof(uint16_t)))
          return status;
      }
      const char *bound_setting = std::getenv("ANTFLY_DIFFUSIONGEMMA_MPS_BOUND_RESULT");
      const bool requestBoundResult = bound_setting ? std::strcmp(bound_setting, "1") == 0
                                                   : native_bf16_defaults;
      const bool bound_result = batch != nil || pending != nil || requestBoundResult;
      MPSCommandBuffer *command = bound_result
          ? (batch ?: [MPSCommandBuffer commandBufferFromCommandQueue:queue]) : nil;
      id<MTLCommandBuffer> prep = bound_result ? command : [queue commandBuffer];
      if (!prep)
        return 4;
      encodeConversion(prep, x, a, m * k, pack, inputOffset);
      if (fd < 0)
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
      if (!wt) wt = [[MPSGraphTensorData alloc] initWithMTLBuffer:b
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
      encodeConversion(finish, c, y, m * n, widen, 0, outputOffset);
      if (batch) return 0;
      [finish commit];
      if (pending) {
        [pending addObject:finish];
        return 0;
      }
      [finish waitUntilCompleted];
      if (finish.error)
        return 6;

      if (reuse && b) staging.put(b);
      return 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 7;
    }
  }
}

extern "C" int antfly_reference_device_bf16_matrix(void *input, void *weight,
                                                   void *output, size_t m,
                                                   size_t k, size_t n) {
  return deviceBf16Matrix(input, weight, output, m, k, n, -1, 0);
}

static int fileProjection(void *input, size_t inputOffset, void *output, size_t outputOffset,
                          int fd, uint64_t offset, size_t m, size_t k, size_t n) {
  if (fd < 0 || !k || !n || !m || k > SIZE_MAX / n / 2 ||
      k > SIZE_MAX / m / 4 || n > SIZE_MAX / m / 4)
    return 2;
  return deviceBf16Matrix(input, nullptr, output, m, k, n, fd, offset, inputOffset, outputOffset);
}

extern "C" int antfly_bf16_file_projection_f32_views(void *input, size_t inputOffset,
    void *output, size_t outputOffset, int fd, uint64_t offset, size_t m, size_t k, size_t n) {
  if (input == output) return 2;
  return fileProjection(input, inputOffset, output, outputOffset, fd, offset, m, k, n);
}

// The caller owns dense row views. Each command retains its own BF16
// temporaries and writes a disjoint output range. Drain on partial failure too.
extern "C" int antfly_bf16_file_projection_batch_f32_views(
    void *input, size_t inputOffset, void *output, size_t outputOffset, int fd,
    const uint64_t *fileOffsets, const size_t *rowCounts, size_t groups,
    size_t width, size_t columns) {
  if (!input || !output || input == output || fd < 0 || !fileOffsets || !rowCounts ||
      groups == 0 || groups > 8 ||
      !width || !columns || width > SIZE_MAX / columns / sizeof(uint16_t)) return 2;
  @autoreleasepool {
    const char *shared = std::getenv("ANTFLY_INFERENCE_METAL_SHARE_BF16_FILE_COMMAND");
    MPSCommandBuffer *batch = nil;
    if (shared && std::strcmp(shared, "1") == 0) {
      id<MTLBuffer> source = (__bridge id<MTLBuffer>)input;
      if (id<MTLCommandQueue> queue = bf16MatrixQueue(source.device))
        batch = [MPSCommandBuffer commandBufferFromCommandQueue:queue];
    }
    auto pending = batch ? nil : [NSMutableArray<id<MTLCommandBuffer>> arrayWithCapacity:groups];
    const char *mapping = std::getenv("ANTFLY_INFERENCE_METAL_MAP_BF16_FILE_RUNS");
    const bool mapRuns = mapping && std::strcmp(mapping, "1") == 0;
    const size_t matrixBytes = width * columns * sizeof(uint16_t);
    id<MTLBuffer> runBuffer = nil;
    size_t runEnd = 0;
    size_t runOffset = 0;
    // Read disjoint file ranges into the existing per-projection storage.
    // Bound the batch scratch even when the requested matrix shape is larger.
    id<MTLBuffer> preloaded[8] = {};
    int readStatus[8] = {};
    const char *parallel = std::getenv("ANTFLY_INFERENCE_METAL_PARALLEL_BF16_FILE_READS");
    const size_t matrixLength = width * columns * sizeof(uint16_t);
    if (parallel && std::strcmp(parallel, "1") == 0 && groups > 1 &&
        matrixLength <= (64u << 20) / groups) {
      id<MTLBuffer> source = (__bridge id<MTLBuffer>)input;
      bool allocated = true;
      for (size_t i = 0; i < groups && allocated; ++i) {
        if (!rowCounts[i]) continue;
        preloaded[i] = [source.device newBufferWithLength:matrixLength options:MTLResourceStorageModeShared];
        allocated = preloaded[i] != nil;
      }
      if (allocated) {
        id<MTLBuffer> __strong *buffers = preloaded;
        int *statuses = readStatus;
        const size_t workers = std::min(groups, size_t(4));
        dispatch_apply(workers, dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^(size_t worker) {
          for (size_t i = worker; i < groups; i += workers)
            if (buffers[i]) statuses[i] = readBf16Weight(buffers[i], fd, fileOffsets[i], matrixLength);
        });
      } else {
        for (auto &buffer : preloaded) buffer = nil;
      }
    }
    int status = 0;
    for (size_t i = 0; i < groups && !status; ++i) {
      if (readStatus[i]) {
        status = readStatus[i];
        break;
      }
      const size_t rows = rowCounts[i];
      if (!rows) continue;
      if (rows > (SIZE_MAX - inputOffset) / sizeof(float) / width ||
          rows > (SIZE_MAX - outputOffset) / sizeof(float) / columns) {
        status = 2;
        break;
      }
      if (!preloaded[i] && mapRuns && i >= runEnd) {
        runEnd = i + 1;
        while (runEnd < groups && rowCounts[runEnd] != 0 &&
               fileOffsets[runEnd] >= fileOffsets[runEnd - 1] &&
               fileOffsets[runEnd] - fileOffsets[runEnd - 1] == matrixBytes)
          ++runEnd;
        runBuffer = nil;
        runOffset = 0;
        const size_t runCount = runEnd - i;
        if (runCount > 1 && matrixBytes <= SIZE_MAX / runCount) {
          id<MTLBuffer> source = (__bridge id<MTLBuffer>)input;
          runBuffer = mappedBf16Buffer(source.device, fd, fileOffsets[i],
                                      matrixBytes * runCount, &runOffset);
        }
      }
      status = deviceBf16Matrix(input, nullptr, output, rows, width, columns, fd,
                                fileOffsets[i], inputOffset, outputOffset, pending,
                                runBuffer, runOffset, batch, preloaded[i]);
      if (runBuffer && i + 1 < runEnd)
        runOffset += matrixBytes;
      inputOffset += rows * width * sizeof(float);
      outputOffset += rows * columns * sizeof(float);
    }
    if (batch) {
      [batch commit];
      [batch waitUntilCompleted];
      if (batch.error && !status) status = 6;
    }
    for (id<MTLCommandBuffer> command in pending) {
      [command waitUntilCompleted];
      if (command.error && !status) status = 6;
    }
    return status;
  }
}

extern "C" int antfly_reference_bf16_matrix_file_weight(void *input,
    void *output, int fd, uint64_t offset, size_t m, size_t k, size_t n) {
  return fileProjection(input, 0, output, 0, fd, offset, m, k, n);
}

// Fold eight expert contributions in routing order. The source and result
// remain FP32 buffers, with BF16 rounding at the two publication boundaries.
extern "C" int antfly_metal_indexed_weighted_bf16_fold8_f32(
    void *input, size_t inputOffset, void *output, size_t outputOffset,
    const uint32_t *slots, const float *weights, size_t rows, size_t width) {
  @autoreleasepool {
    @try {
      id<MTLBuffer> src = (__bridge id<MTLBuffer>)input;
      id<MTLBuffer> dst = (__bridge id<MTLBuffer>)output;
      if (!src || !dst || src == dst || src.device != dst.device || !slots || !weights ||
          !rows || !width || rows > UINT32_MAX / 8 / width ||
          inputOffset % sizeof(float) || outputOffset % sizeof(float) ||
          inputOffset > src.length || outputOffset > dst.length)
        return 1;
      const size_t elements = rows * width;
      const size_t routes = rows * 8;
      if ((src.length - inputOffset) / sizeof(float) < elements * 8 ||
          (dst.length - outputOffset) / sizeof(float) < elements)
        return 1;
      for (size_t i = 0; i < routes; ++i)
        if (slots[i] >= routes) return 1;
      static id<MTLCommandQueue> queue = [MTLCreateSystemDefaultDevice() newCommandQueue];
      if (!queue || queue.device != src.device) return 2;
      static id<MTLComputePipelineState> pipeline = [&] {
        auto options = [MTLCompileOptions new];
        options.languageVersion = MTLLanguageVersion3_1;
        options.mathMode = MTLMathModeSafe;
        auto library = [src.device newLibraryWithSource:@R"MSL(
#include <metal_stdlib>
using namespace metal;
#pragma clang fp contract(off)

inline float round_bf16(float value) {
  const uint bits = as_type<uint>(value);
  if ((bits & 0x7fffffffu) > 0x7f800000u)
    return as_type<float>((bits & 0xffff0000u) | 0x00400000u);
  return as_type<float>((bits + 0x7fffu + ((bits >> 16) & 1u)) & 0xffff0000u);
}

kernel void indexed_weighted_bf16_fold8_f32(
    device const float *values [[buffer(0)]], device float *output [[buffer(1)]],
    device const uint *slots [[buffer(2)]], device const float *weights [[buffer(3)]],
    constant uint2 &shape [[buffer(4)]], uint index [[thread_position_in_grid]]) {
  if (index >= shape.x) return;
  const uint first = (index / shape.y) * 8u;
  const uint column = index % shape.y;
  float sum = 0.0f;
  for (uint rank = 0; rank < 8u; ++rank) {
    const uint route = first + rank;
    const float value = round_bf16(values[slots[route] * shape.y + column]);
    const float product = value * weights[route];
    sum += product;
  }
  output[index] = round_bf16(sum);
}
)MSL" options:options error:nil];
        auto function = [library newFunctionWithName:@"indexed_weighted_bf16_fold8_f32"];
        return function ? [src.device newComputePipelineStateWithFunction:function error:nil] : nil;
      }();
      if (!pipeline || pipeline.device != src.device) return 2;
      auto positions = [src.device newBufferWithBytes:slots
          length:routes * sizeof(*slots) options:MTLResourceStorageModeShared];
      auto scales = [src.device newBufferWithBytes:weights
          length:routes * sizeof(*weights) options:MTLResourceStorageModeShared];
      if (!positions || !scales) return 2;
      auto command = [queue commandBuffer];
      auto encoder = [command computeCommandEncoder];
      if (!command || !encoder) return 2;
      const uint32_t shape[] = {(uint32_t)elements, (uint32_t)width};
      [encoder setComputePipelineState:pipeline];
      [encoder setBuffer:src offset:inputOffset atIndex:0];
      [encoder setBuffer:dst offset:outputOffset atIndex:1];
      [encoder setBuffer:positions offset:0 atIndex:2];
      [encoder setBuffer:scales offset:0 atIndex:3];
      [encoder setBytes:shape length:sizeof(shape) atIndex:4];
      [encoder dispatchThreads:MTLSizeMake(elements, 1, 1)
          threadsPerThreadgroup:MTLSizeMake(pipeline.threadExecutionWidth, 1, 1)];
      [encoder endEncoding];
      [command commit];
      [command waitUntilCompleted];
      return command.error ? 3 : 0;
    } @catch (NSException *e) {
      fprintf(stderr, "%s\n", e.reason.UTF8String);
      return 4;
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
          (width != 72 && width != 256 && width != 512 && width != 1152 && width != 2816))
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
      uint lo = j * chunk, hi = min(width, lo + chunk);
      uint k = lo + lane;
      float4 acc = 0.0f;
      for (; k + 96 < hi; k += 128) {
        float4 v(x[base + k], x[base + k + 32], x[base + k + 64],
                 x[base + k + 96]);
        acc += v * v;
      }
      for (; k < hi; k += 32) {
        float v = x[base + k];
        acc.x += v * v;
      }
      float s = (acc.x + acc.y) + (acc.z + acc.w);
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
  } else if ((width == 72 || width == 256) && p.rows * width >= 65536) {
    const uint lanes = width == 72 ? 8 : 16;
    if (lane < lanes)
      for (uint quad = lane; quad < width / 4; quad += lanes)
        for (uint c = 0; c < 4; c++) {
          float v = x[base + quad * 4 + c];
          val += v * v;
        }
    for (uint step = lanes / 2; step; step /= 2) {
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
    for (uint tail = width / 256 * 256 + lane; tail < width; tail += 32) {
      float v = x[base + tail];
      accum[0] += v * v;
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
