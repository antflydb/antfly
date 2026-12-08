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

// Instruments only an explicit diagnostic process. The GPU copies live operands before scratch reuse.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#import <objc/runtime.h>
#include <stdatomic.h>
#include "metal_param_abi.h"

TERMITE_METAL_ABI_DECLARE(paged_attention);
typedef termite_metal_paged_attention_params AttentionParams;

@interface AttentionBindings : NSObject {
@public
  NSString *function;
  id<MTLComputePipelineState> original_pipeline;
  __weak id<MTLCommandBuffer> owner;
  id<MTLBuffer> buffers[6];
  NSUInteger offsets[6];
  NSData *table;
  AttentionParams params;
  NSUInteger scratch;
  BOOL replaying;
}
@end
@implementation AttentionBindings
@end

static char bindings_key, name_key;
static NSString *directory;
static NSString *ordered_source;
static id<MTLComputePipelineState> ordered_pipeline;
static atomic_bool ordered_reported;
static BOOL ordered_control;
static NSString *adjacent_source;
static id<MTLComputePipelineState> adjacent_pipeline;
static atomic_bool adjacent_reported;
static NSUInteger want_rows, want_position;
static atomic_bool captured;
static BOOL debug;
static id<MTLComputePipelineState> copy_pipeline;
static unsigned logged;

static void replace(Class cls, SEL selector, id block) {
  Method method = class_getInstanceMethod(cls, selector);
  class_replaceMethod(cls, selector, imp_implementationWithBlock(block),
                      method_getTypeEncoding(method));
}

static BOOL wanted(NSString *name) {
  return [name isEqualToString:@"termite_paged_attention_kv_1x"] ||
      [name isEqualToString:@"antfly_paged_attention_1x_generated_msl_v1"] ||
      [name isEqualToString:@"paged_attention_f16_compact_window"] ||
      [name isEqualToString:@"paged_attention_f16_gqa2_fp32_ordered"] ||
      [name isEqualToString:@"paged_attention_f16_gqa2_fp32_ordered_value4"] ||
      [name isEqualToString:@"antfly_paged_attention_prefill_flash_generated_msl_v1"];
}

static void write_data(NSData *data, NSString *name) {
  NSString *path = [directory stringByAppendingPathComponent:name];
  NSError *error = nil;
  if (![data writeToFile:path options:NSDataWritingAtomic error:&error])
    fprintf(stderr, "attention snapshot %s: %s\n", name.UTF8String, error.localizedDescription.UTF8String);
}

static void snapshot(id<MTLComputeCommandEncoder> encoder, AttentionBindings *b) {
  const AttentionParams p = b->params;
  const NSUInteger qbytes = (NSUInteger)p.q_len * p.num_heads * p.head_dim * sizeof(float);
  const NSUInteger pages = ((NSUInteger)p.kv_tokens + p.page_size - 1) / p.page_size;
  if (!pages || pages > p.block_count || b->table.length < p.block_count * sizeof(uint32_t))
    return;
  NSUInteger physical_end = 0;
  const uint32_t *table = b->table.bytes;
  for (NSUInteger i = 0; i < pages; ++i) {
    const NSUInteger rows = MIN(p.page_size, p.kv_tokens - i * p.page_size);
    physical_end = MAX(physical_end, (NSUInteger)table[i] + rows);
  }
  const NSUInteger indices[] = {0, 1, 2, 5};
  const NSUInteger sizes[] = {qbytes, physical_end * p.key_row_bytes,
                              physical_end * p.v_row_stride * p.v_element_bytes, qbytes};
  for (NSUInteger i = 0; i < 4; ++i) {
    const NSUInteger index = indices[i], length = b->buffers[index].length;
    if (b->offsets[index] > length || sizes[i] > length - b->offsets[index] || sizes[i] > 64u << 20)
      return;
  }
  id<MTLCommandBuffer> cb = b->owner;
  if (!cb || atomic_exchange(&captured, true))
    return;

  NSMutableArray<id<MTLBuffer>> *staging = [NSMutableArray arrayWithCapacity:4];
  for (NSUInteger i = 0; i < 4; ++i) {
    id<MTLBuffer> temp = [cb.device newBufferWithLength:sizes[i] options:MTLResourceStorageModeShared];
    if (!temp)
      return;
    [staging addObject:temp];
  }
  b->replaying = YES;
  if (encoder.dispatchType == MTLDispatchTypeConcurrent)
    [encoder memoryBarrierWithScope:MTLBarrierScopeBuffers];
  [encoder setComputePipelineState:copy_pipeline];
  for (NSUInteger i = 0; i < 4; ++i) {
    const NSUInteger index = indices[i];
    const uint32_t words = (uint32_t)(sizes[i] / sizeof(uint32_t));
    [encoder setBuffer:b->buffers[index] offset:b->offsets[index] atIndex:0];
    [encoder setBuffer:staging[i] offset:0 atIndex:1];
    [encoder setBytes:&words length:sizeof(words) atIndex:2];
    [encoder dispatchThreads:MTLSizeMake(words, 1, 1)
        threadsPerThreadgroup:MTLSizeMake(256, 1, 1)];
  }
  if (encoder.dispatchType == MTLDispatchTypeConcurrent)
    [encoder memoryBarrierWithScope:MTLBarrierScopeBuffers];
  [encoder setComputePipelineState:b->original_pipeline];
  for (NSUInteger i = 0; i < 3; ++i)
    [encoder setBuffer:b->buffers[i] offset:b->offsets[i] atIndex:i];
  b->replaying = NO;
  NSString *function = b->function;
  NSData *pages_data = b->table;
  const NSUInteger scratch = b->scratch;
  [cb addCompletedHandler:^(id<MTLCommandBuffer> done) {
    if (done.status != MTLCommandBufferStatusCompleted)
      return;
    NSArray<NSString *> *names = @[@"q.f32", @"k.f16", @"v.f16", @"output.f32"];
    for (NSUInteger i = 0; i < 4; ++i) {
      id<MTLBuffer> buffer = staging[i];
      write_data([NSData dataWithBytesNoCopy:buffer.contents length:buffer.length freeWhenDone:NO], names[i]);
    }
    write_data(pages_data, @"pages.u32");
    write_data([NSData dataWithBytes:&p length:sizeof(p)], @"params.bin");
    NSDictionary *meta = @{@"function":function, @"scratch":@(scratch),
                           @"rows":@(p.q_len), @"position":@(p.query_position_offset),
                           @"kv_rows":@(p.kv_tokens), @"physical_rows":@(physical_end)};
    write_data([NSJSONSerialization dataWithJSONObject:meta options:0 error:nil], @"capture.json");
  }];
}

static void observe_encoder(Class c) {
  SEL select = @selector(setComputePipelineState:);
  IMP set_pipeline = class_getMethodImplementation(c, select);
  replace(c, select, ^(id self, id<MTLComputePipelineState> pipe) {
    AttentionBindings *b = objc_getAssociatedObject(self, &bindings_key);
    if (b && !b->replaying) {
      b->original_pipeline = pipe;
      b->function = objc_getAssociatedObject(pipe, &name_key) ?: pipe.label;
    }
    ((void (*)(id, SEL, id))set_pipeline)(self, select, pipe);
  });

  SEL bind = @selector(setBuffer:offset:atIndex:);
  IMP set_buffer = class_getMethodImplementation(c, bind);
  replace(c, bind, ^(id self, id<MTLBuffer> buffer, NSUInteger offset, NSUInteger index) {
    AttentionBindings *b = objc_getAssociatedObject(self, &bindings_key);
    if (b && !b->replaying && index < 6) {
      b->buffers[index] = buffer;
      b->offsets[index] = offset;
      if (index == 3) b->table = nil;
    }
    ((void (*)(id, SEL, id, NSUInteger, NSUInteger))set_buffer)(self, bind, buffer, offset, index);
  });

  SEL bind_many = @selector(setBuffers:offsets:withRange:);
  IMP set_buffers = class_getMethodImplementation(c, bind_many);
  replace(c, bind_many, ^(id self, const id<MTLBuffer> *buffers, const NSUInteger *offsets, NSRange range) {
    AttentionBindings *b = objc_getAssociatedObject(self, &bindings_key);
    for (NSUInteger i = 0; b && !b->replaying && i < range.length && range.location + i < 6; ++i) {
      b->buffers[range.location + i] = buffers[i];
      b->offsets[range.location + i] = offsets[i];
      if (range.location + i == 3) b->table = nil;
    }
    ((void (*)(id, SEL, const id<MTLBuffer> *, const NSUInteger *, NSRange))set_buffers)(self, bind_many, buffers, offsets, range);
  });

  SEL bytes = @selector(setBytes:length:atIndex:);
  IMP set_bytes = class_getMethodImplementation(c, bytes);
  replace(c, bytes, ^(id self, const void *ptr, NSUInteger length, NSUInteger index) {
    AttentionBindings *b = objc_getAssociatedObject(self, &bindings_key);
    if (b && !b->replaying && wanted(b->function)) {
      if (index == 3) b->table = [NSData dataWithBytes:ptr length:length];
      if (index == 6 && length == sizeof(b->params)) memcpy(&b->params, ptr, length);
    }
    ((void (*)(id, SEL, const void *, NSUInteger, NSUInteger))set_bytes)(self, bytes, ptr, length, index);
  });

  SEL scratch = @selector(setThreadgroupMemoryLength:atIndex:);
  IMP set_scratch = class_getMethodImplementation(c, scratch);
  replace(c, scratch, ^(id self, NSUInteger length, NSUInteger index) {
    AttentionBindings *b = objc_getAssociatedObject(self, &bindings_key);
    if (b && !b->replaying && index == 0) b->scratch = length;
    ((void (*)(id, SEL, NSUInteger, NSUInteger))set_scratch)(self, scratch, length, index);
  });

  SEL dispatch = @selector(dispatchThreadgroups:threadsPerThreadgroup:);
  IMP groups = class_getMethodImplementation(c, dispatch);
  replace(c, dispatch, ^(id self, MTLSize grid, MTLSize threads) {
    AttentionBindings *b = objc_getAssociatedObject(self, &bindings_key);
    if (debug && b && ([b->function containsString:@"attention"] || [b->function containsString:@"prefill"]) && logged++ < 32)
      fprintf(stderr, "snapshot kernel=%s rows=%u position=%u layout=%u head_dim=%u grid=%lu,%lu threads=%lu pages=%lu owner=%d\n",
              b->function.UTF8String, b->params.q_len, b->params.query_position_offset, b->params.contiguous_blocks,
              b->params.head_dim, grid.width, grid.height, threads.width, b->table.length, b->owner != nil);
    if (ordered_pipeline && b && !b->replaying && wanted(b->function) &&
        [b->function isEqualToString:@"termite_paged_attention_kv_1x"]) {
      const AttentionParams p = b->params;
      if (p.q_len > 1 && p.head_dim == 256 && p.num_heads == 16 && p.num_kv_heads == 8 &&
          p.format == 3 && p.sliding_window == 1024 && p.page_size && p.v_element_bytes == 2 &&
          !p.has_sinks && !p.has_explicit_positions && p.softcap == 0 &&
          grid.width == p.q_len && grid.height == p.num_heads && grid.depth == 1 && threads.width == 256) {
        const NSUInteger keys = MIN(p.kv_tokens, p.sliding_window + 255u);
        const NSUInteger bytes = ((3 * keys + 512) * sizeof(float) + 15) & ~15UL;
        if (ordered_pipeline.device.maxThreadgroupMemoryLength >= bytes) {
          b->replaying = YES;
          [self setComputePipelineState:ordered_pipeline];
          [self setThreadgroupMemoryLength:bytes atIndex:0];
          ((void (*)(id, SEL, MTLSize, MTLSize))groups)(self, dispatch,
              MTLSizeMake(grid.width,p.num_kv_heads,1),threads);
          [self setComputePipelineState:b->original_pipeline];
          [self setThreadgroupMemoryLength:b->scratch atIndex:0];
          b->replaying = NO;
          if (!atomic_exchange(&ordered_reported,true))
            fprintf(stderr,"attention ordered GQA2 replay hook: rows=%u kv=%u scratch=%lu\n",p.q_len,p.kv_tokens,bytes);
          return;
        }
      }
    }
    if (adjacent_pipeline && b && !b->replaying &&
        [b->function isEqualToString:@"paged_attention_f16_gqa2_fp32_ordered_value4"]) {
      const AttentionParams p = b->params;
      const NSUInteger span = MIN(p.kv_tokens, (NSUInteger)p.sliding_window + 256);
      const NSUInteger scratch = (span * 5 * sizeof(float) + 256 * 4 * sizeof(float) + 15) & ~15UL;
      if (p.q_len > 1 && p.head_dim == 256 && p.num_heads == 2 * p.num_kv_heads &&
          p.format == 3 && p.sliding_window == 1024 && p.page_size && p.v_element_bytes == 2 &&
          !p.has_sinks && !p.has_explicit_positions && !p.contiguous_blocks && p.softcap == 0 &&
          grid.width == p.q_len && grid.height == p.num_kv_heads && grid.depth == 1 &&
          threads.width == 256 && scratch + adjacent_pipeline.staticThreadgroupMemoryLength <=
              adjacent_pipeline.device.maxThreadgroupMemoryLength) {
        b->replaying = YES;
        [self setComputePipelineState:adjacent_pipeline];
        [self setThreadgroupMemoryLength:scratch atIndex:0];
        ((void (*)(id, SEL, MTLSize, MTLSize))groups)(self, dispatch,
            MTLSizeMake((grid.width + 1) / 2, grid.height, 1), threads);
        [self setComputePipelineState:b->original_pipeline];
        [self setThreadgroupMemoryLength:b->scratch atIndex:0];
        b->replaying = NO;
        if (!atomic_exchange(&adjacent_reported, true))
          fprintf(stderr, "attention adjacent rows replay hook: rows=%u scratch=%lu\n", p.q_len, scratch);
        return;
      }
    }
    ((void (*)(id, SEL, MTLSize, MTLSize))groups)(self, dispatch, grid, threads);
    if (directory && b && !b->replaying && wanted(b->function) && !atomic_load(&captured)) {
      const AttentionParams p = b->params;
      const BOOL flash = [b->function isEqualToString:@"antfly_paged_attention_prefill_flash_generated_msl_v1"];
      const BOOL grouped = [b->function hasPrefix:@"paged_attention_f16_gqa2_fp32_ordered"];
      const BOOL capture = p.q_len == want_rows && p.query_position_offset == want_position &&
          p.head_dim == 256 && p.num_heads == 16 && p.num_kv_heads == 8 &&
          p.format == 3 && p.sliding_window == 1024 && p.page_size &&
          p.v_element_bytes == 2 && !p.has_sinks && !p.has_explicit_positions &&
          !p.contiguous_blocks && p.softcap == 0 &&
          grid.width == (flash ? (p.q_len + 7) / 8 : p.q_len) &&
          grid.height == (grouped ? p.num_kv_heads : p.num_heads) &&
          grid.depth == 1 && threads.width == (flash ? 128u : 256u);
      if (capture) snapshot(self, b);
    }
  });
}

static id attach(id<MTLCommandBuffer> cb, id<MTLComputeCommandEncoder> encoder) {
  if (encoder && !atomic_load(&captured) && !objc_getAssociatedObject(encoder, &bindings_key)) {
    AttentionBindings *b = [AttentionBindings new];
    b->owner = cb;
    objc_setAssociatedObject(encoder, &bindings_key, b, OBJC_ASSOCIATION_RETAIN_NONATOMIC);
  }
  return encoder;
}

__attribute__((constructor)) static void install(void) {
  @autoreleasepool {
    const char *path = getenv("A4B_ATTENTION_CAPTURE_DIRECTORY");
    const char *ordered_path = getenv("A4B_ATTENTION_TEST_ORDERED_GQA2_PATH");
    const char *adjacent_path = getenv("A4B_ATTENTION_TEST_ADJACENT_ROWS_PATH");
    if (adjacent_path) {
      adjacent_source = [NSString stringWithContentsOfFile:@(adjacent_path)
                                                  encoding:NSUTF8StringEncoding error:nil];
      if (!adjacent_source) exit(1);
    }
    ordered_control = getenv("A4B_ATTENTION_TEST_ORDERED_GQA2_CONTROL") != NULL;
    if (!path && !ordered_path && !ordered_control && !adjacent_path) return;
    if (path) directory = @(path);
    if (ordered_path) {
      ordered_source = [NSString stringWithContentsOfFile:@(ordered_path)
                                                encoding:NSUTF8StringEncoding error:nil];
      if (!ordered_source) exit(1);
    }
    debug = getenv("A4B_ATTENTION_CAPTURE_DEBUG") != NULL;
    if (debug) fprintf(stderr, "snapshot installed in %s\n", path ?: "none");
    want_rows = strtoul(getenv("A4B_ATTENTION_CAPTURE_ROWS") ?: "870", NULL, 10);
    want_position = strtoul(getenv("A4B_ATTENTION_CAPTURE_POSITION") ?: "0", NULL, 10);
    id<MTLDevice> gpu = MTLCreateSystemDefaultDevice();
    if (!gpu) return;
    NSError *compile_error = nil;
    NSString *copy_source = @"#include <metal_stdlib>\n"
      "using namespace metal;\n"
      "kernel void copy_words(device const uint* src [[buffer(0)]], device uint* dst [[buffer(1)]],"
      "constant uint& words [[buffer(2)]], uint i [[thread_position_in_grid]]) { if (i < words) dst[i] = src[i]; }";
    id<MTLLibrary> copy_library = [gpu newLibraryWithSource:copy_source options:nil error:&compile_error];
    id<MTLFunction> copy_function = [copy_library newFunctionWithName:@"copy_words"];
    if (copy_function) copy_pipeline = [gpu newComputePipelineStateWithFunction:copy_function error:&compile_error];
    if (!copy_pipeline) {
      fprintf(stderr, "snapshot copy kernel: %s\n", compile_error.localizedDescription.UTF8String);
      return;
    }
    Class c = object_getClass(gpu);
    SEL make_pipe = @selector(newComputePipelineStateWithFunction:error:);
    IMP pipeline = class_getMethodImplementation(c, make_pipe);
    replace(c, make_pipe, ^void *(id self, id<MTLFunction> fn, NSError *__autoreleasing *error) {
      void *raw = ((void *(*)(id, SEL, id, NSError *__autoreleasing *))pipeline)(self, make_pipe, fn, error);
      if (raw) objc_setAssociatedObject((__bridge id)raw, &name_key, fn.name, OBJC_ASSOCIATION_COPY_NONATOMIC);
      return raw;
    });
    SEL make_lib = @selector(newLibraryWithSource:options:error:);
    IMP library = class_getMethodImplementation(c, make_lib);
    replace(c, make_lib, ^void *(id self, NSString *source, MTLCompileOptions *opts, NSError *__autoreleasing *error) {
      const BOOL main_safe = opts.mathMode == MTLMathModeSafe &&
          ([source containsString:@"kernel void paged_attention_f16_gqa2_fp32_ordered_value4"] ||
           [source containsString:@"kernel void paged_attention_f16_compact_window"]);
      if (directory && main_safe) {
        write_data([source dataUsingEncoding:NSUTF8StringEncoding], @"precise.metal");
        write_data([NSJSONSerialization dataWithJSONObject:opts.preprocessorMacros ?: @{} options:0 error:nil], @"macros.json");
      }
      if (ordered_source && main_safe && ![source containsString:@"kernel void paged_attention_f16_gqa2_fp32_ordered("])
        source = [source stringByAppendingFormat:@"\n%@", ordered_source];
      if (adjacent_source && main_safe)
        source = [source stringByAppendingFormat:@"\n%@", adjacent_source];
      void *raw = ((void *(*)(id, SEL, id, id, NSError *__autoreleasing *))library)(self, make_lib, source, opts, error);
      if (raw && ordered_source && main_safe && !ordered_pipeline) {
        id<MTLFunction> fn = [(__bridge id<MTLLibrary>)raw newFunctionWithName:@"paged_attention_f16_gqa2_fp32_ordered"];
        if (fn) ordered_pipeline = [self newComputePipelineStateWithFunction:fn error:error];
      }
      if (raw && adjacent_source && main_safe && !adjacent_pipeline) {
        id<MTLFunction> fn = [(__bridge id<MTLLibrary>)raw newFunctionWithName:@"replay_paged_f16_adjacent_rows"];
        if (fn) adjacent_pipeline = [self newComputePipelineStateWithFunction:fn error:error];
      }
      return raw;
    });

    id<MTLCommandQueue> queue = [gpu newCommandQueue];
    NSMutableSet *encoders = [NSMutableSet set], *commands = [NSMutableSet set];
    MTLCommandBufferDescriptor *command_desc = [MTLCommandBufferDescriptor new];
    command_desc.errorOptions = MTLCommandBufferErrorOptionEncoderExecutionStatus;
    for (id<MTLCommandBuffer> cb in @[[queue commandBuffer], [queue commandBufferWithUnretainedReferences],
                                     [queue commandBufferWithDescriptor:command_desc]]) {
      [commands addObject:object_getClass(cb)];
      for (NSNumber *mode in @[@(MTLDispatchTypeSerial), @(MTLDispatchTypeConcurrent)]) {
        id<MTLComputeCommandEncoder> encoder = [cb computeCommandEncoderWithDispatchType:mode.unsignedLongValue];
        if (encoder) [encoders addObject:object_getClass(encoder)];
        [encoder endEncoding];
      }
      id<MTLComputeCommandEncoder> encoder = [cb computeCommandEncoderWithDescriptor:[MTLComputePassDescriptor computePassDescriptor]];
      if (encoder) [encoders addObject:object_getClass(encoder)];
      [encoder endEncoding];
      if (debug) fprintf(stderr, "snapshot command=%s encoder=%s\n", object_getClassName(cb), object_getClassName(encoder));
    }
    for (Class cls in encoders) observe_encoder(cls);
    for (Class cls in commands) {
      SEL plain = @selector(computeCommandEncoder), typed = @selector(computeCommandEncoderWithDispatchType:),
          described = @selector(computeCommandEncoderWithDescriptor:);
      IMP p = class_getMethodImplementation(cls, plain), t = class_getMethodImplementation(cls, typed),
          d = class_getMethodImplementation(cls, described);
      replace(cls, plain, ^id(id cb) { return attach(cb, ((id (*)(id, SEL))p)(cb, plain)); });
      replace(cls, typed, ^id(id cb, MTLDispatchType type) {
        return attach(cb, ((id (*)(id, SEL, MTLDispatchType))t)(cb, typed, type));
      });
      replace(cls, described, ^id(id cb, MTLComputePassDescriptor *desc) {
        return attach(cb, ((id (*)(id, SEL, id))d)(cb, described, desc));
      });
    }
  }
}
