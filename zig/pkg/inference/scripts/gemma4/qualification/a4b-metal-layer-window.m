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

// Diagnostic for the frozen resident 870/512 Metal schedule. Keep ordinary
// dispatches, resources and barriers within the selected layer or sublayer.
// The driver supports encoder-boundary timestamps on the measured M4 Max.
#import <CommonCrypto/CommonDigest.h>
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#import <objc/runtime.h>
#include <stdatomic.h>

static atomic_uint commits;
static char function_key;
static id<MTLCounterSet> timestamps;
static bool sublayers, pinned, globalWindows, fourRowOutput;
typedef void (^Binding)(id<MTLComputeCommandEncoder>);
@interface LayerWindow : NSProxy {
@public
  id<MTLComputeCommandEncoder> encoder;
  id<MTLCommandBuffer> cb;
  MTLDispatchType dispatchType;
  id<MTLCounterSampleBuffer> counters;
  NSMutableArray<Binding> *bindings;
  NSMutableArray *ranges, *copies;
  id<MTLBuffer> boundOutput, layerOutput;
  NSUInteger boundOffset, layerOffset;
  NSString *pipeline;
  unsigned ordinal, count, start;
}
- (void)open;
- (void)boundary;
@end

@implementation LayerWindow
- (void)open {
  MTLComputePassDescriptor *d =
      [MTLComputePassDescriptor computePassDescriptor];
  d.dispatchType = dispatchType;
  d.sampleBufferAttachments[0].sampleBuffer = counters;
  d.sampleBufferAttachments[0].startOfEncoderSampleIndex = ranges.count * 2;
  d.sampleBufferAttachments[0].endOfEncoderSampleIndex = ranges.count * 2 + 1;
  encoder = [cb computeCommandEncoderWithDescriptor:d];
  for (Binding bind in bindings)
    bind(encoder);
}
- (NSMethodSignature *)methodSignatureForSelector:(SEL)s {
  return [(NSObject *)encoder methodSignatureForSelector:s];
}
- (void)forwardInvocation:(NSInvocation *)inv {
  NSString *s = NSStringFromSelector(inv.selector);
  // Unknown persistent bindings must be modeled before adding another schedule.
  if ([s hasPrefix:@"set"] || [s hasPrefix:@"use"] ||
      [s hasPrefix:@"dispatch"]) {
    fprintf(stderr, "unhandled encoder operation %s\n", s.UTF8String);
    abort();
  }
  [inv invokeWithTarget:encoder];
}
- (void)setComputePipelineState:(id<MTLComputePipelineState>)p {
  pipeline = objc_getAssociatedObject(p, &function_key) ?: p.label;
  [bindings addObject:^(id<MTLComputeCommandEncoder> e) {
    [e setComputePipelineState:p];
  }];
  [encoder setComputePipelineState:p];
}
- (void)setBuffer:(id<MTLBuffer>)b offset:(NSUInteger)o atIndex:(NSUInteger)i {
  if (i == 1) {
    boundOutput = b;
    boundOffset = o;
  }
  [bindings addObject:^(id<MTLComputeCommandEncoder> e) {
    [e setBuffer:b offset:o atIndex:i];
  }];
  [encoder setBuffer:b offset:o atIndex:i];
}
- (void)setBytes:(const void *)bytes
          length:(NSUInteger)n
         atIndex:(NSUInteger)i {
  NSData *copy = [NSData dataWithBytes:bytes length:n];
  [bindings addObject:^(id<MTLComputeCommandEncoder> e) {
    [e setBytes:copy.bytes length:n atIndex:i];
  }];
  [encoder setBytes:bytes length:n atIndex:i];
}
- (void)setThreadgroupMemoryLength:(NSUInteger)n atIndex:(NSUInteger)i {
  [bindings addObject:^(id<MTLComputeCommandEncoder> e) {
    [e setThreadgroupMemoryLength:n atIndex:i];
  }];
  [encoder setThreadgroupMemoryLength:n atIndex:i];
}
- (void)useResource:(id<MTLResource>)r usage:(MTLResourceUsage)u {
  [bindings addObject:^(id<MTLComputeCommandEncoder> e) {
    [e useResource:r usage:u];
  }];
  [encoder useResource:r usage:u];
}
- (void)useResources:(const id<MTLResource> __unsafe_unretained *)rs
               count:(NSUInteger)n
               usage:(MTLResourceUsage)u {
  NSArray *resources = [NSArray arrayWithObjects:rs count:n];
  [bindings addObject:^(id<MTLComputeCommandEncoder> e) {
    for (id r in resources)
      [e useResource:r usage:u];
  }];
  [encoder useResources:rs count:n usage:u];
}
- (void)finishRange {
  [encoder endEncoding];
  [ranges addObject:@[ @(start), @(count) ]];
  start = count;
}
- (void)boundary {
  if (globalWindows) {
    // Command ordinals come from the frozen native and pinned 870-token traces.
    // Pinned gathers a single row before and after its final global attention.
    for (unsigned i = 0; i < 5; i++) {
      unsigned base = pinned ? 75 + 221 * i : 107 + 128 * i;
      unsigned attention = base + (pinned ? 10 + (i == 4) : 8);
      NSString *expected = nil;
      if (count == base)
        expected = pinned ? @"kernel_rms_norm_mul_f32_4"
                          : @"antfly_apply_rms_norm_1x_reduce";
      else if (count == base + (pinned ? 3 : 4))
        expected = pinned ? @"kernel_rms_norm_mul_f32_4"
                          : @"antfly_apply_head_rms_rope";
      else if (count == attention)
        expected = pinned ? @"kernel_flash_attn_ext_vec_f16_dk512_dv512"
                          : @"antfly_paged_attention_kv_decode_gqa_split_stage";
      else if (count == attention + 2)
        expected = pinned ? @"kernel_mul_mv_q4_0_f32"
                          : (fourRowOutput ? @"antfly_q4_0_linear_1x_reduce_small" : @"antfly_q4_0_linear_1x_reduce");
      else if (count == attention + 3)
        expected = pinned ? (i == 4 ? @"kernel_get_rows_f32"
                                    : @"kernel_rms_norm_mul_add_f32_4")
                          : @"antfly_apply_rms_norm_add_scale_simd4";
      if (expected) {
        if (![pipeline isEqualToString:expected])
          abort();
        [self finishRange];
        [self open];
        break;
      }
    }
    count++;
    return;
  }
  const unsigned begin = pinned ? 38 : 86, middle = pinned ? 75 : 107,
                 end = pinned ? 111 : 130;
  const bool phase =
      count == (pinned ? 53 : 96) || count == (pinned ? 89 : 119);
  if (count == begin || count == middle || count == end ||
      (sublayers && phase)) {
    NSString *expected =
        pinned ? @"kernel_rms_norm_mul_f32_4"
               : (phase ? @"antfly_apply_rms_norm_rows_triple_simd4_reduce"
                        : @"antfly_apply_rms_norm_1x_reduce");
    if (![pipeline isEqualToString:expected]) {
      fprintf(stderr, "unexpected pipeline %u %s\n", count,
              pipeline.UTF8String);
      abort();
    }
    [self finishRange];
    if (!pinned && (count == middle || count == end)) {
      NSUInteger bytes = 2816 * sizeof(float);
      if (!layerOutput || layerOffset > layerOutput.length ||
          bytes > layerOutput.length - layerOffset)
        abort();
      id<MTLBuffer> dst =
          [cb.device newBufferWithLength:bytes
                                 options:MTLResourceStorageModeShared];
      id<MTLBlitCommandEncoder> blit = [cb blitCommandEncoder];
      [blit copyFromBuffer:layerOutput
               sourceOffset:layerOffset
                   toBuffer:dst
          destinationOffset:0
                       size:bytes];
      [blit endEncoding];
      [copies addObject:dst];
    }
    [self open];
  }
  if (!pinned && (count == 106 || count == 129)) {
    if (![pipeline isEqualToString:@"antfly_apply_scale_1x"])
      abort();
    layerOutput = boundOutput;
    layerOffset = boundOffset;
  }
  count++;
}
- (void)dispatchThreads:(MTLSize)g threadsPerThreadgroup:(MTLSize)t {
  [self boundary];
  [encoder dispatchThreads:g threadsPerThreadgroup:t];
}
- (void)dispatchThreadgroups:(MTLSize)g threadsPerThreadgroup:(MTLSize)t {
  [self boundary];
  [encoder dispatchThreadgroups:g threadsPerThreadgroup:t];
}
- (void)dispatchThreadgroupsWithIndirectBuffer:(id<MTLBuffer>)b
                          indirectBufferOffset:(NSUInteger)o
                         threadsPerThreadgroup:(MTLSize)t {
  [self boundary];
  [encoder dispatchThreadgroupsWithIndirectBuffer:b
                             indirectBufferOffset:o
                            threadsPerThreadgroup:t];
}
- (void)endEncoding {
  [self finishRange];
  if (count != (pinned ? 1002 : 646) ||
      copies.count != (pinned || globalWindows ? 0 : 2))
    abort();
  // Hold only the sample data across completion.
  NSArray *spans = [ranges copy], *outputs = [copies copy];
  id<MTLCounterSampleBuffer> samples = counters;
  unsigned frame = ordinal;
  [cb addCompletedHandler:^(id<MTLCommandBuffer> done) {
    if (done.error)
      abort();
    NSData *v = [samples resolveCounterRange:NSMakeRange(0, spans.count * 2)];
    if (v.length != spans.count * 2 * sizeof(uint64_t))
      abort();
    const uint64_t *ticks = v.bytes;
    for (NSUInteger i = 0; i < spans.count; i++) {
      if (ticks[2 * i + 1] <= ticks[2 * i])
        abort();
      fprintf(stderr, "layer_span %u %u %u %llu\n", frame,
              [spans[i][0] unsignedIntValue], [spans[i][1] unsignedIntValue],
              ticks[2 * i + 1] - ticks[2 * i]);
    }
    for (NSUInteger i = 0; i < outputs.count; i++) {
      id<MTLBuffer> out = outputs[i];
      unsigned char digest[32];
      char hex[65];
      CC_SHA256(out.contents, (CC_LONG)out.length, digest);
      for (int j = 0; j < 32; j++)
        snprintf(hex + 2 * j, 3, "%02x", digest[j]);
      fprintf(stderr, "layer_output %u %zu %s\n", frame, 4 + i, hex);
    }
  }];
  [bindings removeAllObjects];
  encoder = nil;
  cb = nil;
}
@end
static IMP get(Class c, SEL s) { return class_getMethodImplementation(c, s); }
static void hook(Class c, SEL s, id b) {
  class_replaceMethod(c, s, imp_implementationWithBlock(b),
                      method_getTypeEncoding(class_getInstanceMethod(c, s)));
}
static id wrap(id<MTLCommandBuffer> cb, MTLDispatchType type) {
  unsigned n = atomic_load(&commits);
  if (pinned) {
    if (!((n >= 14 && n <= 26 && (n - 14) % 3 == 0) ||
          (n >= 1508 && n <= 1520 && (n - 1508) % 3 == 0)))
      return nil;
  } else {
    if ((n < 227 || n > 231) && (n < 785 || n > 789))
      return nil;
    if (![cb.label isEqualToString:@"antfly_metal_decode_runtime_frame"])
      return nil;
  }
  LayerWindow *w = [LayerWindow alloc];
  w->cb = cb;
  w->dispatchType = type;
  w->ordinal = n;
  w->bindings = [NSMutableArray new];
  w->copies = [NSMutableArray new];
  w->ranges = [NSMutableArray new];
  MTLCounterSampleBufferDescriptor *d = [MTLCounterSampleBufferDescriptor new];
  d.counterSet = timestamps;
  d.sampleCount = globalWindows ? 52 : 16;
  d.storageMode = MTLStorageModeShared;
  w->counters = [cb.device newCounterSampleBufferWithDescriptor:d error:nil];
  if (!w->counters)
    abort();
  [w open];
  return w;
}
__attribute__((constructor)) static void install(void) {
  @autoreleasepool {
    fourRowOutput = getenv("A4B_FOUR_ROW_OUTPUT") != NULL;
    globalWindows = getenv("A4B_GLOBAL_WINDOWS") != NULL;
    pinned = getenv("A4B_LAYER_PINNED") != NULL;
    sublayers = getenv("A4B_LAYER_SUBLAYERS") != NULL;
    id<MTLDevice> d = MTLCreateSystemDefaultDevice();
    for (id<MTLCounterSet> s in d.counterSets)
      if ([s.name isEqualToString:MTLCommonCounterSetTimestamp])
        timestamps = s;
    if (!timestamps)
      abort();
    Class dc = object_getClass(d);
    SEL make = @selector(newComputePipelineStateWithFunction:error:);
    IMP old = get(dc, make);
    hook(dc, make,
         ^void *(id obj, id<MTLFunction> f, NSError *__autoreleasing *err) {
           void *p = ((void *(*)(id, SEL, id, NSError *__autoreleasing *))old)(
               obj, make, f, err);
           if (p)
             objc_setAssociatedObject((__bridge id)p, &function_key, f.name,
                                      OBJC_ASSOCIATION_COPY_NONATOMIC);
           return p;
         });
    id<MTLCommandQueue> q = [d newCommandQueue];
    NSSet *classes =
        [NSSet setWithObjects:object_getClass([q commandBuffer]),
                              object_getClass(
                                  [q commandBufferWithUnretainedReferences]),
                              nil];
    for (Class c in classes) {
      SEL commit = @selector(commit);
      IMP submit = get(c, commit);
      hook(c, commit, ^(id obj) {
        atomic_fetch_add(&commits, 1);
        ((void (*)(id, SEL))submit)(obj, commit);
      });
      SEL plain = @selector(computeCommandEncoder);
      IMP p = get(c, plain);
      hook(c, plain, ^id(id obj) {
        return wrap(obj, MTLDispatchTypeSerial)
                   ?: ((id (*)(id, SEL))p)(obj, plain);
      });
      SEL typed = @selector(computeCommandEncoderWithDispatchType:);
      IMP t = get(c, typed);
      hook(c, typed, ^id(id obj, MTLDispatchType type) {
        return wrap(obj, type)
                   ?: ((id (*)(id, SEL, MTLDispatchType))t)(obj, typed, type);
      });
    }
  }
}
