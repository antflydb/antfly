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

// Loaded only in diagnostic runs. Preserve existing encoders and dispatch
// order.
#import <Foundation/Foundation.h>
#import <CommonCrypto/CommonDigest.h>
#import <Metal/Metal.h>
#include <mach/mach_time.h>
#import <objc/runtime.h>
#include <stdatomic.h>
#include <stdint.h>
#include <string.h>

static NSMutableSet<NSString *> *captured_flash_chunks;
static char command_key, output_key, param_key, offset_key;
static char record_key, pipeline_key, encoder_key, function_key;
static id<MTLCounterSampleBuffer> buffer;
static NSMutableArray *pages;
static atomic_uint next_sample;
static atomic_uint next_commit;
static unsigned first_start, first_end, last_start, last_end;
static bool windowed;

// The single-request trace encodes and submits on one queue. Reserve counter
// samples for the requested zero-based commit ranges (inclusive).
static bool capture_encoder(void) {
  unsigned ordinal = atomic_load(&next_commit);
  return !windowed || (ordinal >= first_start && ordinal <= first_end) ||
         (ordinal >= last_start && ordinal <= last_end);
}
static NSMutableArray *completed;
static NSMutableArray *cpu_pipeline_spans;
static NSObject *guard;
static id<MTLDevice> gpu;
static uint64_t initial_cpu, initial_gpu;
static uint64_t ns(void) { return clock_gettime_nsec_np(CLOCK_MONOTONIC_RAW); }

static NSMutableDictionary *record(id obj) {
  NSMutableDictionary *r = objc_getAssociatedObject(obj, &record_key);
  if (!r) {
    r = [@{@"encoders" : [NSMutableArray array]} mutableCopy];
    objc_setAssociatedObject(obj, &record_key, r,
                             OBJC_ASSOCIATION_RETAIN_NONATOMIC);
  }
  return r;
}
static void attach(id cb, id encoder, NSNumber *sample) {
  if (captured_flash_chunks && encoder)
    objc_setAssociatedObject(encoder, &command_key, cb, OBJC_ASSOCIATION_ASSIGN);
  if (!capture_encoder() || !encoder || objc_getAssociatedObject(encoder, &encoder_key))
    return;
  NSMutableDictionary *e = [@{
    @"sample" : sample ?: @(-1),
    @"dispatches" : [NSMutableArray array]
  } mutableCopy];
  if (cpu_pipeline_spans)
    e[@"created_cpu_ns"] = @(ns());
  objc_setAssociatedObject(encoder, &encoder_key, e,
                           OBJC_ASSOCIATION_RETAIN_NONATOMIC);
  [record(cb)[@"encoders"] addObject:e];
}
static void note_cpu_dispatch(NSMutableDictionary *encoder) {
  if (!cpu_pipeline_spans || !encoder)
    return;
  NSNumber *now = @(ns());
  if (!encoder[@"first_dispatch_cpu_ns"])
    encoder[@"first_dispatch_cpu_ns"] = now;
  encoder[@"last_dispatch_cpu_ns"] = now;
}
static NSNumber *samples(MTLComputePassDescriptor *d) {
  if (!capture_encoder() || !buffer)
    return nil;
  for (unsigned i = 0; i < 4; ++i)
    if (d.sampleBufferAttachments[i].sampleBuffer)
      return nil;
  unsigned i = atomic_fetch_add(&next_sample, 2);
  if (i + 1 >= 4096 * pages.count)
    return nil;
  d.sampleBufferAttachments[0].sampleBuffer = pages[i / 4096];
  d.sampleBufferAttachments[0].startOfEncoderSampleIndex = i % 4096;
  d.sampleBufferAttachments[0].endOfEncoderSampleIndex = i % 4096 + 1;
  return @(i);
}
static IMP orig(Class cls, SEL s) {
  return class_getMethodImplementation(cls, s);
}
static void hook(Class cls, SEL s, id block) {
  Method m = class_getInstanceMethod(cls, s);
  class_replaceMethod(cls, s, imp_implementationWithBlock(block),
                      method_getTypeEncoding(m));
}
// Capture the first paired output at each width and prompt chunk. Separate
// prefill encoders keep the blit before downstream reuse of the output buffer.
static void observe_flash_outputs(Class c) {
  SEL bind = @selector(setBuffer:offset:atIndex:);
  IMP oldbind = orig(c, bind);
  hook(c, bind, ^(id self, id buf, NSUInteger off, NSUInteger idx) {
    if (idx == 5) {
      objc_setAssociatedObject(self, &output_key, buf,
                               OBJC_ASSOCIATION_RETAIN_NONATOMIC);
      objc_setAssociatedObject(self, &offset_key, @(off),
                               OBJC_ASSOCIATION_RETAIN_NONATOMIC);
    }
    ((void (*)(id, SEL, id, NSUInteger, NSUInteger))oldbind)(self, bind, buf,
                                                             off, idx);
  });
  SEL bytesel = @selector(setBytes:length:atIndex:);
  IMP oldbytes = orig(c, bytesel);
  hook(c, bytesel,
       ^(id self, const void *data, NSUInteger len, NSUInteger idx) {
         if (data && idx == 6 && len == 21 * sizeof(uint32_t))
           objc_setAssociatedObject(self, &param_key,
                                    [NSData dataWithBytes:data length:len],
                                    OBJC_ASSOCIATION_RETAIN_NONATOMIC);
         ((void (*)(id, SEL, const void *, NSUInteger, NSUInteger))oldbytes)(
             self, bytesel, data, len, idx);
       });
  SEL end = @selector(endEncoding);
  IMP oldend = orig(c, end);
  hook(c, end, ^(id self) {
    id<MTLCommandBuffer> cb = objc_getAssociatedObject(self, &command_key);
    NSDictionary *e = objc_getAssociatedObject(self, &encoder_key);
    NSArray *dispatches = e[@"dispatches"];
    NSString *kernel = dispatches.count == 1 ? dispatches[0][0] : nil;
    NSData *params = objc_getAssociatedObject(self, &param_key);
    id<MTLBuffer> src = objc_getAssociatedObject(self, &output_key);
    NSUInteger off =
        [objc_getAssociatedObject(self, &offset_key) unsignedIntegerValue];
    ((void (*)(id, SEL))oldend)(self, end);
    if (![kernel hasSuffix:@"_paired_heads"] ||
        ![kernel containsString:@"attention_prefill_flash"] || !params ||
        !src || !cb)
      return;
    // Generated paged-attention parameters: rows, query heads, head width
    // and query offset are words 0, 2, 4 and 7.
    const uint32_t *p = params.bytes;
    NSString *tag = [NSString stringWithFormat:@"%u-%u-%u", p[4], p[0], p[7]];
    @synchronized(captured_flash_chunks) {
      if ([captured_flash_chunks containsObject:tag])
        return;
      [captured_flash_chunks addObject:tag];
    }
    NSUInteger len = (NSUInteger)p[0] * p[2] * p[4] * 4;
    if (!len || len > UINT32_MAX || off > src.length || len > src.length - off)
      abort();
    id<MTLBuffer> dst = [gpu newBufferWithLength:len
                                         options:MTLResourceStorageModeShared];
    id<MTLBlitCommandEncoder> blit = [cb blitCommandEncoder];
    [blit copyFromBuffer:src
             sourceOffset:off
                 toBuffer:dst
        destinationOffset:0
                     size:len];
    [blit endEncoding];
    [cb addCompletedHandler:^(id<MTLCommandBuffer> done) {
      if (done.error)
        abort();
      unsigned char digest[32];
      CC_SHA256(dst.contents, (CC_LONG)len, digest);
      char hex[65];
      for (int i = 0; i < 32; i++)
        snprintf(hex + 2 * i, 3, "%02x", digest[i]);
      fprintf(stderr, "flash_output %s %zu %s\n", tag.UTF8String, len, hex);
    }];
  });
}
static void observe_encoder(Class c) {
  if (captured_flash_chunks)
    observe_flash_outputs(c);
  SEL barrier = @selector(memoryBarrierWithScope:);
  if (class_getInstanceMethod(c, barrier)) {
    IMP sync = orig(c, barrier);
    hook(c, barrier, ^(id self, MTLBarrierScope scope) {
      NSMutableDictionary *e = objc_getAssociatedObject(self, &encoder_key);
      if (e) {
        NSMutableArray *barriers = e[@"barriers"];
        if (!barriers)
          e[@"barriers"] = barriers = [NSMutableArray array];
        [barriers addObject:@[@([e[@"dispatches"] count]), @(scope)]];
      }
      ((void (*)(id, SEL, MTLBarrierScope))sync)(self, barrier, scope);
    });
  }
  SEL group = @selector(pushDebugGroup:);
  IMP push = orig(c, group);
  hook(c, group, ^(id self, NSString *label) {
    if ([label hasPrefix:@"a4b-profile-"]) {
      NSMutableDictionary *e = objc_getAssociatedObject(self, &encoder_key);
      if (e)
        e[@"projection"] = label;
    }
    ((void (*)(id, SEL, id))push)(self, group, label);
  });
  SEL p = @selector(setComputePipelineState:);
  IMP set = orig(c, p);
  hook(c, p, ^(id self, id<MTLComputePipelineState> pipe) {
    objc_setAssociatedObject(self,&pipeline_key,objc_getAssociatedObject(pipe,&function_key) ?: pipe.label ?: @"unlabelled",OBJC_ASSOCIATION_RETAIN_NONATOMIC);
    ((void (*)(id, SEL, id))set)(self, p, pipe);
  });
  if (getenv("A4B_METAL_TRACE_DENSE_SHAPES")) {
    SEL bytes = @selector(setBytes:length:atIndex:);
    IMP bind = orig(c, bytes);
    hook(c, bytes, ^(id self, const void *data, NSUInteger length, NSUInteger index) {
      NSMutableDictionary *e = objc_getAssociatedObject(self, &encoder_key);
      NSString *pipeline = objc_getAssociatedObject(self, &pipeline_key);
      // The Q4 matrix kernels bind the linear parameters at index 3.
      // Its first three words are rows, input width, and output width.
      if (e && data && index == 3 && length == 6 * sizeof(uint32_t) &&
          ([pipeline hasPrefix:@"antfly_q4_0_linear_mm_sg"] ||
           [pipeline hasPrefix:@"termite_q4_0_linear_mm_sg"])) {
        uint32_t shape[3];
        memcpy(shape, data, sizeof(shape));
        e[@"dense_shape"] = @[@(shape[0]), @(shape[1]), @(shape[2])];
      }
      ((void (*)(id, SEL, const void *, NSUInteger, NSUInteger))bind)(
          self, bytes, data, length, index);
    });
  }
  for (NSString *name in @[
         @"dispatchThreads:threadsPerThreadgroup:",
         @"dispatchThreadgroups:threadsPerThreadgroup:"
       ]) {
    SEL s = NSSelectorFromString(name);
    if (!class_getInstanceMethod(c, s))
      continue;
    IMP dispatch = orig(c, s);
    hook(c, s, ^(id self, MTLSize grid, MTLSize tg) {
      NSMutableDictionary *e = objc_getAssociatedObject(self, &encoder_key);
      note_cpu_dispatch(e);
      if (e)
        [e[@"dispatches"] addObject:@[
          objc_getAssociatedObject(self, &pipeline_key) ?: @"unlabelled",
          @(grid.width), @(grid.height), @(grid.depth), @(tg.width),
          @(tg.height), @(tg.depth)
        ]];
      ((void (*)(id, SEL, MTLSize, MTLSize))dispatch)(self, s, grid, tg);
    });
  }
  SEL indirect = @selector(dispatchThreadgroupsWithIndirectBuffer:
                           indirectBufferOffset:threadsPerThreadgroup:);
  if (class_getInstanceMethod(c, indirect)) {
    IMP submit = orig(c, indirect);
    hook(c, indirect,
         ^(id self, id<MTLBuffer> arguments, NSUInteger offset,
           MTLSize threads) {
           NSMutableDictionary *e =
               objc_getAssociatedObject(self, &encoder_key);
           // Dimensions live on the device. Preserve them there to avoid a
           // trace-induced wait.
           note_cpu_dispatch(e);
           if (e)
             [e[@"dispatches"] addObject:@[
               objc_getAssociatedObject(self, &pipeline_key) ?: @"unlabelled",
               @(-1), @(-1), @(-1), @(threads.width), @(threads.height),
               @(threads.depth)
             ]];
           ((void (*)(id, SEL, id, NSUInteger, MTLSize))submit)(
               self, indirect, arguments, offset, threads);
         });
  }
}
static void observe_cb(Class c) {
  SEL desc = @selector(computeCommandEncoderWithDescriptor:);
  IMP make = orig(c, desc);
  hook(c, desc, ^id(id obj, MTLComputePassDescriptor *d) {
    MTLComputePassDescriptor *copy = [d copy];
    NSNumber *n = samples(copy);
    id e = ((id (*)(id, SEL, id))make)(obj, desc, copy);
    attach(obj, e, n);
    return e;
  });
  SEL plain = @selector(computeCommandEncoder);
  SEL typed = @selector(computeCommandEncoderWithDispatchType:);
  IMP make_plain = orig(c, plain), make_typed = orig(c, typed);
  hook(c, plain, ^id(id obj) {
    if (buffer)
      return
          [obj computeCommandEncoderWithDescriptor:[MTLComputePassDescriptor
                                                       computePassDescriptor]];
    id e = ((id (*)(id, SEL))make_plain)(obj, plain);
    attach(obj, e, nil);
    return e;
  });
  hook(c, typed, ^id(id obj, MTLDispatchType t) {
    if (buffer) {
      MTLComputePassDescriptor *d =
          [MTLComputePassDescriptor computePassDescriptor];
      d.dispatchType = t;
      return [obj computeCommandEncoderWithDescriptor:d];
    }
    id e = ((id (*)(id, SEL, MTLDispatchType))make_typed)(obj, typed, t);
    attach(obj, e, nil);
    return e;
  });
  SEL s = @selector(commit);
  IMP commit = orig(c, s);
  hook(c, s, ^(id<MTLCommandBuffer> cb) {
    unsigned ordinal = atomic_fetch_add(&next_commit, 1);
    NSMutableDictionary *r = record(cb);
    r[@"ordinal"] = @(ordinal);
    r[@"commit_cpu_ns"] = @(ns());
    [cb addCompletedHandler:^(id<MTLCommandBuffer> done) {
      r[@"gpu_start"] = @(done.GPUStartTime);
      r[@"gpu_end"] = @(done.GPUEndTime);
      @synchronized(guard) {
        [completed addObject:r];
      }
    }];
    ((void (*)(id, SEL))commit)(cb, s);
  });
}
static void observe_residency(id<MTLDevice> device) {
  if (@available(macOS 15.0, *)) {
    static atomic_bool deferred;
    const char *defer_bytes = getenv("A4B_METAL_DEFER_RESIDENCY_BYTES");
    const unsigned long long target_bytes = defer_bytes ? strtoull(defer_bytes, NULL, 10) : 0;
    MTLResidencySetDescriptor *descriptor = [MTLResidencySetDescriptor new];
    id<MTLResidencySet> set = [device newResidencySetWithDescriptor:descriptor error:NULL];
    if (!set)
      return;
    Class c = object_getClass(set);
    for (NSString *name in @[@"commit", @"requestResidency"]) {
      SEL selector = NSSelectorFromString(name);
      if (!class_getInstanceMethod(c, selector))
        continue;
      IMP method = orig(c, selector);
      hook(c, selector, ^(id<MTLResidencySet> self) {
        if (selector == @selector(requestResidency) && target_bytes != 0 &&
            self.allocatedSize == target_bytes && !atomic_exchange(&deferred, true)) {
          // The existing queue attachment makes this set resident at submit.
          fprintf(stderr, "metal_residency_probe: deferred_bytes=%llu\n", target_bytes);
          return;
        }
        const uint64_t start = ns();
        ((void (*)(id, SEL))method)(self, selector);
        const uint64_t elapsed = ns() - start;
        fprintf(stderr,
                "metal_residency_probe: method=%s elapsed_ns=%llu bytes=%llu label=%s\n",
                name.UTF8String, (unsigned long long)elapsed,
                (unsigned long long)self.allocatedSize, self.label.UTF8String ?: "");
      });
    }
  }
}

__attribute__((constructor)) static void install(void) {
  const char *windows = getenv("A4B_METAL_TRACE_WINDOWS");
  if (windows) {
    char extra;
    if (sscanf(windows, "%u-%u,%u-%u%c", &first_start, &first_end,
               &last_start, &last_end, &extra) != 4 ||
        first_start > first_end || last_start > last_end)
      abort();
    windowed = true;
  }
  @autoreleasepool {
    gpu = MTLCreateSystemDefaultDevice();
    if (!gpu)
      return;
    completed = [NSMutableArray array];
    if (getenv("A4B_METAL_TRACE_CPU_ENCODING"))
      cpu_pipeline_spans = [NSMutableArray array];
    guard = [NSObject new];
    if (getenv("A4B_METAL_TRACE_RESIDENCY"))
      observe_residency(gpu);
    if ([gpu supportsCounterSampling:MTLCounterSamplingPointAtStageBoundary]) {
      for (id<MTLCounterSet> set in gpu.counterSets)
        if ([set.name isEqual:MTLCommonCounterSetTimestamp]) {
          MTLCounterSampleBufferDescriptor *d =
              [MTLCounterSampleBufferDescriptor new];
          d.counterSet = set;
          d.storageMode = MTLStorageModeShared;
          d.sampleCount = 4096;
          NSError *err = nil;
          buffer = [gpu newCounterSampleBufferWithDescriptor:d error:&err];
          fprintf(stderr, "prefill-counter-buffer: allocated=%d error=%s\n",
                  buffer != nil, err.localizedDescription.UTF8String ?: "");
          pages = [NSMutableArray array];
          if (buffer)
            [pages addObject:buffer];
          for (unsigned i = 1; buffer && i < 8; i++) {
            id<MTLCounterSampleBuffer> extra =
                [gpu newCounterSampleBufferWithDescriptor:d error:&err];
            if (!extra)
              break;
            [pages addObject:extra];
          }
          break;
        }
    }
    Class device_class = object_getClass(gpu);
    SEL create = @selector(newComputePipelineStateWithFunction:error:);
    IMP make = orig(device_class, create);
    // Keep the new-family +1 return untouched by ARC while saving the function
    // name.
    hook(device_class, create,
         ^void *(id obj, id<MTLFunction> fn, NSError *__autoreleasing *error) {
           const uint64_t start = cpu_pipeline_spans ? ns() : 0;
           void *raw =
               ((void *(*)(id, SEL, id, NSError *__autoreleasing *))make)(
                   obj, create, fn, error);
           if (cpu_pipeline_spans) {
             const uint64_t end = ns();
             @synchronized(guard) {
               [cpu_pipeline_spans addObject:@[fn.name ?: @"unnamed", @(start), @(end)]];
             }
           }
           if (raw)
             objc_setAssociatedObject((__bridge id)raw, &function_key, fn.name,
                                      OBJC_ASSOCIATION_COPY_NONATOMIC);
           return raw;
         });
    if (getenv("A4B_METAL_HASH_FLASH_OUTPUTS"))
      captured_flash_chunks = [NSMutableSet set];
    [gpu sampleTimestamps:&initial_cpu gpuTimestamp:&initial_gpu];
    id<MTLCommandQueue> q = [gpu newCommandQueue];
    NSMutableSet *encs = [NSMutableSet set], *cbs = [NSMutableSet set];
    for (id<MTLCommandBuffer> cb in
         @[ [q commandBuffer], [q commandBufferWithUnretainedReferences] ]) {
      [cbs addObject:object_getClass(cb)];
      for (NSUInteger i = 0; i < 2; i++) {
        id<MTLComputeCommandEncoder> e = [cb
            computeCommandEncoderWithDispatchType:i ? MTLDispatchTypeConcurrent
                                                    : MTLDispatchTypeSerial];
        [encs addObject:object_getClass(e)];
        [e endEncoding];
      }
    }
    for (Class c in encs)
      observe_encoder(c);
    for (Class c in cbs)
      observe_cb(c);
  }
}
__attribute__((destructor)) static void save(void) {
  @autoreleasepool {
    if (!gpu || !getenv("A4B_METAL_TRACE_PATH"))
      return;
    uint64_t cpu, g;
    [gpu sampleTimestamps:&cpu gpuTimestamp:&g];
    mach_timebase_info_data_t tb;
    mach_timebase_info(&tb);
    unsigned n = MIN(atomic_load(&next_sample), 4096u * (unsigned)pages.count);
    NSMutableData *times = [NSMutableData data];
    for (unsigned i = 0; i < n; i += 4096) {
      NSData *part = [pages[i / 4096]
          resolveCounterRange:NSMakeRange(0, MIN(4096u, n - i))];
      if (!part)
        break;
      [times appendData:part];
    }
    @synchronized(guard) {
      const uint64_t *words = times.bytes;
      for (NSDictionary *r in completed)
        for (NSMutableDictionary *e in r[@"encoders"]) {
          NSInteger i = [e[@"sample"] integerValue];
          if (i >= 0 && (NSUInteger)(i + 2) <= times.length / 8) {
            e[@"start_tick"] = @(words[i]);
            e[@"end_tick"] = @(words[i + 1]);
          }
        }
      NSMutableDictionary *data = [@{
        @"buffers" : completed,
        @"sampled" : @(n),
        @"calibration" : @[
          @(initial_cpu), @(initial_gpu), @(cpu), @(g), @(tb.numer), @(tb.denom)
        ]
      } mutableCopy];
      if (cpu_pipeline_spans) data[@"cpu_pipeline_spans"] = cpu_pipeline_spans;
      NSData *json = [NSJSONSerialization dataWithJSONObject:data
                                                     options:0
                                                       error:nil];
      [json writeToFile:[NSString
                            stringWithUTF8String:getenv("A4B_METAL_TRACE_PATH")]
             atomically:YES];
    }
  }
}
