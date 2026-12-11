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

// Qualification-only interposer for the frozen V-norm, Q-RoPE, K-RoPE,
// F16-store sequence. Abort on a changed sequence. Set QUAL_HEAD_CONTROL to
// forward every original launch.
#import <CommonCrypto/CommonDigest.h>
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#import <objc/runtime.h>

typedef struct {
  uint32_t heads, width, rotary, pos;
  float theta, freq, eps, scale;
  uint32_t consecutive, perRow, period;
} Head;
typedef struct {
  uint32_t total, rows, cols, page, kStride, vStride;
} Cache;
@interface Inputs : NSObject {
@public
  id<MTLBuffer> buf[11];
  NSUInteger offset[11];
  NSData *bytes[11];
  NSString *name;
  id<MTLComputePipelineState> pso;
}
@end
@implementation Inputs
@end
@interface Sequence : NSObject {
@public
  id<MTLBuffer> src[3], weight[2], dest[3];
  NSUInteger srcOffset[3], weightOffset[2], destOffset[3];
  Head head[3];
  unsigned step;
}
@end
@implementation Sequence
@end
static char bindingKey, nameKey;
static id<MTLComputePipelineState> fused;
static id<MTLComputePipelineState> compare, copyValues;
static id<MTLBuffer> discrepancies, scratchQ, scratchV;
static bool control, verify;
static uint64_t comparedQ, comparedKV;
static unsigned fusedCount;
static Inputs *bindings(id obj) {
  Inputs *b = objc_getAssociatedObject(obj, &bindingKey);
  if (!b) {
    b = [Inputs new];
    objc_setAssociatedObject(obj, &bindingKey, b,
                             OBJC_ASSOCIATION_RETAIN_NONATOMIC);
  }
  return b;
}
static void fail(NSString *name) {
  fprintf(stderr, "unexpected prefill sequence at %s\n", name.UTF8String);
  abort();
}
// The packaged CLI can also run unmodified and collect a SHA-256 over all
// query and physical cache words per layer. Copy at the store boundary before
// the frame's workspace manager can recycle Q. Hash each copy when its command
// buffer completes.
static id<MTLComputePipelineState> snapshot;
static NSMutableArray<NSString *> *published;
static dispatch_group_t pendingHashes;
static char commandKey;

static id<MTLBuffer> lastQuery;
static NSUInteger lastQueryOffset;
static unsigned lastQueryWords, nativeStores;
static void snapshotStore(id<MTLComputeCommandEncoder> enc) {
  Inputs *b = bindings(enc);
  if ([b->name isEqualToString:@"antfly_apply_head_rms_rope"] &&
      b->bytes[3].length == sizeof(Head)) {
    const Head *h = b->bytes[3].bytes;
    if (h->perRow == 16 && h->heads > 16) {
      lastQuery = b->buf[2];
      lastQueryOffset = b->offset[2];
      lastQueryWords = h->heads * h->width;
    }
    return;
  }
  bool native =
      [b->name isEqualToString:@"antfly_prefill_split_heads_f16_pages"];
  if (!native && ![b->name isEqualToString:@"antfly_paged_f16_kv_seed"])
    return;
  NSData *params = b->bytes[native ? 10 : 5];
  if (params.length != sizeof(Cache))
    fail(b->name);
  const Cache *cache = params.bytes;
  if (cache->rows != 896 && cache->rows != 166 && cache->rows != 870)
    return;
  if (native) {
    const Head *h = b->bytes[9].bytes;
    lastQuery = b->buf[5];
    lastQueryOffset = b->offset[5];
    lastQueryWords = h->heads * h->width;
    ++nativeStores;
  }
  if (!lastQuery || !lastQueryWords)
    fail(b->name);
  unsigned count = lastQueryWords, kv = cache->cols * cache->rows;
  NSUInteger ki = native ? 6 : 2, vi = native ? 7 : 3, pi = native ? 8 : 4;
  id<MTLBuffer> key = b->buf[ki], value = b->buf[vi], pages = b->buf[pi];
  NSData *map = b->bytes[pi];
  NSUInteger ko = b->offset[ki], vo = b->offset[vi], po = b->offset[pi];
  id<MTLBuffer> out =
      [enc.device newBufferWithLength:4ul * (count + kv)
                              options:MTLResourceStorageModeShared];
  if (!out)
    abort();
  [enc memoryBarrierWithScope:MTLBarrierScopeBuffers];
  [enc setComputePipelineState:snapshot];
  [enc setBuffer:lastQuery offset:lastQueryOffset atIndex:0];
  [enc setBuffer:key offset:ko atIndex:1];
  [enc setBuffer:value offset:vo atIndex:2];
  if (map)
    [enc setBytes:map.bytes length:map.length atIndex:3];
  else
    [enc setBuffer:pages offset:po atIndex:3];
  [enc setBytes:params.bytes length:params.length atIndex:4];
  [enc setBytes:&count length:sizeof(count) atIndex:5];
  [enc setBuffer:out offset:0 atIndex:6];
  [enc dispatchThreads:MTLSizeMake(count, 1, 1)
      threadsPerThreadgroup:MTLSizeMake(256, 1, 1)];
  [enc memoryBarrierWithScope:MTLBarrierScopeBuffers];
  id<MTLCommandBuffer> cb = objc_getAssociatedObject(enc, &commandKey);
  if (!cb)
    fail(@"missing snapshot command buffer");
  NSUInteger index;
  @synchronized(published) {
    index = published.count;
    [published addObject:@""];
  }
  dispatch_group_enter(pendingHashes);
  [cb addCompletedHandler:^(id<MTLCommandBuffer> done) {
    if (done.status != MTLCommandBufferStatusCompleted ||
        out.length > UINT32_MAX)
      fail(@"incomplete snapshot");
    unsigned char digest[CC_SHA256_DIGEST_LENGTH];
    CC_SHA256(out.contents, (CC_LONG)out.length, digest);
    char hex[2 * CC_SHA256_DIGEST_LENGTH + 1];
    for (unsigned i = 0; i < sizeof(digest); ++i)
      snprintf(hex + 2 * i, 3, "%02x", digest[i]);
    @synchronized(published) {
      published[index] =
          [NSString stringWithFormat:@"paged_head_snapshot %lu %s",
                                     (unsigned long)out.length, hex];
    }
    dispatch_group_leave(pendingHashes);
  }];
  lastQuery = nil;
  lastQueryWords = 0;
}
static bool intercept(id<MTLComputeCommandEncoder> enc, MTLSize grid) {
  Inputs *b = bindings(enc);
  NSMutableDictionary *dict = NSThread.currentThread.threadDictionary;
  Sequence *s = dict[@"antflyQualificationPrefillHeads"];
  if (!s) {
    if (![b->name isEqualToString:@"antfly_apply_rms_norm_rows"] ||
        b->bytes[3].length != 12)
      return false;
    const uint32_t *n = b->bytes[3].bytes;
    unsigned rows = n[0] / (n[1] == 256 ? 8 : 2);
    if ((rows != 166 && rows != 870 && rows != 896) ||
        (n[1] != 256 && n[1] != 512) || grid.width != n[0])
      return false;
    s = [Sequence new];
    dict[@"antflyQualificationPrefillHeads"] = s;
    float eps;
    memcpy(&eps, n + 2, 4);
    s->head[2] = (Head){.heads = n[0],
                        .width = n[1],
                        .eps = eps,
                        .scale = 1,
                        .perRow = n[1] == 256 ? 8 : 2};
    s->src[2] = b->buf[0];
    s->srcOffset[2] = b->offset[0];
    s->dest[2] = b->buf[2];
    s->destOffset[2] = b->offset[2];
    if (verify) {
      // Capture raw V before the control consumes its temporary. The
      // allocator can reuse that storage for a subsequent head output.
      NSUInteger nbytes = (NSUInteger)n[0] * n[1] * sizeof(float);
      if (scratchV.length < nbytes)
        scratchV =
            [enc.device newBufferWithLength:nbytes
                                    options:MTLResourceStorageModePrivate];
      id<MTLBuffer> buffers[] = {b->buf[0], b->buf[1], b->buf[2]};
      NSUInteger offsets[] = {b->offset[0], b->offset[1], b->offset[2]};
      NSData *args = b->bytes[3];
      id<MTLComputePipelineState> old = b->pso;
      [enc setComputePipelineState:copyValues];
      [enc setBuffer:scratchV offset:0 atIndex:1];
      [enc dispatchThreads:MTLSizeMake(nbytes / 4, 1, 1)
          threadsPerThreadgroup:MTLSizeMake(256, 1, 1)];
      [enc memoryBarrierWithScope:MTLBarrierScopeBuffers];
      [enc setComputePipelineState:old];
      for (unsigned j = 0; j < 3; ++j)
        [enc setBuffer:buffers[j] offset:offsets[j] atIndex:j];
      [enc setBytes:args.bytes length:args.length atIndex:3];
      s->src[2] = scratchV;
      s->srcOffset[2] = 0;
    }
    return !control && !verify;
  }
  if (b->pso == copyValues)
    return false;
  if (s->step < 2) {
    unsigned i = s->step++;
    if (![b->name isEqualToString:@"antfly_apply_head_rms_rope"] ||
        b->bytes[3].length != sizeof(Head))
      fail(b->name);
    memcpy(&s->head[i], b->bytes[3].bytes, sizeof(Head));
    if (s->head[i].consecutive || s->head[i].width != s->head[2].width ||
        s->head[i].perRow != (i ? s->head[2].perRow : 16))
      fail(b->name);
    s->src[i] = b->buf[0];
    s->srcOffset[i] = b->offset[0];
    s->weight[i] = b->buf[1];
    s->weightOffset[i] = b->offset[1];
    s->dest[i] = b->buf[2];
    s->destOffset[i] = b->offset[2];
    return !control && !verify;
  }
  if (![b->name isEqualToString:@"antfly_paged_f16_kv_seed"] ||
      b->bytes[5].length != sizeof(Cache))
    fail(b->name);
  const Cache *cache = b->bytes[5].bytes;
  for (unsigned j = 0; j < 2; ++j)
    if (s->dest[j + 1] != b->buf[j] || s->destOffset[j + 1] != b->offset[j])
      fail(b->name);
  if (cache->cols != s->head[1].perRow * s->head[1].width ||
      cache->vStride != cache->cols ||
      cache->rows * s->head[1].perRow != s->head[1].heads)
    fail(b->name);
  [dict removeObjectForKey:@"antflyQualificationPrefillHeads"];
  ++fusedCount;
  if (control)
    return false;
  // Bind using a snapshot because setBuffer and setBytes are observed below.
  id<MTLBuffer> ko = b->buf[2], vo = b->buf[3], pages = b->buf[4];
  NSUInteger koff = b->offset[2], voff = b->offset[3], poff = b->offset[4];
  NSData *map = b->bytes[4], *params = b->bytes[5];
  [enc setComputePipelineState:fused];
  for (unsigned i = 0; i < 3; ++i)
    [enc setBuffer:s->src[i] offset:s->srcOffset[i] atIndex:i];
  for (unsigned i = 0; i < 2; ++i)
    [enc setBuffer:s->weight[i] offset:s->weightOffset[i] atIndex:3 + i];
  if (verify) {
    NSUInteger bytes =
        (NSUInteger)s->head[0].heads * s->head[0].width * sizeof(float);
    if (scratchQ.length < bytes)
      scratchQ = [enc.device newBufferWithLength:bytes
                                         options:MTLResourceStorageModePrivate];
    [enc setBuffer:scratchQ offset:0 atIndex:5];
  } else
    [enc setBuffer:s->dest[0] offset:s->destOffset[0] atIndex:5];
  [enc setBuffer:ko offset:koff atIndex:6];
  [enc setBuffer:vo offset:voff atIndex:7];
  if (map)
    [enc setBytes:map.bytes length:map.length atIndex:8];
  else
    [enc setBuffer:pages offset:poff atIndex:8];
  [enc setBytes:s->head length:sizeof(s->head) atIndex:9];
  [enc setBytes:params.bytes length:params.length atIndex:10];
  unsigned groups =
      (s->head[0].heads + s->head[1].heads + (s->head[2].heads + 31) / 32 + 3) /
      4;
  [enc dispatchThreadgroups:MTLSizeMake(groups, 1, 1)
      threadsPerThreadgroup:MTLSizeMake(128, 1, 1)];
  if (verify) {
    [enc memoryBarrierWithScope:MTLBarrierScopeBuffers];
    [enc setComputePipelineState:compare];
    [enc setBuffer:scratchQ offset:0 atIndex:0];
    [enc setBuffer:s->dest[0] offset:s->destOffset[0] atIndex:1];
    [enc setBuffer:ko offset:koff atIndex:2];
    [enc setBuffer:vo offset:voff atIndex:3];
    [enc setBuffer:s->dest[1] offset:s->destOffset[1] atIndex:4];
    [enc setBuffer:s->dest[2] offset:s->destOffset[2] atIndex:5];
    if (map)
      [enc setBytes:map.bytes length:map.length atIndex:6];
    else
      [enc setBuffer:pages offset:poff atIndex:6];
    [enc setBytes:params.bytes length:params.length atIndex:7];
    [enc setBuffer:discrepancies offset:0 atIndex:8];
    const unsigned count = s->head[0].heads * s->head[0].width;
    [enc setBytes:&count length:sizeof(count) atIndex:9];
    [enc dispatchThreads:MTLSizeMake(count, 1, 1)
        threadsPerThreadgroup:MTLSizeMake(256, 1, 1)];
    [enc memoryBarrierWithScope:MTLBarrierScopeBuffers];
    comparedQ += count;
    comparedKV += (uint64_t)s->head[1].heads * s->head[1].width;
  }
  return true;
}
static void hook(Class c, SEL sel, id block) {
  class_replaceMethod(c, sel, imp_implementationWithBlock(block),
                      method_getTypeEncoding(class_getInstanceMethod(c, sel)));
}
__attribute__((destructor)) static void finish(void) {
  if (published) {
    if (dispatch_group_wait(
            pendingHashes, dispatch_time(DISPATCH_TIME_NOW, 30 * NSEC_PER_SEC)))
      fail(@"unfinished snapshot command buffer");
    for (NSString *line in published)
      fprintf(stderr, "%s\n", line.UTF8String);
    fprintf(stderr, "native_paged_stores=%u\n", nativeStores);
  }
  fprintf(stderr, "prefill_head_groups=%u\n", fusedCount);
  if (verify) {
    uint32_t *errors = discrepancies.contents;
    fprintf(stderr, "compared_q=%llu compared_each_kv=%llu diff=%u,%u,%u\n",
            comparedQ, comparedKV, errors[0], errors[1], errors[2]);
    if (!comparedQ || !comparedKV || errors[0] || errors[1] || errors[2])
      abort();
  }
}
__attribute__((constructor)) static void install(void) {
  @autoreleasepool {
    id<MTLDevice> d = MTLCreateSystemDefaultDevice();
    NSError *err = nil;
    NSString *src =
        [NSString stringWithContentsOfFile:@(getenv("QUAL_HEAD_MSL"))
                                  encoding:NSUTF8StringEncoding
                                     error:&err];
    MTLCompileOptions *opts = [MTLCompileOptions new];
    opts.mathMode = MTLMathModeSafe;
    id<MTLLibrary> lib = [d newLibraryWithSource:src options:opts error:&err];
    if (!lib) {
      NSLog(@"%@", err);
      abort();
    }
    fused = [d
        newComputePipelineStateWithFunction:
            [lib newFunctionWithName:@"antfly_prefill_split_heads_f16_pages"]
                                      error:&err];
    if (!fused)
      abort();
    if (getenv("QUAL_HEAD_SNAPSHOT")) {
      published = [NSMutableArray new];
      pendingHashes = dispatch_group_create();
      snapshot = [d newComputePipelineStateWithFunction:
                        [lib newFunctionWithName:@"snapshot_paged_head_words"]
                                                  error:&err];
      if (!snapshot)
        abort();
    }
    verify = getenv("QUAL_HEAD_VERIFY") != NULL;
    if (verify) {
      copyValues = [d newComputePipelineStateWithFunction:
                          [lib newFunctionWithName:@"copy_validation_input"]
                                                    error:&err];
      compare = [d newComputePipelineStateWithFunction:
                       [lib newFunctionWithName:@"compare_prefill_words"]
                                                 error:&err];
      discrepancies = [d newBufferWithLength:12
                                     options:MTLResourceStorageModeShared];
      memset(discrepancies.contents, 0, 12);
      if (!compare)
        abort();
    }
    control = getenv("QUAL_HEAD_CONTROL") != NULL;
    Class dc = object_getClass(d);
    SEL make = @selector(newComputePipelineStateWithFunction:error:);
    IMP create = class_getMethodImplementation(dc, make);
    hook(dc, make,
         ^void *(id obj, id<MTLFunction> f, NSError *__autoreleasing *e) {
           void *p =
               ((void *(*)(id, SEL, id, NSError *__autoreleasing *))create)(
                   obj, make, f, e);
           if (p)
             objc_setAssociatedObject((__bridge id)p, &nameKey, f.name,
                                      OBJC_ASSOCIATION_COPY_NONATOMIC);
           return p;
         });
    id<MTLCommandBuffer> cb = [[d newCommandQueue] commandBuffer];
    id<MTLComputeCommandEncoder> enc = [cb computeCommandEncoder];
    if (published) {
      Class commandClass = object_getClass(cb);
      SEL simple = @selector(computeCommandEncoder);
      IMP makeEncoder = class_getMethodImplementation(commandClass, simple);
      hook(commandClass, simple, ^id(id command) {
        id result = ((id (*)(id, SEL))makeEncoder)(command, simple);
        if (result)
          objc_setAssociatedObject(result, &commandKey, command,
                                   OBJC_ASSOCIATION_ASSIGN);
        return result;
      });
      SEL typed = @selector(computeCommandEncoderWithDispatchType:);
      IMP makeTyped = class_getMethodImplementation(commandClass, typed);
      hook(commandClass, typed, ^id(id command, MTLDispatchType type) {
        id result =
            ((id (*)(id, SEL, MTLDispatchType))makeTyped)(command, typed, type);
        if (result)
          objc_setAssociatedObject(result, &commandKey, command,
                                   OBJC_ASSOCIATION_ASSIGN);
        return result;
      });
      SEL described = @selector(computeCommandEncoderWithDescriptor:);
      IMP makeDescribed =
          class_getMethodImplementation(commandClass, described);
      hook(commandClass, described,
           ^id(id command, MTLComputePassDescriptor *descriptor) {
             id result = ((id (*)(id, SEL, id))makeDescribed)(
                 command, described, descriptor);
             if (result)
               objc_setAssociatedObject(result, &commandKey, command,
                                        OBJC_ASSOCIATION_ASSIGN);
             return result;
           });
    }
    Class c = object_getClass(enc);
    [enc endEncoding];
    SEL ps = @selector(setComputePipelineState:),
        bf = @selector(setBuffer:offset:atIndex:),
        by = @selector(setBytes:length:atIndex:);
    IMP setP = class_getMethodImplementation(c, ps),
        setB = class_getMethodImplementation(c, bf),
        setD = class_getMethodImplementation(c, by);
    hook(c, ps, ^(id obj, id<MTLComputePipelineState> p) {
      Inputs *b = bindings(obj);
      b->pso = p;
      b->name = objc_getAssociatedObject(p, &nameKey) ?: p.label;
      ((void (*)(id, SEL, id))setP)(obj, ps, p);
    });
    hook(c, bf, ^(id obj, id<MTLBuffer> v, NSUInteger o, NSUInteger i) {
      if (i < 11) {
        Inputs *b = bindings(obj);
        b->buf[i] = v;
        b->offset[i] = o;
        b->bytes[i] = nil;
      }
      ((void (*)(id, SEL, id, NSUInteger, NSUInteger))setB)(obj, bf, v, o, i);
    });
    hook(c, by, ^(id obj, const void *v, NSUInteger len, NSUInteger i) {
      if (i < 11) {
        Inputs *b = bindings(obj);
        b->buf[i] = nil;
        b->bytes[i] = [NSData dataWithBytes:v length:len];
      }
      ((void (*)(id, SEL, const void *, NSUInteger, NSUInteger))setD)(
          obj, by, v, len, i);
    });
    for (NSString *selector in @[
           @"dispatchThreads:threadsPerThreadgroup:",
           @"dispatchThreadgroups:threadsPerThreadgroup:"
         ]) {
      SEL dispatch = NSSelectorFromString(selector);
      IMP orig = class_getMethodImplementation(c, dispatch);
      hook(c, dispatch, ^(id obj, MTLSize g, MTLSize t) {
        if (published) {
          ((void (*)(id, SEL, MTLSize, MTLSize))orig)(obj, dispatch, g, t);
          if (bindings(obj)->pso != snapshot)
            snapshotStore(obj);
        } else if (!intercept(obj, g))
          ((void (*)(id, SEL, MTLSize, MTLSize))orig)(obj, dispatch, g, t);
      });
    }
  }
}
