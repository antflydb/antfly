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

// Four-output qualification probe. Binds a fresh slice per routed reduction and
// mirrors the words written by the serving shader without synchronizing its
// frame. A4B_SCATTER_DUMP names the output file. Each record contains 2816 FP32
// values, eight uint32 expert IDs, and eight FP32 routing weights.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#import <objc/runtime.h>
static char marked;
static id<MTLBuffer> capture;
static NSUInteger used;
static const NSUInteger stride = 12288, capacity = 256;
static void hookEncoder(Class cls) {
  SEL sel = @selector(setComputePipelineState:);
  IMP old = class_getMethodImplementation(cls, sel);
  class_replaceMethod(
      cls, sel,
      imp_implementationWithBlock(^(id enc, id<MTLComputePipelineState> state) {
        ((void (*)(id, SEL, id))old)(enc, sel, state);
        if (objc_getAssociatedObject(state, &marked)) {
          if (used == capacity)
            abort();
          [enc setBuffer:capture offset:stride * used++ atIndex:20];
        }
      }),
      method_getTypeEncoding(class_getInstanceMethod(cls, sel)));
}
__attribute__((constructor)) static void install(void) {
  @autoreleasepool {
    id<MTLDevice> dev = MTLCreateSystemDefaultDevice();
    capture = [dev newBufferWithLength:stride * capacity
                               options:MTLResourceStorageModeShared];
    memset(capture.contents, 0xff, capture.length);
    Class c = object_getClass(dev);
    SEL lib = @selector(newLibraryWithSource:options:error:);
    IMP make = class_getMethodImplementation(c, lib);
    class_replaceMethod(
        c, lib,
        imp_implementationWithBlock(^id(id dev, NSString *src,
                                        MTLCompileOptions *opt,
                                        NSError *__autoreleasing *err) {
          NSRange r =
              [src rangeOfString:@"kernel void antfly_moe_slot_reduce("];
          if (r.location != NSNotFound) {
            NSRange end = [src
                rangeOfString:@"\n}\n"
                      options:0
                        range:NSMakeRange(r.location, src.length - r.location)];
            NSRange all = NSMakeRange(r.location, NSMaxRange(end) - r.location);
            NSString *sub = [src substringWithRange:all];
            sub = [sub
                stringByReplacingOccurrencesOfString:@"uint gid [["
                                          withString:
                                              @"device uint *cap "
                                              @"[[buffer(20)]], uint gid [["];
            sub = [sub
                stringByReplacingOccurrencesOfString:@"output[gid] = value;"
                                          withString:
                                              @"output[gid]=value; "
                                              @"if(p.rows==1 && p.dim==2816 && "
                                              @"p.top_k==8) { "
                                              @"cap[gid]=as_type<uint>(value); "
                                              @"if(gid<8) "
                                              @"{cap[2816+gid]=expert_ids[gid];"
                                              @"cap[2824+gid]=as_type<uint>("
                                              @"route_weights[gid]);}}"];
            src = [src stringByReplacingCharactersInRange:all withString:sub];
          }
          return ((id (*)(id, SEL, id, id, NSError *__autoreleasing *))make)(
              dev, lib, src, opt, err);
        }),
        method_getTypeEncoding(class_getInstanceMethod(c, lib)));
    SEL pipe = @selector(newComputePipelineStateWithFunction:error:);
    IMP makePipe = class_getMethodImplementation(c, pipe);
    class_replaceMethod(
        c, pipe,
        imp_implementationWithBlock(
            ^id(id d, id<MTLFunction> f, NSError *__autoreleasing *err) {
              id state =
                  ((id (*)(id, SEL, id, NSError *__autoreleasing *))makePipe)(
                      d, pipe, f, err);
              if ([f.name isEqualToString:@"antfly_moe_slot_reduce"] && state)
                objc_setAssociatedObject(state, &marked, @1,
                                         OBJC_ASSOCIATION_RETAIN_NONATOMIC);
              return state;
            }),
        method_getTypeEncoding(class_getInstanceMethod(c, pipe)));
    id<MTLCommandQueue> q = [dev newCommandQueue];
    Class last = Nil;
    for (int i = 0; i < 2; i++) {
      id<MTLCommandBuffer> cb = [q commandBuffer];
      id<MTLComputeCommandEncoder> enc = [cb
          computeCommandEncoderWithDispatchType:i ? MTLDispatchTypeConcurrent
                                                  : MTLDispatchTypeSerial];
      Class cls = object_getClass(enc);
      [enc endEncoding];
      if (cls != last)
        hookEncoder(cls);
      last = cls;
    }
  }
}
__attribute__((destructor)) static void save(void) {
  const char *path = getenv("A4B_SCATTER_DUMP");
  if (!path || !used)
    return;
  FILE *f = fopen(path, "wb");
  if (!f)
    abort();
  for (NSUInteger i = 0; i < used; i++)
    fwrite((const char *)capture.contents + i * stride, 4, 2832, f);
  fclose(f);
  fprintf(stderr, "post_scatter_snapshots=%zu\n", (size_t)used);
}
