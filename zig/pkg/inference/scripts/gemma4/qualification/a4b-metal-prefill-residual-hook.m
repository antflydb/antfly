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

// Substitutes the corrected K64 kernel in a diagnostic process without rebuilding Antfly.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#import <objc/runtime.h>
#include <stdatomic.h>
#include "a4b-metal-prefill-residual.h"

static char selected_kernel, instrumented_encoder;
static _Atomic(bool) replaced, announced;

static void replace(Class cls, SEL selector, id block) {
  Method method = class_getInstanceMethod(cls, selector);
  class_replaceMethod(cls, selector, imp_implementationWithBlock(block), method_getTypeEncoding(method));
}

__attribute__((constructor)) static void install(void) {
  @autoreleasepool {
    if (!getenv("A4B_ATTENTION_RESIDUAL_TEST")) return;
    id<MTLDevice> gpu = MTLCreateSystemDefaultDevice();
    if (!gpu) return;
    Class device = object_getClass(gpu);
    NSString *name = @"paged_attention_f16kv_hd256_q8_k64";
    SEL make_lib = @selector(newLibraryWithSource:options:error:);
    IMP library = class_getMethodImplementation(device, make_lib);
    replace(device, make_lib, ^void *(id self, NSString *source, MTLCompileOptions *opts, NSError *__autoreleasing *error) {
      if (opts.mathMode == MTLMathModeSafe) {
        const NSRange range = k64_kernel_range(source);
        if (range.location != NSNotFound) {
          NSString *kernel = [source substringWithRange:range];
          NSString *variant = residual_variant(kernel, name, YES, YES);
          source = [source stringByReplacingCharactersInRange:range withString:variant];
          atomic_store(&replaced, true);
        }
      }
      return ((void *(*)(id, SEL, id, id, NSError *__autoreleasing *))library)(self, make_lib, source, opts, error);
    });
    SEL make_pipe = @selector(newComputePipelineStateWithFunction:error:);
    IMP pipeline = class_getMethodImplementation(device, make_pipe);
    replace(device, make_pipe, ^void *(id self, id<MTLFunction> fn, NSError *__autoreleasing *error) {
      void *raw = ((void *(*)(id, SEL, id, NSError *__autoreleasing *))pipeline)(self, make_pipe, fn, error);
      if (raw && atomic_load(&replaced) && [fn.name isEqualToString:name])
        objc_setAssociatedObject((__bridge id)raw, &selected_kernel, @YES, OBJC_ASSOCIATION_RETAIN_NONATOMIC);
      return raw;
    });
    id<MTLCommandQueue> queue = [gpu newCommandQueue];
    id<MTLCommandBuffer> command = [queue commandBuffer];
    id<MTLComputeCommandEncoder> compute = [command computeCommandEncoder];
    Class encoder = object_getClass(compute);
    [compute endEncoding];
    SEL select = @selector(setComputePipelineState:);
    IMP set_pipeline = class_getMethodImplementation(encoder, select);
    replace(encoder, select, ^(id self, id<MTLComputePipelineState> pipe) {
      id selected = objc_getAssociatedObject(pipe, &selected_kernel);
      objc_setAssociatedObject(self, &instrumented_encoder, selected, OBJC_ASSOCIATION_RETAIN_NONATOMIC);
      ((void (*)(id, SEL, id))set_pipeline)(self, select, pipe);
    });
    SEL scratch = @selector(setThreadgroupMemoryLength:atIndex:);
    IMP set_scratch = class_getMethodImplementation(encoder, scratch);
    replace(encoder, scratch, ^(id self, NSUInteger length, NSUInteger index) {
      if (length == 9824 && index == 0 && objc_getAssociatedObject(self, &instrumented_encoder)) {
        length = 14944;
        if (!atomic_exchange(&announced, true))
          fprintf(stderr, "attention residual replay hook: query, probability, scratch=%lu\n", length);
      }
      ((void (*)(id, SEL, NSUInteger, NSUInteger))set_scratch)(self, scratch, length, index);
    });
  }
}
