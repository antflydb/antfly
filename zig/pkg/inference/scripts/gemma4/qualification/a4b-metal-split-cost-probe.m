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

//
// Diagnostic dylib. Repeat one of the two local attention dispatches with the
// original bindings. Differences in frame time include dispatch and barriers.
// Compile with clang -fobjc-arc -dynamiclib -framework Foundation -framework Metal.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#import <objc/runtime.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>

enum Phase { none, stage, merge };
static char pipelinePhase, encoderPhase, localShape;
static enum Phase selected;
static atomic_uint calls[3];

static void observeEncoder(Class cls) {
    SEL bind = @selector(setComputePipelineState:);
    Method method = class_getInstanceMethod(cls, bind);
    IMP previousBind = method_getImplementation(method);
    class_replaceMethod(cls, bind, imp_implementationWithBlock(^(id encoder, id pipeline) {
        objc_setAssociatedObject(encoder, &encoderPhase, objc_getAssociatedObject(pipeline, &pipelinePhase), OBJC_ASSOCIATION_RETAIN_NONATOMIC);
        objc_setAssociatedObject(encoder, &localShape, nil, OBJC_ASSOCIATION_RETAIN_NONATOMIC);
        ((void (*)(id, SEL, id))previousBind)(encoder, bind, pipeline);
    }), method_getTypeEncoding(method));

    SEL bytes = @selector(setBytes:length:atIndex:);
    method = class_getInstanceMethod(cls, bytes);
    IMP previousBytes = method_getImplementation(method);
    class_replaceMethod(cls, bytes, imp_implementationWithBlock(^(id encoder, const void *data, NSUInteger length, NSUInteger slot) {
        enum Phase phase = [objc_getAssociatedObject(encoder, &encoderPhase) intValue];
        if (((phase == stage && slot == 6) || (phase == merge && slot == 2)) && length == 84) {
            const uint32_t *p = data;
            if (p[0] == 1 && p[2] == 16 && p[3] == 8 && p[4] == 256 && p[9] == 1024)
                objc_setAssociatedObject(encoder, &localShape, @YES, OBJC_ASSOCIATION_RETAIN_NONATOMIC);
        }
        ((void (*)(id, SEL, const void *, NSUInteger, NSUInteger))previousBytes)(encoder, bytes, data, length, slot);
    }), method_getTypeEncoding(method));

    SEL dispatch = @selector(dispatchThreadgroups:threadsPerThreadgroup:);
    method = class_getInstanceMethod(cls, dispatch);
    IMP previousDispatch = method_getImplementation(method);
    class_replaceMethod(cls, dispatch, imp_implementationWithBlock(^(id<MTLComputeCommandEncoder> encoder, MTLSize groups, MTLSize threads) {
        void (*send)(id, SEL, MTLSize, MTLSize) = (void *)previousDispatch;
        send(encoder, dispatch, groups, threads);
        if (!objc_getAssociatedObject(encoder, &localShape)) return;
        enum Phase phase = [objc_getAssociatedObject(encoder, &encoderPhase) intValue];
        atomic_fetch_add(&calls[phase], 1);
        if (phase != selected) return;
        for (unsigned i = 0; i < 3; ++i) {
            [encoder memoryBarrierWithScope:MTLBarrierScopeBuffers];
            send(encoder, dispatch, groups, threads);
        }
    }), method_getTypeEncoding(method));
}

__attribute__((constructor)) static void install(void) { @autoreleasepool {
    const char *arm = getenv("A4B_SPLIT_COST");
    if (!arm) return;
    if (!strcmp(arm, "stage")) selected = stage;
    else if (!strcmp(arm, "merge")) selected = merge;
    else if (strcmp(arm, "control")) abort();
    id<MTLDevice> device = MTLCreateSystemDefaultDevice();
    SEL create = @selector(newComputePipelineStateWithFunction:error:);
    Class cls = object_getClass(device);
    Method method = class_getInstanceMethod(cls, create);
    IMP prior = method_getImplementation(method);
    class_replaceMethod(cls, create, imp_implementationWithBlock(^void *(id self, id<MTLFunction> function, NSError *__autoreleasing *error) {
        void *result = ((void *(*)(id, SEL, id, NSError *__autoreleasing *))prior)(self, create, function, error);
        if (result && ([function.name isEqual:@"antfly_paged_attention_kv_decode_gqa_split_stage"] ||
                       [function.name isEqual:@"antfly_paged_gqa_f16_pair_hd256_sg2"]))
            objc_setAssociatedObject((__bridge id)result, &pipelinePhase, @(stage), OBJC_ASSOCIATION_RETAIN_NONATOMIC);
        if (result && [function.name isEqual:@"antfly_paged_attention_kv_decode_gqa_split_reduce"])
            objc_setAssociatedObject((__bridge id)result, &pipelinePhase, @(merge), OBJC_ASSOCIATION_RETAIN_NONATOMIC);
        return result;
    }), method_getTypeEncoding(method));
    id<MTLCommandQueue> queue = [device newCommandQueue];
    NSMutableSet *classes = [NSMutableSet set];
    for (NSNumber *kind in @[@(MTLDispatchTypeSerial), @(MTLDispatchTypeConcurrent)]) {
        id<MTLCommandBuffer> buffer = [queue commandBuffer];
        id<MTLComputeCommandEncoder> encoder = [buffer computeCommandEncoderWithDispatchType:kind.unsignedIntegerValue];
        [classes addObject:object_getClass(encoder)];
        [encoder endEncoding];
    }
    for (Class encoderClass in classes) observeEncoder(encoderClass);
}}

__attribute__((destructor)) static void report(void) {
    if (getenv("A4B_SPLIT_COST"))
        fprintf(stderr, "a4b_split_cost stage=%u merge=%u\n", atomic_load(&calls[stage]), atomic_load(&calls[merge]));
}
