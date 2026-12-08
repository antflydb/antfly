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

// Replays captured physical pages through the production and candidate Metal pipelines.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include <math.h>
#include "metal_param_abi.h"
#include "metal_paged_gqa2_ordered_source.h"

TERMITE_METAL_ABI_DECLARE(paged_attention);
typedef termite_metal_paged_attention_params AttentionParams;

static NSData *read_input(NSString *directory, NSString *name) {
  NSString *path = [directory stringByAppendingPathComponent:name];
  NSData *bytes = [NSData dataWithContentsOfFile:path];
  if (bytes.length == 0) {
    fprintf(stderr, "Missing input %s\n", path.UTF8String);
    exit(1);
  }
  return bytes;
}

static id<MTLBuffer> upload(id<MTLDevice> device, NSData *data, NSUInteger padding) {
  if (padding == 0)
    return [device newBufferWithBytes:data.bytes length:data.length options:MTLResourceStorageModeShared];
  id<MTLBuffer> buffer = [device newBufferWithLength:data.length + padding options:MTLResourceStorageModeShared];
  if (!buffer) return nil;
  memcpy(buffer.contents, data.bytes, data.length);
  memset((char *)buffer.contents + data.length, 0, padding);
  return buffer;
}

static double dispatch(id<MTLCommandQueue> queue, id<MTLComputePipelineState> pipeline,
                       NSArray<id<MTLBuffer>> *inputs, id<MTLBuffer> output,
                       const AttentionParams *p, NSUInteger tile_rows, NSUInteger heads_per_group, NSUInteger scratch) {
  id<MTLCommandBuffer> cb = [queue commandBuffer];
  id<MTLComputeCommandEncoder> encoder = [cb computeCommandEncoder];
  [encoder setComputePipelineState:pipeline];
  for (NSUInteger i = 0; i < inputs.count; ++i) [encoder setBuffer:inputs[i] offset:0 atIndex:i];
  const float zero = 0;
  [encoder setBytes:&zero length:sizeof(zero) atIndex:4];
  [encoder setBuffer:output offset:0 atIndex:5];
  [encoder setBytes:p length:sizeof(*p) atIndex:6];
  [encoder setThreadgroupMemoryLength:scratch atIndex:0];
  [encoder dispatchThreadgroups:MTLSizeMake((p->q_len + tile_rows - 1) / tile_rows, p->num_heads / heads_per_group, 1)
          threadsPerThreadgroup:MTLSizeMake(tile_rows == 1 ? 256 : 128, 1, 1)];
  [encoder endEncoding];
  [cb commit];
  [cb waitUntilCompleted];
  if (cb.error || cb.GPUEndTime <= cb.GPUStartTime) {
    fprintf(stderr, "%s\n", cb.error.localizedDescription.UTF8String ?: "Missing GPU timestamps");
    exit(1);
  }
  return (cb.GPUEndTime - cb.GPUStartTime) * 1e3;
}

#include "a4b-metal-prefill-residual.h"

// Keep the dispatch footprint and arithmetic identical to the ordered control.
// These substitutions are replay experiments until a CLI run qualifies them.
static NSString *ordered_variant(NSString *name, BOOL shuffle, BOOL pipelined_value) {
  NSString *source = @ANTFLY_METAL_PAGED_GQA2_ORDERED_SOURCE;
  source = [source stringByReplacingOccurrencesOfString:@"paged_attention_f16_gqa2_fp32_ordered"
                                            withString:name];
  if (shuffle) {
    NSString *start = @"    for (uint stride = width >> 1u;";
    NSString *end = @"    for (uint key = tid; key < span; key += width) {\n        weights_a[key] *= inv_a;";
    NSRange first = [source rangeOfString:start], last = [source rangeOfString:end];
    if (first.location == NSNotFound || last.location == NSNotFound || first.location >= last.location) return nil;
    NSString *replacement =
        @"    for (uint stride = width >> 1u; stride >= lanes; stride >>= 1u) {\n"
         "        if (tid < stride) {\n"
         "            partial_a[tid] += partial_a[tid + stride];\n"
         "            partial_b[tid] += partial_b[tid + stride];\n"
         "        }\n"
         "        threadgroup_barrier(mem_flags::mem_threadgroup);\n"
         "    }\n"
         "    if (subgroup == 0u) {\n"
         "        float a = partial_a[lane], b = partial_b[lane];\n"
         "        for (ushort stride = 16u; stride != 0u; stride >>= 1u) {\n"
         "            a += simd_shuffle_down(a, stride);\n"
         "            b += simd_shuffle_down(b, stride);\n"
         "        }\n"
         "        if (lane == 0u) { partial_a[0] = a; partial_b[0] = b; }\n"
         "    }\n"
         "    threadgroup_barrier(mem_flags::mem_threadgroup);\n"
         "    const float inv_a = partial_a[0] > 0.0f ? 1.0f / partial_a[0] : 0.0f;\n"
         "    const float inv_b = partial_b[0] > 0.0f ? 1.0f / partial_b[0] : 0.0f;\n";
    source = [source stringByReplacingCharactersInRange:NSMakeRange(first.location, last.location - first.location)
                                              withString:replacement];
  }
  if (pipelined_value) {
    NSString *loop = @"    for (uint key = begin - aligned; key < span; ++key) {";
    NSRange range = [source rangeOfString:loop];
    if (range.location == NSNotFound) return nil;
    NSString *replacement =
        @"    uint key = begin - aligned;\n"
         "    for (; key + 4u <= span; key += 4u) {\n"
         "        float values[4];\n"
         "        for (uint j = 0; j < 4u; ++j) values[j] = float(v[physical[key + j] * p.v_row_stride]);\n"
         "        for (uint j = 0; j < 4u; ++j) {\n"
         "            const float wa = weights_a[key + j], wb = weights_b[key + j];\n"
         "            a += wa * select(values[j], 0.0f, wa == 0.0f);\n"
         "            b += wb * select(values[j], 0.0f, wb == 0.0f);\n"
         "        }\n"
         "    }\n"
         "    for (; key < span; ++key) {";
    source = [source stringByReplacingCharactersInRange:range withString:replacement];
  }
  return source;
}

int main(int argc, const char **argv) {
  @autoreleasepool {
    if (argc != 2) return 1;
    if (strcmp(argv[1], "--dump-ordered-source") == 0) {
      fputs(ANTFLY_METAL_PAGED_GQA2_ORDERED_SOURCE, stdout);
      return 0;
    }
    if (strcmp(argv[1], "--dump-ordered-value4-shuffle-source") == 0) {
      NSString *source = ordered_variant(@"paged_attention_f16_gqa2_fp32_ordered", YES, YES);
      if (!source) return 1;
      fputs(source.UTF8String, stdout);
      return 0;
    }
    NSString *directory = @(argv[1]);
    NSData *params_data = read_input(directory, @"params.bin");
    if (params_data.length != sizeof(AttentionParams)) return 1;
    const AttentionParams *p = params_data.bytes;
    NSDictionary *capture = [NSJSONSerialization JSONObjectWithData:read_input(directory, @"capture.json")
                                                             options:0 error:nil];
    id<MTLDevice> device = MTLCreateSystemDefaultDevice();
    id<MTLCommandQueue> queue = [device newCommandQueue];
    NSString *source = [[NSString alloc] initWithData:read_input(directory, @"precise.metal")
                                            encoding:NSUTF8StringEncoding];
    const NSRange range = k64_kernel_range(source);
    if (range.location == NSNotFound) return 1;
    NSString *kernel = [source substringWithRange:range];
    source = [source stringByAppendingFormat:@"\n%@\n%@\n%@",
        residual_variant(kernel, @"replay_k64_query_residual", YES, NO),
        residual_variant(kernel, @"replay_k64_probability_residual", NO, YES),
        residual_variant(kernel, @"replay_k64_query_probability_residual", YES, YES)];
    if (![source containsString:@"kernel void paged_attention_f16_gqa2_fp32_ordered("])
      source = [source stringByAppendingFormat:@"\n%s", ANTFLY_METAL_PAGED_GQA2_ORDERED_SOURCE];
    NSString *shuffle = ordered_variant(@"replay_gqa2_shuffle", YES, NO);
    NSString *value4 = ordered_variant(@"replay_gqa2_value4", NO, YES);
    NSString *combined = ordered_variant(@"replay_gqa2_shuffle_value4", YES, YES);
    if (!shuffle || !value4 || !combined) return 1;
    source = [source stringByAppendingFormat:@"\n%@\n%@\n%@", shuffle, value4, combined];
    MTLCompileOptions *options = [MTLCompileOptions new];
    options.mathMode = MTLMathModeSafe;
    options.preprocessorMacros = [NSJSONSerialization JSONObjectWithData:read_input(directory, @"macros.json")
                                                                  options:0 error:nil];
    NSError *error = nil;
    id<MTLLibrary> library = [device newLibraryWithSource:source options:options error:&error];
    if (!library) {
      fprintf(stderr, "%s\n", error.localizedDescription.UTF8String);
      return 1;
    }
    BOOL flash_control = [capture[@"function"] isEqualToString:@"antfly_paged_attention_prefill_flash_generated_msl_v1"];
    NSDictionary *control = @{@"name":capture[@"function"], @"tile":flash_control ? @8 : @1, @"scratch":capture[@"scratch"]};
    const NSUInteger compact_keys = MIN(p->kv_tokens, 1024 + 255);
    const NSUInteger ordered_scratch = ((compact_keys * 3 + 512) * sizeof(float) + 15) & ~15UL;
    NSArray *arms = @[control,
        @{@"name":@"termite_paged_attention_kv_1x", @"tile":@1,
          @"scratch":@((((NSUInteger)p->kv_tokens * 2 + 256) * sizeof(float) + 15) & ~15UL)},
        @{@"name":@"paged_attention_f16_compact_window", @"tile":@1,
          @"scratch":@(((compact_keys * 2 + 256) * sizeof(float) + 15) & ~15UL)},
        @{@"name":@"antfly_paged_attention_prefill_flash_generated_msl_v1", @"tile":@8, @"scratch":@8160},
        @{@"name":@"paged_attention_f16kv_hd256_q8_k64", @"tile":@8, @"scratch":@9824},
        @{@"name":@"replay_k64_query_residual", @"tile":@8, @"scratch":@13920},
        @{@"name":@"replay_k64_probability_residual", @"tile":@8, @"scratch":@10848},
        @{@"name":@"replay_k64_query_probability_residual", @"tile":@8, @"scratch":@14944},
        @{@"name":@"paged_attention_f16_gqa2_fp32_ordered", @"tile":@1, @"heads":@2, @"scratch":@(ordered_scratch)},
        @{@"name":@"replay_gqa2_shuffle", @"tile":@1, @"heads":@2, @"scratch":@(ordered_scratch)},
        @{@"name":@"replay_gqa2_value4", @"tile":@1, @"heads":@2, @"scratch":@(ordered_scratch)},
        @{@"name":@"replay_gqa2_shuffle_value4", @"tile":@1, @"heads":@2, @"scratch":@(ordered_scratch)}];
    NSArray *inputs = @[upload(device, read_input(directory, @"q.f32"), 0),
                      upload(device, read_input(directory, @"k.f16"), 7 * p->key_row_bytes),
                      upload(device, read_input(directory, @"v.f16"), 0),
                      upload(device, read_input(directory, @"pages.u32"), 0)];
    NSData *reference = read_input(directory, @"output.f32");
    if (reference.length != (NSUInteger)p->q_len * p->num_heads * p->head_dim * sizeof(float)) return 1;
    id<MTLBuffer> output = [device newBufferWithLength:reference.length options:MTLResourceStorageModeShared];
    NSMutableArray *results = [NSMutableArray array];
    for (NSUInteger i = 0; i < arms.count; ++i) {
      NSDictionary *arm = arms[i];
      id<MTLFunction> fn = [library newFunctionWithName:arm[@"name"]];
      if (!fn) return 1;
      id<MTLComputePipelineState> pipeline = [device newComputePipelineStateWithFunction:fn error:&error];
      if (!pipeline) {
        fprintf(stderr, "%s\n", error.localizedDescription.UTF8String);
        return 1;
      }
      const NSUInteger tile = [arm[@"tile"] unsignedLongValue], scratch = [arm[@"scratch"] unsignedLongValue];
      const NSUInteger heads = arm[@"heads"] ? [arm[@"heads"] unsignedLongValue] : 1;
      dispatch(queue, pipeline, inputs, output, p, tile, heads, scratch);
      NSMutableArray *gpu_ms = [NSMutableArray array];
      for (NSUInteger sample = 0; sample < 7; ++sample)
        [gpu_ms addObject:@(dispatch(queue, pipeline, inputs, output, p, tile, heads, scratch))];
      const uint32_t *want_words = reference.bytes, *got_words = output.contents;
      const float *want = reference.bytes, *got = output.contents;
      NSUInteger identical = 0;
      double sum = 0, delta = 0, max_absolute = 0;
      const NSUInteger words = reference.length / sizeof(float);
      for (NSUInteger word = 0; word < words; ++word) {
        identical += want_words[word] == got_words[word];
        if (!isfinite(got[word]) || !isfinite(want[word])) return 1;
        const double err = (double)got[word] - want[word];
        sum += (double)want[word] * want[word];
        delta += err * err;
        max_absolute = fmax(max_absolute, fabs(err));
      }
      if (i == 0 && identical != words) {
        fprintf(stderr, "Replay control reproduced %lu of %lu output words\n", identical, words);
        return 1;
      }
      [results addObject:@{@"function":arm[@"name"], @"gpu_ms":gpu_ms, @"exact_words":@(identical),
                           @"total_words":@(words), @"relative_l2":@(sum > 0 ? sqrt(delta / sum) : sqrt(delta)),
                           @"max_absolute":@(max_absolute), @"scratch":@(scratch)}];
    }
    NSDictionary *receipt = @{@"capture":capture, @"replays":results};
    NSData *json = [NSJSONSerialization dataWithJSONObject:receipt options:NSJSONWritingPrettyPrinted error:nil];
    fwrite(json.bytes, 1, json.length, stdout);
    puts("");
  }
}
