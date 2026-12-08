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
          threadsPerThreadgroup:MTLSizeMake(tile_rows <= 2 ? 256 : 128, 1, 1)];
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

// Coalesce adjacent V dimensions while preserving each element's FP32 operands
// and chronological key order.
static NSString *vector_value_variant(NSString *name, NSUInteger dimensions) {
  NSString *source = @(ANTFLY_MSL_PAGED_GQA2_ORDERED("replay_vector_value",
      ANTFLY_MSL_PAGED_GQA2_SHUFFLE, ANTFLY_MSL_PAGED_GQA2_VALUE4));
  NSRange tail = [source rangeOfString:@"    const device half *v ="];
  if (tail.location == NSNotFound) abort();
  NSString *head = [[source substringToIndex:tail.location]
      stringByReplacingOccurrencesOfString:@"replay_vector_value" withString:name];
  return [head stringByAppendingString:[NSString stringWithFormat:
      @"    if (tid >= width / %luu) return;\n"
       "    const uint dim = tid * %luu;\n"
       "    const device half *v = reinterpret_cast<const device half *>(value_bytes) + kv_head + dim;\n"
       "    float%lu a = 0.0f, b = 0.0f;\n"
       "    for (uint key = begin - aligned; key < span; ++key) {\n"
       "        const float%lu value = float%lu(*reinterpret_cast<const device packed_half%lu *>(v + physical[key] * p.v_row_stride));\n"
       "        const float wa = weights_a[key], wb = weights_b[key];\n"
       "        a += wa * select(value, float%lu(0.0f), wa == 0.0f);\n"
       "        b += wb * select(value, float%lu(0.0f), wb == 0.0f);\n"
       "    }\n"
       "    for (uint component = 0; component < %luu; ++component) {\n"
       "        output[q_base + dim + component] = a[component];\n"
       "        output[q_base + width + dim + component] = b[component];\n"
       "    }\n"
       "}\n", dimensions, dimensions, dimensions, dimensions, dimensions,
       dimensions, dimensions, dimensions, dimensions]];
}

int main(int argc, const char **argv) {
  @autoreleasepool {
    const BOOL adjacent_only = argc == 4 && strcmp(argv[3], "--adjacent-only") == 0;
    if (argc < 2 || (argc > 3 && !adjacent_only)) return 1;
    if (strcmp(argv[1], "--dump-ordered-source") == 0) {
      fputs(ANTFLY_METAL_PAGED_GQA2_ORDERED_SOURCE, stdout);
      return 0;
    }
    if (strcmp(argv[1], "--dump-ordered-value4-shuffle-source") == 0) {
      fputs(ANTFLY_MSL_PAGED_GQA2_ORDERED("paged_attention_f16_gqa2_fp32_ordered",
          ANTFLY_MSL_PAGED_GQA2_SHUFFLE, ANTFLY_MSL_PAGED_GQA2_VALUE4), stdout);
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
    NSString *value2 = @"replay_gqa2_value_dim2";
    NSString *value4 = @"replay_gqa2_value_dim4";
    if (!adjacent_only) {
      const NSRange range = k64_kernel_range(source);
      if (range.location == NSNotFound) return 1;
      NSString *kernel = [source substringWithRange:range];
      source = [source stringByAppendingFormat:@"\n%@\n%@\n%@",
          residual_variant(kernel, @"replay_k64_query_residual", YES, NO),
          residual_variant(kernel, @"replay_k64_probability_residual", NO, YES),
          residual_variant(kernel, @"replay_k64_query_probability_residual", YES, YES)];
      if (![source containsString:@"kernel void paged_attention_f16_gqa2_fp32_ordered("])
        source = [source stringByAppendingFormat:@"\n%s", ANTFLY_METAL_PAGED_GQA2_ORDERED_SOURCE];
      source = [source stringByAppendingFormat:@"\n%s\n%s\n%s",
          ANTFLY_MSL_PAGED_GQA2_ORDERED("replay_gqa2_shuffle", ANTFLY_MSL_PAGED_GQA2_SHUFFLE, ANTFLY_MSL_PAGED_GQA2_VALUE1),
          ANTFLY_MSL_PAGED_GQA2_ORDERED("replay_gqa2_value4", ANTFLY_MSL_PAGED_GQA2_TREE, ANTFLY_MSL_PAGED_GQA2_VALUE4),
          ANTFLY_MSL_PAGED_GQA2_ORDERED("replay_gqa2_shuffle_value4", ANTFLY_MSL_PAGED_GQA2_SHUFFLE, ANTFLY_MSL_PAGED_GQA2_VALUE4)];
      source = [source stringByAppendingFormat:@"\n%@\n%@",
          vector_value_variant(value2, 2), vector_value_variant(value4, 4)];
    }
    if (argc >= 3) {
      NSString *experiment = [NSString stringWithContentsOfFile:@(argv[2]) encoding:NSUTF8StringEncoding error:nil];
      if (!experiment.length) return 1;
      source = [source stringByAppendingFormat:@"\n%@", experiment];
    }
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
    BOOL grouped_control = [capture[@"function"] hasPrefix:@"paged_attention_f16_gqa2_fp32_ordered"];
    NSDictionary *control = @{@"name":capture[@"function"], @"tile":flash_control ? @8 : @1,
                              @"heads":grouped_control ? @2 : @1, @"scratch":capture[@"scratch"]};
    const NSUInteger compact_keys = MIN(p->kv_tokens, 1024 + 255);
    const NSUInteger ordered_scratch = ((compact_keys * 3 + 512) * sizeof(float) + 15) & ~15UL;
    NSArray *arms = adjacent_only ? @[control] : @[control,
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
        @{@"name":@"replay_gqa2_shuffle_value4", @"tile":@1, @"heads":@2, @"scratch":@(ordered_scratch)},
        @{@"name":value2, @"tile":@1, @"heads":@2, @"scratch":@(ordered_scratch)},
        @{@"name":value4, @"tile":@1, @"heads":@2, @"scratch":@(ordered_scratch)}, control];
    if (argc >= 3) {
      const NSUInteger span = MIN(p->kv_tokens, (NSUInteger)p->sliding_window + 256);
      const NSUInteger scratch = (span * 5 * sizeof(float) + 256 * 4 * sizeof(float) + 15) & ~15UL;
      NSDictionary *arm = @{@"name":@"replay_paged_f16_adjacent_rows", @"tile":@2,
                            @"heads":@2, @"scratch":@(scratch)};
      arms = [arms arrayByAddingObjectsFromArray:@[arm, control]];
    }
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
      if ((i == 0 || i == arms.count - 1) && identical != words) {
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
