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

// Shared source transforms for the offline tiled-attention precision controls.
#pragma once

static NSString *replace_once(NSString *source, NSString *original, NSString *replacement) {
  NSRange match = [source rangeOfString:original];
  if (match.location == NSNotFound) {
    fprintf(stderr, "Could not locate replay transform: %s\n", original.UTF8String);
    exit(1);
  }
  return [source stringByReplacingCharactersInRange:match withString:replacement];
}

static NSString *residual_variant(NSString *kernel, NSString *name, BOOL query, BOOL probability) {
  NSString *variant = replace_once(kernel, @"paged_attention_f16kv_hd256_q8_k64", name);
  if (query) {
    variant = replace_once(variant, @"threadgroup half *sq = (threadgroup half *)shmem;",
        @"threadgroup half *sq = (threadgroup half *)shmem;"
         "threadgroup half *sq_low = (threadgroup half *)(shmem + 9824u);");
    variant = replace_once(variant,
        @"sq[i] = qi < p.q_len ? half(q[qi * q_stride + h * 256u + d] * scale) : half(0.0f);",
        @"float query = qi < p.q_len ? q[qi * q_stride + h * 256u + d] * scale : 0.0f;"
         "sq[i] = half(query); sq_low[i] = half(query - float(sq[i]));");
    variant = replace_once(variant, @"simdgroup_multiply_accumulate(ms, mq, mk, ms);",
        @"simdgroup_multiply_accumulate(ms, mq, mk, ms);"
         "simdgroup_half8x8 mq_low; simdgroup_load(mq_low, sq_low + d, 256u);"
         "simdgroup_multiply_accumulate(ms, mq_low, mk, ms);");
  }
  if (probability) {
    NSString *extra = query ? @"13920u" : @"9824u";
    variant = replace_once(variant, @"threadgroup half *sp = (threadgroup half *)(fb + 2048u);",
        [NSString stringWithFormat:@"%@ threadgroup half *sp_low = (threadgroup half *)(shmem + %@);",
            @"threadgroup half *sp = (threadgroup half *)(fb + 2048u);", extra]);
    variant = replace_once(variant, @"sp[j * 64u + kk] = half(e);",
        @"sp[j * 64u + kk] = half(e); sp_low[j * 64u + kk] = half(e - float(sp[j * 64u + kk]));");
    variant = replace_once(variant, @"simdgroup_load(mp, sp + kk8 * 8u, 64u);",
        @"simdgroup_load(mp, sp + kk8 * 8u, 64u);"
         "simdgroup_half8x8 mp_low; simdgroup_load(mp_low, sp_low + kk8 * 8u, 64u);");
    variant = replace_once(variant, @"simdgroup_multiply_accumulate(mo[dt], mp, mv, mo[dt]);",
        @"simdgroup_multiply_accumulate(mo[dt], mp, mv, mo[dt]);"
         "simdgroup_multiply_accumulate(mo[dt], mp_low, mv, mo[dt]);");
  }
  return variant;
}

static NSRange k64_kernel_range(NSString *source) {
  const NSRange start = [source rangeOfString:@"kernel void paged_attention_f16kv_hd256_q8_k64("];
  if (start.location == NSNotFound) return start;
  const NSRange rest = NSMakeRange(NSMaxRange(start), source.length - NSMaxRange(start));
  const NSRange end = [source rangeOfString:@"\n}\n" options:0 range:rest];
  if (end.location == NSNotFound) return end;
  return NSMakeRange(start.location, NSMaxRange(end) - start.location);
}
