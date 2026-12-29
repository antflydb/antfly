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

//! The CUDA device helpers for one Q4_0 x q8_1 half block: 16 Q4_0 values
//! against 16 int8 values as four `__dp4a` products, in three forms that
//! differ only in how the nibbles are unpacked (`centered_words` subtracts 8
//! per byte, `ggml_words` keeps them unsigned and applies the -8 sum
//! correction, `centered_pairs` reads the low/high pair helper). The sum
//! order is the same in all three.

pub const Form = enum { centered_words, ggml_words, centered_pairs };
pub fn source(comptime profile: Form) []const u8 {
    const ggml = profile == .ggml_words;
    const pairs = profile == .centered_pairs;
    const program = @import("source_template.zig");
    const loads = if (pairs)
        \\    unsigned short q4_d_h = (unsigned short)bp[0] | ((unsigned short)bp[1] << 8);
        \\    float q4_d = antfly_half_to_float(q4_d_h);
        \\    unsigned int base0 = iqs * 4u;
        \\    unsigned int base1 = base0 + 4u;
        \\    antfly_q4_0_centered_i8x4_pair packed0 = antfly_pack_q4_0_low_high_centered_i8x4(bp, base0);
        \\    antfly_q4_0_centered_i8x4_pair packed1 = antfly_pack_q4_0_low_high_centered_i8x4(bp, base1);
    else
        program.render(
            \\    const float q4_d = antfly_half_bits_to_float(((const unsigned short *)q4_bp)[0]);
            \\    const unsigned int base0 = iqs * 4u;
            \\    const unsigned int word0 = antfly_q4_0_word_u16(q4_bp + 2u + base0);
            \\    const unsigned int word1 = antfly_q4_0_word_u16(q4_bp + 2u + base0 + 4u);
            \\    const unsigned int low0 = {{low0}};
            \\    const unsigned int high0 = {{high0}};
            \\    const unsigned int low1 = {{low1}};
            \\    const unsigned int high1 = {{high1}};
        , .{
            .low0 = if (ggml) "word0 & 0x0f0f0f0fu" else "__vadd4(word0 & 0x0f0f0f0fu, 0xf8f8f8f8u)",
            .high0 = if (ggml) "(word0 >> 4) & 0x0f0f0f0fu" else "__vadd4((word0 >> 4) & 0x0f0f0f0fu, 0xf8f8f8f8u)",
            .low1 = if (ggml) "word1 & 0x0f0f0f0fu" else "__vadd4(word1 & 0x0f0f0f0fu, 0xf8f8f8f8u)",
            .high1 = if (ggml) "(word1 >> 4) & 0x0f0f0f0fu" else "__vadd4((word1 >> 4) & 0x0f0f0f0fu, 0xf8f8f8f8u)",
        });
    return (if (ggml) "// One of two 16-value contributions for a Q4_0/Q8_1 block. Keeping Q4\n" ++
        "// nibbles unsigned removes four packed-byte centering instructions; each\n" ++
        "// contribution applies half of the block-wide -8*sum correction.\n" else "") ++ program.render(
        \\{{qualifier}}__device__ __forceinline__ float {{name}}(
        \\    const unsigned char* {{pointer}},
        \\    float q8_d,{{sum_parameter}}
        \\    unsigned int iqs,
        \\    int q8_low0,
        \\    int q8_high0,
        \\    int q8_low1,
        \\    int q8_high1
        \\) {
        \\{{loads}}
        \\    int sumi = __dp4a({{low0}}, q8_low0, 0);
        \\    sumi = __dp4a({{high0}}, q8_high0, sumi);
        \\    sumi = __dp4a({{low1}}, q8_low1, sumi);
        \\    sumi = __dp4a({{high1}}, q8_high1, sumi);
        \\    return {{result}};
        \\}
    , .{
        .qualifier = if (pairs) "" else "static ",
        .name = if (pairs) "antfly_q4_0_q8_1_partial_mmvq2" else if (ggml) "antfly_q4_0_ggml_q8_1_dot16" else "antfly_q4_0_q8_dot16",
        .pointer = if (pairs) "bp" else "q4_bp",
        .sum_parameter = if (ggml) "\n    float q8_sum," else "",
        .loads = loads,
        .low0 = if (pairs) "packed0.low" else "(int)low0",
        .high0 = if (pairs) "packed0.high" else "(int)high0",
        .low1 = if (pairs) "packed1.low" else "(int)low1",
        .high1 = if (pairs) "packed1.high" else "(int)high1",
        .result = if (ggml) "q4_d * (q8_d * (float)sumi - 4.0f * q8_sum)" else "q4_d * q8_d * (float)sumi",
    });
}
/// The region body of the packed-pair helper in inference_cuda_kernels.cu.
pub const packed_pair_helper = source(.centered_pairs) ++ "\n";
