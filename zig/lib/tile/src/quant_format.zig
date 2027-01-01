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

//! GGUF-style packed quant formats and their block geometry (values and
//! bytes per block), shared by the recipes, renderers and runtime.

pub const Format = enum(u16) {
    unknown = 0,
    q4_0,
    q4_1,
    q5_0,
    q5_1,
    q8_0,
    q8_1,
    q2_k,
    q3_k,
    q4_k,
    q5_k,
    q6_k,
    q8_k,
    iq1_s,
    iq1_m,
    iq2_xxs,
    iq2_xs,
    iq2_s,
    iq3_xxs,
    iq3_s,
    iq4_nl,
    iq4_xs,
    tq1_0,
    tq2_0,
    i2_s,
    i8_s,
    tl1,
    tl2,
    mxfp4,
    nvfp4,
    q1_0,
    f32 = 254,

    pub fn valuesPerBlock(self: Format) ?usize {
        return switch (self) {
            .unknown => null,
            .f32 => 1,
            .tl1, .tl2 => 1,
            .q4_0, .q4_1, .q5_0, .q5_1, .q8_0, .q8_1, .iq4_nl, .mxfp4 => 32,
            .q1_0, .i2_s => 128,
            .i8_s => 1,
            .q2_k,
            .q3_k,
            .q4_k,
            .q5_k,
            .q6_k,
            .q8_k,
            .iq1_s,
            .iq1_m,
            .iq2_xxs,
            .iq2_xs,
            .iq2_s,
            .iq3_xxs,
            .iq3_s,
            .iq4_xs,
            .tq1_0,
            .tq2_0,
            => 256,
            .nvfp4 => 64,
        };
    }

    pub fn bytesPerBlock(self: Format) ?usize {
        return switch (self) {
            .unknown => null,
            .f32 => 4,
            .q1_0 => 18,
            .i2_s => 32,
            .i8_s => 1,
            .q2_k => 84,
            .q3_k => 110,
            .q4_0 => 18,
            .q4_1 => 20,
            .q4_k => 144,
            .q5_0 => 22,
            .q5_1 => 24,
            .q5_k => 176,
            .q6_k => 210,
            .q8_0 => 34,
            .q8_1 => 36,
            .q8_k => 292,
            .iq4_nl => 18,
            .iq4_xs => 136,
            .mxfp4 => 17,
            .tl1,
            .tl2,
            => 1,
            .iq1_s => 50,
            .iq1_m => 56,
            .iq2_xxs => 66,
            .iq2_s => 82,
            .iq3_xxs => 98,
            .iq3_s => 110,
            .tq1_0 => 54,
            .tq2_0 => 66,
            .iq2_xs => 74,
            .nvfp4 => 36,
        };
    }
};
