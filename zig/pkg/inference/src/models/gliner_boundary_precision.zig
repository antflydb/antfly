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

const model = @import("gliner_boundary.zig");

pub const policy_version: u32 = 1;
pub const Precision = enum { fp32, fp16_encoder, q8_0, q4_k, q4_0 };
pub fn validatePrecision(backbone: model.Backbone, precision: Precision) !void {
    // ModernBERT checkpoints are FP32 training sources only.
    if ((backbone == .modern_bert and precision != .fp32) or
        (backbone == .small and precision == .q4_k) or (backbone != .small and precision == .q4_0))
        return error.UnsupportedGlinerBoundaryPrecision;
}
