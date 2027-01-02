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

//! Single-row quantized projection entries rendered from the shared
//! description (lib/tile/src/row_gemv.zig).

const program = @import("../../native_program.zig");
const row_gemv = @import("antfly_tile").row_gemv;

pub const entries = [_]row_gemv.RowGemv{
    .{ .name = "antfly_q4_k_row_gemv_rows2", .format = .q4_k },
    .{ .name = "antfly_q6_k_row_gemv_rows2", .format = .q6_k },
    .{ .name = "antfly_q4_0_row_gemv_rows2", .format = .q4_0 },
    .{ .name = "antfly_q4_0_row_gemv_rows4", .format = .q4_0, .rows = 4 },
    .{ .name = "antfly_q4_k_pair_row_gemv_rows2", .format = .q4_k, .pair = true },
    .{ .name = "antfly_q4_k_routed_row_gemv_rows2", .format = .q4_k, .routed = true },
    .{ .name = "antfly_q6_k_routed_row_gemv_rows2", .format = .q6_k, .routed = true },
    .{ .name = "antfly_q4_k_routed_shared_row_gemv_rows2", .format = .q4_k, .routed = true, .shared_input = true },
    .{ .name = "antfly_q6_k_routed_shared_row_gemv_rows2", .format = .q6_k, .routed = true, .shared_input = true },
    .{ .name = "antfly_q4_0_routed_row_gemv_rows2", .format = .q4_0, .routed = true },
    .{ .name = "antfly_q4_0_routed_shared_row_gemv_rows2", .format = .q4_0, .routed = true, .shared_input = true },
};

pub const source_0 = program.metal(row_gemv.renderFamily(&entries, .metal));
