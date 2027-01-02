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

//! Many-row quantized projections on WMMA (`lib/tile` `quant_matmul`):
//! dense Q4_0/Q4_K/Q6_K entries, the grouped routed experts and the expert
//! grouping they read.

const quant_matmul = @import("antfly_tile").quant_matmul;

pub const entries = [_]quant_matmul.Matmul{
    .{ .name = "antfly_q4_0_quant_mm", .format = .q4_0 },
    .{ .name = "antfly_q4_k_quant_mm", .format = .q4_k },
    .{ .name = "antfly_q6_k_quant_mm", .format = .q6_k },
    .{ .name = "antfly_q4_0_grouped_mm", .format = .q4_0, .grouped = true },
    .{ .name = "antfly_q4_k_grouped_mm", .format = .q4_k, .grouped = true },
    .{ .name = "antfly_q6_k_grouped_mm", .format = .q6_k, .grouped = true },
};

pub const source_0 = quant_matmul.renderCudaFamily(&entries);

/// K-quant matrices as F16 planes for the vendor GEMM over prompt-sized
/// rows (standalone image `quant_plane_f16`).
pub const plane_entries = [_]quant_matmul.Plane{
    .{ .name = "antfly_q4_k_plane_f16", .format = .q4_k },
    .{ .name = "antfly_q6_k_plane_f16", .format = .q6_k },
};

pub const plane_source = quant_matmul.renderCudaPlaneSource(&plane_entries);

/// Routed experts over BF16 banks (standalone image `grouped_bf16_matmul`).
pub const grouped_bf16_entries = [_]quant_matmul.GroupedBf16{
    .{ .name = "antfly_bf16_grouped_mm" },
    .{ .name = "antfly_bf16_grouped_mm_staged", .staged = true },
    .{ .name = "antfly_bf16_grouped_gated_mm", .staged = true, .kind = .gated },
    .{ .name = "antfly_bf16_grouped_weighted_mm", .staged = true, .kind = .weighted },
    .{ .name = "antfly_bf16_route_sum", .kind = .route_sum },
    .{ .name = "antfly_bf16_grouped_mm_paired", .paired = true },
    .{ .name = "antfly_bf16_grouped_gated_mm_paired", .paired = true, .kind = .gated },
    .{ .name = "antfly_bf16_grouped_mm_paired_bf16_input", .paired = true, .bf16_input = true },
};

pub const grouped_bf16_source = quant_matmul.renderCudaGroupedBf16Source(&grouped_bf16_entries);
