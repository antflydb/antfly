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

//! Per-backend rewrite rules (`compute.Rewrite`): where a backend's fused
//! path goes instead of a backend check in architecture code. The model
//! writes plain operators; the rules a backend registers here replace a
//! matching chain with its fused entry when the plan flushes a segment.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const compute = @import("compute.zig");

const Rewrite = compute.Rewrite;
const Match = compute.Match;

/// The rewrites a plan over `backend` applies.
pub fn forBackend(backend: *const ops.ComputeBackend) []const Rewrite {
    if (backend.vtable.rmsNormHeadsRope != null) return &head_norm_rope_rules;
    return &.{};
}

/// The rules for an architecture converted to plans, which sees none of the
/// backend's regions: `forBackend`'s, plus multi-row linears through the
/// backend's resident weight slots (on Metal an F16 MPS mirror per weight),
/// the fast path its eager encoder takes through the slot region.
pub fn forConverted(backend: *const ops.ComputeBackend) []const Rewrite {
    const decoder = backend.vtable.regions.decoder;
    const slots = decoder.ensureLinearSlot != null and decoder.applyLinear != null;
    const heads = backend.vtable.rmsNormHeadsRope != null;
    if (slots and heads) return &(head_norm_rope_rules ++ resident_linear_rules);
    if (slots) return &resident_linear_rules;
    return forBackend(backend);
}

/// Rows below this stay on the backend's own linear (a matrix-vector shape
/// gains nothing from a mirror).
const resident_linear_min_rows = 16;

const resident_linear_rules = [_]Rewrite{.{
    .name = "resident-linear",
    .pattern = &.{.{ .op = .linear }},
    .apply = applyResidentLinear,
}};

fn applyResidentLinear(match: *const Match) anyerror!?ops.CT {
    const args = try match.args(.linear, 0);
    const rows: usize, const in_dim: usize, const out_dim: usize = .{ args[4], args[5], args[6] };
    if (rows < resident_linear_min_rows) return null;
    const backend = match.backend();
    const slot = (try backend.decoderRuntimeEnsureLinearSlot(&.{ .weight = args[2], .bias = args[3], .in_dim = in_dim, .out_dim = out_dim, .prefer_dense_mirror = true })) orelse return null;
    return backend.decoderRuntimeApplyLinear(&.{ .slot = slot, .input = args[1], .in_dim = in_dim, .out_dim = out_dim });
}

/// A head-wise RMS norm followed by RoPE, as the query and key norms of
/// Qwen3 and Gemma write it: split one token row into heads, normalize each,
/// join them, rotate. A backend with `rmsNormHeadsRope` runs the four as one
/// kernel; it declines whenever its own policy keeps the ordered kernels.
const head_norm_rope_rules = [_]Rewrite{.{
    .name = "head-norm-rope",
    .pattern = &.{
        .{ .op = .reshape2d },
        .{ .op = .rmsNorm, .inputs = &.{.{ .from = 0 }} },
        .{ .op = .cloneTensorShape, .inputs = &.{.{ .from = 1 }} },
        .{ .op = .rope, .inputs = &.{.{ .from = 2 }} },
    },
    .apply = applyHeadNormRope,
}};

fn applyHeadNormRope(match: *const Match) anyerror!?ops.CT {
    const split = try match.args(.reshape2d, 0);
    const norm = try match.args(.rmsNorm, 1);
    const join = try match.args(.cloneTensorShape, 2);
    const rope = try match.args(.rope, 3);
    const heads: usize, const head_dim: usize = .{ split[2], split[3] };
    const shape: []const i32 = join[2];
    // One token row only: a longer sequence keeps its ordered norm.
    if (shape.len != 2 or shape[0] != 1 or shape[1] <= 0) return null;
    const total_dim: usize = @intCast(shape[1]);
    const seq_len: usize = rope[2];
    if (head_dim == 0 or heads * head_dim != total_dim or norm[3] != head_dim or rope[3] != head_dim or seq_len != 1) return null;
    const backend = match.backend();
    return backend.rmsNormHeadsRope(split[1], norm[2], 1, total_dim, head_dim, rope[4], norm[4], rope[5], rope[6], rope[7], seq_len, rope[8], 1.0);
}
