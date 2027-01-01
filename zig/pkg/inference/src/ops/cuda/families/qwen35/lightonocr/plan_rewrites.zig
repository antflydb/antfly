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

//! Plan rewrites of the vision tower's encoder-block chains onto CUDA's
//! fused vision entries (the F32 rows of `vision_encoder_ops.zig` write the plain
//! operators). Each rule declines, and its nodes run as recorded, wherever
//! the fused entry declines the shape, the weights or the device.

const std = @import("std");
const ops = @import("../../../../ops.zig");
const plan = @import("../../../../../plan/compute.zig");
const family = @import("compute.zig");
const CudaCompute = @import("../../../cuda_compute.zig").CudaCompute;

const Match = plan.Match;

/// Longest chains first: the MLP chain begins with a layer norm and a
/// linear, as the Q/K/V chain does.
pub const rules = [_]plan.Rewrite{
    .{
        .name = "layer-norm-gelu-mlp-residual",
        .pattern = &.{
            .{ .op = .layerNorm },
            .{ .op = .linear, .inputs = &.{.{ .from = 0 }} },
            .{ .op = .gelu, .inputs = &.{.{ .from = 1 }} },
            .{ .op = .linear, .inputs = &.{.{ .from = 2 }} },
            .{ .op = .add, .inputs = &.{.{ .from = 3, .operand = 1 }} },
        },
        .apply = applyMlp,
    },
    .{
        .name = "layer-norm-linear-qkv",
        .pattern = &.{
            .{ .op = .layerNorm },
            .{ .op = .linear, .inputs = &.{.{ .from = 0 }} },
        },
        .apply = applyNormQkv,
    },
    .{
        .name = "attention-linear-bias-residual",
        .pattern = &.{
            .{ .op = .unmaskedAttentionTensorCore },
            .{ .op = .linear, .inputs = &.{.{ .from = 0 }} },
            .{ .op = .add, .inputs = &.{.{ .from = 1, .operand = 1 }} },
        },
        .apply = applyAttentionOutputResidual,
    },
    .{
        .name = "linear-bias-residual",
        .pattern = &.{
            .{ .op = .linear },
            .{ .op = .add, .inputs = &.{.{ .from = 0, .operand = 1 }} },
        },
        .apply = applyOutputResidual,
    },
};

/// `residual + down(gelu(up(layerNorm(residual))))`: `lightOnVisionMlp`.
fn applyMlp(match: *const Match) anyerror!?ops.CT {
    const norm = try match.args(.layerNorm, 0);
    const up = try match.args(.linear, 1);
    const down = try match.args(.linear, 3);
    const sum = try match.args(.add, 4);
    // The residual is the norm's own input.
    if (sum[1] != norm[1]) return null;
    const dim: usize, const hidden: usize = .{ up[5], up[6] };
    if (norm[4] != dim or down[5] != hidden or down[6] != dim or down[4] != up[4]) return null;
    const backend = match.backend();
    return family.lightOnVisionMlp(&backend, norm[1], .{ norm[2], norm[3], up[2], up[3], down[2], down[3] }, up[4], dim, hidden, norm[5]);
}

/// `linear(layerNorm(x))` with a three-plane output: `lightOnVisionNormQkv`.
fn applyNormQkv(match: *const Match) anyerror!?ops.CT {
    const norm = try match.args(.layerNorm, 0);
    const linear = try match.args(.linear, 1);
    const dim: usize = linear[5];
    if (norm[4] != dim or linear[6] != 3 * dim) return null;
    const backend = match.backend();
    return family.lightOnVisionNormQkv(&backend, norm[1], .{ norm[2], norm[3], linear[2], linear[3] }, linear[4], dim, norm[5]);
}

/// `residual + linear(attention(q, k, v))` with a square projection:
/// `visionAttentionOutputResidual` (the attention rows go to the
/// projection as BF16 without an F32 copy).
fn applyAttentionOutputResidual(match: *const Match) anyerror!?ops.CT {
    const attention = try match.args(.unmaskedAttentionTensorCore, 0);
    const linear = try match.args(.linear, 1);
    const sum = try match.args(.add, 2);
    const hidden: usize = linear[6];
    if (linear[5] != hidden) return null;
    const backend = match.backend();
    return CudaCompute.visionAttentionOutputResidual(&backend, attention[1], attention[2], attention[3], attention[4], attention[5], attention[6], attention[7], linear[2], linear[3], sum[1], linear[4], hidden);
}

/// `residual + linear(x)` with a square projection:
/// `lightOnVisionOutputResidual`.
fn applyOutputResidual(match: *const Match) anyerror!?ops.CT {
    const linear = try match.args(.linear, 0);
    const sum = try match.args(.add, 1);
    const hidden: usize = linear[6];
    if (linear[5] != hidden) return null;
    const backend = match.backend();
    return CudaCompute.lightOnVisionOutputResidual(&backend, linear[1], linear[2], linear[3], sum[1], linear[4], hidden);
}

test "vision rewrites list the MLP chain before the shorter chains it starts with" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqualStrings("layer-norm-gelu-mlp-residual", rules[0].name);
    try std.testing.expectEqual(@as(usize, 5), rules[0].pattern.len);
}

const built_architectures = @import("../../../../../architectures/built.zig");
