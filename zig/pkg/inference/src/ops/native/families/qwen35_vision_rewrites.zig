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

//! Plan rewrites of the Qwen 3.5 vision tower (LightOnOCR-3) onto the native
//! backend's BF16 matrix entries: its encoder-block projections run as
//! `tryBf16DenseProjection` and its unmasked attention as
//! `tryBf16UnmaskedAttention`. The checkpoint's tower is qualified at BF16
//! operand precision; other towers on the same F32 rows of
//! `vision_encoder_ops.zig` do not take these rules. Each rule declines, and
//! its node runs as recorded, wherever the entry declines the shape, the CPU
//! or the backend's activation policy.

const std = @import("std");
const ops = @import("../../ops.zig");
const plan = @import("../../../plan/compute.zig");
const native_compute = @import("../../native_compute.zig");

const Match = plan.Match;

/// Longest chain first: the up projection and its activation.
pub const rules = [_]plan.Rewrite{
    .{
        .name = "bf16-dense-projection-gelu-in-place",
        .pattern = &.{
            .{ .op = .linear },
            .{ .op = .gelu, .inputs = &.{.{ .from = 0 }} },
        },
        .apply = applyProjectionGelu,
    },
    .{
        .name = "bf16-dense-projection",
        .pattern = &.{.{ .op = .linear }},
        .apply = applyProjection,
    },
    .{
        .name = "bf16-unmasked-attention",
        .pattern = &.{.{ .op = .scaledDotProductAttention }},
        .apply = applyAttention,
    },
};

fn applyProjection(match: *const Match) anyerror!?ops.CT {
    const linear = try match.args(.linear, 0);
    const backend = match.backend();
    return native_compute.tryBf16DenseProjection(&backend, linear[1], linear[2], linear[3], linear[4], linear[5], linear[6]);
}

/// The MLP's up projection, then its tanh GELU over the projection's own
/// storage: the projection is the chain's intermediate, so the page holds
/// one `[rows, inner]` buffer instead of two.
fn applyProjectionGelu(match: *const Match) anyerror!?ops.CT {
    const linear = try match.args(.linear, 0);
    const backend = match.backend();
    const projected = (try native_compute.tryBf16DenseProjection(&backend, linear[1], linear[2], linear[3], linear[4], linear[5], linear[6])) orelse
        try backend.linear(linear[1], linear[2], linear[3], linear[4], linear[5], linear[6]);
    if (try backend.unaryConsume(.gelu, projected)) |activated| return activated;
    defer backend.free(projected);
    return try backend.gelu(projected);
}

/// Only the unmasked, unbiased call the tower makes.
fn applyAttention(match: *const Match) anyerror!?ops.CT {
    const sdpa = try match.args(.scaledDotProductAttention, 0);
    if (sdpa[4].len != 0 or sdpa[5] != null) return null;
    const backend = match.backend();
    return backend.observeBackendEntry(.encoder_attention, &native_compute.tryBf16UnmaskedAttention, .{ &backend, sdpa[1], sdpa[2], sdpa[3], sdpa[6], sdpa[7], sdpa[8], sdpa[9] });
}

test "native Qwen 3.5 vision rewrites list the projection and activation chain first" {
    try std.testing.expectEqual(@as(usize, 2), rules[0].pattern.len);
    for (rules[1..]) |rule| try std.testing.expectEqual(@as(usize, 1), rule.pattern.len);
}
