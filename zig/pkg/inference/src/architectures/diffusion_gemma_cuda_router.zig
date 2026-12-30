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

//! CUDA reference arithmetic for the 128-expert, top-eight DiffusionGemma router.
const std = @import("std");

/// The CUDA result only depends on the eighth-largest finite score and the
/// original expert order. Maintain that threshold without permuting 128 IDs.
pub fn eighthScore(scores: *const [128]f32) f32 {
    var best: [8]f32 = @splat(-std.math.inf(f32));
    for (scores) |score| {
        if (score <= best[0]) continue;
        var parent: usize = 0;
        while (2 * parent + 1 < best.len) {
            var child = 2 * parent + 1;
            if (child + 1 < best.len and best[child + 1] < best[child]) child += 1;
            if (score <= best[child]) break;
            best[parent] = best[child];
            parent = child;
        }
        best[parent] = score;
    }
    return best[0];
}

/// Gather the selected experts in index order, then apply the same 32-lane
/// bitonic ordering as CUDA topk. Equal scores retain its lane-dependent order.
pub fn ordered(scores: *const [128]f32, cutoff: f32) [8]u32 {
    var selected: [8]u32 = undefined;
    var count: usize = 0;
    for (scores, 0..) |score, expert| {
        if (score > cutoff) {
            selected[count] = @intCast(expert);
            count += 1;
        }
    }
    for (scores, 0..) |score, expert| {
        if (count == 8) break;
        if (score == cutoff) {
            selected[count] = @intCast(expert);
            count += 1;
        }
    }
    std.debug.assert(count == 8);
    return orderSelected(scores, selected);
}

// Only eight of the CUDA network's 32 lanes contain experts. Moves past
// padding are data-independent. Resolve those moves at compile time and keep
// every real comparison, including the direction of equal-score swaps.
fn orderSelected(scores: *const [128]f32, selected: [8]u32) [8]u32 {
    @setEvalBranchQuota(20000);
    var experts = selected;
    comptime var slots: [32]?usize = @splat(null);
    inline for (0..8) |i| slots[i] = i;
    comptime var span: usize = 2;
    inline while (span <= 32) : (span *= 2) {
        comptime var stride = span / 2;
        inline while (stride > 0) : (stride /= 2) {
            inline for (0..16) |thread| {
                const left = 2 * thread - (thread & (stride - 1));
                const right = left + stride;
                const descending = span == 32 or (thread & (span / 2)) == 0;
                if (slots[left] != null and slots[right] != null) {
                    const a = slots[left].?;
                    const b = slots[right].?;
                    if ((scores[experts[a]] > scores[experts[b]]) != descending)
                        std.mem.swap(u32, &experts[a], &experts[b]);
                } else if ((slots[right] == null) != descending) {
                    comptime std.mem.swap(?usize, &slots[left], &slots[right]);
                }
            }
        }
    }
    var result: [8]u32 = undefined;
    inline for (0..8) |i| result[i] = experts[slots[i].?];
    return result;
}

pub fn total(scores: *const [128]f32, experts: [8]u32) f32 {
    @setFloatMode(.strict);
    var sums: [8]f32 = undefined;
    for (experts, 0..) |id, lane| sums[lane] = scores[id];
    inline for (.{ 4, 2, 1 }) |stride| {
        for (0..stride) |lane| sums[lane] += sums[lane + stride];
    }
    return sums[0];
}

test "CUDA reference router preserves tied rank and strided FP32 sum" {
    try built_architectures.skipUnless(.diffusion_gemma);
    // Pinned CUDA encoder layer zero, token five. The two smallest selected
    // probabilities tie. A left-to-right sum differs by one F32 ULP.
    const ids = [8]u32{ 100, 32, 76, 20, 107, 31, 124, 74 };
    const bits = [8]u32{ 1032250738, 1027957354, 1026437360, 1026260374, 1023336904, 1021842074, 1019642006, 1019642006 };
    var scores: [128]f32 = @splat(0);
    for (ids, bits) |id, value| scores[id] = @bitCast(value);
    const chosen = ordered(&scores, scores[74]);
    try std.testing.expectEqual(ids, chosen);
    try std.testing.expectEqual(@as(u32, 1050467028), @as(u32, @bitCast(total(&scores, chosen))));
}

test "compact CUDA router preserves the padded network for every three-score tie pattern" {
    try built_architectures.skipUnless(.diffusion_gemma);
    const selected = [8]u32{ 123, 9, 64, 37, 77, 0, 13, 119 };
    for (0..6561) |pattern| {
        var digits = pattern;
        var scores: [128]f32 = @splat(0);
        var lanes: [32]u32 = @splat(128);
        for (selected, 0..) |expert, i| {
            scores[expert] = @floatFromInt(digits % 3);
            digits /= 3;
            lanes[i] = expert;
        }
        var span: usize = 2;
        while (span <= 32) : (span *= 2) {
            var stride = span / 2;
            while (stride != 0) : (stride /= 2) {
                for (0..16) |thread| {
                    const left = 2 * thread - (thread & (stride - 1));
                    const right = left + stride;
                    const a = lanes[left];
                    const b = lanes[right];
                    const left_first = b == 128 or (a != 128 and scores[a] > scores[b]);
                    if (left_first != (span == 32 or (thread & (span / 2)) == 0))
                        std.mem.swap(u32, &lanes[left], &lanes[right]);
                }
            }
        }
        try std.testing.expectEqual(lanes[0..8].*, orderSelected(&scores, selected));
    }
}

const built_architectures = @import("built.zig");
