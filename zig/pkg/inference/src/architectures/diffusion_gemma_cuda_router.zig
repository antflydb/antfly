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

/// Gather the selected experts in index order, then apply the same 32-lane
/// bitonic ordering as CUDA topk. Equal scores retain its lane-dependent order.
pub fn ordered(scores: *const [128]f32, cutoff: f32) [8]u32 {
    const padding: u32 = 128;
    var lanes: [32]u32 = @splat(padding);
    var count: usize = 0;
    for (scores, 0..) |score, expert| {
        if (score > cutoff) {
            lanes[count] = @intCast(expert);
            count += 1;
        }
    }
    for (scores, 0..) |score, expert| {
        if (count == 8) break;
        if (score == cutoff) {
            lanes[count] = @intCast(expert);
            count += 1;
        }
    }
    std.debug.assert(count == 8);
    var span: usize = 2;
    while (span <= lanes.len) : (span *= 2) {
        var stride = span / 2;
        while (stride > 0) : (stride /= 2) {
            for (0..lanes.len / 2) |thread| {
                const left = 2 * thread - (thread & (stride - 1));
                const right = left + stride;
                const a = lanes[left];
                const b = lanes[right];
                const descending = span == lanes.len or (thread & (span / 2)) == 0;
                const left_first = b == padding or (a != padding and scores[a] > scores[b]);
                if (left_first != descending) std.mem.swap(u32, &lanes[left], &lanes[right]);
            }
        }
    }
    return lanes[0..8].*;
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
