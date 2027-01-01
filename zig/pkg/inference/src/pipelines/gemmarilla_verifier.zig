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

//! Neural support logits for the two passage winners. Keep the candidate
//! ordering fixed, including when one or both passages have no valid span.
const std = @import("std");
const candidates = @import("gemmarilla_candidates.zig");
const neural = @import("gemmarilla_reranker.zig");
const A = std.mem.Allocator;

pub const filename = "verification.safetensors";
pub const extra = 24;
pub const Inputs = struct {
    values: []const f32,
    winners: [2]?candidates.Proposal,
};

/// Inputs are identical for fitting and serving. The first three blocks
/// are final normalized start, end and mean states from the span head.
/// Keep scalar features on a comparable scale to the whole state vector.
pub fn prepare(a: A, hidden: usize, states: []const f32, pool: candidates.Pool) !Inputs {
    const winners = [2]?candidates.Proposal{ pool.winner(0), pool.winner(1) };
    const count: usize = @as(usize, @intFromBool(winners[0] != null)) + @as(usize, @intFromBool(winners[1] != null));
    const width = hidden * 3 + extra;
    const values = try a.alloc(f32, count * width);
    errdefer a.free(values);
    var cursor: usize = 0;
    for (winners, 0..) |winner, index| {
        const p = winner orelse continue;
        const row = values[cursor..][0..width];
        cursor += width;
        const body = row[0 .. hidden * 3];
        try neural.poolInputs(body, hidden, states, .{ .top_k = 1, .docs = .{ &.{p}, &.{} } });
        for (body) |*x| x.* *= 0.05;
        const z = p.rerank_score orelse return error.InvalidSpanReranker;
        var mass: f64 = 0;
        var gap: f64 = 12;
        for (pool.docs[index]) |other| {
            const diff = z - (other.rerank_score orelse return error.InvalidSpanReranker);
            mass += @exp(-diff);
            if (p.rank != other.rank) gap = @min(gap, diff);
        }
        // Avoid penalizing a witness just because the other passage also
        // has strong evidence. Conflicts require two independent decisions.
        const tail = row[body.len..];
        const scales = [18]f64{ 0.1, 2, 1, 1, 1, 1, 1, 1, 1, 0.1, 0.1, 0.3, 0.5, 1, 1, 1, 1, 1 };
        for (p.features, scales, 0..) |x, s, i| tail[i] = @floatCast(std.math.clamp(x * s, -4, 4));
        tail[18] = @floatCast(std.math.clamp(z * 0.1, -4, 4));
        tail[19] = @floatCast(gap * 0.25);
        tail[20] = @floatCast(1 / mass);
        tail[21] = 1 / @as(f32, @floatFromInt(p.rank));
        tail[22] = @floatFromInt(@intFromBool(p.rank == 1));
        tail[23] = @log(1 + @as(f32, @floatFromInt(p.best.end + 1 - p.best.start))) * 0.5;
        for (tail) |x| if (!std.math.isFinite(x)) return error.InvalidSpanVerifier;
    }
    return .{ .values = values, .winners = winners };
}
