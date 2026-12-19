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

//! Exact search over the SQL input relation. Storage authorizes each row
//! before these scalar functions can observe it. Scores have no corpus state.
const std = @import("std");
const Json = std.json.Value;

pub fn component(value: Json) !f64 {
    const number: f64 = switch (value) {
        .integer => @floatFromInt(value.integer),
        .float => value.float,
        .number_string => std.fmt.parseFloat(f64, value.number_string) catch return error.InvalidSqlParameters,
        else => return error.SqlTypeMismatch,
    };
    // Cover the finite float32 embedding range. Squared components and
    // their sums stay representable in the wider accumulator.
    if (!std.math.isFinite(number) or @abs(number) > std.math.floatMax(f32) or
        (number != 0 and @abs(number) < 1e-45)) return error.SqlNumericOutOfRange;
    return number;
}

pub fn cosine(left: Json, right: Json) !f64 {
    if (left != .array or right != .array) return error.SqlTypeMismatch;
    const n = left.array.items.len;
    if (n != right.array.items.len or n == 0) return error.InvalidSqlParameters;
    if (n > 16384) return error.SqlProgramLimitExceeded;
    var xy: f64 = 0;
    var xx: f64 = 0;
    var yy: f64 = 0;
    for (left.array.items, right.array.items) |l, r| {
        const x = try component(l);
        const y = try component(r);
        xy += x * y;
        xx += x * x;
        yy += y * y;
    }
    if (xx == 0 or yy == 0) return error.InvalidSqlParameters;
    return std.math.clamp(xy / (@sqrt(xx) * @sqrt(yy)), -1.0, 1.0);
}

pub const separators = " \t\n\r.,!?;:/()[]{}\"";

// Fraction of unique query terms found in this document. At most 32
// comparisons per token, no index statistics or hidden result counts.
pub fn coverage(text: []const u8, query: []const u8) !f64 {
    var terms: [32][]const u8 = undefined;
    var n: usize = 0;
    var words = std.mem.tokenizeAny(u8, query, separators);
    outer: while (words.next()) |word| {
        for (terms[0..n]) |term| if (std.ascii.eqlIgnoreCase(term, word)) continue :outer;
        if (n == terms.len) return error.SqlProgramLimitExceeded;
        terms[n] = word;
        n += 1;
    }
    if (n == 0) return error.InvalidSqlParameters;
    var matched: [32]bool = @splat(false);
    var count: usize = 0;
    var tokens = std.mem.tokenizeAny(u8, text, separators);
    while (tokens.next()) |token| {
        for (terms[0..n], 0..) |term, i| {
            if (matched[i] or !std.ascii.eqlIgnoreCase(term, token)) continue;
            matched[i] = true;
            count += 1;
            if (count == n) return 1;
            break;
        }
    }
    return @as(f64, @floatFromInt(count)) / @as(f64, @floatFromInt(n));
}

test "exact scores do not depend on shared corpus statistics" {
    var parsed = try std.json.parseFromSlice([]Json, std.testing.allocator,
        \\[[1,0],[0,1],[-2,0],[3.0,4],[0,0],[1],[null,0],["1",0]]
    , .{ .parse_numbers = false });
    defer parsed.deinit();
    const v = parsed.value;
    try std.testing.expectEqual(@as(f64, 0), try cosine(v[0], v[1]));
    try std.testing.expectEqual(@as(f64, -1), try cosine(v[0], v[2]));
    try std.testing.expectApproxEqAbs(@as(f64, 0.6), try cosine(v[0], v[3]), 1e-12);
    for (v[4..6]) |invalid| try std.testing.expectError(error.InvalidSqlParameters, cosine(v[0], invalid));
    for (v[6..]) |invalid| try std.testing.expectError(error.SqlTypeMismatch, cosine(v[0], invalid));
    try std.testing.expectEqual(@as(f64, 0.5), try coverage("ALPHA, alpha! alphabet", "alpha alpha beta"));
    try std.testing.expectEqual(@as(f64, 1), try coverage("blue sky", "SKY blue"));
    try std.testing.expectEqual(@as(f64, 0), try coverage("alphabet", "alpha"));
    try std.testing.expectError(error.InvalidSqlParameters, coverage("a", "  "));
}
