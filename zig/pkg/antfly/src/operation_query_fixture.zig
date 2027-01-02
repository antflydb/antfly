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

//! Same equal-score documents and independently specified ordering on every reader.
const std = @import("std");

pub const ids = [_][]const u8{ "f", "c", "b", "e", "d", "a" };
pub const body = "{\"body\":\"archive\"}";
const sorted = [_][]const u8{ "a", "b", "c", "d", "e", "f" };
pub const offsets = [_]usize{ 0, 1, 3, 5, 6 };
pub const limit = 2;

pub fn expectPage(offset: usize, hits: anytype) !void {
    const expected = sorted[offset..@min(offset + limit, sorted.len)];
    try std.testing.expectEqual(expected.len, hits.len);
    for (expected, hits) |id, hit| {
        const actual = if (@hasField(@TypeOf(hit), "id")) hit.id else hit.doc_id;
        try std.testing.expectEqualStrings(id, actual);
        try std.testing.expectEqual(hits[0].score, hit.score);
    }
}
