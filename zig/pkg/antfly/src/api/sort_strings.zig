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

const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;

// Keep a single stable block-sort specialization for bytewise API keys.
pub fn sort(items: [][]const u8) void {
    stable_sort.sort([]const u8, items, {}, less);
}

fn less(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.lessThan(u8, a, b);
}

test "bytewise ordering preserves the input order of equal keys" {
    var x = [_]u8{'a'};
    var y = [_]u8{'a'};
    var items = [_][]const u8{ "aa", &x, "", "\xff", &y };
    sort(&items);
    try std.testing.expectEqualStrings("", items[0]);
    try std.testing.expect(items[1].ptr == x[0..].ptr);
    try std.testing.expect(items[2].ptr == y[0..].ptr);
    try std.testing.expectEqualStrings("aa", items[3]);
    try std.testing.expectEqualStrings("\xff", items[4]);
}

// Lake indexes and transaction fingerprints use lexicographic digest order.
pub inline fn sortDigests(items: [][32]u8) void {
    stable_sort.sort([32]u8, items, {}, digestLess);
}

fn digestLess(_: void, a: [32]u8, b: [32]u8) bool {
    return std.mem.lessThan(u8, &a, &b);
}

test "digest ordering compares all bytes including leading zeros" {
    var low: [32]u8 = @splat(0);
    low[31] = 255;
    var high: [32]u8 = @splat(0);
    high[0] = 1;
    const zero: [32]u8 = @splat(0);
    var items = [_][32]u8{ high, low, zero, high };
    sortDigests(&items);
    try std.testing.expectEqual([_][32]u8{ zero, low, high, high }, items);
}
