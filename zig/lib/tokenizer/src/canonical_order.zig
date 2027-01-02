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

//! Canonical combining-class order for normalized codepoints, with or
//! without original byte spans. Callers supply their own Unicode data.
const std = @import("std");

pub const Unit = struct {
    cp: u21,
    class: u8,
};

inline fn markClass(item: anytype) u8 {
    return if (@TypeOf(item) == Unit) item.class else item.unit.class;
}

// Equal classes retain input order, including each mapped source span.
// Bound insertion work on short runs and use the byte-sized class domain
// for linear work on long, out-of-order runs.
pub fn orderMarks(comptime T: type, a: std.mem.Allocator, items: []T) !void {
    if (items.len < 2) return;
    var i: usize = 1;
    while (i < items.len and markClass(items[i - 1]) <= markClass(items[i])) : (i += 1) {}
    if (i == items.len) return;
    if (items.len <= 32) {
        while (i < items.len) : (i += 1) {
            const item = items[i];
            var j = i;
            while (j > 0 and markClass(items[j - 1]) > markClass(item)) : (j -= 1)
                items[j] = items[j - 1];
            items[j] = item;
        }
        return;
    }
    return countMarks(T, a, items);
}

noinline fn countMarks(comptime T: type, a: std.mem.Allocator, items: []T) !void {
    const scratch = try a.alloc(T, items.len);
    defer a.free(scratch);
    var next: [256]usize = @splat(0);
    for (items) |item| next[markClass(item)] += 1;
    var offset: usize = 0;
    for (&next) |*count| {
        const n = count.*;
        count.* = offset;
        offset += n;
    }
    for (items) |item| {
        const index = &next[markClass(item)];
        scratch[index.*] = item;
        index.* += 1;
    }
    @memcpy(items, scratch);
}

pub fn orderCanonical(comptime T: type, a: std.mem.Allocator, items: []T) !void {
    var run: usize = 0;
    for (items, 0..) |item, i| if (markClass(item) == 0) {
        if (i - run > 1) try orderMarks(T, a, items[run..i]);
        run = i + 1;
    };
    if (items.len - run > 1) try orderMarks(T, a, items[run..]);
}
