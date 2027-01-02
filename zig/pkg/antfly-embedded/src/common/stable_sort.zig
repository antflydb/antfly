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

//! Bounded-scratch stable merge sort for Debug builds. Keep comparisons
//! statically dispatched without emitting a block sort for every comparator.
const std = @import("std");

// Rotate adjacent runs using the same scratch as the merge. Move whole
// chunks so large records never have to be swapped one at a time.
fn rotate(bytes: []u8, split: usize, tmp: []u8) void {
    var first: usize = 0;
    var left = split;
    var right = bytes.len - split;
    while (@min(left, right) > tmp.len) {
        const n = @min(left, right);
        const pivot = first + left;
        var offset: usize = 0;
        while (offset < n) {
            const size = @min(tmp.len, n - offset);
            const a = bytes[pivot - n + offset ..][0..size];
            const b = bytes[pivot + offset ..][0..size];
            @memcpy(tmp[0..size], a);
            @memcpy(a, b);
            @memcpy(b, tmp[0..size]);
            offset += size;
        }
        if (left < right) {
            first += left;
            right -= left;
        } else {
            left -= right;
        }
    }
    if (left == 0 or right == 0) return;
    const data = bytes[first..][0 .. left + right];
    if (left <= right) {
        @memcpy(tmp[0..left], data[0..left]);
        @memmove(data[0..right], data[left..]);
        @memcpy(data[right..], tmp[0..left]);
    } else {
        @memcpy(tmp[0..right], data[left..]);
        @memmove(data[right..], data[0..left]);
        @memcpy(data[0..right], tmp[0..right]);
    }
}

const root = @import("root");
const shared = @hasDecl(root, "antfly_shared_functions") and root.antfly_shared_functions;

fn byteLess(_: void, a: []const u8, b: []const u8) bool {
    return std.mem.lessThan(u8, a, b);
}

pub fn strings(items: [][]const u8) void {
    if (shared and !@inComptime()) {
        const run = @extern(*const fn ([*][]const u8, usize) callconv(.c) void, .{ .name = "antfly_sort_strings_v1", .visibility = .hidden });
        return run(items.ptr, items.len);
    }
    sort([]const u8, items, {}, byteLess);
}

// Use the shared path for runtime-length ID lists. Fixed-size arrays
// retain local specialization through sort.
pub fn ids(comptime T: type, items: []T) void {
    if (T != u32 and T != u64) @compileError("unsupported ID type");
    if (shared and !@inComptime()) {
        const run = @extern(*const fn ([*]T, usize) callconv(.c) void, .{ .name = "antfly_sort_" ++ @typeName(T) ++ "_v1", .visibility = .hidden });
        return run(items.ptr, items.len);
    }
    sort(T, items, {}, std.sort.asc(T));
}

fn sortStrings(ptr: [*][]const u8, len: usize) callconv(.c) void {
    strings(ptr[0..len]);
}

fn sortU32(ptr: [*]u32, len: usize) callconv(.c) void {
    sort(u32, ptr[0..len], {}, std.sort.asc(u32));
}

fn sortU64(ptr: [*]u64, len: usize) callconv(.c) void {
    sort(u64, ptr[0..len], {}, std.sort.asc(u64));
}

pub fn provideNativeSorts() void {
    comptime std.debug.assert(!shared);
    @export(&sortStrings, .{ .name = "antfly_sort_strings_v1", .visibility = .hidden });
    @export(&sortU32, .{ .name = "antfly_sort_u32_v1", .visibility = .hidden });
    @export(&sortU64, .{ .name = "antfly_sort_u64_v1", .visibility = .hidden });
}

pub const sort = if (@import("builtin").mode == .debug) debugSort else std.mem.sort;

fn debugSort(comptime T: type, items: []T, context: anytype, comptime less: fn (@TypeOf(context), T, T) bool) void {
    if (@sizeOf(T) == 0 or items.len < 2) return;
    var i: usize = 1;
    while (i < items.len and !less(context, items[i], items[i - 1])) : (i += 1) {}
    if (i == items.len) return;
    if (i == 1) {
        while (i < items.len and less(context, items[i], items[i - 1])) : (i += 1) {}
        // Reversing equal keys would violate stability.
        if (i == items.len) return std.mem.reverse(T, items);
        i = 1;
    }
    const Sort = struct {
        const Context = @TypeOf(context);

        fn merge(data: []T, mid: usize, tmp: []T, ctx: Context) void {
            if (mid == 0 or mid == data.len or !less(ctx, data[mid], data[mid - 1])) return;
            if (mid <= tmp.len) {
                @memcpy(tmp[0..mid], data[0..mid]);
                var left: usize = 0;
                var right = mid;
                var out: usize = 0;
                while (left < mid and right < data.len) : (out += 1) {
                    if (less(ctx, data[right], tmp[left])) {
                        data[out] = data[right];
                        right += 1;
                    } else {
                        data[out] = tmp[left];
                        left += 1;
                    }
                }
                @memcpy(data[out..right], tmp[left..mid]);
                return;
            }
            // Split the left run at its midpoint and find the lower bound
            // in the right run. Equal keys must stay after the left pivot.
            const cut = mid / 2;
            var lo = mid;
            var hi = data.len;
            while (lo < hi) {
                const probe = lo + (hi - lo) / 2;
                if (less(ctx, data[probe], data[cut])) lo = probe + 1 else hi = probe;
            }
            const boundary = cut + (lo - mid);
            if (lo != mid) rotate(std.mem.sliceAsBytes(data[cut..lo]), (mid - cut) * @sizeOf(T), std.mem.sliceAsBytes(tmp));
            merge(data[0..boundary], cut, tmp, ctx);
            merge(data[boundary..], mid - cut, tmp, ctx);
        }

        fn run(data: []T, ctx: Context, prefix: usize) void {
            // Never exceed the standard block sort's 512-element scratch.
            const capacity = @max(1, @min(512, 32768 / @sizeOf(T)));
            var scratch: [capacity]T = undefined;
            const small = 8;
            // Complete only the unfinished blocks. A merge fully inside the
            // sorted prefix is already done, including equal-key runs.
            var start = prefix & ~@as(usize, small - 1);
            while (start < data.len) {
                const end = @min(start +| small, data.len);
                var pos = start + 1;
                while (pos < end) : (pos += 1) {
                    const value = data[pos];
                    var hole = pos;
                    while (hole > start and less(ctx, value, data[hole - 1])) : (hole -= 1) {
                        data[hole] = data[hole - 1];
                    }
                    data[hole] = value;
                }
                start = end;
            }
            var width: usize = small;
            while (width < data.len) : (width *|= 2) {
                // Round down to a pair of blocks. The last pair may span
                // the address space, in which case the mask clears all bits.
                start = prefix & ~(width *% 2 -% 1);
                while (data.len - start > width) {
                    const end = @min(start +| width *| 2, data.len);
                    merge(data[start..end], width, &scratch, ctx);
                    start = end;
                }
            }
        }
    };
    Sort.run(items, context, i);
}

test "stable order matches block sort across runs and scratch boundaries" {
    const Row = struct {
        key: u32,
        ordinal: u32,
        fn less(desc: bool, a: @This(), b: @This()) bool {
            return if (desc) a.key > b.key else a.key < b.key;
        }
    };
    var random = std.Random.DefaultPrng.init(0x1223456);
    var actual: [8193]Row = undefined;
    var expected: [8193]Row = undefined;
    for ([_]usize{ 0, 1, 2, 3, 11, 12, 13, 23, 24, 25, 511, 512, 513, 769, 1023, 1024, 1025, 4096, 8193 }) |n| {
        for (0..8) |shape| {
            for (actual[0..n], 0..) |*item, j| {
                item.* = .{ .ordinal = @intCast(j), .key = switch (shape) {
                    0 => @intCast(j),
                    1 => @intCast(n - j),
                    2 => 0,
                    3 => random.random().int(u32) % 5,
                    4 => @intCast((n - j) / 2),
                    5 => @intCast(if (j + 1 == n) 0 else j / 2),
                    6 => @intCast(if (j < n / 2) j / 2 else j % 7),
                    else => random.random().int(u32),
                } };
            }
            @memcpy(expected[0..n], actual[0..n]);
            std.mem.sort(Row, expected[0..n], shape == 3, Row.less);
            sort(Row, actual[0..n], shape == 3, Row.less);
            try std.testing.expectEqualSlices(Row, expected[0..n], actual[0..n]);
        }
    }
}

test "block rotation handles uneven splits and scratch tails" {
    var original: [127]u8 = undefined;
    for (&original, 0..) |*v, i| v.* = @intCast(i);
    var tmp: [11]u8 = undefined;
    for (1..original.len) |split| {
        for (1..tmp.len + 1) |cap| {
            var bytes = original;
            rotate(&bytes, split, tmp[0..cap]);
            try std.testing.expectEqualSlices(u8, original[split..], bytes[0 .. original.len - split]);
            try std.testing.expectEqualSlices(u8, original[0..split], bytes[original.len - split ..]);
        }
    }
}

test "wide records keep their payloads and stable order with tiny scratch runs" {
    const Row = struct {
        payload: [1024]u8,
        id: usize,
        fn less(keys: []const u8, a: @This(), b: @This()) bool {
            return keys[a.id] < keys[b.id];
        }
    };
    const a = std.testing.allocator;
    const rows = try a.alloc(Row, 1025);
    defer a.free(rows);
    var keys: [1025]u8 = undefined;
    for (rows, &keys, 0..) |*row, *key, i| {
        key.* = @intCast(i * 13 % 19);
        row.* = .{ .id = i, .payload = @splat(@truncate(i)) };
    }
    sort(Row, rows, @as([]const u8, &keys), Row.less);
    for (rows, 0..) |row, i| {
        try std.testing.expect(std.mem.allEqual(u8, &row.payload, @truncate(row.id)));
        if (i != 0) {
            const prev = rows[i - 1].id;
            try std.testing.expect(keys[prev] < keys[row.id] or (keys[prev] == keys[row.id] and prev < row.id));
        }
    }
}

test "comptime sorting crosses an insertion block with an already sorted prefix" {
    const sorted = comptime blk: {
        var items = [_]u32{ 1, 2, 3, 4, 5, 6, 0, 8, 7 };
        debugSort(u32, &items, {}, std.sort.asc(u32));
        break :blk items;
    };
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 2, 3, 4, 5, 6, 7, 8 }, &sorted);
}
