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

//! Read-path defaults with independent qualification overrides. No format change.
const std = @import("std");
/// Both the collector and the builder have to use the same policy.
pub fn stableHbcReplay() bool {
    return enabled("ANTFLY_EXPERIMENT_STABLE_HBC_REPLAY");
}

/// Keep single-record replay as the control. With grouping, sequence
/// fences apply even when intervening records belong to another index.
/// A short tail can always publish before the next fence.
pub fn stableReplaySpan() u64 {
    if (!stableHbcReplay()) return 0;
    return if (enabled("ANTFLY_EXPERIMENT_HBC_REPLAY_GROUPS")) 32 else 1;
}

pub fn enabled(name: [*:0]const u8) bool {
    return enabledDefault(name, false);
}

/// Keep the old reference configuration selectable for matched comparisons.
/// Individual feature switches take precedence over the bundle, including
/// explicit zeroes. Restrict rollout to 64-bit Linux with environment access.
pub fn linuxStorageDefaults() bool {
    const builtin = @import("builtin");
    return builtin.os.tag == .linux and @sizeOf(usize) == 8 and builtin.link_libc and
        enabledDefault("ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS", true);
}

pub fn linuxDefault(name: [*:0]const u8) bool {
    return enabledOverride(name) orelse linuxStorageDefaults();
}

test "Linux storage policy preserves explicit overrides in both directions" {
    const builtin = @import("builtin");
    const supported = builtin.os.tag == .linux and @sizeOf(usize) == 8 and builtin.link_libc;
    const expected = supported and (enabledOverride("ANTFLY_EXPERIMENT_DENSE_LINUX_DEFAULTS") orelse true);
    try std.testing.expectEqual(expected, linuxStorageDefaults());
    inline for (.{ "ORDINAL_ADAPTIVE", "STRUCTURED_ORDINAL_BITMAP", "FLATTEN_SCAN_PLAN", "VECTOR_HASH_PREFIXES" }) |flag| {
        const name = "ANTFLY_EXPERIMENT_" ++ flag;
        try std.testing.expectEqual(enabledOverride(name) orelse expected, linuxDefault(name));
    }
}

pub fn enabledDefault(name: [*:0]const u8, default: bool) bool {
    return enabledOverride(name) orelse default;
}

pub fn enabledOverride(name: [*:0]const u8) ?bool {
    if (!@import("builtin").link_libc) return null;
    const value = std.c.getenv(name) orelse return null;
    return std.mem.eql(u8, std.mem.span(value), "1");
}

/// The cold path grows a 256 KiB buffer only for a longer contiguous
/// range of selected postings. Keep the benchmark control explicit so
/// its receipt and the actual reader always resolve the same limit.
pub fn orderedPostingSpan() usize {
    if (@import("builtin").is_test) {
        if (enabledOverride("ANTFLY_BENCH_WIDE_POSTINGS")) |wide|
            return if (wide) 1024 * 1024 else 256 * 1024;
    }
    return 1024 * 1024;
}

// The fixture configures these before opening its read-only DB. Production
// builds fold the selectors away and retain their usual point-read advice.
pub const FrozenMappingAdvice = struct {
    pub const Family = enum { posting, vector };
    const Mode = enum { control, posting, vector, both };
    var mode: Mode = .control;
    var counts: [2]std.atomic.Value(usize) = .{ .init(0), .init(0) };

    pub fn configure(value: []const u8) !void {
        mode = std.meta.stringToEnum(Mode, value) orelse return error.InvalidMappingAdvice;
        for (&counts) |*count| count.store(0, .monotonic);
    }

    pub fn normal(family: Family) bool {
        if (comptime !@import("builtin").is_test or @import("builtin").os.tag != .linux) return false;
        return mode == .both or (family == .posting and mode == .posting) or (family == .vector and mode == .vector);
    }

    pub fn apply(bytes: []align(std.heap.page_size_min) u8, family: Family) !void {
        try std.posix.madvise(bytes.ptr, bytes.len, std.posix.MADV.NORMAL);
        _ = counts[@backingInt(family)].fetchAdd(1, .monotonic);
    }

    pub fn verify() !void {
        for ([_]Family{ .posting, .vector }) |family| {
            const count = counts[@backingInt(family)].load(.monotonic);
            std.debug.print("passage_mapping_advice family={s} normal_calls={d}\n", .{ @tagName(family), count });
            if (normal(family) != (count != 0)) return error.MappingAdviceNotExercised;
        }
    }
};

/// HBC reads every centroid in order, even when it probes only a small
/// subset of the postings. Allow kernel read-ahead on *whole* interior
/// pages of the checked directory. Keep random advice on both neighbours.
/// No generation state depends on this hint succeeding.
pub fn adviseCentroidScan(mapping: []const u8, data: []const u8) usize {
    if (comptime @import("builtin").os.tag != .linux) return 0;
    const range = centroidInterior(mapping, data, std.heap.pageSize()) orelse return 0;
    std.posix.madvise(@ptrFromInt(range.start), range.len, std.posix.MADV.NORMAL) catch return 0;
    return range.len;
}

fn centroidInterior(mapping: []const u8, data: []const u8, page: usize) ?struct { start: usize, len: usize } {
    const base = @intFromPtr(mapping.ptr);
    const address = @intFromPtr(data.ptr);
    if (data.len < page or address < base or address - base > mapping.len or data.len > mapping.len - (address - base)) return null;
    const begin = std.mem.alignForward(usize, address, page);
    const end = std.mem.alignBackward(usize, address + data.len, page);
    if (begin >= end) return null;
    return .{ .start = begin, .len = end - begin };
}

test "centroid read-ahead excludes shared boundary pages and foreign mappings" {
    var bytes: [64]u8 align(16) = undefined;
    const inside = centroidInterior(&bytes, bytes[1..55], 16).?;
    try std.testing.expectEqual(@intFromPtr(&bytes[16]), inside.start);
    try std.testing.expectEqual(32, inside.len);
    try std.testing.expectEqual(16, centroidInterior(&bytes, bytes[16..32], 16).?.len);
    try std.testing.expect(centroidInterior(&bytes, bytes[1..31], 16) == null);
    try std.testing.expect(centroidInterior(bytes[16..], bytes[0..32], 16) == null);
    try std.testing.expect(centroidInterior(bytes[0..32], bytes[16..48], 16) == null);
}

/// A diagnostic for an immutable file mapping. Charge faults to index open.
pub fn primeFrozenDirectory(data: []const u8) !void {
    if (data.len > 32 * 1024 * 1024) return error.FrozenDirectoryExceedsBudget;
    if (data.len == 0) return;
    const page = std.heap.pageSize();
    const start = @intFromPtr(data.ptr);
    const end = start + data.len;
    var offset = std.mem.alignBackward(usize, start, page);
    while (offset < end) {
        const length = @min(end - offset, 512 * 1024);
        try std.posix.madvise(@ptrFromInt(offset), length, std.posix.MADV.WILLNEED);
        var step: usize = 0;
        while (step < length) : (step += page) {
            const ptr: *const volatile u8 = @ptrFromInt(@max(offset + step, start));
            std.mem.doNotOptimizeAway(ptr.*);
        }
        offset += length;
    }
}

test "frozen directory prime accepts unaligned endpoints across windows" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const bytes = try std.posix.mmap(null, 1024 * 1024, .{ .READ = true }, .{ .TYPE = .PRIVATE, .ANONYMOUS = true }, -1, 0);
    defer std.posix.munmap(bytes);
    try primeFrozenDirectory(bytes[17 .. bytes.len - 73]);
    try primeFrozenDirectory(bytes[0..0]);
}
