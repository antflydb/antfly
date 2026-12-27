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
