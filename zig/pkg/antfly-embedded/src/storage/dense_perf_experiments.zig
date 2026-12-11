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
