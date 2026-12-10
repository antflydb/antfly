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

//! Optional NDJSON event sink for TLA+ trace conformance of shard split and
//! merge (zig/specs/tla/metadata/TraceAntflyShardSplit.tla).
//!
//! `writer` is null except while `vopr tla --domain split` replays a recorded
//! history, so every emit call is one null check in production. Emission only
//! appends to that writer: it allocates nothing, performs no I/O through the
//! simulator, and reads only values the caller already computed, so it cannot
//! change behavior or recorded-history replay.

const std = @import("std");

/// Set by the VOPR TLA exporter for the duration of one replay.
pub var writer: ?*std.Io.Writer = null;

var seen: [4096]u64 = undefined;
var seen_len: usize = 0;

pub fn install(w: ?*std.Io.Writer) void {
    writer = w;
    seen_len = 0;
}

pub inline fn enabled() bool {
    return writer != null;
}

/// One line per call.
pub fn emit(name: []const u8, fields: anytype) void {
    const w = writer orelse return;
    write(w, name, fields) catch {};
}

/// One line per distinct (name, fields). For effects every replica applies
/// (data-Raft apply, metadata state-machine apply): the first replica to
/// apply reports it; identical re-applies on other replicas are dropped.
pub fn emitOnce(name: []const u8, fields: anytype) void {
    const w = writer orelse return;
    var hasher = std.hash.Wyhash.init(0);
    hasher.update(name);
    inline for (@typeInfo(@TypeOf(fields)).@"struct".field_names) |field_name| {
        hasher.update(field_name);
        const value = @field(fields, field_name);
        if (comptime isBytes(@TypeOf(value))) {
            hasher.update(value);
        } else hasher.update(std.mem.asBytes(&value));
    }
    const key = hasher.final();
    for (seen[0..seen_len]) |existing| if (existing == key) return;
    if (seen_len < seen.len) {
        seen[seen_len] = key;
        seen_len += 1;
    }
    write(w, name, fields) catch {};
}

fn isBytes(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .pointer => |p| switch (p.size) {
            .slice => p.child == u8,
            .one => switch (@typeInfo(p.child)) {
                .array => |a| a.child == u8,
                else => false,
            },
            else => false,
        },
        else => false,
    };
}

fn write(w: *std.Io.Writer, name: []const u8, fields: anytype) !void {
    try w.writeAll("{\"tag\":\"antfly-trace\",\"event\":{\"name\":");
    try std.json.Stringify.value(name, .{}, w);
    inline for (@typeInfo(@TypeOf(fields)).@"struct".field_names) |field_name| {
        try w.print(",\"{s}\":", .{field_name});
        const value = @field(fields, field_name);
        // TLC integers are 32-bit: larger ids (transition ids) are written as
        // decimal strings so the Trace module can still compare them.
        if (comptime @typeInfo(@TypeOf(value)) == .int) {
            if (value > std.math.maxInt(i32)) {
                try w.print("\"{d}\"", .{value});
            } else try w.print("{d}", .{value});
        } else try std.json.Stringify.value(value, .{}, w);
    }
    try w.writeAll("}}\n");
}

test "topology trace emits nothing without a writer and dedups emitOnce" {
    install(null);
    emit("split.observe", .{ .tid = @as(u64, 1) });
    var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer out.deinit();
    install(&out.writer);
    defer install(null);
    emitOnce("split.apply", .{ .op = "delta", .seq = @as(u64, 7) });
    emitOnce("split.apply", .{ .op = "delta", .seq = @as(u64, 7) });
    emit("split.step", .{ .ok = true, .err = "" });
    try std.testing.expectEqualStrings(
        "{\"tag\":\"antfly-trace\",\"event\":{\"name\":\"split.apply\",\"op\":\"delta\",\"seq\":7}}\n" ++
            "{\"tag\":\"antfly-trace\",\"event\":{\"name\":\"split.step\",\"ok\":true,\"err\":\"\"}}\n",
        out.written(),
    );
}
