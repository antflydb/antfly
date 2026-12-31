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
const Field = @import("fields.zig").Field;

/// Formats log entries as NDJSON (one JSON object per line).
///
/// Output format:
///   {"ts":"2026-04-09T12:00:00Z","level":"info","scope":"metadata","msg":"table created","table":"users"}
pub fn format(
    writer: *std.Io.Writer,
    level: std.log.Level,
    scope: []const u8,
    message: []const u8,
    fields: []const Field,
) !void {
    try writer.writeAll("{\"ts\":\"");
    try writeTimestamp(writer);
    try writer.writeAll("\",\"level\":\"");
    try writer.writeAll(@tagName(level));
    try writer.writeAll("\",\"scope\":\"");
    try writeJsonEscaped(writer, scope);
    try writer.writeAll("\",\"msg\":\"");
    try writeJsonEscaped(writer, message);
    try writer.writeByte('"');

    for (fields) |f| {
        try writer.writeAll(",\"");
        try writeJsonEscaped(writer, f.key);
        try writer.writeAll("\":");
        try f.writeJsonValue(writer);
    }

    try writer.writeAll("}\n");
}

fn writeTimestamp(writer: *std.Io.Writer) !void {
    var ts: std.c.timespec = undefined;
    _ = std.c.clock_gettime(.REALTIME, &ts);
    const epoch_secs: i64 = ts.sec;
    const epoch_day: i32 = @intCast(@divFloor(epoch_secs, 86400));
    const day_secs: u32 = @intCast(@mod(epoch_secs, 86400));

    const civil = civilFromDays(epoch_day);

    try writer.print("{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}Z", .{
        civil.year,
        civil.month,
        civil.day,
        day_secs / 3600,
        (day_secs % 3600) / 60,
        day_secs % 60,
    });
}

const CivilDate = struct { year: i32, month: u32, day: u32 };

fn civilFromDays(z_arg: i32) CivilDate {
    // Algorithm from Howard Hinnant's date library
    var z = z_arg;
    z += 719468;
    const era_v: i32 = if (z >= 0) z else z - 146096;
    const era: i32 = @divFloor(era_v, 146097);
    const doe: u32 = @intCast(z - era * 146097);
    const yoe: u32 = @intCast(@divFloor(@as(i32, @intCast(doe)) - @as(i32, @intCast(doe / 1460)) + @as(i32, @intCast(doe / 36524)) - @as(i32, @intCast(doe / 146096)), 365));
    const y: i32 = @as(i32, @intCast(yoe)) + era * 400;
    const doy: u32 = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const mp: u32 = (5 * doy + 2) / 153;
    const d: u32 = doy - (153 * mp + 2) / 5 + 1;
    const m: u32 = if (mp < 10) mp + 3 else mp - 9;
    return .{ .year = if (m <= 2) y + 1 else y, .month = m, .day = d };
}

pub fn writeJsonEscaped(writer: *std.Io.Writer, s: []const u8) !void {
    var start: usize = 0;
    for (s, 0..) |c, index| {
        if (c >= 0x20 and c != '"' and c != '\\') continue;
        try writer.writeAll(s[start..index]);
        start = index + 1;
        switch (c) {
            '"' => try writer.writeAll("\\\""),
            '\\' => try writer.writeAll("\\\\"),
            '\n' => try writer.writeAll("\\n"),
            '\r' => try writer.writeAll("\\r"),
            '\t' => try writer.writeAll("\\t"),
            else => {
                try writer.print("\\u{x:0>4}", .{c});
            },
        }
    }
    try writer.writeAll(s[start..]);
}

/// Format and escape a JSON string body without an intermediate allocation.
pub fn printEscaped(writer: *std.Io.Writer, comptime pattern: []const u8, args: anytype) !void {
    var escaping: EscapingWriter = .{ .target = writer };
    try escaping.writer.print(pattern, args);
}

pub const EscapingWriter = struct {
    target: *std.Io.Writer,
    writer: std.Io.Writer = .{ .buffer = &.{}, .vtable = &.{ .drain = drain } },

    fn drain(writer: *std.Io.Writer, chunks: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *EscapingWriter = @fieldParentPtr("writer", writer);
        var consumed: usize = 0;
        for (chunks[0 .. chunks.len - 1]) |bytes| {
            try writeJsonEscaped(self.target, bytes);
            consumed += bytes.len;
        }
        const pattern = chunks[chunks.len - 1];
        for (0..splat) |_| try writeJsonEscaped(self.target, pattern);
        return consumed + pattern.len * splat;
    }
};

test "json_formatter: basic output" {
    var w: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer w.deinit();

    try format(&w.writer, .info, "metadata", "table created", &.{
        Field.str("table", "users"),
        Field.uint("ranges", 3),
    });

    const output = w.writer.buffered();
    // Should start with {"ts":" and end with "}\n"
    try std.testing.expect(std.mem.startsWith(u8, output, "{\"ts\":\""));
    try std.testing.expect(std.mem.endsWith(u8, output, "}\n"));
    // Should contain all expected fields
    try std.testing.expect(std.mem.indexOf(u8, output, "\"level\":\"info\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, output, "\"scope\":\"metadata\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, output, "\"msg\":\"table created\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, output, "\"table\":\"users\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, output, "\"ranges\":3") != null);
}
