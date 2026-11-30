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

/// Format the date/time tokens used by Excel's built-in and ISO-style formats.
/// Return null for unknown format tokens so the caller can retain the scalar.
pub fn display(a: std.mem.Allocator, pattern: []const u8, value: f64, date1904: bool) !?[]const u8 {
    if (!std.math.isFinite(value) or value < 0 or value >= 2958466) return null;
    const serial: i64 = @intFromFloat(@floor(value));
    const fraction = value - @floor(value);
    const seconds: u32 = @min(86399, @as(u32, @intFromFloat(@round(fraction * 86400))));
    const offset: i64 = if (date1904) 24107 else if (serial < 60) 25568 else 25569;
    const unix_day = serial - offset;
    // Gregorian dates repeat every 400 years. Shift into the epoch helper's
    // unsigned range and bound conversion cost to at most one cycle.
    const cycles = @divFloor(unix_day, 146097);
    const epoch = std.time.epoch.EpochDay{ .day = @intCast(@mod(unix_day, 146097)) };
    const yd = epoch.calculateYearDay();
    const md = yd.calculateMonthDay();
    const fake_leap = !date1904 and serial == 60;
    const year: usize = @intCast(@as(i64, yd.year) + cycles * 400);
    const month: usize = if (fake_leap) 2 else md.month.numeric();
    const day: usize = if (fake_leap) 29 else @as(usize, md.day_index) + 1;
    const names = [_][]const u8{ "January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December" };
    const weekdays = [_][]const u8{ "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday" };
    const weekday = weekdays[@intCast(@mod(unix_day + 4, 7))];
    const twelve = std.ascii.findIgnoreCase(pattern, "am/pm") != null;
    var out: std.Io.Writer.Allocating = .init(a);
    var i: usize = 0;
    var after_hour = false;
    while (i < pattern.len) {
        const c = std.ascii.toLower(pattern[i]);
        if (std.ascii.startsWithIgnoreCase(pattern[i..], "am/pm")) {
            try out.writer.writeAll(if (seconds < 43200) "AM" else "PM");
            i += 5;
            continue;
        }
        if (c == '"' or c == '\\') {
            if (c == '"') {
                const end = std.mem.indexOfScalarPos(u8, pattern, i + 1, '"') orelse return null;
                try out.writer.writeAll(pattern[i + 1 .. end]);
                i = end + 1;
            } else {
                if (i + 1 == pattern.len) return null;
                try out.writer.writeByte(pattern[i + 1]);
                i += 2;
            }
            continue;
        }
        if (std.mem.indexOfScalar(u8, "-/:., ", c) != null) {
            try out.writer.writeByte(c);
            i += 1;
            continue;
        }
        const start = i;
        while (i < pattern.len and std.ascii.toLower(pattern[i]) == c) i += 1;
        const n = i - start;
        const number: usize = switch (c) {
            'y' => if (n == 2) year % 100 else if (n == 4) year else return null,
            'd' => if (n <= 2) day else {
                if (n > 4) return null;
                try out.writer.writeAll(if (n == 3) weekday[0..3] else weekday);
                continue;
            },
            'm' => if (after_hour or std.ascii.startsWithIgnoreCase(pattern[i..], ":s")) seconds / 60 % 60 else if (n <= 2) month else {
                if (n > 5) return null;
                const name = names[month - 1];
                try out.writer.writeAll(switch (n) {
                    3 => name[0..3],
                    5 => name[0..1],
                    else => name,
                });
                continue;
            },
            'h' => if (twelve) (seconds / 3600 + 11) % 12 + 1 else seconds / 3600,
            's' => seconds % 60,
            else => return null,
        };
        after_hour = c == 'h';
        if (n == 2) try out.writer.print("{d:0>2}", .{number}) else try out.writer.print("{d}", .{number});
    }
    return out.written();
}

test "Excel serial dates use workbook calendar, leap compatibility and minute context" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqualStrings("2024-01-01 12:00:00", (try display(a, "yyyy-mm-dd hh:mm:ss", 45292.5, false)).?);
    try std.testing.expectEqualStrings("1/1/04", (try display(a, "m/d/yy", 0, true)).?);
    try std.testing.expectEqualStrings("29-Feb-00", (try display(a, "dd-mmm-yy", 60, false)).?);
}
