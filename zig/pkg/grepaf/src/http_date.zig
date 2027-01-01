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

/// Parse all three HTTP-date wire formats, without allocation or locale state.
pub fn parse(raw: []const u8, now: i64) ?i64 {
    const value = std.mem.trim(u8, raw, " \t");
    const weekday = value[0 .. std.mem.indexOfAny(u8, value, " ,") orelse return null];
    // Match the wire layout before reading any fields. Tokenizing on all
    // punctuation also accepts negative fields and malformed time separators.
    const rest = value[weekday.len..];
    const asctime = rest[0] == ' ';
    const obsolete = weekday.len != 3;
    if (asctime) {
        // " Nov  6 08:49:37 1994"
        if (obsolete or rest.len != 21 or rest[4] != ' ' or rest[7] != ' ' or rest[16] != ' ') return null;
    } else {
        // ", 06 Nov 1994 08:49:37 GMT" or ", 06-Nov-94 08:49:37 GMT"
        const sep: u8 = if (obsolete) '-' else ' ';
        const len: usize = if (obsolete) 24 else 26;
        if (rest.len != len or rest[1] != ' ' or rest[4] != sep or rest[8] != sep or
            rest[len - 13] != ' ' or !std.mem.endsWith(u8, rest, " GMT")) return null;
    }
    const month_name = if (asctime) rest[1..4] else rest[5..8];
    const day = number(if (asctime) std.mem.trimStart(u8, rest[5..7], " ") else rest[2..4]) orelse return null;
    const clock = if (asctime) rest[8..16] else rest[rest.len - 12 ..][0..8];
    if (clock[2] != ':' or clock[5] != ':') return null;
    const hour = number(clock[0..2]) orelse return null;
    const minute = number(clock[3..5]) orelse return null;
    const second = number(clock[6..8]) orelse return null;
    const years = if (asctime) rest[17..21] else rest[9 .. rest.len - 13];
    var year: i64 = number(years) orelse return null;
    if (hour > 23 or minute > 59 or second > 59) return null;
    const months = [_][]const u8{ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" };
    var month: i64 = 0;
    for (months, 1..) |name, index| if (std.mem.eql(u8, name, month_name)) {
        month = @intCast(index);
        break;
    };
    if (month == 0) return null;
    if (obsolete) {
        // Resolve RFC 850 years against the latest date 50 years ahead,
        // even if that date falls in the next century.
        const epoch = std.time.epoch.EpochSeconds{ .secs = @intCast(@max(0, now)) };
        const current = epoch.getEpochDay().calculateYearDay();
        const latest_year = @as(i64, current.year) + 50;
        year += @divFloor(latest_year, 100) * 100;
        const md = current.calculateMonthDay();
        const current_month: i64 = @backingInt(md.month);
        const later = month > current_month or (month == current_month and (day > @as(i64, md.day_index) + 1 or (day == @as(i64, md.day_index) + 1 and hour * 3600 + minute * 60 + second > @mod(now, 86400))));
        if (year > latest_year or (year == latest_year and later)) year -= 100;
    }
    if (year < 1601 or year > 9999) return null;
    const leap = @mod(year, 4) == 0 and (@mod(year, 100) != 0 or @mod(year, 400) == 0);
    const month_days = [_]u8{ 31, if (leap) 29 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
    if (day == 0 or day > month_days[@intCast(month - 1)]) return null;
    // Gregorian civil date to days since Unix epoch, using 400-year eras.
    const y = year - @as(i64, if (month <= 2) 1 else 0);
    const era = @divFloor(y, 400);
    const yoe = y - era * 400;
    const doy = @divFloor(153 * (month + @as(i64, if (month > 2) -3 else 9)) + 2, 5) + day - 1;
    const days = era * 146097 + yoe * 365 + @divFloor(yoe, 4) - @divFloor(yoe, 100) + doy - 719468;
    // The Unix epoch was a Thursday. Validate against the resolved year.
    const weekdays: []const []const u8 = if (obsolete)
        &.{ "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday" }
    else
        &.{ "Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat" };
    if (!std.mem.eql(u8, weekday, weekdays[@intCast(@mod(days + 4, 7))])) return null;
    return days * 86400 + hour * 3600 + minute * 60 + second;
}

fn number(value: []const u8) ?i64 {
    if (value.len == 0) return null;
    for (value) |c| if (!std.ascii.isDigit(c)) return null;
    return std.fmt.parseInt(i64, value, 10) catch null;
}

pub fn retrySeconds(value: []const u8, now: i64) ?u64 {
    const text = std.mem.trim(u8, value, " \t");
    // Delay-seconds allows only decimal digits, unlike Zig integer syntax.
    if (text.len != 0 and std.ascii.isDigit(text[0])) {
        for (text) |c| if (!std.ascii.isDigit(c)) return null;
        return std.fmt.parseInt(u64, text, 10) catch null;
    }
    const date = parse(text, now) orelse return null;
    if (date <= now) return 0;
    return @intCast(date - now);
}

pub fn retryMilliseconds(value: []const u8, now: i64, cap: u64) ?u64 {
    const seconds = retrySeconds(value, now) orelse return null;
    return @min(cap, seconds *| 1000);
}

test "HTTP-date formats, obsolete year rollover and bounded Retry-After" {
    const t = std.testing;
    const timestamp = 784111777;
    for ([_][]const u8{ "Sun, 06 Nov 1994 08:49:37 GMT", "Sunday, 06-Nov-94 08:49:37 GMT", "Sun Nov  6 08:49:37 1994" }) |value| try t.expectEqual(@as(?i64, timestamp), parse(value, timestamp));
    try t.expectEqual(@as(?i64, null), parse("Sun, 31 Feb 1994 08:49:37 GMT", timestamp));
    try t.expectEqual(@as(?i64, null), parse("Sun, 06 Nov 1994 08:49:37 PST", timestamp));
    for ([_][]const u8{ "Sun, 06 Nov 1994 08-49-37 GMT", "Sunday, 06 Nov 94 08:49:37 GMT", "Sun Nov -6 08:49:37 1994", "Sun, 06 Nov 1994 08:49:37 GMT," }) |invalid|
        try t.expectEqual(@as(?i64, null), parse(invalid, timestamp));
    try t.expectEqual(@as(?u64, 2000), retryMilliseconds("Sun, 06 Nov 1994 08:49:37 GMT", timestamp - 2, 30_000));
    try t.expectEqual(@as(?u64, 0), retryMilliseconds("Sun, 06 Nov 1994 08:49:37 GMT", timestamp + 2, 30_000));
    try t.expectEqual(@as(?u64, 30_000), retryMilliseconds("18446744073709551615", timestamp, 30_000));
    for ([_][]const u8{ "-1", "+7", "1_2", "1e3", "0.75" }) |invalid|
        try t.expectEqual(@as(?u64, null), retryMilliseconds(invalid, timestamp, 30_000));
}

test "Retry-After rejects a mismatched weekday in every HTTP date format" {
    const now = parse("Thu, 01 Jan 2026 12:00:00 GMT", 0).?;
    for ([_][]const u8{ "Fri, 01 Jan 2026 12:00:07 GMT", "Friday, 01-Jan-26 12:00:07 GMT", "Fri Jan  1 12:00:07 2026" }) |value|
        try std.testing.expectEqual(@as(?u64, null), retrySeconds(value, now));
}

test "RFC850 fifty-year boundary includes month day and time" {
    const now = parse("Fri, 16 Oct 2026 12:00:00 GMT", 0).?;
    try std.testing.expectEqual(parse("Fri, 16 Oct 2076 12:00:00 GMT", now).?, parse("Friday, 16-Oct-76 12:00:00 GMT", now).?);
    try std.testing.expectEqual(parse("Sat, 16 Oct 1976 12:00:01 GMT", now).?, parse("Saturday, 16-Oct-76 12:00:01 GMT", now).?);
    try std.testing.expectEqual(parse("Sun, 17 Oct 1976 00:00:00 GMT", now).?, parse("Sunday, 17-Oct-76 00:00:00 GMT", now).?);
    const century_end = parse("Fri, 31 Dec 1999 23:59:59 GMT", 0).?;
    try std.testing.expectEqual(@as(?u64, 1), retrySeconds("Saturday, 01-Jan-00 00:00:00 GMT", century_end));
}
