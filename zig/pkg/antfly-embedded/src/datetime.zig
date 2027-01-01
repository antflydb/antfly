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

//! Shared canonical UTC datetime contract used by storage and SQL.
const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Unit = enum { year, quarter, month, week, day, hour, minute, second, milliseconds, microseconds, epoch, dow, isodow, doy };

pub fn unit(text: []const u8) ?Unit {
    inline for (@typeInfo(Unit).@"enum".field_names, @typeInfo(Unit).@"enum".field_values) |reflected_name, field_value| if (std.ascii.eqlIgnoreCase(text, reflected_name)) return @fromBackingInt(field_value);
    return null;
}

pub fn part(ns: u64, field: Unit) f64 {
    return partSigned(ns, field);
}

pub fn partSigned(ns: i128, field: Unit) f64 {
    const seconds = @divFloor(ns, std.time.ns_per_s);
    const days: i64 = @intCast(@divFloor(seconds, 86400));
    const civil = civilFromDays(days);
    const seconds_of_day = @as(u64, @intCast(@mod(seconds, 86400)));
    const isodow = @mod(days + 3, 7) + 1;
    return switch (field) {
        .year => @floatFromInt(civil.year),
        .quarter => @floatFromInt((civil.month - 1) / 3 + 1),
        .month => @floatFromInt(civil.month),
        .day => @floatFromInt(civil.day),
        .hour => @floatFromInt(seconds_of_day / 3600),
        .minute => @floatFromInt(seconds_of_day % 3600 / 60),
        .second => @as(f64, @floatFromInt(@mod(ns, 60 * std.time.ns_per_s))) / std.time.ns_per_s,
        .milliseconds => @as(f64, @floatFromInt(@mod(ns, 60 * std.time.ns_per_s))) / std.time.ns_per_ms,
        .microseconds => @as(f64, @floatFromInt(@mod(ns, 60 * std.time.ns_per_s))) / std.time.ns_per_us,
        .epoch => @as(f64, @floatFromInt(ns)) / std.time.ns_per_s,
        .dow => @floatFromInt(@mod(days + 4, 7)),
        .isodow => @floatFromInt(isodow),
        .doy => @floatFromInt(days - daysFromCivil(civil.year, 1, 1) + 1),
        .week => blk: {
            const thursday = days + 4 - isodow;
            const iso_year = civilFromDays(thursday).year;
            break :blk @floatFromInt(@divFloor(thursday - daysFromCivil(iso_year, 1, 1), 7) + 1);
        },
    };
}

pub fn truncate(ns: u64, field: Unit) ?u64 {
    return std.math.cast(u64, truncateSigned(ns, field) orelse return null);
}

/// Calendar operations share the canonical signed RFC3339 domain. Fixed-size
/// intervals use floor division, including for sub-epoch fractional instants.
pub fn truncateSigned(ns: i128, field: Unit) ?i128 {
    const day_ns = std.time.ns_per_day;
    const days = @divFloor(ns, day_ns);
    const duration: ?i128 = switch (field) {
        .day => day_ns,
        .hour => std.time.ns_per_hour,
        .minute => std.time.ns_per_min,
        .second => std.time.ns_per_s,
        .milliseconds => std.time.ns_per_ms,
        .microseconds => std.time.ns_per_us,
        else => null,
    };
    if (duration) |size| return std.math.mul(i128, @divFloor(ns, size), size) catch null;
    if (field == .week) return std.math.mul(i128, days - @mod(days + 3, 7), day_ns) catch null;
    if (field != .year and field != .quarter and field != .month) return null;
    if (days < daysFromCivil(0, 1, 1) or days >= daysFromCivil(10000, 1, 1)) return null;
    const civil = civilFromDays(@intCast(days));
    return civilDateTimeToSignedNs(civil.year, switch (field) {
        .year => 1,
        .quarter => (civil.month - 1) / 3 * 3 + 1,
        .month => civil.month,
        else => unreachable,
    }, 1, 0, 0, 0, 0);
}

/// Exact temporal operands shared by lake indexes and standard range filters.
/// Numeric operands are nanoseconds; strings must be RFC3339 instants.
pub fn rangeNanoseconds(value: std.json.Value) ?i128 {
    return switch (value) {
        .integer => |number| number,
        .number_string => |text| std.fmt.parseInt(i128, text, 10) catch null,
        .string => |text| parseRfc3339ToSignedNs(text),
        else => null,
    };
}

pub fn parseDateTimeToNs(text: []const u8) ?u64 {
    return parseRfc3339ToNs(text) orelse parseDateToNs(text);
}

pub fn parseDateTimeToSignedNs(text: []const u8) ?i128 {
    if (parseRfc3339ToSignedNs(text)) |ns| return ns;
    if (text.len != 10 or text[4] != '-' or text[7] != '-' or !digits(text[0..4]) or !digits(text[5..7]) or !digits(text[8..10])) return null;
    return civilDateTimeToSignedNs(std.fmt.parseInt(i64, text[0..4], 10) catch return null, std.fmt.parseInt(i64, text[5..7], 10) catch return null, std.fmt.parseInt(i64, text[8..10], 10) catch return null, 0, 0, 0, 0);
}

pub fn formatDateTimeNsAlloc(alloc: Allocator, ns: u64) ![]u8 {
    return formatDateTimeSignedNsAlloc(alloc, ns);
}

/// Calendar values and rendered bucket labels share the four-digit UTC domain.
/// TTL source metadata is intentionally wider and does not use this restriction.
pub fn isSupportedDateTimeNs(ns: i128) bool {
    return ns >= @as(i128, daysFromCivil(0, 1, 1)) * std.time.ns_per_day and
        ns < @as(i128, daysFromCivil(10000, 1, 1)) * std.time.ns_per_day;
}

pub fn formatRfc3339Bucket(alloc: Allocator, ns: i128) ![]const u8 {
    const formatted = try formatDateTimeSignedNsAlloc(alloc, ns);
    if (@mod(ns, std.time.ns_per_s) != 0) return formatted;
    defer alloc.free(formatted);
    return std.fmt.allocPrint(alloc, "{s}Z", .{formatted[0..19]});
}

pub fn formatDateTimeSignedNsAlloc(alloc: Allocator, ns: i128) ![]u8 {
    if (!isSupportedDateTimeNs(ns)) return error.InvalidDateTime;
    const seconds = @divFloor(ns, std.time.ns_per_s);
    const nanos: u64 = @intCast(@mod(ns, std.time.ns_per_s));
    const days: i64 = @intCast(@divFloor(seconds, 86_400));
    const seconds_of_day: u64 = @intCast(@mod(seconds, 86_400));
    const civil = civilFromDays(days);
    if (civil.year < 0 or civil.year > 9999) return error.InvalidDateTime;
    return try std.fmt.allocPrint(alloc, "{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.{d:0>9}Z", .{
        @as(u64, @intCast(civil.year)),
        civil.month,
        civil.day,
        seconds_of_day / 3_600,
        (seconds_of_day % 3_600) / 60,
        seconds_of_day % 60,
        nanos,
    });
}

pub fn parseRfc3339ToNs(text: []const u8) ?u64 {
    return std.math.cast(u64, parseRfc3339ToSignedNs(text) orelse return null);
}

// RFC3339 fields have a fixed width. Validate each byte as we accumulate
// it, so both range predicates and histogram columns read each digit once.
inline fn decimalField(comptime width: usize, text: *const [width]u8) ?i64 {
    comptime std.debug.assert(width == 2 or width == 4);
    var value: i64 = 0;
    inline for (text) |byte| {
        if (!std.ascii.isDigit(byte)) return null;
        value = value * 10 + (byte - '0');
    }
    return value;
}

pub fn parseRfc3339ToSignedNs(text: []const u8) ?i128 {
    if (text.len < 20) return null;
    if (text[4] != '-' or text[7] != '-' or
        (text[10] != 'T' and text[10] != 't') or
        text[13] != ':' or text[16] != ':') return null;
    const year = decimalField(4, text[0..4]) orelse return null;
    const month = decimalField(2, text[5..7]) orelse return null;
    const day = decimalField(2, text[8..10]) orelse return null;
    const hour = decimalField(2, text[11..13]) orelse return null;
    const minute = decimalField(2, text[14..16]) orelse return null;
    const second = decimalField(2, text[17..19]) orelse return null;

    var idx: usize = 19;
    var nanos: u64 = 0;
    if (idx < text.len and text[idx] == '.') {
        idx += 1;
        const frac_start = idx;
        while (idx < text.len and std.ascii.isDigit(text[idx])) : (idx += 1) {
            if (idx - frac_start == 9) return null;
            nanos = nanos * 10 + (text[idx] - '0');
        }
        if (idx == frac_start) return null;
        var scale = idx - frac_start;
        while (scale < 9) : (scale += 1) nanos *= 10;
    }
    if (idx >= text.len) return null;
    var offset_seconds: i64 = 0;
    if (text[idx] == 'Z' or text[idx] == 'z') {
        idx += 1;
    } else if (text[idx] == '+' or text[idx] == '-') {
        if (idx + 6 > text.len or text[idx + 3] != ':') return null;
        const offset_hour = decimalField(2, text[idx + 1 ..][0..2]) orelse return null;
        const offset_minute = decimalField(2, text[idx + 4 ..][0..2]) orelse return null;
        if (offset_hour > 23 or offset_minute > 59) return null;
        offset_seconds = offset_hour * 3_600 + offset_minute * 60;
        if (text[idx] == '-') offset_seconds = -offset_seconds;
        idx += 6;
    } else {
        return null;
    }
    if (idx != text.len) return null;

    const local_ns = civilDateTimeToSignedNs(year, month, day, hour, minute, second, nanos) orelse return null;
    const offset_ns = @as(i128, offset_seconds) * std.time.ns_per_s;
    return local_ns - offset_ns;
}

pub fn parseDateToNs(value: []const u8) ?u64 {
    if (value.len != 10 or value[4] != '-' or value[7] != '-') return null;
    if (!digits(value[0..4]) or !digits(value[5..7]) or !digits(value[8..10])) return null;
    const year = std.fmt.parseInt(i64, value[0..4], 10) catch return null;
    const month = std.fmt.parseInt(i64, value[5..7], 10) catch return null;
    const day = std.fmt.parseInt(i64, value[8..10], 10) catch return null;
    return civilDateTimeToNs(year, month, day, 0, 0, 0, 0);
}

fn digits(value: []const u8) bool {
    for (value) |byte| if (!std.ascii.isDigit(byte)) return false;
    return true;
}

test "datetime shared contract rejects malformed signed fields and normalizes UTC" {
    for ([_][]const u8{ "2024-+1-01", "2023-02-29", "2024-02-29T12:00:60Z", "2024-02-29T12:00:00+-1:00", "2024-02-29T+1:00:00Z", "1969-12-31" }) |invalid| try std.testing.expect(parseDateTimeToNs(invalid) == null);
    const ns = parseDateTimeToNs("2024-02-29T13:14:15+01:00").?;
    const output = try formatDateTimeNsAlloc(std.testing.allocator, ns);
    defer std.testing.allocator.free(output);
    try std.testing.expectEqualStrings("2024-02-29T12:14:15.000000000Z", output);
    try std.testing.expectEqual(@as(f64, 60), part(ns, .doy));
    try std.testing.expectEqual(@as(f64, 9), part(ns, .week));
}

test "time series RFC3339 fields preserve signed instants and reject nondecimal bytes" {
    try std.testing.expectEqual(@as(?i128, 0), parseRfc3339ToSignedNs("1970-01-01T00:00:00Z"));
    try std.testing.expectEqual(@as(?i128, -1), parseRfc3339ToSignedNs("1970-01-01t00:59:59.999999999+01:00"));
    try std.testing.expectEqual(@as(?i128, 100_000_000), parseRfc3339ToSignedNs("1970-01-01t00:00:00.1z"));
    const stamp = "2000-02-29T12:34:56.000123-01:30";
    const expected = civilDateTimeToSignedNs(2000, 2, 29, 14, 4, 56, 123_000);
    try std.testing.expectEqual(expected, parseRfc3339ToSignedNs(stamp));

    var bytes = stamp.*;
    for (stamp, 0..) |original, i| {
        if (!std.ascii.isDigit(original)) continue;
        for (0..256) |candidate| {
            const byte: u8 = @intCast(candidate);
            if (std.ascii.isDigit(byte)) continue;
            bytes[i] = byte;
            try std.testing.expect(parseRfc3339ToSignedNs(&bytes) == null);
        }
        bytes[i] = original;
    }
    for ([_][]const u8{
        "1970-01-01T00:00:00.Z",
        "1970-01-01T00:00:00.1234567890Z",
        "1970-01-01T00:00:00+24:00",
        "1970-01-01T00:00:00-00:60",
        "1970-01-01T00:00:00+01:0",
    }) |invalid| try std.testing.expect(parseRfc3339ToSignedNs(invalid) == null);
}

pub fn civilDateTimeToNs(year: i64, month: i64, day: i64, hour: i64, minute: i64, second: i64, nanos: u64) ?u64 {
    return std.math.cast(u64, civilDateTimeToSignedNs(year, month, day, hour, minute, second, nanos) orelse return null);
}

fn civilDateTimeToSignedNs(year: i64, month: i64, day: i64, hour: i64, minute: i64, second: i64, nanos: u64) ?i128 {
    if (month < 1 or month > 12) return null;
    const max_day = daysInMonth(year, month) orelse return null;
    if (day < 1 or day > max_day) return null;
    if (hour < 0 or hour > 23) return null;
    if (minute < 0 or minute > 59) return null;
    // Leap-second validation requires an up-to-date leap-second table. Reject
    // `:60` instead of accepting it at arbitrary minutes and silently
    // normalizing it to the following minute.
    if (second < 0 or second > 59) return null;
    if (nanos >= std.time.ns_per_s) return null;

    const days = daysFromCivil(year, month, day);
    const seconds = @as(i128, days) * 86_400 + hour * 3_600 + minute * 60 + second;
    return seconds * std.time.ns_per_s + nanos;
}

fn daysInMonth(year: i64, month: i64) ?i64 {
    return switch (month) {
        1, 3, 5, 7, 8, 10, 12 => 31,
        4, 6, 9, 11 => 30,
        2 => if (isLeapYear(year)) 29 else 28,
        else => null,
    };
}

fn isLeapYear(year: i64) bool {
    return @mod(year, 4) == 0 and (@mod(year, 100) != 0 or @mod(year, 400) == 0);
}

pub const CivilDate = struct {
    year: i64,
    month: u8,
    day: u8,
};

pub fn civilFromDays(days_since_epoch: i64) CivilDate {
    const z = days_since_epoch + 719_468;
    const era = @divFloor(z, 146_097);
    const doe = z - era * 146_097;
    const yoe = @divFloor(doe - @divFloor(doe, 1460) + @divFloor(doe, 36_524) - @divFloor(doe, 146_096), 365);
    var year = yoe + era * 400;
    const doy = doe - (365 * yoe + @divFloor(yoe, 4) - @divFloor(yoe, 100));
    const mp = @divFloor(5 * doy + 2, 153);
    const day = doy - @divFloor(153 * mp + 2, 5) + 1;
    const month = mp + if (mp < 10) @as(i64, 3) else @as(i64, -9);
    year += if (month <= 2) @as(i64, 1) else @as(i64, 0);
    return .{
        .year = year,
        .month = @intCast(month),
        .day = @intCast(day),
    };
}

pub fn daysFromCivil(year: i64, month: i64, day: i64) i64 {
    var y = year;
    y -= if (month <= 2) @as(i64, 1) else @as(i64, 0);
    const era = @divFloor(y, 400);
    const yoe = y - era * 400;
    const mp = month + (if (month > 2) @as(i64, -3) else @as(i64, 9));
    const doy = @divFloor(153 * mp + 2, 5) + day - 1;
    const doe = yoe * 365 + @divFloor(yoe, 4) - @divFloor(yoe, 100) + doy;
    return era * 146_097 + doe - 719_468;
}

test "signed civil calendar roundtrips the RFC3339 lower year boundary" {
    for ([_]i64{ 0, 1, 4, 1600, 1969, 1970, 9999 }) |year| {
        for ([_]i64{ 1, 2, 3, 12 }) |month| {
            const date = civilFromDays(daysFromCivil(year, month, 1));
            try std.testing.expectEqual(year, date.year);
            try std.testing.expectEqual(@as(u8, @intCast(month)), date.month);
            try std.testing.expectEqual(@as(u8, 1), date.day);
        }
    }
}

/// Positive fixed elapsed durations. Calendar months/years are intentionally not
/// accepted: their length depends on calendar boundaries. Integer components
/// preserve nanoseconds without passing through floating point.
pub fn durationNs(text: []const u8) ?u64 {
    var pos: usize = 0;
    var total: u64 = 0;
    while (pos < text.len) {
        const start = pos;
        while (pos < text.len and std.ascii.isDigit(text[pos])) : (pos += 1) {}
        if (start == pos) return null;
        const amount = std.fmt.parseInt(u64, text[start..pos], 10) catch return null;
        const units = .{ "ns", "us", "ms", "s", "m", "h", "d", "w" };
        const sizes = .{ 1, std.time.ns_per_us, std.time.ns_per_ms, std.time.ns_per_s, std.time.ns_per_min, std.time.ns_per_hour, std.time.ns_per_day, 7 * std.time.ns_per_day };
        var found = false;
        inline for (units, sizes) |suffix, size| {
            if (!found and std.mem.startsWith(u8, text[pos..], suffix)) {
                total = std.math.add(u64, total, std.math.mul(u64, amount, size) catch return null) catch return null;
                pos += suffix.len;
                found = true;
            }
        }
        if (!found) return null;
    }
    return if (total == 0) null else total;
}

pub fn binSigned(ns: i128, every_ns: u64, origin_ns: i128) ?i128 {
    if (every_ns == 0) return null;
    const delta = std.math.sub(i128, ns, origin_ns) catch return null;
    const offset = std.math.mul(i128, @divFloor(delta, every_ns), every_ns) catch return null;
    return std.math.add(i128, origin_ns, offset) catch null;
}

test "fixed temporal bins preserve offsets precision and floor before origin" {
    const a = parseRfc3339ToSignedNs("2026-11-06T12:07:00.000000001+01:00").?;
    const origin = parseRfc3339ToSignedNs("2026-11-06T11:02:00Z").?;
    try std.testing.expectEqual(origin + 5 * std.time.ns_per_min, binSigned(a, durationNs("5m").?, origin).?);
    try std.testing.expectEqual(@as(i128, -10), binSigned(-1, 10, 0).?);
    try std.testing.expectEqual(@as(u64, 90 * std.time.ns_per_min), durationNs("1h30m").?);
    for ([_][]const u8{ "", "0s", "-1m", "1M", "1.5s", "18446744073709551615w" }) |text| try std.testing.expect(durationNs(text) == null);
}

test "time series signed datetime parts and calendar bounds agree before epoch" {
    const ns = parseRfc3339ToSignedNs("1969-12-31T23:59:59.999999999Z").?;
    try std.testing.expectEqual(@as(f64, 1969), partSigned(ns, .year));
    try std.testing.expectEqual(@as(f64, 23), partSigned(ns, .hour));
    try std.testing.expectApproxEqAbs(@as(f64, -0.000000001), partSigned(ns, .epoch), 1e-15);
    try std.testing.expectEqual(parseRfc3339ToSignedNs("1969-10-01T00:00:00Z").?, truncateSigned(ns, .quarter).?);
}
