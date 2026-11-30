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

//! Render numeric formats independently of column width. Layout fill and color
//! do not change the cell's textual value. Unrecognized directives are reported
//! by the caller and never change the stored numeric scalar.
const std = @import("std");
const A = std.mem.Allocator;

fn section(format: []const u8, number: f64) ?struct { pattern: []const u8, signed: bool } {
    var sections: [4][]const u8 = undefined;
    var count: usize = 0;
    var start: usize = 0;
    var quote = false;
    var i: usize = 0;
    while (i <= format.len) : (i += 1) {
        if (i < format.len) switch (format[i]) {
            '"' => quote = !quote,
            '\\', '_', '*' => if (!quote) {
                i += 1;
                if (i == format.len) return null;
                continue;
            },
            else => {},
        };
        if (i < format.len and (quote or format[i] != ';')) continue;
        if (quote or count == 4) return null;
        sections[count] = format[start..i];
        count += 1;
        start = i + 1;
    }
    const index: usize = if (number < 0 and count >= 2) 1 else if (number == 0 and count >= 3) 2 else 0;
    return .{ .pattern = sections[index], .signed = number < 0 and count == 1 };
}

pub fn display(a: A, fmt: []const u8, number: f64) !?[]const u8 {
    if (!std.math.isFinite(number)) return null;
    const selected = section(fmt, number) orelse return null;
    var prefix: std.Io.Writer.Allocating = .init(a);
    var suffix: std.Io.Writer.Allocating = .init(a);
    var literals = &prefix.writer;
    if (selected.signed) try literals.writeByte('-');
    const pattern = selected.pattern;
    var digits: ?[]const u8 = null;
    var percent = false;
    var i: usize = 0;
    while (i < pattern.len) {
        const c = pattern[i];
        i += 1;
        switch (c) {
            '#', '0', '.', ',' => {
                if (digits != null) return null;
                const start = i - 1;
                while (i < pattern.len and std.mem.indexOfScalar(u8, "#0.,", pattern[i]) != null) i += 1;
                digits = pattern[start..i];
                literals = &suffix.writer;
            },
            '"' => {
                const end = std.mem.indexOfScalarPos(u8, pattern, i, '"') orelse return null;
                try literals.writeAll(pattern[i..end]);
                i = end + 1;
            },
            '\\', '_', '*' => {
                if (i == pattern.len) return null;
                if (c == '\\') try literals.writeByte(pattern[i]);
                i += 1;
            },
            '[' => {
                const end = std.mem.indexOfScalarPos(u8, pattern, i, ']') orelse return null;
                const directive = pattern[i..end];
                if (directive.len > 0 and directive[0] == '$') {
                    const stop = std.mem.indexOfScalar(u8, directive, '-') orelse directive.len;
                    try literals.writeAll(directive[1..stop]);
                } else {
                    const colors = [_][]const u8{ "Black", "Blue", "Cyan", "Green", "Magenta", "Red", "White", "Yellow" };
                    for (colors) |name| {
                        if (std.ascii.eqlIgnoreCase(name, directive)) break;
                    } else return null;
                }
                i = end + 1;
            },
            '%' => {
                if (percent) return null;
                percent = true;
                try literals.writeByte(c);
            },
            '$', '+', '-', '(', ')', ' ', 128...255 => try literals.writeByte(c),
            else => return null,
        }
    }
    const mask = digits orelse return if (selected.signed) null else prefix.written();
    const point = std.mem.indexOfScalar(u8, mask, '.') orelse mask.len;
    const integer = mask[0..point];
    const grouped = std.mem.indexOfScalar(u8, integer, ',') != null;
    if (integer.len == 0 or integer[integer.len - 1] == ',' or integer.len > 255) return null;
    const fraction = if (point < mask.len) mask[point + 1 ..] else "";
    if (fraction.len > 15 or std.mem.indexOfNone(u8, fraction, "0#") != null) return null;
    const min_decimals = std.mem.trimEnd(u8, fraction, "#").len;
    if (!std.mem.allEqual(u8, fraction[0..min_decimals], '0')) return null;
    const min_digits = std.mem.count(u8, integer, "0");
    const magnitude = @abs(number) * (if (percent) @as(f64, 100) else 1);
    if (!std.math.isFinite(magnitude)) return null;
    var rounded: std.Io.Writer.Allocating = .init(a);
    try rounded.writer.printFloat(magnitude, .{ .mode = .decimal, .precision = fraction.len });
    const value = rounded.written();
    const split = std.mem.indexOfScalar(u8, value, '.') orelse value.len;
    const whole = if (min_digits == 0 and std.mem.eql(u8, value[0..split], "0")) "" else value[0..split];
    const width = @max(min_digits, whole.len);
    for (0..width) |j| {
        if (grouped and j > 0 and (width - j) % 3 == 0) try prefix.writer.writeByte(',');
        try prefix.writer.writeByte(if (j < width - whole.len) '0' else whole[j - (width - whole.len)]);
    }
    if (split < value.len) {
        const decimals = value[split + 1 ..];
        const kept = @max(min_decimals, std.mem.trimEnd(u8, decimals, "0").len);
        if (kept > 0) {
            try prefix.writer.writeByte('.');
            try prefix.writer.writeAll(decimals[0..kept]);
        }
    }
    try prefix.writer.writeAll(suffix.written());
    return prefix.written();
}

test "currency, negative sections, zero labels, decimals and quoted units" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fmt = "\"$\"#,##0.00;[Red](\"$\"#,##0.00);\"none\"";
    try std.testing.expectEqualStrings("$1,234.50", (try display(a, fmt, 1234.5)).?);
    try std.testing.expectEqualStrings("($1,234.50)", (try display(a, fmt, -1234.5)).?);
    try std.testing.expectEqualStrings("none", (try display(a, fmt, 0)).?);
    try std.testing.expectEqualStrings("12.5%", (try display(a, "0.##%", 0.125)).?);
    try std.testing.expectEqualStrings("-0012 kg", (try display(a, "0000\" kg\"", -12)).?);
}
