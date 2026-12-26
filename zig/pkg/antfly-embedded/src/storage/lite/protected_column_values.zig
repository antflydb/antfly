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

//! Binary private projection for a relational policy with a column list.
const std = @import("std");

pub const max_bytes = 64 * 1024;
const magic = "AFPC1";
const entry_header_len = 3;

pub fn requireSize(names: []const []const u8, lengths: []const usize) !void {
    var size: usize = magic.len;
    for (names, lengths) |name, len| size = try addEntry(size, name, len);
}

fn addEntry(size: usize, name: []const u8, len: usize) !usize {
    if (name.len == 0 or name.len > 63) return error.InvalidProtectedRow;
    if (len > std.math.maxInt(u16) or entry_header_len + name.len + len > max_bytes - size)
        return error.ProtectedFieldTooLarge;
    return size + entry_header_len + name.len + len;
}

pub fn encode(a: std.mem.Allocator, names: []const []const u8, values: []const []const u8) ![]u8 {
    if (names.len == 0 or names.len != values.len) return error.InvalidProtectedRow;
    var size: usize = magic.len;
    for (names, values) |name, value| size = try addEntry(size, name, value.len);
    const out = try a.alloc(u8, size);
    @memcpy(out[0..magic.len], magic);
    var at: usize = magic.len;
    for (names, values) |name, value| {
        out[at] = @intCast(name.len);
        std.mem.writeInt(u16, out[at + 1 ..][0..2], @intCast(value.len), .big);
        at += entry_header_len;
        @memcpy(out[at..][0..name.len], name);
        at += name.len;
        @memcpy(out[at..][0..value.len], value);
        at += value.len;
    }
    return out;
}

const Entry = struct { name: []const u8, value: []const u8 };

const Reader = struct {
    tail: []const u8,

    fn init(frame: []const u8) !Reader {
        if (frame.len > max_bytes) return error.ProtectedFieldTooLarge;
        if (!std.mem.startsWith(u8, frame, magic)) return error.InvalidProtectedRow;
        return .{ .tail = frame[magic.len..] };
    }

    fn next(self: *Reader) !?Entry {
        const tail = self.tail;
        if (tail.len == 0) return null;
        if (tail.len < entry_header_len or tail[0] == 0 or tail[0] > 63) return error.InvalidProtectedRow;
        const start = entry_header_len + @as(usize, tail[0]);
        const end = start + std.mem.readInt(u16, tail[1..3], .big);
        if (end > tail.len) return error.InvalidProtectedRow;
        self.tail = tail[end..];
        return .{ .name = tail[entry_header_len..start], .value = tail[start..end] };
    }
};

/// Return borrowed slices in enrollment order. A different name or order
/// must fail so a payload prepared for another schema cannot redirect data.
pub fn decode(frame: []const u8, names: []const []const u8, values: [][]const u8) !void {
    if (names.len == 0 or names.len != values.len) return error.InvalidProtectedRow;
    var reader = try Reader.init(frame);
    for (names, values) |name, *value| {
        const entry = (try reader.next()) orelse return error.InvalidProtectedRow;
        if (!std.mem.eql(u8, name, entry.name)) return error.InvalidProtectedRow;
        value.* = entry.value;
    }
    if (reader.tail.len != 0) return error.InvalidProtectedRow;
}

/// Match a nonempty subset in enrollment order. An omitted cell is distinct
/// from a selected cell whose value has zero bytes.
pub fn decodeSubset(frame: []const u8, names: []const []const u8, values: []?[]const u8) !void {
    if (names.len != values.len) return error.InvalidProtectedRow;
    var reader = try Reader.init(frame);
    var entry = (try reader.next()) orelse return error.InvalidProtectedRow;
    @memset(values, null);
    for (names, values) |name, *value| {
        if (!std.mem.eql(u8, name, entry.name)) continue;
        value.* = entry.value;
        entry = (try reader.next()) orelse return;
    }
    return error.InvalidProtectedRow;
}

test "private column frame binds each binary payload to its name and supports empty bytes" {
    const names: []const []const u8 = &.{ "notes", "attachment" };
    const values: []const []const u8 = &.{ "\x00\xff", "" };
    const frame = try encode(std.testing.allocator, names, values);
    defer std.testing.allocator.free(frame);
    var read: [2][]const u8 = undefined;
    try decode(frame, names, &read);
    for (values, read) |expected, actual| try std.testing.expectEqualSlices(u8, expected, actual);
    try std.testing.expectError(error.InvalidProtectedRow, decode(frame, &.{ "attachment", "notes" }, &read));
    for (0..frame.len) |end| try std.testing.expectError(error.InvalidProtectedRow, decode(frame[0..end], names, &read));
    try std.testing.expectError(error.InvalidProtectedRow, decode(frame, names[0..1], read[0..1]));
}

test "private column replacement preserves omitted values and rejects repeated names" {
    const names: []const []const u8 = &.{ "notes", "attachment" };
    const a = std.testing.allocator;
    const frame = try encode(a, &.{"attachment"}, &.{""});
    defer a.free(frame);
    var cells: [2]?[]const u8 = undefined;
    try decodeSubset(frame, names, &cells);
    try std.testing.expect(cells[0] == null);
    try std.testing.expectEqualStrings("", cells[1].?);
    const malformed = try encode(a, &.{ "attachment", "attachment" }, &.{ "", "" });
    defer a.free(malformed);
    try std.testing.expectError(error.InvalidProtectedRow, decodeSubset(malformed, names, &cells));
}
