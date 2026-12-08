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

pub fn encode(a: std.mem.Allocator, names: []const []const u8, values: []const []const u8) ![]u8 {
    if (names.len == 0 or names.len != values.len) return error.InvalidProtectedRow;
    var size: usize = magic.len;
    for (names, values) |name, value| {
        if (name.len == 0 or name.len > 63) return error.InvalidProtectedRow;
        if (value.len > std.math.maxInt(u16) or entry_header_len + name.len + value.len > max_bytes - size)
            return error.ProtectedFieldTooLarge;
        size += entry_header_len + name.len + value.len;
    }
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

/// Return borrowed slices in enrollment order. A different name or order
/// must fail so a payload prepared for another schema cannot redirect data.
pub fn decode(frame: []const u8, names: []const []const u8, values: [][]const u8) !void {
    if (frame.len > max_bytes) return error.ProtectedFieldTooLarge;
    if (names.len == 0 or names.len != values.len or !std.mem.startsWith(u8, frame, magic)) return error.InvalidProtectedRow;
    var tail = frame[magic.len..];
    for (names, values) |name, *value| {
        if (name.len == 0 or name.len > 63 or tail.len < entry_header_len or tail[0] != name.len) return error.InvalidProtectedRow;
        const size = std.mem.readInt(u16, tail[1..3], .big);
        tail = tail[entry_header_len..];
        const end = name.len + size;
        if (end > tail.len or !std.mem.eql(u8, tail[0..name.len], name)) return error.InvalidProtectedRow;
        value.* = tail[name.len..end];
        tail = tail[end..];
    }
    if (tail.len != 0) return error.InvalidProtectedRow;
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
