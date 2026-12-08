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

//! Ordered row commands for a single enrolled managed Raft cohort.
const std = @import("std");
const ByteRange = @import("antfly_local_sources").storage_byte_range.ByteRange;

const magic = "AFMLROW1";
const header_len = magic.len + 32 + 8 + 1 + 2;
const mutation_header_len = 2 + 4 + 4;
const deleted = std.math.maxInt(u32);
pub const max_rows = 1024;
pub const max_document = 256 * 1024;
pub const max_private_value = 64 * 1024;
pub const projection_prefix = "\x00managed-row-digest:";
pub const projection_bytes = projection_prefix.len + 32;
pub const max_bytes = 16 * 1024 * 1024;

pub const Kind = enum(u8) { document = 1, relational = 2 };
pub const Row = struct {
    key: []const u8,
    json: ?[]const u8,
    private: []const u8 = "",
};

pub const Command = struct {
    cohort_digest: [32]u8,
    committed_at_ns: i64,
    kind: Kind,
    count: u16,
    encoded_rows: []const u8,

    pub fn iterator(self: Command) Iterator {
        return .{ .bytes = self.encoded_rows, .count = self.count };
    }

    pub fn requireOwner(self: Command, cohort_digest: [32]u8, kind: Kind) !void {
        if (self.kind != kind or !std.crypto.timing_safe.eql([32]u8, self.cohort_digest, cohort_digest))
            return error.InvalidManagedApplyIdentity;
    }
};

pub const Iterator = struct {
    bytes: []const u8,
    count: u16,

    pub fn next(self: *Iterator) !?Row {
        if (self.count == 0) {
            if (self.bytes.len != 0) return error.InvalidManagedRowCommand;
            return null;
        }
        if (self.bytes.len < mutation_header_len) return error.InvalidManagedRowCommand;
        const key_len = std.mem.readInt(u16, self.bytes[0..2], .big);
        const json_len = std.mem.readInt(u32, self.bytes[2..6], .big);
        const private_len = std.mem.readInt(u32, self.bytes[6..10], .big);
        if (key_len == 0 or key_len > 1024 or (json_len != deleted and json_len > max_document) or
            private_len > max_private_value or (json_len == deleted and private_len != 0))
            return error.InvalidManagedRowCommand;
        const json_end: usize = @as(usize, key_len) + if (json_len == deleted) @as(usize, 0) else json_len;
        const row_end = json_end + private_len;
        const body = self.bytes[mutation_header_len..];
        if (row_end > body.len) return error.InvalidManagedRowCommand;
        self.count -= 1;
        self.bytes = body[row_end..];
        return .{
            .key = body[0..key_len],
            .json = if (json_len == deleted) null else body[key_len..json_end],
            .private = body[json_end..row_end],
        };
    }
};

pub fn looksLike(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, magic);
}

pub fn decode(bytes: []const u8) !Command {
    return decodeBounded(bytes, null);
}

pub fn decodeBounded(bytes: []const u8, bounds: ?ByteRange) !Command {
    if (bytes.len < header_len or bytes.len > max_bytes or !looksLike(bytes)) return error.InvalidManagedRowCommand;
    const binding = bytes[magic.len..][0..32].*;
    const time = std.mem.readInt(i64, bytes[magic.len + 32 ..][0..8], .big);
    const kind = std.enums.fromInt(Kind, bytes[header_len - 3]) orelse return error.InvalidManagedRowCommand;
    const count = std.mem.readInt(u16, bytes[header_len - 2 ..][0..2], .big);
    if (time <= 0 or count == 0 or count > max_rows or std.mem.allEqual(u8, &binding, 0)) return error.InvalidManagedRowCommand;
    const result: Command = .{ .cohort_digest = binding, .committed_at_ns = time, .kind = kind, .count = count, .encoded_rows = bytes[header_len..] };
    var rows = result.iterator();
    while (try rows.next()) |row| {
        if (row.key[0] == 0 or (kind == .document and row.private.len != 0)) return error.InvalidManagedRowCommand;
        if (bounds) |range| if (!range.contains(row.key)) return error.ManagedRowOutsideRange;
    }
    return result;
}

pub fn encode(a: std.mem.Allocator, digest: [32]u8, time: i64, kind: Kind, rows: []const Row) ![]u8 {
    if (rows.len == 0 or rows.len > max_rows) return error.InvalidManagedRowCommand;
    var size: usize = header_len;
    for (rows) |row| {
        const json_len = if (row.json) |json| json.len else 0;
        if (row.key.len == 0 or row.key.len > 1024 or json_len > max_document or row.private.len > max_private_value)
            return error.InvalidManagedRowCommand;
        size += mutation_header_len + row.key.len + json_len + row.private.len;
        if (size > max_bytes) return error.InvalidManagedRowCommand;
    }
    const output = try a.alloc(u8, size);
    errdefer {
        std.crypto.secureZero(u8, output);
        a.free(output);
    }
    @memcpy(output[0..magic.len], magic);
    output[magic.len..][0..32].* = digest;
    std.mem.writeInt(i64, output[magic.len + 32 ..][0..8], time, .big);
    output[header_len - 3] = @backingInt(kind);
    std.mem.writeInt(u16, output[header_len - 2 ..][0..2], @intCast(rows.len), .big);
    var next = output[header_len..];
    for (rows) |row| {
        const json = row.json orelse "";
        std.mem.writeInt(u16, next[0..2], @intCast(row.key.len), .big);
        std.mem.writeInt(u32, next[2..6], if (row.json != null) @intCast(json.len) else deleted, .big);
        std.mem.writeInt(u32, next[6..10], @intCast(row.private.len), .big);
        next = next[mutation_header_len..];
        @memcpy(next[0..row.key.len], row.key);
        next = next[row.key.len..];
        @memcpy(next[0..json.len], json);
        next = next[json.len..];
        @memcpy(next[0..row.private.len], row.private);
        next = next[row.private.len..];
    }
    _ = try decode(output);
    return output;
}

test "managed row command preserves binary values and fences other cohorts" {
    const a = std.testing.allocator;
    const digest: [32]u8 = @splat(4);
    const encoded = try encode(a, digest, 36, .relational, &.{
        .{ .key = "r\x00key", .json = "{\"visits\":3}", .private = "\x00\xff" },
        .{ .key = "old", .json = null },
    });
    defer a.free(encoded);
    const command = try decode(encoded);
    try command.requireOwner(digest, .relational);
    try std.testing.expectError(error.InvalidManagedApplyIdentity, command.requireOwner(@splat(3), .relational));
    try std.testing.expectError(error.InvalidManagedApplyIdentity, command.requireOwner(digest, .document));
    var rows = command.iterator();
    const first = (try rows.next()).?;
    try std.testing.expectEqualStrings("r\x00key", first.key);
    try std.testing.expectEqualStrings("\x00\xff", first.private);
    try std.testing.expect((try rows.next()).?.json == null);
    try std.testing.expect((try rows.next()) == null);
    try std.testing.expectError(error.InvalidManagedRowCommand, decode(encoded[0 .. encoded.len - 1]));
    try std.testing.expectError(error.InvalidManagedRowCommand, encode(a, digest, 36, .document, &.{.{ .key = "r", .json = "{}", .private = "private" }}));
}
