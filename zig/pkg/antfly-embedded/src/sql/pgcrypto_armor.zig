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

//! PostgreSQL pgcrypto symmetric message profiles (RFC 4880).
//! The passphrase controls the value and is independent of database keys.
const std = @import("std");
const Alloc = std.mem.Allocator;
const Context = @import("numeric/value.zig").Context;
const Array = @import("array/value.zig").Value;
const Crc = std.hash.crc.@"CRC-24/OPENPGP";
const b64 = std.base64.standard;

const begin = "-----BEGIN PGP MESSAGE-----\n";
const end = "-----END PGP MESSAGE-----\n";
const line_bytes = 57;
const whitespace = " \t\r\n";
// PostgreSQL also accepts VT and FF at the checksum boundary and in
// trailing whitespace. Neither belongs to the Base64 whitespace set.
const checksum_whitespace = whitespace ++ "\x0b\x0c";

pub const Headers = struct {
    keys: *const Array,
    values: *const Array,

    fn validate(self: Headers) !usize {
        const count = self.keys.cardinality();
        if (self.keys.dimensions.len > 1 or self.values.dimensions.len > 1 or count != self.values.cardinality())
            return error.SqlArraySubscriptError;
        if (self.keys.element_type != .text or self.values.element_type != .text)
            return error.SqlUndefinedFunction;
        return count;
    }

    fn part(array: *const Array, index: usize) ![]const u8 {
        const value = array.flatCell(index);
        if (value.sql_null) return error.SqlNullValueNotAllowed;
        if (value.value != .string) return error.SqlTypeMismatch;
        return value.value.string;
    }
};

fn add(left: usize, right: usize, max_bytes: usize) !usize {
    const n = std.math.add(usize, left, right) catch return error.SqlProgramLimitExceeded;
    if (n > max_bytes) return error.SqlProgramLimitExceeded;
    return n;
}

fn validateHeader(part: enum { key, value }, bytes: []const u8, work: *Context) !void {
    try work.charge(1 + bytes.len / 64);
    for (bytes, 0..) |byte, i| {
        if (i % 4096 == 0) try work.pollCheckpoint(@min(bytes.len - i, 4096));
        // pgp_armor_headers splits on the first colon-space. A key
        // containing that delimiter would round-trip as a different key.
        if (part == .key and byte == ' ' and i != 0 and bytes[i - 1] == ':') return error.InvalidPgpArmorHeader;
        if (byte == 0 or byte == '\n' or !std.ascii.isAscii(byte)) return error.InvalidPgpArmorHeader;
    }
}

test "pgcrypto armor rejects a header separator only inside keys" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    for ([_][]const u8{ ": ", "Comment: hidden", "a:b: ", "x" ++ @as([4094]u8, @splat('a')) ++ ": x" }) |bytes| {
        try std.testing.expectError(error.InvalidPgpArmorHeader, validateHeader(.key, bytes, &work));
        try validateHeader(.value, bytes, &work);
    }
    for ([_][]const u8{ "", "A:B", "A:", "A:\tB" }) |key| try validateHeader(.key, key, &work);
}

pub fn encode(a: Alloc, data: []const u8, headers: ?Headers, max_bytes: usize, work: *Context) ![]u8 {
    const groups = std.math.divCeil(usize, data.len, 3) catch unreachable;
    const base64_len = std.math.mul(usize, groups, 4) catch return error.SqlProgramLimitExceeded;
    const lines = std.math.divCeil(usize, data.len, line_bytes) catch unreachable;
    var size = try add(begin.len + end.len + 1 + 6, base64_len, max_bytes);
    size = try add(size, lines, max_bytes);
    const count = if (headers) |h| try h.validate() else 0;
    for (0..count) |i| {
        const key = try Headers.part(headers.?.keys, i);
        const value = try Headers.part(headers.?.values, i);
        try validateHeader(.key, key, work);
        try validateHeader(.value, value, work);
        size = try add(size, key.len, max_bytes);
        size = try add(size, value.len, max_bytes);
        size = try add(size, 3, max_bytes);
    }
    try work.charge(1 + data.len / 64);
    const result = try a.alloc(u8, size);
    errdefer {
        std.crypto.secureZero(u8, result);
        a.free(result);
    }
    var writer = std.Io.Writer.fixed(result);
    try writer.writeAll(begin);
    for (0..count) |i| {
        try writer.writeAll((try Headers.part(headers.?.keys, i)));
        try writer.writeAll(": ");
        try writer.writeAll((try Headers.part(headers.?.values, i)));
        try writer.writeByte('\n');
    }
    try writer.writeByte('\n');
    var crc = Crc.init();
    var rest = data;
    var line: [76]u8 = undefined;
    defer std.crypto.secureZero(u8, &line);
    while (rest.len != 0) {
        const n = @min(rest.len, line_bytes);
        try work.pollCheckpoint(n);
        const part = rest[0..n];
        try writer.writeAll(b64.Encoder.encode(&line, part));
        try writer.writeByte('\n');
        crc.update(part);
        rest = rest[n..];
    }
    var digest: [3]u8 = undefined;
    std.mem.writeInt(u24, &digest, crc.final(), .big);
    try writer.writeByte('=');
    try writer.writeAll(b64.Encoder.encode(&line, &digest));
    try writer.writeByte('\n');
    try writer.writeAll(end);
    std.debug.assert(writer.end == size);
    return result;
}

fn nextLine(lines: *std.mem.SplitIterator(u8, .scalar)) ?[]const u8 {
    const line = lines.next() orelse return null;
    return if (std.mem.endsWith(u8, line, "\r")) line[0 .. line.len - 1] else line;
}

// pgcrypto accepts a label immediately after BEGIN or END, even an
// empty one. The first dash starts the five-byte terminator. Reject a
// malformed boundary before consuming headers or looking for a later one.
fn delimiter(line: []const u8, prefix: []const u8, work: *Context) !bool {
    if (!std.mem.startsWith(u8, line, prefix)) return false;
    const rest = line[prefix.len .. std.mem.indexOfScalar(u8, line, '\r') orelse line.len];
    if (!std.mem.endsWith(u8, rest, "-----")) return error.InvalidPgpArmor;
    const label = rest[0 .. rest.len - 5];
    for (label, 0..) |byte, i| {
        if (i % 4096 == 0) try work.pollCheckpoint(@min(label.len - i, 4096));
        if (byte < ' ' or byte == '-') return error.InvalidPgpArmor;
    }
    return true;
}

// A bare CR can end the BEGIN boundary before the first header.
// Keep the remainder of that physical line, including another CR if
// it separates the payload. Header values still use LF or CRLF.
fn afterBegin(armored: []const u8, work: *Context) !std.mem.SplitIterator(u8, .scalar) {
    var lines = std.mem.splitScalar(u8, armored, '\n');
    while (true) {
        const remaining = lines.rest();
        const line = lines.next() orelse return error.InvalidPgpArmor;
        try work.pollCheckpoint(line.len + 1);
        if (!try delimiter(line, "-----BEGIN", work)) continue;
        const cr = std.mem.indexOfScalar(u8, line, '\r') orelse return lines;
        if (cr + 1 == line.len) return lines;
        return std.mem.splitScalar(u8, remaining[cr + 1 ..], '\n');
    }
}

// PostgreSQL ends headers when the next line starts with CR or LF.
// Leave that separator in the payload. A bare CR can be immediately
// followed by Base64 on the same line, including after mail conversion.
fn atPayload(lines: *std.mem.SplitIterator(u8, .scalar)) bool {
    const rest = lines.rest();
    return rest.len != 0 and (rest[0] == '\r' or rest[0] == '\n');
}

/// PostgreSQL reads envelope metadata without checking the encoded message
/// or its CRC. Validate every header before exposing rows, even under LIMIT.
/// The iterator borrows the input, preserving order and duplicate labels.
pub const HeaderIterator = struct {
    lines: std.mem.SplitIterator(u8, .scalar),
    remaining: usize,

    pub fn init(armored: []const u8, work: *Context) !HeaderIterator {
        try work.charge(1 + armored.len / 64);
        var lines = try afterBegin(armored, work);
        var headers: HeaderIterator = .{ .lines = lines, .remaining = 0 };
        while (!atPayload(&lines)) {
            const line = nextLine(&lines) orelse return error.InvalidPgpArmor;
            try work.pollCheckpoint(line.len + 1);
            if (std.mem.indexOf(u8, line, ": ") == null) return error.InvalidPgpArmor;
            headers.remaining += 1;
        }
        while (nextLine(&lines)) |line| {
            try work.pollCheckpoint(line.len + 1);
            if (try delimiter(line, "-----END", work)) return headers;
        }
        return error.InvalidPgpArmor;
    }

    pub fn next(self: *HeaderIterator) ?struct { key: []const u8, value: []const u8 } {
        if (self.remaining == 0) return null;
        self.remaining -= 1;
        const line = nextLine(&self.lines).?;
        const separator = std.mem.indexOf(u8, line, ": ").?;
        return .{ .key = line[0..separator], .value = line[separator + 2 ..] };
    }
};

test "pgcrypto armor headers preserve repeated labels and ignore the checksum" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var it = try HeaderIterator.init("mail\n" ++ begin ++ "Comment: \r\nComment: a: b\r\n\r\n=AAAA\n" ++ end, &work);
    try std.testing.expectEqualStrings("", it.next().?.value);
    const second = it.next().?;
    try std.testing.expectEqualStrings("Comment", second.key);
    try std.testing.expectEqualStrings("a: b", second.value);
    try std.testing.expect(it.next() == null);
    try std.testing.expectError(error.InvalidPgpArmor, HeaderIterator.init(begin ++ "Comment: yes\nVersion:bad\n\n" ++ end, &work));
    try std.testing.expectError(error.InvalidPgpArmor, HeaderIterator.init(begin ++ "Version: v\n\n", &work));
}

pub fn decode(a: Alloc, armored: []const u8, max_bytes: usize, work: *Context) ![]u8 {
    try work.charge(1 + armored.len / 64);
    var lines = try afterBegin(armored, work);
    // PostgreSQL dearmor skips the envelope up to the blank line.
    // Only pgp_armor_headers interprets and validates individual labels.
    while (!atPayload(&lines)) {
        const line = nextLine(&lines) orelse return error.InvalidPgpArmor;
        try work.pollCheckpoint(line.len + 1);
    }

    const body = lines.rest();
    var end_offset: usize = undefined;
    var digest: [3]u8 = undefined;
    var chars: usize = 0;
    var padding: usize = 0;
    // Mail reflow can split Base64 padding across lines or put the CRC
    // on the last payload line. Only a whitespace-separated '=' after
    // a complete quartet can begin the checksum. Keep the original body
    // slice for the bounded decoder so reflow needs no temporary copy.
    payload: while (true) {
        const start = body.len - lines.rest().len;
        const line = nextLine(&lines) orelse return error.InvalidPgpArmor;
        try work.pollCheckpoint(1);
        for (line, 0..) |byte, i| {
            if (i % 4096 == 0) try work.pollCheckpoint(@min(line.len - i, 4096));
            if (std.mem.indexOfScalar(u8, whitespace, byte) != null) continue;
            // A page break can separate the last quartet from its CRC.
            // Exclude only that one byte from the Base64 input and keep
            // rejecting breaks within a quartet or within the CRC itself.
            const page_break = byte == '\x0b' or byte == '\x0c';
            if (page_break and (chars % 4 != 0 or i + 1 == line.len or line[i + 1] != '=')) return error.InvalidPgpArmor;
            const marker = byte == '=' and chars % 4 == 0 and (i == 0 or std.mem.indexOfScalar(u8, whitespace, line[i - 1]) != null);
            if (page_break or marker) {
                const checksum = if (page_break) line[i + 2 ..] else line[i + 1 ..];
                if (checksum.len < 4) return error.InvalidPgpArmor;
                b64.Decoder.decode(&digest, checksum[0..4]) catch return error.InvalidPgpArmor;
                for (checksum[4..], 0..) |tail, j| {
                    if (j % 4096 == 0) try work.pollCheckpoint(@min(checksum.len - 4 - j, 4096));
                    if (std.mem.indexOfScalar(u8, checksum_whitespace, tail) == null) return error.InvalidPgpArmor;
                }
                end_offset = start + i;
                break :payload;
            }
            chars += 1;
            if (byte == '=') padding += 1;
        }
    }
    while (nextLine(&lines)) |line| {
        try work.pollCheckpoint(line.len + 1);
        if (try delimiter(line, "-----END", work)) break;
        if (std.mem.trim(u8, line, checksum_whitespace).len != 0) return error.InvalidPgpArmor;
    } else return error.InvalidPgpArmor;
    if (chars % 4 != 0 or padding > 2)
        return error.InvalidPgpArmor;
    const size = std.math.sub(usize, chars / 4 * 3, padding) catch return error.InvalidPgpArmor;
    if (size > max_bytes) return error.SqlProgramLimitExceeded;
    const result = try a.alloc(u8, size);
    errdefer {
        std.crypto.secureZero(u8, result);
        a.free(result);
    }
    const decoder = comptime b64.decoderWithIgnore(whitespace);
    const written = decoder.decode(result, body[0..end_offset]) catch return error.InvalidPgpArmor;
    if (written != size or Crc.hash(result) != std.mem.readInt(u24, &digest, .big))
        return error.InvalidPgpArmor;
    return result;
}

test "pgcrypto ASCII armor matches PostgreSQL and checks the checksum" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const armored = try encode(a, "abc", null, 256, &work);
    defer a.free(armored);
    try std.testing.expectEqualStrings(begin ++ "\nYWJj\n=uhx7\n" ++ end, armored);
    const decoded = try decode(a, armored, 3, &work);
    defer a.free(decoded);
    try std.testing.expectEqualStrings("abc", decoded);

    const empty = try encode(a, "", null, 256, &work);
    defer a.free(empty);
    try std.testing.expectEqualStrings(begin ++ "\n=twTO\n" ++ end, empty);
    const decoded_empty = try decode(a, empty, 0, &work);
    defer a.free(decoded_empty);
    try std.testing.expectEqual(@as(usize, 0), decoded_empty.len);

    const imported = "export\r\n-----BEGIN PGP MESSAGE-----\r\nComment: PgCrypto\r\n\r\nYW Jj\r\n=uhx7\r\n-----END PGP MESSAGE-----\r\n";
    const imported_bytes = try decode(a, imported, 3, &work);
    defer a.free(imported_bytes);
    try std.testing.expectEqualStrings("abc", imported_bytes);
    try std.testing.expectError(error.InvalidPgpArmor, decode(a, begin ++ "\nYWJk\n=uhx7\n" ++ end, 10, &work));
    try std.testing.expectError(error.InvalidPgpArmor, decode(a, begin ++ "\nYWJj\n=AAAAuhx7\n" ++ end, 10, &work));
    try std.testing.expectError(error.InvalidPgpArmor, decode(a, begin ++ "\nYWJj\n" ++ end, 10, &work));
    try std.testing.expectError(error.SqlProgramLimitExceeded, decode(a, armored, 2, &work));
    try std.testing.expectError(error.SqlProgramLimitExceeded, encode(a, "abc", null, 8, &work));
}

test "pgcrypto dearmor skips opaque header lines and accepts whitespace around the CRC" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const folded = begin ++ "Comment: mail\r\n continuation\r\n\r\nYWJj\r\n \t=uhx7 \r\n\r\n" ++ end;
    const bytes = try decode(a, folded, 3, &work);
    defer a.free(bytes);
    try std.testing.expectEqualStrings("abc", bytes);
    try std.testing.expectError(error.InvalidPgpArmor, HeaderIterator.init(folded, &work));
    for ([_][]const u8{ " =AAAA ", "=uhx7\n=uhx7", "=u hx7" }) |bad| {
        const input = try std.mem.concat(a, u8, &.{ begin, "\nYWJj\n", bad, "\n", end });
        defer a.free(input);
        try std.testing.expectError(error.InvalidPgpArmor, decode(a, input, 3, &work));
    }
}

test "pgcrypto armor recognizes PostgreSQL bare CR payload separators" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const header = begin ++ "Comment: mail\n";
    const payload = "YWJj\n=uhx7\n" ++ end;
    for ([_][]const u8{ header ++ "\r" ++ payload, header ++ "\r\r\n" ++ payload }) |input| {
        var it = try HeaderIterator.init(input, &work);
        try std.testing.expectEqualStrings("mail", it.next().?.value);
        try std.testing.expect(it.next() == null);
        const bytes = try decode(a, input, 3, &work);
        defer a.free(bytes);
        try std.testing.expectEqualStrings("abc", bytes);
        try std.testing.expectError(error.SqlProgramLimitExceeded, decode(a, input, 2, &work));
    }
    // After CR a header-like line is payload and must not be skipped.
    const invalid = header ++ "\rIgnored: text\n\n" ++ payload;
    const parsed = try HeaderIterator.init(invalid, &work);
    try std.testing.expectEqual(@as(usize, 1), parsed.remaining);
    try std.testing.expectError(error.InvalidPgpArmor, decode(a, invalid, 64, &work));
    try std.testing.expectError(error.InvalidPgpArmor, decode(a, header ++ "\rYWJj\n=AAAA\n" ++ end, 3, &work));
}

test "pgcrypto dearmor accepts PostgreSQL reflowed payload padding and checksums" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    for ([_]struct { []const u8, []const u8 }{
        .{ "YQ== =8lcT", "a" },
        .{ "YQ== =8lcT" ++ @as([8192]u8, @splat(' ')), "a" },
        .{ "YQ\n==\n=8lcT", "a" },
        .{ "YQ=\n=\n=8lcT", "a" },
        .{ "YQ = = =8lcT", "a" },
        .{ "YWI=\t=oRot", "ab" },
        .{ "YQ==\x0b=8lcT", "a" },
        .{ "YWI=\x0c=oRot\x0b\x0c", "ab" },
        .{ "YWJj\n\x0b=uhx7\n\x0c", "abc" },
        .{ "YWJj \r\t=uhx7\t", "abc" },
    }) |case| {
        const input = try std.mem.concat(a, u8, &.{ begin, "\n", case[0], "\n", end });
        defer a.free(input);
        const decoded = try decode(a, input, case[1].len, &work);
        defer a.free(decoded);
        try std.testing.expectEqualStrings(case[1], decoded);
        try std.testing.expectError(error.SqlProgramLimitExceeded, decode(a, input, case[1].len - 1, &work));
    }
    for ([_][]const u8{
        "YWJj=uhx7",      "YQ===8lcT",      "YWJj =uhx8",    "YWJj =uhx7\n=uhx7", "YWJj = uhx7", "YQ =8lcT",
        "Y\x0cWJj =uhx7", "YWJj\x0b =uhx7", "YWJj\x0c=uhx8", "YWJj =uh\x0bx7",    "YWJj\x0c=",
    }) |bad| {
        const input = try std.mem.concat(a, u8, &.{ begin, "\n", bad, "\n", end });
        defer a.free(input);
        try std.testing.expectError(error.InvalidPgpArmor, decode(a, input, 3, &work));
    }
}

test "pgcrypto compact armor boundaries share validation across headers and dearmor" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const body = "-----\r\nComment: ok\r\n\r\nYWJj\r\n=uhx7\r\n-----END";
    inline for (.{ "", "PGP MESSAGE", "PGP MESSAGE, PART 1/2", "雪" }) |label| {
        const message = "-----BEGIN" ++ label ++ body ++ label ++ "-----";
        var headers = try HeaderIterator.init(message, &work);
        try std.testing.expectEqualStrings("ok", headers.next().?.value);
        try std.testing.expect(headers.next() == null);
        const bytes = try decode(a, message, 3, &work);
        defer a.free(bytes);
        try std.testing.expectEqualStrings("abc", bytes);
    }
    for ([_][]const u8{
        "-----BEGIN PGP-MESSAGE" ++ body ++ "-----",
        "-----BEGIN" ++ body ++ " PGP\tMESSAGE-----",
        "-----BEGIN" ++ body ++ "------",
        "-----BEGIN x-----text\n-----BEGIN" ++ body ++ "-----",
    }) |message| {
        try std.testing.expectError(error.InvalidPgpArmor, HeaderIterator.init(message, &work));
        try std.testing.expectError(error.InvalidPgpArmor, decode(a, message, 3, &work));
    }
}

test "pgcrypto armor accepts CR terminated boundaries without discarding the first header" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const prefix = "mail\n-----BEGIN PGP MESSAGE-----\r";
    const payload = "YWJj\n=uhx7\n-----END PGP MESSAGE-----\rtrailer";
    const message = prefix ++ "Comment: first\n\n" ++ payload;
    var headers = try HeaderIterator.init(message, &work);
    try std.testing.expectEqualStrings("first", headers.next().?.value);
    try std.testing.expect(headers.next() == null);
    for ([_][]const u8{ message, prefix ++ "\r\n" ++ payload }) |input| {
        const decoded = try decode(a, input, 3, &work);
        defer a.free(decoded);
        try std.testing.expectEqualStrings("abc", decoded);
    }
    try std.testing.expectError(error.InvalidPgpArmor, HeaderIterator.init(prefix ++ "malformed\n\n" ++ payload, &work));
    try std.testing.expectError(error.InvalidPgpArmor, decode(a, prefix ++ "\rComment: first\n\n" ++ payload, 3, &work));
}
