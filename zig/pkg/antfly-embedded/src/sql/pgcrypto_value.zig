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

//! The default PostgreSQL pgcrypto symmetric message profile (RFC 4880).
//! The passphrase controls the value and is independent of database keys.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Sha1 = std.crypto.hash.Sha1;
const Context = @import("numeric/value.zig").Context;
const Aes = std.crypto.core.aes.Aes128;

pub const Kind = enum(u8) { text = 't', binary = 'b' };
pub const entropy_size = 25;
const mdc_header = [2]u8{ 0xd3, 20 };

fn consume(input: *[]const u8, n: usize) ![]const u8 {
    if (n > input.len) return error.InvalidPgpMessage;
    const bytes = input.*[0..n];
    input.* = input.*[n..];
    return bytes;
}

const Length = struct {
    n: usize,
    partial: bool = false,

    fn read(input: *[]const u8) !Length {
        const first = (try consume(input, 1))[0];
        if (first < 192) return .{ .n = first };
        if (first < 224) return .{ .n = (@as(usize, first) - 192) * 256 + (try consume(input, 1))[0] + 192 };
        if (first == 255) return .{ .n = std.mem.readInt(u32, (try consume(input, 4))[0..4], .big) };
        return .{ .n = @as(usize, 1) << @intCast(first & 31), .partial = true };
    }
};

fn lengthBytes(n: usize) usize {
    return if (n < 192) 1 else if (n < 8384) 2 else 5;
}

fn writePacketHeader(out: *std.Io.Writer, tag: u6, n: usize) !void {
    try out.writeByte(0xc0 | @as(u8, tag));
    if (n < 192) {
        try out.writeByte(@intCast(n));
    } else if (n < 8384) {
        try out.writeByte(@intCast(192 + ((n - 192) >> 8)));
        try out.writeByte(@truncate(n - 192));
    } else {
        try out.writeByte(255);
        try out.writeInt(u32, @intCast(n), .big);
    }
}

const Packet = struct {
    bytes: []const u8,
    owned: ?[]u8 = null,

    fn deinit(self: Packet, alloc: Allocator) void {
        if (self.owned) |buffer| {
            std.crypto.secureZero(u8, buffer);
            alloc.free(buffer);
        }
    }

    /// Definite-length packets borrow their input. PostgreSQL emits partial
    /// bodies for larger values. Bound the assembled body to the caller's
    /// value limit and reject a partial sequence without a final length.
    fn read(alloc: Allocator, input: *[]const u8, tag: u6, max_bytes: usize) !Packet {
        if ((try consume(input, 1))[0] != 0xc0 | @as(u8, tag)) return error.InvalidPgpMessage;
        var len = try Length.read(input);
        if (len.n > max_bytes) return error.PgpValueTooLarge;
        if (!len.partial) return .{ .bytes = try consume(input, len.n) };
        if (len.n < 512) return error.InvalidPgpMessage;
        // Size in a first pass so realloc never leaves copies of plaintext
        // literal fragments in allocator-owned memory.
        const first = len;
        var scan = input.*;
        var total = len.n;
        while (len.partial) {
            _ = try consume(&scan, len.n);
            len = try Length.read(&scan);
            if (len.n > max_bytes - total) return error.PgpValueTooLarge;
            total += len.n;
        }
        _ = try consume(&scan, len.n);
        const bytes = try alloc.alloc(u8, total);
        len = first;
        var dst: usize = 0;
        var fragment = input.*;
        while (true) {
            @memcpy(bytes[dst..][0..len.n], (consume(&fragment, len.n) catch unreachable));
            dst += len.n;
            if (!len.partial) break;
            len = Length.read(&fragment) catch unreachable;
        }
        input.* = scan;
        return .{ .bytes = bytes, .owned = bytes };
    }
};

// Account compression blocks as work units and poll at bounded intervals,
// including when a single caller-supplied passphrase spans many blocks.
fn hashPart(sha: *Sha1, bytes: []const u8, work: *Context) !void {
    var rest = bytes;
    while (rest.len != 0) {
        const n = @min(rest.len, 4096);
        try work.pollCheckpoint(n);
        sha.update(rest[0..n]);
        rest = rest[n..];
    }
}

fn mdc(bytes: []const u8, out: *[20]u8, work: *Context) !void {
    try work.charge(std.math.divCeil(usize, bytes.len, 64) catch unreachable);
    var sha = Sha1.init(.{});
    defer std.crypto.secureZero(u8, std.mem.asBytes(&sha));
    try hashPart(&sha, bytes, work);
    sha.final(out);
}

fn s2k(password: []const u8, salt: *const [8]u8, code: u8, work: *Context) ![16]u8 {
    const iter_bytes = (@as(usize, 16) + (code & 15)) << @intCast(6 + (code >> 4));
    const period = std.math.add(usize, salt.len, password.len) catch return error.PgpValueTooLarge;
    var remaining = @max(iter_bytes, period);
    try work.charge(std.math.divCeil(usize, remaining, 64) catch unreachable);
    var sha = Sha1.init(.{});
    defer std.crypto.secureZero(u8, std.mem.asBytes(&sha));
    var buffer: [4096]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    if (period <= buffer.len) {
        @memcpy(buffer[0..8], salt);
        @memcpy(buffer[8..period], password);
        const n = buffer.len / period * period;
        var filled = period;
        while (filled < n) {
            const count = @min(filled, n - filled);
            @memcpy(buffer[filled..][0..count], buffer[0..count]);
            filled += count;
        }
        while (remaining != 0) {
            const count = @min(remaining, n);
            try hashPart(&sha, buffer[0..count], work);
            remaining -= count;
        }
    } else while (remaining != 0) {
        const n = @min(remaining, salt.len);
        sha.update(salt[0..n]);
        remaining -= n;
        const m = @min(remaining, password.len);
        try hashPart(&sha, password[0..m], work);
        remaining -= m;
    }
    var digest = sha.finalResult();
    defer std.crypto.secureZero(u8, &digest);
    return digest[0..16].*;
}

/// SEIPD v1 uses full-block CFB with a zero IV and no prefix resynchronization.
fn crypt(comptime decrypting: bool, bytes: []u8, key: [16]u8, work: *Context) !void {
    try work.charge(std.math.divCeil(usize, bytes.len, 16) catch unreachable);
    var cipher = Aes.initEnc(key);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&cipher));
    var feedback: [16]u8 = @splat(0);
    defer std.crypto.secureZero(u8, &feedback);
    var keystream: [16]u8 = undefined;
    defer std.crypto.secureZero(u8, &keystream);
    var remaining = bytes;
    while (remaining.len > 0) {
        if ((bytes.len - remaining.len) % 4096 == 0) try work.poll();
        cipher.encrypt(&keystream, &feedback);
        const n = @min(remaining.len, 16);
        const block = remaining[0..n];
        if (decrypting) @memcpy(feedback[0..n], block);
        for (block, keystream[0..n]) |*byte, mask| byte.* ^= mask;
        if (!decrypting) @memcpy(feedback[0..n], block);
        remaining = remaining[n..];
    }
}

pub fn encrypt(alloc: Allocator, kind: Kind, data: []const u8, password: []const u8, entropy: *const [entropy_size]u8, max_bytes: usize, work: *Context) ![]u8 {
    try work.charge(0);
    if (password.len == 0) return error.PgpEmptyPassphrase;
    if (data.len > std.math.maxInt(u32) - 128 or data.len > max_bytes or password.len > max_bytes) return error.PgpValueTooLarge;
    const literal_len = data.len + 6;
    const encrypted_len = 1 + 18 + 1 + lengthBytes(literal_len) + literal_len + 22;
    const total = 15 + 1 + lengthBytes(encrypted_len) + encrypted_len;
    if (total > max_bytes) return error.PgpValueTooLarge;
    const out = try alloc.alloc(u8, total);
    errdefer {
        std.crypto.secureZero(u8, out);
        alloc.free(out);
    }
    var writer: std.Io.Writer = .fixed(out);
    const salt = entropy[16..24];
    const code = 96 + (entropy[24] & 31);
    try writePacketHeader(&writer, 3, 13);
    try writer.writeAll(&.{ 4, 7, 3, 2 });
    try writer.writeAll(salt);
    try writer.writeByte(code);
    try writePacketHeader(&writer, 18, encrypted_len);
    try writer.writeByte(1);
    const start = writer.end;
    try writer.writeAll(entropy[0..16]);
    try writer.writeAll(entropy[14..16]);
    try writePacketHeader(&writer, 11, literal_len);
    try writer.writeByte(@backingInt(kind));
    try writer.writeAll(&.{ 0, 0, 0, 0, 0 });
    try writer.writeAll(data);
    try writer.writeAll(&mdc_header);
    var digest: [20]u8 = undefined;
    defer std.crypto.secureZero(u8, &digest);
    try mdc(out[start..writer.end], &digest, work);
    try writer.writeAll(&digest);
    var key = try s2k(password, salt, code, work);
    defer std.crypto.secureZero(u8, &key);
    try crypt(false, out[start..], key, work);
    return out;
}

pub fn decrypt(alloc: Allocator, requested: Kind, ciphertext: []const u8, password: []const u8, max_bytes: usize, work: *Context) ![]u8 {
    try work.charge(0);
    if (password.len == 0) return error.PgpEmptyPassphrase;
    if (ciphertext.len > max_bytes or password.len > max_bytes) return error.PgpValueTooLarge;
    var input = ciphertext;
    const session = try Packet.read(alloc, &input, 3, 13);
    defer session.deinit(alloc);
    if (session.bytes.len != 13 or !std.mem.eql(u8, session.bytes[0..4], &.{ 4, 7, 3, 2 })) return error.UnsupportedPgpProfile;
    const packet = try Packet.read(alloc, &input, 18, max_bytes);
    defer packet.deinit(alloc);
    if (input.len != 0 or packet.bytes.len < 1 + 18 + 22 or packet.bytes[0] != 1) return error.InvalidPgpMessage;
    var key = try s2k(password, session.bytes[4..12], session.bytes[12], work);
    defer std.crypto.secureZero(u8, &key);
    const plain = try alloc.dupe(u8, packet.bytes[1..]);
    defer {
        std.crypto.secureZero(u8, plain);
        alloc.free(plain);
    }
    try crypt(true, plain, key, work);
    const end = plain.len - 20;
    var digest: [20]u8 = undefined;
    defer std.crypto.secureZero(u8, &digest);
    try mdc(plain[0..end], &digest, work);
    if (!std.crypto.timing_safe.eql([20]u8, digest, plain[end..][0..20].*)) return error.InvalidPgpMessage;
    if (!std.mem.eql(u8, plain[end - 2 .. end], &mdc_header) or !std.mem.eql(u8, plain[14..16], plain[16..18])) return error.InvalidPgpMessage;
    input = plain[18 .. end - 2];
    const literal = try Packet.read(alloc, &input, 11, max_bytes);
    defer literal.deinit(alloc);
    if (input.len != 0 or literal.bytes.len < 6) return error.InvalidPgpMessage;
    const literal_kind = literal.bytes[0];
    if (literal_kind != 'b' and literal_kind != 't' and literal_kind != 'u') return error.UnsupportedPgpProfile;
    if (requested == .text and literal_kind == 'b') return error.PgpBinaryData;
    const data_start = 6 + @as(usize, literal.bytes[1]);
    if (data_start > literal.bytes.len) return error.InvalidPgpMessage;
    const data = literal.bytes[data_start..];
    if (requested == .text and (!std.unicode.utf8ValidateSlice(data) or std.mem.indexOfScalar(u8, data, 0) != null)) return error.InvalidPgpText;
    return alloc.dupe(u8, data);
}

test "pgcrypto default symmetric messages from PostgreSQL 18.7" {
    var work: Context = .{ .alloc = std.testing.allocator };
    // Generated with pgp_sym_encrypt or pgp_sym_encrypt_bytea on the named
    // server. The default options include a randomized iterated S2K count.
    const cases = [_]struct { kind: Kind, value: []const u8, encrypted: []const u8 }{
        .{ .kind = .text, .value = "\x72\xc3\xa9\x73\x75\x6d\xc3\xa9\x20\xe2\x80\x94\x20\x41\x6e\x74\x66\x6c\x79", .encrypted = "c30d04070302c92e021b75feb9eb6ed24401988850f5f6f14de893dd179c76f58e752a700cac4478df2b348203e6b6a4514bc4498d558af8c2a7976ca51c3f411db4250de5a16438680ce125eb8c396f8df645c904" },
        .{ .kind = .binary, .value = "\x00\x01\xff\x80\x0d\x0a", .encrypted = "c30d040703027a5a63863603610e7ed2370100de0fef459bac373f1ca8c893d387c5bfdf0226f91bb41aca5aa76075b3c96994e0d5d2b6ebc8f47ae1518c5cd4ff9155c33546efa6" },
        .{ .kind = .text, .value = "", .encrypted = "c30d0407030260e13d06cf848dcc7cd231018fdd77830ad76236453d9e272427e19c4a28dd79d39d20dc3d857aac43fe173444adc30e0568f178c6ef093365a52921" },
    };
    for (cases) |case| {
        var buffer: [128]u8 = undefined;
        const encrypted = try std.fmt.hexToBytes(&buffer, case.encrypted);
        const recovered = try decrypt(std.testing.allocator, case.kind, encrypted, "pgcrypto-fixture", 1024, &work);
        defer std.testing.allocator.free(recovered);
        try std.testing.expectEqualSlices(u8, case.value, recovered);
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(std.testing.allocator, case.kind, encrypted, "wrong key", 1024, &work));
        if (case.kind == .binary) try std.testing.expectError(error.PgpBinaryData, decrypt(std.testing.allocator, .text, encrypted, "pgcrypto-fixture", 1024, &work));
        encrypted[encrypted.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(std.testing.allocator, case.kind, encrypted, "pgcrypto-fixture", 1024, &work));
    }
}

test "pgcrypto rejects an empty passphrase before processing a value" {
    var work: Context = .{ .alloc = std.testing.allocator };
    const entropy: [entropy_size]u8 = @splat(0);
    for ([_]Kind{ .text, .binary }) |kind| {
        try std.testing.expectError(error.PgpEmptyPassphrase, encrypt(std.testing.failing_allocator, kind, "", "", &entropy, 1024, &work));
        try std.testing.expectError(error.PgpEmptyPassphrase, decrypt(std.testing.failing_allocator, kind, "", "", 1024, &work));
    }
}

test "pgcrypto packet length boundaries round trip" {
    var work: Context = .{ .alloc = std.testing.allocator };
    const alloc = std.testing.allocator;
    var random: [entropy_size]u8 = undefined;
    try std.testing.io.randomSecure(&random);
    for ([_]usize{ 0, 185, 186, 8377, 8378, 19000 }) |len| {
        const source = try alloc.alloc(u8, len);
        defer alloc.free(source);
        @memset(source, 0xa5);
        const bytes = try encrypt(alloc, .binary, source, "pgcrypto-fixture", &random, 20000, &work);
        defer alloc.free(bytes);
        const actual = try decrypt(alloc, .binary, bytes, "pgcrypto-fixture", 20000, &work);
        defer alloc.free(actual);
        try std.testing.expectEqualSlices(u8, source, actual);
    }
}

test "pgcrypto accepts partial packet lengths and requires a terminal fragment" {
    var work: Context = .{ .alloc = std.testing.allocator };
    const alloc = std.testing.allocator;
    const source: [1300]u8 = @splat(0x6e);
    var random: [entropy_size]u8 = undefined;
    try std.testing.io.randomSecure(&random);
    const message = try encrypt(alloc, .binary, &source, "partial", &random, 1500, &work);
    defer alloc.free(message);
    var input: []const u8 = message;
    const session = try Packet.read(alloc, &input, 3, 13);
    defer session.deinit(alloc);
    const session_len = message.len - input.len;
    const data = try Packet.read(alloc, &input, 18, 1500);
    defer data.deinit(alloc);
    var partial: std.Io.Writer.Allocating = .init(alloc);
    defer partial.deinit();
    try partial.writer.writeAll(message[0..session_len]);
    try partial.writer.writeByte(0xd2);
    for (0..2) |i| {
        try partial.writer.writeByte(224 + 9);
        try partial.writer.writeAll(data.bytes[i * 512 ..][0..512]);
    }
    try std.testing.expectError(error.InvalidPgpMessage, decrypt(alloc, .binary, partial.written(), "partial", 1500, &work));
    const last = data.bytes[1024..];
    const encoded_len = 192 + ((last.len - 192) >> 8);
    try partial.writer.writeAll(&.{ @intCast(encoded_len), @truncate(last.len - 192) });
    try partial.writer.writeAll(last);
    const recovered = try decrypt(alloc, .binary, partial.written(), "partial", 1500, &work);
    defer alloc.free(recovered);
    try std.testing.expectEqualSlices(u8, &source, recovered);
}
