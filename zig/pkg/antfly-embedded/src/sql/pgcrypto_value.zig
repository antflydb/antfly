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

//! PostgreSQL pgcrypto value message profiles (RFC 4880).
//! The passphrase controls the value and is independent of database keys.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Sha1 = std.crypto.hash.Sha1;
const Context = @import("numeric/value.zig").Context;

pub const Kind = enum(u8) { text = 't', binary = 'b' };
pub const entropy_size = 25 + 32;
const mdc_header = [2]u8{ 0xd3, 20 };
const s2k_packet_len = 13;

pub const Cipher = enum(u8) {
    aes128 = 7,
    aes192 = 8,
    aes256 = 9,

    fn provider(comptime self: Cipher) type {
        return switch (self) {
            .aes128 => std.crypto.core.aes.Aes128,
            .aes192 => @import("pgcrypto_aes192.zig"),
            .aes256 => std.crypto.core.aes.Aes256,
        };
    }

    fn keyLen(self: Cipher) usize {
        return switch (self) {
            inline else => |which| which.provider().key_bits / 8,
        };
    }

    fn parse(value: []const u8) !Cipher {
        if (std.ascii.eqlIgnoreCase(value, "aes") or std.ascii.eqlIgnoreCase(value, "aes128")) return .aes128;
        if (std.ascii.eqlIgnoreCase(value, "aes192")) return .aes192;
        if (std.ascii.eqlIgnoreCase(value, "aes256")) return .aes256;
        return error.PgpUnsupportedCipher;
    }
};

pub const S2kHash = enum(u8) {
    md5 = 1,
    sha1 = 2,
    ripemd160 = 3,
    sha256 = 8,
    sha384 = 9,
    sha512 = 10,

    fn parse(value: []const u8) !S2kHash {
        if (std.ascii.eqlIgnoreCase(value, "sha-1")) return .sha1;
        inline for (std.meta.tags(S2kHash)) |hash| {
            if (std.ascii.eqlIgnoreCase(value, @tagName(hash))) return hash;
        }
        return error.PgpUnsupportedDigest;
    }
};
const Compression = enum(u8) {
    none = 0,
    zip = 1,
    zlib = 2,

    fn container(self: Compression) std.compress.flate.Container {
        return switch (self) {
            .none => unreachable,
            .zip => .raw,
            .zlib => .zlib,
        };
    }
};

pub const Options = struct {
    cipher: Cipher = .aes128,
    s2k_hash: S2kHash = .sha1,
    s2k_count_code: ?u8 = null,
    separate_session_key: bool = false,
    s2k_cipher: ?Cipher = null,
    unicode_mode: bool = false,
    convert_crlf: bool = false,
    compression: Compression = .none,
    compression_level: u4 = 6,
};

fn s2kByteCount(code: u8) u32 {
    return (@as(u32, 16) + (code & 15)) << @intCast(6 + (code >> 4));
}

fn parseS2kCount(value: []const u8) !u8 {
    // pgcrypto parses a decimal prefix and rounds up to the first work
    // factor representable by an OpenPGP count octet.
    const count = try boundedDecimal(value, s2kByteCount(255));
    if (count < s2kByteCount(0)) return error.PgpInvalidOption;
    for (0..256) |i| {
        const code: u8 = @intCast(i);
        if (s2kByteCount(code) >= count) return code;
    }
    unreachable;
}

// PostgreSQL consumes a signed decimal prefix, taking a missing prefix
// as zero. Never wrap an excessive count into an accepted work factor.
fn boundedDecimal(token: []const u8, maximum: u32) !u32 {
    const value = numericPrefix(token);
    if (value.len == 0) return 0;
    const negative = value[0] == '-';
    const digits = if (negative or value[0] == '+') value[1..] else value;
    var result: u32 = 0;
    for (digits) |digit| {
        if (!std.ascii.isDigit(digit)) break;
        const next = @as(u64, result) * 10 + (digit - '0');
        if (next > maximum or (negative and next != 0)) return error.PgpInvalidOption;
        result = @intCast(next);
    }
    return result;
}

// The pgcrypto option lexer separates tokens on space, tab and LF.
// atoi additionally skips CR, vertical tab and form feed inside a token.
// Apply this only to numeric options, including the integrity checks.
fn numericPrefix(token: []const u8) []const u8 {
    return std.mem.trimStart(u8, token, "\r\x0b\x0c");
}

fn parseBoolOption(token: []const u8) bool {
    const value = numericPrefix(token);
    if (value.len == 0) return false;
    // PostgreSQL uses atoi and tests whether the result is nonzero.
    const digits = if (value[0] == '+' or value[0] == '-') value[1..] else value;
    var count: u32 = 0;
    for (digits) |digit| {
        if (!std.ascii.isDigit(digit)) break;
        count = count *% 10 +% (digit - '0');
    }
    return count != 0;
}

pub fn parseOptions(options: []const u8) !Options {
    return parseOptionsFor(options, .encrypt);
}

// PostgreSQL's expect-* options only request diagnostic notices. They
// never change the packet profile or enforce a decryption policy. Antfly
// returns the same SQL value without emitting diagnostic notices.
fn isProfileDiagnostic(name: []const u8) bool {
    if (!std.ascii.startsWithIgnoreCase(name, "expect-")) return false;
    for ([_][]const u8{
        "cipher-algo",  "compress-algo", "disable-mdc",     "sess-key",
        "s2k-mode",     "s2k-count",     "s2k-cipher-algo", "s2k-digest-algo",
        "unicode-mode",
    }) |option| {
        if (std.ascii.eqlIgnoreCase(name["expect-".len..], option)) return true;
    }
    return false;
}

// pgcrypto validates the names in a caller's saved option string on
// reads. Only the packet selects the actual algorithms. Keep these names
// out of Cipher so neither a writer nor a packet can select them.
fn isReadCipherHint(value: []const u8) bool {
    for ([_][]const u8{ "bf", "blowfish", "3des", "cast5", "twofish" }) |hint| {
        if (std.ascii.eqlIgnoreCase(value, hint)) return true;
    }
    return false;
}

pub fn parseOptionsFor(options: []const u8, operation: enum { encrypt, decrypt }) !Options {
    var result: Options = .{};
    var remaining = options;
    const spaces = " \t\n";
    while (remaining.len != 0) {
        const comma = std.mem.indexOfScalar(u8, remaining, ',') orelse remaining.len;
        const pair = remaining[0..comma];
        const equals = std.mem.indexOfScalar(u8, pair, '=') orelse return error.PgpInvalidOption;
        const name = std.mem.trim(u8, pair[0..equals], spaces);
        const value = std.mem.trim(u8, pair[equals + 1 ..], spaces);
        // Numeric prefixes are permitted only inside a single token.
        if (value.len == 0 or std.mem.indexOfAny(u8, value, "=" ++ spaces) != null) return error.PgpInvalidOption;
        if (std.ascii.eqlIgnoreCase(name, "cipher-algo")) {
            if (operation == .encrypt or !isReadCipherHint(value)) result.cipher = try Cipher.parse(value);
        } else if (std.ascii.eqlIgnoreCase(name, "sess-key")) {
            result.separate_session_key = parseBoolOption(value);
        } else if (std.ascii.eqlIgnoreCase(name, "s2k-cipher-algo")) {
            if (operation == .encrypt or !isReadCipherHint(value)) result.s2k_cipher = try Cipher.parse(value);
        } else if (std.ascii.eqlIgnoreCase(name, "s2k-digest-algo")) {
            result.s2k_hash = try S2kHash.parse(value);
        } else if (std.ascii.eqlIgnoreCase(name, "s2k-count")) {
            result.s2k_count_code = try parseS2kCount(value);
        } else if (std.ascii.eqlIgnoreCase(name, "s2k-mode")) {
            // PostgreSQL clients can supply the original profile on reads.
            // The packet determines the actual mode. Writers always use mode 3.
            const mode = try boundedDecimal(value, 3);
            switch (mode) {
                3 => {},
                0, 1 => if (operation == .encrypt) return error.PgpInvalidOption,
                else => return error.PgpInvalidOption,
            }
        } else if (std.ascii.eqlIgnoreCase(name, "disable-mdc")) {
            // A nonzero request would disable message integrity. Never
            // honor it, even when the option has a trailing suffix.
            _ = try boundedDecimal(value, 0);
        } else if (std.ascii.eqlIgnoreCase(name, "debug")) {
            // Permit explicit defaults without enabling diagnostic output.
            _ = try boundedDecimal(value, 0);
        } else if (std.ascii.eqlIgnoreCase(name, "unicode-mode")) {
            result.unicode_mode = parseBoolOption(value);
        } else if (std.ascii.eqlIgnoreCase(name, "convert-crlf")) {
            result.convert_crlf = parseBoolOption(value);
        } else if (std.ascii.eqlIgnoreCase(name, "compress-algo")) {
            // BZIP2 (3) is likewise a read hint only. Keep inflate and
            // the compression enum limited to the supported codecs.
            const id = try boundedDecimal(value, if (operation == .decrypt) 3 else 2);
            if (id != 3) result.compression = @fromBackingInt(@intCast(id));
        } else if (std.ascii.eqlIgnoreCase(name, "compress-level")) {
            result.compression_level = @intCast(try boundedDecimal(value, 9));
        } else if (!isProfileDiagnostic(name)) return error.PgpInvalidOption;
        remaining = if (comma == remaining.len) "" else remaining[comma + 1 ..];
    }
    return result;
}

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
    fn read(alloc: Allocator, input: *[]const u8, tag: u6, max_bytes: usize, work: *Context) !Packet {
        const header = (try consume(input, 1))[0];
        if (packetTag(header) != tag) return error.InvalidPgpMessage;
        // Old-format indeterminate lengths are meaningful only inside
        // the verified MDC boundary. These terminal inner packets consume
        // the remaining authenticated bytes, never an outer packet stream.
        var len: Length = if ((tag == 8 or tag == 11) and header & 0x43 == 3)
            .{ .n = input.len }
        else
            try packetLength(input, header);
        if (len.n > max_bytes) return error.PgpValueTooLarge;
        if (!len.partial) return .{ .bytes = try consume(input, len.n) };
        // PostgreSQL accepts short initial fragments even for session
        // packets. Charge each length octet sequence before allocating,
        // including runs of one-byte fragments.
        // Size in a first pass so realloc never leaves copies of plaintext
        // literal fragments in allocator-owned memory.
        const first = len;
        var scan = input.*;
        var total = len.n;
        while (len.partial) {
            try work.charge(1 + len.n / 64);
            _ = try consume(&scan, len.n);
            len = try Length.read(&scan);
            if (len.n > max_bytes - total) return error.PgpValueTooLarge;
            total += len.n;
        }
        _ = try consume(&scan, len.n);
        try work.charge(1 + len.n / 64);
        const bytes = try alloc.alloc(u8, total);
        errdefer {
            std.crypto.secureZero(u8, bytes);
            alloc.free(bytes);
        }
        len = first;
        var dst: usize = 0;
        var fragment = input.*;
        while (true) {
            const part = consume(&fragment, len.n) catch unreachable;
            var offset: usize = 0;
            while (offset < part.len) {
                const n = @min(4096, part.len - offset);
                try work.pollCheckpoint(n);
                @memcpy(bytes[dst + offset ..][0..n], part[offset..][0..n]);
                offset += n;
            }
            dst += len.n;
            if (!len.partial) break;
            len = Length.read(&fragment) catch unreachable;
        }
        input.* = scan;
        return .{ .bytes = bytes, .owned = bytes };
    }
};

fn packetTag(header: u8) ?u6 {
    if (header & 0x80 == 0) return null;
    return @intCast(if (header & 0x40 != 0) header & 63 else (header >> 2) & 15);
}

// PostgreSQL ignores marker packets between complete envelope packets.
// Walk their framing in place. Never interpret markers as part of a key,
// an encrypted body or the authenticated literal.
fn skipMarkers(input: *[]const u8, work: *Context) !void {
    while (input.len != 0 and packetTag(input.*[0]) == 10) {
        const header = (try consume(input, 1))[0];
        var length = try packetLength(input, header);
        while (true) {
            try work.charge(1 + length.n / 64);
            _ = try consume(input, length.n);
            if (!length.partial) break;
            length = try Length.read(input);
        }
    }
}

fn packetLength(input: *[]const u8, header: u8) !Length {
    if (header & 0x40 != 0) return Length.read(input);
    const length: usize = switch (@as(u2, @truncate(header))) {
        0 => (try consume(input, 1))[0],
        1 => std.mem.readInt(u16, (try consume(input, 2))[0..2], .big),
        2 => std.mem.readInt(u32, (try consume(input, 4))[0..4], .big),
        3 => return error.InvalidPgpMessage,
    };
    return .{ .n = length };
}

// RFC 4880 section 12.2. For a secret subkey only the public fields
// participate in its fingerprint. Ignore signing-only RSA and DSA keys.
fn encryptionSubkey(body: []const u8, work: *Context) !?[8]u8 {
    var rest = body;
    const prefix = try consume(&rest, 6);
    if (prefix[0] != 4) return error.UnsupportedPgpProfile;
    const count: usize = switch (prefix[5]) {
        1, 2, 3 => 2,
        16 => 3,
        17 => 4,
        else => return error.UnsupportedPgpProfile,
    };
    for (0..count) |_| {
        const bits: usize = std.mem.readInt(u16, (try consume(&rest, 2))[0..2], .big);
        _ = try consume(&rest, (bits + 7) / 8);
    }
    if (prefix[5] == 3 or prefix[5] == 17) return null;
    const public = body[0 .. body.len - rest.len];
    var framing: [3]u8 = undefined;
    framing[0] = 0x99;
    std.mem.writeInt(u16, framing[1..3], @intCast(public.len), .big);
    var hash = Sha1.init(.{});
    hash.update(&framing);
    try hashPart(&hash, public, work);
    const fingerprint = hash.finalResult();
    return fingerprint[12..20].*;
}

// Borrow a contiguous packet or assemble its fragments in bounded scratch.
// Key identification can discard everything beyond the public prefix. Key
// selection must instead validate the entire packet, including its final MPI.
fn publicPacketBody(input: *[]const u8, first: Length, scratch: []u8, mode: enum { prefix, complete }, work: *Context) ![]const u8 {
    var length = first;
    var written: usize = 0;
    var body: []const u8 = &.{};
    while (true) {
        const part = try consume(input, length.n);
        try work.charge(1 + part.len / 64);
        if (!first.partial) return part;
        if (mode == .complete and part.len > scratch.len - written) return error.InvalidPgpMessage;
        if (scratch.len == 0) {
            // The first fragment already covers the requested prefix, or
            // the caller is skipping a non-key packet (e.g. a User ID).
            if (body.len == 0) body = part;
        } else {
            const take = @min(scratch.len - written, part.len);
            @memcpy(scratch[written..][0..take], part[0..take]);
            written += take;
            body = scratch[0..written];
        }
        if (!length.partial) return body;
        length = try Length.read(input);
    }
}

// Envelope inspection stops at encrypted data without authenticating it.
pub fn keyId(data: []const u8, out: *[16]u8, work: *Context) ![]const u8 {
    var input = data;
    var main_key = false;
    var symmetric = false;
    var recipient: ?[8]u8 = null;
    // Reuse one prefix buffer across fragments, including when the caller
    // uses an arena that retains freed allocations until statement end.
    const max_public_prefix = 6 + 4 * (2 + 8192);
    var scratch: []u8 = &.{};
    defer if (scratch.len != 0) {
        std.crypto.secureZero(u8, scratch);
        work.alloc.free(scratch);
    };
    while (input.len != 0) {
        try work.charge(1);
        const header = (try consume(&input, 1))[0];
        const tag = packetTag(header) orelse return error.InvalidPgpMessage;
        const length = try packetLength(&input, header);
        if (tag == 9 or tag == 18) break;

        // A fragmented subkey contains at most four public MPIs, each
        // carrying a 16-bit bit count. Never buffer the encrypted payload.
        const needed: usize = switch (tag) {
            1 => 9,
            7, 14 => max_public_prefix,
            else => 0,
        };
        const fragmented = length.partial and needed > length.n;
        if (fragmented and scratch.len == 0)
            scratch = try work.alloc.alloc(u8, @min(input.len, max_public_prefix));
        const prefix = scratch[0..if (fragmented) @min(needed, scratch.len) else 0];
        const body = try publicPacketBody(&input, length, prefix, .prefix, work);
        switch (tag) {
            1 => {
                if (recipient != null or body.len < 9 or body[0] != 3) return error.InvalidPgpMessage;
                recipient = body[1..9].*;
            },
            3 => symmetric = true,
            5, 6 => {
                if (main_key) return error.InvalidPgpMessage;
                main_key = true;
            },
            7, 14 => if (try encryptionSubkey(body, work)) |id| {
                if (recipient != null) return error.InvalidPgpMessage;
                recipient = id;
            },
            2, 10, 12, 13, 17, 61 => {},
            else => return error.InvalidPgpMessage,
        }
    }
    if (recipient) |id| {
        if (std.mem.allEqual(u8, &id, 0)) return "ANYKEY";
        out.* = std.fmt.bytesToHex(id, .upper);
        return out;
    }
    if (symmetric) return "SYMKEY";
    return error.InvalidPgpMessage;
}

test "pgcrypto key identifiers match PostgreSQL 18.7 without decrypting data" {
    var work: Context = .{ .alloc = std.testing.allocator };
    var out: [16]u8 = undefined;
    var packet: [128]u8 = undefined;
    for ([_]struct { []const u8, []const u8 }{
        .{ "c30103d2e0", "SYMKEY" },
        .{ "c109030000000000000000", "ANYKEY" },
        .{ "8409030123456789abcdef", "0123456789ABCDEF" },
        .{ "c1e103010723456789abcdef", "0123456789ABCDEF" },
        .{ "ce0d040000000001000c0ca1000511", "203B34C18F8014DB" },
        .{ "c70e040000000001000c0ca100051100", "203B34C18F8014DB" },
        .{ "ce0f040000000010000517000305000408", "CFC9E6CF27329F43" },
    }) |case| {
        const value = try std.fmt.hexToBytes(&packet, case[0]);
        try std.testing.expectEqualStrings(case[1], try keyId(value, &out, &work));
    }
    for ([_][]const u8{ "", "c1", "c109020123456789abcdef", "c1e10301", "c300d2", "ce0104", "c109030123456789abcdefc109030123456789abcdef" }) |hex| {
        const value = try std.fmt.hexToBytes(&packet, hex);
        try std.testing.expectError(error.InvalidPgpMessage, keyId(value, &out, &work));
    }
    work.remaining = 1;
    try std.testing.expectError(error.SqlProgramLimitExceeded, keyId("\xc3\x00", &out, &work));
}

/// Keep plaintext (including compressed plaintext) within the value limit.
/// If a buffer must move, erase the old allocation before releasing it.
const SecretWriter = struct {
    alloc: Allocator,
    limit: usize,
    failure: ?anyerror = null,
    writer: std.Io.Writer = .{
        .buffer = &.{},
        .vtable = &.{ .drain = drain, .rebase = rebase, .flush = std.Io.Writer.noopFlush },
    },

    fn deinit(self: *SecretWriter) void {
        std.crypto.secureZero(u8, self.writer.buffer);
        self.alloc.free(self.writer.buffer);
    }

    fn reserve(self: *SecretWriter, added: usize) !void {
        if (added <= self.writer.buffer.len - self.writer.end) return;
        if (added > self.limit - self.writer.end) return error.PgpValueTooLarge;
        const capacity = @min(self.limit, @max(self.writer.end + added, @max(512, self.writer.buffer.len *| 2)));
        if (self.alloc.resize(self.writer.buffer, capacity)) {
            self.writer.buffer = self.writer.buffer.ptr[0..capacity];
        } else {
            const next = try self.alloc.alloc(u8, capacity);
            @memcpy(next[0..self.writer.end], self.writer.buffered());
            self.deinit();
            self.writer.buffer = next;
        }
    }

    fn rebase(writer: *std.Io.Writer, _: usize, capacity: usize) std.Io.Writer.Error!void {
        const self: *SecretWriter = @fieldParentPtr("writer", writer);
        self.reserve(capacity) catch |err| {
            self.failure = err;
            return error.WriteFailed;
        };
    }

    fn drain(writer: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const count = std.Io.Writer.countSplat(data, splat);
        try rebase(writer, 0, count);
        for (data[0 .. data.len - 1]) |bytes| {
            @memcpy(writer.buffer[writer.end..][0..bytes.len], bytes);
            writer.end += bytes.len;
        }
        const last = data[data.len - 1];
        if (last.len != 0) {
            for (0..splat) |_| {
                @memcpy(writer.buffer[writer.end..][0..last.len], last);
                writer.end += last.len;
            }
        }
        return count;
    }
};

// Expose authenticated input a page at a time so the decoder polls even
// when it consumes many empty blocks without producing output.
const InflateInput = struct {
    work: *Context,
    reader: std.Io.Reader,

    fn init(data: []const u8, work: *Context) InflateInput {
        return .{ .work = work, .reader = .{ .buffer = @constCast(data), .seek = 0, .end = 0, .vtable = &.{
            .stream = stream,
            .rebase = rebase,
        } } };
    }

    fn stream(reader: *std.Io.Reader, _: *std.Io.Writer, _: std.Io.Limit) std.Io.Reader.StreamError!usize {
        if (reader.end == reader.buffer.len) return error.EndOfStream;
        const self: *InflateInput = @fieldParentPtr("reader", reader);
        self.work.poll() catch return error.ReadFailed;
        reader.end += @min(4096, reader.buffer.len - reader.end);
        return 0;
    }

    fn rebase(_: *std.Io.Reader, _: usize) std.Io.Reader.RebaseError!void {
        return error.EndOfStream;
    }
};

fn inflate(alloc: Allocator, packet: []const u8, output: *SecretWriter, work: *Context) !void {
    if (packet.len < 2) return error.InvalidPgpMessage;
    const algorithm = std.enums.fromInt(Compression, packet[0]) orelse return error.UnsupportedPgpProfile;
    if (algorithm == .none) return error.UnsupportedPgpProfile;
    const data = packet[1..];
    if (algorithm == .zlib and (data.len < 6 or data[1] & 0x20 != 0 or std.mem.readInt(u16, data[0..2], .big) % 31 != 0))
        return error.InvalidPgpMessage;
    try work.charge(std.math.divCeil(usize, data.len, 64) catch unreachable);
    var input = InflateInput.init(data, work);
    const history = try alloc.alloc(u8, std.compress.flate.max_window_len);
    defer {
        std.crypto.secureZero(u8, history);
        alloc.free(history);
    }
    var decoder = std.compress.flate.Decompress.init(&input.reader, algorithm.container(), history);
    var chunk: [4096]u8 = undefined;
    defer std.crypto.secureZero(u8, &chunk);
    var adler = @import("antfly_hash").Adler32.init();
    while (true) {
        try work.poll();
        const count = decoder.reader.readSliceShort(&chunk) catch return work.failure orelse error.InvalidPgpMessage;
        try work.charge(std.math.divCeil(usize, count, 64) catch unreachable);
        output.writer.writeAll(chunk[0..count]) catch return output.failure orelse error.InvalidPgpMessage;
        if (algorithm == .zlib) adler.update(chunk[0..count]);
        if (count < chunk.len) break;
    }
    if (input.reader.seek != data.len) return error.InvalidPgpMessage;
    if (algorithm == .zlib and adler.final() != std.mem.readInt(u32, data[data.len - 4 ..][0..4], .big)) return error.InvalidPgpMessage;
}

const hashPart = @import("pgcrypto_hash.zig").update;

fn mdc(bytes: []const u8, out: *[20]u8, work: *Context) !void {
    try work.charge(std.math.divCeil(usize, bytes.len, 64) catch unreachable);
    var sha = Sha1.init(.{});
    defer std.crypto.secureZero(u8, std.mem.asBytes(&sha));
    try hashPart(&sha, bytes, work);
    sha.final(out);
}

fn s2kDigest(comptime Hash: type, password: []const u8, salt: []const u8, code: ?u8, extended: bool, work: *Context) ![Hash.digest_length]u8 {
    const period = std.math.add(usize, salt.len, password.len) catch return error.PgpValueTooLarge;
    var remaining = if (code) |iterated| @max(s2kByteCount(iterated), period) else period;
    const hashed_bytes = std.math.add(usize, remaining, @intFromBool(extended)) catch return error.PgpValueTooLarge;
    try work.charge(std.math.divCeil(usize, hashed_bytes, 64) catch unreachable);
    var sha = Hash.init(.{});
    defer std.crypto.secureZero(u8, std.mem.asBytes(&sha));
    if (extended) sha.update(&.{0});
    if (code == null) {
        sha.update(salt);
        try hashPart(&sha, password, work);
        return sha.finalResult();
    }
    var buffer: [4096]u8 = undefined;
    defer std.crypto.secureZero(u8, &buffer);
    if (period <= buffer.len) {
        @memcpy(buffer[0..salt.len], salt);
        @memcpy(buffer[salt.len..period], password);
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
    return sha.finalResult();
}

/// SEIPD v1 uses full-block CFB with a zero IV and no prefix resynchronization.
fn crypt(comptime decrypting: bool, options: Options, bytes: []u8, password: []const u8, salt: []const u8, code: ?u8, work: *Context) !void {
    switch (options.cipher) {
        inline else => |which| {
            const Aes = which.provider();
            var key: [Aes.key_bits / 8]u8 = undefined;
            defer std.crypto.secureZero(u8, &key);
            switch (options.s2k_hash) {
                inline else => |hash| {
                    const Hash = switch (hash) {
                        .md5 => std.crypto.hash.Md5,
                        .sha1 => Sha1,
                        .ripemd160 => @import("pgcrypto_ripemd160.zig"),
                        .sha256 => std.crypto.hash.sha2.Sha256,
                        .sha384 => std.crypto.hash.sha2.Sha384,
                        .sha512 => std.crypto.hash.sha2.Sha512,
                    };
                    const n = Hash.digest_length;
                    // RFC 4880 prefixes the second digest with one zero byte
                    // when the first digest is shorter than the cipher key.
                    inline for (0..(key.len + n - 1) / n) |round| {
                        var digest = try s2kDigest(Hash, password, salt, code, round != 0, work);
                        defer std.crypto.secureZero(u8, &digest);
                        const dest = key[round * n ..][0..@min(n, key.len - round * n)];
                        @memcpy(dest, digest[0..dest.len]);
                    }
                },
            }
            try cryptCfb(Aes, decrypting, bytes, &key, work);
        },
    }
}

fn cryptCfb(comptime Aes: type, comptime decrypting: bool, bytes: []u8, key: *const [Aes.key_bits / 8]u8, work: *Context) !void {
    return cryptCfbWithIv(Aes, decrypting, bytes, key, @splat(0), work);
}

pub fn cryptCfbWithIv(comptime Aes: type, comptime decrypting: bool, bytes: []u8, key: *const [Aes.key_bits / 8]u8, iv: [16]u8, work: *Context) !void {
    try work.charge(std.math.divCeil(usize, bytes.len, 16) catch unreachable);
    var cipher = Aes.initEnc(key.*);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&cipher));
    var feedback = iv;
    defer std.crypto.secureZero(u8, &feedback);
    var keystream: [16]u8 = undefined;
    defer std.crypto.secureZero(u8, &keystream);
    var remaining = bytes;
    while (remaining.len > 0) {
        if ((bytes.len - remaining.len) % 4096 == 0) try work.poll();
        // In CFB decryption every feedback block already exists in the input.
        // Save the next group's IV before replacing its ciphertext in place.
        if (decrypting) {
            // A power of two preserves the 4 KiB cancellation boundaries.
            const lanes = comptime std.math.floorPowerOfTwo(usize, std.crypto.core.aes.Block.parallel.optimal_parallel_blocks);
            const width = 16 * lanes;
            if (lanes > 1 and remaining.len >= width) {
                var previous: [width]u8 = undefined;
                previous[0..16].* = feedback;
                @memcpy(previous[16..], remaining[0 .. width - 16]);
                feedback = remaining[width - 16 ..][0..16].*;
                cipher.xorWide(lanes, remaining[0..width], remaining[0..width], previous);
                remaining = remaining[width..];
                continue;
            }
        }
        cipher.encrypt(&keystream, &feedback);
        const n = @min(remaining.len, 16);
        const block = remaining[0..n];
        if (decrypting) @memcpy(feedback[0..n], block);
        for (block, keystream[0..n]) |*byte, mask| byte.* ^= mask;
        if (!decrypting) @memcpy(feedback[0..n], block);
        remaining = remaining[n..];
    }
}

fn cryptWithSessionKey(comptime decrypting: bool, cipher: Cipher, bytes: []u8, key: []const u8, work: *Context) !void {
    switch (cipher) {
        inline else => |which| try cryptCfb(which.provider(), decrypting, bytes, key[0..comptime which.keyLen()], work),
    }
}

fn lineEndingCount(comptime encrypting: bool, data: []const u8, work: *Context) !usize {
    try work.charge(std.math.divCeil(usize, data.len, 64) catch unreachable);
    var count: usize = 0;
    for (data, 0..) |byte, offset| {
        if (offset % 4096 == 0) try work.poll();
        if (if (encrypting) byte == '\n' else byte == '\r' and offset + 1 < data.len and data[offset + 1] == '\n')
            count += 1;
    }
    return count;
}

fn writeLiteralHeader(writer: *std.Io.Writer, options: Options, kind: Kind, literal_len: usize) !void {
    try writePacketHeader(writer, 11, literal_len);
    try writer.writeByte(if (kind == .text and options.unicode_mode) 'u' else @backingInt(kind));
    try writer.writeAll(&.{ 0, 0, 0, 0, 0 });
}

fn deflateLiteral(alloc: Allocator, output: *SecretWriter, options: Options, kind: Kind, literal_len: usize, data: []const u8, newlines: usize, work: *Context) !void {
    const levels = [_]std.compress.flate.Compress.Options{
        .level_1, .level_2, .level_3, .level_4, .level_5, .level_6, .level_7, .level_8, .level_9,
    };
    const level = levels[options.compression_level - 1];
    const units = std.math.divCeil(usize, literal_len, 64) catch unreachable;
    try work.charge(units *| @max(1, level.chain / 32));
    try output.reserve(16);
    const history = try alloc.alloc(u8, std.compress.flate.max_window_len);
    defer {
        std.crypto.secureZero(u8, history);
        alloc.free(history);
    }
    const compressor = try alloc.create(std.compress.flate.Compress);
    defer {
        std.crypto.secureZero(u8, std.mem.asBytes(compressor));
        alloc.destroy(compressor);
    }
    compressor.* = std.compress.flate.Compress.init(&output.writer, history, options.compression.container(), level) catch return output.failure orelse error.PgpValueTooLarge;
    writeLiteralHeader(&compressor.writer, options, kind, literal_len) catch return output.failure orelse error.PgpValueTooLarge;
    var remaining = data;
    while (remaining.len != 0) {
        try work.poll();
        const size = @min(4096, remaining.len);
        const chunk = remaining[0..size];
        remaining = remaining[size..];
        if (newlines != 0) {
            var start: usize = 0;
            for (chunk, 0..) |byte, at| {
                if (byte == '\n') {
                    compressor.writer.writeAll(chunk[start..at]) catch return output.failure orelse error.PgpValueTooLarge;
                    compressor.writer.writeByte('\r') catch return output.failure orelse error.PgpValueTooLarge;
                    start = at;
                }
            }
            compressor.writer.writeAll(chunk[start..]) catch return output.failure orelse error.PgpValueTooLarge;
        } else compressor.writer.writeAll(chunk) catch return output.failure orelse error.PgpValueTooLarge;
    }
    compressor.finish() catch return output.failure orelse error.PgpValueTooLarge;
}

// PostgreSQL compatibility only. The caller supplies a trusted binary
// public certificate. Do not infer trust from self-signatures or key IDs.
const max_modulus_bytes = 8192 / 8;
const PublicSessionPacket = [12 + max_modulus_bytes]u8;
const Recipient = struct {
    id: [8]u8,
    // A later signing-only subkey can reuse the packet scratch.
    modulus: [max_modulus_bytes]u8 = undefined,
    width: usize,
    algorithm: u8,
};

fn rsaPublicParts(body: []const u8, role: enum { primary, subkey }) ![]const u8 {
    var rest = body;
    const prefix = try consume(&rest, 6);
    if (prefix[0] != 4 or (prefix[5] != 1 and prefix[5] != 2 and prefix[5] != 3)) return error.UnsupportedPgpProfile;
    const bits = std.mem.readInt(u16, (try consume(&rest, 2))[0..2], .big);
    switch (bits) {
        // An older signing primary or sign-only subkey can accompany
        // a new recipient. Never wrap a session key with that modulus.
        2048 => if (prefix[5] != 3 and !(role == .primary and prefix[5] == 1)) return error.UnsupportedPgpProfile,
        3072, 4096, 6144, 8192 => {},
        else => return error.UnsupportedPgpProfile,
    }
    const modulus = try consume(&rest, bits / 8);
    // Canonical positive MPI followed by the public exponent 65537.
    if (modulus[0] < 128 or modulus[modulus.len - 1] & 1 == 0 or
        !std.mem.eql(u8, rest, &.{ 0, 17, 1, 0, 1 })) return error.InvalidPgpMessage;
    return modulus;
}

// A DSA public packet can identify a signing primary or signing subkey
// in an externally trusted certificate. Validate its four MPI boundaries
// without ever selecting it for encryption or attempting DSA verification.
fn signingOnlyDsa(body: []const u8) !bool {
    var rest = body;
    const prefix = try consume(&rest, 6);
    if (prefix[5] != 17) return false;
    if (prefix[0] != 4) return error.UnsupportedPgpProfile;
    var p_bits: usize = 0;
    for (0..4) |i| {
        const bits: usize = std.mem.readInt(u16, (try consume(&rest, 2))[0..2], .big);
        if (i == 0) {
            if (bits != 2048 and bits != 3072) return error.UnsupportedPgpProfile;
            p_bits = bits;
        }
        if (i == 1 and bits != 256 and !(p_bits == 2048 and bits == 224)) return error.UnsupportedPgpProfile;
        if (bits == 0 or bits > p_bits) return error.InvalidPgpMessage;
        const mpi = try consume(&rest, (bits + 7) / 8);
        if (mpi.len * 8 - @clz(mpi[0]) != bits) return error.InvalidPgpMessage;
    }
    if (rest.len != 0) return error.InvalidPgpMessage;
    return true;
}

// Parse the signing primary of an externally trusted v4 certificate.
// Check the algorithm, curve OID and point MPI framing together. SQL
// neither verifies the binding signature nor uses this point as a recipient.
fn validatePrimary(body: []const u8) !void {
    if (try signingOnlyDsa(body)) return;
    const algo = body[5]; // signingOnlyDsa checked the six-byte prefix.
    if (algo != 19 and algo != 22) {
        _ = try rsaPublicParts(body, .primary);
        return;
    }
    if (body[0] != 4) return error.UnsupportedPgpProfile;
    var rest = body[6..];
    const oid_len = (try consume(&rest, 1))[0];
    const oid = try consume(&rest, oid_len);
    const curves = [_]struct { algorithm: u8, oid: []const u8, marker: u8, payload_len: usize }{
        // Legacy OpenPGP Ed25519, then uncompressed NIST P-256, P-384 and P-521.
        .{ .algorithm = 22, .oid = "\x2b\x06\x01\x04\x01\xda\x47\x0f\x01", .marker = 0x40, .payload_len = 32 },
        .{ .algorithm = 19, .oid = "\x2a\x86\x48\xce\x3d\x03\x01\x07", .marker = 4, .payload_len = 64 },
        .{ .algorithm = 19, .oid = "\x2b\x81\x04\x00\x22", .marker = 4, .payload_len = 96 },
        .{ .algorithm = 19, .oid = "\x2b\x81\x04\x00\x23", .marker = 4, .payload_len = 132 },
        // secp256k1 and the Brainpool P256r1, P384r1 and P512r1 curves.
        .{ .algorithm = 19, .oid = "\x2b\x81\x04\x00\x0a", .marker = 4, .payload_len = 64 },
        .{ .algorithm = 19, .oid = "\x2b\x24\x03\x03\x02\x08\x01\x01\x07", .marker = 4, .payload_len = 64 },
        .{ .algorithm = 19, .oid = "\x2b\x24\x03\x03\x02\x08\x01\x01\x0b", .marker = 4, .payload_len = 96 },
        .{ .algorithm = 19, .oid = "\x2b\x24\x03\x03\x02\x08\x01\x01\x0d", .marker = 4, .payload_len = 128 },
    };
    for (curves) |curve| {
        if (algo != curve.algorithm or !std.mem.eql(u8, oid, curve.oid)) continue;
        const bits = std.mem.readInt(u16, (try consume(&rest, 2))[0..2], .big);
        if (rest.len != 1 + curve.payload_len or rest[0] != curve.marker or
            bits != rest.len * 8 - @clz(curve.marker)) return error.InvalidPgpMessage;
        return;
    }
    return error.UnsupportedPgpProfile;
}

fn publicRecipient(key: []const u8, work: *Context) !Recipient {
    var input = key;
    var primary = false;
    var result: ?Recipient = null;
    // The largest supported key is a DSA signing packet with 3072-bit
    // p, g and y and a 256-bit q, each with a two-byte MPI length.
    // Even an 8192-bit RSA packet fits, given the fixed exponent.
    comptime std.debug.assert(6 + 2 + max_modulus_bytes + 5 <= 6 + 4 * 2 + 3 * 384 + 32);
    var scratch: [6 + 4 * 2 + 3 * 384 + 32]u8 = undefined;
    while (input.len != 0) {
        const header = (try consume(&input, 1))[0];
        const tag = packetTag(header) orelse return error.InvalidPgpMessage;
        // PostgreSQL permits private comment packets (tag 61) before and
        // within the certificate. Skip their framed bytes just as keyId does.
        if (!primary and tag != 6 and tag != 10 and tag != 61) return error.InvalidPgpMessage;
        const length = try packetLength(&input, header);
        switch (tag) {
            6 => {
                if (primary) return error.InvalidPgpMessage;
                const body = try publicPacketBody(&input, length, &scratch, .complete, work);
                try validatePrimary(body);
                primary = true;
            },
            14 => {
                const body = try publicPacketBody(&input, length, &scratch, .complete, work);
                if (try signingOnlyDsa(body)) continue;
                const modulus = try rsaPublicParts(body, .subkey);
                if (body[5] == 3) continue;
                if (result != null) return error.InvalidPgpMessage;
                result = .{ .width = modulus.len, .algorithm = body[5], .id = (try encryptionSubkey(body, work)) orelse return error.InvalidPgpMessage };
                @memcpy(result.?.modulus[0..modulus.len], modulus);
            },
            2, 10, 12, 13, 17, 61 => _ = try publicPacketBody(&input, length, &.{}, .prefix, work),
            else => return error.InvalidPgpMessage,
        }
    }
    return result orelse error.InvalidPgpMessage;
}

// RFC 4880 section 5.1. Keep RSA confined to public exponentiation
// of a freshly padded session key. No secret RSA material enters SQL.
fn publicSession(packet: *PublicSessionPacket, recipient: *const Recipient, cipher: Cipher, session: []const u8, io: std.Io, work: *Context) ![]const u8 {
    // The exponent is fixed. Account for quadratic multiplication cost
    // before requesting padding entropy or doing any public-key arithmetic.
    const width = @max(512, recipient.width);
    try work.charge(width * width / 32);
    var scratch: [max_modulus_bytes]u8 = undefined;
    defer std.crypto.secureZero(u8, &scratch);
    const block = scratch[0..recipient.width];
    block[0] = 0;
    block[1] = 2;
    const separator = block.len - session.len - 4;
    // Rejection sample nonzero padding bytes without a biased mapping.
    var filled: usize = 2;
    while (filled < separator) {
        try work.charge(1 + separator - filled);
        try work.poll();
        io.randomSecure(block[filled..separator]) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            else => return error.SqlEntropyUnavailable,
        };
        for (block[filled..separator]) |byte| {
            if (byte == 0) continue;
            block[filled] = byte;
            filled += 1;
        }
    }
    block[separator] = 0;
    block[separator + 1] = @backingInt(cipher);
    @memcpy(block[separator + 2 ..][0..session.len], session);
    var checksum: u16 = 0;
    for (session) |byte| checksum += byte;
    std.mem.writeInt(u16, block[block.len - 2 ..][0..2], checksum, .big);

    if (recipient.width <= 512)
        try wrapRsa(4096, recipient, block)
    else
        try wrapRsa(8192, recipient, block);
    try work.poll();
    const mpi = std.mem.trimStart(u8, block, &.{0});
    if (mpi.len == 0) return error.InvalidPgpMessage;
    packet[0] = 3;
    packet[1..9].* = recipient.id;
    packet[9] = recipient.algorithm;
    std.mem.writeInt(u16, packet[10..12], @intCast(mpi.len * 8 - @clz(mpi[0])), .big);
    @memcpy(packet[12..][0..mpi.len], mpi);
    return packet[0 .. 12 + mpi.len];
}

fn wrapRsa(comptime bits: comptime_int, recipient: *const Recipient, block: []u8) !void {
    const M = std.crypto.ff.Modulus(bits);
    const modulus = M.fromBytes(recipient.modulus[0..recipient.width], .big) catch return error.InvalidPgpMessage;
    var encoded = M.Fe.fromBytes(modulus, block, .big) catch return error.InvalidPgpMessage;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&encoded));
    const ciphertext = modulus.powWithEncodedPublicExponent(encoded, &.{ 1, 0, 1 }, .big) catch return error.InvalidPgpMessage;
    ciphertext.toBytes(block, .big) catch return error.InvalidPgpMessage;
}

pub fn encryptPublic(alloc: Allocator, options: Options, kind: Kind, data: []const u8, key: []const u8, entropy: *const [entropy_size]u8, io: std.Io, max_bytes: usize, work: *Context) ![]u8 {
    if (key.len > max_bytes or data.len > max_bytes or data.len > std.math.maxInt(u32) - 128) return error.PgpValueTooLarge;
    const recipient = try publicRecipient(key, work);
    var packet: PublicSessionPacket = undefined;
    const body = try publicSession(&packet, &recipient, options.cipher, entropy[25..][0..options.cipher.keyLen()], io, work);
    return encryptMessage(alloc, options, kind, data, "", body, entropy, max_bytes, work);
}

pub fn encrypt(alloc: Allocator, options: Options, kind: Kind, data: []const u8, password: []const u8, entropy: *const [entropy_size]u8, max_bytes: usize, work: *Context) ![]u8 {
    try work.charge(0);
    if (password.len == 0) return error.PgpEmptyPassphrase;
    // Accept legacy MD5 and RIPEMD-160 S2K only for authenticated recovery.
    if (options.s2k_hash == .md5 or options.s2k_hash == .ripemd160) return error.PgpUnsupportedDigest;
    if (data.len > std.math.maxInt(u32) - 128 or data.len > max_bytes or password.len > max_bytes) return error.PgpValueTooLarge;
    return encryptMessage(alloc, options, kind, data, password, null, entropy, max_bytes, work);
}

fn encryptMessage(alloc: Allocator, options: Options, kind: Kind, data: []const u8, password: []const u8, public_packet: ?[]const u8, entropy: *const [entropy_size]u8, max_bytes: usize, work: *Context) ![]u8 {
    const newlines = if (kind == .text and options.convert_crlf) try lineEndingCount(true, data, work) else 0;
    const payload_len = std.math.add(usize, data.len, newlines) catch return error.PgpValueTooLarge;
    if (payload_len > std.math.maxInt(u32) - 128) return error.PgpValueTooLarge;
    const literal_len = payload_len + 6;
    const use_compression = options.compression != .none and options.compression_level != 0;
    var compressed: SecretWriter = .{ .alloc = alloc, .limit = @min(max_bytes, std.math.maxInt(u32) - 128) };
    defer compressed.deinit();
    if (use_compression) {
        if (payload_len > max_bytes) return error.PgpValueTooLarge;
        try deflateLiteral(alloc, &compressed, options, kind, literal_len, data, newlines, work);
    }
    const body_len = if (use_compression) 1 + compressed.writer.end else literal_len;
    const encrypted_len = 1 + 18 + 1 + lengthBytes(body_len) + body_len + 22;
    const session_len = if (options.separate_session_key) 1 + options.cipher.keyLen() else 0;
    const session_packet_len = if (public_packet) |packet| packet.len else s2k_packet_len + session_len;
    const total = 1 + lengthBytes(session_packet_len) + session_packet_len + 1 + lengthBytes(encrypted_len) + encrypted_len;
    if (total > max_bytes) return error.PgpValueTooLarge;
    const out = try alloc.alloc(u8, total);
    errdefer {
        std.crypto.secureZero(u8, out);
        alloc.free(out);
    }
    var writer: std.Io.Writer = .fixed(out);
    const salt = entropy[16..24];
    const code = options.s2k_count_code orelse (96 + (entropy[24] & 31));
    var s2k_options = options;
    // PostgreSQL applies the S2K cipher to whichever bytes the derived
    // key encrypts, either the session key or the message itself.
    s2k_options.cipher = options.s2k_cipher orelse options.cipher;
    const session_key = entropy[25..][0..options.cipher.keyLen()];
    if (public_packet) |packet| {
        try writePacketHeader(&writer, 1, packet.len);
        try writer.writeAll(packet);
    } else {
        try writePacketHeader(&writer, 3, session_packet_len);
        try writer.writeAll(&.{ 4, @backingInt(s2k_options.cipher), 3, @backingInt(options.s2k_hash) });
        try writer.writeAll(salt);
        try writer.writeByte(code);
        if (options.separate_session_key) {
            const wrapped_start = writer.end;
            try writer.writeByte(@backingInt(options.cipher));
            try writer.writeAll(session_key);
            try crypt(false, s2k_options, out[wrapped_start..writer.end], password, salt, code, work);
        }
    }
    try writePacketHeader(&writer, 18, encrypted_len);
    try writer.writeByte(1);
    const start = writer.end;
    try writer.writeAll(entropy[0..16]);
    try writer.writeAll(entropy[14..16]);
    if (use_compression) {
        try writePacketHeader(&writer, 8, body_len);
        try writer.writeByte(@backingInt(options.compression));
        try writer.writeAll(compressed.writer.buffered());
    } else {
        try writeLiteralHeader(&writer, options, kind, literal_len);
        if (newlines == 0) {
            try writer.writeAll(data);
        } else {
            const payload = out[writer.end..][0..payload_len];
            var written: usize = 0;
            for (data, 0..) |byte, offset| {
                if (offset % 4096 == 0) try work.poll();
                if (byte == '\n') {
                    payload[written] = '\r';
                    written += 1;
                }
                payload[written] = byte;
                written += 1;
            }
            writer.end += written;
        }
    }
    try writer.writeAll(&mdc_header);
    var digest: [20]u8 = undefined;
    defer std.crypto.secureZero(u8, &digest);
    try mdc(out[start..writer.end], &digest, work);
    try writer.writeAll(&digest);
    if (public_packet != null or options.separate_session_key) {
        try cryptWithSessionKey(false, options.cipher, out[start..], session_key, work);
    } else {
        try crypt(false, s2k_options, out[start..], password, salt, code, work);
    }
    return out;
}

pub fn decrypt(alloc: Allocator, requested: Kind, ciphertext: []const u8, password: []const u8, max_bytes: usize, work: *Context) ![]u8 {
    return decryptWithOptions(alloc, .{}, requested, ciphertext, password, max_bytes, work);
}

pub fn decryptWithOptions(alloc: Allocator, decode_options: Options, requested: Kind, ciphertext: []const u8, password: []const u8, max_bytes: usize, work: *Context) ![]u8 {
    try work.charge(0);
    if (password.len == 0) return error.PgpEmptyPassphrase;
    if (ciphertext.len > max_bytes or password.len > max_bytes) return error.PgpValueTooLarge;
    var input = ciphertext;
    try skipMarkers(&input, work);
    const session = try Packet.read(alloc, &input, 3, s2k_packet_len + 33, work);
    defer session.deinit(alloc);
    if (session.bytes.len < 4 or session.bytes[0] != 4) return error.UnsupportedPgpProfile;
    const descriptor_len: usize = switch (session.bytes[2]) {
        0 => 4, // Simple S2K, retained data only.
        1 => 12, // Salted S2K without an iteration count.
        3 => s2k_packet_len,
        else => return error.UnsupportedPgpProfile,
    };
    if (session.bytes.len < descriptor_len) return error.InvalidPgpMessage;
    const salt = if (descriptor_len == 4) &.{} else session.bytes[4..12];
    const code: ?u8 = if (descriptor_len == s2k_packet_len) session.bytes[12] else null;
    const options: Options = .{
        .cipher = std.enums.fromInt(Cipher, session.bytes[1]) orelse return error.UnsupportedPgpProfile,
        .s2k_hash = std.enums.fromInt(S2kHash, session.bytes[3]) orelse return error.UnsupportedPgpProfile,
    };
    try skipMarkers(&input, work);
    var packet = try Packet.read(alloc, &input, 18, max_bytes, work);
    defer packet.deinit(alloc);
    try skipMarkers(&input, work);
    if (input.len != 0 or packet.bytes.len < 1 + 18 + 22 or packet.bytes[0] != 1) return error.InvalidPgpMessage;
    // Partial packets already own a contiguous private copy. Keep cleanup
    // attached until an authenticated result takes ownership of the prefix.
    var plain = if (packet.owned) |owned| owned[1..] else try alloc.dupe(u8, packet.bytes[1..]);
    defer if (packet.owned == null) {
        std.crypto.secureZero(u8, plain);
        alloc.free(plain);
    };
    const wrapped_key = session.bytes[descriptor_len..];
    if (wrapped_key.len == 0) {
        try crypt(true, options, plain, password, salt, code, work);
    } else {
        if (wrapped_key.len != 17 and wrapped_key.len != 25 and wrapped_key.len != 33) return error.InvalidPgpMessage;
        var session_key: [33]u8 = undefined;
        defer std.crypto.secureZero(u8, &session_key);
        @memcpy(session_key[0..wrapped_key.len], wrapped_key);
        try crypt(true, options, session_key[0..wrapped_key.len], password, salt, code, work);
        const cipher = std.enums.fromInt(Cipher, session_key[0]) orelse return error.InvalidPgpMessage;
        if (wrapped_key.len != 1 + cipher.keyLen()) return error.InvalidPgpMessage;
        try cryptWithSessionKey(true, cipher, plain, session_key[1..wrapped_key.len], work);
    }
    const end = plain.len - 20;
    var digest: [20]u8 = undefined;
    defer std.crypto.secureZero(u8, &digest);
    try mdc(plain[0..end], &digest, work);
    if (!std.crypto.timing_safe.eql([20]u8, digest, plain[end..][0..20].*)) return error.InvalidPgpMessage;
    if (!std.mem.eql(u8, plain[end - 2 .. end], &mdc_header) or !std.mem.eql(u8, plain[14..16], plain[16..18])) return error.InvalidPgpMessage;
    input = plain[18 .. end - 2];
    const literal_body_limit = max_bytes +| (6 + 255);
    const literal_stream_limit = literal_body_limit +| (max_bytes / 512 * 5 +| 6);
    var inflated: SecretWriter = .{ .alloc = alloc, .limit = literal_stream_limit };
    defer inflated.deinit();
    // PostgreSQL also reads algorithm zero inside a compressed-data packet.
    // Keep its storage alive while the literal borrows the authenticated bytes,
    // including when partial lengths required an owned assembly buffer.
    var container: Packet = .{ .bytes = &.{} };
    defer container.deinit(alloc);
    var literals: LiteralStream = .{
        .bytes = input,
        .storage = if (packet.owned) |*owned| owned else &plain,
    };
    if (input.len != 0 and packetTag(input[0]) == 8) {
        container = try Packet.read(alloc, &input, 8, max_bytes, work);
        if (container.bytes.len < 2) return error.InvalidPgpMessage;
        literals.trailing = input;
        if (container.bytes[0] == @backingInt(Compression.none)) {
            literals.bytes = container.bytes[1..];
            if (container.owned) |*owned| literals.storage = owned;
        } else {
            try inflate(alloc, container.bytes, &inflated, work);
            literals.bytes = inflated.writer.buffered();
            literals.storage = &inflated.writer.buffer;
        }
    }
    return readLiterals(alloc, literals, requested, decode_options.convert_crlf, max_bytes, work);
}

const LiteralStream = struct {
    bytes: []const u8,
    trailing: []const u8 = &.{},
    // Only an authenticated, exclusively owned allocation may be reused.
    // The trailing bytes can belong to a different packet.
    storage: ?*[]u8 = null,
};

/// Transfer an exact result without remapping private bytes. Wipe the
/// discarded suffix before shrinking. If the allocator cannot shrink in
/// place, leave the original attached to its erasing owner on every exit.
fn finishLiteral(alloc: Allocator, storage: *[]u8, size: usize) ![]u8 {
    if (size == 0) return alloc.alloc(u8, 0);
    const result = storage.*[0..size];
    if (size < storage.len) {
        std.crypto.secureZero(u8, storage.*[size..]);
        if (!alloc.resize(storage.*, size)) return alloc.dupe(u8, result);
    }
    storage.* = &.{};
    return result;
}

// PostgreSQL concatenates consecutive literal packets, including literals
// following a compressed packet. Only enter this routine after MDC validation.
// Accept one compression layer and apply CRLF conversion within each packet.
fn readLiterals(alloc: Allocator, stream: LiteralStream, requested: Kind, convert_crlf: bool, max_bytes: usize, work: *Context) ![]u8 {
    var joined: SecretWriter = .{ .alloc = alloc, .limit = max_bytes };
    defer joined.deinit();
    var input = stream.bytes;
    var tail = stream.trailing;
    var storage = stream.storage;
    var remaining = max_bytes;
    while (true) {
        var literal = try Packet.read(alloc, &input, 11, remaining +| (6 + 255), work);
        defer literal.deinit(alloc);
        if (literal.bytes.len < 6) return error.InvalidPgpMessage;
        const literal_kind = literal.bytes[0];
        // PostgreSQL treats the authenticated literal format as a text
        // indicator. Bytea preserves even local ('l') and unknown formats.
        if (requested == .text and literal_kind != 't' and literal_kind != 'u') return error.PgpBinaryData;
        const data_start = 6 + @as(usize, literal.bytes[1]);
        if (data_start > literal.bytes.len) return error.InvalidPgpMessage;
        const data = literal.bytes[data_start..];
        if (data.len > remaining) return error.PgpValueTooLarge;
        remaining -= data.len;
        if (input.len == 0 and tail.len != 0) {
            input = tail;
            tail = &.{};
            storage = null;
        }
        const pairs = if (requested == .text and convert_crlf) try lineEndingCount(false, data, work) else 0;
        const size = data.len - pairs;
        const last = input.len == 0;
        if (last and joined.writer.end == 0) {
            try validateLiteralText(requested, data);
            // No unread packets remain. Move the value over its own
            // headers only after integrity and format validation.
            if (literal.owned) |*owned| storage = owned;
            if (storage) |buffer| {
                try copyLiteral(buffer.*[0..size], data, work);
                return finishLiteral(alloc, buffer, size);
            }
            const result = try alloc.alloc(u8, size);
            errdefer {
                std.crypto.secureZero(u8, result);
                alloc.free(result);
            }
            try copyLiteral(result, data, work);
            return result;
        }
        try work.charge(1 + data.len / 64);
        try joined.reserve(size);
        try copyLiteral(joined.writer.buffer[joined.writer.end..][0..size], data, work);
        joined.writer.end += size;
        if (last) {
            const result = joined.writer.buffered();
            try validateLiteralText(requested, result);
            return finishLiteral(alloc, &joined.writer.buffer, result.len);
        }
    }
}

fn validateLiteralText(requested: Kind, data: []const u8) !void {
    if (requested == .text and (!std.unicode.utf8ValidateSlice(data) or std.mem.indexOfScalar(u8, data, 0) != null)) return error.InvalidPgpText;
}

fn copyLiteral(result: []u8, data: []const u8, work: *Context) !void {
    if (result.len == data.len) {
        // A reused destination starts before the source and can overlap.
        var offset: usize = 0;
        while (offset < data.len) {
            const n = @min(4096, data.len - offset);
            try work.pollCheckpoint(n);
            std.mem.copyForwards(u8, result[offset..][0..n], data[offset..][0..n]);
            offset += n;
        }
        return;
    }
    var written: usize = 0;
    for (data, 0..) |byte, offset| {
        if (offset % 4096 == 0) try work.poll();
        if (byte == '\r' and offset + 1 < data.len and data[offset + 1] == '\n') continue;
        result[written] = byte;
        written += 1;
    }
}

test "pgcrypto bytea preserves named nontext literal formats after authentication" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    // PostgreSQL 18.7, local file format and a text packet followed by
    // an unknown format inside ZLIB. Both skip the three-byte file name.
    for ([_]struct { []const u8, []const u8 }{
        .{ "c30d04090308616263646566676800d2380141592232cbb14998b4a64f540e22b69b69e04003576d575e8abc0b9629d1d0127906d38bf8da31ef38b10508aa4dfc8835059330fed1ab", "\x00\xff\r\n" },
        .{ "c30d04090308616263646566676800d2490141592232cbb14998b4a64f540e22b69b69e043103916aa0724e9c9962bf486da4a034e2de38eba2dd7faa18e6aa6d312abac0a051644c2d99c71618ad63281750c40749c4515ff4f", "test\x00\xff\r\n" },
    }) |case| {
        var buf: [128]u8 = undefined;
        const message = try std.fmt.hexToBytes(&buf, case[0]);
        const result = try decryptWithOptions(a, .{ .convert_crlf = true }, .binary, message, "fixture", 1024, &work);
        defer a.free(result);
        try std.testing.expectEqualSlices(u8, case[1], result);
        try std.testing.expectError(error.PgpBinaryData, decrypt(a, .text, message, "fixture", 1024, &work));
        message[message.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .binary, message, "fixture", 1024, &work));
    }
}

test "pgcrypto reads consecutive literals within one authenticated stream" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    // PostgreSQL 18.7 decodes each pair of text and Unicode literals in
    // order, plain, inside ZLIB, and straddling the end of ZLIB.
    for ([_][]const u8{
        "c30d04090308616263646566676800d2450141592232cbb14998b4a64f540e22b69b69e040054f6e363ce9bc7ff35aa50fd43e476f42c8b3f60e98eda59b4e66d650622d9a14e6dbb539354091b7dedceb0a1965e847",
        "c30d04090308616263646566676800d24a0141592232cbb14998b4a64f540e22b69b69e043113916aa0724e1c9962bf486da388c9825d9f56279ededf00e6d8a4060e9bb44340654b951f3444d63d46e033c7998f05b4415df551b",
        "c30d04090308616263646566676800d24d0141592232cbb14998b4a64f540e22b69b69e0431d3916aa0724e1c9962bf486dab99db5d6d23bac830f3cc69c8dbde9d360e3dc1ddb47e27b1b2fd297d8f74681bcb0ad3370086d1db49a17e1",
    }) |hex| {
        var buf: [128]u8 = undefined;
        const message = try std.fmt.hexToBytes(&buf, hex);
        const recovered = try decrypt(a, .text, message, "fixture", 1024, &work);
        defer a.free(recovered);
        try std.testing.expectEqualStrings("test message", recovered);
        message[message.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, message, "fixture", 1024, &work));
    }

    const first = "\xcb\x08t\x00\x00\x00\x00\x00x\r";
    const second = "\xcb\x08u\x00\x00\x00\x00\x00\ny";
    const binary = "\xcb\x07b\x00\x00\x00\x00\x00z";
    // The joined value already owns its result. No second copy fits.
    var scratch: [4]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const result = try readLiterals(fixed.allocator(), .{ .bytes = first ++ second }, .text, true, 4, &work);
    defer fixed.allocator().free(result);
    try std.testing.expectEqualStrings("x\r\ny", result);
    try std.testing.expectError(error.PgpValueTooLarge, readLiterals(a, .{ .bytes = first, .trailing = second }, .text, true, 3, &work));
    try std.testing.expectError(error.PgpBinaryData, readLiterals(a, .{ .bytes = first ++ binary }, .text, false, 4, &work));
    try std.testing.expectError(error.InvalidPgpMessage, readLiterals(a, .{ .bytes = first, .trailing = "\xcb\x08u" }, .binary, false, 4, &work));
    try std.testing.expectError(error.InvalidPgpMessage, readLiterals(a, .{ .bytes = first, .trailing = "\xc8\x01\x00" }, .binary, false, 4, &work));
    work.remaining = 1;
    try std.testing.expectError(error.SqlProgramLimitExceeded, readLiterals(a, .{ .bytes = first ++ second ++ first }, .binary, false, 6, &work));
}

test "pgcrypto compression options follow PostgreSQL 18.7 decimal prefixes" {
    for ([_]struct { []const u8, Compression, u4 }{
        .{ "compress-algo=+1zip,compress-level=0009junk", .zip, 9 },
        .{ "compress-algo=2_1,compress-level=9_0", .zlib, 9 },
        .{ "compress-algo=2,compress-level=none", .zlib, 0 },
        .{ "compress-algo=off,compress-level=-0", .none, 0 },
        .{ "compress-algo=0_2,compress-level=+1", .none, 1 },
    }) |case| {
        const options = try parseOptions(case[0]);
        try std.testing.expectEqual(case[1], options.compression);
        try std.testing.expectEqual(case[2], options.compression_level);
        try std.testing.expectEqual(options, try parseOptionsFor(case[0], .decrypt));
    }
    for ([_][]const u8{
        "compress-level=-1",         "compress-level=10x", "compress-algo=3zip",
        "compress-algo=2 tail",      "compress-level=1=2", "compress-level=",
        "compress-level=4294967297",
    }) |invalid| try std.testing.expectError(error.PgpInvalidOption, parseOptions(invalid));
}

test "pgcrypto authenticates and bounds ZIP and ZLIB message expansion" {
    const a = std.testing.allocator;
    const pattern = "雪\nfoo\r\nbar\x01";
    var data: [pattern.len * 3000]u8 = undefined;
    for (0..3000) |i| @memcpy(data[i * pattern.len ..][0..pattern.len], pattern);
    const entropy: [entropy_size]u8 = @splat(7);
    var work: Context = .{ .alloc = a };
    for ([_][]const u8{
        "compress-algo=1,compress-level=1,convert-crlf=1,s2k-count=1024",
        "compress-algo=2,compress-level=9,convert-crlf=1,s2k-count=1024",
    }) |options| {
        const profile = try parseOptions(options);
        const ciphertext = try encrypt(a, profile, .text, &data, "password", &entropy, 128 * 1024, &work);
        defer a.free(ciphertext);
        try std.testing.expect(ciphertext.len < 4096);
        const text = try decryptWithOptions(a, profile, .text, ciphertext, "password", 128 * 1024, &work);
        defer a.free(text);
        try std.testing.expectEqualStrings(&data, text);
        try std.testing.expectError(error.PgpValueTooLarge, decrypt(a, .text, ciphertext, "password", 4096, &work));
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, ciphertext, "wrong", 4096, &work));
    }
    const disabled = try parseOptions("compress-algo=2,compress-level=0,s2k-count=1024");
    const plain = try parseOptions("s2k-count=1024");
    const uncompressed = try encrypt(a, plain, .binary, &data, "password", &entropy, 128 * 1024, &work);
    defer a.free(uncompressed);
    const explicit_level_zero = try encrypt(a, disabled, .binary, &data, "password", &entropy, 128 * 1024, &work);
    defer a.free(explicit_level_zero);
    try std.testing.expectEqualSlices(u8, uncompressed, explicit_level_zero);
}

test "pgcrypto polls while consuming compressed blocks that produce no output" {
    const a = std.testing.allocator;
    const Checkpoint = struct {
        fn check(ctx: ?*anyopaque) !void {
            const count: *usize = @ptrCast(@alignCast(ctx.?));
            count.* += 1;
            if (count.* == 4) return error.Canceled;
        }
    };
    var polls: usize = 0;
    var work: Context = .{ .alloc = a, .checkpoint = Checkpoint.check, .ptr = &polls };
    // An empty, nonfinal DEFLATE stored block is five bytes.
    var packet: [1 + 5 * 3000]u8 = undefined;
    packet[0] = @backingInt(Compression.zip);
    for (0..3000) |i| @memcpy(packet[1 + i * 5 ..][0..5], &[5]u8{ 0, 0, 0, 255, 255 });
    var output: SecretWriter = .{ .alloc = a, .limit = 8192 };
    defer output.deinit();
    try std.testing.expectError(error.Canceled, inflate(a, &packet, &output, &work));
    try std.testing.expectEqual(0, output.writer.end);
}

test "pgcrypto converts text line endings after authentication without changing bytea" {
    const a = std.testing.allocator;
    const data = "雪\na\r\nb\rc\n\r";
    const stored = "雪\r\na\r\r\nb\rc\r\n\r";
    const profile = try parseOptions("convert-crlf=1,s2k-count=1024");
    var work: Context = .{ .alloc = a };
    const entropy: [entropy_size]u8 = @splat(4);
    const text = try encrypt(a, profile, .text, data, "password", &entropy, 1024, &work);
    defer a.free(text);
    const literal = try decrypt(a, .text, text, "password", 1024, &work);
    defer a.free(literal);
    try std.testing.expectEqualStrings(stored, literal);
    const converted = try decryptWithOptions(a, profile, .text, text, "password", 1024, &work);
    defer a.free(converted);
    try std.testing.expectEqualStrings(data, converted);
    try std.testing.expectError(error.InvalidPgpMessage, decryptWithOptions(a, profile, .text, text, "wrong", 1024, &work));
    try std.testing.expectError(error.PgpValueTooLarge, encrypt(a, profile, .text, data, "password", &entropy, text.len - 1, &work));

    const binary = try encrypt(a, profile, .binary, data, "password", &entropy, 1024, &work);
    defer a.free(binary);
    const binary_data = try decryptWithOptions(a, profile, .binary, binary, "password", 1024, &work);
    defer a.free(binary_data);
    try std.testing.expectEqualStrings(data, binary_data);
}

test "pgcrypto CFB decryption preserves partial blocks and the cancellation boundary" {
    const Cancel = struct {
        polls: usize = 0,

        fn check(ptr: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.polls += 1;
            if (self.polls == 3) return error.QueryCanceled;
        }
    };
    const Aes = std.crypto.core.aes.Aes256;
    const key: [32]u8 = @splat(82);
    var plain: [8193]u8 = undefined;
    for (&plain, 0..) |*v, i| v.* = @truncate(i);
    var work: Context = .{ .alloc = std.testing.allocator };
    for ([_]usize{ 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 4095, 4096, 4097 }) |n| {
        inline for (.{ Cipher.aes128, Cipher.aes192, Cipher.aes256 }) |cipher| {
            var data = plain;
            const k = key[0..comptime cipher.keyLen()];
            try cryptCfb(cipher.provider(), false, data[0..n], k, &work);
            try cryptCfb(cipher.provider(), true, data[0..n], k, &work);
            try std.testing.expectEqualSlices(u8, &plain, &data);
        }
    }
    var data = plain;
    try cryptCfb(Aes, false, &data, &key, &work);
    const ciphertext = data;
    var cancel: Cancel = .{};
    var limited: Context = .{ .alloc = std.testing.allocator, .ptr = &cancel, .checkpoint = Cancel.check };
    try std.testing.expectError(error.QueryCanceled, cryptCfb(Aes, true, &data, &key, &limited));
    try std.testing.expectEqualSlices(u8, plain[0..4096], data[0..4096]);
    try std.testing.expectEqualSlices(u8, ciphertext[4096..], data[4096..]);
}

test "pgcrypto AES symmetric messages from PostgreSQL 18.7" {
    var work: Context = .{ .alloc = std.testing.allocator };
    // Generated with pgp_sym_encrypt or pgp_sym_encrypt_bytea on the named
    // server using AES-128 or AES-256 with SHA-1 or SHA-256 S2K.
    const cases = [_]struct { kind: Kind, value: []const u8, encrypted: []const u8 }{
        .{ .kind = .text, .value = "\x72\xc3\xa9\x73\x75\x6d\xc3\xa9\x20\xe2\x80\x94\x20\x41\x6e\x74\x66\x6c\x79", .encrypted = "c30d04070302c92e021b75feb9eb6ed24401988850f5f6f14de893dd179c76f58e752a700cac4478df2b348203e6b6a4514bc4498d558af8c2a7976ca51c3f411db4250de5a16438680ce125eb8c396f8df645c904" },
        .{ .kind = .binary, .value = "\x00\x01\xff\x80\x0d\x0a", .encrypted = "c30d040703027a5a63863603610e7ed2370100de0fef459bac373f1ca8c893d387c5bfdf0226f91bb41aca5aa76075b3c96994e0d5d2b6ebc8f47ae1518c5cd4ff9155c33546efa6" },
        .{ .kind = .text, .value = "", .encrypted = "c30d0407030260e13d06cf848dcc7cd231018fdd77830ad76236453d9e272427e19c4a28dd79d39d20dc3d857aac43fe173444adc30e0568f178c6ef093365a52921" },
        .{ .kind = .text, .value = "oracle fixture", .encrypted = "c30d040903027b509d50cfc6ec3069d23f01b5c45b311a0d3480bdfa4d1da60e876fa214b566c7214529ba4bb74546f24eeb9e2a37050e7eab3496a7d2ae31c1e21d45c3ce90886e2a240c14bb980ca9" },
        .{ .kind = .binary, .value = "\x00\x01\xff\x80\x0d\x0a", .encrypted = "c30d04070308031d967e9f23179b7cd2370131b66fbe4bee25a18e61199fd6480091a8406c1f2e2be4efa4f924da1143a0314a6f6e9a831ae5643963ec5c70a5110efd5bb7872fc3" },
        .{ .kind = .binary, .value = "\x00\x01\xff\x80\x0d\x0a", .encrypted = "c30d04090308f299a49f70c610f266d237018efb9dffe9672acd334035d97cda98e62da2f4ea55d837fc228760b3a1d24e8d5f28b5c4370adf166c6a81230ffcaffe2fef3438f798" },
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

test "pgcrypto reads PostgreSQL RIPEMD-160 S2K values without enabling new writes" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const profile = try parseOptions("cipher-algo=aes256,s2k-digest-algo=ripemd160,s2k-count=1024");
    const entropy: [entropy_size]u8 = @splat(7);
    try std.testing.expectError(error.PgpUnsupportedDigest, encrypt(a, profile, .text, "sample", "test", &entropy, 1024, &work));
    var buffer: [128]u8 = undefined;
    // PostgreSQL 18.7 AES-256 requires two derivation rounds for a 20-byte digest.
    const data = try std.fmt.hexToBytes(&buffer, "c30d04090303e363fd65b9800bb600d23701763ae9b52ae9444e5be4ebf258b819d2bbe0fce82ff7c25197a8052f7f6ccf8c815df10e09a2feb73dc760db4c579d987208ec8fd143");
    const recovered = try decrypt(a, .text, data, "test", 1024, &work);
    defer a.free(recovered);
    try std.testing.expectEqualStrings("sample", recovered);
    data[data.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, data, "test", 1024, &work));
}

test "pgcrypto reads PostgreSQL 18.7 values with simple and salted S2K" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const password = "legacy-fixture";
    const cases = [_]struct { kind: Kind, encrypted: []const u8 }{
        .{ .kind = .text, .encrypted = "c30404070002d23b01a0f93da913fa14beff8a9a99db00b282b5e8c2918263c789e46dd2ab71ed52458cbb4f56fcf2a32432582c4415198a17f9dee1dfe1ba79d5017e" },
        .{ .kind = .binary, .encrypted = "c325040700023aa268db5365a9b201153a44ac51fb1a396c87ef5b3d75707bd8bb2e6b6e525492d23401b59f7d94f0b7e5754055518e1febc3ad89ae9e93aa216658f1446b9b0ba976ccb5fe5fcc769a8216312283a425f38165a255fa" },
        .{ .kind = .text, .encrypted = "c30c04070102fa579a353deb8137d23b01205761984533cebecdd8ae010ce6751fca5cdae4212ddce75966b65d5c92447fae2cf6802982bc7e07b18546a76e20942cbdad7620aa2f3b160c" },
        .{ .kind = .binary, .encrypted = "c32d040701028e13f37e7af62ca4da70aed712bd92a388e9d981ee77c2912c17cc958cf01c72120cc7cd1c8b0e9be9d234014de0e60bdc5aa186f0208ff70b602727cecb595064d1d9cb6702f49f770b46f6eff1a655cefd235afb6480626382fee73f6ea6" },
    };
    for (cases) |case| {
        var buffer: [128]u8 = undefined;
        const encrypted = try std.fmt.hexToBytes(&buffer, case.encrypted);
        const recovered = try decrypt(a, case.kind, encrypted, password, 1024, &work);
        defer a.free(recovered);
        try std.testing.expectEqualStrings(if (case.kind == .text) "legacy 雪" else "\x00\xff\x7f", recovered);
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, case.kind, encrypted, "wrong key", 1024, &work));
        encrypted[encrypted.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, case.kind, encrypted, password, 1024, &work));
    }
}

test "pgcrypto symmetric S2K cipher selects the direct key or wraps the session key" {
    const a = std.testing.allocator;
    const entropy: [entropy_size]u8 = @splat(7);
    const data = "binary\x00\xff";
    // PostgreSQL 18.7 declares a 13-byte descriptor for a direct key.
    // A wrapped AES-256 key adds its algorithm octet and 32 key bytes.
    for ([_]struct { options: []const u8, cipher: Cipher, packet_len: u8 = 13 }{
        .{ .options = "cipher-algo=aes256", .cipher = .aes256 },
        .{ .options = "s2k-cipher-algo=aes256", .cipher = .aes256 },
        .{ .options = "cipher-algo=aes256,s2k-cipher-algo=aes128", .cipher = .aes128 },
        .{ .options = "s2k-cipher-algo=aes128,cipher-algo=aes256", .cipher = .aes128 },
        .{ .options = "cipher-algo=aes128,s2k-cipher-algo=aes256", .cipher = .aes256 },
        .{ .options = "cipher-algo=aes256,s2k-cipher-algo=aes192,sess-key=0", .cipher = .aes192 },
        .{ .options = "cipher-algo=aes192,s2k-cipher-algo=aes256,sess-key=1,sess-key=0", .cipher = .aes256 },
        .{ .options = "cipher-algo=aes256,s2k-cipher-algo=aes128,sess-key=1", .cipher = .aes128, .packet_len = 46 },
    }) |case| {
        var work: Context = .{ .alloc = a };
        const options = try parseOptions(case.options);
        const message = try encrypt(a, options, .binary, data, "fixture", &entropy, 1024, &work);
        defer a.free(message);
        try std.testing.expectEqualSlices(u8, &.{ 0xc3, case.packet_len, 4, @backingInt(case.cipher), 3, 2 }, message[0..6]);
        const clear = try decrypt(a, .binary, message, "fixture", 1024, &work);
        defer a.free(clear);
        try std.testing.expectEqualSlices(u8, data, clear);
    }
}

test "pgcrypto decrypts PostgreSQL messages with independent AES session keys" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const entropy: [entropy_size]u8 = @splat(7);
    const password = "fixture pass";
    const cases = [_]struct { options: []const u8, encrypted: []const u8 }{
        .{
            .options = "cipher-algo=aes192,s2k-cipher-algo=aes256,sess-key=1,s2k-count=1024",
            .encrypted = "c326040903022677365120e92dac00a552378f6defcc2d115633f55f7682ef80d1d613ad43db343fd23c010b3e26b34c0483a5e22d3b055ae36f124896f4e51f6d6ce5f577343133091924cd340cf1ec4e68d57d9c0fb89640ca5bb200eebdbd97f2aee4950e",
        },
        .{
            .options = "cipher-algo=aes128,s2k-cipher-algo=aes192,sess-key=1,s2k-count=1024",
            .encrypted = "c31e04080302ec82b166194306cd00e0eddda427db9c875913c84d6a79798b19d23c0190b7ab9901f0a1e10312a3de8a9cbf8ca5efef1ad1bd7fd995966fb3bd13c9297961c9d72a65af9318495d6536cc8e3927c22e6ba328ab02eaebb0",
        },
        .{
            .options = "cipher-algo=aes128,s2k-cipher-algo=aes256,sess-key=1,s2k-count=1024",
            .encrypted = "c31e04090302944bd118dfd736df005efc5613668026b0f3cc5160b95a3bd4a7d23c012333732611d1784f92311086ad6e3c48f7930c454da9e59d7e5b5a4cb60d11993b15d2a9d8bdf0fcc1d4b86a36e44a7653f16e74e2abf7e987cc8d",
        },
        .{
            .options = "cipher-algo=aes256,s2k-cipher-algo=aes128,sess-key=1,s2k-count=1024",
            .encrypted = "c32e04070302269d6e15fc6e078a0023f372650527f2d80d7bda97d2b62382c5bdbe9e9419c332e1b2ccd0f8244e85e0d23c018b3bf5a6867e3b6ad4acf497c0a016896e98742cf889e0c7b93ce9939bfae65db3bb4c1c0b7092eac86bf21ba522ffb07484a38f7672e2ee0ee282",
        },
    };
    for (cases) |case| {
        var buffer: [128]u8 = undefined;
        const from_postgres = try std.fmt.hexToBytes(&buffer, case.encrypted);
        const options = try parseOptions(case.options);
        const generated = try encrypt(a, options, .text, "session key", password, &entropy, 1024, &work);
        defer a.free(generated);
        try std.testing.expectEqualSlices(u8, from_postgres[0..6], generated[0..6]);
        for ([_][]u8{ from_postgres, generated }) |message| {
            const value = try decrypt(a, .text, message, password, 1024, &work);
            defer a.free(value);
            try std.testing.expectEqualStrings("session key", value);
            try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, message, "wrong", 1024, &work));
            message[2 + s2k_packet_len] ^= 1;
            try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, message, password, 1024, &work));
        }
    }
}

test "pgcrypto rejects an empty passphrase before processing a value" {
    var work: Context = .{ .alloc = std.testing.allocator };
    const entropy: [entropy_size]u8 = @splat(0);
    for ([_]Kind{ .text, .binary }) |kind| {
        try std.testing.expectError(error.PgpEmptyPassphrase, encrypt(std.testing.failing_allocator, .{}, kind, "", "", &entropy, 1024, &work));
        try std.testing.expectError(error.PgpEmptyPassphrase, decrypt(std.testing.failing_allocator, kind, "", "", 1024, &work));
    }
}

test "pgcrypto reads streaming literals and compressed messages accepted by PostgreSQL" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    // GnuPG 2.5.24, AES256/SHA256, stdin with none, ZIP and ZLIB.
    for ([_][]const u8{
        "8c0d04090308956dcf77e90f037860d23d01b6662cf0cdeaa6f25681d456d3272053546adfa68fc1b2f681eb3f4a1a420586aa240ad546868135eadb9656a7642e09949a48fca94e7919012e59b9",
        "8c0d040903081fe0ca158e20cbfe60d2410131507f4881668506e61376555fadbac4c295000d572f01a25bea5171fa1c40bd524a7f2eec38daeb92fb2de8e0e7c4d71222cf9ca2c9a7a73d68e5b07481faea",
        "8c0d04090308e6789dc6711a471f60d24701ada4e30c80337e02da703d150bcf3168c2042292e1b10e0fb01d0a2cf7751ca6fe08da311591bee8316bd9fe66232ac715c57f8b10beb6bda749ade6982e989d9a90a56b19b8",
        // AES256/SHA256 algorithm-zero containers verified with PostgreSQL
        // 18.7, first definite length and then old-format indeterminate.
        "c30d04090308616263646566676800d2400141592232cbb14998b4a64f540e22b69b69e0431b3ba5245ee9bc0b9629a54a6ca7ba81fbd5ecc13ffafa650213b6d682c620ac50cafa3db919f344701c0bc9",
        "c30d04090308616263646566676800d23f0141592232cbb14998b4a64f540e22b69b69e0280ef07c543ce9bc0b965db45c6b3a3b0f96526250d47997af5e61647385b9bd3ad140b70c6953eeb7627a80",
    }) |hex| {
        var buf: [128]u8 = undefined;
        const message = try std.fmt.hexToBytes(&buf, hex);
        const recovered = try decrypt(a, .binary, message, "fixture", 1024, &work);
        defer a.free(recovered);
        try std.testing.expectEqualStrings("test message", recovered);
        message[message.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .binary, message, "fixture", 1024, &work));
    }
}

test "pgcrypto borrows a literal from an authenticated fragmented algorithm-zero container" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const source: [512]u8 = @splat('x');
    const entropy: [entropy_size]u8 = @splat(11);
    const options = try parseOptions("s2k-count=1024");
    // Reserve four bytes of literal data for the container header, its
    // algorithm octet and the length of the terminal fragment.
    const message = try encrypt(a, options, .text, &source ++ "xxxx", "fixture", &entropy, 1024, &work);
    defer a.free(message);
    var input: []const u8 = message;
    const session = try Packet.read(a, &input, 3, s2k_packet_len, &work);
    defer session.deinit(a);
    const encrypted = try Packet.read(a, &input, 18, 1024, &work);
    defer encrypted.deinit(a);
    const body = message[message.len - encrypted.bytes.len + 1 ..];
    var writer: std.Io.Writer = .fixed(body);
    try writer.writeAll(entropy[0..16]);
    try writer.writeAll(entropy[14..16]);
    try writer.writeAll(&.{ 0xc8, 224 + 9, 0 });
    try writeLiteralHeader(&writer, options, .text, 6 + source.len);
    const split = 18 + 2 + 512 - writer.end;
    try writer.writeAll(source[0..split]);
    try writer.writeByte(@intCast(source.len - split));
    try writer.writeAll(source[split..]);
    try writer.writeAll(&mdc_header);
    try mdc(writer.buffered(), body[writer.end..][0..20], &work);
    try crypt(false, options, body, "fixture", entropy[16..24], options.s2k_count_code, &work);
    const clear = try decrypt(a, .text, message, "fixture", 1024, &work);
    defer a.free(clear);
    try std.testing.expectEqualSlices(u8, &source, clear);
}

test "pgcrypto legacy framing and envelope markers preserve authentication" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const entropy: [entropy_size]u8 = @splat(9);
    const message = try encrypt(a, try parseOptions("s2k-count=1024"), .text, "original", "secret", &entropy, 1024, &work);
    defer a.free(message);
    const marker = "\xa8\x03PGP";
    const split = 2 + s2k_packet_len;
    for ([_][]const u8{ "\x8c\x0d", "\x8d\x00\x0d", "\x8e\x00\x00\x00\x0d" }) |header| {
        const framed = try std.mem.concat(a, u8, &.{ marker, header, message[2..split], "\xca\x03PGP", message[split..], marker });
        defer a.free(framed);
        const value = try decrypt(a, .text, framed, "secret", 1024, &work);
        defer a.free(value);
        try std.testing.expectEqualStrings("original", value);
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, framed[0 .. framed.len - 1], "secret", 1024, &work));
        framed[framed.len - marker.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, framed, "secret", 1024, &work));
    }
    for ([_]u8{ 0x0c, 0x8f, 0x84 }) |invalid| {
        message[0] = invalid;
        try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, message, "secret", 1024, &work));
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
        const bytes = try encrypt(alloc, .{}, .binary, source, "pgcrypto-fixture", &random, 20000, &work);
        defer alloc.free(bytes);
        const actual = try decrypt(alloc, .binary, bytes, "pgcrypto-fixture", 20000, &work);
        defer alloc.free(actual);
        try std.testing.expectEqualSlices(u8, source, actual);
    }
}

test "pgcrypto reads short PostgreSQL session and encrypted fragments with bounded work" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const entropy: [entropy_size]u8 = @splat(9);
    const opts = try parseOptions("s2k-count=1024,sess-key=1,cipher-algo=aes256");
    const message = try encrypt(a, opts, .text, "original", "secret", &entropy, 1024, &work);
    defer a.free(message);
    var framed: std.Io.Writer.Allocating = .init(a);
    defer framed.deinit();
    var rest: []const u8 = message;
    for ([_]u8{ 0xc3, 0xd2 }) |tag| {
        try std.testing.expectEqual(tag, rest[0]);
        const n = rest[1];
        try std.testing.expect(n < 192);
        try framed.writer.writeByte(tag);
        for (rest[2..][0..n]) |byte| try framed.writer.writeAll(&.{ 224, byte });
        try framed.writer.writeByte(0);
        rest = rest[2 + n ..];
    }
    const clear = try decrypt(a, .text, framed.written(), "secret", 1024, &work);
    defer a.free(clear);
    try std.testing.expectEqualStrings("original", clear);
    const bytes = framed.written();
    try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, bytes[0 .. bytes.len - 1], "secret", 1024, &work));
    bytes[bytes.len - 2] ^= 1;
    try std.testing.expectError(error.InvalidPgpMessage, decrypt(a, .text, bytes, "secret", 1024, &work));
    var limited: Context = .{ .alloc = std.testing.failing_allocator, .remaining = 4 };
    try std.testing.expectError(error.SqlProgramLimitExceeded, decrypt(limited.alloc, .text, bytes, "secret", 1024, &limited));
    var input: []const u8 = bytes;
    try std.testing.expectError(error.PgpValueTooLarge, Packet.read(std.testing.failing_allocator, &input, 3, 12, &work));
}

test "pgcrypto failed result allocation keeps ownership and clears discarded literal bytes" {
    const t = std.testing;
    var failing = std.testing.FailingAllocator.init(t.allocator, .{ .fail_index = 1, .resize_fail_index = 0 });
    const a = failing.allocator();
    var storage = try a.dupe(u8, "resultdiscarded");
    defer {
        std.crypto.secureZero(u8, storage);
        a.free(storage);
    }
    try t.expectError(error.OutOfMemory, finishLiteral(a, &storage, "result".len));
    try t.expectEqualStrings("result", storage[0.."result".len]);
    try t.expect(std.mem.allEqual(u8, storage["result".len..], 0));
}

test "pgcrypto imports an authenticated literal in one private buffer and preserves the caller input" {
    const t = std.testing;
    const a = t.allocator;
    var work: Context = .{ .alloc = a };
    const prefix: [8192]u8 = @splat('x');
    const text = &prefix ++ "\r\nend";
    const expected = &prefix ++ "\nend";
    const entropy: [entropy_size]u8 = @splat(17);
    const options = try parseOptions("s2k-count=1024");
    const message = try encrypt(a, options, .text, text, "fixture", &entropy, 16384, &work);
    defer a.free(message);
    const original = try a.dupe(u8, message);
    defer a.free(original);

    var scratch: [text.len + 128]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const clear = try decryptWithOptions(fixed.allocator(), .{ .convert_crlf = true }, .text, message, "fixture", 16384, &work);
    defer fixed.allocator().free(clear);
    try t.expectEqualStrings(expected, clear);
    try t.expectEqual(@as(usize, expected.len), fixed.end_index);
    try t.expectEqualSlices(u8, original, message);

    // A non-resizing allocator must get its own exact-length result.
    var no_resize = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    const binary = try decrypt(no_resize.allocator(), .binary, message, "fixture", 16384, &work);
    defer no_resize.allocator().free(binary);
    try t.expectEqualSlices(u8, text, binary);
    try t.expectEqualSlices(u8, original, message);
}

test "pgcrypto accepts partial packet lengths and requires a terminal fragment" {
    var work: Context = .{ .alloc = std.testing.allocator };
    const alloc = std.testing.allocator;
    const source: [1300]u8 = @splat(0x6e);
    var random: [entropy_size]u8 = undefined;
    try std.testing.io.randomSecure(&random);
    const message = try encrypt(alloc, .{}, .binary, &source, "partial", &random, 1500, &work);
    defer alloc.free(message);
    var input: []const u8 = message;
    const session = try Packet.read(alloc, &input, 3, 13, &work);
    defer session.deinit(alloc);
    const session_len = message.len - input.len;
    const data = try Packet.read(alloc, &input, 18, 1500, &work);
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
    // The size pass costs fewer than 256 units. Cancellation here occurs
    // after allocation, as the first 512-byte fragment is copied.
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Canceled;
        }
    };
    var canceled: Context = .{ .alloc = alloc, .since_poll = 0, .checkpoint = Cancel.check };
    var packet: []const u8 = partial.written()[session_len..];
    try std.testing.expectError(error.Canceled, Packet.read(alloc, &packet, 18, 1500, &canceled));
    // Only the assembled packet fits. The result reuses that allocation.
    var scratch: [source.len + 128]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&scratch);
    const recovered = try decrypt(bounded.allocator(), .binary, partial.written(), "partial", 1500, &work);
    defer bounded.allocator().free(recovered);
    try std.testing.expectEqualSlices(u8, &source, recovered);
}

test "pgcrypto profile diagnostics leave the effective options unchanged" {
    const settings = "cipher-algo=aes256,s2k-digest-algo=sha512,s2k-mode=3";
    const diagnostics = "EXPECT-CIPHER-ALGO=aes128,expect-disable-mdc=1,expect-compress-algo=1," ++
        "expect-sess-key=1,expect-s2k-mode=0,expect-s2k-count=1024,expect-s2k-digest-algo=sha1," ++
        "expect-s2k-cipher-algo=aes192,expect-unicode-mode=1";
    const expected = try parseOptions(settings);
    try std.testing.expectEqualDeep(expected, try parseOptions(settings ++ "," ++ diagnostics));
    try std.testing.expectEqualDeep(expected, try parseOptionsFor(diagnostics ++ "," ++ settings, .decrypt));
    for ([_][]const u8{ "expect-debug=1", "expect-compress-level=2", "expect-convert-crlf=1", "expect-cipher-algo=", "expect-disable-mdc=0,disable-mdc=1" }) |invalid| {
        try std.testing.expectError(error.PgpInvalidOption, parseOptions(invalid));
        try std.testing.expectError(error.PgpInvalidOption, parseOptionsFor(invalid, .decrypt));
    }
}

test "pgcrypto PostgreSQL read hints never enable unsupported writers or packet codecs" {
    const a = std.testing.allocator;
    var work: Context = .{ .alloc = a };
    const hints = "cipher-algo=BF,s2k-cipher-algo=twofish,compress-algo=3,convert-crlf=1";
    const read = try parseOptionsFor(hints, .decrypt);
    try std.testing.expectEqual(Options{ .convert_crlf = true }, read);
    for ([_][]const u8{ "cipher-algo=bf", "cipher-algo=Blowfish", "s2k-cipher-algo=3des", "cipher-algo=cast5", "s2k-cipher-algo=twofish" }) |hint| {
        try std.testing.expectEqual(Options{}, try parseOptionsFor(hint, .decrypt));
        try std.testing.expectError(error.PgpUnsupportedCipher, parseOptions(hint));
    }
    try std.testing.expectError(error.PgpInvalidOption, parseOptions("compress-algo=3"));
    try std.testing.expectError(error.PgpInvalidOption, parseOptionsFor("compress-algo=4", .decrypt));
    try std.testing.expectError(error.PgpUnsupportedCipher, parseOptionsFor("cipher-algo=cast", .decrypt));
    try std.testing.expectError(error.PgpUnsupportedCipher, parseOptionsFor("s2k-cipher-algo=des3", .decrypt));
    try std.testing.expectError(error.PgpInvalidOption, parseOptionsFor(hints ++ ",disable-mdc=1", .decrypt));

    const profile = try parseOptions("cipher-algo=aes256,s2k-cipher-algo=aes192,sess-key=1,compress-algo=2,s2k-count=1024");
    const entropy: [entropy_size]u8 = @splat(7);
    const message = try encrypt(a, profile, .text, "a\r\nb", "fixture", &entropy, 1024, &work);
    defer a.free(message);
    const recovered = try decryptWithOptions(a, read, .text, message, "fixture", 1024, &work);
    defer a.free(recovered);
    try std.testing.expectEqualStrings("a\nb", recovered);
    try std.testing.expectError(error.InvalidPgpMessage, decryptWithOptions(a, read, .text, message, "wrong", 1024, &work));
    // An actual Blowfish algorithm ID must still fail at packet dispatch.
    message[3] = 4;
    try std.testing.expectError(error.UnsupportedPgpProfile, decryptWithOptions(a, read, .binary, message, "fixture", 1024, &work));
}

test "pgcrypto SQL cipher options accept the supported PostgreSQL spellings" {
    for ([_][]const u8{ "", "cipher-algo=aes", "cipher-algo=aes128", "cipher-algo=aes256,cipher-algo=aes128" }) |options| try std.testing.expectEqual(Cipher.aes128, (try parseOptions(options)).cipher);
    for ([_][]const u8{ "CIPHER-ALGO = AES256 ", "cipher-algo=aes256,", "cipher-algo=aes256, compress-algo=0" }) |options| try std.testing.expectEqual(Cipher.aes256, (try parseOptions(options)).cipher);
    try std.testing.expectError(error.PgpUnsupportedCipher, parseOptions("cipher-algo=aes-256"));
    try std.testing.expectError(error.PgpInvalidOption, parseOptions(" "));
    try std.testing.expectError(error.PgpInvalidOption, parseOptions("x=y"));
    try std.testing.expectEqual(S2kHash.sha1, (try parseOptions("s2k-digest-algo=sha1")).s2k_hash);
    try std.testing.expectEqual(S2kHash.sha1, (try parseOptions("s2k-digest-algo=SHA-1")).s2k_hash);
    try std.testing.expectEqual(S2kHash.sha256, (try parseOptions("s2k-digest-algo=SHA256")).s2k_hash);
    try std.testing.expectEqual(S2kHash.sha384, (try parseOptions("s2k-digest-algo=SHA384")).s2k_hash);
    try std.testing.expectEqual(S2kHash.sha512, (try parseOptions("s2k-digest-algo=SHA512")).s2k_hash);
    var work: Context = .{ .alloc = std.testing.allocator };
    const legacy = try parseOptions("s2k-digest-algo=md5");
    try std.testing.expectError(error.PgpUnsupportedDigest, encrypt(work.alloc, legacy, .binary, "data", "password", &@as([entropy_size]u8, @splat(0)), 4096, &work));
    try std.testing.expectError(error.PgpUnsupportedDigest, parseOptions("s2k-digest-algo=unknown"));
    try std.testing.expectError(error.PgpInvalidOption, parseOptions("s2k-digest-algo="));
    try std.testing.expectError(error.PgpInvalidOption, parseOptions("cipher-algo="));
    try std.testing.expectEqual(Options{}, try parseOptions("s2k-mode=3,DISABLE-MDC = 0"));
    for ([_][]const u8{ "s2k-mode=3x", "s2k-mode=+03_0", "disable-mdc=off", "disable-mdc=0junk", "debug=0" }) |option|
        try std.testing.expectEqual(Options{}, try parseOptions(option));
    for ([_][]const u8{ "s2k-mode=0", "s2k-mode=1", "s2k-mode=3" }) |option|
        try std.testing.expectEqual(Options{}, try parseOptionsFor(option, .decrypt));
    for ([_][]const u8{ "s2k-mode=2", "s2k-mode=4", "s2k-mode=1,disable-mdc=1" }) |option|
        try std.testing.expectError(error.PgpInvalidOption, parseOptionsFor(option, .decrypt));
    for ([_][]const u8{ "s2k-mode=0", "s2k-mode=1", "s2k-mode=4", "s2k-mode=3 0", "disable-mdc=1", "disable-mdc=1x", "disable-mdc=-1", "debug=1", "sess-key=1=0", "s2k-count=1024 rest", "s2k-count=4294968320", "unicode-mode=0 trailing", "convert-crlf=ok text" }) |option|
        try std.testing.expectError(error.PgpInvalidOption, parseOptions(option));
    for ([_][]const u8{ "unicode-mode=1", "unicode-mode=+2", "unicode-mode=-1", "unicode-mode=09", "unicode-mode=1x" }) |option|
        try std.testing.expect((try parseOptions(option)).unicode_mode);
    for ([_][]const u8{ "", "unicode-mode=0", "unicode-mode=garbage", "unicode-mode=1,unicode-mode=0" }) |option|
        try std.testing.expect(!(try parseOptions(option)).unicode_mode);
    try std.testing.expectError(error.PgpInvalidOption, parseOptions("unicode-mode="));
}

test "pgcrypto numeric options apply atoi whitespace only inside numeric tokens" {
    const opts = try parseOptions("s2k-mode=\r3,s2k-count=\x0c1025\rmore,sess-key=\x0b1,unicode-mode=\r");
    try std.testing.expectEqual(@as(?u8, 1), opts.s2k_count_code);
    try std.testing.expect(opts.separate_session_key);
    try std.testing.expect(!opts.unicode_mode);
    try std.testing.expectError(error.PgpInvalidOption, parseOptions("cipher-algo\r=aes256"));
    try std.testing.expectError(error.PgpUnsupportedCipher, parseOptions("cipher-algo=aes256\r"));
    for ([_][]const u8{ "disable-mdc=\x0c1", "disable-mdc=\x0b-1", "debug=\r+1", "s2k-mode=\r1" }) |option|
        try std.testing.expectError(error.PgpInvalidOption, parseOptions(option));
}

test "pgcrypto Unicode mode sets the literal type only for text" {
    const alloc = std.testing.allocator;
    var work: Context = .{ .alloc = alloc };
    const entropy: [entropy_size]u8 = @splat(0);
    const cases = [_]struct { kind: Kind, mode: bool, literal_type: u8 }{
        .{ .kind = .text, .mode = false, .literal_type = 't' },
        .{ .kind = .text, .mode = true, .literal_type = 'u' },
        .{ .kind = .binary, .mode = true, .literal_type = 'b' },
    };
    for (cases) |case| {
        const options: Options = .{ .s2k_count_code = 0, .unicode_mode = case.mode };
        const message = try encrypt(alloc, options, case.kind, "résumé", "pass", &entropy, 1024, &work);
        defer alloc.free(message);
        var input: []const u8 = message;
        _ = try Packet.read(alloc, &input, 3, 13, &work);
        const encrypted = try Packet.read(alloc, &input, 18, 1024, &work);
        defer encrypted.deinit(alloc);
        const payload = try alloc.dupe(u8, encrypted.bytes[1..]);
        defer alloc.free(payload);
        try crypt(true, options, payload, "pass", entropy[16..24], 0, &work);
        input = payload[18..];
        const literal = try Packet.read(alloc, &input, 11, 1024, &work);
        defer literal.deinit(alloc);
        try std.testing.expectEqual(case.literal_type, literal.bytes[0]);
    }
}

test "pgcrypto S2K counts round upward across all OpenPGP work factors" {
    for (0..256) |i| {
        const code: u8 = @intCast(i);
        var buffer: [16]u8 = undefined;
        const exact = try std.fmt.bufPrint(&buffer, "{d}", .{s2kByteCount(code)});
        try std.testing.expectEqual(code, try parseS2kCount(exact));
        if (code != 0) {
            const rounded = try std.fmt.bufPrint(&buffer, "{d}", .{s2kByteCount(code - 1) + 1});
            try std.testing.expectEqual(code, try parseS2kCount(rounded));
        }
    }
    for ([_][]const u8{ "", "0", "1023", "65011713", "-1024", "0x400", "1234567890123456789" }) |bad| {
        try std.testing.expectError(error.PgpInvalidOption, parseS2kCount(bad));
    }
    for ([_][]const u8{ "1025", "+1025", "01025", "1025extra" }) |input| try std.testing.expectEqual(@as(u8, 1), try parseS2kCount(input));
    const options = try parseOptions("s2k-count=1024,s2k-count=12345");
    var work: Context = .{ .alloc = std.testing.allocator };
    const entropy: [entropy_size]u8 = @splat(0);
    const msg = try encrypt(std.testing.allocator, options, .binary, "value", "pass", &entropy, 1024, &work);
    defer std.testing.allocator.free(msg);
    try std.testing.expectEqual(@as(u8, 57), msg[14]);
    const recovered = try decrypt(std.testing.allocator, .binary, msg, "pass", 1024, &work);
    defer std.testing.allocator.free(recovered);
    try std.testing.expectEqualStrings("value", recovered);
    var limited: Context = .{ .alloc = std.testing.allocator, .remaining = 100 };
    const expensive = try parseOptions("s2k-count=65011712");
    try std.testing.expectError(error.SqlProgramLimitExceeded, encrypt(std.testing.allocator, expensive, .binary, "value", "pass", &entropy, 1024, &limited));
}

test "pgcrypto signing primary binds the ECDSA curve to canonical point framing" {
    // Prefixes through the uncompressed point marker from GnuPG 2.5.
    // The profile only inspects framing, never uses this point as a key.
    for ([_]struct { []const u8, usize }{
        .{ "046b20a04a13052b8104000a020304", 64 },
        .{ "046b20a04b13092b2403030208010107020304", 64 },
        .{ "046b20a04c13092b240303020801010b030304", 96 },
        .{ "046b20a04d13092b240303020801010d040304", 128 },
    }) |example| {
        var bytes: [148]u8 = @splat(0);
        const header = try std.fmt.hexToBytes(&bytes, example[0]);
        const body = bytes[0 .. header.len + example[1]];
        try validatePrimary(body);
        try std.testing.expectError(error.InvalidPgpMessage, validatePrimary(body[0 .. body.len - 1]));
        try std.testing.expectError(error.InvalidPgpMessage, validatePrimary(bytes[0 .. body.len + 1]));
        header[header.len - 1] = 2; // compressed point
        try std.testing.expectError(error.InvalidPgpMessage, validatePrimary(body));
        header[header.len - 1] = 4;
        header[header.len - 4] = 0xff;
        try std.testing.expectError(error.UnsupportedPgpProfile, validatePrimary(body));
    }
}

test "pgcrypto public sessions require one canonical encryption subkey and bounded work" {
    var work: Context = .{ .alloc = std.testing.allocator };
    // Synthetic public MPI for framing tests only. Real certificate
    // interoperability is checked with GnuPG and PostgreSQL over pgwire.
    const body = [_]u8{ 4, 0, 0, 0, 1, 1, 12, 0 } ++ @as([384]u8, @splat(255)) ++ [_]u8{ 0, 17, 1, 0, 1 };
    const primary = [_]u8{ 0x99, 1, 141 } ++ body;
    const subkey = [_]u8{ 0xb9, 1, 141 } ++ body;
    const cert = primary ++ subkey;
    const entropy: [entropy_size]u8 = @splat(17);
    const alloc = std.testing.allocator;
    const encrypted = try encryptPublic(alloc, .{}, .text, "hello", &cert, &entropy, std.testing.io, 4096, &work);
    defer alloc.free(encrypted);
    var expected: [16]u8 = undefined;
    var actual: [16]u8 = undefined;
    try std.testing.expectEqualStrings(try keyId(&cert, &expected, &work), try keyId(encrypted, &actual, &work));
    const dsa = [_]u8{ 4, 0, 0, 0, 1, 17, 12, 0 } ++ @as([384]u8, @splat(255)) ++
        [_]u8{ 1, 0 } ++ @as([32]u8, @splat(255)) ++ [_]u8{ 0, 2, 2, 0, 3, 4 };
    const signing = [_]u8{ 0x99, 1, 176 } ++ dsa;
    const signing_subkey = [_]u8{ 0xb9, 1, 176 } ++ dsa;
    const rsa = try publicRecipient(&cert, &work);
    // A comment can be fragmented and contain packet-looking bytes. It
    // cannot supply a recipient or obscure a duplicate encryption subkey.
    const comment = [_]u8{ 0xfd, 225, 0xce, 0x00, 1, 0xff };
    const commented = comment ++ primary ++ comment ++ subkey ++ comment;
    try std.testing.expectEqual(rsa.id, (try publicRecipient(&commented, &work)).id);
    try std.testing.expectEqualStrings(&expected, try keyId(&commented, &actual, &work));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(commented ++ subkey), &work));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(primary ++ [_]u8{ 0xfd, 255, 0, 0, 1, 144 } ++ subkey), &work));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(commented[0 .. commented.len - 1], &work));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(cert ++ [_]u8{ 0xfc, 0 }), &work));
    const ed = [_]u8{ 0x98, 51, 4, 0, 0, 0, 1, 22, 9, 0x2b, 6, 1, 4, 1, 0xda, 0x47, 15, 1 } ++
        [_]u8{ 1, 7, 0x40 } ++ @as([32]u8, @splat(1));
    try std.testing.expectEqual(rsa.id, (try publicRecipient(&(ed ++ subkey), &work)).id);
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&ed, &work));
    try std.testing.expectError(error.InvalidPgpMessage, validatePrimary(ed[2 .. ed.len - 1]));
    try std.testing.expectError(error.InvalidPgpMessage, validatePrimary(&(ed[2..].* ++ [_]u8{0})));
    var invalid_curve = ed;
    invalid_curve[7] = 19; // mismatched algorithm and curve
    try std.testing.expectError(error.UnsupportedPgpProfile, publicRecipient(&(invalid_curve ++ subkey), &work));
    invalid_curve = ed;
    invalid_curve[19] = 6; // noncanonical point bit length
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(invalid_curve ++ subkey), &work));
    invalid_curve = ed;
    invalid_curve[20] = 4; // wrong point marker
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(invalid_curve ++ subkey), &work));
    try std.testing.expectEqual(rsa.id, (try publicRecipient(&(signing ++ subkey), &work)).id);
    try std.testing.expectEqual(rsa.id, (try publicRecipient(&(cert ++ signing_subkey), &work)).id);
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(signing ++ signing_subkey), &work));
    var malformed = signing;
    malformed[signing.len - 1] = 1; // noncanonical MPI
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(malformed ++ subkey), &work));
    malformed[signing.len - 2] = 16; // truncated MPI
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(malformed ++ subkey), &work));
    try std.testing.expectError(error.InvalidPgpMessage, signingOnlyDsa(&(dsa ++ [_]u8{0})));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&primary, &work));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&subkey, &work));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(cert ++ subkey), &work));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(cert[0 .. cert.len - 1], &work));
    var damaged = cert;
    damaged[primary.len] = 0x9d; // secret subkey
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&damaged, &work));
    damaged = cert;
    damaged[primary.len + 9] = 8; // outside the accepted modulus widths
    try std.testing.expectError(error.UnsupportedPgpProfile, publicRecipient(&damaged, &work));
    damaged = cert;
    damaged[cert.len - 1] = 3;
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&damaged, &work));
    work.remaining = 100;
    try std.testing.expectError(error.SqlProgramLimitExceeded, encryptPublic(alloc, .{}, .text, "hello", &cert, &entropy, std.testing.io, 4096, &work));
}

test "pgcrypto accepts older signing keys without selecting a 2048-bit recipient" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    const recipient = [_]u8{ 0xb9, 1, 141, 4, 0, 0, 0, 1, 1, 12, 0 } ++ @as([384]u8, @splat(255)) ++ [_]u8{ 0, 17, 1, 0, 1 };
    const rsa = [_]u8{ 8, 0 } ++ @as([256]u8, @splat(255)) ++ [_]u8{ 0, 17, 1, 0, 1 };
    const primary = [_]u8{ 0x99, 1, 13, 4, 0, 0, 0, 1, 1 } ++ rsa;
    const signing = [_]u8{ 0xb9, 1, 13, 4, 0, 0, 0, 1, 3 } ++ rsa;
    const expected = try publicRecipient(&(primary ++ recipient), &work);
    try std.testing.expectEqual(@as(usize, 384), expected.width);
    try std.testing.expectEqual(expected.id, (try publicRecipient(&(primary ++ signing ++ recipient), &work)).id);
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(primary ++ signing), &work));
    inline for (.{ 1, 2 }) |algo| {
        const too_small = [_]u8{ 0xb9, 1, 13, 4, 0, 0, 0, 1, algo } ++ rsa;
        try std.testing.expectError(error.UnsupportedPgpProfile, publicRecipient(&(primary ++ too_small), &work));
    }
    inline for (.{ 224, 256 }) |bits| {
        const body = [_]u8{ 4, 0, 0, 0, 1, 17, 8, 0 } ++ @as([256]u8, @splat(255)) ++
            [_]u8{ bits >> 8, bits & 255 } ++ @as([bits / 8]u8, @splat(255)) ++ [_]u8{ 0, 2, 2, 0, 3, 4 };
        const dsa = [_]u8{ 0x99, body.len >> 8, body.len & 255 } ++ body;
        try std.testing.expectEqual(expected.id, (try publicRecipient(&(dsa ++ recipient), &work)).id);
        var invalid = dsa;
        invalid[3 + 8 + 256 + 1] = 160;
        try std.testing.expectError(error.UnsupportedPgpProfile, publicRecipient(&(invalid ++ recipient), &work));
    }
}

test "pgcrypto public encryption reads fragmented PostgreSQL certificates with bounded scratch" {
    // Synthetic public MPIs. PostgreSQL 18.7 returns the same recipient IDs
    // for these fragmented keys and their definite-length equivalents.
    const rsa = [_]u8{ 4, 0, 0, 0, 1, 1, 12, 0 } ++ @as([384]u8, @splat(255)) ++ [_]u8{ 0, 17, 1, 0, 1 };
    const primary = [_]u8{ 0xc6, 232 } ++ rsa[0..256].* ++ [_]u8{141} ++ rsa[256..].*;
    const subkey = [_]u8{ 0xce, 232 } ++ rsa[0..256].* ++ [_]u8{231} ++ rsa[256..384].* ++ [_]u8{13} ++ rsa[384..].*;
    const wide = [_]u8{ 4, 0, 0, 0, 1, 1, 16, 0 } ++ @as([512]u8, @splat(255)) ++ [_]u8{ 0, 17, 1, 0, 1 };
    const wide_subkey = [_]u8{ 0xce, 233 } ++ wide[0..512].* ++ [_]u8{13} ++ wide[512..].*;
    const user = [_]u8{ 0xcd, 234 } ++ @as([1024]u8, @splat('a')) ++ [_]u8{234} ++ @as([1024]u8, @splat('b')) ++ [_]u8{0};
    const signing = [_]u8{ 0xce, 232, 4, 0, 0, 0, 1, 3, 12, 0 } ++ @as([248]u8, @splat(0x81)) ++ [_]u8{141} ++ @as([136]u8, @splat(0x81)) ++ [_]u8{ 0, 17, 1, 0, 1 };
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    const alloc = std.testing.allocator;
    const entropy: [entropy_size]u8 = @splat(19);
    var id: [16]u8 = undefined;
    for ([_]struct { []const u8, []const u8 }{
        .{ &(primary ++ user ++ subkey ++ signing), "1AE1F88281748B86" },
        .{ &(primary ++ wide_subkey ++ signing), "8D8B9A25E4A54239" },
    }) |case| {
        const recipient = try publicRecipient(case[0], &work);
        try std.testing.expect(std.mem.allEqual(u8, recipient.modulus[0..recipient.width], 255));
        const encrypted = try encryptPublic(alloc, .{}, .binary, "fixture", case[0], &entropy, std.testing.io, 4096, &work);
        defer alloc.free(encrypted);
        try std.testing.expectEqualStrings(case[1], try keyId(encrypted, &id, &work));
    }
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(primary ++ subkey ++ wide_subkey), &work));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(primary ++ subkey[0..257].*), &work));
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(primary ++ subkey ++ user[0 .. user.len - 1].*), &work));
    const oversized = [_]u8{ 0xce, 235 } ++ @as([2048]u8, @splat(0)) ++ [_]u8{0};
    try std.testing.expectError(error.InvalidPgpMessage, publicRecipient(&(primary ++ oversized), &work));
    work.remaining = 10;
    try std.testing.expectError(error.SqlProgramLimitExceeded, publicRecipient(&(primary ++ user ++ subkey), &work));
}

test "pgcrypto large RSA recipients match PostgreSQL packet identifiers and charge before wrapping" {
    const alloc = std.testing.allocator;
    const primary = [_]u8{ 0x98, 51, 4, 0, 0, 0, 1, 22, 9, 0x2b, 6, 1, 4, 1, 0xda, 0x47, 15, 1 } ++
        [_]u8{ 1, 7, 0x40 } ++ @as([32]u8, @splat('c'));
    const entropy: [entropy_size]u8 = @splat(19);
    var id: [16]u8 = undefined;
    inline for (.{ 6144, 8192 }, .{ "D360D58F198906B7", "D92D6ECEB279A77D" }) |width, expected| {
        const body = [_]u8{ 4, 0, 0, 0, 1, 1, width >> 8, 0 } ++ @as([width / 8]u8, @splat(255)) ++ [_]u8{ 0, 17, 1, 0, 1 };
        const cert = primary ++ [_]u8{ 0xb9, body.len >> 8, body.len & 255 } ++ body;
        var work: Context = .{ .alloc = alloc };
        const encrypted = try encryptPublic(alloc, .{}, .binary, "fixture", &cert, &entropy, std.testing.io, 4096, &work);
        defer alloc.free(encrypted);
        try std.testing.expectEqualStrings(expected, try keyId(encrypted, &id, &work));
        // The 6144-bit packet needs two octets for the final fragment.
        const split = if (width == 6144) 512 else 1024;
        const partial = if (width == 6144) [_]u8{ 0xce, 233 } else [_]u8{ 0xce, 234 };
        const last = if (width == 6144) [_]u8{ 192, 77 } else [_]u8{13};
        const fragmented = primary ++ partial ++ body[0..split].* ++ last ++ body[split..].*;
        const wrapped = try encryptPublic(alloc, .{}, .text, "fixture", &fragmented, &entropy, std.testing.io, 4096, &work);
        defer alloc.free(wrapped);
        try std.testing.expectEqualStrings(expected, try keyId(wrapped, &id, &work));
        var invalid = cert;
        invalid[primary.len + 9] = 36; // Oversized modulus cannot select the largest provider.
        try std.testing.expectError(error.UnsupportedPgpProfile, publicRecipient(&invalid, &work));
        work.remaining = 10000;
        try std.testing.expectError(error.SqlProgramLimitExceeded, encryptPublic(alloc, .{}, .binary, "fixture", &cert, &entropy, std.testing.io, 4096, &work));
    }
}
