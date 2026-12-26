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

//! SQL crypt() compatibility only. Never used for database authentication.
const std = @import("std");
const bcrypt = @import("pgcrypto_bcrypt.zig");
const Context = @import("numeric/value.zig").Context;
const alphabet = "./0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
const default_rounds = 5000;
const max_rounds = 999_999_999;
const sql_round_limit = 1_000_000;
pub const max_length = "$6$rounds=999999999$".len + 16 + 1 + 86;

pub fn generate(out: *[max_length]u8, algorithm: []const u8, requested: i64, execution_io: ?std.Io, work: *Context) ![]const u8 {
    const id: u8 = if (std.ascii.eqlIgnoreCase(algorithm, "sha256crypt")) '5' else if (std.ascii.eqlIgnoreCase(algorithm, "sha512crypt")) '6' else {
        try bcrypt.generate(out[0..bcrypt.salt_length], algorithm, requested, execution_io, work);
        return out[0..bcrypt.salt_length];
    };
    const rounds = if (requested == 0) default_rounds else requested;
    if (rounds < 1000 or rounds > max_rounds) return error.InvalidPgcryptoSalt;
    if (rounds > sql_round_limit) return work.limit();
    try work.charge(16);
    const io = execution_io orelse return error.SqlEntropyUnavailable;
    const prefix = try std.fmt.bufPrint(out, "${c}$rounds={d}$", .{ id, rounds });
    const salt = out[prefix.len..][0..16];
    io.randomSecure(salt) catch |err| switch (err) {
        error.Canceled => return error.Canceled,
        else => return error.SqlEntropyUnavailable,
    };
    for (salt) |*c| c.* = alphabet[c.* & 63];
    return out[0 .. prefix.len + salt.len];
}

pub fn hash(out: *[max_length]u8, password: []const u8, setting: []const u8, work: *Context) ![]const u8 {
    if (std.mem.startsWith(u8, setting, "$1$")) return legacyMd5(out, password, setting[3..], work);
    if (!std.mem.startsWith(u8, setting, "$5$") and !std.mem.startsWith(u8, setting, "$6$")) {
        try bcrypt.hash(out[0..bcrypt.hash_length], password, setting, work);
        return out[0..bcrypt.hash_length];
    }
    var rest = setting[3..];
    var rounds: u32 = default_rounds;
    const explicit = std.mem.startsWith(u8, rest, "rounds=");
    if (explicit) {
        rest = rest["rounds=".len..];
        const end = std.mem.indexOfScalar(u8, rest, '$') orelse return error.InvalidPgcryptoRounds;
        try work.charge(1 + end / 64);
        var digits = std.mem.trimStart(u8, rest[0..end], " \t\r\n\x0b\x0c");
        // PostgreSQL accepts signed counts in crypt settings, then clamps
        // negative values to the minimum. gen_salt has stricter bounds.
        const negative = digits.len != 0 and digits[0] == '-';
        if (negative or (digits.len != 0 and digits[0] == '+')) digits = digits[1..];
        if (digits.len == 0 and end != 0) return error.InvalidPgcryptoRounds;
        rounds = 0;
        for (digits, 0..) |d, i| {
            if (i % 4096 == 0) try work.poll();
            if (!std.ascii.isDigit(d)) return error.InvalidPgcryptoRounds;
            rounds = rounds *| 10 +| (d - '0');
        }
        rounds = if (negative) 1000 else std.math.clamp(rounds, 1000, max_rounds);
        rest = rest[end + 1 ..];
    }
    const salt = std.mem.sliceTo(rest[0..@min(rest.len, 16)], '$');
    for (salt) |c| if (std.mem.indexOfScalar(u8, alphabet, c) == null) return error.InvalidPgcryptoSalt;
    const prefix = if (explicit) try std.fmt.bufPrint(out, "${c}$rounds={d}${s}$", .{ setting[1], rounds, salt }) else try std.fmt.bufPrint(out, "${c}${s}$", .{ setting[1], salt });
    const len = if (setting[1] == '5')
        try derive(std.crypto.hash.sha2.Sha256, password, salt, rounds, out[prefix.len..], work)
    else
        try derive(std.crypto.hash.sha2.Sha512, password, salt, rounds, out[prefix.len..], work);
    return out[0 .. prefix.len + len];
}

// Recompute a complete PostgreSQL MD5-crypt value during migration. Keep
// raw settings and salt generation disabled for this legacy format.
fn legacyMd5(out: *[max_length]u8, password: []const u8, stored: []const u8, work: *Context) ![]const u8 {
    const H = std.crypto.hash.Md5;
    const width = 22;
    if (stored.len < width + 1 or stored.len > 8 + 1 + width) return error.InvalidPgcryptoSalt;
    const salt_len = stored.len - width - 1;
    if (stored[salt_len] != '$') return error.InvalidPgcryptoSalt;
    const salt = stored[0..salt_len];
    for (salt) |c| if (std.mem.indexOfScalar(u8, alphabet, c) == null) return error.InvalidPgcryptoSalt;
    const checksum = stored[salt_len + 1 ..];
    for (checksum) |c| if (std.mem.indexOfScalar(u8, alphabet, c) == null) return error.InvalidPgcryptoSalt;
    if (std.mem.indexOfScalar(u8, alphabet[0..4], checksum[width - 1]) == null) return error.InvalidPgcryptoSalt;

    if (password.len > 4096) return work.limit();
    const n: u64 = password.len;
    const per_round = 2 + (2 * n + salt.len + H.digest_length) / H.block_length;
    try work.charge(8 + 4 * n / H.block_length + 1000 * per_round);
    try work.poll();
    var ctx = H.init(.{});
    defer std.crypto.secureZero(u8, std.mem.asBytes(&ctx));
    var current: [H.digest_length]u8 = undefined;
    defer std.crypto.secureZero(u8, &current);
    ctx.update(password);
    ctx.update(salt);
    ctx.update(password);
    ctx.final(&current);

    ctx = H.init(.{});
    ctx.update(password);
    ctx.update("$1$");
    ctx.update(salt);
    repeated(&ctx, &current, password.len);
    var bits = password.len;
    while (bits != 0) : (bits >>= 1) ctx.update(if (bits & 1 != 0) "\x00" else password[0..1]);
    ctx.final(&current);
    for (0..1000) |i| {
        try work.pollCheckpoint(per_round);
        ctx = H.init(.{});
        ctx.update(if (i & 1 != 0) password else &current);
        if (i % 3 != 0) ctx.update(salt);
        if (i % 7 != 0) ctx.update(password);
        ctx.update(if (i & 1 != 0) &current else password);
        ctx.final(&current);
    }
    try work.poll();
    const prefix = try std.fmt.bufPrint(out, "$1${s}$", .{salt});
    const dst = out[prefix.len..][0..width];
    // MD5-crypt transposes three columns, moving byte 5 into byte 16's
    // position and emitting byte 11 as the final two characters.
    for (0..5) |i| {
        const low = if (i == 4) current[5] else current[i + 12];
        const word = (@as(u32, current[i]) << 16) | (@as(u32, current[i + 6]) << 8) | low;
        encode(dst[4 * i ..][0..4], word);
    }
    encode(dst[20..22], current[11]);
    return out[0 .. prefix.len + width];
}

// Feed a repeated digest directly instead of materializing a password-sized buffer.
fn repeated(ctx: anytype, digest: []const u8, count: usize) void {
    var n = count;
    while (n >= digest.len) : (n -= digest.len) ctx.update(digest);
    ctx.update(digest[0..n]);
}

fn derive(comptime H: type, password: []const u8, salt: []const u8, rounds: u32, out: []u8, work: *Context) !usize {
    // SHA-crypt's P sequence hashes the entire input once per input byte.
    // Admit that quadratic cost and the longest round before doing either.
    if (password.len > 4096 or rounds > sql_round_limit) return work.limit();
    const n: u64 = password.len;
    const per_round = 2 + (2 * n + salt.len + H.digest_length) / H.block_length;
    try work.charge(100 + (n * n + 20 * n) / H.block_length + per_round * rounds);
    try work.poll();
    var ctx = H.init(.{});
    defer std.crypto.secureZero(u8, std.mem.asBytes(&ctx));
    var current: [H.digest_length]u8 = undefined;
    defer std.crypto.secureZero(u8, &current);
    ctx.update(password);
    ctx.update(salt);
    ctx.update(password);
    ctx.final(&current);

    ctx = H.init(.{});
    ctx.update(password);
    ctx.update(salt);
    repeated(&ctx, &current, password.len);
    var bits = password.len;
    while (bits != 0) : (bits >>= 1) ctx.update(if (bits & 1 != 0) &current else password);
    ctx.final(&current);

    var p: [H.digest_length]u8 = undefined;
    defer std.crypto.secureZero(u8, &p);
    ctx = H.init(.{});
    for (0..password.len) |_| {
        try work.pollCheckpoint(1 + n / H.block_length);
        ctx.update(password);
    }
    ctx.final(&p);
    var s: [H.digest_length]u8 = undefined;
    defer std.crypto.secureZero(u8, &s);
    ctx = H.init(.{});
    for (0..16 + @as(usize, current[0])) |_| ctx.update(salt);
    ctx.final(&s);
    for (0..rounds) |i| {
        try work.pollCheckpoint(per_round);
        ctx = H.init(.{});
        if (i & 1 != 0) repeated(&ctx, &p, password.len) else ctx.update(&current);
        if (i % 3 != 0) ctx.update(s[0..salt.len]);
        if (i % 7 != 0) repeated(&ctx, &p, password.len);
        if (i & 1 != 0) ctx.update(&current) else repeated(&ctx, &p, password.len);
        ctx.final(&current);
    }
    try work.poll();
    // SHA-crypt permutes three columns in opposite directions for the
    // two widths, then emits each group least-significant sextet first.
    const rows = H.digest_length / 3;
    for (0..rows) |i| {
        const shift = if (H.digest_length == 32) 3 - i % 3 else i % 3;
        var word: u32 = 0;
        for (0..3) |j| word = (word << 8) | current[i + ((shift + j) % 3) * rows];
        encode(out[i * 4 ..][0..4], word);
    }
    if (H.digest_length == 32) {
        encode(out[40..43], std.mem.readInt(u16, current[30..32], .little));
        return 43;
    }
    encode(out[84..86], current[63]);
    return 86;
}

fn encode(dst: []u8, input: u32) void {
    var word = input;
    for (dst) |*byte| {
        byte.* = alphabet[word & 63];
        word >>= 6;
    }
}

test "pgcrypto SHA crypt matches PostgreSQL 18.7 settings and stored values" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var out: [max_length]u8 = undefined;
    const long: [100]u8 = @splat('x');
    for ([_]struct { []const u8, []const u8, []const u8 }{
        .{ "abc", "$5$rounds=-1001$foo", "$5$rounds=1000$foo$Ukj69zVq1gekR6SzUCkI6fhuNR7P6h2qCYikrW1AFWD" },
        .{ "abc", "$6$rounds= -1234$foo", "$6$rounds=1000$foo$tJ8XRebQXBRX6ucW.C4DLAI2xv9oz1rxkVT2gBAxhaS1e8W4KIct/Ak/UcaAsQRIWwSKNUHwzAy50nzLIiTkJ." },
        .{ "sample", "$5$abc", "$5$abc$IomYiRsKw6D8NjdBcGhoqaTsy.Xsd71mbhRntZB/j4/" },
        .{ "sample", "$6$abc", "$6$abc$iOUSAsbHOr2YKfKXKqIPMO5YvZ5ztuZmadyjMzA3aqAXDknJREgBhT.YpE/IzRtq6jc0ql2BgP9w/5NiMRq/u." },
        .{ "", "$5$rounds=1000$saltsalt", "$5$rounds=1000$saltsalt$Naw4j7Jsi9DJmo461n8iSYTXTcY98Ufoq.Xsn7KkFN7" },
        .{ "same-é-雪", "$6$rounds=1000$saltsalt", "$6$rounds=1000$saltsalt$NpNSMbt8Vh15uTKcU3vsIloQ/3BbIhATfvMRIuFO9UbW8.X0TmEYtIhHtMpG70tCArzr7mYU71zLrjUjbxj8R0" },
        .{ &long, "$5$rounds=1000$saltsalt", "$5$rounds=1000$saltsalt$JNOV7s7vjB0PhhHN66UrF2vaTAa/vNtrNtsDt.YBfh6" },
        .{ "sample", "$6$rounds=999$abc", "$6$rounds=1000$abc$JF4KRWNmSaifiK4LF7rwJ3VPlXEVVF5KsuJjz6/H8If9MpR1.Nqr6zYlxKOtg0xrRsJ5mpZOZdb8mjI1H0UxP." },
    }) |case| {
        try std.testing.expectEqualStrings(case[2], try hash(&out, case[0], case[1], &work));
        try std.testing.expectEqualStrings(case[2], try hash(&out, case[0], case[2], &work));
    }
}

test "pgcrypto SHA crypt limits work before expansion and polls inside rounds" {
    var out: [max_length]u8 = undefined;
    const base: Context = .{ .alloc = std.testing.failing_allocator };
    var work = base;
    try std.testing.expectError(error.SqlEntropyUnavailable, generate(&out, "SHA512CRYPT", 0, null, &work));
    const salt = try generate(&out, "sha256crypt", 0, std.testing.io, &work);
    try std.testing.expectEqualStrings("$5$rounds=5000$", salt[0..15]);
    try std.testing.expectEqual(@as(usize, 31), salt.len);
    for ([_]i64{ -1, 999, 1_000_000_000 }) |count|
        try std.testing.expectError(error.InvalidPgcryptoSalt, generate(&out, "sha256crypt", count, null, &work));
    try std.testing.expectError(error.InvalidPgcryptoSalt, hash(&out, "abc", "$5$invalid!", &work));
    for ([_][]const u8{ "1_000", "-", "--1", "-12x" }) |invalid| {
        var setting: [32]u8 = undefined;
        const value = try std.fmt.bufPrint(&setting, "$6$rounds={s}$salt", .{invalid});
        try std.testing.expectError(error.InvalidPgcryptoRounds, hash(&out, "abc", value, &work));
    }
    try std.testing.expectError(error.SqlProgramLimitExceeded, generate(&out, "sha512crypt", 1_000_001, null, &work));
    work = base;
    try std.testing.expectError(error.SqlProgramLimitExceeded, hash(&out, "abc", "$6$rounds=99999999999999999999$s", &work));
    work = base;
    const long = @as([4097]u8, @splat('a'));
    try std.testing.expectError(error.SqlProgramLimitExceeded, hash(&out, &long, "$5$abc", &work));
    work = base;
    work.remaining = 40;
    try std.testing.expectError(error.SqlProgramLimitExceeded, hash(&out, "abc", "$5$abc", &work));
    const Stop = struct {
        fn check(ptr: ?*anyopaque) !void {
            const polls: *usize = @ptrCast(@alignCast(ptr.?));
            polls.* += 1;
            if (polls.* == 5) return error.QueryCanceled;
        }
    };
    var polls: usize = 0;
    work = .{ .alloc = std.testing.failing_allocator, .checkpoint = Stop.check, .ptr = &polls };
    try std.testing.expectError(error.QueryCanceled, hash(&out, "abc", "$6$abc", &work));
}

test "pgcrypto recomputes complete PostgreSQL 18.7 MD5 crypt migration values" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var out: [max_length]u8 = undefined;
    for ([_]struct { []const u8, []const u8 }{
        .{ "", "$1$$qRPK7m23GJusamGpoGLby/" },
        .{ "abc", "$1$test$jeNZ1Nz0PJhPokb.ob4SB/" },
        .{ "雪-plain", "$1$xy/z.A12$8nBeEcyMX6FSCayxNpRVM0" },
        .{ &@as([16]u8, @splat('a')), "$1$z$hBOgCK/XO5dMswM.jwHT3." },
        .{ &@as([17]u8, @splat('a')), "$1$z$oMOqkP.mF0s8JIWMeonDl0" },
        .{ &@as([73]u8, @splat('a')), "$1$abcdefgh$QwrTivECdNIL2NgaknwaE." },
    }) |case| try std.testing.expectEqualStrings(case[1], try hash(&out, case[0], case[1], &work));

    const stored = "$1$test$jeNZ1Nz0PJhPokb.ob4SB/";
    try std.testing.expect(!std.mem.eql(u8, stored, try hash(&out, "other", stored, &work)));
    for ([_][]const u8{ "$1$test", "$1$test$", "$1$toolongsalt$jeNZ1Nz0PJhPokb.ob4SB/", "$1$test$jeNZ1Nz0PJhPokb.ob4SBx" }) |invalid|
        try std.testing.expectError(error.InvalidPgcryptoSalt, hash(&out, "abc", invalid, &work));
    const boundary: [4096]u8 = @splat('a');
    _ = try hash(&out, &boundary, stored, &work);
    const too_long: [4097]u8 = @splat('a');
    try std.testing.expectError(error.SqlProgramLimitExceeded, hash(&out, &too_long, stored, &work));
    work = .{ .alloc = std.testing.failing_allocator, .remaining = 40 };
    try std.testing.expectError(error.SqlProgramLimitExceeded, hash(&out, "abc", stored, &work));
}
