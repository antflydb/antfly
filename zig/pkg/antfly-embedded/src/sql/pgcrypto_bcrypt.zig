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

//! PostgreSQL pgcrypto bcrypt SQL compatibility. The server user manager
//! has independent hashing, password-length and authentication policies.
const std = @import("std");
const bcrypt = std.crypto.pwhash.bcrypt;
const Context = @import("numeric/value.zig").Context;
const alphabet = "./ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789".*;
const encoder = std.base64.Base64Encoder.init(alphabet, null);
const decoder = std.base64.Base64Decoder.init(alphabet, null);

pub const salt_length = 29;
pub const hash_length = bcrypt.hash_length;

fn cost(requested: i64, work: *Context) !u6 {
    if (requested < 4 or requested > 31) return error.InvalidPgcryptoSalt;
    // The synchronous provider has no cancellation callback. Bound the
    // maximum work of a single call even with a larger execution budget.
    if (requested > 12) return work.limit();
    return @intCast(requested);
}

pub fn generate(out: *[salt_length]u8, algorithm: []const u8, requested: i64, execution_io: ?std.Io, work: *Context) !void {
    if (!std.ascii.eqlIgnoreCase(algorithm, "bf")) return error.InvalidPgcryptoSalt;
    const rounds = try cost(if (requested == 0) 6 else requested, work);
    var salt: [bcrypt.salt_length]u8 = undefined;
    defer std.crypto.secureZero(u8, &salt);
    try work.charge(salt.len);
    const io = execution_io orelse return error.SqlEntropyUnavailable;
    io.randomSecure(&salt) catch |err| switch (err) {
        error.Canceled => return error.Canceled,
        else => return error.SqlEntropyUnavailable,
    };
    out[0..7].* = "$2a$00$".*;
    out[4] += rounds / 10;
    out[5] += rounds % 10;
    _ = encoder.encode(out[7..], &salt);
}

pub fn hash(out: *[hash_length]u8, value: []const u8, setting: []const u8, work: *Context) !void {
    // A stored hash is also a valid setting. Only the 29-byte prefix
    // selects the algorithm, work factor and salt.
    if (setting.len < salt_length or !std.mem.startsWith(u8, setting, "$2a$") or
        setting[6] != '$' or !std.ascii.isDigit(setting[4]) or !std.ascii.isDigit(setting[5]))
        return error.InvalidPgcryptoSalt;
    const requested = (setting[4] - '0') * 10 + (setting[5] - '0');
    var encoded = setting[7..salt_length].*;
    // pgcrypto ignores the four unused low bits in the final salt symbol.
    const last = std.mem.indexOfScalar(u8, &alphabet, encoded[encoded.len - 1]) orelse return error.InvalidPgcryptoSalt;
    encoded[encoded.len - 1] = alphabet[last & 0x30];
    var salt: [bcrypt.salt_length]u8 = undefined;
    defer std.crypto.secureZero(u8, &salt);
    decoder.decode(&salt, &encoded) catch return error.InvalidPgcryptoSalt;
    const rounds = try cost(requested, work);
    try work.charge(@as(u64, 8) << rounds);
    try work.poll();
    errdefer std.crypto.secureZero(u8, out);
    _ = try bcrypt.strHashWithSalt(value, .{
        .params = .{ .rounds_log = rounds, .silently_truncate_password = true },
        .encoding = .crypt,
    }, out, salt);
    // Zig emits the modern $2b$ label. pgcrypto's corrected $2a$ profile
    // uses this same bcrypt computation for PostgreSQL UTF-8 text.
    out[2] = 'a';
    try work.poll();
}

test "pgcrypto bcrypt uses PostgreSQL 18.7 UTF-8 vectors, stored settings and canonical salts" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    const setting = "$2a$04$abcdefghijklmnopqrstuu";
    var out: [hash_length]u8 = undefined;
    const long: [80]u8 = @splat('a');
    for ([_]struct { []const u8, []const u8 }{
        .{ "sample", "ydU6YQc1eUh/8vJEy9.ZpcCXhJ/I0vS" },
        .{ "", "byCG3zY1GIXMyxfivm.ClDiInHzxjiq" },
        .{ "same-é-雪", "JRZGmOHVYGr45NvoAxpNAdQ2uQr/RBy" },
        .{ &long, "BzzIgyKkz7xMWYSzkIjUSnxEQFQ0WNe" },
    }) |case| {
        try hash(&out, case[0], setting, &work);
        try std.testing.expectEqualStrings(setting, out[0..salt_length]);
        try std.testing.expectEqualStrings(case[1], out[salt_length..]);
    }
    const stored = out;
    try hash(&out, long[0..72], &stored, &work);
    try std.testing.expectEqualStrings(&stored, &out);
    try hash(&out, &long, "$2a$04$abcdefghijklmnopqrstuv", &work);
    try std.testing.expectEqualStrings(&stored, &out);
}

test "pgcrypto bcrypt enforces costs, work admission, entropy and cancellation" {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    var out: [hash_length]u8 = undefined;
    try std.testing.expectError(error.SqlEntropyUnavailable, generate(out[0..salt_length], "bf", 4, null, &work));
    for ([_]i64{ -1, 3, 32 }) |invalid|
        try std.testing.expectError(error.InvalidPgcryptoSalt, generate(out[0..salt_length], "bf", invalid, null, &work));
    for ([_][]const u8{ "", "$2a$03$abcdefghijklmnopqrstuu", "$2a$04$!bcdefghijklmnopqrstuu", "$2a$04$abcdefghijklmnopqrstu", "$2a$+4$abcdefghijklmnopqrstuu" }) |invalid|
        try std.testing.expectError(error.InvalidPgcryptoSalt, hash(&out, "", invalid, &work));
    try std.testing.expectError(error.SqlProgramLimitExceeded, hash(&out, "", "$2a$31$abcdefghijklmnopqrstuu", &work));
    work = .{ .alloc = std.testing.failing_allocator, .remaining = 127 };
    try std.testing.expectError(error.SqlProgramLimitExceeded, hash(&out, "", "$2a$04$abcdefghijklmnopqrstuu", &work));
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.QueryCanceled;
        }
    };
    work = .{ .alloc = std.testing.failing_allocator, .checkpoint = Cancel.check };
    try std.testing.expectError(error.QueryCanceled, hash(&out, "", "$2a$04$abcdefghijklmnopqrstuu", &work));
}
