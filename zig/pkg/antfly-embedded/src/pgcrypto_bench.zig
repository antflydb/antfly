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

//! Isolate raw SQL AES decryption and an output check from pgwire, setup
//! and allocation. Use the same inputs and work budget for all key widths.
const std = @import("std");
const Context = @import("sql/numeric/value.zig").Context;
const Cipher = @import("sql/pgcrypto_cipher.zig").Cipher;

fn now() i96 {
    return std.Io.Timestamp.now(std.testing.io, .awake).nanoseconds;
}

fn measure(mode: []const u8, key: []const u8, input: []const u8, expected: []const u8, out: []u8) !i96 {
    var work: Context = .{ .alloc = std.testing.failing_allocator };
    const dec = try Cipher.parse(mode, true, &work);
    const start = now();
    for (0..64) |_| {
        const len = try dec.transform(out, input, key, "iv", &work);
        if (len != expected.len or !std.mem.eql(u8, expected, out)) return error.WrongOutput;
        std.mem.doNotOptimizeAway(out.ptr);
    }
    return now() - start;
}

test "raw SQL AES decryption benchmark" {
    const n = 256 * 1024;
    const a = std.testing.allocator;
    const plain = try a.alloc(u8, n);
    defer a.free(plain);
    const secret = try a.alloc(u8, n);
    defer a.free(secret);
    const out = try a.alloc(u8, n);
    defer a.free(out);
    for (plain, 0..) |*v, i| v.* = @truncate(i * 359 + 11);
    const key: [32]u8 = @splat(17);
    for ([_][]const u8{ "aes-cbc/pad:none", "aes-ecb/pad:none" }) |mode| {
        for ([_]usize{ 16, 24, 32 }) |k| {
            var work: Context = .{ .alloc = std.testing.failing_allocator };
            const enc = try Cipher.parse(mode, false, &work);
            _ = try enc.transform(secret, plain, key[0..k], "iv", &work);
            var times: [9]i96 = undefined;
            _ = try measure(mode, key[0..k], secret, plain, out);
            for (&times) |*time| time.* = try measure(mode, key[0..k], secret, plain, out);
            std.mem.sort(i96, &times, {}, std.sort.asc(i96));
            std.debug.print("mode={s} key_bits={d} bytes={d} median_ns={d}\n", .{ mode, k * 8, n * 64, times[times.len / 2] });
        }
    }
}
