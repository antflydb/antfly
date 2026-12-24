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

//! SHA-256 for hashing model files. The standard library selects the CPU's
//! SHA instructions at compile time, so a baseline AArch64 build hashes in
//! software (about 0.4 GB/s on a GB10, against 2 GB/s with the instructions).
//! This hasher checks the running CPU instead and otherwise defers to the
//! standard library.
const std = @import("std");
const builtin = @import("builtin");

const Portable = std.crypto.hash.sha2.Sha256;

pub const Sha256 = struct {
    pub const digest_length = Portable.digest_length;
    pub const block_length = 64;

    state: union(enum) { portable: Portable, hardware: Hardware },

    pub const Options = Portable.Options;

    pub fn init(_: Options) Sha256 {
        return .{ .state = if (hardwareAvailable()) .{ .hardware = .{} } else .{ .portable = Portable.init(.{}) } };
    }

    pub fn update(self: *Sha256, bytes: []const u8) void {
        switch (self.state) {
            .portable => |*hasher| hasher.update(bytes),
            .hardware => |*hasher| hasher.update(bytes),
        }
    }

    pub fn final(self: *Sha256, out: *[digest_length]u8) void {
        switch (self.state) {
            .portable => |*hasher| hasher.final(out),
            .hardware => |*hasher| hasher.final(out),
        }
    }

    pub fn finalResult(self: *Sha256) [digest_length]u8 {
        var out: [digest_length]u8 = undefined;
        self.final(&out);
        return out;
    }

    pub fn hash(bytes: []const u8, out: *[digest_length]u8, options: Options) void {
        var hasher = init(options);
        hasher.update(bytes);
        hasher.final(out);
    }
};

const compiled_in = builtin.cpu.arch == .aarch64 and builtin.cpu.has(.aarch64, .sha2);
const can_probe = builtin.cpu.arch == .aarch64 and builtin.os.tag == .linux and builtin.zig_backend != .stage2_c;

/// The standard hasher already uses the instructions when the build targets
/// them; the probe only matters for a baseline build.
fn hardwareAvailable() bool {
    if (compiled_in or !can_probe) return false;
    return cpuHasSha2();
}

/// With libc linked, the C runtime owns the auxiliary vector and the
/// standard library's own copy stays empty, so ask libc.
fn cpuHasSha2() bool {
    const hwcap_sha2 = 1 << 6;
    const hwcap: usize = if (builtin.link_libc) std.c.getauxval(std.elf.AT.HWCAP) else std.os.linux.getauxval(std.elf.AT.HWCAP);
    return hwcap & hwcap_sha2 != 0;
}

const round_constants = [64]u32{
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
};

const Hardware = struct {
    const Words = @Vector(4, u32);

    abcd: Words = .{ 0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a },
    efgh: Words = .{ 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19 },
    pending: [64]u8 = undefined,
    pending_len: usize = 0,
    total_len: u64 = 0,

    fn update(self: *Hardware, bytes: []const u8) void {
        var rest = bytes;
        self.total_len += rest.len;
        if (self.pending_len != 0) {
            const take = @min(64 - self.pending_len, rest.len);
            @memcpy(self.pending[self.pending_len..][0..take], rest[0..take]);
            self.pending_len += take;
            rest = rest[take..];
            if (self.pending_len < 64) return;
            self.compress(&self.pending);
            self.pending_len = 0;
        }
        while (rest.len >= 64) : (rest = rest[64..]) self.compress(rest[0..64]);
        @memcpy(self.pending[0..rest.len], rest);
        self.pending_len = rest.len;
    }

    fn final(self: *Hardware, out: *[32]u8) void {
        const bit_len = self.total_len * 8;
        self.pending[self.pending_len] = 0x80;
        self.pending_len += 1;
        if (self.pending_len > 56) {
            @memset(self.pending[self.pending_len..], 0);
            self.compress(&self.pending);
            self.pending_len = 0;
        }
        @memset(self.pending[self.pending_len..56], 0);
        std.mem.writeInt(u64, self.pending[56..64], bit_len, .big);
        self.compress(&self.pending);
        const state: [8]u32 = @as([4]u32, self.abcd) ++ @as([4]u32, self.efgh);
        for (state, 0..) |word, i| std.mem.writeInt(u32, out[i * 4 ..][0..4], word, .big);
    }

    /// One block with the SHA256H, SHA256H2, SHA256SU0 and SHA256SU1
    /// instructions, four rounds per step. `.arch_extension` lets a baseline
    /// build assemble them; `hardwareAvailable` guards every call.
    fn compress(self: *Hardware, block: *const [64]u8) void {
        if (comptime !can_probe) unreachable;
        var schedule: [4]Words = undefined;
        for (&schedule, 0..) |*words, i| {
            var loaded: [4]u32 = undefined;
            for (&loaded, 0..) |*word, j| word.* = std.mem.readInt(u32, block[(i * 4 + j) * 4 ..][0..4], .big);
            words.* = loaded;
        }
        var abcd = self.abcd;
        var efgh = self.efgh;
        inline for (0..16) |step| {
            if (step >= 4) {
                schedule[step % 4] = asm (
                    \\.arch_extension sha2
                    \\sha256su0.4s %[w0_3], %[w4_7]
                    \\sha256su1.4s %[w0_3], %[w8_11], %[w12_15]
                    : [w0_3] "=&w" (-> Words),
                    : [_] "0" (schedule[step % 4]),
                      [w4_7] "w" (schedule[(step + 1) % 4]),
                      [w8_11] "w" (schedule[(step + 2) % 4]),
                      [w12_15] "w" (schedule[(step + 3) % 4]),
                );
            }
            const keyed: Words = schedule[step % 4] +% @as(Words, round_constants[step * 4 ..][0..4].*);
            asm volatile (
                \\.arch_extension sha2
                \\mov.4s v0, %[abcd]
                \\sha256h.4s %[abcd], %[efgh], %[keyed]
                \\sha256h2.4s %[efgh], v0, %[keyed]
                : [abcd] "=w" (abcd),
                  [efgh] "=w" (efgh),
                : [_] "0" (abcd),
                  [_] "1" (efgh),
                  [keyed] "w" (keyed),
                : .{ .v0 = true });
        }
        self.abcd +%= abcd;
        self.efgh +%= efgh;
    }
};

test "hardware SHA-256 block function matches the standard hasher" {
    if (comptime !can_probe) return error.SkipZigTest;
    if (!cpuHasSha2()) return error.SkipZigTest;
    var data: [1000]u8 = undefined;
    for (&data, 0..) |*byte, i| byte.* = @truncate(i *% 131 +% (i >> 3));
    // Lengths around the block and padding boundaries, fed in uneven pieces.
    for ([_]usize{ 0, 1, 55, 56, 57, 63, 64, 65, 119, 120, 128, 999, 1000 }) |len| {
        var expected: [32]u8 = undefined;
        Portable.hash(data[0..len], &expected, .{});
        var hasher: Hardware = .{};
        var at: usize = 0;
        var piece: usize = 1;
        while (at < len) : (piece = piece * 3 % 97 + 1) {
            const take = @min(piece, len - at);
            hasher.update(data[at..][0..take]);
            at += take;
        }
        var actual: [32]u8 = undefined;
        hasher.final(&actual);
        try std.testing.expectEqualSlices(u8, &expected, &actual);
    }
}

test "a baseline Linux AArch64 build finds the CPU's SHA-256 instructions" {
    if (comptime !can_probe or compiled_in) return error.SkipZigTest;
    // Every AArch64 host these tests run on has them; a false here means the
    // probe read an empty auxiliary vector.
    try std.testing.expect(hardwareAvailable());
}

test "Sha256 matches the standard hasher on any CPU" {
    var expected: [32]u8 = undefined;
    Portable.hash("abc", &expected, .{});
    var actual: [32]u8 = undefined;
    Sha256.hash("abc", &actual, .{});
    try std.testing.expectEqualSlices(u8, &expected, &actual);
}
