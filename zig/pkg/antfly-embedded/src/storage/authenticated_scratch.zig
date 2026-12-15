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

//! Random-access authenticated scratch for one temporary logical file.
//! Each file owns its key, even when the backing store recycles an extent.
//! Tags and the latest page counters stay in memory, so physical offsets
//! and byte quotas need no adjustment and stale ciphertext fails to open.
const std = @import("std");
const Allocator = std.mem.Allocator;

/// One disposable key per logical scratch file. The owner must advance
/// the version on every rewrite, including reuse after truncation. Offset
/// and version occupy disjoint nonce fields. Neither is read from disk.
pub const ScratchKey = struct {
    const Aead = std.crypto.aead.chacha_poly.XChaCha20Poly1305;
    pub const tag_len = Aead.tag_length;
    bytes: [Aead.key_length]u8,

    pub fn init(io: std.Io) !ScratchKey {
        var key: ScratchKey = undefined;
        errdefer key.deinit();
        try io.randomSecure(&key.bytes);
        return key;
    }

    pub fn deinit(self: *ScratchKey) void {
        std.crypto.secureZero(u8, &self.bytes);
    }

    fn nonce(offset: u64, version: u64) [Aead.nonce_length]u8 {
        var result: [Aead.nonce_length]u8 = undefined;
        result[0..8].* = "AFSCR001".*;
        std.mem.writeInt(u64, result[8..16], offset, .little);
        std.mem.writeInt(u64, result[16..24], version, .little);
        return result;
    }

    pub fn seal(self: *const ScratchKey, offset: u64, version: u64, plaintext: []const u8, cipher: []u8) [tag_len]u8 {
        var tag: [tag_len]u8 = undefined;
        Aead.encrypt(cipher, &tag, plaintext, "", nonce(offset, version), self.bytes);
        return tag;
    }

    pub fn open(self: *const ScratchKey, offset: u64, version: u64, cipher: []const u8, tag: [tag_len]u8, plaintext: []u8) error{AuthenticationFailed}!void {
        errdefer std.crypto.secureZero(u8, plaintext);
        try Aead.decrypt(plaintext, cipher, tag, "", nonce(offset, version), self.bytes);
    }
};

/// Supply the owning subsystem's errors for invalid or exhausted storage.
/// Use the same allocator for the entire lifetime. The backing file must
/// provide readStored([]u8, u64) !usize and writeStored([]const u8, u64) !void.
/// Only the owner accesses this state. A background writer needs only the
/// prepared ciphertext and its offset.
pub fn ProtectedPages(comptime invalid: anyerror, comptime exhausted: anyerror) type {
    return struct {
        const Self = @This();
        pub const page_size = 4096;
        pub const Page = struct { counter: u64, tag: [ScratchKey.tag_len]u8 };

        key: ScratchKey,
        counter: u64 = 0,
        length: u64 = 0,
        pages: std.ArrayList(Page) = .empty,

        pub fn init(a: Allocator, io: std.Io) !*Self {
            const state = try a.create(Self);
            errdefer a.destroy(state);
            state.* = .{ .key = try ScratchKey.init(io) };
            return state;
        }

        pub fn deinit(self: *Self, a: Allocator) void {
            self.key.deinit();
            self.pages.deinit(a);
            a.destroy(self);
        }

        pub fn residentBytes(self: *const Self) usize {
            return @sizeOf(Self) + self.pages.capacity * @sizeOf(Page);
        }

        fn reserve(self: *Self, a: Allocator, end: u64) !void {
            const count = std.math.divCeil(u64, end, page_size) catch unreachable;
            try self.pages.ensureTotalCapacity(a, std.math.cast(usize, count) orelse return exhausted);
        }

        // Callers check counter space before sealing. A nonce is consumed
        // even if the subsequent write fails or is interrupted.
        fn seal(self: *Self, start: u64, plain: []const u8, cipher: []u8) Page {
            self.counter += 1;
            return .{ .counter = self.counter, .tag = self.key.seal(start, self.counter, plain, cipher) };
        }

        /// Seal an aligned batch of complete new pages in place. All checks
        /// and allocations precede mutation. On success the caller must write
        /// the resulting bytes verbatim and wait for completion before access.
        /// Discard the file and its state if the write cannot be completed.
        pub fn prepareAppend(self: *Self, a: Allocator, bytes: []u8, offset: u64) !void {
            if (offset != self.length or offset % page_size != 0 or bytes.len % page_size != 0) return invalid;
            const end = std.math.add(u64, offset, bytes.len) catch return exhausted;
            if (bytes.len / page_size > std.math.maxInt(u64) - self.counter) return exhausted;
            try self.reserve(a, end);
            var pos: usize = 0;
            while (pos < bytes.len) : (pos += page_size) {
                const part = bytes[pos..][0..page_size];
                const page = self.seal(offset + pos, part, part);
                self.pages.appendAssumeCapacity(page);
            }
            self.length = end;
        }

        pub fn transfer(self: *Self, a: Allocator, file: anytype, comptime writing: bool, bytes: if (writing) []const u8 else []u8, offset: u64) !void {
            errdefer if (!writing) std.crypto.secureZero(u8, bytes);
            const end = std.math.add(u64, offset, bytes.len) catch return exhausted;
            if (offset > self.length or (!writing and end > self.length)) return invalid;
            if (writing) try self.reserve(a, end);
            var plain: [page_size]u8 = undefined;
            defer std.crypto.secureZero(u8, &plain);
            var cipher: [page_size]u8 = undefined;
            var pos: usize = 0;
            while (pos < bytes.len) {
                const at = offset + pos;
                const start = at - at % page_size;
                const within: usize = @intCast(at - start);
                const index: usize = @intCast(start / page_size);
                const n = @min(page_size - within, bytes.len - pos);
                const old: usize = @intCast(@min(page_size, self.length - start));
                const part = bytes[pos..][0..n];
                const partial = within != 0 or n < old;
                if (!writing or partial) {
                    const page = self.pages.items[index];
                    if (try file.readStored(cipher[0..old], start) != old) return invalid;
                    const dest = if (!writing and !partial) part else plain[0..old];
                    self.key.open(start, page.counter, cipher[0..old], page.tag, dest) catch return invalid;
                }
                if (writing) {
                    const len = @max(old, within + n);
                    if (partial) @memcpy(plain[within..][0..n], part);
                    if (self.counter == std.math.maxInt(u64)) return exhausted;
                    const page = self.seal(start, if (partial) plain[0..len] else part, cipher[0..len]);
                    try file.writeStored(cipher[0..len], start);
                    if (index == self.pages.items.len) self.pages.appendAssumeCapacity(page) else self.pages.items[index] = page;
                    self.length = @max(self.length, start + len);
                } else if (partial) @memcpy(part, plain[within..][0..n]);
                pos += n;
            }
        }
    };
}

test "protected spill batch preparation consumes counters and authenticates full pages" {
    const Pages = ProtectedPages(error.InvalidScratch, error.ScratchLimit);
    const size = Pages.page_size;
    const Backing = struct {
        disk: [2 * size]u8 = undefined,
        reject: bool = false,

        pub fn readStored(self: *@This(), out: []u8, offset: u64) !usize {
            @memcpy(out, self.disk[@intCast(offset)..][0..out.len]);
            return out.len;
        }

        pub fn writeStored(self: *@This(), data: []const u8, offset: u64) !void {
            if (self.reject) return error.WriteFailed;
            @memcpy(self.disk[@intCast(offset)..][0..data.len], data);
        }
    };
    const a = std.testing.allocator;
    const state = try Pages.init(a, std.testing.io);
    defer state.deinit(a);
    var batch: [2 * size]u8 = @splat('b');
    try std.testing.expectError(error.InvalidScratch, state.prepareAppend(a, batch[0 .. size - 1], 0));
    try std.testing.expectError(error.InvalidScratch, state.prepareAppend(a, &batch, size));
    state.counter = std.math.maxInt(u64) - 1;
    try std.testing.expectError(error.ScratchLimit, state.prepareAppend(a, &batch, 0));
    try std.testing.expect(std.mem.allEqual(u8, &batch, 'b'));
    try std.testing.expectEqual(0, state.length);
    try std.testing.expectEqual(0, state.pages.items.len);
    state.counter = 0;

    var storage: Backing = .{ .reject = true };
    try std.testing.expectError(error.WriteFailed, state.transfer(a, &storage, true, batch[0..size], 0));
    try std.testing.expectEqual(1, state.counter);
    try std.testing.expectEqual(0, state.length);
    try state.prepareAppend(a, &batch, 0);
    try std.testing.expectEqual(3, state.counter);
    try std.testing.expectEqual(batch.len, state.length);
    try std.testing.expect(!std.mem.eql(u8, batch[0..size], batch[size..]));
    storage.reject = false;
    try storage.writeStored(&batch, 0);

    var out: [2 * size]u8 = undefined;
    try state.transfer(a, &storage, false, &out, 0);
    try std.testing.expect(std.mem.allEqual(u8, &out, 'b'));
    try state.transfer(a, &storage, true, "xy", size - 1);
    try std.testing.expectEqual(5, state.counter);
    try state.transfer(a, &storage, false, &out, 0);
    try std.testing.expectEqualStrings("xy", out[size - 1 .. size + 1]);
    try storage.writeStored(batch[size..], size);
    try std.testing.expectError(error.InvalidScratch, state.transfer(a, &storage, false, &out, 0));
    try std.testing.expect(std.mem.allEqual(u8, &out, 0));
}
