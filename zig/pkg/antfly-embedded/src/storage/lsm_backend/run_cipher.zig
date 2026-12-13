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

//! Immutable sorted runs. The table encoder patches two words in its first
//! 20 bytes at finish. Keep that prefix in the authenticated footer so even
//! those patches require no seek, second encryption or plaintext scratch.
const std = @import("std");
const Source = @import("../../segment_source.zig").Source;
const storage_io = @import("storage_io.zig");
const table = @import("../lsm/table_file.zig");
const Aes = std.crypto.aead.aes_gcm.Aes256Gcm;
const ChaCha = std.crypto.aead.chacha_poly.ChaCha20Poly1305;
const tag_len = 16;
const Nonce = [12]u8;
const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
const Key = [32]u8;
const Salt = [32]u8;
const prefix_len = 20;
pub const block_len = 4096;
pub const batch_blocks = (256 * 1024) / block_len;
const stride = block_len + tag_len;
pub const batch_bytes = batch_blocks * stride;
const footer_len = 48 + prefix_len + tag_len;
const magic = "AFSR";
const footer_slot = std.math.maxInt(u64);

pub const Suite = enum(u8) {
    aes_256_gcm = 0,
    chacha20_poly1305 = 1,

    fn algorithm(comptime self: Suite) type {
        return switch (self) {
            .aes_256_gcm => Aes,
            .chacha20_poly1305 => ChaCha,
        };
    }

    pub fn encrypt(self: Suite, out: []u8, tag: *[tag_len]u8, plain: []const u8, ad: []const u8, iv: Nonce, key: Key) void {
        switch (self) {
            inline else => |suite| suite.algorithm().encrypt(out, tag, plain, ad, iv, key),
        }
    }

    pub fn decrypt(self: Suite, out: []u8, cipher: []const u8, tag: [tag_len]u8, ad: []const u8, iv: Nonce, key: Key) !void {
        switch (self) {
            inline else => |suite| try suite.algorithm().decrypt(out, cipher, tag, ad, iv, key),
        }
    }
};

pub const default_suite: Suite = if (std.crypto.core.aes.has_hardware_support) .aes_256_gcm else .chacha20_poly1305;

pub const Protection = struct {
    key: Key,
    io: std.Io,
    write_suite: Suite = default_suite,

    pub fn initForStore(io: std.Io, table_key: *const Key, store_id: [16]u8) Protection {
        var mac = Hmac.init(table_key);
        mac.update("antfly/directory-runs/store-key/v1");
        mac.update(&store_id);
        var result: Protection = .{ .io = io, .key = undefined };
        mac.final(&result.key);
        return result;
    }

    fn fileKey(self: *const Protection, run_id: u64, salt: *const Salt, suite: Suite) Key {
        var mac = Hmac.init(&self.key);
        mac.update(switch (suite) {
            .aes_256_gcm => "antfly/directory-runs/publication/v1",
            .chacha20_poly1305 => "antfly/directory-runs/chacha20-poly1305/publication/v1",
        });
        var id: [8]u8 = undefined;
        std.mem.writeInt(u64, &id, run_id, .little);
        mac.update(&id);
        mac.update(salt);
        var result: Key = undefined;
        mac.final(&result);
        return result;
    }

    pub fn deinit(self: *Protection) void {
        std.crypto.secureZero(u8, &self.key);
    }
};

fn nonce(slot: u64) Nonce {
    var result: Nonce = @splat(0);
    std.mem.writeInt(u64, result[4..], slot, .little);
    return result;
}

pub fn physicalSize(logical: u64) !u64 {
    const body = logical -| prefix_len;
    const blocks = try std.math.divCeil(u64, body, block_len);
    const tags = try std.math.mul(u64, blocks, tag_len);
    return std.math.add(u64, try std.math.add(u64, body, tags), footer_len);
}

pub const Writer = struct {
    destination: Destination,
    suite: Suite,
    key: Key,
    salt: Salt,
    prefix: [prefix_len]u8 = @splat(0),
    // Encrypt directly in the output batch. Filesystem writes remain large
    // even though a point query only needs to authenticate a 4 KiB page.
    buffer: [batch_blocks * stride]u8 = undefined,
    ready: usize = 0,
    length: usize = 0,
    slot: u64 = 0,
    used: usize = 0,
    sealed: bool = false,

    const Destination = union(enum) {
        atomic: *storage_io.AtomicWriteSink,
        staged: *std.Io.Writer,

        fn append(self: Destination, bytes: []const u8) !void {
            switch (self) {
                .atomic => |writer| try writer.appendSlice(bytes),
                .staged => |writer| try writer.writeAll(bytes),
            }
        }
    };

    pub fn init(self: *Writer, destination: *storage_io.AtomicWriteSink, protection: *const Protection, id: u64) !void {
        return self.initTo(.{ .atomic = destination }, protection, id);
    }

    fn initTo(self: *Writer, destination: Destination, protection: *const Protection, id: u64) !void {
        var salt: Salt = undefined;
        try protection.io.randomSecure(&salt);
        self.* = .{ .key = protection.fileKey(id, &salt, protection.write_suite), .suite = protection.write_suite, .salt = salt, .destination = destination };
    }

    pub fn deinit(self: *Writer) void {
        std.crypto.secureZero(u8, &self.key);
        std.crypto.secureZero(u8, &self.prefix);
        std.crypto.secureZero(u8, self.buffer[self.ready..][0..self.used]);
    }

    pub fn sink(self: *Writer) table.TableSink {
        return .{ .ptr = self, .vtable = &.{ .len = len, .append_slice = append, .append_byte = appendByte, .write_at = patch } };
    }

    /// Re-encrypt authenticated logical SST pages directly in the ciphertext
    /// assembly buffer. The caller publishes the containing staged directory.
    pub fn reencrypt(self: *Writer, source: *const Reader, destination: *std.Io.Writer, protection: *const Protection, id: u64, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        try self.encryptRun(source, source.length, source.prefix, destination, protection, id, cancellation);
    }

    /// The caller has verified the immutable plaintext checkpoint inventory.
    pub fn encryptPlaintext(self: *Writer, source: Source, destination: *std.Io.Writer, protection: *const Protection, id: u64, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        const length = source.len();
        if (length < table.header_len + table.footer_len) return error.InvalidTableFile;
        var prefix: [prefix_len]u8 = undefined;
        try source.readInto(0, &prefix);
        var cursor: usize = 0;
        _ = try table.decodeHeader(&prefix, &cursor);
        var footer: [table.footer_len]u8 = undefined;
        try source.readInto(length - footer.len, &footer);
        _ = try table.decodeFooterBytes(&footer);
        try self.encryptRun(source, length, prefix, destination, protection, id, cancellation);
    }

    fn encryptRun(self: *Writer, source: anytype, length: u64, prefix: [prefix_len]u8, destination: *std.Io.Writer, protection: *const Protection, id: u64, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        try self.initTo(.{ .staged = destination }, protection, id);
        defer self.deinit();
        self.length = std.math.cast(usize, length) orelse return error.FileTooBig;
        self.prefix = prefix;
        var offset: usize = @min(prefix_len, self.length);
        while (offset < self.length) {
            if (self.ready == 0) try cancellation.check();
            const n = @min(block_len, self.length - offset);
            // Include a partially populated page in error cleanup.
            self.used = n;
            try source.readInto(offset, self.buffer[self.ready..][0..n]);
            try self.sealPage();
            offset += n;
        }
        try self.finish();
    }

    fn len(raw: *anyopaque) usize {
        const self: *Writer = @ptrCast(@alignCast(raw));
        return self.length;
    }

    fn writeBatch(self: *Writer) !void {
        if (self.ready == 0) return;
        try self.destination.append(self.buffer[0..self.ready]);
        self.ready = 0;
    }

    fn sealPage(self: *Writer) !void {
        if (self.used == 0) return;
        const page = self.buffer[self.ready..];
        const data = page[0..self.used];
        self.suite.encrypt(data, page[self.used..][0..tag_len], data, "", nonce(self.slot), self.key);
        self.ready += self.used + tag_len;
        self.slot += 1;
        self.used = 0;
        if (self.ready == self.buffer.len) try self.writeBatch();
    }

    fn append(raw: *anyopaque, input: []const u8) !void {
        const self: *Writer = @ptrCast(@alignCast(raw));
        if (self.sealed) return error.InvalidTableFile;
        // An uncertain partial write consumes its nonce. Only abort may follow.
        errdefer self.sealed = true;
        const next_len = try std.math.add(usize, self.length, input.len);
        const n = @min(prefix_len -| self.length, input.len);
        if (n != 0) @memcpy(self.prefix[self.length..][0..n], input[0..n]);
        var remaining = input[n..];
        while (remaining.len != 0) {
            const count = @min(remaining.len, block_len - self.used);
            @memcpy(self.buffer[self.ready + self.used ..][0..count], remaining[0..count]);
            self.used += count;
            remaining = remaining[count..];
            if (self.used == block_len) try self.sealPage();
        }
        self.length = next_len;
    }

    fn appendByte(raw: *anyopaque, byte: u8) !void {
        try append(raw, &.{byte});
    }

    fn patch(raw: *anyopaque, offset: usize, bytes: []const u8) !void {
        const self: *Writer = @ptrCast(@alignCast(raw));
        if (self.sealed) return error.InvalidTableFile;
        const limit = @min(prefix_len, self.length);
        if (offset > limit or bytes.len > limit - offset) return error.InvalidAtomicWriteOffset;
        @memcpy(self.prefix[offset..][0..bytes.len], bytes);
    }

    pub fn finish(self: *Writer) !void {
        if (self.sealed) return error.InvalidTableFile;
        self.sealed = true;
        try self.sealPage();
        try self.writeBatch();
        var footer: [footer_len]u8 = undefined;
        footer[0..4].* = magic.*;
        footer[4] = 1;
        footer[5] = @backingInt(self.suite);
        std.mem.writeInt(u16, footer[6..8], block_len, .little);
        footer[8..40].* = self.salt;
        std.mem.writeInt(u64, footer[40..48], self.length, .little);
        self.suite.encrypt(footer[48..][0..prefix_len], footer[48 + prefix_len ..], &self.prefix, footer[0..48], nonce(footer_slot), self.key);
        try self.destination.append(&footer);
    }
};

/// Immutable after open. Concurrent reads have independent scratch and each
/// read checks the entire tag of every block it touches.
pub const Reader = struct {
    // Borrow the same pinned ciphertext generation for the entire reader lifetime.
    source: Source,
    suite: Suite,
    key: Key,
    prefix: [prefix_len]u8,
    length: u64,

    pub fn open(source: Source, protection: *const Protection, id: u64) !Reader {
        var footer: [footer_len]u8 = undefined;
        return openWithFooter(source, protection, id, &footer);
    }

    fn openWithFooter(source: Source, protection: *const Protection, id: u64, footer: *[footer_len]u8) !Reader {
        if (source.len() < footer_len) return error.InvalidTableFile;
        try source.readInto(source.len() - footer_len, footer);
        if (!std.mem.eql(u8, footer[0..4], magic)) return error.InvalidTableFile;
        if (footer[4] != 1 or
            std.mem.readInt(u16, footer[6..8], .little) != block_len) return error.UnsupportedVersion;
        const suite = std.enums.fromInt(Suite, footer[5]) orelse return error.UnsupportedVersion;
        var self: Reader = .{ .source = source, .suite = suite, .key = protection.fileKey(id, footer[8..40], suite), .length = std.mem.readInt(u64, footer[40..48], .little), .prefix = undefined };
        errdefer self.deinit();
        try self.suite.decrypt(&self.prefix, footer[48..][0..prefix_len], footer[48 + prefix_len ..].*, footer[0..48], nonce(footer_slot), self.key);
        if (try physicalSize(self.length) != source.len()) return error.InvalidTableFile;
        return self;
    }

    const Crc32 = @import("antfly_hash").Crc32;
    pub const PlaintextChecksums = struct { entire: u32, tail: u32 };
    pub const VerifiedCiphertext = struct { suite: Suite, sha256: [32]u8, logical_bytes: u64, checksums: ?PlaintextChecksums = null };

    /// Authenticate every page and hash the exact ciphertext in one pass.
    /// The footer is fetched first for key derivation and hashed last.
    pub fn verifyCiphertext(source: Source, protection: *const Protection, id: u64, buffer: []u8) !VerifiedCiphertext {
        return verifyCiphertextAndChecksums(source, protection, id, buffer, null);
    }

    pub fn verifyCiphertextAndChecksums(source: Source, protection: *const Protection, id: u64, buffer: []u8, tail_start: ?u64) !VerifiedCiphertext {
        const batch_size = buffer.len - buffer.len % stride;
        if (batch_size == 0) return error.InvalidArgument;
        var footer: [footer_len]u8 = undefined;
        var reader = try openWithFooter(source, protection, id, &footer);
        defer reader.deinit();
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        var entire = Crc32.init();
        var tail = Crc32.init();
        if (tail_start) |start| {
            if (start > reader.length) return error.InvalidArgument;
            const prefix = reader.prefix[0..@min(prefix_len, reader.length)];
            entire.update(prefix);
            if (start < prefix.len) tail.update(prefix[@intCast(start)..]);
        }
        var plain: [block_len]u8 = undefined;
        defer std.crypto.secureZero(u8, &plain);
        const body_bytes = source.len() - footer_len;
        var offset: u64 = 0;
        while (offset < body_bytes) {
            const n: usize = @intCast(@min(batch_size, body_bytes - offset));
            const batch = buffer[0..n];
            try source.readInto(offset, batch);
            digest.update(batch);
            var page_offset: usize = 0;
            while (page_offset < batch.len) {
                const wire_size = @min(stride, batch.len - page_offset);
                if (wire_size <= tag_len) return error.InvalidTableFile;
                const wire = batch[page_offset..][0..wire_size];
                const size = wire_size - tag_len;
                const slot = (offset + page_offset) / stride;
                try reader.suite.decrypt(plain[0..size], wire[0..size], wire[size..][0..tag_len].*, "", nonce(slot), reader.key);
                if (tail_start) |start| {
                    entire.update(plain[0..size]);
                    const skip = start -| (prefix_len + slot * block_len);
                    if (skip < size) tail.update(plain[@intCast(skip)..size]);
                }
                page_offset += wire_size;
            }
            offset += n;
        }
        digest.update(&footer);
        return .{ .suite = reader.suite, .sha256 = digest.finalResult(), .logical_bytes = reader.length, .checksums = if (tail_start != null) .{ .entire = entire.final(), .tail = tail.final() } else null };
    }

    pub fn deinit(self: *Reader) void {
        std.crypto.secureZero(u8, &self.key);
        std.crypto.secureZero(u8, &self.prefix);
    }

    /// Ciphertext ranges read for a validated logical interval. Prefix bytes
    /// are already resident in the authenticated footer.
    pub fn rangeStats(self: *const Reader, offset: u64, len: usize) storage_io.ColdReadStats {
        const end = offset + len;
        if (len == 0 or end <= prefix_len) return .{ .logical_bytes = len };
        const first = (offset -| prefix_len) / block_len;
        const last = (end - 1 - prefix_len) / block_len;
        const pages = last - first + 1;
        const body_end = @min(self.length - prefix_len, (last + 1) * block_len);
        return .{ .logical_bytes = len, .physical_bytes = body_end - first * block_len + pages * tag_len, .physical_reads = pages };
    }

    pub fn readInto(self: *const Reader, offset: u64, out: []u8) !void {
        if (offset > self.length or out.len > self.length - offset) return error.EndOfStream;
        if (out.len == 0) return;
        errdefer std.crypto.secureZero(u8, out);
        const n: usize = @intCast(@min(prefix_len -| offset, out.len));
        if (n != 0) @memcpy(out[0..n], self.prefix[@intCast(offset)..][0..n]);
        if (n == out.len) return;
        var scratch: [stride]u8 = undefined;
        var plaintext_used: usize = 0;
        defer std.crypto.secureZero(u8, scratch[0..plaintext_used]);
        var done = n;
        while (done < out.len) {
            const body_offset = offset + done - prefix_len;
            const slot = body_offset / block_len;
            const within: usize = @intCast(body_offset % block_len);
            const size: usize = @intCast(@min(block_len, self.length - prefix_len - slot * block_len));
            const start = slot * stride;
            const wire_len = size + tag_len;
            const wire = switch (self.source) {
                .contiguous => |mapped| mapped[@intCast(start)..][0..wire_len],
                .ranges => blk: {
                    try self.source.readInto(start, scratch[0..wire_len]);
                    break :blk scratch[0..wire_len];
                },
            };
            const take = @min(out.len - done, size - within);
            const target = out[done..][0..take];
            if (take == size) {
                // Full pages decrypt straight into the caller's result.
                try self.suite.decrypt(target, wire[0..size], wire[size..][0..tag_len].*, "", nonce(slot), self.key);
            } else {
                plaintext_used = @max(plaintext_used, size);
                try self.suite.decrypt(scratch[0..size], wire[0..size], wire[size..][0..tag_len].*, "", nonce(slot), self.key);
                @memcpy(target, scratch[within..][0..take]);
            }
            done += take;
        }
    }
};
