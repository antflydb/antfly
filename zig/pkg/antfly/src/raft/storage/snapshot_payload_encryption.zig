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

//! Version three of the local AFRSPAY envelope. The per-file key and all
//! populated content are encrypted. The receipt retains the original logical
//! digest; its authentication also commits to ciphertext for bounded copying.
const std = @import("std");
const store = @import("snapshot_payload_store.zig");
const crypto = @import("antfly_local_sources").storage_raft_snapshot_cipher;
const Sha = std.crypto.hash.sha2.Sha256;
const A = std.mem.Allocator;
const File = std.Io.File;
pub const Config = crypto.Config;
pub const version = 3;
const magic = "AFRSPAY\x00";
const authenticated_prefix = 84;
const sealed_receipt_size = 64 + crypto.Cipher.overhead;
const fixed = authenticated_prefix + sealed_receipt_size;
const Receipt = store.PayloadReceipt;

pub const Header = struct {
    receipt: Receipt,
    wrapped_len: u32,
    ciphertext_digest: [32]u8,
    sealed_receipt: [sealed_receipt_size]u8,

    pub fn bodyOffset(self: Header) u64 {
        return fixed + @as(u64, self.wrapped_len);
    }

    fn payloadOffset(self: Header) u64 {
        return self.bodyOffset() + self.receipt.manifest_len + @as(u64, if (self.receipt.manifest_len != 0) crypto.Cipher.overhead else 0);
    }

    pub fn fileSize(self: Header) u64 {
        const length = self.receipt.payload_len;
        const blocks = (length + crypto.block_bytes - 1) / crypto.block_bytes;
        return self.payloadOffset() + length + blocks * crypto.Cipher.overhead;
    }

    fn encode(self: Header) [fixed]u8 {
        var raw: [fixed]u8 = undefined;
        raw[0..8].* = magic.*;
        std.mem.writeInt(u32, raw[8..12], version, .little);
        std.mem.writeInt(u32, raw[12..16], @intCast(self.bodyOffset()), .little);
        std.mem.writeInt(u64, raw[16..24], self.receipt.identity.index, .little);
        std.mem.writeInt(u64, raw[24..32], self.receipt.identity.term, .little);
        std.mem.writeInt(u64, raw[32..40], self.receipt.payload_len, .little);
        std.mem.writeInt(u64, raw[40..48], self.receipt.manifest_len, .little);
        std.mem.writeInt(u32, raw[48..52], self.wrapped_len, .little);
        raw[52..84].* = self.ciphertext_digest;
        raw[84..].* = self.sealed_receipt;
        return raw;
    }
};

/// Cheap structural comparison against a previously authenticated receipt.
/// Call open outside the publication mutex before trusting or releasing a link.
pub fn peek(file: File, io: std.Io, index: u64, term: u64) !Header {
    var raw: [fixed]u8 = undefined;
    if (try file.readPositionalAll(io, &raw, 0) != raw.len or !std.mem.eql(u8, raw[0..8], magic)) return error.InvalidSnapshotPayloadHeader;
    if (std.mem.readInt(u32, raw[8..12], .little) != version) return error.UnsupportedSnapshotPayloadVersion;
    const header = Header{
        .receipt = .{
            .identity = .{ .index = std.mem.readInt(u64, raw[16..24], .little), .term = std.mem.readInt(u64, raw[24..32], .little) },
            .payload_len = std.mem.readInt(u64, raw[32..40], .little),
            .digest = @splat(0),
            .manifest_len = std.mem.readInt(u64, raw[40..48], .little),
            .manifest_digest = @splat(0),
        },
        .wrapped_len = std.mem.readInt(u32, raw[48..52], .little),
        .ciphertext_digest = raw[52..84].*,
        .sealed_receipt = raw[84..].*,
    };
    const r = header.receipt;
    if (index == 0 or term == 0 or r.identity.index != index or r.identity.term != term) return error.SnapshotPayloadIdentityMismatch;
    if (r.payload_len > store.max_payload_bytes or r.manifest_len > store.max_application_manifest_bytes) return error.SnapshotPayloadTooLarge;
    if (header.wrapped_len == 0 or header.wrapped_len > crypto.max_wrapped or header.bodyOffset() != std.mem.readInt(u32, raw[12..16], .little)) return error.InvalidSnapshotPayloadHeader;
    if (header.fileSize() != try file.length(io)) return error.SnapshotPayloadSizeMismatch;
    return header;
}

fn commitment(raw: *const [fixed]u8, wrapped: []const u8) [32]u8 {
    var sha = Sha.init(.{});
    sha.update(raw[0..authenticated_prefix]);
    sha.update(wrapped);
    return sha.finalResult();
}

pub const Open = struct {
    file: File,
    io: std.Io,
    h: Header,
    cipher: crypto.Cipher,

    pub fn init(a: A, file: File, io: std.Io, index: u64, term: u64, config: Config) !Open {
        var h = try peek(file, io, index, term);
        const wrapped = try a.alloc(u8, h.wrapped_len);
        defer a.free(wrapped);
        if (try file.readPositionalAll(io, wrapped, fixed) != wrapped.len) return error.InvalidSnapshotPayloadHeader;
        var cipher = try crypto.unlock(a, io, config, index, term, wrapped);
        errdefer cipher.deinit();
        var digests: [64]u8 = undefined;
        try cipher.openAt(crypto.header_domain, 0, &commitment(&h.encode(), wrapped), &h.sealed_receipt, &digests);
        h.receipt.digest = digests[0..32].*;
        h.receipt.manifest_digest = digests[32..64].*;
        return .{ .file = file, .io = io, .h = h, .cipher = cipher };
    }

    pub fn deinit(self: *Open) void {
        self.cipher.deinit();
    }

    pub fn manifest(self: *const Open, a: A) ![]u8 {
        const n: usize = @intCast(self.h.receipt.manifest_len);
        const plain = try a.alloc(u8, n);
        errdefer {
            std.crypto.secureZero(u8, plain);
            a.free(plain);
        }
        if (n == 0) {
            if (!std.mem.allEqual(u8, &self.h.receipt.manifest_digest, 0)) return error.SnapshotPayloadChecksumMismatch;
            return plain;
        }
        const sealed = try a.alloc(u8, n + crypto.Cipher.overhead);
        defer a.free(sealed);
        if (try self.file.readPositionalAll(self.io, sealed, self.h.bodyOffset()) != sealed.len) return error.SnapshotPayloadSizeMismatch;
        try self.cipher.openAt(crypto.manifest_domain, 0, &[0]u8{}, sealed, plain);
        var digest: [32]u8 = undefined;
        Sha.hash(plain, &digest, .{});
        if (!std.crypto.timing_safe.eql([32]u8, digest, self.h.receipt.manifest_digest)) return error.SnapshotPayloadChecksumMismatch;
        return plain;
    }

    pub fn body(self: *const Open, a: A, output: ?[]u8, context: anytype) ![]u8 {
        try context.ensureActive();
        const r = self.h.receipt;
        const app = try self.manifest(a);
        errdefer a.free(app);
        var logical = store.logicalHasher(r.identity.index, r.identity.term, r.payload_len, app);
        var scratch: [crypto.block_bytes + crypto.Cipher.overhead]u8 = undefined;
        defer std.crypto.secureZero(u8, &scratch);
        var position = self.h.payloadOffset();
        var offset: usize = 0;
        while (offset < r.payload_len) {
            try context.ensureActive();
            const n: usize = @intCast(@min(crypto.block_bytes, r.payload_len - offset));
            const sealed = scratch[0 .. n + crypto.Cipher.overhead];
            if (try self.file.readPositionalAll(self.io, sealed, position) != sealed.len) return error.SnapshotPayloadSizeMismatch;
            const block = if (output) |dst| dst[offset..][0..n] else scratch[0..n];
            try self.cipher.openAt(crypto.body_domain, offset, &[0]u8{}, sealed, block);
            logical.update(block);
            position += sealed.len;
            offset += n;
        }
        if (!std.crypto.timing_safe.eql([32]u8, logical.finalResult(), r.digest)) return error.SnapshotPayloadChecksumMismatch;
        return app;
    }
};

pub fn writeFile(a: A, io: std.Io, file: File, config: Config, index: u64, term: u64, source: anytype, manifest: []const u8) !Receipt {
    const length = source.len();
    var cipher = try crypto.Cipher.create(io);
    defer cipher.deinit();
    const wrapped = try crypto.wrap(a, io, config, index, term, &cipher);
    defer a.free(wrapped);
    var header: Header = .{
        .receipt = .{ .identity = .{ .index = index, .term = term }, .payload_len = length, .digest = @splat(0), .manifest_len = manifest.len, .manifest_digest = @splat(0) },
        .wrapped_len = @intCast(wrapped.len),
        .ciphertext_digest = @splat(0),
        .sealed_receipt = @splat(0),
    };
    var file_buffer: [16 * 1024]u8 = undefined;
    var dest = file.writer(io, &file_buffer);
    try dest.interface.writeAll(&header.encode());
    try dest.interface.writeAll(wrapped);
    var physical_buffer: [16 * 1024]u8 = undefined;
    var physical = dest.interface.hashed(Sha.init(.{}), &physical_buffer);
    if (manifest.len != 0) {
        const sealed = try a.alloc(u8, manifest.len + crypto.Cipher.overhead);
        defer a.free(sealed);
        try cipher.sealAt(io, crypto.manifest_domain, 0, &[0]u8{}, manifest, sealed);
        try physical.writer.writeAll(sealed);
        Sha.hash(manifest, &header.receipt.manifest_digest, .{});
    }
    const blocks = try a.create(crypto.BlockWriter);
    defer a.destroy(blocks);
    blocks.init(io, &cipher, &physical.writer, length);
    defer blocks.deinit();
    var hash_buffer: [16 * 1024]u8 = undefined;
    defer std.crypto.secureZero(u8, &hash_buffer);
    var logical = blocks.interface.hashed(store.logicalHasher(index, term, length, manifest), &hash_buffer);
    source.writeTo(&logical.writer) catch |err| return blocks.failure orelse err;
    logical.writer.flush() catch |err| return blocks.failure orelse err;
    try blocks.finish();
    try physical.writer.flush();
    try dest.end();
    if (try file.length(io) != header.fileSize()) return error.SnapshotArtifactSizeMismatch;
    header.receipt.digest = logical.hasher.finalResult();
    header.ciphertext_digest = physical.hasher.finalResult();
    const binding = commitment(&header.encode(), wrapped);
    var digests: [64]u8 = undefined;
    digests[0..32].* = header.receipt.digest;
    digests[32..64].* = header.receipt.manifest_digest;
    try cipher.sealAt(io, crypto.header_domain, 0, &binding, &digests, &header.sealed_receipt);
    try file.writePositionalAll(io, &header.encode(), 0);
    return header.receipt;
}
