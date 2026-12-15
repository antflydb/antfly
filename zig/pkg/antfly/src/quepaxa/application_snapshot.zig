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

//! An authenticated cut of the table's two application stores and outcomes.
//! The receiver must independently have the matching retained consensus log.
const std = @import("std");
const checkpoint_storage = @import("replication_checkpoint");
const ReceiptPrefix = @import("results.zig").Results.SnapshotPrefix;
const ReceiptEncoding = @import("results.zig").SnapshotEncoding;
const Mac = std.crypto.auth.hmac.sha2.HmacSha256;

pub const Snapshot = struct {
    const magic = "AFQASNP1";
    const native_magic = "AFQASNP2";
    const packed_native_magic = "AFQASNP3";
    const header_len = 88;
    const tag_len = 32;

    pub const Images = struct {
        index: u64,
        projection: []const u8,
        native: []const u8,
        native_manifest: ?[]const u8 = null,
    };

    pub const Cut = struct {
        group: u64,
        application: u64,
        index: u64,
        prefix: [32]u8,
    };

    cut: Cut,
    images: Images,
    results: []const u8,
    results_encoding: ReceiptEncoding,
    tag: [32]u8,

    pub fn encodedSize(projection: usize, native: usize, results: usize) !usize {
        const images = try std.math.add(usize, projection, native);
        const payload = try std.math.add(usize, images, results);
        return std.math.add(usize, payload, header_len + tag_len);
    }

    pub fn seal(a: std.mem.Allocator, cut: Cut, images: Images, results: []const u8, key: [32]u8, incarnation: ?[32]u8) ![]u8 {
        if (cut.index == 0 or cut.index != images.index or images.projection.len == 0 or images.native.len == 0 or results.len == 0)
            return error.InvalidApplicationSnapshot;
        if (images.native_manifest != null) return error.InvalidApplicationSnapshot;
        const parts = try encode(a, magic, cut, images.projection, images.native.len, results.len, std.math.maxInt(usize));
        @memcpy(parts.native, images.native);
        @memcpy(parts.results, results);
        return parts.finish(key, incarnation);
    }

    pub fn sealNative(a: std.mem.Allocator, cut: Cut, image: checkpoint_storage.Artifact, results: ReceiptPrefix, key: [32]u8, incarnation: ?[32]u8, limit: usize) ![]u8 {
        const manifest = image.applicationManifest();
        if (manifest.len > checkpoint_storage.Artifact.max_application_manifest_bytes)
            return error.InvalidApplicationSnapshot;
        const size = std.math.cast(usize, image.len()) orelse return error.SnapshotTooLarge;
        const parts = try encode(a, packed_native_magic, cut, manifest, size, results.packed_len, limit);
        errdefer a.free(parts.all);
        var writer = std.Io.Writer.fixed(parts.native);
        try image.writeTo(&writer);
        if (writer.buffered().len != size or !@import("../replication/native_snapshot_delegate.zig").isNative(parts.native))
            return error.InvalidApplicationSnapshot;
        var receipts = std.Io.Writer.fixed(parts.results);
        try results.writePackedTo(&receipts);
        if (receipts.buffered().len != results.packed_len) return error.InvalidApplicationSnapshot;
        return parts.finish(key, incarnation);
    }

    /// Write a byte-identical native package without allocating the physical
    /// image. The caller owns publication and durability of the fresh spool.
    pub fn writeNativeFile(io: std.Io, file: std.Io.File, cut: Cut, image: checkpoint_storage.Artifact, results: ReceiptPrefix, key: [32]u8, incarnation: ?[32]u8, limit: usize) !void {
        const manifest = image.applicationManifest();
        if (manifest.len > checkpoint_storage.Artifact.max_application_manifest_bytes)
            return error.InvalidApplicationSnapshot;
        const size = std.math.cast(usize, image.len()) orelse return error.SnapshotTooLarge;
        const total = try encodedSize(manifest.len, size, results.packed_len);
        if (total > limit) return error.SnapshotTooLarge;
        const header = try encodeHeader(packed_native_magic, cut, manifest.len, size, results.packed_len);
        var buffer: [64 * 1024]u8 = undefined;
        var writer = file.writer(io, &.{});
        var hashing = std.Io.Writer.Hashed(Mac).initHasher(&writer.interface, snapshotMac(key, incarnation), &buffer);
        try hashing.writer.writeAll(&header);
        try hashing.writer.writeAll(manifest);
        try image.writeTo(&hashing.writer);
        try results.writePackedTo(&hashing.writer);
        try hashing.writer.flush();
        try writer.interface.flush();

        const payload_size = total - tag_len;
        if (try file.length(io) != payload_size) return error.InvalidApplicationSnapshot;
        var native_header: [5]u8 = undefined;
        if (try file.readPositionalAll(io, &native_header, header.len + manifest.len) != native_header.len or
            !@import("../replication/native_snapshot_delegate.zig").isNative(&native_header))
            return error.InvalidApplicationSnapshot;

        try file.writePositionalAll(io, &hashing.hasher.finalResult(), payload_size);
    }

    const Parts = struct {
        all: []u8,
        native: []u8,
        results: []u8,

        fn finish(self: Parts, key: [32]u8, incarnation: ?[32]u8) []u8 {
            const tag_at = self.all.len - tag_len;
            self.all[tag_at..][0..tag_len].* = authenticate(key, incarnation, self.all[0..tag_at]);
            return self.all;
        }
    };

    fn encode(a: std.mem.Allocator, version: *const [8]u8, cut: Cut, first: []const u8, native_len: usize, results_len: usize, limit: usize) !Parts {
        const header = try encodeHeader(version, cut, first.len, native_len, results_len);
        const total = try encodedSize(first.len, native_len, results_len);
        if (total > limit) return error.SnapshotTooLarge;
        const bytes = try a.alloc(u8, total);
        @memcpy(bytes[0..header_len], &header);
        const native_at = header_len + first.len;
        const results_at = native_at + native_len;
        @memcpy(bytes[header_len..native_at], first);
        return .{ .all = bytes, .native = bytes[native_at..results_at], .results = bytes[results_at .. total - tag_len] };
    }

    fn encodeHeader(version: *const [8]u8, cut: Cut, first_len: usize, native_len: usize, results_len: usize) ![header_len]u8 {
        if (cut.index == 0 or native_len == 0 or results_len == 0) return error.InvalidApplicationSnapshot;
        var header: [header_len]u8 = undefined;
        header[0..8].* = version.*;
        std.mem.writeInt(u64, header[8..16], cut.group, .big);
        std.mem.writeInt(u64, header[16..24], cut.application, .big);
        std.mem.writeInt(u64, header[24..32], cut.index, .big);
        header[32..64].* = cut.prefix;
        std.mem.writeInt(u64, header[64..72], first_len, .big);
        std.mem.writeInt(u64, header[72..80], native_len, .big);
        std.mem.writeInt(u64, header[80..88], results_len, .big);
        return header;
    }

    const Layout = struct {
        cut: Cut,
        combined: bool,
        results_encoding: ReceiptEncoding,
        native_at: usize,
        results_at: usize,
        tag_at: usize,
    };

    fn decodeHeader(header: *const [header_len]u8, length: usize) !Layout {
        const packed_receipts = std.mem.eql(u8, header[0..8], packed_native_magic);
        const combined = packed_receipts or std.mem.eql(u8, header[0..8], native_magic);
        if (!combined and !std.mem.eql(u8, header[0..8], magic)) return error.InvalidApplicationSnapshot;
        const index = std.mem.readInt(u64, header[24..32], .big);
        const first_len = try sizeFrom(header[64..72]);
        if (combined and first_len > checkpoint_storage.Artifact.max_application_manifest_bytes)
            return error.InvalidApplicationSnapshot;
        const native_len = try sizeFrom(header[72..80]);
        const results_len = try sizeFrom(header[80..88]);
        const total = encodedSize(first_len, native_len, results_len) catch return error.InvalidApplicationSnapshot;
        if (index == 0 or (!combined and first_len == 0) or native_len == 0 or results_len == 0 or length != total)
            return error.InvalidApplicationSnapshot;
        const native_at = header_len + first_len;
        return .{
            .cut = .{
                .group = std.mem.readInt(u64, header[8..16], .big),
                .application = std.mem.readInt(u64, header[16..24], .big),
                .index = index,
                .prefix = header[32..64].*,
            },
            .combined = combined,
            .results_encoding = if (packed_receipts) .outcomes else .frames,
            .native_at = native_at,
            .results_at = native_at + native_len,
            .tag_at = total - tag_len,
        };
    }

    pub fn open(bytes: []const u8, key: [32]u8, incarnation: ?[32]u8, limit: usize) !Snapshot {
        if (bytes.len > limit) return error.SnapshotTooLarge;
        if (bytes.len <= header_len + tag_len) return error.InvalidApplicationSnapshot;
        const layout = try decodeHeader(bytes[0..header_len], bytes.len);
        const tag = bytes[layout.tag_at..][0..tag_len].*;
        if (!std.crypto.timing_safe.eql([tag_len]u8, tag, authenticate(key, incarnation, bytes[0..layout.tag_at])))
            return error.InvalidApplicationSnapshot;
        const native = bytes[layout.native_at..layout.results_at];
        if (layout.combined and !@import("../replication/native_snapshot_delegate.zig").isNative(native))
            return error.InvalidApplicationSnapshot;
        return .{
            .cut = layout.cut,
            .images = .{
                .index = layout.cut.index,
                .projection = if (layout.combined) "" else bytes[header_len..layout.native_at],
                .native = native,
                .native_manifest = if (layout.combined) bytes[header_len..layout.native_at] else null,
            },
            .results = bytes[layout.results_at..layout.tag_at],
            .results_encoding = layout.results_encoding,
            .tag = tag,
        };
    }

    pub const NativeFile = struct {
        cut: Cut,
        tag: [tag_len]u8,
        length: usize,
        results_offset: usize,
        results_len: usize,
        results_encoding: ReceiptEncoding,

        /// Compare a candidate copy with this verified package's stored tag.
        /// Reads from the candidate remain untrusted.
        pub fn matchesTrailer(self: NativeFile, io: std.Io, file: std.Io.File) !bool {
            if (try file.length(io) != self.length) return false;
            var tag: [tag_len]u8 = undefined;
            return try file.readPositionalAll(io, &tag, self.length - tag.len) == tag.len and
                std.crypto.timing_safe.eql([tag_len]u8, tag, self.tag);
        }
    };

    /// Authenticate an immutable native package without loading its image.
    /// The caller independently verifies the returned cut against the WAL.
    pub fn openNativeFile(io: std.Io, file: std.Io.File, key: [32]u8, incarnation: ?[32]u8, limit: usize) !NativeFile {
        const length = try file.length(io);
        if (length > limit) return error.SnapshotTooLarge;
        if (length <= header_len + tag_len) return error.InvalidApplicationSnapshot;
        var header: [header_len]u8 = undefined;
        if (try file.readPositionalAll(io, &header, 0) != header.len) return error.InvalidApplicationSnapshot;
        const layout = try decodeHeader(&header, @intCast(length));
        var native_header: [5]u8 = undefined;
        if (!layout.combined or layout.results_at - layout.native_at < native_header.len or
            try file.readPositionalAll(io, &native_header, layout.native_at) != native_header.len or
            !@import("../replication/native_snapshot_delegate.zig").isNative(&native_header))
            return error.InvalidApplicationSnapshot;

        var tag: [tag_len]u8 = undefined;
        if (try file.readPositionalAll(io, &tag, layout.tag_at) != tag.len) return error.InvalidApplicationSnapshot;
        var buffer: [64 * 1024]u8 = undefined;
        const expected = try authenticateFile(io, file, &buffer, layout.tag_at, key, incarnation);
        if (!std.crypto.timing_safe.eql([tag_len]u8, tag, expected)) return error.InvalidApplicationSnapshot;
        return .{
            .cut = layout.cut,
            .tag = tag,
            .length = @intCast(length),
            .results_offset = layout.results_at,
            .results_len = layout.tag_at - layout.results_at,
            .results_encoding = layout.results_encoding,
        };
    }

    fn authenticateFile(io: std.Io, file: std.Io.File, buffer: []u8, payload_size: usize, key: [32]u8, incarnation: ?[32]u8) ![tag_len]u8 {
        var mac = snapshotMac(key, incarnation);
        var offset: usize = 0;
        while (offset < payload_size) {
            const chunk = buffer[0..@min(buffer.len, payload_size - offset)];
            if (try file.readPositionalAll(io, chunk, offset) != chunk.len) return error.InvalidApplicationSnapshot;
            mac.update(chunk);
            offset += chunk.len;
        }
        return mac.finalResult();
    }

    fn sizeFrom(bytes: *const [8]u8) !usize {
        return std.math.cast(usize, std.mem.readInt(u64, bytes, .big)) orelse error.InvalidApplicationSnapshot;
    }

    fn authenticate(key: [32]u8, incarnation: ?[32]u8, bytes: []const u8) [tag_len]u8 {
        var mac = snapshotMac(key, incarnation);
        mac.update(bytes);
        return mac.finalResult();
    }

    fn snapshotMac(key: [32]u8, incarnation: ?[32]u8) Mac {
        var mac = Mac.init(&key);
        if (incarnation) |id| {
            // The command prefix can match across incarnations. Use the
            // locally configured incarnation, stable across voter replacements.
            mac.update("Antfly QuePaxa incarnation-bound table application snapshot v1");
            mac.update(&id);
        } else {
            mac.update("Antfly QuePaxa table application snapshot v1");
        }
        return mac;
    }
};
