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
const Published = @import("../storage/snapshot_files.zig").Published;
const PendingTransfer = @import("../storage/retained_receipt.zig").PendingTransfer;
const ReceiptPrefix = @import("results.zig").Results.SnapshotPrefix;
const ReceiptEncoding = @import("results.zig").SnapshotEncoding;
const Mac = std.crypto.auth.hmac.sha2.HmacSha256;
const local = @import("antfly_local_sources");
const encrypted = local.storage_encrypted_backup;
const native_snapshot = @import("../replication/native_snapshot_delegate.zig");

pub const Snapshot = struct {
    const magic = "AFQASNP1";
    const native_magic = "AFQASNP2";
    const packed_native_magic = "AFQASNP3";
    pub const protected_native_magic = "AFQASNP4";
    pub const header_len = 88;
    const tag_len = 32;

    const Format = enum {
        split,
        native,
        protected_native,

        fn headerMagic(self: Format) *const [8]u8 {
            return switch (self) {
                .split => magic,
                .native => packed_native_magic,
                .protected_native => protected_native_magic,
            };
        }

        fn nativePrefixSize(self: Format) usize {
            return if (self == .protected_native) encrypted.cipher_prefix_bytes else native_snapshot.snapshot_magic.len + 1;
        }
    };

    // This dispatch uses framing only. The storage owner still verifies the
    // witness identity and opens the matching ciphertext with its transfer key.
    fn formatForManifest(manifest: []const u8) Format {
        return if (native_snapshot.Image.nativeForManifest(manifest) == .protected_native) .protected_native else .native;
    }

    fn validateNative(format: Format, manifest: []const u8, prefix: []const u8) !void {
        if (format == .split) return error.InvalidApplicationSnapshot;
        try native_snapshot.Image.requireNative(format == .protected_native, manifest, prefix);
    }

    /// Inherit the destination projection's transfer requirement even when
    /// a saved file is reused without contacting its donor. Package MACs
    /// authenticate both forms and do not imply that the image is encrypted.
    pub const NativePolicy = enum {
        allow_native,
        require_protected,

        pub fn forTransfer(configured: bool) NativePolicy {
            return if (configured) .require_protected else .allow_native;
        }

        pub fn check(self: NativePolicy, protected: bool) !void {
            if (self == .require_protected and !protected) return error.InvalidApplicationSnapshot;
        }

        pub fn requirePrefix(self: NativePolicy, bytes: []const u8) !void {
            try self.check(std.mem.startsWith(u8, bytes, protected_native_magic));
        }

        /// Check the immutable source before copying or linking it into
        /// staging. The published package must still pass openFile.
        pub fn requireSource(self: NativePolicy, io: std.Io, dir: std.Io.Dir, name: []const u8) !void {
            if (self == .allow_native) return;
            const file = (try Published.openFile(io, dir, name, null, error.InvalidApplicationSnapshot)).file;
            defer file.close(io);
            var header: [protected_native_magic.len]u8 = undefined;
            const length = try file.readPositionalAll(io, &header, 0);
            try self.requirePrefix(header[0..length]);
        }

        /// Chunk donors must apply the projection policy to the same
        /// descriptor they send. Opening a pathname again after checking
        /// its format could pair a protected offer with a different file.
        pub fn openTransfer(self: NativePolicy, io: std.Io, dir: std.Io.Dir, name: []const u8) !TransferFile {
            const published = try Published.openFile(io, dir, name, null, error.InvalidApplicationSnapshot);
            errdefer published.file.close(io);
            const transfer = try self.inspectTransfer(io, published.file);
            try published.requireCurrent(io, dir);
            return transfer;
        }

        pub fn inspectTransfer(self: NativePolicy, io: std.Io, file: std.Io.File) !TransferFile {
            var prefix: [protected_native_magic.len]u8 = undefined;
            if (try file.readPositionalAll(io, &prefix, 0) != prefix.len) return error.InvalidApplicationSnapshot;
            const protected = std.mem.eql(u8, &prefix, protected_native_magic);
            try self.check(protected);
            if (!protected) return .{ .file = file };
            const length = try file.length(io);
            var tag: [tag_len]u8 = undefined;
            if (length <= header_len + tag.len or try file.readPositionalAll(io, &tag, length - tag.len) != tag.len)
                return error.InvalidApplicationSnapshot;
            return .{ .file = file, .pending = PendingTransfer.offered(tag, length) };
        }

        pub fn openFile(self: NativePolicy, io: std.Io, file: std.Io.File, key: [32]u8, incarnation: ?[32]u8, limit: usize) !NativeFile {
            const verified = try Snapshot.openNativeFile(io, file, key, incarnation, limit);
            try self.check(verified.pending != null);
            return verified;
        }

        /// An authenticated package from another cut cannot back the WAL's
        /// compaction anchor, even when the local projection is already ahead.
        pub fn openCompacted(self: NativePolicy, io: std.Io, file: std.Io.File, key: [32]u8, incarnation: ?[32]u8, limit: usize, expected: Cut) !NativeFile {
            const image = try self.openFile(io, file, key, incarnation, limit);
            if (image.cut.group != expected.group or image.cut.application != expected.application)
                return error.WrongApplicationCheckpoint;
            if (image.cut.index != expected.index or !std.mem.eql(u8, &image.cut.prefix, &expected.prefix))
                return error.WrongApplicationHistory;
            return image;
        }
    };

    pub const Images = struct {
        index: u64,
        projection: []const u8,
        native: []const u8,
        native_manifest: ?[]const u8 = null,
        protected_native: bool = false,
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
        if (images.native_manifest != null or images.protected_native) return error.InvalidApplicationSnapshot;
        const parts = try encode(a, magic, cut, images.projection, images.native.len, results.len, std.math.maxInt(usize));
        @memcpy(parts.native, images.native);
        @memcpy(parts.results, results);
        return parts.finish(key, incarnation);
    }

    pub fn sealNative(policy: NativePolicy, a: std.mem.Allocator, cut: Cut, image: checkpoint_storage.Artifact, results: ReceiptPrefix, key: [32]u8, incarnation: ?[32]u8, limit: usize) ![]u8 {
        const manifest = image.applicationManifest();
        if (manifest.len > checkpoint_storage.Artifact.max_application_manifest_bytes)
            return error.InvalidApplicationSnapshot;
        const size = std.math.cast(usize, image.len()) orelse return error.SnapshotTooLarge;
        const format = formatForManifest(manifest);
        try policy.check(format == .protected_native);
        const parts = try encode(a, format.headerMagic(), cut, manifest, size, results.packed_len, limit);
        errdefer a.free(parts.all);
        var writer = std.Io.Writer.fixed(parts.native);
        try image.writeTo(&writer);
        if (writer.buffered().len != size) return error.InvalidApplicationSnapshot;
        try validateNative(format, manifest, parts.native);
        var receipts = std.Io.Writer.fixed(parts.results);
        try results.writePackedTo(&receipts);
        if (receipts.buffered().len != results.packed_len) return error.InvalidApplicationSnapshot;
        return parts.finish(key, incarnation);
    }

    // A protected witness alone does not prove the producer returned an
    // encrypted image. Hold the framing until the actual native prefix
    // agrees, including when the producer splits it over several writes.
    const NativeWriter = struct {
        out: *std.Io.Writer,
        header: []const u8,
        manifest: []const u8,
        format: Format,
        prefix: [encrypted.cipher_prefix_bytes]u8 = undefined,
        filled: usize = 0,
        invalid: bool = false,
        writer: std.Io.Writer = .{ .buffer = &.{}, .vtable = &.{ .drain = drain } },

        fn append(self: *NativeWriter, bytes: []const u8) std.Io.Writer.Error!void {
            const needed = self.format.nativePrefixSize();
            const take = @min(bytes.len, needed - self.filled);
            if (take != 0) {
                @memcpy(self.prefix[self.filled..][0..take], bytes[0..take]);
                self.filled += take;
                if (self.filled == needed) {
                    validateNative(self.format, self.manifest, self.prefix[0..needed]) catch {
                        self.invalid = true;
                        return error.WriteFailed;
                    };
                    try self.out.writeAll(self.header);
                    try self.out.writeAll(self.manifest);
                    try self.out.writeAll(self.prefix[0..needed]);
                }
            }
            try self.out.writeAll(bytes[take..]);
        }

        fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *NativeWriter = @fieldParentPtr("writer", w);
            if (self.invalid) return error.WriteFailed;
            for (data[0 .. data.len - 1]) |part| try self.append(part);
            const last = data[data.len - 1];
            var count = splat;
            if (last.len != 0) while (self.filled < self.format.nativePrefixSize() and count != 0) : (count -= 1)
                try self.append(last);
            if (count != 0 and last.len != 0) try self.out.splatBytesAll(last, count);
            return std.Io.Writer.countSplat(data, splat);
        }
    };

    /// Write a byte-identical native package without allocating the physical
    /// image. The caller owns publication and durability of the fresh spool.
    pub fn writeNativeFile(policy: NativePolicy, io: std.Io, file: std.Io.File, cut: Cut, image: checkpoint_storage.Artifact, results: ReceiptPrefix, key: [32]u8, incarnation: ?[32]u8, limit: usize) !void {
        const manifest = image.applicationManifest();
        if (manifest.len > checkpoint_storage.Artifact.max_application_manifest_bytes)
            return error.InvalidApplicationSnapshot;
        const size = std.math.cast(usize, image.len()) orelse return error.SnapshotTooLarge;
        const total = try encodedSize(manifest.len, size, results.packed_len);
        if (total > limit) return error.SnapshotTooLarge;
        const format = formatForManifest(manifest);
        try policy.check(format == .protected_native);
        const header = try encodeHeader(format.headerMagic(), cut, manifest.len, size, results.packed_len);
        var buffer: [64 * 1024]u8 = undefined;
        var writer = file.writer(io, &.{});
        var hashing = std.Io.Writer.Hashed(Mac).initHasher(&writer.interface, snapshotMac(key, incarnation), &buffer);
        if (size < format.nativePrefixSize()) return error.InvalidApplicationSnapshot;
        var native: NativeWriter = .{ .out = &hashing.writer, .header = &header, .manifest = manifest, .format = format };
        image.writeTo(&native.writer) catch |err| {
            if (native.invalid) return error.InvalidApplicationSnapshot;
            return err;
        };
        if (native.filled != format.nativePrefixSize() or native.invalid) return error.InvalidApplicationSnapshot;
        try results.writePackedTo(&hashing.writer);
        try hashing.writer.flush();
        try writer.interface.flush();

        const payload_size = total - tag_len;
        if (try file.length(io) != payload_size) return error.InvalidApplicationSnapshot;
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
        format: Format,
        results_encoding: ReceiptEncoding,
        native_at: usize,
        results_at: usize,
        tag_at: usize,
    };

    fn decodeHeader(header: *const [header_len]u8, length: usize) !Layout {
        const packed_receipts = std.mem.eql(u8, header[0..8], packed_native_magic) or std.mem.eql(u8, header[0..8], protected_native_magic);
        const format: Format = if (std.mem.eql(u8, header[0..8], native_magic) or std.mem.eql(u8, header[0..8], packed_native_magic))
            .native
        else if (std.mem.eql(u8, header[0..8], protected_native_magic))
            .protected_native
        else if (std.mem.eql(u8, header[0..8], magic))
            .split
        else
            return error.InvalidApplicationSnapshot;
        const index = std.mem.readInt(u64, header[24..32], .big);
        const first_len = try sizeFrom(header[64..72]);
        if (format != .split and first_len > checkpoint_storage.Artifact.max_application_manifest_bytes)
            return error.InvalidApplicationSnapshot;
        const native_len = try sizeFrom(header[72..80]);
        const results_len = try sizeFrom(header[80..88]);
        const total = encodedSize(first_len, native_len, results_len) catch return error.InvalidApplicationSnapshot;
        if (index == 0 or (format != .native and first_len == 0) or native_len == 0 or results_len == 0 or length != total)
            return error.InvalidApplicationSnapshot;
        const native_at = header_len + first_len;
        return .{
            .cut = .{
                .group = std.mem.readInt(u64, header[8..16], .big),
                .application = std.mem.readInt(u64, header[16..24], .big),
                .index = index,
                .prefix = header[32..64].*,
            },
            .format = format,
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
        const first = bytes[header_len..layout.native_at];
        if (layout.format != .split) try validateNative(layout.format, first, native);
        return .{
            .cut = layout.cut,
            .images = .{
                .index = layout.cut.index,
                .projection = if (layout.format == .split) first else "",
                .native = native,
                .native_manifest = if (layout.format == .split) null else first,
                .protected_native = layout.format == .protected_native,
            },
            .results = bytes[layout.results_at..layout.tag_at],
            .results_encoding = layout.results_encoding,
            .tag = tag,
        };
    }

    /// File and public transfer state share the same lifetime, including
    /// when a voter continues to serve an unlinked predecessor. The trailer
    /// is an opaque transfer ID. Only openFile authenticates its contents.
    pub const TransferFile = struct {
        file: std.Io.File,
        pending: ?PendingTransfer = null,

        pub fn requireTrailer(self: TransferFile, length: u64, trailer: [tag_len]u8) !void {
            const offered = self.pending orelse return;
            if (offered.total != length or !std.mem.eql(u8, &offered.image_id, &trailer)) return error.InvalidApplicationSnapshot;
        }

        pub fn requireImage(self: TransferFile, bytes: []const u8) !void {
            if (self.pending == null) return;
            if (bytes.len < tag_len) return error.InvalidApplicationSnapshot;
            try self.requireTrailer(bytes.len, bytes[bytes.len - tag_len ..][0..tag_len].*);
        }
    };

    pub const NativeFile = struct {
        cut: Cut,
        tag: [tag_len]u8,
        length: usize,
        native_offset: usize,
        protected_native: bool,
        /// The outer MAC confirms which package is present. Only the
        /// projection's transfer authority can resolve its nested keys.
        pending: ?PendingTransfer,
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
    fn openNativeFile(io: std.Io, file: std.Io.File, key: [32]u8, incarnation: ?[32]u8, limit: usize) !NativeFile {
        const length = try file.length(io);
        if (length > limit) return error.SnapshotTooLarge;
        if (length <= header_len + tag_len) return error.InvalidApplicationSnapshot;
        var header: [header_len]u8 = undefined;
        if (try file.readPositionalAll(io, &header, 0) != header.len) return error.InvalidApplicationSnapshot;
        const layout = try decodeHeader(&header, @intCast(length));
        var native_header: [encrypted.cipher_prefix_bytes]u8 = undefined;
        const prefix = native_header[0..layout.format.nativePrefixSize()];
        if (layout.format == .split or layout.results_at - layout.native_at < prefix.len or
            try file.readPositionalAll(io, prefix, layout.native_at) != prefix.len)
            return error.InvalidApplicationSnapshot;

        var tag: [tag_len]u8 = undefined;
        if (try file.readPositionalAll(io, &tag, layout.tag_at) != tag.len) return error.InvalidApplicationSnapshot;
        var buffer: [@max(64 * 1024, checkpoint_storage.Artifact.max_application_manifest_bytes)]u8 = undefined;
        const expected = try authenticateFile(io, file, &buffer, layout.tag_at, key, incarnation);
        if (!std.crypto.timing_safe.eql([tag_len]u8, tag, expected)) return error.InvalidApplicationSnapshot;
        const manifest = buffer[0 .. layout.native_at - header_len];
        if (manifest.len != 0 and try file.readPositionalAll(io, manifest, header_len) != manifest.len)
            return error.InvalidApplicationSnapshot;
        try validateNative(layout.format, manifest, prefix);
        return .{
            .cut = layout.cut,
            .tag = tag,
            .length = @intCast(length),
            .native_offset = layout.native_at,
            .protected_native = layout.format == .protected_native,
            .pending = if (layout.format == .protected_native) try PendingTransfer.contiguous(tag, length, length, length) else null,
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

test "QuePaxa packages protected native snapshots without downgrading the image" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const ring_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(ring_path);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = ring_path };
    const authority: @import("../data/storage/managed_apply_snapshot.zig").Authority = .{ .scope = @splat(32), .provider = ring.provider() };
    const cut: Snapshot.Cut = .{ .group = 7, .application = 11, .index = 19, .prefix = @splat(2) };
    const key: [32]u8 = @splat(3);
    const incarnation: [32]u8 = @splat(4);
    const plaintext = "AFDS\x04private document fixture";
    try std.testing.expectEqual(native_snapshot.Image.projection, try native_snapshot.Image.classify("AFDS\x03"));
    try std.testing.expectEqual(native_snapshot.Image.native, try native_snapshot.Image.classify(plaintext));
    try std.testing.expectError(error.InvalidEncryptedBackup, native_snapshot.Image.classify(encrypted.magic));
    try std.testing.expectError(error.UnsupportedBackupEncryption, native_snapshot.Image.classify(encrypted.magic ++ "\xff\xff"));
    const witness_plaintext = "native image witness fixture";
    var ciphertext: std.Io.Writer.Allocating = .init(a);
    defer ciphertext.deinit();
    var sealed = try authority.start(a, io, cut.group, cut.index, &ciphertext.writer);
    defer sealed.stream.deinit(a);
    try sealed.stream.interface.writeAll(plaintext);
    try sealed.stream.finish();
    try std.testing.expectEqual(native_snapshot.Image.protected_native, try native_snapshot.Image.classify(ciphertext.written()));
    const witness = try authority.sealWitness(a, io, cut.group, cut.index, sealed.materialization, witness_plaintext);
    defer a.free(witness);

    const receipt_bytes = "\x00";
    const receipts_file = try tmp.dir.createFile(io, "receipts", .{ .read = true });
    defer receipts_file.close(io);
    const journal: @import("results.zig").Results = .{
        .io = io,
        .file = receipts_file,
        .group = cut.group,
        .application = cut.application,
        .base_index = cut.index - 1,
        .observer = undefined,
    };
    const receipt = try journal.encodeAppend(cut.index, 1, cut.prefix, .{});
    try receipts_file.writePositionalAll(io, receipt.bytes(), 0);
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(receipt.bytes(), &digest, .{});
    const receipts: ReceiptPrefix = .{
        .io = io,
        .file = receipts_file,
        .packed_len = receipt_bytes.len,
        .proof = .{
            .base = .{ .index = cut.index - 1, .hash = @splat(1) },
            .end = .{ .index = cut.index, .hash = cut.prefix },
            .current_epoch = 1,
            .parent_index = 0,
            .inherited_cuts = &.{},
        },
        .digest = digest,
    };
    const limit = 1 << 20;
    const Artifact = @import("../replication/file_snapshot_artifact.zig").FileSnapshotArtifact;
    for ([_]Snapshot.Format{ .native, .protected_native }) |format| {
        const image: []const u8, const manifest: []const u8 = if (format == .native)
            .{ plaintext, "{}" }
        else
            .{ ciphertext.written(), witness };
        try tmp.dir.writeFile(io, .{ .sub_path = "image", .data = image });
        const image_path = try tmp.dir.realPathFileAlloc(io, "image", a);
        defer a.free(image_path);
        const artifact = try Artifact.createWithApplicationManifest(a, io, image_path, image.len, manifest);
        defer artifact.deinit();

        const bytes = try Snapshot.sealNative(.allow_native, a, cut, artifact, receipts, key, incarnation, limit);
        defer a.free(bytes);
        try std.testing.expectEqualSlices(u8, if (format == .native) "AFQASNP3" else "AFQASNP4", bytes[0..8]);
        const package = try Snapshot.open(bytes, key, incarnation, limit);
        try std.testing.expectEqualDeep(cut, package.cut);
        try std.testing.expectEqualSlices(u8, image, package.images.native);
        try std.testing.expectEqualSlices(u8, manifest, package.images.native_manifest.?);
        try std.testing.expectEqualSlices(u8, receipt_bytes, package.results);
        try std.testing.expectEqual(ReceiptEncoding.outcomes, package.results_encoding);
        try std.testing.expectEqual(format == .protected_native, package.images.protected_native);

        const file = try tmp.dir.createFile(io, "package", .{ .read = true });
        defer file.close(io);
        const required = Snapshot.NativePolicy.forTransfer(true);
        const policy = Snapshot.NativePolicy.forTransfer(format == .protected_native);
        var output: std.Io.Writer.Allocating = .init(a);
        defer output.deinit();
        var stream: Snapshot.NativeWriter = .{ .out = &output.writer, .header = "header", .manifest = manifest, .format = format };
        const split = format.nativePrefixSize() - 1;
        try stream.writer.writeAll(image[0..split]);
        try std.testing.expectEqual(0, output.written().len);
        try stream.writer.writeAll(image[split..]);
        try std.testing.expectEqualSlices(u8, image, output.written()["header".len + manifest.len ..]);
        if (format == .native) {
            try tmp.dir.writeFile(io, .{ .sub_path = "mislabeled", .data = image });
            const wrong_path = try tmp.dir.realPathFileAlloc(io, "mislabeled", a);
            defer a.free(wrong_path);
            const mislabeled = try Artifact.createWithApplicationManifest(a, io, wrong_path, image.len, witness);
            defer mislabeled.deinit();
            try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.writeNativeFile(required, io, file, cut, mislabeled, receipts, key, incarnation, limit));
            try std.testing.expectEqual(0, try file.length(io));
            try std.testing.expectError(error.InvalidApplicationSnapshot, required.requirePrefix(bytes));
            try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.sealNative(required, a, cut, artifact, receipts, key, incarnation, limit));
            try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.writeNativeFile(required, io, file, cut, artifact, receipts, key, incarnation, limit));
            try std.testing.expectEqual(0, try file.length(io));
        }
        try policy.requirePrefix(bytes);
        try Snapshot.writeNativeFile(policy, io, file, cut, artifact, receipts, key, incarnation, limit);
        try policy.requireSource(io, tmp.dir, "package");
        {
            const offer = try policy.openTransfer(io, tmp.dir, "package");
            defer offer.file.close(io);
            try std.testing.expectEqual(format == .protected_native, offer.pending != null);
            try offer.requireImage(bytes);
            if (offer.pending) |pending| {
                try std.testing.expect(pending.confirmed == null);
                try std.testing.expectEqual(package.tag, pending.image_id);
                var wrong = package.tag;
                wrong[0] ^= 1;
                try std.testing.expectError(error.InvalidApplicationSnapshot, offer.requireTrailer(bytes.len, wrong));
                try std.testing.expectError(error.InvalidApplicationSnapshot, offer.requireImage(bytes[1..]));
            } else {
                try std.testing.expectError(error.InvalidApplicationSnapshot, required.openTransfer(io, tmp.dir, "package"));
            }
        }
        if (format == .protected_native and @import("builtin").os.tag != .windows) {
            try tmp.dir.symLink(io, "package", "package-alias", .{});
            try std.testing.expectError(error.InvalidApplicationSnapshot, required.requireSource(io, tmp.dir, "package-alias"));
            try std.testing.expectError(error.InvalidApplicationSnapshot, required.openTransfer(io, tmp.dir, "package-alias"));
        }
        if (format == .native) try std.testing.expectError(error.InvalidApplicationSnapshot, required.requireSource(io, tmp.dir, "package"));
        const stored = try policy.openFile(io, file, key, incarnation, limit);
        if (format == .native) {
            // A byte-identical, authenticated old spool still cannot be
            // adopted after restarting under a protected transfer policy.
            try std.testing.expectError(error.InvalidApplicationSnapshot, required.openFile(io, file, key, incarnation, limit));
            try std.testing.expectError(error.InvalidApplicationSnapshot, required.openCompacted(io, file, key, incarnation, limit, cut));
        } else {
            // The same authenticated spool can survive a failed successor
            // attempt. Match the independently selected WAL anchor on retry.
            const retained = try required.openCompacted(io, file, key, incarnation, limit, cut);
            try std.testing.expectEqual(stored.tag, retained.tag);
            var wrong = cut;
            wrong.prefix[0] ^= 1;
            try std.testing.expectError(error.WrongApplicationHistory, required.openCompacted(io, file, key, incarnation, limit, wrong));
            wrong = cut;
            wrong.index += 1;
            try std.testing.expectError(error.WrongApplicationHistory, required.openCompacted(io, file, key, incarnation, limit, wrong));
            wrong = cut;
            wrong.application += 1;
            try std.testing.expectError(error.WrongApplicationCheckpoint, required.openCompacted(io, file, key, incarnation, limit, wrong));
        }
        try std.testing.expectEqualDeep(cut, stored.cut);
        try std.testing.expectEqual(package.tag, stored.tag);
        try std.testing.expectEqual(ReceiptEncoding.outcomes, stored.results_encoding);
        try std.testing.expectEqual(package.images.protected_native, stored.protected_native);
        try std.testing.expectEqual(stored.protected_native, stored.pending != null);
        if (stored.pending) |pending| {
            try std.testing.expectEqual(.quepaxa, pending.source);
            try std.testing.expectEqual(package.tag, pending.image_id);
            try std.testing.expectEqual(stored.length, pending.confirmed.?);
        }
        try std.testing.expectEqualSlices(u8, receipt_bytes, bytes[stored.results_offset..][0..stored.results_len]);
        if (format == .native) continue;
        try std.testing.expect(std.mem.indexOf(u8, bytes, plaintext) == null);
        try std.testing.expect(std.mem.indexOf(u8, bytes, witness_plaintext) == null);
        var opened = try authority.open(a, cut.group, cut.index, package.images.native);
        defer opened.deinit(a);
        var proof = try opened.openWitness(a, package.images.native_manifest.?);
        defer proof.deinit(a);
        try std.testing.expectEqualSlices(u8, plaintext, opened.bytes);
        try std.testing.expectEqualSlices(u8, witness_plaintext, proof.bytes);

        try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.open(bytes, key, @splat(5), limit));
        const tag_offset = bytes.len - Snapshot.tag_len;
        bytes[Snapshot.header_len] ^= 1;
        try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.open(bytes, key, incarnation, limit));
        try file.writePositionalAll(io, bytes, 0);
        try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.openNativeFile(io, file, key, incarnation, limit));

        bytes[Snapshot.header_len] ^= 1;
        @memcpy(bytes[0..8], Snapshot.packed_native_magic);
        bytes[tag_offset..][0..Snapshot.tag_len].* = Snapshot.authenticate(key, incarnation, bytes[0..tag_offset]);
        try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.open(bytes, key, incarnation, limit));
        try file.writePositionalAll(io, bytes, 0);
        try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.openNativeFile(io, file, key, incarnation, limit));

        // A native prefix and native outer tag cannot repurpose an
        // encrypted witness. Check both streaming and in-memory readers.
        const image_at = Snapshot.header_len + manifest.len;
        @memcpy(bytes[image_at..][0..plaintext.len], plaintext);
        bytes[tag_offset..][0..Snapshot.tag_len].* = Snapshot.authenticate(key, incarnation, bytes[0..tag_offset]);
        try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.open(bytes, key, incarnation, limit));
        try file.writePositionalAll(io, bytes, 0);
        try std.testing.expectError(error.InvalidApplicationSnapshot, Snapshot.openNativeFile(io, file, key, incarnation, limit));
    }
}
