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

// SPDX-License-Identifier: Apache-2.0

//! Authenticated, prefix-checked metadata projection checkpoints.
const std = @import("std");
const A = std.mem.Allocator;
const protected = @import("../raft/storage/snapshot_payload_encryption.zig");
const snapshot_files = @import("../storage/snapshot_files.zig");
pub const SnapshotFile = @import("../storage/retained_receipt.zig").SnapshotFile;
pub const FileReceipt = protected.FileReceipt;

pub fn requiredPrefix(cfg: anytype) !?[]const u8 {
    var owner: [128]u8 = undefined;
    return if (try protection(&owner, cfg) != null) &protected.protected_prefix else null;
}

/// A sealed generation is copied verbatim by any voter in this incarnation.
/// Its envelope is scoped to the catalog, and the inner authenticated cut
/// independently binds the committed prefix used to admit a transfer.
pub fn protection(owner: []u8, cfg: anytype) !?protected.Config {
    const wal = @import("../storage/wal_runtime.zig");
    const path = try wal.keyringPath("ANTFLY_QUEPAXA_METADATA_KEYRING") orelse
        try wal.keyringPath("ANTFLY_QUEPAXA_WAL_KEYRING") orelse return null;
    return try protectionWithKeyring(owner, cfg, path);
}

pub fn protectionWithKeyring(owner: []u8, cfg: anytype, path: []const u8) !protected.Config {
    if (path.len == 0) return error.InvalidReplicaEnrollment;
    const incarnation = cfg.incarnation orelse return error.InvalidReplicaEnrollment;
    return .{
        .owner = try std.fmt.bufPrint(owner, "quepaxa/catalog/{x}/{x}", .{ cfg.group, &incarnation }),
        .keyring_path = path,
    };
}

const checkpoint = @import("replication_checkpoint");

// The native snapshot is followed by its authenticated cut. Appending this
// fixed footer lets the exporter reuse the materialized snapshot allocation.
pub const Snapshot = struct {
    const magic = "AFMJSNP1";
    const footer_size = 88;
    index: u64,
    prefix: [32]u8,
    payload: []const u8,

    const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;

    fn startTag(key: [32]u8, cut: []const u8) Hmac {
        var mac = Hmac.init(&key);
        mac.update("Antfly QuePaxa metadata snapshot v1");
        mac.update(cut);
        return mac;
    }

    fn tag(key: [32]u8, cut: []const u8, payload: []const u8) [32]u8 {
        var mac = startTag(key, cut);
        mac.update(payload);
        return mac.finalResult();
    }

    fn footerHeader(footer: *[footer_size]u8, group: u64, index: u64, prefix: [32]u8) void {
        footer[0..8].* = magic.*;
        std.mem.writeInt(u64, footer[8..16], group, .big);
        std.mem.writeInt(u64, footer[16..24], index, .big);
        footer[24..56].* = prefix;
    }

    /// The selected cut supplies the header up front. Authenticate the native
    /// image as it streams through the envelope verifier, then require both
    /// the footer's cut and its tag to match. No second snapshot allocation.
    pub const Inspector = struct {
        group: u64,
        index: u64,
        prefix: [32]u8,
        key: *const [32]u8,
        encoded_len: u64,

        pub fn inspect(self: *const Inspector, reader: *std.Io.Reader, witness: []const u8) !void {
            if (witness.len != 0 or self.index == 0 or self.encoded_len <= footer_size)
                return error.InvalidMetadataSnapshot;
            var expected: [footer_size]u8 = undefined;
            footerHeader(&expected, self.group, self.index, self.prefix);
            var mac = startTag(self.key.*, expected[0..56]);
            var scratch: [64 * 1024]u8 = undefined;
            defer std.crypto.secureZero(u8, &scratch);
            var left = self.encoded_len - footer_size;
            while (left != 0) {
                const n: usize = @intCast(@min(left, scratch.len));
                try reader.readSliceAll(scratch[0..n]);
                mac.update(scratch[0..n]);
                left -= n;
            }
            var footer: [footer_size]u8 = undefined;
            try reader.readSliceAll(&footer);
            if (!std.mem.eql(u8, expected[0..56], footer[0..56]) or
                !std.crypto.timing_safe.eql([32]u8, mac.finalResult(), footer[56..88].*))
                return error.InvalidMetadataSnapshot;
        }
    };

    pub fn sealOwned(a: A, payload: []u8, group: u64, index: u64, prefix: [32]u8, key: [32]u8) ![]u8 {
        errdefer a.free(payload);
        const out = try a.realloc(payload, try std.math.add(usize, payload.len, footer_size));
        const footer = out[payload.len..][0..footer_size];
        footerHeader(footer, group, index, prefix);
        footer[56..88].* = tag(key, footer[0..56], out[0..payload.len]);
        return out;
    }

    pub fn open(bytes: []const u8, group: u64, key: [32]u8) !Snapshot {
        if (bytes.len <= footer_size) return error.InvalidMetadataSnapshot;
        const payload = bytes[0 .. bytes.len - footer_size];
        const cut = bytes[payload.len..];
        if (!std.mem.eql(u8, cut[0..8], magic) or std.mem.readInt(u64, cut[8..16], .big) != group) return error.InvalidMetadataSnapshot;
        if (!std.crypto.timing_safe.eql([32]u8, tag(key, cut[0..56], payload), cut[56..88].*)) return error.InvalidMetadataSnapshot;
        const index = std.mem.readInt(u64, cut[16..24], .big);
        if (index == 0) return error.InvalidMetadataSnapshot;
        return .{ .index = index, .prefix = cut[24..56].*, .payload = payload };
    }

    pub const FileImage = struct {
        source: *SnapshotFile,
        verified_stat: std.Io.File.Stat,
        storage: union(enum) {
            mapped: std.Io.File.MemoryMap,
            decrypted: []u8,
        },
        snapshot: Snapshot,

        pub fn encoded(self: *const FileImage) []const u8 {
            return switch (self.storage) {
                .mapped => |*mapping| mapping.memory,
                .decrypted => |bytes| bytes,
            };
        }

        pub fn deinit(self: *FileImage) void {
            switch (self.storage) {
                .decrypted => |bytes| {
                    std.crypto.secureZero(u8, bytes);
                    self.source.a.free(bytes);
                },
                .mapped => |*mapping| mapping.destroy(self.source.io),
            }
            self.source.release();
            self.* = undefined;
        }
    };

    pub fn openGeneration(a: A, io: std.Io, dir: std.Io.Dir, name: []const u8, group: u64, index: u64, epoch: u64, key: [32]u8, limit: u64, policy: ?protected.Config) !FileImage {
        const config = policy orelse return openFile(a, io, dir, name, group, key, limit);
        const published = try snapshot_files.Published.openFile(io, dir, name, null, error.InvalidMetadataSnapshot);
        const file = published.file;
        errdefer file.close(io);
        if (published.before.size > limit) return error.SnapshotTooLarge;
        var opened = try protected.Open.init(a, file, io, index, epoch, config);
        defer opened.deinit();
        const receipt = opened.h.receipt;
        if (receipt.manifest_len != 0 or receipt.payload_len <= footer_size or receipt.payload_len > limit)
            return error.InvalidMetadataSnapshot;
        const bytes = try a.alloc(u8, std.math.cast(usize, receipt.payload_len) orelse return error.SnapshotTooLarge);
        errdefer {
            std.crypto.secureZero(u8, bytes);
            a.free(bytes);
        }
        const app = try opened.body(a, bytes, @as(@import("antfly_local_sources").api_operation.RequestContext, .{}));
        defer a.free(app);
        const snapshot = try open(bytes, group, key);
        if (snapshot.index != index) return error.InvalidMetadataSnapshot;
        try published.requireCurrent(io, dir);
        return .{
            .source = try SnapshotFile.verified(a, io, file, opened.envelope),
            .verified_stat = published.before,
            .storage = .{ .decrypted = bytes },
            .snapshot = snapshot,
        };
    }

    /// The generation owns the immutable checkpoint file. Borrow the bytes
    /// for authentication and application without a second heap image.
    pub fn openFile(a: A, io: std.Io, dir: std.Io.Dir, name: []const u8, group: u64, key: [32]u8, limit: u64) !FileImage {
        const published = try snapshot_files.Published.openFile(io, dir, name, null, error.InvalidMetadataSnapshot);
        const file = published.file;
        errdefer file.close(io);
        const len = published.before.size;
        if (len > limit) return error.SnapshotTooLarge;
        if (len <= footer_size) return error.InvalidMetadataSnapshot;
        var mapping = try file.createMemoryMap(io, .{
            .len = std.math.cast(usize, len) orelse return error.SnapshotTooLarge,
            .protection = .{ .read = true, .write = false },
            .populate = false,
        });
        errdefer mapping.destroy(io);
        const snapshot = try open(mapping.memory, group, key);
        try published.requireCurrent(io, dir);
        return .{
            .source = try SnapshotFile.verified(a, io, file, null),
            .verified_stat = published.before,
            .storage = .{ .mapped = mapping },
            .snapshot = snapshot,
        };
    }
};

pub const Pinned = struct {
    group: u64,
    index: u64,
    prefix: [32]u8,
    source: checkpoint.Pin,

    pub fn deinit(self: Pinned) void {
        self.source.deinit();
    }

    pub fn writeGeneration(self: Pinned, a: A, io: std.Io, file: std.Io.File, epoch: u64, key: [32]u8, limit: u64, policy: ?protected.Config) !void {
        const config = policy orelse return self.writeFile(a, io, file, key, limit);
        if (limit <= Snapshot.footer_size) return error.SnapshotTooLarge;
        // Pinning makes this a repeatable read. Measure without buffering the
        // encoded checkpoint, then stream straight into authenticated blocks.
        var discard = std.Io.Writer.Discarding.init(&.{});
        const payload_len = try self.source.writeTo(a, &discard.writer, limit - Snapshot.footer_size);
        const Source = struct {
            pin: Pinned,
            alloc: A,
            signing_key: [32]u8,
            payload_len: u64,

            pub fn len(source: @This()) u64 {
                return source.payload_len + Snapshot.footer_size;
            }

            pub fn writeTo(source: @This(), writer: *std.Io.Writer) !void {
                const written = try source.pin.writeEncoded(source.alloc, writer, source.signing_key, source.len());
                if (written != source.len()) return error.InvalidMetadataSnapshot;
            }
        };
        _ = try protected.writeFile(a, io, file, config, self.index, epoch, Source{ .pin = self, .alloc = a, .signing_key = key, .payload_len = payload_len }, "");
        if (try file.length(io) > limit) return error.SnapshotTooLarge;
    }

    /// The caller owns a fresh generation file and syncs it before selecting
    /// the generation. Authenticate bytes as they are written to disk.
    pub fn writeFile(self: Pinned, a: A, io: std.Io, file: std.Io.File, key: [32]u8, limit: u64) !void {
        var file_writer = file.writerStreaming(io, &.{});
        const len = self.writeEncoded(a, &file_writer.interface, key, limit) catch |err| return file_writer.err orelse err;
        if (try file.length(io) != len) return error.InvalidMetadataSnapshot;
    }

    fn writeEncoded(self: Pinned, a: A, writer: *std.Io.Writer, key: [32]u8, limit: u64) !u64 {
        if (limit <= Snapshot.footer_size) return error.SnapshotTooLarge;
        var footer: [Snapshot.footer_size]u8 = undefined;
        Snapshot.footerHeader(&footer, self.group, self.index, self.prefix);
        var buffer: [64 * 1024]u8 = undefined;
        defer std.crypto.secureZero(u8, &buffer);
        var out = std.Io.Writer.Hashed(Snapshot.Hmac).initHasher(writer, Snapshot.startTag(key, footer[0..56]), &buffer);
        const payload_len = try self.source.writeTo(a, &out.writer, limit - Snapshot.footer_size);
        if (payload_len == 0) return error.InvalidMetadataSnapshot;
        const len = try std.math.add(u64, payload_len, Snapshot.footer_size);
        if (len > limit) return error.SnapshotTooLarge;
        try out.writer.flush();
        footer[56..88].* = out.hasher.finalResult();
        try writer.writeAll(&footer);
        return len;
    }
};

/// Pin the exact application cut while consensus apply is excluded. Export
/// after releasing the peer mutex so checkpoint I/O does not block proposals.
pub fn pinSnapshot(group: anytype) !Pinned {
    try group.peer.mutex.lock(group.peer.io);
    defer group.peer.mutex.unlock(group.peer.io);
    return pinSnapshotLocked(group, try group.appliedIndex(group.peer.log.config.group));
}

/// The peer lock must cover the applied cursor and the storage pin.
pub fn pinSnapshotLocked(group: anytype, index: u64) !Pinned {
    const cfg = group.peer.log.config;
    if (index == 0) return error.MissingMetadataSnapshot;
    const prefix = try group.peer.log.prefixHash(index);
    const source = try group.store.snapshotBuilder().prepareSnapshot(cfg.group, index) orelse return error.MissingMetadataSnapshot;
    return .{ .group = cfg.group, .index = index, .prefix = prefix, .source = source };
}

pub fn exportSnapshot(group: anytype, a: A) ![]u8 {
    const cfg = group.peer.log.config;
    const cut = try pinSnapshot(group);
    defer cut.deinit();
    const payload = switch (try cut.source.materialize(a)) {
        .bytes => |bytes| bytes,
        .artifact => |artifact| blk: {
            defer artifact.deinit();
            break :blk try artifact.readAll(a);
        },
    };
    return Snapshot.sealOwned(a, payload, cfg.group, cut.index, cut.prefix, cfg.peerKey(group.peer.config.key));
}

/// Verify both the exported checkpoint and the receiver's retained log. The
/// store's installation CAS protects against concurrent projection changes.
pub fn installSnapshot(group: anytype, bytes: []const u8) !void {
    const cfg = group.peer.log.config;
    try installVerifiedSnapshot(group, try Snapshot.open(bytes, cfg.group, cfg.peerKey(group.peer.config.key)));
}

pub fn installVerifiedSnapshot(group: anytype, snapshot: Snapshot) !void {
    const cfg = group.peer.log.config;
    const prior = blk: {
        try group.peer.mutex.lock(group.peer.io);
        defer group.peer.mutex.unlock(group.peer.io);
        if (!std.meta.eql(snapshot.prefix, try group.peer.log.prefixHash(snapshot.index))) return error.WrongApplicationHistory;
        const applied = try group.appliedIndex(cfg.group);
        break :blk if (applied == 0) null else try group.peer.log.prefixHash(applied);
    };
    try group.store.installQuePaxaSnapshot(group.peer.alloc, cfg.group, snapshot.index, snapshot.payload, prior, snapshot.prefix);
}

test {
    _ = @import("quepaxa_catalog_checkpoint.zig");
    _ = @import("quepaxa_rebuild.zig");
}

test "file checkpoint preserves metadata snapshot cut and witness checks in streaming inspection" {
    const a = std.testing.allocator;
    const key: [32]u8 = @splat(26);
    const prefix: [32]u8 = @splat(17);
    const bytes = try Snapshot.sealOwned(a, try a.dupe(u8, "metadata"), 5, 42, prefix, key);
    defer a.free(bytes);
    const inspector = Snapshot.Inspector{ .group = 5, .index = 42, .prefix = prefix, .key = &key, .encoded_len = bytes.len };
    var reader = std.Io.Reader.fixed(bytes);
    try std.testing.expectError(error.InvalidMetadataSnapshot, inspector.inspect(&reader, "unexpected witness"));
    try inspector.inspect(&reader, "");
    var changed = inspector;
    changed.prefix[0] ^= 1;
    reader = .fixed(bytes);
    try std.testing.expectError(error.InvalidMetadataSnapshot, changed.inspect(&reader, ""));
    reader = .fixed(bytes[0 .. bytes.len - 1]);
    try std.testing.expectError(error.EndOfStream, inspector.inspect(&reader, ""));
    bytes[bytes.len - 1] ^= 1;
    reader = .fixed(bytes);
    try std.testing.expectError(error.InvalidMetadataSnapshot, inspector.inspect(&reader, ""));
}

test "file checkpoint preserves metadata snapshot encoding and authenticates the mapped payload" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Payload = struct {
        bytes: []const u8,

        fn materialize(_: *anyopaque, _: A) anyerror!checkpoint.Materialization {
            return error.UnexpectedMaterialize;
        }

        fn writeTo(ptr: *anyopaque, _: A, writer: *std.Io.Writer, limit: u64) anyerror!u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.bytes.len > limit) return error.SnapshotTooLarge;
            try writer.writeAll(self.bytes);
            return self.bytes.len;
        }

        fn deinit(_: *anyopaque) void {}
    };
    var bytes: [96 * 1024]u8 = undefined;
    for (&bytes, 0..) |*byte, i| byte.* = @truncate(i);
    var payload: Payload = .{ .bytes = &bytes };
    const pin: Pinned = .{
        .group = 5,
        .index = 42,
        .prefix = @splat(17),
        .source = .{ .ptr = &payload, .vtable = &.{ .materialize = Payload.materialize, .write_to = Payload.writeTo, .deinit = Payload.deinit } },
    };
    defer pin.deinit();
    const key: [32]u8 = @splat(91);
    const expected = try Snapshot.sealOwned(a, try a.dupe(u8, &bytes), pin.group, pin.index, pin.prefix, key);
    defer a.free(expected);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const file = try tmp.dir.createFile(io, "checkpoint", .{ .read = true, .exclusive = true });
        defer file.close(io);
        try std.testing.expectError(error.SnapshotTooLarge, pin.writeFile(a, io, file, key, expected.len - 1));
        try std.testing.expectEqual(0, try file.length(io));
        try pin.writeFile(a, io, file, key, expected.len);
    }
    {
        var image = try Snapshot.openFile(a, io, tmp.dir, "checkpoint", pin.group, key, expected.len);
        defer image.deinit();
        try std.testing.expect(image.source.envelope == null);
        try std.testing.expectEqualSlices(u8, expected, image.encoded());
        try std.testing.expectEqual(pin.index, image.snapshot.index);
        try std.testing.expectEqual(pin.prefix, image.snapshot.prefix);
        try std.testing.expectEqualSlices(u8, &bytes, image.snapshot.payload);
    }
    try tmp.dir.writeFile(io, .{ .sub_path = "keyring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "keyring", a);
    defer a.free(path);
    const policy: protected.Config = .{ .owner = "quepaxa/catalog/5/test", .keyring_path = path };
    const limit = 256 * 1024;
    {
        const file = try tmp.dir.createFile(io, "sealed", .{ .read = true, .exclusive = true });
        defer file.close(io);
        try pin.writeGeneration(a, io, file, 3, key, limit, policy);
        const raw = try a.alloc(u8, @intCast(try file.length(io)));
        defer a.free(raw);
        try std.testing.expectEqual(raw.len, try file.readPositionalAll(io, raw, 0));
        try std.testing.expect(std.mem.indexOf(u8, raw, bytes[0..128]) == null);
        try std.testing.expect(std.mem.indexOf(u8, raw, Snapshot.magic) == null);
    }
    const retained = verified: {
        var image = try Snapshot.openGeneration(a, io, tmp.dir, "sealed", pin.group, pin.index, 3, key, limit, policy);
        defer image.deinit();
        try std.testing.expectEqualSlices(u8, expected, image.encoded());
        try std.testing.expectEqualSlices(u8, &bytes, image.snapshot.payload);
        break :verified image.source.retain();
    };
    defer retained.release();
    const dependency = retained.envelope.?.descriptor();
    try std.testing.expectEqualStrings("a", dependency.key_reference);
    try std.testing.expectEqualStrings("antfly/raft/snapshot/file-key/v1", dependency.scope);
    try std.testing.expectEqual(.raft_snapshot, dependency.role);
    try std.testing.expectEqual(.cold_reopen_and_read, dependency.recovery);
    try std.testing.expectError(error.InvalidMetadataSnapshot, Snapshot.openGeneration(a, io, tmp.dir, "sealed", pin.group + 1, pin.index, 3, key, limit, policy));
    try std.testing.expectError(error.InvalidSnapshotPayloadHeader, Snapshot.openGeneration(a, io, tmp.dir, "checkpoint", pin.group, pin.index, 3, key, limit, policy));
    try std.testing.expectError(error.SnapshotPayloadIdentityMismatch, Snapshot.openGeneration(a, io, tmp.dir, "sealed", pin.group, pin.index, 4, key, limit, policy));
    try std.testing.expectError(error.CorruptInput, Snapshot.openGeneration(a, io, tmp.dir, "sealed", pin.group, pin.index, 3, key, limit, .{ .owner = "quepaxa/catalog/5/other", .keyring_path = path }));
    // Unlink after selection must not invalidate an outstanding donor read.
    try tmp.dir.deleteFile(io, "sealed");
    var prefix: [protected.protected_prefix.len]u8 = undefined;
    try std.testing.expectEqual(prefix.len, try retained.file.readPositionalAll(io, &prefix, 0));
    try std.testing.expectEqual(protected.protected_prefix, prefix);
    try std.testing.expectEqualStrings("a", retained.envelope.?.descriptor().key_reference);
    try std.testing.expectError(error.SnapshotTooLarge, Snapshot.openFile(a, io, tmp.dir, "checkpoint", pin.group, key, expected.len - 1));
    try std.testing.expectError(error.InvalidMetadataSnapshot, Snapshot.openFile(a, io, tmp.dir, "checkpoint", pin.group + 1, key, expected.len));
    {
        const file = try tmp.dir.openFile(io, "checkpoint", .{ .mode = .write_only });
        defer file.close(io);
        try file.writePositionalAll(io, &.{0xff}, 0);
    }
    try std.testing.expectError(error.InvalidMetadataSnapshot, Snapshot.openFile(a, io, tmp.dir, "checkpoint", pin.group, key, expected.len));
}
