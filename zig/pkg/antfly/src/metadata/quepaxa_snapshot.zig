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
        io: std.Io,
        mapping: std.Io.File.MemoryMap,
        snapshot: Snapshot,

        pub fn encoded(self: FileImage) []const u8 {
            return self.mapping.memory;
        }

        pub fn deinit(self: *FileImage) void {
            const file = self.mapping.file;
            self.mapping.destroy(self.io);
            file.close(self.io);
            self.* = undefined;
        }
    };

    /// The generation owns the immutable checkpoint file. Borrow the bytes
    /// for authentication and application without a second heap image.
    pub fn openFile(io: std.Io, dir: std.Io.Dir, name: []const u8, group: u64, key: [32]u8, limit: u64) !FileImage {
        const file = try dir.openFile(io, name, .{ .follow_symlinks = false });
        errdefer file.close(io);
        const len = try file.length(io);
        if (len > limit) return error.SnapshotTooLarge;
        if (len <= footer_size) return error.InvalidMetadataSnapshot;
        var mapping = try file.createMemoryMap(io, .{
            .len = std.math.cast(usize, len) orelse return error.SnapshotTooLarge,
            .protection = .{ .read = true, .write = false },
            .populate = false,
        });
        errdefer mapping.destroy(io);
        return .{ .io = io, .mapping = mapping, .snapshot = try open(mapping.memory, group, key) };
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

    /// The caller owns a fresh generation file and syncs it before selecting
    /// the generation. Authenticate bytes as they are written to disk.
    pub fn writeFile(self: Pinned, a: A, io: std.Io, file: std.Io.File, key: [32]u8, limit: u64) !void {
        if (limit <= Snapshot.footer_size) return error.SnapshotTooLarge;
        var footer: [Snapshot.footer_size]u8 = undefined;
        Snapshot.footerHeader(&footer, self.group, self.index, self.prefix);
        var file_writer = file.writerStreaming(io, &.{});
        var buffer: [64 * 1024]u8 = undefined;
        var out = std.Io.Writer.Hashed(Snapshot.Hmac).initHasher(&file_writer.interface, Snapshot.startTag(key, footer[0..56]), &buffer);
        const payload_len = self.source.writeTo(a, &out.writer, limit - Snapshot.footer_size) catch |err|
            return file_writer.err orelse err;
        if (payload_len == 0) return error.InvalidMetadataSnapshot;
        const len = try std.math.add(u64, payload_len, Snapshot.footer_size);
        if (len > limit) return error.SnapshotTooLarge;
        out.writer.flush() catch |err| return file_writer.err orelse err;
        footer[56..88].* = out.hasher.finalResult();
        file_writer.interface.writeAll(&footer) catch |err| return file_writer.err orelse err;
        if (try file.length(io) != len) return error.InvalidMetadataSnapshot;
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
        var image = try Snapshot.openFile(io, tmp.dir, "checkpoint", pin.group, key, expected.len);
        defer image.deinit();
        try std.testing.expectEqualSlices(u8, expected, image.encoded());
        try std.testing.expectEqual(pin.index, image.snapshot.index);
        try std.testing.expectEqual(pin.prefix, image.snapshot.prefix);
        try std.testing.expectEqualSlices(u8, &bytes, image.snapshot.payload);
    }
    try std.testing.expectError(error.SnapshotTooLarge, Snapshot.openFile(io, tmp.dir, "checkpoint", pin.group, key, expected.len - 1));
    try std.testing.expectError(error.InvalidMetadataSnapshot, Snapshot.openFile(io, tmp.dir, "checkpoint", pin.group + 1, key, expected.len));
    {
        const file = try tmp.dir.openFile(io, "checkpoint", .{ .mode = .write_only });
        defer file.close(io);
        try file.writePositionalAll(io, &.{0xff}, 0);
    }
    try std.testing.expectError(error.InvalidMetadataSnapshot, Snapshot.openFile(io, tmp.dir, "checkpoint", pin.group, key, expected.len));
}
