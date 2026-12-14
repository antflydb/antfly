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

// The native snapshot is followed by its authenticated cut. Appending this
// fixed footer lets the exporter reuse the materialized snapshot allocation.
pub const Snapshot = struct {
    const magic = "AFMJSNP1";
    const footer_size = 88;
    index: u64,
    prefix: [32]u8,
    payload: []const u8,

    fn tag(key: [32]u8, cut: []const u8, payload: []const u8) [32]u8 {
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(&key);
        mac.update("Antfly QuePaxa metadata snapshot v1");
        mac.update(cut);
        mac.update(payload);
        return mac.finalResult();
    }

    pub fn sealOwned(a: A, payload: []u8, group: u64, index: u64, prefix: [32]u8, key: [32]u8) ![]u8 {
        errdefer a.free(payload);
        const out = try a.realloc(payload, try std.math.add(usize, payload.len, footer_size));
        const footer = out[payload.len..];
        footer[0..8].* = magic.*;
        std.mem.writeInt(u64, footer[8..16], group, .big);
        std.mem.writeInt(u64, footer[16..24], index, .big);
        footer[24..56].* = prefix;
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
};

/// Pin the exact application cut while consensus apply is excluded. Export
/// after releasing the peer mutex so checkpoint I/O does not block proposals.
pub fn exportSnapshot(group: anytype, a: A) ![]u8 {
    const cfg = group.peer.log.config;
    const cut = blk: {
        try group.peer.mutex.lock(group.peer.io);
        defer group.peer.mutex.unlock(group.peer.io);
        const index = try group.appliedIndex(cfg.group);
        if (index == 0) return error.MissingMetadataSnapshot;
        const prefix = try group.peer.log.prefixHash(index);
        const source = try group.store.snapshotBuilder().prepareSnapshot(cfg.group, index) orelse return error.MissingMetadataSnapshot;
        break :blk .{ .index = index, .prefix = prefix, .source = source };
    };
    defer cut.source.deinit();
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
    const snapshot = try Snapshot.open(bytes, cfg.group, cfg.peerKey(group.peer.config.key));
    const prior = blk: {
        try group.peer.mutex.lock(group.peer.io);
        defer group.peer.mutex.unlock(group.peer.io);
        if (!std.meta.eql(snapshot.prefix, try group.peer.log.prefixHash(snapshot.index))) return error.WrongApplicationHistory;
        const applied = try group.appliedIndex(cfg.group);
        break :blk if (applied == 0) null else try group.peer.log.prefixHash(applied);
    };
    try group.store.installQuePaxaSnapshot(group.peer.alloc, cfg.group, snapshot.index, snapshot.payload, prior, snapshot.prefix);
}
