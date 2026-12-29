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

const std = @import("std");
const types = @import("../types.zig");

/// Borrowed identity shared by raw deduplication and composed member fusion.
pub const Identity = struct {
    source_table: ?[]const u8,
    id: []const u8,
    artifact_ref: ?types.ArtifactRef,

    pub fn fromHit(hit: types.SearchHit) Identity {
        return .{ .source_table = hit.source_table, .id = hit.id, .artifact_ref = reportedArtifact(hit) };
    }

    // A vector posting retains its embedding reference for presence checks.
    // When the returned key is the source chunk or page, it is that source
    // which externalization reports. Match the text arm on the same member
    // before ranking. Whole-document embeddings retain their own identity.
    fn reportedArtifact(hit: types.SearchHit) ?types.ArtifactRef {
        const ref = hit.artifact_ref orelse return null;
        if (ref.kind != .embedding) return ref;
        const source = ref.source orelse return ref;
        const keys = @import("../../internal_keys.zig");
        const reports_source = switch (source.kind) {
            .chunk => keys.isChunkArtifactRecordKey(hit.id),
            .asset => keys.isDocumentUnitArtifactRecordKey(hit.id) or keys.isAssetArtifactKey(hit.id),
            .embedding => false,
        };
        if (!reports_source) return ref;
        return .{
            .kind = source.kind,
            .document_id = ref.document_id,
            .name = source.name,
            .chunk_id = source.chunk_id,
            .unit_id = source.unit_id,
            .window_index = source.window_index,
        };
    }
};

/// References into stable, borrowed hit lists keep the identity map compact.
pub const HitContext = struct {
    pub fn hash(_: @This(), hit: *const types.SearchHit) u64 {
        return Context.hash(.{}, Identity.fromHit(hit.*));
    }
    pub fn eql(_: @This(), a: *const types.SearchHit, b: *const types.SearchHit) bool {
        return Context.eql(.{}, Identity.fromHit(a.*), Identity.fromHit(b.*));
    }
};

pub const Context = struct {
    pub fn hash(_: Context, identity: Identity) u64 {
        var hasher = std.hash.Wyhash.init(0x4152_5449_4641_4354);
        hashOptionalBytes(&hasher, identity.source_table);
        if (identity.artifact_ref) |artifact_ref| {
            hasher.update(&.{1});
            hashArtifactRef(&hasher, artifact_ref);
        } else {
            hasher.update(&.{0});
            hashLengthPrefixedBytes(&hasher, identity.id);
        }
        return hasher.final();
    }

    pub fn eql(_: Context, left: Identity, right: Identity) bool {
        if (!optionalBytesEqual(left.source_table, right.source_table)) return false;
        if (left.artifact_ref) |left_ref| {
            const right_ref = right.artifact_ref orelse return false;
            return artifactRefsEqual(left_ref, right_ref);
        }
        if (right.artifact_ref != null) return false;
        return std.mem.eql(u8, left.id, right.id);
    }
};

/// Native text members have a one-to-one physical key. A primary may also
/// occur in a historical segment as an encoded document or relational row.
/// Keep the namespace separate even for literal binary and af1: IDs.
pub const NativeKey = struct {
    bytes: []const u8,
    member: bool,

    pub fn read(alloc: std.mem.Allocator, snapshot: *const Snapshot, doc: u32) !NativeKey {
        const keys = @import("../../internal_keys.zig");
        const id = (try snapshot.storedIdScoped(alloc, doc)) orelse return error.StoredDocMissing;
        if (!keys.isInternalUserKey(id)) return .{ .bytes = id, .member = false };
        if (keys.isChunkArtifactRecordKey(id) or keys.isAssetArtifactKey(id) or keys.isDocumentUnitArtifactRecordKey(id))
            return .{ .bytes = id, .member = true };
        if (try keys.decodeStoredDocumentRowKeyAlloc(alloc, id)) |primary| return .{ .bytes = primary, .member = false };
        // Preserve the projection path's validation of other internal forms.
        const ids = @import("../artifact_ids.zig");
        if (try ids.decodeArtifactRefAlloc(alloc, id)) |value| {
            var ref = value;
            defer ref.deinit(alloc);
            return .{ .bytes = try ids.internalKeyForArtifactRefAlloc(alloc, ref), .member = true };
        }
        return .{ .bytes = id, .member = false };
    }
};

const Snapshot = @import("../../../index.zig").IndexSnapshot;

/// Count-only requests never need to own the IDs. Keep just a document
/// number and a fingerprint, with at most 12 bytes per candidate plus
/// rounding. A matching fingerprint always goes back to the pinned snapshot
/// for exact equality, including duplicates across segments and batches.
pub const NativeSet = struct {
    const Slot = struct { doc: u32 = std.math.maxInt(u32), tag: u32 = 0 };
    slots: []Slot,
    snapshot: *const Snapshot,
    scratch: @import("../../../segment.zig").SegmentReadScratch,

    pub fn init(alloc: std.mem.Allocator, snapshot: *const Snapshot, count: usize) !@This() {
        const size = std.math.add(usize, count, count / 2 + count % 2) catch return error.OutOfMemory;
        const slots = try alloc.alloc(Slot, size);
        @memset(slots, .{});
        return .{ .slots = slots, .snapshot = snapshot, .scratch = .init(alloc, 64 * 1024) };
    }

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        self.scratch.deinit();
        alloc.free(self.slots);
    }

    pub fn insert(self: *@This(), doc: u32, key: NativeKey) !bool {
        const hash = std.hash.Wyhash.hash(@intFromBool(key.member), key.bytes);
        const tag: u32 = @truncate(hash >> 32);
        var i: usize = @intCast(hash % self.slots.len);
        while (true) {
            const entry = &self.slots[i];
            if (entry.doc == std.math.maxInt(u32)) {
                entry.* = .{ .doc = doc, .tag = tag };
                return true;
            }
            if (entry.tag == tag) {
                self.scratch.reset();
                const prior = try NativeKey.read(self.scratch.allocator(), self.snapshot, entry.doc);
                if (prior.member == key.member and std.mem.eql(u8, prior.bytes, key.bytes)) return false;
            }
            i += 1;
            if (i == self.slots.len) i = 0;
        }
    }
};

fn hashArtifactRef(hasher: *std.hash.Wyhash, artifact_ref: types.ArtifactRef) void {
    hashLengthPrefixedBytes(hasher, artifact_ref.document_id);
    hashLengthPrefixedBytes(hasher, artifact_ref.name);
    hasher.update(&.{@backingInt(artifact_ref.kind)});
    hashOptionalU32(hasher, artifact_ref.chunk_id);
    hashOptionalU32(hasher, artifact_ref.window_index);
    hashOptionalBytes(hasher, artifact_ref.unit_id);
    if (artifact_ref.source) |source| {
        hasher.update(&.{1});
        hasher.update(&.{@backingInt(source.kind)});
        hashLengthPrefixedBytes(hasher, source.name);
        hashOptionalU32(hasher, source.chunk_id);
        hashOptionalU32(hasher, source.window_index);
        hashOptionalBytes(hasher, source.unit_id);
    } else {
        hasher.update(&.{0});
    }
}

fn hashLengthPrefixedBytes(hasher: *std.hash.Wyhash, value: []const u8) void {
    var len_bytes: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &len_bytes, value.len, .little);
    hasher.update(&len_bytes);
    hasher.update(value);
}

fn hashOptionalBytes(hasher: *std.hash.Wyhash, value: ?[]const u8) void {
    if (value) |bytes| {
        hasher.update(&.{1});
        hashLengthPrefixedBytes(hasher, bytes);
    } else {
        hasher.update(&.{0});
    }
}

fn hashOptionalU32(hasher: *std.hash.Wyhash, value: ?u32) void {
    if (value) |number| {
        hasher.update(&.{1});
        var bytes: [@sizeOf(u32)]u8 = undefined;
        std.mem.writeInt(u32, &bytes, number, .little);
        hasher.update(&bytes);
    } else {
        hasher.update(&.{0});
    }
}

fn artifactRefsEqual(left: types.ArtifactRef, right: types.ArtifactRef) bool {
    if (left.kind != right.kind or
        left.chunk_id != right.chunk_id or
        left.window_index != right.window_index or
        !std.mem.eql(u8, left.document_id, right.document_id) or
        !std.mem.eql(u8, left.name, right.name) or
        !optionalBytesEqual(left.unit_id, right.unit_id))
    {
        return false;
    }
    if (left.source) |left_source| {
        const right_source = right.source orelse return false;
        return left_source.kind == right_source.kind and
            left_source.chunk_id == right_source.chunk_id and
            left_source.window_index == right_source.window_index and
            std.mem.eql(u8, left_source.name, right_source.name) and
            optionalBytesEqual(left_source.unit_id, right_source.unit_id);
    }
    return right.source == null;
}

fn optionalBytesEqual(left: ?[]const u8, right: ?[]const u8) bool {
    if (left) |left_bytes| {
        const right_bytes = right orelse return false;
        return std.mem.eql(u8, left_bytes, right_bytes);
    }
    return right == null;
}
