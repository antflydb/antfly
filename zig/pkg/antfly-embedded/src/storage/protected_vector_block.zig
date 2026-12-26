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

//! Immutable exact-vector files use independently authenticated pages. Only
//! keys and the row directory stay resident for a large block. Candidate and
//! maintenance reads decrypt into the caller's bounded positional buffer.
const std = @import("std");
const lsm = @import("lsm_backend/mod.zig");
const cipher = @import("lsm_backend/run_cipher.zig");
const vector_block = @import("antfly_vectorindex").vector_block;
const MappedArtifact = @import("../segment_source.zig").MappedArtifact;
const Allocator = std.mem.Allocator;
pub const physicalSize = cipher.physicalSize;

pub fn shardScope(owner: *const lsm.WalProtection, shard: u32) lsm.WalProtection {
    var id: [4]u8 = undefined;
    std.mem.writeInt(u32, &id, shard, .little);
    return owner.deriveIndex(&id, "antfly/directory/exact-vector-block/v1");
}

pub const Sink = struct {
    alloc: Allocator,
    raw: lsm.storage_io.AtomicWriteSink,
    encrypted: ?*Encrypted,
    active: bool = true,

    // The page encoder holds a pointer to its output. Keep that target stable
    // across the moves of StreamingBlock while preserving the plain fast path.
    const Encrypted = struct { raw: lsm.storage_io.AtomicWriteSink, pages: cipher.Writer };

    pub fn init(alloc: Allocator, storage: lsm.Storage, path: []const u8, owner: ?*const lsm.WalProtection, generation: u64, shard: u32, intent: lsm.storage_io.AtomicWriteCacheIntent) !Sink {
        var raw = try storage.beginAtomicWrite(alloc, path);
        errdefer raw.abort();
        raw.setCacheIntent(intent);
        const scope = owner orelse return .{ .alloc = alloc, .raw = raw, .encrypted = null };
        const encrypted = try alloc.create(Encrypted);
        errdefer alloc.destroy(encrypted);
        encrypted.raw = raw;
        var key = shardScope(scope, shard);
        defer key.deinit();
        try encrypted.pages.init(&encrypted.raw, &key.runs.?, generation);
        return .{ .alloc = alloc, .raw = raw, .encrypted = encrypted };
    }

    pub fn setCacheIntent(self: *Sink, intent: lsm.storage_io.AtomicWriteCacheIntent) void {
        self.raw.setCacheIntent(intent);
    }

    pub fn len(self: *const Sink) usize {
        return if (self.encrypted) |encrypted| encrypted.pages.logicalLength() else self.raw.len();
    }
    pub fn appendSlice(self: *Sink, bytes: []const u8) !void {
        if (self.encrypted) |encrypted| {
            var target = encrypted.pages.sink();
            try target.appendSlice(bytes);
        } else try self.raw.appendSlice(bytes);
    }
    pub fn finish(self: *Sink) !void {
        if (self.encrypted) |encrypted| try encrypted.pages.finish();
        self.active = false;
        try self.raw.finish();
    }

    pub fn finishBeforeParentSync(self: *Sink) !bool {
        if (self.encrypted) |encrypted| try encrypted.pages.finish();
        self.active = false;
        return self.raw.finishBeforeParentSync();
    }

    /// Transfers the fully encoded file to the durability batch. The batch
    /// must finish or abort the returned sink before publishing its receipt.
    pub fn startFileSync(self: *Sink) !lsm.storage_io.AtomicWriteSink {
        if (self.encrypted) |encrypted| try encrypted.pages.finish();
        try self.raw.startFileSync();
        self.active = false;
        return self.raw;
    }

    pub fn deinit(self: *Sink) void {
        if (self.encrypted) |encrypted| {
            encrypted.pages.deinit();
            self.alloc.destroy(encrypted);
        }
        if (self.active) self.raw.abort();
        self.* = undefined;
    }
};

pub const Block = struct {
    backing: Backing,
    pages: cipher.Reader,
    directory: vector_block.Reader.OwnedDirectory,
    tiny: []u8,

    const Source = @import("../segment_source.zig").Source;
    const Backing = union(enum) {
        mapped: MappedArtifact,
        ranges: Source,

        fn view(self: Backing) Source {
            return switch (self) {
                .mapped => |mapped| .{ .contiguous = mapped.bytes },
                .ranges => |ranges| ranges,
            };
        }

        fn close(self: *Backing) void {
            switch (self.*) {
                .mapped => |*mapped| mapped.deinit(),
                .ranges => |*ranges| ranges.close(),
            }
        }
    };

    pub fn open(alloc: Allocator, storage: lsm.Storage, path: []const u8, owner: *const lsm.WalProtection, generation: u64, shard: u32, length: u64) !*Block {
        if (storage.vtable.authenticated_immutable_ranges)
            return openBacking(alloc, .{ .ranges = try storage.openLeasedImmutableSource(alloc, path) }, owner, generation, shard, length);
        return openBacking(alloc, .{ .mapped = try storage.mapDirectImmutableArtifact(alloc, path) }, owner, generation, shard, length);
    }

    pub fn openFresh(alloc: Allocator, storage: lsm.Storage, path: []const u8, owner: *const lsm.WalProtection, generation: u64, shard: u32, length: u64) !*Block {
        return openBacking(alloc, .{ .mapped = try storage.mapFreshImmutableArtifact(alloc, path, .preserve_cached) }, owner, generation, shard, length);
    }

    fn openBacking(alloc: Allocator, backing: Backing, owner: *const lsm.WalProtection, generation: u64, shard: u32, length: u64) !*Block {
        var owned = backing;
        errdefer owned.close();
        const self = try alloc.create(Block);
        errdefer alloc.destroy(self);
        self.backing = owned;
        var scope = shardScope(owner, shard);
        defer scope.deinit();
        self.pages = try cipher.Reader.open(self.backing.view(), &scope.runs.?, generation);
        errdefer self.pages.deinit();
        if (self.pages.length != length) return error.VectorBlockDescriptorMismatch;
        // A sub-page block is already authenticated in one operation. Keep its
        // ordinary borrowed view just until the generation releases it.
        self.tiny = try alloc.alloc(u8, if (length <= cipher.block_len) @intCast(length) else 0);
        errdefer {
            std.crypto.secureZero(u8, self.tiny);
            alloc.free(self.tiny);
        }
        if (self.tiny.len != 0) {
            try self.pages.readInto(0, self.tiny);
            self.directory = .{ .bytes = &.{}, .reader = try vector_block.Reader.init(self.tiny) };
        } else self.directory = try vector_block.Reader.initRange(alloc, .{
            .context = self,
            .logical_len = std.math.cast(usize, length) orelse return error.FileTooBig,
            .read_into = read,
        });
        return self;
    }

    fn read(context: *anyopaque, offset: usize, out: []u8) !void {
        const self: *Block = @ptrCast(@alignCast(context));
        try self.pages.readInto(offset, out);
    }
    pub fn destroy(self: *Block, alloc: Allocator) void {
        self.directory.deinit(alloc);
        std.crypto.secureZero(u8, self.tiny);
        alloc.free(self.tiny);
        self.pages.deinit();
        self.backing.close();
        alloc.destroy(self);
    }
};
