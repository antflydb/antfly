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

//! Authenticated HBC posting values borrow stable storage for the lifetime of
//! a read generation. Cold opens pin ciphertext and retain the fixed directory.
//! Values are decrypted once on demand under the aggregate publication bound.
const std = @import("std");
const Allocator = std.mem.Allocator;
const pages = @import("protected_text_segment.zig");
const Source = @import("../segment_source.zig").Source;
const wal = @import("lsm_backend/wal_cipher.zig");
const Storage = @import("lsm_backend/storage_io.zig").Storage;
const vectors = @import("antfly_vectorindex").hbc_vector_directory;
const quantized = @import("antfly_vectorindex").quantized_directory;
const posting = @import("antfly_vectorindex").posting_segment;

pub const max_generation_bytes: usize = 64 * 1024 * 1024;
pub const Protection = pages.Protection;
pub const physicalSize = @import("lsm_backend/run_cipher.zig").physicalSize;
pub const begin = pages.begin;

pub const Scope = struct {
    parent: *const wal.Protection,
    name_hash: [32]u8,

    pub fn init(parent: *const wal.Protection, name: []const u8) Scope {
        var result: Scope = .{ .parent = parent, .name_hash = undefined };
        std.crypto.hash.sha2.Sha256.hash(name, &result.name_hash, .{});
        return result;
    }
    pub fn walOwner(self: Scope) ?wal.Protection {
        if (!self.parent.index_format.includes(.posting_wal)) return null;
        return self.parent.deriveIndex(&self.name_hash, "antfly/directory/hbc-posting-wal/v1");
    }

    pub fn derive(self: Scope) Protection {
        var key = self.parent.controlTag("antfly/directory/hbc-posting-segment/v1", &self.name_hash);
        defer std.crypto.secureZero(u8, &key);
        var protection: Protection = .initForStore(self.parent.io, &key, self.parent.scope_id);
        protection.write_suite = self.parent.runWriteSuite();
        return protection;
    }
};

pub fn publish(a: Allocator, storage: Storage, path: []const u8, protection: *const Protection, id: u64, bytes: []const u8, max_bytes: usize) !void {
    if (bytes.len > max_bytes) return error.ProtectedPostingGenerationTooLarge;
    var source = try pages.publish(a, storage, path, protection, id, bytes);
    source.close();
}

pub fn readOwned(a: Allocator, storage: Storage, path: []const u8, protection: *const Protection, id: u64) ![]align(8) u8 {
    var source = try pages.open(a, storage, path, protection, id);
    defer source.close();
    if (source.len() > max_generation_bytes) return error.ProtectedPostingGenerationTooLarge;
    const bytes = try a.alignedAlloc(u8, .@"8", @intCast(source.len()));
    errdefer {
        std.crypto.secureZero(u8, bytes);
        a.free(bytes);
    }
    try source.readInto(0, bytes);
    return bytes;
}

pub const Segment = struct {
    alloc: Allocator,
    io: std.Io,
    source: Source,
    reader: posting.Reader,
    // A held value may outlive its originating search in an HBC row lease.
    // The fixed reader directory gives each such value exactly one slot.
    values: []CachedValue,
    mutex: std.Io.Mutex = .init,
    scope_hash: [32]u8,
    paged_format: bool,
    paged_vectors: bool,
    vector_index: ?usize = null,
    vector_directory: ?vectors.Reader = null,
    retained_bytes: usize = 0,
    nested: ?quantized.VerifiedReader = null,
    scoped_index: ?usize = null,

    const CachedValue = struct {
        address: std.atomic.Value(?[*]align(64) u8) = .init(null),
        len: usize = 0,
    };

    pub fn open(a: Allocator, storage: Storage, path: []const u8, protection: *const Protection, id: u64, max_bytes: u64, paged_format: bool, paged_vectors: bool, is_base: bool, max_segment: usize) !*Segment {
        const self = try a.create(Segment);
        errdefer a.destroy(self);
        self.* = .{ .alloc = a, .io = protection.io, .source = try pages.open(a, storage, path, protection, id), .paged_format = paged_format, .paged_vectors = paged_vectors, .scope_hash = undefined, .reader = undefined, .values = undefined };
        errdefer self.source.close();
        if (self.source.len() > if (paged_format and is_base) max_segment else max_bytes) return error.ProtectedPostingGenerationTooLarge;
        std.crypto.hash.sha2.Sha256.hash(&protection.key, &self.scope_hash, .{});
        self.reader = try posting.Reader.initRange(a, .{ .context = self, .length = @intCast(self.source.len()), .read_into = read, .max_index_bytes = @intCast(max_bytes), .borrow_value = borrow });
        errdefer {
            std.crypto.secureZero(u8, @constCast(self.reader.data));
            a.free(self.reader.data);
        }
        self.retained_bytes = @intCast(self.source.len());
        errdefer if (self.nested) |*nested| nested.deinit();
        errdefer if (self.vector_directory) |*directory| directory.deinit();
        if (paged_format) {
            const budget: usize = @intCast(max_bytes);
            var charged = self.reader.data.len +| self.reader.entry_count *| (@sizeOf(CachedValue) + 1);
            if (charged > budget) return error.ProtectedPostingGenerationTooLarge;
            var verified = try posting.VerifiedReader.initFromReader(a, self.reader);
            defer verified.deinit();
            var keys = verified.keys();
            while (try keys.next()) |entry| {
                if (is_base and entry.id == 0 and entry.kind == .quantized_directory) {
                    if (self.scoped_index != null) return error.CorruptedPostingSegment;
                    self.scoped_index = entry.index;
                    const range = (try verified.nestedValueRange(0, .quantized_directory)).?;
                    self.nested = try quantized.VerifiedReader.initRange(a, range, budget - charged);
                    const nested = &self.nested.?;
                    charged += nested.owned_index.?.len + nested.verification.len + nested.projection_offsets.len * @sizeOf(usize);
                } else if (paged_vectors and is_base and entry.id == 0 and entry.kind == .vector_directory) {
                    if (self.vector_index != null) return error.CorruptedPostingSegment;
                    self.vector_index = entry.index;
                    const range = (try verified.nestedValueRange(0, .vector_directory)).?;
                    self.vector_directory = try vectors.Reader.initRange(a, range, budget - charged);
                    charged += self.vector_directory.?.root_bytes.len;
                } else charged +|= entry.payload_len;
                if (charged > budget) return error.ProtectedPostingGenerationTooLarge;
            }
            self.retained_bytes = charged;
        }
        self.values = try a.alloc(CachedValue, self.reader.entry_count);
        @memset(self.values, .{});
        return self;
    }

    pub fn checksum(self: *const Segment) !u32 {
        var scratch: [16 * 1024]u8 = undefined;
        defer std.crypto.secureZero(u8, &scratch);
        var crc = @import("antfly_hash").Crc32.init();
        var offset: u64 = 0;
        while (offset < self.source.len()) {
            const n: usize = @intCast(@min(scratch.len, self.source.len() - offset));
            try self.source.readInto(offset, scratch[0..n]);
            crc.update(scratch[0..n]);
            offset += n;
        }
        return crc.final();
    }

    pub fn matches(self: *const Segment, protection: *const Protection, paged_format: bool, paged_vectors: bool) bool {
        if (self.paged_format != paged_format or self.paged_vectors != paged_vectors) return false;
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(&protection.key, &hash, .{});
        return std.mem.eql(u8, &self.scope_hash, &hash);
    }
    fn read(ptr: *anyopaque, offset: usize, output: []u8) !void {
        const self: *Segment = @ptrCast(@alignCast(ptr));
        try self.source.readInto(offset, output);
    }
    fn borrow(ptr: *anyopaque, index: usize, offset: usize, len: usize) ![]const u8 {
        const self: *Segment = @ptrCast(@alignCast(ptr));
        if (self.vector_index == index) return error.VectorDirectoryRequiresLease;
        if (self.scoped_index == index) return error.QuantizedEntryRequiresLease;
        if (len == 0) return &.{};
        const slot = &self.values[index];
        if (slot.address.load(.acquire)) |cached| return cached[0..len];
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (slot.address.load(.monotonic)) |cached| return cached[0..len];
        const bytes = try self.alloc.alignedAlloc(u8, .@"64", len);
        errdefer {
            std.crypto.secureZero(u8, bytes);
            self.alloc.free(bytes);
        }
        try self.source.readInto(offset, bytes);
        slot.len = bytes.len;
        slot.address.store(bytes.ptr, .release);
        return bytes;
    }

    pub fn deinit(self: *Segment) void {
        if (self.vector_directory) |*directory| directory.deinit();
        if (self.nested) |*nested| nested.deinit();
        for (self.values) |*slot| if (slot.address.load(.monotonic)) |address| {
            const bytes = address[0..slot.len];
            std.crypto.secureZero(u8, bytes);
            self.alloc.free(bytes);
        };
        self.alloc.free(self.values);
        std.crypto.secureZero(u8, @constCast(self.reader.data));
        self.alloc.free(self.reader.data);
        self.source.close();
        self.alloc.destroy(self);
    }
};
