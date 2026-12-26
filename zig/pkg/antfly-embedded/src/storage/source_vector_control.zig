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

//! Source-vector maintenance files bind their contents to their exact control
//! name and source owner. Encode into one allocation, including AEAD framing.
const std = @import("std");
const wal = @import("lsm_backend/wal_cipher.zig");
const frames = @import("protected_vector_wal.zig");
const Storage = @import("lsm_backend/storage_io.zig").Storage;
const publication = @import("generation_publication.zig");
const magic = "AFSC";
const Allocator = std.mem.Allocator;

pub const Name = enum {
    SOURCE_CHECKPOINT,
    SOURCE_DIRECTORY,
    GC_DEADLINE,

    pub fn maxPayloadBytes(self: Name) usize {
        return switch (self) {
            .SOURCE_CHECKPOINT => 4096,
            .SOURCE_DIRECTORY => 256 * 1024 * 1024,
            .GC_DEADLINE => 20,
        };
    }
};

fn controlScope(owner: *const wal.Protection, basename: []const u8) wal.Protection {
    return owner.deriveIndex(basename, "antfly/directory/source-vector-control/v1");
}

pub fn inspect(owner: *const wal.Protection, basename: []const u8, wire: []u8) !frames.VerifiedControl {
    var key = controlScope(owner, basename);
    defer key.deinit();
    return frames.inspectControl(&key, wire, magic);
}

pub const Buffer = struct {
    a: Allocator,
    wire: []u8,
    bytes: []u8,
    encrypted: bool,

    pub fn init(a: Allocator, owner: ?*const wal.Protection, size: usize) !Buffer {
        const extra: usize = if (owner != null) wal.overhead else 0;
        const wire = try a.alloc(u8, try std.math.add(usize, size, extra));
        return .{ .a = a, .wire = wire, .bytes = if (owner != null) wire[wal.header_len..][0..size] else wire, .encrypted = owner != null };
    }

    pub fn read(a: Allocator, storage: Storage, path: []const u8, owner: ?*const wal.Protection, limit: usize) !Buffer {
        const extra: usize = if (owner != null) wal.overhead else 0;
        const wire = try storage.readFileAlloc(a, path, try std.math.add(usize, limit, extra + 1));
        errdefer {
            if (owner != null) std.crypto.secureZero(u8, wire);
            a.free(wire);
        }
        if (wire.len > limit + extra) return error.StreamTooLong;
        const bytes = if (owner) |parent| (try inspect(parent, std.fs.path.basename(path), wire)).payload else wire;
        return .{ .a = a, .wire = wire, .bytes = bytes, .encrypted = owner != null };
    }

    pub fn publish(self: *Buffer, storage: Storage, path: []const u8, owner: ?*const wal.Protection) !void {
        if (self.encrypted != (owner != null)) return error.InvalidSourceControl;
        if (owner) |parent| {
            var key = controlScope(parent, std.fs.path.basename(path));
            defer key.deinit();
            try wal.seal(&key, .{ .lane = .main, .segment = 0, .offset = 0 }, std.mem.readInt(u32, magic, .little), 0, self.wire);
        }
        try publication.publishControlFile(self.a, storage, path, self.wire);
    }

    pub fn deinit(self: *Buffer) void {
        if (self.encrypted) std.crypto.secureZero(u8, self.wire);
        self.a.free(self.wire);
        self.* = undefined;
    }
};
