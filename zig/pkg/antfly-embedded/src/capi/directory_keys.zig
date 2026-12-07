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

//! The root handle owns the provider and its executor for as long as lazy
//! table opens, backup imports or native checkpoint readers can use them.
const std = @import("std");
const envelope = @import("../common/directory_key.zig");
const Keyring = @import("../common/secret_keyring.zig").Keyring;

pub const Options = struct {
    owner: []const u8,
    keyring_path: []const u8,
};

pub const Mount = struct {
    executor: std.Io.Threaded,
    keyring: Keyring,
    owner: []u8,

    pub fn init(alloc: std.mem.Allocator, options: Options) !*Mount {
        const self = try alloc.create(Mount);
        errdefer alloc.destroy(self);
        self.owner = try alloc.dupe(u8, options.owner);
        errdefer alloc.free(self.owner);
        const path = try alloc.dupe(u8, options.keyring_path);
        self.executor = .init(alloc, .{});
        self.keyring = .{ .alloc = alloc, .io = self.executor.io(), .path = path };
        return self;
    }

    pub fn deinit(self: *Mount) void {
        const alloc = self.keyring.alloc;
        self.executor.deinit();
        alloc.free(self.keyring.path);
        alloc.free(self.owner);
        alloc.destroy(self);
    }

    pub fn root(self: *Mount) envelope.Managed {
        return .{ .io = self.keyring.io, .provider = self.keyring.provider(), .owner = self.owner };
    }

    /// The catalog supplies a stable numeric ID. Renames keep that identity.
    pub fn table(self: *Mount, table_id: u64, output: *[64]u8) envelope.Managed {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/embedded/directory-table-owner/v1\x00");
        hash.update(self.owner);
        var id: [8]u8 = undefined;
        std.mem.writeInt(u64, &id, table_id, .little);
        hash.update(&id);
        output.* = std.fmt.bytesToHex(hash.finalResult(), .lower);
        var managed = self.root();
        managed.owner = output;
        return managed;
    }
};

/// Run under the generation publication lease, including for path-only restore.
/// A caller can publish a new generation over a managed primary only after
/// authenticating its current envelope and WAL or standalone manifest.
pub fn verifyReplacement(alloc: std.mem.Allocator, io: std.Io, path: []const u8, keys: ?*Mount) !void {
    const wal = @import("../storage/lsm_backend/wal.zig");
    var adapter = @import("../storage/lsm_backend/storage_io.zig").IoStorage.init(io);
    const storage = adapter.storage();
    const key_path = try std.fs.path.join(alloc, &.{ path, envelope.basename });
    defer alloc.free(key_path);
    if (keys) |mount| {
        const encoded = try storage.readFileAlloc(alloc, key_path, envelope.max_envelope_bytes + 1);
        defer alloc.free(encoded);
        var material = try envelope.open(alloc, mount.root(), encoded);
        defer material.deinit();
        var protection = wal.Protection.initForDirectory(io, &material.key, material.store_id);
        defer protection.deinit();
        protection.managed = true;
        _ = try wal.admitForOpen(storage, alloc, path, &protection, .read);
    } else {
        if (storage.fileSize(key_path)) |_| return error.LsmDirectoryKeyRequired else |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        }
        _ = try wal.admitForOpen(storage, alloc, path, null, .read);
    }
}
