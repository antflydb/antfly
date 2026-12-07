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
pub const Options = @import("../common/directory_key_mount.zig").Options;
pub const Mount = @import("../common/directory_key_mount.zig").Mount;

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
