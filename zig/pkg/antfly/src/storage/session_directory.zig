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

//! A data voter owns one session directory across table replacements.
const std = @import("std");
const local = @import("antfly_local_sources");
const lifecycle = local.storage_db_generation_lifecycle;
const enrollment = @import("directory_enrollment.zig");
const lsm = local.storage_lsm_backend;

pub const directory = "api-transaction-sessions";
pub const trusted_namespace = "system/api-transaction-sessions";

const prefix = "antfly/data-sessions/v1/";
pub fn owner(incarnation: u128) [prefix.len + 32]u8 {
    var scope: [16]u8 = undefined;
    std.mem.writeInt(u128, &scope, incarnation, .little);
    return prefix.* ++ std.fmt.bytesToHex(scope, .lower);
}

/// The caller must stop the data process first. Keep the same publication
/// lock across source close, generation exchange and independent reopen.
pub fn encrypt(a: std.mem.Allocator, io: std.Io, replica: []const u8, keyring: []const u8) ![]u8 {
    const root = try std.Io.Dir.cwd().realPathFileAlloc(io, replica, a);
    defer a.free(root);
    const identity = try local.storage_db_root_identity.load(a, io, root);
    const binding = owner(identity.incarnation);
    const path = try std.fs.path.join(a, &.{ root, directory });
    defer a.free(path);
    return enrollStopped(a, io, path, &binding, keyring, &.{ null, trusted_namespace });
}

/// Shared enrollment and recovery check for stopped API-owned LSM roots.
/// Callers bind their own authenticated owner and logical namespaces.
pub fn enrollStopped(a: std.mem.Allocator, io: std.Io, path: []const u8, binding: []const u8, keyring: []const u8, namespaces: []const ?[]const u8) ![]u8 {
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = keyring };
    a.free(try ring.activeIdAlloc(a));
    const key: lsm.DirectoryKey = .{ .io = io, .provider = ring.provider(), .owner = binding };
    var transition = try lifecycle.beginProcessExclusiveWithIo(path, io);
    defer transition.deinit();
    try transition.reconcilePublished();
    if (!try enrollment.hasEnvelope(io, path)) {
        try enrollment.enroll(a, io, path, &transition, key, namespaces);
    }
    var current = try lsm.Backend.open(a, path, .{
        .backend = .{ .read_only = true, .create_if_missing = false },
        .directory_key = key,
    });
    defer current.close();
    const envelope = try std.fs.path.join(a, &.{ path, "directory.key" });
    defer a.free(envelope);
    return local.common_backup_files.verifyDirectoryKey(a, io, envelope, binding, keyring);
}
