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

//! The role tags are part of the persisted API workflow owner identity.
const std = @import("std");
const local = @import("antfly_local_sources");

pub const Role = enum {
    join,
    artifact_reprocess,
    document,
    research,
    retrieval,
    repair,
    restore,
    incoming_graph,

    pub fn namespaces(self: Role) []const ?[]const u8 {
        return switch (self) {
            .restore => &.{ null, "system/api-restore-jobs" },
            .research => &.{ null, "system/api-research-jobs" },
            .incoming_graph => &.{ null, "system/incoming-graph-routes" },
            else => &.{null},
        };
    }

    /// Stable across relocation. Each role gets its own envelope and data
    /// key even when two stores share the same provider and session root.
    pub fn owner(role: Role, session_owner: []const u8) [64]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/api-workflow/v1/");
        hash.update(@tagName(role));
        hash.update("/");
        hash.update(session_owner);
        return std.fmt.bytesToHex(hash.finalResult(), .lower);
    }
};

pub fn encrypt(a: std.mem.Allocator, io: std.Io, path: []const u8, session_owner: []const u8, role: Role, keyring: []const u8) ![]u8 {
    try local.common_secret_contract.validateName(session_owner);
    const absolute = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    defer a.free(absolute);
    const binding = role.owner(session_owner);
    return @import("session_directory.zig").enrollStopped(a, io, absolute, &binding, keyring, role.namespaces());
}

const sessions = @import("session_directory.zig");
const Mount = local.common_directory_key_mount.Mount;
const Managed = local.common_directory_key.Managed;

/// The session and its siblings share a provider, never a directory key.
/// Keep this context at a stable address until every borrowed backend closes.
pub const Standalone = struct {
    mount: ?*Mount = null,
    owners: [std.meta.tags(Role).len][64]u8 = undefined,

    pub fn init(a: std.mem.Allocator, io: std.Io, replica: []const u8, keyring: ?[]const u8) !Standalone {
        const path = keyring orelse return .{};
        const identity = try local.storage_db_root_identity.loadOrCreate(a, io, replica);
        const binding = sessions.owner(identity.incarnation);
        const mount = try Mount.init(a, .{ .keyring_path = path, .owner = &binding });
        errdefer mount.deinit();
        a.free(try mount.keyring.activeIdAlloc(a));
        var context = Standalone{ .mount = mount };
        for (std.meta.tags(Role)) |role| context.owners[@backingInt(role)] = role.owner(&binding);
        return context;
    }

    pub fn deinit(self: *Standalone) void {
        if (self.mount) |mount| mount.deinit();
        self.* = undefined;
    }

    pub fn key(self: *const Standalone, role: ?Role) ?Managed {
        const mount = self.mount orelse return null;
        var root = mount.root();
        if (role) |child| root.owner = &self.owners[@backingInt(child)];
        return root;
    }
};

/// Only the native stores live under the replica root. Document payloads
/// are migrated separately because the artifact root can be on another volume.
pub fn encryptStandalone(a: std.mem.Allocator, io: std.Io, replica: []const u8, keyring: []const u8, lite: bool) ![]u8 {
    const root = try std.Io.Dir.cwd().realPathFileAlloc(io, replica, a);
    defer a.free(root);
    var lease = try @import("../standalone/root_lease.zig").Lease.acquire(io, root);
    defer lease.deinit(io);
    const entries = [_]struct { name: []const u8, role: ?Role }{
        .{ .name = sessions.directory, .role = null },
        .{ .name = "api-restore-jobs", .role = .restore },
        .{ .name = "api-research-jobs", .role = .research },
        .{ .name = "api-repair-jobs", .role = .repair },
        .{ .name = "incoming-graph-routes", .role = .incoming_graph },
    };
    // Check the complete roster before publishing any new envelopes.
    // Compiled Lite stores sessions and repairs in the database file.
    var present: [entries.len]bool = @splat(false);
    for (entries, 0..) |entry, i| {
        const info = lease.dir.statFile(io, entry.name, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => {
                if (lite and (entry.role == null or entry.role == .repair)) continue;
                return err;
            },
            else => return err,
        };
        if (info.kind != .directory) return error.InvalidArguments;
        present[i] = true;
    }
    var context = try Standalone.init(a, io, root, keyring);
    defer context.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const out = arena.allocator();
    var stores = std.json.ObjectMap.empty;
    for (entries, present) |entry, found| {
        if (!found) continue;
        try lease.check(io);
        const path = try std.fs.path.join(out, &.{ root, entry.name });
        const key = context.key(entry.role).?;
        const namespaces: []const ?[]const u8 = if (entry.role) |role| role.namespaces() else &.{ null, sessions.trusted_namespace };
        const json = try sessions.enrollStopped(a, io, path, key.owner, keyring, namespaces);
        defer a.free(json);
        try stores.put(out, entry.name, try std.json.parseFromSliceLeaky(std.json.Value, out, json, .{ .allocate = .alloc_always }));
    }
    try lease.check(io);
    if (stores.count() == 0) return error.InvalidArguments;
    return std.json.Stringify.valueAlloc(a, .{ .version = 1, .session_owner = context.key(null).?.owner, .stores = std.json.Value{ .object = stores } }, .{});
}
