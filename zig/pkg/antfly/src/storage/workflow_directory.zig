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

const entries = [_]struct { name: []const u8, role: ?Role }{
    .{ .name = sessions.directory, .role = null },
    .{ .name = "api-restore-jobs", .role = .restore },
    .{ .name = "api-research-jobs", .role = .research },
    .{ .name = "api-repair-jobs", .role = .repair },
    .{ .name = "incoming-graph-routes", .role = .incoming_graph },
};

/// The session and its siblings share a provider, never a directory key.
/// Keep this context at a stable address until every borrowed backend closes.
pub const Standalone = struct {
    mount: ?*Mount = null,
    owners: [std.meta.tags(Role).len][64]u8 = undefined,

    pub fn init(a: std.mem.Allocator, io: std.Io, replica: []const u8, keyring: ?[]const u8) !Standalone {
        const path = keyring orelse return .{};
        const identity = local.storage_db_root_identity.load(a, io, replica) catch |err| switch (err) {
            error.FileNotFound => blk: {
                // A replacement identity would orphan previously enrolled children.
                for (entries) |entry| {
                    const child = try std.fs.path.join(a, &.{ replica, entry.name, "directory.key" });
                    defer a.free(child);
                    _ = std.Io.Dir.cwd().statFile(io, child, .{ .follow_symlinks = false }) catch |stat_err| switch (stat_err) {
                        error.FileNotFound => continue,
                        else => return stat_err,
                    };
                    return error.InvalidNativeCheckpoint;
                }
                var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = path };
                a.free(try ring.activeIdAlloc(a));
                break :blk try local.storage_db_root_identity.loadOrCreate(a, io, replica);
            },
            else => return err,
        };
        return mountIdentity(a, identity.incarnation, path);
    }

    fn mountIdentity(a: std.mem.Allocator, incarnation: u128, path: []const u8) !Standalone {
        const binding = sessions.owner(incarnation);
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

const files = local.common_backup_files;
const Backend = local.storage_lsm_backend.Backend;

fn inspect(a: std.mem.Allocator, io: std.Io, path: []const u8, key: Managed, ring: []const u8) ![]u8 {
    if (!try @import("directory_enrollment.zig").hasEnvelope(io, path)) return error.InvalidNativeCheckpoint;
    const envelope = try std.fs.path.join(a, &.{ path, "directory.key" });
    defer a.free(envelope);
    const report = try files.verifyDirectoryKey(a, io, envelope, key.owner, ring);
    errdefer a.free(report);
    var db = try Backend.open(a, path, .{
        .backend = .{ .read_only = true, .create_if_missing = false },
        .directory_key = key,
    });
    defer db.close();
    return report;
}

fn field(report: std.json.Value, name: []const u8) ![]const u8 {
    const value = report.object.get(name) orelse return error.InvalidDirectoryKeyEnvelope;
    return value.string;
}

/// A per-store walk cannot account for a staged sibling. Reconciliation
/// belongs to enrollment, never to a rotation or its read-only preflight.
fn checkWorkflowGenerations(io: std.Io, root: std.Io.Dir, present: [entries.len]bool) !void {
    var dir = try root.openDir(io, ".", .{ .iterate = true });
    defer dir.close(io);
    var iterator = dir.iterate();
    while (try iterator.next(io)) |item| {
        for (entries) |entry| {
            if (std.mem.startsWith(u8, item.name, entry.name) and
                std.mem.startsWith(u8, item.name[entry.name.len..], ".restore-stage-"))
                return error.GenerationDurabilityUncertain;
        }
    }
    for (entries, present) |entry, found| {
        if (!found) continue;
        const child = try dir.openDir(io, entry.name, .{ .follow_symlinks = false });
        defer child.close(io);
        const marker = local.storage_db_generation_lifecycle.publication_marker_name;
        for ([_][]const u8{ marker, marker ++ ".tmp" }) |name| {
            _ = child.statFile(io, name, .{ .follow_symlinks = false }) catch |err| switch (err) {
                error.FileNotFound => continue,
                else => return err,
            };
            return error.GenerationDurabilityUncertain;
        }
    }
}

/// Only the native stores live under the replica root. Document payloads
/// are migrated separately because the artifact root can be on another volume.
pub fn manageStandalone(a: std.mem.Allocator, io: std.Io, replica: []const u8, keyring: []const u8, replacement: ?[]const u8, lite: bool, dry_run: bool) ![]u8 {
    const root = try std.Io.Dir.cwd().realPathFileAlloc(io, replica, a);
    defer a.free(root);
    var lease = try @import("../standalone/root_lease.zig").Lease.acquire(io, root);
    defer lease.deinit(io);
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
    if (dry_run and replacement == null) return error.InvalidArguments;
    const initial = try files.keyringStat(io, keyring);
    const target = if (replacement) |next| try files.keyringStat(io, next) else initial;
    var context = if (replacement != null)
        try Standalone.mountIdentity(a, (try local.storage_db_root_identity.load(a, io, root)).incarnation, keyring)
    else
        try Standalone.init(a, io, root, keyring);
    defer context.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const out = arena.allocator();
    var stores = std.json.ObjectMap.empty;
    // The sealed Lite file and document volume have separate inventories.
    var copies: std.ArrayList(RetainedCopy) = .empty;
    var next_ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = replacement orelse keyring };
    const recipient = try next_ring.activeIdAlloc(out);
    // The published envelope and authenticated WAL marker are the durable
    // progress record. Never use plaintext enrollment to recover a rotation.
    if (replacement) |next| {
        try checkWorkflowGenerations(io, lease.dir, present);
        for (entries, present) |entry, found| {
            var resumed = false;
            if (!found) continue;
            try lease.check(io);
            const path = try std.fs.path.join(out, &.{ root, entry.name });
            const key = context.key(entry.role).?;
            var destination = key;
            destination.provider = next_ring.provider();
            const json = inspect(a, io, path, key, keyring) catch |err| switch (err) {
                error.CorruptInput, error.Unavailable => blk: {
                    resumed = true;
                    break :blk try inspect(a, io, path, destination, next);
                },
                else => return err,
            };
            defer a.free(json);
            const report = try std.json.parseFromSliceLeaky(std.json.Value, out, json, .{ .allocate = .alloc_always });
            if (resumed and !std.mem.eql(u8, try field(report, "wrapping_key_id"), recipient)) return error.LsmDirectoryKeyChanged;
            try appendInventory(out, io, &copies, path, if (resumed) next else keyring, entry.name, key.owner, report);
            try stores.put(out, entry.name, report);
        }
        try files.verifySourcePath(io, keyring, initial);
        try files.verifySourcePath(io, next, target);
        try lease.check(io);
        if (dry_run) return std.json.Stringify.valueAlloc(a, .{ .version = 1, .dry_run = true, .target_key_id = recipient, .session_owner = context.key(null).?.owner, .stores = std.json.Value{ .object = stores } }, .{});
        copies.clearRetainingCapacity();
    }
    for (entries, present) |entry, found| {
        if (!found) continue;
        try lease.check(io);
        try files.verifySourcePath(io, keyring, initial);
        const path = try std.fs.path.join(out, &.{ root, entry.name });
        const key = context.key(entry.role).?;
        const namespaces: []const ?[]const u8 = if (entry.role) |role| role.namespaces() else &.{ null, sessions.trusted_namespace };
        const json = if (replacement) |next| blk: {
            try files.verifySourcePath(io, next, target);
            try Backend.rewrapClosedDirectoryKeyTo(a, path, key, next_ring.provider(), recipient);
            var destination = key;
            destination.provider = next_ring.provider();
            break :blk try inspect(a, io, path, destination, next);
        } else try sessions.enrollStopped(a, io, path, key.owner, keyring, namespaces);
        defer a.free(json);
        const report = try std.json.parseFromSliceLeaky(std.json.Value, out, json, .{ .allocate = .alloc_always });
        if (replacement != null) {
            const prior = stores.get(entry.name).?;
            if (!std.mem.eql(u8, try field(prior, "store_id"), try field(report, "store_id")) or
                !std.mem.eql(u8, try field(report, "wrapping_key_id"), recipient)) return error.LsmDirectoryKeyChanged;
        }
        try appendInventory(out, io, &copies, path, replacement orelse keyring, entry.name, key.owner, report);
        try stores.put(out, entry.name, report);
    }
    try files.verifySourcePath(io, keyring, initial);
    if (replacement) |next| try files.verifySourcePath(io, next, target);
    try lease.check(io);
    try checkWorkflowGenerations(io, lease.dir, present);
    const current = try local.storage_db_root_identity.load(a, io, root);
    if (!std.mem.eql(u8, &sessions.owner(current.incarnation), context.key(null).?.owner)) return error.LsmDirectoryKeyChanged;
    if (stores.count() == 0) return error.InvalidArguments;
    const session_owner = context.key(null).?.owner;
    return std.json.Stringify.valueAlloc(a, .{
        .version = 1,
        .session_owner = session_owner,
        .stores = std.json.Value{ .object = stores },
        .retention_inventory = .{
            .version = 1,
            .standalone_workflows = .{.{ .root = root, .session_owner = session_owner, .lite = lite }},
            .copies = copies.items,
        },
    }, .{ .emit_null_optional_fields = false });
}

const RetainedCopy = struct {
    ref: []const u8,
    format: []const u8 = "directory_key",
    path: []const u8,
    owner: []const u8,
    sha256: []const u8,
    envelope: ?[]const u8 = null,
    envelope_sha256: ?[]const u8 = null,
    kind: ?[]const u8 = null,
    manifest_id: ?u64 = null,
    sequence: ?u64 = null,
};

fn appendInventory(out: std.mem.Allocator, io: std.Io, copies: *std.ArrayList(RetainedCopy), store: []const u8, keyring: []const u8, name: []const u8, owner: []const u8, receipt: std.json.Value) !void {
    const envelope = RetainedCopy{
        .ref = name,
        .path = try std.fs.path.join(out, &.{ store, "directory.key" }),
        .owner = owner,
        .sha256 = try field(receipt, "sha256"),
    };
    try copies.append(out, envelope);
    const controls = [_]struct { name: []const u8, kind: files.DirectoryManifestArtifact.Kind, required: bool = false }{
        .{ .name = "wal.protection", .kind = .wal_protection, .required = true },
        .{ .name = "wal/index", .kind = .wal_current, .required = true },
        .{ .name = "wal/checkpoint.index", .kind = .wal_checkpoint },
        .{ .name = "wal/replay.index", .kind = .wal_replay },
    };
    for (controls) |control| {
        const path = try std.fs.path.join(out, &.{ store, control.name });
        const info = std.Io.Dir.cwd().statFile(io, path, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => if (!control.required) continue else return err,
            else => return err,
        };
        if (info.kind != .file) return error.InvalidNativeCheckpoint;
        const json = try files.verifyDirectoryManifestArtifact(out, io, .{
            .path = path,
            .envelope = envelope.path,
            .owner = envelope.owner,
            .keyring = keyring,
            .kind = control.kind,
            .manifest_id = 0,
            .sequence = 0,
        }, 1024);
        const report = try std.json.parseFromSliceLeaky(std.json.Value, out, json, .{});
        if (!std.mem.eql(u8, try field(report, "envelope_sha256"), envelope.sha256)) return error.LsmDirectoryKeyChanged;
        try copies.append(out, .{
            .ref = try std.fmt.allocPrint(out, "{s}/{s}", .{ envelope.ref, control.name }),
            .format = "directory_manifest_artifact",
            .path = path,
            .owner = envelope.owner,
            .sha256 = try field(report, "sha256"),
            .envelope = envelope.path,
            .envelope_sha256 = envelope.sha256,
            .kind = @tagName(control.kind),
            .manifest_id = 0,
            .sequence = 0,
        });
    }
}
