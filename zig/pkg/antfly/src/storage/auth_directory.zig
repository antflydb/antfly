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

//! The local user database and Casbin policy share one independent key.
//! Personal connector state may live beside this LSM and is never part of
//! an auth migration. Publish a new directory without replacing the source.
const std = @import("std");
const local = @import("antfly_local_sources");
const identity = local.storage_db_root_identity;
const files = local.common_backup_files;
const enrollment = @import("directory_enrollment.zig");
const lsm = local.storage_lsm_backend;
const Mount = local.common_directory_key_mount.Mount;
const contract = @import("../usermgr/portable_seed_contract.zig");
const namespaces = [_]?[]const u8{ null, contract.users_namespace, contract.casbin_namespace };
const prefix = "antfly/auth-store/v1/";

fn owner(state: identity.State) [prefix.len + 32]u8 {
    var bytes: [16]u8 = undefined;
    std.mem.writeInt(u128, &bytes, state.incarnation, .little);
    return prefix.* ++ std.fmt.bytesToHex(bytes, .lower);
}

pub const Protection = struct {
    mount: ?*Mount = null,

    pub fn deinit(self: *Protection) void {
        if (self.mount) |mount| mount.deinit();
        self.* = undefined;
    }

    pub fn key(self: Protection) ?local.common_directory_key.Managed {
        return if (self.mount) |mount| mount.root() else null;
    }

    pub fn init(a: std.mem.Allocator, io: std.Io, path: []const u8, fallback: ?[]const u8) !Protection {
        return open(a, io, path, keyringPath(fallback), true);
    }

    pub fn keyringPath(fallback: ?[]const u8) ?[]const u8 {
        const env = @import("antfly_platform").env;
        return env.getenvSlice("ANTFLY_AUTH_DIRECTORY_KEYRING") orelse
            env.getenvSlice("ANTFLY_STANDALONE_WORKFLOW_KEYRING") orelse
            fallback orelse env.getenvSlice("ANTFLY_RAFT_METADATA_KEYRING") orelse
            env.getenvSlice("ANTFLY_QUEPAXA_METADATA_KEYRING") orelse
            env.getenvSlice("ANTFLY_RAFT_PRIMARY_KEYRING") orelse
            env.getenvSlice("ANTFLY_QUEPAXA_PRIMARY_KEYRING");
    }

    fn open(a: std.mem.Allocator, io: std.Io, path: []const u8, keyring: ?[]const u8, create: bool) !Protection {
        var fresh = false;
        const state = identity.load(a, io, path) catch |err| switch (err) {
            error.FileNotFound => blk: {
                if (!create) return err;
                if (keyring == null) return .{};
                // A plaintext installation must be copied explicitly. Do not
                // assign a new identity to an existing or damaged database.
                if (std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true, .follow_symlinks = false })) |dir| {
                    defer dir.close(io);
                    var it = dir.iterate();
                    if (try it.next(io) != null) return error.LsmProtectionModeMismatch;
                } else |open_err| if (open_err != error.FileNotFound) return open_err;
                fresh = true;
                break :blk try identity.newState(io);
            },
            else => return err,
        };
        if (!fresh and !try enrollment.hasEnvelope(io, path)) return error.LsmProtectionModeMismatch;
        const binding = owner(state);
        const mounted = try Mount.init(a, .{ .owner = &binding, .keyring_path = keyring orelse return error.LsmProtectionModeMismatch });
        errdefer mounted.deinit();
        try mounted.keyring.validate();
        if (fresh) {
            // The LSM admits new envelopes only over an empty root. Keep its
            // writer lock until the matching owner is durable, before any
            // credential or policy is admitted to the store.
            var initial = try lsm.Backend.open(a, path, .{ .directory_key = mounted.root() });
            defer initial.close();
            const dir = try std.Io.Dir.cwd().openDir(io, path, .{ .follow_symlinks = false });
            defer dir.close(io);
            try identity.installStaged(dir, io, state);
            try @import("antfly_runtime_fs").fs_paths.syncDirPortable(io, path);
        }
        return .{ .mount = mounted };
    }
};

pub fn migrate(a: std.mem.Allocator, io: std.Io, source: []const u8, output: []const u8, keyring: []const u8) !void {
    const cwd = std.Io.Dir.cwd();
    const root = try cwd.realPathFileAlloc(io, source, a);
    defer a.free(root);
    const name = std.fs.path.basename(output);
    if (name.len == 0 or std.mem.eql(u8, name, ".") or std.mem.eql(u8, name, "..")) return error.InvalidArguments;
    const parent = try cwd.realPathFileAlloc(io, std.fs.path.dirname(output) orelse ".", a);
    defer a.free(parent);
    if (std.mem.eql(u8, parent, root) or (std.mem.startsWith(u8, parent, root) and parent[root.len] == std.fs.path.sep)) return error.InvalidArguments;
    const target = try std.fs.path.join(a, &.{ parent, name });
    defer a.free(target);
    if (cwd.statFile(io, target, .{ .follow_symlinks = false })) |_| return error.PathAlreadyExists else |err| if (err != error.FileNotFound) return err;
    const provider = try files.keyringStat(io, keyring);
    const state = try identity.newState(io);
    const binding = owner(state);
    const mount = try Mount.init(a, .{ .owner = &binding, .keyring_path = keyring });
    defer mount.deinit();
    try mount.keyring.validate();
    var original = try lsm.Backend.open(a, root, .{ .backend = .{ .create_if_missing = false } });
    defer original.close();
    var transition = try local.storage_db_generation_lifecycle.beginProcessExclusiveWithIo(target, io);
    defer transition.deinit();
    var stage = try transition.beginStaging();
    defer stage.deinit();
    {
        var pin = try original.pinNativeCheckpoint();
        defer pin.deinit();
        const dir = try cwd.openDir(io, stage.path(), .{ .iterate = true, .follow_symlinks = false });
        defer dir.close(io);
        try local.storage_db_native_backup.enrollPinnedPrimary(a, io, &pin, dir, mount.root(), .none);
        try identity.installStaged(dir, io, state);
        var restored = try lsm.Backend.open(a, stage.path(), .{ .directory_key = mount.root() });
        defer restored.close();
        var audit = Audit.init(a);
        defer audit.identities.deinit();
        for (namespaces) |namespace| try enrollment.verifyRecordsObserved(a, &original, &restored, namespace, &audit);
        try audit.finish();
    }
    // A projected secret can be replaced while the checkpoint is copied.
    try files.verifySourcePath(io, keyring, provider);
    if (try stage.publishNew() != .durable) return error.DurabilityOutcomeUnknown;
    try transition.reconcilePublished();
}

pub fn verify(a: std.mem.Allocator, io: std.Io, path: []const u8, keyring: []const u8) ![]u8 {
    const absolute = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    defer a.free(absolute);
    const provider = try files.keyringStat(io, keyring);
    const envelope = try std.fs.path.join(a, &.{ absolute, "directory.key" });
    defer a.free(envelope);
    const initial = try std.Io.Dir.cwd().statFile(io, envelope, .{ .follow_symlinks = false });
    if (initial.kind != .file) return error.InvalidDirectoryKeyEnvelope;
    var protection = try Protection.open(a, io, absolute, keyring, false);
    defer protection.deinit();
    const key = protection.key().?;
    var backend = try lsm.Backend.open(a, absolute, .{
        .backend = .{ .create_if_missing = false, .read_only = true },
        .directory_key = key,
    });
    defer backend.close();
    var audit = Audit.init(a);
    defer audit.identities.deinit();
    try audit.scan(a, &backend, contract.users_namespace);
    try audit.scan(a, &backend, contract.casbin_namespace);
    try audit.finish();
    const json = try local.common_backup_files.verifyDirectoryKey(a, io, envelope, key.owner, keyring);
    defer a.free(json);
    const report = try std.json.parseFromSlice(std.json.Value, a, json, .{});
    defer report.deinit();
    const inventory = @import("directory_inventory.zig");
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var copies: std.ArrayList(inventory.RetainedCopy) = .empty;
    try inventory.appendInventory(arena.allocator(), io, &copies, absolute, keyring, "auth", key.owner, report.value);
    try files.verifySourcePath(io, keyring, provider);
    try files.verifySourcePath(io, envelope, initial);
    const current = try identity.load(a, io, absolute);
    if (!std.mem.eql(u8, &owner(current), key.owner)) return error.LsmDirectoryKeyChanged;
    return std.json.Stringify.valueAlloc(a, .{
        .version = 1,
        .owner = key.owner,
        .directory = report.value,
        .user_records = audit.users,
        .policy_records = audit.policies,
        .retention_inventory = .{ .version = 1, .copies = copies.items },
    }, .{ .emit_null_optional_fields = false });
}

const Audit = struct {
    identities: contract.Identities,
    users: u64 = 0,
    policies: u64 = 0,

    fn init(a: std.mem.Allocator) Audit {
        return .{ .identities = contract.Identities.init(a) };
    }

    pub fn observe(self: *Audit, namespace: ?[]const u8, key: []const u8, value: []const u8) !void {
        const name = namespace orelse return; // Default namespace is copied byte-for-byte.
        try self.identities.observe(name, key, value);
        if (std.mem.eql(u8, name, contract.users_namespace)) {
            self.users += 1;
        } else {
            self.policies += 1;
        }
    }

    fn finish(self: *const Audit) !void {
        // A new, empty database can still be bootstrapped. A populated one
        // must have consistent accounts, credential ownership and policies.
        if (self.users != 0 or self.policies != 0) try self.identities.finish();
    }

    fn scan(self: *Audit, a: std.mem.Allocator, backend: *lsm.Backend, name: []const u8) !void {
        var store = try backend.runtimeStore(a, .{ .name = name });
        defer store.deinit();
        var txn = try store.beginRead();
        defer txn.abort();
        var cursor = try txn.openCursor();
        defer cursor.close();
        var current = try cursor.first();
        while (current) |entry| : (current = try cursor.next()) {
            try self.observe(name, entry.key, entry.value);
        }
    }
};

test "auth directory protection survives seed installation and rejects unprotected reopen" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const db = try std.fs.path.join(a, &.{ root, "auth" });
    defer a.free(db);
    const path = try std.fs.path.join(a, &.{ root, "keys" });
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const body =
        \\{"format_version":1,"generation":"seed","entries":[
        \\{"namespace":"usermgr_casbin","key_base64":"cDo6dGVzdA==","value_base64":"eA=="},
        \\{"namespace":"usermgr_users","key_base64":"dXNlcnBhc3M6dGVzdA==","value_base64":"eA=="}]}
    ;
    const topology = @import("hot_standby/seed_topology.zig");
    const sealed = try std.fs.path.join(a, &.{ root, "seed.afe" });
    defer a.free(sealed);
    // Span multiple authenticated frames, including a partial final one.
    const padded = try a.alloc(u8, body.len + 600_000);
    defer a.free(padded);
    @memset(padded, ' ');
    @memcpy(padded[padded.len - body.len ..], body);
    try topology.writeAuthFile(a, io, sealed, path, "seed", padded);
    try std.testing.expectError(error.PathAlreadyExists, topology.writeAuthFile(a, io, sealed, null, "seed", body));
    const wire_size = (try tmp.dir.statFile(io, "seed.afe", .{ .follow_symlinks = false })).size;
    try std.testing.expectError(error.InvalidAuthSeedArtifact, topology.readAuthFile(a, io, sealed, 0));
    try std.testing.expectError(error.AuthSeedArtifactMismatch, topology.readAuthFile(a, io, sealed, wire_size - 1));
    try std.testing.expectError(error.AuthSeedArtifactMismatch, topology.readAuthFile(a, io, sealed, wire_size + 1));
    const wire = try topology.readAuthFile(a, io, sealed, wire_size);
    defer a.free(wire);
    try std.testing.expect(std.mem.indexOf(u8, wire, "usermgr_users") == null);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(wire, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    const artifact = topology.AuthArtifact{ .path = topology.authPath(path), .size_bytes = wire.len, .sha256 = &hex };
    try std.testing.expectError(error.AuthSeedArtifactMismatch, topology.parseAuthWithKeyring(a, "seed", artifact, wire, null));
    const audit = try local.common_backup_files.verifyAuthSeed(contract.validateStream, a, io, sealed, "seed", path, wire.len);
    defer a.free(audit);
    const evidence = try std.json.parseFromSlice(std.json.Value, a, audit, .{});
    defer evidence.deinit();
    try std.testing.expect(evidence.value.object.get("credentials_validated").?.bool);
    try std.testing.expectEqualStrings(&hex, evidence.value.object.get("sha256").?.string);
    try std.testing.expectEqualStrings("a", evidence.value.object.get("wrapping_key_id").?.string);
    try std.testing.expectEqualStrings("antfly/standby/auth-seed/v1", evidence.value.object.get("key_dependency").?.object.get("scope").?.string);
    const working = try a.dupe(u8, wire);
    defer a.free(working);
    {
        const seed = try topology.parseAuthWithKeyring(a, "seed", artifact, working, path);
        defer seed.deinit();
        try std.testing.expect(seed.validated.decrypted.?.ptr == working.ptr);
        const descriptor = seed.receipt.?.envelope.descriptor();
        try std.testing.expectEqualStrings("a", descriptor.key_reference);
        try std.testing.expectEqualStrings("antfly/standby/auth-seed/v1", descriptor.scope);
        try std.testing.expectEqual(.backup_stream, descriptor.role);
        try seed.receipt.?.require("seed", &hex);
        try std.testing.expectError(error.InvalidSeedGeneration, seed.receipt.?.require("other", &hex));
        try std.testing.expectEqualSlices(u8, padded, working[0..padded.len]);
        if (Protection.keyringPath(null) == null)
            try std.testing.expectError(error.MissingAuthDirectoryKeyring, seed.install(a, lsm.BackendHandle, db));
        try seed.installWithKeyring(a, lsm.BackendHandle, db, path);
        try std.testing.expectError(error.AuthSeedTargetNotEmpty, seed.installWithKeyring(a, lsm.BackendHandle, db, path));
    }
    try std.testing.expect(std.mem.allEqual(u8, working[0..padded.len], 0));
    if (topology.parseAuthWithKeyring(a, "different", artifact, wire, path)) |unexpected| {
        unexpected.deinit();
        return error.ExpectedGenerationBinding;
    } else |_| {}
    // Keep the outer hash consistent and verify the stream still rejects a
    // modified terminal frame before any credentials reach the installer.
    wire[wire.len - 1] ^= 1;
    std.crypto.hash.sha2.Sha256.hash(wire, &digest, .{});
    const modified = std.fmt.bytesToHex(digest, .lower);
    var damaged = artifact;
    damaged.sha256 = &modified;
    try std.testing.expectError(error.InvalidEncryptedBackup, topology.parseAuthWithKeyring(a, "seed", damaged, wire, path));
    try std.testing.expect(std.mem.allEqual(u8, wire[0..padded.len], 0));
    const report = try verify(a, io, db, path);
    defer a.free(report);
    const decoded = try std.json.parseFromSlice(std.json.Value, a, report, .{});
    defer decoded.deinit();
    try std.testing.expectEqual(1, decoded.value.object.get("user_records").?.integer);
    try std.testing.expectEqual(1, decoded.value.object.get("policy_records").?.integer);
    try std.testing.expectError(error.LsmProtectionModeMismatch, Protection.open(a, io, db, null, true));
    var protection = try Protection.init(a, io, db, path);
    defer protection.deinit();
    var backend = try lsm.BackendHandle.open(a, db, .{ .directory_key = protection.key() });
    defer backend.close();
    var store = try backend.backend.runtimeNamespaceStore(a);
    defer store.deinit();
    var read = try store.beginRead();
    defer read.abort();
    try std.testing.expectEqualStrings("x", try read.get(.{ .name = contract.users_namespace }, "userpass:test"));
    try std.testing.expectEqualStrings("x", try read.get(.{ .name = contract.casbin_namespace }, "p::test"));
}

test "auth directory protection withholds retirement evidence for length and terminal mismatches" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try std.fs.path.join(a, &.{ root, "keys" });
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    var keys = local.common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = path };
    const member = files.authSeedMember("seed");
    const body =
        \\{"entries":[{"namespace":"usermgr_users","key_base64":"dXNlcnBhc3M6dGVzdA==","value_base64":"eA=="}],"generation":"seed","format_version":1}
    ;
    const sealed = try std.fs.path.join(a, &.{ root, "seed.afe" });
    defer a.free(sealed);
    for ([_]usize{ body.len - 1, body.len + 1, body.len }) |declared| {
        var size: [8]u8 = undefined;
        std.mem.writeInt(u64, &size, declared, .little);
        var wire = std.Io.Writer.Allocating.init(a);
        defer wire.deinit();
        var sealer = try local.storage_encrypted_backup.Sealer.initScoped(a, io, keys.provider(), .{
            .scope = files.auth_seed_scope,
            .key = &member,
            .revision = 1,
        }, &size, &wire.writer);
        defer sealer.deinit(a);
        try sealer.interface.writeAll(body);
        try sealer.finish();
        const bytes = wire.written();
        if (declared == body.len) {
            try tmp.dir.writeFile(io, .{ .sub_path = "seed.afe", .data = bytes });
            const ok = try files.verifyAuthSeed(contract.validateStream, a, io, sealed, "seed", path, bytes.len);
            a.free(ok);
            bytes[bytes.len - 1] ^= 1;
        }
        try tmp.dir.writeFile(io, .{ .sub_path = "seed.afe", .data = bytes });
        if (files.verifyAuthSeed(contract.validateStream, a, io, sealed, "seed", path, bytes.len)) |report| {
            a.free(report);
            return error.UnexpectedRetirementReceipt;
        } else |err| {
            try std.testing.expect(err == error.InvalidEncryptedBackup or err == error.ReadFailed);
        }
    }
}

test "auth directory protection rejects inconsistent account instances before publication and after reopen" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const source = try std.fs.path.join(a, &.{ root, "plain" });
    defer a.free(source);
    const db = try std.fs.path.join(a, &.{ root, "encrypted" });
    defer a.free(db);
    const path = try std.fs.path.join(a, &.{ root, "keys" });
    defer a.free(path);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    for ([_]bool{ false, true }) |protected| {
        {
            var protection = if (protected) try Protection.init(a, io, db, path) else Protection{};
            defer protection.deinit();
            var backend = try lsm.BackendHandle.open(a, if (protected) db else source, .{ .directory_key = protection.key() });
            defer backend.close();
            var store = try backend.backend.runtimeNamespaceStore(a);
            defer store.deinit();
            var txn = try store.beginWrite();
            errdefer txn.abort();
            const ns: local.storage_backend_types.Namespace = .{ .name = contract.users_namespace };
            const id: [16]u8 = @splat(1);
            try txn.put(ns, "userpass:a", "legacy");
            try txn.put(ns, "userpass:b", "legacy");
            try txn.put(ns, "userinstance:a", &id);
            try txn.put(ns, "userinstance:b", &id);
            try txn.commit();
        }
        if (protected) {
            try std.testing.expectError(error.InvalidPortableAuthSeed, verify(a, io, db, path));
        } else {
            try std.testing.expectError(error.InvalidPortableAuthSeed, migrate(a, io, source, db, path));
            try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "encrypted", .{}));
        }
    }
}

test "auth directory protection requires a credential to belong to the recovered account instance" {
    const a = std.testing.allocator;
    const ns = contract.users_namespace;
    const id: [16]u8 = @splat(1);
    const replacement: [16]u8 = @splat(2);
    const api_key: contract.PersistedApiKey = .{
        .owner_instance = id,
        .key_id = "reader-key",
        .secret_hash = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        .secret_salt = "AAAAAAAAAAAAAAAAAAAAAA==",
        .username = "reader",
        .name = "reader-credential",
        .permissions = &.{},
        .row_filter = &.{},
        .created_at_ns = 1,
    };
    const encoded = try std.json.Stringify.valueAlloc(a, api_key, .{});
    defer a.free(encoded);
    for ([_]bool{ false, true }) |recreated| {
        var audit = Audit.init(a);
        defer audit.identities.deinit();
        try audit.observe(ns, "apikey:reader-key", encoded);
        try audit.observe(ns, "userinstance:reader", if (recreated) &replacement else &id);
        try audit.observe(ns, "userpass:reader", "stored");
        if (recreated) {
            try std.testing.expectError(error.InvalidPortableAuthSeed, audit.finish());
        } else {
            try audit.finish();
        }
    }
}
