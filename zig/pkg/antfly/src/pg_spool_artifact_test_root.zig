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
pub const antfly_sources = @import("source_owner_physical.zig");
const spool = @import("metadata/pg_spool.zig");
const adapter = @import("metadata/pg_spool_artifacts.zig");
const slot = @import("metadata/pg_slot.zig");
const artifacts = @import("serverless/artifacts/store.zig");
const FsStore = @import("serverless/artifacts/fs_store.zig").FsStore;
test "pg spool artifact shared mount requires provisioned incarnation and shares its retirement fence" {
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const path = try temp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(path);
    var primary = try FsStore.init(a, path);
    defer primary.deinit();
    try std.testing.expectError(error.PgSpoolStorageUnsupported, primary.sharedSpoolArtifactStore(@splat(1), .{}));
    const local = try primary.spoolArtifactStore(.{});
    const namespace = local.namespace_identity.?;
    try std.testing.expect(!local.shared_across_owners);
    var wrong_namespace = namespace;
    wrong_namespace[0] ^= 1;
    try std.testing.expectError(error.PgSpoolStorageUnsupported, primary.sharedSpoolArtifactStore(wrong_namespace, .{}));
    var successor = try FsStore.initExisting(a, path);
    defer successor.deinit();
    var producer = try primary.sharedSpoolArtifactStore(namespace, .{});
    var collector = try successor.sharedSpoolArtifactStore(namespace, .{});
    try (adapter.Registry{ .store = producer, .io = std.testing.io }).requireAvailable(true, @import("antfly_local_sources").api_operation.RequestContext{});
    try (adapter.Registry{ .store = collector, .io = std.testing.io }).requireAvailable(true, @import("antfly_local_sources").api_operation.RequestContext{});
    const Stat = struct {
        fn canceled(_: ?*anyopaque, _: std.Io.Dir, _: []const u8, _: std.Io.Dir.StatFileOptions) std.Io.Dir.StatFileError!std.Io.File.Stat {
            return error.Canceled;
        }

        fn denied(_: ?*anyopaque, _: std.Io.Dir, _: []const u8, _: std.Io.Dir.StatFileOptions) std.Io.Dir.StatFileError!std.Io.File.Stat {
            return error.AccessDenied;
        }
    };
    var vtable = std.testing.io.vtable.*;
    const io: std.Io = .{ .userdata = std.testing.io.userdata, .vtable = &vtable };
    vtable.dirStatFile = Stat.canceled;
    try std.testing.expectError(error.Canceled, producer.requireSpoolMounted(io, namespace));
    vtable.dirStatFile = Stat.denied;
    try std.testing.expectError(error.PgSpoolStorageUnsupported, producer.requireSpoolMounted(io, namespace));
    try producer.requireSpoolMounted(std.testing.io, namespace);
    var scope: artifacts.UploadScope = .{ .domain = @splat(3), .attempt = @splat(5) };
    std.mem.writeInt(u64, scope.attempt[0..8], 1, .big);
    var payload = try producer.putScoped(scope, "already visible", .{});
    defer payload.deinit(a);
    var read = try collector.stat(payload.artifact_id);
    defer read.deinit(a);
    try std.testing.expectEqual(payload.byte_len, read.byte_len);
    try collector.retireScopedUploads(scope.domain, 1, .{});
    try std.testing.expectError(error.ArtifactUploadAttemptRetired, producer.putScoped(scope, "delayed publication", .{}));
    try std.Io.Dir.cwd().deleteTree(std.testing.io, primary.inventory_root);
    try std.testing.expectError(error.PgSpoolStorageUnsupported, successor.sharedSpoolArtifactStore(namespace, .{}));
}

test "pg spool artifact encrypted live mount rejects detached roots and replaced inventory and resumes the same fences" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/spool", .{temp.sub_path});
    defer a.free(path);
    try temp.dir.writeFile(io, .{ .sub_path = "keyring", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const keyring = try temp.dir.realPathFileAlloc(io, "keyring", a);
    defer a.free(keyring);
    const namespace = try FsStore.provisionReplicationSpool(a, path, keyring);
    var fs = try FsStore.openReplicationSpool(a, path, keyring);
    defer fs.deinit();
    const floors = "spool/.upload-fences-v1/floors";
    // Cold activation and audit must not recreate a protected fence history.
    try temp.dir.rename(floors, temp.dir, "saved", io);
    try std.testing.expectError(error.PgSpoolStorageUnsupported, fs.sharedSpoolArtifactStore(namespace, .none));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, fs.verifySpoolIdentity(io, namespace));
    try std.testing.expectError(error.ArtifactUploadFenceCorrupt, fs.existingSpoolIdentity(io));
    try std.testing.expectError(error.FileNotFound, temp.dir.access(io, floors, .{}));
    try temp.dir.rename("saved", temp.dir, floors, io);

    var store = try fs.sharedSpoolArtifactStore(namespace, .none);
    const registry = adapter.Registry{ .store = store, .io = io };
    const request = @import("antfly_local_sources").api_operation.RequestContext{};
    var mismatched = registry;
    mismatched.store.namespace_identity.?[0] ^= 1;
    try std.testing.expectError(error.PgSpoolStorageUnsupported, mismatched.requireAvailable(true, request));
    // The live guard must not need the key provider after opening.
    try temp.dir.deleteFile(io, "keyring");
    const old = try artifacts.UploadScope.forPublication(@splat(42), 1, io);
    const fresh = try artifacts.UploadScope.forPublication(old.domain, 2, io);
    var payload = try store.putScoped(old, "committed", .none);
    defer payload.deinit(a);
    try store.retireScopedUploads(old.domain, 1, .none);
    try temp.dir.rename("spool", temp.dir, "detached", io);
    try std.testing.expectError(error.PgSpoolStorageUnsupported, registry.requireAvailable(true, request));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.putScoped(fresh, "detached", .none));
    try std.testing.expectError(error.FileNotFound, temp.dir.access(io, "spool", .{}));
    try temp.dir.createDir(io, "spool", .default_dir);
    try std.testing.expectError(error.PgSpoolStorageUnsupported, registry.requireAvailable(true, request));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.putScoped(fresh, "replacement", .none));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.retireScopedUploads(old.domain, 2, .none));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.scopedUploadsReclaimed(old, .none));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.getAlloc(payload.artifact_id));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.delete(payload.artifact_id));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.retentionWitness(old, .none));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.retainedClosure(payload.artifact_id, .none));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.sealClosures(.none));
    // deleteDir succeeds only if no operation provisioned files on the replacement.
    try temp.dir.deleteDir(io, "spool");
    // Even the original marker, keys and fencing directories cannot authorize
    // a different payload root on a live handle.
    try temp.dir.createDir(io, "spool", .default_dir);
    inline for (.{ "artifact.key", "artifact.key.lock", ".upload-inventory", ".upload-fences-v1" }) |entry| {
        try temp.dir.rename("detached/" ++ entry, temp.dir, "spool/" ++ entry, io);
    }
    try std.testing.expectError(error.PgSpoolStorageUnsupported, registry.requireAvailable(true, request));
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.putScoped(fresh, "other root", .none));
    inline for (.{ "artifact.key", "artifact.key.lock", ".upload-inventory", ".upload-fences-v1" }) |entry| {
        try temp.dir.rename("spool/" ++ entry, temp.dir, "detached/" ++ entry, io);
    }
    try temp.dir.deleteDir(io, "spool");
    try temp.dir.rename("detached", temp.dir, "spool", io);
    try registry.requireAvailable(true, request);
    const bytes = try store.getAlloc(payload.artifact_id);
    defer a.free(bytes);
    try std.testing.expectEqualStrings("committed", bytes);

    const marker = "spool/.upload-inventory/.spool-identity-v1";
    const encoded = try temp.dir.readFileAlloc(io, marker, a, .limited(69));
    defer a.free(encoded);
    try temp.dir.writeFile(io, .{ .sub_path = marker, .data = "corrupt" });
    try std.testing.expectError(error.PgSpoolStorageUnsupported, registry.requireAvailable(true, request));
    try temp.dir.writeFile(io, .{ .sub_path = marker, .data = encoded });
    for ([_][]const u8{ "spool/.upload-inventory", "spool/.upload-fences-v1/locks", floors }) |member| {
        try temp.dir.rename(member, temp.dir, "saved", io);
        try temp.dir.createDir(io, member, .default_dir);
        // Even a copy of the exact namespace cannot replace the live inventory.
        const inventory = std.mem.eql(u8, member, "spool/.upload-inventory");
        if (inventory) try temp.dir.writeFile(io, .{ .sub_path = marker, .data = encoded });
        try std.testing.expectError(error.PgSpoolStorageUnsupported, registry.requireAvailable(true, request));
        try std.testing.expectError(error.PgSpoolStorageUnsupported, store.putScoped(old, "delayed", .none));
        if (inventory) try temp.dir.deleteFile(io, marker);
        try temp.dir.deleteDir(io, member);
        try temp.dir.rename("saved", temp.dir, member, io);
        try registry.requireAvailable(true, request);
        try std.testing.expectError(error.ArtifactUploadAttemptRetired, store.putScoped(old, "delayed", .none));
    }

    // Detach after staging but before the retirement rename. Cleanup must
    // target the original handle, and the failed retirement must not advance.
    const Detach = struct {
        dir: std.Io.Dir,
        pending: []const u8,
        detached: bool = false,

        fn check(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            if (self.detached) return;
            self.dir.access(std.testing.io, self.pending, .{}) catch |err| switch (err) {
                error.FileNotFound => return,
                else => return err,
            };
            try self.dir.rename("spool", self.dir, "detached", std.testing.io);
            try self.dir.createDir(std.testing.io, "spool", .default_dir);
            self.detached = true;
        }
    };
    const pending = try std.fmt.allocPrint(a, "{s}/{s}.pending-v2", .{ floors, std.fmt.bytesToHex(&old.domain, .lower) });
    defer a.free(pending);
    var detach = Detach{ .dir = temp.dir, .pending = pending };
    try std.testing.expectError(error.PgSpoolStorageUnsupported, store.retireScopedUploads(old.domain, 2, .{ .ptr = &detach, .check_fn = Detach.check }));
    try std.testing.expect(detach.detached);
    try temp.dir.deleteDir(io, "spool");
    try temp.dir.rename("detached", temp.dir, "spool", io);
    try std.testing.expectError(error.FileNotFound, temp.dir.access(io, pending, .{}));
    try std.testing.expectError(error.ArtifactUploadAttemptRetired, store.putScoped(old, "delayed", .none));
    var next = try store.putScoped(fresh, "resumed", .none);
    defer next.deinit(a);
}

test "pg spool artifact adapter persists verified pages closure and exact replay across reopen" {
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/pg-spool", .{temp.sub_path});
    defer a.free(path);
    var fs = try FsStore.init(a, path);
    defer fs.deinit();
    var store = fs.artifactStore();
    try std.testing.expectError(error.PgSpoolStorageUnsupported, adapter.Adapter.init(store, .{ .domain = @splat(1), .attempt = @splat(1) }, .write, .{}));
    store = try fs.spoolArtifactStore(.{});
    const namespace = store.namespace_identity.?;
    var state = try slot.State.initialize(@splat(1), "slot", @splat(5), 1024 * 1024);
    state = try state.acquire(@splat(2), 0, 100, 150);
    const session = state.session.?;
    var scope: artifacts.UploadScope = .{ .domain = slot.spool_control.Scope.domainFor(slot.feedId(state.database, state.name), 1), .attempt = @splat(2) };
    std.mem.writeInt(u64, scope.attempt[0..8], 1, .big);
    var no_proof_vtable = store.vtable.*;
    no_proof_vtable.scoped_uploads_reclaimed = null;
    var no_proof_store = store;
    no_proof_store.vtable = &no_proof_vtable;
    try std.testing.expectError(error.PgSpoolStorageUnsupported, adapter.Adapter.init(no_proof_store, scope, .write, .{}));
    var writer = try adapter.Adapter.init(store, scope, .write, .{});
    try std.testing.expectError(error.PgSpoolStorageUnsupported, writer.requireShared());
    const rows = 130;
    const size = 32;
    const bytes = 47 + rows * (size + 13);
    const plan: spool.Plan = .{ .binding = .{ .feed = slot.feedId(state.database, state.name), .epoch = 1, .definition = @splat(2), .projection = @splat(3), .storage = writer.storageIdentity() }, .before = @splat(5), .after = @splat(6), .completion = @splat(7), .start_lsn = state.next_lsn, .bytes = bytes, .commit_offset = bytes - 26, .xid = 42, .commit_time = -1 };
    const accounting_scope: slot.spool_control.Scope = .{ .namespace = namespace, .domain = scope.domain, .attempt = scope.attempt };
    const reserved = try state.reserveSpool(a, session, 101, 1, accounting_scope, slot.spool_control.Spec.fromPlan(plan));
    defer a.free(reserved.spool.records);
    const sealed = try spool.testBuild(a, &writer, plan, rows, size);
    _ = try writer.recordClosure(sealed);
    const published = try reserved.publishSpool(a, session, 102, 1, sealed.identity, sealed.serialization);
    defer a.free(published.spool.records);
    defer a.free(published.entries);
    try published.validate();
    const id = try scope.artifactId(&std.fmt.bytesToHex(sealed.identity, .lower));
    try std.testing.expect(try writer.store.retainedClosure(&id, .{}));
    fs.deinit();
    fs = try FsStore.initExisting(a, path);
    store = try fs.spoolArtifactStore(.{});
    try std.testing.expectEqual(namespace, store.namespace_identity.?);
    var reader_store = try adapter.Adapter.init(store, scope, .read, .{});
    const reader = try spool.Reader.open(a, &reader_store, sealed.identity, plan.binding);
    const row = (try reader.message(a, &reader_store, 21 + 129 * 45, 1024)).?;
    defer a.free(row);
    try std.testing.expect(std.mem.indexOf(u8, row, "0000000000000129") != null);
    try std.testing.expect(try reader_store.store.retainedClosure(&id, .{}));
    try std.testing.expectError(error.ReadOnly, reader_store.put(spool.digest(row), row));
    // Store payload access cannot bypass checksum/size verification.
    try std.testing.expectError(error.ArtifactIntegrityMismatch, reader_store.get(a, spool.digest(row), row.len + 1));
    const confirmed = try published.confirm(a, session, 103, published.next_lsn);
    defer a.free(confirmed.spool.records);
    defer a.free(confirmed.entries);
    try std.testing.expectEqual(published.spool.charged_bytes, confirmed.spool.charged_bytes);
    try std.testing.expectEqual(.garbage, confirmed.spool.records[0].phase);
    // Drain all writers behind a durable floor before deleting any object or
    // returning quota. The floor survives removal of the attempt inventory.
    try reader_store.store.retireScopedUploads(scope.domain, 1, .{});
    try std.testing.expectError(error.ArtifactUploadAttemptRetired, writer.put(spool.digest("late"), "late"));
    try std.testing.expectError(error.ArtifactUploadAttemptRetired, writer.recordClosure(sealed));
    const Collector = struct {
        store: *artifacts.ArtifactStore,
        scope: artifacts.UploadScope,
        token: ?[99]u8 = null,
        visited: usize = 0,
        fn visit(raw: *anyopaque, actual: artifacts.UploadScope, artifact: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.scope, actual);
            try self.store.delete(artifact);
            self.visited += 1;
        }
        fn checkpoint(raw: *anyopaque, token: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (token.len != 99) return error.TestUnexpectedResult;
            self.token = token[0..99].*;
        }
    };
    var collector: Collector = .{ .store = &reader_store.store, .scope = scope };
    var turns: usize = 0;
    while (true) {
        turns += 1;
        try std.testing.expect(turns < 1000);
        // Do not mutate the visitor's borrowed continuation when checkpointing.
        const prior = collector.token;
        reader_store.store.visitScopedUploads(scope.domain, .{ .ptr = &collector, .visit = Collector.visit, .checkpoint = Collector.checkpoint, .continuation = if (prior) |*token| token else null, .only_attempt = scope.attempt, .fencing_floor = 1, .fencing_cutoff = 2, .max_entries = 7, .cleanup_staging = true, .reclaim_retired_inventory = true }, .{}) catch |err| switch (err) {
            error.ArtifactEnumerationPaused => continue,
            else => return err,
        };
        break;
    }
    try std.testing.expect(collector.visited > 130);
    try std.testing.expect(turns > 1);
    const payload_attempt = try std.fmt.allocPrint(a, "{s}/graph/{s}/{s}", .{ fs.root_dir, std.fmt.bytesToHex(&scope.domain, .lower), std.fmt.bytesToHex(&scope.attempt, .lower) });
    defer a.free(payload_attempt);
    const inventory_attempt = try std.fmt.allocPrint(a, "{s}/{s}/{s}", .{ fs.inventory_root, std.fmt.bytesToHex(&scope.domain, .lower), std.fmt.bytesToHex(&scope.attempt, .lower) });
    defer a.free(inventory_attempt);
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, payload_attempt, .{}));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, inventory_attempt, .{}));
    try std.testing.expect(!try reader_store.store.retainedClosure(&id, .{}));
    const checkpointed = try confirmed.checkpointSpoolCleanup(a, 1, plan.binding.storage, 0, .{ .revision = 1, .fenced = true, .complete = true, .proof = @splat(5) });
    defer a.free(checkpointed.spool.records);
    const reclaimed = try checkpointed.reclaimSpool(a, 1, plan.binding.storage, @splat(5));
    defer a.free(reclaimed.spool.records);
    try reclaimed.validate();
    try std.testing.expectEqual(@as(u64, 0), reclaimed.spool.charged_bytes);
    // Inventory is advisory. Rebuilding it cannot erase the authoritative
    // payload-namespace floor and revive an old upload reservation.
    try std.Io.Dir.cwd().deleteTree(std.testing.io, fs.inventory_root);
    fs.deinit();
    fs = try FsStore.initExisting(a, path);
    var reopened_store = fs.artifactStore();
    try std.testing.expectError(error.ArtifactUploadAttemptRetired, reopened_store.putScoped(scope, "late after reopen", .{}));
    // Lower repeated floors cannot reopen retired upload IDs.
    try reopened_store.retireScopedUploads(scope.domain, 1, .{});
    try std.testing.expectError(error.ArtifactUploadAttemptRetired, reopened_store.putScoped(scope, "still retired", .{}));
    var fresh = scope;
    std.mem.writeInt(u64, fresh.attempt[0..8], 2, .big);
    var next_object = try reopened_store.putScoped(fresh, "new reservation", .{});
    defer next_object.deinit(a);
}
/// Server fixtures retain this compilation root's source and type identity.
pub const local_test_sources = if (@import("builtin").is_test) @import("local_test_sources.zig") else struct {};

test "pg spool artifact durable retirement drains writers and rejects corrupt floors" {
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/fenced-spool", .{temp.sub_path});
    defer a.free(path);
    var first = try FsStore.init(a, path);
    defer first.deinit();
    const other_inventory = try std.fmt.allocPrint(a, "{s}/alternate-inventory", .{path});
    defer a.free(other_inventory);
    var second = try FsStore.initExistingWithInventory(a, path, other_inventory);
    defer second.deinit();
    const scope = try artifacts.UploadScope.forPublication(@splat(41), 1, std.testing.io);
    var held = try first.scopeWriteGuard(std.testing.io, scope, .{});
    var held_live = true;
    defer if (held_live) held.deinit();
    const Stop = struct {
        checks: u32 = 0,
        fn check(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            if (self.checks >= 4) return error.DeadlineExceeded;
        }
    };
    var stop: Stop = .{};
    try std.testing.expectError(error.DeadlineExceeded, second.retireScopedUploads(scope.domain, 1, .{ .ptr = &stop, .check_fn = Stop.check }));
    held.deinit();
    held_live = false;
    try second.retireScopedUploads(scope.domain, 1, .{});
    var store = first.artifactStore();
    try std.testing.expectError(error.ArtifactUploadAttemptRetired, store.putScoped(scope, "old writer", .{}));
    var fresh = scope;
    std.mem.writeInt(u64, fresh.attempt[0..8], 2, .big);
    var allowed = try store.putScoped(fresh, "new reservation", .{});
    defer allowed.deinit(a);
    const floor_path = try std.fmt.allocPrint(a, "{s}/.upload-fences-v1/floors/{s}", .{ first.root_dir, std.fmt.bytesToHex(&scope.domain, .lower) });
    defer a.free(floor_path);
    {
        const file = try std.Io.Dir.cwd().createFile(std.testing.io, floor_path, .{});
        defer file.close(std.testing.io);
        var buffer: [32]u8 = undefined;
        var writer = file.writer(std.testing.io, &buffer);
        try writer.interface.writeAll("broken");
        try writer.end();
        try file.sync(std.testing.io);
    }
    // Neither upload nor lower/idempotent retirement can erase a corrupt floor.
    try std.testing.expectError(error.ArtifactUploadFenceCorrupt, store.putScoped(fresh, "must fail closed", .{}));
    try std.testing.expectError(error.ArtifactUploadFenceCorrupt, second.retireScopedUploads(scope.domain, 1, .{}));
}

test "pg spool artifact cleanup worker resumes durable cursors across reopen and unknown outcomes" {
    try @import("pg_spool_cleanup_test.zig").run();
}

test "pg spool artifact upload worker fences retries and publishes only frozen historical bytes" {
    try @import("pg_spool_upload_test.zig").run();
}

test "pg spool artifact preflight identity distinguishes message boundaries" {
    const upload = @import("metadata/pg_spool_upload.zig");
    var first = upload.WireHasher.init();
    try first.add("R");
    try first.add("IUD");
    var second = upload.WireHasher.init();
    try second.add("RI");
    try second.add("UD");
    try std.testing.expect(!std.mem.eql(u8, &first.final(), &second.final()));
    try std.testing.expectError(error.InvalidPgSpool, second.add(""));
}

test "pg spool artifact namespace is durable and rejects a corrupt or replaced inventory" {
    const a = std.testing.allocator;
    var temp = std.testing.tmpDir(.{});
    defer temp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/namespace", .{temp.sub_path});
    defer a.free(path);
    const identity_path = try std.fs.path.join(a, &.{ path, ".upload-inventory", ".spool-identity-v1" });
    defer a.free(identity_path);
    const original = blk: {
        var store = try FsStore.init(a, path);
        defer store.deinit();
        break :blk (try store.spoolArtifactStore(.{})).namespace_identity.?;
    };
    {
        var reopened = try FsStore.initExisting(a, path);
        defer reopened.deinit();
        try std.testing.expectEqual(original, (try reopened.spoolArtifactStore(.{})).namespace_identity.?);
        try @import("serverless/artifacts/fs_store.zig").writeFileAtomicallyWithCancellation(identity_path, &@as([68]u8, @splat(1)), .{});
        try std.testing.expectError(error.ArtifactUploadFenceCorrupt, reopened.spoolArtifactStore(.{}));
    }
    const retired = try std.fmt.allocPrint(a, "{s}-retired", .{path});
    defer a.free(retired);
    const cwd = std.Io.Dir.cwd();
    try cwd.rename(path, cwd, retired, std.testing.io);
    defer cwd.deleteTree(std.testing.io, retired) catch {};
    var replacement = try FsStore.init(a, path);
    defer replacement.deinit();
    try std.testing.expect(!std.meta.eql(original, (try replacement.spoolArtifactStore(.{})).namespace_identity.?));
}
