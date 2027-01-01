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

//! A local routing fixture backed by real encrypted replicas, receiver WALs,
//! and the same promotion fence and generation collector used by standalone.
const std = @import("std");
const t = std.testing;
const local = @import("antfly_local_sources");
const reads = @import("table_reads.zig");
const db = @import("antfly_source_root").antfly_sources.selected_db;
const ha = @import("../replication/hot_standby/standby.zig");
const Primary = @import("../replication/hot_standby/primary.zig").Primary;
const fencing = @import("../replication/hot_standby/fencing.zig");
const state = @import("../storage/hot_standby/public_gate_state.zig");
const mirror = @import("../storage/hot_standby/db_commit.zig");
const pin = @import("../storage/hot_standby/activation_pin.zig");
const gc = @import("../storage/hot_standby/local_generation_gc.zig");
const retained = @import("../storage/retained_read_registry.zig");
const retained_fixture = @import("../storage/retained_grant_fixture.zig");
const View = local.api_table_read_source.RelationalReadView;
const Keyring = local.common_secret_keyring.Keyring;
const identity = ha.Identity{ .cluster_id = 12, .table_id = 7, .shard_id = 7001, .timeline_id = 1, .epoch = 1 };
const a = t.allocator;
const io = t.io;

// Only the catalog route is synthetic. Each admission opens an independent
// physical cursor and takes its encrypted-generation pin through the adapter.
fn openLocal(raw: *anyopaque, alloc: std.mem.Allocator, fence: @import("../metadata/api.zig").CatalogRouteFence, group: u64, table: []const u8, from: []const u8, to: []const u8, opts: db.types.ScanOptions, consistency: @import("../raft/mod.zig").ReadConsistency) !?View {
    try t.expectEqual(identity.shard_id, group);
    try t.expectEqual(group, fence.route.group_id);
    const owner: *db.DB = @ptrCast(@alignCast(raw));
    var bound = reads.BoundTableReadSource.init("docs", group, owner, @import("../raft/read_gate.zig").alreadyReadSafeBarrier());
    return bound.source().openRelationalRead(alloc, table, from, to, opts, consistency);
}

fn cursor(route: *reads.ProvisionedTableReadSource, owner: *db.DB) !View {
    route.local_read_source = .{
        .ptr = owner,
        .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .open_relational_read_group_local_routed = openLocal },
    };
    return (try route.source().openRelationalRead(a, "docs", "", "", .{
        .limit = 2,
        .relational_query = .{ .fields = &.{"body"}, .schema_version = 1 },
    }, .stale)) orelse error.TableNotFound;
}

fn expectBody(view: View, body: []const u8) !void {
    var page = try view.next(a, 2);
    defer page.deinit();
    try t.expectEqual(1, page.rows.len);
    try t.expectEqualStrings("doc:a", page.rows[0].id);
    try t.expectEqualStrings(body, (try page.rows[0].cell("body")).value.string);
}

fn releaseCursor(ptr: *anyopaque) void {
    const view: *View = @ptrCast(@alignCast(ptr));
    view.deinit();
}

fn registerCursor(registry: *retained.Registry, scope: retained.Scope, connection: u128, expires_ns: u64, view: *View, cancellation: *std.atomic.Value(bool)) !retained.Token {
    errdefer view.deinit();
    return registry.insert(scope, connection, 1, expires_ns, .{ .ptr = view, .kind = .cursor, .close = releaseCursor, .cancellation = cancellation });
}

fn path(arena: std.mem.Allocator, root: []const u8, name: []const u8) ![:0]const u8 {
    return std.fmt.allocPrintSentinel(arena, "{s}/{s}", .{ root, name }, 0);
}

fn prepare(arena: std.mem.Allocator, root: []const u8, generation: []const u8, lsn: u64) ![]const u8 {
    const raw = try std.fs.path.join(arena, &.{ root, "generations", generation });
    const live = try std.fs.path.join(arena, &.{ root, "live-generations", generation });
    try std.Io.Dir.cwd().createDirPath(io, raw);
    try std.Io.Dir.cwd().createDirPath(io, live);
    const receipt = try path(arena, raw, pin.generation_receipt_name);
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = receipt, .data = generation });
    try gc.markEligible(a, .{ .root = root, .scope = .target_activation, .slot_name = "standby-a", .generation = generation, .checkpoint_lsn = lsn, .checkpoint_bytes = generation });
    return live;
}

fn options(keys: *Keyring, gate: ?*state.State) db.OpenOptions {
    return .{
        .identity_namespace = .{ .table_id = identity.table_id, .shard_id = identity.shard_id },
        .primary_backend = .{ .lsm = .{ .directory_key = .{ .io = io, .owner = "docs", .provider = keys.provider() } } },
        .replication_write_gate = if (gate) |shared| .{ .shared = .{ .state = shared.storageWriteState() } } else null,
        .start_optional_runtimes = false,
        .start_independent_maintenance = false,
        .start_index_workers = false,
    };
}

// Install the same schema before attaching each gate so replay starts
// at the first mutation and the retained projection can resolve its fields.
fn seedSchema(directory: [:0]const u8, keys: *Keyring, mode: retained_fixture.Mode) !void {
    var seed = try db.DB.open(a, directory, options(keys, null));
    defer seed.close();
    try seed.setSchemaJson(a, mode.schema());
}

fn receiverOptions(key_path: []const u8) ha.OpenOptions {
    return .{
        .receive_log_options = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = key_path, .owner = "receive" } } },
        .progress_wal_options = .{ .directory_keyring = .{ .keyring_path = key_path, .owner = "progress" } },
    };
}

fn existingReceiverOptions(key_path: []const u8) ha.OpenOptions {
    var receiver = receiverOptions(key_path);
    receiver.receive_log_options.wal_options.directory_keyring.?.create_if_missing = false;
    receiver.progress_wal_options.directory_keyring.?.create_if_missing = false;
    return receiver;
}

fn replay(stream: *Primary, receiver: *ha.Standby, destination: *db.DB, lsn: u64) !void {
    var entry = (try stream.log.entryAt(a, lsn)) orelse return error.MissingReplicationEntry;
    defer entry.deinit(a);
    try t.expectEqual(lsn, try receiver.receive(entry.record));
    try t.expectEqual(1, try receiver.applyAvailable(destination, local.storage_db_replication_ingress.applyCallback));
    try t.expectEqual(lsn, receiver.currentProgress().safe_read_lsn);
}

fn expectKey(owner: *db.DB, key: []const u8, readers: usize) !void {
    const backend = owner.core.primary_store_owner.lsmBackend() orelse return error.MissingBackend;
    var inventory = try backend.directoryKeyInventory(a);
    defer inventory.deinit(a);
    const generation = backend.statementReadStats() orelse return error.LsmDirectoryKeyRequired;
    try t.expectEqual(inventory.store_id, generation.store_id);
    try t.expectEqualStrings(key, inventory.dependency.key_id);
    try t.expectEqual(readers, generation.readers.load(.acquire));
}

const Promotion = struct {
    receipt: fencing.Receipt,
    handoff: ha.PromotionHandoff,
    table_store: [16]u8,
};

const Previous = struct {
    table_store: [16]u8,
    table_digest: [32]u8,
    receive_store: [16]u8,
    progress_store: [16]u8,
};

fn recoverTable(directory: [:0]const u8, keys: *Keyring, key: []const u8, store: [16]u8) !void {
    var config = options(keys, null);
    config.primary_backend.lsm.backend.create_if_missing = false;
    var reopened = try db.DB.open(a, directory, config);
    defer reopened.close();
    try expectKey(&reopened, key, 0);
    try t.expectEqual(store, reopened.core.primary_store_owner.lsmBackend().?.statementReadStats().?.store_id);
    try t.expectEqual(2, try reopened.replicationAppliedSequence());
    var value = (try reopened.lookup(a, "doc:a", .{})) orelse return error.NotFound;
    defer value.deinit(a);
    const restored = try std.json.parseFromSlice(std.json.Value, a, value.json, .{});
    defer restored.deinit();
    try t.expectEqualStrings("after", restored.value.object.get("body").?.string);
}

fn recoverRetained(arena: std.mem.Allocator, directory: []const u8, previous: Previous, old: *Keyring, next: *Keyring) !void {
    // Audit the closed copy before any recovery open can change its files.
    // Each independently wrapped member must still block a B-only recovery.
    const members = [_]struct { name: []const u8, owner: []const u8, store: [16]u8, digest: ?[32]u8 = null }{
        .{ .name = "table-db", .owner = "docs", .store = previous.table_store, .digest = previous.table_digest },
        .{ .name = "receive", .owner = "receive", .store = previous.receive_store },
        .{ .name = "progress", .owner = "progress", .store = previous.progress_store },
    };
    for (members) |member| {
        const envelope = try std.fs.path.join(arena, &.{ directory, member.name, local.common_directory_key.basename });
        const verify = local.common_backup_files.verifyDirectoryKey;
        try t.expectError(error.Unavailable, verify(a, io, envelope, member.owner, next.path));
        const bytes = try verify(a, io, envelope, member.owner, old.path);
        defer a.free(bytes);
        const report = try std.json.parseFromSlice(struct {
            store_id: []const u8,
            sha256: []const u8,
            key_dependency: local.common_secret_record.KeyDependency.Descriptor,
        }, a, bytes, .{ .ignore_unknown_fields = true });
        defer report.deinit();
        try t.expectEqualStrings(&std.fmt.bytesToHex(member.store, .lower), report.value.store_id);
        if (member.digest) |digest| try t.expectEqualStrings(&std.fmt.bytesToHex(digest, .lower), report.value.sha256);
        const dependency = report.value.key_dependency;
        try t.expectEqual(.directory, dependency.role);
        try t.expectEqualStrings(member.owner, dependency.member);
        try t.expectEqualStrings("a", dependency.key_reference);
        try t.expectEqual(.cold_reopen_and_read, dependency.recovery);
    }
    var receiver = try ha.Standby.open(a, (try path(arena, directory, "receive")).ptr, (try path(arena, directory, "progress")).ptr, identity, existingReceiverOptions(old.path));
    defer receiver.close();
    try t.expectEqualDeep(identity, receiver.identitySnapshot());
    try t.expectEqualDeep(ha.Progress{ .received_lsn = 2, .applied_lsn = 2, .safe_read_lsn = 2 }, receiver.currentProgress());
    try recoverTable(try path(arena, directory, "table-db"), old, "a", previous.table_store);
}

fn reopenPromotion(arena: std.mem.Allocator, directory: []const u8, key_path: []const u8, expected: Promotion) !void {
    // Require existing encrypted WALs. An empty log created during the
    // verification pass must not count as recovered promotion authority.
    var fence = try fencing.Store.open(a, (try path(arena, directory, "fence")).ptr, .{
        .wal_options = .{ .directory_keyring = .{ .keyring_path = key_path, .owner = "fence", .create_if_missing = false } },
    });
    defer fence.close();
    const receipt = fence.currentBorrowed() orelse return error.MissingPromotionFence;
    try fencing.validateReceiptBinding(receipt, .{ .old_primary_id = "source", .parent_identity = identity });
    try t.expectEqualDeep(expected.receipt, receipt);
    try t.expectEqualStrings("standby-a", receipt.promoted_node_id);
    try t.expectEqual(2, receipt.required_lsn);
    try t.expectEqual(receipt.required_lsn, receipt.observed_lsn);
    try t.expectEqual(receipt.observed_lsn + 1, expected.handoff.switch_lsn);
    try t.expect(!receipt.forced);

    const log = try path(arena, directory, "receive");
    const progress = try path(arena, directory, "progress");
    const receiver = existingReceiverOptions(key_path);
    const persisted = (try ha.readPersistedIdentity(a, progress.ptr, receiver)) orelse return error.MissingProgress;
    try t.expectEqualDeep(receipt.identity, persisted);
    var standby = try ha.Standby.open(a, log.ptr, progress.ptr, identity, receiver);
    defer standby.close();
    try t.expectEqualDeep(persisted, standby.identitySnapshot());
    const cut = expected.handoff.switch_lsn;
    try t.expectEqualDeep(ha.Progress{ .received_lsn = cut, .applied_lsn = cut, .safe_read_lsn = cut }, standby.currentProgress());
    try t.expectError(error.StandbyAlreadyPromoted, standby.promote(receipt.promotionRequest()));
    const handoff = try standby.promotedPrimaryHandoff();
    try t.expectEqualDeep(expected.handoff, handoff);
    try t.expect(handoff.receive_store_id != null);
    // Use the recovered handoff rather than the original in-memory receipt.
    var primary = try Primary.adoptPromotedStandby(a, &standby, (try path(arena, directory, "slots")).ptr, handoff, .{
        .replication_log_options = receiver.receive_log_options,
        .slot_store_options = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = key_path, .owner = "promoted-slots", .create_if_missing = false } } },
    });
    defer primary.close();
    try t.expectEqualDeep(receipt.identity, primary.identity);
    try t.expectEqual(handoff.switch_lsn, primary.lastLsn());
    try t.expectEqual(handoff.next_lsn, primary.nextLsn());
}

fn collect(root: []const u8, expected: usize) !void {
    var result = try gc.prune(a, .{
        .root = root,
        .scope = .target_activation,
        .slot_name = "standby-a",
        .current_generation = "gen-b",
        .paired_generations_dir_name = "live-generations",
        .retain_generations = 1,
    });
    defer result.deinit(a);
    try t.expectEqual(expected, result.deleted_generations);
    try t.expectEqual(2 - expected, result.retained_generations);
}

pub fn run(route: *reads.ProvisionedTableReadSource) !void {
    try runMode(route, .document);
    try runMode(route, .relational);
}

fn runMode(route: *reads.ProvisionedTableReadSource, mode: retained_fixture.Mode) !void {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const arena = scratch.allocator();
    const root = try tmp.dir.realPathFileAlloc(io, ".", arena);
    try tmp.dir.writeFile(io, .{ .sub_path = "a.json", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "b.json", .data =
        \\{"active":"b","keys":[{"id":"b","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var old = Keyring{ .alloc = a, .io = io, .path = try path(arena, root, "a.json") };
    var next = Keyring{ .alloc = a, .io = io, .path = try path(arena, root, "b.json") };
    const first = try prepare(arena, root, "gen-a", 1);
    const second = try prepare(arena, root, "gen-b", 2);
    const writer_db = try path(arena, root, "writer");
    const first_db = try path(arena, first, "table-db");
    const next_db = try path(arena, second, "table-db");
    try seedSchema(writer_db, &next, mode);
    try seedSchema(first_db, &old, mode);
    try seedSchema(next_db, &next, mode);
    const next_log = try path(arena, second, "receive");
    const next_options = receiverOptions(next.path);
    var published = state.State{};
    route.hot_standby_read_gate = .{ .shared = &published };
    defer {
        route.hot_standby_read_gate = null;
        route.local_read_source = null;
    }
    const b_pin = try pin.retain(a, io, root, "gen-b");
    defer b_pin.close(io);
    const closed: struct { active: Promotion, previous: Previous } = mounted: {
        const a_pin = try pin.retain(a, io, root, "gen-a");
        defer a_pin.close(io);
        var publisher = try Primary.open(a, (try path(arena, root, "log")).ptr, (try path(arena, root, "slots")).ptr, identity, .{
            .replication_log_options = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = next.path, .owner = "log" } } },
            .slot_store_options = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = next.path, .owner = "slots" } } },
        });
        defer publisher.close();
        try publisher.createSlot("standby-a", 0);
        var config = options(&next, null);
        config.replication_async_batch_mirror = mirror.bindMirror(&publisher, .{});
        var writer = try db.DB.open(a, writer_db, config);
        defer writer.close();
        var receiver = try ha.Standby.open(a, (try path(arena, first, "receive")).ptr, (try path(arena, first, "progress")).ptr, identity, receiverOptions(old.path));
        defer receiver.close();
        published.configureStandby(receiver.currentProgress());
        var prior = try db.DB.open(a, first_db, options(&old, &published));
        defer prior.close();
        try writer.batch(.{ .writes = &.{.{ .key = "doc:a", .value = "{\"body\":\"before\"}" }}, .sync_level = .write });
        try replay(&publisher, &receiver, &prior, 1);
        published.publishStandbyProgress(receiver.currentProgress());
        const stale = try cursor(route, &prior);
        var stale_open = true;
        defer if (stale_open) stale.deinit();
        const authorized = try cursor(route, &prior);
        var authorized_open = true;
        defer if (authorized_open) authorized.deinit();
        var registry = try retained.Registry.init(a, io, 1, 3, 3, 100);
        defer registry.deinit();
        var grant: retained_fixture.Grant = undefined;
        try grant.init(identity.table_id, identity.shard_id, 1, 1);
        defer grant.deinit();
        const scope = grant.admitted;
        var cancelled = std.atomic.Value(bool).init(false);
        var revoked = try cursor(route, &prior);
        const token = try registerCursor(&registry, scope, 9, 50, &revoked, &cancelled);
        var borrow = try registry.borrow(token, scope, .cursor, 2);
        defer borrow.deinit();
        var timed_out = std.atomic.Value(bool).init(false);
        var expiring = try cursor(route, &prior);
        const short = try registerCursor(&registry, scope, 10, retained_fixture.expires_ns, &expiring, &timed_out);
        var disconnected = std.atomic.Value(bool).init(false);
        var interrupted = try cursor(route, &prior);
        const lost = try registerCursor(&registry, scope, 11, 50, &interrupted, &disconnected);
        var running = try registry.borrow(lost, scope, .cursor, 2);
        defer running.deinit();
        {
            try writer.batch(.{ .writes = &.{.{ .key = "doc:a", .value = "{\"body\":\"after\"}" }}, .sync_level = .write });
            try replay(&publisher, &receiver, &prior, 2);
            published.publishStandbyProgress(receiver.currentProgress());
            try expectKey(&prior, "a", 5);
        }
        var expired = try retained_fixture.expireCursor(&registry, short, scope, expiring);
        defer expired.deinit();
        try expectKey(&prior, "a", 5);

        // Open an independent generation under the replacement key and replay
        // the same log. The older reader still owns its original physical cut.
        var replacement = try db.DB.open(a, next_db, options(&next, &published));
        defer replacement.close();
        var candidate = try ha.Standby.open(a, next_log.ptr, (try path(arena, second, "progress")).ptr, identity, next_options);
        defer candidate.close();
        const promotion: Promotion = blk: {
            try replay(&publisher, &candidate, &replacement, 1);
            try replay(&publisher, &candidate, &replacement, 2);
            try expectKey(&replacement, "b", 0);
            const table_store = replacement.core.primary_store_owner.lsmBackend().?.statementReadStats().?.store_id;
            const prior_store = prior.core.primary_store_owner.lsmBackend().?.statementReadStats().?.store_id;
            try t.expect(!std.mem.eql(u8, &prior_store, &table_store));
            {
                const current = try cursor(route, &replacement);
                defer current.deinit();
                try expectBody(current, "after");
            }
            try expectBody(authorized, "before");
            authorized.deinit();
            authorized_open = false;
            {
                // Lose one connection after a page has been materialized.
                // Its sibling still owns a valid request on the same grant.
                const request = View.RequestContext{ .cancellation = local.api_operation.CancellationToken.fromAtomic(&disconnected) };
                var page = try interrupted.nextControlled(a, 1, &request);
                defer page.deinit();
                try t.expectEqual(1, page.rows.len);
                try t.expectEqualStrings("before", (try page.rows[0].cell("body")).value.string);
                try running.validate(3);
                registry.disconnectScoped(scope, 11);
                try t.expect(disconnected.load(.acquire));
                try t.expectError(error.RetainedReadExpired, running.validate(3));
                try t.expectError(error.Canceled, interrupted.nextControlled(a, 1, &request));
                try borrow.validate(3);
            }
            {
                var page = try revoked.next(a, 1);
                defer page.deinit();
                try t.expectEqual(1, page.rows.len);
                try t.expectEqualStrings("before", (try page.rows[0].cell("body")).value.string);
                try grant.revokePending(&registry, token, &borrow);
                try t.expect(cancelled.load(.acquire));
            }
            try t.expectError(error.Canceled, revoked.nextControlled(a, 1, &.{ .cancellation = local.api_operation.CancellationToken.fromAtomic(&cancelled) }));
            try expectKey(&prior, "a", 4);
            try collect(root, 0);
            var fence = try fencing.Store.open(a, (try path(arena, second, "fence")).ptr, .{
                .wal_options = .{ .directory_keyring = .{ .keyring_path = next.path, .owner = "fence" } },
            });
            defer fence.close();
            const receipt = try fence.acquirePromotionFence(.{
                .identity = identity,
                .old_primary_id = "source",
                .promoted_node_id = "standby-a",
                .new_timeline_id = 2,
                .new_epoch = 2,
                .generation = 1,
                .required_lsn = 2,
                .observed_lsn = candidate.currentProgress().applied_lsn,
            });
            defer fencing.freeReceipt(a, receipt);
            published.beginPromotion();
            try t.expectError(error.HAReadRequiresPrimary, stale.next(a, 1));
            _ = try candidate.promote(receipt.promotionRequest());
            break :blk .{
                .receipt = (try fence.current(arena)) orelse return error.MissingPromotionFence,
                .handoff = try candidate.promotedPrimaryHandoff(),
                .table_store = table_store,
            };
        };
        var promoted = try Primary.adoptPromotedStandby(a, &candidate, (try path(arena, second, "slots")).ptr, promotion.handoff, .{
            .replication_log_options = next_options.receive_log_options,
            .slot_store_options = .{ .wal_options = .{ .directory_keyring = .{ .keyring_path = next.path, .owner = "promoted-slots" } } },
        });
        defer promoted.close();
        published.publishPrimary(&promoted, false);
        try t.expectError(error.HAReadRequiresPrimary, stale.next(a, 1));
        try t.expectError(error.HAReadRequiresPrimary, stale.countRows());
        stale.deinit();
        stale_open = false;
        {
            const current = try cursor(route, &replacement);
            defer current.deinit();
            try expectKey(&replacement, "b", 1);
            try expectBody(current, "after");
        }
        try expectKey(&replacement, "b", 0);
        // The revoked, expired and disconnected borrows still own separate
        // snapshots of A while fresh readers are admitted to B.
        try expectKey(&prior, "a", 3);
        try collect(root, 0);
        borrow.deinit();
        try expectKey(&prior, "a", 2);
        expired.deinit();
        try t.expectError(error.RetainedReadNotFound, registry.borrow(short, scope, .cursor, retained_fixture.expires_ns));
        try expectKey(&prior, "a", 1);
        try collect(root, 0);
        try t.expectError(error.RetainedReadExpired, running.validate(3));
        running.deinit();
        try t.expectError(error.RetainedReadNotFound, registry.borrow(lost, scope, .cursor, 3));
        try expectKey(&prior, "a", 0);
        // A live owner still holds the activation receipt after readers
        // drain. The collector must wait for closure of the runtime as well.
        try collect(root, 0);
        var inventory = try prior.core.primary_store_owner.lsmBackend().?.directoryKeyInventory(a);
        defer inventory.deinit(a);
        break :mounted .{ .active = promotion, .previous = .{
            .table_store = inventory.store_id,
            .table_digest = inventory.digest,
            .receive_store = receiver.receive_log.directory_store_id orelse return error.LsmDirectoryKeyRequired,
            .progress_store = (try receiver.progress_wal.directoryStoreId()) orelse return error.LsmDirectoryKeyRequired,
        } };
    };
    // Copy only after all publishers have closed. Local collection owns
    // neither this archive nor the decision to retire its wrapping key.
    var archive = t.tmpDir(.{});
    defer archive.cleanup();
    const copy = try path(arena, try archive.dir.realPathFileAlloc(io, ".", arena), "gen-a");
    var original = try local.api_local_backups.copyNativeDirectoryWithIntegrityUsingIo(a, io, first, copy, .none);
    defer original.deinit(a);
    try collect(root, 1);
    try t.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, first, .{}));
    try t.expectError(error.FileNotFound, tmp.dir.access(io, "generations/gen-a", .{}));
    var checked = try local.api_local_backups.directoryArtifactIntegrityAlloc(a, io, copy);
    defer checked.deinit(a);
    try t.expectEqualDeep(original, checked);
    try recoverRetained(arena, copy, closed.previous, &old, &next);
    try archive.dir.deleteTree(io, "gen-a");
    try t.expectError(error.FileNotFound, archive.dir.access(io, "gen-a", .{}));
    try tmp.dir.deleteFile(io, "a.json");
    try t.expectError(error.FileNotFound, tmp.dir.access(io, "a.json", .{}));
    try reopenPromotion(arena, second, next.path, closed.active);
    try recoverTable(next_db, &next, "b", closed.active.table_store);
}
