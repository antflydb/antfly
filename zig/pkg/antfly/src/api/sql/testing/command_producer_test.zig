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
const local = @import("antfly_local_sources");
const producer = @import("../session/command_producer.zig");
const connections = @import("../session/connections.zig");
const transactions = @import("../../transactions.zig");
const authority = @import("../../../system_catalog/lock_authority.zig");
const storage = @import("../../../metadata/storage/apply_store.zig");
const protocol = @import("../../../metadata/topology_protocol.zig");
const Call = @import("../../../system_catalog/server_call.zig").Call;
const A = std.mem.Allocator;
const a = std.testing.allocator;
const group = local.common_group_ids.main_metadata_group_id;
const connection: [32]u8 = @splat('a');
const instance = id(1);
const actor: authority.prepared.Actor = .{ .session_user = .bootstrap, .credential = "" };
fn id(value: u64) [16]u8 {
    var bytes: [16]u8 = @splat(0);
    std.mem.writeInt(u64, bytes[8..16], value, .big);
    return bytes;
}
const Native = struct {
    metadata: *storage.RaftApplyStore,
    lock_reads: usize = 0,
    replicated: bool = false,
    standalone: bool = false,
    index: u64 = 100,
    serial: u64 = 1000,
    expiry_ms: u64 = 1000,
    connection_expiry_ms: ?u64 = null,
    database: []const u8 = "main",
    principal: []const u8 = "alice",
    wire_epoch: ?[16]u8 = null,
    durable_http: bool = false,
    before: bool = false,
    after: bool = false,
    calls: usize = 0,
    rejected_controls: u8 = 0,
    outcome_reads: usize = 0,
    scope_reads: usize = 0,
    scope_error_once: ?anyerror = null,
    reject_retired_connection: bool = false,
    route_legacy_scope_reads: bool = false,
    legacy_scope_reads: usize = 0,
    legacy_selector_rejections: usize = 0,
    topology_version: u16 = protocol.current_version,
    failure: ?enum { admit, prepare, commit, handoff, ack, cancel } = null,
    fail_before: bool = false,
    block_ack: bool = false,
    expire_recovery_read: bool = false,
    block_cancel: bool = false,
    cancel_on_block: ?*std.atomic.Value(bool) = null,
    original_admissions: usize = 0,
    previous: ?[32]u8 = null,
    last: ?[32]u8 = null,
    fn nonce(self: *@This()) [16]u8 {
        self.serial += 1;
        return id(self.serial);
    }
    fn port(self: *@This()) producer.Port {
        return .{ .ptr = self, .call = call };
    }
    fn call(raw: *anyopaque, alloc: A, input: Call) anyerror![]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (input == .sql_lock_read) self.lock_reads += 1;
        return switch (input) {
            .read => |request| self.metadata.systemCatalogRead(alloc, group, request),
            .sql_prepared_read => |request| self.metadata.sqlPreparedRead(alloc, group, request, .{ .setting_admin = true }),
            .sql_prepared_outcome => |request| self.metadata.sqlPreparedOutcome(alloc, group, request),
            .sql_prepared_mutate => |request| blk: {
                if (request.operation == .admit) self.original_admissions += 1;
                if (request.operation == .cancel_admission and self.block_cancel) {
                    if (self.cancel_on_block) |signal| signal.store(true, .release);
                    return error.MetadataMutationOutcomeUnknown;
                }
                const point: @TypeOf(self.failure) = switch (request.operation) {
                    .admit => .admit,
                    .cancel_admission => .cancel,
                    .acknowledge_receipt => .ack,
                    .reject_unadmitted_graph => null,
                    .replication_admit, .replication_advance, .replication_checkpoint, .replication_ack_publish => null,
                    .advance => |change| switch (change.action) {
                        .prepare => .prepare,
                        .commit => .commit,
                        .handoff => .handoff,
                        else => null,
                    },
                };
                if (point == .ack and self.block_ack) {
                    if (self.cancel_on_block) |signal| signal.store(true, .release);
                    return error.MetadataMutationOutcomeUnknown;
                }
                const lose = point != null and point == self.failure;
                if (lose) self.failure = null;
                if (lose and self.fail_before) return error.MetadataMutationOutcomeUnknown;
                const body = try std.json.Stringify.valueAlloc(alloc, request, .{});
                defer alloc.free(body);
                const command: storage.TransitionCommand = .{ .apply_sql_prepared_transaction = body };
                if (self.replicated) {
                    const wire = try storage.encodeTransitionCommand(alloc, command);
                    defer alloc.free(wire);
                    self.index += 1;
                    const entries = try @import("../../../raft/state_machine/mod.zig").encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = self.index, .entry_type = .normal, .data = wire }});
                    defer alloc.free(entries);
                    try self.metadata.snapshotBuilder().applyBatch(.{ .group_id = group, .commit_index = self.index, .entries_bytes = entries });
                } else try self.metadata.applyStandaloneCommand(group, command);
                if (lose) return error.MetadataMutationOutcomeUnknown;
                break :blk try self.metadata.sqlPreparedOutcome(alloc, group, request);
            },
            .sql_lock_read => |query| blk: {
                self.scope_reads += 1;
                if (self.scope_error_once) |err| {
                    self.scope_error_once = null;
                    return err;
                }
                if (self.reject_retired_connection and query.retired_connection != null) return error.UnsupportedOperation;
                break :blk self.metadata.sqlLockRead(alloc, group, query, .{ .setting_admin = true });
            },
            .sql_lock_outcome => |request| blk: {
                self.outcome_reads += 1;
                break :blk self.metadata.sqlLockOutcome(alloc, group, request);
            },
            .sql_lock_mutate => |request| blk: {
                self.calls += 1;
                self.previous = self.last;
                self.last = try authority.commandDigest(alloc, request);
                if (self.rejected_controls > 0 and (request.operation == .begin or request.operation == .finish)) {
                    self.rejected_controls -= 1;
                    return error.MetadataMutationNotApplied;
                }
                if (self.before) {
                    self.before = false;
                    return error.MetadataMutationOutcomeUnknown;
                }
                const body = try std.json.Stringify.valueAlloc(alloc, request, .{});
                defer alloc.free(body);
                const command: storage.TransitionCommand = .{ .apply_sql_lock_scope = body };
                if (self.replicated) {
                    const wire = try storage.encodeTransitionCommand(alloc, command);
                    defer alloc.free(wire);
                    self.index += 1;
                    const entries = try @import("../../../raft/state_machine/mod.zig").encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = self.index, .entry_type = .normal, .data = wire }});
                    defer alloc.free(entries);
                    try self.metadata.snapshotBuilder().applyBatch(.{ .group_id = group, .commit_index = self.index, .entries_bytes = entries });
                } else try self.metadata.applyStandaloneCommand(group, command);
                if (self.after) {
                    self.after = false;
                    return error.MetadataMutationOutcomeUnknown;
                }
                break :blk try self.metadata.sqlLockOutcome(alloc, group, request);
            },
            else => error.UnexpectedCommandProducerCall,
        };
    }
    fn head(self: *@This()) !u64 {
        const bytes = try self.metadata.sqlLockRead(a, group, .{ .incarnation = @splat(0x11), .standalone = self.standalone, .actor = actor, .database = 1, .backend = .{ .incarnation = @splat(0x11), .id = id(2), .fence = 1 } }, .{ .setting_admin = true });
        defer a.free(bytes);
        var parsed = try std.json.parseFromSlice(authority.Snapshot, a, bytes, .{});
        defer parsed.deinit();
        return parsed.value.head;
    }
    fn step(self: *@This(), source: *transactions.DurableSessionStore, current_instance: [16]u8, now_ms: u64) !void {
        var owned = (try producer.load(source, a, connection)) orelse return error.MissingCommandProducer;
        defer owned.deinit();
        try producer.advance(source, a, self.principal, owned.value, current_instance, now_ms, self.nonce(), self.port());
    }
    fn until(self: *@This(), source: *transactions.DurableSessionStore, want: producer.Phase, now_ms: u64) !void {
        for (0..128) |_| {
            if (try phase(source) == want) return;
            try self.step(source, instance, now_ms);
        }
        return error.CommandProducerDidNotConverge;
    }
    fn submit(self: *@This(), value: producer.Record, operation: @FieldType(authority.Request, "operation")) !void {
        const bytes = try call(self, a, .{ .sql_lock_mutate = .{ .admission = .{ .nonce = self.nonce(), .head = try self.head() }, .incarnation = value.registration.lease.backend.incarnation, .standalone = value.registration.standalone, .database = 1, .actor = actor, .backend = value.registration.lease.backend, .operation = operation } });
        defer a.free(bytes);
        var outcome = try std.json.parseFromSlice(?authority.outcomes.Outcome, a, bytes, .{});
        defer outcome.deinit();
        _ = try outcome.value.?.result();
    }
};
fn phase(source: *transactions.DurableSessionStore) !producer.Phase {
    var owned = (try producer.load(source, a, connection)) orelse return error.MissingCommandProducer;
    defer owned.deinit();
    return owned.value.phase;
}
fn setup(metadata: *storage.RaftApplyStore, source: *transactions.DurableSessionStore, standalone: bool, native: *Native) !void {
    native.standalone = standalone;
    try metadata.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = @splat('1') });
    if (standalone) try metadata.replaceStandaloneCatalog(group, try metadata.standaloneRevision(), &.{}, &.{}, "{\"epoch\":1,\"tables\":[],\"ranges\":[]}");
    const activation = try std.json.Stringify.valueAlloc(a, protocol.Activation{ .version = native.topology_version, .incarnation = @splat('1'), .member_count = 1, .membership_fingerprint = @splat(7) }, .{});
    defer a.free(activation);
    try metadata.applyStandaloneCommand(group, .{ .activate_topology_protocol = activation });
    const node: u64 = if (standalone) 0 else 9;
    const created_at_ms = if (native.expiry_ms == 1000) 1 else native.expiry_ms - 60000;
    _ = try connections.mutate(source, .{ .create = .{ .id = connection, .wire_epoch = native.wire_epoch, .durable_http = native.durable_http, .principal = native.principal, .owner_node_id = node, .expires_at_ms = native.connection_expiry_ms orelse native.expiry_ms, .database = native.database, .namespace = "public" } }, native.principal, node, created_at_ms);
    const registration: authority.scopes.Registration = .{ .lease = .{ .backend = .{ .incarnation = @splat(0x11), .id = id(2), .fence = 1 }, .database = 1, .node = node, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = native.expiry_ms }, .connection = connection, .nonce = id(3), .standalone = standalone };
    try producer.create(source, native.principal, registration, actor, instance, try native.head(), native.nonce(), created_at_ms, 0);
}
fn begin(native: *Native, source: *transactions.DurableSessionStore, serial: u64) !producer.Ticket {
    var owned = (try producer.load(source, a, connection)).?;
    defer owned.deinit();
    const ticket = try producer.begin(source, "alice", owned.value, instance, .{ .sequence = owned.value.next_command, .nonce = id(serial), .executor = id(serial + 1) }, @splat(8), try native.head(), native.nonce(), 2);
    try native.until(source, .ready, 2);
    return ticket;
}
fn execute(source: *transactions.DurableSessionStore, ticket: producer.Ticket) !authority.scopes.CommandFence {
    var owned = (try producer.load(source, a, connection)).?;
    defer owned.deinit();
    return producer.take(source, "alice", owned.value, instance, ticket, 2);
}

// Real LSM/WAL and the actual metadata receiver; four combinations retain both
// catalog realms and local/Raft apply. Each source snapshot is separately owned.
test "SQL command producer native cold recovery never replays SQL and retires bound scopes incrementally" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/producer-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var ticket: producer.Ticket = undefined;
        var executed: usize = 0;
        for (0..3) |pass| {
            var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
            defer metadata.deinit();
            var source = transactions.DurableSessionStore.init(a, &metadata.store);
            var native: Native = .{ .metadata = &metadata, .replicated = replicated, .standalone = standalone, .index = 10000 * (pass + 1), .serial = 10000 * (pass + 1) };
            if (pass == 0) {
                try setup(&metadata, &source, standalone, &native);
                native.before = true;
                try std.testing.expectError(error.MetadataMutationOutcomeUnknown, native.step(&source, instance, 2));
                try native.step(&source, instance, 2);
                try std.testing.expectEqualDeep(native.previous.?, native.last.?);
                try native.until(&source, .idle, 2);
                ticket = try begin(&native, &source, 40);
                const fence = try execute(&source, ticket);
                executed += 1;
                {
                    var owned = (try producer.load(&source, a, connection)).?;
                    defer owned.deinit();
                    try std.testing.expectError(error.SqlConnectionBusy, producer.take(&source, "alice", owned.value, instance, ticket, 2));
                    try std.testing.expectError(error.SqlConnectionBusy, connections.mutate(&source, .{ .discard_sequences = connection }, "alice", owned.value.registration.lease.node, 2));
                    _ = try connections.mutateWithCommand(&source, .{ .discard_sequences = connection }, "alice", owned.value.registration.lease.node, 2, &fence);
                    var forged = fence;
                    forged.command.executor = id(99);
                    try std.testing.expectError(error.SqlConnectionBusy, connections.mutateWithCommand(&source, .{ .discard_sequences = connection }, "alice", owned.value.registration.lease.node, 2, &forged));
                    try producer.finish(&source, "alice", owned.value, instance, ticket, try native.head(), native.nonce());
                }
                try native.until(&source, .idle, 2);
                ticket = try begin(&native, &source, 50);
                _ = try execute(&source, ticket);
                executed += 1;
                var owned = (try producer.load(&source, a, connection)).?;
                defer owned.deinit();
                try native.submit(owned.value, .{ .bind = .{ .command = ticket.command, .transaction = id(90) } });
                for (0..3) |resource| try native.submit(owned.value, .{ .effect = .{ .command = ticket.command, .effect = .{ .backend = owned.value.registration.lease.backend, .sequence = resource + 1, .nonce = id(200 + resource), .action = .{ .acquire = .{ .resource = try authority.locks.advisoryResource(@splat(0x11), 1, .{ .single = @intCast(resource) }), .mode = .{ .advisory = .exclusive }, .scope = .session } } } } });
                try producer.requestRecovery(&source, "alice", owned.value, .{});
                try native.step(&source, instance, 2); // persist fence before delivery
                try std.testing.expectEqual(.fencing, try phase(&source));
            } else if (pass == 1) {
                var owned = (try producer.load(&source, a, connection)).?;
                defer owned.deinit();
                try std.testing.expectError(error.SqlConnectionBusy, producer.take(&source, "alice", owned.value, id(999), ticket, 2));
                native.after = true;
                try std.testing.expectError(error.MetadataMutationOutcomeUnknown, native.step(&source, id(999), 2));
                try native.step(&source, id(999), 2); // adopt native fence; stage release
                try native.step(&source, id(999), 2); // release unsealed txn
                try native.step(&source, id(999), 2); // stage first close quantum
                try native.step(&source, id(999), 2); // close at most one resource
                try std.testing.expectEqual(.closing, try phase(&source));
            } else {
                try native.until(&source, .retired, 2);
                var owned = (try producer.load(&source, a, connection)).?;
                defer owned.deinit();
                try std.testing.expectError(error.SqlConnectionBusy, producer.take(&source, "alice", owned.value, instance, ticket, 2));
                const page = try producer.scanWork(&source, a, null, 8);
                defer a.free(page.ids);
                try std.testing.expectEqual(@as(usize, 0), page.ids.len);
                var read = try metadata.store.beginReadTxn();
                defer read.abort();
                try std.testing.expect(try producer.retirementReadyTxn(a, &read, connection));
                const scope = (try authority.scopes.read(a, &read, .{ .home = .metadata, .group = group, .incarnation = @splat(0x11) }, owned.value.registration.lease.backend)).?;
                try std.testing.expectEqual(.retired, scope.state);
                try std.testing.expect(scope.transaction == null);
            }
        }
        try std.testing.expectEqual(@as(usize, 2), executed);
    };
}

test "SQL command producer native shared facades preserve execution ownership lease renewal and admission recovery" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/producer-identity", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var source = transactions.DurableSessionStore.init(a, &metadata.store);
    var peer = transactions.DurableSessionStore.init(a, &metadata.store);
    var native: Native = .{ .metadata = &metadata };
    try setup(&metadata, &source, false, &native);
    try native.until(&source, .idle, 2);
    var owned = (try producer.load(&source, a, connection)).?;
    defer owned.deinit();
    const ticket = try producer.begin(&source, "alice", owned.value, instance, .{ .sequence = 1, .nonce = id(10), .executor = id(11) }, @splat(12), try native.head(), native.nonce(), 2);
    // Evict the original admission before its native BEGIN has arrived. Each
    // rejected renewal advances the same existing metadata outcome journal.
    for (0..authority.outcomes.retained) |_| {
        const bytes = try Native.call(&native, a, .{ .sql_lock_mutate = .{ .admission = .{ .nonce = native.nonce(), .head = try native.head() }, .incarnation = @splat(0x11), .standalone = false, .database = 1, .actor = actor, .backend = owned.value.registration.lease.backend, .operation = .{ .renew = .{ .expected_expiry = 999, .expires_at_ms = 2000, .observed_at_ms = 1 } } } });
        a.free(bytes);
    }
    try native.until(&source, .ready, 2);
    {
        var ready = (try producer.load(&source, a, connection)).?;
        defer ready.deinit();
        try std.testing.expectError(error.SqlConnectionBusy, producer.take(&peer, "alice", ready.value, id(200), ticket, 2));
        var wrong = ticket;
        wrong.body = @splat(13);
        try std.testing.expectError(error.SqlConnectionBusy, producer.take(&source, "alice", ready.value, instance, wrong, 2));
        source.fail_writes_for_test = true;
        try std.testing.expectError(error.InjectedSessionStoreFailure, producer.take(&source, "alice", ready.value, instance, ticket, 2));
        source.fail_writes_for_test = false;
        try std.testing.expectEqual(.ready, try phase(&source));
        _ = try producer.take(&source, "alice", ready.value, instance, ticket, 2);
        try std.testing.expectError(error.SqlConnectionBusy, producer.take(&peer, "alice", ready.value, instance, ticket, 2));
    }
    {
        var executing = (try producer.load(&source, a, connection)).?;
        defer executing.deinit();
        try native.step(&peer, id(200), 999);
        try std.testing.expectEqual(.executing, try phase(&source));
        try producer.renew(&source, "alice", executing.value, instance, 3000, try native.head(), native.nonce(), 999);
        native.after = true;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, native.step(&source, instance, 999));
        // Metadata accepted the renewal but the source still holds the
        // old command. Never stage failure cleanup on that mixed cut.
        try std.testing.expectError(error.SqlConnectionChanged, producer.observeFailureControl(a, executing.value, instance, id(72), 999, native.nonce(), native.port()));
        try native.step(&source, instance, 1001); // renew was durable before old expiry
        var renewed = (try producer.load(&source, a, connection)).?;
        defer renewed.deinit();
        try std.testing.expect(!renewed.value.recovery);
        try std.testing.expectEqual(@as(u64, 3000), renewed.value.registration.lease.expires_at_ms);
        try std.testing.expectEqual(.executing, renewed.value.phase);
        const fence: authority.scopes.CommandFence = .{ .backend = renewed.value.registration.lease.backend, .command = ticket.command, .database = 1, .principal = renewed.value.registration.lease.principal, .standalone = false };
        try std.testing.expectError(error.SqlConnectionNotFound, connections.load(&source, a, connection, "alice", 9, 1001));
        var live = try connections.loadWithCommand(&source, a, connection, "alice", 9, 1001, &fence);
        defer live.deinit();
        _ = try connections.mutateWithCommand(&source, .{ .discard_sequences = connection }, "alice", 9, 1001, &fence);
        try std.testing.expectError(error.SqlConnectionBusy, connections.loadWithCommand(&source, a, connection, "alice", 9, 3001, &fence));
        try std.testing.expectError(error.SqlConnectionBusy, connections.mutateWithCommand(&source, .{ .discard_sequences = connection }, "alice", 9, 3001, &fence));
        try std.testing.expectError(error.SqlConnectionBusy, connections.mutate(&peer, .{ .close = connection }, "alice", 9, 2));
    }
    try native.until(&peer, .retired, 3001);
}

test "SQL command producer native connection GC retains uncertain owners and native fences prevent identity resurrection" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/producer-gc", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var source = transactions.DurableSessionStore.init(a, &metadata.store);
    var native: Native = .{ .metadata = &metadata };
    try setup(&metadata, &source, true, &native);
    _ = try connections.mutate(&source, .{ .create = .{ .id = @splat('b'), .principal = "alice", .owner_node_id = 0, .expires_at_ms = 3000, .database = "main", .namespace = "public" } }, "alice", 0, 2000);
    {
        var retained = try connections.load(&source, a, connection, "alice", 0, 0);
        defer retained.deinit();
        const work = try producer.scanWork(&source, a, null, 1);
        defer a.free(work.ids);
        try std.testing.expectEqual(@as(usize, 1), work.ids.len);
        try std.testing.expectEqualDeep(connection, work.ids[0]);
        const empty = try producer.scanWork(&source, a, work.next_after, 1);
        defer a.free(empty.ids);
        try std.testing.expectEqual(@as(usize, 0), empty.ids.len);
    }
    try native.until(&source, .idle, 2);
    try native.until(&source, .retired, 2000);
    var registry = transactions.SessionRegistry.init(&source);
    defer registry.deinit(a);
    try connections.reconcileExpired(&source, &registry, a, 2001);
    _ = try connections.mutate(&source, .{ .create = .{ .id = @splat('c'), .principal = "alice", .owner_node_id = 0, .expires_at_ms = 3000, .database = "main", .namespace = "public" } }, "alice", 0, 2001);
    try std.testing.expectError(error.SqlConnectionNotFound, connections.load(&source, a, connection, "alice", 0, 0));
    try std.testing.expect((try producer.load(&source, a, connection)) == null);
    // Source state is reclaimed with its parent; the native retired binding,
    // rather than another growing local tombstone family, rejects resurrection.
    _ = try connections.mutate(&source, .{ .create = .{ .id = connection, .principal = "alice", .owner_node_id = 0, .expires_at_ms = 3000, .database = "main", .namespace = "public" } }, "alice", 0, 2001);
    const replacement: authority.scopes.Registration = .{ .lease = .{ .backend = .{ .incarnation = @splat(0x11), .id = id(500), .fence = 1 }, .database = 1, .node = 0, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = 3000 }, .connection = connection, .nonce = id(501), .standalone = true };
    try producer.create(&source, "alice", replacement, actor, instance, try native.head(), native.nonce(), 2001, 0);
    for (0..8) |_| {
        var current = (try producer.load(&source, a, connection)).?;
        defer current.deinit();
        if (current.value.phase == .retired) break;
        try producer.advance(&source, a, "alice", current.value, instance, 2001, native.nonce(), native.port());
    }
    var rejected = (try producer.load(&source, a, connection)).?;
    defer rejected.deinit();
    try std.testing.expectEqual(.retired, rejected.value.phase);
    try std.testing.expectEqual(.CatalogGenerationChanged, rejected.value.failure.?);
}

test "SQL command producer native supervisor uses existing authenticated transport without executing abandoned SQL" {
    const Server = @import("../../http_server.zig").ApiHttpServer;
    const Forward = struct {
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, context: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            try std.testing.expect(context.setting_admin);
            try std.testing.expect(context.sql_completion == null);
            if (context.sql_completion_submission) |submitted| submitted.* = true;
            try context.ensureActive();
            return Native.call(raw, alloc, input);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/producer-supervisor", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var source = transactions.DurableSessionStore.init(a, &metadata.store);
    var native: Native = .{ .metadata = &metadata };
    try setup(&metadata, &source, true, &native);
    try native.until(&source, .idle, 2);
    const ticket = try begin(&native, &source, 100);
    _ = try execute(&source, ticket);
    var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
    defer runtime.deinit();
    var server = Server.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &source, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &native, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
    defer server.deinit();
    const boot = try server.sql_connection_admission.executionInstance(server.embedding_provider_runtime.io);
    try std.testing.expectEqualDeep(boot, try server.sql_connection_admission.executionInstance(server.embedding_provider_runtime.io));
    try std.testing.expect(!std.mem.eql(u8, &boot, &instance));
    var sql_submitted = false;
    var control: producer.NativePort = .{ .server = &server, .context = .{ .sql_completion_submission = &sql_submitted } };
    const bytes = try control.port().call(control.port().ptr, a, .{ .sql_lock_mutate = .{ .admission = .{ .nonce = native.nonce(), .head = try native.head() }, .incarnation = @splat(0x11), .standalone = true, .database = 1, .actor = actor, .backend = .{ .incarnation = @splat(0x11), .id = id(2), .fence = 1 }, .operation = .{ .begin = ticket.command } } });
    defer a.free(bytes);
    try std.testing.expect(!sql_submitted);
    for (0..32) |_| {
        if (try producer.load(&source, a, connection)) |value| {
            var owned = value;
            defer owned.deinit();
            if (owned.value.phase == .retired) break;
        } else break;
        // The supervisor interval is a scheduling policy, not part of source
        // correctness. Drive its real callback without wall-clock sleeps.
        server.sql_command_work_due_ns = 0;
        try server.runSessionMaintenanceOnce();
    }
    var retired = try nativeCut(&native, .{ .incarnation = @splat(0x11), .id = id(2), .fence = 1 }, null);
    defer retired.deinit();
    try std.testing.expectEqual(.retired, retired.value.scope.?.state);
    try std.testing.expect(native.calls < 32);
}

test "SQL command producer native providers must prove transaction-wide shared writer serialization" {
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(a, .{ .name = "command-producer-provider" });
    defer runtime.deinit();
    var unsupported = runtime;
    unsupported.write_gate = null;
    unsupported.write_serialization = .unsupported;
    var store = transactions.DurableSessionStore.initRuntime(a, &unsupported);
    const registration: authority.scopes.Registration = .{ .lease = .{ .backend = .{ .incarnation = @splat(0x11), .id = id(2), .fence = 1 }, .database = 1, .node = 0, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = 1000 }, .connection = connection, .nonce = id(3), .standalone = true };
    try std.testing.expectError(error.SqlConnectionUnavailable, producer.create(&store, "alice", registration, actor, instance, 0, id(4), 1, 0));
    try std.testing.expect((try producer.load(&store, a, connection)) == null);
    const work = try producer.scanWork(&store, a, null, 1);
    defer a.free(work.ids);
    try std.testing.expectEqual(@as(usize, 0), work.ids.len);
    // The actual runtime advertises its shared gate. Distinct facades of that
    // same namespace can coordinate the source record instead of pretending a
    // per-facade mutex serializes provider transactions.
    var supported = transactions.DurableSessionStore.initRuntime(a, &runtime);
    try std.testing.expect(supported.supportsSharedMutations());
    _ = try connections.mutate(&supported, .{ .create = .{ .id = connection, .principal = "alice", .owner_node_id = 0, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", 0, 1);
    try producer.create(&supported, "alice", registration, actor, instance, 0, id(4), 1, 0);
    try std.testing.expectEqual(.registering, try phase(&supported));
}

test "SQL command producer native idle facade handoff stages one command and cannot adopt ready or executing SQL" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/producer-idle-handoff", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var source = transactions.DurableSessionStore.init(a, &metadata.store);
    var peer = transactions.DurableSessionStore.init(a, &metadata.store);
    var native: Native = .{ .metadata = &metadata, .wire_epoch = instance, .durable_http = true };
    try setup(&metadata, &source, false, &native);
    try native.until(&source, .idle, 2);
    var idle = (try producer.load(&source, a, connection)).?;
    defer idle.deinit();
    const before = native.calls;
    const ticket = try producer.beginObserved(&peer, a, "alice", idle.value, id(500), .{ .sequence = 1, .nonce = id(600), .executor = id(601) }, @splat(9), native.nonce(), 2, native.port());
    try std.testing.expectEqual(before, native.calls); // one local CAS, no proposal yet
    try std.testing.expectError(error.SqlConnectionChanged, producer.begin(&source, "alice", idle.value, instance, .{ .sequence = 1, .nonce = id(700), .executor = id(701) }, @splat(8), try native.head(), native.nonce(), 2));
    try native.until(&source, .ready, 2);
    try std.testing.expectEqual(before + 1, native.calls);
    var ready = (try producer.load(&source, a, connection)).?;
    defer ready.deinit();
    try std.testing.expect(ready.value.registration.lease.backend.eql(idle.value.registration.lease.backend));
    try std.testing.expectEqualDeep(id(500), ready.value.instance);
    try std.testing.expectError(error.SqlConnectionBusy, producer.beginObserved(&source, a, "alice", ready.value, instance, .{ .sequence = 1, .nonce = id(700), .executor = id(701) }, @splat(8), native.nonce(), 2, native.port()));
    try std.testing.expectError(error.SqlConnectionBusy, producer.take(&source, "alice", ready.value, instance, ticket, 2));
    _ = try producer.take(&peer, "alice", ready.value, id(500), ticket, 2);
    var executing = (try producer.load(&source, a, connection)).?;
    defer executing.deinit();
    try std.testing.expectError(error.SqlConnectionBusy, producer.beginObserved(&source, a, "alice", executing.value, instance, .{ .sequence = 1, .nonce = id(700), .executor = id(701) }, @splat(8), native.nonce(), 2, native.port()));
    try std.testing.expectError(error.SqlConnectionBusy, producer.finish(&source, "alice", executing.value, instance, ticket, try native.head(), native.nonce()));
    try producer.finish(&peer, "alice", executing.value, id(500), ticket, try native.head(), native.nonce());
    try native.until(&source, .idle, 2);
    var completed = (try producer.load(&source, a, connection)).?;
    defer completed.deinit();
    const next_ticket = try producer.beginObserved(&source, a, "alice", completed.value, instance, .{ .sequence = 2, .nonce = id(700), .executor = id(701) }, @splat(8), native.nonce(), 2, native.port());
    try native.until(&source, .ready, 2);
    var next = (try producer.load(&source, a, connection)).?;
    defer next.deinit();
    try std.testing.expectEqual(@as(u64, 2), next.value.next_command);
    try std.testing.expectEqualDeep(instance, next.value.instance);
    _ = try producer.take(&source, "alice", next.value, instance, next_ticket, 2);
    var active = (try producer.load(&source, a, connection)).?;
    defer active.deinit();
    try producer.finish(&source, "alice", active.value, instance, next_ticket, try native.head(), native.nonce());
    try native.until(&source, .idle, 2);
    var local_idle = (try producer.load(&source, a, connection)).?;
    defer local_idle.deinit();
    try native.submit(local_idle.value, .{ .fence = .close });
    for (0..8) |_| {
        var observed = try native.port().snapshot(a, local_idle.value);
        defer observed.deinit();
        if (observed.value.scope.?.state == .retired) break;
        try native.submit(local_idle.value, .close_step);
    } else return error.TestUnexpectedResult;
    try std.testing.expectError(error.SqlConnectionNotFound, producer.beginObserved(&source, a, "alice", local_idle.value, instance, .{
        .sequence = local_idle.value.next_command,
        .nonce = id(800),
        .executor = id(801),
    }, @splat(8), native.nonce(), 2, native.port()));
    try std.testing.expectEqual(.idle, try phase(&source));
}

test "SQL command producer native orphaned connections retire through native fences without evaluating SQL" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/producer-orphan", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var source = transactions.DurableSessionStore.init(a, &metadata.store);
    var native: Native = .{ .metadata = &metadata };
    try setup(&metadata, &source, true, &native);
    try native.until(&source, .idle, 2);
    const ticket = try begin(&native, &source, 20);
    _ = try execute(&source, ticket);
    var executing = (try producer.load(&source, a, connection)).?;
    defer executing.deinit();
    // Simulate missing parent state during recovery. Its absence cannot become
    // an abort decision, but neither may it strand the immutable cleanup outbox.
    {
        var txn = try metadata.store.beginWriteTxn();
        errdefer txn.abort();
        try txn.delete(&try @import("../session/connection_record.zig").key(&connection));
        try txn.commit();
    }
    try producer.requestRecovery(&source, "alice", executing.value, .{});
    for (0..32) |_| {
        var current = (try producer.load(&source, a, connection)) orelse break;
        defer current.deinit();
        try producer.advance(&source, a, "alice", current.value, id(900), 2, native.nonce(), native.port());
    }
    try std.testing.expect((try producer.load(&source, a, connection)) == null);
    const work = try producer.scanWork(&source, a, null, 1);
    defer a.free(work.ids);
    try std.testing.expectEqual(@as(usize, 0), work.ids.len);
    const observed = try Native.call(&native, a, .{ .sql_lock_read = .{ .incarnation = @splat(0x11), .standalone = true, .actor = actor, .database = 1, .backend = executing.value.registration.lease.backend } });
    defer a.free(observed);
    var snapshot = try std.json.parseFromSlice(authority.Snapshot, a, observed, .{});
    defer snapshot.deinit();
    try std.testing.expectEqual(.retired, snapshot.value.scope.?.state);
    try std.testing.expectError(error.SqlConnectionNotFound, producer.take(&source, "alice", executing.value, instance, ticket, 2));
}

test "SQL command producer native closure survives a delayed renewal after its outbox was superseded" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/producer-late-renewal", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var source = transactions.DurableSessionStore.init(a, &metadata.store);
    var native: Native = .{ .metadata = &metadata };
    try setup(&metadata, &source, false, &native);
    try native.until(&source, .idle, 2);
    const ticket = try begin(&native, &source, 80);
    _ = try execute(&source, ticket);
    {
        var executing = (try producer.load(&source, a, connection)).?;
        defer executing.deinit();
        try producer.renew(&source, "alice", executing.value, instance, 3000, try native.head(), native.nonce(), 999);
    }
    var pending = (try producer.load(&source, a, connection)).?;
    defer pending.deinit();
    const renewal = pending.value.pending.?;
    try producer.requestRecovery(&source, "alice", pending.value, .{});
    try native.step(&source, instance, 999);
    try std.testing.expectEqual(.fencing, try phase(&source));
    // The old renewal RPC arrives after closure replaced its source outbox.
    const acknowledged = try Native.call(&native, a, .{ .sql_lock_mutate = renewal });
    defer a.free(acknowledged);
    var result = try std.json.parseFromSlice(?authority.outcomes.Outcome, a, acknowledged, .{});
    defer result.deinit();
    _ = try result.value.?.result();
    try native.until(&source, .retired, 999);
    var retired = (try producer.load(&source, a, connection)).?;
    defer retired.deinit();
    try std.testing.expectEqual(@as(u64, 3000), retired.value.registration.lease.expires_at_ms);
    try std.testing.expect(retired.value.recovery);
    try std.testing.expectError(error.SqlConnectionBusy, producer.take(&source, "alice", retired.value, instance, ticket, 999));
}

test "SQL command producer native retired sources preserve independent connection begin and terminal reconciliation" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |terminal| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/producer-reconcile-{any}", .{ tmp.sub_path, terminal });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var registry = transactions.SessionRegistry.init(&source);
        defer registry.deinit(a);
        var native: Native = .{ .metadata = &metadata };
        try setup(&metadata, &source, true, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 60);
        const fence = try execute(&source, ticket);
        const txn_id = id(90);
        _ = try connections.mutateWithCommand(&source, .{ .begin = .{ .id = connection, .expected_revision = 1, .txn_id = txn_id } }, "alice", 0, 2, &fence);
        if (terminal) {
            _ = try connections.mutateWithCommand(&source, .{ .bind = .{ .id = connection, .txn_id = txn_id } }, "alice", 0, 2, &fence);
            var session: transactions.Session = .{ .txn_id = txn_id, .owner_node_id = 0, .principal = try a.dupe(u8, "alice"), .connection_id = connection, .begin_timestamp = 1, .last_touched_timestamp = 1, .sync_level = .propose, .commit_body_digest = @splat(4), .commit_execution_started = true, .terminal_abort = true, .sql = .{ .database = try a.dupe(u8, "main"), .namespace = try a.dupe(u8, "public"), .isolation = .read_committed, .mode = .read_write } };
            defer session.deinit(a);
            try source.saveForTest(session, null);
        }
        {
            var executing = (try producer.load(&source, a, connection)).?;
            defer executing.deinit();
            try producer.requestRecovery(&source, "alice", executing.value, .{});
        }
        try native.until(&source, .retired, 2);
        var restored = try connections.loadReconciled(&source, &registry, a, connection, "alice", 0, 2);
        defer restored.deinit();
        try std.testing.expectEqual(.idle, restored.value.state);
        try std.testing.expect(restored.value.active_txn == null);
        _ = try connections.mutate(&source, .{ .close = connection }, "alice", 0, 2);
        try std.testing.expect((try producer.load(&source, a, connection)) == null);
    }
}

// Drive the production SQL coordinator and its exact local seal through the
// actual metadata receiver. No table transport exists: even an empty COMMIT
// must decide and release its scope, and cold maintenance must finish it.
test "SQL command producer native scoped COMMIT survives every metadata delivery boundary and cold adoption" {
    const coordinator = @import("../session/prepared_coordinator.zig");
    const Forward = struct {
        const HttpClient = @import("../../../metadata/http_client.zig").MetadataHttpClient;
        const http = @import("../../../raft/transport/http_common.zig");

        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, context: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            const native: *Native = @ptrCast(@alignCast(raw));
            if (input == .sql_prepared_read) {
                if (native.expire_recovery_read) {
                    native.expire_recovery_read = false;
                    return error.DeadlineExceeded;
                }
                return native.metadata.sqlPreparedRead(alloc, group, input.sql_prepared_read, context);
            }
            if (input == .sql_lock_read and native.route_legacy_scope_reads) {
                var client = HttpClient.init(alloc, .{ .ptr = native, .vtable = &.{ .execute = legacyScopeRead } });
                _ = client.withSettingAuthority("legacy-recovery-test-secret", "legacy-recovery-test");
                var cancellation = http.RequestCancellation.fromToken(context.cancellation);
                const read = try client.readSystemCatalog("http://legacy-metadata.invalid", input, try context.remainingTimeoutMs() orelse 5000, &cancellation);
                errdefer read.deinit(alloc);
                try std.testing.expectEqual(group, read.metadata_group_id);
                try std.testing.expectEqualDeep(@as([32]u8, @splat('1')), read.metadata_incarnation);
                return read.body;
            }
            return Native.call(raw, alloc, input);
        }
        fn legacyScopeRead(raw: *anyopaque, alloc: A, request: http.HttpRequest) !http.HttpResponse {
            const native: *Native = @ptrCast(@alignCast(raw));
            const parsed = try std.json.parseFromSlice(Call, alloc, request.body, .{});
            defer parsed.deinit();
            try std.testing.expect(parsed.value == .sql_lock_read);
            if (parsed.value.sql_lock_read.retired_connection != null) {
                native.legacy_selector_rejections += 1;
                const headers = try alloc.alloc(http.Header, 0);
                return .{ .status = 400, .headers = headers, .body = try alloc.dupe(u8, "invalid catalog request") };
            }
            native.legacy_scope_reads += 1;
            const response = try Native.call(raw, alloc, parsed.value);
            errdefer alloc.free(response);
            const headers = try alloc.alloc(http.Header, 2);
            errdefer alloc.free(headers);
            var initialized: usize = 0;
            errdefer for (headers[0..initialized]) |header| {
                alloc.free(header.name);
                alloc.free(header.value);
            };
            for (headers, [_][]const u8{ "x-antfly-catalog-metadata-group", "x-antfly-catalog-metadata-incarnation" }, [_][]const u8{ "9223372036854775809", &@as([32]u8, @splat('1')) }) |*header, name, value| {
                const owned_name = try alloc.dupe(u8, name);
                errdefer alloc.free(owned_name);
                header.* = .{ .name = owned_name, .value = try alloc.dupe(u8, value) };
                initialized += 1;
            }
            return .{ .status = 200, .headers = headers, .body = response };
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |replicated| for ([_]bool{ false, true }) |before| {
        for ([_]@TypeOf(@as(Native, undefined).failure){ null, .admit, .prepare, .commit, .handoff, .ack }, 0..) |fault, number| {
            const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/scoped-commit-{any}-{any}-{d}", .{ tmp.sub_path, replicated, before, number });
            defer a.free(path);
            var txn_id: [16]u8 = undefined;
            var operation_id: ?[16]u8 = null;
            for (0..3) |phase_index| {
                var stage: enum { open, commit, observe, reenroll, acknowledge, advance, recover, verify, delayed } = .open;
                errdefer std.debug.print("scoped COMMIT replicated={} fault={any} before={} boot={} stage={s}\n", .{ replicated, fault, before, phase_index, @tagName(stage) });
                var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
                defer metadata.deinit();
                var durable = transactions.DurableSessionStore.init(a, &metadata.store);
                var native: Native = .{ .metadata = &metadata, .replicated = replicated, .standalone = true, .index = 100 + phase_index * 1000 };
                var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
                defer runtime.deinit();
                var server = @import("../../http_server.zig").ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &durable, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &native, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
                defer server.deinit();
                var canceled: std.atomic.Value(bool) = .init(false);
                if (phase_index == 0) {
                    if (fault == .ack and before) {
                        native.block_ack = true;
                        native.cancel_on_block = &canceled;
                        native.wire_epoch = instance;
                        native.durable_http = true;
                        native.connection_expiry_ms = 3600001;
                        native.database = "default";
                    }
                    // Ordinary scoped commits also complete while the newer
                    // supersession decoder is available but inactive.
                    if (fault == null) {
                        native.route_legacy_scope_reads = true;
                        // A known active cut followed by a legacy receiver
                        // simulates a routing change between observations.
                        if (!before) native.topology_version = protocol.sql_idle_session_reenrollment_version - 1;
                    }
                    try setup(&metadata, &durable, true, &native);
                    try native.until(&durable, .idle, 2);
                    const ticket = try begin(&native, &durable, 60);
                    const fence = try execute(&durable, ticket);
                    txn_id = transactions.newSessionTxnId(0);
                    var live = try connections.load(&durable, a, connection, "alice", 0, 2);
                    defer live.deinit();
                    _ = try connections.mutateWithCommand(&durable, .{ .begin = .{ .id = connection, .expected_revision = live.value.revision, .txn_id = txn_id } }, "alice", 0, 2, &fence);
                    _ = try server.txn_sessions.beginForPrincipalWithSettingsAndId(a, .{ .sync_level = .propose, .sql = .{ .database = "default", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 0, "alice", &.{}, connection, txn_id);
                    _ = try connections.mutateWithCommand(&durable, .{ .bind = .{ .id = connection, .txn_id = txn_id } }, "alice", 0, 2, &fence);
                    var source_record = (try producer.load(&durable, a, connection)).?;
                    defer source_record.deinit();
                    try native.submit(source_record.value, .{ .bind = .{ .command = ticket.command, .transaction = txn_id } });
                    native.failure = fault;
                    native.fail_before = before;
                    var user: ?@import("../../http_server.zig").AuthenticatedIdentity = null;
                    var owner: @import("../session/session.zig").Coordinator = .{ .server = &server, .identity = &user, .context = .{ .sql_command_fence = &fence, .cancellation = .fromAtomic(&canceled) } };
                    stage = .commit;
                    const result = try @import("../session/session.zig").Coordinator.commit(&owner, .{ .principal = "alice", .database = "default", .namespace = "public" }, try fixtureMutation(&server.txn_sessions, txn_id));
                    try std.testing.expectEqualDeep(txn_id, result.reconciliation_id);
                    try std.testing.expect(result.outcome == .committed or result.outcome == .aborted or result.outcome == .unknown or (native.block_ack and result.outcome == .committed_pending));
                    if (fault == .prepare or fault == .commit) {
                        // Recovery must finish the original empty cohort while
                        // this command still owns the live connection. A cold
                        // retry is too late for the read's autocommit reply.
                        try std.testing.expect(native.failure == null);
                        try std.testing.expectEqual(@as(usize, 1), native.original_admissions);
                        try std.testing.expectEqual(.committed, result.outcome);
                    }
                    if (fault == null) {
                        try std.testing.expectEqual(.committed, result.outcome);
                        try std.testing.expect(native.legacy_scope_reads > 0);
                        if (before) {
                            try std.testing.expect(native.legacy_selector_rejections > 0);
                        } else {
                            try std.testing.expectEqual(@as(usize, 0), native.legacy_selector_rejections);
                        }
                    }
                    var durable_result = (try durable.load(txn_id)).?;
                    defer durable_result.deinit(a);
                    var seal = try std.json.parseFromSlice(transactions.ExternalPreparationSeal, a, durable_result.external_preparation.?, .{});
                    defer seal.deinit();
                    operation_id = seal.value.identity.operation_id;
                    try std.testing.expectEqual(.session_commit, seal.value.identity.kind);
                    try std.testing.expectEqual(.write, seal.value.identity.commit_sync_level);
                    try std.testing.expectEqualDeep(fence.command, seal.value.identity.lock_scope.?.command);
                    try std.testing.expectEqual(@as(usize, 0), seal.value.participants.len);
                } else {
                    var bytes = (try durable.load(txn_id)).?;
                    defer bytes.deinit(a);
                    try std.testing.expect(bytes.external_preparation != null);
                    var region = std.heap.ArenaAllocator.init(a);
                    defer region.deinit();
                    var owner: coordinator.Registry = .{ .server = &server, .context = .{}, .database_id = 1 };
                    stage = .observe;
                    var cut = try owner.snapshot(region.allocator(), .{ .operation = operation_id.? });
                    if (phase_index == 1 and fault == .ack and before) {
                        stage = .reenroll;
                        native.serial = 50000;
                        try std.testing.expectEqual(@as(usize, 1), cut.receipts.len);
                        try std.testing.expectEqual(.committed, cut.receipts[0].status);
                        try native.until(&durable, .retired, 1001);
                        var logical = try connections.loadReconciled(&durable, &server.txn_sessions, a, connection, "alice", 0, 1001);
                        defer logical.deinit();
                        try std.testing.expectEqual(.idle, logical.value.state);
                        var ingress: IngressRuntime = .{ .native = &native, .now_ms = 1001 };
                        const controller: @import("../session/command_execution.zig").Controller = .{
                            .store = &durable,
                            .connection = connection,
                            .principal = "alice",
                            .actor = actor,
                            .instance = id(991),
                            .node = 0,
                            .standalone = true,
                            .port = .{ .ptr = &ingress, .call = IngressRuntime.call },
                            .runtime = ingress.runtime(),
                        };
                        try controller.enroll(a, "default");
                        var command = try controller.take(a, @splat(42));

                        var successor = (try producer.load(&durable, a, connection)).?;
                        defer successor.deinit();
                        try native.submit(successor.value, .{ .effect = .{ .command = command.ticket.command, .effect = .{
                            .backend = command.fence.backend,
                            .sequence = 1,
                            .nonce = native.nonce(),
                            .action = .{ .try_acquire = .{ .resource = @splat(7), .mode = .{ .advisory = .exclusive }, .scope = .session } },
                        } } });
                        var before_ack = try native.port().snapshot(a, successor.value);
                        defer before_ack.deinit();
                        try std.testing.expectEqual(@as(u32, 1), before_ack.value.owner.?.resources);
                        var seal = try std.json.parseFromSlice(transactions.ExternalPreparationSeal, a, bytes.external_preparation.?, .{});
                        defer seal.deinit();
                        // An old receiver can still serve the plain read, but
                        // absence without a supersession proof must retain the receipt.
                        native.reject_retired_connection = true;
                        stage = .acknowledge;
                        const legacy_reads = native.scope_reads;
                        try std.testing.expectError(error.InvalidSqlBackendResponse, owner.acknowledgeReceipt(region.allocator(), seal.value.identity));
                        try std.testing.expectEqual(legacy_reads + 2, native.scope_reads);
                        const legacy_cut = try owner.snapshot(region.allocator(), .{ .operation = operation_id.? });
                        try std.testing.expectEqual(@as(usize, 1), legacy_cut.receipts.len);
                        native.reject_retired_connection = false;
                        const reads_before = native.scope_reads;
                        try owner.acknowledgeReceipt(region.allocator(), seal.value.identity);
                        try std.testing.expectEqual(reads_before + 1, native.scope_reads);
                        var after_ack = try native.port().snapshot(a, successor.value);
                        defer after_ack.deinit();
                        try std.testing.expectEqualDeep(before_ack.value.scope, after_ack.value.scope);
                        try std.testing.expectEqualDeep(before_ack.value.owner, after_ack.value.owner);
                        try command.finish(a);
                        cut = try owner.snapshot(region.allocator(), .{ .operation = operation_id.? });
                        try std.testing.expectEqual(@as(usize, 0), cut.receipts.len);
                    }
                    if (cut.records.len == 1 and cut.records[0].phase == .preparing) {
                        // Interrupted preparation may abort, but can never be
                        // promoted to a commit without its durable prepare cut.
                        const record = cut.records[0];
                        _ = try owner.authority().advance(&owner, region.allocator(), record, .{ .abort = try @import("../../distributed_txn.zig").commitVersion(record.identity.begin_timestamp) });
                    }
                    // Mirror a bounded maintenance pass. An expired authority
                    // read cannot decide an outcome. Reclaim the exact seal
                    // with fresh terminal flags on the next pass, including
                    // after a native ACK that outlived its local receipt.
                    const interrupt = phase_index == 1 and fault == .ack and before;
                    var interrupted = false;
                    for (0..8) |_| {
                        var cursor: ?[16]u8 = null;
                        stage = .advance;
                        coordinator.advanceWork(&server, &cursor) catch |err| switch (err) {
                            error.MetadataMutationOutcomeUnknown => {},
                            error.DeadlineExceeded => continue,
                            else => return err,
                        };
                        stage = .recover;
                        const execution = server.txn_sessions.tryAcquireCommitExecution(txn_id) orelse return error.ConcurrentRecovery;
                        defer execution.release();
                        var claimed = (try server.txn_sessions.claimPendingRecovery(a, txn_id, server.localSessionNodeId(), @import("antfly_platform").time.realtimeNs())) orelse break;
                        defer claimed.deinit(a);
                        try std.testing.expect(claimed == .external_preparation);
                        const item = claimed.external_preparation;
                        try std.testing.expectEqualDeep(txn_id, item.txn_id);
                        try std.testing.expectEqualSlices(u8, bytes.external_preparation.?, item.seal);
                        if (interrupt and !interrupted) {
                            native.expire_recovery_read = true;
                            try std.testing.expectError(error.DeadlineExceeded, coordinator.recoverSession(&server, item.txn_id, item.seal, item.prepared, item.aborted, item.committed));
                            try std.testing.expect(!native.expire_recovery_read);
                            var pending = (try durable.load(txn_id)).?;
                            defer pending.deinit(a);
                            try std.testing.expect(!pending.external_receipt_acknowledged);
                            try std.testing.expectEqualSlices(u8, item.seal, pending.external_preparation.?);
                            interrupted = true;
                            continue;
                        }
                        coordinator.recoverSession(&server, item.txn_id, item.seal, item.prepared, item.aborted, item.committed) catch |err| switch (err) {
                            error.MetadataMutationOutcomeUnknown, error.DeadlineExceeded => {},
                            else => return err,
                        };
                    }
                    stage = .verify;
                    try std.testing.expectEqual(interrupt, interrupted);
                    var terminal = (try durable.load(txn_id)).?;
                    defer terminal.deinit(a);
                    try std.testing.expect(terminal.terminal_abort or terminal.terminal_commit != null);
                    try std.testing.expect(terminal.external_receipt_acknowledged);
                    try std.testing.expect(terminal.execution_plan == null);
                    // A second worker may still deliver a claim captured
                    // before settlement. Exercise that delay separately from
                    // the normal, freshly claimed maintenance passes.
                    stage = .delayed;
                    coordinator.recoverSession(&server, txn_id, bytes.external_preparation.?, bytes.external_preparation_prepared, bytes.terminal_abort, bytes.terminal_commit != null) catch |err| switch (err) {
                        error.MetadataMutationOutcomeUnknown => {},
                        else => return err,
                    };
                    var replayed = (try durable.load(txn_id)).?;
                    defer replayed.deinit(a);
                    try std.testing.expect(replayed.external_receipt_acknowledged);
                    try std.testing.expect(replayed.execution_plan == null);
                    try std.testing.expectEqual(terminal.terminal_abort, replayed.terminal_abort);
                    try std.testing.expectEqualDeep(terminal.terminal_commit, replayed.terminal_commit);
                    try std.testing.expectEqualSlices(u8, bytes.external_preparation.?, replayed.external_preparation.?);
                    cut = try owner.snapshot(region.allocator(), .{ .operation = operation_id.? });
                    try std.testing.expectEqual(@as(usize, 0), cut.records.len);
                    try std.testing.expectEqual(@as(usize, 0), cut.receipts.len);
                }
            }
        }
    };
}

test "SQL command producer native scoped rollback retains its durable abort and releases only transaction locks" {
    const Coordinator = @import("../session/session.zig").Coordinator;
    const Adapter = @import("../session/session.zig").Adapter;
    const prepared = @import("../session/prepared_coordinator.zig");
    const Forward = struct {
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, _: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            return Native.call(raw, alloc, input);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for (0..4) |mode| {
        const failed = mode & 1 != 0;
        const rejected = mode & 2 != 0;
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/scoped-rollback-{d}", .{ tmp.sub_path, mode });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var durable = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .standalone = true, .expiry_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms + 60000, .database = "default" };
        try setup(&metadata, &durable, true, &native);
        try native.until(&durable, .idle, 2);
        const ticket = try begin(&native, &durable, 60);
        const fence = try execute(&durable, ticket);
        var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
        defer runtime.deinit();
        var server = @import("../../http_server.zig").ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &durable, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &native, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
        defer server.deinit();
        var user: ?@import("../../http_server.zig").AuthenticatedIdentity = null;
        var coordinator: Coordinator = .{ .server = &server, .identity = &user, .context = .{ .sql_command_fence = &fence } };
        var adapter: Adapter = .{ .alloc = a, .registry = &server.txn_sessions, .node_id = 0, .commit_context = &coordinator, .commit_fn = Coordinator.commit, .rollback_fn = Coordinator.rollback, .connection_id = connection, .connection_revision = 1, .command_fence = &fence };
        const scope: local.sql_session.Scope = .{ .principal = "alice", .database = "default", .namespace = "public" };
        const transaction = try adapter.owner().vtable.begin(&adapter, scope, .{ .isolation = .read_committed });
        var source = (try producer.load(&durable, a, connection)).?;
        defer source.deinit();
        try native.submit(source.value, .{ .bind = .{ .command = ticket.command, .transaction = transaction.id } });
        try native.submit(source.value, .{ .effect = .{ .command = ticket.command, .effect = .{ .backend = fence.backend, .sequence = 1, .nonce = id(71), .action = .{ .try_acquire = .{ .resource = @splat(7), .mode = .{ .advisory = .exclusive }, .scope = .session } } } } });
        try native.submit(source.value, .{ .effect = .{ .command = ticket.command, .effect = .{ .backend = fence.backend, .sequence = 2, .nonce = id(72), .action = .{ .try_acquire = .{ .resource = @splat(8), .mode = .{ .advisory = .exclusive }, .scope = .{ .transaction = .{ .id = transaction.id, .subtransaction = 0 } } } } } } });
        if (failed) try server.txn_sessions.setSqlFailed(a, try server.txn_sessions.mutation(a, transaction.id, server.localSessionNodeId()), true);
        // A release may reuse this quantum's directory, never one belonging
        // to another admission head, lease, or metadata incarnation.
        {
            const locks = @import("../session/data_locks.zig");
            var seen = try native.port().snapshot(a, source.value);
            defer seen.deinit();
            const prior_reads = native.lock_reads;
            var release: authority.Request = .{
                .admission = .{ .nonce = id(73), .head = seen.value.head },
                .incarnation = seen.value.incarnation,
                .standalone = seen.value.standalone,
                .actor = actor,
                .database = 1,
                .backend = fence.backend,
                .operation = .{ .release = seen.value.scope.?.transaction.? },
            };
            try std.testing.expect(try locks.beforeScopeRelease(&server, a, .{}, release, &seen.value));
            release.admission.head += 1;
            try std.testing.expectError(error.CatalogGenerationChanged, locks.beforeScopeRelease(&server, a, .{}, release, &seen.value));
            release.admission.head -= 1;
            release.database += 1;
            try std.testing.expectError(error.CatalogGenerationChanged, locks.beforeScopeRelease(&server, a, .{}, release, &seen.value));
            release.database -= 1;
            release.incarnation[0] ^= 1;
            try std.testing.expectError(error.CatalogGenerationChanged, locks.beforeScopeRelease(&server, a, .{}, release, &seen.value));
            try std.testing.expectEqual(prior_reads, native.lock_reads);
        }
        if (rejected) {
            native.failure = .admit;
            native.fail_before = true;
            native.block_cancel = true;
            try std.testing.expectError(error.SqlTransactionOutcomeUnknown, adapter.owner().vtable.rollback(&adapter, scope, transaction.id));
            var pending = (try durable.load(transaction.id)).?;
            defer pending.deinit(a);
            var seal = try std.json.parseFromSlice(transactions.ExternalPreparationSeal, a, pending.external_preparation.?, .{});
            defer seal.deinit();
            // Absence while this purpose can still arrive is NOT an abort
            // proof. The real native receiver must reject early lock release.
            try std.testing.expectError(error.CatalogPublicationProofPending, native.submit(source.value, .{ .release_unadmitted = try seal.value.admissionRequest() }));
            if (failed) {
                // Evict the admission window using definite rejected controls.
                // A lost cancellation ACK cannot strand cleanup after churn.
                for (0..authority.outcomes.retained + 1) |_| try std.testing.expectError(error.CatalogGenerationChanged, native.submit(source.value, .{ .bind = .{ .command = ticket.command, .transaction = id(999) } }));
            }
            native.block_cancel = false;
        } else {
            // Successful rollback now drains its exact completion before
            // returning. Inject the lost release request/reply before that
            // synchronous drain, rather than after cleanup already finished.
            native.before = failed;
            native.after = !failed;
            try adapter.owner().vtable.rollback(&adapter, scope, transaction.id);
        }
        var finishing = (try producer.load(&durable, a, connection)).?;
        defer finishing.deinit();
        try producer.finish(&durable, "alice", finishing.value, instance, ticket, try native.head(), native.nonce());
        try native.step(&durable, instance, 3);
        var waiting = (try producer.load(&durable, a, connection)).?;
        defer waiting.deinit();
        try std.testing.expectEqual(if (rejected) producer.Phase.finishing else producer.Phase.idle, waiting.value.phase);
        try std.testing.expect(!waiting.value.recovery);
        if (!rejected) {
            // Do not run prepared-job maintenance. The source's own decision-
            // gated outbox must release this transaction and admit the next
            // command, including a lost release request/reply.
            try std.testing.expect(!native.before and !native.after);
            for (0..64) |_| {
                if (try phase(&durable) == .idle) break;
                native.step(&durable, instance, 3) catch |err| switch (err) {
                    error.MetadataMutationOutcomeUnknown => {},
                    else => return err,
                };
            }
            try std.testing.expectEqual(producer.Phase.idle, try phase(&durable));
        }
        // The SQL outcome is terminal before ACK/reclamation; bounded native
        // cleanup can continue independently and must preserve session grants.
        for (0..8) |_| {
            var current = (try durable.load(transaction.id)).?;
            defer current.deinit(a);
            prepared.recoverSession(&server, transaction.id, current.external_preparation.?, current.external_preparation_prepared, current.terminal_abort, current.terminal_commit != null) catch |err| switch (err) {
                error.MetadataMutationOutcomeUnknown => {},
                else => return err,
            };
            var reconciled = try connections.loadReconciled(&durable, &server.txn_sessions, a, connection, "alice", 0, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
            reconciled.deinit();
            var cursor: ?[16]u8 = null;
            prepared.advanceWork(&server, &cursor) catch |err| switch (err) {
                error.MetadataMutationOutcomeUnknown => {},
                else => return err,
            };
        }
        var terminal = (try durable.load(transaction.id)).?;
        defer terminal.deinit(a);
        try std.testing.expect(terminal.terminal_abort);
        try std.testing.expect(terminal.external_preparation != null);
        try std.testing.expect(terminal.execution_plan == null);
        var read = try metadata.store.beginReadTxn();
        defer read.abort();
        const ns: authority.scopes.ledger.Namespace = .{ .home = .metadata, .group = group, .incarnation = fence.backend.incarnation };
        const lock_owner = (try authority.scopes.ledger.readOwner(a, &read, ns, fence.backend)).?;
        try std.testing.expectEqual(@as(u32, 1), lock_owner.resources);
        try std.testing.expectEqual(@as(u32, 0), lock_owner.transaction_resources);
        try std.testing.expect(lock_owner.transaction == null);
        const native_scope = (try authority.scopes.read(a, &read, ns, fence.backend)).?;
        try std.testing.expect(native_scope.transaction == null);
        try std.testing.expectEqual(.active, native_scope.state);
        var reusable = try connections.load(&durable, a, connection, "alice", 0, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
        defer reusable.deinit();
        try std.testing.expectEqual(.idle, reusable.value.state);
        // Source admission advances only after the native decision released
        // the command. It must preserve the backend and its session grants.
        try native.until(&durable, .idle, 3);
    }
}

fn advisoryFrame(source: *transactions.DurableSessionStore, fence: authority.scopes.CommandFence) @import("../session/advisory_execution.zig").Frame {
    return .{ .source = source, .connection = connection, .principal = "alice", .instance = instance, .fence = fence, .actor = actor };
}
fn finishBody(native: *Native, source: *transactions.DurableSessionStore, ticket: producer.Ticket) !void {
    var owned = (try producer.load(source, a, connection)).?;
    defer owned.deinit();
    try producer.finish(source, "alice", owned.value, instance, ticket, try native.head(), native.nonce());
}
fn finishMachine(native: *Native, machine: *@import("../session/advisory_execution.zig").Machine) !local.sql_scalar.Datum {
    for (0..128) |_| {
        const progress = machine.step(a, native.port(), 2, native.nonce()) catch |err| switch (err) {
            error.MetadataMutationOutcomeUnknown => continue,
            else => return err,
        };
        if (progress == .complete) return machine.value.?;
    }
    return error.AdvisoryMachineDidNotConverge;
}
fn nativeCut(native: *Native, backend: authority.locks.Backend, effect: ?authority.scopes.ledger.Effect) !std.json.Parsed(authority.Snapshot) {
    const bytes = try Native.call(native, a, .{ .sql_lock_read = .{ .incarnation = backend.incarnation, .standalone = native.standalone, .actor = actor, .database = 1, .backend = backend, .effect = effect } });
    defer a.free(bytes);
    return std.json.parseFromSlice(authority.Snapshot, a, bytes, .{ .allocate = .alloc_always });
}

test "SQL command producer native advisory effect delivery is exact across cold lost replies and key spaces" {
    const advisory = @import("../session/advisory_execution.zig");
    const Datum = local.sql_scalar.Datum;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/advisory-driver-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 20);
        const fence = try execute(&source, ticket);
        var acquire = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_try_advisory_lock, &.{Datum.json(.{ .integer = -42 })}, null, native.nonce());
        native.after = true;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, acquire.step(a, native.port(), 2, native.nonce()));
        const exact = acquire.effect.?;
        metadata.deinit();
        metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        source = transactions.DurableSessionStore.init(a, &metadata.store);
        try std.testing.expect((try finishMachine(&native, &acquire)).value.bool);
        try std.testing.expect(std.meta.eql(exact, acquire.effect.?));
        const issued = native.calls;
        try std.testing.expectEqual(advisory.Machine.Progress.complete, try acquire.step(a, native.port(), 2, native.nonce()));
        try std.testing.expectEqual(issued, native.calls);
        var unlock = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_unlock, &.{Datum.json(.{ .integer = -42 })}, null, native.nonce());
        try std.testing.expect((try finishMachine(&native, &unlock)).value.bool);
        var again = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_unlock, &.{Datum.json(.{ .integer = -42 })}, null, native.nonce());
        try std.testing.expect(!(try finishMachine(&native, &again)).value.bool);
        var pair = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_lock_shared, &.{ Datum.json(.{ .integer = -1 }), Datum.json(.{ .integer = -42 }) }, null, native.nonce());
        try std.testing.expect((try finishMachine(&native, &pair)).isVoid());
        try finishBody(&native, &source, ticket);
        try native.until(&source, .idle, 2);
        // A stale SQL execution cannot issue another grant after its native
        // command has completed, even when the exact backend remains alive.
        var stale = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_lock, &.{Datum.json(.{ .integer = 99 })}, null, native.nonce());
        try std.testing.expectError(error.SqlConnectionBusy, stale.step(a, native.port(), 2, native.nonce()));
        var cut = try nativeCut(&native, fence.backend, pair.effect);
        defer cut.deinit();
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.resources);
        try std.testing.expectEqual(authority.scopes.ledger.Outcome.granted, cut.value.receipt.?.outcome);
    };
}

test "SQL command producer native completion cancels abandoned waiter across cold replies preserving prior session grants" {
    const advisory = @import("../session/advisory_execution.zig");
    const Datum = local.sql_scalar.Datum;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/advisory-finish-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 20);
        const fence = try execute(&source, ticket);
        var owned = (try producer.load(&source, a, connection)).?;
        const baseline = owned.value;
        var holder = baseline;
        holder.registration.connection = @splat('b');
        holder.registration.lease.backend.id = id(50);
        holder.registration.nonce = id(51);
        const holder_command: authority.scopes.Command = .{ .sequence = 1, .nonce = id(52), .executor = id(53) };
        try native.submit(holder, .{ .register = holder.registration });
        try native.submit(holder, .{ .begin = holder_command });
        const held_resource = try authority.locks.advisoryResource(fence.backend.incarnation, 1, .{ .single = 42 });
        try native.submit(holder, .{ .effect = .{ .command = holder_command, .effect = .{ .backend = holder.registration.lease.backend, .sequence = 1, .nonce = id(54), .action = .{ .try_acquire = .{ .resource = held_resource, .mode = .{ .advisory = .exclusive }, .scope = .session } } } } });
        owned.deinit();
        var prior = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_lock, &.{Datum.json(.{ .integer = 13 })}, null, native.nonce());
        _ = try finishMachine(&native, &prior);
        var queued = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_lock, &.{Datum.json(.{ .integer = 42 })}, null, native.nonce());
        _ = try queued.step(a, native.port(), 2, native.nonce());
        {
            var cut = try nativeCut(&native, fence.backend, queued.effect);
            defer cut.deinit();
            try std.testing.expect(cut.value.owner.?.waiting != null);
            var active = (try producer.load(&source, a, connection)).?;
            defer active.deinit();
            try std.testing.expectError(error.SqlConnectionBusy, producer.observeControlPlan(a, active.value, instance, null, 2, native.nonce(), native.port()));
            const before = native.lock_reads;
            const control = try producer.observeFailureControl(a, active.value, instance, id(72), 2, native.nonce(), native.port());
            try std.testing.expectEqual(before + 1, native.lock_reads);
            try std.testing.expect(control == .cancel);
            try std.testing.expectEqual(cut.value.head, control.cancel.admission.head);
            try std.testing.expectEqualDeep(cut.value.owner.?.waiting.?, control.cancel.operation.cancel.effect);
            try std.testing.expectEqualDeep(ticket.command, control.cancel.operation.cancel.command);
        }
        try finishBody(&native, &source, ticket);
        // Lose one completion-control reply after native publication. Reopen
        // between every quantum; only native control, never SQL, resumes.
        native.after = true;
        for (0..32) |_| {
            if (try phase(&source) == .idle) break;
            native.step(&source, instance, 2) catch |err| switch (err) {
                error.MetadataMutationOutcomeUnknown => {},
                else => return err,
            };
            metadata.deinit();
            metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
            source = transactions.DurableSessionStore.init(a, &metadata.store);
        }
        try std.testing.expectEqual(producer.Phase.idle, try phase(&source));
        var cut = try nativeCut(&native, fence.backend, queued.effect);
        defer cut.deinit();
        try std.testing.expectEqual(authority.scopes.ledger.Outcome.cancelled, cut.value.receipt.?.outcome);
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.resources);
        try std.testing.expect(cut.value.owner.?.waiting == null and cut.value.owner.?.job == null);
        try std.testing.expectEqual(@as(@TypeOf(cut.value.scope.?.state), .active), cut.value.scope.?.state);
        try std.testing.expect(std.meta.eql(@as(?authority.scopes.Command, ticket.command), cut.value.scope.?.completed));
    };
}

test "SQL command producer native advisory SQL pipeline uses real receipts and bound transaction scope" {
    const advisory = @import("../session/advisory_execution.zig");
    const Hooks = struct {
        native: *Native,
        binds: usize = 0,
        transactions: usize = 0,
        pauses: usize = 0,
        checks: usize = 0,
        fn call(raw: *anyopaque, allocator: A, input: Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (input == .sql_lock_mutate) switch (input.sql_lock_mutate.operation) {
                .bind => self.binds += 1,
                .effect => |effect| switch (effect.effect.action) {
                    .acquire, .try_acquire => |acquire| if (acquire.scope == .transaction) {
                        try std.testing.expectEqual(@as(u64, 7), acquire.scope.transaction.subtransaction);
                        self.transactions += 1;
                    },
                    else => {},
                },
                else => {},
            };
            return Native.call(self.native, allocator, input);
        }
        fn now(_: *anyopaque) u64 {
            return 2;
        }
        fn nonce(raw: *anyopaque) ![16]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.native.nonce();
        }
        fn active(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.checks += 1;
            if (self.checks > 1024) return error.AdvisoryMachineDidNotConverge;
        }
        fn pause(raw: *anyopaque, _: u32) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.pauses += 1;
        }
        fn checkpoint(_: *anyopaque) !void {}
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/advisory-sql-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 20);
        const fence = try execute(&source, ticket);
        var hooks: Hooks = .{ .native = &native };
        var owner: advisory.Owner = .{
            .frame = advisoryFrame(&source, fence),
            .port = .{ .ptr = &hooks, .call = Hooks.call },
            .runtime = .{ .ptr = &hooks, .now_ms = Hooks.now, .nonce = Hooks.nonce, .active = Hooks.active, .pause = Hooks.pause },
            .transaction = .{ .id = id(60), .subtransaction = 7 },
        };
        const backend: local.sql_catalog.Backend = .{ .ptr = &hooks, .advisory_provider = owner.provider(), .vtable = &.{ .resolve = undefined, .scan = undefined, .mutate = undefined, .checkpoint = Hooks.checkpoint } };
        var compiled = try local.sql_compiler.compile(a, "SELECT pg_try_advisory_xact_lock(42) AS x, pg_advisory_lock(13) AS s, pg_advisory_unlock(999) AS u, pg_advisory_unlock_all() AS a", .{});
        defer compiled.deinit();
        native.after = true; // Lose the exact transaction-bind reply.
        var result = try local.sql_runtime.execute(a, backend, &compiled, &.{}, .{ .native_result = true });
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), hooks.binds);
        try std.testing.expectEqual(@as(usize, 1), hooks.transactions);
        try std.testing.expect(hooks.pauses > 0);
        const row = result.output.native_rows.?[0];
        try std.testing.expect(row[0].value.bool and row[1].isVoid() and !row[2].value.bool and row[3].isVoid());
        var cut = try nativeCut(&native, fence.backend, null);
        defer cut.deinit();
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.resources);
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.transaction_resources);
        try std.testing.expectEqualSlices(u8, &id(60), &cut.value.scope.?.transaction.?.id);
        try finishBody(&native, &source, ticket);
        try native.until(&source, .idle, 2);
    };
}

test "SQL command producer native completion finishes abandoned unlock all quanta without releasing transaction grants" {
    const advisory = @import("../session/advisory_execution.zig");
    const Datum = local.sql_scalar.Datum;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/advisory-unlock-all-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 20);
        const fence = try execute(&source, ticket);
        for (1..5) |key_| {
            var acquire = try advisory.Machine.init(advisoryFrame(&source, fence), if (key_ == 4) .pg_advisory_xact_lock else .pg_advisory_lock, &.{Datum.json(.{ .integer = @intCast(key_) })}, .{ .id = id(60), .subtransaction = 7 }, native.nonce());
            _ = try finishMachine(&native, &acquire);
        }
        var release = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_unlock_all, &.{}, null, native.nonce());
        _ = try release.step(a, native.port(), 2, native.nonce());
        {
            var cut = try nativeCut(&native, fence.backend, release.effect);
            defer cut.deinit();
            try std.testing.expect(cut.value.owner.?.job != null);
        }
        try finishBody(&native, &source, ticket);
        native.after = true;
        for (0..64) |_| {
            if (try phase(&source) == .idle) break;
            native.step(&source, instance, 2) catch |err| switch (err) {
                error.MetadataMutationOutcomeUnknown => {},
                else => return err,
            };
            metadata.deinit();
            metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
            source = transactions.DurableSessionStore.init(a, &metadata.store);
        }
        try std.testing.expectEqual(producer.Phase.idle, try phase(&source));
        var cut = try nativeCut(&native, fence.backend, release.effect);
        defer cut.deinit();
        try std.testing.expectEqual(authority.scopes.ledger.Outcome.completed, cut.value.receipt.?.outcome);
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.resources);
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.transaction_resources);
        try std.testing.expect(cut.value.owner.?.job == null and cut.value.owner.?.waiting == null);
    };
}

// These helpers use the same durable connection and producer contracts for a
// second SQL executor; the lock graph remains the actual metadata graph.
fn driveConnection(native: *Native, source: *transactions.DurableSessionStore, key: [32]u8, want: producer.Phase) !void {
    for (0..128) |_| {
        var owned = (try producer.load(source, a, key)).?;
        defer owned.deinit();
        if (owned.value.phase == want) return;
        try producer.advance(source, a, "alice", owned.value, instance, 2, native.nonce(), native.port());
    }
    return error.CommandProducerDidNotConverge;
}
fn beginConnection(native: *Native, source: *transactions.DurableSessionStore, key: [32]u8) !@import("../session/advisory_execution.zig").Frame {
    var owned = (try producer.load(source, a, key)).?;
    const ticket = try producer.begin(source, "alice", owned.value, instance, .{ .sequence = owned.value.next_command, .nonce = native.nonce(), .executor = native.nonce() }, @splat(8), try native.head(), native.nonce(), 2);
    owned.deinit();
    try driveConnection(native, source, key, .ready);
    owned = (try producer.load(source, a, key)).?;
    defer owned.deinit();
    const fence = try producer.take(source, "alice", owned.value, instance, ticket, 2);
    return .{ .source = source, .connection = key, .principal = "alice", .instance = instance, .fence = fence, .actor = actor };
}

test "SQL command producer native advisory contention avoids journal churn and hard deadlocks retain earlier grants" {
    const advisory = @import("../session/advisory_execution.zig");
    const Datum = local.sql_scalar.Datum;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/advisory-deadlock-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        const key_b: [32]u8 = @splat('b');
        {
            var owned = (try producer.load(&source, a, connection)).?;
            defer owned.deinit();
            var registration = owned.value.registration;
            registration.connection = key_b;
            registration.lease.backend.id = id(50);
            registration.nonce = native.nonce();
            _ = try connections.mutate(&source, .{ .create = .{ .id = key_b, .principal = "alice", .owner_node_id = registration.lease.node, .expires_at_ms = 1000, .database = "main", .namespace = "public" } }, "alice", registration.lease.node, 1);
            try producer.create(&source, "alice", registration, actor, instance, try native.head(), native.nonce(), 1, 0);
        }
        try driveConnection(&native, &source, key_b, .idle);
        const frame_a = try beginConnection(&native, &source, connection);
        var frame_b = try beginConnection(&native, &source, key_b);
        var first = try advisory.Machine.init(frame_a, .pg_advisory_lock, &.{Datum.json(.{ .integer = 1 })}, null, native.nonce());
        const before_apply = native.calls;
        const before_outcome = native.outcome_reads;
        const before_read = native.scope_reads;
        try std.testing.expectEqual(advisory.Machine.Progress.complete, try first.step(a, native.port(), 2, native.nonce()));
        // An uncontended grant returns its exact receipt in the accepting RPC:
        // one observation, one apply, no guaranteed-empty outcome lookup.
        try std.testing.expectEqual(before_apply + 1, native.calls);
        try std.testing.expectEqual(before_read + 1, native.scope_reads);
        try std.testing.expectEqual(before_outcome, native.outcome_reads);
        var second = try advisory.Machine.init(frame_b, .pg_advisory_lock, &.{Datum.json(.{ .integer = 2 })}, null, native.nonce());
        _ = try finishMachine(&native, &second);
        var waiter = try advisory.Machine.init(frame_a, .pg_advisory_lock, &.{Datum.json(.{ .integer = 2 })}, null, native.nonce());
        try std.testing.expectEqual(advisory.Machine.Progress.waiting, try waiter.step(a, native.port(), 2, native.nonce()));
        const queued_head = try native.head();
        const queued_applies = native.calls;
        for (0..64) |_| try std.testing.expectEqual(advisory.Machine.Progress.waiting, try waiter.step(a, native.port(), 2, native.nonce()));
        try std.testing.expectEqual(queued_applies, native.calls);
        try std.testing.expectEqual(queued_head, try native.head());
        var cycle = try advisory.Machine.init(frame_b, .pg_advisory_lock, &.{Datum.json(.{ .integer = 1 })}, null, native.nonce());
        try std.testing.expectError(error.SqlDeadlockDetected, finishMachine(&native, &cycle));
        {
            var cut = try nativeCut(&native, frame_b.fence.backend, cycle.effect);
            defer cut.deinit();
            try std.testing.expectEqual(authority.scopes.ledger.Outcome.deadlocked, cut.value.receipt.?.outcome);
            try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.resources);
            try std.testing.expect(cut.value.owner.?.waiting == null);
        }
        // Failed statement completion preserves session locks; a subsequent
        // command releases the conflict and the original waiter wakes.
        {
            var owned = (try producer.load(&source, a, key_b)).?;
            defer owned.deinit();
            try producer.finish(&source, "alice", owned.value, instance, owned.value.ticket.?, try native.head(), native.nonce());
        }
        try driveConnection(&native, &source, key_b, .idle);
        frame_b = try beginConnection(&native, &source, key_b);
        var unlock = try advisory.Machine.init(frame_b, .pg_advisory_unlock, &.{Datum.json(.{ .integer = 2 })}, null, native.nonce());
        try std.testing.expect((try finishMachine(&native, &unlock)).value.bool);
        try std.testing.expect((try finishMachine(&native, &waiter)).isVoid());
        var cut = try nativeCut(&native, frame_a.fence.backend, waiter.effect);
        defer cut.deinit();
        try std.testing.expectEqual(@as(u32, 2), cut.value.owner.?.resources);
        try std.testing.expectEqual(authority.scopes.ledger.Outcome.granted, cut.value.receipt.?.outcome);
    };
}

test "SQL command producer native advisory complete overload matrix retains scopes through uncertain delivery" {
    const advisory = @import("../session/advisory_execution.zig");
    const Datum = local.sql_scalar.Datum;
    const functions = [_]local.sql_advisory_effects.Function{
        .pg_advisory_lock,          .pg_advisory_lock_shared,
        .pg_try_advisory_lock,      .pg_try_advisory_lock_shared,
        .pg_advisory_unlock,        .pg_advisory_unlock_shared,
        .pg_advisory_xact_lock,     .pg_advisory_xact_lock_shared,
        .pg_try_advisory_xact_lock, .pg_try_advisory_xact_lock_shared,
        .pg_advisory_unlock_all,
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/advisory-overloads-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 20);
        const frame = advisoryFrame(&source, try execute(&source, ticket));
        for (functions, 0..) |function, ordinal| for (1..3) |arity| {
            if (function == .pg_advisory_unlock_all and arity == 2) continue;
            const args = [_]Datum{ Datum.json(.{ .integer = -2147483648 }), Datum.json(.{ .integer = @intCast(ordinal) }) };
            // Separate resources for each overload/function; two-int keys and
            // bigint keys intentionally share numeric inputs without aliasing.
            const single = [_]Datum{Datum.json(.{ .integer = std.math.minInt(i64) + @as(i64, @intCast(ordinal)) })};
            const actual: []const Datum = if (function == .pg_advisory_unlock_all) &.{} else if (arity == 1) &single else &args;
            if (function.unlocks()) {
                var held = try advisory.Machine.init(frame, if (function.shared()) .pg_advisory_lock_shared else .pg_advisory_lock, actual, null, native.nonce());
                _ = try finishMachine(&native, &held);
            }
            var machine = try advisory.Machine.init(frame, function, actual, .{ .id = id(60), .subtransaction = 7 }, native.nonce());
            // Alternate uncertainty before and after native acceptance. The
            // exact effect remains stable; SQL is never evaluated again.
            native.before = arity == 1;
            native.after = arity == 2;
            const value = try finishMachine(&native, &machine);
            if (function.booleanResult()) try std.testing.expect(value.value.bool) else try std.testing.expect(value.isVoid());
            if (function.unlocks()) {
                var empty = try advisory.Machine.init(frame, function, actual, null, native.nonce());
                try std.testing.expect(!(try finishMachine(&native, &empty)).value.bool);
            }
        };
        var cut = try nativeCut(&native, frame.fence.backend, null);
        defer cut.deinit();
        try std.testing.expectEqual(@as(u32, 8), cut.value.owner.?.transaction_resources);
        try std.testing.expectEqual(@as(u32, 8), cut.value.owner.?.resources);
        try std.testing.expect(cut.value.owner.?.job == null and cut.value.owner.?.waiting == null);
        const writes = native.calls;
        var wrong_txn = try advisory.Machine.init(frame, .pg_advisory_xact_lock, &.{Datum.json(.{ .integer = 99 })}, .{ .id = id(61), .subtransaction = 0 }, native.nonce());
        try std.testing.expectError(error.InvalidLockScope, wrong_txn.step(a, native.port(), 2, native.nonce()));
        try std.testing.expectError(error.SqlNumericOutOfRange, advisory.Machine.init(frame, .pg_advisory_lock, &.{ Datum.json(.{ .integer = 2147483648 }), Datum.json(.{ .integer = 0 }) }, null, native.nonce()));
        try std.testing.expectError(error.SqlTypeMismatch, advisory.Machine.init(frame, .pg_advisory_lock, &.{Datum.voidValue()}, null, native.nonce()));
        try std.testing.expectError(error.SqlTransactionNotActive, advisory.Machine.init(frame, .pg_advisory_xact_lock, &.{Datum.json(.{ .integer = 1 })}, null, native.nonce()));
        try std.testing.expectEqual(writes, native.calls);
    };
}

test "SQL command producer native transaction savepoint projection retains monotone identities across cold rollback and release" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/advisory-savepoints", .{tmp.sub_path});
    defer a.free(path);
    var txn_id: [16]u8 = undefined;
    const expected = [_]u64{ 0, 1, 2, 1, 3, 1, 0, 4 };
    for (expected, 0..) |want, pass| {
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var registry = transactions.SessionRegistry.init(&source);
        defer registry.deinit(a);
        if (pass == 0) {
            txn_id = (try registry.beginForPrincipal(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, 9, "alice")).txn_id;
        } else {
            // Exercise the cold projection before a mutation loads the session
            // into the facade, then verify its hot projection after mutation.
            var prior = (try registry.getSqlState(a, txn_id)).?;
            defer prior.deinit(a);
            try std.testing.expectEqual(expected[pass - 1], prior.current_subtransaction);
            if (pass == 3 or pass == 4 or pass == 5) {
                source.fail_writes_for_test = true;
                switch (pass) {
                    3 => try std.testing.expectError(error.InjectedSessionStoreFailure, registry.rollbackToSavepoint(a, try registry.mutation(a, txn_id, ((try registry.readInfo(txn_id)).?).version.owner), 1)),
                    4 => try std.testing.expectError(error.InjectedSessionStoreFailure, registry.createNamedSavepoint(a, try registry.mutation(a, txn_id, ((try registry.readInfo(txn_id)).?).version.owner), "failed")),
                    5 => try std.testing.expectError(error.InjectedSessionStoreFailure, registry.releaseNamedSavepoint(a, try registry.mutation(a, txn_id, ((try registry.readInfo(txn_id)).?).version.owner), "point")),
                    else => unreachable,
                }
                source.fail_writes_for_test = false;
                var unchanged = (try registry.getSqlState(a, txn_id)).?;
                defer unchanged.deinit(a);
                try std.testing.expectEqual(expected[pass - 1], unchanged.current_subtransaction);
            }
            switch (pass) {
                1, 2, 4, 7 => _ = (try registry.createNamedSavepoint(a, try registry.mutation(a, txn_id, ((try registry.readInfo(txn_id)).?).version.owner), "point")).?,
                3 => _ = (try registry.rollbackToSavepoint(a, try registry.mutation(a, txn_id, ((try registry.readInfo(txn_id)).?).version.owner), 1)).?,
                5 => _ = (try registry.releaseNamedSavepoint(a, try registry.mutation(a, txn_id, ((try registry.readInfo(txn_id)).?).version.owner), "point")).?,
                6 => _ = (try registry.releaseSavepoint(a, try registry.mutation(a, txn_id, ((try registry.readInfo(txn_id)).?).version.owner), 1)).?,
                else => unreachable,
            }
        }
        var state = (try registry.getSqlState(a, txn_id)).?;
        defer state.deinit(a);
        try std.testing.expectEqual(want, state.current_subtransaction);
    }
}

const OwnedControlPlan = struct {
    owned: std.json.Parsed(producer.Record),
    value: producer.ControlPlan,
    fn deinit(self: *@This()) void {
        self.owned.deinit();
    }
};
fn savepointPlan(native: *Native, source: *transactions.DurableSessionStore, txn: [16]u8) !OwnedControlPlan {
    var owned = (try producer.load(source, a, connection)).?;
    errdefer owned.deinit();
    return .{ .value = try producer.observeControlPlan(a, owned.value, instance, txn, 2, native.nonce(), native.port()), .owned = owned };
}
fn attachedTransaction(native: *Native, source: *transactions.DurableSessionStore, registry: *transactions.SessionRegistry, fence: authority.scopes.CommandFence) ![16]u8 {
    const node: u64 = if (native.standalone) 0 else 9;
    var live = try connections.load(source, a, connection, "alice", node, 2);
    defer live.deinit();
    const txn = id(60);
    _ = try connections.mutateWithCommand(source, .{ .begin = .{ .id = connection, .expected_revision = live.value.revision, .txn_id = txn } }, "alice", node, 2, &fence);
    _ = try registry.beginForPrincipalWithSettingsAndId(a, .{ .sql = .{ .database = "main", .namespace = "public", .isolation = .read_committed, .mode = .read_write } }, node, "alice", &.{}, connection, txn);
    _ = try connections.mutateWithCommand(source, .{ .bind = .{ .id = connection, .txn_id = txn } }, "alice", node, 2, &fence);
    return txn;
}
fn fixtureMutation(registry: *transactions.SessionRegistry, txn: [16]u8) !transactions.Mutation {
    const info = (try registry.readInfo(txn)) orelse return error.SqlTransactionNotActive;
    const owner = info.version.owner;
    return registry.mutation(a, txn, owner);
}
fn stageSavepointRow(registry: *transactions.SessionRegistry, txn: [16]u8, key: []const u8) !void {
    const body = try std.fmt.allocPrint(a, "{{\"table\":\"items\",\"key\":\"{s}\",\"document\":{{\"v\":1}}}}", .{key});
    defer a.free(body);
    var parsed = try transactions.parseStageWriteRequest(a, body);
    defer parsed.deinit(a);
    _ = (try registry.stage(a, try fixtureMutation(registry, txn), &parsed)).?;
}
fn savepointRows(registry: *transactions.SessionRegistry, txn: [16]u8) !usize {
    const durable = registry.durable orelse return error.MissingDurableSessionStore;
    var persisted = (try durable.load(txn)).?;
    defer persisted.deinit(durable.alloc);
    const pending = persisted.staged orelse return 0;
    return if (pending.tables.len == 0) 0 else pending.tables[0].batch.writes.len;
}
fn coldSavepointControl(metadata: *storage.RaftApplyStore, source: *transactions.DurableSessionStore, registry: *transactions.SessionRegistry, native: *Native, path: []const u8, finishing: bool) !void {
    for (0..128) |_| {
        var current = (try producer.load(source, a, connection)).?;
        const done = current.value.control_effect == null and current.value.phase == (if (finishing) producer.Phase.idle else producer.Phase.executing);
        current.deinit();
        if (done) return;
        native.step(source, instance, 2) catch |err| switch (err) {
            error.MetadataMutationOutcomeUnknown => {},
            else => return err,
        };
        registry.deinit(a);
        metadata.deinit();
        metadata.* = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        source.* = transactions.DurableSessionStore.init(a, &metadata.store);
        registry.* = transactions.SessionRegistry.init(source);
    }
    return error.SavepointControlDidNotConverge;
}

test "SQL command producer native savepoint follows the current journal across a catalog handoff" {
    const Erased = local.storage_backend_erased;
    const Route = struct {
        current: *Erased.Store,
        writes: usize = 0,

        fn read(raw: *anyopaque, _: A, _: local.api_operation.RequestContext, _: []const []const u8) !Erased.ReadTxn {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.current.beginRead();
        }
        fn write(raw: *anyopaque, _: A, context: local.api_operation.RequestContext, _: []const []const u8) !Erased.WriteTxn {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), context.deadline_ns);
            self.writes += 1;
            if (self.writes == 1) return error.SessionLeaseLost;
            return self.current.beginWrite();
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/routed-savepoint", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var previous = try backend.runtimeStore(a, .{ .name = "former" });
    defer previous.deinit();
    var current = try backend.runtimeStore(a, .{ .name = "successor" });
    defer current.deinit();
    var source = transactions.DurableSessionStore.initRuntime(a, &current);
    defer source.deinitVolatilePayloads();
    var registry = transactions.SessionRegistry.init(&source);
    defer registry.deinit(a);
    var native: Native = .{ .metadata = &metadata };
    try setup(&metadata, &source, false, &native);
    try native.until(&source, .idle, 2);
    const ticket = try begin(&native, &source, 20);
    const fence = try execute(&source, ticket);
    const txn = try attachedTransaction(&native, &source, &registry, fence);
    var plan = try savepointPlan(&native, &source, txn);
    defer plan.deinit();

    // The connection still belongs to this gateway. Only the routed store
    // holds its transaction, command and lease after the catalog moves.
    var route: Route = .{ .current = &current };
    source.backend = .{ .runtime = &previous };
    source.routing_access = .{ .ptr = &route, .vtable = &.{ .read = Route.read, .write = Route.write } };
    try std.testing.expectError(error.DeadlineExceeded, registry.changeSqlSavepoint(a, txn, "expired", .create, plan.value, .{ .deadline_ns = 1 }));
    try std.testing.expectEqual(@as(usize, 0), route.writes);
    // Losing the first read cut before opening a writer permits another
    // comparison with exactly the same plan and caller deadline.
    const point = (try registry.changeSqlSavepoint(a, txn, "resumed", .create, plan.value, .{ .deadline_ns = std.math.maxInt(u64) })) orelse return error.TestExpectedSession;
    try std.testing.expectEqual(@as(u64, 1), point.savepoint_id);
    try std.testing.expectEqual(@as(usize, 2), route.writes);
    var reopened = transactions.DurableSessionStore.initRuntime(a, &current);
    defer reopened.deinitVolatilePayloads();
    var saved = (try reopened.load(txn)) orelse return error.TestExpectedSession;
    defer saved.deinit(a);
    try std.testing.expect(saved.savepoints.contains(point.savepoint_id));
    var stale = transactions.DurableSessionStore.initRuntime(a, &previous);
    defer stale.deinitVolatilePayloads();
    try std.testing.expect(try stale.load(txn) == null);
}

test "SQL command producer native savepoint publication atomically rewinds SQL and reparents locks through cold lost control replies" {
    const advisory = @import("../session/advisory_execution.zig");
    const Datum = local.sql_scalar.Datum;
    const CutFixture = struct {
        closed: usize = 0,
        fn open(_: *anyopaque, _: A, _: local.api_table_read_source.RelationalStatementScan) !local.api_table_read_source.RelationalReadView {
            return error.UnexpectedSnapshotRecapture;
        }
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.closed += 1;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/savepoint-handoff-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var registry = transactions.SessionRegistry.init(&source);
        defer registry.deinit(a);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        var ticket = try begin(&native, &source, 20);
        var fence = try execute(&source, ticket);
        const txn = try attachedTransaction(&native, &source, &registry, fence);
        var cut_fixture: CutFixture = .{};
        const retained = try @import("../execution/retained_snapshot.zig").Shared.create(a, .{ .ptr = &cut_fixture, .vtable = &.{ .open = CutFixture.open, .close = CutFixture.close } }, &registry.snapshot_retirement);
        {
            defer retained.release();
            try registry.installNativeSqlCut(a, try fixtureMutation(&registry, txn), retained);
        }
        try stageSavepointRow(&registry, txn, "root");
        var root = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_xact_lock, &.{Datum.json(.{ .integer = 0 })}, .{ .id = txn, .subtransaction = 0 }, native.nonce());
        _ = try finishMachine(&native, &root);
        for (1..3) |ordinal| {
            var plan = try savepointPlan(&native, &source, txn);
            defer plan.deinit();
            const point = (try registry.changeSqlSavepoint(a, txn, if (ordinal == 1) "outer" else "inner", .create, plan.value, .{})).?;
            try std.testing.expectEqual(@as(u64, @intCast(ordinal)), point.savepoint_id);
            var lock = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_xact_lock, &.{Datum.json(.{ .integer = @intCast(ordinal) })}, .{ .id = txn, .subtransaction = point.savepoint_id }, native.nonce());
            _ = try finishMachine(&native, &lock);
            try stageSavepointRow(&registry, txn, if (ordinal == 1) "outer" else "inner");
        }
        var session_lock = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_lock, &.{Datum.json(.{ .integer = 3 })}, null, native.nonce());
        _ = try finishMachine(&native, &session_lock);
        try registry.setSqlFailed(a, try registry.mutation(a, txn, ((try registry.readInfo(txn)) orelse return error.TestExpectedSession).version.owner), true);
        // Both sides of the local publication abort together. Neither an SQL
        // rewind without an intent nor an intent without its rewind escapes.
        for ([_]@FieldType(transactions.DurableSessionStore, "fail_savepoint_publication_for_test"){ .session, .source }) |failure| {
            var plan = try savepointPlan(&native, &source, txn);
            defer plan.deinit();
            source.fail_savepoint_publication_for_test = failure;
            try std.testing.expectError(error.InjectedSessionStoreFailure, registry.changeSqlSavepoint(a, txn, "outer", .rollback, plan.value, .{}));
            source.fail_savepoint_publication_for_test = null;
            var state = (try registry.getSqlState(a, txn)).?;
            defer state.deinit(a);
            try std.testing.expect(state.metadata.failed);
            try std.testing.expectEqual(@as(u64, 2), state.current_subtransaction);
            try std.testing.expectEqual(@as(usize, 2), state.savepoints);
            try std.testing.expectEqual(@as(usize, 3), try savepointRows(&registry, txn));
            var unchanged = (try producer.load(&source, a, connection)).?;
            defer unchanged.deinit();
            try std.testing.expect(unchanged.value.control_effect == null and unchanged.value.pending == null);
            try std.testing.expectError(error.SqlTransactionAborted, registry.nativeSqlCut(a, txn));
            // This is an ownership assertion on the live test facade, not a
            // request to execute a read on the intentionally failed session.
            try std.testing.expect(registry.sessions.get(txn).?.native_sql_cut.? == retained);
            try std.testing.expectEqual(@as(usize, 0), cut_fixture.closed);
        }
        try registry.setSqlFailed(a, try registry.mutation(a, txn, ((try registry.readInfo(txn)) orelse return error.TestExpectedSession).version.owner), false);
        {
            var plan = try savepointPlan(&native, &source, txn);
            defer plan.deinit();
            _ = (try registry.changeSqlSavepoint(a, txn, "inner", .release, plan.value, .{})).?;
            try std.testing.expectError(error.SqlConnectionChanged, registry.changeSqlSavepoint(a, txn, "outer", .rollback, plan.value, .{}));
        }
        // SQL release is durable before native reparenting begins. No public
        // legacy path may mutate savepoints through this in-flight owner.
        try std.testing.expectError(error.SqlConnectionBusy, registry.createNamedSavepoint(a, try fixtureMutation(&registry, txn), "bypass"));
        try std.testing.expectError(error.SqlConnectionBusy, registry.rollbackToNamedSavepoint(a, try fixtureMutation(&registry, txn), "outer"));
        try std.testing.expectError(error.SqlConnectionBusy, registry.releaseNamedSavepoint(a, try fixtureMutation(&registry, txn), "outer"));
        {
            const pinned = try registry.nativeSqlCut(a, txn);
            defer if (pinned.cut) |cut| cut.release();
            try std.testing.expect(pinned.locked and pinned.cut.? == retained);
        }
        const finishing = replicated;
        {
            var current = (try producer.load(&source, a, connection)).?;
            defer current.deinit();
            try producer.renew(&source, "alice", current.value, instance, 2000, try native.head(), native.nonce(), 2);
            // A pending renewal must never admit another SQL effect while
            // committed savepoint control is still outstanding.
            try std.testing.expectError(error.SqlConnectionBusy, advisoryFrame(&source, fence).requireExecuting(a, 2));
        }
        if (finishing) try finishBody(&native, &source, ticket);
        native.before = !finishing;
        native.after = finishing;
        try coldSavepointControl(&metadata, &source, &registry, &native, path, finishing);
        try std.testing.expectEqual(@as(usize, 1), cut_fixture.closed);
        {
            const cold = try registry.nativeSqlCut(a, txn);
            try std.testing.expect(cold.locked and cold.cut == null);
        }
        {
            var renewed = (try producer.load(&source, a, connection)).?;
            defer renewed.deinit();
            try std.testing.expectEqual(@as(u64, 2000), renewed.value.registration.lease.expires_at_ms);
        }
        try std.testing.expectEqual(@as(usize, 3), try savepointRows(&registry, txn));
        if (finishing) {
            ticket = try begin(&native, &source, 40);
            fence = try execute(&source, ticket);
        }
        try registry.setSqlFailed(a, try registry.mutation(a, txn, ((try registry.readInfo(txn)) orelse return error.TestExpectedSession).version.owner), true);
        {
            var plan = try savepointPlan(&native, &source, txn);
            defer plan.deinit();
            _ = (try registry.changeSqlSavepoint(a, txn, "outer", .rollback, plan.value, .{})).?;
        }
        // Before any native cleanup, the actual persisted SQL state is already
        // rewound, while every old native grant is still held conservatively.
        {
            var cut = try nativeCut(&native, fence.backend, null);
            defer cut.deinit();
            try std.testing.expectEqual(@as(u32, 3), cut.value.owner.?.transaction_resources);
            var state = (try registry.getSqlState(a, txn)).?;
            defer state.deinit(a);
            try std.testing.expect(!state.metadata.failed);
            try std.testing.expectEqual(@as(u64, 1), state.current_subtransaction);
            try std.testing.expectEqual(@as(usize, 1), try savepointRows(&registry, txn));
        }
        native.after = true;
        try finishBody(&native, &source, ticket);
        try coldSavepointControl(&metadata, &source, &registry, &native, path, true);
        try std.testing.expectEqual(@as(usize, 1), try savepointRows(&registry, txn));
        var cut = try nativeCut(&native, fence.backend, null);
        defer cut.deinit();
        // RELEASE reparented inner grants to outer. ROLLBACK TO outer removes
        // both sets, preserves root grants and preserves the session lock.
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.transaction_resources);
        try std.testing.expectEqual(@as(u32, 2), cut.value.owner.?.resources);
        try std.testing.expect(cut.value.owner.?.job == null and cut.value.owner.?.waiting == null);
        try std.testing.expect(std.meta.eql(cut.value.scope.?.transaction.?.id, txn));
    };
}

test "SQL command producer native shared SQL savepoint adapter drains exact control without replaying SQL" {
    const Coordinator = @import("../session/session.zig").Coordinator;
    const Adapter = @import("../session/session.zig").Adapter;
    const advisory = @import("../session/advisory_execution.zig");
    const Datum = local.sql_scalar.Datum;
    const Forward = struct {
        native: *Native,
        source: *transactions.DurableSessionStore,
        raced: bool = false,
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, _: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const bytes = try Native.call(self.native, alloc, input);
            errdefer alloc.free(bytes);
            if (!self.raced and input == .sql_lock_mutate and input.sql_lock_mutate.operation == .effect and
                input.sql_lock_mutate.operation.effect.effect.action == .control and input.sql_lock_mutate.operation.effect.effect.action.control == .release_savepoint)
            {
                // A real worker wins the local source CAS after this caller's
                // native publication but before its source acknowledgement.
                self.raced = true;
                var current = (try producer.load(self.source, alloc, connection)).?;
                defer current.deinit();
                try producer.advance(self.source, alloc, "alice", current.value, instance, 2, self.native.nonce(), self.native.port());
            }
            return bytes;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/savepoint-adapter-{any}", .{ tmp.sub_path, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated, .standalone = true, .expiry_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms + 10000, .database = "default" };
        try setup(&metadata, &source, true, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 60);
        const fence = try execute(&source, ticket);
        var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
        defer runtime.deinit();
        var forward: Forward = .{ .native = &native, .source = &source };
        var server = @import("../../http_server.zig").ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &source, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &forward, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
        defer server.deinit();
        server.sql_connection_admission.instance = instance;
        var user: ?@import("../../http_server.zig").AuthenticatedIdentity = null;
        var coordinator: Coordinator = .{ .server = &server, .identity = &user, .context = .{ .sql_command_fence = &fence } };
        var adapter: Adapter = .{ .alloc = a, .registry = &server.txn_sessions, .node_id = 0, .commit_context = &coordinator, .commit_fn = Coordinator.commit, .rollback_fn = Coordinator.rollback, .savepoint_fn = Coordinator.savepoint, .connection_id = connection, .connection_revision = 1, .command_fence = &fence };
        const scope: local.sql_session.Scope = .{ .principal = "alice", .database = "default", .namespace = "public" };
        const txn = (try adapter.owner().vtable.begin(&adapter, scope, .{ .isolation = .read_committed })).id;
        try adapter.owner().vtable.savepoint(&adapter, scope, txn, "outer");
        for (1..3) |ordinal| {
            if (ordinal == 2) try adapter.owner().vtable.savepoint(&adapter, scope, txn, "inner");
            var lock = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_xact_lock, &.{Datum.json(.{ .integer = @intCast(ordinal) })}, .{ .id = txn, .subtransaction = @intCast(ordinal) }, native.nonce());
            _ = try finishMachine(&native, &lock);
        }
        native.after = true;
        try adapter.owner().vtable.release(&adapter, scope, txn, "inner");
        try std.testing.expect(forward.raced);
        {
            var renewed = (try producer.load(&source, a, connection)).?;
            defer renewed.deinit();
            try std.testing.expect(renewed.value.registration.lease.expires_at_ms > native.expiry_ms);
        }
        native.before = true;
        try adapter.owner().vtable.rollback_to(&adapter, scope, txn, "outer");
        const before_missing = native.calls;
        try std.testing.expectError(error.SqlSavepointNotFound, adapter.owner().vtable.release(&adapter, scope, txn, "inner"));
        try std.testing.expectEqual(before_missing, native.calls);
        var state = (try server.txn_sessions.getSqlState(a, txn)).?;
        defer state.deinit(a);
        try std.testing.expectEqual(@as(u64, 1), state.current_subtransaction);
        try std.testing.expectEqual(@as(usize, 1), state.savepoints);
        var cut = try nativeCut(&native, fence.backend, null);
        defer cut.deinit();
        try std.testing.expectEqual(@as(u32, 0), cut.value.owner.?.transaction_resources);
        try std.testing.expect(cut.value.owner.?.job == null);
        try finishBody(&native, &source, ticket);
        try native.until(&source, .idle, 2);
    }
}

const IngressRuntime = struct {
    native: *Native,
    now_ms: u64 = 2,
    cancelled: bool = false,
    cancel_on_begin: bool = false,
    owner_context: ?*?@import("../catalog/relation_lifetimes.zig").Owner = null,
    expected_owner: ?@import("../catalog/relation_lifetimes.zig").Owner = null,
    owner_calls: usize = 0,
    pauses: usize = 0,
    pause_error: ?anyerror = null,
    fn call(raw: *anyopaque, alloc: A, input: Call) anyerror![]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.owner_context) |slot| {
            const owner = slot.* orelse return error.SqlTemporaryRelationNotOwned;
            try std.testing.expect(owner.eql(self.expected_owner.?));
            self.owner_calls += 1;
        }
        const cancel = self.cancel_on_begin and input == .sql_lock_mutate and input.sql_lock_mutate.operation == .begin;
        defer if (cancel) {
            self.cancelled = true;
        };
        return Native.call(self.native, alloc, input);
    }
    fn now(raw: *anyopaque) u64 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.now_ms;
    }
    fn nonce(raw: *anyopaque) ![16]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.cancelled) return error.Canceled;
        return self.native.nonce();
    }
    fn active(raw: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.cancelled) return error.Canceled;
    }
    fn isCancelled(raw: *const anyopaque) bool {
        const self: *const @This() = @ptrCast(@alignCast(raw));
        return self.cancelled;
    }
    fn pause(raw: *anyopaque, _: u32) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.pauses += 1;
        if (self.pause_error) |err| return err;
    }
    fn runtime(self: *@This()) @import("../session/command_execution.zig").Runtime {
        return .{ .ptr = self, .now_ms = now, .nonce = nonce, .active = active, .pause = pause };
    }
};

test "SQL command producer native lost BEGIN and FINISH replies recover without replay or a second TAKE" {
    const records = @import("../../../metadata/transaction_session_record.zig");
    const Trace = struct {
        begin: ?u64 = null,
        ready: ?u64 = null,
        take: ?u64 = null,
        finish: ?u64 = null,
        cancel_on_take: ?*IngressRuntime = null,
    };
    const Host = struct {
        physical: *local.storage_backend_erased.Store,
        fault: enum { none, before_apply, after_apply, lost_probe, read_unavailable } = .none,
        proposals: usize = 0,
        reads_blocked: bool = false,
        lose_probe: bool = false,
        lose_cleanup_authority: bool = false,
        cleanup_deadline: ?u64 = null,
        lost_attempt_deadline: ?u64 = null,
        observed_deadline: ?u64 = null,
        trace: ?*Trace = null,
        monitor: ?*transactions.DurableSessionStore = null,
        drop_controls: []const producer.Phase = &.{},
        lose_take: ?*transactions.DurableSessionStore = null,

        fn read(ptr: *anyopaque, _: A, context: local.api_operation.RequestContext) !local.storage_backend_erased.ReadTxn {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.lose_probe) {
                self.lose_probe = false;
                if (self.lose_cleanup_authority) self.cleanup_deadline = context.deadline_ns;
                if (self.lost_attempt_deadline != null) self.observed_deadline = context.deadline_ns;
                return error.ReadUnavailable;
            }
            if (self.reads_blocked) return error.ReadUnavailable;
            return self.physical.beginRead();
        }
        fn term(ptr: *anyopaque, context: local.api_operation.RequestContext) !?u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.cleanup_deadline) |expected| {
                // A compare may reserve time for its receipt, never renew the cap.
                const deadline = context.deadline_ns orelse return error.MissingCleanupDeadline;
                try std.testing.expect(deadline <= expected and expected - deadline <= 2 * std.time.ns_per_s);
            }
            if (self.lose_cleanup_authority) {
                self.lose_cleanup_authority = false;
                return error.MetadataSnapshotUnavailable;
            }
            return 1;
        }
        fn propose(ptr: *anyopaque, bytes: []const u8, _: u64, submitted: *bool, context: local.api_operation.RequestContext) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.proposals += 1;
            const fault = self.fault;
            self.fault = .none;
            submitted.* = true;
            if (fault == .before_apply) return error.TestLostReply;
            const applied = blk: {
                var txn = try self.physical.beginWrite();
                errdefer txn.abort();
                const matched = try records.apply(&txn, a, group, bytes);
                try txn.commit();
                break :blk matched;
            };
            self.reads_blocked = fault == .read_unavailable;
            self.lose_probe = fault == .lost_probe;
            if (self.lose_probe) self.lost_attempt_deadline = context.deadline_ns;
            if (applied) if (self.trace) |trace| {
                if (context.sql_completion_submission) |witness| witness.* = true;
                switch (try phase(self.monitor.?)) {
                    .beginning => trace.begin = context.deadline_ns,
                    .ready => trace.ready = context.deadline_ns,
                    .executing => {
                        trace.take = context.deadline_ns;
                        if (trace.cancel_on_take) |runtime| runtime.cancelled = true;
                    },
                    .finishing => trace.finish = context.deadline_ns,
                    else => return error.UnexpectedControl,
                }
            };
            if (applied and self.drop_controls.len != 0) {
                const current = phase(self.monitor.?) catch |err| switch (err) {
                    // The logical connection is created before its command source.
                    error.MissingCommandProducer => return applied,
                    else => return err,
                };
                if (current == self.drop_controls[0]) {
                    self.drop_controls = self.drop_controls[1..];
                    return error.TestLostReply;
                }
            }
            if (self.lose_take) |store| {
                if (applied and try phase(store) == .executing) {
                    self.lose_take = null;
                    self.lose_probe = true;
                    self.lose_cleanup_authority = true;
                    return error.TestLostReply;
                }
            }
            if (fault != .none) return error.TestLostReply;
            return applied;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/command-receipt", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var backend = local.storage_mem_backend.Backend.init(a, .{});
    defer backend.close();
    var physical = try backend.runtimeStore(a, .{ .name = "command-receipt" });
    defer physical.deinit();
    var host: Host = .{ .physical = &physical };
    var replicated: @import("../../../metadata/transaction_session_store.zig").Store = .{
        .host = .{ .ptr = &host, .controlled_read = Host.read, .term = Host.term, .propose = Host.propose },
        .group = group,
    };
    var logical = replicated.runtime(a);
    defer logical.deinit();
    var source = transactions.DurableSessionStore.initRuntime(a, &logical);
    source.routing_access = .{ .ptr = &replicated, .vtable = &.{ .read = @TypeOf(replicated).readControlled, .write = @TypeOf(replicated).writeControlled } };
    // Startup has to register the native scope, then observe IDLE. Both
    // acknowledgements may disappear before ReadyForQuery.
    host.monitor = &source;
    host.drop_controls = &.{ .registering, .idle };
    var native: Native = .{ .metadata = &metadata };
    try setup(&metadata, &source, false, &native);
    try native.until(&source, .idle, 2);
    try std.testing.expectEqual(@as(usize, 0), host.drop_controls.len);
    try std.testing.expectEqual(@as(usize, 1), native.calls);
    var hooks: IngressRuntime = .{ .native = &native };
    const owner: @import("../session/command_execution.zig").Controller = .{
        .store = &source,
        .connection = connection,
        .principal = "alice",
        .actor = actor,
        .instance = instance,
        .node = 9,
        .standalone = false,
        .port = native.port(),
        .runtime = hooks.runtime(),
    };

    const idle_count = host.proposals;
    host.fault = .before_apply;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, owner.take(a, @splat(41)));
    try std.testing.expectEqual(idle_count + 1, host.proposals);
    try std.testing.expectEqual(.idle, try phase(&source));

    host.fault = .after_apply;
    host.drop_controls = &.{.ready};
    var loan = try owner.take(a, @splat(42));
    try std.testing.expectEqual(@as(usize, 0), host.drop_controls.len);
    // The lost READY response still requires exactly one separate TAKE.
    try std.testing.expectEqual(idle_count + 4, host.proposals);
    try std.testing.expectEqual(.executing, try phase(&source));
    try std.testing.expectEqual(@as(u64, 1), loan.ticket.command.sequence);
    const executing_count = host.proposals;
    host.fault = .after_apply;
    try loan.finish(a);
    try loan.finish(a);
    try std.testing.expectEqual(executing_count + 1, host.proposals);
    try std.testing.expectEqual(.finishing, try phase(&source));
    host.drop_controls = &.{.idle};
    try native.until(&source, .idle, 2);
    try std.testing.expectEqual(@as(usize, 0), host.drop_controls.len);

    var second = try owner.take(a, @splat(43));
    const before_loss = host.proposals;
    host.fault = .read_unavailable;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, second.finish(a));
    try std.testing.expectEqual(before_loss + 1, host.proposals);
    host.reads_blocked = false;
    try std.testing.expectEqual(.finishing, try phase(&source));
    try native.until(&source, .idle, 2);

    // Lose the TAKE acknowledgement inside foreground admission. No loan
    // escaped, so only the exact attempt may hand the command to FINISH.
    host.lose_take = &source;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, owner.take(a, @splat(44)));
    try std.testing.expect(host.lose_take == null);
    try std.testing.expect(!host.lose_probe);
    try std.testing.expect(host.cleanup_deadline != null);
    try std.testing.expect(!host.lose_cleanup_authority);
    host.cleanup_deadline = null;
    try std.testing.expectEqual(.finishing, try phase(&source));
    var successor = try owner.take(a, @splat(44));
    try std.testing.expectEqual(@as(u64, 4), successor.ticket.command.sequence);
    try std.testing.expectError(error.SqlConnectionBusy, owner.take(a, @splat(44)));
    try std.testing.expectEqual(.executing, try phase(&source));
    // A missing FINISH can be resubmitted against this exact EXECUTING
    // predecessor. Its command and TAKE must never run again.
    const before_finish = host.proposals;
    host.reads_blocked = true;
    try std.testing.expectError(error.ReadUnavailable, successor.finish(a));
    host.reads_blocked = false;
    try std.testing.expectEqual(before_finish, host.proposals);
    host.fault = .before_apply;
    try successor.finish(a);
    try std.testing.expectEqual(before_finish + 2, host.proposals);
    try std.testing.expectEqual(.finishing, try phase(&source));
    try native.until(&source, .idle, 2);

    // Two dispatchers can read the same READY ticket. Only the winner
    // can surrender the permit, even with the original body and owner.
    {
        const shared = try begin(&native, &source, 46);
        var ready = (try producer.load(&source, a, connection)).?;
        defer ready.deinit();
        const winner = id(48);
        const loser = id(49);
        _ = try producer.takeForDelivery(&source, "alice", ready.value, instance, shared, winner, 2, .{});
        try std.testing.expectError(error.SqlConnectionBusy, producer.takeForDelivery(&source, "alice", ready.value, instance, shared, loser, 2, .{}));
        var started = (try producer.load(&source, a, connection)).?;
        defer started.deinit();
        try std.testing.expectError(error.SqlConnectionBusy, producer.finish(&source, "alice", started.value, instance, shared.forExecution(loser), 0, loser));
        try std.testing.expectEqual(.executing, try phase(&source));
        try producer.finish(&source, "alice", started.value, instance, shared.forExecution(winner), 0, winner);
        try native.until(&source, .idle, 2);
    }

    // A lost BEGIN reply plus a failed receipt read cannot strand the
    // reservation. The next command must skip this exact body.
    host.fault = .lost_probe;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, owner.take(a, @splat(51)));
    {
        var skipped = (try producer.load(&source, a, connection)).?;
        defer skipped.deinit();
        try std.testing.expectEqual(.beginning, skipped.value.phase);
        try std.testing.expect(skipped.value.body_skipped);
    }
    var later = try owner.take(a, @splat(51));
    try std.testing.expectEqual(@as(u64, 7), later.ticket.command.sequence);
    // Lose the initial journal read, then the authority read opening the
    // guarded FINISH. Neither failure consumes the SQL permit again.
    const before_handoff = host.proposals;
    host.lose_probe = true;
    host.lose_cleanup_authority = true;
    try later.finish(a);
    try std.testing.expect(!host.lose_probe and !host.lose_cleanup_authority);
    try std.testing.expect(host.cleanup_deadline != null);
    host.cleanup_deadline = null;
    try std.testing.expectEqual(before_handoff + 1, host.proposals);
    try native.until(&source, .idle, 2);

    // A definite refusal can be retried once by rereading the outbox. A
    // second refusal must surface without replacing the durable request.
    native.rejected_controls = 1;
    const attempts = native.calls;
    var admitted = try owner.take(a, @splat(52));
    try std.testing.expectEqual(attempts + 2, native.calls);
    try std.testing.expectEqual(native.previous, native.last);
    // A committed FINISH can lose both the reply and the first read of
    // its receipt. Recover only by observing the exact indexed record.
    const before_receipt = host.proposals;
    host.lost_attempt_deadline = null;
    host.observed_deadline = null;
    host.fault = .lost_probe;
    try admitted.finish(a);
    try std.testing.expect(!host.lose_probe);
    try std.testing.expectEqual(before_receipt + 1, host.proposals);
    // Even if the submitted FINISH uses all of its RPC budget, its
    // receipt must still be observable under the original cleanup cap.
    try std.testing.expect(host.lost_attempt_deadline != null);
    try std.testing.expect(host.observed_deadline != null);
    try std.testing.expect(host.lost_attempt_deadline.? < host.observed_deadline.?);
    try std.testing.expectEqual(.finishing, try phase(&source));
    try native.until(&source, .idle, 2);
    native.rejected_controls = 2;
    const before_refusal = native.calls;
    try std.testing.expectError(error.MetadataMutationNotApplied, owner.take(a, @splat(53)));
    try std.testing.expectEqual(before_refusal + 2, native.calls);
    try std.testing.expectEqual(native.previous, native.last);
    var recovered = try owner.take(a, @splat(54));
    try recovered.finish(a);
    try native.until(&source, .idle, 2);

    // All admission writes borrow the client deadline, never the SQL
    // submission witness. Cleanup must also work after cancellation.
    var submitted_sql = false;
    var context: local.api_operation.RequestContext = .{
        .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 60 * std.time.ns_per_s,
        .cancellation = .{ .ptr = &hooks, .is_cancelled_fn = IngressRuntime.isCancelled },
        .sql_completion_submission = &submitted_sql,
    };
    var timed = owner;
    timed.request_context = &context;
    timed.port.journal_context = &context;
    for ([_]bool{ false, true }) |cancel_during_take| {
        var trace: Trace = .{ .cancel_on_take = if (cancel_during_take) &hooks else null };
        host.trace = &trace;
        if (cancel_during_take) {
            // The compare succeeded but the loan has not escaped. The
            // dispatcher must surrender the permit without issuing it.
            try std.testing.expectError(error.Canceled, timed.take(a, @splat(55)));
        } else {
            var active = try timed.take(a, @splat(55));
            hooks.cancelled = true;
            try active.finish(a);
        }
        host.trace = null;
        try std.testing.expectError(error.Canceled, context.ensureActive());
        try std.testing.expectEqual(context.deadline_ns, trace.begin);
        try std.testing.expectEqual(context.deadline_ns, trace.ready);
        try std.testing.expectEqual(context.deadline_ns, trace.take);
        try std.testing.expect(trace.finish != null and trace.finish.? < context.deadline_ns.?);
        try std.testing.expect(!submitted_sql);
        try std.testing.expectEqual(.finishing, try phase(&source));
        hooks.cancelled = false;
        try native.until(&source, .idle, 2);
    }

    // Cancellation can arrive after TAKE but before the request owns a
    // signal. A lost FINISH reply is recoverable only from an exact read.
    const admission = @import("../session/connection_admission.zig");
    const execution = @import("../session/command_execution.zig");
    var pool: admission.Pool = .{};
    defer pool.deinit(a);
    const Failure = enum { canceled, unreadable, occupied_signal };
    for ([_]Failure{ .canceled, .unreadable, .occupied_signal }) |failure| {
        const io = std.testing.io;
        var bind_context: local.api_operation.RequestContext = .{ .cancellation = .{ .ptr = &hooks, .is_cancelled_fn = IngressRuntime.isCancelled } };
        var controlled = owner;
        controlled.request_context = &bind_context;
        controlled.port.journal_context = &bind_context;
        var request: execution.Request = .{};
        var occupied: admission.Signal = .{};
        var lease = try pool.acquire(a, io, .init(connection, "alice"));
        defer lease.release(io);
        const taken = try controlled.take(a, @splat(44));
        if (failure == .occupied_signal) {
            occupied.expires_at_ms.store(1000, .release);
            try lease.bindCommand(io, taken.ticket.command);
            try lease.bindSignal(io, taken.ticket.command, &occupied);
        } else hooks.cancelled = true;
        const proposals = host.proposals;
        host.fault = if (failure == .unreadable) .read_unavailable else .after_apply;
        const expected: anyerror = switch (failure) {
            .canceled => error.Canceled,
            .unreadable => error.SessionWriteOutcomeUnknown,
            .occupied_signal => error.SqlConnectionExecutionBusy,
        };
        try std.testing.expectError(expected, request.bindTaken(a, io, &lease, taken));
        try std.testing.expect(request.loan == null);
        try std.testing.expectEqual(failure == .occupied_signal, pool.hasSignal(io, lease.key, taken.ticket.command));
        try request.finish();
        try std.testing.expectEqual(proposals + 1, host.proposals);
        hooks.cancelled = false;
        host.reads_blocked = false;
        try std.testing.expectEqual(.finishing, try phase(&source));
        try native.until(&source, .idle, 2);
    }

    // Observing EXECUTING can never prove that this caller holds a permit.
    const ticket = try begin(&native, &source, 50);
    const before_take = host.proposals;
    host.fault = .after_apply;
    try std.testing.expectError(error.SessionWriteOutcomeUnknown, execute(&source, ticket));
    try std.testing.expectEqual(.executing, try phase(&source));
    try std.testing.expectError(error.SqlConnectionBusy, execute(&source, ticket));
    try std.testing.expectEqual(before_take + 1, host.proposals);
    // A foreground retirement of the unresolved permit shares its
    // journal deadline and must never set the statement witness.
    host.cleanup_deadline = context.deadline_ns;
    try timed.retire(a);
    var retiring = (try producer.load(&source, a, connection)).?;
    defer retiring.deinit();
    try std.testing.expect(retiring.value.recovery);
    try std.testing.expect(!submitted_sql);
}

test "SQL command producer native idle renewal during admission grants exactly one command" {
    const Race = struct {
        native: *Native,
        store: *transactions.DurableSessionStore,
        complete: bool,
        injected: bool = false,
        begins: usize = 0,
        fn call(raw: *anyopaque, alloc: A, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.injected and input == .sql_lock_read) {
                self.injected = true;
                var idle = (try producer.load(self.store, alloc, connection)).?;
                defer idle.deinit();
                try producer.renew(self.store, "alice", idle.value, instance, 3000, try self.native.head(), self.native.nonce(), 2);
                if (self.complete) try self.native.step(self.store, instance, 2);
            }
            if (input == .sql_lock_mutate and input.sql_lock_mutate.operation == .begin) self.begins += 1;
            return Native.call(self.native, alloc, input);
        }
    };
    for ([_]bool{ false, true }) |complete| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/renew-admission", .{tmp.sub_path});
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata };
        try setup(&metadata, &source, false, &native);
        try native.until(&source, .idle, 2);
        var idle = (try producer.load(&source, a, connection)).?;
        defer idle.deinit();
        var race = Race{ .native = &native, .store = &source, .complete = complete };
        var hooks: IngressRuntime = .{ .native = &native };
        const owner: @import("../session/command_execution.zig").Controller = .{
            .store = &source,
            .connection = connection,
            .principal = "alice",
            .actor = actor,
            .instance = instance,
            .node = 9,
            .standalone = false,
            .port = .{ .ptr = &race, .call = Race.call },
            .runtime = hooks.runtime(),
        };
        var loan = try owner.take(a, @splat(42));
        try std.testing.expect(race.injected);
        try std.testing.expectEqual(@as(usize, 1), race.begins);
        try std.testing.expectEqual(@as(u64, 1), loan.ticket.command.sequence);
        try loan.finish(a);
        try native.until(&source, .idle, hooks.now_ms);
        var done = (try producer.load(&source, a, connection)).?;
        defer done.deinit();
        try std.testing.expectEqual(@as(u64, 3000), done.value.registration.lease.expires_at_ms);
        try std.testing.expectEqual(@as(u64, 2), done.value.next_command);
        var changed = idle.value;
        changed.revision += 2;
        changed.registration.lease.expires_at_ms = 3000;
        changed.instance = id(999);
        try std.testing.expect(!try producer.idleRenewalOf(a, idle.value, changed));
        changed = idle.value;
        changed.revision += 4;
        try std.testing.expect(!try producer.idleRenewalOf(a, idle.value, changed));
        changed.registration.lease.expires_at_ms = 3000;
        changed.next_command += 1;
        try std.testing.expect(!try producer.idleRenewalOf(a, idle.value, changed));
        changed.next_command = idle.value.next_command;
        changed.revision = idle.value.revision + 1;
        try std.testing.expect(!try producer.idleRenewalOf(a, idle.value, changed));
    }
}

test "SQL command producer native cold restart reenrolls an idle durable HTTP connection" {
    const execution = @import("../session/command_execution.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/idle-http-restart", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var source = transactions.DurableSessionStore.init(a, &metadata.store);
    var native: Native = .{ .metadata = &metadata, .wire_epoch = instance, .durable_http = true, .connection_expiry_ms = 3600001, .database = "default" };
    try setup(&metadata, &source, true, &native);
    try native.until(&source, .idle, 2);
    var original = (try producer.load(&source, a, connection)).?;
    defer original.deinit();

    metadata.deinit();
    metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    source = transactions.DurableSessionStore.init(a, &metadata.store);
    var hooks: IngressRuntime = .{ .native = &native, .now_ms = native.expiry_ms + 1 };
    const owner: execution.Controller = .{
        .store = &source,
        .connection = connection,
        .principal = "alice",
        .actor = actor,
        .instance = id(999),
        .node = 0,
        .standalone = true,
        .port = .{ .ptr = &hooks, .call = IngressRuntime.call },
        .runtime = hooks.runtime(),
    };
    try native.until(&source, .retired, hooks.now_ms);
    const FaultPort = struct {
        native: *Native,
        backend: @FieldType(authority.scopes.Registration, "replaces"),
        mode: enum { expired, rejected },
        fn call(raw: *anyopaque, alloc: A, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.mode == .rejected and input == .sql_lock_outcome)
                return std.json.Stringify.valueAlloc(alloc, authority.outcomes.Outcome{ .rejected = .CatalogGenerationChanged }, .{});
            const bytes = try Native.call(self.native, alloc, input);
            if (self.mode != .expired or input != .sql_lock_read or !std.meta.eql(input.sql_lock_read.backend, self.backend)) return bytes;
            defer alloc.free(bytes);
            var parsed = try std.json.parseFromSlice(authority.Snapshot, alloc, bytes, .{});
            defer parsed.deinit();
            parsed.value.head += authority.outcomes.retained;
            return std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
        }
    };
    for ([_]@FieldType(FaultPort, "mode"){ .expired, .rejected }) |mode| {
        var retired = (try producer.load(&source, a, connection)).?;
        defer retired.deinit();
        var registration = original.value.registration;
        registration.replaces = retired.value.retiredNativeBackend();
        registration.lease.backend.fence += 1;
        registration.lease.expires_at_ms = hooks.now_ms + producer.execution_lease_ms;
        registration.nonce = native.nonce();
        try producer.create(&source, "alice", registration, actor, owner.instance, try native.head(), native.nonce(), hooks.now_ms, retired.value.revision);
        var pending = (try producer.load(&source, a, connection)).?;
        defer pending.deinit();
        var fault: FaultPort = .{ .native = &native, .backend = registration.lease.backend, .mode = mode };
        // The live enrolling instance may resubmit an expired registration;
        // a restarted instance observing the same absence must retire it.
        const observer = if (mode == .expired) id(1001) else owner.instance;
        try producer.advance(&source, a, "alice", pending.value, observer, hooks.now_ms, native.nonce(), .{ .ptr = &fault, .call = FaultPort.call });
        var failed = (try producer.load(&source, a, connection)).?;
        defer failed.deinit();
        try std.testing.expectEqual(.retired, failed.value.phase);
        try std.testing.expect(failed.value.registration_absent);
        try std.testing.expect(failed.value.retiredNativeBackend().?.eql(original.value.registration.lease.backend));
    }
    for (0..4) |ordinal| {
        var preceding = (try producer.load(&source, a, connection)).?;
        defer preceding.deinit();
        const old_backend = preceding.value.retiredNativeBackend();
        try owner.enroll(a, native.database);
        var successor = (try producer.load(&source, a, connection)).?;
        defer successor.deinit();
        const backend = successor.value.registration.lease.backend;
        try std.testing.expectEqual(.idle, successor.value.phase);
        try std.testing.expectEqual(original.value.registration.lease.backend.id, backend.id);
        try std.testing.expectEqual(@as(u64, ordinal) + 2, backend.fence);
        try std.testing.expect(successor.value.registration.replaces.?.eql(old_backend.?));
        const bytes = try Native.call(&native, a, .{ .sql_lock_read = .{
            .incarnation = backend.incarnation,
            .standalone = true,
            .actor = actor,
            .database = 1,
            .backend = old_backend,
        } });
        defer a.free(bytes);
        var old_cut = try std.json.parseFromSlice(authority.Snapshot, a, bytes, .{});
        defer old_cut.deinit();
        try std.testing.expect(old_cut.value.scope == null and old_cut.value.owner == null);
        try std.testing.expectError(error.CatalogGenerationChanged, native.submit(original.value, .{ .register = original.value.registration }));
        var command = try owner.take(a, @splat(42));
        try std.testing.expect(command.fence.backend.eql(backend));
        try command.finish(a);
        hooks.now_ms = successor.value.registration.lease.expires_at_ms + 1;
        try native.until(&source, .retired, hooks.now_ms);
    }
}

test "SQL command producer native ingress discovers one database enrolls exact owners and never reissues a body" {
    const execution = @import("../session/command_execution.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ingress-owner-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .standalone = standalone, .replicated = replicated };
        try metadata.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = @splat('1') });
        if (standalone) try metadata.replaceStandaloneCatalog(group, try metadata.standaloneRevision(), &.{}, &.{}, "{\"epoch\":1,\"tables\":[],\"ranges\":[]}");
        const activation = try std.json.Stringify.valueAlloc(a, protocol.Activation{ .version = protocol.current_version, .incarnation = @splat('1'), .member_count = 1, .membership_fingerprint = @splat(7) }, .{});
        defer a.free(activation);
        try metadata.applyStandaloneCommand(group, .{ .activate_topology_protocol = activation });
        const node: u64 = if (standalone) 0 else 9;
        _ = try connections.mutate(&source, .{ .create = .{ .id = connection, .principal = "alice", .owner_node_id = node, .wire_epoch = instance, .expires_at_ms = 1000, .database = "default", .namespace = "public" } }, "alice", node, 1);
        var context: @import("antfly_local_sources").api_operation.RequestContext = .{};
        var logical = try connections.load(&source, a, connection, "alice", node, 2);
        defer logical.deinit();
        const expected_owner = try @import("../catalog/relation_lifetimes.zig").ownerFromConnection(logical.value, instance, node);
        var hooks: IngressRuntime = .{ .native = &native, .owner_context = &context.sql_relation_owner, .expected_owner = expected_owner };
        const owner: execution.Controller = .{ .store = &source, .connection = connection, .principal = "alice", .actor = actor, .instance = instance, .node = node, .standalone = standalone, .port = .{ .ptr = &hooks, .call = IngressRuntime.call }, .runtime = hooks.runtime(), .request_context = &context };
        native.after = true;
        try owner.enroll(a, "default");
        try std.testing.expectEqual(producer.Phase.idle, try phase(&source));
        const registered = native.calls;
        context.deadline_ns = 1;
        try std.testing.expectError(error.DeadlineExceeded, owner.take(a, @splat(8)));
        try std.testing.expectEqual(registered, native.calls);
        context.deadline_ns = null;
        try owner.enroll(a, "default");
        try std.testing.expectEqual(registered, native.calls);
        var first = try owner.take(a, @splat(8));
        try std.testing.expectEqual(owner.instance, first.ticket.command.executor);
        try std.testing.expectEqual(first.ticket.command.executor, first.fence.command.executor);
        var pool: @import("../session/connection_admission.zig").Pool = .{};
        defer pool.deinit(a);
        const key = @import("../session/connection_admission.zig").Key.init(connection, "alice");
        var admitted = try pool.acquire(a, std.testing.io, key);
        defer admitted.release(std.testing.io);
        try std.testing.expect(!try pool.executing(std.testing.io, key, first.ticket.command));
        try first.bind(std.testing.io, &admitted);
        try std.testing.expect(try pool.executing(std.testing.io, key, first.ticket.command));
        try std.testing.expectError(error.SqlConnectionBusy, owner.take(a, @splat(8)));
        var foreign = owner;
        foreign.instance = id(999);
        try std.testing.expectError(error.SqlConnectionBusy, foreign.take(a, @splat(8)));
        {
            var renewing = (try producer.load(&source, a, connection)).?;
            defer renewing.deinit();
            try producer.renew(&source, "alice", renewing.value, instance, 80000, try native.head(), native.nonce(), 2);
        }
        // A cancelled request cannot generate more entropy, but completion
        // has reserved its nonce before taking the execution permit. Its
        // in-flight renewal remains exact even without savepoint control.
        var copied_first = first;
        var substituted = first;
        substituted.fence.backend.id = id(900);
        try std.testing.expectError(error.SqlConnectionChanged, substituted.finish(a));
        hooks.cancelled = true;
        context.deadline_ns = 1;
        try first.finish(a);
        try first.finish(a);
        try std.testing.expectEqual(producer.Phase.finishing, try phase(&source));
        hooks.cancelled = false;
        context.deadline_ns = null;
        admitted.release(std.testing.io);
        try std.testing.expect(!try pool.executing(std.testing.io, key, first.ticket.command));
        // Reopen before the next ingress command. Only pending native control
        // resumes; the earlier body cannot be adopted by either facade.
        metadata.deinit();
        metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        source = transactions.DurableSessionStore.init(a, &metadata.store);
        // Taking the next body first drains the previous FINISH through
        // the production Controller's port. No Request.attach has happened.
        context.sql_relation_owner = null;
        const observed_before = hooks.owner_calls;
        var second = try owner.take(a, @splat(8));
        try std.testing.expect(hooks.owner_calls > observed_before);
        try std.testing.expect(second.relation_owner.?.eql(expected_owner));
        var foreign_owner = owner;
        foreign_owner.principal = "mallory";
        const before_foreign = native.calls;
        try std.testing.expectError(error.SqlConnectionNotFound, foreign_owner.take(a, @splat(8)));
        try std.testing.expect(context.sql_relation_owner == null);
        try std.testing.expectEqual(before_foreign, native.calls);
        // take revalidates the genuine capsule but cannot issue another body
        // while the second command is already executing. enroll is an idle
        // registration operation, so it is not the revalidation API here.
        try std.testing.expectError(error.SqlConnectionBusy, owner.take(a, @splat(8)));
        try std.testing.expect(context.sql_relation_owner.?.eql(expected_owner));
        try std.testing.expectEqual(first.ticket.command.sequence + 1, second.ticket.command.sequence);
        try std.testing.expectEqual(owner.instance, second.ticket.command.executor);
        try std.testing.expect(!std.mem.eql(u8, &first.ticket.command.nonce, &second.ticket.command.nonce));
        try std.testing.expect(!std.meta.eql(first.ticket.command, second.ticket.command));
        const before_old_finish = native.calls;
        admitted = try pool.acquire(a, std.testing.io, key);
        try std.testing.expectError(error.SqlConnectionBusy, copied_first.bind(std.testing.io, &admitted));
        try std.testing.expect(!try pool.executing(std.testing.io, key, first.ticket.command));
        try second.bind(std.testing.io, &admitted);
        try copied_first.finish(a);
        try std.testing.expect(try pool.executing(std.testing.io, key, second.ticket.command));
        try std.testing.expectEqual(before_old_finish, native.calls);
        var still_executing = (try producer.load(&source, a, connection)).?;
        defer still_executing.deinit();
        try std.testing.expectEqualDeep(second.ticket, still_executing.value.ticket.?);
        try std.testing.expectEqual(producer.Phase.executing, still_executing.value.phase);
        try second.finish(a);
        try native.until(&source, .idle, 2);
        try owner.retire(a);
        try native.until(&source, .retired, 2);
        try std.testing.expectError(error.SqlConnectionNotFound, owner.take(a, @splat(8)));
    };
}

test "SQL command producer native ingress discovery is capability gated and cannot mix selectors or realms" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ingress-discovery", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    try metadata.applyStandaloneCommand(group, .{ .initialize_metadata_incarnation = @splat('1') });
    const query: authority.Query = .{ .incarnation = @splat(0), .standalone = false, .actor = actor, .database = 0, .discovery = "default" };
    const before = try std.json.Stringify.valueAlloc(a, protocol.Activation{ .version = authority.decoder_version - 1, .incarnation = @splat('1'), .member_count = 1, .membership_fingerprint = @splat(7) }, .{});
    defer a.free(before);
    try metadata.applyStandaloneCommand(group, .{ .activate_topology_protocol = before });
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, metadata.sqlLockRead(a, group, query, .{}));
    const current = try std.json.Stringify.valueAlloc(a, protocol.Activation{ .version = authority.decoder_version, .incarnation = @splat('1'), .member_count = 1, .membership_fingerprint = @splat(7) }, .{});
    defer a.free(current);
    try metadata.applyStandaloneCommand(group, .{ .activate_topology_protocol = current });
    const bytes = try metadata.sqlLockRead(a, group, query, .{});
    defer a.free(bytes);
    var cut = try std.json.parseFromSlice(authority.Snapshot, a, bytes, .{});
    defer cut.deinit();
    try std.testing.expectEqual(@as(?u64, 1), cut.value.database_id);
    try std.testing.expect(cut.value.scope == null and cut.value.owner == null and cut.value.next_work == null);
    var forged = query;
    forged.standalone = true;
    try std.testing.expectError(error.CatalogGenerationChanged, metadata.sqlLockRead(a, group, forged, .{}));
    forged = query;
    forged.work = .{ .observed_at_ms = 2 };
    try std.testing.expectError(error.InvalidCatalogMutation, forged.validate());
    forged = query;
    forged.database = 1;
    try std.testing.expectError(error.InvalidCatalogMutation, forged.validate());
    forged = query;
    forged.discovery = "missing";
    try std.testing.expectError(error.DatabaseNotFound, metadata.sqlLockRead(a, group, forged, .{}));
}

test "SQL command producer native ingress cancellation skips an untaken body without dropping existing session locks" {
    const execution = @import("../session/command_execution.zig");
    const advisory = @import("../session/advisory_execution.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    // Exercise execution-only cancellation, a canceled ingress read and
    // the wire path where the command journal shares the same deadline.
    const Control = enum { runtime_only, request_only, with_journal };
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| for ([_]bool{ false, true }) |after| for ([_]Control{ .runtime_only, .request_only, .with_journal }) |controlled| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/ingress-skipped-{any}-{any}-{any}-{any}", .{ tmp.sub_path, standalone, replicated, after, controlled });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        var hooks: IngressRuntime = .{ .native = &native };
        var request: local.api_operation.RequestContext = .{ .cancellation = .{ .ptr = &hooks, .is_cancelled_fn = IngressRuntime.isCancelled } };
        const context: ?*local.api_operation.RequestContext = if (controlled == .runtime_only) null else &request;
        const owner: execution.Controller = .{ .store = &source, .connection = connection, .principal = "alice", .actor = actor, .instance = instance, .node = if (standalone) 0 else 9, .standalone = standalone, .port = .{ .ptr = &hooks, .call = IngressRuntime.call, .journal_context = if (controlled == .with_journal) context else null }, .runtime = hooks.runtime(), .request_context = context };
        var first = try owner.take(a, @splat(8));
        var held = try advisory.Machine.init(advisoryFrame(&source, first.fence), .pg_advisory_lock, &.{local.sql_scalar.Datum.json(.{ .integer = 42 })}, null, native.nonce());
        _ = try finishMachine(&native, &held);
        try first.finish(a);
        try native.until(&source, .idle, 2);
        hooks.cancel_on_begin = true;
        native.before = !after;
        native.after = after;
        try std.testing.expectError(error.Canceled, owner.take(a, @splat(9)));
        if (context) |ctx| try std.testing.expectError(error.Canceled, ctx.ensureActive());
        {
            var skipped = (try producer.load(&source, a, connection)).?;
            defer skipped.deinit();
            try std.testing.expect(skipped.value.body_skipped and !skipped.value.recovery);
            try std.testing.expectEqual(producer.Phase.beginning, skipped.value.phase);
        }
        metadata.deinit();
        metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        source = transactions.DurableSessionStore.init(a, &metadata.store);
        hooks.cancel_on_begin = false;
        hooks.cancelled = false;
        // Fresh ingress can assist the frozen skip, but can never turn it
        // into a permission to evaluate the cancelled SQL body.
        var next = try owner.take(a, @splat(10));
        try std.testing.expectEqual(first.ticket.command.sequence + 2, next.ticket.command.sequence);
        var cut = try nativeCut(&native, next.fence.backend, held.effect);
        defer cut.deinit();
        try std.testing.expectEqual(authority.scopes.ledger.Outcome.granted, cut.value.receipt.?.outcome);
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.resources);
        try std.testing.expectEqual(@as(@TypeOf(cut.value.scope.?.state), .active), cut.value.scope.?.state);
        try next.finish(a);
        try native.until(&source, .idle, 2);
        var idle = (try producer.load(&source, a, connection)).?;
        defer idle.deinit();
        try std.testing.expect(!idle.value.body_skipped and !idle.value.recovery);
    };
}

test "SQL command producer native idle renewal during observation preserves one execution permit" {
    const execution = @import("../session/command_execution.zig");
    const Race = struct {
        native: *Native,
        store: *transactions.DurableSessionStore,
        action: enum { staged, completed, before_read, restaged, restaged_completed, next_staged, unproven, recovery },
        fired: bool = false,
        begins: usize = 0,

        fn interleave(self: *@This()) !void {
            self.fired = true;
            var prior = (try producer.load(self.store, a, connection)).?;
            defer prior.deinit();
            switch (self.action) {
                .staged => try producer.renew(self.store, "alice", prior.value, instance, 85000, try self.native.head(), self.native.nonce(), 25000),
                .restaged, .restaged_completed => {
                    // Other controls can evict the supervisor's admission
                    // before delivery. Refreshing its nonce and journal head
                    // advances the local revision without taking a command.
                    try producer.renew(self.store, "alice", prior.value, instance, 85000, try self.native.head(), self.native.nonce(), 25000);
                    for (0..authority.outcomes.retained) |_| try std.testing.expectError(error.CatalogGenerationChanged, self.native.submit(prior.value, .{ .renew = .{
                        .expected_expiry = 59999,
                        .expires_at_ms = 85000,
                        .observed_at_ms = 25000,
                    } }));
                    try self.native.step(self.store, instance, 25000);
                    if (self.action == .restaged_completed) try self.native.step(self.store, instance, 25000);
                },
                .next_staged => {
                    // One delayed read can span a full renewal and the start
                    // of the next. No command has acquired a permit yet.
                    try producer.maintain(self.store, a, prior.value, instance, 25000, self.native.nonce(), self.native.port(), .idle);
                    var renewed = (try producer.load(self.store, a, connection)).?;
                    defer renewed.deinit();
                    try producer.renew(self.store, "alice", renewed.value, instance, 105000, try self.native.head(), self.native.nonce(), 45000);
                    var staged = (try producer.load(self.store, a, connection)).?;
                    defer staged.deinit();
                    var changed = staged.value;
                    changed.revision = prior.value.revision + 2;
                    try std.testing.expect(!try producer.idleRenewalOf(a, prior.value, changed));
                    changed = staged.value;
                    changed.pending.?.operation.renew.expected_expiry -= 1;
                    try std.testing.expect(!try producer.idleRenewalOf(a, prior.value, changed));
                    changed = staged.value;
                    changed.next_command += 1;
                    try std.testing.expect(!try producer.idleRenewalOf(a, prior.value, changed));
                },
                .completed, .before_read => try producer.maintain(self.store, a, prior.value, instance, 25000, self.native.nonce(), self.native.port(), .idle),
                .unproven => try self.native.submit(prior.value, .{ .renew = .{ .expected_expiry = 60002, .expires_at_ms = 85000, .observed_at_ms = 25000 } }),
                .recovery => try producer.requestRecovery(self.store, "alice", prior.value, .{}),
            }
        }

        fn call(raw: *anyopaque, alloc: A, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (input == .sql_lock_mutate and input.sql_lock_mutate.operation == .begin) self.begins += 1;
            const race = !self.fired and input == .sql_lock_read;
            if (race and (self.action == .before_read or self.action == .unproven)) try self.interleave();
            const result = try Native.call(self.native, alloc, input);
            errdefer alloc.free(result);
            if (race and !self.fired) try self.interleave();
            return result;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]@FieldType(Race, "action"){ .staged, .completed, .before_read, .restaged, .restaged_completed, .next_staged, .unproven, .recovery }) |action| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/idle-renewal-{s}", .{ tmp.sub_path, @tagName(action) });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var store = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = true, .expiry_ms = 60002 };
        try setup(&metadata, &store, false, &native);
        try native.until(&store, .idle, 2);
        var hooks: IngressRuntime = .{ .native = &native, .now_ms = if (action == .next_staged) 45000 else 25000 };
        var race: Race = .{ .native = &native, .store = &store, .action = action };
        const owner: execution.Controller = .{ .store = &store, .connection = connection, .principal = "alice", .actor = actor, .instance = instance, .node = 9, .standalone = false, .port = .{ .ptr = &race, .call = Race.call }, .runtime = hooks.runtime() };
        if (action == .recovery or action == .unproven) {
            try std.testing.expectError(error.SqlConnectionChanged, owner.take(a, @splat(8)));
            try std.testing.expect(race.fired and race.begins == 0);
            continue;
        }
        var loan = try owner.take(a, @splat(8));
        try std.testing.expect(race.fired and race.begins == 1);
        try std.testing.expectEqual(@as(u64, 1), loan.ticket.command.sequence);
        var executing = (try producer.load(&store, a, connection)).?;
        defer executing.deinit();
        try std.testing.expectEqual(@as(u64, if (action == .next_staged) 105000 else 85000), executing.value.registration.lease.expires_at_ms);
        try std.testing.expectError(error.SqlConnectionBusy, owner.take(a, @splat(8)));
        try loan.finish(a);
        try native.until(&store, .idle, hooks.now_ms + 1);
        try std.testing.expectEqual(@as(usize, 1), race.begins);
    }
}

test "SQL command producer native finishing renewal during observation preserves one successor permit" {
    const execution = @import("../session/command_execution.zig");
    const Race = struct {
        native: *Native,
        store: *transactions.DurableSessionStore,
        action: enum { delivered, acknowledged, next_staged, next_delivered, unproven, mismatched },
        fired: bool = false,
        begins: usize = 0,

        fn call(raw: *anyopaque, alloc: A, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (input == .sql_lock_mutate and input.sql_lock_mutate.operation == .begin) self.begins += 1;
            if (!self.fired and input == .sql_lock_read) {
                self.fired = true;
                var prior = (try producer.load(self.store, a, connection)).?;
                defer prior.deinit();
                try std.testing.expect(prior.value.phase == .finishing and prior.value.pending.?.operation == .finish);
                switch (self.action) {
                    .delivered, .acknowledged, .next_staged, .next_delivered => {
                        try producer.maintain(self.store, a, prior.value, instance, 25000, self.native.nonce(), self.native.port(), .control);
                        if (self.action != .delivered) try self.native.step(self.store, instance, 25000);
                        if (self.action == .next_staged or self.action == .next_delivered) {
                            var renewed = (try producer.load(self.store, a, connection)).?;
                            defer renewed.deinit();
                            try producer.renew(self.store, "alice", renewed.value, instance, 105000, try self.native.head(), self.native.nonce(), 45000);
                            if (self.action == .next_delivered) try self.native.step(self.store, instance, 45000);
                        }
                    },
                    .unproven, .mismatched => {
                        if (self.action == .mismatched) try producer.renew(self.store, "alice", prior.value, instance, 84000, try self.native.head(), self.native.nonce(), 24000);
                        try self.native.submit(prior.value, .{ .renew = .{ .expected_expiry = 60002, .expires_at_ms = 85000, .observed_at_ms = 25000 } });
                    },
                }
            }
            return Native.call(self.native, alloc, input);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]@FieldType(Race, "action"){ .delivered, .acknowledged, .next_staged, .next_delivered, .unproven, .mismatched }) |action| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/finishing-renewal-{s}", .{ tmp.sub_path, @tagName(action) });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var store = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = true, .expiry_ms = 60002 };
        try setup(&metadata, &store, false, &native);
        try native.until(&store, .idle, 2);
        var hooks: IngressRuntime = .{ .native = &native, .now_ms = 25000 };
        var owner: execution.Controller = .{ .store = &store, .connection = connection, .principal = "alice", .actor = actor, .instance = instance, .node = 9, .standalone = false, .port = native.port(), .runtime = hooks.runtime() };
        var first = try owner.take(a, @splat(5));
        try first.finish(a);
        var race: Race = .{ .native = &native, .store = &store, .action = action };
        owner.port = .{ .ptr = &race, .call = Race.call };
        if (action == .unproven or action == .mismatched) {
            try std.testing.expectError(error.InvalidSqlBackendResponse, owner.take(a, @splat(8)));
            try std.testing.expect(race.fired and race.begins == 0);
            try std.testing.expectEqual(producer.Phase.finishing, try phase(&store));
            continue;
        }
        const successive = action == .next_staged or action == .next_delivered;
        if (successive) hooks.now_ms = 45000;
        var second = try owner.take(a, @splat(8));
        try std.testing.expect(race.fired and race.begins == 1);
        try std.testing.expectEqual(@as(u64, 2), second.ticket.command.sequence);
        var executing = (try producer.load(&store, a, connection)).?;
        defer executing.deinit();
        try std.testing.expectEqual(@as(u64, if (successive) 105000 else 85000), executing.value.registration.lease.expires_at_ms);
        try std.testing.expectError(error.SqlConnectionBusy, owner.take(a, @splat(8)));
        try second.finish(a);
        try native.until(&store, .idle, hooks.now_ms + 1);
        try std.testing.expectEqual(@as(usize, 1), race.begins);
    }
}

test "SQL command producer native exact command heartbeat renews through cold lost replies and rejects replacement admissions" {
    const execution = @import("../session/command_execution.zig");
    const admission = @import("../session/connection_admission.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/command-heartbeat-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated, .expiry_ms = 60002 };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        var hooks: IngressRuntime = .{ .native = &native };
        const owner: execution.Controller = .{ .store = &source, .connection = connection, .principal = "alice", .actor = actor, .instance = instance, .node = if (standalone) 0 else 9, .standalone = standalone, .port = native.port(), .runtime = hooks.runtime() };
        var loan = try owner.take(a, @splat(8));
        var pool: admission.Pool = .{};
        defer pool.deinit(a);
        var lease = try pool.acquire(a, std.testing.io, .init(connection, "alice"));
        defer lease.release(std.testing.io);
        try std.testing.expectError(error.SqlConnectionBusy, loan.keepAlive(a, std.testing.io, &pool));
        try loan.bind(std.testing.io, &lease);
        const before = native.calls;
        const reads = native.scope_reads;
        try std.testing.expectEqual(@as(u64, 60002), try loan.keepAlive(a, std.testing.io, &pool));
        try std.testing.expectEqual(before, native.calls);
        try std.testing.expectEqual(reads, native.scope_reads);
        hooks.now_ms = 25000;
        native.after = true;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, loan.keepAlive(a, std.testing.io, &pool));
        try std.testing.expectEqual(before + 1, native.calls);
        {
            var pending = (try producer.load(&source, a, connection)).?;
            defer pending.deinit();
            try std.testing.expectEqual(@as(u64, 85000), pending.value.pending.?.operation.renew.expires_at_ms);
            try std.testing.expectEqual(@as(u64, 60002), pending.value.registration.lease.expires_at_ms);
            try std.testing.expectEqualDeep(loan.ticket, pending.value.ticket.?);
        }
        metadata.deinit();
        metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        source = transactions.DurableSessionStore.init(a, &metadata.store);
        try std.testing.expectEqual(@as(u64, 85000), try loan.keepAlive(a, std.testing.io, &pool));
        try std.testing.expectEqual(before + 1, native.calls);
        var foreign = loan;
        foreign.controller.instance = id(900);
        try std.testing.expectError(error.SqlConnectionBusy, foreign.keepAlive(a, std.testing.io, &pool));
        lease.release(std.testing.io);
        lease = try pool.acquire(a, std.testing.io, .init(connection, "alice"));
        hooks.now_ms = 50000;
        try std.testing.expectError(error.SqlConnectionBusy, loan.keepAlive(a, std.testing.io, &pool));
        try std.testing.expectEqual(before + 1, native.calls);
        // An unbound newer admission cannot extend the abandoned command.
        try loan.finish(a);
        try native.until(&source, .idle, hooks.now_ms);
        var fresh = try owner.take(a, @splat(9));
        try fresh.bind(std.testing.io, &lease);
        try std.testing.expectError(error.SqlConnectionBusy, loan.keepAlive(a, std.testing.io, &pool));
        _ = try fresh.keepAlive(a, std.testing.io, &pool);
        _ = try fresh.keepAlive(a, std.testing.io, &pool);
        hooks.now_ms = 110001;
        try std.testing.expectError(error.SqlConnectionBusy, fresh.keepAlive(a, std.testing.io, &pool));
        var expired = (try producer.load(&source, a, connection)).?;
        defer expired.deinit();
        try std.testing.expect(expired.value.recovery);
        try std.testing.expectEqual(@as(u64, 110000), expired.value.registration.lease.expires_at_ms);
    };
}

test "SQL command producer native completion renews pending control without replaying SQL or dropping session grants" {
    const execution = @import("../session/command_execution.zig");
    const advisory = @import("../session/advisory_execution.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/completion-heartbeat-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated, .expiry_ms = 60002 };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        var hooks: IngressRuntime = .{ .native = &native };
        const owner: execution.Controller = .{ .store = &source, .connection = connection, .principal = "alice", .actor = actor, .instance = instance, .node = if (standalone) 0 else 9, .standalone = standalone, .port = native.port(), .runtime = hooks.runtime() };
        var loan = try owner.take(a, @splat(8));
        var held = try advisory.Machine.init(advisoryFrame(&source, loan.fence), .pg_advisory_lock, &.{local.sql_scalar.Datum.json(.{ .integer = 42 })}, null, native.nonce());
        _ = try finishMachine(&native, &held);
        try loan.finish(a);
        {
            var pending = (try producer.load(&source, a, connection)).?;
            defer pending.deinit();
            const before = native.calls;
            native.after = true;
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, producer.maintain(&source, a, pending.value, instance, 25000, native.nonce(), native.port(), .control));
            try std.testing.expectEqual(before + 1, native.calls);
            // The next statement may already have loaded the previous FINISH
            // when its supervisor installs the renewal. It must reload the
            // source, never deliver stale FINISH or invalidate the connection.
            try std.testing.expectError(error.SqlConnectionChanged, producer.advance(&source, a, "alice", pending.value, instance, 25000, native.nonce(), native.port()));
            try std.testing.expectEqual(before + 1, native.calls);
        }
        metadata.deinit();
        metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        source = transactions.DurableSessionStore.init(a, &metadata.store);
        try native.until(&source, .idle, 25000);
        var idle = (try producer.load(&source, a, connection)).?;
        defer idle.deinit();
        try std.testing.expectEqual(@as(u64, 85000), idle.value.registration.lease.expires_at_ms);
        try std.testing.expectEqual(loan.ticket.command.sequence + 1, idle.value.next_command);
        try std.testing.expect(!idle.value.recovery);
        var cut = try nativeCut(&native, loan.fence.backend, held.effect);
        defer cut.deinit();
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.resources);
        try std.testing.expectEqual(authority.scopes.ledger.Outcome.granted, cut.value.receipt.?.outcome);
        const before = native.calls;
        try producer.maintain(&source, a, idle.value, id(999), 50000, native.nonce(), native.port(), .idle);
        try std.testing.expectEqual(before, native.calls);
    };
}

test "SQL command producer native supervisor renews only live local owners and leaves expired sources fenced" {
    const Server = @import("../../http_server.zig").ApiHttpServer;
    const Forward = struct {
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, context: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            try std.testing.expect(context.setting_admin);
            try std.testing.expect(context.sql_completion == null);
            try context.ensureActive();
            return Native.call(raw, alloc, input);
        }
    };
    const Mode = enum { idle, executing, unbound, foreign_idle, foreign_executing, finishing, expired_idle, expired_executing, fenced };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |replicated| for (std.enums.values(Mode)) |mode| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/supervisor-heartbeat-{any}-{s}", .{ tmp.sub_path, replicated, @tagName(mode) });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        const now_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
        const expired = mode == .expired_idle or mode == .expired_executing;
        var native: Native = .{ .metadata = &metadata, .replicated = replicated, .expiry_ms = if (expired) now_ms - 1 else now_ms + 30000 };
        try setup(&metadata, &source, true, &native);
        try native.until(&source, .idle, 2);
        const executing = mode == .executing or mode == .unbound or mode == .foreign_executing or mode == .expired_executing or mode == .fenced;
        var command: ?authority.scopes.Command = null;
        if (executing or mode == .finishing) {
            const ticket = try begin(&native, &source, 200);
            _ = try execute(&source, ticket);
            command = ticket.command;
            if (mode == .finishing) try finishBody(&native, &source, ticket);
        }
        var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
        defer runtime.deinit();
        var server = Server.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &source, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &native, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
        defer server.deinit();
        server.sql_connection_admission.instance = if (mode == .foreign_idle or mode == .foreign_executing) id(999) else instance;
        const io = server.embedding_provider_runtime.io;
        var lease = try server.sql_connection_admission.acquire(a, io, .init(connection, "alice"));
        defer lease.release(io);
        if (executing and mode != .unbound) try lease.bindCommand(io, command.?);
        if (mode == .fenced) {
            var live = (try producer.load(&source, a, connection)).?;
            defer live.deinit();
            try native.submit(live.value, .{ .fence = .close });
        }
        const before = native.calls;
        var cursor: ?[32]u8 = null;
        try std.testing.expect(try producer.advanceWork(&server, &cursor));
        const should_renew = mode == .idle or mode == .executing or mode == .finishing;
        try std.testing.expectEqual(before + @as(usize, if (should_renew) 1 else 0), native.calls);
        var observed = (try producer.load(&source, a, connection)).?;
        defer observed.deinit();
        if (should_renew) {
            if (mode == .finishing) {
                try std.testing.expect(observed.value.pending.?.operation == .renew);
                try std.testing.expect(observed.value.pending.?.operation.renew.expires_at_ms > native.expiry_ms);
            } else {
                try std.testing.expect(observed.value.pending == null);
                try std.testing.expect(observed.value.registration.lease.expires_at_ms > native.expiry_ms);
            }
            // The next sweep acknowledges native proof without another write.
            cursor = null;
            try std.testing.expect(try producer.advanceWork(&server, &cursor));
            try std.testing.expectEqual(before + 1, native.calls);
            var renewed = (try producer.load(&source, a, connection)).?;
            defer renewed.deinit();
            try std.testing.expect(renewed.value.registration.lease.expires_at_ms > native.expiry_ms);
            try std.testing.expect(!renewed.value.recovery);
        } else {
            try std.testing.expectEqual(native.expiry_ms, observed.value.registration.lease.expires_at_ms);
            try std.testing.expectEqual(expired or mode == .fenced, observed.value.recovery);
        }
    };
}

fn prepareDiscardResources(source: *transactions.DurableSessionStore, node: u64, now_ms: u64, expires_at_ms: u64, fence: *const authority.scopes.CommandFence) !u64 {
    const prepared = @import("../session/prepared.zig");
    const other: [32]u8 = @splat('c');
    _ = try connections.mutate(source, .{ .create = .{ .id = other, .principal = "alice", .owner_node_id = node, .expires_at_ms = expires_at_ms, .database = "main", .namespace = "public" } }, "alice", node, now_ms);
    _ = try connections.mutateWithCommand(source, .{ .overlay = .{ .id = connection, .expected_revision = 1, .entries = &.{.{ .identity = .{ .id = 44, .generation = 1 }, .value = .{ .string = "before" } }} } }, "alice", node, now_ms, fence);
    const sequence: local.sql_sequence_session.Identity = .{ .incarnation = @splat(0x11), .id = 9 };
    _ = try connections.mutateWithCommand(source, .{ .sequence_state = .{ .id = connection, .generation = 1, .sequence_epoch = 1, .active_txn = null, .value = .{ .values = &.{.{ .identity = sequence, .value = 42 }}, .last = sequence } } }, "alice", node, now_ms, fence);
    var path: @import("../../../pgwire/search_path.zig").Path = .{};
    try path.append(try @import("../../../pgwire/search_path.zig").Namespace.init("before"));
    _ = try connections.mutateWithCommand(source, .{ .search_path = .{ .id = connection, .expected_revision = 3, .value = path } }, "alice", node, now_ms, fence);
    for ([_][32]u8{ @splat('b'), @splat('d') }, [_][32]u8{ connection, other }) |resource_id, owner| {
        var record = try connections.load(source, a, owner, "alice", node, now_ms);
        defer record.deinit();
        try prepared.create(source, .{ .id = resource_id, .principal = "alice", .owner_node_id = node, .expires_at_ms = expires_at_ms, .database = record.value.database, .namespace = "public", .statement = "SELECT 1", .connection_id = owner, .connection_generation = 1, .parameter_types = &.{}, .bindings = &.{} }, now_ms);
    }
    return 4;
}

fn requireDiscardState(source: *transactions.DurableSessionStore, node: u64, now_ms: u64, reset: bool) !void {
    const prepared = @import("../session/prepared.zig");
    var record = try connections.load(source, a, connection, "alice", node, now_ms);
    defer record.deinit();
    try std.testing.expectEqual(@as(u64, if (reset) 2 else 1), record.value.generation);
    try std.testing.expectEqual(@as(u64, if (reset) 2 else 1), record.value.sequence_epoch);
    try std.testing.expectEqual(@as(u64, if (reset) 5 else 4), record.value.revision);
    try std.testing.expectEqual(@as(usize, if (reset) 0 else 1), record.value.overlay.len);
    try std.testing.expectEqual(@as(usize, if (reset) 0 else 1), record.value.sequence_state.values.len);
    try std.testing.expectEqual(reset, record.value.lookup_path == null);
    const resource: [32]u8 = @splat('b');
    if (reset) {
        try std.testing.expectError(error.SqlPreparedNotFound, prepared.loadForConnection(source, a, &resource, "alice", node, now_ms, connection));
    } else {
        var own = try prepared.loadForConnection(source, a, &resource, "alice", node, now_ms, connection);
        defer own.deinit();
    }
    const other: [32]u8 = @splat('d');
    var retained = try prepared.loadForConnection(source, a, &other, "alice", node, now_ms, @splat('c'));
    defer retained.deinit();
}

test "SQL command producer native DISCARD atomically resets resources with resumable unlock intent across cold faults" {
    const advisory = @import("../session/advisory_execution.zig");
    const Datum = local.sql_scalar.Datum;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/discard-control-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 200);
        const fence = try execute(&source, ticket);
        const node: u64 = if (standalone) 0 else 9;
        const revision = try prepareDiscardResources(&source, node, 2, 900, &fence);
        for (0..3) |ordinal| {
            var grant = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_lock, &.{Datum.json(.{ .integer = if (ordinal == 2) 43 else 42 })}, null, native.nonce());
            _ = try finishMachine(&native, &grant);
        }
        for ([_]@FieldType(transactions.DurableSessionStore, "fail_connection_publication_for_test"){ .source, .resources, .connection }) |failure| {
            var prior = (try producer.load(&source, a, connection)).?;
            defer prior.deinit();
            const plan = try producer.observeControlPlan(a, prior.value, instance, null, 2, native.nonce(), native.port());
            source.fail_connection_publication_for_test = failure;
            try std.testing.expectError(error.InjectedSessionStoreFailure, connections.mutateWithCommand(&source, .{ .discard_scoped = .{ .id = connection, .expected_revision = revision, .plan = plan } }, "alice", node, 2, &fence));
            source.fail_connection_publication_for_test = null;
            try requireDiscardState(&source, node, 2, false);
            var unchanged = (try producer.load(&source, a, connection)).?;
            defer unchanged.deinit();
            try std.testing.expect(unchanged.value.control_effect == null and unchanged.value.pending == null);
        }
        {
            var prior = (try producer.load(&source, a, connection)).?;
            defer prior.deinit();
            const stale = try producer.observeControlPlan(a, prior.value, instance, null, 2, native.nonce(), native.port());
            try producer.renew(&source, "alice", prior.value, instance, 80000, try native.head(), native.nonce(), 2);
            try std.testing.expectError(error.SqlConnectionChanged, connections.mutateWithCommand(&source, .{ .discard_scoped = .{ .id = connection, .expected_revision = revision, .plan = stale } }, "alice", node, 2, &fence));
            try requireDiscardState(&source, node, 2, false);
        }
        for (0..8) |_| {
            var current = (try producer.load(&source, a, connection)).?;
            defer current.deinit();
            if (current.value.pending == null) break;
            try native.step(&source, instance, 2);
        }
        {
            var prior = (try producer.load(&source, a, connection)).?;
            defer prior.deinit();
            const plan = try producer.observeControlPlan(a, prior.value, instance, null, 2, native.nonce(), native.port());
            try std.testing.expectEqual(@as(usize, 1), try connections.mutateWithCommand(&source, .{ .discard_scoped = .{ .id = connection, .expected_revision = revision, .plan = plan } }, "alice", node, 2, &fence));
        }
        try requireDiscardState(&source, node, 2, true);
        try std.testing.expectError(error.SqlConnectionBusy, connections.mutateWithCommand(&source, .{ .discard_sequences = connection }, "alice", node, 2, &fence));
        {
            var cut = try nativeCut(&native, fence.backend, null);
            defer cut.deinit();
            try std.testing.expectEqual(@as(u32, 2), cut.value.owner.?.resources);
        }
        try finishBody(&native, &source, ticket);
        native.before = !replicated;
        native.after = replicated;
        for (0..64) |_| {
            if (try phase(&source) == .idle) break;
            native.step(&source, instance, 2) catch |err| switch (err) {
                error.MetadataMutationOutcomeUnknown => {},
                else => return err,
            };
            metadata.deinit();
            metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
            source = transactions.DurableSessionStore.init(a, &metadata.store);
        }
        try std.testing.expectEqual(producer.Phase.idle, try phase(&source));
        try requireDiscardState(&source, node, 2, true);
        var cut = try nativeCut(&native, fence.backend, null);
        defer cut.deinit();
        try std.testing.expectEqual(@as(u32, 0), cut.value.owner.?.resources);
        try std.testing.expectEqual(@as(@TypeOf(cut.value.scope.?.state), .active), cut.value.scope.?.state);
        const next = try begin(&native, &source, 300);
        const next_fence = try execute(&source, next);
        try std.testing.expect(next_fence.backend.eql(fence.backend));
        var reused = try advisory.Machine.init(advisoryFrame(&source, next_fence), .pg_advisory_lock, &.{Datum.json(.{ .integer = 42 })}, null, native.nonce());
        _ = try finishMachine(&native, &reused);
    };
}

test "SQL command producer native DISCARD settings adapter survives lost control replies and cancellation after reset" {
    const advisory = @import("../session/advisory_execution.zig");
    const http = @import("../../http_server.zig");
    const Forward = struct {
        native: *Native,
        cancel: *std.atomic.Value(bool),
        cancel_on_effect: bool,
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, context: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try context.ensureActive();
            const stop = self.cancel_on_effect and input == .sql_lock_mutate and input.sql_lock_mutate.operation == .effect;
            defer if (stop) {
                self.cancel.store(true, .release);
            };
            return Native.call(self.native, alloc, input);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |replicated| for ([_]bool{ false, true }) |cancel| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/discard-settings-{any}-{any}", .{ tmp.sub_path, replicated, cancel });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        const now_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
        var native: Native = .{ .metadata = &metadata, .replicated = replicated, .expiry_ms = now_ms + 60000, .database = "default" };
        try setup(&metadata, &source, true, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 200);
        const fence = try execute(&source, ticket);
        const revision = try prepareDiscardResources(&source, 0, now_ms, now_ms + 30000, &fence);
        var grant = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_lock, &.{local.sql_scalar.Datum.json(.{ .integer = 42 })}, null, native.nonce());
        _ = try finishMachine(&native, &grant);
        var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
        defer runtime.deinit();
        var cancelled: std.atomic.Value(bool) = .init(false);
        var forward: Forward = .{ .native = &native, .cancel = &cancelled, .cancel_on_effect = cancel };
        var server = http.ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &source, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &forward, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
        defer server.deinit();
        server.sql_connection_admission.instance = instance;
        var user: ?http.AuthenticatedIdentity = .{ .username = @constCast("alice") };
        var adapter: @import("../execution/execution.zig").Adapter = .{ .server = &server, .identity = &user, .database = "default", .namespace = "public", .connection_id = connection, .connection_revision = revision, .context = .{ .sql_command_fence = &fence, .cancellation = .fromAtomic(&cancelled) } };
        native.after = true;
        if (cancel) {
            try std.testing.expectError(error.Canceled, @import("../transport/http_settings.zig").execute(a, &adapter, .discard_all, &.{}));
            try finishBody(&native, &source, ticket);
            try native.until(&source, .idle, now_ms);
        } else {
            var result = try @import("../transport/http_settings.zig").execute(a, &adapter, .discard_all, &.{});
            defer result.deinit();
            try std.testing.expectEqualStrings("DISCARD ALL", result.output.command_tag);
            var current = (try producer.load(&source, a, connection)).?;
            defer current.deinit();
            try std.testing.expect(current.value.control_effect == null and !current.value.recovery);
        }
        try requireDiscardState(&source, 0, now_ms, true);
        var cut = try nativeCut(&native, fence.backend, null);
        defer cut.deinit();
        try std.testing.expectEqual(@as(u32, 0), cut.value.owner.?.resources);
        try std.testing.expectEqual(@as(@TypeOf(cut.value.scope.?.state), .active), cut.value.scope.?.state);
    };
}

test "SQL command producer native upkeep progresses with exhausted request concurrency and a blocked owner" {
    const http = @import("../../http_server.zig");
    const Forward = struct {
        native: *Native,
        io: std.Io = undefined,
        mutex: std.Io.Mutex = .init,
        entered: std.Io.Event = .unset,
        waiting: std.atomic.Value(usize) = .init(0),
        maximum: std.atomic.Value(usize) = .init(0),
        stopped: std.atomic.Value(usize) = .init(0),
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, context: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (input == .sql_lock_read and input.sql_lock_read.backend != null and input.sql_lock_read.backend.?.eql(.{ .incarnation = @splat(0x11), .id = id(2), .fence = 1 })) {
                const concurrent = self.waiting.fetchAdd(1, .acq_rel) + 1;
                defer _ = self.waiting.fetchSub(1, .release);
                _ = self.maximum.fetchMax(concurrent, .acq_rel);
                self.entered.set(self.io);
                var event: std.Io.Event = .unset;
                while (true) {
                    context.ensureActive() catch |err| {
                        if (err == error.Canceled) _ = self.stopped.fetchAdd(1, .release);
                        return err;
                    };
                    event.waitTimeout(self.io, .{ .duration = .{ .raw = .fromMilliseconds(5), .clock = .awake } }) catch |err| switch (err) {
                        error.Timeout => {},
                        error.Canceled => return err,
                    };
                }
            }
            try context.ensureActive();
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            return Native.call(self.native, alloc, input);
        }
        fn deny(_: ?*anyopaque, _: usize, _: std.mem.Alignment, _: []const u8, _: std.mem.Alignment, _: *const fn (*const anyopaque, *anyopaque) void) std.Io.ConcurrentError!*std.Io.AnyFuture {
            return error.ConcurrencyUnavailable;
        }
        fn empty() void {}
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/upkeep-independent", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var source = transactions.DurableSessionStore.init(a, &metadata.store);
    const initial_expiry = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms + 30000;
    var native: Native = .{ .metadata = &metadata, .replicated = true, .expiry_ms = initial_expiry };
    try setup(&metadata, &source, true, &native);
    try native.until(&source, .idle, 2);
    var last: [32]u8 = undefined;
    // More owners than upkeep workers: registration and renewal must make
    // progress in bounded rounds while the first backend's RPC cannot finish.
    for (0..20) |ordinal| {
        const key = @import("../execution/resource_routing.zig").encode(0, id(ordinal + 400));
        last = key;
        _ = try connections.mutate(&source, .{ .create = .{ .id = key, .principal = "alice", .owner_node_id = 0, .expires_at_ms = initial_expiry, .database = "default", .namespace = "public" } }, "alice", 0, initial_expiry - 30000);
        const registration: authority.scopes.Registration = .{ .connection = key, .nonce = native.nonce(), .standalone = true, .lease = .{ .backend = .{ .incarnation = @splat(0x11), .id = id(ordinal + 500), .fence = 1 }, .database = 1, .node = 0, .principal = try authority.principalDigest(a, .bootstrap), .expires_at_ms = initial_expiry } };
        try producer.create(&source, "alice", registration, actor, instance, try native.head(), native.nonce(), initial_expiry - 30000, 0);
    }
    var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
    defer runtime.deinit();
    var forward: Forward = .{ .native = &native };
    var server = http.ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &source, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &forward, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
    var closed = false;
    defer if (!closed) server.deinit();
    const original_io = server.embedding_provider_runtime.io;
    forward.io = original_io;
    var denied_vtable = original_io.vtable.*;
    denied_vtable.concurrent = Forward.deny;
    server.embedding_provider_runtime.io.vtable = &denied_vtable;
    defer if (!closed) {
        server.embedding_provider_runtime.io = original_io;
    };
    try std.testing.expectError(error.ConcurrencyUnavailable, server.embedding_provider_runtime.io.concurrent(Forward.empty, .{}));
    server.sql_connection_admission.instance = instance;
    try std.testing.expect(server.sql_prepared_work_mutex.tryLock());
    // Keep the ordinary maintenance lane unavailable for the entire campaign.
    var prepared_locked = true;
    defer if (prepared_locked) server.sql_prepared_work_mutex.unlock();
    try server.ensureSqlCommandUpkeep();
    const service = server.sql_command_upkeep.?;
    try std.testing.expectEqual(@import("antfly_local_sources").runtime_thread_config.catalog_stack_size, service.io_impl.stack_size);
    try server.ensureSqlCommandUpkeep();
    try std.testing.expect(service == server.sql_command_upkeep.?);
    try forward.entered.waitTimeout(original_io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
    const deadline = @import("antfly_platform").time.monotonicNs() + 8 * std.time.ns_per_s;
    var renewed = false;
    while (@import("antfly_platform").time.monotonicNs() < deadline) {
        var record = (try producer.load(&source, a, last)).?;
        defer record.deinit();
        if (record.value.phase == .idle and record.value.pending == null and record.value.registration.lease.expires_at_ms > initial_expiry and forward.waiting.load(.acquire) != 0) {
            renewed = true;
            break;
        }
        try original_io.sleep(.fromMilliseconds(5), .awake);
    }
    try std.testing.expect(renewed);
    try std.testing.expectEqual(@as(usize, 1), forward.maximum.load(.acquire));
    try std.testing.expect(service.completed.load(.acquire) > 20);
    // Shutdown cancels the still-blocked owner's native context and joins all
    // workers before releasing the API's stores, I/O or borrowed source.
    server.sql_prepared_work_mutex.unlock();
    prepared_locked = false;
    server.embedding_provider_runtime.io = original_io;
    server.deinit();
    closed = true;
    try std.testing.expect(forward.stopped.load(.acquire) != 0);
}

test "SQL command producer native enrolled HTTP requests own authority through cancellation and close" {
    const http = @import("../../http_server.zig");
    const httpx = @import("httpx");
    const Forward = struct {
        native: *Native,
        io: std.Io = undefined,
        mutex: std.Io.Mutex = .init,
        cancel: *std.atomic.Value(bool),
        store: *transactions.DurableSessionStore,
        server: ?*http.ApiHttpServer = null,
        lose_signal: std.atomic.Value(bool) = .init(false),
        fail_finish: std.atomic.Value(bool) = .init(false),
        cancel_effect: std.atomic.Value(bool) = .init(false),
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, context: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try context.ensureActive();
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            const bytes = try Native.call(self.native, alloc, input);
            if (input == .sql_lock_mutate and input.sql_lock_mutate.operation == .effect) {
                if (self.fail_finish.load(.acquire)) self.store.fail_command_finish_for_test.store(true, .release);
                if (self.lose_signal.load(.acquire)) {
                    const server = self.server.?;
                    server.sql_connection_admission.publish(server.embedding_provider_runtime.io, .init(connection, ""), input.sql_lock_mutate.operation.effect.command, null);
                    alloc.free(bytes);
                    return error.Canceled;
                }
            }
            if (input == .sql_lock_mutate and input.sql_lock_mutate.operation == .effect and self.cancel_effect.load(.acquire)) {
                self.cancel.store(true, .release);
                alloc.free(bytes);
                return error.Canceled;
            }
            return bytes;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/enrolled-http-{any}", .{ tmp.sub_path, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        const now_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
        var native: Native = .{ .metadata = &metadata, .replicated = replicated, .expiry_ms = now_ms + 60000, .database = "default", .principal = "" };
        try setup(&metadata, &source, true, &native);
        try native.until(&source, .idle, 2);
        var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
        defer runtime.deinit();
        var cancelled: std.atomic.Value(bool) = .init(false);
        var forward: Forward = .{ .native = &native, .cancel = &cancelled, .store = &source };
        var server = http.ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &source, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &forward, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
        defer server.deinit();
        forward.io = server.embedding_provider_runtime.io;
        forward.server = &server;
        server.sql_connection_admission.instance = instance;
        var handler: @import("../../httpx_handler.zig").AntflyApiHandler = .{ .api_server = &server };
        for ([_][]const u8{ "SELECT pg_advisory_lock(42)", "SELECT pg_advisory_lock(-42, 7)", "SELECT pg_advisory_unlock(42)", "SELECT pg_advisory_lock(43)", "SELECT pg_advisory_lock(45)", "SELECT pg_advisory_unlock_all()", "SELECT pg_advisory_lock(44)" }, 0..) |statement, ordinal| {
            cancelled.store(false, .release);
            forward.cancel_effect.store(ordinal == 3, .release);
            forward.lose_signal.store(ordinal == 4, .release);
            forward.fail_finish.store(ordinal == 6, .release);
            var request = try httpx.Request.init(a, .POST, "http://127.0.0.1/db/v1/sql");
            defer request.deinit();
            const body = try std.json.Stringify.valueAlloc(a, .{ .statement = statement, .connection_id = &connection }, .{});
            defer a.free(body);
            request.body = body;
            var context = httpx.Context.init(a, std.testing.io, &request);
            defer context.deinit();
            context.cancellation = &cancelled;
            var response = try handler.executeSQL(&context);
            defer response.deinit();
            if (ordinal == 3 or ordinal == 4) {
                try std.testing.expect(response.status.code >= 400);
                try std.testing.expectEqual(ordinal == 3, cancelled.load(.acquire));
            } else if (ordinal == 6) {
                source.fail_command_finish_for_test.store(false, .release);
                try std.testing.expect(response.status.code >= 400);
                var diagnostic = try std.json.parseFromSlice(struct { code: []const u8 }, a, response.body.?, .{ .ignore_unknown_fields = true });
                defer diagnostic.deinit();
                try std.testing.expectEqualStrings("40003", diagnostic.value.code);
            } else {
                if (response.status.code != 200) std.debug.print("enrolled SQL response {d}: {s}\n", .{ response.status.code, response.body orelse "" });
                try std.testing.expectEqual(@as(u16, 200), response.status.code);
            }
            var current = (try producer.load(&source, a, connection)).?;
            defer current.deinit();
            if (ordinal == 6) try std.testing.expectEqual(producer.Phase.executing, current.value.phase) else try std.testing.expect(current.value.phase == .finishing or current.value.phase == .idle);
            try std.testing.expect(!current.value.recovery);
        }
        cancelled.store(false, .release);
        forward.cancel_effect.store(false, .release);
        var request = try httpx.Request.init(a, .DELETE, "http://127.0.0.1/db/v1/sql/connections");
        defer request.deinit();
        var context = httpx.Context.init(a, std.testing.io, &request);
        defer context.deinit();
        var response = try handler.closeSQLConnection(&context, &connection);
        defer response.deinit();
        try std.testing.expectEqual(@as(u16, 200), response.status.code);
        try std.testing.expect((try producer.load(&source, a, connection)) == null);
        try std.testing.expectError(error.SqlConnectionNotFound, connections.load(&source, a, connection, "", 0, now_ms));
        // The native fence outlives local source/connection reclamation.
        const bytes = try metadata.sqlLockRead(a, group, .{ .incarnation = @splat(0x11), .standalone = true, .actor = actor, .database = 1, .backend = .{ .incarnation = @splat(0x11), .id = id(2), .fence = 1 } }, .{ .setting_admin = true });
        defer a.free(bytes);
        var cut = try std.json.parseFromSlice(authority.Snapshot, a, bytes, .{});
        defer cut.deinit();
        try std.testing.expectEqual(@as(@TypeOf(cut.value.scope.?.state), .retired), cut.value.scope.?.state);
        try std.testing.expectEqual(@as(u32, 0), cut.value.owner.?.resources);
    }
}

test "SQL command producer native autocommit advisory reads lazily decide and release transaction grants" {
    const http = @import("../../http_server.zig");
    const httpx = @import("httpx");
    const Forward = struct {
        native: *Native,
        store: *transactions.DurableSessionStore,
        io: std.Io = undefined,
        mutex: std.Io.Mutex = .init,
        effects: usize = 0,
        cancel: *std.atomic.Value(bool),
        cancel_effect: std.atomic.Value(bool) = .init(false),
        fail_abort: std.atomic.Value(bool) = .init(false),
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, context: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try context.ensureActive();
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (input == .sql_lock_mutate and input.sql_lock_mutate.operation == .effect) {
                const action = input.sql_lock_mutate.operation.effect.effect.action;
                // Count statement effects separately from the completion
                // control that now drains before the HTTP reply is returned.
                if (action != .control or action.control == .unlock_all) self.effects += 1;
            }
            if (input == .sql_prepared_read and input.sql_prepared_read == .operation and self.cancel.load(.acquire) and self.fail_abort.swap(false, .acq_rel)) {
                self.store.fail_command_recovery_once_for_test.store(true, .release);
                return error.GroupLeaderUnavailable;
            }
            if (input == .sql_routine_snapshot) return self.native.metadata.sqlRoutineSnapshot(alloc, group, input.sql_routine_snapshot, .{ .setting_admin = true });
            switch (input) {
                .sql_sequence_prepare => return alloc.dupe(u8, "{}"),
                .sql_sequence_snapshot => |request| return self.native.metadata.sqlSequenceSnapshot(alloc, group, request, .{ .setting_admin = true }),
                .sql_sequence_counter_mutate => |request| {
                    const body = try std.json.Stringify.valueAlloc(alloc, request, .{});
                    defer alloc.free(body);
                    const command: storage.TransitionCommand = .{ .apply_sql_sequence_counter = body };
                    if (self.native.replicated) {
                        const encoded = try storage.encodeTransitionCommand(alloc, command);
                        defer alloc.free(encoded);
                        self.native.index += 1;
                        const entries = try @import("../../../raft/state_machine/mod.zig").encodeCommittedEntries(alloc, &.{.{ .term = 1, .index = self.native.index, .entry_type = .normal, .data = encoded }});
                        defer alloc.free(entries);
                        try self.native.metadata.snapshotBuilder().applyBatch(.{ .group_id = group, .commit_index = self.native.index, .entries_bytes = entries });
                    } else try self.native.metadata.applyStandaloneCommand(group, command);
                    return std.json.Stringify.valueAlloc(alloc, try self.native.metadata.sqlSequenceCounterOutcome(alloc, group, request), .{});
                },
                .sql_sequence_counter_outcome => |request| return std.json.Stringify.valueAlloc(alloc, try self.native.metadata.sqlSequenceCounterOutcome(alloc, group, request), .{}),
                else => {},
            }
            const bytes = try Native.call(self.native, alloc, input);
            if (input == .sql_lock_mutate and input.sql_lock_mutate.operation == .effect and self.cancel_effect.load(.acquire)) {
                self.cancel.store(true, .release);
                alloc.free(bytes);
                return error.Canceled;
            }
            return bytes;
        }
    };
    const Case = struct { sql: []const u8, success: bool = true, resources: u32 = 0, cancel: bool = false, fail_abort: bool = false, effects: usize = 1, first: ?i64 = null, parameters: []const std.json.Value = &.{} };
    const cases = [_]Case{
        .{ .sql = "SELECT 1", .effects = 0 },
        .{ .sql = "SELECT CASE WHEN false THEN pg_try_advisory_xact_lock(42) ELSE false END", .effects = 0 },
        .{ .sql = "SELECT pg_try_advisory_xact_lock(NULL::bigint)", .effects = 0 },
        .{ .sql = "SELECT pg_advisory_xact_lock(42)" },
        .{ .sql = "SELECT pg_try_advisory_xact_lock(42), pg_try_advisory_xact_lock(42)", .effects = 2 },
        .{ .sql = "SELECT pg_advisory_xact_lock_shared(-42,7), pg_try_advisory_xact_lock_shared(-42,7)", .effects = 2 },
        .{ .sql = "SELECT pg_advisory_lock(42)", .resources = 1 },
        .{ .sql = "SELECT pg_advisory_xact_lock(42), pg_advisory_unlock(42)", .effects = 2 },
        .{ .sql = "SELECT pg_advisory_xact_lock(42), pg_advisory_lock(42)", .resources = 1, .effects = 2 },
        .{ .sql = "SELECT pg_advisory_unlock(42)" },
        .{ .sql = "SELECT 1 / CASE WHEN pg_try_advisory_xact_lock(42) THEN $1 ELSE 1 END", .parameters = &.{.{ .integer = 0 }}, .success = false },
        .{ .sql = "SELECT pg_advisory_xact_lock(42)" },
        .{ .sql = "SELECT hidden_lock(42::bigint)" },
        .{ .sql = "SELECT hidden_lock(42::bigint), hidden_lock(43::bigint)", .effects = 2 },
        .{ .sql = "SELECT CASE WHEN false THEN hidden_lock(42::bigint) ELSE false END", .effects = 0 },
        .{ .sql = "WITH r AS MATERIALIZED (SELECT hidden_lock(42::bigint) AS x) SELECT x FROM r" },
        .{ .sql = "SELECT pg_advisory_xact_lock(42)", .success = false, .cancel = true },
        .{ .sql = "SELECT hidden_lock(42::bigint)", .success = false, .cancel = true },
        .{ .sql = "SELECT hidden_lock(42::bigint)" },
        .{ .sql = "EXPLAIN SELECT hidden_lock(42::bigint)", .effects = 0 },
        .{ .sql = "SELECT hidden_lock(42::bigint) LIMIT 0", .effects = 0 },
        .{ .sql = "SELECT hidden_lock(42::bigint) WHERE false", .effects = 0 },
        .{ .sql = "SELECT hidden_lock(NULL::bigint)", .effects = 0 },
        .{ .sql = "SELECT hidden_lock(42::bigint), hidden_lock(42::bigint)", .effects = 2 },
        .{ .sql = "SELECT hidden_lock(42::bigint) UNION ALL SELECT hidden_lock(43::bigint)", .effects = 2 },
        .{ .sql = "SELECT CASE WHEN hidden_lock(42::bigint) THEN hidden_lock(43::bigint) ELSE false END", .effects = 2 },
        .{ .sql = "WITH r AS MATERIALIZED (SELECT hidden_lock(42::bigint) AS x) SELECT x,x FROM r" },
        .{ .sql = "SELECT nextval('counter'), pg_advisory_xact_lock(42)", .first = 1 },
        .{ .sql = "SELECT pg_advisory_xact_lock(42), nextval('counter')" },
        .{ .sql = "SELECT hidden_counter('counter'), hidden_lock(42::bigint)", .first = 3 },
        .{ .sql = "SELECT hidden_lock(42::bigint), hidden_counter('counter')" },
        .{ .sql = "SELECT pg_advisory_xact_lock(42), hidden_counter('counter') / (hidden_counter('counter') - currval('counter'))", .success = false },
        .{ .sql = "SELECT lastval()", .first = 6, .effects = 0 },
        .{ .sql = "SELECT hidden_counter('counter'), pg_advisory_xact_lock(42), 1 / (hidden_counter('counter') - currval('counter'))", .success = false },
        .{ .sql = "SELECT lastval()", .first = 8, .effects = 0 },
        .{ .sql = "SELECT hidden_lock(42::bigint), hidden_counter('counter') / (hidden_counter('counter') - currval('counter'))", .success = false },
        .{ .sql = "SELECT lastval()", .first = 10, .effects = 0 },
        .{ .sql = "SELECT pg_advisory_xact_lock(42)", .success = false, .cancel = true, .fail_abort = true },
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/implicit-advisory-{any}", .{ tmp.sub_path, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        const now_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
        var native: Native = .{ .metadata = &metadata, .replicated = replicated, .expiry_ms = now_ms + 60000, .database = "default", .principal = "" };
        try setup(&metadata, &source, true, &native);
        try native.until(&source, .idle, 2);
        // Sequence admission needs the same constraint-name root as production
        // startup. Drive the real bounded coordinator; no fabricated root or
        // private registry keys stand in for its adoption/publication proofs.
        var catalog_bootstrap: @import("../../../metadata/standalone_relation_reconciliation.zig").Coordinator = .{};
        const bootstrap_deadline = @import("antfly_platform").time.monotonicNs() + 10 * std.time.ns_per_s;
        var catalog_ready = false;
        while (@import("antfly_platform").time.monotonicNs() < bootstrap_deadline) {
            catalog_bootstrap.next_round_at_ns = 0;
            _ = try catalog_bootstrap.step(&metadata, a, group, @splat('1'), 0, @import("antfly_platform").time.monotonicNs(), .startup);
            const work = try metadata.relationReconciliationWork(group);
            if (work.current) |state| if (state.phase == .ready and state.coverage == .constraint_names and work.root != null and work.root.?.eql(local.system_catalog_relation_reconciliation.Generation.of(&state))) {
                catalog_ready = true;
                break;
            };
            try std.testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        try std.testing.expect(catalog_ready);
        const routines = @import("../../../system_catalog/routines.zig");
        const definition: routines.Mutation = .{ .admission = .{ .nonce = id(999), .head = (try metadata.systemCatalogMeta(a, group)).sequence_outcome_head orelse 0 }, .target = .{ .table = "hidden_lock" }, .namespace_id = 2, .incarnation = @splat(0x11), .operation = .{ .publish = .{ .definition = .{ .arguments = &.{.{ .type = .{ .scalar = .int64 } }}, .result = .{ .scalar = .boolean }, .body = "SELECT pg_try_advisory_xact_lock($1)", .owner = .auth_disabled } } } };
        const definition_bytes = try std.json.Stringify.valueAlloc(a, routines.command(definition), .{});
        defer a.free(definition_bytes);
        try metadata.applyStandaloneCommand(group, .{ .apply_system_catalog = definition_bytes });
        const sequences = @import("../../../system_catalog/sequence_catalog.zig");
        const counter: sequences.Mutation = .{ .admission = .{ .nonce = id(998), .head = try metadata.sqlSequenceAdmissionHead(group) }, .target = .{ .table = "counter" }, .namespace_id = 2, .incarnation = @splat(0x11), .operation = .{ .create = .{ .options = .{} } } };
        const counter_bytes = try std.json.Stringify.valueAlloc(a, sequences.command(counter), .{});
        defer a.free(counter_bytes);
        try metadata.applyStandaloneCommand(group, .{ .apply_system_catalog = counter_bytes });
        const counter_function: routines.Mutation = .{ .admission = .{ .nonce = id(997), .head = try metadata.sqlSequenceAdmissionHead(group) }, .target = .{ .table = "hidden_counter" }, .namespace_id = 2, .incarnation = @splat(0x11), .operation = .{ .publish = .{ .definition = .{ .arguments = &.{.{ .type = .{ .scalar = .text } }}, .result = .{ .scalar = .int64 }, .body = "SELECT nextval($1)", .owner = .auth_disabled } } } };
        const function_bytes = try std.json.Stringify.valueAlloc(a, routines.command(counter_function), .{});
        defer a.free(function_bytes);
        try metadata.applyStandaloneCommand(group, .{ .apply_system_catalog = function_bytes });
        var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
        defer runtime.deinit();
        var cancelled: std.atomic.Value(bool) = .init(false);
        var forward: Forward = .{ .native = &native, .store = &source, .cancel = &cancelled };
        var server = http.ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &source, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &forward, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog, .supports_sql_routines = true, .supports_sql_sequences = true } }, null, null);
        defer server.deinit();
        forward.io = server.embedding_provider_runtime.io;
        server.sql_connection_admission.instance = instance;
        var handler: @import("../../httpx_handler.zig").AntflyApiHandler = .{ .api_server = &server };
        var receiver_allocator_checks: usize = 0;
        for (cases, 0..) |case, ordinal| {
            cancelled.store(false, .release);
            forward.cancel_effect.store(case.cancel, .release);
            forward.fail_abort.store(case.fail_abort, .release);
            forward.mutex.lockUncancelable(forward.io);
            const effects_before = forward.effects;
            forward.mutex.unlock(forward.io);
            var before = try connections.load(&source, a, connection, "", 0, now_ms);
            defer before.deinit();
            var request = try httpx.Request.init(a, .POST, "http://127.0.0.1/db/v1/sql");
            defer request.deinit();
            const body = try std.json.Stringify.valueAlloc(a, .{ .statement = case.sql, .connection_id = &connection, .parameters = case.parameters }, .{});
            defer a.free(body);
            request.body = body;
            var context = httpx.Context.init(a, std.testing.io, &request);
            defer context.deinit();
            context.cancellation = &cancelled;
            var response = try handler.executeSQL(&context);
            defer response.deinit();
            if ((response.status.code == 200) != case.success) std.debug.print("implicit advisory {d}: {s}: {s}\n", .{ ordinal, case.sql, response.body orelse "" });
            try std.testing.expectEqual(case.success, response.status.code == 200);
            if (case.success) {
                var completion = try std.json.parseFromSlice(struct { transaction_id: ?[]const u8 = null }, a, response.body.?, .{ .ignore_unknown_fields = true });
                defer completion.deinit();
                if (completion.value.transaction_id) |encoded| {
                    const txn_id = try @import("../../distributed_txn.zig").parseTxnIdHex(encoded);
                    // Drain a real already acknowledged native decision with a
                    // receiving allocator distinct from the store's allocator.
                    // No fabricated preparation/ACK stands in for this cut.
                    var receiver = http.ApiHttpServer.init(std.heap.c_allocator, .{ .session_store = &source, .session_maintenance_local_only = true }, .{ .ptr = &forward, .vtable = &.{ .status = Forward.status } }, null, null);
                    defer receiver.deinit();
                    try @import("../session/prepared_coordinator.zig").drainSessionCompletion(&receiver, txn_id, .{});
                    receiver_allocator_checks += 1;
                }
            }
            if (case.first) |expected| {
                var output = try std.json.parseFromSlice(std.json.Value, a, response.body.?, .{});
                defer output.deinit();
                const value = output.value.object.get("rows").?.array.items[0].array.items[0];
                const actual = switch (value) {
                    .string => |text| try std.fmt.parseInt(i64, text, 10),
                    .integer => |integer| integer,
                    else => return error.TestExpectedInteger,
                };
                try std.testing.expectEqual(expected, actual);
            }
            var after = try connections.load(&source, a, connection, "", 0, now_ms);
            defer after.deinit();
            try std.testing.expectEqual(@import("../session/connection_record.zig").State.idle, after.value.state);
            try std.testing.expect(after.value.active_txn == null);
            // No SQL transaction is created for plain, untaken or STRICT-null
            // effects. Native command permits alone do not revise a connection.
            if (case.effects == 0) try std.testing.expectEqual(before.value.revision, after.value.revision);
            if (case.fail_abort) {
                var closing = (try producer.load(&source, a, connection)).?;
                defer closing.deinit();
                try std.testing.expect(closing.value.recovery);
                try std.testing.expect(!source.fail_command_recovery_once_for_test.load(.acquire));
                // Exercise the production source controller directly; this
                // requires no prepared-work scanner or original SQL replay.
                for (0..64) |_| {
                    if (try phase(&source) == .retired) break;
                    producer.advanceConnection(&server, a, connection, .none) catch |err| switch (err) {
                        error.SqlConnectionChanged, error.MetadataMutationOutcomeUnknown => {},
                        else => return err,
                    };
                }
                try std.testing.expectEqual(producer.Phase.retired, try phase(&source));
            }
            // Observe under the same forwarding mutex as independent upkeep.
            forward.mutex.lockUncancelable(forward.io);
            const bytes = metadata.sqlLockRead(a, group, .{ .incarnation = @splat(0x11), .standalone = true, .actor = actor, .database = 1, .backend = .{ .incarnation = @splat(0x11), .id = id(2), .fence = 1 } }, .{ .setting_admin = true }) catch |err| {
                forward.mutex.unlock(forward.io);
                return err;
            };
            const effects_count = forward.effects;
            forward.mutex.unlock(forward.io);
            defer a.free(bytes);
            var cut = try std.json.parseFromSlice(authority.Snapshot, a, bytes, .{});
            defer cut.deinit();
            if (cut.value.scope.?.transaction != null) std.debug.print("implicit advisory retained transaction at {d}: {s}\n", .{ ordinal, case.sql });
            try std.testing.expect(cut.value.scope.?.transaction == null);
            try std.testing.expectEqual(case.resources, cut.value.owner.?.resources);
            if (case.effects != effects_count - effects_before) std.debug.print("implicit advisory effect count at {d}: {s}\n", .{ ordinal, case.sql });
            try std.testing.expectEqual(case.effects, effects_count - effects_before);
        }
        try std.testing.expect(receiver_allocator_checks > 0);
    }
}

test "SQL command producer native sealed execution fences completion before the connection marker across restart" {
    const session_api = @import("../session/session.zig");
    const prepared = @import("../session/prepared_coordinator.zig");
    const Forward = struct {
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, _: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            return Native.call(raw, alloc, input);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/sealed-before-marker-{any}", .{ tmp.sub_path, replicated });
        defer a.free(path);
        var txn_id: [16]u8 = undefined;
        var ticket: producer.Ticket = undefined;
        var fence: authority.scopes.CommandFence = undefined;
        for (0..2) |pass| {
            var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
            defer metadata.deinit();
            var durable = transactions.DurableSessionStore.init(a, &metadata.store);
            var native: Native = .{ .metadata = &metadata, .standalone = true, .replicated = replicated, .index = 100 + pass * 1000, .serial = 10000 * (pass + 1), .expiry_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms + 60000, .database = "default", .block_cancel = true };
            var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
            defer runtime.deinit();
            var server = @import("../../http_server.zig").ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &durable, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &native, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
            defer server.deinit();
            if (pass == 0) {
                try setup(&metadata, &durable, true, &native);
                try native.until(&durable, .idle, 2);
                ticket = try begin(&native, &durable, 60);
                fence = try execute(&durable, ticket);
                var user: ?@import("../../http_server.zig").AuthenticatedIdentity = null;
                var coordinator: session_api.Coordinator = .{ .server = &server, .identity = &user, .context = .{ .sql_command_fence = &fence } };
                var adapter: session_api.Adapter = .{ .alloc = a, .registry = &server.txn_sessions, .node_id = 0, .commit_context = &coordinator, .commit_fn = session_api.Coordinator.commit, .rollback_fn = session_api.Coordinator.rollback, .connection_id = connection, .connection_revision = 1, .command_fence = &fence };
                const scope: local.sql_session.Scope = .{ .principal = "alice" };
                txn_id = (try adapter.owner().vtable.begin(&adapter, scope, .{ .isolation = .read_committed })).id;
                var source = (try producer.load(&durable, a, connection)).?;
                defer source.deinit();
                try native.submit(source.value, .{ .bind = .{ .command = ticket.command, .transaction = txn_id } });
                try native.submit(source.value, .{ .effect = .{ .command = ticket.command, .effect = .{ .backend = fence.backend, .sequence = 1, .nonce = id(71), .action = .{ .try_acquire = .{ .resource = @splat(7), .mode = .{ .advisory = .exclusive }, .scope = .session } } } } });
                native.failure = .admit;
                native.fail_before = true;
                // Stop after the durable seal and unknown native admission,
                // before Adapter.commit can write the logical uncertain marker.
                const outcome = try session_api.Coordinator.commit(&coordinator, scope, try fixtureMutation(&server.txn_sessions, txn_id));
                try std.testing.expectEqual(local.sql_session.CommitOutcome.unknown, outcome.outcome);
                try producer.finish(&durable, "alice", source.value, instance, ticket, try native.head(), native.nonce());
            }
            var connection_state = try connections.load(&durable, a, connection, "alice", 0, 2);
            defer connection_state.deinit();
            try std.testing.expectEqual(@import("../session/connection_record.zig").State.active, connection_state.value.state);
            try native.step(&durable, instance, 3);
            try std.testing.expectEqual(producer.Phase.finishing, try phase(&durable));
            var cut = try nativeCut(&native, fence.backend, null);
            defer cut.deinit();
            try std.testing.expectEqualDeep(@as(?authority.scopes.Command, ticket.command), cut.value.scope.?.command);
            if (pass == 0) continue;
            // Cold recovery cancels only the exact absent admission, proves
            // abort, releases its scope, and preserves the session grant.
            native.block_cancel = false;
            for (0..16) |_| {
                var state = (try durable.load(txn_id)).?;
                defer state.deinit(a);
                if (state.external_receipt_acknowledged) break;
                prepared.recoverSession(&server, txn_id, state.external_preparation.?, state.external_preparation_prepared, state.terminal_abort, state.terminal_commit != null) catch |err| switch (err) {
                    error.MetadataMutationOutcomeUnknown => {},
                    else => return err,
                };
            }
            var terminal = (try durable.load(txn_id)).?;
            defer terminal.deinit(a);
            try std.testing.expect(terminal.terminal_abort and terminal.external_receipt_acknowledged);
            var detached = try connections.loadReconciled(&durable, &server.txn_sessions, a, connection, "alice", 0, 3);
            detached.deinit();
            try native.until(&durable, .idle, 3);
            var final = try nativeCut(&native, fence.backend, null);
            defer final.deinit();
            try std.testing.expect(final.value.scope.?.transaction == null);
            try std.testing.expectEqual(@as(u32, 1), final.value.owner.?.resources);
            // A subsequent BEGIN interrupted before session publication has no
            // execution projection. Reconcile the beginning attachment rather
            // than treating its missing session as an uncertain admission.
            const next_ticket = try begin(&native, &durable, 71);
            const next_fence = try execute(&durable, next_ticket);
            var idle = try connections.load(&durable, a, connection, "alice", 0, 3);
            defer idle.deinit();
            _ = try connections.mutateWithCommand(&durable, .{ .begin = .{ .id = connection, .expected_revision = idle.value.revision, .txn_id = id(301) } }, "alice", 0, 3, &next_fence);
            var next_source = (try producer.load(&durable, a, connection)).?;
            defer next_source.deinit();
            try producer.finish(&durable, "alice", next_source.value, instance, next_ticket, try native.head(), native.nonce());
            for (0..8) |_| {
                if (try phase(&durable) == .idle) break;
                try producer.advanceConnection(&server, a, connection, .none);
            }
            try std.testing.expectEqual(producer.Phase.idle, try phase(&durable));
            var reusable = try connections.load(&durable, a, connection, "alice", 0, 3);
            defer reusable.deinit();
            try std.testing.expectEqual(@import("../session/connection_record.zig").State.idle, reusable.value.state);
            try std.testing.expect(reusable.value.active_txn == null);
        }
    }
}

test "SQL command producer native catalog preparation preserves remote fences and rejects changed local owners" {
    const Preparation = @import("../../../system_catalog/catalog_mutations.zig").Preparation;
    const Fence = @import("../../../system_catalog/command_fence.zig").Fence;
    const fence: Fence = .{ .group = 2188, .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 }, .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) }, .database = 1, .principal = @splat(5), .standalone = false };
    const request: Preparation = .{ .request = .{ .mutation = .{ .kind = .table, .action = .create, .name = "rows" } }, .nonce = @splat(6), .command_fence = fence };
    try request.requireCommandFence(null);
    try request.requireCommandFence(&fence);
    var changed = fence;
    changed.command.executor = @splat(7);
    try std.testing.expectError(error.InvalidCatalogMutation, request.requireCommandFence(&changed));
    changed = fence;
    changed.group += 1;
    try std.testing.expectError(error.InvalidCatalogMutation, request.requireCommandFence(&changed));
    var missing = request;
    missing.command_fence = null;
    try missing.requireCommandFence(null);
    try std.testing.expectError(error.InvalidCatalogMutation, missing.requireCommandFence(&fence));
    var malformed = request;
    malformed.command_fence.?.group = 0;
    try std.testing.expectError(error.InvalidLockScope, malformed.requireCommandFence(null));
}

test "SQL command producer native atomically publish failure rollback and resume cold lost replies" {
    const advisory = @import("../session/advisory_execution.zig");
    const Datum = local.sql_scalar.Datum;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }) |standalone| for ([_]bool{ false, true }) |replicated| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/failed-lock-control-{any}-{any}", .{ tmp.sub_path, standalone, replicated });
        defer a.free(path);
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var source = transactions.DurableSessionStore.init(a, &metadata.store);
        var registry = transactions.SessionRegistry.init(&source);
        defer registry.deinit(a);
        var native: Native = .{ .metadata = &metadata, .replicated = replicated, .expiry_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms + 60000 };
        try setup(&metadata, &source, standalone, &native);
        try native.until(&source, .idle, 2);
        const ticket = try begin(&native, &source, 20);
        const fence = try execute(&source, ticket);
        const txn = try attachedTransaction(&native, &source, &registry, fence);
        try stageSavepointRow(&registry, txn, "root");
        var root = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_xact_lock, &.{Datum.json(.{ .integer = 610 })}, .{ .id = txn, .subtransaction = 0 }, native.nonce());
        _ = try finishMachine(&native, &root);
        var session_lock = try advisory.Machine.init(advisoryFrame(&source, fence), .pg_advisory_lock, &.{Datum.json(.{ .integer = 611 })}, null, native.nonce());
        _ = try finishMachine(&native, &session_lock);
        const admitted = try fixtureMutation(&registry, txn);
        for ([_]@FieldType(transactions.DurableSessionStore, "fail_savepoint_publication_for_test"){ .session, .source }) |failure| {
            var plan = try savepointPlan(&native, &source, txn);
            defer plan.deinit();
            plan.value.failure = true;
            source.fail_savepoint_publication_for_test = failure;
            try std.testing.expectError(error.InjectedSessionStoreFailure, registry.failSqlWithControl(a, admitted, plan.value, .{}));
            source.fail_savepoint_publication_for_test = null;
            var persisted = (try source.loadInto(a, txn)).?;
            defer persisted.deinit(a);
            try std.testing.expect(!persisted.sql.?.failed);
            var unchanged = (try producer.load(&source, a, connection)).?;
            defer unchanged.deinit();
            try std.testing.expect(unchanged.value.pending == null and unchanged.value.control_effect == null);
            var cut = try nativeCut(&native, fence.backend, null);
            defer cut.deinit();
            try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.transaction_resources);
            try std.testing.expectEqual(@as(u32, 2), cut.value.owner.?.resources);
        }
        {
            var record = (try producer.load(&source, a, connection)).?;
            defer record.deinit();
            const before = native.lock_reads;
            const control = try producer.observeFailureControl(a, record.value, instance, txn, 2, native.nonce(), native.port());
            try std.testing.expectEqual(before + 1, native.lock_reads);
            try std.testing.expect(control == .plan and control.plan.failure);
            var stale = admitted;
            stale.tenure = 123;
            try std.testing.expectError(error.SessionLeaseLost, registry.failSqlWithControl(a, stale, control.plan, .{}));
            try registry.failSqlWithControl(a, admitted, control.plan, .{});
        }
        // An observation failure and a lost control reply leave the SQL
        // shell failed. Only its original executing ticket can rejoin.
        const calls = native.calls;
        var wrong = ticket;
        wrong.body[0] ^= 1;
        try std.testing.expectError(error.SqlConnectionBusy, producer.advancePublishedControl(&source, a, native.principal, connection, instance, wrong, native.nonce(), native.port()));
        native.scope_error_once = error.ReadUnavailable;
        try std.testing.expect(!try producer.advancePublishedControl(&source, a, native.principal, connection, instance, ticket, native.nonce(), native.port()));
        try std.testing.expect(native.scope_error_once == null);
        try std.testing.expectEqual(calls, native.calls);
        native.scope_error_once = error.Forbidden;
        try std.testing.expectError(error.Forbidden, producer.advancePublishedControl(&source, a, native.principal, connection, instance, ticket, native.nonce(), native.port()));
        native.after = true;
        try std.testing.expect(!try producer.advancePublishedControl(&source, a, native.principal, connection, instance, ticket, native.nonce(), native.port()));
        try std.testing.expect(!native.after);
        try std.testing.expectEqual(calls + 1, native.calls);
        // Reopen the outbox after losing the effect response and after
        // every step. Only the compare consuming the exact terminal receipt
        // can finish without an additional observation.
        for (0..128) |_| {
            registry.deinit(a);
            metadata.deinit();
            metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
            source = transactions.DurableSessionStore.init(a, &metadata.store);
            registry = transactions.SessionRegistry.init(&source);
            const acknowledged = try producer.advancePublishedControl(&source, a, native.principal, connection, instance, ticket, native.nonce(), native.port());
            var persisted = (try producer.load(&source, a, connection)).?;
            defer persisted.deinit();
            try std.testing.expect(persisted.value.phase == .executing);
            try std.testing.expectEqual(persisted.value.control_effect == null, acknowledged);
            if (acknowledged) break;
        } else return error.SavepointControlDidNotConverge;
        try std.testing.expect(try producer.advancePublishedControl(&source, a, native.principal, connection, instance, ticket, native.nonce(), native.port()));
        var state = (try registry.getSqlState(a, txn)).?;
        defer state.deinit(a);
        try std.testing.expect(state.metadata.failed);
        try std.testing.expectEqual(@as(usize, 1), try savepointRows(&registry, txn));
        var cut = try nativeCut(&native, fence.backend, null);
        defer cut.deinit();
        try std.testing.expectEqual(@as(u32, 0), cut.value.owner.?.transaction_resources);
        try std.testing.expectEqual(@as(u32, 1), cut.value.owner.?.resources);
        try std.testing.expect(cut.value.owner.?.job == null and cut.value.owner.?.waiting == null);
        try finishBody(&native, &source, ticket);
        try native.until(&source, .idle, 2);
    };
}

test "SQL relation lifetime source outbox owns TEMP through discard generation failure and retired cleanup" {
    const lifetimes = @import("../catalog/relation_lifetimes.zig");
    const Cleanup = struct {
        native: *Native,
        complete: bool = false,
        calls: usize = 0,
        fail: bool = false,
        unknown: bool = false,
        remaining: usize = 0,
        route_timeouts: usize = 0,
        scope_changed: bool = false,
        transition: ?anyerror = null,
        fn port(self: *@This()) producer.Port {
            return .{ .ptr = self, .call = call, .retire_temporary = retire };
        }
        fn call(raw: *anyopaque, alloc: A, input: Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return Native.call(self.native, alloc, input);
        }
        fn retire(raw: *anyopaque, _: A, value: producer.Record) !producer.TemporaryProgress {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.route_timeouts != 0) {
                self.route_timeouts -= 1;
                return error.CatalogRoutingSnapshotTimeout;
            }
            if (self.transition) |err| {
                self.transition = null;
                return err;
            }
            if (self.scope_changed) {
                self.scope_changed = false;
                return error.ScopeRetirementChanged;
            }
            if (self.fail) return error.CatalogPublicationProofPending;
            if (self.unknown) return error.MetadataMutationOutcomeUnknown;
            if (self.remaining != 0) {
                self.remaining -= 1;
                return .pending;
            }
            try std.testing.expect(value.temporary_retirement != null);
            return if (self.complete) .complete else .pending;
        }
        fn step(self: *@This(), source: *transactions.DurableSessionStore) !void {
            var value = (try producer.load(source, a, connection)).?;
            defer value.deinit();
            try producer.advance(source, a, "alice", value.value, instance, 2, self.native.nonce(), self.port());
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/temporary-source-owner", .{tmp.sub_path});
    defer a.free(path);
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var source = transactions.DurableSessionStore.init(a, &metadata.store);
    var native: Native = .{ .metadata = &metadata, .wire_epoch = instance };
    var cleanup: Cleanup = .{ .native = &native };
    try setup(&metadata, &source, false, &native);
    try native.until(&source, .idle, 2);
    const first = try begin(&native, &source, 400);
    const fence = try execute(&source, first);
    var logical = try connections.load(&source, a, connection, "alice", 9, 2);
    defer logical.deinit();
    const owner = try lifetimes.ownerFromConnection(logical.value, instance, 9);
    const previous_calls = native.calls;
    source.fail_writes_for_test = true;
    try std.testing.expectError(error.DeadlineExceeded, producer.markTemporaryOwner(&source, owner, fence, "main", 2, .{ .deadline_ns = 1 }));
    try std.testing.expectError(error.InjectedSessionStoreFailure, producer.markTemporaryOwner(&source, owner, fence, "main", 2, .{}));
    source.fail_writes_for_test = false;
    {
        var unchanged = (try producer.load(&source, a, connection)).?;
        defer unchanged.deinit();
        try std.testing.expect(unchanged.value.temporary_owner == null);
    }
    try producer.markTemporaryOwner(&source, owner, fence, "main", 2, .{});
    var revision: u64 = undefined;
    {
        var marked = (try producer.load(&source, a, connection)).?;
        defer marked.deinit();
        revision = marked.value.revision;
        try std.testing.expect(marked.value.temporary_owner.?.eql(owner));
        try producer.finish(&source, "alice", marked.value, instance, first, try native.head(), native.nonce());
    }
    try std.testing.expectEqual(previous_calls, native.calls);
    try native.until(&source, .idle, 2);
    const second = try begin(&native, &source, 500);
    const discard_fence = try execute(&source, second);
    {
        var current = (try producer.load(&source, a, connection)).?;
        defer current.deinit();
        try std.testing.expect(current.value.revision > revision);
        const plan = try producer.observeControlPlan(a, current.value, instance, null, 2, native.nonce(), cleanup.port());
        _ = try connections.mutateWithCommand(&source, .{ .discard_scoped = .{ .id = connection, .expected_revision = logical.value.revision, .plan = plan } }, "alice", 9, 2, &discard_fence);
    }
    {
        var current = (try producer.load(&source, a, connection)).?;
        defer current.deinit();
        try std.testing.expect(current.value.temporary_owner == null);
        try std.testing.expect(current.value.temporary_retirement.?.owner.eql(owner));
        try producer.finish(&source, "alice", current.value, instance, second, try native.head(), native.nonce());
    }
    for (0..16) |_| try cleanup.step(&source);
    try std.testing.expect(cleanup.calls > 0);
    {
        var waiting = (try producer.load(&source, a, connection)).?;
        defer waiting.deinit();
        try std.testing.expectEqual(producer.Phase.finishing, waiting.value.phase);
        try std.testing.expect(waiting.value.temporary_retirement.?.owner.eql(owner));
        try std.testing.expectError(error.SqlConnectionBusy, producer.begin(&source, "alice", waiting.value, instance, .{ .sequence = waiting.value.next_command, .nonce = id(600), .executor = id(601) }, @splat(8), try native.head(), native.nonce(), 2));
    }
    cleanup.complete = true;
    for (0..16) |_| try cleanup.step(&source);
    try std.testing.expectEqual(producer.Phase.idle, try phase(&source));
    var refreshed = try connections.load(&source, a, connection, "alice", 9, 2);
    defer refreshed.deinit();
    try std.testing.expectEqual(@as(u64, 2), refreshed.value.generation);
    const third = try begin(&native, &source, 700);
    const close_fence = try execute(&source, third);
    const successor = try lifetimes.ownerFromConnection(refreshed.value, instance, 9);
    try producer.markTemporaryOwner(&source, successor, close_fence, "main", 2, .{});
    {
        var current = (try producer.load(&source, a, connection)).?;
        defer current.deinit();
        try producer.requestRecovery(&source, "alice", current.value, .{});
    }
    cleanup.complete = false;
    try native.until(&source, .retired, 2);
    try std.testing.expectError(error.SqlConnectionBusy, connections.mutate(&source, .{ .close = connection }, "alice", 9, 2));
    const queued = try producer.scanWork(&source, a, null, 8);
    defer a.free(queued.ids);
    try std.testing.expectEqual(@as(usize, 1), queued.ids.len);
    var hooks: IngressRuntime = .{ .native = &native };
    const controller: @import("../session/command_execution.zig").Controller = .{
        .store = &source,
        .connection = connection,
        .principal = "alice",
        .actor = actor,
        .instance = instance,
        .node = 9,
        .standalone = false,
        .port = cleanup.port(),
        .runtime = hooks.runtime(),
    };
    const metadata_calls = native.calls;
    const pending_calls = cleanup.calls;
    // Logical retirement is not physical TEMP completion. The bounded public
    // close assists only the retained child, never the original SQL body.
    try std.testing.expectError(error.SqlConnectionBusy, controller.retireAndWait(a));
    try std.testing.expectEqual(pending_calls + 1, cleanup.calls);
    try std.testing.expectEqual(metadata_calls, native.calls);
    for ([_]anyerror{ error.TableTransitionActive, error.ConstraintActivationPending, error.ConstraintRetirementInProgress }) |busy| {
        cleanup.transition = busy;
        const before = cleanup.calls;
        try std.testing.expectEqual(producer.Phase.retired, try phase(&source));
        try std.testing.expectEqual(.pending, try controller.retireSlice(a));
        try std.testing.expectEqual(before + 1, cleanup.calls);
    }
    cleanup.transition = error.InvalidSqlTemporaryNamespace;
    try std.testing.expectError(error.InvalidSqlTemporaryNamespace, controller.awaitRetirement(a));
    hooks.cancelled = true;
    try std.testing.expectError(error.Canceled, controller.retireAndWait(a));
    hooks.cancelled = false;
    cleanup.fail = true;
    try std.testing.expectError(error.CatalogPublicationProofPending, controller.retireAndWait(a));
    cleanup.fail = false;
    cleanup.unknown = true;
    try std.testing.expectError(error.SqlConnectionBusy, controller.retireAndWait(a));
    hooks.pause_error = error.DeadlineExceeded;
    try std.testing.expectError(error.DeadlineExceeded, controller.awaitRetirement(a));
    hooks.pause_error = error.Canceled;
    try std.testing.expectError(error.Canceled, controller.awaitRetirement(a));
    hooks.pause_error = null;
    cleanup.unknown = false;
    cleanup.complete = true;
    source.fail_writes_for_test = true;
    // Physical completion with a lost local publication remains retryable.
    try std.testing.expectError(error.InjectedSessionStoreFailure, controller.retireAndWait(a));
    source.fail_writes_for_test = false;
    try std.testing.expectError(error.SqlConnectionBusy, connections.mutate(&source, .{ .close = connection }, "alice", 9, 2));
    cleanup.remaining = 33;
    cleanup.route_timeouts = 3;
    cleanup.scope_changed = true;
    cleanup.transition = error.TableTransitionActive;
    const pauses_before = hooks.pauses;
    try controller.awaitRetirement(a);
    try std.testing.expectEqual(@as(usize, 0), cleanup.remaining);
    try std.testing.expectEqual(@as(usize, 0), cleanup.route_timeouts);
    try std.testing.expect(!cleanup.scope_changed);
    try std.testing.expect(cleanup.transition == null);
    try std.testing.expect(hooks.pauses >= pauses_before + 33 + 3 + 2);
    const completed_calls = cleanup.calls;
    try controller.retireAndWait(a);
    try std.testing.expectEqual(completed_calls, cleanup.calls);
    try std.testing.expectEqual(metadata_calls, native.calls);
    _ = try connections.mutate(&source, .{ .close = connection }, "alice", 9, 2);
    try std.testing.expect(try producer.load(&source, a, connection) == null);
}

// The shutdown owner uses the same durable source planner as disconnect,
// rather than deleting local capsules or declaring empty physical hosts clean.
test "SQL command producer native shutdown drains only current issuer and retains unknown custody across cold reopen" {
    const Server = @import("../../http_server.zig").ApiHttpServer;
    const Deadline = @import("../../../common/runtime_lifecycle.zig").ShutdownDeadline;
    const Forward = struct {
        native: *Native,
        reject: bool = false,
        fn status(_: *anyopaque) anyerror!@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, context: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try context.ensureActive();
            if (self.reject) return error.MetadataMutationOutcomeUnknown;
            return Native.call(self.native, alloc, input);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/shutdown-sources", .{tmp.sub_path});
    defer a.free(path);
    {
        var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer metadata.deinit();
        var durable = transactions.DurableSessionStore.init(a, &metadata.store);
        var native: Native = .{ .metadata = &metadata, .standalone = true, .expiry_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms + 60000 };
        try setup(&metadata, &durable, true, &native);
        try native.until(&durable, .idle, 2);
        var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
        defer runtime.deinit();
        var forward: Forward = .{ .native = &native };
        var server = Server.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &durable, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &forward, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
        defer server.deinit();
        server.sql_connection_admission.instance = id(900);
        const calls = native.calls;
        try server.drainSqlConnections(Deadline.afterMilliseconds(1000));
        try std.testing.expectEqual(calls, native.calls);
        {
            var foreign = (try producer.load(&durable, a, connection)).?;
            defer foreign.deinit();
            try std.testing.expect(!foreign.value.recovery);
            try std.testing.expectEqual(producer.Phase.idle, foreign.value.phase);
        }
        server.sql_connection_admission.instance = instance;
        // A writer can hold the command journal between the local work
        // scan and the retirement compare. The shutdown budget must also
        // apply inside that wait. Always release the lock before joining a
        // broken implementation so a regression cannot hang the suite.
        {
            const Drain = struct {
                server: *Server,
                done: std.Io.Event = .unset,
                fn run(self: *@This()) !void {
                    defer self.done.set(std.testing.io);
                    try self.server.drainSqlConnections(Deadline.afterMilliseconds(30));
                }
            };
            var drain: Drain = .{ .server = &server };
            const lock = durable.mutationMutex();
            try std.testing.expect(lock.tryLock());
            var task = std.testing.io.concurrent(Drain.run, .{&drain}) catch |err| {
                lock.unlock();
                return err;
            };
            const completed = drain.done.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
            lock.unlock();
            const result = task.await(std.testing.io);
            try completed;
            try std.testing.expectError(error.SqlRelationRecoveryIncomplete, result);
            var blocked = (try producer.load(&durable, a, connection)).?;
            defer blocked.deinit();
            try std.testing.expect(!blocked.value.recovery);
            try std.testing.expectEqual(producer.Phase.idle, blocked.value.phase);
        }
        forward.reject = true;
        try std.testing.expectError(error.SqlRelationRecoveryIncomplete, server.drainSqlConnections(Deadline.afterMilliseconds(20)));
        {
            var unknown = (try producer.load(&durable, a, connection)).?;
            defer unknown.deinit();
            try std.testing.expect(unknown.value.recovery);
            try std.testing.expect(unknown.value.phase != .retired);
        }
        forward.reject = false;
        try server.drainSqlConnections(Deadline.afterMilliseconds(1000));
        var retired = (try producer.load(&durable, a, connection)).?;
        defer retired.deinit();
        try std.testing.expectEqual(producer.Phase.retired, retired.value.phase);
        try std.testing.expect(retired.value.temporaryRetirementComplete());
        try server.drainSqlConnections(Deadline.afterMilliseconds(1000));
    }
    var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
    defer metadata.deinit();
    var durable = transactions.DurableSessionStore.init(a, &metadata.store);
    var retained = (try producer.load(&durable, a, connection)).?;
    defer retained.deinit();
    try std.testing.expectEqual(producer.Phase.retired, retained.value.phase);
    try std.testing.expect(retained.value.recovery);
    try std.testing.expect(retained.value.temporaryRetirementComplete());
}

test "SQL command producer native population read cancellation retains the parent command through cold and lost replies" {
    const Coordinator = @import("../session/session.zig").Coordinator;
    const Adapter = @import("../session/session.zig").Adapter;
    const prepared = @import("../session/prepared_coordinator.zig");
    const Forward = struct {
        fn status(_: *anyopaque) !@import("../../../metadata/api.zig").MetadataStatus {
            return error.UnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, alloc: A, _: local.api_operation.RequestContext, input: Call) ![]u8 {
            return Native.call(raw, alloc, input);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for (0..3) |mode| {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/read-retirement-{d}", .{ tmp.sub_path, mode });
        defer a.free(path);
        var transaction_id: [16]u8 = undefined;
        var captured_fence: authority.scopes.CommandFence = undefined;
        {
            var metadata = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
            defer metadata.deinit();
            var durable = transactions.DurableSessionStore.init(a, &metadata.store);
            var native: Native = .{ .metadata = &metadata, .standalone = true, .expiry_ms = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms + 60000, .database = "default" };
            try setup(&metadata, &durable, true, &native);
            try native.until(&durable, .idle, 2);
            const ticket = try begin(&native, &durable, 60);
            captured_fence = try execute(&durable, ticket);
            const fence = captured_fence;
            var runtime = try local.storage_db_selected_root.db.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .io_threaded });
            defer runtime.deinit();
            var server = @import("../../http_server.zig").ApiHttpServer.init(a, .{ .backend_runtime = runtime.ptr(), .session_store = &durable, .session_maintenance_local_only = true, .deployment_mode = .standalone }, .{ .ptr = &native, .vtable = &.{ .status = Forward.status, .system_catalog = Forward.catalog } }, null, null);
            defer server.deinit();
            var user: ?@import("../../http_server.zig").AuthenticatedIdentity = null;
            var canceled = std.atomic.Value(bool).init(false);
            var coordinator: Coordinator = .{ .server = &server, .identity = &user, .context = .{ .sql_command_fence = &fence, .cancellation = local.api_operation.CancellationToken.fromAtomic(&canceled) } };
            var adapter: Adapter = .{ .alloc = a, .registry = &server.txn_sessions, .node_id = 0, .commit_context = &coordinator, .commit_fn = Coordinator.commit, .rollback_fn = Coordinator.rollback, .connection_id = connection, .connection_revision = 1, .command_fence = &fence };
            const scope: local.sql_session.Scope = .{ .principal = "alice", .database = "default", .namespace = "public" };
            transaction_id = (try adapter.owner().vtable.begin(&adapter, scope, .{ .isolation = .read_committed })).id;
            var source = (try producer.load(&durable, a, connection)).?;
            defer source.deinit();
            try native.submit(source.value, .{ .bind = .{ .command = ticket.command, .transaction = transaction_id } });
            // This metadata component owns an effect-free bound read purpose.
            // Physical ACCESS SHARE grants require the actual enrolled Data
            // owner; the native lifetime/process gates qualify their release.
            // Here cancellation must preserve the exact parent command fence,
            // without manufacturing a data grant or substituting advisory work.
            if (mode == 1) native.failure = .cancel;
            if (mode == 2) {
                native.block_cancel = true;
                native.cancel_on_block = &canceled;
            }
            const guard = try Adapter.admissionFor(adapter.owner(), transaction_id);
            if (mode == 0) {
                canceled.store(true, .release);
                try std.testing.expectError(error.Canceled, coordinator.acquireRollbackExecution(transaction_id));
                canceled.store(false, .release);
            }
            const lease = try coordinator.acquireRollbackExecution(transaction_id);
            defer lease.release();
            coordinator.borrowed_execution = &lease;
            defer coordinator.borrowed_execution = null;
            if (mode == 0) {
                var other = guard;
                other.id[0] ^= 1;
                try std.testing.expectError(error.InvalidSqlBackendResponse, prepared.retireReadLocks(&server, user, &lease, coordinator.context, other));
                try std.testing.expectError(error.InvalidSqlBackendResponse, coordinator.acquireRollbackExecution(transaction_id));
                // An earlier lease on the same node cannot seal a read release
                // or detach the live command, even for an empty data cohort.
                var stale = guard;
                stale.tenure = (guard.tenure orelse 0) +% 1;
                try std.testing.expectError(error.SessionLeaseLost, prepared.retireReadLocks(&server, user, &lease, coordinator.context, stale));
                var unchanged = (try durable.load(transaction_id)).?;
                defer unchanged.deinit(a);
                try std.testing.expect(unchanged.external_preparation == null and !unchanged.commit_execution_started and !unchanged.terminal_abort);
                try std.testing.expectEqual(@as(usize, 0), native.original_admissions);
            }
            const result = try prepared.retireReadLocks(&server, user, &lease, coordinator.context, guard);
            try std.testing.expectEqual(@as(usize, 0), native.original_admissions);
            if (mode == 2) {
                try std.testing.expectEqual(local.sql_session.CommitOutcome.unknown, result.outcome);
                var pending = (try durable.load(transaction_id)).?;
                defer pending.deinit(a);
                try std.testing.expect(pending.external_preparation != null and !pending.terminal_abort and !pending.external_receipt_acknowledged);
                var previous = (try producer.load(&durable, a, connection)).?;
                defer previous.deinit();
                var replacement = previous.value.registration;
                replacement.replaces = replacement.lease.backend;
                replacement.lease.backend.fence += 1;
                replacement.nonce = native.nonce();
                try std.testing.expectError(error.SqlConnectionAlreadyExists, producer.create(&durable, "alice", replacement, actor, id(992), try native.head(), native.nonce(), 2, previous.value.revision));
                var original = try native.port().snapshot(a, previous.value);
                defer original.deinit();
                try std.testing.expectEqual(transaction_id, original.value.scope.?.transaction.?.id);
                canceled.store(false, .release);
                native.block_cancel = false;
                native.cancel_on_block = null;
                for (0..32) |_| {
                    var state = (try durable.load(transaction_id)).?;
                    defer state.deinit(a);
                    if (state.terminal_abort and state.external_receipt_acknowledged) break;
                    prepared.recoverSession(&server, transaction_id, state.external_preparation.?, false, state.terminal_abort, false) catch |err| switch (err) {
                        error.MetadataMutationOutcomeUnknown => {},
                        else => return err,
                    };
                }
            } else try std.testing.expectEqual(local.sql_session.CommitOutcome.aborted, result.outcome);
            var terminal = (try durable.load(transaction_id)).?;
            defer terminal.deinit(a);
            try std.testing.expect(terminal.terminal_abort and terminal.external_receipt_acknowledged and terminal.external_decision == null);
            // The very read that establishes physical release also proves the
            // decision. A different purpose or unfinished release cannot use it.
            const Observation = @import("../../../sql/session_completion.zig").SealedObservation;
            const seal = terminal.external_preparation.?;
            try std.testing.expectEqualDeep(Observation{ .outcome = .aborted, .acknowledged = true }, Observation.fromSession(terminal, seal));
            try std.testing.expectEqualDeep(Observation{}, Observation.fromSession(terminal, "different-purpose"));
            var pending_release = terminal;
            pending_release.external_receipt_acknowledged = false;
            try std.testing.expectEqualDeep(Observation{ .outcome = .aborted }, Observation.fromSession(pending_release, seal));
            if (mode == 0) {
                const held = durable.mutationMutex();
                try std.testing.expect(held.tryLock());
                defer held.unlock();
                const edit: connections.Action = .{ .terminal = .{ .id = connection, .txn_id = transaction_id } };
                try std.testing.expectError(error.DeadlineExceeded, connections.mutateCommandControlled(&durable, edit, scope.principal, 0, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms, &fence, .{ .deadline_ns = 0 }));
            }
            // The sealed abort is already visible. Upkeep cannot take the
            // stripe, and detach must use the loan instead of reacquiring.
            try std.testing.expect(server.txn_sessions.tryAcquireCommitExecution(transaction_id) == null);
            try adapter.owner().vtable.rollback(&adapter, scope, transaction_id);
            try std.testing.expect(server.txn_sessions.tryAcquireCommitExecution(transaction_id) == null);
            var attached = try connections.load(&durable, a, connection, "alice", 0, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
            defer attached.deinit();
            try std.testing.expectEqual(.idle, attached.value.state);
            try std.testing.expect(attached.value.active_txn == null);
            var read = try metadata.store.beginReadTxn();
            defer read.abort();
            const ns: authority.scopes.ledger.Namespace = .{ .home = .metadata, .group = group, .incarnation = fence.backend.incarnation };
            const actual = (try authority.scopes.read(a, &read, ns, fence.backend)).?;
            try std.testing.expect(actual.transaction == null and actual.released_transaction != null and actual.released_transaction.?.decision == null);
            try std.testing.expectEqualDeep(fence.command, actual.command.?);
            try std.testing.expectEqual(fence.command.sequence, actual.next_command);
            var parent = (try producer.load(&durable, a, connection)).?;
            defer parent.deinit();
            try std.testing.expectEqual(.executing, parent.value.phase);
            try std.testing.expectEqualDeep(ticket, parent.value.ticket.?);
            try std.testing.expectEqual(@as(usize, 0), native.original_admissions);
        }
        // Cold custody retains the known read retirement AND still-live
        // parent command. Only its real owner may finish that command later.
        var reopened = try storage.RaftApplyStore.init(a, .{ .root_dir = path });
        defer reopened.deinit();
        var durable = transactions.DurableSessionStore.init(a, &reopened.store);
        var terminal = (try durable.load(transaction_id)).?;
        defer terminal.deinit(a);
        try std.testing.expect(terminal.terminal_abort and terminal.external_receipt_acknowledged and terminal.external_decision == null);
        var read = try reopened.store.beginReadTxn();
        defer read.abort();
        const ns: authority.scopes.ledger.Namespace = .{ .home = .metadata, .group = group, .incarnation = captured_fence.backend.incarnation };
        const actual = (try authority.scopes.read(a, &read, ns, captured_fence.backend)).?;
        try std.testing.expectEqualDeep(captured_fence.command, actual.command.?);
        try std.testing.expectEqual(captured_fence.command.sequence, actual.next_command);
        var parent = (try producer.load(&durable, a, connection)).?;
        defer parent.deinit();
        try std.testing.expectEqual(.executing, parent.value.phase);
    }
}
