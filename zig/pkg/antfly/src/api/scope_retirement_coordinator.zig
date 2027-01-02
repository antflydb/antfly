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

//! One ancestor quantum for coordinated scope retirement. Durable root and child identities own
//! every effect; discovery never recaptures a mutable database/schema name.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const scopes = @import("../metadata/retirement/scope/ledger.zig");
const wire = @import("../metadata/retirement/scope/wire.zig");
const roots = @import("../metadata/retirement/table/ledger.zig");
const locks = @import("../system_catalog/lock_authority.zig");
const Server = @import("antfly_source_root").antfly_sources.http_server.ApiHttpServer;
const Call = @import("../system_catalog/server_call.zig").Call;

pub fn step(server: *Server, after: u64, context: local.api_operation.RequestContext) !u64 {
    return stepInternal(server, after, context, null);
}

/// The TEMP close probe captures this exact work with the accepted owner
/// and reservation receipt. Background queue order does not affect close.
pub fn stepRetainedTemporary(server: *Server, work: scopes.Work, context: local.api_operation.RequestContext) !void {
    try work.head.validate();
    if (work.head.temporary_owner == null or !work.head.active()) return error.InvalidScopeRetirement;
    _ = try stepInternal(server, work.head.sequence - 1, context, work);
}

fn stepInternal(server: *Server, after: u64, context: local.api_operation.RequestContext, retained_work: ?scopes.Work) !u64 {
    const group = if (retained_work) |work| work.head.lookup.group else server.cfg.prepared_transaction_group_id;
    var bound = context;
    const standalone = server.cfg.deployment_mode == .standalone;
    const leads_metadata = if (server.cfg.prepared_transaction_leadership) |leadership|
        leadership.isLocalLeader(group) and (standalone or try leadership.bindMetadataWork(group, &bound))
    else
        standalone;
    const drive_child = if (retained_work) |work| work.head.progress.phase == .retiring_tables else false;
    if (!leads_metadata and !drive_child) return after;
    return stepWithCatalog(.{
        .alloc = server.alloc,
        .io = server.sharedApiIo(),
        .source = server,
        .call = callPublicCatalog,
        .group = group,
        .standalone = standalone,
    }, after, bound, leads_metadata, retained_work, .{ .ptr = server, .step = stepPublicChild });
}

fn callPublicCatalog(raw: *anyopaque, alloc: std.mem.Allocator, context: local.api_operation.RequestContext, call: Call) anyerror![]u8 {
    const server: *Server = @ptrCast(@alignCast(raw));
    return server.source.systemCatalog(alloc, context, call);
}

const PhysicalChild = struct {
    ptr: *anyopaque,
    step: *const fn (*anyopaque, std.mem.Allocator, scopes.Child, roots.Work, local.api_operation.RequestContext) anyerror!void,
};

fn stepPublicChild(raw: *anyopaque, alloc: std.mem.Allocator, child: scopes.Child, work: roots.Work, context: local.api_operation.RequestContext) anyerror!void {
    const server: *Server = @ptrCast(@alignCast(raw));
    return @import("table_retirement_coordinator.zig").stepObservedScopeChild(server, alloc, child, work, context);
}

pub const CatalogDriver = struct {
    alloc: std.mem.Allocator,
    io: ?std.Io,
    source: *anyopaque,
    call: *const fn (*anyopaque, std.mem.Allocator, local.api_operation.RequestContext, Call) anyerror![]u8,
    group: u64,
    standalone: bool = false,

    /// The replicated ledger compares the expected revision for every
    /// publication. Competing metadata voters can drive the same durable work.
    pub fn step(self: CatalogDriver, after: u64, context: local.api_operation.RequestContext) !u64 {
        return stepWithCatalog(self, after, context, true, null, null);
    }
};

fn stepWithCatalog(driver: CatalogDriver, after: u64, context: local.api_operation.RequestContext, leads_metadata: bool, retained_work: ?scopes.Work, physical: ?PhysicalChild) !u64 {
    var arena = std.heap.ArenaAllocator.init(driver.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const work = retained_work orelse ((try record_reader.parseFromSliceLeaky(?scopes.Work, a, try driver.call(driver.source, a, context, .{ .scope_retirement_work = after }), .{})) orelse return 0);
    const follow = try advance(driver, a, context, leads_metadata, work, if (retained_work != null) physical else null);
    if (follow) |next| {
        // Keep the original assignment and deadline. Bound the extra work to
        // one step so an active TEMP close cannot monopolize the catalog.
        try context.ensureActive();
        _ = try advance(driver, a, context, leads_metadata, next, null);
    }
    return work.head.sequence;
}

fn advance(driver: CatalogDriver, a: std.mem.Allocator, context: local.api_operation.RequestContext, leads_metadata: bool, work: scopes.Work, physical: ?PhysicalChild) !?scopes.Work {
    const head = work.head;
    try head.validate();
    if (head.lookup.group != driver.group) return error.InvalidScopeRetirement;
    var nonce: [16]u8 = undefined;
    const io = driver.io orelse return error.MissingBackendRuntimeIo;
    try io.randomSecure(&nonce);
    const operation: @FieldType(wire.Request, "operation") = switch (head.progress.phase) {
        .draining_connections => blk: {
            // Lost native images have no surviving physical owner from which
            // to solicit drainage ACKs. The metadata leader records one exact
            // closed-family loss checkpoint per quantum before normal scope
            // drainage; retries retain the immutable child identity.
            if (head.native_loss_requested) {
                const completed = if (head.native_losses) |losses| losses.count else 0;
                if (completed < head.lookup.reference.tables) break :blk .{ .source_lost = .{
                    .lookup = head.lookup,
                    .expected_revision = head.progress.revision,
                    .ordinal = completed,
                } };
            }
            if (head.force) {
                const actor: locks.prepared.Actor = .{ .session_user = .bootstrap, .credential = "" };
                const cut = try record_reader.parseFromSliceLeaky(locks.Snapshot, a, try driver.call(driver.source, a, context, .{ .sql_lock_read = .{
                    .incarnation = head.metadata_incarnation,
                    .standalone = driver.standalone,
                    .actor = actor,
                    .database = head.lookup.reference.database,
                    .database_work = .{ .after = work.source_after, .wrap = true },
                } }), .{});
                if (cut.scope) |source| {
                    // The common lock supervisor owns data/transaction ACK
                    // drainage. Re-fencing a dead owner neither speeds it up
                    // nor grants permission to terminate a privileged owner.
                    if (source.state != .active) return null;
                    const request: locks.Request = .{
                        .scope_retirement = .{ .root = head.lookup, .expected_after = work.source_after },
                        .admission = .{ .nonce = nonce, .head = cut.head },
                        .incarnation = cut.incarnation,
                        .standalone = cut.standalone,
                        .database = head.lookup.reference.database,
                        .actor = actor,
                        .backend = source.registration.lease.backend,
                        .operation = .{ .fence = .close },
                    };
                    const outcome = try record_reader.parseFromSliceLeaky(locks.outcomes.Outcome, a, try driver.call(driver.source, a, context, .{ .sql_lock_mutate = request }), .{});
                    _ = try outcome.result();
                    return null;
                }
            }
            break :blk .{ .drain = .{ .lookup = head.lookup, .expected_revision = head.progress.revision } };
        },
        .retiring_tables => blk: {
            const child = work.child orelse return error.InvalidScopeRetirement;
            try child.validate();
            if (!std.meta.eql(child.lookup, head.lookup) or child.ordinal != head.progress.completed_tables) return error.InvalidScopeRetirement;
            const lookup: roots.Lookup = .{ .group = child.lookup.group, .table = child.table, .id = child.id };
            const receipts = @import("../metadata/retirement/table/receipt.zig");
            const expected: receipts.Request = .{ .lookup = lookup, .effect = .{ .scope_admission = child } };
            const admitted = try record_reader.parseFromSliceLeaky(receipts.Observation, a, try driver.call(driver.source, a, context, .{ .table_retirement_receipt = expected }), .{});
            try admitted.requireFor(expected);
            if (!admitted.accepted) {
                if (!leads_metadata) return null;
                const command = try (roots.Command{ .scope_begin = child }).encodeAlloc(a);
                _ = try driver.call(driver.source, a, context, .{ .table_retirement_submit = command });
                return null;
            }
            // The receipt already contains the validated child head. Only a
            // physical driver executing a planned step needs the owner row.
            const captured = admitted.head orelse return error.InvalidScopeRetirement;
            try requireChild(head, child, captured);
            if (captured.phase != .physical_ready) {
                const owner = physical orelse return null;
                var current = roots.Work{ .head = captured, .owner = null };
                if (captured.phase == .retiring) {
                    const bytes = try driver.call(driver.source, a, context, .{ .table_retirement_owner_work = lookup });
                    current = try record_reader.parseFromSliceLeaky(roots.Work, a, bytes, .{});
                    try requireChild(head, child, current.head);
                    if (current.head.revision < captured.revision) return error.ScopeRetirementChanged;
                }
                try owner.step(owner.ptr, a, child, current, context);
                return null;
            }
            if (!leads_metadata) return null;
            break :blk .{ .child_ready = .{ .lookup = head.lookup, .expected_revision = head.progress.revision, .ordinal = child.ordinal } };
        },
        .publishing_catalog => .{ .publish = .{ .lookup = head.lookup, .expected_revision = head.progress.revision } },
        .published, .canceled => return null,
    };
    const response = try record_reader.parseFromSliceLeaky(wire.Observation, a, try driver.call(driver.source, a, context, .{ .scope_retirement_submit = .{ .admission = .{ .nonce = nonce, .head = 0 }, .operation = operation } }), .{});
    if (response.outcome) |outcome| if (outcome.result == .rejected) switch (outcome.result.rejected) {
        .ScopeRetirementChanged, .SqlDatabaseInUse, .CatalogGenerationChanged, .CatalogPublicationProofPending => {},
        else => return outcome.result.rejected.toError(),
    };
    // A foreground close waits for separate metadata and physical owners.
    // When the durable reply proves the exact next state, admit the first
    // child after drain or publish after the last ACK in this same pass.
    if (!leads_metadata or head.temporary_owner == null or (operation != .drain and operation != .child_ready)) return null;
    return temporarySuccessor(work, response, nonce);
}

fn requireChild(parent: scopes.Head, child: scopes.Child, current: roots.Head) !void {
    try current.validate();
    if (!std.meta.eql(current.scope.parent, @as(?scopes.Child, child)) or
        !std.mem.eql(u8, &current.incarnation, &std.fmt.bytesToHex(parent.metadata_incarnation, .lower))) return error.InvalidScopeRetirement;
}

fn temporarySuccessor(work: scopes.Work, response: wire.Observation, nonce: [16]u8) !?scopes.Work {
    const outcome = response.outcome orelse return null;
    if (outcome.result != .accepted) return null;
    if (!std.mem.eql(u8, &nonce, &outcome.query.nonce)) return error.InvalidScopeRetirement;
    try response.requireFor(outcome.query);
    var expected = work.head;
    const child = switch (expected.progress.phase) {
        .draining_connections => blk: {
            expected.progress = try expected.progress.drained();
            break :blk work.child;
        },
        .retiring_tables => blk: {
            const ordinal = (work.child orelse return error.InvalidScopeRetirement).ordinal;
            expected.progress = try expected.progress.tablePublished(ordinal);
            if (expected.progress.phase != .publishing_catalog) return null;
            break :blk null;
        },
        else => return null,
    };
    if (!std.meta.eql(expected, outcome.result.accepted)) return error.InvalidScopeRetirement;
    if (!std.meta.eql(expected, response.current orelse return error.InvalidScopeRetirement)) return null;
    return .{ .head = expected, .child = child };
}

test "SQL relation lifetime standalone cleanup keeps metadata leadership and exact retained TEMP ancestor authority" {
    const a = std.testing.allocator;
    const reference: @import("antfly_local_sources").system_catalog_domain.scope_retirement.Reference = .{ .id = @splat(1), .digest = @splat(2), .database = 1, .root = 2, .kind = .namespace, .tables = 0, .resources = 0 };
    const head: scopes.Head = .{
        .lookup = .{ .group = 2188, .reference = reference },
        .metadata_incarnation = @splat(3),
        .creator = .bootstrap,
        .target_digest = @splat(4),
        .temporary_owner = .{ .connection_id = @splat(5), .wire_epoch = @splat(6), .execution_instance = @splat(7), .connection_generation = 1, .principal_digest = @splat(8) },
        .sequence = 1,
        .progress = .{ .reference = reference },
    };
    try head.validate();
    var drained = head;
    drained.progress = try head.progress.drained();
    const nonce = @as([16]u8, @splat(9));
    var response: wire.Observation = .{
        .current = drained,
        .outcome = .{ .query = .{ .lookup = head.lookup, .nonce = nonce, .digest = @splat(10) }, .result = .{ .accepted = drained } },
    };
    const pending: scopes.Work = .{ .head = head, .child = null };
    const successor = (try temporarySuccessor(pending, response, nonce)).?;
    try std.testing.expectEqual(.publishing_catalog, successor.head.progress.phase);
    try std.testing.expectError(error.InvalidScopeRetirement, temporarySuccessor(pending, response, @splat(11)));
    var replaced = pending;
    replaced.head.metadata_incarnation = @splat(12);
    try std.testing.expectError(error.InvalidScopeRetirement, temporarySuccessor(replaced, response, nonce));
    response.current.?.progress = try drained.progress.published(7, 6);
    try std.testing.expect(try temporarySuccessor(pending, response, nonce) == null);
    var parent = head;
    parent.lookup.reference.tables = 1;
    parent.lookup.reference.resources = 1;
    parent.progress.reference = parent.lookup.reference;
    const child: scopes.Child = .{
        .lookup = parent.lookup,
        .ordinal = 0,
        .table = 43,
        .id = try parent.lookup.reference.childId(43),
        .definition = @splat(13),
        .ranges = @splat(14),
    };
    try child.validate();
    var ready = parent;
    ready.progress = try parent.progress.drained();
    response.current = ready;
    response.outcome.?.query.lookup = parent.lookup;
    response.outcome.?.result = .{ .accepted = ready };
    const admission = (try temporarySuccessor(.{ .head = parent, .child = child }, response, nonce)).?;
    try std.testing.expectEqualDeep(child, admission.child.?);
    const ReceiptProbe = struct {
        captured: roots.Head,
        reads: usize = 0,
        fn call(raw: *anyopaque, alloc: std.mem.Allocator, _: local.api_operation.RequestContext, input: Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (input != .table_retirement_receipt) return error.TestUnexpectedRetirementEffect;
            self.reads += 1;
            return std.json.Stringify.valueAlloc(alloc, @import("../metadata/retirement/table/receipt.zig").Observation{
                .request = input.table_retirement_receipt,
                .accepted = true,
                .head = self.captured,
            }, .{});
        }
    };
    var probe: ReceiptProbe = .{ .captured = .{
        .lookup = .{ .group = child.lookup.group, .table = child.table, .id = child.id },
        .incarnation = std.fmt.bytesToHex(parent.metadata_incarnation, .lower),
        .effects = .{ .digest = @splat(6), .root_table = child.table, .survivors = 0, .counters = 0, .views = 0 },
        .scope = .{ .database = 1, .namespace = 2, .creator = .bootstrap, .parent = child },
        .participant_count = 1,
        .range_count = 1,
        .participants_digest = @splat(7),
    } };
    const driver: CatalogDriver = .{ .source = &probe, .call = ReceiptProbe.call, .alloc = a, .io = std.testing.io, .group = child.lookup.group };
    _ = try stepWithCatalog(driver, 0, .{}, true, admission, null);
    try std.testing.expectEqual(1, probe.reads);
    probe.captured.incarnation = @splat('a');
    try std.testing.expectError(error.InvalidScopeRetirement, stepWithCatalog(driver, 0, .{}, true, admission, null));
    ready.progress = try ready.progress.tablePublished(0);
    response.current = ready;
    response.outcome.?.result = .{ .accepted = ready };
    const publication = (try temporarySuccessor(admission, response, nonce)).?;
    try std.testing.expect(publication.child == null);
    try std.testing.expectEqual(.publishing_catalog, publication.head.progress.phase);
    const Spy = struct {
        calls: usize = 0,
        generation: u64 = 0,
        fn leader(_: *anyopaque, group: u64) bool {
            return group == 2188;
        }
        fn capture(raw: *anyopaque, group: u64, _: local.api_operation.RequestContext) !local.api_operation.GroupWorkToken {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .group = group, .node = 1, .generation = self.generation, .incarnation = @splat(3), .engine = .raft };
        }
        fn status(_: *anyopaque) anyerror!@import("../metadata/api.zig").MetadataStatus {
            return error.TestUnexpectedStatusRead;
        }
        fn catalog(raw: *anyopaque, _: std.mem.Allocator, request: local.api_operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.generation != 0) {
                const token = request.metadata_work orelse return error.MissingMetadataWork;
                try std.testing.expectEqual(self.generation, token.generation);
                try std.testing.expectEqual(2188, token.group);
            } else try std.testing.expect(request.metadata_work == null);
            if (call != .scope_retirement_submit) return error.TestUnexpectedRetirementEffect;
            try std.testing.expectEqual(@as(u64, 2188), call.scope_retirement_submit.operation.drain.lookup.group);
            return error.TestCapturedRetirementEffect;
        }
        fn notLeader(_: *anyopaque, group: u64) bool {
            std.debug.assert(group == 2188);
            return false;
        }
    };
    var spy: Spy = .{};
    var server = Server.init(a, .{ .deployment_mode = .distributed, .prepared_transaction_group_id = 777, .imported_runtime_io = .{ .api = std.testing.io } }, .{ .ptr = &spy, .vtable = &.{ .status = Spy.status, .system_catalog = Spy.catalog } }, null, null);
    defer server.deinit();
    const context: local.api_operation.RequestContext = .{ .setting_admin = true, .schema_validation_authority = true, .fk_generation_publication_authority = true };
    const exact: scopes.Work = .{ .head = head, .child = null };
    try stepRetainedTemporary(&server, exact, context);
    try std.testing.expectEqual(@as(usize, 0), spy.calls);
    server.cfg.deployment_mode = .standalone;
    server.cfg.prepared_transaction_leadership = .{ .ptr = &spy, .vtable = &.{ .is_local_leader = Spy.notLeader } };
    try stepRetainedTemporary(&server, exact, context);
    try std.testing.expectEqual(@as(usize, 0), spy.calls);
    server.cfg.prepared_transaction_leadership = null;
    try std.testing.expectError(error.TestCapturedRetirementEffect, stepRetainedTemporary(&server, exact, context));
    try std.testing.expectEqual(@as(usize, 1), spy.calls);
    // A worker returning to the same node in another term cannot resume
    // the old pass. A new pass carries the current term to the proposal.
    server.cfg.deployment_mode = .distributed;
    server.cfg.prepared_transaction_leadership = .{ .ptr = &spy, .vtable = &.{ .is_local_leader = Spy.leader } };
    try stepRetainedTemporary(&server, exact, context);
    spy.generation = 7;
    var stale = context;
    stale.metadata_work = try Spy.capture(&spy, 2188, context);
    spy.generation += 1;
    server.cfg.prepared_transaction_leadership = .{ .ptr = &spy, .vtable = &.{ .is_local_leader = Spy.leader, .capture_metadata = Spy.capture } };
    try stepRetainedTemporary(&server, exact, stale);
    try std.testing.expectEqual(1, spy.calls);
    try std.testing.expectError(error.TestCapturedRetirementEffect, stepRetainedTemporary(&server, exact, context));
    try std.testing.expectEqual(2, spy.calls);
    var ordinary = head;
    ordinary.temporary_owner = null;
    try ordinary.validate();
    const calls = spy.calls;
    try std.testing.expectError(error.InvalidScopeRetirement, stepRetainedTemporary(&server, .{ .head = ordinary, .child = null }, context));
    try std.testing.expectEqual(calls, spy.calls);
}
