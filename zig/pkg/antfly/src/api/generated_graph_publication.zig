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

//! A generated DAG upload has its own source seal and standby journal.
//! Reconstruct only this producer's cohort, then drive the shared prepared
//! transaction protocol against the original manifest.

const std = @import("std");
const local = @import("antfly_local_sources");
const registry = @import("../system_catalog/prepared_transactions.zig");
const distributed = @import("distributed_txn.zig");
const http = @import("http_server.zig");
const coordinator = @import("sql/session/prepared_coordinator.zig");
const Registry = coordinator.Registry;
const ParticipantTransport = coordinator.ParticipantTransport;
const A = std.mem.Allocator;

pub fn driveGeneratedGraphPublication(server: *http.ApiHttpServer, input: @import("kernel_abi.zig").GeneratedDagPublicationInput) !bool {
    if (input.authorities) |authorities| {
        var cohort = try distributed.ExternalPreparation.initGenerated(input.allocator, input.table, input.source orelse return error.InvalidDagDomain, .{ .upload = input.upload, .source_binding_digest = input.source_binding_digest orelse return error.InvalidDagDomain }, input.standby_journal, authorities);
        defer cohort.deinit(input.allocator);
        try commitGeneratedGraphPublication(server, input.allocator, input.context, input.transaction, &cohort, input.source_seal);
        return true;
    }
    return resumeGeneratedGraphPublication(server, input);
}

fn resumeGeneratedGraphPublication(server: *http.ApiHttpServer, input: @import("kernel_abi.zig").GeneratedDagPublicationInput) !bool {
    const a = input.allocator;
    const standby_journal = input.standby_journal;
    const table = input.table;
    const transaction = input.transaction;
    var source: Registry = .{ .server = server, .context = input.context, .database_id = 1 };
    const authority = source.authority();
    const prior = (try authority.read(authority.ptr, a, transaction)) orelse return false;
    if (prior.identity.kind != .graph_commit or prior.journalsGeneratedDagUpload() != standby_journal)
        return error.ExternalTransactionDecisionChanged;
    var seal: ?local.storage_db_artifact_publication_transport.DagSeal = null;
    var owner: ?local.metadata_catalog_route_contract.CatalogRouteFence = null;
    var authorities: std.ArrayList(distributed.ExternalPreparation.GeneratedAuthority) = .empty;
    defer authorities.deinit(a);
    for (prior.participants) |participant| {
        if (!std.mem.eql(u8, participant.table_name, table)) return error.ExternalTransactionDecisionChanged;
        const dag = participant.dag orelse return error.ExternalTransactionDecisionChanged;
        if (dag.publication_upload) |held| {
            if (!std.meta.eql(held.upload, input.upload) or owner != null) return error.ExternalTransactionDecisionChanged;
            owner = participant.route;
            seal = held;
        }
        if (dag.votesAsAuthority()) try authorities.append(a, .{ .route = participant.route, .domains = dag.domains });
    }
    var cohort = try distributed.ExternalPreparation.initGenerated(a, table, owner orelse return error.ExternalTransactionDecisionChanged, seal orelse return error.ExternalTransactionDecisionChanged, standby_journal, authorities.items);
    defer cohort.deinit(a);
    try commitGeneratedGraphPublication(server, a, input.context, transaction, &cohort, input.source_seal);
    return true;
}

/// The internal producer submits only a catalog-routed cohort backed by a
/// staged upload. No artifact bytes enter the metadata decision log.
fn commitGeneratedGraphPublication(
    server: *http.ApiHttpServer,
    a: A,
    context: local.api_operation.RequestContext,
    transaction: [16]u8,
    cohort: *const distributed.ExternalPreparation,
    source_seal: distributed.GeneratedDagSourceSeal,
) !void {
    var source: Registry = .{ .server = server, .context = context, .database_id = 1 };
    var transport: ParticipantTransport = undefined;
    const normalized = try context.platformDeadline();
    try transport.init(server, normalized.deadline_ns);
    const worker = transport.worker();
    var authority = source.authority();
    authority.generated_source_seal = source_seal;
    const options: distributed.ExecuteOptions = .{ .fanout_io = server.sharedApiIo(), .external_deadline_ns = normalized.deadline_ns };
    const cut = try source.snapshot(a, .{ .operation = transaction });
    const now = @import("antfly_platform").time.realtimeNs();
    const incarnation = std.fmt.bytesToHex(cut.incarnation, .lower);
    const manifest_digest = try registry.manifestDigest(a, cohort.manifest, incarnation);
    const identity: registry.Identity = if (cut.records.len != 0) existing: {
        const installed = cut.records[0].identity;
        if (installed.kind != .graph_commit or !std.mem.eql(u8, &installed.manifest_digest, &manifest_digest))
            return error.ExternalTransactionDecisionChanged;
        break :existing installed;
    } else new: {
        if (cut.receipts.len != 0) return error.ExternalTransactionDecisionChanged;
        const plan = try std.json.Stringify.valueAlloc(a, manifest_digest, .{ .emit_strings_as_arrays = true });
        defer a.free(plan);
        break :new .{
            .kind = .graph_commit,
            .gid = "",
            .database_id = source.database_id,
            .principal = source.actor.principal(),
            .txn_id = transaction,
            .operation_id = transaction,
            .metadata_incarnation = incarnation,
            .begin_timestamp = now,
            .expires_at_unix_ns = now +| 5 * std.time.ns_per_min,
            .plan_digest = try registry.planDigest(plan),
            .manifest_digest = manifest_digest,
        };
    };
    source.stateless_admission = .{ .admission_head = cut.head, .admitted_at_ns = now, .standalone = cut.standalone, .identity = identity, .actor = source.actor, .participants = cohort.manifest };
    if (cut.records.len == 0 or cut.records[0].phase == .preparing) {
        _ = cohort.prepare(a, worker, authority, identity, options) catch |err| {
            if (err == error.GraphCycle or err == error.GraphConstraintRevisionChanged) {
                try rejectPreparation(a, authority, identity, err, now);
                const recovered = try distributed.recoverExternalTransaction(a, worker, authority, transaction, now, options);
                if (recovered.phase != .retired) return error.CommitPropagationIncomplete;
                // Recovery has installed the rejection at the source and retired
                // its staged bytes. The background delivery job is complete.
                if (recovered.decision) |decision| if (decision.graph_cycle) return;
            }
            return err;
        };
    }
    const record = try distributed.recoverExternalTransaction(a, worker, authority, transaction, now, options);
    if (record.phase != .retired) return error.CommitPropagationIncomplete;
    const decision = record.decision orelse return error.GraphConstraintNotReady;
    if (decision.graph_cycle) return;
    if (decision.status != .committed) return error.GraphConstraintNotReady;
}

/// A source vote can fail after another caller completed or replaced the
/// operation. Fence the CAS with the entire original owner and the observed
/// revision. Neither a reused operation ID nor a matching roster suffices.
fn rejectPreparation(a: A, authority: distributed.ExternalAuthority, identity: registry.Identity, cause: anyerror, now: u64) !void {
    const pending = (try authority.read(authority.ptr, a, identity.operation_id)) orelse return error.CommitDecisionUnknown;
    if (pending.phase != .preparing or pending.decision != null or
        !(identity.sameOwner(a, pending.identity) catch return error.CommitDecisionUnknown))
        return error.CommitDecisionUnknown;
    const version = try distributed.commitVersion(now);
    const abort: registry.Action = switch (cause) {
        error.GraphCycle => .{ .reject_graph_cycle = version },
        error.GraphConstraintRevisionChanged => .{ .abort = version },
        else => return cause,
    };
    _ = try authority.advance(authority.ptr, a, pending, abort);
}

test "mutation constraint plan forbids generated graph rejection after the original authority changed" {
    const Probe = struct {
        pending: registry.Record,
        action: ?registry.Action = null,

        fn read(raw: *anyopaque, _: A, id: [16]u8) anyerror!?registry.Record {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualDeep(self.pending.identity.operation_id, id);
            return self.pending;
        }
        fn advance(raw: *anyopaque, _: A, pending: registry.Record, action: registry.Action) anyerror!registry.Record {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(7, pending.revision);
            try std.testing.expect(self.action == null);
            self.action = action;
            return pending;
        }
    };
    const a = std.testing.allocator;
    const original: registry.Identity = .{
        .kind = .graph_commit,
        .gid = "",
        .database_id = 1,
        .principal = .bootstrap,
        .txn_id = @splat(4),
        .operation_id = @splat(4),
        .metadata_incarnation = @splat('a'),
        .begin_timestamp = 10,
        .expires_at_unix_ns = 100,
        .manifest_digest = @splat(7),
        .plan_digest = @splat(8),
    };
    var probe: Probe = .{ .pending = .{ .revision = 7, .identity = original, .participants = &.{} } };
    const authority: distributed.ExternalAuthority = .{
        .ptr = &probe,
        .read = Probe.read,
        .advance = Probe.advance,
        .admit = undefined,
        .next_version = undefined,
    };
    // Identical operation, manifest and version, different sealed plan.
    probe.pending.identity.plan_digest = @splat(9);
    try std.testing.expectError(error.CommitDecisionUnknown, rejectPreparation(a, authority, original, error.GraphCycle, 25));
    probe.pending.identity = original;
    probe.pending.phase = .prepared;
    try std.testing.expectError(error.CommitDecisionUnknown, rejectPreparation(a, authority, original, error.GraphConstraintRevisionChanged, 25));
    try std.testing.expect(probe.action == null);
    probe.pending.phase = .preparing;
    try rejectPreparation(a, authority, original, error.GraphCycle, 25);
    try std.testing.expectEqual(try distributed.commitVersion(25), probe.action.?.reject_graph_cycle);
    probe.action = null;
    try rejectPreparation(a, authority, original, error.GraphConstraintRevisionChanged, 25);
    try std.testing.expectEqual(try distributed.commitVersion(25), probe.action.?.abort);
}
