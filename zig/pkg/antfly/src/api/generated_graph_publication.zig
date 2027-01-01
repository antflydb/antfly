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
const http = @import("antfly_source_root").antfly_sources.http_server;
const coordinator = @import("sql/session/prepared_coordinator.zig");
const Registry = coordinator.Registry;
const ParticipantTransport = coordinator.ParticipantTransport;
const A = std.mem.Allocator;

const Input = @import("kernel_abi.zig").GeneratedDagPublicationInput;

pub fn driveGeneratedGraphPublication(server: *http.ApiHttpServer, input: Input) !bool {
    const a = input.allocator;
    var source: Registry = .{ .server = server, .context = input.context, .database_id = 1 };
    const cut = try source.snapshot(a, .{ .operation = input.transaction });
    // Reconstruct the roster and select its owner from one observation.
    // A resume with no job must never fall through to fresh admission.
    var cohort = if (input.authorities) |authorities|
        try distributed.ExternalPreparation.initGenerated(a, input.table, input.source orelse return error.InvalidDagDomain, .{ .upload = input.upload, .source_binding_digest = input.source_binding_digest orelse return error.InvalidDagDomain }, input.standby_journal, authorities)
    else if (cut.records.len == 1)
        try resumeCohort(input, cut.records[0])
    else
        return false;
    defer cohort.deinit(a);
    try commitGeneratedGraphPublication(&source, input, &cohort, cut);
    return true;
}

fn resumeCohort(input: Input, prior: registry.Record) !distributed.ExternalPreparation {
    const a = input.allocator;
    const standby_journal = input.standby_journal;
    const table = input.table;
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
    return distributed.ExternalPreparation.initGenerated(a, table, owner orelse return error.ExternalTransactionDecisionChanged, seal orelse return error.ExternalTransactionDecisionChanged, standby_journal, authorities.items);
}

/// The internal producer submits only a catalog-routed cohort backed by a
/// staged upload. No artifact bytes enter the metadata decision log.
fn commitGeneratedGraphPublication(source: *Registry, input: Input, cohort: *const distributed.ExternalPreparation, cut: registry.Snapshot) !void {
    const a = input.allocator;
    const transaction = input.transaction;
    var transport: ParticipantTransport = undefined;
    const normalized = try source.context.platformDeadline();
    try transport.init(source.server, normalized.deadline_ns);
    const worker = transport.worker();
    var authority = source.authority();
    authority.generated_source_seal = input.source_seal;
    const options: distributed.ExecuteOptions = .{ .fanout_io = source.server.sharedApiIo(), .external_deadline_ns = normalized.deadline_ns };
    const now = @import("antfly_platform").time.realtimeNs();
    const incarnation = std.fmt.bytesToHex(cut.incarnation, .lower);
    const manifest_digest = try registry.manifestDigest(a, cohort.manifest, incarnation);
    const identity: registry.Identity = if (cut.records.len != 0) existing: {
        const installed = cut.records[0].identity;
        if (installed.kind != .graph_commit or !std.mem.eql(u8, &installed.manifest_digest, &manifest_digest))
            return error.ExternalTransactionDecisionChanged;
        authority.admit = null;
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
    const owner = try identity.owner(a);
    if (cut.records.len == 0) {
        source.stateless_admission = .{ .admission_head = cut.head, .admitted_at_ns = now, .standalone = cut.standalone, .identity = identity, .actor = source.actor, .participants = cohort.manifest };
    }
    if (cut.records.len == 0 or cut.records[0].phase == .preparing) {
        _ = cohort.prepare(a, worker, authority, identity, options) catch |err| {
            if (err == error.GraphCycle or err == error.GraphConstraintRevisionChanged) {
                try rejectPreparation(a, authority, owner, err, now);
                const recovered = try distributed.recoverExternalTransaction(a, worker, authority, owner, now, options);
                if (recovered.phase != .retired) return error.CommitPropagationIncomplete;
                // Recovery has installed the rejection at the source and retired
                // its staged bytes. The background delivery job is complete.
                if (recovered.decision) |decision| if (decision.graph_cycle) return;
            }
            return err;
        };
    }
    const record = try distributed.recoverExternalTransaction(a, worker, authority, owner, now, options);
    if (record.phase != .retired) return error.CommitPropagationIncomplete;
    const decision = record.decision orelse return error.GraphConstraintNotReady;
    if (decision.graph_cycle) return;
    if (decision.status != .committed) return error.GraphConstraintNotReady;
}

/// A source vote can fail after another caller completed or replaced the
/// operation. Fence the CAS with the entire original owner and the observed
/// revision. Neither a reused operation ID nor a matching roster suffices.
fn rejectPreparation(a: A, authority: distributed.ExternalAuthority, owner: registry.Owner, cause: anyerror, now: u64) !void {
    const pending = (authority.readOwned(a, owner) catch |err| switch (err) {
        error.ExternalTransactionDecisionChanged => return error.CommitDecisionUnknown,
        else => return err,
    }) orelse return error.CommitDecisionUnknown;
    if (pending.phase != .preparing or pending.decision != null) return error.CommitDecisionUnknown;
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
        fn advance(raw: *anyopaque, alloc: A, pending: registry.Record, action: registry.Action) anyerror!registry.Record {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(7, pending.revision);
            try std.testing.expect(self.action == null);
            const result = try registry.advance(alloc, self.pending, pending.revision, try pending.identity.owner(alloc), action);
            self.action = action;
            return result;
        }
    };
    const a = std.testing.allocator;
    var namespace: [24]u8 = undefined;
    std.mem.writeInt(u64, namespace[0..8], 3, .big);
    std.mem.writeInt(u64, namespace[8..16], 7, .big);
    std.mem.writeInt(u64, namespace[16..24], 8, .big);
    const upload: local.storage_db_artifact_publication_transport.DagCustody = .{ .namespace = namespace, .digest = @splat(12), .root = @splat(13), .created_index = 7 };
    const parts = [_]registry.Participant{.{
        .table_name = "docs",
        .route = .{
            .metadata_group_id = 1,
            .metadata_incarnation = @splat('a'),
            .catalog_revision = 1,
            .table_id = 3,
            .topology_epoch = 1,
            .route = .{ .group_id = 7, .range_id = 8, .identity_namespace = .{ .table_id = 3, .shard_id = 7, .range_id = 8 } },
        },
        .dag = .{
            .role = .source_and_authority,
            .domains = &.{@splat(9)},
            .publication_upload = .{ .upload = upload, .source_binding_digest = @splat(14) },
        },
    }};
    const original: registry.Identity = .{
        .kind = .graph_commit,
        .gid = "",
        .database_id = 1,
        .principal = .bootstrap,
        .txn_id = upload.transactionId(),
        .operation_id = upload.transactionId(),
        .metadata_incarnation = @splat('a'),
        .begin_timestamp = 10,
        .expires_at_unix_ns = 100,
        .manifest_digest = try registry.manifestDigest(a, &parts, @splat('a')),
        .plan_digest = @splat(8),
    };
    const owner = try original.owner(a);
    var probe: Probe = .{ .pending = .{ .revision = 7, .identity = original, .participants = &parts } };
    const authority: distributed.ExternalAuthority = .{
        .ptr = &probe,
        .read = Probe.read,
        .advance = Probe.advance,
        .admit = null,
        .next_version = undefined,
    };
    // Identical operation, manifest and version, different sealed plan.
    probe.pending.identity.plan_digest = @splat(9);
    try std.testing.expectError(error.CommitDecisionUnknown, rejectPreparation(a, authority, owner, error.GraphCycle, 25));
    probe.pending.identity = original;
    const preparing = probe.pending;
    probe.pending.phase = .prepared;
    probe.pending.votes = probe.pending.mask();
    probe.pending.was_prepared = true;
    try std.testing.expectError(error.CommitDecisionUnknown, rejectPreparation(a, authority, owner, error.GraphConstraintRevisionChanged, 25));
    try std.testing.expect(probe.action == null);
    probe.pending = preparing;
    try rejectPreparation(a, authority, owner, error.GraphCycle, 25);
    try std.testing.expectEqual(try distributed.commitVersion(25), probe.action.?.reject_graph_cycle);
    probe.action = null;
    try rejectPreparation(a, authority, owner, error.GraphConstraintRevisionChanged, 25);
    try std.testing.expectEqual(try distributed.commitVersion(25), probe.action.?.abort);
}
