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

//! Database mutation execution, shared by the table, multi-batch and
//! transaction APIs. Adapters supply authenticated inputs and a replication
//! port. A failed proposal is never an instruction to try a different write.
const std = @import("std");
const local = @import("antfly_local_sources");
const policy = local.storage_db_types.mutation_admission;
const http = @import("http_server.zig");
const txn = @import("distributed_txn.zig");
const coordinator = @import("sql/session/prepared_coordinator.zig");

pub const Mode = enum { transaction, multi_batch };

pub fn execute(
    server: *http.ApiHttpServer,
    a: std.mem.Allocator,
    user: ?http.AuthenticatedIdentity,
    context: local.api_operation.RequestContext,
    tables: []const txn.TableCommitRequest,
    sync: local.storage_db_types.SyncLevel,
    mode: Mode,
    writer: local.api_local_table_writes.TableWriteSource,
) !?txn.CommitOutcome {
    context.ensureActive() catch |err| return if (err == error.DeadlineExceeded) error.PreDecisionDeadlineExceeded else err;
    const key = context.batch_identity;
    if (key != null and (mode != .multi_batch or sync != .write or tables.len != 1))
        return error.IdentifiedBatchUnsupported;

    // HA can retain a durable decision when it cannot safely accept a new
    // write. This local-only operation can never create a graph reservation,
    // begin a transaction, or fall back to an unkeyed batch.
    if (key) |identity| if (identity.receipt_only) {
        if (identity.windowed_incarnation != null or server.cfg.deployment_mode != .standalone)
            return error.IdentifiedReceiptAbsent;
        if (server.source.vtable.system_catalog != null) {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const bindings = try @import("sql/triggers/raw.zig").resolvePhysicalBindings(server.source, arena.allocator(), context, &.{tables[0].table_name});
            if (bindings.storage_tables.len != 1) return error.InvalidSqlBackendResponse;
            const binding = bindings.storage_tables[0] orelse return error.TableNotFound;
            try binding.requireRequestAccess(context.native_service, context.sql_relation_owner);
            try context.ensureActive();
        }
        return try writer.commitIdentifiedBatch(a, tables, sync, context.deadlineCancellation(), identity);
    };

    // Windowed keys belong to an exact shard history. They cannot be
    // exchanged for a long-lived reservation in the transaction registry.
    const windowed = if (key) |id| id.windowed_incarnation != null else false;
    if (!windowed and tables.len != 0 and server.cfg.dag_preparation != null) {
        const catalog = server.catalogSource();
        const deadline = catalog.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        var budget = catalog.budget(deadline);
        budget.cancellation = context.cancellation;
        const graph = catalog.batchHasDag(a, tables, budget) catch |err|
            return txn.preDispatchRoutingError(err, .{});
        // Retired decisions remain authoritative after a graph is dropped
        // or a split moves the request out of its original shard. Do not
        // propose an ordinary mutation to discover historical coordination.
        if (!graph and key != null and server.cfg.deployment_mode != .standalone) {
            if (try coordinator.recoverIdentifiedMutation(server, a, user, context, tables, sync, key.?, .registry)) |outcome|
                return outcome;
        }
        if (policy.plan(.{ .graph = graph }) == .coordinate) {
            if (try coordinator.commitGraphMutation(server, writer, a, user, context, tables, sync)) |outcome|
                return outcome;
            // A change between selection and participant capture requires a
            // fresh cut. Never downgrade an already selected constraint.
            return error.GraphConstraintNotReady;
        }
    }
    return switch (mode) {
        .transaction => writer.commitTransactionWithContext(a, tables, sync, context),
        .multi_batch => blk: {
            if (key != null and !windowed) {
                const applied = writer.orderIdentified(a, tables, context, .rows) catch |err| switch (err) {
                    error.IntentConflict, error.VersionConflict => return .{ .conflict = local.api_local_table_writes.boundConflict(tables[0], err) },
                    else => return err,
                };
                if (applied) |result| switch (result.claim) {
                    .ordinary_applied => return .{ .committed = .{ .participant_count = 1 } },
                    // A reservation can outlive its constraint. Resolve only
                    // its original identity, never a new attempt at the rows.
                    .graph_reserved => return try coordinator.recoverIdentifiedMutation(server, a, user, context, tables, sync, key.?, .applied_reservation) orelse
                        error.CommitDecisionUnknown,
                };
            }
            break :blk writer.commitBatchWithContext(a, tables, sync, context);
        },
    };
}
