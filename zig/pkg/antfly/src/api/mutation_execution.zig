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
const http = @import("antfly_source_root").antfly_sources.http_server;
const txn = @import("distributed_txn.zig");
const constraints = @import("mutation_constraints.zig");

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
        try local.api_relational_integrity_commit.authorizePrimaryMutations(context, server.cfg.auth_enabled, tables);
        if (server.source.vtable.system_catalog != null) {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const bindings = try @import("sql/triggers/raw.zig").resolvePhysicalBindings(server.source, arena.allocator(), context, &.{tables[0].table_name});
            if (bindings.storage_tables.len != 1) return error.InvalidSqlBackendResponse;
            const binding = bindings.storage_tables[0] orelse return error.TableNotFound;
            try binding.requireRequestAccess(context.native_service, context.sql_relation_owner);
            try context.ensureActive();
        }
        return try (try writer.orderIdentified(a, tables, context, .rows)).rows();
    };

    // Windowed claims are valid only in their original log. Never promote
    // them to durable transaction identities.
    const windowed = if (key) |id| id.windowed_incarnation != null else false;
    if (!windowed and tables.len != 0) {
        var participants = try constraints.planMutation(server, a, context, tables);
        defer participants.deinit(a);
        if (participants.needsAuthority() or key != null)
            return constraints.commitPlannedMutation(server, writer, a, user, context, tables, sync, &participants);
    }
    return switch (mode) {
        .transaction => writer.commitTransactionWithContext(a, tables, sync, context),
        .multi_batch => writer.commitBatchWithContext(a, tables, sync, context),
    };
}
