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
const frozen = local.storage_db_relational_frozen_contract;

const Progress = local.storage_db_restore_staging_contract.Progress;

pub fn paired(ns: local.storage_db_doc_identity.Namespace) !struct { live: Progress, historical: Progress } {
    const population = local.storage_db_relational_population_contract;
    const stage = local.storage_db_restore_staging_contract;
    var input: population.Binding = .{
        .transaction_rows = .{ .image = .frozen, .transaction = @splat(1), .generation_nonce = @splat(2), .source_rows = 0, .rows = 0, .content = population.contentStart() },
        .capture_id = @splat(3),
        .definition = @splat(4),
        .source_definition = @splat(4),
        .target_schema = @splat(5),
        .principal_instance = @splat(6),
        .catalog_revision = 1,
        .write_version = ns.table_id,
        .partition = ns.shard_id,
    };
    var scope: stage.Scope = .{
        .plan_id = @splat(7),
        .plan_digest = @splat(8),
        .source_artifact_digest = try input.digest(),
        .source_namespace = .{ .table_id = 0 },
        .target_namespace = ns,
        .target_schema_digest = input.target_schema,
        .population = input,
        .catalog_intent_digest = @splat(17),
    };
    const initial = try population.Cursor.init(input);
    const historical_cursor = try initial.seal(initial.completion());
    const historical: stage.Progress = .{
        .scope = scope,
        .phase = .validated,
        .source_generation_proofs_complete = true,
        .population = historical_cursor,
        .logical_digest = historical_cursor.chain,
        .artifacts_complete = true,
        .rows_complete = true,
    };
    const binding = try frozen.Binding.fromProgress(historical);
    input.transaction_rows.?.image = .current;
    scope.source_artifact_digest = try input.digest();
    scope.population = input;
    scope.frozen_base = binding;
    const live_initial = try population.Cursor.init(input);
    const live_cursor = try live_initial.seal(live_initial.completion());
    var live = historical;
    live.scope = scope;
    live.phase = .published;
    live.population = live_cursor;
    live.logical_digest = live_cursor.chain;

    return .{ .live = live, .historical = historical };
}

/// Build the historical image and return the paired current publication.
pub fn prepare(scratch: std.mem.Allocator, primary_path: []const u8, ns: local.storage_db_doc_identity.Namespace, opts: local.storage_db_mod.OpenOptions) !local.storage_db_restore_staging_contract.Progress {
    const DB = local.storage_db_mod.DB;
    const a = std.testing.allocator;
    const stage = local.storage_db_restore_staging_contract;
    const pair = try paired(ns);
    const historical = pair.historical;
    const binding = pair.live.scope.frozen_base.?;
    const archive_path = try frozen.importPathAlloc(scratch, primary_path, binding.scope);
    {
        var archive_options = opts;
        archive_options.primary_backend.lsm.directory_key = opts.frozen_directory_key;
        var archive = try DB.open(a, archive_path, archive_options);
        defer archive.close();
        try archive.core.store.put(stage.key, try historical.encode(scratch));
        try archive.core.store.put("snapshot-transfer-fixture", "historical");
        var flushed = try archive.pinTransferablePrimarySnapshot();
        flushed.primary.deinit();
        @import("antfly_local_sources").storage_db_range_state.freeRange(flushed.alloc, flushed.byte_range);
    }
    return pair.live;
}
