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

//! Plan one catalog repair against the projection selected by the caller.
//! All borrowed command bytes live in the caller's per-attempt arena.
//! Admission is responsible for checking the captured assignment and cut.
const std = @import("std");
const metadata_storage = @import("storage/mod.zig");
const reconciler = @import("reconciler.zig");
const manager = @import("table_manager.zig");

/// Plan a single durable resolver page. The caller must fence the proposal
/// against its authority and keep the arena alive through submission.
pub fn resolverNamespaceCommand(store: anytype, a: std.mem.Allocator, group: u64) !?metadata_storage.TransitionCommand {
    const table = (try store.pendingResolverNamespaceTable(a, group)) orelse {
        const id = (try store.pendingResolverNamespaceDrop(a, group)) orelse return null;
        const fence = try store.getTableTransitionFence(group, id);
        return .{ .remove_table = .{ .table_id = id, .expected_transition_generation = fence.generation } };
    };
    return .{ .compare_and_replace_table = .{ .expected = table, .replacement = table } };
}

/// Ordinary Raft reconciliation already processes document migrations.
/// Its native pass relies on an exact table comparison. A caller proving
/// an unchanged catalog prefix can also admit a retirement cleanup that
/// needs the complete placement and visibility cut.
pub const Scope = enum { native_compare, certified_prefix };

pub fn schemaMigrationCommand(
    arena: std.mem.Allocator,
    store: *metadata_storage.ApplyStore,
    group: u64,
    scope: Scope,
) !?metadata_storage.TransitionCommand {
    const tables = try store.listTables(arena, group);
    var readiness: ?reconciler.SchemaMigrationReadiness = null;
    defer if (readiness) |*index| index.deinit();
    for (tables) |table| {
        if (table.read_schema_json.len == 0) continue;
        if (table.sql_persistence != null) {
            if (!try store.nativeSchemaMigrationReady(group, table.table_id)) continue;
        } else {
            if (scope == .native_compare) continue;
            if (readiness == null) readiness = try reconciler.SchemaMigrationReadiness.init(arena, .{
                .ranges = try store.listRanges(arena, group),
                .placement_intents = try store.listPlacementIntents(arena, group),
                .schema_progresses = try store.listSchemaProgress(arena, group),
            }, tables);
            if (!readiness.?.ready(table.table_id)) continue;
        }
        if ((try store.getTableTransitionFence(group, table.table_id)).active()) continue;
        var final = try manager.cloneTable(arena, table);
        try @import("schema_migration_finalization.zig").apply(arena, &final);
        if (scope == .certified_prefix and table.relational_retirement_json.len != 0) {
            if (!try @import("relational_retirement.zig").permitsMigrationCleanup(arena, table, final)) continue;
            return .{ .upsert_table = final };
        }
        return .{ .compare_and_replace_table = .{ .expected = table, .replacement = final } };
    }
    return null;
}
