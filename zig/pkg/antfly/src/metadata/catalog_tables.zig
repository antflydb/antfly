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

//! Table changes enter through the same callbacks on the public API and
//! the internal catalog listener. Local callers can drive a projection
//! round after commit. Remote callers observe the stamp at their gateway.
//! Both paths keep validation, retries and the receipt in one session.
const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const backups_api = @import("../api/backups.zig");
const table_mutations = @import("table_definition_mutations.zig");
const table_topology_mutations = @import("table_topology_mutations.zig");
const metadata_table_manager = @import("table_manager.zig");
const tables_api = @import("../api/tables.zig");
const metadata_api = @import("api.zig");
const convergence = @import("catalog_convergence.zig");

pub const Projection = enum { assist, deferred };

pub fn Callbacks(comptime Session: type, comptime projection: Projection) type {
    const Call = @import("catalog_session.zig").PublicCall(Session);
    return struct {
        fn afterCommit(svc: *Session, name: []const u8) void {
            if (projection == .assist) convergence.afterCommit(svc, name);
        }

        pub fn createWithReceipt(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, spec: tables_api.CreateTableRequest) !?@import("topology_protocol.zig").CreateReceipt {
            return createWithContext(ptr, a, .{}, table, spec);
        }

        pub fn create(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, spec: tables_api.CreateTableRequest) !void {
            _ = try createWithContext(ptr, a, .{}, table, spec);
        }

        pub fn createWithContext(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8, spec: tables_api.CreateTableRequest) !?@import("topology_protocol.zig").CreateReceipt {
            return try Call.invoke(ptr, request, table_topology_mutations.createWithReceipt, .{ a, request, table, spec });
        }

        pub fn replace(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
            if (comptime @hasDecl(Session, "replaceTableDefinitionStamped")) {
                _ = try replaceStamped(ptr, expected, replacement);
                return;
            }
            return Call.invoke(ptr, .{}, replaceUnstamped, .{ expected, replacement });
        }

        // The released embedded interface can submit without a receipt.
        fn replaceUnstamped(svc: *Session, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
            const progress = try table_mutations.validateReplacement(svc, expected, replacement);
            try svc.replaceTableDefinition(expected, replacement);
            if (!progress) afterCommit(svc, "replace_table_definition");
        }

        fn replaceReturningStamp(svc: *Session, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !metadata_api.CatalogMutationStamp {
            const progress = try table_mutations.validateReplacement(svc, expected, replacement);
            const stamp = try svc.replaceTableDefinitionStamped(expected, replacement);
            if (!progress) afterCommit(svc, "replace_table_definition");
            return stamp;
        }

        pub fn replaceReceipt(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !?metadata_api.CatalogMutationStamp {
            return try replaceStamped(ptr, expected, replacement);
        }

        pub fn replaceStamped(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !metadata_api.CatalogMutationStamp {
            return replaceWithContext(ptr, .{}, expected, replacement);
        }

        pub fn replaceWithContext(ptr: *anyopaque, request: operation.RequestContext, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !metadata_api.CatalogMutationStamp {
            // Every attempt uses the original expected table generation.
            return Call.invoke(ptr, request, replaceReturningStamp, .{ expected, replacement });
        }

        pub fn drop(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8) !void {
            return dropWithContext(ptr, a, .{}, table);
        }

        pub fn dropWithContext(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8) !void {
            var result = try dropExact(ptr, a, request, .{ .name = table });
            result.deinit(a);
        }

        pub fn dropExact(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, target: @import("topology_protocol.zig").DropTarget) !table_topology_mutations.DropResult {
            return Call.invoke(ptr, request, table_topology_mutations.drop, .{ a, request, target });
        }

        pub fn dropTableExact(ptr: *anyopaque, a: std.mem.Allocator, target: @import("topology_protocol.zig").DropTarget) !table_topology_mutations.DropResult {
            return dropExact(ptr, a, .{}, target);
        }

        pub fn updateSchema(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, body: []const u8) !void {
            _ = try updateSchemaVersioned(ptr, a, table, body);
        }

        pub fn updateSchemaVersioned(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, body: []const u8) !u32 {
            return updateSchemaVersionedExpected(ptr, a, table, body, null);
        }

        pub fn updateSchemaVersionedExpected(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, body: []const u8, expected: ?u32) !u32 {
            var result = try schema(ptr, a, table, .replace, body, expected);
            defer result.deinit(a);
            return result.version;
        }

        pub fn schema(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, mode: tables_api.SchemaMutationMode, body: []const u8, expected: ?u32) !tables_api.SchemaMutationResult {
            return schemaWithContext(ptr, a, .{}, table, mode, body, expected);
        }

        pub fn schemaWithContext(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8, mode: tables_api.SchemaMutationMode, body: []const u8, expected: ?u32) !tables_api.SchemaMutationResult {
            // Schema mutation retains the original table ID while
            // refreshing its compare-and-swap. Do not restart it here.
            try request.ensureActive();
            var call = Call.init(ptr, request);
            const svc = call.servicePtr();
            const result = try table_mutations.mutateSchema(svc, a, table, mode, body, expected);
            afterCommit(svc, "mutate_schema");
            return result;
        }

        pub fn createIndex(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8, definition: []const u8) !void {
            return Call.invoke(ptr, .{}, addIndex, .{ a, table, name, definition });
        }

        pub fn dropIndex(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8) !void {
            _ = try dropIndexStamped(ptr, a, table, name);
        }

        pub fn dropIndexStamped(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8) !metadata_api.CatalogMutationStamp {
            return Call.invoke(ptr, .{}, removeIndex, .{ a, table, name });
        }

        pub fn dropIndexReceipt(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8) !?metadata_api.CatalogMutationStamp {
            return try dropIndexStamped(ptr, a, table, name);
        }

        fn addIndex(svc: *Session, a: std.mem.Allocator, table: []const u8, name: []const u8, definition: []const u8) !void {
            try table_mutations.createIndex(svc, a, table, name, definition);
            afterCommit(svc, "create_index");
        }

        fn removeIndex(svc: *Session, a: std.mem.Allocator, table: []const u8, name: []const u8) !metadata_api.CatalogMutationStamp {
            const stamp = try table_mutations.dropIndexStamped(svc, a, table, name);
            afterCommit(svc, "drop_index");
            return stamp;
        }

        pub fn indexWithContext(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8, name: []const u8, definition: ?[]const u8) !?metadata_api.CatalogMutationStamp {
            if (definition) |json| {
                try Call.invoke(ptr, request, addIndex, .{ a, table, name, json });
                return null;
            }
            return try Call.invoke(ptr, request, removeIndex, .{ a, table, name });
        }

        fn enrichment(svc: *Session, a: std.mem.Allocator, table: []const u8, name: []const u8, body: ?[]const u8) !void {
            try table_mutations.mutateArtifactEnrichment(svc, a, table, name, body);
            afterCommit(svc, if (body == null) "delete_artifact_enrichment" else "put_artifact_enrichment");
        }

        pub fn putEnrichment(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8, body: []const u8) !void {
            return Call.invoke(ptr, .{}, enrichment, .{ a, table, name, @as(?[]const u8, body) });
        }

        pub fn deleteEnrichment(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8) !void {
            return Call.invoke(ptr, .{}, enrichment, .{ a, table, name, @as(?[]const u8, null) });
        }

        pub fn restoreTable(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            table_name: []const u8,
            location_uri: []const u8,
            connection: []const u8,
            artifact_backup_id: []const u8,
            manifest: *const backups_api.TableBackupManifest,
        ) !void {
            return @This().restoreTableWithContext(ptr, alloc, .{}, table_name, location_uri, connection, artifact_backup_id, manifest);
        }

        pub fn restoreTableWithContext(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            request: operation.RequestContext,
            table_name: []const u8,
            location_uri: []const u8,
            connection: []const u8,
            artifact_backup_id: []const u8,
            manifest: *const backups_api.TableBackupManifest,
        ) !void {
            // Native topology probes and apply waits compare platform time.
            // Use one cutoff for the session, its attempts and the handler.
            const native = try request.platformDeadline();
            return Call.invoke(ptr, native, persistRestore, .{ alloc, native, table_name, location_uri, connection, artifact_backup_id, manifest });
        }

        fn persistRestore(svc: *Session, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8, location: []const u8, connection: []const u8, id: []const u8, manifest: *const backups_api.TableBackupManifest) !void {
            try table_mutations.persistRestoreTableIntent(svc, a, request, table, location, connection, id, manifest);
            afterCommit(svc, "restore_table");
        }
    };
}

test "catalog table callbacks keep one schema retry budget and the original identity" {
    const Fixture = struct {
        table: metadata_table_manager.TableRecord = .{
            .table_id = 42,
            .name = "docs",
            .placement_role = "data",
            .schema_json = "{\"type\":\"object\",\"properties\":{\"body\":{\"type\":\"string\"}}}",
            .indexes_json = "{}",
        },
        opens: usize = 0,
        reads: usize = 0,
        submissions: usize = 0,
        rounds: usize = 0,
        replace_after: ?usize = null,
        failure: ?anyerror = null,

        const Parent = @This();
        pub const Session = struct {
            owner: *Parent,

            pub fn openPublicSession(ptr: *anyopaque, _: operation.RequestContext) @This() {
                const fixture: *Parent = @ptrCast(@alignCast(ptr));
                fixture.opens += 1;
                return .{ .owner = fixture };
            }

            // A generic retrier would reopen validation against a namesake.
            pub fn executePublicRequest(_: *@This(), _: operation.RequestContext, comptime _: anytype, _: anytype) !tables_api.SchemaMutationResult {
                return error.UnexpectedOuterRetry;
            }

            pub fn adminSnapshot(self: *@This()) !metadata_api.AdminSnapshot {
                const f = self.owner;
                if (f.replace_after == f.reads) f.table.table_id += 1;
                f.reads += 1;
                return .{
                    .status = .{ .metadata_group_id = 1, .metrics = .{} },
                    .tables = @as([*]metadata_table_manager.TableRecord, @ptrCast(&f.table))[0..1],
                    .ranges = &.{},
                    .stores = &.{},
                    .placement_intents = &.{},
                    .split_transitions = &.{},
                    .merge_transitions = &.{},
                };
            }

            pub fn freeAdminSnapshot(_: *@This(), _: *metadata_api.AdminSnapshot) void {}

            pub fn replaceTableDefinition(self: *@This(), old: metadata_table_manager.TableRecord, updated: metadata_table_manager.TableRecord) !void {
                try std.testing.expectEqual(@as(u64, 42), old.table_id);
                try std.testing.expectEqual(old.table_id, updated.table_id);
                self.owner.submissions += 1;
                if (self.owner.failure) |err| return err;
            }

            pub fn runRound(self: *@This()) !void {
                self.owner.rounds += 1;
                return error.NotLeader;
            }
        };
    };
    const a = std.testing.allocator;
    const schema = "{\"type\":\"object\",\"properties\":{\"body\":{\"type\":\"string\"},\"text\":{\"type\":\"string\"}}}";
    inline for (.{ Projection.assist, Projection.deferred }) |projection| {
        const Binding = Callbacks(Fixture.Session, projection);
        var replaced = Fixture{ .replace_after = 1, .failure = error.MetadataMutationNotApplied };
        try std.testing.expectError(error.TableGenerationChanged, Binding.updateSchema(&replaced, a, "docs", schema));
        try std.testing.expectEqual(1, replaced.opens);
        try std.testing.expectEqual(1, replaced.submissions);
        try std.testing.expectEqual(0, replaced.rounds);

        var exhausted = Fixture{ .failure = error.MetadataMutationNotApplied };
        try std.testing.expectError(error.MetadataMutationNotApplied, Binding.schemaWithContext(&exhausted, a, .{}, "docs", .replace, schema, null));
        try std.testing.expectEqual(1, exhausted.opens);
        try std.testing.expectEqual(8, exhausted.submissions);

        var ambiguous = Fixture{ .failure = error.MetadataMutationOutcomeUnknown };
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, Binding.updateSchema(&ambiguous, a, "docs", schema));
        try std.testing.expectEqual(1, ambiguous.submissions);
        try std.testing.expectEqual(0, ambiguous.rounds);

        var visible = Fixture{};
        try Binding.updateSchema(&visible, a, "docs", schema);
        try std.testing.expectEqual(1, visible.submissions);
        try std.testing.expectEqual(@as(usize, @intFromBool(projection == .assist)), visible.rounds);
    }
}
