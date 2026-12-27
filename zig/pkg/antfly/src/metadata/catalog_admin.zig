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

//! Bind table and catalog handlers for every metadata server. These binding
//! functions own no engine state. A public call opens a session for precisely
//! one request and recovers only from proven non-application.
const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const backups_api = @import("../api/backups.zig");
const table_mutations = @import("table_definition_mutations.zig");
const table_topology_mutations = @import("table_topology_mutations.zig");
const metadata_table_manager = @import("table_manager.zig");
const tables_api = @import("../api/tables.zig");
const metadata_api = @import("api.zig");
const extension_operations = @import("extension_operations.zig");
const service = @import("service.zig");

pub fn bind(comptime VTable: type, comptime Session: type, comptime host: VTable) VTable {
    const Call = @import("catalog_session.zig").PublicCall(Session);
    const Binding = struct {
        fn create(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, spec: tables_api.CreateTableRequest) !void {
            return createWithContext(ptr, a, .{}, table, spec);
        }

        fn createWithContext(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8, spec: tables_api.CreateTableRequest) !void {
            return Call.invoke(ptr, request, table_topology_mutations.create, .{ a, request, table, spec });
        }

        fn replace(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
            _ = try replaceStamped(ptr, expected, replacement);
        }

        fn replaceStamped(ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !metadata_api.CatalogMutationStamp {
            return replaceWithContext(ptr, .{}, expected, replacement);
        }

        fn replaceWithContext(ptr: *anyopaque, request: operation.RequestContext, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !metadata_api.CatalogMutationStamp {
            // Every attempt uses the original expected table generation.
            return Call.invoke(ptr, request, table_mutations.replaceStamped, .{ expected, replacement });
        }

        fn drop(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8) !void {
            return dropWithContext(ptr, a, .{}, table);
        }

        fn dropWithContext(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8) !void {
            var result = try dropExact(ptr, a, request, table);
            result.deinit(a);
        }

        fn dropExact(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8) !table_topology_mutations.DropResult {
            return Call.invoke(ptr, request, table_topology_mutations.drop, .{ a, request, table });
        }

        fn updateSchema(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, body: []const u8) !void {
            var result = try schema(ptr, a, table, .replace, body, null);
            result.deinit(a);
        }

        fn schema(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, mode: tables_api.SchemaMutationMode, body: []const u8, expected: ?u32) !tables_api.SchemaMutationResult {
            return schemaWithContext(ptr, a, .{}, table, mode, body, expected);
        }

        fn schemaWithContext(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8, mode: tables_api.SchemaMutationMode, body: []const u8, expected: ?u32) !tables_api.SchemaMutationResult {
            // Schema mutation retains the original table ID while
            // refreshing its compare-and-swap. Do not restart it here.
            var call = Call.init(ptr, request);
            return table_mutations.mutateSchema(call.servicePtr(), a, table, mode, body, expected);
        }

        fn createIndex(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8, definition: []const u8) !void {
            _ = try indexWithContext(ptr, a, .{}, table, name, definition);
        }

        fn dropIndex(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8) !void {
            _ = try indexWithContext(ptr, a, .{}, table, name, null);
        }

        fn indexWithContext(ptr: *anyopaque, a: std.mem.Allocator, request: operation.RequestContext, table: []const u8, name: []const u8, definition: ?[]const u8) !?metadata_api.CatalogMutationStamp {
            if (definition) |json| {
                try Call.invoke(ptr, request, table_mutations.createIndex, .{ a, table, name, json });
                return null;
            }
            return try Call.invoke(ptr, request, table_mutations.dropIndexStamped, .{ a, table, name });
        }

        fn putEnrichment(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8, body: []const u8) !void {
            return Call.invoke(ptr, .{}, table_mutations.mutateArtifactEnrichment, .{ a, table, name, @as(?[]const u8, body) });
        }

        fn deleteEnrichment(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, name: []const u8) !void {
            return Call.invoke(ptr, .{}, table_mutations.mutateArtifactEnrichment, .{ a, table, name, @as(?[]const u8, null) });
        }

        fn restoreTable(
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

        fn restoreTableWithContext(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            request: operation.RequestContext,
            table_name: []const u8,
            location_uri: []const u8,
            connection: []const u8,
            artifact_backup_id: []const u8,
            manifest: *const backups_api.TableBackupManifest,
        ) !void {
            return Call.invoke(ptr, request, table_mutations.persistRestoreTableIntent, .{ alloc, request, table_name, location_uri, connection, artifact_backup_id, manifest });
        }

        fn progress(ptr: *anyopaque, _: std.mem.Allocator, request: operation.RequestContext, sync: metadata_table_manager.RestoreProgressSync) !void {
            // A batch may have applied a prefix. Only the session can
            // decide whether to retry the current entry.
            var call = Call.init(ptr, request);
            return service.syncRestoreProgressWithContext(call.servicePtr(), request, sync);
        }
    };
    var methods = host;
    methods.system_catalog = Call.systemCatalog;
    methods.create_table = Binding.create;
    methods.create_table_with_context = Binding.createWithContext;
    methods.replace_table_definition = Binding.replace;
    methods.replace_table_definition_stamped = Binding.replaceStamped;
    methods.replace_table_definition_stamped_with_context = Binding.replaceWithContext;
    methods.drop_table = Binding.drop;
    methods.drop_table_with_context = Binding.dropWithContext;
    methods.drop_table_exact_with_context = Binding.dropExact;
    methods.update_schema = Binding.updateSchema;
    methods.mutate_schema = Binding.schema;
    methods.mutate_schema_with_context = Binding.schemaWithContext;
    methods.create_index = Binding.createIndex;
    methods.drop_index = Binding.dropIndex;
    methods.mutate_index_with_context = Binding.indexWithContext;
    methods.put_artifact_enrichment = Binding.putEnrichment;
    methods.delete_artifact_enrichment = Binding.deleteEnrichment;
    methods.restore_table = Binding.restoreTable;
    methods.restore_table_with_context = Binding.restoreTableWithContext;
    methods.sync_restore_progress = Binding.progress;
    methods.extension_mutation = extension_operations.forService(Session);
    // A protocol adapter may provide primitives. Shared callbacks cannot
    // be overridden or silently replaced while installing the public API.
    inline for (@typeInfo(VTable).@"struct".field_names) |field| {
        if (comptime @typeInfo(@FieldType(VTable, field)) == .optional) {
            if (@field(host, field) != null and @field(methods, field) != @field(host, field))
                @compileError("protocol adapter overrides catalog operation: " ++ field);
        }
    }
    return methods;
}
