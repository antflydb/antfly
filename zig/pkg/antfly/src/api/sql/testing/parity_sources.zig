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

//! Test-only routing of immutable, in-process statement inputs. This does not
//! simulate a distributed read cut: no fixture database may change during
//! capture or execution. All mutations are applied after their inputs close.
const std = @import("std");
const local = @import("antfly_local_sources");
const native = local.api_table_read_source;
const table_reads = @import("antfly_source_root").antfly_sources.table_reads;
const metadata = @import("../../../metadata/api.zig");
const catalog = local.system_catalog_domain;
const operation = local.api_operation;
const raft = @import("../../../raft/mod.zig");
const db = local.storage_db_selected_root.db;

pub fn Tables(comptime count: usize) type {
    if (count == 0 or count > 8) @compileError("bounded SQL parity table fixture required");
    return struct {
        const Self = @This();
        records: [count]local.common_topology_records.TableRecord,
        reads: [count]table_reads.BoundTableReadSource,
        captures: usize = 0,
        catalog_revision: u64 = 7,
        catalog_epoch: ?local.system_catalog_relation_reconciliation.Epoch = null,
        catalog_reads: std.atomic.Value(usize) = .init(0),
        catalog_stamp_reads: std.atomic.Value(usize) = .init(0),
        native_reads: std.atomic.Value(usize) = .init(0),
        lookup_calls: std.atomic.Value(usize) = .init(0),
        unbounded_reads: std.atomic.Value(usize) = .init(0),
        // This concrete fixture owns BoundTableReadSource handles. Inspect its
        // pinned native reader, never confuse diagnostics with authenticated
        // commit proofs or widen the capabilities of an owner-local source.
        require_indexed_reads: bool = false,
        indexed_reads: std.atomic.Value(usize) = .init(0),
        normalization_views: std.atomic.Value(usize) = .init(0),
        ranges: []local.common_topology_records.RangeRecord = &.{},

        pub fn status(_: *anyopaque) !metadata.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }
        fn record(self: *Self, name: []const u8) !local.common_topology_records.TableRecord {
            for (self.records) |value| if (std.mem.eql(u8, value.name, name)) return value;
            return error.TableNotFound;
        }
        fn read(self: *Self, name: []const u8) !native.TableReadSource {
            for (&self.reads) |*value| if (std.mem.eql(u8, value.table_name, name)) return value.source();
            return error.TableNotFound;
        }
        pub fn systemCatalog(ptr: *anyopaque, a: std.mem.Allocator, context: operation.RequestContext, input: @import("../../../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            try context.ensureActive();
            if (self.catalog_epoch != null) _ = self.catalog_reads.fetchAdd(1, .monotonic);
            if (input == .setting_snapshot and self.catalog_epoch != null)
                return std.json.Stringify.valueAlloc(a, local.sql_setting_catalog.RawSnapshot.init(input.setting_snapshot, 1, &.{}), .{});
            if (input == .policy_publication_status) return a.dupe(u8, "null");
            if (input == .write_validation) return std.json.Stringify.valueAlloc(a, .{ .schema_json = (try self.record(input.write_validation)).schema_json }, .{});
            if (input != .resolve_many) return error.UnexpectedCatalogCall;
            if (input.resolve_many.expected_revision) |revision| if (revision != self.catalog_revision) return error.CatalogGenerationChanged;
            if (self.catalog_epoch != null and input.resolve_many.cursor_bindings.len != 0)
                return std.json.Stringify.valueAlloc(a, catalog.ResolvedMany{
                    .revision = self.catalog_revision,
                    .tables = &.{},
                    .source_epoch = self.catalog_epoch,
                    .cursor_policies = .{ .digest = @splat(0), .protected = false },
                }, .{});
            if (self.catalog_epoch != null and input.resolve_many.include_source_epoch and
                input.resolve_many.targets.len == 0 and input.resolve_many.storage_names.len == 0)
                _ = self.catalog_stamp_reads.fetchAdd(1, .monotonic);
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            if (input.resolve_many.storage_names.len != 0) {
                const names = try scratch.alloc(?[]const u8, input.resolve_many.storage_names.len);
                // Current metadata answers a reverse physical lookup with the
                // bindings themselves when the caller asks for them.
                const bindings = try scratch.alloc(?catalog.ResolvedTable, if (input.resolve_many.include_storage_bindings) names.len else 0);
                for (input.resolve_many.storage_names, names, 0..) |name, *logical, index| {
                    const value = try self.record(name);
                    logical.* = try (catalog.Target{ .table = name }).resourceNameAlloc(scratch);
                    if (bindings.len != 0) bindings[index] = .{ .table_id = value.table_id, .name = value.name, .query_definition = if (input.resolve_many.include_query_definitions) .{ .table_id = value.table_id, .schema_json = value.schema_json, .read_schema_json = value.read_schema_json, .indexes_json = value.indexes_json } else null };
                }
                return std.json.Stringify.valueAlloc(a, catalog.ResolvedMany{ .revision = self.catalog_revision, .tables = &.{}, .logical_names = names, .storage_tables = bindings, .source_epoch = self.catalog_epoch }, .{});
            }
            const tables = try scratch.alloc(?catalog.ResolvedTable, input.resolve_many.targets.len);
            for (input.resolve_many.targets, tables) |target, *table| {
                const value = try self.record(target.table);
                table.* = .{ .table_id = value.table_id, .name = value.name, .query_definition = if (input.resolve_many.include_query_definitions) .{ .table_id = value.table_id, .schema_json = value.schema_json, .read_schema_json = value.read_schema_json, .indexes_json = value.indexes_json } else null };
            }
            return std.json.Stringify.valueAlloc(a, catalog.ResolvedMany{ .revision = self.catalog_revision, .tables = tables, .source_epoch = self.catalog_epoch }, .{});
        }
        pub fn snapshot(ptr: *anyopaque) !metadata.AdminSnapshot {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return .{ .status = try status(ptr), .tables = &self.records, .ranges = self.ranges, .stores = &.{}, .placement_intents = &.{}, .split_transitions = &.{}, .merge_transitions = &.{} };
        }
        pub fn freeSnapshot(_: *anyopaque, _: *metadata.AdminSnapshot) void {}

        const Capture = struct {
            alloc: std.mem.Allocator,
            views: []native.RelationalReadView,
            owners: [count]?native.RelationalStatementRead = @splat(null),
            fn close(ptr: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                for (self.owners) |owner| if (owner) |value| value.deinit();
                self.alloc.free(self.views);
                self.alloc.destroy(self);
            }
        };
        fn open(ptr: *anyopaque, a: std.mem.Allocator, scans: []const native.RelationalStatementScan, consistency: raft.ReadConsistency) !native.RelationalStatementRead {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (scans.len == 0 or scans.len > 64) return error.SqlProgramLimitExceeded;
            for (scans) |request| _ = try self.read(request.table);
            const retained = try a.create(Capture);
            errdefer a.destroy(retained);
            const views = try a.alloc(native.RelationalReadView, scans.len);
            errdefer a.free(views);
            retained.* = .{ .alloc = a, .views = views };
            errdefer for (retained.owners) |owner| if (owner) |value| value.deinit();
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            for (&self.reads, &retained.owners) |*bound, *owner| {
                var grouped: std.ArrayList(native.RelationalStatementScan) = .empty;
                var ordinals: std.ArrayList(usize) = .empty;
                for (scans, 0..) |request, i| if (std.mem.eql(u8, request.table, bound.table_name)) {
                    try grouped.append(arena.allocator(), request);
                    try ordinals.append(arena.allocator(), i);
                };
                if (grouped.items.len == 0) continue;
                owner.* = try bound.source().openRelationalStatement(a, grouped.items, consistency);
                try std.testing.expectEqual(ordinals.items.len, owner.*.?.views.len);
                for (ordinals.items, owner.*.?.views) |i, view| views[i] = view;
            }
            self.captures += 1;
            return .{ .ptr = retained, .views = views, .vtable = &.{ .close = Capture.close } };
        }
        fn lookup(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, key: []const u8, opts: db.types.LookupOptions, consistency: raft.ReadConsistency) !?native.LookupResponse {
            const self: *Self = @ptrCast(@alignCast(ptr));
            _ = self.lookup_calls.fetchAdd(1, .monotonic);
            return (try self.read(table)).lookup(a, table, key, opts, consistency);
        }
        fn openRead(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, from: []const u8, to: []const u8, opts: db.types.ScanOptions, consistency: raft.ReadConsistency) !?native.RelationalReadView {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (from.len == 0 and to.len == 0) _ = self.unbounded_reads.fetchAdd(1, .monotonic);
            const view = try (try self.read(table)).openRelationalRead(a, table, from, to, opts, consistency);
            if (view) |retained| {
                errdefer retained.deinit();
                if (self.require_indexed_reads) {
                    const session: *db.DB.RelationalReadSession = @ptrCast(@alignCast(retained.ptr));
                    try std.testing.expect(!session.reader.index_only);
                    if (session.reader.index) |index| {
                        try std.testing.expect(opts.include_content_hashes);
                        try std.testing.expect(index.generation != 0);
                        const prefix = try local.storage_db_relational_index_records.forwardPrefix(index.id());
                        try std.testing.expect(session.reader.lower.len > prefix.len);
                        try std.testing.expect(std.mem.startsWith(u8, session.reader.lower, &prefix));
                        const end = (try local.storage_internal_keys.nextPrefixAlloc(a, session.reader.lower)) orelse return error.ExpectedNativeIndexRead;
                        defer a.free(end);
                        try std.testing.expectEqualSlices(u8, end, session.reader.upper);
                        _ = self.indexed_reads.fetchAdd(1, .monotonic);
                    } else {
                        // Postimage normalization pins a schema through a
                        // zero-column view at exactly [key,key+NUL). This is
                        // not permission to discover candidates on primary.
                        try expectExactNormalizationView(from, to, opts);
                        _ = self.normalization_views.fetchAdd(1, .monotonic);
                    }
                }
            }
            if (view != null) _ = self.native_reads.fetchAdd(1, .monotonic);
            return view;
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: []const u8, _: db.types.ScanOptions, _: raft.ReadConsistency) !?native.ScanResponse {
            return error.UnexpectedFallbackRead;
        }
        fn query(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: db.types.SearchRequest, _: raft.ReadConsistency) !?local.api_query.QueryResponse {
            return error.UnexpectedFallbackRead;
        }
        pub fn source(self: *Self) native.TableReadSource {
            return .{ .ptr = self, .vtable = &.{ .lookup = lookup, .open_relational_read = openRead, .open_relational_statement = open, .scan = scan, .query = query } };
        }
    };
}

fn expectExactNormalizationView(from: []const u8, to: []const u8, opts: db.types.ScanOptions) !void {
    const query = opts.relational_query orelse return error.ExpectedNativeIndexRead;
    if (query.auto_index or query.index != null or query.conditions.len != 0 or
        opts.include_content_hashes or query.fields.len != 0 or query.schema_version == null or opts.limit != 1 or
        !opts.inclusive_from or !opts.exclusive_to or
        from.len == 0 or to.len != from.len + 1 or to[to.len - 1] != 0 or
        !std.mem.eql(u8, from, to[0..from.len])) return error.ExpectedNativeIndexRead;
}

test "SQL selector evidence permits only bounded normalization views" {
    var opts: db.types.ScanOptions = .{ .relational_query = .{ .fields = &.{}, .schema_version = 1 }, .limit = 1, .inclusive_from = true, .exclusive_to = true };
    try expectExactNormalizationView("a", "a\x00", opts);
    try std.testing.expectError(error.ExpectedNativeIndexRead, expectExactNormalizationView("", "", opts));
    try std.testing.expectError(error.ExpectedNativeIndexRead, expectExactNormalizationView("a", "b", opts));
    try std.testing.expectError(error.ExpectedNativeIndexRead, expectExactNormalizationView("a", "a\x00\x00", opts));
    opts.include_content_hashes = true;
    try std.testing.expectError(error.ExpectedNativeIndexRead, expectExactNormalizationView("a", "a\x00", opts));
    opts.include_content_hashes = false;
    opts.relational_query.?.auto_index = true;
    try std.testing.expectError(error.ExpectedNativeIndexRead, expectExactNormalizationView("a", "a\x00", opts));
    opts.relational_query.?.auto_index = false;
    opts.relational_query.?.fields = &.{"email"};
    try std.testing.expectError(error.ExpectedNativeIndexRead, expectExactNormalizationView("a", "a\x00", opts));
}
