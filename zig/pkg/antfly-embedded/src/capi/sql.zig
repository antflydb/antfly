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

//! Database catalog SQL binding for Lite/C. Reuses the public compiler and executor;
//! this is not a second catalog, coordinator, or SQL implementation.
const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const storage_root = @import("antfly_storage_root");
const dependencies = (if (@hasDecl(storage_root, "runtime_impl")) storage_root.runtime_impl else storage_root).capi_dependencies;
const catalog = dependencies.sql_catalog;
const ast = dependencies.sql_ast;
pub const compiler = dependencies.sql_compiler;
pub const runtime = dependencies.sql_runtime;

pub const PreparationAdmission = @import("../sql/preparation_admission.zig").PreparationAdmission;

/// Locking mode does not indicate whether SQL publishes persistent changes.
/// EXPLAIN is read-only (ANALYZE rejects mutations); COMMIT can flush staged DML.
pub fn statementMayMutate(statement: ast.Statement) bool {
    return switch (statement) {
        .select, .explain, .begin, .rollback, .savepoint, .rollback_to_savepoint, .release_savepoint, .set_constraints => false,
        else => true,
    };
}

test "capi SQL storage intent follows compiled statements including EXPLAIN and COMMIT" {
    for ([_]struct { text: []const u8, mutates: bool }{
        .{ .text = "SELECT 1", .mutates = false },
        .{ .text = "EXPLAIN SELECT 1", .mutates = false },
        .{ .text = "EXPLAIN INSERT INTO t (_id) VALUES ('x')", .mutates = false },
        .{ .text = "EXPLAIN ANALYZE SELECT 1", .mutates = false },
        .{ .text = "EXPLAIN ANALYZE INSERT INTO t (_id) VALUES ('x')", .mutates = false },
        .{ .text = "/* SELECT */ INSERT INTO t (_id) VALUES ('x')", .mutates = true },
        .{ .text = "BEGIN READ ONLY", .mutates = false },
        .{ .text = "ROLLBACK", .mutates = false },
        .{ .text = "COMMIT", .mutates = true },
    }) |case| {
        var compiled = try compiler.compile(std.testing.allocator, case.text, .{});
        defer compiled.deinit();
        try std.testing.expectEqual(case.mutates, statementMayMutate(compiled.statement));
    }
}

/// Highlight JSON is a SQL JSONB value. Build it directly in the cursor's
/// region, owning strings before the captured search result is released.
pub fn highlightsValueLeaky(a: std.mem.Allocator, items: anytype) !?std.json.Value {
    if (items.len == 0) return null;
    var fields: std.json.ObjectMap = .empty;
    for (items) |item| {
        var fragments = std.json.Array.init(a);
        for (item.fragments) |fragment| {
            var object: std.json.ObjectMap = .empty;
            try object.put(a, "text", .{ .string = try a.dupe(u8, fragment.text) });
            try object.put(a, "offset", .{ .integer = fragment.offset });
            if (fragment.item) |index| try object.put(a, "item", .{ .integer = index });
            var spans = std.json.Array.init(a);
            for (fragment.spans) |span| {
                var object_span: std.json.ObjectMap = .empty;
                try object_span.put(a, "start", .{ .integer = span.start });
                try object_span.put(a, "end", .{ .integer = span.end });
                try spans.append(.{ .object = object_span });
            }
            try object.put(a, "spans", .{ .array = spans });
            try fragments.append(.{ .object = object });
        }
        try fields.put(a, try a.dupe(u8, item.field), .{ .array = fragments });
    }
    return .{ .object = fields };
}

pub fn Adapter(comptime native: type) type {
    return struct {
        const Self = @This();
        const DB = native.db.DB;
        const types = native.db.types;
        const integrity = dependencies.api_relational_integrity_commit;
        const reads = dependencies.api_table_read_source;
        const contract = dependencies.api_distributed_txn_contract;
        const topology = dependencies.common_topology_records;
        transaction: ?*@import("sql_session.zig").Session = null,
        handle: ?*@import("handles.zig").Handle = null,
        db: *DB,
        table_name: []const u8,
        read_only: bool = false,
        outcome_transaction_id: ?types.TxnId = null,
        /// WS3: threads the capi writer lane's `HandleGuard.
        /// releaseWriterLaneBeforeWait` hook (see `capi/db.zig`'s
        /// `writerLaneHookFromGuard`/`trackedBatchWithWriterLaneHook`) through
        /// to the single-table `mutate` commit path below, so a SQL write's
        /// connection-level locks (the path gate's lease and the per-connection
        /// call-serializing mutex) drop across its durability wait too, instead
        /// of being held for the whole fsync like every write export other than
        /// SQL already avoids. `null` for callers with no `HandleGuard` in scope
        /// (e.g. `executeEmbeddedSql`'s table-scoped path).
        writer_lane_hook: ?@import("../storage/db/execution_resources.zig").WriterLaneReleaseHook = null,
        graph_parameters: []const std.json.Value = &.{},

        pub fn backend(self: *Self) catalog.Backend {
            const managed_enrollment = if (self.handle) |root| root.owned_lite_backend == null and root.protected_authority != null else false;
            return .{ .execution_io = self.db.backend_runtime.io(), .ptr = self, .supports_managed_table_enrollment = managed_enrollment, .supports_search_relations = true, .supports_expression_access_hints = self.transaction == null or !self.transaction.?.active, .predicate_only_mutations = true, .vtable = &.{ .resolve_conflict_owners = resolveConflictOwners, .generate_row_id = generateRowId, .resolve = resolve, .resolve_graph = resolveGraph, .scan = scan, .supports_scan_order = true, .open_scan = open, .open_statement = openStatement, .mutate = mutate, .mutate_prepared = mutate, .prepare_mutations = prepareMutations, .checkpoint = checkpoint, .ddl = ddl } };
        }

        fn selected(self: *Self, name: []const u8) !Self {
            if (self.handle) |handle| return .{ .transaction = self.transaction, .handle = handle, .db = try @import("tables.zig").get(handle, name), .table_name = name, .read_only = self.read_only, .writer_lane_hook = self.writer_lane_hook };
            if (!std.mem.eql(u8, name, self.table_name)) return error.UndefinedTable;
            return self.*;
        }

        fn ddl(ptr: *anyopaque, allocators: catalog.DdlAllocators, request: catalog.Ddl) !catalog.DdlOutcome {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (self.handle) |handle| @import("sql_ddl.zig").invalidate(handle);
            if (self.read_only) return error.SqlReadOnlyTransaction;
            const handle = self.handle orelse return error.UnsupportedSqlExecution;
            if (self.transaction) |session| if (session.active) return error.UnsupportedSqlExecution;
            switch (request) {
                .create_table => |create| {
                    if (create.name.database != null or (create.name.namespace != null and !std.mem.eql(u8, create.name.namespace.?, "public")) or create.tablespace != null) return error.UnsupportedSqlExecution;
                    if (create.managed_cluster_enrollment != null) return error.UnsupportedSqlExecution;
                    if (create.managed_enrollment) return createEnrolledTable(handle, allocators.result, create);
                    @import("tables.zig").create(handle, create.name.table, create.schema_json, create.if_not_exists) catch |err| switch (err) {
                        error.SqlDdlPending => return .{ .mutation_outcome = .committed_pending },
                        else => return err,
                    };
                },
                .drop_table => |drop| {
                    if (drop.table.database != null or (drop.table.namespace != null and !std.mem.eql(u8, drop.table.namespace.?, "public"))) return error.UnsupportedSqlExecution;
                    @import("tables.zig").drop(handle, drop.table.table, drop.if_exists) catch |err| switch (err) {
                        error.SqlDdlPending => return .{ .mutation_outcome = .committed_pending },
                        else => return err,
                    };
                },
                .catalog_ddl => |change| return self.alterSchema(allocators, change),
                else => return error.UnsupportedSqlExecution,
            }
            return .{};
        }

        fn createEnrolledTable(handle: *@import("handles.zig").Handle, a: std.mem.Allocator, create: catalog.CreateTableDefinition) !catalog.DdlOutcome {
            const tables = @import("tables.zig");
            const authority = handle.protected_authority orelse return error.Forbidden;
            try tables.loadCatalog(handle);
            const id = if (handle.pending_enrollments.get(create.name.table)) |reserved| reserved.value.protection.policy.table_id else handle.embedded_next_table_id;
            // Allocate the complete client receipt before submitting CREATE.
            var receipt = try catalog.DdlReceipt.initPending(a, authority.options.database, "public", create.name.table, id, 0);
            errdefer {
                a.free(receipt.database);
                a.free(receipt.namespace);
                a.free(receipt.table);
                a.free(receipt.table_id);
            }
            const hex = try a.alloc(u8, 32);
            errdefer a.free(hex);
            try tables.create(handle, create.name.table, create.schema_json, create.if_not_exists);
            const record = handle.protected_records.get(id) orelse return error.SqlMutationOutcomeUnknown;
            const pinned = record.value.enrolled_file_id orelse return error.SqlMutationOutcomeUnknown;
            @memcpy(hex, &std.fmt.bytesToHex(pinned, .lower));
            receipt.enrolled_file_id = hex;
            receipt.schema_version = if (record.value.relational_schema != null) 1 else 0;
            receipt.state = .ready;
            return .{ .receipt = receipt };
        }

        fn ownsIndex(db: *DB, alloc: std.mem.Allocator, name: []const u8) !bool {
            const bytes = (try db.getSchemaJson(alloc)) orelse return false;
            const schema = try std.json.parseFromSliceLeaky(std.json.Value, alloc, bytes, .{});
            const indexes = schema.object.get("relational_indexes") orelse return false;
            for (indexes.array.items) |index| if (std.mem.eql(u8, index.object.get("name").?.string, name)) return true;
            return false;
        }

        fn alterSchema(self: *Self, allocators: catalog.DdlAllocators, ddl_request: ast.CatalogDdl) !catalog.DdlOutcome {
            const alloc = allocators.result;
            const handle = self.handle orelse return error.UnsupportedSqlExecution;
            const tables = @import("tables.zig");
            try tables.requireDatabase(handle);
            var ddl_value = ddl_request;
            if (ddl_value.kind == .index) {
                if (ddl_value.concurrently) return error.UnsupportedSqlExecution;
                switch (ddl_value.action) {
                    .create => ddl_value.name = ddl_value.index_table orelse return error.InvalidSqlSyntax,
                    .drop => {
                        if (ddl_value.index_targets.len != 1) return error.UnsupportedSqlExecution;
                        const index = ddl_value.index_targets[0];
                        if (index.database != null or (index.namespace != null and !std.mem.eql(u8, index.namespace.?, "public"))) return error.UnsupportedSqlExecution;
                        ddl_value.name = .{ .table = "" };
                    },
                    else => return error.UnsupportedSqlExecution,
                }
                ddl_value.kind = .table;
                ddl_value.action = .alter_schema;
            }
            if (ddl_value.kind != .table or ddl_value.action != .alter_schema or ddl_value.schema_change == null) return error.UnsupportedSqlExecution;
            var arena = std.heap.ArenaAllocator.init(allocators.scratch);
            defer arena.deinit();
            const a = arena.allocator();
            if (ddl_value.name.table.len == 0) {
                if (ddl_value.schema_change.? != .drop_index) return error.InvalidSqlSyntax;
                const name = ddl_value.schema_change.?.drop_index;
                try tables.ensureDiscovered(handle);
                if (handle.embedded_table_errors.count() != 0) return error.IntegrityCatalogUnavailable;
                var found: ?[]const u8 = if (try ownsIndex(&handle.db, a, name)) "default" else null;
                var iterator = handle.embedded_tables.valueIterator();
                while (iterator.next()) |table| if (try ownsIndex(&table.*.db, a, name)) {
                    if (found != null) return error.SqlAmbiguousIndex;
                    found = table.*.name;
                };
                ddl_value.name.table = found orelse {
                    if (ddl_value.conditional) return .{};
                    return error.SqlIndexNotFound;
                };
            }
            if (ddl_value.name.database != null or (ddl_value.name.namespace != null and !std.mem.eql(u8, ddl_value.name.namespace.?, "public"))) return error.UndefinedTable;
            const db = try tables.get(handle, ddl_value.name.table);
            const bytes = (try db.getSchemaJson(a)) orelse return error.UnsupportedSqlExecution;
            const parsed = try native.public_api.tables.parseValidatedTableSchema(a, bytes);
            const schema = try native.public_api.tables.deriveRuntimeTableSchema(a, parsed);
            if (schema.storage_mode != .relational) return error.UnsupportedSqlShape;
            var candidate = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .parse_numbers = false });
            const validation = ddl_value.schema_change.? == .validate_constraint;
            const retryable = validation and dependencies.sql_schema_ddl.retryableConstraint(candidate, ddl_value.schema_change.?.validate_constraint);
            // PostgreSQL has no declared constraint that is not enforced.
            // Here activation can fail on existing rows, and VALIDATE retries
            // that exact coverage; an enforced one keeps PostgreSQL's rules.
            const repair = retryable and blk: {
                var current = try self.selected(ddl_value.name.table);
                break :blk try current.ddlState(a, ddl_value.schema_change.?, bytes, schema.version) != .ready;
            };
            if (!repair and !try dependencies.sql_schema_ddl.apply(a, &candidate, ddl_value)) {
                if (!validation) return .{};
                return .{ .receipt = .{
                    .database = try alloc.dupe(u8, "default"),
                    .namespace = try alloc.dupe(u8, "public"),
                    .table = try alloc.dupe(u8, ddl_value.name.table),
                    .table_id = try std.fmt.allocPrint(alloc, "{d}", .{db.core.identity_namespace.table_id}),
                    .schema_version = schema.version,
                    .state = .ready,
                } };
            }
            // The low-level schema CAS changes future validation, not existing
            // row validity. Tightening needs staged validation/publication;
            // this embedded adapter has no metadata-owned rewrite service.
            if (ddl_value.schema_change.? == .set_nullability and !ddl_value.schema_change.?.set_nullability.nullable)
                return error.SqlSchemaRewriteRequiresMetadataOwner;
            const version = if (validation) schema.version else std.math.add(u32, schema.version, 1) catch return error.SqlProgramLimitExceeded;
            try candidate.object.put(a, "version", .{ .integer = version });
            const proposed = try std.json.Stringify.valueAlloc(a, candidate, .{});
            var target = try self.selected(ddl_value.name.table);
            defer self.outcome_transaction_id = target.outcome_transaction_id;
            const metadata = try target.localCatalog(a, schema.version);
            const proposed_schema = try native.public_api.tables.parseValidatedTableSchema(a, proposed);
            const validator = dependencies.schema_relational_foreign_key_target;
            for (try proposed_schema.relationalForeignKeyDefinitions(a)) |fk| {
                const parent = for (metadata.table) |record| {
                    if (std.mem.eql(u8, record.name, fk.parent_table)) break record;
                } else return error.UndefinedTable;
                try validator.validate(a, proposed, parent.name, if (parent.table_id == db.core.identity_namespace.table_id) proposed else parent.schema_json);
            }
            for (metadata.table) |record| {
                const child_bytes = if (record.table_id == db.core.identity_namespace.table_id) proposed else record.schema_json;
                const child = try native.public_api.tables.parseValidatedTableSchema(a, child_bytes);
                for (try child.relationalForeignKeyDefinitions(a)) |fk| if (std.mem.eql(u8, fk.parent_table, ddl_value.name.table)) {
                    validator.validate(a, child_bytes, ddl_value.name.table, proposed) catch |err| switch (err) {
                        error.ForeignKeyTargetNotUnique, error.ForeignKeyTypeMismatch, error.ForeignKeyPartialSupportIndexRequired => return error.SqlDependentConstraint,
                        else => return err,
                    };
                };
            }
            // Receipt ownership precedes publication, including all allocations.
            var receipt: catalog.DdlReceipt = .{
                .database = try alloc.dupe(u8, "default"),
                .namespace = try alloc.dupe(u8, "public"),
                .table = try alloc.dupe(u8, ddl_value.name.table),
                .table_id = try std.fmt.allocPrint(alloc, "{d}", .{db.core.identity_namespace.table_id}),
                .schema_version = version,
                .state = .pending,
            };
            if (validation) {
                @import("sql_ddl.zig").retry(&target, version) catch |err| switch (err) {
                    error.SqlDdlPending => return .{ .mutation_outcome = .committed_pending, .receipt = receipt },
                    error.SqlMutationOutcomeUnknown => {
                        receipt.state = .admission_unknown;
                        return .{ .mutation_outcome = null, .receipt = receipt };
                    },
                    else => return err,
                };
            } else {
                const published_fk = @import("sql_fk.zig").publish(&target, a, proposed, schema.version, false) catch |err| switch (err) {
                    error.SqlDdlPending => return .{ .mutation_outcome = .committed_pending, .receipt = receipt },
                    error.SqlMutationOutcomeUnknown => {
                        receipt.state = .admission_unknown;
                        return .{ .mutation_outcome = null, .receipt = receipt };
                    },
                    else => return err,
                };
                if (!published_fk) {
                    const retired = @import("sql_ddl.zig").publish(&target, a, proposed, schema.version) catch |err| switch (err) {
                        error.SqlDdlPending => return .{ .mutation_outcome = .committed_pending, .receipt = receipt },
                        else => return err,
                    };
                    if (!retired) db.compareAndSetSchemaJson(a, proposed, schema.version) catch |err| switch (err) {
                        error.DurabilityOutcomeUnknown => {
                            receipt.state = .admission_unknown;
                            return .{ .mutation_outcome = null, .receipt = receipt };
                        },
                        else => return err,
                    };
                }
            }
            if (ddl_value.schema_change.? == .create_index) {
                target.db.ensureRelationalIndexesReady(&.{ddl_value.schema_change.?.create_index.name}, .none, native.platform_time.monotonicNs() +| 5 * std.time.ns_per_s) catch |err| switch (err) {
                    // A failed derived build belongs in the invalid receipt;
                    // ddlState below reads its authoritative diagnostic state.
                    error.RelationalIndexNotReady => {},
                    else => return .{ .mutation_outcome = .committed_pending, .receipt = receipt },
                };
            }
            @import("sql_ddl.zig").activate(&target, version) catch return .{ .mutation_outcome = .committed_pending, .receipt = receipt };
            receipt.state = target.ddlState(a, ddl_value.schema_change.?, proposed, version) catch return .{ .mutation_outcome = .committed_pending, .receipt = receipt };
            return .{ .mutation_outcome = switch (receipt.state) {
                .ready => .committed,
                .invalid => .committed_repair_required,
                else => .committed_pending,
            }, .receipt = receipt };
        }

        fn ddlState(self: *Self, alloc: std.mem.Allocator, change: ast.SchemaChange, schema_json: []const u8, version: u32) !catalog.DdlReceipt.State {
            // Coordinated coverage is authoritative for UNIQUE, FK and CHECK
            // activation. The local CHECK-only job cannot describe other DDL.
            var state: catalog.DdlReceipt.State = .ready;
            if (try dependencies.api_relational_integrity_commit.requiresActivation(alloc, schema_json)) {
                const response = (try self.db.lookup(alloc, "", .{ .relational_activation_json = "{}" })) orelse return error.ConstraintActivationUnavailable;
                const status = try record_reader.parseFromSliceLeaky(struct { schema_version: u32, state: dependencies.storage_db_relational_integrity_activation_contract.State }, alloc, response.json, .{ .ignore_unknown_fields = true });
                if (status.schema_version != version) return error.PreparedGenerationChanged;
                state = switch (status.state) {
                    .enforced => .ready,
                    .invalid => .invalid,
                    .validating => .pending,
                };
            }
            if (change == .create_index) {
                const index = try self.db.relationalIndexBuildStatus(change.create_index.name);
                if (index.state == .failed) return .invalid;
                if (index.state != .ready and state != .invalid) return .pending;
            }
            return state;
        }

        pub const LocalCatalog = struct {
            table: []const topology.TableRecord,
            range: []const topology.RangeRecord,
        };

        fn databaseRequiresCoordination(db: *DB) bool {
            var view = db.core.acquireSchemaView() orelse return false;
            defer view.release();
            return view.hasCoordinatedConstraints();
        }

        pub fn localRequiresCoordination(self: *Self) !bool {
            if (databaseRequiresCoordination(self.db)) return true;
            if (self.handle) |handle| {
                if (handle.owned_lite_backend != null) {
                    var arena = std.heap.ArenaAllocator.init(handle.alloc);
                    defer arena.deinit();
                    var view = self.db.core.acquireSchemaView();
                    defer if (view) |*epoch| epoch.release();
                    const version = if (view) |*epoch| epoch.version() else null;
                    const metadata = self.liteCatalog(arena.allocator(), version) catch |err| switch (err) {
                        error.IntegrityCatalogUnavailable => return true,
                        else => return err,
                    };
                    for (metadata.table) |record| if (try integrity.requiresCoordination(arena.allocator(), record.schema_json)) return true;
                    return false;
                }
                try @import("tables.zig").ensureDiscovered(handle);
                // A missing namespace may contain inbound constraints. Force
                // the complete catalog check rather than treating it as empty.
                if (handle.embedded_table_errors.count() != 0) return true;
                if (databaseRequiresCoordination(&handle.db)) return true;
                var tables = handle.embedded_tables.valueIterator();
                while (tables.next()) |table| if (databaseRequiresCoordination(&table.*.db)) return true;
            }
            return false;
        }

        fn liteCatalog(self: *Self, alloc: std.mem.Allocator, version: ?u32) !LocalCatalog {
            const handle = self.handle.?;
            const api = @import("tables.zig");
            try api.loadCatalog(handle);
            // A diagnostic without a directory entry cannot be proven free of
            // inbound constraints. Known namespaces can use their declarations
            // even when a serving provider could not be constructed.
            var unavailable = handle.embedded_table_errors.keyIterator();
            while (unavailable.next()) |name| {
                if (!handle.embedded_table_records.contains(name.*)) return error.IntegrityCatalogUnavailable;
            }
            const count = handle.embedded_table_records.count() + 1;
            const records = try alloc.alloc(topology.TableRecord, count);
            const ranges = try alloc.alloc(topology.RangeRecord, count);
            var used: usize = 0;
            try self.appendMetadata(alloc, self.db, self.table_name, version, records, ranges, &used);
            if (used == 0 and handle.embedded_table_errors.contains(self.table_name)) return error.IntegrityCatalogUnavailable;
            if (self.db != &handle.db) try self.appendMetadata(alloc, &handle.db, "default", null, records, ranges, &used);
            var entries = handle.embedded_table_records.iterator();
            while (entries.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, self.table_name)) continue;
                if (handle.embedded_tables.get(entry.key_ptr.*)) |loaded| {
                    const before = used;
                    try self.appendMetadata(alloc, &loaded.db, loaded.name, null, records, ranges, &used);
                    if (used == before and handle.embedded_table_errors.contains(loaded.name)) return error.IntegrityCatalogUnavailable;
                    continue;
                }
                const json = (try api.liteSchemaJson(handle, alloc, entry.value_ptr.*)) orelse {
                    if (handle.embedded_table_errors.contains(entry.key_ptr.*)) return error.IntegrityCatalogUnavailable;
                    continue;
                };
                const id = entry.value_ptr.*;
                records[used] = .{ .table_id = id, .name = entry.key_ptr.*, .schema_json = json };
                ranges[used] = .{ .group_id = id, .range_id = id, .table_id = id, .start_key = "", .doc_identity_shard_id = id, .doc_identity_range_id = id };
                used += 1;
            }
            return .{ .table = records[0..used], .range = ranges[0..used] };
        }

        pub fn localCatalog(self: *Self, alloc: std.mem.Allocator, version: u32) !LocalCatalog {
            if (self.handle) |handle| try @import("sql_ddl.zig").requireCatalogRecovered(handle);
            if (self.handle) |handle| if (handle.owned_lite_backend != null) return self.liteCatalog(alloc, version);
            // Coordinated constraints require the complete dependency catalog;
            // ordinary reads can proceed against healthy referenced tables.
            if (self.handle) |handle| {
                try @import("tables.zig").ensureDiscovered(handle);
                if (handle.embedded_table_errors.count() > 0) return error.IntegrityCatalogUnavailable;
            }
            const count = if (self.handle) |handle| handle.embedded_tables.count() + 1 else 1;
            const tables = try alloc.alloc(topology.TableRecord, count);
            const ranges = try alloc.alloc(topology.RangeRecord, count);
            var used: usize = 0;
            try self.appendMetadata(alloc, self.db, self.table_name, version, tables, ranges, &used);
            if (self.handle) |handle| {
                if (self.db != &handle.db) try self.appendMetadata(alloc, &handle.db, "default", null, tables, ranges, &used);
                var iterator = handle.embedded_tables.valueIterator();
                while (iterator.next()) |entry| {
                    if (&entry.*.db == self.db) continue;
                    try self.appendMetadata(alloc, &entry.*.db, entry.*.name, null, tables, ranges, &used);
                }
            }
            return .{ .table = tables[0..used], .range = ranges[0..used] };
        }

        fn appendMetadata(self: *Self, alloc: std.mem.Allocator, db: *DB, name: []const u8, expected: ?u32, tables: []topology.TableRecord, ranges: []topology.RangeRecord, used: *usize) !void {
            _ = self;
            const range = db.core.byteRange();
            const identity = db.core.identity_namespace;
            if (range.start.len != 0 or range.end.len != 0) return error.UnsupportedSqlExecution;
            const json = (try db.getSchemaJson(alloc)) orelse {
                if (expected != null) return error.IntegrityCatalogUnavailable;
                return;
            };
            if (identity.table_id == 0) return error.CoordinatedConstraintsRequireTableIdentity;
            var view = db.core.acquireSchemaView() orelse return error.IntegrityCatalogUnavailable;
            defer view.release();
            if (expected) |version| if (view.version() != version) return error.PreparedGenerationChanged;
            tables[used.*] = .{ .table_id = identity.table_id, .name = name, .schema_json = json };
            ranges[used.*] = .{ .group_id = identity.shard_id, .range_id = identity.range_id, .table_id = identity.table_id, .start_key = "", .doc_identity_shard_id = identity.shard_id, .doc_identity_range_id = identity.range_id };
            used.* += 1;
        }

        pub fn localSource(self: *Self) reads.TableReadSource {
            return .{ .ptr = self, .vtable = &.{ .lookup = integrityLookup, .scan = integrityScan, .query = integrityQuery } };
        }

        fn integrityLookup(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, key: []const u8, options: types.LookupOptions, _: dependencies.raft_read_gate.ReadConsistency) !?reads.LookupResponse {
            const adapter_owner: *Self = @ptrCast(@alignCast(ptr));
            var selected_adapter = try adapter_owner.selected(name);
            const self = &selected_adapter;
            const result = (try self.db.lookup(alloc, key, options)) orelse return null;
            errdefer alloc.free(result.json);
            const internal = options.relational_integrity_catalog or options.relational_integrity_jobs_json.len != 0 or options.relational_index_status_json.len != 0 or options.relational_activation_json.len != 0;
            return .{ .json = result.json, .version = if (internal) 0 else result.version orelse try self.db.getTimestamp(alloc, key), .expected_content_digest = result.expected_content_digest };
        }

        fn integrityScan(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, from: []const u8, to: []const u8, options: types.ScanOptions, _: dependencies.raft_read_gate.ReadConsistency) !?reads.ScanResponse {
            const adapter_owner: *Self = @ptrCast(@alignCast(ptr));
            var selected_adapter = try adapter_owner.selected(name);
            const self = &selected_adapter;
            var result = try self.db.scan(alloc, from, to, options);
            defer result.deinit(alloc);
            return .{ .ndjson = try dependencies.api_local_query_contract.encodeStorageKernelScanNdjson(alloc, result, options.include_documents) };
        }

        fn integrityQuery(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: types.SearchRequest, _: dependencies.raft_read_gate.ReadConsistency) !?dependencies.api_query_response.QueryResponse {
            return error.UnsupportedSqlExecution;
        }

        fn resolveConflictOwners(ptr: *anyopaque, alloc: std.mem.Allocator, scratch_alloc: std.mem.Allocator, table: catalog.Table, target: catalog.ConflictTarget, mutations: []const catalog.Mutation) ![]const catalog.ConflictOwner {
            const adapter_owner: *Self = @ptrCast(@alignCast(ptr));
            var selected_adapter = try adapter_owner.selected(table.physical_name);
            const self = &selected_adapter;
            if (self.read_only) return error.SqlReadOnlyTransaction;
            if (!std.mem.eql(u8, table.physical_name, self.table_name)) return error.UndefinedTable;
            if (target.constraint_name == null and target.columns.len == 0 and target.expressions.len == 0) {
                var view = self.db.core.acquireSchemaView() orelse return error.IntegrityCatalogUnavailable;
                defer view.release();
                if (view.version() != table.schema_version) return error.PreparedGenerationChanged;
                if (!view.hasCoordinatedConstraints()) {
                    const output = try alloc.alloc(catalog.ConflictOwner, mutations.len);
                    @memset(output, .{ .key = null, .identity = null, .guard = null, .primary_only = true });
                    return output;
                }
            }
            const previous = if (self.transaction) |session| if (session.active) try session.commitRequests(alloc) else &.{} else &.{};
            // Arbiters and their coverage belong to the selected table. Only
            // staged transaction writes need the dependency catalog to replay
            // earlier FK/unique effects. Do not open unrelated namespaces for
            // every standalone ON CONFLICT probe; commit preparation still
            // obtains the complete catalog for inbound/outbound constraints.
            const metadata = if (previous.len != 0)
                try self.localCatalog(alloc, table.schema_version)
            else metadata: {
                const tables = try alloc.alloc(topology.TableRecord, 1);
                const ranges = try alloc.alloc(topology.RangeRecord, 1);
                var used: usize = 0;
                try self.appendMetadata(alloc, self.db, self.table_name, table.schema_version, tables, ranges, &used);
                break :metadata LocalCatalog{ .table = tables[0..used], .range = ranges[0..used] };
            };
            const writes = try dependencies.sql_mutation_images.writes(types.BatchWrite, alloc, mutations);
            const target_predicates = try dependencies.sql_conflict_predicate.toNative(alloc, target.conditions);
            const keys = try dependencies.sql_conflict_predicate.expressionsToNative(alloc, target.expressions);
            const owners = try integrity.resolveConflictTargetOwnersWithScratch(alloc, scratch_alloc, self.localSource(), metadata.table, metadata.range, self.table_name, table.schema_version, .{ .columns = target.columns, .expressions = keys, .predicate = target_predicates, .constraint_name = target.constraint_name }, writes, previous, .{});
            const output = try alloc.alloc(catalog.ConflictOwner, owners.len);
            for (owners, output) |*owner, *out| out.* = .{ .key = owner.key, .identity = owner.identity, .identities = owner.identities, .guard = owner };
            return output;
        }

        /// A single-table, single-process coordinated commit against
        /// `self.db` directly. `mutate` below (and `sql_session.zig`'s
        /// `commit`) route a coordinated write here instead of
        /// `sql_commit.zig`'s cross-database two-phase coordinator
        /// whenever the write touches exactly one table on a Lite single-
        /// file store, which needs no cross-database decision record (every
        /// table there already shares one physical commit domain) --
        /// saving the recovery-hint write/clear, the root's own
        /// coordinator-role transaction, and the extra per-participant
        /// recovery round trip (lite-single-commit-write-path.md §3.3c).
        ///
        /// `commitCoordinatedLocal` below is the common case: one native
        /// commit, no begin record, no durable intent record. This falls
        /// back to the durable three-commit begin/write/commit sequence
        /// (`commitCoordinatedTwoPhase`) only for requests
        /// `commitCoordinatedLocal`'s single native batch cannot express --
        /// row policy, restore staging, graph writes, range guards,
        /// explicit repair, or the activation/retirement/index-maintenance
        /// commands -- none of which an ordinary autocommit SQL INSERT/
        /// UPDATE/DELETE or ordinary multi-statement session COMMIT needs.
        /// `allow_local_decision` is false only for an explicit multi-
        /// statement session's COMMIT (`sql_session.zig`): on an unknown
        /// outcome, that caller's contract exposes a `transaction_id` so a
        /// client can resolve ambiguity later (`capi SQL outcome COMMIT
        /// decision failing inside publication is unknown with a
        /// receipt`), and `commitCoordinatedLocal` has none to give --
        /// there is no begin record, so there is nothing to resolve
        /// against. An ordinary autocommit write (`mutate`'s two callers)
        /// has no such contract (see the passing `capi SQL outcome
        /// autocommit ...` cases), so it always gets the fused path when
        /// eligible. Giving the session-COMMIT path the same transaction-
        /// id-bearing ambiguity resolution as the fused path is follow-up
        /// work, not done here.
        pub fn commitCoordinated(self: *Self, alloc: std.mem.Allocator, request: contract.TableCommitRequest, allow_local_decision: bool) !catalog.MutationOutcome {
            if (allow_local_decision and eligibleForLocalDecision(request)) return self.commitCoordinatedLocal(alloc, request);
            return self.commitCoordinatedTwoPhase(request);
        }

        fn eligibleForLocalDecision(request: contract.TableCommitRequest) bool {
            return request.row_policy_principal_proof.len == 0 and
                request.restore_staging_scope == null and
                request.restore_staging_plan_id == null and
                request.relational_activation == null and
                request.relational_retirement == null and
                request.relational_index_maintenance == null and
                request.integrity.len == 0 and
                request.graph_writes.len == 0 and
                request.graph_deletes.len == 0 and
                !request.normalized_graph_rows and
                request.range_guards.len == 0 and
                !request.relational_repair;
        }

        /// lite-single-commit-write-path.md §3.3c: the primary row(s) plus
        /// their UNIQUE-constraint integrity-catalog claims, validated and
        /// written in one native commit (`DB.batchLocalCoordinated`, with
        /// `BatchExecutionOptions.integrity_authority = .local_decision`).
        /// No FK command ever reaches here: `eligibleForLocalDecision`
        /// only lets through requests `prepareWithRepairAdmission` already
        /// routed to a single physical table, and a `.foreign` generation
        /// command is refused deeper in by `prepareLocalIntegrityDecision`
        /// as a defense-in-depth check, never relied on to route correctly.
        /// lite-single-commit-write-path.md §7.6: resolves a `Reference`'s
        /// `child_table`/`child_key` to a durable existence check, so
        /// `prepareLocalIntegrityDecision`'s own RESTRICT check can tell a
        /// dangling Reference (the fused coordinator's ride-along `.attach`
        /// landed without its leader's child row -- a non-atomicity window,
        /// not a correctness bug on its own) apart from a genuinely live
        /// one. Constructed fresh per call; `handle`/`alloc` are borrowed
        /// for exactly that call's duration.
        const ChildExistenceChecker = struct {
            handle: *@import("handles.zig").Handle,
            alloc: std.mem.Allocator,

            fn exists(ptr: *anyopaque, child_table: []const u8, child_key: []const u8) anyerror!bool {
                const self: *ChildExistenceChecker = @ptrCast(@alignCast(ptr));
                const child_db = @import("tables.zig").get(self.handle, child_table) catch |err| switch (err) {
                    // The child table itself is gone (dropped): nothing it
                    // could still reference survives either.
                    error.UndefinedTable => return false,
                    else => return err,
                };
                var found = (try child_db.lookup(self.alloc, child_key, .{})) orelse return false;
                found.deinit(self.alloc);
                return true;
            }
        };

        fn commitCoordinatedLocal(self: *Self, alloc: std.mem.Allocator, request: contract.TableCommitRequest) !catalog.MutationOutcome {
            const outcomes = dependencies.sql_errors;
            const coordinator = @import("sql_commit.zig");
            // No separate begin record on this path: both of
            // `commitCoordinatedTwoPhase`'s pre-decision boundaries
            // (`test_before_store`, before any participant is admitted;
            // `test_after_prepare`, after every participant is prepared)
            // collapse to "before the one native batch below" here, since
            // validation and the write are the SAME apply-locked call.
            if (comptime @import("builtin").is_test) if (coordinator.test_before_store) |hook| {
                coordinator.test_before_store = null;
                hook.run(hook.ptr) catch |err| return outcomes.notApplied(err);
            };
            if (comptime @import("builtin").is_test) if (coordinator.test_after_prepare) |hook| {
                coordinator.test_after_prepare = null;
                hook.run(hook.ptr) catch |err| return outcomes.notApplied(err);
            };
            const writes = try alloc.alloc(types.BatchWrite, request.writes.len);
            for (request.writes, writes) |write, *out| out.* = .{ .key = write.key, .value = write.value, .json_null_fields = write.json_null_fields };
            const req: types.BatchRequest = .{
                .writes = writes,
                .deletes = request.deletes,
                .predicates = request.predicates,
                .schema_version = request.schema_version,
                .relational_schema_version = request.relational_schema_version,
                .relational_integrity_generation_set = request.relational_integrity_generation_set,
                .integrity_commands = request.integrity_commands,
            };
            // lite-single-commit-write-path.md §3.3c: this path has no
            // separate durable decision record to resolve an ambiguous
            // outcome against (unlike `commitCoordinatedTwoPhase`'s own
            // `TxnId`), so it reuses `outcome_receipts.zig`'s bounded
            // writer-keyed scheme instead -- the marker is just one more
            // key in the same native batch, exactly like the UNIQUE
            // claims `prepareLocalIntegrityDecision` already writes
            // there. `Writer.retire` nulls the writer's id the instant it
            // retires (the next marker gets a fresh random one), so the
            // retired 16-byte id is already a one-shot token: it can
            // double as `transaction_id` with no new storage and no
            // format change, resolved by comparing
            // `apply_receipts.readOutcomeMarker(writer)` against the
            // sequence this call used -- see `DB.getTransactionStatus`'s
            // fallback for an id that is not a recognized two-phase
            // `TxnId`.
            const receipts = @import("outcome_receipts.zig");
            const writer = receipts.activeWriter();
            const named = if (!std.mem.eql(u8, self.table_name, "default")) self.table_name else null;
            const marker = if (writer) |w| w.next(named) else null;

            var child_checker: ChildExistenceChecker = undefined;
            const child_exists: ?dependencies.storage_db_relational_integrity.ChildExistenceCheck = if (self.handle) |handle| blk: {
                child_checker = .{ .handle = handle, .alloc = alloc };
                break :blk .{ .ptr = &child_checker, .exists = ChildExistenceChecker.exists };
            } else null;

            var primary_committed = false;
            self.db.batchLocalCoordinated(req, &primary_committed, marker, child_exists) catch |err| {
                // `primary_committed` is authoritative here (and reset by
                // `batchInternalPreparedOwned` itself if the group-commit
                // ticket wait ultimately fails): there is no separate
                // decision commit whose own publication can be uncertain
                // independently of the primary write's, so (unlike
                // `commitCoordinatedTwoPhase`) there is no
                // `publicationUncertain` check to add here.
                if (primary_committed) return if (err == error.EnrichmentWorkerFailed) .committed_repair_required else .committed_pending;
                if (outcomes.isUnknownOutcome(err)) {
                    if (writer) |w| if (marker) |m| {
                        w.retire(m, if (named) |name| .{ .name = name, .id = self.db.core.identity_namespace.table_id } else null);
                        self.outcome_transaction_id = m.writer;
                        // `antfly_db_get_transaction_status`'s fallback
                        // needs the exact sequence to disambiguate; kept
                        // on the Owner, not `self.db`, since it must
                        // survive this connection's own post-ambiguous-
                        // commit reconciliation -- see `Owner.
                        // last_ambiguous_fused_marker`'s doc comment.
                        // `self.handle` here is the per-generation catalog
                        // root (what `WriterLane.checkout`/`connection.
                        // refresh` hand back), not the stable, client-
                        // facing wrapper that owns `lite_connection` --
                        // `lite_connection_context` is the root's own
                        // back-reference to the `Connection` currently
                        // attached to it (`Connection.attach`/`detach`),
                        // which every lane-managed write holds attached
                        // for exactly this duration. Not every backend has
                        // a Lite connection (a directory/LSM handle does
                        // not); only Lite's own fused path needs this.
                        if (self.handle) |handle| if (handle.lite_connection_context) |connection| {
                            connection.owner.last_ambiguous_fused_marker = m;
                        };
                    };
                    return error.SqlMutationOutcomeUnknown;
                }
                if (err == error.VersionConflict) return error.SqlWriteConflict;
                return outcomes.notApplied(err);
            };
            // Equivalent of `test_after_decision`: the write is durable;
            // simulate a post-decision step failing without losing it.
            if (comptime @import("builtin").is_test) if (coordinator.test_after_decision) |hook| {
                coordinator.test_after_decision = null;
                hook.run(hook.ptr) catch return .committed_pending;
            };
            return .committed;
        }

        /// lite-single-commit-write-path.md §7.5: the shape
        /// `commitCoordinatedFusedMultiTable` can drive -- exactly one
        /// participant table with real row writes/deletes (the leader,
        /// e.g. an FK child insert's own row), every other participant
        /// pure integrity bookkeeping (no row writes/deletes of its own,
        /// e.g. a parent's `.attach`/`.detach` Reference) and otherwise
        /// eligible for the same fast path `eligibleForLocalDecision`
        /// already gates for the single-table case. Lock-order safety
        /// (every follower's `table_id` must be smaller than the
        /// leader's) is checked once the tables are resolved to their
        /// `*DB`s in `commitCoordinatedFusedMultiTable` itself, since
        /// this only has the request shape, not real table identities.
        fn eligibleForFusedMultiTable(tables: []const contract.TableCommitRequest) ?usize {
            if (tables.len < 2 or tables.len > 64) return null;
            var leader_index: ?usize = null;
            for (tables, 0..) |table, i| {
                if (!eligibleForLocalDecision(table)) return null;
                if (table.writes.len != 0 or table.deletes.len != 0) {
                    if (leader_index != null) return null;
                    leader_index = i;
                } else if (table.integrity_commands.len == 0) {
                    // A participant with no row writes and no integrity
                    // work to decide has no reason to be here.
                    return null;
                }
            }
            return leader_index;
        }

        /// One key this coordinator wrote for a non-leader (follower)
        /// participant, and the bytes to restore there if the leader's
        /// own commit (or a later follower's own validation) ultimately
        /// fails. `prior_value = null` means the key did not exist before
        /// (revert deletes it); otherwise revert restores exactly these
        /// bytes.
        const FollowerRevertEntry = struct { key: []const u8, prior_value: ?[]const u8 };

        /// lite-single-commit-write-path.md §7.5's FK multi-table
        /// coordinator. `tables` is `integrity.prepareWithRepairAdmission`'s
        /// already-computed per-table split (one `TableCommitRequest` per
        /// physical table the write touches); `leader_index` names the one
        /// table with real row writes/deletes, as established by
        /// `eligibleForFusedMultiTable`.
        ///
        /// Lock discipline: every OTHER (follower) participant's
        /// `core.apply_mutex` is locked here, directly, in ascending
        /// `table_id` order, before anything else happens; the leader's
        /// own lock is never touched directly here -- `commitCoordinatedLocal`
        /// below acquires and releases it internally, exactly as the
        /// single-table fast path already does. This is only safe because
        /// every follower's `table_id` is smaller than the leader's
        /// (checked immediately below, falling back to the general
        /// two-phase coordinator otherwise): the sequence of lock
        /// acquisitions this call makes -- every follower (ascending),
        /// then the leader (internally, strictly last and strictly
        /// larger) -- is itself in ascending `table_id` order, matching
        /// what a concurrent operation on the same table pair (e.g. a
        /// parent DELETE's own single-table `commitCoordinatedLocal` call,
        /// or another insert in the opposite FK direction that this same
        /// check routes through the two-phase coordinator instead) also
        /// follows, so no inversion -- and so no deadlock -- is possible.
        ///
        /// A follower's validated integrity effects are written through a
        /// ride-along commit (`durability = .ride_along`) against that
        /// follower's OWN `core.store`. Every table of one Lite single-
        /// file backend shares one underlying `docstore.Store`, so a
        /// ride-along entry is swept into the very next foreground commit
        /// on ANY table of that store -- here, the leader's own
        /// `commitCoordinatedLocal` call immediately below, landing both
        /// in the same one fsync (lite-single-commit-write-path.md
        /// §3.2a/§7.2's existing ride-along pattern, not a new commit
        /// primitive). If the leader's commit then fails -- or a LATER
        /// follower's own validation fails, with an EARLIER follower
        /// already written -- every follower write already staged is
        /// undone with an explicit, synchronous (foreground) revert
        /// restoring the prior bytes (or deleting a key that did not
        /// exist before): that revert's own commit forces the sync that
        /// sweeps up the earlier, still-undurable ride-along entry
        /// together with its own undo, netting to "as if nothing
        /// happened" durably. This costs one extra commit only on the
        /// (expected to be rare) failure path; the success path stays at
        /// the leader's one fsync.
        fn commitCoordinatedFusedMultiTable(
            self: *Self,
            alloc: std.mem.Allocator,
            tables: []const contract.TableCommitRequest,
            leader_index: usize,
        ) !catalog.MutationOutcome {
            const outcomes = dependencies.sql_errors;
            const handle = self.handle orelse return error.UnsupportedSqlExecution;
            if (tables.len > 64) return error.SqlProgramLimitExceeded;
            var dbs: [64]*DB = undefined;
            for (tables, 0..) |table, i| dbs[i] = @import("tables.zig").get(handle, table.table_name) catch |err| return outcomes.notApplied(err);
            const db_slice: []const *DB = dbs[0..tables.len];
            const leader_id = db_slice[leader_index].core.identity_namespace.table_id;
            for (db_slice, 0..) |db, i| {
                if (i == leader_index) continue;
                // Lock-ordering safety (see the doc comment above): a
                // follower with an id larger than the leader's cannot be
                // driven safely by this call. Fall back to the general
                // coordinator instead of risking an inverted lock order.
                if (db.core.identity_namespace.table_id >= leader_id) return error.FusedMultiTableIneligible;
            }
            var follower_order: [64]usize = undefined;
            var follower_count: usize = 0;
            for (tables, 0..) |_, i| {
                if (i == leader_index) continue;
                follower_order[follower_count] = i;
                follower_count += 1;
            }
            const followers = follower_order[0..follower_count];
            stable_sort.sort(usize, followers, db_slice, struct {
                fn less(ctx: []const *DB, a: usize, b: usize) bool {
                    return ctx[a].core.identity_namespace.table_id < ctx[b].core.identity_namespace.table_id;
                }
            }.less);
            var follower_reverts: [64][]const FollowerRevertEntry = undefined;
            for (follower_reverts[0..follower_count]) |*entry| entry.* = &.{};
            var locked_count: usize = 0;
            // Always unlock every follower this call locked, in reverse
            // (descending table_id) order -- on every return path.
            defer {
                var i = locked_count;
                while (i != 0) {
                    i -= 1;
                    db_slice[followers[i]].core.unlockApplyExclusive();
                }
            }
            for (followers) |idx| {
                db_slice[idx].core.lockApplyExclusive();
                locked_count += 1;
            }
            // Preparing and staging follower writes (block-scoped so this
            // errdefer never fires for the leader call below): only on an
            // error return FROM THIS LOOP, undo every follower write
            // already staged, in reverse order, while every lock above is
            // still held.
            {
                var prepared_through: usize = 0;
                errdefer {
                    var i = prepared_through;
                    while (i != 0) {
                        i -= 1;
                        revertFollower(db_slice[followers[i]], follower_reverts[i]) catch {};
                    }
                }
                for (followers, 0..) |idx, pos| {
                    const table = tables[idx];
                    if (table.integrity_commands.len == 0) {
                        prepared_through = pos + 1;
                        continue;
                    }
                    const schema_version = table.relational_schema_version orelse table.schema_version;
                    // A follower in this coordinator only ever carries
                    // `.attach`/`.detach`-shaped bookkeeping (the leader is
                    // always the table with the real row write), never a
                    // `.release`/RESTRICT command, so the self-healing
                    // child-existence check (§7.6) has nothing to do here.
                    const intents = db_slice[idx].prepareLocalIntegrityDecision(alloc, schema_version, table.relational_integrity_generation_set, table.integrity_commands, null) catch |err| {
                        if (err == error.VersionConflict) return error.SqlWriteConflict;
                        return outcomes.notApplied(err);
                    };
                    if (intents.len == 0) {
                        prepared_through = pos + 1;
                        continue;
                    }
                    const reverts = try alloc.alloc(FollowerRevertEntry, intents.len);
                    var batch = try db_slice[idx].core.store.beginWriteBatchWithOptions(.{ .durability = .ride_along });
                    errdefer batch.abort();
                    for (intents, reverts) |intent, *revert| {
                        const prior = batch.get(intent.key) catch |err| switch (err) {
                            error.NotFound => null,
                            else => return err,
                        };
                        revert.* = .{ .key = intent.key, .prior_value = if (prior) |p| try alloc.dupe(u8, p) else null };
                        if (intent.value) |value| try batch.put(intent.key, value) else try batch.delete(intent.key);
                    }
                    try batch.commit();
                    follower_reverts[pos] = reverts;
                    prepared_through = pos + 1;
                }
            }
            var leader_adapter = try self.selected(tables[leader_index].table_name);
            defer self.outcome_transaction_id = leader_adapter.outcome_transaction_id;
            return leader_adapter.commitCoordinatedLocal(alloc, tables[leader_index]) catch |err| {
                // An ambiguous ("outcome unknown") failure here means the
                // leader's own write MAY actually have become durable --
                // reverting the follower in that case could durably erase
                // a Reference whose child row is in fact live, trading a
                // merely uncertain outcome for a definite, worse
                // inconsistency (see the crash-sweep regression this
                // fixes: `crash sweep: relational foreign-key child
                // insert, child row and attach record are all-or-nothing`).
                // Leave every follower write exactly as staged and
                // propagate the same uncertainty outward instead; resolving
                // it is this call's existing ambiguous-outcome contract,
                // the same one `commitCoordinatedLocal` itself already has
                // for its own single-table callers.
                if (!outcomes.isUnknownOutcome(err)) {
                    var i = follower_count;
                    while (i != 0) {
                        i -= 1;
                        revertFollower(db_slice[followers[i]], follower_reverts[i]) catch {};
                    }
                }
                return err;
            };
        }

        /// Best-effort synchronous undo of `commitCoordinatedFusedMultiTable`'s
        /// ride-along follower writes. Its own foreground (durable) commit
        /// forces the sync that sweeps up the earlier, still-undurable
        /// ride-along entries this reverts, together with their own undo,
        /// in the SAME physical commit -- the net durable state is as if
        /// those writes never happened, even though the original
        /// ride-along commit already returned successfully.
        fn revertFollower(db: *DB, reverts: []const FollowerRevertEntry) !void {
            if (reverts.len == 0) return;
            var batch = try db.core.store.beginWriteBatchWithOptions(.{});
            errdefer batch.abort();
            for (reverts) |revert| {
                if (revert.prior_value) |value| try batch.put(revert.key, value) else try batch.delete(revert.key);
            }
            try batch.commit();
        }

        /// The durable three-commit path (begin, write the intents, resolve
        /// them to real rows), kept for requests `commitCoordinatedLocal`
        /// does not cover -- see `eligibleForLocalDecision`.
        fn commitCoordinatedTwoPhase(self: *Self, request: contract.TableCommitRequest) !catalog.MutationOutcome {
            const io = @import("handles.zig").statementIo(self.db) orelse return error.UnsupportedSqlExecution;
            const now: u64 = @intCast(@max(0, std.Io.Clock.real.now(io).nanoseconds));
            const outcomes = dependencies.sql_errors;
            const coordinator = @import("sql_commit.zig");
            // Nothing committed yet: the equivalent of `sql_commit.zig`'s
            // `test_before_store` boundary, fired before this write's own
            // `beginTransaction` instead of before the cross-database
            // coordinator's recovery-hint record (this path has none).
            if (comptime @import("builtin").is_test) if (coordinator.test_before_store) |hook| {
                coordinator.test_before_store = null;
                hook.run(hook.ptr) catch |err| return outcomes.notApplied(err);
            };
            var txn_id: types.TxnId = undefined;
            try io.randomSecure(&txn_id);
            {
                var raw_policy_lease = self.db.local_execution.row_policy_gate.enterRaw() catch |err| return outcomes.notApplied(err);
                defer raw_policy_lease.release();
                _ = self.db.beginProducerTransactionScoped(txn_id, now, now, &.{}, false, false, null, .ordinary) catch |err| return outcomes.notApplied(err);
            }
            self.outcome_transaction_id = txn_id;
            self.db.writeTransaction(txn_id, .{
                .completion_ordinary_producer = true,
                .schema_version = request.schema_version,
                .relational_schema_version = request.relational_schema_version,
                .relational_integrity_generation_set = request.relational_integrity_generation_set,
                .relational_repair = request.relational_repair,
                .writes = request.writes,
                .deletes = request.deletes,
                .predicates = request.predicates,
                .integrity_commands = request.integrity_commands,
            }) catch |err| {
                // Commit was never requested, so the mutation is not applied
                // even if the abort fails; recovery aborts leftover intents.
                self.db.abortTransaction(txn_id, now +| 1) catch {};
                self.outcome_transaction_id = null;
                if (err == error.VersionConflict) return error.SqlWriteConflict;
                return outcomes.notApplied(err);
            };
            // Equivalent of `test_after_prepare`: every participant (here,
            // the one table) is prepared; about to make the commit decision.
            // Abandon exactly as the `writeTransaction` failure above does.
            if (comptime @import("builtin").is_test) if (coordinator.test_after_prepare) |hook| {
                coordinator.test_after_prepare = null;
                hook.run(hook.ptr) catch |err| {
                    self.db.abortTransaction(txn_id, now +| 1) catch {};
                    self.outcome_transaction_id = null;
                    return outcomes.notApplied(err);
                };
            };
            // Only durable status can classify a failure after commit starts.
            // Never abort/replay a possibly published mutation.
            self.db.commitTransaction(txn_id, now +| 1) catch |err| {
                const status = self.db.getTransactionStatus(txn_id) catch {
                    if (self.handle) |handle| handle.sql_decision_uncertain = true;
                    return error.SqlMutationOutcomeUnknown;
                };
                if (status == .committed) return switch (err) {
                    error.EnrichmentWorkerFailed => .committed_repair_required,
                    else => .committed_pending,
                };
                if (status == .aborted) {
                    self.outcome_transaction_id = null;
                    return error.SqlWriteConflict;
                }
                // `status == .pending`: durability is genuinely unknown only
                // while the native checkpoint publication might still land
                // (mirrors `sql_commit.zig`'s `commitLocked`). Otherwise the
                // decision provably never became durable -- abort it so
                // recovery can never commit it later, and report "not
                // applied" instead of an unwarranted "unknown".
                //
                // Unlike `commitLocked`'s simple coordinator-decision commit,
                // this commit also materializes the table's rows inline, and
                // that path's own reconciliation can already have resolved
                // (and cleared) `checkpoint_publication_uncertain` by the
                // time it hands back an already-classified unknown-outcome
                // error -- checking the flag at that point would wrongly see
                // "resolved" and report "not applied" for a write whose
                // recovery has not actually settled from this caller's
                // perspective.
                // Trust that classification first; fall back to the flag
                // only for a plain error the lower layers never classified.
                if (outcomes.isUnknownOutcome(err)) {
                    if (self.handle) |handle| handle.sql_decision_uncertain = true;
                    return error.SqlMutationOutcomeUnknown;
                }
                if (self.handle) |handle| {
                    if (!coordinator.publicationUncertain(handle)) {
                        self.db.abortTransaction(txn_id, now +| 2) catch {};
                        self.outcome_transaction_id = null;
                        return outcomes.notApplied(err);
                    }
                    handle.sql_decision_uncertain = true;
                }
                return error.SqlMutationOutcomeUnknown;
            };
            // Equivalent of `test_after_decision`: the decision is durable;
            // simulate a post-decision step (participant resolution in the
            // cross-database protocol) failing without losing the commit.
            if (comptime @import("builtin").is_test) if (coordinator.test_after_decision) |hook| {
                coordinator.test_after_decision = null;
                hook.run(hook.ptr) catch return .committed_pending;
            };
            self.outcome_transaction_id = null;
            return .committed;
        }

        fn generateRowId(ptr: *anyopaque, alloc: std.mem.Allocator) ![]const u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return dependencies.storage_row_identity.generate(alloc, @import("handles.zig").statementIo(self.db) orelse return error.UnsupportedSqlExecution);
        }

        // A replacement may have the same logical ID as the prepared table.
        // Only the DB selected before admission can use that owner's fence.
        fn selectRead(self: *Self, table: catalog.Table, expected: ?*DB) !Self {
            const source = try self.selected(table.physical_name);
            if (source.db.core.identity_namespace.table_id != table.id) return error.PreparedGenerationChanged;
            if (expected) |db| if (source.db != db) return error.PreparedGenerationChanged;
            return source;
        }

        const Statement = struct {
            alloc: std.mem.Allocator,
            cursors: []catalog.Cursor,
            snapshots: []?DB.RelationalStatementSnapshot = &.{},

            fn releaseSnapshots(self: *@This()) void {
                for (self.snapshots) |*slot| if (slot.*) |*snapshot| snapshot.deinit();
                self.alloc.free(self.snapshots);
            }

            fn close(ptr: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                for (self.cursors) |cursor| cursor.close(cursor.ptr);
                self.releaseSnapshots();
                self.alloc.free(self.cursors);
                self.alloc.destroy(self);
            }
        };

        fn openStatement(ptr: *anyopaque, alloc: std.mem.Allocator, requests: []const catalog.StatementScan) !catalog.StatementRead {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (requests.len == 0 or requests.len > 64) return error.SqlProgramLimitExceeded;
            const statement = try alloc.create(Statement);
            errdefer alloc.destroy(statement);
            const cursors = try alloc.alloc(catalog.Cursor, requests.len);
            errdefer alloc.free(cursors);
            statement.* = .{ .alloc = alloc, .cursors = cursors };
            var request_owners: [64]?*DB = @splat(null);
            const io = @import("handles.zig").statementIo(self.db) orelse return error.SqlStatementReadUnavailable;
            const deadline = std.Io.Clock.awake.now(io).addDuration(.fromSeconds(5));
            var search_arena = std.heap.ArenaAllocator.init(alloc);
            defer search_arena.deinit();
            const prepared = try search_arena.allocator().alloc(?PreparedSearch, requests.len);
            @memset(prepared, null);
            defer for (prepared) |*request| if (request.*) |*owned| owned.deinit(search_arena.allocator());
            for (requests, prepared, 0..) |request, *out, i| if (request.request.search) |search| {
                var selected_adapter = try self.selectRead(request.table, null);
                request_owners[i] = selected_adapter.db;
                out.* = try selected_adapter.prepareSearch(search_arena.allocator(), search, request.table, request.request.fields, request.request.conditions);
                // A read-only reopen has no executor to replay missing work.
                // Check its selected publications below, before taking any
                // statement fences. Writer maintenance may mutate the store.
                if (selected_adapter.db.open_mode != .query_readonly)
                    try selected_adapter.db.waitForCurrentSyncLevel(.full_index);
            };
            var owners: [64]*DB = undefined;
            var owner_count: usize = 0;
            var has_graph = false;
            for (requests, 0..) |request, i| {
                const dependencies_to_capture = if (request.table.graph) |binding| blk: {
                    has_graph = true;
                    break :blk binding.dependencies;
                } else &.{request.table};
                for (dependencies_to_capture) |table| {
                    const selected_adapter = try self.selectRead(table, request_owners[i]);
                    if (request.table.graph == null) request_owners[i] = selected_adapter.db;
                    const exists = for (owners[0..owner_count]) |db| {
                        if (db == selected_adapter.db) break true;
                    } else false;
                    if (!exists) {
                        if (owner_count == owners.len) return error.SqlProgramLimitExceeded;
                        owners[owner_count] = selected_adapter.db;
                        owner_count += 1;
                    }
                }
            }
            if (has_graph) for (owners[0..owner_count]) |db| {
                if (!self.read_only) _ = try db.lookup(alloc, "", .{ .cypher_prepare = true }) else try db.waitForCurrentSyncLevel(.full_index);
            };
            stable_sort.sort(*DB, owners[0..owner_count], {}, struct {
                fn less(_: void, a: *DB, b: *DB) bool {
                    return a.core.identity_namespace.table_id < b.core.identity_namespace.table_id;
                }
            }.less);
            var fences: [64]DB.StatementReadFence = undefined;
            var held: usize = 0;
            defer for (fences[0..held]) |*fence| fence.release();
            const visibility_deadline = self.db.backend_runtime.monotonicClock().nowRealtimeNs() +| 5 * std.time.ns_per_s;
            var search_sequences: [64]u64 = undefined;
            while (true) {
                // Replay must run before any statement fence excludes index
                // publication. Only the indexes used by each search are waited.
                for (requests, prepared, 0..) |request, *search, i| if (search.*) |*owned| {
                    var selected_adapter = try self.selectRead(request.table, request_owners[i]);
                    search_sequences[i] = try selected_adapter.waitSearchIndexes(search_arena.allocator(), owned.query.req, visibility_deadline);
                };
                while (held != owner_count) {
                    errdefer {
                        for (fences[0..held]) |*fence| fence.release();
                        held = 0;
                    }
                    if (try owners[held].tryStatementReadFence()) |fence| {
                        fences[held] = fence;
                        held += 1;
                        continue;
                    }
                    for (fences[0..held]) |*fence| fence.release();
                    held = 0;
                    if (std.Io.Clock.awake.now(io).nanoseconds >= deadline.nanoseconds) return error.SqlStatementReadUnavailable;
                    try io.sleep(.fromMilliseconds(1), .awake);
                }
                const changed = for (requests, prepared, 0..) |request, *search, i| {
                    if (search.* == null) continue;
                    const selected_adapter = try self.selectRead(request.table, request_owners[i]);
                    if (selected_adapter.db.core.nextDerivedSequence() != search_sequences[i]) break true;
                } else false;
                if (!changed) break;
                for (fences[0..held]) |*fence| fence.release();
                held = 0;
                if (std.Io.Clock.awake.now(io).nanoseconds >= deadline.nanoseconds) return error.SqlStatementReadUnavailable;
            }
            // Ordinary scans fork one immutable cut per owner. Graph and
            // ranked reads capture their own projections under the same
            // fences. In all cases close the cursors before the shared cuts.
            errdefer statement.releaseSnapshots();
            var initialized: usize = 0;
            errdefer for (cursors[0..initialized]) |cursor| cursor.close(cursor.ptr);
            for (requests, prepared, cursors, 0..) |request, *search, *cursor, i| {
                if (request.table.graph) |binding| {
                    cursor.* = try @import("sql_graph.zig").open(self, alloc, binding.*, request.request, owners[0..owner_count], fences[0..held]);
                } else {
                    const expected = request_owners[i] orelse return error.PreparedGenerationChanged;
                    var source = try self.selectRead(request.table, expected);
                    const index = std.mem.indexOfScalar(*DB, owners[0..held], source.db) orelse return error.PreparedGenerationChanged;
                    const fence = &fences[index];
                    if (fence.owner != @as(*const anyopaque, source.db)) return error.PreparedGenerationChanged;
                    if (search.*) |*owned| {
                        cursor.* = try source.openSearch(alloc, request.table, request.request, owned.*);
                    } else {
                        if (statement.snapshots.len == 0) {
                            statement.snapshots = try alloc.alloc(?DB.RelationalStatementSnapshot, owner_count);
                            @memset(statement.snapshots, null);
                        }
                        const slot = &statement.snapshots[index];
                        if (slot.* == null) slot.* = try source.db.captureRelationalStatementSnapshotAtFence(fence);
                        cursor.* = (try source.openScan(alloc, request.table, request.request, &slot.*.?)) orelse return error.SqlStatementSnapshotRequired;
                    }
                }
                initialized += 1;
            }
            return .{ .ptr = statement, .cursors = cursors, .close = Statement.close };
        }

        const SemanticResolver = struct {
            adapter: *Self,
            fn resolveDense(ptr: *anyopaque, alloc: std.mem.Allocator, _: []const u8, index: []const u8, text: []const u8, template: ?[]const u8, limit: u32) anyerror!types.DenseKnnQuery {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                if (template != null) return error.UnsupportedQueryRequest;
                const handle = self.adapter.handle orelse return error.UnsupportedSqlExecution;
                const configs = try self.adapter.db.listIndexes(alloc);
                defer types.freeIndexConfigs(alloc, configs);
                var json: std.json.Value = .{ .object = .empty };
                for (configs) |config| {
                    const normalized = try @import("db.zig").liteManagedEmbeddingIndexConfigJson(alloc, config.kind, config.config_json);
                    try json.object.put(alloc, config.name, try std.json.parseFromSliceLeaky(std.json.Value, alloc, normalized, .{}));
                }
                const bytes = try std.json.Stringify.valueAlloc(alloc, json, .{});
                var managed = try @import("handles.zig").managed_embedder.ManagedEmbedder.initFromIndexesJsonWithOptions(alloc, bytes, .{ .antfly_provider = handle.liteAntflyProvider() });
                defer managed.deinit();
                return .{ .vector = try managed.embedQuery(alloc, index, text), .k = limit };
            }
        };

        const hierarchy_page_size: u32 = 100;

        const PreparedSearch = struct {
            query: native.public_api.query.OwnedQueryRequest,
            fields: []const []const u8,
            highlights: bool,
            /// Rows a hierarchy read pages to: the `antfly_search` window, or
            /// the whole child list up to 10,000.
            hierarchy_window: u32 = 0,
            fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
                self.query.deinit(alloc);
                alloc.free(self.fields);
            }
        };

        fn prepareSearch(self: *Self, alloc: std.mem.Allocator, search: anytype, table: catalog.Table, projection: []const []const u8, conditions: []const catalog.Condition) !PreparedSearch {
            if (self.transaction) |session| if (session.active) {
                for (session.entries.items) |entry| if (std.mem.eql(u8, entry.table.physical_name, self.table_name)) return error.SqlSearchUncommittedWrites;
            };
            const text = search.request_text orelse return error.InvalidSqlParameters;
            const trimmed = std.mem.trim(u8, text, " \t\r\n");
            const bytes = if (std.mem.startsWith(u8, trimmed, "{")) trimmed else try std.json.Stringify.valueAlloc(alloc, .{ .full_text_search = .{ .query = text } }, .{});
            var resolver = SemanticResolver{ .adapter = self };
            var body = std.json.parseFromSliceLeaky(std.json.Value, alloc, bytes, .{}) catch |err| return if (err == error.OutOfMemory) err else error.InvalidSqlParameters;
            if (body != .object) return error.InvalidSqlParameters;
            if (search.limit) |limit| try body.object.put(alloc, "limit", .{ .integer = limit });
            const requested_window: ?u32 = if (body.object.get("limit")) |value| blk: {
                if (value == .null) break :blk null;
                if (value != .integer) return error.InvalidSqlParameters;
                break :blk std.math.cast(u32, value.integer) orelse return error.InvalidSqlParameters;
            } else null;
            try pushSearchConditions(alloc, &body.object, table, conditions);
            const canonical = try std.json.Stringify.valueAlloc(alloc, body, .{});
            var owned = native.public_api.query.parsePublicQueryRequest(alloc, .{ .ptr = &resolver, .vtable = &.{ .resolve_dense_query = SemanticResolver.resolveDense } }, self.table_name, canonical) catch |err| return if (native.public_api.query.isPublicQueryValidationError(err)) error.InvalidSqlParameters else err;
            errdefer owned.deinit(alloc);
            if (owned.req.limit == 0 or owned.req.limit > 10000) return error.SqlProgramLimitExceeded;
            const logical_scan: catalog.Scan = .{ .fields = projection, .limit = owned.req.limit };
            const fields = try dependencies.sql_search_cursor.storageFields(alloc, try logical_scan.physicalFields(alloc, table));
            owned.req.include_stored = table.storage_mode == .document;
            owned.req.preserve_json_numbers = true;
            owned.req.fields = if (fields.len == 0) &.{"_id"} else fields;
            owned.req.include_all_fields = logical_scan.needsDocument(table);
            const highlights = for (projection) |field| {
                if (std.mem.eql(u8, field, "_highlights")) break true;
            } else false;
            const hierarchy_window: u32 = if (owned.req.hierarchy_children != null) requested_window orelse 10_000 else 0;
            if (owned.req.hierarchy_children != null and (hierarchy_window == 0 or hierarchy_window > 10_000)) return error.SqlProgramLimitExceeded;
            return .{ .query = owned, .fields = fields, .highlights = highlights, .hierarchy_window = hierarchy_window };
        }

        /// Pushes WHERE conjuncts on document columns into the search as a
        /// filter, so the ranked window holds only rows SQL can accept. SQL
        /// keeps the full predicate as a residual, so every pushed filter
        /// must admit a superset of the rows the SQL comparison admits.
        ///
        /// `_hierarchy_*` conjuncts push through a different path
        /// (`pushHierarchyConditions`): they name a pseudo-column the
        /// navigation scan understands, not a document field, and they drive
        /// `query`/`order_by` rather than `filter_query`. A request mixing
        /// them with ordinary document predicates keeps the hierarchy read
        /// and leaves the rest to SQL's residual evaluation, since nothing
        /// here proves an ordinary `filter_query` composes with
        /// `hierarchy.children` admission.
        fn pushSearchConditions(alloc: std.mem.Allocator, body: *std.json.ObjectMap, table: catalog.Table, conditions: []const catalog.Condition) !void {
            // An explicit navigation already defines the source of member rows.
            // Conditions on those rows must stay in SQL's residual predicate.
            if (body.get("hierarchy")) |h| if (h == .object and h.object.contains("children")) return;
            if (try pushHierarchyConditions(alloc, body, table, conditions)) return;
            if (body.get("filter_query")) |existing| if (existing != .object and existing != .null) return;
            const ir = native.public_api.query.predicate;
            var filters: std.ArrayList(ir.Predicate) = .empty;
            for (conditions) |condition| {
                if (std.mem.eql(u8, condition.column, "score") or std.mem.eql(u8, condition.column, "_score") or
                    std.mem.eql(u8, condition.column, "_highlights") or std.mem.eql(u8, condition.column, "_id") or
                    hierarchyQueryField(condition.column) != null or std.mem.eql(u8, condition.column, "_hierarchy_position")) continue;
                const column = table.column(condition.column) catch continue;
                const numeric = column.type == .integer or column.type == .number;
                if (!numeric and column.type != .string and column.type != .boolean) continue;
                const target: ir.Target = .{ .path = try searchColumnPointer(alloc, column) };
                const leaf: ir.Predicate = switch (condition.op) {
                    .is_not_null => .{ .exists = target },
                    .is_null => .{ .boolean = .{
                        .should = try alloc.dupe(ir.Predicate, &.{ try ir.not(alloc, .{ .exists = target }), .{ .term = .{ .target = target, .value = .null } } }),
                        .minimum = 1,
                    } },
                    .eq, .neq => blk: {
                        const value = searchConditionValue(condition.value) orelse continue;
                        const term: ir.Predicate = .{ .term = .{ .target = target, .value = value } };
                        // SQL <> rejects NULL; must_not admits it, a superset.
                        break :blk if (condition.op == .eq) term else try ir.not(alloc, term);
                    },
                    .lt, .lte, .gt, .gte => blk: {
                        // String order follows collation in SQL; push only numbers.
                        if (!numeric) continue;
                        const value = searchConditionValue(condition.value) orelse continue;
                        if (value != .integer and value != .float and value != .number_string) continue;
                        const bound: ir.Bound = .{ .value = value, .inclusive = condition.op == .lte or condition.op == .gte };
                        break :blk .{ .range = .{
                            .target = target,
                            .lower = if (condition.op == .gt or condition.op == .gte) bound else null,
                            .upper = if (condition.op == .lt or condition.op == .lte) bound else null,
                        } };
                    },
                };
                try filters.append(alloc, leaf);
            }
            if (filters.items.len == 0) return;
            if (body.get("filter_query")) |existing| if (existing != .null) try filters.append(alloc, ir.parse(alloc, existing) catch |err| switch (err) {
                error.OutOfMemory => return err,
                // Query-string and other opaque filters ride along unchanged.
                else => .{ .opaque_leaf = existing },
            });
            try body.put(alloc, "filter_query", try ir.toJson(alloc, .{ .boolean = .{ .filter = filters.items } }));
        }

        /// The `_hierarchy.*` field name a `_hierarchy_*` SQL column pushes
        /// equality predicates onto, or null when the column is not a
        /// predicate leaf (`_hierarchy_position` only ever comes from
        /// `ORDER BY`/the hit itself; `query_shape.hierarchyColumn` has no
        /// case for it).
        fn hierarchyQueryField(column: []const u8) ?[]const u8 {
            if (std.mem.eql(u8, column, "_hierarchy_parent")) return "_hierarchy.parent";
            if (std.mem.eql(u8, column, "_hierarchy_level")) return "_hierarchy.level";
            if (std.mem.eql(u8, column, "_hierarchy_artifact")) return "_hierarchy.artifact";
            return null;
        }

        /// Pushes `_hierarchy_parent`/`_hierarchy_level`/`_hierarchy_artifact`
        /// equality conjuncts into `query.bool.filter` as `_hierarchy.*` term
        /// leaves and forces `order_by: [{"field": "_hierarchy.position"}]`,
        /// which is what `query_shape.Lowering.lowerHierarchyRead`
        /// (`docs/design/query-api.md` "Hierarchy" / "Column view") requires
        /// to recognize the read and lower it onto `hierarchy.children`, the
        /// navigation scan that returns a document's units or an artifact's
        /// members in position order. The order is forced unconditionally
        /// so `WHERE s._hierarchy_parent = ...` alone (no explicit SQL
        /// `ORDER BY`) still reads through the navigation scan rather than
        /// filtering `_hierarchy.parent` as an ordinary, nonexistent document
        /// field. Returns whether a hierarchy read was pushed.
        fn pushHierarchyConditions(alloc: std.mem.Allocator, body: *std.json.ObjectMap, table: catalog.Table, conditions: []const catalog.Condition) !bool {
            // A ranked or explicitly ordered relation keeps its candidate window.
            for ([_][]const u8{ "retrievers", "full_text_search", "semantic_search", "embeddings", "indexes", "order_by", "hierarchy", "query" }) |name| {
                if (body.get(name)) |value| if (value != .null) return false;
            }
            var parent: ?[]const u8 = null;
            var level: ?[]const u8 = null;
            var artifact: ?[]const u8 = null;
            for (conditions) |condition| {
                const field = hierarchyQueryField(condition.column) orelse continue;
                // The navigation scan reads one parent set at a time; a
                // richer predicate (`<>`, ranges, `IS NULL`) stays residual.
                if (condition.op != .eq) continue;
                const value = searchConditionValue(condition.value) orelse continue;
                if (value != .string) continue;
                const slot = if (std.mem.eql(u8, field, "_hierarchy.parent")) &parent else if (std.mem.eql(u8, field, "_hierarchy.level")) &level else &artifact;
                if (slot.*) |seen| {
                    if (!std.mem.eql(u8, seen, value.string)) return false;
                    continue;
                }
                slot.* = value.string;
            }
            const parent_id = parent orelse return false;
            const unit = if (level) |name| std.mem.eql(u8, name, "unit") else artifact == null;
            if (!unit and (artifact == null or (level != null and !std.mem.eql(u8, level.?, "member")))) return false;

            // An explicit unit level selects position-ordered units. The SQL
            // artifact comparison then applies to the producing extraction.
            const ir = native.public_api.query.predicate;
            var leaves = std.json.Array.init(alloc);
            try leaves.append(try ir.toJson(alloc, .{ .term = .{ .target = .{ .field = "_hierarchy.parent" }, .value = .{ .string = parent_id } } }));
            if (!unit) try leaves.append(try ir.toJson(alloc, .{ .term = .{ .target = .{ .field = "_hierarchy.artifact" }, .value = .{ .string = artifact.? } } }));
            var bool_body = std.json.ObjectMap.empty;
            try bool_body.put(alloc, "filter", .{ .array = leaves });
            try body.put(alloc, "query", try jsonObject1(alloc, "bool", .{ .object = bool_body }));
            var position_field = std.json.ObjectMap.empty;
            try position_field.put(alloc, "field", .{ .string = "_hierarchy.position" });
            var order = std.json.Array.init(alloc);
            try order.append(.{ .object = position_field });
            try body.put(alloc, "order_by", .{ .array = order });
            // Children are read in pages of at most 100; the search relation
            // pages on to the SQL window (`PreparedSearch.hierarchy_window`).
            const window: i64 = if (body.get("limit")) |limit| (if (limit == .integer) limit.integer else hierarchy_page_size) else hierarchy_page_size;
            try body.put(alloc, "limit", .{ .integer = @max(1, @min(window, hierarchy_page_size)) });
            // Unit reads project explicitly; SQL reads only the table's columns.
            if (body.get("fields") == null) {
                var fields = std.json.Array.init(alloc);
                for (table.columns) |column| {
                    if (std.mem.eql(u8, column.name, "_id") or dependencies.sql_document_row.Projection.isSearchMetadataName(column.name)) continue;
                    try fields.append(.{ .string = column.path });
                }
                try body.put(alloc, "fields", .{ .array = fields });
            }
            return true;
        }

        fn searchColumnPointer(alloc: std.mem.Allocator, column: catalog.Column) ![]const u8 {
            var out: std.Io.Writer.Allocating = .init(alloc);
            const segments: []const []const u8 = if (column.document_path.len != 0) column.document_path else &.{column.path};
            for (segments) |segment| {
                try out.writer.writeByte('/');
                for (segment) |byte| switch (byte) {
                    '~' => try out.writer.writeAll("~0"),
                    '/' => try out.writer.writeAll("~1"),
                    else => try out.writer.writeByte(byte),
                };
            }
            return out.toOwnedSlice();
        }

        fn searchConditionValue(value: std.json.Value) ?std.json.Value {
            return switch (value) {
                .integer, .float, .number_string, .string, .bool => value,
                else => null,
            };
        }

        fn jsonObject1(alloc: std.mem.Allocator, key: []const u8, value: std.json.Value) !std.json.Value {
            var object = std.json.ObjectMap.empty;
            try object.put(alloc, key, value);
            return .{ .object = object };
        }

        pub fn waitSearchIndexes(self: *Self, alloc: std.mem.Allocator, req: types.SearchRequest, deadline_ns: u64) !u64 {
            var names: std.ArrayList([]const u8) = .empty;
            defer names.deinit(alloc);
            const append = struct {
                fn unique(a: std.mem.Allocator, list: *std.ArrayList([]const u8), name: []const u8) !void {
                    for (list.items) |existing| if (std.mem.eql(u8, existing, name)) return;
                    try list.append(a, name);
                }
            }.unique;
            if (req.index_name) |name| try append(alloc, &names, name);
            if (req.primary_text_index_name) |name| try append(alloc, &names, name);
            for (req.full_text_queries) |query| try append(alloc, &names, query.index_name);
            for (req.dense_queries) |query| try append(alloc, &names, query.index_name);
            for (req.sparse_queries) |query| try append(alloc, &names, query.index_name);
            for (req.graph_queries) |query| try append(alloc, &names, query.query.index_name);
            const implicit_text = req.dense == null and req.sparse == null and req.dense_queries.len == 0 and req.sparse_queries.len == 0 and req.graph_queries.len == 0;
            if (req.filter_text != null or req.exclusion_text != null or req.filter_query_json.len != 0 or req.exclusion_query_json.len != 0 or (req.full_text_queries.len == 0 and (req.full_text != null or implicit_text))) {
                const name = try self.db.resolvedFilterTextIndexNameAlloc(alloc, req.primary_text_index_name, req.index_name);
                defer if (name) |owned| alloc.free(owned);
                if (name) |text_name| {
                    try append(alloc, &names, text_name);
                    return self.db.waitForCurrentIndexTargets(names.items, deadline_ns);
                }
            }
            return self.db.waitForCurrentIndexTargets(names.items, deadline_ns);
        }

        const RelationalSearchCursor = struct {
            alloc: std.mem.Allocator,
            arena: std.heap.ArenaAllocator,
            result: types.SearchResult,
            reader: ?DB.RelationalRows.Reader,
            documents: ?DB.DocumentRows,
            policy: ?DB.QueryReadLease.PolicyLease,
            needs_document: bool,
            source_fields: []const []const u8,
            member_scan: bool,
            layout: *const catalog.Row.TypedLayout,
            projection: dependencies.sql_document_row.Projection,
            position: usize = 0,
            column_page: ?catalog.Page = null,
            const NativePage = struct { page: catalog.Page, values: ?dependencies.sql_execution_batch.Batch = null };
            fn retireColumns(self: *@This()) void {
                if (self.column_page) |*page| page.deinit();
                self.column_page = null;
            }
            fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !catalog.Page {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.retireColumns();
                return (try nextMode(false, ptr, alloc, limit)).page;
            }
            fn nextColumns(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !catalog.ColumnPage {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.retireColumns();
                _ = alloc;
                // A column producer owns its page until its next pull. The
                // consumer may reset its page arena before making that call.
                const result = try nextMode(true, ptr, dependencies.sql_memory_budget.reclaimingAllocator(self.alloc), limit);
                self.column_page = result.page;
                errdefer self.retireColumns();
                // Column readers borrow this page until the next cursor pull.
                const a = self.column_page.?.owned_arena.?.allocator();
                const values = try a.create(dependencies.sql_execution_batch.Batch);
                values.* = result.values.?;
                const names = try a.alloc([]const u8, values.width());
                for (names[0..self.projection.columns.len], self.projection.columns) |*name, column| name.* = column.name;
                // Identity is implicit in row cursors, even when Scan.fields
                // contains only stored fields. Preserve it in native pages.
                names[names.len - 1] = "_id";
                const selection = try a.alloc(usize, values.len());
                for (selection, 0..) |*index, i| index.* = i;
                return .{ .native = .{ .values = values, .names = names }, .selection = selection, .after = result.page.after };
            }
            fn nextMode(comptime encoded_mode: bool, ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !NativePage {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                defer if (self.documents) |*documents| documents.releasePage();
                if (limit == 0 or limit > 4096) return error.InvalidSqlLimit;
                var page = std.heap.ArenaAllocator.init(alloc);
                errdefer page.deinit();
                const a = page.allocator();
                const count = @min(self.result.hits.len - self.position, limit);
                const rows = try a.alloc(catalog.Row, count);
                const json_slots = if (encoded_mode) try a.alloc(?[]const u8, count * self.projection.columns.len) else &.{};
                if (encoded_mode) @memset(json_slots, null);
                const layout = try self.layout.clone(a);
                const score_slot = layout.ordinals.get("score");
                const underscore_score_slot = layout.ordinals.get("_score");
                const highlight_slot = layout.ordinals.get("_highlights");
                const hierarchy_level_slot = layout.ordinals.get("_hierarchy_level");
                const hierarchy_parent_slot = layout.ordinals.get("_hierarchy_parent");
                const hierarchy_artifact_slot = layout.ordinals.get("_hierarchy_artifact");
                const hierarchy_position_slot = layout.ordinals.get("_hierarchy_position");
                const any_hierarchy_slot = hierarchy_level_slot != null or hierarchy_parent_slot != null or hierarchy_artifact_slot != null or hierarchy_position_slot != null;
                var produced: usize = 0;
                var bytes: usize = 0;
                var document_values: []const DB.DocumentRows.Source = &.{};
                var document_begin: usize = 0;
                var document_end: usize = 0;
                var document_scratch = std.heap.ArenaAllocator.init(self.alloc);
                defer document_scratch.deinit();
                while (produced < count and bytes < 256 * 1024) {
                    if (self.reader) |*reader| {
                        // Large highlight JSON is hydrated one row at a time;
                        // ordinary rank metadata fits the native row budget.
                        const n = @min(count - produced, if (highlight_slot != null) @as(usize, 1) else 64);
                        var ids: [64][]const u8 = undefined;
                        for (self.result.hits[self.position + produced ..][0..n], 0..) |hit, i| ids[i] = hit.id;
                        const batch = try reader.lookupSqlBatch(a, ids[0..n], layout, .{ .target_bytes = 256 * 1024 - bytes });
                        for (batch.rows, self.result.hits[self.position + produced ..][0..batch.consumed], rows[produced..][0..batch.consumed]) |candidate, hit, *out| {
                            const row = candidate orelse return error.SqlStatementReadUnavailable;
                            const cells = row.typed_cells.?;
                            // These newly allocated page cells are unpublished
                            // and exclusively owned until this method returns.
                            const values = @constCast(cells.values);
                            const presence = @constCast(cells.presence.?);
                            inline for (.{ score_slot, underscore_score_slot }) |maybe_slot| if (maybe_slot) |slot| {
                                values[slot] = if (hit.score) |score| catalog.Row.Cell.json(.{ .float = score }) else .{};
                                presence[slot] = true;
                            };
                            if (highlight_slot) |slot| {
                                const highlights = try highlightsValueLeaky(a, hit.highlights);
                                values[slot] = if (highlights) |value| catalog.Row.Cell.json(value) else .{};
                                presence[slot] = highlights != null;
                            }
                            // Relational tables never carry document-extraction
                            // artifacts, so this is always the trivial "source"
                            // answer; filled for consistency with the document path.
                            if (any_hierarchy_slot) {
                                const h = try native.public_api.query.hierarchyHitColumns(a, hit, self.member_scan);
                                if (hierarchy_level_slot) |slot| {
                                    values[slot] = catalog.Row.Cell.json(.{ .string = h.level });
                                    presence[slot] = true;
                                }
                                if (hierarchy_parent_slot) |slot| {
                                    values[slot] = if (h.parent) |value| catalog.Row.Cell.json(.{ .string = value }) else .{};
                                    presence[slot] = h.parent != null;
                                }
                                if (hierarchy_artifact_slot) |slot| {
                                    values[slot] = if (h.artifact) |value| catalog.Row.Cell.json(.{ .string = value }) else .{};
                                    presence[slot] = h.artifact != null;
                                }
                                if (hierarchy_position_slot) |slot| {
                                    values[slot] = if (h.position) |value| catalog.Row.Cell.json(.{ .string = value }) else .{};
                                    presence[slot] = h.position != null;
                                }
                            }
                            out.* = .{ .id = row.key, .version = row.version, .value = .null, .typed_cells = cells, .expected_content_digest = row.expected_content_digest };
                            bytes +|= out.id.len;
                            for (values) |value| bytes +|= try dependencies.sql_operators.datumBytes(value);
                        }
                        produced += batch.consumed;
                    } else {
                        const hit = self.result.hits[self.position + produced];
                        if (!document_scratch.reset(.{ .retain_with_limit = 256 * 1024 })) return error.OutOfMemory;
                        if (self.needs_document) if (self.documents) |*documents| {
                            if (produced == document_end) {
                                const n = @min(count - produced, 64);
                                var ids: [64][]const u8 = undefined;
                                for (self.result.hits[self.position + produced ..][0..n], 0..) |candidate, index| ids[index] = candidate.id;
                                const batch = try documents.lookupProjectedBatch(ids[0..n], self.source_fields, 256 * 1024);
                                document_values = batch.values;
                                document_begin = produced;
                                document_end = produced + batch.consumed;
                            }
                        };
                        const source: dependencies.sql_document_row.Projection.SearchSource = if (!self.needs_document) .{ .value = .{ .object = .empty } } else if (self.documents != null) switch (document_values[produced - document_begin]) {
                            .bytes => |raw| .{ .bytes = raw },
                            .fields => |fields| .{ .fields = fields },
                        } else if (hit.source_value) |value| .{ .value = value } else if (hit.stored_data) |data| .{ .bytes = data } else return error.InvalidSqlBackendResponse;
                        const highlights = if (highlight_slot != null) try highlightsValueLeaky(document_scratch.allocator(), hit.highlights) else null;
                        const hierarchy = if (any_hierarchy_slot) try native.public_api.query.hierarchyHitColumns(a, hit, self.member_scan) else null;
                        const out = &rows[produced];
                        const encoded: ?[]?[]const u8 = if (encoded_mode) json_slots[produced * self.projection.columns.len ..][0..self.projection.columns.len] else null;
                        out.* = try self.projection.projectSearchEncoded(a, document_scratch.allocator(), layout, hit.id, source, .{
                            .score = if (hit.score) |score| @as(f64, score) else null,
                            .highlights = highlights,
                            .hierarchy_level = if (hierarchy) |h| h.level else null,
                            .hierarchy_parent = if (hierarchy) |h| h.parent else null,
                            .hierarchy_artifact = if (hierarchy) |h| h.artifact else null,
                            .hierarchy_position = if (hierarchy) |h| h.position else null,
                        }, encoded);
                        bytes +|= out.id.len;
                        for (try out.fieldNames(), 0..) |name, column| bytes +|= if (encoded_mode and encoded.?[column] != null) encoded.?[column].?.len else try dependencies.sql_operators.datumBytes(try out.cell(name));
                        produced += 1;
                    }
                }
                const end = self.position + produced;
                const after = if (end < self.result.hits.len) try std.fmt.allocPrint(a, "{d}", .{end}) else null;
                self.position = end;
                const view = if (encoded_mode) blk: {
                    const View = struct {
                        rows: []const catalog.Row,
                        json: []const ?[]const u8,
                        width: usize,
                        fn cell(raw: *anyopaque, cell_alloc: std.mem.Allocator, row: usize, column: usize) anyerror!dependencies.sql_scalar.Datum {
                            const self_: *@This() = @ptrCast(@alignCast(raw));
                            if (column == self_.width) return dependencies.sql_scalar.Datum.json(.{ .string = self_.rows[row].id });
                            if (self_.json[row * self_.width + column]) |raw_json| return dependencies.sql_scalar.Datum.json(try std.json.parseFromSliceLeaky(std.json.Value, cell_alloc, raw_json, .{ .parse_numbers = false }));
                            return self_.rows[row].typed_cells.?.values[column];
                        }
                        fn encoded(raw: *anyopaque, row: usize, column: usize) anyerror!?[]const u8 {
                            const self_: *@This() = @ptrCast(@alignCast(raw));
                            if (column == self_.width) return null;
                            return self_.json[row * self_.width + column];
                        }
                    };
                    const owner = try a.create(View);
                    owner.* = .{ .rows = rows[0..produced], .json = json_slots, .width = self.projection.columns.len };
                    break :blk dependencies.sql_execution_batch.Batch{ .reader = .{ .ptr = owner, .read = View.cell, .read_json = View.encoded, .count = produced, .width = self.projection.columns.len + 1 } };
                } else null;
                return .{ .page = .{ .rows = rows[0..produced], .after = after, .owned_arena = page }, .values = view };
            }
            fn close(ptr: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.retireColumns();
                if (self.reader) |*reader| reader.deinit();
                if (self.documents) |*documents| documents.deinit();
                if (self.policy) |*held| held.release();
                self.result.deinit();
                self.arena.deinit();
                self.alloc.destroy(self);
            }
        };

        const SearchProvider = struct {
            pub const Reader = DB.RelationalRows.Reader;
            // lookupSqlRow's native projection contract owns every
            // selected payload in the supplied page allocator.
            pub const typed_page_owned = true;
            pub const Result = types.SearchResult;
            pub const Lease = DB.QueryReadLease.PolicyLease;
            pub fn hasSource(hit: types.SearchHit) bool {
                return hit.source_value != null or hit.stored_data != null or hit.column_source != null;
            }
            pub fn document(arena: *std.heap.ArenaAllocator, hit: types.SearchHit) !std.json.Value {
                if (hit.source_value) |value| return value;
                if (hit.column_source) |source| return source.value(arena);
                if (hit.stored_data) |data| return std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), data, .{ .parse_numbers = false });
                return error.InvalidSqlBackendResponse;
            }
            pub fn highlights(a: std.mem.Allocator, hit: types.SearchHit) !?std.json.Value {
                const value = (try native.public_api.query.highlightsJsonValue(a, hit.highlights)) orelse return null;
                const encoded = try std.json.Stringify.valueAlloc(a, value, .{});
                return try std.json.parseFromSliceLeaky(std.json.Value, a, encoded, .{ .parse_numbers = false });
            }
            pub fn hierarchy(a: std.mem.Allocator, hit: types.SearchHit, member_scan: bool) !native.public_api.query.HierarchyHitColumns {
                return native.public_api.query.hierarchyHitColumns(a, hit, member_scan);
            }
        };
        const SearchCursor = dependencies.sql_search_cursor.Cursor(SearchProvider);

        /// Continues a hierarchy read from each page's last navigation
        /// position until a short page or the window, under the same lease.
        fn readHierarchyPages(alloc: std.mem.Allocator, lease: anytype, first: types.SearchRequest, result: *types.SearchResult, window: u32) !void {
            if (result.hits.len != first.limit or result.hits.len >= window) return;
            var hits = std.ArrayList(types.SearchHit).fromOwnedSlice(result.hits);
            result.hits = &.{};
            errdefer {
                for (hits.items) |*hit| hit.deinit(result.alloc);
                hits.deinit(result.alloc);
            }
            var page_req = first;
            page_req.hierarchy_lease_continuation = true;
            while (hits.items.len < window) {
                page_req.search_after = hits.items[hits.items.len - 1].sort_values;
                page_req.limit = @intCast(@min(@as(usize, hierarchy_page_size), window - hits.items.len));
                var next = try lease.search(alloc, page_req);
                defer next.result.deinit();
                const count = next.result.hits.len;
                try hits.appendSlice(result.alloc, next.result.hits);
                next.result.alloc.free(next.result.hits);
                next.result.hits = &.{};
                if (count < page_req.limit) break;
            }
            result.hits = try hits.toOwnedSlice(result.alloc);
            result.total_hits = @intCast(result.hits.len);
        }

        fn openSearch(self: *Self, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan, prepared: PreparedSearch) !catalog.Cursor {
            // Capture ranking and the primary reader under one apply fence.
            // The reader owns its immutable snapshot after this lease releases;
            // paging never keeps the writer-excluding lease alive.
            var lease = try self.db.beginQueryReadLease();
            defer lease.release();
            var view = self.db.core.acquireSchemaView() orelse return error.PreparedGenerationChanged;
            defer view.release();
            if (self.db.core.identity_namespace.table_id != table.id or view.version() != table.schema_version or
                (view.storageMode() == .relational) != (table.storage_mode == .relational)) return error.PreparedGenerationChanged;
            var search = prepared.query.req;
            if (!prepared.highlights) search.highlight = null;
            // `hierarchy.children` hits key off internal unit/member keys,
            // not a relational table's primary key, so the reader-backed
            // batch lookup below would reject every row. Document storage is
            // the only shape the navigation scan's hits fit; fail closed
            // rather than surface a confusing read error per row.
            if (search.hierarchy_children != null and table.storage_mode == .relational) return error.UnsupportedSqlShape;
            // `_hierarchy_position` ordering is satisfied exactly when the
            // search is itself a hierarchy navigation read: its hits are
            // already in position order (`navigateHierarchyChildren`,
            // `navigateArtifactMembers`), so SQL need not re-sort them.
            const hierarchy_order_satisfied = search.hierarchy_children != null and request.order.len == 1 and
                std.mem.eql(u8, request.order[0].column, "_hierarchy_position") and !request.order[0].descending;
            const document_root = table.storage_mode == .document and request.needsDocument(table);
            var ranked = search;
            const delayed_hydration = !document_root and search.query != .graph and search.graph_queries.len == 0 and
                search.graph_metric_queries.len == 0 and search.graph_metric_rerank == null and search.graph_query_transport == null and
                search.hierarchy_children == null and search.highlight == null and !search.hasHitEvaluation() and search.return_mode == .parent and
                !search.hierarchy_include_source and !search.hierarchy_include_unit and
                !search.hierarchy_grouped_matches and search.aggregations_json.len == 0;
            if (delayed_hydration) ranked.include_stored = false;
            var documents: ?DB.DocumentRows = if (delayed_hydration and table.storage_mode == .document) try lease.documentRows(alloc, table.schema_version) else null;
            errdefer if (documents) |*reader| reader.deinit();
            var captured = try lease.search(alloc, ranked);
            errdefer captured.result.deinit();
            if (search.hierarchy_children != null) try readHierarchyPages(alloc, &lease, ranked, &captured.result, prepared.hierarchy_window);
            const member_scan = if (search.hierarchy_children) |children| children.artifact_name != null else false;
            if (document_root) {
                var policy = try lease.retainPolicy();
                errdefer policy.release();
                const root_cursor = try SearchCursor.init(alloc, table, request.fields, captured.result, null, policy);
                root_cursor.member_scan = member_scan;
                var cursor_iface = root_cursor.iface();
                cursor_iface.order_satisfied = hierarchy_order_satisfied;
                return cursor_iface;
            }
            const cursor = try alloc.create(RelationalSearchCursor);
            errdefer alloc.destroy(cursor);
            var arena = std.heap.ArenaAllocator.init(alloc);
            errdefer arena.deinit();
            const a = arena.allocator();
            var fields: std.ArrayList([]const u8) = .empty;
            var output_names: std.StringArrayHashMapUnmanaged(void) = .empty;
            for (request.fields) |field| {
                if (!std.mem.eql(u8, field, "_id")) try output_names.put(a, try a.dupe(u8, field), {});
                if (!std.mem.eql(u8, field, "_id") and !dependencies.sql_document_row.Projection.isSearchMetadataName(field)) try fields.append(a, field);
            }
            var reader: ?DB.RelationalRows.Reader = if (table.storage_mode == .relational) try lease.relationalRows(alloc, prepared.fields, table.schema_version) else null;
            errdefer if (reader) |*value| value.deinit();
            var policy = if (reader == null) try lease.retainPolicy() else null;
            errdefer if (policy) |*held| held.release();
            const layout = try catalog.Row.TypedLayout.init(a, output_names.keys());
            const projection: dependencies.sql_document_row.Projection = if (reader == null) try dependencies.sql_document_row.Projection.initSearch(a, table, request.fields) else .{ .columns = &.{} };
            var source_fields: std.StringArrayHashMapUnmanaged(void) = .empty;
            for (projection.columns) |column| {
                if (!dependencies.sql_document_row.Projection.isSearchMetadataName(column.path)) try source_fields.put(a, column.path, {});
            }
            const needs_document = source_fields.count() != 0;
            if (!needs_document) if (documents) |*document_reader| {
                document_reader.deinit();
                documents = null;
            };
            // Finish allocating before moving the arena: a later allocation
            // could add a chunk that the cursor's earlier copy would not own.
            cursor.* = .{ .alloc = alloc, .arena = arena, .result = captured.result, .reader = reader, .documents = documents, .policy = policy, .needs_document = needs_document, .source_fields = source_fields.keys(), .member_scan = member_scan, .layout = layout, .projection = projection };
            return .{ .ptr = cursor, .next = RelationalSearchCursor.next, .next_columns = if (reader == null) RelationalSearchCursor.nextColumns else null, .close = RelationalSearchCursor.close, .order_satisfied = hierarchy_order_satisfied };
        }

        fn resolveGraph(ptr: *anyopaque, alloc: std.mem.Allocator, definition: ast.GraphTable) !catalog.Table {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return @import("sql_graph.zig").resolve(self, alloc, definition);
        }
        fn resolve(ptr: *anyopaque, alloc: std.mem.Allocator, name: ast.Name, action: catalog.Action) !catalog.Table {
            const adapter_owner: *Self = @ptrCast(@alignCast(ptr));
            if (name.database != null or (name.namespace != null and !std.mem.eql(u8, name.namespace.?, "public"))) return error.UndefinedTable;
            var selected_adapter = try adapter_owner.selected(name.table);
            const self = &selected_adapter;
            if (self.read_only and action != .read) return error.SqlReadOnlyTransaction;
            const json = (try self.db.getSchemaJson(alloc)) orelse return error.UnsupportedSqlExecution;
            defer alloc.free(json);
            var scratch = std.heap.ArenaAllocator.init(alloc);
            defer scratch.deinit();
            const parsed = try native.public_api.tables.parseValidatedTableSchema(scratch.allocator(), json);
            const schema = try native.public_api.tables.deriveRuntimeTableSchema(scratch.allocator(), parsed);
            if (schema.storage_mode == .document) {
                return .{ .id = self.db.core.identity_namespace.table_id, .physical_name = try alloc.dupe(u8, self.table_name), .schema_version = schema.version, .storage_mode = .document, .columns = try dependencies.sql_document_row.deriveColumns(alloc, parsed) };
            }
            const columns = try catalog.relationalColumnsLeaky(alloc, schema);
            for (schema.relational_columns, columns) |column, *out| {
                var generated = false;
                if (parsed.generated_columns) |items| {
                    if (items.value != .array) return error.InvalidSqlBackendResponse;
                    for (items.value.array.items) |item| {
                        const generated_name = if (item == .object) item.object.get("column") else null;
                        if (generated_name) |value| if (value == .string and std.mem.eql(u8, value.string, column.name)) {
                            generated = true;
                        };
                    }
                }
                out.generated = generated;
                out.defaulted = out.defaulted or catalog.hasColumnDefault(parsed, column.name);
                out.clock_defaulted = catalog.columnDefaultUsesClock(parsed, column.name);
                out.type = dependencies.sql_document_row.relationalType(parsed, column.name, out.type);
            }
            return .{ .id = self.db.core.identity_namespace.table_id, .physical_name = try alloc.dupe(u8, self.table_name), .schema_version = schema.version, .columns = columns, .index_definitions = try catalog.IndexDefinition.deriveLeaky(alloc, scratch.allocator(), parsed, schema), .constraints = try catalog.Constraint.derive(alloc, parsed) };
        }

        const Cursor = struct {
            session: *DB.RelationalReadSession,
            alloc: std.mem.Allocator,
            projection: dependencies.sql_document_row.Projection,
            fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !catalog.Page {
                const self: *Cursor = @ptrCast(@alignCast(ptr));
                var page = try self.session.nextViewPage(alloc, limit);
                errdefer page.deinit();
                const owned = page.arena.allocator();
                const rows = try owned.alloc(catalog.Row, page.rows.len);
                const layout = try self.projection.pageLayout(owned);
                for (page.rows, rows) |row, *out| out.* = try self.projection.adaptBorrowed(owned, layout, row.sqlRow());
                return .{ .rows = rows, .after = page.after, .storage_page = page };
            }
            fn close(ptr: *anyopaque) void {
                const self: *Cursor = @ptrCast(@alignCast(ptr));
                self.session.deinit();
                self.projection.deinit(self.alloc);
                self.alloc.destroy(self);
            }
        };

        const DocumentCursor = struct {
            session: *DB.DocumentReadSession,
            alloc: std.mem.Allocator,
            fn countRows(ptr: *anyopaque) !?u64 {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                return self.session.countRows();
            }
            fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !catalog.Page {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                var page = try self.session.next(alloc, limit);
                errdefer page.deinit();
                const rows = try page.arena.allocator().alloc(catalog.Row, page.rows.len);
                for (page.rows, rows) |row, *out| out.* = .{ .id = row.id, .version = row.version, .value = row.value, .sql_nulls = row.sql_nulls, .expected_content_digest = row.expected_content_digest, .document = row.document };
                return .{ .rows = rows, .after = page.after, .storage_page = page };
            }
            fn close(ptr: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.session.deinit();
                self.alloc.destroy(self);
            }
        };

        fn openNative(self: *Self, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan, snapshot: ?*DB.RelationalStatementSnapshot) !?catalog.Cursor {
            var scratch = std.heap.ArenaAllocator.init(alloc);
            defer scratch.deinit();
            const temporary = scratch.allocator();
            const conditions = try temporary.alloc(types.RelationalRowQuery.Condition, request.conditions.len);
            for (request.conditions, conditions) |condition, *out| out.* = .{ .column = condition.column, .value = condition.value, .op = switch (condition.op) {
                .neq => .ne,
                inline else => |tag| @field(@FieldType(types.RelationalRowQuery.Condition, "op"), @tagName(tag)),
            } };
            const from = request.primary_key orelse request.after orelse "";
            const to = if (request.primary_key) |key| try std.mem.concat(temporary, u8, &.{ key, "\x00" }) else "";
            if (table.storage_mode == .document) {
                const fields = try request.physicalFields(temporary, table);
                const options: types.ScanOptions = .{
                    .sql_document_preimage = request.needsDocument(table),
                    .include_content_hashes = request.include_primary_digest,
                    .inclusive_from = request.primary_key != null,
                    .exclusive_to = true,
                    .limit = request.limit,
                    .relational_query = .{ .page_bytes = 256 * 1024, .fields = fields, .conditions = conditions, .schema_version = table.schema_version },
                };
                const session = if (snapshot) |cut|
                    try self.db.openDocumentReadSessionAtSnapshot(alloc, from, to, options, cut)
                else
                    try self.db.openDocumentReadSession(alloc, from, to, options);
                errdefer session.deinit();
                const cursor = try alloc.create(DocumentCursor);
                cursor.* = .{ .alloc = alloc, .session = session };
                return .{ .ptr = cursor, .next = DocumentCursor.next, .count_rows = DocumentCursor.countRows, .close = DocumentCursor.close };
            }
            const options: types.ScanOptions = .{
                .include_content_hashes = request.include_primary_digest,
                .inclusive_from = request.primary_key != null,
                .exclusive_to = true,
                .limit = request.limit,
                .relational_query = .{ .page_bytes = 256 * 1024, .fields = request.fields, .conditions = conditions, .expression_equalities = request.expression_equalities, .schema_version = table.schema_version, .auto_index = request.primary_key == null and !request.primary_order and (self.transaction == null or !self.transaction.?.active) },
            };
            const session = if (snapshot) |cut|
                try self.db.openRelationalReadSessionAtSnapshot(alloc, from, to, options, cut)
            else
                try self.db.openRelationalReadSession(alloc, from, to, options);
            errdefer session.deinit();
            const projection = try dependencies.sql_document_row.Projection.init(alloc, table, request.fields);
            errdefer projection.deinit(alloc);
            const cursor = try alloc.create(Cursor);
            cursor.* = .{ .session = session, .alloc = alloc, .projection = projection };
            return .{ .ptr = cursor, .next = Cursor.next, .close = Cursor.close };
        }

        fn open(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan) !?catalog.Cursor {
            const self: *Self = @ptrCast(@alignCast(ptr));
            var source = try self.selectRead(table, null);
            return source.openScan(alloc, table, request, null);
        }

        fn openScan(self: *Self, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan, snapshot: ?*DB.RelationalStatementSnapshot) !?catalog.Cursor {
            if (request.search != null) return error.SqlStatementSnapshotRequired;
            const native_cursor = (try self.openNative(alloc, table, request, snapshot)) orelse return null;
            errdefer native_cursor.close(native_cursor.ptr);
            if (self.transaction) |session| if (session.active) return try @import("sql_overlay.zig").open(alloc, native_cursor, session, table, request);
            return native_cursor;
        }

        fn scan(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, request: catalog.Scan) !catalog.Page {
            const cursor = (try open(ptr, alloc, table, request)).?;
            defer cursor.close(cursor.ptr);
            return cursor.next(cursor.ptr, alloc, request.limit);
        }

        fn prepareMutations(ptr: *anyopaque, alloc: std.mem.Allocator, table: catalog.Table, input: []const catalog.Mutation) ![]const catalog.Mutation {
            const adapter_owner: *Self = @ptrCast(@alignCast(ptr));
            var selected_adapter = try adapter_owner.selected(table.physical_name);
            const self = &selected_adapter;
            if (self.read_only) return error.SqlReadOnlyTransaction;
            const images = dependencies.sql_mutation_images;
            const writes = try images.writes(types.BatchWrite, alloc, input);
            if (writes.len == 0) return input;
            if (table.storage_mode == .document) {
                const session = try self.db.openDocumentReadSession(alloc, writes[0].key, writes[0].key, .{ .limit = 1, .relational_query = .{ .fields = &.{}, .schema_version = table.schema_version } });
                defer session.deinit();
                return images.merge(alloc, input, try session.normalizeRows(alloc, writes));
            }
            const session = try self.db.openRelationalReadSession(alloc, writes[0].key, writes[0].key, .{
                .limit = 1,
                .relational_query = .{ .fields = &.{}, .schema_version = table.schema_version },
            });
            defer session.deinit();
            var has_domains = false;
            for (input) |mutation| has_domains = has_domains or mutation.domain_admission != null;
            const normalized = if (has_domains) typed: {
                const admissions = try alloc.alloc(?@import("../schema/domain_row.zig").Admission, writes.len);
                var index: usize = 0;
                for (input) |mutation| if (mutation.row != null) {
                    admissions[index] = if (mutation.prepared_domain == null) mutation.domain_admission else null;
                    index += 1;
                };
                const prepared_contract = try alloc.create(@import("../schema/domain_handoff.zig").Contract);
                break :typed try session.normalizeDomainRows(alloc, writes, admissions, prepared_contract);
            } else try session.normalizeRows(alloc, writes);
            return images.merge(alloc, input, normalized);
        }

        fn mutate(ptr: *anyopaque, alloc: std.mem.Allocator, scratch_alloc: std.mem.Allocator, table: catalog.Table, raw_mutations: []const catalog.Mutation) !catalog.MutationOutcome {
            const needs_domain_preparation = for (raw_mutations) |mutation| {
                if (mutation.row != null and mutation.domain_admission != null and mutation.prepared_domain == null) break true;
            } else false;
            const mutations = if (needs_domain_preparation) try prepareMutations(ptr, alloc, table, raw_mutations) else raw_mutations;
            const adapter_owner: *Self = @ptrCast(@alignCast(ptr));
            var selected_adapter = try adapter_owner.selected(table.physical_name);
            const self = &selected_adapter;
            defer adapter_owner.outcome_transaction_id = self.outcome_transaction_id;
            if (self.transaction) |session| if (session.active) return session.stage(table, mutations);
            if (self.read_only) return error.SqlReadOnlyTransaction;
            self.outcome_transaction_id = null;
            // The executor provides a commit-scoped arena. A second arena
            // would retain superseded serialization buffers in its parent.
            const temporary = alloc;
            var writes: std.ArrayList(types.BatchWrite) = .empty;
            var deletes: std.ArrayList([]const u8) = .empty;
            const predicates = try temporary.alloc(types.TransactionVersionPredicate, mutations.len);
            for (mutations, predicates) |mutation, *predicate| {
                predicate.* = .{ .key = mutation.key, .expected_version = mutation.expected_version, .expected_content_digest = mutation.expected_content_digest, .unique_absence = mutation.unique_absence };
                if (mutation.predicate_only) continue;
                if (mutation.row) |row| {
                    try writes.append(temporary, .{ .key = mutation.key, .value = try std.json.Stringify.valueAlloc(temporary, row, .{}), .json_null_fields = if (table.storage_mode == .document) &.{} else mutation.json_null_fields, .prepared_domain = mutation.prepared_domain });
                } else try deletes.append(temporary, mutation.key);
            }
            const request: types.BatchRequest = .{ .writes = writes.items, .deletes = deletes.items, .predicates = predicates, .schema_version = table.schema_version, .relational_schema_version = if (table.storage_mode == .relational) table.schema_version else null };
            const outcomes = dependencies.sql_errors;
            var prepared: ?integrity.Prepared = null;
            defer if (prepared) |*value| value.deinit();
            var view = self.db.core.acquireSchemaView() orelse return error.IntegrityCatalogUnavailable;
            defer view.release();
            if (view.version() != table.schema_version) return error.PreparedGenerationChanged;
            if (view.hasCoordinatedConstraints()) {
                const metadata = self.localCatalog(temporary, table.schema_version) catch |err| return outcomes.notApplied(err);
                var generation: ?[32]u8 = null;
                var commands: std.ArrayList(@typeInfo(@FieldType(types.BatchRequest, "integrity_commands")).pointer.child) = .empty;
                for (mutations) |mutation| if (mutation.conflict_guard) |proof| {
                    const owner: *const integrity.ConflictOwner = @ptrCast(@alignCast(proof));
                    if (generation) |prior| if (!std.mem.eql(u8, &prior, &owner.generation_set)) return error.PreparedGenerationChanged;
                    generation = owner.generation_set;
                    try commands.appendSlice(temporary, owner.guards);
                };
                const input_writes = try temporary.alloc(types.TransactionWrite, writes.items.len);
                for (writes.items, input_writes) |write, *out| out.* = write;
                const input: contract.TableCommitRequest = .{ .source_producer = .ordinary, .table_name = self.table_name, .writes = input_writes, .deletes = deletes.items, .predicates = predicates, .schema_version = table.schema_version, .relational_schema_version = table.schema_version, .relational_integrity_generation_set = generation, .integrity_commands = commands.items };
                // Preparation only reads: any failure here is not applied.
                prepared = integrity.prepareWithRepairAdmission(scratch_alloc, self.localSource(), metadata.table, metadata.range, &.{input}, self.repairAdmission(), .{}) catch |err| return outcomes.notApplied(err);
                // A Lite single-file database's "tables" are different
                // identity namespaces inside the SAME physical native
                // store (`tables.zig`'s `openTable` opens every table at
                // `handle.embedded_path` when `owned_lite_backend != null`).
                // A coordinated write that only ever touches one such table
                // needs no cross-database two-phase decision: there is only
                // one participant and one physical commit domain, so the
                // single-store `commitCoordinated` path below already gives
                // the same crash semantics without `sql_commit.zig`'s
                // recovery-hint record, root coordinator-role transaction,
                // and extra per-participant recovery round trip (lite-
                // single-commit-write-path.md §3.3c). A write whose prepared
                // plan spans more than one table (e.g. an FK child insert's
                // own row plus the parent's `.attach` Reference bookkeeping)
                // still stays on this store: `commitCoordinatedFusedMultiTable`
                // below locks every participant table's `core.apply_mutex`
                // in ascending `table_id` order and folds the non-leader
                // participants' writes in as ride-along commits that share
                // the leader's one foreground fsync (§7.5's FK coordinator).
                // It only applies when exactly one table owns real row
                // writes and every other participant is pure integrity
                // bookkeeping with the leader's table_id the largest among
                // them (the lock-ordering direction this call can safely
                // drive without re-entering an already-locked table); any
                // other shape -- or a plain multi-database handle -- still
                // needs the general cross-database two-phase coordinator.
                if (self.handle) |handle| {
                    if (handle.owned_lite_backend != null and prepared.?.tables.len == 1 and std.mem.eql(u8, prepared.?.tables[0].table_name, self.table_name)) {
                        return self.commitCoordinated(temporary, prepared.?.tables[0], true);
                    }
                    if (handle.owned_lite_backend != null) {
                        if (eligibleForFusedMultiTable(prepared.?.tables)) |leader_index| {
                            if (self.commitCoordinatedFusedMultiTable(temporary, prepared.?.tables, leader_index) catch |err| blk: {
                                if (err == error.FusedMultiTableIneligible) break :blk null;
                                return err;
                            }) |outcome| return outcome;
                            // Ineligible after all (e.g. an inverted
                            // table_id order between leader and a
                            // follower): fall through to the general
                            // two-phase coordinator below, nothing was
                            // written by the attempt above.
                        }
                    }
                    return @import("sql_commit.zig").commit(handle, prepared.?.tables, &self.outcome_transaction_id);
                }
                if (prepared.?.tables.len != 1 or !std.mem.eql(u8, prepared.?.tables[0].table_name, self.table_name)) return error.UnsupportedSqlExecution;
                return self.commitCoordinated(temporary, prepared.?.tables[0], true);
            }
            // Classify by the batch's own state, not by error name: whether the
            // primary write became durable, and whether its publication was
            // left uncertain (reported as an unknown outcome).
            var primary_committed = false;
            // Named tables commit to their own database, which holds the marker.
            const receipt_table: ?[]const u8 = if (self.handle != null) self.table_name else null;
            // WS3: thread the writer-lane hook through so a SQL write's
            // connection-level locks release before this ticket's durability
            // wait, exactly like the direct `antfly_db_batch`/`antfly_db_batch_json`
            // writer exports already do (see the field comment on
            // `writer_lane_hook` above).
            @import("db.zig").trackedBatchWithWriterLaneHook(self.db, request, &primary_committed, receipt_table, self.writer_lane_hook) catch |err| {
                // A confirmed primary write wins: later uncertainty in derived
                // or control publication leaves it committed, not unknown.
                if (primary_committed) return if (err == error.EnrichmentWorkerFailed) .committed_repair_required else .committed_pending;
                if (outcomes.isUnknownOutcome(err)) return error.SqlMutationOutcomeUnknown;
                if (err == error.VersionConflict) return error.SqlWriteConflict;
                return outcomes.notApplied(err);
            };
            return .committed;
        }

        fn checkpoint(_: *anyopaque) !void {}

        pub fn repairAdmission(self: *Self) dependencies.api_relational_integrity_commit.RepairAdmission {
            return .{ .ptr = self, .eligible = repairEligible };
        }

        fn repairEligible(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, version: u32) !bool {
            const self: *Self = @ptrCast(@alignCast(ptr));
            var selected_adapter = try self.selected(name);
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const a = arena.allocator();
            const response = (try selected_adapter.db.lookup(a, "", .{ .relational_activation_json = "{}" })) orelse return false;
            const status = try record_reader.parseFromSliceLeaky(struct { schema_version: u32, state: dependencies.storage_db_relational_integrity_activation_contract.State, failure: []const u8 }, a, response.json, .{ .ignore_unknown_fields = true });
            if (status.schema_version != version) return error.PreparedGenerationChanged;
            return status.state == .invalid or (status.state == .validating and std.mem.eql(u8, status.failure, "ForeignKeyParentMissing"));
        }
    };
}
