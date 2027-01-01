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

//! Durable owner-local copy of one metadata-authenticated policy publication.
//! The bytes are installed only by a trusted metadata read-index callback and
//! committed with the table catalog through the data Raft state machine.
const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const policies = @import("../../system_catalog/policies.zig");
const settings = @import("../../system_catalog/settings.zig");
const setting_catalog = @import("../../sql/setting_catalog.zig");
const sql_catalog = @import("../../sql/catalog.zig");
const schema_mod = @import("../schema.zig");
const gate = @import("row_policy_gate.zig");
const role_authority = @import("../../usermgr/row_policy_authority.zig");

pub const key = "\x00\x00__metadata__:row_policy_bundle";
/// An immutable next generation installed while the previous active bundle
/// continues serving. The serving barrier verifies these exact bytes before
/// replacing the durable primary bundle.
pub const candidate_key = "\x00\x00__metadata__:row_policy_candidate";
/// A committed publication whose owner-local read/schema leases have not yet
/// drained. Its exact receipt identity is durable, but it is not an ACK until
/// finalization writes the phase-specific receipt key.
pub const pending_key = "\x00\x00__metadata__:row_policy_pending";
pub const max_bytes: usize = policies.max_install_snapshot_bytes;
pub const receipt_encoded_len: usize = 112;

/// One bounded index per commit, not a per-row linear search through its
/// predicates. Nondefault requirements need a signed SQL intent capability.
pub const MutationRequirements = struct {
    values: std.StringHashMapUnmanaged(role_authority.MutationRequirement) = .empty,
    sql: bool,
    prefix: ?[]const u8 = null,

    pub fn init(alloc: std.mem.Allocator, predicates: anytype, principal: *const role_authority.Payload, records: []const policies.Record) !MutationRequirements {
        var result: MutationRequirements = .{ .sql = principal.purpose.sqlMutation() };
        errdefer result.deinit(alloc);
        for (records) |record| {
            if (record.tenant_writer_version == 0) continue;
            if (record.tenant_writer_version != 1 or principal.purpose != .tenant_sql_v1 or result.prefix != null) return error.RowPolicyAuthenticationRequired;
            const range = try role_authority.tenant_scope.Range.init(alloc, principal.tenant_id orelse return error.RowPolicyAuthenticationRequired, null);
            alloc.free(range.to);
            result.prefix = range.from;
        }
        if (principal.purpose == .tenant_sql_v1 and result.prefix == null) return error.RowPolicyAuthenticationRequired;
        for (predicates) |predicate| {
            const requirement = predicate.row_policy_requirement;
            if (requirement == .native) continue;
            if (!result.sql) return error.RowPolicyAuthenticationRequired;
            const entry = try result.values.getOrPut(alloc, predicate.key);
            if (entry.found_existing) return error.RowPolicyAuthenticationRequired;
            entry.value_ptr.* = requirement;
        }
        return result;
    }
    pub fn deinit(self: *MutationRequirements, alloc: std.mem.Allocator) void {
        if (self.prefix) |prefix| alloc.free(prefix);
        self.values.deinit(alloc);
    }
    pub fn needsSelect(self: *const MutationRequirements) bool {
        var values = self.values.valueIterator();
        while (values.next()) |value| if (value.requiresSelect()) return true;
        return false;
    }
    pub fn forKey(self: *const MutationRequirements, key_bytes: []const u8) !role_authority.MutationRequirement {
        const intent = self.values.get(key_bytes) orelse return if (self.sql) error.RowPolicyAuthenticationRequired else .native;
        // Updates and deletes must find an existing RLS-visible row. They
        // may address legacy keys until the copy has drained the table.
        if (self.prefix) |prefix| if (intent.isInsert() and !role_authority.tenant_scope.Range.accepts(prefix, key_bytes)) return error.RowPolicyDenied;
        return intent;
    }
};

test "writer barrier refuses stale intents and scopes only new identities" {
    const a = std.testing.allocator;
    const records = [_]policies.Record{.{ .id = 1, .generation = 2, .table_id = 1, .schema_version = 1, .schema_digest = @splat(1), .name = "antfly_tenant_key", .commands = .{ .insert = true }, .roles = &.{"PUBLIC"}, .tenant_writer_version = 1 }};
    var p: role_authority.Payload = .{ .principal = "alice", .table_id = 1, .table = "docs", .database = "default", .access = .write, .roles = &.{}, .auth_revision = 1, .policy_generation = 2, .catalog_epoch = 1, .expires = 100, .tenant_id = "a" };
    const Predicate = struct { key: []const u8, row_policy_requirement: role_authority.MutationRequirement = .insert_select };
    const guards = [_]Predicate{ .{ .key = "t/YQ/ok" }, .{ .key = "t/Yg/foreign" }, .{ .key = "t/YQ/bad/suffix" }, .{ .key = "legacy" }, .{ .key = "old", .row_policy_requirement = .update_select } };
    try std.testing.expectError(error.RowPolicyAuthenticationRequired, MutationRequirements.init(a, &guards, &p, &records));
    p.purpose = .sql_write;
    try std.testing.expectError(error.RowPolicyAuthenticationRequired, MutationRequirements.init(a, &guards, &p, &records));
    p.purpose = .tenant_sql_v1;
    p.tenant_id = null;
    try std.testing.expectError(error.RowPolicyAuthenticationRequired, MutationRequirements.init(a, &guards, &p, &records));
    p.tenant_id = "a";
    var req = try MutationRequirements.init(a, &guards, &p, &records);
    defer req.deinit(a);
    try std.testing.expect((try req.forKey("t/YQ/ok")).isInsert());
    try std.testing.expect((try req.forKey("old")).isUpdate());
    for (guards[1..4]) |guard| try std.testing.expectError(error.RowPolicyDenied, req.forKey(guard.key));
    try std.testing.expectError(error.RowPolicyAuthenticationRequired, req.forKey("unguarded"));
}

/// Exact owner-local durable evidence returned only after the bundle,
/// catalog phase and Raft applied marker have committed in one transaction.
pub const Receipt = struct {
    table_id: u64,
    generation: u64,
    catalog_epoch: u64,
    phase: policies.Publication.Phase,
    applied_term: u64,
    applied_index: u64,
    bundle_digest: [32]u8,
    descriptor_digest: [32]u8,

    pub fn key(self: @This(), buffer: *[128]u8) ![]const u8 {
        return std.fmt.bufPrint(buffer, "\x00\x00__metadata__:row_policy_receipt:{d}:{s}", .{ self.generation, @tagName(self.phase) });
    }

    /// Repeated publication can advance its Raft position. Every other
    /// field, including both digests, must still describe the same cut.
    pub fn covers(self: @This(), expected: @This()) bool {
        if (self.applied_index < expected.applied_index or self.applied_term < expected.applied_term or
            (self.applied_index == expected.applied_index and self.applied_term != expected.applied_term)) return false;
        var comparable = expected;
        comparable.applied_term = self.applied_term;
        comparable.applied_index = self.applied_index;
        return std.meta.eql(comparable, self);
    }

    pub fn encode(self: @This()) [receipt_encoded_len]u8 {
        var out: [receipt_encoded_len]u8 = @splat(0);
        @memcpy(out[0..4], "ARPR");
        std.mem.writeInt(u64, out[4..12], self.table_id, .little);
        std.mem.writeInt(u64, out[12..20], self.generation, .little);
        std.mem.writeInt(u64, out[20..28], self.catalog_epoch, .little);
        out[28] = @backingInt(self.phase);
        std.mem.writeInt(u64, out[32..40], self.applied_term, .little);
        std.mem.writeInt(u64, out[40..48], self.applied_index, .little);
        @memcpy(out[48..80], &self.bundle_digest);
        @memcpy(out[80..112], &self.descriptor_digest);
        return out;
    }

    pub fn decode(bytes: []const u8) !@This() {
        if (bytes.len != receipt_encoded_len or !std.mem.eql(u8, bytes[0..4], "ARPR") or
            !std.mem.allEqual(u8, bytes[29..32], 0)) return error.InvalidRowPolicyReceipt;
        const phase = std.enums.fromInt(policies.Publication.Phase, bytes[28]) orelse return error.InvalidRowPolicyReceipt;
        const result: @This() = .{
            .table_id = std.mem.readInt(u64, bytes[4..12], .little),
            .generation = std.mem.readInt(u64, bytes[12..20], .little),
            .catalog_epoch = std.mem.readInt(u64, bytes[20..28], .little),
            .phase = phase,
            .applied_term = std.mem.readInt(u64, bytes[32..40], .little),
            .applied_index = std.mem.readInt(u64, bytes[40..48], .little),
            .bundle_digest = bytes[48..80].*,
            .descriptor_digest = bytes[80..112].*,
        };
        if (result.table_id == 0 or result.generation == 0 or result.catalog_epoch == 0 or
            result.applied_term == 0 or result.applied_index == 0)
            return error.InvalidRowPolicyReceipt;
        return result;
    }
};

/// One immutable, cursor-owned evaluation state. The owner admission lease
/// outlives it, keeping the source bundle alive while these predicate pointers
/// are used. Row scratch is retained and reset rather than allocated per row.
/// One genuine historical schema lease per old-image decode. The caller's
/// pinned logical view and the AROW's physical header remain distinct.
pub const PhysicalRow = struct {
    retained: ?@import("schema_registry.zig").SchemaView,
    row: @import("algebraic/relational_row_codec.zig").OrdinalRowView,

    pub fn init(core: anytype, logical: @import("schema_registry.zig").SchemaView, bytes: []const u8) !PhysicalRow {
        const codec = @import("algebraic/relational_row_codec.zig");
        const version = try codec.rowSchemaVersion(bytes);
        var retained: ?@import("schema_registry.zig").SchemaView = if (version == logical.version()) null else (try core.acquireSchemaVersionView(version)) orelse return error.UnknownSchemaVersion;
        errdefer if (retained) |*view| view.release();
        const physical = retained orelse logical;
        const row = if (core.store.valuesAreAuthenticated())
            try codec.ordinalRowViewTrusted(bytes, physical.tableSchema().*, physical.physicalLayout())
        else
            try codec.ordinalRowViewSelective(bytes, physical.tableSchema().*, physical.physicalLayout());
        return .{ .retained = retained, .row = row };
    }

    pub fn deinit(self: *PhysicalRow) void {
        if (self.retained) |*view| view.release();
        self.* = undefined;
    }
};

/// The ordinary batch and transaction paths must agree on the branch
/// selected for an upsert and on the SELECT requirement for returned rows.
pub fn requireDocumentMutation(old: ?[]const u8, new: ?[]const u8, insert: *ReadEvaluation, update_old: *ReadEvaluation, update_new: *ReadEvaluation, delete: *ReadEvaluation, read: ?*ReadEvaluation) !void {
    if (old) |bytes| {
        if (!try (if (new == null) delete else update_old).permitsDocument(bytes)) return error.RowPolicyDenied;
        if (read) |check| if (!try check.permitsDocument(bytes)) return error.RowPolicyDenied;
    }
    if (new) |bytes| {
        if (!try (if (old == null) insert else update_new).permitsDocument(bytes)) return error.RowPolicyDenied;
        if (read) |check| if (!try check.permitsDocument(bytes)) return error.RowPolicyDenied;
    }
}

pub const ReadEvaluation = struct {
    alloc: std.mem.Allocator,
    identity_projection: gate.IdentityProjection,
    setting_view: setting_catalog.View,
    policy_view: policies.View,
    evaluator: policies.Evaluator,
    scratch: gate.EvaluationScratch,
    conjunction: ?*ReadEvaluation = null,
    document_fields: ?[]const []const u8 = null,

    pub fn permitsDocument(self: *@This(), bytes: []const u8) !bool {
        if (self.document_fields == null) return error.RowPolicyCatalogChanged;
        _ = self.scratch.arena.reset(.retain_capacity);
        const a = self.scratch.arena.allocator();
        const value = std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .parse_numbers = false, .duplicate_field_behavior = .@"error" }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            // A deterministic denial can be replayed without stalling Raft.
            else => return false,
        };
        return self.permitsDocumentValue(a, value);
    }

    pub fn permitsDocumentValue(self: *@This(), a: std.mem.Allocator, root: std.json.Value) !bool {
        const fields = self.document_fields orelse return error.RowPolicyCatalogChanged;
        if (root != .object) return false;
        for (self.evaluator.required_columns) |i| {
            const value = root.object.get(fields[i]) orelse return false;
            if (value != .string) return false;
            self.scratch.cells[i] = .json(value);
        }
        if (!try self.evaluator.permitsWithScratch(a, self.scratch.cells)) return false;
        return if (self.conjunction) |other| other.permitsDocumentValue(a, root) else true;
    }

    pub fn deinit(self: *@This()) void {
        if (self.conjunction) |other| other.deinit();
        self.scratch.deinit();
        self.evaluator.deinit();
        self.policy_view.deinit();
        self.setting_view.deinit();
        self.alloc.destroy(self);
    }

    pub fn permits(self: *@This(), row: @import("algebraic/relational_row_codec.zig").OrdinalRowView) !bool {
        if (self.document_fields != null) return error.RowPolicyCatalogChanged;
        if (!try self.scratch.permitsProjected(row, &self.identity_projection)) return false;
        return if (self.conjunction) |other| other.permits(row) else true;
    }
};

fn documentFields(schema: schema_mod.TableSchema, records: []const policies.Record) !?[]const []const u8 {
    if (schema.storage_mode != .document) return null;
    if (records.len == 0) return &.{};
    const fields = records[0].document_fields orelse return error.RowPolicyCatalogChanged;
    for (records[1..]) |record| {
        const other = record.document_fields orelse return error.RowPolicyCatalogChanged;
        if (fields.len != other.len) return error.RowPolicyCatalogChanged;
        for (fields, other) |left, right| if (!std.mem.eql(u8, left, right)) return error.RowPolicyCatalogChanged;
    }
    return fields;
}

fn policyColumns(a: std.mem.Allocator, schema: schema_mod.TableSchema, fields: ?[]const []const u8) ![]const sql_catalog.Column {
    const names = fields orelse return sql_catalog.relationalColumnsLeaky(a, schema);
    const columns = try a.alloc(sql_catalog.Column, names.len);
    for (names, columns, 0..) |name, *column, i| {
        column.* = .{ .name = name, .path = name, .type = .string, .document_path = names[i..][0..1] };
    }
    return columns;
}

pub const Installed = struct {
    alloc: std.mem.Allocator,
    parsed: std.json.Parsed(policies.InstallSnapshot),

    pub fn init(alloc: std.mem.Allocator, bytes: []const u8, table_id: u64, schema: schema_mod.TableSchema) !Installed {
        if (bytes.len == 0 or bytes.len > max_bytes) return error.InvalidRowPolicyBundle;
        var parsed = record_reader.parseFromSlice(policies.InstallSnapshot, alloc, bytes, .{ .allocate = .alloc_always, .ignore_unknown_fields = false }) catch return error.InvalidRowPolicyBundle;
        errdefer parsed.deinit();
        const bundle = parsed.value;
        try bundle.validateShape();
        if (bundle.table_id != table_id or
            bundle.schema_version != schema.version) return error.RowPolicyCatalogChanged;
        const encoded = try schema_mod.serializeSchema(alloc, schema);
        defer alloc.free(encoded);
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(encoded, &digest, .{});
        if (!std.mem.eql(u8, &digest, &bundle.schema_digest)) return error.RowPolicyCatalogChanged;

        // Use the query binder's complete native domain, not a second coarse
        // type mapping that rejects tables containing arrays/exact numerics.
        var column_region = std.heap.ArenaAllocator.init(alloc);
        defer column_region.deinit();
        const fields = try documentFields(schema, bundle.records);
        const columns = try policyColumns(column_region.allocator(), schema, fields);
        const table: sql_catalog.Table = .{ .id = table_id, .physical_name = "", .schema_version = schema.version, .storage_mode = if (fields != null) .document else .relational, .columns = columns };
        const SettingOwner = struct {
            fn load(ptr: *anyopaque, arena: std.mem.Allocator, scope: settings.Scope) !settings.Snapshot {
                const installed: *Installed = @ptrCast(@alignCast(ptr));
                const definitions = try arena.alloc(settings.Definition, installed.parsed.value.settings.len);
                for (installed.parsed.value.settings, definitions) |record, *definition| definition.* = record.effective(scope.principal, scope.database);
                return .{ .scope = scope, .epoch = installed.parsed.value.catalog_epoch, .definitions = definitions };
            }
        };
        var result: Installed = .{ .alloc = alloc, .parsed = parsed };
        // Validate typed DAGs and every referenced setting identity using an
        // arbitrary scope: definition IDs/generations and policy-sensitive
        // bits are invariant across principal-specific defaults.
        var setting_view = try setting_catalog.View.capture(alloc, .{ .ptr = &result, .load = SettingOwner.load }, .{ .principal = "__install__", .database = "__install__" }, &.{});
        defer setting_view.deinit();
        for (result.parsed.value.records) |record| try record.validate(table, digest, &setting_view);
        return result;
    }

    pub fn deinit(self: *Installed) void {
        self.parsed.deinit();
        self.* = undefined;
    }

    pub fn matchesCatalog(self: *const Installed, catalog: @import("table_catalog.zig").Catalog) bool {
        const value = self.parsed.value;
        const phase_matches = switch (catalog.row_policy_phase) {
            .disabled => value.phase == .disabled,
            .preparing => value.phase == .pending_install or value.phase == .pending_disable or value.phase == .serving_disable,
            .active => value.phase == .serving_install or value.phase == .active,
        };
        return value.policy_generation == catalog.row_policy_generation and
            value.catalog_epoch == catalog.row_policy_catalog_epoch and
            value.schema_version == catalog.active_schema_version and
            phase_matches;
    }

    pub fn captureEvaluation(self: *const Installed, alloc: std.mem.Allocator, schema: schema_mod.TableSchema, principal: *const role_authority.Payload, action: policies.Evaluator.Action) !*ReadEvaluation {
        var layout = try @import("algebraic/relational_row_codec.zig").PhysicalLayout.init(alloc, schema);
        defer layout.deinit();
        return self.captureEvaluationUsingLayout(alloc, schema, &layout, principal, action);
    }

    pub fn captureEvaluationAtSchemaView(self: *const Installed, alloc: std.mem.Allocator, logical: @import("schema_registry.zig").SchemaView, principal: *const role_authority.Payload, action: policies.Evaluator.Action) !*ReadEvaluation {
        return self.captureEvaluationUsingLayout(alloc, logical.tableSchema().*, logical.physicalLayout(), principal, action);
    }

    fn captureEvaluationUsingLayout(self: *const Installed, alloc: std.mem.Allocator, schema: schema_mod.TableSchema, layout: *const @import("algebraic/relational_row_codec.zig").PhysicalLayout, principal: *const role_authority.Payload, action: policies.Evaluator.Action) !*ReadEvaluation {
        if (principal.policy_principal != null and (principal.access != .read or action != .select)) return error.RowPolicyAuthenticationRequired;
        const bundle = self.parsed.value;
        if ((bundle.phase != .serving_install and bundle.phase != .active) or bundle.table_id != principal.table_id or
            bundle.policy_generation != principal.policy_generation or bundle.catalog_epoch != principal.catalog_epoch or
            schema.version != bundle.schema_version) return error.RowPolicyCatalogChanged;
        const result = try alloc.create(ReadEvaluation);
        errdefer alloc.destroy(result);
        result.alloc = alloc;
        result.identity_projection = try gate.IdentityProjection.fromLayout(schema.version, schema.relational_columns.len, layout, bundle.schema_version, bundle.schema_digest);
        result.conjunction = null;
        const SettingOwner = struct {
            fn load(ptr: *anyopaque, arena: std.mem.Allocator, scope: settings.Scope) !settings.Snapshot {
                const installed: *const Installed = @ptrCast(@alignCast(ptr));
                const definitions = try arena.alloc(settings.Definition, installed.parsed.value.settings.len);
                for (installed.parsed.value.settings, definitions) |record, *definition| definition.* = record.effective(scope.principal, scope.database);
                return .{ .scope = scope, .epoch = installed.parsed.value.catalog_epoch, .definitions = definitions };
            }
        };
        result.setting_view = try setting_catalog.View.capture(alloc, .{ .ptr = @constCast(self), .load = SettingOwner.load }, .{ .principal = principal.setting_principal orelse principal.principal, .database = principal.database }, &.{});
        errdefer result.setting_view.deinit();
        try result.setting_view.pinSqlUser(principal.principal);
        try result.setting_view.pinPolicyTenant(principal.tenant_id);
        var column_region = std.heap.ArenaAllocator.init(alloc);
        defer column_region.deinit();
        const fields = try documentFields(schema, bundle.records);
        const columns = try policyColumns(column_region.allocator(), schema, fields);
        const PolicyOwner = struct {
            fn load(ptr: *anyopaque, _: std.mem.Allocator, table_id: u64, principal_name: []const u8, database: []const u8) !policies.Snapshot {
                const installed: *const Installed = @ptrCast(@alignCast(ptr));
                const value = installed.parsed.value;
                if (table_id != value.table_id) return error.RowPolicyCatalogChanged;
                return .{
                    .table_id = table_id,
                    .schema_version = value.schema_version,
                    .schema_digest = value.schema_digest,
                    .policy_generation = value.policy_generation,
                    .catalog_epoch = value.catalog_epoch,
                    .principal = principal_name,
                    .database = database,
                    .records = value.records,
                };
            }
        };
        const table: sql_catalog.Table = .{ .id = bundle.table_id, .physical_name = "", .schema_version = schema.version, .storage_mode = if (fields != null) .document else .relational, .columns = columns };
        result.document_fields = fields;
        result.policy_view = try policies.View.capture(alloc, .{ .ptr = @constCast(self), .load = PolicyOwner.load }, table, bundle.schema_digest, &result.setting_view);
        errdefer result.policy_view.deinit();
        result.evaluator = try policies.Evaluator.initForAuthenticatedPrincipal(alloc, &result.policy_view, &result.setting_view, action, principal.policy_principal orelse principal.principal, principal.roles);
        errdefer result.evaluator.deinit();
        result.scratch = try gate.EvaluationScratch.init(alloc, &result.evaluator);
        return result;
    }

    pub fn captureReadEvaluation(self: *const Installed, alloc: std.mem.Allocator, schema: schema_mod.TableSchema, principal: *const role_authority.Payload) !*ReadEvaluation {
        var layout = try @import("algebraic/relational_row_codec.zig").PhysicalLayout.init(alloc, schema);
        defer layout.deinit();
        return self.captureReadEvaluationUsingLayout(alloc, schema, &layout, principal);
    }

    pub fn captureReadEvaluationAtSchemaView(self: *const Installed, alloc: std.mem.Allocator, logical: @import("schema_registry.zig").SchemaView, principal: *const role_authority.Payload) !*ReadEvaluation {
        return self.captureReadEvaluationUsingLayout(alloc, logical.tableSchema().*, logical.physicalLayout(), principal);
    }

    fn captureReadEvaluationUsingLayout(self: *const Installed, alloc: std.mem.Allocator, schema: schema_mod.TableSchema, layout: *const @import("algebraic/relational_row_codec.zig").PhysicalLayout, principal: *const role_authority.Payload) !*ReadEvaluation {
        if (principal.access != .read) return error.RowPolicyAuthenticationRequired;
        const action: policies.Evaluator.Action = switch (principal.purpose) {
            .ordinary, .normalize_select => .select,
            .update, .update_select => .update_old,
            .delete, .delete_select => .delete,
            .normalize, .integrity, .sql_write, .tenant_sql_v1 => return error.RowPolicyAuthenticationRequired,
        };
        const evaluation = try self.captureEvaluationUsingLayout(alloc, schema, layout, principal, action);
        errdefer evaluation.deinit();
        if (principal.purpose == .update_select or principal.purpose == .delete_select)
            evaluation.conjunction = try self.captureEvaluationUsingLayout(alloc, schema, layout, principal, .select);
        return evaluation;
    }
};

pub fn load(alloc: std.mem.Allocator, store: anytype, table_id: u64, schema: schema_mod.TableSchema) !?Installed {
    const bytes = store.get(alloc, key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    defer alloc.free(bytes);
    errdefer std.log.debug("policy bundle validation failed table={d} schema={d}", .{ table_id, schema.version });
    return try Installed.init(alloc, bytes, table_id, schema);
}

test "row-policy bundle validates exact schema identity and durable catalog phase" {
    const alloc = std.testing.allocator;
    const schema: schema_mod.TableSchema = .{ .version = 2, .storage_mode = .relational };
    const schema_bytes = try schema_mod.serializeSchema(alloc, schema);
    defer alloc.free(schema_bytes);
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(schema_bytes, &digest, .{});
    const bytes = try std.json.Stringify.valueAlloc(alloc, policies.InstallSnapshot{
        .table_id = 7,
        .schema_version = 2,
        .schema_digest = digest,
        .policy_generation = 3,
        .catalog_epoch = 5,
        .phase = .disabled,
        .records = &.{},
        .settings = &.{},
    }, .{});
    defer alloc.free(bytes);
    var installed = try Installed.init(alloc, bytes, 7, schema);
    defer installed.deinit();
    try std.testing.expect(installed.matchesCatalog(.{
        .storage_mode = .relational,
        .active_schema_version = 2,
        .row_policy_phase = .disabled,
        .row_policy_generation = 3,
        .row_policy_catalog_epoch = 5,
    }));
    try std.testing.expectError(error.RowPolicyCatalogChanged, Installed.init(alloc, bytes, 8, schema));
    try std.testing.expectError(error.RowPolicyCatalogChanged, Installed.init(alloc, bytes, 7, .{ .version = 3, .storage_mode = .relational }));
    try std.testing.expectError(error.InvalidRowPolicyBundle, Installed.init(alloc, "{}", 7, schema));
}

test "row-policy receipt preserves exact Raft and bundle identity" {
    const receipt: Receipt = .{
        .table_id = 7,
        .generation = 11,
        .catalog_epoch = 13,
        .phase = .pending_install,
        .applied_term = 17,
        .applied_index = 19,
        .bundle_digest = @splat(0xab),
        .descriptor_digest = @splat(0xcd),
    };
    const encoded = receipt.encode();
    try std.testing.expectEqualDeep(receipt, try Receipt.decode(&encoded));
    var key_buf: [128]u8 = undefined;
    try std.testing.expect(std.mem.indexOf(u8, try receipt.key(&key_buf), "11:pending_install") != null);
    var corrupt = encoded;
    corrupt[29] = 1;
    try std.testing.expectError(error.InvalidRowPolicyReceipt, Receipt.decode(&corrupt));
}

test "installed view policy selects owner roles but evaluates caller settings" {
    const a = std.testing.allocator;
    const schema: schema_mod.TableSchema = .{ .version = 2, .storage_mode = .relational, .relational_columns = &.{
        .{ .name = "amount", .path = "amount", .column_type = .numeric, .sql_element_type = .numeric },
        .{ .name = "tags", .path = "tags", .column_type = .sql_array, .sql_element_type = .text },
    } };
    const row = [_]@import("../../sql/scalar.zig").Datum{ .{}, .{} };
    const schema_bytes = try schema_mod.serializeSchema(a, schema);
    defer a.free(schema_bytes);
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(schema_bytes, &digest, .{});
    const using: policies.Predicate = .{ .instructions = &.{
        .{ .type = .{ .kind = .string }, .operation = .{ .call = .{ .function = .current_setting, .args = &.{}, .setting_identity = .{ .id = 1, .generation = 1 } } } },
        .{ .type = .{ .kind = .string }, .operation = .{ .literal = .{ .string = "allow" } } },
        .{ .type = .{ .kind = .boolean }, .operation = .{ .binary = .{ .op = .eq, .left = 0, .right = 1 } } },
        .{ .type = .{ .kind = .string }, .operation = .{ .call = .{ .function = .@"$current_user", .args = &.{} } } },
        .{ .type = .{ .kind = .string }, .operation = .{ .literal = .{ .string = "caller" } } },
        .{ .type = .{ .kind = .boolean }, .operation = .{ .binary = .{ .op = .eq, .left = 3, .right = 4 } } },
        .{ .type = .{ .kind = .boolean }, .operation = .{ .binary = .{ .op = .@"and", .left = 2, .right = 5 } } },
    }, .root = 6 };
    const bytes = try std.json.Stringify.valueAlloc(a, policies.InstallSnapshot{
        .table_id = 7,
        .schema_version = 2,
        .schema_digest = digest,
        .policy_generation = 3,
        .catalog_epoch = 5,
        .phase = .active,
        .records = &.{.{
            .id = 1,
            .generation = 1,
            .table_id = 7,
            .schema_version = 2,
            .schema_digest = digest,
            .name = "view_owner_policy",
            .commands = .{ .select = true },
            .roles = &.{"owner"},
            .using = using,
        }},
        .settings = &.{.{
            .identity = .{ .id = 1, .generation = 1 },
            .name = "app.visibility",
            .kind = .string,
            .policy_sensitive = true,
            .default = .{ .string = "deny" },
            .role_defaults = &.{
                .{ .database = "main", .principal = "caller", .value = .{ .string = "allow" } },
                .{ .database = "main", .principal = "api-key:allowed", .value = .{ .string = "allow" } },
                .{ .database = "main", .principal = "api-key:denied", .value = .{ .string = "deny" } },
            },
        }},
    }, .{});
    defer a.free(bytes);
    var installed = try Installed.init(a, bytes, 7, schema);
    defer installed.deinit();
    var principal: role_authority.Payload = .{
        .principal = "caller",
        .policy_principal = "owner",
        .roles = &.{},
        .auth_revision = 1,
        .table_id = 7,
        .table = "rows",
        .database = "main",
        .policy_generation = 3,
        .catalog_epoch = 5,
        .access = .read,
        .expires = 100,
    };
    {
        var evaluation = try installed.captureReadEvaluation(a, schema, &principal);
        defer evaluation.deinit();
        try std.testing.expect(try evaluation.evaluator.permits(a, &row));
        try std.testing.expectEqualStrings("caller", evaluation.setting_view.scope.principal);
    }
    principal.setting_principal = "api-key:allowed";
    {
        var evaluation = try installed.captureReadEvaluation(a, schema, &principal);
        defer evaluation.deinit();
        try std.testing.expect(try evaluation.evaluator.permits(a, &row));
        try std.testing.expectEqualStrings("api-key:allowed", evaluation.setting_view.scope.principal);
        try std.testing.expectEqualStrings("caller", evaluation.setting_view.sql_user.?);
    }
    principal.setting_principal = "api-key:denied";
    {
        var evaluation = try installed.captureReadEvaluation(a, schema, &principal);
        defer evaluation.deinit();
        try std.testing.expect(!try evaluation.evaluator.permits(a, &row));
    }
    principal.setting_principal = null;
    principal.policy_principal = null;
    {
        var evaluation = try installed.captureReadEvaluation(a, schema, &principal);
        defer evaluation.deinit();
        try std.testing.expect(!try evaluation.evaluator.permits(a, &row));
    }
    principal.policy_principal = "owner";
    principal.principal = "owner";
    {
        var evaluation = try installed.captureReadEvaluation(a, schema, &principal);
        defer evaluation.deinit();
        try std.testing.expect(!try evaluation.evaluator.permits(a, &row));
    }
    try std.testing.expectError(error.RowPolicyAuthenticationRequired, installed.captureEvaluation(a, schema, &principal, .insert));
}

test "installed row policy applies USING to old images and WITH CHECK to new images" {
    const alloc = std.testing.allocator;
    const schema: schema_mod.TableSchema = .{ .version = 2, .storage_mode = .relational };
    const schema_bytes = try schema_mod.serializeSchema(alloc, schema);
    defer alloc.free(schema_bytes);
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(schema_bytes, &digest, .{});
    const allow: policies.Predicate = .{ .instructions = &.{
        .{ .type = .{ .kind = .boolean }, .operation = .{ .literal = .{ .bool = true } } },
    }, .root = 0 };
    const deny: policies.Predicate = .{ .instructions = &.{
        .{ .type = .{ .kind = .boolean }, .operation = .{ .literal = .{ .bool = false } } },
    }, .root = 0 };
    const record: policies.Record = .{
        .id = 1,
        .generation = 1,
        .table_id = 7,
        .schema_version = 2,
        .schema_digest = digest,
        .name = "old_visible_new_denied",
        .commands = .{ .select = true, .insert = true, .update = true, .delete = true },
        .roles = &.{"PUBLIC"},
        .using = allow,
        .with_check = deny,
    };
    const bytes = try std.json.Stringify.valueAlloc(alloc, policies.InstallSnapshot{
        .table_id = 7,
        .schema_version = 2,
        .schema_digest = digest,
        .policy_generation = 3,
        .catalog_epoch = 5,
        .phase = .active,
        .records = &.{record},
        .settings = &.{},
    }, .{});
    defer alloc.free(bytes);
    var installed = try Installed.init(alloc, bytes, 7, schema);
    defer installed.deinit();
    const principal: role_authority.Payload = .{
        .principal = "alice",
        .roles = &.{},
        .auth_revision = 1,
        .table_id = 7,
        .table = "table:7",
        .database = "main",
        .policy_generation = 3,
        .catalog_epoch = 5,
        .access = .write,
        .expires = 100,
    };
    for ([_]struct { action: policies.Evaluator.Action, permitted: bool }{
        .{ .action = .select, .permitted = true },
        .{ .action = .insert, .permitted = false },
        .{ .action = .update_old, .permitted = true },
        .{ .action = .update_new, .permitted = false },
        .{ .action = .delete, .permitted = true },
    }) |case| {
        var evaluation = try installed.captureEvaluation(alloc, schema, &principal, case.action);
        defer evaluation.deinit();
        try std.testing.expectEqual(case.permitted, try evaluation.evaluator.permits(alloc, &.{}));
    }
}

test "row-policy coupled schema identity projection preserves headers and rejects warmed same-version layout aliases" {
    const a = std.testing.allocator;
    const codec = @import("algebraic/relational_row_codec.zig");
    const columns = [_]schema_mod.RelationalColumn{
        .{ .name = "id", .path = "id", .column_type = .string },
        .{ .name = "n", .path = "n", .column_type = .integer },
    };
    const physical: schema_mod.TableSchema = .{ .version = 1, .storage_mode = .relational, .relational_columns = &columns };
    var logical = physical;
    logical.version = 2;
    var old_layout = try codec.PhysicalLayout.init(a, physical);
    defer old_layout.deinit();
    var logical_layout = try codec.PhysicalLayout.init(a, logical);
    defer logical_layout.deinit();
    try std.testing.expectEqualSlices(u8, &old_layout.identity_layout_digest, &logical_layout.identity_layout_digest);
    try std.testing.expect(!std.mem.eql(u8, &old_layout.schema_digest, &logical_layout.schema_digest));
    const bundle = try std.json.Stringify.valueAlloc(a, policies.InstallSnapshot{ .table_id = 7, .schema_version = 2, .schema_digest = logical_layout.schema_digest, .policy_generation = 2, .catalog_epoch = 3, .phase = .active, .records = &.{}, .settings = &.{} }, .{});
    defer a.free(bundle);
    var installed = try Installed.init(a, bundle, 7, logical);
    defer installed.deinit();
    const principal: role_authority.Payload = .{ .principal = "alice", .roles = &.{"PUBLIC"}, .auth_revision = 1, .table_id = 7, .table = "rows", .database = "main", .policy_generation = 2, .catalog_epoch = 3, .access = .read, .expires = 100 };
    var evaluation = try installed.captureReadEvaluation(a, logical, &principal);
    defer evaluation.deinit();
    const values = [_]codec.Cell{
        .{ .ordinal = 0, .path = "id", .value_type = .bytes_val, .value = .{ .bytes_val = "visible" } },
        .{ .ordinal = 1, .path = "n", .value_type = .i64_val, .value = .{ .i64_val = 9 } },
    };
    const bytes = try codec.serializeOrdinal(a, 1, &columns, &values, @splat(0));
    defer a.free(bytes);
    const original = try a.dupe(u8, bytes);
    defer a.free(original);
    const row = try codec.ordinalRowViewTrusted(bytes, physical, &old_layout);
    // Default deny still denies. The explicit identity proof authorizes only
    // decoding/evaluation; it cannot turn an absent policy into row access.
    try std.testing.expect(!try evaluation.permits(row));
    try std.testing.expectError(error.RowPolicyCatalogChanged, evaluation.scratch.permits(row));
    try std.testing.expectEqual(@as(u32, 1), try codec.rowSchemaVersion(bytes));
    try std.testing.expectEqualSlices(u8, original, bytes);
    inline for (.{ false, true }) |reorder| {
        const changed = if (reorder)
            [_]schema_mod.RelationalColumn{ columns[1], columns[0] }
        else
            [_]schema_mod.RelationalColumn{ .{ .name = "id", .path = "id", .column_type = .integer }, columns[1] };
        var wrong = physical;
        wrong.relational_columns = &changed;
        var wrong_layout = try codec.PhysicalLayout.init(a, wrong);
        defer wrong_layout.deinit();
        const wrong_cells = if (reorder)
            [_]codec.Cell{ .{ .ordinal = 0, .path = "n", .value_type = .i64_val, .value = .{ .i64_val = 9 } }, .{ .ordinal = 1, .path = "id", .value_type = .bytes_val, .value = .{ .bytes_val = "visible" } } }
        else
            [_]codec.Cell{ .{ .ordinal = 0, .path = "id", .value_type = .i64_val, .value = .{ .i64_val = 7 } }, values[1] };
        const bad = try codec.serializeOrdinal(a, 1, &changed, &wrong_cells, @splat(0));
        defer a.free(bad);
        const wrong_row = try codec.ordinalRowViewTrusted(bad, wrong, &wrong_layout);
        try std.testing.expectError(error.RowPolicyCatalogChanged, evaluation.permits(wrong_row));
        wrong.version = 2;
        try std.testing.expectError(error.RowPolicyCatalogChanged, installed.captureReadEvaluation(a, wrong, &principal));
    }
    var future = logical;
    future.version = 3;
    try std.testing.expectError(error.RowPolicyCatalogChanged, installed.captureReadEvaluation(a, future, &principal));
}

test "installed view policy selects owner roles with signed tenant on document images" {
    const a = std.testing.allocator;
    const schema: schema_mod.TableSchema = .{ .version = 2, .storage_mode = .document };
    const schema_bytes = try schema_mod.serializeSchema(a, schema);
    defer a.free(schema_bytes);
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(schema_bytes, &digest, .{});
    const guard: policies.Predicate = .{ .instructions = &.{
        .{ .type = .{ .kind = .string }, .operation = .{ .column = 1 } },
        .{ .type = .{ .kind = .string }, .operation = .{ .call = .{ .function = .auth_attribute, .args = &.{} } } },
        .{ .type = .{ .kind = .boolean }, .operation = .{ .binary = .{ .op = .eq, .left = 0, .right = 1 } } },
    }, .root = 2 };
    const allow: policies.Predicate = .{ .instructions = &.{.{ .type = .{ .kind = .boolean }, .operation = .{ .literal = .{ .bool = true } } }}, .root = 0 };
    const grant: policies.Record = .{
        .id = 1,
        .generation = 1,
        .table_id = 7,
        .schema_version = 2,
        .schema_digest = digest,
        .name = "app_access",
        .commands = .{ .select = true, .insert = true, .update = true, .delete = true },
        .roles = &.{"app"},
        .using = allow,
        .with_check = allow,
        .document_fields = &.{ "", "tenant_id" },
    };
    var boundary = grant;
    boundary.id = 2;
    boundary.name = "tenant_boundary";
    boundary.permissive = false;
    boundary.roles = &.{"PUBLIC"};
    boundary.using = guard;
    boundary.with_check = guard;
    try std.testing.expect(boundary.isTenantBoundary(1, true));
    try std.testing.expect(!boundary.isTenantBoundary(0, true));
    try std.testing.expect(!boundary.isTenantBoundary(1, false));
    var invalid = boundary;
    invalid.permissive = true;
    try std.testing.expect(!invalid.isTenantBoundary(1, true));
    invalid = boundary;
    invalid.roles = &.{"app"};
    try std.testing.expect(!invalid.isTenantBoundary(1, true));
    invalid = boundary;
    invalid.with_check = allow;
    try std.testing.expect(!invalid.isTenantBoundary(1, true));
    const bytes = try std.json.Stringify.valueAlloc(a, policies.InstallSnapshot{
        .table_id = 7,
        .schema_version = 2,
        .schema_digest = digest,
        .policy_generation = 3,
        .catalog_epoch = 5,
        .phase = .active,
        .records = &.{ grant, boundary },
        .settings = &.{},
    }, .{});
    defer a.free(bytes);
    var installed = try Installed.init(a, bytes, 7, schema);
    defer installed.deinit();
    var caller: role_authority.Payload = .{
        .principal = "caller",
        .roles = &.{"app"},
        .auth_revision = 1,
        .table_id = 7,
        .table = "rows",
        .database = "main",
        .policy_generation = 3,
        .catalog_epoch = 5,
        .access = .read,
        .expires = 100,
    };
    try std.testing.expectError(error.RowPolicyAuthenticationRequired, installed.captureReadEvaluation(a, schema, &caller));
    caller.tenant_id = "a";
    const read = try installed.captureReadEvaluation(a, schema, &caller);
    defer read.deinit();
    const own = "{\"tenant_id\":\"a\"}";
    const foreign = "{\"tenant_id\":\"b\"}";
    try std.testing.expect(try read.permitsDocument(own));
    for ([_][]const u8{ foreign, "{}", "{\"tenant_id\":null}", "{\"tenant_id\":1}", "{\"tenant_id\":[\"a\"]}" }) |bad|
        try std.testing.expect(!try read.permitsDocument(bad));
    try std.testing.expect(!try read.permitsDocument("{\"tenant_id\":\"a\",\"tenant_id\":\"b\"}"));
    caller.access = .write;
    const insert = try installed.captureEvaluation(a, schema, &caller, .insert);
    defer insert.deinit();
    const before = try installed.captureEvaluation(a, schema, &caller, .update_old);
    defer before.deinit();
    const after = try installed.captureEvaluation(a, schema, &caller, .update_new);
    defer after.deinit();
    const delete = try installed.captureEvaluation(a, schema, &caller, .delete);
    defer delete.deinit();
    try requireDocumentMutation(null, own, insert, before, after, delete, read);
    try requireDocumentMutation(own, own, insert, before, after, delete, null);
    try requireDocumentMutation(own, null, insert, before, after, delete, null);
    try std.testing.expectError(error.RowPolicyDenied, requireDocumentMutation(null, foreign, insert, before, after, delete, null));
    try std.testing.expectError(error.RowPolicyDenied, requireDocumentMutation(own, foreign, insert, before, after, delete, null));
    try std.testing.expectError(error.RowPolicyDenied, requireDocumentMutation(foreign, own, insert, before, after, delete, null));
    try std.testing.expectError(error.RowPolicyDenied, requireDocumentMutation(foreign, null, insert, before, after, delete, null));

    if (try std.testing.environ.containsUnempty(a, "ANTFLY_TENANT_POLICY_BENCHMARK"))
        try measureTenantPolicy(&installed, schema);
}

/// Single-threaded policy cost only. Every operation signs and verifies a
/// proof, captures one evaluation and checks a permitted and a hidden image.
/// No RPCs, user directory, disk I/O, index work or queueing are measured.
fn measureTenantPolicy(installed: *const Installed, schema: schema_mod.TableSchema) !void {
    const time = @import("antfly_platform").time;
    const key_material = "tenant-policy-benchmark-only-key-material";
    const scope: role_authority.Scope = .{ .table_id = 7, .table = "rows", .database = "main", .policy_generation = 3, .catalog_epoch = 5 };
    var scratch = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer scratch.deinit();
    const a = scratch.allocator();
    const samples = try std.testing.allocator.alloc(u64, 10000);
    defer std.testing.allocator.free(samples);
    for ([_]usize{ 10, 100, 1000, 10000 }) |count| {
        for ([_]bool{ false, true }) |skew| {
            const start = time.monotonicNs();
            for (samples, 0..) |*elapsed, i| {
                _ = scratch.reset(.retain_capacity);
                const tenant = if (skew and i % 10 != 0) 0 else (if (skew) i / 10 else i) % count;
                const name = try std.fmt.allocPrint(a, "t{d}", .{tenant});
                const own = try std.fmt.allocPrint(a, "{{\"tenant_id\":\"{s}\"}}", .{name});
                const other = try std.fmt.allocPrint(a, "{{\"tenant_id\":\"t{d}\"}}", .{(tenant + 1) % count});
                const before = time.monotonicNs();
                const token = try role_authority.sign(a, key_material, "cluster", .{ .principal = name, .roles = &.{"app"}, .tenant_id = name, .auth_revision = 1 }, scope, 100);
                var proof = try role_authority.verify(a, key_material, "cluster", scope, 100, token);
                defer proof.deinit();
                const evaluation = try installed.captureReadEvaluation(a, schema, &proof.value);
                defer evaluation.deinit();
                try std.testing.expect(try evaluation.permitsDocument(own));
                try std.testing.expect(!try evaluation.permitsDocument(other));
                elapsed.* = time.monotonicNs() - before;
            }
            const total = time.monotonicNs() - start;
            stable_sort.sort(u64, samples, {}, std.sort.asc(u64));
            std.debug.print("tenant_policy tenants={d} hot90={} samples={d} ops_s={d} p50_ns={d} p95_ns={d} p99_ns={d}\n", .{ count, skew, samples.len, samples.len * std.time.ns_per_s / @max(total, 1), samples[4999], samples[9499], samples[9899] });
        }
    }
}
