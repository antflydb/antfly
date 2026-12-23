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

//! Catalog-owned, schema-bound row-policy definitions. These records are not
//! permission to enable RLS: owners must first implement pre-page filtering and
//! guarded old-image/new-image checks on every read and mutation route.
const std = @import("std");
const ast = @import("../sql/ast.zig");
const scalar = @import("../sql/scalar.zig");
const sql_catalog = @import("../sql/catalog.zig");
const setting_catalog = @import("../sql/setting_catalog.zig");

pub const CommandScope = packed struct(u4) {
    select: bool = false,
    insert: bool = false,
    update: bool = false,
    delete: bool = false,

    pub fn any(self: @This()) bool {
        return self.select or self.insert or self.update or self.delete;
    }
};

/// Persist the binder's typed instruction DAG, never SQL text interpreted by
/// a data owner. The publisher binds against the exact schema and setting view;
/// the recipient still checks bounds, dependencies and boolean result type.
pub const Predicate = struct {
    instructions: []const scalar.Instruction,
    root: u32,

    pub fn validate(self: @This(), columns: []const sql_catalog.Column, settings: *const setting_catalog.View) !void {
        if (self.instructions.len == 0 or self.instructions.len > 8192 or self.root >= self.instructions.len) return error.InvalidRowPolicyProgram;
        if (self.instructions[self.root].type.kind != ast.ColumnType.boolean) return error.InvalidRowPolicyProgram;
        for (self.instructions, 0..) |instruction, i| {
            switch (instruction.operation) {
                .literal => |value| {
                    const actual: ?ast.ColumnType = switch (value) {
                        .null => null,
                        .bool => .boolean,
                        .integer => .integer,
                        .float, .number_string => .number,
                        .string => .string,
                        .array, .object => .json,
                    };
                    // Literal instructions retain their input image; the
                    // scalar evaluator applies the resolved output domain.
                    // Exact NUMERIC comparisons legitimately retain an
                    // integer literal here, and UUID inputs are canonical text.
                    const numeric_input = actual == .integer and instruction.type.kind == .number;
                    const uuid_input = actual == .string and instruction.type.kind == .uuid;
                    if (uuid_input) {
                        const uuid = @import("../common/uuid.zig");
                        const canonical = uuid.format(uuid.parse(value.string) catch return error.InvalidRowPolicyProgram);
                        if (!std.mem.eql(u8, &canonical, value.string)) return error.InvalidRowPolicyProgram;
                    }
                    if (actual != null and instruction.type.kind != actual and !numeric_input and !uuid_input) return error.InvalidRowPolicyProgram;
                },
                .column => |ordinal| {
                    if (ordinal >= columns.len or instruction.type.kind != columns[ordinal].type) return error.InvalidRowPolicyProgram;
                },
                .parameter => return error.InvalidRowPolicyProgram,
                .unary => |node| {
                    try predecessor(node.operand, i);
                    const operand = self.instructions[node.operand].type.kind;
                    switch (node.op) {
                        .not, .is_true, .is_not_true, .is_false, .is_not_false => if (instruction.type.kind != .boolean or operand != .boolean) return error.InvalidRowPolicyProgram,
                        // SQL binding canonicalizes these boolean-only syntax
                        // forms to the existing null-test execution opcodes.
                        .is_unknown, .is_not_unknown => return error.InvalidRowPolicyProgram,
                        .is_null, .is_not_null => if (instruction.type.kind != .boolean) return error.InvalidRowPolicyProgram,
                        .positive, .negative => if (instruction.type.kind == null or operand != instruction.type.kind or (operand != .integer and operand != .number)) return error.InvalidRowPolicyProgram,
                    }
                },
                .binary => |node| {
                    try predecessor(node.left, i);
                    try predecessor(node.right, i);
                    const left = self.instructions[node.left].type.kind;
                    const right = self.instructions[node.right].type.kind;
                    switch (node.op) {
                        .@"and", .@"or" => if (instruction.type.kind != .boolean or left != .boolean or right != .boolean) return error.InvalidRowPolicyProgram,
                        .eq, .neq, .lt, .lte, .gt, .gte, .is_distinct, .is_not_distinct, .like, .ilike => if (instruction.type.kind != .boolean) return error.InvalidRowPolicyProgram,
                        .add, .subtract, .multiply, .divide, .modulo => if (instruction.type.kind != .integer and instruction.type.kind != .number) return error.InvalidRowPolicyProgram,
                        .concat, .json_text => if (instruction.type.kind != .string) return error.InvalidRowPolicyProgram,
                        .json_get => if (instruction.type.kind != .json) return error.InvalidRowPolicyProgram,
                    }
                },
                .call => |node| {
                    if (node.args.len > 64 or node.function == .@"$single" or node.function == .@"$pattern_quantified") return error.InvalidRowPolicyProgram;
                    for (node.args) |arg| try predecessor(arg, i);
                    if (node.function == .current_setting) {
                        if (node.args.len != 0 or instruction.type.kind != .string) return error.InvalidRowPolicyProgram;
                        const identity = node.setting_identity orelse return error.InvalidRowPolicyProgram;
                        const definition = for (settings.definitions) |candidate| {
                            if (candidate.identity.id == identity.id) break candidate;
                        } else return error.SettingCatalogChanged;
                        if (definition.identity.generation != identity.generation or !definition.policy_sensitive or definition.session_writable) return error.SettingCatalogChanged;
                    } else {
                        if (node.setting_identity != null) return error.InvalidRowPolicyProgram;
                        const count = node.args.len;
                        const valid = switch (node.function) {
                            .abs, .lower, .upper, .length, .octet_length, .ceil, .floor, .round, .sqrt, .to_timestamp => count == 1,
                            .nullif, .power, .mod, .starts_with, .date_part, .date_trunc => count == 2,
                            .substring => count == 2 or count == 3,
                            .replace => count == 3,
                            .trim, .ltrim, .rtrim => count == 1 or count == 2,
                            .coalesce, .greatest, .least => count > 0,
                            .concat => true,
                            .auth_attribute, .@"$current_user" => count == 0 and instruction.type.kind == .string,
                            else => false,
                        };
                        if (!valid) return error.InvalidRowPolicyProgram;
                    }
                },
                .cast => |node| {
                    try predecessor(node.operand, i);
                    if (instruction.type.kind != node.type) return error.InvalidRowPolicyProgram;
                },
                .case_when => |node| {
                    if (node.branches.len > 256) return error.InvalidRowPolicyProgram;
                    for (node.branches) |branch| {
                        try predecessor(branch.condition, i);
                        try predecessor(branch.value, i);
                        if (self.instructions[branch.condition].type.kind != .boolean or self.instructions[branch.value].type.kind != instruction.type.kind) return error.InvalidRowPolicyProgram;
                    }
                    if (node.otherwise) |otherwise| {
                        try predecessor(otherwise, i);
                        if (self.instructions[otherwise].type.kind != instruction.type.kind) return error.InvalidRowPolicyProgram;
                    }
                },
                .in_list => |node| {
                    if (node.values.len > 1024) return error.InvalidRowPolicyProgram;
                    if (instruction.type.kind != .boolean) return error.InvalidRowPolicyProgram;
                    try predecessor(node.operand, i);
                    for (node.values) |value| try predecessor(value, i);
                },
            }
        }
    }
};

fn predecessor(node: u32, index: usize) !void {
    if (node >= index) return error.InvalidRowPolicyProgram;
}

pub const Record = struct {
    id: u64,
    generation: u64,
    table_id: u64,
    schema_version: u32,
    schema_digest: [32]u8,
    name: []const u8,
    commands: CommandScope,
    roles: []const []const u8,
    permissive: bool = true,
    using: ?Predicate = null,
    with_check: ?Predicate = null,
    /// USING is also the implicit write check unless WITH CHECK was explicit.
    /// Retain this provenance so ALTER USING cannot keep a stale write gate.
    check_uses_using: bool = false,
    /// A document owner has the physical mapping but not necessarily the
    /// public SQL aliases. Persist the schema-bound ordinal -> literal JSON
    /// key mapping. Empty slots cannot be referenced by a policy.
    document_fields: ?[]const []const u8 = null,
    /// Zero is the original policy encoding. Once published the owner
    /// checks the signed writer protocol and every inserted physical key.
    tenant_writer_version: u8 = 0,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        if (std.mem.eql(u8, field, "tenant_writer_version")) return self.tenant_writer_version == 0;
        return std.mem.eql(u8, field, "document_fields") and self.document_fields == null;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            if (!self.nativeJsonSkipField(field)) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }

    fn documentField(column: sql_catalog.Column) []const u8 {
        if (column.type != .string) return "";
        return switch (column.document_path.len) {
            0 => column.path,
            1 => column.document_path[0],
            else => "",
        };
    }

    pub fn bindDocumentFields(a: std.mem.Allocator, columns: []const sql_catalog.Column) ![]const []const u8 {
        if (columns.len > 4096) return error.RowPolicyUnsupported;
        const fields = try a.alloc([]const u8, columns.len);
        for (columns, fields) |column, *field| {
            field.* = documentField(column);
        }
        return fields;
    }

    /// The tenant profile accepts only the canonical policy shape. An
    /// occurrence inside OR, a role-specific policy, or a grant cannot
    /// establish a mandatory boundary for every principal and operation.
    pub fn isTenantBoundary(self: Record, ordinal: usize, document: bool) bool {
        return self.isTenantBoundaryOn(ordinal, document, "tenant_id");
    }

    pub fn isTenantBoundaryOn(self: Record, ordinal: usize, document: bool, tenant_column: []const u8) bool {
        if (self.permissive or !self.commands.select or !self.commands.insert or
            !self.commands.update or !self.commands.delete) return false;
        if (self.roles.len != 1 or !std.mem.eql(u8, self.roles[0], "PUBLIC")) return false;
        if (document != (self.document_fields != null)) return false;
        if (self.document_fields) |fields| {
            if (ordinal >= fields.len or !std.mem.eql(u8, fields[ordinal], tenant_column)) return false;
        }
        for ([_]?Predicate{ self.using, self.with_check }) |maybe| {
            const predicate = maybe orelse return false;
            const ops = predicate.instructions;
            if (ops.len != 3 or predicate.root != 2) return false;
            const root = ops[2].operation;
            if (root != .binary or root.binary.op != .eq or root.binary.left >= 2 or root.binary.right >= 2) return false;
            const left = ops[root.binary.left].operation;
            const right = ops[root.binary.right].operation;
            const column = if (left == .column) left else right;
            const claim = if (left == .column) right else left;
            if (column != .column or column.column != ordinal or claim != .call or
                claim.call.function != .auth_attribute or claim.call.args.len != 0) return false;
        }
        return true;
    }

    fn checkDocumentColumns(self: @This(), fields: []const []const u8) !void {
        if (fields.len > 4096) return error.InvalidRowPolicyRecord;
        for ([_]?Predicate{ self.using, self.with_check }) |maybe| if (maybe) |program| {
            for (program.instructions) |instruction| if (instruction.operation == .column) {
                const i = instruction.operation.column;
                if (i >= fields.len or fields[i].len == 0 or instruction.type.kind != .string)
                    return error.RowPolicyUnsupported;
            };
        };
    }

    pub fn validateShape(self: @This()) !void {
        if (self.id == 0 or self.generation == 0 or self.table_id == 0 or std.mem.allEqual(u8, &self.schema_digest, 0) or
            self.name.len == 0 or self.name.len > 128 or !self.commands.any() or self.roles.len == 0 or self.roles.len > 256)
            return error.InvalidRowPolicyRecord;
        if (self.tenant_writer_version != 0 and (self.tenant_writer_version != 1 or !std.mem.eql(u8, self.name, "antfly_tenant_key"))) return error.InvalidRowPolicyRecord;
        for (self.name) |ch| if (!std.ascii.isAlphanumeric(ch) and ch != '_') return error.InvalidRowPolicyRecord;
        for (self.roles, 0..) |role, i| {
            if (role.len == 0 or role.len > 128 or !std.unicode.utf8ValidateSlice(role)) return error.InvalidRowPolicyRecord;
            for (self.roles[0..i]) |prior| if (std.mem.eql(u8, prior, role)) return error.InvalidRowPolicyRecord;
        }
        if ((self.commands.select or self.commands.update or self.commands.delete) and self.using == null) return error.InvalidRowPolicyRecord;
        if ((self.commands.insert or self.commands.update) and self.with_check == null) return error.InvalidRowPolicyRecord;
        if (self.using == null and self.with_check == null) return error.InvalidRowPolicyRecord;
        if (self.document_fields) |fields| try self.checkDocumentColumns(fields);
    }

    pub fn validate(self: @This(), table: sql_catalog.Table, schema_digest: [32]u8, settings: *const setting_catalog.View) !void {
        try self.validateShape();
        if (self.table_id != table.id or self.schema_version != table.schema_version or
            !std.mem.eql(u8, &self.schema_digest, &schema_digest) or (table.storage_mode == .document) != (self.document_fields != null))
            return error.InvalidRowPolicyRecord;
        if (self.document_fields) |fields| {
            if (fields.len != table.columns.len) return error.RowPolicyCatalogChanged;
            for (fields, table.columns) |field, column| {
                if (field.len == 0) continue;
                if (!std.mem.eql(u8, field, documentField(column))) return error.RowPolicyCatalogChanged;
            }
        }
        if (self.tenant_writer_version != 0) {
            for (table.columns, 0..) |column, i| {
                if (column.type == .string and self.isTenantBoundaryOn(i, table.storage_mode == .document, column.name)) break;
            } else return error.InvalidRowPolicyRecord;
        }
        if (self.using) |program| try program.validate(table.columns, settings);
        if (self.with_check) |program| try program.validate(table.columns, settings);
    }
};

/// Internal-only Raft payload. Public policy DDL is deliberately unavailable
/// until all data owners can enforce the new generation.
pub const max_definitions = 1024;
// Older leaders checked the existing catalog size, allowing one final create
// at the limit. These rows must remain readable and removable after upgrade.
pub const max_stored_definitions = max_definitions + 1;
pub const capacity_checked_version: u16 = 2;
pub const writer_barrier_version: u16 = 3;

pub const Command = struct {
    /// Admission-only. Converted to a fenced publication before replication.
    enable_on_put: bool = false,
    version: u16 = 1,
    expected_revision: u64,
    expected_incarnation: ?[16]u8 = null,
    expected_schema_version: ?u32 = null,

    change: union(enum) { put: Record, drop: struct { id: u64, generation: u64, table_id: u64 } },
    /// Active-table edits atomically freeze and enqueue their successor epoch.
    /// Only metadata admission may populate this topology-fenced descriptor.
    publication: ?Publication = null,

    pub fn createsDefinition(self: Command) bool {
        return self.change == .put and self.change.put.generation == 1;
    }

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        if (comptime std.mem.eql(u8, field, "enable_on_put")) return !self.enable_on_put;
        if (comptime std.mem.eql(u8, field, "expected_incarnation") or std.mem.eql(u8, field, "expected_schema_version")) return @field(self, field) == null;
        return std.mem.eql(u8, field, "publication") and self.publication == null;
    }
};

pub const Snapshot = struct {
    table_id: u64,
    schema_version: u32,
    schema_digest: [32]u8,
    policy_generation: u64,
    catalog_epoch: u64,
    principal: []const u8,
    database: []const u8,
    /// Trusted memberships at this catalog cut, not client-supplied claims.
    roles: []const []const u8 = &.{},
    records: []const Record,
};

pub const SnapshotRequest = struct {
    table_id: u64,
    principal: []const u8,
    database: []const u8,
    roles: []const []const u8 = &.{},
};

/// Principal-independent, linearizable metadata cut used only by owner
/// installation. A trusted provisioned metadata callback obtains this from
/// the leader after read-index; request clients cannot supply the program.
pub const InstallRequest = struct {
    table_id: u64,
    expected_generation: u64,
    expected_catalog_epoch: u64,
    expected_phase: Publication.Phase,
    owner_group_id: u64,
    expected_descriptor_digest: [32]u8,
};

pub const max_install_snapshot_bytes: usize = 4 * 1024 * 1024;

/// Canonical current physical owner identity used in publication ACKs. Both
/// metadata's current routing cut and the data owner compute this digest from
/// the same fields; an old split, relocation or schema
/// cannot satisfy a new owner's ACK slot.
pub const OwnerDescriptor = struct {
    table_id: u64,
    group_id: u64,
    shard_id: u64,
    range_id: u64,
    schema_version: u32,
    schema_digest: [32]u8,
    range_start: []const u8,
    range_end: []const u8,

    pub fn digest(self: @This()) ![32]u8 {
        if (self.table_id == 0 or self.group_id == 0 or self.range_id == 0 or
            std.mem.allEqual(u8, &self.schema_digest, 0) or
            self.range_start.len > std.math.maxInt(u32) or self.range_end.len > std.math.maxInt(u32))
            return error.InvalidRowPolicyPublication;
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        hasher.update("antfly/row-policy-owner-descriptor/v1");
        inline for (.{ self.table_id, self.group_id, self.shard_id, self.range_id }) |value| {
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, value, .little);
            hasher.update(&encoded);
        }
        var version: [4]u8 = undefined;
        std.mem.writeInt(u32, &version, self.schema_version, .little);
        hasher.update(&version);
        hasher.update(&self.schema_digest);
        inline for (.{ self.range_start, self.range_end }) |part| {
            var size: [4]u8 = undefined;
            std.mem.writeInt(u32, &size, @intCast(part.len), .little);
            hasher.update(&size);
            hasher.update(part);
        }
        var result: [32]u8 = undefined;
        hasher.final(&result);
        return result;
    }
};

test "row-policy owner descriptor digest fences physical range and generation" {
    const descriptor: OwnerDescriptor = .{
        .table_id = 7,
        .group_id = 11,
        .shard_id = 13,
        .range_id = 17,
        .schema_version = 2,
        .schema_digest = @splat(0xab),
        .range_start = "a",
        .range_end = "m",
    };
    const baseline = try descriptor.digest();
    try std.testing.expectEqualDeep(baseline, try descriptor.digest());
    var changed = descriptor;
    changed.range_id += 1;
    const changed_generation_digest = try changed.digest();
    try std.testing.expect(!std.mem.eql(u8, &baseline, &changed_generation_digest));
    changed = descriptor;
    changed.range_end = "n";
    const changed_range_digest = try changed.digest();
    try std.testing.expect(!std.mem.eql(u8, &baseline, &changed_range_digest));
}

/// An immutable same-object trigger-only schema successor. Both native
/// layout identities remain truthful; compatibility does not rewrite history.
pub const SchemaPair = struct {
    before_schema_json: []const u8,
    after_schema_json: []const u8,
    before_schema_digest: [32]u8,
    after_schema_digest: [32]u8,
    before_record_digest: [32]u8,
    staged_record_digest: [32]u8,
    after_record_digest: [32]u8,
    before_policy_generation: u64,
    before_catalog_epoch: u64,

    pub const Schemas = struct { before: @import("../storage/schema.zig").TableSchema, after: @import("../storage/schema.zig").TableSchema };

    pub fn materialize(self: @This(), a: std.mem.Allocator) !Schemas {
        if (self.before_schema_json.len == 0 or self.after_schema_json.len == 0 or
            self.before_schema_json.len > max_install_snapshot_bytes or
            self.after_schema_json.len > max_install_snapshot_bytes - self.before_schema_json.len or
            self.before_policy_generation == 0 or self.before_catalog_epoch == 0) return error.InvalidRowPolicyBundle;
        inline for (.{ self.before_schema_digest, self.after_schema_digest, self.before_record_digest, self.staged_record_digest, self.after_record_digest }) |field_digest| {
            if (std.mem.allEqual(u8, &field_digest, 0)) return error.InvalidRowPolicyBundle;
        }
        const parser = @import("../schema/mod.zig");
        const native = @import("../storage/schema.zig");
        var before_public = try parser.parseValidatedTableSchema(a, self.before_schema_json);
        defer before_public.deinit(a);
        var after_public = try parser.parseValidatedTableSchema(a, self.after_schema_json);
        defer after_public.deinit(a);
        const before = try parser.deriveRuntimeTableSchema(a, before_public);
        errdefer native.freeSchema(a, before);
        const after = try parser.deriveRuntimeTableSchema(a, after_public);
        errdefer native.freeSchema(a, after);
        if (before.storage_mode != .relational or after.storage_mode != .relational or
            after.version != try std.math.add(u32, before.version, 1)) return error.RowPolicyCatalogChanged;
        const before_bytes = try native.serializeSchema(a, before);
        defer a.free(before_bytes);
        const after_bytes = try native.serializeSchema(a, after);
        defer a.free(after_bytes);
        var before_digest: [32]u8 = undefined;
        var after_digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(before_bytes, &before_digest, .{});
        std.crypto.hash.Blake3.hash(after_bytes, &after_digest, .{});
        if (!std.mem.eql(u8, &before_digest, &self.before_schema_digest) or
            !std.mem.eql(u8, &after_digest, &self.after_schema_digest)) return error.RowPolicyCatalogChanged;
        var normalized = after;
        normalized.version = before.version;
        const normalized_bytes = try native.serializeSchema(a, normalized);
        defer a.free(normalized_bytes);
        if (!std.mem.eql(u8, before_bytes, normalized_bytes)) return error.RowPolicyUnsupported;
        var before_json = try std.json.parseFromSlice(std.json.Value, a, self.before_schema_json, .{ .allocate = .alloc_always });
        defer before_json.deinit();
        var after_json = try std.json.parseFromSlice(std.json.Value, a, self.after_schema_json, .{ .allocate = .alloc_always });
        defer after_json.deinit();
        if (before_json.value != .object or after_json.value != .object) return error.InvalidRowPolicyBundle;
        var compared = before_json.value;
        var candidate = after_json.value;
        // Binding history stamps advance with every version and never change
        // row semantics; a trigger-only change may differ only there too.
        const binding_history = @import("../schema/binding_history.zig");
        inline for (.{ &compared, &candidate }) |root| {
            _ = root.object.swapRemove("version");
            _ = root.object.swapRemove("sql_triggers");
            binding_history.removeBindingHistory(&root.object);
        }
        if (!jsonEqual(compared, candidate)) return error.RowPolicyUnsupported;
        return .{ .before = before, .after = after };
    }

    pub fn digest(self: @This(), a: std.mem.Allocator) ![32]u8 {
        const bytes = try std.json.Stringify.valueAlloc(a, self, .{});
        defer a.free(bytes);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly:row-policy-schema-pair:v1\x00");
        hash.update(bytes);
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    fn jsonEqual(left: std.json.Value, right: std.json.Value) bool {
        if (std.meta.activeTag(left) != std.meta.activeTag(right)) return false;
        return switch (left) {
            .null => true,
            .bool => |value| value == right.bool,
            .integer => |value| value == right.integer,
            .float => |value| value == right.float,
            .number_string => |value| std.mem.eql(u8, value, right.number_string),
            .string => |value| std.mem.eql(u8, value, right.string),
            .array => |value| block: {
                if (value.items.len != right.array.items.len) break :block false;
                for (value.items, right.array.items) |a, b| if (!jsonEqual(a, b)) break :block false;
                break :block true;
            },
            .object => |value| block: {
                if (value.count() != right.object.count()) break :block false;
                var entries = value.iterator();
                while (entries.next()) |entry| if (!jsonEqual(entry.value_ptr.*, right.object.get(entry.key_ptr.*) orelse break :block false)) break :block false;
                break :block true;
            },
        };
    }
};

/// A restored owner gets fresh policy IDs, revisions and publication receipts.
/// Commit to the actual schema-bound program, including settings, field maps
/// and every read/write predicate. Definition order is not authoritative.
pub fn restoreDigest(alloc: std.mem.Allocator, snapshot: InstallSnapshot) ![32]u8 {
    switch (snapshot.phase) {
        .pending_install, .serving_install, .active => {},
        else => return error.RowPolicyCatalogChanged,
    }
    const records = try alloc.dupe(Record, snapshot.records);
    defer alloc.free(records);
    for (records) |*record| {
        record.id = 0;
        record.generation = 0;
        record.table_id = 0;
    }
    std.mem.sort(Record, records, {}, struct {
        fn byName(_: void, lhs: Record, rhs: Record) bool {
            return std.mem.lessThan(u8, lhs.name, rhs.name);
        }
    }.byName);
    const bytes = try std.json.Stringify.valueAlloc(alloc, .{
        .schema_version = snapshot.schema_version,
        .schema_digest = snapshot.schema_digest,
        .records = records,
        .settings = snapshot.settings,
    }, .{});
    defer alloc.free(bytes);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    return digest;
}

pub const InstallSnapshot = struct {
    table_id: u64,
    schema_version: u32,
    schema_digest: [32]u8,
    policy_generation: u64,
    catalog_epoch: u64,
    phase: Publication.Phase,
    schema_pair: ?SchemaPair = null,
    records: []const Record,
    settings: []const @import("settings.zig").Record,

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            if (!(comptime std.mem.eql(u8, field, "schema_pair")) or self.schema_pair != null) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }

    pub fn validateShape(self: @This()) !void {
        if (self.table_id == 0 or std.mem.allEqual(u8, &self.schema_digest, 0) or self.policy_generation == 0 or
            self.catalog_epoch == 0 or self.records.len > 1024 or self.settings.len > 1024)
            return error.InvalidRowPolicyRecord;
        if (self.schema_pair) |pair| {
            if ((self.phase != .pending_install and self.phase != .serving_install and self.phase != .active) or
                self.policy_generation <= pair.before_policy_generation or self.catalog_epoch <= pair.before_catalog_epoch or
                !std.mem.eql(u8, &self.schema_digest, &pair.after_schema_digest)) return error.InvalidRowPolicyRecord;
        }
        // An enabled table with no policies is a valid default-deny epoch.
        for (self.records, 0..) |record, i| {
            try record.validateShape();
            if (record.table_id != self.table_id or record.schema_version != self.schema_version or
                !std.mem.eql(u8, &record.schema_digest, &self.schema_digest))
                return error.InvalidRowPolicyRecord;
            for (self.records[0..i]) |previous| if (previous.id == record.id or std.ascii.eqlIgnoreCase(previous.name, record.name))
                return error.InvalidRowPolicyRecord;
        }
        for (self.settings, 0..) |record, i| {
            try record.validate();
            for (self.settings[0..i]) |previous| if (previous.identity.id == record.identity.id or std.ascii.eqlIgnoreCase(previous.name, record.name))
                return error.InvalidSettingRecord;
        }
    }
};

test "empty enabled row-policy installation is default deny for every action" {
    const alloc = std.testing.allocator;
    const empty: InstallSnapshot = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(9), .policy_generation = 1, .catalog_epoch = 2, .phase = .pending_install, .records = &.{}, .settings = &.{} };
    try empty.validateShape();
    const OwnerFixture = struct {
        fn settings(_: *anyopaque, _: std.mem.Allocator, scope: @import("settings.zig").Scope) !@import("settings.zig").Snapshot {
            return .{ .scope = scope, .epoch = 2, .definitions = &.{} };
        }
        fn policy(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: []const u8) !Snapshot {
            return .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(9), .policy_generation = 1, .catalog_epoch = 2, .principal = "alice", .database = "main", .records = &.{} };
        }
    };
    var dummy: u8 = 0;
    var settings = try setting_catalog.View.capture(alloc, .{ .ptr = &dummy, .load = OwnerFixture.settings }, .{ .principal = "alice", .database = "main" }, &.{});
    defer settings.deinit();
    var view = try View.capture(alloc, .{ .ptr = &dummy, .load = OwnerFixture.policy }, .{ .id = 7, .physical_name = "table:7", .schema_version = 1, .columns = &.{} }, @splat(9), &settings);
    defer view.deinit();
    for (std.enums.values(Evaluator.Action)) |action| {
        var evaluator = try Evaluator.init(alloc, &view, &settings, action);
        defer evaluator.deinit();
        try std.testing.expect(!try evaluator.permits(alloc, &.{}));
    }
}

/// Metadata-owned distributed publication. ACKs are exact owner-descriptor
/// identities, not just group IDs: a split, relocation, or generation swap
/// invalidates a stale ACK. Metadata may promote only when its current owner
/// cut equals `required_owners` and every member has both a candidate-install
/// ACK and a serving-install ACK. Only the final active/disabled phase may be
/// exposed to public reads.
pub const Publication = struct {
    pub const Phase = enum { pending_install, serving_install, active, pending_disable, serving_disable, disabled };
    pub const OwnerIdentity = struct { group_id: u64, descriptor_digest: [32]u8 };
    pub const OwnerAck = struct {
        owner: OwnerIdentity,
        catalog_epoch: u64,
        phase: Phase,
        applied_term: u64,
        applied_index: u64,
        bundle_digest: [32]u8,
    };

    table_id: u64,
    schema_version: u32,
    schema_digest: [32]u8,
    generation: u64,
    catalog_epoch: u64,
    /// Metadata's transactionally maintained table-topology generation at
    /// the owner-cut capture. Zero forces legacy/full-cut verification; new
    /// publications always capture a nonzero generation.
    topology_generation: u64 = 0,
    /// Digest of schema, migration, and index-capability bytes maintained
    /// transactionally with table upserts. Zero forces full validation.
    schema_record_digest: [32]u8 = @splat(0),
    schema_pair: ?SchemaPair = null,
    /// A prior active generation remains the read authority while a new
    /// immutable candidate is staged, until metadata promotes it.
    serving_generation: ?u64 = null,
    serving_catalog_epoch: ?u64 = null,
    phase: Phase,
    required_owners: []const OwnerIdentity,
    acknowledged_owners: []const OwnerAck,
    serving_acknowledged_owners: []const OwnerAck = &.{},
    /// Final disable is metadata-first for safety. Owners remain fail-closed
    /// until each one has durably installed disabled and this receipt lands.
    disabled_acknowledged_owners: []const OwnerAck = &.{},

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            if (!(comptime std.mem.eql(u8, field, "schema_pair")) or self.schema_pair != null) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }

    pub fn validateShape(self: @This()) !void {
        if (self.table_id == 0 or std.mem.allEqual(u8, &self.schema_digest, 0) or self.generation == 0 or
            self.catalog_epoch == 0 or self.required_owners.len == 0 or self.required_owners.len > 4096 or
            self.acknowledged_owners.len > self.required_owners.len or
            self.serving_acknowledged_owners.len > self.required_owners.len or
            self.disabled_acknowledged_owners.len > self.required_owners.len)
            return error.InvalidRowPolicyPublication;
        if (self.schema_pair) |pair| {
            if ((self.phase != .pending_install and self.phase != .serving_install and self.phase != .active) or
                self.generation <= pair.before_policy_generation or self.catalog_epoch <= pair.before_catalog_epoch or
                !std.mem.eql(u8, &self.schema_digest, &pair.after_schema_digest)) return error.InvalidRowPolicyPublication;
            if (self.phase != .active and (self.serving_generation != pair.before_policy_generation or self.serving_catalog_epoch != pair.before_catalog_epoch)) return error.InvalidRowPolicyPublication;
        }
        if (self.serving_generation) |serving| {
            if (serving == 0 or serving >= self.generation or self.serving_catalog_epoch == null or self.serving_catalog_epoch.? == 0 or self.serving_catalog_epoch.? >= self.catalog_epoch or
                (self.phase != .pending_install and self.phase != .pending_disable and
                    self.phase != .serving_install and self.phase != .serving_disable))
                return error.InvalidRowPolicyPublication;
        } else if (self.serving_catalog_epoch != null) return error.InvalidRowPolicyPublication;
        var previous_group_id: u64 = 0;
        for (self.required_owners) |owner| {
            if (owner.group_id <= previous_group_id) return error.InvalidRowPolicyPublication;
            previous_group_id = owner.group_id;
        }
        const installing = self.phase == .pending_install or self.phase == .serving_install or self.phase == .active;
        try validateOwnerAcks(self.required_owners, self.acknowledged_owners, self.catalog_epoch, if (installing) .pending_install else .pending_disable);
        try validateOwnerAcks(self.required_owners, self.serving_acknowledged_owners, self.catalog_epoch, if (installing) .serving_install else .serving_disable);
        if (self.phase != .disabled and self.disabled_acknowledged_owners.len != 0)
            return error.InvalidRowPolicyPublication;
        try validateOwnerAcks(self.required_owners, self.disabled_acknowledged_owners, self.catalog_epoch, .disabled);
        if (self.phase == .pending_install or self.phase == .pending_disable) {
            if (self.serving_acknowledged_owners.len != 0) return error.InvalidRowPolicyPublication;
        } else {
            if (self.acknowledged_owners.len != self.required_owners.len)
                return error.InvalidRowPolicyPublication;
        }
        if ((self.phase == .active or self.phase == .disabled) and
            self.serving_acknowledged_owners.len != self.required_owners.len)
            return error.InvalidRowPolicyPublication;
    }
};

fn validateOwnerAcks(required: []const Publication.OwnerIdentity, acknowledgements: []const Publication.OwnerAck, catalog_epoch: u64, phase: Publication.Phase) !void {
    var required_index: usize = 0;
    var previous_group_id: u64 = 0;
    for (acknowledgements) |ack| {
        const group_id = ack.owner.group_id;
        if (group_id <= previous_group_id or ack.applied_term == 0 or ack.applied_index == 0 or
            ack.catalog_epoch != catalog_epoch or ack.phase != phase) return error.InvalidRowPolicyPublication;
        while (required_index < required.len and required[required_index].group_id < group_id) required_index += 1;
        if (required_index == required.len or required[required_index].group_id != group_id or
            !std.mem.eql(u8, &required[required_index].descriptor_digest, &ack.owner.descriptor_digest)) return error.InvalidRowPolicyPublication;
        if (acknowledgements.len != 0 and !std.mem.eql(u8, &acknowledgements[0].bundle_digest, &ack.bundle_digest)) return error.InvalidRowPolicyPublication;
        required_index += 1;
        previous_group_id = group_id;
    }
}

/// Fixed-size authorization view. Owner arrays and ACK history belong to the
/// publication worker, never to the per-request proof issuance path.
pub const PublicationStamp = struct {
    pub const Authority = struct { generation: u64, catalog_epoch: u64 };
    table_id: u64,
    schema_version: u32,
    generation: u64,
    catalog_epoch: u64,
    topology_generation: u64 = 0,
    schema_record_digest: [32]u8 = @splat(0),
    serving_generation: ?u64 = null,
    serving_catalog_epoch: ?u64 = null,
    phase: Publication.Phase,

    pub fn fromPublication(publication: Publication) @This() {
        return .{
            .table_id = publication.table_id,
            .schema_version = publication.schema_version,
            .generation = publication.generation,
            .catalog_epoch = publication.catalog_epoch,
            .topology_generation = publication.topology_generation,
            .schema_record_digest = publication.schema_record_digest,
            .serving_generation = publication.serving_generation,
            .serving_catalog_epoch = publication.serving_catalog_epoch,
            .phase = publication.phase,
        };
    }

    pub fn validateShape(self: @This()) !void {
        if (self.table_id == 0 or self.generation == 0 or self.catalog_epoch == 0) return error.InvalidRowPolicyPublication;
        if (self.serving_generation) |serving| {
            if (serving == 0 or serving >= self.generation or self.serving_catalog_epoch == null or self.serving_catalog_epoch.? == 0 or self.serving_catalog_epoch.? >= self.catalog_epoch or
                (self.phase != .pending_install and self.phase != .pending_disable and self.phase != .serving_install and self.phase != .serving_disable)) return error.InvalidRowPolicyPublication;
        } else if (self.serving_catalog_epoch != null) return error.InvalidRowPolicyPublication;
    }

    pub fn servingAuthority(self: @This()) !?Authority {
        try self.validateShape();
        return switch (self.phase) {
            .disabled => null,
            .active => .{ .generation = self.generation, .catalog_epoch = self.catalog_epoch },
            .pending_install, .pending_disable => .{
                .generation = self.serving_generation orelse return error.RowPolicyCatalogChanged,
                .catalog_epoch = self.serving_catalog_epoch orelse return error.RowPolicyCatalogChanged,
            },
            .serving_install, .serving_disable => error.RowPolicyCatalogChanged,
        };
    }
};

test "row-policy native zero schema epochs retain explicit identity and digest guards" {
    // Managed native CREATE starts at zero. Schema version is a required
    // field, not a presence bit; generation/catalog epoch remain nonzero.
    const predicate: Predicate = .{ .instructions = &.{.{ .type = .{ .kind = .boolean, .nullable = false }, .operation = .{ .literal = .{ .bool = true } } }}, .root = 0 };
    var record: Record = .{ .id = 1, .generation = 1, .table_id = 7, .schema_version = 0, .schema_digest = @splat(2), .name = "visible", .commands = .{ .select = true }, .roles = &.{"PUBLIC"}, .using = predicate };
    try record.validateShape();
    const owner: OwnerDescriptor = .{ .table_id = 7, .group_id = 9, .shard_id = 9, .range_id = 9, .schema_version = 0, .schema_digest = @splat(2), .range_start = "", .range_end = "" };
    const descriptor = try owner.digest();
    const snapshot: InstallSnapshot = .{ .table_id = 7, .schema_version = 0, .schema_digest = @splat(2), .policy_generation = 1, .catalog_epoch = 2, .phase = .pending_install, .records = &.{record}, .settings = &.{} };
    try snapshot.validateShape();
    const publication: Publication = .{ .table_id = 7, .schema_version = 0, .schema_digest = @splat(2), .generation = 1, .catalog_epoch = 2, .phase = .pending_install, .required_owners = &.{.{ .group_id = 9, .descriptor_digest = descriptor }}, .acknowledged_owners = &.{} };
    try publication.validateShape();
    try PublicationStamp.fromPublication(publication).validateShape();
    record.schema_digest = @splat(0);
    try std.testing.expectError(error.InvalidRowPolicyRecord, record.validateShape());
}

test "row-policy publication stamp retains prior serving authority only during candidate install" {
    const active: PublicationStamp = .{ .table_id = 7, .schema_version = 1, .generation = 4, .catalog_epoch = 9, .topology_generation = 1, .schema_record_digest = @splat(1), .phase = .active };
    try std.testing.expectEqual(@as(u64, 4), (try active.servingAuthority()).?.generation);
    var candidate = active;
    candidate.phase = .pending_install;
    candidate.generation = 5;
    candidate.catalog_epoch = 12;
    candidate.serving_generation = 4;
    candidate.serving_catalog_epoch = 9;
    const prior = (try candidate.servingAuthority()).?;
    try std.testing.expectEqual(@as(u64, 4), prior.generation);
    try std.testing.expectEqual(@as(u64, 9), prior.catalog_epoch);
    candidate.phase = .serving_install;
    try std.testing.expectError(error.RowPolicyCatalogChanged, candidate.servingAuthority());
    candidate.phase = .disabled;
    candidate.serving_generation = null;
    candidate.serving_catalog_epoch = null;
    try std.testing.expect((try candidate.servingAuthority()) == null);
}

test "row-policy identities accept initial schema version zero with an exact digest" {
    const predicate: Predicate = .{ .instructions = &.{.{ .type = .{ .kind = .boolean, .nullable = false }, .operation = .{ .literal = .{ .bool = true } } }}, .root = 0 };
    const record: Record = .{ .id = 9, .generation = 1, .table_id = 3, .schema_version = 0, .schema_digest = @splat(8), .name = "visible", .commands = .{ .select = true }, .roles = &.{"PUBLIC"}, .using = predicate };
    try record.validateShape();
    const snapshot: InstallSnapshot = .{ .table_id = 3, .schema_version = 0, .schema_digest = @splat(8), .policy_generation = 1, .catalog_epoch = 7, .phase = .active, .records = &.{record}, .settings = &.{} };
    try snapshot.validateShape();
    const stamp: PublicationStamp = .{ .table_id = 3, .schema_version = 0, .generation = 1, .catalog_epoch = 7, .topology_generation = 1, .schema_record_digest = @splat(8), .phase = .active };
    try std.testing.expectEqual(@as(u64, 1), (try stamp.servingAuthority()).?.generation);
    var descriptor: OwnerDescriptor = .{ .table_id = 3, .group_id = 11, .shard_id = 13, .range_id = 17, .schema_version = 0, .schema_digest = @splat(8), .range_start = "", .range_end = "" };
    const initial = try descriptor.digest();
    descriptor.schema_version = 1;
    const next = try descriptor.digest();
    try std.testing.expect(!std.mem.eql(u8, &initial, &next));
}

test "row-policy publication requires canonical owner and acknowledgement order" {
    const owners = [_]Publication.OwnerIdentity{
        .{ .group_id = 7, .descriptor_digest = @splat(1) },
        .{ .group_id = 8, .descriptor_digest = @splat(2) },
    };
    const acks = [_]Publication.OwnerAck{
        .{ .owner = owners[0], .catalog_epoch = 3, .phase = .pending_install, .applied_term = 1, .applied_index = 1, .bundle_digest = @splat(4) },
        .{ .owner = owners[1], .catalog_epoch = 3, .phase = .pending_install, .applied_term = 1, .applied_index = 2, .bundle_digest = @splat(4) },
    };
    var publication: Publication = .{ .table_id = 1, .schema_version = 1, .schema_digest = @splat(3), .generation = 1, .catalog_epoch = 3, .phase = .pending_install, .required_owners = &owners, .acknowledged_owners = &acks };
    try publication.validateShape();
    publication.required_owners = &.{ owners[1], owners[0] };
    try std.testing.expectError(error.InvalidRowPolicyPublication, publication.validateShape());
    publication.required_owners = &owners;
    publication.acknowledged_owners = &.{ acks[1], acks[0] };
    try std.testing.expectError(error.InvalidRowPolicyPublication, publication.validateShape());
}

// Preserve the bytes of unguarded commands for legacy decoders and receipts.
fn writePublicationFields(value: anytype, jw: anytype) !void {
    try jw.beginObject();
    inline for (@typeInfo(@TypeOf(value)).@"struct".field_names) |name| {
        if (!value.nativeJsonSkipField(name)) {
            try jw.objectField(name);
            try jw.write(@field(value, name));
        }
    }
    try jw.endObject();
}

pub const PublicationCommand = struct {
    version: u16 = 1,
    expected_revision: u64,
    change: union(enum) {
        begin: Publication,
        acknowledge: struct { table_id: u64, generation: u64, receipt: Publication.OwnerAck },
        promote: struct { table_id: u64, generation: u64, phase: Publication.Phase },
    },
    expected_incarnation: ?[16]u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "expected_incarnation") and self.expected_incarnation == null;
    }

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        try writePublicationFields(self, jw);
    }
};

pub const PublicationWork = struct {
    revision: u64,
    publication: ?Publication,
};

/// Public SQL supplies only the desired table state. Metadata derives the
/// owner cut and schema identity from its own linearizable catalog snapshot.
pub const BeginRequest = struct {
    table_id: u64,
    enable: bool,
    expected_revision: u64,
    expected_incarnation: ?[16]u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "expected_incarnation") and self.expected_incarnation == null;
    }

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        try writePublicationFields(self, jw);
    }
};

/// The owner returns a snapshot from one authenticated, linearizable catalog
/// cut, with all nested slices allocated in the supplied request arena (or
/// static). A production owner can clone a retained immutable epoch into that
/// arena; borrowed mutable Raft buffers are forbidden by this contract.
pub const Owner = struct {
    ptr: *anyopaque,
    load: *const fn (*anyopaque, std.mem.Allocator, u64, []const u8, []const u8) anyerror!Snapshot,
};

pub const View = struct {
    arena: std.heap.ArenaAllocator,
    snapshot: Snapshot,
    column_count: usize = 0,

    pub fn capture(backing: std.mem.Allocator, owner: Owner, table: sql_catalog.Table, schema_digest: [32]u8, settings: *const setting_catalog.View) !View {
        var arena = std.heap.ArenaAllocator.init(backing);
        errdefer arena.deinit();
        const alloc = arena.allocator();
        const raw = try owner.load(owner.ptr, alloc, table.id, settings.scope.principal, settings.scope.database);
        if (raw.table_id != table.id or raw.schema_version != table.schema_version or
            !std.mem.eql(u8, &raw.schema_digest, &schema_digest) or raw.policy_generation == 0 or
            // Policy-sensitive settings are frozen while this published
            // generation serves; unrelated settings may advance the global
            // catalog epoch without invalidating its immutable predicates.
            raw.catalog_epoch > settings.epoch or
            !std.mem.eql(u8, raw.principal, settings.scope.principal) or
            !std.mem.eql(u8, raw.database, settings.scope.database) or raw.records.len > 1024 or raw.roles.len > 256)
            return error.RowPolicyCatalogChanged;
        for (raw.roles, 0..) |role, i| {
            if (role.len == 0 or role.len > 128 or !std.unicode.utf8ValidateSlice(role)) return error.RowPolicyCatalogChanged;
            for (raw.roles[0..i]) |previous| if (std.mem.eql(u8, previous, role)) return error.RowPolicyCatalogChanged;
        }
        for (raw.records, 0..) |record, i| {
            try record.validate(table, schema_digest, settings);
            for (raw.records[0..i]) |prior| if (prior.id == record.id or std.ascii.eqlIgnoreCase(prior.name, record.name)) return error.InvalidRowPolicyRecord;
        }
        return .{ .arena = arena, .snapshot = raw, .column_count = table.columns.len };
    }

    pub fn deinit(self: *View) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn requireCurrent(self: *const View, generation: u64, catalog_epoch: u64, schema_version: u32) !void {
        if (self.snapshot.policy_generation != generation or self.snapshot.catalog_epoch != catalog_epoch or self.snapshot.schema_version != schema_version)
            return error.RowPolicyCatalogChanged;
    }
};

/// Owner-side evaluator for one pinned policy epoch and one authenticated
/// command. Construction partitions the applicable programs once, so a scan
/// only evaluates predicates for its command/roles. The caller must supply
/// typed cells in the pinned table's ordinal order and must revalidate the
/// policy generation at the commit boundary for mutations.
pub const Evaluator = struct {
    alloc: std.mem.Allocator,
    permissive: []const *const Predicate,
    restrictive: []const *const Predicate,
    required_columns: []const u32,
    column_count: usize,
    schema_version: u32,
    settings: *const setting_catalog.View,

    pub const Action = enum { select, insert, update_old, update_new, delete };

    pub fn init(alloc: std.mem.Allocator, view: *const View, settings: *const setting_catalog.View, command: Action) !Evaluator {
        return initForAuthenticatedRoles(alloc, view, settings, command, &.{});
    }

    /// Role memberships come only from an owner-verified principal proof;
    /// the metadata policy snapshot itself may never assert them. This keeps
    /// policy definitions and authentication claims under separate authority.
    pub fn initForAuthenticatedRoles(alloc: std.mem.Allocator, view: *const View, settings: *const setting_catalog.View, command: Action, authenticated_roles: []const []const u8) !Evaluator {
        return initForAuthenticatedPrincipal(alloc, view, settings, command, view.snapshot.principal, authenticated_roles);
    }

    /// Only owner-verified statement proofs may separate policy selection
    /// from expression identity. Never rewrite the settings principal to the
    /// view owner: current_user in USING predicates remains the caller.
    pub fn initForAuthenticatedPrincipal(alloc: std.mem.Allocator, view: *const View, settings: *const setting_catalog.View, command: Action, policy_principal: []const u8, authenticated_roles: []const []const u8) !Evaluator {
        if (view.snapshot.catalog_epoch > settings.epoch or
            !std.mem.eql(u8, view.snapshot.principal, settings.scope.principal) or
            !std.mem.eql(u8, view.snapshot.database, settings.scope.database) or
            view.snapshot.roles.len != 0) return error.RowPolicyCatalogChanged;
        var allow: std.ArrayList(*const Predicate) = .empty;
        errdefer allow.deinit(alloc);
        var restrict: std.ArrayList(*const Predicate) = .empty;
        errdefer restrict.deinit(alloc);
        const seen = try alloc.alloc(bool, view.column_count);
        defer alloc.free(seen);
        @memset(seen, false);
        for (view.snapshot.records) |*record| {
            const applies = switch (command) {
                .select => record.commands.select,
                .insert => record.commands.insert,
                .update_old, .update_new => record.commands.update,
                .delete => record.commands.delete,
            };
            if (!applies or !roleMatches(record.roles, policy_principal, authenticated_roles)) continue;
            const predicate: *const Predicate = switch (command) {
                .insert, .update_new => if (record.with_check) |*program| program else return error.InvalidRowPolicyRecord,
                .select, .delete, .update_old => if (record.using) |*program| program else return error.InvalidRowPolicyRecord,
            };
            // Require the claim before any permissive program can
            // short-circuit and before scanning even an empty table.
            for (predicate.instructions) |instruction| if (instruction.operation == .call and instruction.operation.call.function == .auth_attribute and settings.policy_tenant == null) return error.RowPolicyAuthenticationRequired;
            for (predicate.instructions) |instruction| if (instruction.operation == .column) {
                const ordinal = instruction.operation.column;
                if (ordinal >= seen.len) return error.InvalidRowPolicyProgram;
                seen[ordinal] = true;
            };
            if (record.permissive) try allow.append(alloc, predicate) else try restrict.append(alloc, predicate);
        }
        var required: std.ArrayList(u32) = .empty;
        errdefer required.deinit(alloc);
        for (seen, 0..) |needed, ordinal| if (needed) try required.append(alloc, @intCast(ordinal));
        const allow_slice = try allow.toOwnedSlice(alloc);
        errdefer alloc.free(allow_slice);
        const restrict_slice = try restrict.toOwnedSlice(alloc);
        errdefer alloc.free(restrict_slice);
        const required_slice = try required.toOwnedSlice(alloc);
        return .{ .alloc = alloc, .permissive = allow_slice, .restrictive = restrict_slice, .required_columns = required_slice, .column_count = view.column_count, .schema_version = view.snapshot.schema_version, .settings = settings };
    }

    pub fn deinit(self: *Evaluator) void {
        self.alloc.free(self.permissive);
        self.alloc.free(self.restrictive);
        self.alloc.free(self.required_columns);
        self.* = undefined;
    }

    /// SQL RLS grants only TRUE. FALSE and UNKNOWN both reject. An enabled
    /// table without an applicable permissive policy rejects by default.
    pub fn permits(self: *const Evaluator, alloc: std.mem.Allocator, cells: []const scalar.Datum) !bool {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        return self.permitsWithScratch(arena.allocator(), cells);
    }

    /// The cursor owns and resets `scratch` between rows. This avoids a fresh
    /// arena allocation per predicate evaluation on long scans.
    pub fn permitsWithScratch(self: *const Evaluator, scratch: std.mem.Allocator, cells: []const scalar.Datum) !bool {
        var granted = false;
        for (self.permissive) |program| {
            if (try evaluatePredicate(program, self.settings, scratch, cells)) {
                granted = true;
                break;
            }
        }
        if (!granted) return false;
        for (self.restrictive) |program| if (!try evaluatePredicate(program, self.settings, scratch, cells)) return false;
        return true;
    }
};

fn roleMatches(policy_roles: []const []const u8, principal: []const u8, authenticated_roles: []const []const u8) bool {
    for (policy_roles) |policy_role| {
        if (std.mem.eql(u8, policy_role, "PUBLIC")) return true;
        if (std.mem.eql(u8, policy_role, principal)) return true;
        for (authenticated_roles) |role| if (std.mem.eql(u8, policy_role, role)) return true;
    }
    return false;
}

fn evaluatePredicate(predicate: *const Predicate, settings: *const setting_catalog.View, alloc: std.mem.Allocator, cells: []const scalar.Datum) !bool {
    // Program owns no bytes here: the immutable catalog epoch owns the DAG.
    // The caller's short-lived scratch arena owns computed values for one row.
    const program: scalar.Program = .{
        .arena = undefined,
        .instructions = predicate.instructions,
        .root = predicate.root,
        .output_type = predicate.instructions[predicate.root].type,
        .parameter_types = &.{},
        .parameter_descriptors = &.{},
        .required_columns = &.{},
        .settings = settings,
    };
    const result = try program.evaluate(alloc, cells, &.{}, .{});
    if (result.sql_null) return false;
    if (result.value != .bool) return error.InvalidRowPolicyProgram;
    return result.value.bool;
}

test "row policy typed numeric and array predicates preserve native schema domains" {
    const Fake = struct {
        fn load(_: *anyopaque, _: std.mem.Allocator, scope: setting_catalog.Scope) !setting_catalog.RawSnapshot {
            return .{ .scope = scope, .epoch = 1, .definitions = &.{} };
        }
    };
    const a = std.testing.allocator;
    var marker: u8 = 0;
    var settings = try setting_catalog.View.capture(a, .{ .ptr = &marker, .load = Fake.load }, .{ .principal = "caller", .database = "default" }, &.{});
    defer settings.deinit();
    const columns = [_]sql_catalog.Column{
        .{ .name = "id", .path = "id", .type = .integer, .element_type = .int64 },
        .{ .name = "amount", .path = "amount", .type = .number, .element_type = .numeric },
        .{ .name = "tags", .path = "tags", .type = .array, .element_type = .text },
        .{ .name = "u", .path = "u", .type = .uuid, .element_type = .uuid },
    };
    var scalar_columns: [columns.len]scalar.Column = undefined;
    for (columns, &scalar_columns) |column, *out| out.* = .{
        .name = column.name,
        .type = column.type,
        .element_type = column.element_type,
        .nullable = column.nullable,
    };
    for ([_][]const u8{
        "id=1 AND amount>10 AND tags IS NOT NULL",
        "u='A0EEBC999C0B4EF8BB6D6BB9BD380A11'",
    }) |sql| {
        var parsed = try @import("../sql/compiler.zig").compileScalar(a, sql, .{});
        defer parsed.deinit();
        var program = try scalar.bindExpectedWithSettings(a, parsed.expression, &scalar_columns, &.{}, .boolean, .{}, &settings);
        defer program.deinit();
        try (Predicate{ .instructions = program.instructions, .root = program.root }).validate(&columns, &settings);
    }
}

test "row policy capture fences revocation and rejects client-writable setting dependencies" {
    const alloc = std.testing.allocator;
    const Setting = @import("settings.zig");
    const Fake = struct {
        fn load(_: *anyopaque, _: std.mem.Allocator, scope: Setting.Scope) !Setting.Snapshot {
            return .{ .scope = scope, .epoch = 7, .definitions = &.{.{ .identity = .{ .id = 4, .generation = 2 }, .name = "app.tenant", .kind = .string, .policy_sensitive = true, .default = .{ .string = "tenant-a" } }} };
        }
    };
    var dummy: u8 = 0;
    var settings = try setting_catalog.View.capture(alloc, .{ .ptr = &dummy, .load = Fake.load }, .{ .principal = "alice", .database = "main" }, &.{});
    defer settings.deinit();
    const table: sql_catalog.Table = .{ .id = 3, .physical_name = "table:3", .schema_version = 5, .columns = &.{.{ .name = "tenant", .path = "tenant", .type = .string }} };
    const predicate: Predicate = .{ .instructions = &.{.{ .type = .{ .kind = .boolean, .nullable = false }, .operation = .{ .literal = .{ .bool = true } } }}, .root = 0 };
    const record: Record = .{ .id = 9, .generation = 1, .table_id = 3, .schema_version = 5, .schema_digest = @splat(8), .name = "tenant_guard", .commands = .{ .select = true }, .roles = &.{"alice"}, .using = predicate };
    const FakePolicy = struct {
        fn load(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: []const u8) !Snapshot {
            return .{ .table_id = 3, .schema_version = 5, .schema_digest = @splat(8), .policy_generation = 11, .catalog_epoch = 7, .principal = "alice", .database = "main", .records = &.{record} };
        }
    };
    var view = try View.capture(alloc, .{ .ptr = &dummy, .load = FakePolicy.load }, table, @splat(8), &settings);
    defer view.deinit();
    const NewerUnrelatedSettingEpoch = struct {
        fn load(_: *anyopaque, _: std.mem.Allocator, scope: Setting.Scope) !Setting.Snapshot {
            return .{ .scope = scope, .epoch = 8, .definitions = &.{.{ .identity = .{ .id = 4, .generation = 2 }, .name = "app.tenant", .kind = .string, .policy_sensitive = true, .default = .{ .string = "tenant-a" } }} };
        }
    };
    var newer_settings = try setting_catalog.View.capture(alloc, .{ .ptr = &dummy, .load = NewerUnrelatedSettingEpoch.load }, .{ .principal = "alice", .database = "main" }, &.{});
    defer newer_settings.deinit();
    var view_at_newer_setting_epoch = try View.capture(alloc, .{ .ptr = &dummy, .load = FakePolicy.load }, table, @splat(8), &newer_settings);
    defer view_at_newer_setting_epoch.deinit();
    var evaluator_at_newer_setting_epoch = try Evaluator.init(alloc, &view_at_newer_setting_epoch, &newer_settings, .select);
    defer evaluator_at_newer_setting_epoch.deinit();
    try std.testing.expect(try evaluator_at_newer_setting_epoch.permits(alloc, &.{.{}}));
    try view.requireCurrent(11, 7, 5);
    try std.testing.expectError(error.RowPolicyCatalogChanged, view.requireCurrent(12, 7, 5));
    try std.testing.expectError(error.RowPolicyCatalogChanged, view.requireCurrent(11, 8, 5));
    var stale_table = table;
    stale_table.schema_version = 6;
    try std.testing.expectError(error.RowPolicyCatalogChanged, View.capture(alloc, .{ .ptr = &dummy, .load = FakePolicy.load }, stale_table, @splat(8), &settings));
    stale_table = table;
    stale_table.id = 4;
    try std.testing.expectError(error.RowPolicyCatalogChanged, View.capture(alloc, .{ .ptr = &dummy, .load = FakePolicy.load }, stale_table, @splat(8), &settings));
    const spoofed: Predicate = .{ .instructions = &.{
        .{ .type = .{ .kind = .string }, .operation = .{ .literal = .{ .string = "app.tenant" } } },
        .{ .type = .{ .kind = .string }, .operation = .{ .call = .{ .function = .current_setting, .args = &.{}, .setting_identity = .{ .id = 4, .generation = 1 } } } },
        .{ .type = .{ .kind = .boolean }, .operation = .{ .literal = .{ .bool = true } } },
    }, .root = 2 };
    try std.testing.expectError(error.SettingCatalogChanged, spoofed.validate(table.columns, &settings));
    const malformed: Predicate = .{ .instructions = &.{
        .{ .type = .{ .kind = .boolean }, .operation = .{ .literal = .{ .bool = true } } },
        .{ .type = .{ .kind = .boolean }, .operation = .{ .call = .{ .function = .starts_with, .args = &.{0} } } },
    }, .root = 1 };
    try std.testing.expectError(error.InvalidRowPolicyProgram, malformed.validate(table.columns, &settings));
}

test "owner policy evaluator combines permissive and restrictive programs with SQL null semantics" {
    const alloc = std.testing.allocator;
    const Fake = struct {
        fn load(_: *anyopaque, _: std.mem.Allocator, scope: @import("settings.zig").Scope) !@import("settings.zig").Snapshot {
            return .{ .scope = scope, .epoch = 5, .definitions = &.{} };
        }
    };
    var dummy: u8 = 0;
    var settings = try setting_catalog.View.capture(alloc, .{ .ptr = &dummy, .load = Fake.load }, .{ .principal = "alice", .database = "main" }, &.{});
    defer settings.deinit();
    const tenant_is_a: Predicate = .{ .instructions = &.{
        .{ .type = .{ .kind = .string }, .operation = .{ .column = 0 } },
        .{ .type = .{ .kind = .string }, .operation = .{ .literal = .{ .string = "a" } } },
        .{ .type = .{ .kind = .boolean }, .operation = .{ .binary = .{ .op = .eq, .left = 0, .right = 1 } } },
    }, .root = 2 };
    const visible: Predicate = .{ .instructions = &.{
        .{ .type = .{ .kind = .boolean }, .operation = .{ .column = 1 } },
    }, .root = 0 };
    const table: sql_catalog.Table = .{ .id = 7, .physical_name = "table:7", .schema_version = 3, .columns = &.{
        .{ .name = "tenant", .path = "tenant", .type = .string },
        .{ .name = "visible", .path = "visible", .type = .boolean },
    } };
    const records = [_]Record{
        .{ .id = 1, .generation = 1, .table_id = 7, .schema_version = 3, .schema_digest = @splat(9), .name = "tenant", .commands = .{ .select = true }, .roles = &.{"alice"}, .using = tenant_is_a },
        .{ .id = 2, .generation = 1, .table_id = 7, .schema_version = 3, .schema_digest = @splat(9), .name = "visible", .commands = .{ .select = true }, .roles = &.{"PUBLIC"}, .permissive = false, .using = visible },
    };
    const PolicyOwner = struct {
        fn load(_: *anyopaque, _: std.mem.Allocator, _: u64, _: []const u8, _: []const u8) !Snapshot {
            return .{ .table_id = 7, .schema_version = 3, .schema_digest = @splat(9), .policy_generation = 2, .catalog_epoch = 5, .principal = "alice", .database = "main", .records = &records };
        }
    };
    var view = try View.capture(alloc, .{ .ptr = &dummy, .load = PolicyOwner.load }, table, @splat(9), &settings);
    defer view.deinit();
    var alice = try Evaluator.init(alloc, &view, &settings, .select);
    defer alice.deinit();
    try std.testing.expect(try alice.permits(alloc, &.{ scalar.Datum.json(.{ .string = "a" }), scalar.Datum.json(.{ .bool = true }) }));
    try std.testing.expect(!try alice.permits(alloc, &.{ scalar.Datum.json(.{ .string = "b" }), scalar.Datum.json(.{ .bool = true }) }));
    try std.testing.expect(!try alice.permits(alloc, &.{ scalar.Datum.json(.{ .string = "a" }), scalar.Datum.json(.{ .bool = false }) }));
    try std.testing.expect(!try alice.permits(alloc, &.{ scalar.Datum.json(.{ .string = "a" }), .{} }));
    view.snapshot.principal = "bob";
    settings.scope.principal = "bob";
    var bob = try Evaluator.init(alloc, &view, &settings, .select);
    defer bob.deinit();
    try std.testing.expect(!try bob.permits(alloc, &.{ scalar.Datum.json(.{ .string = "a" }), scalar.Datum.json(.{ .bool = true }) }));
    var bob_with_verified_role = try Evaluator.initForAuthenticatedRoles(alloc, &view, &settings, .select, &.{"alice"});
    defer bob_with_verified_role.deinit();
    try std.testing.expect(try bob_with_verified_role.permits(alloc, &.{ scalar.Datum.json(.{ .string = "a" }), scalar.Datum.json(.{ .bool = true }) }));
    var owner_delegated = try Evaluator.initForAuthenticatedPrincipal(alloc, &view, &settings, .select, "alice", &.{});
    defer owner_delegated.deinit();
    try std.testing.expect(try owner_delegated.permits(alloc, &.{ scalar.Datum.json(.{ .string = "a" }), scalar.Datum.json(.{ .bool = true }) }));
    try std.testing.expectEqualStrings("bob", owner_delegated.settings.scope.principal);
    try std.testing.expectEqualStrings("bob", view.snapshot.principal);
    view.snapshot.principal = "alice";
    settings.scope.principal = "alice";
    var insert = try Evaluator.init(alloc, &view, &settings, .insert);
    defer insert.deinit();
    try std.testing.expect(!try insert.permits(alloc, &.{ scalar.Datum.json(.{ .string = "a" }), scalar.Datum.json(.{ .bool = true }) }));
}

/// Bounded feature projection for the opaque owner install snapshot. Malformed
/// input conservatively requires the new decoder; semantic validation remains
/// in the normal install path. Row strings are skipped without allocation.
pub fn requiresSchemaPairDecoder(bytes: []const u8) bool {
    if (bytes.len == 0) return false;
    if (bytes.len > 4 * 1024 * 1024) return true;
    var memory: [4096]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&memory);
    var scanner = std.json.Scanner.initCompleteInput(fixed.allocator(), bytes);
    defer scanner.deinit();
    if ((scanner.next() catch return true) != .object_begin) return true;
    while ((scanner.peekNextTokenType() catch return true) != .object_end) {
        const key = scanner.nextAllocMax(fixed.allocator(), .alloc_if_needed, 1024) catch return true;
        const paired = switch (key) {
            .string => |name| std.mem.eql(u8, name, "schema_pair"),
            .allocated_string => |name| value: {
                defer fixed.allocator().free(name);
                break :value std.mem.eql(u8, name, "schema_pair");
            },
            else => return true,
        };
        if (paired and (scanner.peekNextTokenType() catch return true) != .null) return true;
        scanner.skipValue() catch return true;
    }
    _ = scanner.next() catch return true;
    return (scanner.next() catch return true) != .end_of_document;
}

test "row-policy coupled schema decoder projects captured snapshot before historical selectors" {
    try std.testing.expect(!requiresSchemaPairDecoder("{}"));
    try std.testing.expect(!requiresSchemaPairDecoder("{\"schema_pair\":null}"));
    try std.testing.expect(!requiresSchemaPairDecoder("{\"name\":\"schema_pair\"}"));
    try std.testing.expect(requiresSchemaPairDecoder("{\"schema_pair\":{}}"));
    try std.testing.expect(requiresSchemaPairDecoder("{\"schema_p\\u0061ir\":{}}"));
    try std.testing.expect(requiresSchemaPairDecoder("{"));
}

test "row-policy coupled schema optional snapshot field preserves historical ordinary bytes" {
    const a = std.testing.allocator;
    const snapshot: InstallSnapshot = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .policy_generation = 2, .catalog_epoch = 3, .phase = .pending_install, .records = &.{}, .settings = &.{} };
    const actual = try std.json.Stringify.valueAlloc(a, snapshot, .{});
    defer a.free(actual);
    const old = try std.json.Stringify.valueAlloc(a, .{ .table_id = snapshot.table_id, .schema_version = snapshot.schema_version, .schema_digest = snapshot.schema_digest, .policy_generation = snapshot.policy_generation, .catalog_epoch = snapshot.catalog_epoch, .phase = snapshot.phase, .records = snapshot.records, .settings = snapshot.settings }, .{});
    defer a.free(old);
    try std.testing.expectEqualStrings(old, actual);
}
