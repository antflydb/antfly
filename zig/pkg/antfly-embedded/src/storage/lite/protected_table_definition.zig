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

//! Catalog and native storage share a single definition for managed values.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const A = std.mem.Allocator;
const roles = @import("../../usermgr/row_policy_authority.zig");
const contract = @import("../../common/secret_contract.zig");
const columns = @import("protected_column_schema.zig");
const keys = @import("../../common/primary_key_policy.zig");

pub const IndexReadRole = struct {
    index: []const u8,
    role: []const u8,
};

pub const FileCipherOption = enum {
    @"aes256-gcm",

    pub fn suite(self: FileCipherOption) @import("file_cipher.zig").Suite {
        return switch (self) {
            .@"aes256-gcm" => .aes256_gcm,
        };
    }
};

pub const InitialWrappingKeys = struct {
    file: []const u8,
    field: []const u8,

    fn validate(self: InitialWrappingKeys) !void {
        try contract.validateName(self.file);
        try contract.validateName(self.field);
    }
};

/// Immutable enrollment; changing its meaning requires an explicit migration.
pub const Policy = struct {
    id: [16]u8,
    database: []const u8,
    table: []const u8,
    table_id: u64,
    field: []const u8 = "",
    generation: u64,
    catalog_epoch: u64,
    read_role: []const u8,
    write_role: []const u8,
    decrypt_role: []const u8 = "",
    /// Older enrollments used ordinary logical table role proofs.
    proof_binding: ?struct { namespace: []const u8, physical_name: []const u8 } = null,
    /// A policy may protect several paths or binary columns with one grant.
    /// Preserve the single-field wire format for existing files.
    fields: []const []const u8 = &.{},
    /// When present, each role covers the field at the same position.
    decrypt_roles: []const []const u8 = &.{},
    index_read_roles: []const IndexReadRole = &.{},
    /// Binds a clustered enrollment and its replica checkpoints to the
    /// chosen Lite suite. Older enrollments omit this field from the digest.
    file_cipher: ?FileCipherOption = null,
    /// Keys required on each replica before acknowledging a fresh enrollment.
    initial_wrapping_keys: ?InitialWrappingKeys = null,

    pub fn jsonStringify(self: Policy, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(Policy).@"struct".field_names) |name| {
            const emit = if (comptime std.mem.eql(u8, name, "proof_binding"))
                self.proof_binding != null
            else if (comptime std.mem.eql(u8, name, "fields"))
                self.fields.len != 0
            else if (comptime std.mem.eql(u8, name, "decrypt_roles"))
                self.decrypt_roles.len != 0
            else if (comptime std.mem.eql(u8, name, "index_read_roles"))
                self.index_read_roles.len != 0
            else if (comptime std.mem.eql(u8, name, "file_cipher"))
                self.file_cipher != null
            else if (comptime std.mem.eql(u8, name, "initial_wrapping_keys"))
                self.initial_wrapping_keys != null
            else if (comptime std.mem.eql(u8, name, "decrypt_role"))
                self.decrypt_roles.len == 0 or self.decrypt_role.len != 0
            else if (comptime std.mem.eql(u8, name, "field"))
                self.fields.len == 0 or self.field.len != 0
            else
                true;
            if (emit) {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }

    fn validate(p: Policy, relational: bool) !void {
        if (std.mem.allEqual(u8, &p.id, 0) or p.table_id == 0 or p.generation == 0 or p.catalog_epoch == 0) return error.InvalidProtectedFieldPolicy;
        inline for (.{ p.database, p.table, p.read_role, p.write_role }) |name| {
            if (name.len == 0 or name.len > roles.maximum_name_bytes) return error.InvalidProtectedFieldPolicy;
            try contract.validateName(name);
        }
        if (p.principalScope(.read).managed_table) |managed| if (!managed.valid()) return error.InvalidProtectedFieldPolicy;
        try validateFields(p.field, p.fields, relational);
        try validateDecryptRoles(p.read_role, p.decrypt_role, p.decrypt_roles, p.fields.len);
        try validateIndexReadRoles(p.index_read_roles, relational);
        if (p.initial_wrapping_keys) |pins| try pins.validate();
    }

    pub fn paths(p: *const Policy) []const []const u8 {
        return if (p.fields.len != 0) p.fields else (&p.field)[0..1];
    }

    pub fn nested(p: Policy) bool {
        for (p.paths()) |path| {
            if (std.mem.indexOfScalar(u8, path, '.') != null) return true;
        }
        return false;
    }

    /// Use this scope when the authenticated user manager signs a statement.
    pub fn principalScope(p: Policy, access: roles.Access) roles.Scope {
        const managed: ?roles.ManagedTable = if (p.proof_binding) |b| .{ .policy_id = p.id, .namespace = b.namespace, .physical_name = b.physical_name } else null;
        return .{ .managed_table = managed, .database = p.database, .table = p.table, .table_id = p.table_id, .policy_generation = p.generation, .catalog_epoch = p.catalog_epoch, .access = access };
    }
};

const managed_document = @import("antfly_public_limits").managed_document;
pub const validField = managed_document.validField;
pub const validPath = managed_document.validPath;
pub const max_path_depth = managed_document.max_path_depth;
pub const max_protected_fields = 16;

pub const DocumentPath = enum { public, private, overlaps_private };

/// Both filter operands and mutation targets use the same field lineage.
/// A parent would reveal a protected child. A child would inspect a
/// protected value before the owner has authorized decryption.
pub fn classifyPath(fields: []const []const u8, path: []const u8) DocumentPath {
    for (fields) |field| {
        if (std.mem.eql(u8, path, field)) return .private;
        if (ancestorPath(path, field) or ancestorPath(field, path)) return .overlaps_private;
    }
    return .public;
}

pub fn ancestorPath(parent: []const u8, child: []const u8) bool {
    return child.len > parent.len and child[parent.len] == '.' and std.mem.startsWith(u8, child, parent);
}

fn validateFields(field: []const u8, fields: []const []const u8, relational: bool) !void {
    if (fields.len == 0) {
        if (!validPath(field, !relational)) return error.InvalidProtectedFieldPolicy;
        try contract.validateName(field);
        return;
    }
    if (field.len != 0 or fields.len > max_protected_fields) return error.InvalidProtectedFieldPolicy;
    for (fields, 0..) |path, index| {
        if (!validPath(path, !relational)) return error.InvalidProtectedFieldPolicy;
        try contract.validateName(path);
        for (fields[0..index]) |previous| {
            if (std.mem.eql(u8, path, previous) or ancestorPath(path, previous) or ancestorPath(previous, path))
                return error.InvalidProtectedFieldPolicy;
        }
    }
}

fn validateDecryptRoles(reader: []const u8, shared: []const u8, individual: []const []const u8, field_count: usize) !void {
    if (individual.len != 0 and (shared.len != 0 or individual.len != field_count))
        return error.InvalidProtectedFieldPolicy;
    const roles_to_check = if (individual.len != 0) individual else &.{shared};
    for (roles_to_check) |role| {
        if (role.len == 0 or role.len > roles.maximum_name_bytes or
            std.ascii.eqlIgnoreCase(reader, role) or std.ascii.eqlIgnoreCase(role, "PUBLIC"))
            return error.InvalidProtectedFieldPolicy;
        try contract.validateName(role);
    }
}

fn validateIndexReadRoles(grants: []const IndexReadRole, relational: bool) !void {
    if (grants.len == 0) return;
    if (!relational or grants.len > columns.max_indexes) return error.InvalidProtectedColumnPolicy;
    for (grants, 0..) |grant, i| {
        if (!validField(grant.index)) return error.InvalidProtectedColumnPolicy;
        try validateSqlRole(grant.role);
        for (grants[0..i]) |previous| {
            if (std.mem.eql(u8, previous.index, grant.index)) return error.InvalidProtectedColumnPolicy;
        }
    }
}

pub const Grants = struct {
    field: []const u8 = "",
    read_role: []const u8,
    write_role: []const u8,
    decrypt_role: []const u8 = "",
    fields: []const []const u8 = &.{},
    /// When present, each role covers the field at the same position.
    decrypt_roles: []const []const u8 = &.{},
    index_read_roles: []const IndexReadRole = &.{},
    file_cipher: ?FileCipherOption = null,
    initial_wrapping_keys: ?InitialWrappingKeys = null,
};

pub const Declaration = struct {
    grants: Grants,
    relational_schema: ?[]const u8,
};

pub const Input = struct {
    value: std.json.Value,
    relational: bool,

    /// Classify before authorization. A protected mode selects one native
    /// owner. An ordinary mode cannot silently discard a protected declaration.
    pub fn parse(a: A, bytes: []const u8) !?Input {
        const value = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
        if (value != .object) return error.InvalidArgument;
        const mode = value.object.get("storage_mode");
        const relational = if (mode) |m| m == .string and std.mem.eql(u8, m.string, "protected_relational") else false;
        const document = if (mode) |m| m == .string and std.mem.eql(u8, m.string, "protected_document") else false;
        if (!relational and !document) {
            if (value.object.contains("managed_encryption")) return error.InvalidProtectedFieldPolicy;
            return null;
        }
        return .{ .value = value, .relational = relational };
    }

    /// Normalize after the host has authorized enrollment. Returned strings
    /// and the parsed object use the caller's request arena.
    pub fn declaration(self: *Input, a: A) !Declaration {
        const raw = self.value.object.fetchOrderedRemove("managed_encryption") orelse return error.InvalidProtectedFieldPolicy;
        if (!self.relational and self.value.object.count() != 1) return error.InvalidProtectedFieldPolicy;
        const grants = try record_reader.parseFromValueLeaky(Grants, a, raw.value, .{ .allocate = .alloc_always });
        try validateFields(grants.field, grants.fields, self.relational);
        try validateDecryptRoles(grants.read_role, grants.decrypt_role, grants.decrypt_roles, grants.fields.len);
        try validateIndexReadRoles(grants.index_read_roles, self.relational);
        if (grants.initial_wrapping_keys) |pins| try pins.validate();
        self.value.object.getPtr("storage_mode").?.* = .{ .string = if (self.relational) "relational" else "document" };
        return .{ .grants = grants, .relational_schema = if (self.relational) try std.json.Stringify.valueAlloc(a, self.value, .{}) else null };
    }
};

pub const Definition = struct {
    issuer: []const u8,
    policy: Policy,
    relational_schema: ?[]const u8 = null,

    /// Parse the schema in the caller's arena so native storage can keep the
    /// validated binary row layout and metadata can validate before persisting.
    pub fn validate(self: Definition, a: A) !?columns.Schema {
        if (self.issuer.len == 0) return error.InvalidProtectedFieldPolicy;
        try self.policy.validate(self.relational_schema != null);
        const schema = self.relational_schema orelse return null;
        try validateSqlRole(self.policy.read_role);
        try validateSqlRole(self.policy.write_role);
        if (self.policy.decrypt_roles.len == 0) {
            try validateSqlRole(self.policy.decrypt_role);
        } else for (self.policy.decrypt_roles) |role| try validateSqlRole(role);
        var parsed = try columns.parseColumns(a, schema, self.policy.paths());
        if (self.policy.index_read_roles.len != 0) {
            const indexes = try a.dupe(columns.Index, parsed.indexes);
            for (self.policy.index_read_roles) |grant| {
                for (indexes) |*index| {
                    if (!std.mem.eql(u8, index.name, grant.index)) continue;
                    index.read_role = try a.dupe(u8, grant.role);
                    break;
                } else return error.InvalidProtectedColumnPolicy;
            }
            parsed.indexes = indexes;
        }
        return parsed;
    }

    pub fn digest(self: Definition, a: A) ![32]u8 {
        const description = try std.json.Stringify.valueAlloc(a, self.policy, .{});
        defer a.free(description);
        return keys.managedTablePolicyDigest(description, self.issuer, self.relational_schema);
    }
};

fn validateSqlRole(role: []const u8) !void {
    if (role.len != 32 or std.mem.allEqual(u8, role, '0')) return error.InvalidProtectedColumnPolicy;
    for (role) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.InvalidProtectedColumnPolicy;
}
