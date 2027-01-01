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

//! Statement-scoped role proof. Only an authenticated user manager may mint
//! this after pinning the effective role graph under its mutation mutex. The
//! owner verifies it against the exact table and policy epoch before admitting
//! a bounded statement; wire-supplied role lists have no authority.
const std = @import("std");
const record_reader = @import("antfly-json").records;

pub const ttl_seconds: i64 = 30;
pub const maximum_token_bytes: usize = 16 * 1024;
pub const maximum_document_filter_bytes: usize = @import("antfly_public_limits").managed_document.max_filter_bytes;
// Each nonempty JSON string needs two quotes, one byte and a separator.
// Bound general role closures by the proof envelope. SQL role instances
// have a separate bound for the fixed-size alias validation bitmap.
const maximum_payload_bytes = (maximum_token_bytes - 68) * 3 / 4;
pub const maximum_roles: usize = maximum_payload_bytes / 4;
const maximum_sql_instances = 128;

/// Private staged-intent witness, not a credential. Unfiltered statements keep
/// an allocation-free sentinel; a changed resolved predicate fences commit.
pub const no_filter_digest: [32]u8 = @splat(0);
pub fn filterDigest(resolved: ?[]const u8) [32]u8 {
    const bytes = resolved orelse return no_filter_digest;
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly:mandatory-row-filter:v1\x00");
    hash.update(bytes);
    var result: [32]u8 = undefined;
    hash.final(&result);
    return result;
}

/// Private service transport only; never put principal capabilities in URLs.
pub const principal_header = "X-Antfly-Row-Policy-Principal";
pub const database_header = "X-Antfly-Row-Policy-Database";
pub const maximum_name_bytes: usize = @import("antfly_public_limits").managed_document.max_name_bytes;

pub const Access = enum { read, write };

/// Deterministic, atomic mutation nonadmission. These must cross participant
/// HTTP and replicated apply unchanged so denial cannot stall the Raft log.
/// Missing owner keys, corruption and active-reader pressure are not denials.
pub const MutationRejection = error{
    Forbidden,
    RowPolicyAuthenticationRequired,
    RowPolicyCatalogChanged,
    RowPolicyDenied,
    RowPolicyMutationUnsupported,
    RowPolicyUnsupported,
};

pub fn mutationRejection(err: anyerror) ?MutationRejection {
    inline for (@typeInfo(MutationRejection).error_set.error_names.?) |name| {
        const candidate = @field(MutationRejection, name);
        if (err == candidate) return candidate;
    }
    return null;
}

/// Per-row command provenance carried by the private native predicate/intent
/// envelope, covered by durable sealing and authenticated native transport.
/// Ordinary REST mutations retain their existing native action semantics.
pub const MutationRequirement = enum(u8) {
    native,
    insert,
    insert_select,
    update,
    update_select,
    delete,
    delete_select,

    pub fn requiresSelect(self: MutationRequirement) bool {
        return self == .insert_select or self == .update_select or self == .delete_select;
    }
    pub fn isInsert(self: MutationRequirement) bool {
        return self == .insert or self == .insert_select;
    }
    pub fn isUpdate(self: MutationRequirement) bool {
        return self == .update or self == .update_select;
    }
    pub fn isDelete(self: MutationRequirement) bool {
        return self == .delete or self == .delete_select;
    }
};

/// Authenticated SQL execution intent, never a public request field. Mutation
/// scans use their own USING policy; SELECT is an additional requirement only
/// when the statement actually reads target columns or returns their values.
pub const Purpose = enum {
    ordinary,
    update,
    update_select,
    delete,
    delete_select,
    normalize,
    normalize_select,
    integrity,
    sql_write,
    tenant_sql_v1,

    pub fn sqlMutation(self: Purpose) bool {
        return self == .sql_write or self == .tenant_sql_v1;
    }

    pub fn requiresWritePermission(self: Purpose) bool {
        return self != .ordinary;
    }
    pub fn normalizationOnly(self: Purpose) bool {
        return self == .normalize or self == .normalize_select;
    }
    pub fn requiresSelectPermission(self: Purpose) bool {
        return self == .update_select or self == .delete_select or self == .normalize_select;
    }
};

pub const ManagedTable = struct {
    policy_id: [16]u8,
    namespace: []const u8,
    physical_name: []const u8,

    pub fn valid(self: ManagedTable) bool {
        return !std.mem.allEqual(u8, &self.policy_id, 0) and validName(self.namespace) and
            self.physical_name.len != 0 and self.physical_name.len <= 1024 and
            std.mem.indexOfScalar(u8, self.physical_name, 0) == null and std.unicode.utf8ValidateSlice(self.physical_name);
    }
};

pub const Scope = struct {
    /// Immutable managed enrollment. Bound as authenticated data in m1 proofs.
    managed_table: ?ManagedTable = null,
    // Admission-only fences. Never serialized as authority by the signer.
    admitted_instance: ?[16]u8 = null,
    admitted_metadata: ?[]const u8 = null,
    partition: ?@import("../system_catalog/table_partitions.zig").Route = null,
    table_id: u64,
    table: []const u8,
    database: []const u8,
    policy_generation: u64,
    catalog_epoch: u64,
    access: Access = .read,
    purpose: Purpose = .ordinary,
};

/// Only carry the tenant identifier. Arbitrary user metadata may include
/// secrets and is never copied into a storage proof. Invalid values yield
/// no claim, so policies requiring the attribute deny admission.
pub fn tenantFromMetadata(a: std.mem.Allocator, metadata: []const u8) !?[]const u8 {
    return tenant_scope.selected(a, metadata) catch |err| switch (err) {
        error.InvalidTenantClaim => null,
        else => return err,
    };
}

pub const tenant_scope = @import("tenant_scope.zig");

pub const PinnedRoles = struct {
    principal: []const u8,
    /// Read-only view delegation selects policies as this principal while SQL
    /// expressions/settings continue to observe the authenticated caller.
    policy_principal: ?[]const u8 = null,
    setting_principal: ?[]const u8 = null,
    tenant_id: ?[]const u8 = null,
    /// Exclusive expiration of a verified upstream credential, if any.
    expires_before: ?i64 = null,
    roles: []const []const u8,
    /// Canonical UUID hex authenticated by SQL catalog admission. Native
    /// Casbin role strings cannot manufacture these typed claims.
    sql_roles: []const []const u8 = &.{},
    document_projection: []const []const u8 = &.{},
    document_filter_json: ?[]const u8 = null,
    /// Bit i selects private column i in the signed policy generation.
    sql_projection: ?u16 = null,
    managed_principal_instance: ?[16]u8 = null,
    auth_revision: u64,
};

pub const Payload = struct {
    partition: ?@import("../system_catalog/table_partitions.zig").Route = null,
    principal: []const u8,
    policy_principal: ?[]const u8 = null,
    setting_principal: ?[]const u8 = null,
    tenant_id: ?[]const u8 = null,
    roles: []const []const u8,
    /// Canonical UUID hex authenticated by SQL catalog admission. Native
    /// Casbin role strings cannot manufacture these typed claims.
    sql_roles: []const []const u8 = &.{},
    document_projection: []const []const u8 = &.{},
    document_filter_json: ?[]const u8 = null,
    /// Bit i selects private column i in the signed policy generation.
    sql_projection: ?u16 = null,
    managed_principal_instance: ?[16]u8 = null,
    auth_revision: u64,
    table_id: u64,
    table: []const u8,
    database: []const u8,
    policy_generation: u64,
    catalog_epoch: u64,
    access: Access,
    expires: i64,
    purpose: Purpose = .ordinary,

    /// Protected document leaves are strings below object keys. Match the
    /// same dotted prefixes and single-component wildcards as projectLookupView.
    /// Exclusions run after all includes, regardless of their wire order.
    pub fn selectsDocumentPath(self: *const Payload, path: []const u8) bool {
        var has_include = false;
        var included = false;
        for (self.document_projection) |pattern| {
            const exclude = std.mem.startsWith(u8, pattern, "-");
            if (!exclude) has_include = true;
            var parts = std.mem.tokenizeScalar(u8, if (exclude) pattern[1..] else pattern, '.');
            var keys = std.mem.tokenizeScalar(u8, path, '.');
            var matches = false;
            while (parts.next()) |part| {
                const key = keys.next() orelse {
                    matches = false;
                    break;
                };
                matches = std.mem.eql(u8, part, "*") or std.mem.eql(u8, part, key);
                if (!matches) break;
            }
            if (!matches) continue;
            if (exclude) return false;
            included = true;
        }
        return !has_include or included;
    }

    pub fn jsonStringify(self: Payload, writer: anytype) !void {
        // A managed grant must bind both its tenant and its projection.
        // Never let a narrower wire layout discard either claim.
        if (self.document_filter_json != null or
            (self.tenant_id != null and (self.document_projection.len != 0 or self.sql_projection != null or self.managed_principal_instance != null)))
        {
            try writer.beginObject();
            inline for (comptime std.meta.fieldNames(Payload)) |name| {
                // Unfiltered grants retain their existing representation.
                if (!std.mem.eql(u8, name, "document_filter_json") or self.document_filter_json != null) {
                    try writer.objectField(name);
                    try writer.write(@field(self, name));
                }
            }
            return writer.endObject();
        }
        // Preserve the canonical wire shape of existing proofs without
        // attributes. Older readers reject unknown claims.
        if (self.tenant_id != null) return writer.write(.{
            .partition = self.partition,
            .principal = self.principal,
            .policy_principal = self.policy_principal,
            .setting_principal = self.setting_principal,
            .tenant_id = self.tenant_id,
            .roles = self.roles,
            .sql_roles = self.sql_roles,
            .auth_revision = self.auth_revision,
            .table_id = self.table_id,
            .table = self.table,
            .database = self.database,
            .policy_generation = self.policy_generation,
            .catalog_epoch = self.catalog_epoch,
            .access = self.access,
            .expires = self.expires,
            .purpose = self.purpose,
        });
        // Strict older readers reject projected grants. Keep all ordinary
        // proofs byte-compatible and never retry a projected read without it.
        if (self.document_projection.len != 0) return writer.write(.{
            .principal = self.principal,
            .roles = self.roles,
            .document_projection = self.document_projection,
            .auth_revision = self.auth_revision,
            .table_id = self.table_id,
            .table = self.table,
            .database = self.database,
            .policy_generation = self.policy_generation,
            .catalog_epoch = self.catalog_epoch,
            .access = self.access,
            .expires = self.expires,
        });
        if (self.sql_projection) |mask| return writer.write(.{
            .principal = self.principal,
            .roles = self.roles,
            .sql_roles = self.sql_roles,
            .sql_projection = mask,
            .auth_revision = self.auth_revision,
            .table_id = self.table_id,
            .table = self.table,
            .database = self.database,
            .policy_generation = self.policy_generation,
            .catalog_epoch = self.catalog_epoch,
            .access = self.access,
            .expires = self.expires,
        });
        if (self.managed_principal_instance) |instance| return writer.write(.{
            .principal = self.principal,
            .roles = self.roles,
            .sql_roles = self.sql_roles,
            .managed_principal_instance = instance,
            .auth_revision = self.auth_revision,
            .table_id = self.table_id,
            .table = self.table,
            .database = self.database,
            .policy_generation = self.policy_generation,
            .catalog_epoch = self.catalog_epoch,
            .access = self.access,
            .expires = self.expires,
        });
        if (self.partition != null) return writer.write(.{ .partition = self.partition, .principal = self.principal, .policy_principal = self.policy_principal, .setting_principal = self.setting_principal, .roles = self.roles, .sql_roles = self.sql_roles, .auth_revision = self.auth_revision, .table_id = self.table_id, .table = self.table, .database = self.database, .policy_generation = self.policy_generation, .catalog_epoch = self.catalog_epoch, .access = self.access, .expires = self.expires, .purpose = self.purpose });
        if (self.sql_roles.len != 0) return writer.write(.{
            .principal = self.principal,
            .policy_principal = self.policy_principal,
            .setting_principal = self.setting_principal,
            .roles = self.roles,
            .sql_roles = self.sql_roles,
            .auth_revision = self.auth_revision,
            .table_id = self.table_id,
            .table = self.table,
            .database = self.database,
            .policy_generation = self.policy_generation,
            .catalog_epoch = self.catalog_epoch,
            .access = self.access,
            .expires = self.expires,
            .purpose = self.purpose,
        });
        if (self.purpose != .ordinary) return writer.write(.{
            .principal = self.principal,
            .policy_principal = self.policy_principal,
            .setting_principal = self.setting_principal,
            .roles = self.roles,
            .auth_revision = self.auth_revision,
            .table_id = self.table_id,
            .table = self.table,
            .database = self.database,
            .policy_generation = self.policy_generation,
            .catalog_epoch = self.catalog_epoch,
            .access = self.access,
            .expires = self.expires,
            .purpose = self.purpose,
        });
        // Ordinary proofs retain their original shape for strict older
        // decoders. View extensions require the coordinated view capability.
        if (self.policy_principal == null and self.setting_principal == null) return writer.write(.{
            .principal = self.principal,
            .roles = self.roles,
            .auth_revision = self.auth_revision,
            .table_id = self.table_id,
            .table = self.table,
            .database = self.database,
            .policy_generation = self.policy_generation,
            .catalog_epoch = self.catalog_epoch,
            .access = self.access,
            .expires = self.expires,
        });
        return writer.write(.{
            .principal = self.principal,
            .policy_principal = self.policy_principal,
            .setting_principal = self.setting_principal,
            .roles = self.roles,
            .auth_revision = self.auth_revision,
            .table_id = self.table_id,
            .table = self.table,
            .database = self.database,
            .policy_generation = self.policy_generation,
            .catalog_epoch = self.catalog_epoch,
            .access = self.access,
            .expires = self.expires,
        });
    }
};

pub fn sign(
    alloc: std.mem.Allocator,
    secret: []const u8,
    issuer: []const u8,
    pinned: PinnedRoles,
    scope: Scope,
    now_seconds: i64,
) ![]u8 {
    if (secret.len < 32 or issuer.len == 0) return error.RowPolicyAuthorityUnavailable;
    if (scope.managed_table) |managed| {
        if (scope.partition != null or !managed.valid()) return error.InvalidRowPolicyPrincipal;
    }
    if (scope.partition) |route| {
        route.validate() catch return error.InvalidRowPolicyPrincipal;
        if (scope.table_id != route.child_id) return error.InvalidRowPolicyPrincipal;
    }
    if ((scope.purpose.sqlMutation() and scope.access != .write) or
        (scope.purpose != .ordinary and !scope.purpose.sqlMutation() and scope.access != .read)) return error.InvalidRowPolicyPrincipal;
    if (!validName(pinned.principal) or !validName(scope.table) or !validName(scope.database) or
        pinned.roles.len > maximum_roles or pinned.auth_revision == 0 or scope.table_id == 0 or
        scope.policy_generation == 0 or scope.catalog_epoch == 0)
        return error.InvalidRowPolicyPrincipal;
    var role_bytes: usize = 0;
    for (pinned.roles) |role| {
        if (!validName(role)) return error.InvalidRowPolicyPrincipal;
        role_bytes += role.len + 3;
        if (role_bytes > maximum_payload_bytes) return error.InvalidRowPolicyPrincipal;
    }
    if (!validManagedProjection(pinned, scope)) return error.InvalidRowPolicyPrincipal;
    if (!validRoleClaims(pinned.roles, pinned.sql_roles)) return error.InvalidRowPolicyPrincipal;
    if (pinned.managed_principal_instance) |instance| {
        if (!validManagedPrincipal(instance, scope, pinned.sql_roles) or
            pinned.policy_principal != null or pinned.setting_principal != null) return error.InvalidRowPolicyPrincipal;
    }
    if (pinned.policy_principal) |principal| {
        if (!validName(principal) or scope.access != .read) return error.InvalidRowPolicyPrincipal;
    }
    if (pinned.tenant_id) |tenant| if (!validName(tenant)) return error.InvalidRowPolicyPrincipal;
    if (pinned.setting_principal) |principal| if (!validName(principal)) return error.InvalidRowPolicyPrincipal;
    const deadline = try std.math.add(i64, now_seconds, ttl_seconds);
    const expires = if (pinned.expires_before) |end| blk: {
        if (end <= now_seconds) return error.RowPolicyAuthenticationRequired;
        break :blk @min(deadline, end - 1);
    } else deadline;
    const payload = try std.json.Stringify.valueAlloc(alloc, Payload{
        .principal = pinned.principal,
        .policy_principal = pinned.policy_principal,
        .setting_principal = pinned.setting_principal,
        .tenant_id = pinned.tenant_id,
        .roles = pinned.roles,
        .document_projection = pinned.document_projection,
        .document_filter_json = pinned.document_filter_json,
        .sql_projection = pinned.sql_projection,
        .sql_roles = pinned.sql_roles,
        .managed_principal_instance = pinned.managed_principal_instance,
        .auth_revision = pinned.auth_revision,
        .table_id = scope.table_id,
        .table = scope.table,
        .database = scope.database,
        .policy_generation = scope.policy_generation,
        .catalog_epoch = scope.catalog_epoch,
        .access = scope.access,
        .partition = scope.partition,
        .expires = expires,
        .purpose = scope.purpose,
    }, .{});
    defer alloc.free(payload);
    const payload_size = std.base64.url_safe_no_pad.Encoder.calcSize(payload.len);
    if (payload_size + 68 > maximum_token_bytes) return error.InvalidRowPolicyPrincipal;
    const encoded = try alloc.alloc(u8, payload_size);
    defer alloc.free(encoded);
    _ = std.base64.url_safe_no_pad.Encoder.encode(encoded, payload);
    const mac = digest(secret, issuer, encoded, scope.managed_table);
    const hex = std.fmt.bytesToHex(mac, .lower);
    return std.fmt.allocPrint(alloc, "{s}:{s}:{s}", .{ proofPrefix(scope.partition != null, scope.managed_table), encoded, &hex });
}

/// The returned parsed value owns the verified principal and role slices.
pub fn verify(
    alloc: std.mem.Allocator,
    secret: []const u8,
    issuer: []const u8,
    scope: Scope,
    now_seconds: i64,
    token: []const u8,
) !std.json.Parsed(Payload) {
    var parsed = try decodeAuthenticated(alloc, secret, issuer, token, scope.partition != null, scope.managed_table);
    errdefer parsed.deinit();
    try requireScope(parsed.value, scope, now_seconds);
    return parsed;
}

pub fn verifyPartition(alloc: std.mem.Allocator, secret: []const u8, issuer: []const u8, scope: Scope, member: @import("../system_catalog/table_partitions.zig").Membership, now_seconds: i64, token: []const u8) !std.json.Parsed(Payload) {
    if (scope.managed_table != null) return error.Forbidden;
    var parsed = try decodeAuthenticated(alloc, secret, issuer, token, true, null);
    errdefer parsed.deinit();
    const route = parsed.value.partition orelse return error.Forbidden;
    try route.require(member);
    var expected = scope;
    expected.partition = route;
    expected.policy_generation = if (member.parent_policy.enabled) member.parent_policy.generation else member.membership_generation;
    expected.catalog_epoch = if (member.parent_policy.enabled) member.parent_policy.catalog_epoch else member.membership_generation;
    try requireScope(parsed.value, expected, now_seconds);
    return parsed;
}

fn proofPrefix(partition: bool, managed_table: ?ManagedTable) []const u8 {
    return if (managed_table != null) "m1" else if (partition) "p1" else "v1";
}

fn decodeAuthenticated(alloc: std.mem.Allocator, secret: []const u8, issuer: []const u8, token: []const u8, partition: bool, managed_table: ?ManagedTable) !std.json.Parsed(Payload) {
    if (secret.len < 32 or issuer.len == 0) return error.RowPolicyAuthorityUnavailable;
    if (token.len > maximum_token_bytes) return error.Forbidden;
    if (managed_table) |managed| if (partition or !managed.valid()) return error.Forbidden;
    var parts = std.mem.splitScalar(u8, token, ':');
    if (!std.mem.eql(u8, parts.next() orelse "", proofPrefix(partition, managed_table))) return error.Forbidden;
    const encoded = parts.next() orelse return error.Forbidden;
    const signature = parts.next() orelse return error.Forbidden;
    if (parts.next() != null or signature.len != 64) return error.Forbidden;
    var provided: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&provided, signature) catch return error.Forbidden;
    const expected = digest(secret, issuer, encoded, managed_table);
    if (!std.crypto.timing_safe.eql([32]u8, expected, provided)) return error.Forbidden;

    const payload_size = std.base64.url_safe_no_pad.Decoder.calcSizeForSlice(encoded) catch return error.Forbidden;
    const payload = try alloc.alloc(u8, payload_size);
    defer alloc.free(payload);
    std.base64.url_safe_no_pad.Decoder.decode(payload, encoded) catch return error.Forbidden;
    return record_reader.parseFromSlice(Payload, alloc, payload, .{ .allocate = .alloc_always, .ignore_unknown_fields = false }) catch |err| {
        if (err == error.OutOfMemory) return err;
        return error.Forbidden;
    };
}

fn requireScope(value: Payload, scope: Scope, now_seconds: i64) !void {
    if (!std.meta.eql(value.partition, scope.partition)) return error.Forbidden;
    if (value.partition) |route| route.validate() catch return error.Forbidden;
    if ((value.purpose.sqlMutation() and value.access != .write) or
        (value.purpose != .ordinary and !value.purpose.sqlMutation() and value.access != .read) or
        (scope.purpose != .ordinary and value.purpose != scope.purpose)) return error.Forbidden;
    if (!validName(value.principal) or !validName(value.table) or !validName(value.database) or
        value.roles.len > maximum_roles or value.auth_revision == 0 or
        value.table_id != scope.table_id or
        value.policy_generation != scope.policy_generation or
        value.catalog_epoch != scope.catalog_epoch or
        value.access != scope.access or
        !std.mem.eql(u8, value.table, scope.table) or !std.mem.eql(u8, value.database, scope.database) or
        value.expires < now_seconds or value.expires > now_seconds +| ttl_seconds)
        return error.Forbidden;
    for (value.roles) |role| if (!validName(role)) return error.Forbidden;
    if ((value.document_projection.len != 0 or value.document_filter_json != null or value.sql_projection != null) and value.purpose != .ordinary) return error.Forbidden;
    if (!validManagedProjection(value, scope)) return error.Forbidden;
    if (!validRoleClaims(value.roles, value.sql_roles)) return error.Forbidden;
    if (value.managed_principal_instance) |instance| {
        if (!validManagedPrincipal(instance, scope, value.sql_roles) or
            value.purpose != .ordinary or value.policy_principal != null or value.setting_principal != null) return error.Forbidden;
    }
    if (value.policy_principal) |principal| {
        if (!validName(principal) or value.access != .read) return error.Forbidden;
    }
    if (value.tenant_id) |tenant| if (!validName(tenant)) return error.Forbidden;
    if (value.setting_principal) |principal| if (!validName(principal)) return error.Forbidden;
}

fn validManagedProjection(claims: anytype, scope: Scope) bool {
    if (claims.document_projection.len == 0 and claims.document_filter_json == null and claims.sql_projection == null) return true;
    if (scope.managed_table == null or scope.partition != null or scope.access != .read or
        scope.purpose != .ordinary or claims.managed_principal_instance != null or
        claims.policy_principal != null or claims.setting_principal != null) return false;
    if (claims.sql_projection) |mask|
        return mask != 0 and claims.sql_roles.len != 0 and claims.document_projection.len == 0 and claims.document_filter_json == null;
    if (claims.sql_roles.len != 0) return false;
    var remaining: usize = maximum_token_bytes;
    if (claims.document_filter_json) |filter| {
        if (filter.len == 0 or filter.len > maximum_document_filter_bytes or !std.unicode.utf8ValidateSlice(filter)) return false;
        remaining -= filter.len;
    }
    for (claims.document_projection) |field| {
        if (field.len >= remaining or !std.unicode.utf8ValidateSlice(field)) return false;
        remaining -= field.len + 1;
    }
    return true;
}

fn validManagedPrincipal(instance: [16]u8, scope: Scope, sql_roles: []const []const u8) bool {
    return scope.managed_table != null and scope.partition == null and scope.purpose == .ordinary and
        scope.access == .write and sql_roles.len != 0 and !std.mem.allEqual(u8, &instance, 0);
}

fn validRoleClaims(roles: []const []const u8, instances: []const []const u8) bool {
    if (instances.len > maximum_sql_instances or instances.len > roles.len) return false;
    for (instances, 0..) |instance, i| {
        if (instance.len != 32 or std.mem.allEqual(u8, instance, '0')) return false;
        for (instance) |byte| if (!std.ascii.isDigit(byte) and (byte < 'a' or byte > 'f')) return false;
        if (i != 0 and std.mem.order(u8, instances[i - 1], instance) != .lt) return false;
    }
    var seen: [maximum_sql_instances]bool = @splat(false);
    var count: usize = 0;
    const prefix = @import("../system_catalog/privileges.zig").role_alias_prefix;
    for (roles) |role| if (std.mem.startsWith(u8, role, prefix)) {
        const instance = role[prefix.len..];
        var lower: usize = 0;
        var upper = instances.len;
        while (lower < upper) {
            const middle = lower + (upper - lower) / 2;
            if (std.mem.order(u8, instances[middle], instance) == .lt) lower = middle + 1 else upper = middle;
        }
        if (lower == instances.len or !std.mem.eql(u8, instances[lower], instance) or seen[lower]) return false;
        seen[lower] = true;
        count += 1;
    };
    return count == instances.len;
}

fn validName(name: []const u8) bool {
    return name.len > 0 and name.len <= maximum_name_bytes and
        std.mem.indexOfScalar(u8, name, 0) == null and std.unicode.utf8ValidateSlice(name);
}

fn digest(secret: []const u8, issuer: []const u8, payload: []const u8, managed_table: ?ManagedTable) [32]u8 {
    var key: [32]u8 = undefined;
    std.crypto.auth.hmac.sha2.HmacSha256.create(&key, "antfly/row-policy-principal/key/v1", secret);
    defer std.crypto.secureZero(u8, &key);
    var hmac = std.crypto.auth.hmac.sha2.HmacSha256.init(&key);
    if (managed_table) |managed| {
        hmac.update("antfly/managed-policy-principal/v1\x00");
        hmac.update(&managed.policy_id);
        hmac.update(managed.namespace);
        hmac.update(&.{0});
        hmac.update(managed.physical_name);
        hmac.update(&.{0});
    } else hmac.update("antfly/row-policy-principal/v1");
    hmac.update(issuer);
    hmac.update(&.{0});
    hmac.update(payload);
    var mac: [32]u8 = undefined;
    hmac.final(&mac);
    return mac;
}

test "role proof binds principal, table, policy epoch, signer and expiry" {
    const alloc = std.testing.allocator;
    const key = "1234567890abcdef1234567890abcdef";
    const scope: Scope = .{ .table_id = 41, .table = "orders", .database = "main", .policy_generation = 8, .catalog_epoch = 31 };
    const token = try sign(alloc, key, "cluster-a", .{
        .principal = "alice",
        .roles = &.{ "reader", "tenant-7" },
        .auth_revision = 5,
    }, scope, 100);
    defer alloc.free(token);
    var verified = try verify(alloc, key, "cluster-a", scope, 100, token);
    defer verified.deinit();
    try std.testing.expectEqualStrings("alice", verified.value.principal);
    try std.testing.expectEqual(@as(usize, 2), verified.value.roles.len);
    const legacy = try std.json.Stringify.valueAlloc(alloc, verified.value, .{});
    defer alloc.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "tenant_id") == null);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "policy_principal") == null);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "setting_principal") == null);
    try std.testing.expectError(error.Forbidden, verify(alloc, key, "cluster-a", .{ .table_id = 41, .table = "other", .database = "main", .policy_generation = 8, .catalog_epoch = 31 }, 100, token));
    try std.testing.expectError(error.Forbidden, verify(alloc, key, "cluster-a", .{ .table_id = 42, .table = "orders", .database = "main", .policy_generation = 8, .catalog_epoch = 31 }, 100, token));
    try std.testing.expectError(error.Forbidden, verify(alloc, key, "cluster-a", .{ .table_id = 41, .table = "orders", .database = "other", .policy_generation = 8, .catalog_epoch = 31 }, 100, token));
    try std.testing.expectError(error.Forbidden, verify(alloc, key, "cluster-a", .{ .table_id = 41, .table = "orders", .database = "main", .policy_generation = 9, .catalog_epoch = 31 }, 100, token));
    try std.testing.expectError(error.Forbidden, verify(alloc, key, "cluster-a", .{ .table_id = 41, .table = "orders", .database = "main", .policy_generation = 8, .catalog_epoch = 31, .access = .write }, 100, token));
    try std.testing.expectError(error.Forbidden, verify(alloc, key, "cluster-b", scope, 100, token));
    try std.testing.expectError(error.Forbidden, verify(alloc, key, "cluster-a", scope, 131, token));
}

test "managed statement grants require the enrolled immutable policy identity" {
    const a = std.testing.allocator;
    const key = "1234567890abcdef1234567890abcdef";
    const ordinary: Scope = .{ .table_id = 7, .table = "records", .database = "main", .policy_generation = 1, .catalog_epoch = 4 };
    var managed = ordinary;
    managed.managed_table = .{ .policy_id = @splat(1), .namespace = "public", .physical_name = "table:7" };
    const grants: PinnedRoles = .{ .principal = "alice", .roles = &.{"reader"}, .auth_revision = 1 };
    const token = try sign(a, key, "hospital", grants, managed, 100);
    defer a.free(token);
    var authenticated = try verify(a, key, "hospital", managed, 100, token);
    authenticated.deinit();
    var separate = managed;
    separate.managed_table.?.policy_id = @splat(2);
    try std.testing.expectError(error.Forbidden, verify(a, key, "hospital", separate, 100, token));
    separate = managed;
    separate.managed_table.?.physical_name = "table:8";
    try std.testing.expectError(error.Forbidden, verify(a, key, "hospital", separate, 100, token));
    separate = managed;
    separate.managed_table.?.namespace = "audit";
    try std.testing.expectError(error.Forbidden, verify(a, key, "hospital", separate, 100, token));
    try std.testing.expectError(error.Forbidden, verify(a, key, "hospital", ordinary, 100, token));
    const old_token = try sign(a, key, "hospital", grants, ordinary, 100);
    defer a.free(old_token);
    try std.testing.expectError(error.Forbidden, verify(a, key, "hospital", managed, 100, old_token));
    const relabeled = try a.dupe(u8, old_token);
    defer a.free(relabeled);
    @memcpy(relabeled[0..2], "m1");
    try std.testing.expectError(error.Forbidden, verify(a, key, "hospital", managed, 100, relabeled));
}

test "view role proof authenticates policy selection separately and cannot authorize writes" {
    const a = std.testing.allocator;
    const key = "1234567890abcdef1234567890abcdef";
    const scope: Scope = .{ .table_id = 7, .table = "rows", .database = "main", .policy_generation = 2, .catalog_epoch = 3 };
    const roles: PinnedRoles = .{ .principal = "caller", .policy_principal = "owner", .setting_principal = "api-key:caller", .roles = &.{"owner_reader"}, .auth_revision = 9 };
    const token = try sign(a, key, "cluster", roles, scope, 100);
    defer a.free(token);
    var verified = try verify(a, key, "cluster", scope, 100, token);
    defer verified.deinit();
    try std.testing.expectEqualStrings("caller", verified.value.principal);
    try std.testing.expectEqualStrings("owner", verified.value.policy_principal.?);
    try std.testing.expectEqualStrings("api-key:caller", verified.value.setting_principal.?);
    try std.testing.expectEqualStrings("owner_reader", verified.value.roles[0]);
    var write = scope;
    write.access = .write;
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(a, key, "cluster", roles, write, 100));
    try std.testing.expectError(error.Forbidden, verify(a, key, "cluster", write, 100, token));
    var invalid = roles;
    invalid.policy_principal = "";
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(a, key, "cluster", invalid, scope, 100));
}

test "SQL privileges signed role instances reject native aliases even from a valid legacy signer" {
    const a = std.testing.allocator;
    const graph = @import("../system_catalog/privileges.zig");
    const role: graph.Role = .{ .id = 3, .name = "reader", .instance = @splat(7), .creator = .bootstrap };
    const alias = try graph.roleAlias(a, role);
    defer a.free(alias);
    const instance = alias[graph.role_alias_prefix.len..];
    const secret = "1234567890abcdef1234567890abcdef";
    const scope: Scope = .{ .table_id = 9, .table = "table:9", .database = "default", .policy_generation = 3, .catalog_epoch = 4 };
    const native: PinnedRoles = .{ .principal = "reader", .roles = &.{alias}, .auth_revision = 1 };
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(a, secret, "cluster", native, scope, 100));
    var typed = native;
    typed.sql_roles = &.{instance};
    const signed = try sign(a, secret, "cluster", typed, scope, 100);
    defer a.free(signed);
    var verified = try verify(a, secret, "cluster", scope, 100, signed);
    defer verified.deinit();
    try std.testing.expectEqualStrings(instance, verified.value.sql_roles[0]);
    // Reproduce an older issuer's valid signature over its ordinary payload.
    // Storage must reject this despite accepting its signature and scope.
    const payload = try std.json.Stringify.valueAlloc(a, Payload{ .principal = "reader", .roles = &.{alias}, .auth_revision = 1, .table_id = scope.table_id, .table = scope.table, .database = scope.database, .policy_generation = scope.policy_generation, .catalog_epoch = scope.catalog_epoch, .access = scope.access, .expires = 130 }, .{});
    defer a.free(payload);
    const encoded = try a.alloc(u8, std.base64.url_safe_no_pad.Encoder.calcSize(payload.len));
    defer a.free(encoded);
    _ = std.base64.url_safe_no_pad.Encoder.encode(encoded, payload);
    const mac = std.fmt.bytesToHex(digest(secret, "cluster", encoded, null), .lower);
    const legacy = try std.fmt.allocPrint(a, "v1:{s}:{s}", .{ encoded, &mac });
    defer a.free(legacy);
    try std.testing.expectError(error.Forbidden, verify(a, secret, "cluster", scope, 100, legacy));
    typed.sql_roles = &.{ "07070707070707070707070707070707", "07070707070707070707070707070707" };
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(a, secret, "cluster", typed, scope, 100));
}

test "partition scoped role proof binds child owner and immutable routing generation" {
    const a = std.testing.allocator;
    const key = "1234567890abcdef1234567890abcdef";
    const family = @import("../system_catalog/table_partitions.zig");
    const member: family.Membership = .{
        .parent_id = 17,
        .membership_generation = 7,
        .key_attribute = 1,
        .key_name = "created_at",
        .child = .{ .table_id = 41, .schema_version = 2, .definition = @splat(3) },
        .bounds = .{ .lower = .minvalue, .upper = .maxvalue },
    };
    const scope: Scope = .{
        .table_id = 41,
        .table = "leaf",
        .database = "main",
        .policy_generation = 7,
        .catalog_epoch = 7,
        .partition = .{
            .parent_id = 17,
            .parent_revision = 8,
            .parent_descriptor = @splat(1),
            .child_id = 41,
            .child_schema_version = 2,
            .membership_generation = 7,
            .policy = try member.parent_policy.digest(),
        },
    };
    const proof = try sign(a, key, "cluster-a", .{ .principal = "alice", .roles = &.{}, .auth_revision = 1 }, scope, 100);
    defer a.free(proof);
    var checked = try verify(a, key, "cluster-a", scope, 100, proof);
    defer checked.deinit();
    try std.testing.expectEqualDeep(scope.partition, checked.value.partition);
    var native = try verifyPartition(a, key, "cluster-a", scope, member, 100, proof);
    defer native.deinit();
    var stale = member;
    stale.child.schema_version += 1;
    try std.testing.expectError(error.PartitionCatalogChanged, verifyPartition(a, key, "cluster-a", scope, stale, 100, proof));
    var changed = scope;
    changed.partition.?.membership_generation += 1;
    try std.testing.expectError(error.Forbidden, verify(a, key, "cluster-a", changed, 100, proof));
    changed = scope;
    changed.partition = null;
    try std.testing.expectError(error.Forbidden, verify(a, key, "cluster-a", changed, 100, proof));
    changed = scope;
    changed.table_id += 1;
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(a, key, "cluster-a", .{ .principal = "alice", .roles = &.{}, .auth_revision = 1 }, changed, 100));
}

test "SQL privileges signed tenant is a single validated metadata string" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "", "{}", "null", "{\"tenant_id\":false}", "{\"tenant_id\":[\"a\"]}", "{\"tenant_id\":\"\"}", "{\"tenant_id\":\"A\",\"tenant_id\":\"B\"}" }) |bad| {
        try std.testing.expect(try tenantFromMetadata(a, bad) == null);
    }
    const tenant = (try tenantFromMetadata(a, "{\"tenant_id\":\"A\",\"unrelated_secret\":\"hidden\"}")).?;
    defer a.free(tenant);
    const scope: Scope = .{ .table_id = 41, .table = "orders", .database = "main", .policy_generation = 8, .catalog_epoch = 31 };
    const key = "1234567890abcdef1234567890abcdef";
    const token = try sign(a, key, "cluster-a", .{ .principal = "alice", .roles = &.{}, .auth_revision = 5, .tenant_id = tenant }, scope, 100);
    defer a.free(token);
    var verified = try verify(a, key, "cluster-a", scope, 100, token);
    defer verified.deinit();
    try std.testing.expectEqualStrings("A", verified.value.tenant_id.?);
}

test "managed grants retain signed tenant and document or SQL projection together" {
    const a = std.testing.allocator;
    const graph = @import("../system_catalog/privileges.zig");
    const alias = try graph.roleAlias(a, .{ .id = 3, .name = "reader", .instance = @splat(7), .creator = .bootstrap });
    defer a.free(alias);
    const instance = alias[graph.role_alias_prefix.len..];
    const key = "1234567890abcdef1234567890abcdef";
    var scope: Scope = .{ .table_id = 7, .table = "records", .database = "main", .policy_generation = 1, .catalog_epoch = 4, .managed_table = .{ .policy_id = @splat(1), .namespace = "public", .physical_name = "table:7" } };
    for ([_]PinnedRoles{
        .{ .principal = "alice", .tenant_id = "north", .roles = &.{"reader"}, .auth_revision = 1, .document_projection = &.{ "profile.*", "-profile.private" } },
        .{ .principal = "alice", .tenant_id = "north", .roles = &.{"reader"}, .auth_revision = 1, .document_projection = &.{"name"}, .document_filter_json = "{\"term\":{\"age\":37}}" },
        .{ .principal = "alice", .tenant_id = "north", .roles = &.{alias}, .sql_roles = &.{instance}, .auth_revision = 1, .sql_projection = 1 },
        .{ .principal = "alice", .tenant_id = "north", .roles = &.{alias}, .sql_roles = &.{instance}, .auth_revision = 1, .managed_principal_instance = @splat(4) },
    }) |claims| {
        scope.access = if (claims.managed_principal_instance != null) .write else .read;
        const token = try sign(a, key, "cluster", claims, scope, 100);
        defer a.free(token);
        var verified = try verify(a, key, "cluster", scope, 100, token);
        defer verified.deinit();
        try std.testing.expectEqualStrings("north", verified.value.tenant_id.?);
        try std.testing.expectEqualDeep(claims.document_projection, verified.value.document_projection);
        try std.testing.expectEqualDeep(claims.document_filter_json, verified.value.document_filter_json);
        try std.testing.expectEqual(claims.sql_projection, verified.value.sql_projection);
        try std.testing.expectEqualDeep(claims.managed_principal_instance, verified.value.managed_principal_instance);
    }
    var claims: PinnedRoles = .{ .principal = "alice", .roles = &.{"reader"}, .auth_revision = 1, .document_filter_json = "{\"term\":{\"age\":37}}" };
    scope.access = .write;
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(a, key, "cluster", claims, scope, 100));
    scope.access = .read;
    claims.document_filter_json = "";
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(a, key, "cluster", claims, scope, 100));
    const oversized: [maximum_document_filter_bytes + 1]u8 = @splat(' ');
    claims.document_filter_json = &oversized;
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(a, key, "cluster", claims, scope, 100));
    claims.document_filter_json = "{\"term\":{\"age\":37}}";
    claims.roles = &.{alias};
    claims.sql_roles = &.{instance};
    claims.sql_projection = 1;
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(a, key, "cluster", claims, scope, 100));
}

test "role proofs admit wide mapped closures within the wire budget" {
    const alloc = std.testing.allocator;
    const key = "1234567890abcdef1234567890abcdef";
    const scope: Scope = .{ .table_id = 41, .table = "orders", .database = "main", .policy_generation = 8, .catalog_epoch = 31 };
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var roles: [512][]const u8 = undefined;
    for (&roles, 0..) |*name, i| name.* = try std.fmt.allocPrint(arena.allocator(), "role:{d}", .{i});
    const token = try sign(alloc, key, "cluster-a", .{ .principal = "alice", .roles = &roles, .auth_revision = 5 }, scope, 100);
    defer alloc.free(token);
    var verified = try verify(alloc, key, "cluster-a", scope, 100, token);
    defer verified.deinit();
    try std.testing.expectEqual(roles.len, verified.value.roles.len);
    try std.testing.expectEqualStrings(roles[511], verified.value.roles[511]);
    @memset(&roles, "role:too-long-for-the-wire-budget");
    try std.testing.expectError(error.InvalidRowPolicyPrincipal, sign(alloc, key, "cluster-a", .{ .principal = "alice", .roles = &roles, .auth_revision = 5 }, scope, 100));
}
