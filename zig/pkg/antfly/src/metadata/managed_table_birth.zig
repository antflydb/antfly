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

//! Hidden logical name and catalog identity for a managed table in preparation.
//! The table has no public catalog resource until storage publication succeeds.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const definitions = local.storage_lite_protected_documents.definition;
const catalog = local.system_catalog_domain;
const names = local.system_catalog_relation_names;
const enrollment = @import("store_root_enrollment.zig");
const incarnation = local.metadata_incarnation;
const topology = local.common_topology_records;
const keys = local.common_config.primary_key_policy;
const A = std.mem.Allocator;
const sql = local.system_catalog_privileges;

const CommandFence = local.storage_pessimistic_lock_authority.CommandFence;

pub const max_command_bytes = 256 * 1024;

pub const Request = struct {
    namespace_id: u64,
    logical_name: []const u8,
    issuer: []const u8,
    /// Fresh unpredictable identity selected by the authorized coordinator.
    policy_id: [16]u8,
    /// Operator-provisioned key policy for the table's primary and Raft data.
    primary_policy: [16]u8,
    schema_json: []const u8,

    expected_target: ?catalog.Target = null,
    command_fence: ?CommandFence = null,

    pub fn jsonStringify(self: Request, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(Request).@"struct".field_names) |name| {
            if ((!std.mem.eql(u8, name, "command_fence") or self.command_fence != null) and
                (!std.mem.eql(u8, name, "expected_target") or self.expected_target != null))
            {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }

    pub fn reservationProtocolVersion(self: Request, alloc: A) !u16 {
        try self.validate();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var input = (try definitions.Input.parse(a, self.schema_json)) orelse return error.InvalidProtectedFieldPolicy;
        const decl = try input.declaration(a);
        if (decl.grants.index_read_roles.len != 0) return error.InvalidProtectedColumnPolicy;
        const protocol = @import("topology_protocol.zig");
        if (decl.grants.initial_wrapping_keys != null) return protocol.managed_initial_wrapping_keys_version;
        if (decl.grants.file_cipher != null) return protocol.managed_table_file_cipher_version;
        if (decl.grants.decrypt_roles.len != 0) return protocol.managed_field_roles_version;
        if (decl.grants.fields.len != 0) {
            if (decl.relational_schema != null) return protocol.managed_relational_columns_version;
            return protocol.managed_document_paths_version;
        }
        return if (self.command_fence != null) protocol.managed_sql_reservation_version else protocol.managed_table_range_reservation_version;
    }

    pub fn validate(self: Request) !void {
        if (self.expected_target) |target| {
            try target.validate();
            if (self.command_fence == null or !std.mem.eql(u8, target.table, self.logical_name)) return error.InvalidCatalogMutation;
        }
        if (self.command_fence) |fence| try fence.validate();
        if (self.namespace_id == 0 or self.logical_name.len == 0 or self.logical_name.len > names.max_name_bytes or
            self.issuer.len == 0 or self.issuer.len > 256 or self.schema_json.len == 0 or self.schema_json.len > 64 * 1024 or
            std.mem.allEqual(u8, &self.policy_id, 0) or std.mem.allEqual(u8, &self.primary_policy, 0)) return error.InvalidProtectedFieldPolicy;
    }
};

pub const PointRouteRequest = struct {
    target: catalog.Target,
    key_hex: []const u8,
    include_data_urls: bool = false,
    include_grant_authority: bool = false,
    require_serving: bool = false,
    sql_principal: ?sql.Principal = null,

    pub const max_key_bytes = 1024;

    pub fn jsonStringify(self: PointRouteRequest, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("target");
        try writer.write(self.target);
        try writer.objectField("key_hex");
        try writer.write(self.key_hex);
        if (self.include_data_urls) {
            try writer.objectField("include_data_urls");
            try writer.write(true);
        }
        if (self.include_grant_authority) {
            try writer.objectField("include_grant_authority");
            try writer.write(true);
        }
        if (self.require_serving) {
            try writer.objectField("require_serving");
            try writer.write(true);
        }
        if (self.sql_principal) |principal| {
            try writer.objectField("sql_principal");
            try writer.write(principal);
        }
        try writer.endObject();
    }

    pub fn keyHexAlloc(a: A, bytes: []const u8) ![]u8 {
        if (bytes.len == 0 or bytes.len > max_key_bytes or bytes[0] == 0) return error.InvalidCatalogMutation;
        const encoded = try a.alloc(u8, bytes.len * 2);
        for (bytes, 0..) |byte, index|
            encoded[index * 2 ..][0..2].* = std.fmt.bytesToHex([1]u8{byte}, .lower);
        return encoded;
    }

    pub fn key(self: PointRouteRequest, storage: *[max_key_bytes]u8) ![]const u8 {
        return decodeKey(self.key_hex, storage);
    }

    pub fn decodeKey(key_hex: []const u8, storage: *[max_key_bytes]u8) ![]const u8 {
        if (key_hex.len == 0 or key_hex.len > 2 * storage.len or key_hex.len % 2 != 0)
            return error.InvalidCatalogMutation;
        const decoded = std.fmt.hexToBytes(storage[0 .. key_hex.len / 2], key_hex) catch return error.InvalidCatalogMutation;
        if (decoded[0] == 0) return error.InvalidCatalogMutation;
        return decoded;
    }
};

/// Private routing authority. Ordinary SQL and document catalogs cannot
/// substitute their storage engines for this enrolled owner.
pub const PointRoute = struct {
    publication: Publication,
    /// The persisted compare-and-swap counter when the routed revision also
    /// includes SQL catalog changes. Never use this value to sign a grant.
    administrative_grant_revision: ?u64 = null,
    confirm_document_grant: bool = false,
    range: keys.SnapshotBinding,
    cohort_digest: [32]u8,
    primary_policy: [16]u8,
    policy_digest: [32]u8,
    scope: local.storage_lite_protected_documents.principal_authority.Scope,
    replicas: []const enrollment.Identity,
    /// Parallel to the enrolled voter order when the coordinator asks for
    /// the data directory. Null means this enrolled root cannot be reached.
    data_urls: []const ?[]const u8 = &.{},
    /// Ordinal in the enrolled order. Only returned with the data directory.
    /// A hint cannot authorize a request or change its grant.
    preferred_voter: ?u8 = null,
    grant_authority: ?GrantAuthority = null,
    sql_authority: ?sql.Authority = null,

    pub const GrantAuthority = struct {
        kind: enum { document, relational },
        issuer: []const u8,
        read_role: []const u8,
        write_role: []const u8,
        decrypt_role: []const u8,
        decrypt_roles: []const []const u8 = &.{},

        pub fn jsonStringify(self: GrantAuthority, writer: anytype) !void {
            try writer.beginObject();
            inline for (@typeInfo(GrantAuthority).@"struct".field_names) |field| {
                if (!std.mem.eql(u8, field, "decrypt_roles") or self.decrypt_roles.len != 0) {
                    try writer.objectField(field);
                    try writer.write(@field(self, field));
                }
            }
            try writer.endObject();
        }
    };

    pub const max_data_url_bytes = 512;
    pub const max_encoded_bytes = 256 * 1024;

    pub fn jsonStringify(self: PointRoute, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(PointRoute).@"struct".field_names) |field| {
            const emit = if (comptime std.mem.eql(u8, field, "data_urls"))
                self.data_urls.len != 0
            else if (comptime std.mem.eql(u8, field, "preferred_voter"))
                self.data_urls.len != 0 and self.preferred_voter != null
            else if (comptime std.mem.eql(u8, field, "grant_authority"))
                self.grant_authority != null
            else if (comptime std.mem.eql(u8, field, "administrative_grant_revision"))
                self.administrative_grant_revision != null
            else if (comptime std.mem.eql(u8, field, "confirm_document_grant"))
                self.confirm_document_grant
            else if (comptime std.mem.eql(u8, field, "sql_authority"))
                self.sql_authority != null
            else
                true;
            if (emit) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};

/// A coordinator requests one catalog cut for the whole byte-ordered span.
pub const RangePlanRequest = struct {
    target: catalog.Target,
    sql_principal: sql.Principal,
    lower: ?Bound = null,
    upper: ?Bound = null,

    pub const Bound = struct {
        key_hex: []const u8,
        inclusive: bool = true,

        pub fn key(self: Bound, storage: *[PointRouteRequest.max_key_bytes]u8) ![]const u8 {
            return PointRouteRequest.decodeKey(self.key_hex, storage);
        }
    };

    pub fn validate(self: RangePlanRequest) !void {
        try self.target.validate();
        try self.sql_principal.validate();
        if (self.sql_principal.kind != .user) return error.InvalidCatalogMutation;
    }
};

pub const RangePlan = struct {
    pub const max_encoded_bytes = 16 * 1024 * 1024;

    catalog_revision: u64,
    publication: Publication,
    primary_policy: [16]u8,
    policy_digest: [32]u8,
    scope: local.storage_lite_protected_documents.principal_authority.Scope,
    grant_authority: PointRoute.GrantAuthority,
    sql_authority: sql.Authority,
    endpoints: []const Endpoint,
    shards: []const Shard,

    pub fn encode(self: RangePlan, a: A) ![]u8 {
        const size = try @import("changefeed_json.zig").size(self);
        if (size > max_encoded_bytes) return error.CatalogCommandTooLarge;
        const bytes = try a.alloc(u8, @intCast(size));
        errdefer a.free(bytes);
        var output = std.Io.Writer.fixed(bytes);
        try std.json.Stringify.value(self, .{}, &output);
        return bytes;
    }

    pub const Endpoint = struct {
        identity: enrollment.Identity,
        data_url: ?[]const u8,
    };

    pub const Shard = struct {
        ordinal: u32,
        range: keys.SnapshotBinding,
        cohort_digest: [32]u8,
        start: []const u8,
        end: ?[]const u8,
        /// Endpoint indexes in the committed voter order.
        replicas: []const u32,
    };
};

/// Recover an enrollment by its exact logical target and coordinator-selected
/// policy identity. The caller may have lost the original reservation reply.
pub const EnrollmentStatusRequest = struct {
    target: catalog.Target,
    policy_id: [16]u8,
};

pub const EnrollmentStatus = struct {
    pub const State = enum { reserved, sealed, published };
    pub const max_encoded_bytes = 1024;

    catalog_id: u64,
    table_id: u64,
    policy_id: [16]u8,
    catalog_epoch: u64,
    state: State,
    installation: ?[32]u8 = null,
};

pub const AdvanceRequest = struct {
    enrollment: EnrollmentStatusRequest,
    from_shard: u32 = 0,
};

pub const SetupPage = struct {
    pub const page_size = 4;

    status: EnrollmentStatus,
    range_groups: [page_size]u64 = @splat(0),
    next_shard: ?u32 = null,
};

pub const AdvanceProgress = struct {
    enrollment: EnrollmentStatus,
    next_shard: ?u32 = null,
};

pub const EnrollmentWork = struct {
    table_id: u64,
    ranges: u32,
    enrollment: EnrollmentStatusRequest,

    pub const max_encoded_bytes = 4096;
    const work_prefix = "\x00\x00__metadata_derived__:managed_sql_enrollment:";

    pub fn prefix(buf: []u8, group: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, work_prefix ++ "{d}:", .{group});
    }

    pub fn key(buf: []u8, group: u64, table_id: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, work_prefix ++ "{d}:{x:0>16}", .{ group, table_id });
    }

    pub fn isKey(address: []const u8) bool {
        return std.mem.startsWith(u8, address, work_prefix);
    }

    pub fn index(txn: anytype, pending: Pending) !void {
        if (pending.command_fence == null) return;
        try setIndexed(txn, pending.group, pending.definition.policy.table_id, pending.serving_installation == null);
    }

    pub fn setIndexed(txn: anytype, group: u64, table_id: u64, outstanding: bool) !void {
        var buf: [128]u8 = undefined;
        const address = try key(&buf, group, table_id);
        if (!outstanding) {
            txn.delete(address) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
        } else try txn.put(address, &.{});
    }
};

pub const ReadyRequest = struct {
    table_id: u64,
    policy_id: [16]u8,
};

/// A digest of the verified cohort and installed file receipts in shard and
/// voter order. Publication must recompute this in its metadata write cut.
pub const Ready = struct {
    table_id: u64,
    policy_id: [16]u8,
    catalog_epoch: u64,
    ranges: u32,
    copies: u32,
    evidence: [32]u8,
    installation: [32]u8,

    pub const max_bytes = 768;

    pub fn publication(self: Ready) Publication {
        return .{
            .table_id = self.table_id,
            .policy_id = self.policy_id,
            .catalog_epoch = self.catalog_epoch,
            .ranges = self.ranges,
            .copies = self.copies,
            .installation = self.installation,
        };
    }

    pub fn decode(a: A, bytes: []const u8) !Ready {
        if (bytes.len == 0 or bytes.len > max_bytes) return error.CatalogCommandTooLarge;
        const parsed = try record_reader.parseFromSlice(Ready, a, bytes, .{});
        defer parsed.deinit();
        const ready = parsed.value;
        try ready.validate();
        return ready;
    }

    pub fn validate(self: Ready) !void {
        try self.publication().validate();
        if (std.mem.allEqual(u8, &self.evidence, 0)) return error.InvalidCatalogRecord;
    }
};

/// Immutable storage publication. A later reporter can attest the same
/// physical file without changing the enrollment decision.
pub const Publication = struct {
    table_id: u64,
    policy_id: [16]u8,
    catalog_epoch: u64,
    ranges: u32,
    copies: u32,
    installation: [32]u8,
    grant_revision: u64 = 1,

    /// Only routing uses this derived revision. Persist and compare-and-swap
    /// the original publication so a catalog update never rewrites every table.
    pub fn routed(self: Publication, relational: bool, version: u32, catalog_revision: u64) !Publication {
        if (!relational or version < @import("topology_protocol.zig").managed_sql_grant_cut_version) return self;
        if (catalog_revision == 0 or self.grant_revision == 0) return error.InvalidCatalogRecord;
        var result = self;
        result.grant_revision = std.math.add(u64, self.grant_revision, catalog_revision) catch return error.InvalidCatalogRecord;
        return result;
    }

    pub fn sameInstallation(self: Publication, other: Publication) bool {
        var left = self;
        var right = other;
        left.grant_revision = 1;
        right.grant_revision = 1;
        return std.meta.eql(left, right);
    }

    pub fn protocolVersion(self: Publication) u16 {
        const protocol = @import("topology_protocol.zig");
        return if (self.grant_revision == 1) protocol.managed_table_seal_version else protocol.managed_table_grant_revision_version;
    }

    pub fn jsonStringify(self: Publication, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(Publication).@"struct".field_names) |field| {
            if (!std.mem.eql(u8, field, "grant_revision") or self.grant_revision != 1) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }

    fn validate(self: Publication) !void {
        if (self.table_id == 0 or self.catalog_epoch == 0 or self.grant_revision == 0 or self.ranges == 0 or self.copies < self.ranges or
            std.mem.allEqual(u8, &self.policy_id, 0) or std.mem.allEqual(u8, &self.installation, 0)) return error.InvalidCatalogRecord;
    }

    pub fn decode(a: A, bytes: []const u8) !Publication {
        if (bytes.len == 0 or bytes.len > Ready.max_bytes) return error.InvalidCatalogRecord;
        const parsed = try record_reader.parseFromSlice(Publication, a, bytes, .{});
        defer parsed.deinit();
        try parsed.value.validate();
        return parsed.value;
    }

    pub fn prefix(buf: []u8, group: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:managed_table_publication:v1:{d}:", .{group});
    }

    pub fn key(buf: []u8, group: u64, table: u64) ![]const u8 {
        return std.fmt.bufPrint(buf, "\x00\x00__metadata__:managed_table_publication:v1:{d}:{x:0>16}", .{ group, table });
    }

    pub fn tableFromKey(address: []const u8, group: u64) !?u64 {
        var buf: [128]u8 = undefined;
        const start = try Publication.prefix(&buf, group);
        if (!std.mem.startsWith(u8, address, start)) return null;
        return parseId(address[start.len..]) orelse error.InvalidCatalogRecord;
    }
};

/// Promote this exact sealed installation into the live relation namespace.
pub const Publish = struct {
    table_id: u64,
    policy_id: [16]u8,
    installation: [32]u8,

    pub const max_bytes = 512;

    pub fn validate(self: Publish) !void {
        if (self.table_id == 0 or std.mem.allEqual(u8, &self.policy_id, 0) or
            std.mem.allEqual(u8, &self.installation, 0)) return error.InvalidCatalogRecord;
    }

    pub fn decode(a: A, bytes: []const u8) !Publish {
        if (bytes.len == 0 or bytes.len > max_bytes) return error.CatalogCommandTooLarge;
        const parsed = try record_reader.parseFromSlice(Publish, a, bytes, .{});
        defer parsed.deinit();
        try parsed.value.validate();
        return parsed.value;
    }

    pub fn matches(self: Publish, publication: Publication) bool {
        return self.table_id == publication.table_id and std.mem.eql(u8, &self.policy_id, &publication.policy_id) and
            std.mem.eql(u8, &self.installation, &publication.installation);
    }
};

pub const GrantRevisionUpdate = struct {
    table_id: u64,
    policy_id: [16]u8,
    installation: [32]u8,
    expected_revision: u64,

    pub const max_bytes = 512;

    pub fn validate(self: GrantRevisionUpdate) !void {
        if (self.table_id == 0 or self.expected_revision == 0 or self.expected_revision == std.math.maxInt(u64) or
            std.mem.allEqual(u8, &self.policy_id, 0) or std.mem.allEqual(u8, &self.installation, 0)) return error.InvalidCatalogRecord;
    }

    pub fn decode(a: A, bytes: []const u8) !GrantRevisionUpdate {
        if (bytes.len == 0 or bytes.len > max_bytes) return error.CatalogCommandTooLarge;
        const parsed = try record_reader.parseFromSlice(GrantRevisionUpdate, a, bytes, .{});
        defer parsed.deinit();
        try parsed.value.validate();
        return parsed.value;
    }
};

/// Inputs to the ordinary deterministic range layout. Keep one compact
/// policy in the reservation so retries need neither a scheduler read nor a
/// duplicate copy of every range and row-key boundary.
pub const Placement = struct {
    role: []const u8 = "data",
    replicas: u16 = 3,
    ranges: u32 = 1,
    transition_generation: u64,

    pub fn validate(self: Placement) !void {
        try (catalog.PlacementPolicy{
            .placement_role = self.role,
            .desired_replica_count = self.replicas,
            .min_ranges = self.ranges,
        }).validate();
    }

    pub fn eql(self: Placement, other: Placement) bool {
        return self.replicas == other.replicas and self.ranges == other.ranges and
            self.transition_generation == other.transition_generation and std.mem.eql(u8, self.role, other.role);
    }
};

pub const Pending = struct {
    group: u64,
    cluster: incarnation.MetadataClusterIncarnation,
    namespace_id: u64,
    catalog_id: u64,
    previous_revision: u64,
    primary_policy: [16]u8,
    definition: definitions.Definition,
    placement: ?Placement = null,
    reserve_ranges: bool = false,
    serving_installation: ?[32]u8 = null,

    command_fence: ?CommandFence = null,

    pub fn protocolVersion(self: Pending) u16 {
        const protocol = @import("topology_protocol.zig");
        if (self.definition.policy.initial_wrapping_keys != null) return protocol.managed_initial_wrapping_keys_version;
        if (self.definition.policy.file_cipher != null) return protocol.managed_table_file_cipher_version;
        if (self.definition.policy.decrypt_roles.len != 0) return protocol.managed_field_roles_version;
        return if (self.definition.policy.fields.len != 0)
            if (self.definition.relational_schema != null) protocol.managed_relational_columns_version else protocol.managed_document_paths_version
        else if (self.command_fence != null)
            protocol.managed_sql_reservation_version
        else if (self.serving_installation != null)
            protocol.managed_table_publish_version
        else if (self.reserve_ranges)
            protocol.managed_table_range_reservation_version
        else if (self.placement != null)
            protocol.managed_table_placement_version
        else
            protocol.managed_table_birth_version;
    }

    /// Preserve protocol 267 records and the exact signed retry bytes.
    pub fn jsonStringify(self: Pending, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (@typeInfo(Pending).@"struct".field_names) |name| {
            if ((!std.mem.eql(u8, name, "placement") or self.placement != null) and
                (!std.mem.eql(u8, name, "reserve_ranges") or self.reserve_ranges) and
                (!std.mem.eql(u8, name, "serving_installation") or self.serving_installation != null) and
                (!std.mem.eql(u8, name, "command_fence") or self.command_fence != null))
            {
                try stream.objectField(name);
                try stream.write(@field(self, name));
            }
        }
        try stream.endObject();
    }

    /// The provisional routing descriptor is used to derive the same initial
    /// ranges as ordinary local DDL. It stays outside public table storage.
    pub fn placementTable(self: Pending) !topology.TableRecord {
        const placement = self.placement orelse return error.TableTopologyProtocolUpgradeRequired;
        const binding = self.definition.policy.proof_binding orelse return error.InvalidProtectedFieldPolicy;
        return .{
            .table_id = self.definition.policy.table_id,
            .name = binding.physical_name,
            .placement_role = placement.role,
            .desired_replica_count = placement.replicas,
            .min_ranges = placement.ranges,
            .storage = .{ .primary_key_policy_id = .{ .bytes = self.primary_policy } },
        };
    }

    /// Both the planner and Raft apply use these canonical storage names and
    /// typed grants. All allocated slices belong to the caller's arena.
    pub fn prepare(a: A, request: Request, group: u64, cluster: incarnation.MetadataClusterIncarnation, database: []const u8, namespace: []const u8, oid: u64, revision: u64) !Pending {
        try request.validate();
        try catalog.requireRelationOid(oid);
        const epoch = try std.math.add(u64, revision, 1);
        const physical_name = try std.fmt.allocPrint(a, "table:{d}", .{oid});
        const physical_id = std.hash.Wyhash.hash(0x54424c45, physical_name);
        var input = (try definitions.Input.parse(a, request.schema_json)) orelse return error.InvalidProtectedFieldPolicy;
        const decl = try input.declaration(a);
        if (decl.grants.index_read_roles.len != 0) return error.InvalidProtectedColumnPolicy;
        const pending: Pending = .{ .group = group, .cluster = cluster, .namespace_id = request.namespace_id, .catalog_id = oid, .previous_revision = revision, .primary_policy = request.primary_policy, .command_fence = request.command_fence, .definition = .{
            .issuer = request.issuer,
            .policy = .{ .id = request.policy_id, .database = database, .table = request.logical_name, .table_id = if (physical_id == 0) 1 else physical_id, .field = decl.grants.field, .fields = decl.grants.fields, .generation = 1, .catalog_epoch = epoch, .read_role = decl.grants.read_role, .write_role = decl.grants.write_role, .decrypt_role = decl.grants.decrypt_role, .decrypt_roles = decl.grants.decrypt_roles, .proof_binding = .{ .namespace = namespace, .physical_name = physical_name }, .file_cipher = decl.grants.file_cipher, .initial_wrapping_keys = decl.grants.initial_wrapping_keys },
            .relational_schema = decl.relational_schema,
        } };
        try pending.validate(a);
        return pending;
    }

    pub fn validate(self: Pending, a: A) !void {
        if (self.command_fence) |fence| {
            try fence.validate();
            if (fence.group != self.group or !std.mem.eql(u8, &std.fmt.bytesToHex(fence.backend.incarnation, .lower), &self.cluster))
                return error.InvalidProtectedFieldPolicy;
        }
        const policy = self.definition.policy;
        if (policy.index_read_roles.len != 0) return error.InvalidProtectedColumnPolicy;
        const binding = policy.proof_binding orelse return error.InvalidProtectedFieldPolicy;
        if (self.group == 0 or !incarnation.isValid(self.cluster) or self.namespace_id == 0 or self.catalog_id < 3 or self.previous_revision == std.math.maxInt(u64) or
            policy.generation != 1 or policy.catalog_epoch != self.previous_revision + 1 or std.mem.allEqual(u8, &self.primary_policy, 0)) return error.InvalidProtectedFieldPolicy;
        try catalog.requireRelationOid(self.catalog_id);
        var buf: [32]u8 = undefined;
        const physical = try std.fmt.bufPrint(&buf, "table:{d}", .{self.catalog_id});
        const derived = std.hash.Wyhash.hash(0x54424c45, physical);
        if (!std.mem.eql(u8, physical, binding.physical_name) or policy.table_id != (if (derived == 0) @as(u64, 1) else derived))
            return error.InvalidProtectedFieldPolicy;
        var schema_validation = std.heap.ArenaAllocator.init(a);
        defer schema_validation.deinit();
        _ = try self.definition.validate(schema_validation.allocator());
        if (self.reserve_ranges and self.placement == null) return error.InvalidProtectedFieldPolicy;
        if (self.serving_installation) |seal| {
            if (!self.reserve_ranges or std.mem.allEqual(u8, &seal, 0)) return error.InvalidProtectedFieldPolicy;
        }
        if (self.placement) |placement| try placement.validate();
    }

    /// Each physical enrollment must use the exact policy and primary
    /// wrapping authority recorded before the hidden relation was allocated.
    pub fn requireReplicaPolicy(self: Pending, a: A, group: u64, cluster: incarnation.MetadataClusterIncarnation, table: u64, primary: [16]u8, policy_id: [16]u8, digest: [32]u8) !void {
        if (self.group != group or !std.mem.eql(u8, &self.cluster, &cluster) or
            self.definition.policy.table_id != table or !std.mem.eql(u8, &self.primary_policy, &primary) or
            !std.mem.eql(u8, &self.definition.policy.id, &policy_id) or
            !std.crypto.timing_safe.eql([32]u8, try self.definition.digest(a), digest)) return error.StoreRootEnrollmentChanged;
    }

    pub fn owner(self: Pending, a: A) !names.Owner {
        return .{ .table_id = self.definition.policy.table_id, .schema_version = 1, .schema_digest = try self.definition.digest(a), .publication_id = self.definition.policy.id, .kind = .table, .phase = if (self.serving_installation == null) .reserved else .active };
    }

    pub fn claim(self: Pending, a: A) !names.Claim {
        return .{
            .key = .{ .namespace_id = self.namespace_id, .name = self.definition.policy.table },
            .owner = try self.owner(a),
        };
    }

    pub fn key(self: Pending, buf: []u8) ![]const u8 {
        return keyForTable(buf, self.group, self.definition.policy.table_id);
    }
};

/// Stage the hidden name and its immutable request in the caller's metadata
/// transaction. Only an exact retry of both durable records can succeed.
pub fn stage(a: A, txn: anytype, pending: Pending) !void {
    const claim = try pending.claim(a);
    const name = claim.key;
    const name_key = try name.storageKeyAlloc(a, pending.group);
    defer a.free(name_key);
    const current = if (try get(txn, name_key)) |raw| try names.Entry.decode(raw) else names.Entry{};
    if (try stagePlan(a, txn, pending, current)) try txn.put(name_key, &(try (try claim.entry()).encode()));
}

/// Stage the source row. The caller publishes the occupancy from this row
/// through the same journal that tracks all other namespace producers.
pub fn stagePlan(a: A, txn: anytype, pending: Pending, current: names.Entry) !bool {
    try pending.validate(a);
    const name: names.Key = .{ .namespace_id = pending.namespace_id, .name = pending.definition.policy.table };
    var buf: [128]u8 = undefined;
    const record_key = try pending.key(&buf);
    const encoded = try std.json.Stringify.valueAlloc(a, pending, .{});
    defer a.free(encoded);
    if (encoded.len > max_command_bytes) return error.CatalogCommandTooLarge;

    try name.validateEntry(current);
    const successor = try pending.owner(a);
    if (successor.phase != .reserved) return error.InvalidCatalogRecord;
    const reserved = try current.reserve(.{ .successor = successor });
    if (try get(txn, record_key)) |previous| {
        if (!std.mem.eql(u8, previous, encoded) or !current.eql(reserved)) return error.CatalogGenerationChanged;
        return false;
    }
    if (!current.empty()) return error.CatalogGenerationChanged;
    try txn.put(record_key, encoded);
    return true;
}

fn get(txn: anytype, key: []const u8) !?[]const u8 {
    return txn.get(key) catch |err| {
        if (err == error.NotFound) return null;
        return err;
    };
}

/// A private provisioning view of one range and its authoritative owner.
pub const RangeAuthority = struct {
    pending: Pending,
    range: topology.RangeRecord,
    ordinal: u32,

    /// The ticket carries the range record for the worker, but the bounds
    /// must be reproducible from the signed range identity and layout.
    pub fn requireInitialBounds(self: RangeAuthority, a: A) !void {
        const table = try self.pending.placementTable();
        const expected = @import("../api/tables.zig").deriveInitialRangeForShard(a, table, self.pending.placement.?.transition_generation, self.ordinal) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.StoreRootEnrollmentChanged,
        };
        defer @import("table_manager.zig").freeRange(a, expected);
        if (self.range.group_id != expected.group_id or self.range.range_id != expected.range_id or self.range.table_id != expected.table_id or
            !std.mem.eql(u8, self.range.start_key, expected.start_key)) return error.StoreRootEnrollmentChanged;
        if (expected.end_key) |end| {
            if (!std.mem.eql(u8, self.range.end_key orelse return error.StoreRootEnrollmentChanged, end)) return error.StoreRootEnrollmentChanged;
        } else if (self.range.end_key != null) return error.StoreRootEnrollmentChanged;
    }

    pub fn binding(self: RangeAuthority) keys.SnapshotBinding {
        return .{
            .metadata_incarnation = self.pending.cluster,
            .metadata_group_id = self.pending.group,
            .group_id = self.range.group_id,
            .namespace = .{
                .table_id = self.range.table_id,
                .shard_id = self.range.group_id,
                .range_id = self.range.range_id,
            },
        };
    }
};

/// Reverse lookup from the data group to its immutable pending table and
/// shard ordinal. The ordinal is enough to reproduce and verify the range.
pub const RangeReservation = struct {
    table_id: u64,
    shard: u32,

    pub const encoded_len = @sizeOf(u64) + @sizeOf(u32);

    pub fn encode(self: RangeReservation) [encoded_len]u8 {
        var bytes: [encoded_len]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.table_id, .big);
        std.mem.writeInt(u32, bytes[8..12], self.shard, .big);
        return bytes;
    }

    pub fn decode(bytes: []const u8) !RangeReservation {
        if (bytes.len != encoded_len) return error.InvalidCatalogRecord;
        const table_id = std.mem.readInt(u64, bytes[0..8], .big);
        if (table_id == 0) return error.InvalidCatalogRecord;
        return .{ .table_id = table_id, .shard = std.mem.readInt(u32, bytes[8..12], .big) };
    }
};

pub fn rangePrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:managed_table_range:v1:{d}:", .{group});
}

pub fn rangeKey(buf: []u8, group: u64, data_group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:managed_table_range:v1:{d}:{x:0>16}", .{ group, data_group });
}

pub fn rangeFromKey(key: []const u8, group: u64) !?u64 {
    var buf: [128]u8 = undefined;
    const start = try rangePrefix(&buf, group);
    if (!std.mem.startsWith(u8, key, start)) return null;
    return parseId(key[start.len..]) orelse error.InvalidCatalogRecord;
}

pub fn keyForTable(buf: []u8, group: u64, table: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:managed-table-birth:{x:0>16}", .{ group, table });
}

pub fn prefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:managed-table-birth:", .{group});
}

/// Only this exact metadata key family may enter a metadata command journal.
pub fn isRecordKey(key: []const u8) bool {
    const start = "metadata:";
    const separator = ":managed-table-birth:";
    if (key.len != start.len + 16 + separator.len + 16 or !std.mem.startsWith(u8, key, start)) return false;
    const group_end = start.len + 16;
    if (!std.mem.eql(u8, key[group_end..][0..separator.len], separator)) return false;
    return parseId(key[start.len..group_end]) != null and parseId(key[group_end + separator.len ..]) != null;
}

fn parseId(hex: []const u8) ?u64 {
    if (hex.len != 16) return null;
    for (hex) |byte| if (!std.ascii.isDigit(byte) and !(byte >= 'a' and byte <= 'f')) return null;
    const id = std.fmt.parseInt(u64, hex, 16) catch return null;
    return if (id == 0) null else id;
}

pub fn tableFromKey(key: []const u8, group: u64) !?u64 {
    var buf: [128]u8 = undefined;
    const start = try prefix(&buf, group);
    if (!std.mem.startsWith(u8, key, start)) return null;
    return parseId(key[start.len..]) orelse error.InvalidCatalogRecord;
}

/// Decode into a caller-owned arena when the declaration and derived claim
/// must outlive a borrowed metadata cursor row.
pub fn decode(a: A, bytes: []const u8) !Pending {
    if (bytes.len == 0 or bytes.len > max_command_bytes) return error.CatalogCommandTooLarge;
    const value = try record_reader.parseFromSliceLeaky(Pending, a, bytes, .{ .allocate = .alloc_always });
    try value.validate(a);
    return value;
}

pub fn checked(a: A, bytes: []const u8) !std.json.Parsed(Pending) {
    if (bytes.len == 0 or bytes.len > max_command_bytes) return error.CatalogCommandTooLarge;
    var parsed = try record_reader.parseFromSlice(Pending, a, bytes, .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    try parsed.value.validate(parsed.arena.allocator());
    return parsed;
}

/// Verify that a retained request and its relation claim agree.
pub fn validateStored(a: A, group: u64, cluster: incarnation.MetadataClusterIncarnation, key: []const u8, bytes: []const u8, values: anytype) !void {
    var parsed = try checked(a, bytes);
    defer parsed.deinit();
    const pending = parsed.value;
    var buf: [128]u8 = undefined;
    if (pending.group != group or !std.mem.eql(u8, &pending.cluster, &cluster) or
        !std.mem.eql(u8, key, try pending.key(&buf))) return error.InvalidMetadataSnapshot;
    const relation: names.Key = .{ .namespace_id = pending.namespace_id, .name = pending.definition.policy.table };
    const name_key = try relation.storageKeyAlloc(a, group);
    defer a.free(name_key);
    const stored = values.get(name_key) orelse return error.InvalidMetadataSnapshot;
    const entry = try names.Entry.decode(stored);
    try relation.validateEntry(entry);
    if (!entry.eql(try (try pending.claim(a)).entry())) return error.InvalidMetadataSnapshot;
}

test "managed table birth binds hidden owner grants to the activated SQL catalog cut" {
    const version = @import("topology_protocol.zig").managed_sql_grant_cut_version;
    var seal: Publication = .{
        .table_id = 1,
        .policy_id = @splat(2),
        .catalog_epoch = 3,
        .ranges = 1,
        .copies = 1,
        .installation = @splat(4),
    };
    try std.testing.expectEqualDeep(seal, try seal.routed(false, version, 10));
    try std.testing.expectEqualDeep(seal, try seal.routed(true, version - 1, 10));
    const first = try seal.routed(true, version, 10);
    const changed = try seal.routed(true, version, 11);
    try std.testing.expect(first.sameInstallation(changed));
    try std.testing.expectEqual(first.grant_revision + 1, changed.grant_revision);
    seal.grant_revision += 1;
    try std.testing.expectEqual(changed.grant_revision + 1, (try seal.routed(true, version, 11)).grant_revision);
    try std.testing.expectError(error.InvalidCatalogRecord, seal.routed(true, version, 0));
    try std.testing.expectError(error.InvalidCatalogRecord, seal.routed(true, version, std.math.maxInt(u64)));
}

test "managed table birth binds hidden owner to catalog identity and policy epoch" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const request: Request = .{
        .namespace_id = 7,
        .logical_name = "reports",
        .issuer = "operator",
        .policy_id = @splat(3),
        .primary_policy = @splat(4),
        .schema_json =
        \\{"storage_mode":"protected_document","managed_encryption":{"field":"patient.notes","read_role":"reader","write_role":"author","decrypt_role":"clinical"}}
        ,
    };
    const protocol = @import("topology_protocol.zig");
    try std.testing.expectEqual(protocol.managed_table_range_reservation_version, try request.reservationProtocolVersion(a));
    var multiple = request;
    multiple.schema_json =
        \\{"storage_mode":"protected_document","managed_encryption":{"fields":["patient.notes","patient.diagnosis"],"read_role":"reader","write_role":"author","decrypt_role":"clinical"}}
    ;
    try std.testing.expectEqual(protocol.managed_document_paths_version, try multiple.reservationProtocolVersion(a));
    const pending_multiple = try Pending.prepare(a, multiple, 1, @splat('5'), "app", "public", 41, 8);
    try std.testing.expectEqual(protocol.managed_document_paths_version, pending_multiple.protocolVersion());
    const multiple_bytes = try std.json.Stringify.valueAlloc(a, pending_multiple, .{});
    var restored_multiple = try checked(a, multiple_bytes);
    defer restored_multiple.deinit();
    try std.testing.expectEqualStrings("patient.diagnosis", restored_multiple.value.definition.policy.fields[1]);
    var separate = multiple;
    separate.schema_json =
        \\{"storage_mode":"protected_document","managed_encryption":{"fields":["patient.notes","patient.diagnosis"],"read_role":"reader","write_role":"author","decrypt_roles":["nurse","doctor"]}}
    ;
    try std.testing.expectEqual(protocol.managed_field_roles_version, try separate.reservationProtocolVersion(a));
    const pending_separate = try Pending.prepare(a, separate, 1, @splat('5'), "app", "public", 41, 8);
    try std.testing.expectEqual(protocol.managed_field_roles_version, pending_separate.protocolVersion());
    const separate_bytes = try std.json.Stringify.valueAlloc(a, pending_separate, .{});
    var restored_separate = try checked(a, separate_bytes);
    defer restored_separate.deinit();
    try std.testing.expectEqualStrings("doctor", restored_separate.value.definition.policy.decrypt_roles[1]);

    const pending = try Pending.prepare(a, request, 1, @splat('5'), "app", "public", 41, 8);
    var aes = request;
    aes.schema_json =
        \\{"storage_mode":"protected_document","managed_encryption":{"field":"patient.notes","read_role":"reader","write_role":"author","decrypt_role":"clinical","file_cipher":"aes256-gcm"}}
    ;
    try std.testing.expectEqual(protocol.managed_table_file_cipher_version, try aes.reservationProtocolVersion(a));
    const pending_aes = try Pending.prepare(a, aes, 1, @splat('5'), "app", "public", 41, 8);
    var restored_aes = try checked(a, try std.json.Stringify.valueAlloc(a, pending_aes, .{}));
    defer restored_aes.deinit();
    try std.testing.expectEqual(protocol.managed_table_file_cipher_version, restored_aes.value.protocolVersion());
    try std.testing.expectEqual(definitions.FileCipherOption.@"aes256-gcm", restored_aes.value.definition.policy.file_cipher.?);
    try std.testing.expect(!std.mem.eql(u8, &try pending.definition.digest(a), &try restored_aes.value.definition.digest(a)));
    var pinned = request;
    pinned.schema_json =
        \\{"storage_mode":"protected_document","managed_encryption":{"field":"patient.notes","read_role":"reader","write_role":"author","decrypt_role":"clinical","initial_wrapping_keys":{"file":"cohort-disk","field":"cohort-fields"}}}
    ;
    try std.testing.expectEqual(protocol.managed_initial_wrapping_keys_version, try pinned.reservationProtocolVersion(a));
    const pending_pinned = try Pending.prepare(a, pinned, 1, @splat('5'), "app", "public", 41, 8);
    var restored_pinned = try checked(a, try std.json.Stringify.valueAlloc(a, pending_pinned, .{}));
    defer restored_pinned.deinit();
    try std.testing.expectEqual(protocol.managed_initial_wrapping_keys_version, restored_pinned.value.protocolVersion());
    const initial = restored_pinned.value.definition.policy.initial_wrapping_keys.?;
    try std.testing.expectEqualStrings("cohort-disk", initial.file);
    try std.testing.expectEqualStrings("cohort-fields", initial.field);
    try std.testing.expect(!std.mem.eql(u8, &try pending.definition.digest(a), &try restored_pinned.value.definition.digest(a)));
    const owner = try pending.owner(a);
    try std.testing.expectEqual(names.Phase.reserved, owner.phase);
    try std.testing.expectEqual(request.policy_id, owner.publication_id);
    try pending.requireReplicaPolicy(a, pending.group, pending.cluster, owner.table_id, pending.primary_policy, owner.publication_id, owner.schema_digest);
    var wrong_digest = owner.schema_digest;
    wrong_digest[0] ^= 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, pending.requireReplicaPolicy(a, pending.group, pending.cluster, owner.table_id, pending.primary_policy, owner.publication_id, wrong_digest));
    try std.testing.expectError(error.StoreRootEnrollmentChanged, pending.requireReplicaPolicy(a, pending.group, pending.cluster, owner.table_id, @splat(9), owner.publication_id, owner.schema_digest));
    try std.testing.expectEqual(@as(u64, 9), pending.definition.policy.catalog_epoch);
    try std.testing.expectEqualStrings("table:41", pending.definition.policy.proof_binding.?.physical_name);
    const bytes = try std.json.Stringify.valueAlloc(a, pending, .{});
    var restored = try checked(a, bytes);
    defer restored.deinit();
    try std.testing.expect(owner.eql(try restored.value.owner(a)));
    const Txn = struct {
        allocator: A,
        records: std.StringHashMapUnmanaged([]const u8) = .empty,

        fn get(self: *@This(), key: []const u8) ![]const u8 {
            return self.records.get(key) orelse error.NotFound;
        }

        fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            try self.records.put(self.allocator, try self.allocator.dupe(u8, key), try self.allocator.dupe(u8, value));
        }
    };
    var txn: Txn = .{ .allocator = a };
    try stage(a, &txn, pending);
    try stage(a, &txn, pending);
    try std.testing.expectEqual(@as(u32, 2), txn.records.count());
    const key: names.Key = .{ .namespace_id = request.namespace_id, .name = request.logical_name };
    const name_key = try key.storageKeyAlloc(a, pending.group);
    const entry = try names.Entry.decode(try txn.get(name_key));
    var buffer: [128]u8 = undefined;
    const plan_key = try pending.key(&buffer);
    try validateStored(a, pending.group, pending.cluster, plan_key, bytes, txn.records);
    try std.testing.expectError(error.InvalidMetadataSnapshot, validateStored(a, pending.group, @splat('6'), plan_key, bytes, txn.records));
    var superseded = entry;
    superseded.pending.?.publication_id = @splat(7);
    try txn.put(name_key, &(try superseded.encode()));
    try std.testing.expectError(error.InvalidMetadataSnapshot, validateStored(a, pending.group, pending.cluster, plan_key, bytes, txn.records));
    try txn.put(name_key, &(try entry.encode()));
    try std.testing.expect(entry.active == null);
    try std.testing.expect(owner.eql(entry.pending.?));
    var conflict = request;
    conflict.policy_id = @splat(8);
    const another = try Pending.prepare(a, conflict, 1, @splat('5'), "app", "public", 42, 8);
    try std.testing.expectError(error.CatalogAlreadyExists, stage(a, &txn, another));
    restored.value.catalog_id += 1;
    try std.testing.expectError(error.InvalidProtectedFieldPolicy, restored.value.validate(a));
    restored.value = pending;
    restored.value.previous_revision += 1;
    try std.testing.expectError(error.InvalidProtectedFieldPolicy, restored.value.validate(a));
}
