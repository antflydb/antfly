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

//! Immutable catalog route identity and borrowed local admission context.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const MetadataClusterIncarnation = @import("catalog_mutation_stamp.zig").MetadataClusterIncarnation;

const StatementTimeline = @import("../common/topology_records.zig").TableRecord.StatementTimeline;

pub const CatalogIdentityNamespace = struct {
    table_id: u64,
    shard_id: u64,
    range_id: u64,
};

/// Native-local rows retain the cluster catalog realm while their only row
/// owner is an exact admitted process/store generation, never a Raft leader.
pub const RouteExecution = union(enum) {
    replicated,
    native_local: @import("../common/topology_records.zig").RelationPersistence.Descriptor,

    // Older peers and durable catalog records use this tag for replication.
    const Wire = union(enum) {
        raft,
        native_local: @import("../common/topology_records.zig").RelationPersistence.Descriptor,
    };

    pub fn fromPersistence(value: ?@import("../common/topology_records.zig").RelationPersistence.Descriptor) RouteExecution {
        return if (value) |descriptor| .{ .native_local = descriptor } else .replicated;
    }

    pub fn validate(self: RouteExecution) !void {
        if (self == .native_local) try self.native_local.validate();
    }

    pub fn nativeJsonProjection(self: RouteExecution) Wire {
        return switch (self) {
            .replicated => .raft,
            .native_local => |descriptor| .{ .native_local = descriptor },
        };
    }

    fn fromWire(wire: Wire) RouteExecution {
        return switch (wire) {
            .raft => .replicated,
            .native_local => |descriptor| .{ .native_local = descriptor },
        };
    }

    pub fn jsonStringify(self: RouteExecution, writer: anytype) !void {
        try writer.write(self.nativeJsonProjection());
    }

    pub fn jsonParse(alloc: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !RouteExecution {
        return fromWire(try record_reader.innerParse(Wire, alloc, source, options));
    }

    pub fn jsonParseFromValue(alloc: std.mem.Allocator, value: std.json.Value, options: std.json.ParseOptions) !RouteExecution {
        return fromWire(try record_reader.innerParseFromValue(Wire, alloc, value, options));
    }
};

pub const CatalogGroupRoute = struct {
    group_id: u64,
    range_id: u64,
    identity_namespace: CatalogIdentityNamespace,
    execution: RouteExecution = .replicated,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return (comptime std.mem.eql(u8, field, "execution")) and self.execution == .replicated;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            const omit = (comptime std.mem.eql(u8, field, "execution")) and self.execution == .replicated;
            if (!omit) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};

pub const catalog_route_fence_protocol_current: u16 = 1;
pub const catalog_route_fence_header = "X-Antfly-Catalog-Route-Fence";
pub const catalog_route_fence_ack_header = "X-Antfly-Catalog-Route-Fence-Ack";
pub const catalog_route_fence_ack_value = "1";
/// Separate from routing acknowledgement: emitted only after a successful
/// fenced read-index lookup proves the logical key absent.
pub const read_index_absence_header = "X-Antfly-Read-Index-Absence";
pub const read_index_absence_value = "1";
pub const catalog_route_deadline_ms_header = "X-Antfly-Catalog-Route-Deadline-Ms";
pub const catalog_route_default_deadline_ms: u32 = 5_000;
pub const catalog_route_max_deadline_ms: u32 = 30_000;

/// Immutable authority and identity carried with every first-party
/// group-local read. The receiver validates this against its compact routing
/// projection before opening storage, so an independently cached admin
/// snapshot can never select a different table generation.
pub const CatalogRouteFence = struct {
    protocol: u16 = catalog_route_fence_protocol_current,
    metadata_group_id: u64,
    metadata_incarnation: ?MetadataClusterIncarnation = null,
    catalog_revision: u64,
    table_id: u64,
    topology_epoch: u64,
    route: CatalogGroupRoute,
    requires_statement_timeline: bool = false,
    statement_timeline: ?StatementTimeline = null,
    /// Immutable initialized image pinned before native participant admission.
    /// It authorizes no user work and never changes with a process restart.
    native_participant: ?@import("../common/relation_persistence.zig").PhysicalPin = null,
    /// Receiver-local admission context. These fields are intentionally
    /// excluded from the wire representation: monotonic clocks and borrowed
    /// cancellation callbacks are process-local capabilities.
    /// Authenticated receiver-local owner, populated only after a signed
    /// lifetime grant has been verified. Never accepted from the fence JSON.
    admission_sql_relation_owner: ?@import("../common/relation_persistence.zig").Owner = null,
    admission_relation_minter: ?@import("../common/relation_owner_authority.zig").Minter = null,
    admission_relation_grant: []const u8 = "",
    /// Distinct trigger preparation purpose; never an owner/namespace grant.
    admission_trigger_minter: ?@import("../common/trigger_preparation_authority.zig").Minter = null,
    admission_trigger_grant: []const u8 = "",

    admission_body_digest: ?[32]u8 = null,
    admission_command_digest: ?[32]u8 = null,
    admission_deadline_ns: ?u64 = null,
    admission_deadline_io: ?@import("antfly_runtime_abi").io_abi.Borrow = null,
    admission_cancellation: CancellationToken = .none,
    /// Synchronous return slot. Like the deadline and cancellation above
    /// this never enters a replicated entry, cached route or wire fence.
    admission_decision: ?*?DecisionReceipt = null,
    /// Process-local eligibility for a second, projection-only pass.
    /// Never taken from the wire. Does not replace local ownership checks.
    admission_delivered_projection: bool = false,

    /// Evidence returned by the coordinator AFTER successful application.
    /// Bind the logical instant to the same ordered participant set as the
    /// durable decision. This is an identity check on a trusted control
    /// reply, not a grant to deliver, skip delivery, or authorize a read.
    pub const DecisionReceipt = struct {
        logical_hex: [32]u8,
        identity_hex: [64]u8,

        /// The resolve RPC carries a receipt alone. A forwarded group batch
        /// can carry the same receipt alongside its ordinary counts. Older
        /// owners omit the field. No optional parse can turn an applied
        /// decision into a transport failure.
        pub fn readResponse(a: std.mem.Allocator, bytes: []const u8) ?@This() {
            if (bytes.len == 0 or bytes.len > 1024) return null;
            const Reply = struct { decision_receipt: DecisionReceipt };
            const decoded = record_reader.parseFromSlice(Reply, a, bytes, .{ .ignore_unknown_fields = true }) catch return null;
            defer decoded.deinit();
            return decoded.value.decision_receipt;
        }

        pub fn fromCommitted(
            fence: CatalogRouteFence,
            id: [16]u8,
            version: u64,
            groups: []const u64,
            logical: [16]u8,
        ) ?@This() {
            const timeline = fence.statement_timeline orelse return null;
            const value = std.mem.readInt(u128, &logical, .big);
            if (value == 0 or value == std.math.maxInt(u128) or version == 0 or
                groups.len == 0 or groups.len > 64 or groups[0] != fence.route.group_id)
                return null;
            var h = std.crypto.hash.Blake3.init(.{});
            h.update("antfly/committed-statement-receipt/v1");
            h.update(&timeline.lineage);
            h.update(&id);
            h.update(&logical);
            var bytes: [8]u8 = undefined;
            for ([_]u64{ fence.table_id, version }) |part| {
                std.mem.writeInt(u64, &bytes, part, .big);
                h.update(&bytes);
            }
            for (groups) |group| {
                std.mem.writeInt(u64, &bytes, group, .big);
                h.update(&bytes);
            }
            var digest: [32]u8 = undefined;
            h.final(&digest);
            return .{ .logical_hex = std.fmt.bytesToHex(logical, .lower), .identity_hex = std.fmt.bytesToHex(digest, .lower) };
        }

        pub fn instant(self: @This(), fence: CatalogRouteFence, id: [16]u8, version: u64, groups: []const u64) ?u128 {
            var logical: [16]u8 = undefined;
            _ = std.fmt.hexToBytes(&logical, &self.logical_hex) catch return null;
            const expected = fromCommitted(fence, id, version, groups, logical) orelse return null;
            if (!std.meta.eql(expected, self)) return null;
            return std.mem.readInt(u128, &logical, .big);
        }
    };

    // Version one recipients reject this before dispatch. Ordinary routed
    // operations retain their existing wire version throughout an upgrade.
    pub const decision_protocol: u16 = 2;

    const Wire = struct {
        protocol: u16 = catalog_route_fence_protocol_current,
        metadata_group_id: u64,
        metadata_incarnation: ?MetadataClusterIncarnation = null,
        catalog_revision: u64,
        table_id: u64,
        topology_epoch: u64,
        route: CatalogGroupRoute,
        requires_statement_timeline: bool = false,
        statement_timeline: ?StatementTimeline = null,
        native_participant: ?@import("../common/relation_persistence.zig").PhysicalPin = null,

        pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
            if (comptime std.mem.eql(u8, field, "requires_statement_timeline")) return !self.requires_statement_timeline;
            if (comptime std.mem.eql(u8, field, "statement_timeline")) return self.statement_timeline == null;
            return (comptime std.mem.eql(u8, field, "native_participant")) and self.native_participant == null;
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
    };

    fn wire(self: @This()) Wire {
        return .{
            .protocol = self.protocol,
            .metadata_group_id = self.metadata_group_id,
            .metadata_incarnation = self.metadata_incarnation,
            .catalog_revision = self.catalog_revision,
            .table_id = self.table_id,
            .topology_epoch = self.topology_epoch,
            .route = self.route,
            .requires_statement_timeline = self.requires_statement_timeline,
            .statement_timeline = self.statement_timeline,
            .native_participant = self.native_participant,
        };
    }

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        try jw.write(self.wire());
    }

    /// The binary-safe durable transaction encoder also uses the wire-only
    /// projection; borrowed process-local admission callbacks are never data.
    pub fn nativeJsonProjection(self: @This()) Wire {
        return self.wire();
    }

    pub fn jsonParse(alloc: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
        const value = try record_reader.innerParse(Wire, alloc, source, options);
        return .{
            .protocol = value.protocol,
            .metadata_group_id = value.metadata_group_id,
            .metadata_incarnation = value.metadata_incarnation,
            .catalog_revision = value.catalog_revision,
            .table_id = value.table_id,
            .topology_epoch = value.topology_epoch,
            .route = value.route,
            .requires_statement_timeline = value.requires_statement_timeline,
            .statement_timeline = value.statement_timeline,
            .native_participant = value.native_participant,
        };
    }

    /// Pending routes remain structurally valid for placement and installation.
    /// Only user admission requires the immutable baseline to be published.
    pub fn requireStatementReady(self: @This()) !void {
        if (self.requires_statement_timeline and self.statement_timeline == null)
            return error.StorageReadTemporarilyUnavailable;
    }

    /// Always check the owner's current projection first. A caller may have
    /// omitted the marker or presented a projected post-installation route.
    pub fn validateStatementRoute(self: @This(), offered: @This()) !void {
        try self.requireStatementReady();
        if (self.requires_statement_timeline != offered.requires_statement_timeline or
            !std.meta.eql(self.statement_timeline, offered.statement_timeline))
            return error.TopologyChanged;
    }

    pub fn validate(self: @This()) !void {
        if (self.protocol != catalog_route_fence_protocol_current and self.protocol != decision_protocol) return error.UnsupportedCatalogRouteFence;
        if (self.metadata_group_id == 0 or self.table_id == 0 or self.route.group_id == 0) return error.InvalidCatalogRouteFence;
        if (self.route.identity_namespace.table_id != self.table_id) return error.InvalidCatalogRouteFence;
        if (self.statement_timeline) |timeline| timeline.requireAuthority(self.metadata_incarnation, self.table_id) catch return error.InvalidCatalogRouteFence;
        try self.route.execution.validate();
        if (self.native_participant) |pin| {
            try pin.validate();
            if (self.route.execution != .native_local or pin.table_id != self.table_id or
                pin.shard_id != self.route.identity_namespace.shard_id or pin.range_id != self.route.identity_namespace.range_id or
                pin.data_generation != self.route.execution.native_local.data_generation) return error.InvalidCatalogRouteFence;
        }
    }

    pub fn jsonParseFromValue(alloc: std.mem.Allocator, value: std.json.Value, options: std.json.ParseOptions) !@This() {
        const parsed = try record_reader.innerParseFromValue(Wire, alloc, value, options);
        return .{
            .protocol = parsed.protocol,
            .metadata_group_id = parsed.metadata_group_id,
            .metadata_incarnation = parsed.metadata_incarnation,
            .catalog_revision = parsed.catalog_revision,
            .table_id = parsed.table_id,
            .topology_epoch = parsed.topology_epoch,
            .route = parsed.route,
            .requires_statement_timeline = parsed.requires_statement_timeline,
            .statement_timeline = parsed.statement_timeline,
            .native_participant = parsed.native_participant,
        };
    }
};

test "native local catalog route binds exact owner while ordinary wire and local grant stay private" {
    const a = std.testing.allocator;
    var fence: CatalogRouteFence = .{ .metadata_group_id = 1, .catalog_revision = 2, .table_id = 3, .topology_epoch = 4, .route = .{ .group_id = 5, .range_id = 6, .identity_namespace = .{ .table_id = 3, .shard_id = 5, .range_id = 6 } } };
    const ordinary = try std.json.Stringify.valueAlloc(a, fence, .{});
    defer a.free(ordinary);
    try std.testing.expect(std.mem.indexOf(u8, ordinary, "execution") == null);
    const Generic = struct {
        value: CatalogRouteFence,
        pub fn jsonStringify(self: @This(), stream: anytype) !void {
            return @import("../storage/db/relational/integrity/json.zig").write(self.value, stream);
        }
    };
    const durable_ordinary = try std.json.Stringify.valueAlloc(a, Generic{ .value = fence }, .{});
    defer a.free(durable_ordinary);
    try std.testing.expectEqualStrings(ordinary, durable_ordinary);

    fence.route.execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 8, .generation_instance = @splat(9), .data_generation = 10 } };
    fence.admission_relation_grant = "private-owner-grant";
    fence.admission_body_digest = @splat(11);
    fence.admission_command_digest = @splat(12);
    fence.admission_delivered_projection = true;
    const native = try std.json.Stringify.valueAlloc(a, fence, .{});
    defer a.free(native);
    try std.testing.expect(std.mem.indexOf(u8, native, "private-owner-grant") == null);
    try std.testing.expect(std.mem.indexOf(u8, native, "admission_") == null);
    var decoded = try std.json.parseFromSlice(CatalogRouteFence, a, native, .{});
    defer decoded.deinit();
    try decoded.value.validate();
    try std.testing.expect(std.meta.eql(fence.route, decoded.value.route));
    try std.testing.expect(decoded.value.admission_sql_relation_owner == null);
    try std.testing.expect(decoded.value.admission_relation_minter == null);
    try std.testing.expect(!decoded.value.admission_delivered_projection);
    var replaced = decoded.value.route;
    replaced.execution.native_local.data_generation += 1;
    try std.testing.expect(!std.meta.eql(fence.route, replaced));
}

test "catalog route fence preserves legacy bytes and binds statement activation" {
    const a = std.testing.allocator;
    const Durable = struct {
        value: CatalogRouteFence,
        pub fn jsonStringify(self: @This(), stream: anytype) !void {
            return @import("../storage/db/relational/integrity/json.zig").write(self.value, stream);
        }
    };
    const legacy =
        \\{"protocol":1,"metadata_group_id":1,"metadata_incarnation":null,"catalog_revision":2,"table_id":3,"topology_epoch":4,"route":{"group_id":5,"range_id":6,"identity_namespace":{"table_id":3,"shard_id":5,"range_id":6}}}
    ;
    var parsed = try std.json.parseFromSlice(CatalogRouteFence, a, legacy, .{});
    defer parsed.deinit();
    var fence = parsed.value;
    try std.testing.expect(fence.statement_timeline == null);
    fence.admission_deadline_ns = 42;
    const plain = try std.json.Stringify.valueAlloc(a, fence, .{});
    defer a.free(plain);
    const durable = try std.json.Stringify.valueAlloc(a, Durable{ .value = fence }, .{});
    defer a.free(durable);
    try std.testing.expectEqualStrings(legacy, plain);
    try std.testing.expectEqualStrings(legacy, durable);

    const incarnation: [32]u8 = @splat('a');
    try fence.requireStatementReady();
    fence.requires_statement_timeline = true;
    try fence.validate();
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, fence.requireStatementReady());
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, fence.validateStatementRoute(parsed.value));
    const activation = try StatementTimeline.derive(incarnation, fence.table_id, 7);
    fence.statement_timeline = activation;
    try std.testing.expectError(error.InvalidCatalogRouteFence, fence.validate());
    fence.metadata_incarnation = @splat('b');
    try std.testing.expectError(error.InvalidCatalogRouteFence, fence.validate());
    fence.metadata_incarnation = incarnation;
    for ([_]StatementTimeline{
        try StatementTimeline.derive(incarnation, fence.table_id + 1, 7),
        .{ .activation_epoch = 8, .lineage = activation.lineage },
    }) |wrong| {
        fence.statement_timeline = wrong;
        try std.testing.expectError(error.InvalidCatalogRouteFence, fence.validate());
    }
    fence.statement_timeline = activation;
    try fence.validateStatementRoute(fence);
    var unmarked = fence;
    unmarked.requires_statement_timeline = false;
    try std.testing.expectError(error.TopologyChanged, fence.validateStatementRoute(unmarked));
    const wire = try std.json.Stringify.valueAlloc(a, fence, .{});
    defer a.free(wire);
    const native = try std.json.Stringify.valueAlloc(a, Durable{ .value = fence }, .{});
    defer a.free(native);
    for ([_][]const u8{ wire, native }) |bytes| {
        var decoded = try std.json.parseFromSlice(CatalogRouteFence, a, bytes, .{});
        defer decoded.deinit();
        try decoded.value.validate();
        try std.testing.expect(decoded.value.requires_statement_timeline);
        try std.testing.expectEqualDeep(fence.statement_timeline, decoded.value.statement_timeline);
        try std.testing.expect(decoded.value.admission_deadline_ns == null);
        var tree = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
        defer tree.deinit();
        var from_value = try std.json.parseFromValue(CatalogRouteFence, a, tree.value, .{});
        defer from_value.deinit();
        try from_value.value.validate();
        try std.testing.expect(from_value.value.requires_statement_timeline);
        try std.testing.expectEqualDeep(fence.statement_timeline, from_value.value.statement_timeline);
    }
    fence.statement_timeline.?.activation_epoch = 0;
    try std.testing.expectError(error.InvalidCatalogRouteFence, fence.validate());
    fence.statement_timeline = .{ .lineage = @splat(0), .activation_epoch = 7 };
    try std.testing.expectError(error.InvalidCatalogRouteFence, fence.validate());
}
