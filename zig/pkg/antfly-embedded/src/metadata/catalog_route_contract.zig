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
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const MetadataClusterIncarnation = @import("catalog_mutation_stamp.zig").MetadataClusterIncarnation;

const StatementTimeline = @import("../common/topology_records.zig").TableRecord.StatementTimeline;

pub const CatalogIdentityNamespace = struct {
    table_id: u64,
    shard_id: u64,
    range_id: u64,
};

pub const CatalogGroupRoute = struct {
    group_id: u64,
    range_id: u64,
    identity_namespace: CatalogIdentityNamespace,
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
    statement_timeline: ?StatementTimeline = null,
    /// Receiver-local admission context. These fields are intentionally
    /// excluded from the wire representation: monotonic clocks and borrowed
    /// cancellation callbacks are process-local capabilities.
    admission_deadline_ns: ?u64 = null,
    admission_deadline_io: ?@import("antfly_runtime_abi").io_abi.Borrow = null,
    admission_cancellation: CancellationToken = .none,

    const Wire = struct {
        protocol: u16 = catalog_route_fence_protocol_current,
        metadata_group_id: u64,
        metadata_incarnation: ?MetadataClusterIncarnation = null,
        catalog_revision: u64,
        table_id: u64,
        topology_epoch: u64,
        route: CatalogGroupRoute,
        statement_timeline: ?StatementTimeline = null,

        pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
            return (comptime std.mem.eql(u8, field, "statement_timeline")) and self.statement_timeline == null;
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
            .statement_timeline = self.statement_timeline,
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
        const value = try std.json.innerParse(Wire, alloc, source, options);
        return .{
            .protocol = value.protocol,
            .metadata_group_id = value.metadata_group_id,
            .metadata_incarnation = value.metadata_incarnation,
            .catalog_revision = value.catalog_revision,
            .table_id = value.table_id,
            .topology_epoch = value.topology_epoch,
            .route = value.route,
            .statement_timeline = value.statement_timeline,
        };
    }

    pub fn validate(self: @This()) !void {
        if (self.protocol != catalog_route_fence_protocol_current) return error.UnsupportedCatalogRouteFence;
        if (self.metadata_group_id == 0 or self.table_id == 0 or self.route.group_id == 0) return error.InvalidCatalogRouteFence;
        if (self.route.identity_namespace.table_id != self.table_id) return error.InvalidCatalogRouteFence;
        if (self.statement_timeline) |timeline| timeline.requireAuthority(self.metadata_incarnation, self.table_id) catch return error.InvalidCatalogRouteFence;
    }

    pub fn jsonParseFromValue(alloc: std.mem.Allocator, value: std.json.Value, options: std.json.ParseOptions) !@This() {
        const parsed = try std.json.innerParseFromValue(Wire, alloc, value, options);
        return .{
            .protocol = parsed.protocol,
            .metadata_group_id = parsed.metadata_group_id,
            .metadata_incarnation = parsed.metadata_incarnation,
            .catalog_revision = parsed.catalog_revision,
            .table_id = parsed.table_id,
            .topology_epoch = parsed.topology_epoch,
            .route = parsed.route,
            .statement_timeline = parsed.statement_timeline,
        };
    }
};

test "catalog route fence preserves legacy bytes and binds statement activation" {
    const a = std.testing.allocator;
    const Durable = struct {
        value: CatalogRouteFence,
        pub fn jsonStringify(self: @This(), stream: anytype) !void {
            return @import("../storage/db/relational_integrity_json.zig").write(self.value, stream);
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
    const wire = try std.json.Stringify.valueAlloc(a, fence, .{});
    defer a.free(wire);
    const native = try std.json.Stringify.valueAlloc(a, Durable{ .value = fence }, .{});
    defer a.free(native);
    for ([_][]const u8{ wire, native }) |bytes| {
        var decoded = try std.json.parseFromSlice(CatalogRouteFence, a, bytes, .{});
        defer decoded.deinit();
        try decoded.value.validate();
        try std.testing.expectEqualDeep(fence.statement_timeline, decoded.value.statement_timeline);
        try std.testing.expect(decoded.value.admission_deadline_ns == null);
        var tree = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
        defer tree.deinit();
        var from_value = try std.json.parseFromValue(CatalogRouteFence, a, tree.value, .{});
        defer from_value.deinit();
        try from_value.value.validate();
        try std.testing.expectEqualDeep(fence.statement_timeline, from_value.value.statement_timeline);
    }
    fence.statement_timeline.?.activation_epoch = 0;
    try std.testing.expectError(error.InvalidCatalogRouteFence, fence.validate());
    fence.statement_timeline = .{ .lineage = @splat(0), .activation_epoch = 7 };
    try std.testing.expectError(error.InvalidCatalogRouteFence, fence.validate());
}
