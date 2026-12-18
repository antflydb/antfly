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

//! Current replicated range descriptor, effective after its ordered
//! installation. Resolve from the apply prefix, never the incoming row.
//! This is one control per range. It carries no read history or local mount.
const std = @import("std");
const local = @import("antfly_local_sources");
const Fence = local.metadata_catalog_route_contract.CatalogRouteFence;
const Descriptor = @import("../storage/kernel_owner_descriptor.zig").Descriptor;
const Target = @import("statement_entry.zig").Target;
const Position = local.storage_db_apply_receipts.OrderedApplyReceipt;

pub const Record = struct {
    version: u8 = 1,
    installed: Position,
    logical_digest: ?[32]u8 = null,
    // The prepared logical interval, independent of first-open hints.
    bounds: [32]u8,
    table: []const u8,
    fence: Fence,
    descriptor: Descriptor,

    /// Build the group control from the preparation reloaded under a
    /// metadata fence. The digest belongs to the accepted command. A
    /// concurrent placement rebind invalidates a delayed installation
    /// even though it preserves the logical timeline.
    pub fn fromPreparation(
        a: std.mem.Allocator,
        intent: @import("../metadata/storage/statement_activation.zig").Intent,
        accepted_digest: [32]u8,
        current: Target,
        position: Position,
    ) !Record {
        const bounds = try preparationBounds(a, intent, accepted_digest, current);
        const record = Record{
            .installed = position,
            .logical_digest = intent.logicalDigest(),
            .bounds = bounds,
            .table = current.table,
            .descriptor = current.descriptor,
            .fence = current.fence.*,
        };
        try record.validate(current.fence.route.group_id);
        return record;
    }

    fn preparationBounds(a: std.mem.Allocator, intent: Intent, accepted_digest: [32]u8, current: Target) ![32]u8 {
        if (!std.meta.eql(try intent.digest(a), accepted_digest)) return error.InvalidTableTransitionFence;
        const fence = current.fence;
        const expected = try intent.timeline();
        if (fence.metadata_group_id != intent.metadata_group or fence.table_id != intent.table or
            !std.meta.eql(fence.metadata_incarnation orelse return error.InvalidTimelineOwner, intent.incarnation) or
            !std.meta.eql(fence.statement_timeline orelse return error.InvalidTimelineOwner, expected))
            return error.InvalidTimelineOwner;
        const group = fence.route.group_id;
        const range = for (intent.ranges) |item| {
            if (item.group == group) break item;
        } else return error.InvalidTimelineOwner;
        const ns = fence.route.identity_namespace;
        if (ns.shard_id != range.shard or ns.range_id != range.range) return error.InvalidTimelineOwner;
        if (current.descriptor.lsm_root_generation == 0 or fence.topology_epoch == 0 or fence.catalog_revision == 0) return error.InvalidTimelineOwner;
        if (comptime @hasField(@TypeOf(fence.route), "execution")) {
            if (fence.route.execution != .raft) return error.InvalidTimelineOwner;
        }
        return range.bounds;
    }

    pub fn verifyPreparation(self: *const Record, a: std.mem.Allocator, intent: Intent, accepted: [32]u8) !void {
        try self.validate(self.fence.route.group_id);
        const digest = self.logical_digest orelse return error.InvalidTableTransitionFence;
        if (!std.meta.eql(digest, intent.logicalDigest())) return error.InvalidTableTransitionFence;
        const bounds = try preparationBounds(a, intent, accepted, self.target());
        if (!std.meta.eql(self.bounds, bounds)) return error.InvalidTimelineOwner;
    }

    pub fn target(self: *const Record) Target {
        return .{ .table = self.table, .fence = &self.fence, .descriptor = self.descriptor };
    }

    fn validate(self: *const Record, group: u64) !void {
        if (self.version != 1 or self.installed.term == 0 or self.installed.index == 0 or
            self.fence.route.group_id != group or self.fence.statement_timeline == null or
            self.fence.topology_epoch == 0 or self.fence.catalog_revision == 0 or
            self.descriptor.lsm_root_generation == 0) return error.InvalidTimelineOwner;
        try self.target().validate();
        if (comptime @hasField(@TypeOf(self.fence.route), "execution")) {
            if (self.fence.route.execution != .raft) return error.InvalidTimelineOwner;
        }
    }

    pub fn forEntry(self: *const Record, group: u64, position: Position) !Target {
        try self.validate(group);
        if (position.index <= self.installed.index or position.term < self.installed.term)
            return error.InvalidTimelinePosition;
        return self.target();
    }

    pub fn encode(self: *const Record, a: std.mem.Allocator, group: u64) ![]u8 {
        try self.validate(group);
        const body = try std.json.Stringify.valueAlloc(a, self.*, .{});
        defer a.free(body);
        if (body.len > max_body) return error.InvalidTimelineRecord;
        const bytes = try a.alloc(u8, 32 + body.len);
        std.crypto.hash.Blake3.hash(body, bytes[0..32], .{});
        @memcpy(bytes[32..], body);
        return bytes;
    }
};

/// Verify the raw control and the independently opened native checkpoint
/// together. Missing evidence on either side of a migration is fatal.
/// The applied index may include no-ops after the last primary receipt.
pub fn verifyPrimary(record: ?*const Record, group: u64, applied: u64, db: anytype) !void {
    const visibility = local.storage_db_apply_receipts.visibility;
    var txn = try db.core.store.beginReadTxn();
    defer txn.abort();
    const owner = try visibility.recoveryOwner(&txn);
    const route = record orelse {
        if (owner != null) return error.MissingTimelineBaseline;
        return;
    };
    try route.validate(group);
    const active = db.getRange();
    if (!std.meta.eql(route.bounds, local.storage_statement_read_fence.RankedRead.rangeDigest(active.start, active.end)))
        return error.InvalidTimelineOwner;
    const mounted = db.statementBinding();
    const ns = route.fence.route.identity_namespace;
    if (!mounted.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }))
        return error.InvalidTimelineOwner;
    const expected = visibility.Owner{
        .lineage = route.fence.statement_timeline.?.lineage,
        .incarnation = mounted.domain() orelse return error.InvalidTimelineOwner,
    };
    if (!std.meta.eql(expected, owner orelse return error.MissingTimelineBaseline)) return error.InvalidTimelineOwner;
    const progress = try visibility.Progress.load(&txn, expected);
    const position = progress.position;
    if (position.index > applied or position.index < route.installed.index or position.term < route.installed.term or
        (position.index == route.installed.index and position.term != route.installed.term)) return error.InvalidTimelinePosition;
}

const max_body = 16 * 1024 * 1024;

// The command carries the immutable metadata preparation so replay never
// consults a newer catalog. No leader-supplied Raft position is accepted.
// The leader must authorize these exact bytes against the frozen cut.
const Intent = @import("../metadata/storage/statement_activation.zig").Intent;
const profile = @import("../common/data_raft_protocol.zig").statement_v1_profile;
const Install = struct {
    statement_v1: []const u8,
    table: []const u8,
    batch: ?u8,
    decoder: u16,
    preparation: Intent,
    predecessor: u64,
    digest: [32]u8,
    fence: Fence,
    descriptor: Descriptor,
};

pub fn isInstall(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, "{\"statement_v1\":\"install\",");
}

pub fn encodeInstall(a: std.mem.Allocator, intent: Intent, accepted: [32]u8, target: Target, predecessor: u64) ![]u8 {
    try target.validate();
    _ = try Record.preparationBounds(a, intent, accepted, target);
    const bytes = try std.json.Stringify.valueAlloc(a, Install{
        .statement_v1 = "install",
        .table = target.table,
        .batch = null,
        .decoder = profile,
        .preparation = intent,
        .predecessor = predecessor,
        .digest = accepted,
        .fence = target.fence.*,
        .descriptor = target.descriptor,
    }, .{});
    errdefer a.free(bytes);
    if (bytes.len > max_body or !isInstall(bytes)) return error.InvalidTimelineRecord;
    return bytes;
}

pub const Installation = struct {
    wire: std.json.Parsed(Install),
    record: Record,

    /// The member comes from the local applied replica descriptor. Do
    /// not copy the selected leader's physical identity into a follower.
    /// The owner checks the supplied bounds against the mounted range.
    pub fn applyReplica(
        self: *const Installation,
        a: std.mem.Allocator,
        member: local.storage_read_consistency.ReadSafetyBarrier.Placement,
        lease: anytype,
    ) !local.storage_db_apply_receipts.visibility.InstalledBaseline {
        const ns = lease.binding.namespace;
        if (lease.group != self.record.fence.route.group_id or ns.table_id != self.record.fence.table_id or
            !std.mem.eql(u8, lease.table, self.record.table)) return error.InvalidTimelineOwner;
        return self.wire.value.preparation.installReplica(a, .{
            .group = lease.group,
            .shard = ns.shard_id,
            .range = ns.range_id,
            .primary_root = lease.binding.root,
            .bounds = self.record.bounds,
            .placement = member,
        }, lease, self.record.installed, self.wire.value.predecessor);
    }

    pub fn deinit(self: *const Installation) void {
        self.wire.deinit();
    }
};

pub fn decodeInstall(a: std.mem.Allocator, group: u64, position: Position, bytes: []const u8) !Installation {
    if (bytes.len > max_body or !isInstall(bytes)) return error.InvalidTimelineRecord;
    var wire = try std.json.parseFromSlice(Install, a, bytes, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
    errdefer wire.deinit();
    const value = &wire.value;
    if (value.predecessor >= position.index or value.batch != null or value.decoder != profile or value.fence.route.group_id != group)
        return error.InvalidTimelineRecord;
    const record = try Record.fromPreparation(a, value.preparation, value.digest, .{
        .table = value.table,
        .descriptor = value.descriptor,
        .fence = &value.fence,
    }, position);
    return .{ .wire = wire, .record = record };
}

/// Own all slices after the borrowed control page is released.
pub fn decode(a: std.mem.Allocator, group: u64, bytes: []const u8) !std.json.Parsed(Record) {
    if (bytes.len <= 32 or bytes.len > 32 + max_body) return error.InvalidTimelineRecord;
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(bytes[32..], &digest, .{});
    if (!std.mem.eql(u8, bytes[0..32], &digest)) return error.InvalidTimelineRecord;
    var parsed = try std.json.parseFromSlice(Record, a, bytes[32..], .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
    errdefer parsed.deinit();
    try parsed.value.validate(group);
    return parsed;
}
