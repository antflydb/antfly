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
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const Fence = local.metadata_catalog_route_contract.CatalogRouteFence;
const Descriptor = @import("../storage/kernel_owner_descriptor.zig").Descriptor;
const Target = @import("statement_entry.zig").Target;
const Position = local.storage_db_apply_receipts.OrderedApplyReceipt;

pub const Record = struct {
    version: u16 = install_format,
    installed: Position,
    copy_predecessor: u64 = 0,
    logical_digest: [32]u8,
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
        // Generation zero selects the current backend root on a fresh
        // provisioned owner. The enrolled physical root and descriptor
        // lease prove identity. Still compare the full descriptor on replay.
        if (fence.topology_epoch == 0 or fence.catalog_revision == 0) return error.InvalidTimelineOwner;
        if (fence.route.execution != .replicated) return error.InvalidTimelineOwner;
        return range.bounds;
    }

    pub fn verifyPreparation(self: *const Record, a: std.mem.Allocator, intent: Intent, accepted: [32]u8) !void {
        try self.validate(self.fence.route.group_id);
        const digest = self.logical_digest;
        if (!std.meta.eql(digest, intent.logicalDigest())) return error.InvalidTableTransitionFence;
        const bounds = try preparationBounds(a, intent, accepted, self.target());
        if (!std.meta.eql(self.bounds, bounds)) return error.InvalidTimelineOwner;
    }

    /// The range's logical namespace survives a split. Require the
    /// physical topology epoch as well, including unchanged neighbors.
    pub fn verifySplitSide(self: *const Record, a: std.mem.Allocator, plan: *const @import("../metadata/storage/statement_activation.zig").Split.Prepared, side: enum { prior, next }) !void {
        const intent = if (side == .prior) plan.prior else plan.next;
        const epoch = if (side == .prior) plan.prior_epoch else plan.next_epoch;
        if (self.fence.topology_epoch != epoch) return error.InvalidTableTransitionFence;
        try self.verifyPreparation(a, intent, if (side == .prior) plan.prior_preparation else plan.next_preparation);
    }

    pub fn target(self: *const Record) Target {
        return .{ .table = self.table, .fence = &self.fence, .descriptor = self.descriptor };
    }

    fn validate(self: *const Record, group: u64) !void {
        if (self.version != install_format or self.copy_predecessor >= self.installed.index or std.mem.allEqual(u8, &self.logical_digest, 0) or self.installed.term == 0 or self.installed.index == 0 or
            self.fence.route.group_id != group or self.fence.statement_timeline == null or
            self.fence.topology_epoch == 0 or self.fence.catalog_revision == 0) return error.InvalidTimelineOwner;
        try self.target().validate();
        if (self.fence.route.execution != .replicated) return error.InvalidTimelineOwner;
    }

    /// Raw apply can run ahead of native apply by one handoff. In that
    /// case the last sealed parent, including its exact split and copy,
    /// is the only predecessor that can prove native coverage.
    pub fn requireNativeCoverage(self: *const Record, lease: anytype, prior: @import("../storage/data_raft_projection_wire.zig").StatementPredecessor) !void {
        try self.validate(lease.group);
        const visibility = local.storage_db_apply_receipts.visibility;
        const ns = self.fence.route.identity_namespace;
        if (!std.mem.eql(u8, lease.table, self.table) or
            !lease.binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }))
            return error.InvalidTimelineOwner;
        const owner: visibility.Owner = .{
            .lineage = self.fence.statement_timeline.?.lineage,
            .incarnation = lease.binding.domain() orelse return error.InvalidTimelineOwner,
        };
        try self.requireInstalledPosition(.{ .term = prior.raw_term, .index = prior.raw_index });
        const frozen: visibility.SourceSeal = .{ .plan = prior.plan, .bounds = prior.bounds, .copy = prior.copy };
        try frozen.validate();
        var used_parent_bounds = false;
        const observed = lease.replayHead(owner.lineage, self.bounds) catch |err| blk: {
            if (err != error.InvalidTimelineOwner or std.meta.eql(self.bounds, frozen.bounds)) return err;
            used_parent_bounds = true;
            break :blk try lease.replayHead(owner.lineage, frozen.bounds);
        };
        const head = observed orelse return error.MissingTimelineBaseline;
        if (!std.meta.eql(owner, head.owner)) return error.InvalidTimelineOwner;
        if (head.position.index < self.installed.index) {
            if (head.position.index != prior.frozen_index or head.position.term != prior.frozen_term or
                !std.meta.eql(head.seal orelse return error.InvalidTimelineBaseline, frozen))
                return error.InvalidTimelineBaseline;
            return;
        }
        if (used_parent_bounds) return error.InvalidTimelineOwner;
        try self.requireInstalledPosition(head.position);
        if (head.position.index > prior.raw_index or head.position.term > prior.raw_term or
            (head.position.index == prior.raw_index and head.position.term != prior.raw_term))
            return error.InvalidTimelinePosition;
    }

    fn requireInstalledPosition(self: *const Record, position: Position) !void {
        if (position.index < self.installed.index or position.term < self.installed.term or
            (position.index == self.installed.index and position.term != self.installed.term)) return error.InvalidTimelinePosition;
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
/// together. A timeline head and its installed route must agree.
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
    if (position.index > applied) return error.InvalidTimelinePosition;
    try route.requireInstalledPosition(position);
}

const max_body = 16 * 1024 * 1024;

// The command carries the immutable metadata preparation so replay never
// consults a newer catalog. No leader-supplied Raft position is accepted.
// The leader must authorize these exact bytes against the frozen cut.
const Intent = @import("../metadata/storage/statement_activation.zig").Intent;
const install_format = @import("../common/data_raft_protocol.zig").statement_version;
const successor_format = @import("../common/data_raft_protocol.zig").statement_decoder_version;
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

/// QuePaxa work-prefix seal. No primary position is assigned.
pub const Drain = struct {
    statement_v1: []const u8 = "drain",
    decoder: u16,
    group: u64,
    table_id: u64,
    logical: [32]u8,
    preparation: [32]u8,
};

pub fn isDrain(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, "{\"statement_v1\":\"drain\",");
}

pub fn decodeDrain(a: std.mem.Allocator, group: u64, bytes: []const u8) !Drain {
    if (!isDrain(bytes) or bytes.len > 1024) return error.InvalidTimelineRecord;
    const parsed = try record_reader.parseFromSlice(Drain, a, bytes, .{});
    defer parsed.deinit();
    var result = parsed.value;
    if (!std.mem.eql(u8, result.statement_v1, "drain") or result.decoder != install_format or result.group != group or
        group == 0 or result.table_id == 0 or std.mem.allEqual(u8, &result.logical, 0) or std.mem.allEqual(u8, &result.preparation, 0))
        return error.InvalidTimelineRecord;
    result.statement_v1 = "drain";
    return result;
}

pub fn isInstall(bytes: []const u8) bool {
    return @import("../common/data_raft_protocol.zig").isStatementInstall(bytes);
}

/// An initial installation is decoded against the proposed log position
/// before taking the Raft mutex. Own the encoder's only buffer, so the
/// locked append cannot be given a different payload after validation.
/// Fresh metadata and voter authority remain mandatory at admission.
/// Apply and recovery independently decode the committed entry.
pub const PreparedInstall = struct {
    group: u64,
    position: Position,
    digest: [32]u8,
    bytes: []const u8,

    pub fn init(a: std.mem.Allocator, group: u64, position: Position, intent: Intent, digest: [32]u8, target: Target, predecessor: u64) !PreparedInstall {
        const bytes = try encodeInstall(a, intent, digest, target, predecessor);
        errdefer a.free(bytes);
        const installation = try decodeInstall(a, group, position, bytes);
        defer installation.deinit();
        if (installation.replacement != null or !std.meta.eql(installation.authorization, digest))
            return error.InvalidTableTransitionFence;
        return .{ .group = group, .position = position, .digest = digest, .bytes = bytes };
    }

    pub fn require(self: *const PreparedInstall, group: u64, position: Position, digest: [32]u8) ![]const u8 {
        if (self.group != group or !std.meta.eql(self.position, position) or !std.meta.eql(self.digest, digest))
            return error.InvalidTableTransitionFence;
        return self.bytes;
    }

    pub fn deinit(self: *const PreparedInstall, a: std.mem.Allocator) void {
        a.free(self.bytes);
    }
};

pub fn encodeInstall(a: std.mem.Allocator, intent: Intent, accepted: [32]u8, target: Target, predecessor: u64) ![]u8 {
    try target.validate();
    _ = try Record.preparationBounds(a, intent, accepted, target);
    const bytes = try std.json.Stringify.valueAlloc(a, Install{
        .statement_v1 = "install",
        .table = target.table,
        .batch = null,
        .decoder = install_format,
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

const Activation = @import("../metadata/storage/statement_activation.zig");
const Split = Activation.Split;
const SuccessorWire = struct {
    // The Raft classifier dispatches on this leading discriminator.
    statement_v1: []const u8,
    copy_predecessor: u64 = 0,
    decoder: u16,
    table: []const u8,
    fence: Fence,
    descriptor: Descriptor,
    decision: []const u8,
    parent_key: Activation.StatementPin,
    other_parent_key: ?Activation.StatementPin = null,
};

pub const Replacement = struct {
    plan: Split.Prepared,
    parents: Split.Parents,
};

/// Only the data leader may propose these bytes after matching SSD2 and
/// the enrolled parent key under a linearizable metadata read. Replicas
/// use the committed copy, including arbitrary binary partition keys.
pub fn encodeSuccessor(a: std.mem.Allocator, committed: []const u8, parent_key: Activation.StatementPin, other_parent_key: ?Activation.StatementPin, target: Target, copy_predecessor: u64) ![]u8 {
    try target.validate();
    if (committed.len > 4 * 1024 * 1024) return error.InvalidTimelineRecord;
    const encoder = std.base64.standard.Encoder;
    const encoded = try a.alloc(u8, encoder.calcSize(committed.len));
    defer a.free(encoded);
    const bytes = try std.json.Stringify.valueAlloc(a, SuccessorWire{ .copy_predecessor = copy_predecessor, .statement_v1 = "successor", .decoder = successor_format, .table = target.table, .fence = target.fence.*, .descriptor = target.descriptor, .decision = encoder.encode(encoded, committed), .parent_key = parent_key, .other_parent_key = other_parent_key }, .{});
    errdefer a.free(bytes);
    if (bytes.len > max_body or !changesRoute(bytes)) return error.InvalidTimelineRecord;
    return bytes;
}

pub fn changesRoute(bytes: []const u8) bool {
    return @import("../common/data_raft_protocol.zig").changesStatementRoute(bytes);
}

fn decodeSuccessor(a: std.mem.Allocator, group: u64, position: Position, bytes: []const u8) !Installation {
    var parsed = try record_reader.parseFromSlice(SuccessorWire, a, bytes, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
    errdefer parsed.deinit();
    const raw = parsed.value;
    if (raw.decoder != successor_format or raw.fence.route.group_id != group or !std.mem.eql(u8, raw.statement_v1, "successor")) return error.InvalidTimelineRecord;
    const arena = parsed.arena.allocator();
    const decoder = std.base64.standard.Decoder;
    const size = decoder.calcSizeForSlice(raw.decision) catch return error.InvalidTimelineRecord;
    if (size > 4 * 1024 * 1024) return error.InvalidTimelineRecord;
    const body = try a.alloc(u8, size);
    defer a.free(body);
    decoder.decode(body, raw.decision) catch return error.InvalidTimelineRecord;
    const opened = try Split.Decision.readPrepared(arena, body);
    const cut = opened.decision;
    const plan = opened.plan;
    const parents = try Split.Parents.select(&plan, group, &cut, raw.parent_key, raw.other_parent_key);
    const mounted = for (plan.next.ranges) |r| {
        if (r.group == group) break r;
    } else return error.InvalidTimelineOwner;
    const successor = try parents.derive(&plan, mounted, raw.copy_predecessor, position);
    const target = Target{ .table = raw.table, .fence = &raw.fence, .descriptor = raw.descriptor };
    var record = try Record.fromPreparation(a, plan.next, plan.next_preparation, target, position);
    record.copy_predecessor = raw.copy_predecessor;
    if (raw.fence.topology_epoch != plan.next_epoch) return error.InvalidTableTransitionFence;
    return .{ .backing = .{ .successor = parsed }, .intent = plan.next, .record = record, .predecessor = successor.entry.predecessor, .authorization = Split.Publication.identity(body), .replacement = .{ .plan = plan, .parents = parents } };
}

pub const Installation = struct {
    backing: union(enum) { initial: std.json.Parsed(Install), successor: std.json.Parsed(SuccessorWire) },
    intent: Intent,
    predecessor: u64,
    authorization: [32]u8,
    replacement: ?Replacement = null,
    // Set only for a replaying successor whose slot changed owners.
    // Never populated by decoding the wire installation.
    inherited_slot: ?Activation.InheritedSlot = null,
    record: Record,

    /// The member comes from the local applied replica descriptor. Do
    /// not copy the selected leader's physical identity into a follower.
    /// The owner checks the supplied bounds against the mounted range.
    /// Called only after the committed bytes match the applied route.
    /// A crash can leave the native head ahead of the host Ready cursor.
    /// A replay skip never issues an installation acknowledgment.
    pub fn replayReplica(self: *const Installation, a: std.mem.Allocator, member: local.storage_read_consistency.ReadSafetyBarrier.Placement, lease: anytype) !void {
        return self.replayOrderedReplica(a, member, lease, null);
    }

    pub fn replayOrderedReplica(self: *const Installation, a: std.mem.Allocator, member: local.storage_read_consistency.ReadSafetyBarrier.Placement, lease: anytype, config: ?Activation.QuePaxaConfig) !void {
        const intent = self.intent;
        const selected = for (intent.ranges) |r| {
            if (r.group == lease.group) break r;
        } else return error.InvalidTimelineOwner;
        // Derive protocol identity from the actual mounted replay owner.
        // The position stores the configuration epoch for QuePaxa, never
        // a leadership claim. Reject mismatches even on duplicate replay.
        if (!std.meta.eql(selected.quepaxa, config)) return error.InvalidTimelineOwner;
        if (config) |active| {
            if (active.epoch != self.record.installed.term) return error.InvalidTimelinePosition;
        }
        const ns = lease.binding.namespace;
        if (lease.group != self.record.fence.route.group_id or ns.table_id != intent.table or
            ns.range_id != selected.range or ns.shard_id != selected.shard or !std.mem.eql(u8, lease.table, self.record.table) or
            member.node == 0 or member.store == 0 or member.replica == 0 or member.version == 0 or member.root == 0)
            return error.InvalidTimelineOwner;
        var historical = member;
        if (self.inherited_slot == null and selected.bindsPlacement(member)) {
            if (member.version < selected.placement.version) return error.InvalidTimelineOwner;
            historical.version = selected.placement.version;
        }
        var mounted = selected;
        mounted.placement = historical;
        mounted.primary_root = lease.binding.root;
        _ = try intent.validateOrderedMount(mounted, self.record.installed, self.inherited_slot);
        const lineage = (try intent.timeline()).lineage;
        const observed = lease.replayHead(lineage, self.record.bounds) catch |err| blk: {
            // Before first apply the source still owns the entire parent.
            // Only the exact frozen head may enter the rebase path.
            const cut = self.replacement orelse return err;
            if (err != error.InvalidTimelineOwner or lease.group != (if (cut.plan.kind == .merge) cut.plan.destination else cut.plan.source)) return err;
            const change = try cut.parents.deriveOrdered(&cut.plan, mounted, self.record.copy_predecessor, self.record.installed, self.inherited_slot);
            const old = try lease.replayHead(lineage, change.parent.seal.?.bounds) orelse return err;
            if (!std.meta.eql(old, change.parent)) return error.InvalidTimelineBaseline;
            break :blk null;
        };
        if (observed) |head| {
            if (head.position.index > self.record.installed.index) {
                const floor = if (self.replacement) |cut| blk: {
                    const change = try cut.parents.derive(&cut.plan, selected, self.record.copy_predecessor, self.record.installed);
                    break :blk try local.storage_db_apply_receipts.visibility.successorFloor(change.entry.owner, change.parents());
                } else @FieldType(@TypeOf(head), "closed").tick(intent.baseline);
                if (head.position.term < self.record.installed.term or @backingInt(head.closed) < @backingInt(floor)) return error.InvalidTimelinePosition;
                return;
            }
        }
        _ = try self.applyOrderedReplica(a, historical, lease, config);
    }

    pub fn applyReplica(
        self: *const Installation,
        a: std.mem.Allocator,
        member: local.storage_read_consistency.ReadSafetyBarrier.Placement,
        lease: anytype,
    ) !local.storage_db_apply_receipts.visibility.InstalledBaseline {
        return self.applyOrderedReplica(a, member, lease, null);
    }

    fn applyOrderedReplica(
        self: *const Installation,
        a: std.mem.Allocator,
        member: local.storage_read_consistency.ReadSafetyBarrier.Placement,
        lease: anytype,
        config: ?Activation.QuePaxaConfig,
    ) !local.storage_db_apply_receipts.visibility.InstalledBaseline {
        const ns = lease.binding.namespace;
        if (lease.group != self.record.fence.route.group_id or ns.table_id != self.record.fence.table_id or
            !std.mem.eql(u8, lease.table, self.record.table)) return error.InvalidTimelineOwner;
        const mounted = Activation.Range{
            .group = lease.group,
            .shard = ns.shard_id,
            .range = ns.range_id,
            .primary_root = lease.binding.root,
            .bounds = self.record.bounds,
            .placement = member,
            .quepaxa = config,
        };
        if (self.replacement) |cut| {
            const change = try cut.parents.deriveOrdered(&cut.plan, mounted, self.record.copy_predecessor, self.record.installed, self.inherited_slot);
            return change.apply(lease);
        }
        return self.intent.installOrderedReplica(a, mounted, lease, self.record.installed, self.predecessor, self.inherited_slot);
    }

    pub fn deinit(self: *const Installation) void {
        switch (self.backing) {
            inline else => |parsed| parsed.deinit(),
        }
    }
};

pub fn decodeInstall(a: std.mem.Allocator, group: u64, position: Position, bytes: []const u8) !Installation {
    if (bytes.len > max_body or !changesRoute(bytes)) return error.InvalidTimelineRecord;
    if (!isInstall(bytes)) return decodeSuccessor(a, group, position, bytes);
    var wire = try record_reader.parseFromSlice(Install, a, bytes, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
    errdefer wire.deinit();
    const value = &wire.value;
    if (value.predecessor >= position.index or value.batch != null or value.decoder != install_format or value.fence.route.group_id != group)
        return error.InvalidTimelineRecord;
    const record = try Record.fromPreparation(a, value.preparation, value.digest, .{
        .table = value.table,
        .descriptor = value.descriptor,
        .fence = &value.fence,
    }, position);
    return .{ .backing = .{ .initial = wire }, .intent = value.preparation, .predecessor = value.predecessor, .authorization = value.digest, .record = record };
}

/// Own all slices after the borrowed control page is released.
pub fn decode(a: std.mem.Allocator, group: u64, bytes: []const u8) !std.json.Parsed(Record) {
    if (bytes.len <= 32 or bytes.len > 32 + max_body) return error.InvalidTimelineRecord;
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(bytes[32..], &digest, .{});
    if (!std.mem.eql(u8, bytes[0..32], &digest)) return error.InvalidTimelineRecord;
    var parsed = try record_reader.parseFromSlice(Record, a, bytes[32..], .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
    errdefer parsed.deinit();
    try parsed.value.validate(group);
    return parsed;
}
