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

//! Shared leader admission for foreground mutations and background closes. Never called by query execution.
const std = @import("std");
const local = @import("antfly_local_sources");
const Fence = local.metadata_catalog_route_contract.CatalogRouteFence;
const Timeline = local.common_topology_records.TableRecord.StatementTimeline;
const Receipt = local.storage_db_apply_receipts.OrderedApplyReceipt;
const visibility = local.storage_db_apply_receipts.visibility;
const Proof = local.storage_read_consistency.ReadSafetyBarrier.FrozenProof;
const Time = @FieldType(visibility.Progress, "closed");

/// Sample under proposal serialization after the storage probe. Use the
/// shared installation/apply cursor, not the raw Raft applied cursor.
pub const Admission = struct {
    group_id: u64,
    local_leader: bool,
    incarnation: u128,
    mount: ?u64,
    term: u64,
    committed: u64,
    completed: u64,
    current_term_barrier: ?Receipt,
    /// From replicated owner activation. Catalog presence alone cannot opt in.
    activation: ?Timeline,
    /// Require stable ownership, no topology/restore fence, compatible
    /// membership and active format. The normal write gate still applies.
    maintenance_allowed: bool,
    /// Accepted close for this group and term, even on a lost reply.
    outstanding_index: ?u64,
    // Captured under the mounted peer snapshot. submitAtPrefix checks
    // this exact predecessor again under the peer's mutation lock.
    mounted: ?Proof.QuePaxaCut = null,

    pub fn atPrefix(group: u64, active: Timeline, current: Proof) !Admission {
        const cut = current.quepaxa orelse return error.InvalidTimelinePosition;
        if (current.native != null or current.local_mount != null or current.local_catalog != null or
            current.term != 0 or current.incarnation != 0 or current.applied_index == 0 or
            cut.configuration == 0 or cut.mount_generation == 0 or std.mem.allEqual(u8, &cut.prefix, 0))
            return error.InvalidTimelinePosition;
        return .{
            .group_id = group,
            .local_leader = false,
            .incarnation = 0,
            .mount = null,
            .term = 0,
            .committed = current.applied_index,
            .completed = current.applied_index,
            .current_term_barrier = null,
            .activation = active,
            .maintenance_allowed = true,
            .outstanding_index = null,
            .mounted = cut,
        };
    }
};

/// Caller validates the authoritative route and takes a local leader proof
/// with mount before probing Progress.load on the bound DB. Revalidate the
/// route at acceptance. Only the resulting logical time enters the command.
pub fn admitsProposal(
    fence: *const Fence,
    before: Proof,
    binding: visibility.Binding,
    progress: visibility.Progress,
    now: Admission,
) !bool {
    if (progress.seal != null) return false;
    const timeline = fence.statement_timeline orelse return false;
    try fence.validate();
    if (comptime @hasField(@TypeOf(fence.route), "execution")) {
        if (fence.route.execution != .replicated) return false;
    }
    if (!now.maintenance_allowed or now.group_id != fence.route.group_id or
        !std.meta.eql(timeline, now.activation orelse return false)) return false;
    if (before.native != null or before.applied_index == 0 or now.completed != now.committed) return false;
    if (now.mounted) |cut| {
        if (now.local_leader or now.term != 0 or now.incarnation != 0 or now.mount != null or now.current_term_barrier != null or
            before.local_mount != null or before.local_catalog != null or before.term != 0 or before.incarnation != 0 or
            before.applied_index != now.completed or cut.mount_generation == 0 or cut.configuration == 0 or
            !std.meta.eql(cut, before.quepaxa orelse return false) or
            !std.meta.eql(cut.incarnation, fence.metadata_incarnation orelse return false)) return false;
        if (progress.position.index != now.completed or progress.position.term != cut.configuration) return error.InvalidTimelinePosition;
    } else {
        if (before.quepaxa != null or before.incarnation == 0 or before.term == 0 or before.local_mount == null) return false;
        try before.requireMount(now.mount);
        try before.validate(now.incarnation, now.term, now.local_leader, now.committed);
        const barrier = now.current_term_barrier orelse return false;
        if (barrier.term != now.term or barrier.index == 0 or barrier.index > now.completed) return false;
        // A no-op barrier may advance Raft without writing a primary receipt.
        if (progress.position.index == 0 or progress.position.term == 0 or
            progress.position.index > now.completed or progress.position.term > now.term) return error.InvalidTimelinePosition;
    }
    if (now.outstanding_index) |index| if (index > now.completed) return false;

    const ns = fence.route.identity_namespace;
    if (!binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }) or
        !std.meta.eql(progress.owner.lineage, timeline.lineage) or
        !std.meta.eql(progress.owner.incarnation, binding.domain() orelse return error.InvalidTimelineOwner))
        return error.InvalidTimelineOwner;
    return true;
}

pub fn eligibleThrough(
    fence: *const Fence,
    before: Proof,
    binding: visibility.Binding,
    progress: visibility.Progress,
    now: Admission,
    physical: u64,
) !?Time {
    if (!try admitsProposal(fence, before, binding, progress, now)) return null;
    return progress.idleClose(physical);
}

/// The ordered entry carries the logical range identity. Physical root
/// incarnations are replica-local, so the follower obtains its own binding
/// under apply admission. No proposal may name a local root on its behalf.
pub const Stamp = struct {
    pub const Payload = union(enum) { rows: visibility.RowClock, close: Time, participant: [32]u8, seal: [32]u8, backup: [32]u8 };
    pub const Bytes = [128]u8;
    const magic = "ATS1";

    fn requireRange(fence: *const Fence) !Timeline {
        try fence.validate();
        if (comptime @hasField(@TypeOf(fence.route), "execution")) {
            if (fence.route.execution != .replicated) return error.InvalidTimelineOwner;
        }
        const ns = fence.route.identity_namespace;
        if (fence.route.range_id == 0 or ns.shard_id == 0 or ns.range_id == 0)
            return error.InvalidTimelineOwner;
        return fence.statement_timeline orelse error.MissingTimelineBaseline;
    }

    /// Fixed-width fields preserve all logical bits through replay. This
    /// header is internal to a capability-gated Raft entry. It is never an
    /// optional extension of an ordinary public batch.
    pub fn encode(fence: *const Fence, payload: Payload) !Bytes {
        const timeline = try requireRange(fence);
        var b: Bytes = @splat(0);
        @memcpy(b[0..4], magic);
        const ns = fence.route.identity_namespace;
        @memcpy(b[8..24], &timeline.lineage);
        const keys = [_]u64{ timeline.activation_epoch, fence.metadata_group_id, fence.table_id, fence.topology_epoch, fence.route.group_id, fence.route.range_id, ns.shard_id, ns.range_id };
        for (keys, 0..) |key, n| std.mem.writeInt(u64, b[24 + n * 8 ..][0..8], key, .big);
        switch (payload) {
            .rows => |clock| {
                if (!std.meta.eql(clock.lineage, timeline.lineage)) return error.IncompatibleTimeline;
                if (clock.physical == 0 or @backingInt(clock.dependency) >= std.math.maxInt(u128) - 1) return error.InvalidInstant;
                b[4] = 1;
                std.mem.writeInt(u64, b[88..96], clock.physical, .big);
                std.mem.writeInt(u128, b[96..112], @backingInt(clock.dependency), .big);
                if (clock.history_commit_ns) |stamp| {
                    if (stamp <= 0 or !@hasField(local.storage_db_selected_root.db.types.BatchRequest, "source_producer"))
                        return error.UnsupportedTimelineEffect;
                    std.mem.writeInt(i64, b[112..120], stamp, .big);
                }
            },
            .backup => |hash| {
                b[4] = 5;
                @memcpy(b[88..120], &hash);
            },
            .seal => |hash| {
                b[4] = 4;
                @memcpy(b[88..120], &hash);
            },
            .participant => |hash| {
                b[4] = 3;
                @memcpy(b[88..120], &hash);
            },
            .close => |through| {
                if (@backingInt(through) == 0 or @backingInt(through) == std.math.maxInt(u128)) return error.InvalidInstant;
                b[4] = 2;
                std.mem.writeInt(u128, b[96..112], @backingInt(through), .big);
            },
        }
        std.mem.writeInt(u64, b[120..128], std.hash.XxHash64.hash(0, b[0..120]), .big);
        return b;
    }

    /// Resolve only under the caller's descriptor lease. The owner rechecks
    /// its physical incarnation and receipt during the primary commit.
    pub fn apply(db: anytype, expected: *const Fence, receipt: Receipt, bytes: []const u8, rows: ?local.storage_db_selected_root.db.types.BatchRequest, bypass: bool) !void {
        return applyWithAdmission(db, expected, receipt, bytes, rows, bypass, false);
    }

    pub fn applyWithAdmission(db: anytype, expected: *const Fence, receipt: Receipt, bytes: []const u8, rows: ?local.storage_db_selected_root.db.types.BatchRequest, bypass: bool, worker: bool) !void {
        const payload = try decode(bytes, expected);
        // The descriptor lease pins the mount. MetadataReceipt.prepareAt
        // validates the durable lineage, physical domain and ordered position
        // under apply admission, including on duplicate entries. A speculative
        // progress probe here can race maintenance on a freshly opened owner.
        const binding = db.statementBinding();
        const ns = expected.route.identity_namespace;
        if (!binding.namespace.eql(.{ .table_id = ns.table_id, .shard_id = ns.shard_id, .range_id = ns.range_id }))
            return error.InvalidTimelineOwner;
        switch (payload) {
            .participant, .seal, .backup => return error.UnsupportedTimelineEffect,
            .rows => |clock| try db.applyOrderedTimelineMutationWithAdmission(rows orelse return error.MissingTimelineRows, receipt, clock, bypass, worker),
            .close => |through| {
                if (rows != null) return error.UnsupportedTimelineEffect;
                try db.applyOrderedTimelineCloseWithAdmission(receipt, .{
                    .lineage = expected.statement_timeline.?.lineage,
                    .incarnation = binding.domain() orelse return error.InvalidTimelineOwner,
                }, through, worker);
            },
        }
    }

    /// Use the replicated route for this position, never an HTTP header
    /// or the most recent routing cache after a split.
    pub fn decode(bytes: []const u8, expected: *const Fence) !Payload {
        if (bytes.len != @sizeOf(Bytes) or !std.mem.eql(u8, bytes[0..4], magic) or
            std.mem.readInt(u64, bytes[120..128], .big) != std.hash.XxHash64.hash(0, bytes[0..120]))
            return error.InvalidTimelineRecord;
        const logical: Time = @fromBackingInt(std.mem.readInt(u128, bytes[96..112], .big));
        const history = std.mem.readInt(i64, bytes[112..120], .big);
        const payload: Payload = switch (bytes[4]) {
            1 => .{ .rows = .{ .lineage = bytes[8..24].*, .physical = std.mem.readInt(u64, bytes[88..96], .big), .dependency = logical, .history_commit_ns = if (history == 0) null else history } },
            2 => .{ .close = logical },
            5 => .{ .backup = bytes[88..120].* },
            4 => .{ .seal = bytes[88..120].* },
            3 => .{ .participant = bytes[88..120].* },
            else => return error.InvalidTimelineRecord,
        };
        // Re-encoding checks all reserved fields, the complete route and
        // the logical epoch even when the table name has been reused.
        if (!std.mem.eql(u8, bytes, &try encode(expected, payload))) return error.IncompatibleTimeline;
        return payload;
    }
};

pub fn planClose(fence: *const Fence, before: Proof, binding: visibility.Binding, progress: visibility.Progress, now: Admission, physical: u64) !?Stamp.Bytes {
    const through = try eligibleThrough(fence, before, binding, progress, now, physical) orelse return null;
    return try Stamp.encode(fence, .{ .close = through });
}

/// Only a scheduling hint. A bit never certifies a timestamp or authorizes
/// a close. Collisions can cause extra probes, never a skipped dirty table.
/// The sole sweep worker owns active and periodic_ns across dispatches.
/// Apply threads only set bits, including during the last visit of a sweep.
pub const CloseSchedule = struct {
    pub const quantum = 100 * std.time.ns_per_ms;
    // A routing lookup is abort-only. Unlike an uncertain transaction
    // decision it can be retried on the next tick without losing progress.
    pub const operation_ns = 250 * std.time.ns_per_ms;
    pub fn lookupDeadline(now: u64) u64 {
        return now +| operation_ns;
    }
    pub const Cadence = enum {
        immediate, // resume slices immediately, pace sweeps from their start
        paced, // previous policy, one quantum per dispatch
        spaced, // resume immediately, pace fresh work from the last dispatch

        pub fn configured() Cadence {
            const root = @import("root");
            if (comptime @hasDecl(root, "statement_close_experiment") and root.statement_close_experiment and @import("builtin").link_libc) {
                if (std.c.getenv("ANTFLY_TEST_CLOSE_CADENCE")) |raw| return std.meta.stringToEnum(Cadence, std.mem.span(raw)) orelse .immediate;
            }
            return .immediate;
        }
    };

    const all = std.math.maxInt(u64);
    cadence: Cadence = .immediate,
    pending: std.atomic.Value(u64) = .init(0),
    earliest: std.atomic.Value(u64) = .init(0),
    wake: std.atomic.Value(u64) = .init(0),
    active: u64 = 0,
    periodic_ns: u64 = 0,
    next_sweep_ns: u64 = 0,
    sweep_physical_ns: ?u64 = null,
    pub const slice_attempts = 8;

    fn bit(table: []const u8) u64 {
        return @as(u64, 1) << @as(u6, @truncate(std.hash.Wyhash.hash(0, table)));
    }

    pub fn changed(self: *CloseSchedule, table: []const u8) void {
        _ = self.pending.fetchOr(bit(table), .release);
    }

    pub fn due(self: *const CloseSchedule, now: u64) bool {
        return now >= self.earliest.load(.acquire) and
            (now >= self.wake.load(.acquire) or self.pending.load(.acquire) != 0);
    }

    pub fn dispatch(self: *CloseSchedule, now: u64) void {
        self.earliest.store(now +| quantum, .release);
        self.wake.store(now +| quantum, .release);
        if (self.active != 0) {
            if (self.cadence != .immediate) self.next_sweep_ns = now +| quantum;
            return;
        }
        self.next_sweep_ns = now +| quantum;
        const dirty = self.pending.swap(0, .acq_rel);
        self.active = if (now >= self.periodic_ns) all else dirty;
    }

    // Yield to other maintenance after a full slice. The next control
    // tick can resume the same cursor without starting a second sweep
    // or clearing dirty notifications. Failed lookups retain dispatch's
    // normal cooldown. Only the sole sweep worker can request continuation.
    pub fn yieldSlice(self: *CloseSchedule, now: u64) void {
        if (self.cadence == .paced) return;
        if (self.active == 0) return;
        self.wake.store(now, .release);
        self.earliest.store(now, .release);
    }

    pub fn includes(self: *const CloseSchedule, table: []const u8) bool {
        return self.active == all or self.active & bit(table) != 0;
    }

    // Sample after detaching dirty notifications. A resumed slice and
    // every retry ask for the same floor, even across clock adjustments.
    // A concurrent commit can already cover it. Later notifications stay
    // pending for the next sweep. Never use the scheduling clock as a vote.
    pub fn sweepTime(self: *CloseSchedule, physical_ns: u64) u64 {
        if (self.sweep_physical_ns == null) self.sweep_physical_ns = physical_ns;
        return self.sweep_physical_ns.?;
    }

    pub fn finish(self: *CloseSchedule, now: u64) void {
        self.sweep_physical_ns = null;
        if (self.active == all) self.periodic_ns = now +| std.time.ns_per_s;
        self.active = 0;
        self.wake.store(self.periodic_ns, .release);
        self.earliest.store(self.next_sweep_ns, .release);
    }
};

fn checkCloseSchedule() !void {
    const tick = CloseSchedule.quantum;
    for ([_]CloseSchedule.Cadence{ .immediate, .paced, .spaced }) |cadence| {
        var control: CloseSchedule = .{ .cadence = cadence };
        control.dispatch(0);
        control.changed("pending");
        control.yieldSlice(tick / 4);
        try std.testing.expectEqual(cadence != .paced, control.due(tick / 4));
        const second: u64 = if (cadence == .paced) tick else tick / 4;
        control.dispatch(second);
        control.finish(second);
        try std.testing.expectEqual(cadence == .immediate, control.due(tick));
        try std.testing.expect(control.due(second + tick));
    }
    // Two slices cover sixteen ranges without paying two full quanta.
    // A notification arriving mid-sweep is reserved for the next pass.
    var sliced: CloseSchedule = .{};
    sliced.dispatch(0);
    sliced.finish(0);
    sliced.changed("docs");
    sliced.dispatch(tick);
    try std.testing.expectEqual(700, sliced.sweepTime(700));
    sliced.changed("idle");
    try std.testing.expect(!sliced.due(tick + 1));
    sliced.yieldSlice(tick + 1);
    try std.testing.expect(sliced.due(tick + 2));
    sliced.dispatch(tick + 2);
    try std.testing.expectEqual(700, sliced.sweepTime(900));
    try std.testing.expectEqual(700, sliced.sweepTime(300));
    try std.testing.expect(sliced.includes("docs") and !sliced.includes("idle"));
    // A timeout before consuming the next slice must not spin.
    try std.testing.expect(!sliced.due(tick + 3));
    sliced.finish(tick + 4);
    try std.testing.expect(!sliced.due(2 * tick - 1));
    try std.testing.expect(sliced.due(2 * tick));
    sliced.dispatch(2 * tick);
    try std.testing.expectEqual(1000, sliced.sweepTime(1000));
    try std.testing.expect(sliced.includes("idle") and !sliced.includes("docs"));

    var schedule: CloseSchedule = .{};
    schedule.dispatch(0);
    try std.testing.expect(schedule.includes("idle"));
    schedule.finish(0);
    try std.testing.expect(!schedule.due(tick));
    for (0..100) |_| schedule.changed("docs");
    try std.testing.expect(!schedule.due(tick - 1));
    try std.testing.expect(schedule.due(tick));
    schedule.dispatch(tick);
    try std.testing.expect(schedule.includes("docs"));
    try std.testing.expect(!schedule.includes("idle"));
    // Time out the initial catalog lookup. No visit was consumed and a
    // write arriving while blocked belongs to the next complete sweep.
    const timeout = CloseSchedule.lookupDeadline(tick);
    try std.testing.expectEqual(tick + 250 * std.time.ns_per_ms, timeout);
    schedule.changed("idle");
    try std.testing.expect(schedule.due(timeout));
    schedule.dispatch(timeout);
    try std.testing.expect(schedule.includes("docs"));
    try std.testing.expect(!schedule.includes("idle"));
    schedule.finish(timeout);
    try std.testing.expect(schedule.due(timeout + tick));
    schedule.dispatch(timeout + tick);
    try std.testing.expect(schedule.includes("idle"));
    schedule.finish(timeout + tick);
    try std.testing.expect(!schedule.due(timeout + 2 * tick));
    // Hot traffic never postpones recovery for a cold table.
    schedule.changed("docs");
    schedule.dispatch(std.time.ns_per_s);
    try std.testing.expect(schedule.includes("idle"));
}

pub fn checkAdmission() !void { // idle close requires a stable activated leader and suppresses outstanding proposals
    try checkCloseSchedule();
    const realm: [32]u8 = @splat('a');
    const timeline = try Timeline.derive(realm, 1, 3);
    var fence: Fence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = realm,
        .catalog_revision = 10,
        .table_id = 1,
        .topology_epoch = 7,
        .statement_timeline = timeline,
        .route = .{ .group_id = 2, .range_id = 3, .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } },
    };
    const binding: visibility.Binding = .{ .root = 4, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 } };
    const proof: Proof = .{ .incarnation = 5, .term = 6, .applied_index = 12, .local_mount = 7 };
    var progress: visibility.Progress = .{
        .owner = .{ .incarnation = binding.domain().?, .lineage = timeline.lineage },
        .position = .{ .term = 5, .index = 11 },
        .last = Time.tick(8),
        .closed = Time.tick(8),
    };
    var now: Admission = .{
        .group_id = 2,
        .local_leader = true,
        .incarnation = 5,
        .mount = 7,
        .term = 6,
        .committed = 12,
        .completed = 12,
        .current_term_barrier = .{ .term = 6, .index = 12 },
        .activation = timeline,
        .maintenance_allowed = true,
        .outstanding_index = 13,
    };
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, 9) == null);
    now.outstanding_index = 12;
    try std.testing.expectEqual(Time.tick(9), (try eligibleThrough(&fence, proof, binding, progress, now, 9)).?);
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, 7) == null);
    const voter: Proof = .{ .applied_index = 11, .quepaxa = .{
        .incarnation = realm,
        .configuration = 5,
        .mount_generation = 4,
        .prefix = @splat(9),
    } };
    const mounted = try Admission.atPrefix(2, timeline, voter);
    try std.testing.expect(try admitsProposal(&fence, voter, binding, progress, mounted));
    try std.testing.expect(!try admitsProposal(&fence, proof, binding, progress, mounted));
    try std.testing.expect(!try admitsProposal(&fence, voter, binding, progress, now));
    for (0..5) |i| {
        var stale = voter;
        switch (i) {
            0 => stale.quepaxa.?.incarnation[0] ^= 1,
            1 => stale.quepaxa.?.configuration += 1,
            2 => stale.quepaxa.?.prefix[0] ^= 1,
            3 => stale.quepaxa.?.mount_generation += 1,
            else => stale.applied_index += 1,
        }
        try std.testing.expect(!try admitsProposal(&fence, stale, binding, progress, mounted));
    }
    var lagging = progress;
    lagging.position.index -= 1;
    try std.testing.expectError(error.InvalidTimelinePosition, admitsProposal(&fence, voter, binding, lagging, mounted));
    const stamp = (try planClose(&fence, proof, binding, progress, now, 9)).?;
    try std.testing.expectEqual(Time.tick(9), (try Stamp.decode(&stamp, &fence)).close);
    var successor = fence;
    successor.topology_epoch += 1;
    try std.testing.expectError(error.IncompatibleTimeline, Stamp.decode(&stamp, &successor));
    successor = fence;
    successor.route.identity_namespace.shard_id += 1;
    try std.testing.expectError(error.IncompatibleTimeline, Stamp.decode(&stamp, &successor));
    const clock: visibility.RowClock = .{ .lineage = timeline.lineage, .physical = (1 << 54) + 1, .dependency = try Time.tick(1 << 60).next() };
    const rows = try Stamp.encode(&fence, .{ .rows = clock });
    try std.testing.expectEqualDeep(clock, (try Stamp.decode(&rows, &fence)).rows);
    try std.testing.expectError(error.InvalidTimelineRecord, Stamp.decode(rows[0..127], &fence));
    for (0..rows.len) |i| {
        var broken = rows;
        broken[i] ^= 1;
        try std.testing.expectError(error.InvalidTimelineRecord, Stamp.decode(&broken, &fence));
    }
    now.mount = 8;
    try std.testing.expectError(error.NotLeader, eligibleThrough(&fence, proof, binding, progress, now, 9));
    now.mount = 7;
    now.activation = try Timeline.derive(realm, 1, 4);
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, 9) == null);
    now.activation = timeline;
    progress.owner.incarnation[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelineOwner, eligibleThrough(&fence, proof, binding, progress, now, 9));
    fence.statement_timeline = null;
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, 9) == null);
}
