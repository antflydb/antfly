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
    // Captured under the mounted peer snapshot. submitAtPrefix checks
    // this exact predecessor again under the peer's mutation lock.
    mounted: ?Proof.QuePaxaCut = null,
    local_statement: ?Proof.LocalStatement = null,

    /// Called with the current-term proof from statementBarrierLocked.
    /// The committed prefix may be ahead of application. The log tail is
    /// checked separately by proposals that need an empty suffix.
    pub fn atRaftBarrier(group: u64, active: ?Timeline, current: Proof, committed: u64, maintenance_allowed: bool) Admission {
        return .{
            .group_id = group,
            .local_leader = true,
            .incarnation = current.incarnation,
            .mount = current.local_mount,
            .term = current.term,
            .committed = committed,
            .completed = current.applied_index,
            .current_term_barrier = .{ .term = current.term, .index = current.applied_index },
            .activation = active,
            .maintenance_allowed = maintenance_allowed,
        };
    }

    pub fn atPrefix(group: u64, active: Timeline, current: Proof) !Admission {
        const cut = current.quepaxa orelse return error.InvalidTimelinePosition;
        if (current.native != null or current.local_mount != null or current.local_catalog != null or
            current.term != 0 or current.incarnation != 0 or current.applied_index == 0 or
            cut.positionEpoch(current.applied_index) == null or cut.mount_generation == 0 or std.mem.allEqual(u8, &cut.prefix, 0))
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
            .mounted = cut,
            .local_statement = current.local_statement,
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
    return admitsAtCut(fence, before, binding, progress, now, false);
}

pub fn admitsOwnerControl(
    fence: *const Fence,
    before: Proof,
    binding: visibility.Binding,
    progress: visibility.Progress,
    now: Admission,
    command: @import("ordered_control.zig").Command,
) !bool {
    return admitsAtCut(fence, before, binding, progress, now, command == .history and command.history.permitsMergeDrain());
}

fn admitsAtCut(
    fence: *const Fence,
    before: Proof,
    binding: visibility.Binding,
    progress: visibility.Progress,
    now: Admission,
    history_drain: bool,
) !bool {
    if (progress.seal) |seal| {
        if (!history_drain or seal.drain == null) return false;
    }
    const timeline = fence.statement_timeline orelse return false;
    try fence.validate();
    if (fence.route.execution != .replicated) return false;
    if (!now.maintenance_allowed or now.group_id != fence.route.group_id or
        !std.meta.eql(timeline, now.activation orelse return false)) return false;
    if (before.native != null or before.applied_index == 0 or now.completed != now.committed) return false;
    if (now.mounted) |cut| {
        if (now.local_leader or now.term != 0 or now.incarnation != 0 or now.mount != null or now.current_term_barrier != null or
            before.local_mount != null or before.local_catalog != null or before.term != 0 or before.incarnation != 0 or
            before.applied_index != now.completed or cut.mount_generation == 0 or cut.configuration == 0 or
            !std.meta.eql(cut, before.quepaxa orelse return false) or
            !std.meta.eql(cut.incarnation, fence.metadata_incarnation orelse return false)) return false;
        if (!std.meta.eql(before.local_statement, now.local_statement)) return false;
        if (!before.matchesStatement(progress.position)) return error.InvalidTimelinePosition;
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
    goal: CloseSchedule.Target,
) !?Time {
    if (!try admitsProposal(fence, before, binding, progress, now)) return null;
    return goal.through(progress);
}

/// The ordered entry carries the logical range identity. Physical root
/// incarnations are replica-local, so the follower obtains its own binding
/// under apply admission. No proposal may name a local root on its behalf.
pub const Stamp = struct {
    pub const Payload = union(enum) { rows: visibility.RowClock, close: Time, participant: [32]u8, seal: [32]u8, topology: [32]u8, owner_control: [32]u8, merge_copy: [32]u8, registry: [32]u8 };
    pub const Bytes = [128]u8;
    const magic = "ATS1";

    fn requireRange(fence: *const Fence) !Timeline {
        try fence.validate();
        if (fence.route.execution != .replicated) return error.InvalidTimelineOwner;
        const ns = fence.route.identity_namespace;
        if (fence.route.range_id == 0 or ns.shard_id == 0 or ns.range_id == 0)
            return error.InvalidTimelineOwner;
        return fence.statement_timeline orelse error.MissingTimelineBaseline;
    }

    /// Fixed-width fields preserve all logical bits through replay. This
    /// header is internal to a capability-gated Raft entry. It is never an
    /// optional extension of an ordinary public batch.
    pub fn encode(fence: *const Fence, payload: Payload) !Bytes {
        return encodeBound(try Route.capture(fence), payload);
    }

    /// Copy the logical identity once when a mounted route will outlive its
    /// descriptor lease. The ordinary encoder and the replay reader share
    /// the same canonical header. There are no borrowed catalog fields.
    pub const Route = struct {
        header: [88]u8,

        pub fn capture(fence: *const Fence) !Route {
            const timeline = try requireRange(fence);
            var b: [88]u8 = @splat(0);
            @memcpy(b[0..4], magic);
            const ns = fence.route.identity_namespace;
            @memcpy(b[8..24], &timeline.lineage);
            const keys = [_]u64{ timeline.activation_epoch, fence.metadata_group_id, fence.table_id, fence.topology_epoch, fence.route.group_id, fence.route.range_id, ns.shard_id, ns.range_id };
            for (keys, 0..) |key, n| std.mem.writeInt(u64, b[24 + n * 8 ..][0..8], key, .big);
            return .{ .header = b };
        }
    };

    fn encodeBound(route: Route, payload: Payload) !Bytes {
        var b: Bytes = @splat(0);
        @memcpy(b[0..route.header.len], &route.header);
        switch (payload) {
            .rows => |clock| {
                if (!std.meta.eql(clock.lineage, route.header[8..24].*)) return error.IncompatibleTimeline;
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
            .registry => |hash| {
                b[4] = 8;
                @memcpy(b[88..120], &hash);
            },
            .merge_copy => |hash| {
                b[4] = 7;
                @memcpy(b[88..120], &hash);
            },
            .owner_control => |hash| {
                b[4] = 6;
                @memcpy(b[88..120], &hash);
            },
            .topology => |hash| {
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
        _ = try applyWithAdmission(db, expected, receipt, bytes, rows, bypass, .{});
    }

    pub fn applyWithAdmission(db: anytype, expected: *const Fence, receipt: Receipt, bytes: []const u8, rows: ?local.storage_db_selected_root.db.types.BatchRequest, bypass: bool, order: local.storage_db_types.mutation_admission.Ordered) !?[16]u8 {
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
            .participant, .seal, .topology, .owner_control, .merge_copy, .registry => return error.UnsupportedTimelineEffect,
            .rows => |clock| return db.applyOrderedTimelineMutationWithAdmission(rows orelse return error.MissingTimelineRows, receipt, clock, bypass, order),
            .close => |through| {
                if (rows != null) return error.UnsupportedTimelineEffect;
                try db.applyOrderedTimelineCloseWithAdmission(receipt, .{
                    .lineage = expected.statement_timeline.?.lineage,
                    .incarnation = binding.domain() orelse return error.InvalidTimelineOwner,
                }, through, order);
                return null;
            },
        }
    }

    /// Use the replicated route for this position, never an HTTP header
    /// or the most recent routing cache after a split.
    pub fn decode(bytes: []const u8, expected: *const Fence) !Payload {
        return decodeBound(bytes, try Route.capture(expected));
    }

    pub fn decodeBound(bytes: []const u8, expected: Route) !Payload {
        if (bytes.len != @sizeOf(Bytes) or !std.mem.eql(u8, bytes[0..4], magic) or
            std.mem.readInt(u64, bytes[120..128], .big) != std.hash.XxHash64.hash(0, bytes[0..120]))
            return error.InvalidTimelineRecord;
        const logical: Time = @fromBackingInt(std.mem.readInt(u128, bytes[96..112], .big));
        const history = std.mem.readInt(i64, bytes[112..120], .big);
        const payload: Payload = switch (bytes[4]) {
            1 => .{ .rows = .{ .lineage = bytes[8..24].*, .physical = std.mem.readInt(u64, bytes[88..96], .big), .dependency = logical, .history_commit_ns = if (history == 0) null else history } },
            2 => .{ .close = logical },
            8 => .{ .registry = bytes[88..120].* },
            7 => .{ .merge_copy = bytes[88..120].* },
            6 => .{ .owner_control = bytes[88..120].* },
            5 => .{ .topology = bytes[88..120].* },
            4 => .{ .seal = bytes[88..120].* },
            3 => .{ .participant = bytes[88..120].* },
            else => return error.InvalidTimelineRecord,
        };
        // Re-encoding checks all reserved fields, the complete route and
        // the logical epoch even when the table name has been reused.
        if (!std.mem.eql(u8, bytes, &try encodeBound(expected, payload))) return error.IncompatibleTimeline;
        return payload;
    }
};

pub fn planClose(fence: *const Fence, before: Proof, binding: visibility.Binding, progress: visibility.Progress, now: Admission, physical: u64) !?Stamp.Bytes {
    const through = try eligibleThrough(fence, before, binding, progress, now, .{ .physical_ns = physical }) orelse return null;
    return try Stamp.encode(fence, .{ .close = through });
}

/// One serving-loop consumer. Apply and cleanup callbacks only publish
/// a hint. All job admission stays on the control thread. A notification
/// never changes the cadence of the regular control round.
pub const ControlWake = struct {
    io: std.Io,
    event: std.Io.Event = .unset,
    requested: std.atomic.Value(bool) = .init(false),

    pub fn notify(self: *ControlWake) void {
        self.requested.store(true, .release);
        // Event.set coalesces waiters. A second producer (including a
        // terminal driver failure) must be able to finish the wake even
        // if the first stopped after publishing its flag.
        self.event.set(self.io);
    }

    pub fn relay(raw: *anyopaque) void {
        const self: *ControlWake = @ptrCast(@alignCast(raw));
        self.notify();
    }

    pub fn now(self: *const ControlWake) u64 {
        return @intCast(@max(0, std.Io.Clock.now(.awake, self.io).nanoseconds));
    }

    fn take(self: *ControlWake) bool {
        // A concurrent setter either joins this request or signals the
        // following wait. The flag is authoritative across a stale event.
        self.event.reset();
        return self.requested.swap(false, .acq_rel);
    }

    pub fn waitUntil(self: *ControlWake, deadline: u64) !bool {
        while (true) {
            if (self.now() >= deadline) return false;
            if (self.take()) return true;
            self.event.waitTimeout(self.io, .{
                .deadline = .{ .raw = .{ .nanoseconds = deadline }, .clock = .awake },
            }) catch |err| switch (err) {
                error.Timeout => continue, // May also be a spurious wake.
                error.Canceled => return error.Canceled,
            };
        }
    }
};

/// Keep independent PREPAREs on a common physical tick. Per-owner ordering
/// still comes from the successor of last, closed and the supplied dependency.
/// This is a proposal policy, never a decoder rule or a wall-clock timestamp
/// for expiration, history, ordinary writes or recovery.
pub const PrepareWindow = struct {
    const period = std.time.ns_per_s;

    pub fn physical(sample: u64) u64 {
        // Preserve the nonzero origin before the first complete tick.
        const start = sample / period * period;
        return if (start == 0) sample else start;
    }

    /// Reserve a fixed low portion of this tick's logical counter space.
    /// No carry or sliding addition. Even if the idle owner becomes a
    /// voter, a slower peer at the same physical tick can cover its vote.
    fn idleLimit(at: Time, sampled_ns: u64) ?Time {
        const value = @backingInt(at);
        // Derive the ceiling from the physical half alone. Keeping any
        // high counter bits would open a new window after voter rotation.
        const start = Time.tick(@intCast(value >> 64));
        const end = @backingInt(start) + std.math.maxInt(u16);
        if (value >= end or end >= @backingInt(Time.tick(sampled_ns))) return null;
        return @as(Time, @fromBackingInt(end));
    }
};

/// Only a scheduling hint. A bit never certifies a timestamp or authorizes
/// a close. Collisions can cause extra probes, never a skipped dirty table.
/// The sole sweep worker owns active and periodic_ns across dispatches.
/// Apply threads publish a bounded scheduling hint before setting the bit.
/// A periodic sweep covers lost notifications, owner changes and cold shards.
pub const CloseSchedule = struct {
    pub const quantum = 100 * std.time.ns_per_ms;
    // A routing lookup is abort-only. Unlike an uncertain transaction
    // decision it can be retried on the next tick without losing progress.
    pub const operation_ns = 250 * std.time.ns_per_ms;
    pub fn lookupDeadline(now: u64) u64 {
        return now +| operation_ns;
    }

    // The lookup may have taken longer than dispatch's entire quantum.
    // Leave the cursor and detached decisions intact while giving writers
    // a turn before the completion notification can submit another lookup.
    pub fn lookupTimedOut(self: *CloseSchedule, now: u64) void {
        const resume_at = now +| quantum;
        self.earliest.store(resume_at, .release);
        self.wake.store(resume_at, .release);
    }

    const all = std.math.maxInt(u64);
    // Bound new sweeps during a burst independently of the ordinary
    // maintenance budget. A yielded continuation is already admitted.
    pub const minimum_spacing = 5 * std.time.ns_per_ms;
    // Bound once before serving. Deterministic schedulers drive their own
    // control rounds and never call into host I/O from apply.
    control: ?*ControlWake = null,
    // Unknown row changes and periodic work request a wall-clock sweep.
    // It can coincide with an exact commit. Keep both until the applicable
    // clock (rounded for a mounted range) is known.
    changes: std.atomic.Value(u64) = .init(0),
    sample_slots: u64 = 0,
    wall_slots: u64 = 0,
    local_passes: [64]LocalPass = @splat(.{}),
    retry_slots: u64 = 0,
    spacing_until: u64 = 0,
    floors: [64]std.atomic.Value(u128) = @splat(.init(0)),
    // The worker can sample a different clock than either publisher.
    // Preserve a distinct lower tick when merging pending decisions.
    // The maximum itself survives dispatch in attempted.
    alternate: [64]std.atomic.Value(u128) = @splat(.init(0)),
    // Only the sweep worker updates these from visits and owner progress.
    // Its sample can predate a concurrent publication or a clock rollback.
    observed: [64]Observed = @splat(.{}),
    detached: [64]u128 = @splat(0),
    // The selected floor and its eligibility are immutable for this sweep.
    // Losing one owner invalidates duplicate suppression for the next visit,
    // without changing the decision window on independent local siblings.
    exact_slots: u64 = 0,
    // Only the sweep worker can identify an attainable exact visit.
    // An attempted floor may have been in the future at sweep time.
    visited: [64]u128 = @splat(0),
    publisher: [64]std.atomic.Value(u64) = @splat(.init(0)),
    attempted: [64]std.atomic.Value(u128) = @splat(.init(0)),
    next_early_ns: std.atomic.Value(u64) = .init(0),
    pending: std.atomic.Value(u64) = .init(0),
    // Only the sweep worker marks deferred visits. A late duplicate can
    // set pending but cannot arm a retry timer by itself.
    deferred: std.atomic.Value(u64) = .init(0),
    earliest: std.atomic.Value(u64) = .init(0),
    wake: std.atomic.Value(u64) = .init(0),
    active: u64 = 0,
    periodic_ns: u64 = 0,
    next_sweep_ns: std.atomic.Value(u64) = .init(0),
    sweep_physical_ns: ?u64 = null,
    periodic_pass: bool = false,
    periodic_high_ns: ?u64 = null,
    clock_round: u64 = 0,
    pub const slice_attempts = 8;

    /// Reuse one warm table projection for at most one extra slice.
    /// Preserve the ordinary yield under load, checking the elapsed
    /// budget before each additional visit. This never extends a deadline.
    pub fn canReuseSlice(attempted: usize, elapsed: u64, same_table: bool) bool {
        return same_table and attempted < 2 * slice_attempts and elapsed < quantum / 2;
    }
    pub const visit_attempts = 3;
    pub const busy_retry_ns = std.time.ns_per_ms;

    fn slot(table: []const u8) u6 {
        return @truncate(std.hash.Wyhash.hash(0, table));
    }

    fn raise(cell: *std.atomic.Value(u128), floor: u128) u128 {
        var prev = cell.load(.monotonic);
        while (prev < floor) {
            prev = cell.cmpxchgWeak(prev, floor, .release, .monotonic) orelse break;
        }
        return prev;
    }

    fn request(self: *CloseSchedule, i: u6, floor: u128, physical_ns: u64) void {
        // Every publisher can finish announcing the winning floor, even
        // if another producer stops between its CAS and publishing the bit.
        const prior = raise(&self.floors[i], floor);
        const high: u64 = @intCast(@max(prior, floor) >> 64);
        const lower = @min(prior, floor);
        // Storing the maximum in both cells loses a coalesced decision
        // if the clock rolls back before sweepTime. Logical counters in
        // one physical tick always become eligible together.
        if (lower != 0 and lower >> 64 < high)
            self.remember(i, lower, @min(physical_ns, high - 1));
        _ = self.pending.fetchOr(@as(u64, 1) << i, .release);
    }

    pub fn changed(self: *CloseSchedule, table: []const u8) void {
        _ = self.changes.fetchOr(@as(u64, 1) << slot(table), .release);
    }

    // Only a scheduling bound. Each proposal still requires a new owner
    // observation and admission at the completed consensus prefix.
    fn remember(self: *CloseSchedule, i: u6, at: u128, physical_ns: u64) void {
        if (at == 0 or at >> 64 > physical_ns) return;
        const cell = &self.alternate[i];
        var old = cell.load(.monotonic);
        // After a clock rollback a formerly reachable high watermark
        // must not exclude a decision at the current clock.
        while (old < at or old >> 64 > physical_ns) {
            old = cell.cmpxchgWeak(old, at, .release, .monotonic) orelse break;
        }
    }

    // Relearn the scheduling bound from durable progress on a cold
    // worker. Never advertise it as proof for any other owner.
    pub fn observeProgress(self: *CloseSchedule, table: []const u8, progress: visibility.Progress) void {
        if (progress.seal == null) self.observeAssignment(table, @backingInt(progress.last));
    }

    // Remember the previous distinct eligible tick as well as the next
    // future tick. A rotating voter may report the lower assignment only
    // while the clock is high. After rollback the current maximum becomes
    // ineligible and a higher outlier must not mask either assignment.
    // All three entries are scheduling hints, never visibility evidence.
    const Observed = struct {
        lower: u128 = 0,
        ready: u128 = 0,
        ahead: u128 = 0,

        fn record(self: *Observed, at: u128, physical_ns: u64) void {
            const tick = at >> 64;
            if (tick <= physical_ns) {
                if (tick > self.ready >> 64) {
                    self.lower = self.ready;
                    self.ready = at;
                } else if (tick == self.ready >> 64) {
                    self.ready = @max(self.ready, at);
                } else {
                    self.lower = @max(self.lower, at);
                }
            } else if (self.ahead == 0 or tick < self.ahead >> 64) {
                self.ahead = at;
            } else if (tick == self.ahead >> 64) {
                self.ahead = @max(self.ahead, at);
            }
        }

        fn sample(self: *Observed, physical_ns: u64) u128 {
            // A rollback can change eligibility in either direction.
            const prior = self.*;
            self.* = .{};
            self.record(prior.lower, physical_ns);
            self.record(prior.ready, physical_ns);
            self.record(prior.ahead, physical_ns);
            return self.ready;
        }
    };

    // A remote sample supplies only the committed row time. Never accept
    // another range's closed floor, vote, owner proof or physical clock.
    pub fn observeAssignment(self: *CloseSchedule, table: []const u8, at: u128) void {
        const sample = self.sweep_physical_ns orelse return;
        if (at == 0 or at == std.math.maxInt(u128)) return;
        // A new decision may have arrived since the sweep clock was
        // sampled. An old observation must never look like clock rollback.
        if (at <= @backingInt(Time.tick(sample / quantum * quantum))) return;
        const i = slot(table);
        self.observed[i].record(at, sample);
    }

    // When the rounded clock advances it covers the earlier logical
    // counters. Probe peers only on stationary or regressing periodic
    // samples. Exact notifications and resumed slices never drive polls.
    pub fn needsPeerClock(self: *const CloseSchedule) bool {
        const previous = self.periodic_high_ns orelse return false;
        const sample = self.sweep_physical_ns orelse return false;
        return self.periodic_pass and sample / quantum <= previous / quantum;
    }

    pub fn committed(self: *CloseSchedule, table: []const u8, table_id: u64, encoded: [16]u8, physical_ns: u64) void {
        const at = std.mem.readInt(u128, &encoded, .big);
        if (at == 0 or at == std.math.maxInt(u128)) return self.changed(table);
        const i = slot(table);
        // A slot with multiple publishers can still coalesce in-flight
        // notifications, but never elide a later visit on identity alone.
        const source = &self.publisher[i];
        const mixed = std.math.maxInt(u64);
        const id = if (table_id == 0) mixed else table_id;
        const prior = source.load(.monotonic);
        if (prior != id and prior != mixed) {
            const winner = if (prior == 0) source.cmpxchgStrong(0, id, .monotonic, .monotonic) orelse id else prior;
            if (winner != id) source.store(mixed, .monotonic);
        }
        self.request(i, at, physical_ns);
        if (self.control) |control| {
            // Another publisher can be suspended between raising the floor
            // and setting the pending bit. Whoever announces the bit must
            // signal the winner, even when carrying a much older decision.
            if (self.promotable(i)) control.notify();
        }
    }

    fn promotable(self: *const CloseSchedule, i: u6) bool {
        // Freezing or rolling back the physical clock still allows
        // distinct commits at increasing logical counters.
        return self.floors[i].load(.acquire) > self.attempted[i].load(.acquire);
    }

    pub const Target = struct {
        physical_ns: u64,
        decision: ?Time = null,
        sample_last: bool = false,
        allow_reorder: bool = false,
        idle_limit: ?Time = null,

        pub fn through(self: Target, progress: visibility.Progress) !?Time {
            const at = self.decision orelse return progress.idleClose(self.physical_ns);
            // A sampled visit still closes through the owner's own later
            // durable progress, even when an older decision was retried.
            const limit = if (self.sample_last) at.later(progress.last) else at;
            if (progress.seal != null or @backingInt(progress.closed) >= @backingInt(limit)) return null;
            // Do not let a hash collision, clock skew or replica lag pull
            // an unrelated range's clock forward. Retry the same decision
            // rather than proposing distinct partial times on each voter.
            if (@backingInt(at) >> 64 > self.physical_ns) return error.StatementClockBehind;
            // A participant may have voted without applying the decision
            // yet. An idle close would race that proposal at the same
            // prefix. This is only an ordering hint. ABORT can leave the
            // same last/closed pair, so the range must be visited again.
            if (self.allow_reorder and !self.sample_last and
                @backingInt(progress.closed) < @backingInt(progress.last) and
                @backingInt(progress.last) <= @backingInt(at))
                return error.StatementCloseAfterSiblings;
            // A decision already covered needs no proposal. Only extend a
            // close we have to send anyway, on the first pass over idle
            // siblings. An unresolved vote still caps the readable prefix.
            if (self.allow_reorder and @backingInt(progress.last) <= @backingInt(progress.closed))
                return self.idle_limit orelse limit;
            return limit;
        }
    };

    // Only the sweep worker accesses these samples. A sample survives at
    // most until the next periodic pass. It can reduce speculative closes,
    // never select a read version, establish ownership or admit a proposal.
    const LocalPass = struct {
        const Layout = struct {
            metadata_group: u64,
            incarnation: [32]u8,
            timeline: Timeline,
            table: u64,
            epoch: u64,
            revision: u64,
            ranges: usize,
        };
        layout: ?Layout = null,
        invalid: bool = false,
        narrowed: bool = false,
        seen: u64 = 0,
        latest: u128 = 0,
        least_closed: u128 = std.math.maxInt(u128),
        least_target: u128 = std.math.maxInt(u128),
        previous: u128 = 0,

        fn complete(self: *const LocalPass) bool {
            const layout = self.layout orelse return false;
            return !self.invalid and @popCount(self.seen) == layout.ranges;
        }

        fn begin(self: *LocalPass) void {
            self.* = if (self.complete())
                .{ .layout = self.layout, .previous = self.latest }
            else
                .{};
        }
    };

    pub const RangeVisit = struct {
        target: Target,
        pass: ?*LocalPass = null,
        bit: u64 = 0,
        bounded: bool = false,

        pub fn observe(visit: RangeVisit, schedule: *CloseSchedule, table: []const u8, progress: visibility.Progress) void {
            schedule.observeProgress(table, progress);
            const pass = visit.pass orelse return;
            if (progress.seal != null or !std.meta.eql(progress.owner.lineage, pass.layout.?.timeline.lineage)) {
                pass.invalid = true;
                return;
            }
            // Record actual durable progress, including old assignments
            // below the rounded wall clock and inherited split baselines.
            const sample = schedule.sweep_physical_ns.?;
            if (@backingInt(progress.last) >> 64 > sample) pass.invalid = true;
            pass.seen |= visit.bit;
            pass.latest = @max(pass.latest, @backingInt(progress.last));
            pass.least_closed = @min(pass.least_closed, @backingInt(progress.closed));
            // Raft and mounted ranges can use different clock rounding
            // within one pass. The last visit need not be the narrow one.
            const visit_target = visit.target.decision orelse Time.tick(visit.target.physical_ns);
            pass.least_target = @min(pass.least_target, @backingInt(visit_target));
            if (!pass.narrowed or !pass.complete()) return;
            // A narrowed visit observed a newer decision on a later range.
            // Queue its first actual attempt. Calling retry here would mark it
            // attempted and suppress a concurrent commit notification.
            if (pass.least_closed < pass.latest and pass.least_target < pass.latest)
                schedule.deferFloor(slot(table), pass.latest, sample);
        }
    };

    /// Observation precedes the final leadership check. Losing the owner
    /// between those steps invalidates even a full ordinal mask, including
    /// one completed on a prior attempt of the same visit. Only a periodic
    /// pass that actually narrowed work can schedule a repair in finish().
    pub fn lostOwner(self: *CloseSchedule, table: []const u8) void {
        const i = slot(table);
        self.local_passes[i].invalid = true;
        // The sweep selected this floor before visiting the owner. With no
        // successful owner visit a subsequent notification is still useful.
        // Leave attempted intact so a follower cannot spin on duplicates.
        self.visited[i] = 0;
    }

    /// Called only with an ordinal from a verified, keyspace-covering
    /// projection. Missing owners leave holes in the mask, even when the
    /// operation itself returns success. The next pass then uses the wall
    /// clock. Cold, changing and partly remote tables keep normal sweeps.
    pub fn rangeVisit(self: *CloseSchedule, table: []const u8, goal: Target, fence: *const Fence, ordinal: usize, ranges: usize) RangeVisit {
        const fallback = RangeVisit{ .target = goal };
        if (!self.periodic_pass or self.active == 0 or self.needsPeerClock()) return fallback;
        const i = slot(table);
        const pass = &self.local_passes[i];
        if (pass.invalid) return fallback;
        if (ranges > 64 or ordinal >= ranges or fence.metadata_group_id == 0 or fence.metadata_incarnation == null or
            fence.catalog_revision == 0 or fence.statement_timeline == null or fence.route.execution != .replicated)
        {
            pass.invalid = true;
            return fallback;
        }
        const layout = LocalPass.Layout{
            .metadata_group = fence.metadata_group_id,
            .incarnation = fence.metadata_incarnation.?,
            .timeline = fence.statement_timeline.?,
            .table = fence.table_id,
            .epoch = fence.topology_epoch,
            .revision = fence.catalog_revision,
            .ranges = ranges,
        };
        if (pass.layout) |previous| {
            if (!std.meta.eql(previous, layout)) {
                pass.invalid = true;
                return fallback;
            }
        } else pass.layout = layout;
        var visit = RangeVisit{ .target = goal, .pass = pass, .bit = @as(u64, 1) << @intCast(ordinal) };
        // Never narrow a decision, an unclassified mutation or a retry.
        const dirty = self.wall_slots | self.retry_slots;
        if (goal.decision != null or pass.previous == 0 or dirty & (@as(u64, 1) << i) != 0) return visit;
        const floor = @max(self.detached[i], pass.previous);
        if (floor >= @backingInt(Time.tick(goal.physical_ns))) return visit;
        visit.target = .{ .physical_ns = self.sweep_physical_ns.?, .decision = @as(Time, @fromBackingInt(floor)), .sample_last = true };
        pass.narrowed = true;
        visit.bounded = true;
        return visit;
    }

    pub fn target(self: *const CloseSchedule, table: []const u8, mounted: bool) Target {
        const i = slot(table);
        const floor = self.detached[i];
        const sample = self.sweep_physical_ns.?;
        const clock = if (mounted) sample / quantum * quantum else sample;
        const sweep = self.sample_slots & (@as(u64, 1) << i) != 0;
        if (floor != 0 and (!sweep or floor > @backingInt(Time.tick(clock)))) {
            const at: Time = @fromBackingInt(floor);
            // Keep sampled, retried and borrowed targets exact.
            return .{
                .physical_ns = sample,
                .decision = at,
                .sample_last = sweep,
                .idle_limit = if (self.exact_slots & (@as(u64, 1) << i) != 0) PrepareWindow.idleLimit(at, clock) else null,
            };
        }
        return .{ .physical_ns = clock };
    }

    /// An unvisited range may already need the next decision. Borrow that
    /// goal for this visit only. Never detach the hint or credit its tick
    /// to the whole sweep. Earlier ranges still need the next dispatch.
    /// Ordinary sampling retains its common clock, including on QuePaxa.
    pub fn pendingVisit(self: *const CloseSchedule, table: []const u8, physical_ns: u64) ?Target {
        const i = slot(table);
        const bit = @as(u64, 1) << i;
        if (self.detached[i] == 0 or self.sample_slots & bit != 0 or
            self.pending.load(.acquire) & bit == 0) return null;
        const floor = self.floors[i].load(.acquire);
        if (floor <= self.detached[i] or floor >> 64 > physical_ns) return null;
        return .{ .physical_ns = physical_ns, .decision = @as(Time, @fromBackingInt(floor)) };
    }

    fn deferFloor(self: *CloseSchedule, i: u6, floor: u128, physical_ns: u64) void {
        self.request(i, floor, physical_ns);
        _ = self.deferred.fetchOr(@as(u64, 1) << i, .release);
    }

    pub fn retry(self: *CloseSchedule, table: []const u8, planned: ?Target) void {
        // The sampled wall clock is only a candidate until routing has
        // selected a range target. Charging it to attempted on a preflight
        // miss suppresses new, lower decisions for a full control tick.
        const goal = planned orelse return self.changed(table);
        // A contended owner must not advance healthy siblings on each retry.
        const at = goal.decision orelse Time.tick(goal.physical_ns);
        if (@backingInt(at) == 0) return self.changed(table);
        const i = slot(table);
        _ = raise(&self.attempted[i], @backingInt(at));
        self.deferFloor(i, @backingInt(at), goal.physical_ns);
    }

    pub fn preProposalBusy(err: anyerror) bool {
        return switch (err) {
            error.MountedOwnerPending, error.ReadUnavailable, error.StatementCloseDriverBusy, error.StorageBusy, error.RaftApplyWriterUnavailable => true,
            else => false,
        };
    }

    /// A visit has already consumed its cursor position. Retry a busy
    /// owner briefly, then retain the same target for the next sweep.
    pub fn retryBusy(self: *CloseSchedule, table: []const u8, goal: ?Target, err: anyerror, attempt: usize, remaining_ns: u64) !bool {
        switch (err) {
            // A remount invalidates this visit's proof. Even the last
            // range must keep its exact floor for the next sweep. Never
            // reuse the proof or try to dispatch on the old mount.
            error.SqlRelationOwnerChanged => {
                self.retry(table, goal);
                return false;
            },
            else => if (!preProposalBusy(err)) return err,
        }
        if (attempt + 1 < visit_attempts and remaining_ns > busy_retry_ns) return true;
        self.retry(table, goal);
        return false;
    }

    /// Only retry pre-proposal conflicts. The catalog sweep owns the names
    /// for this dispatch. Never enqueue a lease, proof or admission guard.
    pub const Visit = struct {
        table: []const u8,
        table_id: u64,
        group: u64,
        catalog_until: u64,
        started_ns: u64,
        attempt: u8 = 0,
        allowance_ns: u64 = operation_ns,
        ready_ns: u64 = 0,
        fallback: ?Target = null,

        // A mounted close obtains an authoritative route and a fresh
        // quorum before it can propose and apply the exact prefix. Bound
        // the entire visit, including the token probe and any busy retry.
        // A slow range must still yield to its siblings well before the
        // foreground admission clock expires.
        pub fn start(table: []const u8, table_id: u64, group: u64, mounted: bool, catalog_now: u64, now: u64) Visit {
            const allowance: u64 = if (mounted) std.time.ns_per_s else operation_ns;
            return .{
                .table = table,
                .table_id = table_id,
                .group = group,
                .catalog_until = catalog_now +| allowance,
                .started_ns = now,
                .allowance_ns = allowance,
            };
        }

        pub fn orderedTarget(v: Visit, initial: Target, raised_goal: ?Target) Target {
            var next = raised_goal orelse initial;
            next.allow_reorder = v.attempt == 0 and v.fallback == null and initial.decision != null and !initial.sample_last;
            return next;
        }

        // A preflight failure can precede rangeVisit on a later attempt.
        // Carry the last validated retry target through that failure. The
        // current route and any higher commit are still sampled independently.
        pub fn retryTarget(v: Visit, initial: Target) ?Target {
            if (v.fallback) |planned| return planned;
            return if (initial.decision != null) initial else null;
        }

        // Recheck after each cooldown. Another commit may now be eligible,
        // or a clock rollback may have made a borrowed target unreachable.
        // Only the detached sweep minimum belongs in the retry queue.
        pub fn raised(v: Visit, schedule: *const CloseSchedule, physical_ns: u64) ?Target {
            return schedule.pendingVisit(v.table, physical_ns);
        }

        pub fn deadline(v: Visit) u64 {
            return v.started_ns +| v.allowance_ns;
        }
    };

    /// Drain after the first sweep. Order retries by readiness with FIFO
    /// ties so an eligible sibling never waits behind a cooling owner.
    pub const Retries = struct {
        pub const capacity = 2 * slice_attempts;
        jobs: [capacity]Visit = undefined,
        head: usize = 0,
        count: usize = 0,

        pub fn first(queue: *const Retries) ?Visit {
            return if (queue.count == 0) null else queue.jobs[queue.head];
        }

        pub fn pop(queue: *Retries) Visit {
            const visit = queue.first().?;
            queue.head = (queue.head + 1) % capacity;
            queue.count -= 1;
            return visit;
        }

        /// Reorder once within the same work budget. Do not enqueue a
        /// borrowed higher target, a guard, a delay or a new deadline.
        pub fn behindSiblings(queue: *Retries, job: Visit, detached: Target, now: u64) void {
            std.debug.assert(job.attempt == 0 and job.fallback == null and detached.decision != null);
            var next = job;
            next.fallback = detached;
            // The vote becomes eligible when it yields. Never give it
            // priority over a sibling whose cooldown already expired.
            next.ready_ns = now;
            queue.append(next);
        }

        pub fn busy(queue: *Retries, schedule: *CloseSchedule, job: Visit, goal: ?Target, err: anyerror, now: u64, end: u64) !bool {
            const limit = @min(job.deadline(), end);
            if (!try schedule.retryBusy(job.table, goal, err, job.attempt, limit -| now)) return false;
            var next = job;
            next.attempt += 1;
            next.fallback = goal;
            next.ready_ns = now +| busy_retry_ns;
            // Give outstanding applies one scheduling interval before
            // the final probe. Never extend an existing deadline.
            const last = job.started_ns +| minimum_spacing;
            if (next.attempt + 1 == visit_attempts and last < limit)
                next.ready_ns = @max(next.ready_ns, last);
            queue.append(next);
            return true;
        }

        fn append(queue: *Retries, next: Visit) void {
            std.debug.assert(queue.count < capacity);
            // Usually appended in time order. A deferred vote can be ready
            // before a busy retry, even across the end of the ring.
            var at = queue.head + queue.count;
            while (at > queue.head) : (at -= 1) {
                const prev = queue.jobs[(at - 1) % capacity];
                if (prev.ready_ns <= next.ready_ns) break;
                queue.jobs[at % capacity] = prev;
            }
            queue.jobs[at % capacity] = next;
            queue.count += 1;
        }

        pub fn canWatch(queue: *const Retries, job: Visit, goal: Target) bool {
            return queue.count < capacity and job.attempt + 1 == visit_attempts and goal.decision != null;
        }

        /// A wake authorizes just one fresh probe. The regular loop checks
        /// shutdown, the catalog deadline, placement and frontier again.
        pub fn afterProgress(queue: *Retries, job: Visit, fallback: ?Target, now: u64, end: u64) bool {
            if (!queue.canWatch(job, fallback orelse return false) or now >= @min(job.deadline(), end)) return false;
            var next = job;
            next.attempt += 1;
            next.fallback = fallback;
            next.ready_ns = now;
            queue.append(next);
            return true;
        }

        pub fn deferRemaining(queue: *Retries, schedule: *CloseSchedule) usize {
            const left = queue.count;
            while (queue.count != 0) {
                const visit = queue.pop();
                schedule.retry(visit.table, visit.fallback);
            }
            return left;
        }
    };

    /// Distinct dirty hash slots awaiting the next sweep. Several tables
    /// may share a slot. This is a pressure signal, never a table count.
    pub fn pendingSlots(self: *const CloseSchedule) u8 {
        return @popCount(self.pending.load(.acquire) | self.changes.load(.acquire));
    }

    // Only a decision beyond the last attempted instant can start a sweep
    // early. A stale bit, retry or delayed duplicate cannot promote other
    // dirty slots. This is scheduling state and never certifies closure.
    fn promotions(self: *const CloseSchedule) u64 {
        var dirty = self.pending.load(.acquire);
        var ready: u64 = 0;
        while (dirty != 0) : (dirty &= dirty - 1) {
            const i: u6 = @intCast(@ctz(dirty));
            if (self.promotable(i))
                ready |= @as(u64, 1) << i;
        }
        return ready;
    }

    pub fn due(self: *const CloseSchedule, now: u64) bool {
        if (now < self.earliest.load(.acquire)) return false;
        if (now >= self.wake.load(.acquire)) return true;
        const regular = now >= self.next_sweep_ns.load(.acquire);
        if (regular and self.changes.load(.acquire) != 0) return true;
        // Crossing a regular tick must not turn two adjacent decisions
        // into back-to-back passes. Continuations and clock work above
        // have their own deadlines.
        if (now < self.next_early_ns.load(.acquire)) return false;
        return if (regular) self.pending.load(.acquire) != 0 else self.promotions() != 0;
    }

    // Sample 'after' before checking due(). Never rearm a deadline already
    // checked, even when the maintenance lane cannot accept the job.
    pub fn nextNotice(self: *const CloseSchedule, after: u64, regular: u64) u64 {
        const earliest = self.earliest.load(.acquire);
        if (earliest >= regular) return regular;
        // Dispatch and lookup cooldowns retain a detached sweep. Ordinary
        // wall-clock samples and idle periodic work can wait for control.
        if (earliest > after and earliest == self.wake.load(.acquire)) return earliest;
        // Exact retries keep their full cooldown. A newer decision may
        // also qualify at the end of the shorter spacing interval.
        var first = self.next_early_ns.load(.acquire);
        if (self.promotions() == 0) {
            if (self.deferred.load(.acquire) == 0) return regular;
            first = @max(first, self.next_sweep_ns.load(.acquire));
        }
        first = @max(first, earliest);
        return if (first > after) @min(first, regular) else regular;
    }

    pub fn dispatch(self: *CloseSchedule, now: u64) void {
        self.earliest.store(now +| quantum, .release);
        self.wake.store(now +| quantum, .release);
        // A resumed slice keeps its original floor and dirty set.
        if (self.active != 0) return;
        const regular = now >= self.next_sweep_ns.load(.acquire) or now >= self.periodic_ns;
        if (regular) self.next_sweep_ns.store(now +| quantum, .release);
        const selected = if (regular) all else self.promotions();
        const dirty = self.pending.fetchAnd(~selected, .acq_rel) & selected;
        self.retry_slots = self.deferred.fetchAnd(~selected, .acq_rel) & selected;
        const changes = if (regular) self.changes.swap(0, .acq_rel) else 0;
        self.periodic_pass = now >= self.periodic_ns;
        self.wall_slots = changes;
        if (self.periodic_pass) for (&self.local_passes) |*pass| pass.begin();
        self.sample_slots = if (self.periodic_pass) all else changes;
        self.active = self.sample_slots;
        @memset(&self.detached, 0);
        // Keep an immutable minimum for the entire sweep, including retries
        // and later slices. Only this worker consumes detached hints.
        var remaining = dirty;
        while (remaining != 0) : (remaining &= remaining - 1) {
            const i: u6 = @intCast(@ctz(remaining));
            self.detached[i] = self.floors[i].swap(0, .acq_rel);
            // A publisher that raced the previous detach can leave just
            // the bit. An empty bit must never trigger a wall-clock close.
            if (self.detached[i] == 0) continue;
            _ = raise(&self.attempted[i], self.detached[i]);
            self.active |= @as(u64, 1) << i;
        }
        self.spacing_until = if (dirty != 0) now +| minimum_spacing else 0;
    }

    // Yield to other maintenance after a full slice. The next control
    // tick can resume the same cursor without starting a second sweep
    // or clearing dirty notifications. Failed lookups retain dispatch's
    // normal cooldown. Only the sole sweep worker can request continuation.
    pub fn yieldSlice(self: *CloseSchedule, now: u64) void {
        if (self.active == 0) return;
        self.wake.store(now, .release);
        self.earliest.store(now, .release);
    }

    pub fn includes(self: *const CloseSchedule, table: []const u8) bool {
        return self.active == all or self.active & (@as(u64, 1) << slot(table)) != 0;
    }

    // Sample after detaching dirty notifications. A resumed slice keeps
    // the same minimum across clock adjustments. Later notifications stay
    // pending for the next sweep. Never use the scheduling clock as a vote.
    pub fn sweepTime(self: *CloseSchedule, physical_ns: u64) u64 {
        if (self.sweep_physical_ns) |prior| return prior;
        self.sweep_physical_ns = physical_ns;
        self.exact_slots = 0;
        // Detach one common bound for all slices. If the pending
        // maximum is too far ahead, keep it for later and let a reachable
        // decision through. Followers never need an active retry loop.
        var slots = self.active;
        while (slots != 0) : (slots &= slots - 1) {
            const i: u6 = @intCast(@ctz(slots));
            const floor = self.detached[i];
            const bit = @as(u64, 1) << i;
            const sample = self.sample_slots & bit != 0;
            const future = floor >> 64 > physical_ns;
            // Delivery can pause across a complete sweep. Only coalesce
            // after sampling the worker clock: a duplicate now in the
            // future may be masking a newer attainable notification.
            const publisher = self.publisher[i].load(.acquire);
            // A retry may have come from a cold owner's observation
            // without a notification. It can never earn or use a skip.
            const exact = !sample and !future and self.retry_slots & bit == 0 and
                publisher != 0 and publisher != std.math.maxInt(u64);
            if (exact and floor == self.visited[i]) {
                self.active &= ~bit;
                self.detached[i] = 0;
                continue;
            }
            if (exact) self.exact_slots |= bit;
            self.visited[i] = if (exact) floor else 0;
            const observed = self.observed[i].sample(physical_ns);
            // Keep the worker's own eligible floor through a lost close
            // or handoff without overwriting concurrently pending hints.
            // An older attempt may be much further ahead after rollback.
            // Keep the nearest pending tick even if it is not yet reachable.
            // Only a later sweep may use this newly recorded observation.
            self.observed[i].record(floor, physical_ns);
            if (!sample and !future) continue;

            // dispatch already retained even a future value in attempted.
            // Reconsider it on a periodic pass, without arming a timer on
            // followers that have no authority to advance the range.
            const highest = self.attempted[i].load(.acquire);
            const prior = self.alternate[i].load(.acquire);
            const ready = @max(
                if (sample and highest >> 64 <= physical_ns) highest else 0,
                observed,
                if (prior >> 64 <= physical_ns) prior else 0,
            );
            if (future) {
                if (sample or ready != 0) self.detached[i] = ready;
            } else self.detached[i] = @max(floor, ready);
        }
        // No new work started if all the hints were duplicates.
        if (self.active != 0 and self.spacing_until != 0)
            self.next_early_ns.store(self.spacing_until, .release);
        return physical_ns;
    }

    pub fn finish(self: *CloseSchedule, now: u64) void {
        if (self.periodic_pass) {
            // A handoff or clock jump may invalidate the sample after we
            // visited an earlier range. Repair that slot at the next regular
            // tick. A persistently remote table never enters this path.
            var repair: u64 = 0;
            for (&self.local_passes, 0..) |*pass, i| {
                if (pass.narrowed and !pass.complete()) repair |= @as(u64, 1) << @intCast(i);
            }
            if (repair != 0) _ = self.changes.fetchOr(repair, .release);
            if (self.needsPeerClock()) self.clock_round +%= 1;
            if (self.sweep_physical_ns) |sample| self.periodic_high_ns = @max(self.periodic_high_ns orelse 0, sample);
            self.periodic_ns = now +| std.time.ns_per_s;
        }
        self.sweep_physical_ns = null;
        self.active = 0;
        self.wake.store(self.periodic_ns, .release);
        self.earliest.store(now, .release);
    }
};

fn checkParkedControlWake() !void {
    // Drive the actual Event wait boundary without a timing-sensitive
    // thread or sleep. A spurious wake and a delayed notifier must both
    // preserve the original maintenance deadline.
    const Probe = struct {
        control: ControlWake = undefined,
        calls: usize = 0,
        wakes: usize = 0,
        const end = 100;
        fn get(raw: ?*anyopaque) *@This() {
            return @ptrCast(@alignCast(raw.?));
        }
        fn clock(raw: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            return .{ .nanoseconds = @intCast(get(raw).calls * 20) };
        }
        fn wait(raw: ?*anyopaque, _: *const u32, _: u32, timeout: std.Io.Timeout) std.Io.Cancelable!void {
            const self = get(raw);
            if (timeout != .deadline or timeout.deadline.clock != .awake or timeout.deadline.raw.nanoseconds != end)
                return error.Canceled;
            self.calls += 1;
            if (self.calls == 1) return;
            if (self.calls > 2) return error.Canceled;
            // Suspend the first notifier after publishing its request.
            // Driver failure must complete the wake independently.
            self.control.requested.store(true, .release);
            ControlWake.relay(&self.control);
        }
        fn wake(raw: ?*anyopaque, _: *const u32, _: u32) void {
            get(raw).wakes += 1;
        }
    };
    var ops = std.Io.failing.vtable.*;
    ops.now = Probe.clock;
    ops.futexWait = Probe.wait;
    ops.futexWake = Probe.wake;
    var probe = Probe{};
    probe.control = .{ .io = .{ .userdata = &probe, .vtable = &ops } };
    try std.testing.expect(try probe.control.waitUntil(Probe.end));
    try std.testing.expectEqual(@as(usize, 2), probe.calls);
    try std.testing.expectEqual(@as(usize, 1), probe.wakes);
    try std.testing.expect(!probe.control.take());
    try std.testing.expectError(error.Canceled, probe.control.waitUntil(Probe.end));
}

pub fn checkControlWake() !void {
    try checkParkedControlWake();
    const n = CloseSchedule.slice_attempts;
    const half = CloseSchedule.quantum / 2;
    try std.testing.expect(CloseSchedule.canReuseSlice(n, 0, true));
    try std.testing.expect(CloseSchedule.canReuseSlice(2 * n - 1, half - 1, true));
    try std.testing.expect(!CloseSchedule.canReuseSlice(2 * n, 0, true));
    try std.testing.expect(!CloseSchedule.canReuseSlice(n, half, true));
    try std.testing.expect(!CloseSchedule.canReuseSlice(n + 1, half, true));
    try std.testing.expect(!CloseSchedule.canReuseSlice(n, 0, false));
    var control: ControlWake = .{ .io = std.testing.io };
    var schedule: CloseSchedule = .{ .control = &control };
    schedule.dispatch(0);
    schedule.finish(0);
    try std.testing.expect(!control.take());
    var bytes: [16]u8 = undefined;
    const at = @backingInt(Time.tick(7));
    std.mem.writeInt(u128, &bytes, at, .big);
    const i = CloseSchedule.slot("events");
    // Suspend the first publisher just after it updates the floor.
    schedule.floors[i].store(at, .release);
    schedule.committed("events", 1, bytes, 9);
    schedule.committed("events", 1, bytes, 9);
    try std.testing.expect(try control.waitUntil(control.now() +| std.time.ns_per_s));
    try std.testing.expect(!control.take());
    try std.testing.expect(schedule.due(1));
    schedule.dispatch(1);
    _ = schedule.sweepTime(9);
    try std.testing.expectEqual(Time.tick(7), schedule.target("events", false).decision.?);
    schedule.finish(1);
    // Completing the other participants after dispatch must not send
    // all the idle siblings through another catalog lookup on the tick.
    for (0..15) |_| schedule.committed("events", 1, bytes, 9);
    try std.testing.expect(!control.take());
    try std.testing.expect(!schedule.due(CloseSchedule.minimum_spacing + 1));
    const regular = CloseSchedule.quantum + 1;
    try std.testing.expectEqual(regular, schedule.nextNotice(2, regular));
    // Also finish a publisher paused before it could raise the floor.
    schedule.request(i, at, 9);
    schedule.dispatch(CloseSchedule.quantum);
    _ = schedule.sweepTime(9);
    try std.testing.expect(!schedule.includes("events"));
    try std.testing.expectEqual(0, schedule.pendingSlots());
    try std.testing.expectEqual(1 + CloseSchedule.minimum_spacing, schedule.next_early_ns.load(.acquire));
    schedule.finish(CloseSchedule.quantum);

    // A higher decision has claimed the floor but has not yet announced
    // the pending bit. Even the old publisher must deliver the wake.
    schedule.floors[i].store(@backingInt(Time.tick(9)), .release);
    schedule.committed("events", 1, bytes, 9);
    try std.testing.expect(control.take());
    const next = CloseSchedule.quantum + CloseSchedule.minimum_spacing;
    try std.testing.expect(schedule.due(next));
    schedule.dispatch(next);
    _ = schedule.sweepTime(10);
    try std.testing.expectEqual(Time.tick(9), schedule.target("events", false).decision.?);
    schedule.finish(next);
    schedule.committed("events", 1, bytes, 9);
    try std.testing.expect(!control.take());

    // A distinct older decision still goes to the next regular pass.
    // Two tables may share the slot and one clock may have rolled back.
    // It must not become a new clock sample or trigger an early sweep.
    try std.testing.expect(!schedule.due(2 * CloseSchedule.quantum - 1));
    schedule.dispatch(2 * CloseSchedule.quantum);
    _ = schedule.sweepTime(11);
    try std.testing.expectEqual(Time.tick(7), schedule.target("events", false).decision.?);
    schedule.finish(2 * CloseSchedule.quantum);

    // A publisher paused between its floor CAS and its pending bit can
    // resume after that floor was consumed. This bit alone carries no work.
    try std.testing.expectEqual(0, schedule.floors[i].load(.acquire));
    _ = schedule.pending.fetchOr(@as(u64, 1) << i, .release);
    schedule.dispatch(3 * CloseSchedule.quantum);
    try std.testing.expect(!schedule.includes("events"));
    schedule.finish(3 * CloseSchedule.quantum);

    // A full control deadline takes precedence over repeated hints.
    ControlWake.relay(&control);
    try std.testing.expect(!try control.waitUntil(0));
    try std.testing.expect(control.take());
    try std.testing.expect(!control.take());
}

pub fn checkCloseSchedule() !void {
    // Keep the catalog and runtime clocks independent, and never refresh
    // either deadline when a mounted vote yields to an unvisited sibling.
    const Visit = CloseSchedule.Visit;
    for ([_]bool{ false, true }) |mounted| {
        const allowance: u64 = if (mounted) std.time.ns_per_s else 250 * std.time.ns_per_ms;
        const first = Visit.start("docs", 7, 16, mounted, 400, 90);
        try std.testing.expectEqual(400 + allowance, first.catalog_until);
        try std.testing.expectEqual(90 + allowance, first.deadline());
        var queue: CloseSchedule.Retries = .{};
        queue.behindSiblings(first, .{ .physical_ns = 1, .decision = Time.tick(1) }, 200);
        const retry = queue.pop();
        try std.testing.expectEqual(first.catalog_until, retry.catalog_until);
        try std.testing.expectEqual(first.deadline(), retry.deadline());
        const last = Visit.start("docs", 7, 16, mounted, std.math.maxInt(u64) - 1, std.math.maxInt(u64) - 2);
        try std.testing.expectEqual(std.math.maxInt(u64), last.catalog_until);
        try std.testing.expectEqual(std.math.maxInt(u64), last.deadline());
    }
    const tick = CloseSchedule.quantum;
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
    try std.testing.expectEqual(1, sliced.pendingSlots());
    try std.testing.expectEqual(700, sliced.sweepTime(900));
    try std.testing.expectEqual(700, sliced.sweepTime(300));
    try std.testing.expect(sliced.includes("docs") and !sliced.includes("idle"));
    // A timeout before consuming the next slice must not spin.
    try std.testing.expect(!sliced.due(tick + 3));
    sliced.finish(tick + 4);
    try std.testing.expect(!sliced.due(2 * tick - 1));
    try std.testing.expectEqual(3 * tick, sliced.nextNotice(2 * tick - 1, 3 * tick));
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
    try std.testing.expectEqual(1, schedule.pendingSlots());
    try std.testing.expect(!schedule.due(tick - 1));
    var bytes: [16]u8 = undefined;
    std.mem.writeInt(u128, &bytes, @backingInt(Time.tick(7)), .big);
    schedule.committed("docs", 1, bytes, 7);
    try std.testing.expect(schedule.due(tick));
    schedule.dispatch(tick);
    try std.testing.expectEqual(0, schedule.pendingSlots());
    try std.testing.expect(schedule.includes("docs"));
    try std.testing.expect(!schedule.includes("idle"));
    // Both captures exhaust more than a dispatch quantum. Each gets a
    // fresh cooldown from completion. No visit or notification is lost.
    schedule.changed("idle");
    _ = schedule.sweepTime(7);
    var resumed: u64 = tick;
    for (0..2) |_| {
        const timeout = CloseSchedule.lookupDeadline(resumed);
        try std.testing.expectEqual(resumed + 250 * std.time.ns_per_ms, timeout);
        schedule.lookupTimedOut(timeout);
        resumed = timeout + tick;
        try std.testing.expect(!schedule.due(timeout));
        try std.testing.expect(!schedule.due(resumed - 1));
        try std.testing.expectEqual(resumed, schedule.nextNotice(resumed - 1, resumed + tick));
        try std.testing.expect(schedule.due(resumed));
        schedule.dispatch(resumed);
        try std.testing.expectEqual(7, schedule.sweepTime(42));
        try std.testing.expectEqual(Time.tick(7), schedule.target("docs", true).decision.?);
        try std.testing.expect(schedule.includes("docs"));
        try std.testing.expect(!schedule.includes("idle"));
    }
    schedule.finish(resumed);
    try std.testing.expect(schedule.due(resumed));
    schedule.dispatch(resumed);
    try std.testing.expect(schedule.includes("idle"));
    schedule.finish(resumed);
    try std.testing.expect(!schedule.due(resumed + tick));
    // Hot traffic never postpones recovery for a cold table.
    schedule.changed("docs");
    schedule.dispatch(std.time.ns_per_s);
    try std.testing.expect(schedule.includes("idle"));
}

fn checkDecisionSpacing() !void {
    const q = CloseSchedule.quantum;
    const first = q - std.time.ns_per_ms;
    const second = first + CloseSchedule.minimum_spacing;
    var encoded: [16]u8 = undefined;
    for ([_]bool{ false, true }) |clock_work| {
        var schedule: CloseSchedule = .{};
        schedule.dispatch(0);
        schedule.finish(0);
        std.mem.writeInt(u128, &encoded, @backingInt(Time.tick(1)), .big);
        schedule.committed("orders", 9, encoded, first);
        try std.testing.expect(schedule.due(first));
        schedule.dispatch(first);
        _ = schedule.sweepTime(first);
        schedule.finish(first);

        std.mem.writeInt(u128, &encoded, @backingInt(Time.tick(2)), .big);
        schedule.committed("orders", 9, encoded, q);
        if (clock_work) {
            schedule.changed("idle");
            try std.testing.expect(schedule.due(q));
        } else {
            try std.testing.expect(!schedule.due(q));
            try std.testing.expectEqual(second, schedule.nextNotice(q, 2 * q));
            try std.testing.expect(!schedule.due(second - 1));
        }
        const next: u64 = if (clock_work) q else second;
        try std.testing.expect(schedule.due(next));
        schedule.dispatch(next);
        _ = schedule.sweepTime(next);
        try std.testing.expect(schedule.includes("orders"));
        try std.testing.expectEqual(@as(?Time, Time.tick(2)), schedule.target("orders", false).decision);
        if (clock_work) try std.testing.expect(schedule.includes("idle"));
        schedule.yieldSlice(next);
        try std.testing.expect(schedule.due(next));
    }
}

fn checkCloseRounds() !void {
    const Schedule = CloseSchedule;
    const ms = std.time.ns_per_ms;
    const end = Schedule.quantum;
    const goal = Schedule.Target{ .physical_ns = 1, .decision = Time.tick(1) };
    const first = Schedule.Visit{ .table = "orders", .table_id = 9, .group = 1, .catalog_until = 40 * ms, .started_ns = 0 };
    var schedule: Schedule = .{};
    var retries: Schedule.Retries = .{};

    // A vote yielded to its siblings. It can run immediately even when
    // the first sibling hit a busy owner. Neither job gets a new budget.
    {
        var queue: Schedule.Retries = .{ .head = Schedule.Retries.capacity - 1 };
        try std.testing.expect(try queue.busy(&schedule, first, goal, error.StorageBusy, 0, end));
        for (2..4) |group| {
            var vote = first;
            vote.group = group;
            vote.started_ns = 100 * std.time.ns_per_us;
            queue.behindSiblings(vote, goal, vote.started_ns);
        }
        for (2..4) |group| {
            const vote = queue.pop();
            try std.testing.expectEqual(group, vote.group);
            try std.testing.expectEqual(vote.started_ns, vote.ready_ns);
            try std.testing.expectEqual(0, vote.attempt);
            try std.testing.expectEqual(first.catalog_until, vote.catalog_until);
            try std.testing.expect(!vote.orderedTarget(goal, null).allow_reorder);
        }
        const busy = queue.pop();
        try std.testing.expectEqual(first.group, busy.group);
        try std.testing.expectEqual(first.deadline(), busy.deadline());
        try std.testing.expectEqual(Schedule.busy_retry_ns, busy.ready_ns);
        try std.testing.expectEqual(1, busy.attempt);
    }

    // Even a vote that started first joins at the time it yields.
    // At the same instant as the cooldown, the earlier enqueue wins.
    for ([_]u64{ Schedule.busy_retry_ns, 2 * Schedule.busy_retry_ns }) |arrival| {
        var queue: Schedule.Retries = .{ .head = Schedule.Retries.capacity - 1 };
        try std.testing.expect(try queue.busy(&schedule, first, goal, error.StorageBusy, 0, end));
        var vote = first;
        vote.group = 2;
        queue.behindSiblings(vote, goal, arrival);
        try std.testing.expectEqual(first.group, queue.pop().group);
        const yielded = queue.pop();
        try std.testing.expectEqual(vote.group, yielded.group);
        try std.testing.expectEqual(arrival, yielded.ready_ns);
        try std.testing.expectEqual(first.deadline(), yielded.deadline());
    }

    // One busy owner becomes available four milliseconds after dispatch.
    // Other siblings finish first, without inheriting either cooldown.
    try std.testing.expect(try retries.busy(&schedule, first, goal, error.StorageBusy, 0, end));
    var finished: u16 = 0;
    var now: u64 = 0;
    for (1..16) |i| {
        finished |= @as(u16, 1) << @intCast(i);
        now += 100 * std.time.ns_per_us;
    }
    try std.testing.expectEqual(0xfffe, finished);
    try std.testing.expect(retries.first().?.ready_ns < now);
    var attempts: usize = 16;
    while (retries.first()) |next| {
        const job = retries.pop();
        now = @max(now, next.ready_ns);
        try std.testing.expectEqual(1, job.group);
        try std.testing.expectEqual(first.catalog_until, job.catalog_until);
        try std.testing.expectEqual(first.deadline(), job.deadline());
        attempts += 1;
        if (now < 4 * ms) {
            try std.testing.expect(try retries.busy(&schedule, job, goal, error.ReadUnavailable, now, end));
        } else finished |= 1;
    }
    try std.testing.expectEqual(0xffff, finished);
    try std.testing.expectEqual(18, attempts);
    try std.testing.expectEqual(Schedule.minimum_spacing, now);
    try std.testing.expectEqual(0, schedule.pendingSlots());

    // Every owner conflicts at once. Preserve FIFO order across ring
    // wrap and the original bound on proposals even under overload.
    const width = 2 * Schedule.slice_attempts;
    for (0..width) |i| {
        var job = first;
        job.group += i;
        try std.testing.expect(try retries.busy(&schedule, job, goal, error.MountedOwnerPending, 0, end));
    }
    for (1..Schedule.visit_attempts) |attempt| {
        for (0..width) |i| {
            const job = retries.pop();
            try std.testing.expectEqual(i + 1, job.group);
            try std.testing.expectEqual(attempt, job.attempt);
            const again = try retries.busy(&schedule, job, goal, error.RaftApplyWriterUnavailable, job.ready_ns, end);
            try std.testing.expectEqual(attempt + 1 < Schedule.visit_attempts, again);
        }
    }
    try std.testing.expectEqual(0, retries.count);
    try std.testing.expectEqual(1, schedule.pendingSlots());

    // A failed ACK has an unknown outcome. Neither a new proposal nor
    // an extended time budget is allowed. Dropping a slice preserves debt.
    schedule = .{};
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, retries.busy(&schedule, first, goal, error.RaftBatchWriteOutcomeUnknown, 0, end));
    try std.testing.expectEqual(0, retries.count);
    try std.testing.expectEqual(0, schedule.pendingSlots());
    try std.testing.expect(try retries.busy(&schedule, first, goal, error.StorageBusy, 0, end));
    try std.testing.expectEqual(1, retries.deferRemaining(&schedule));
    try std.testing.expectEqual(1, schedule.pendingSlots());
    try std.testing.expect(!try retries.busy(&schedule, first, goal, error.StorageBusy, end - 1, end));
    try std.testing.expectEqual(0, retries.count);
}

fn checkBusyClose(progress: visibility.Progress) !void {
    const quantum = CloseSchedule.quantum;
    var schedule: CloseSchedule = .{};
    schedule.dispatch(0);
    schedule.finish(0);
    const at = try Time.tick(9).next();
    var encoded: [16]u8 = undefined;
    std.mem.writeInt(u128, &encoded, @backingInt(at), .big);
    schedule.committed("docs", 1, encoded, quantum);
    schedule.dispatch(1);
    _ = schedule.sweepTime(quantum);
    const goal = schedule.target("docs", true);
    // Raw storage errors from submit and uncertain outcomes must not
    // trigger another proposal in the same visit.
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, schedule.retryBusy("docs", goal, error.StorageReadTemporarilyUnavailable, 0, quantum));
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, schedule.retryBusy("docs", goal, error.RaftBatchWriteOutcomeUnknown, 0, quantum));
    try std.testing.expectEqual(0, schedule.pendingSlots());

    // The final mounted range is busy for all three attempts. Finishing
    // the sweep must neither drop its floor nor promote a tight retry.
    try std.testing.expect(try schedule.retryBusy("docs", goal, error.MountedOwnerPending, 0, quantum));
    try std.testing.expect(try schedule.retryBusy("docs", goal, error.MountedOwnerPending, 1, quantum));
    try std.testing.expect(!try schedule.retryBusy("docs", goal, error.MountedOwnerPending, 2, quantum));
    schedule.finish(3 * CloseSchedule.busy_retry_ns);
    schedule.committed("docs", 1, encoded, quantum);
    try std.testing.expectEqual(1, schedule.pendingSlots());
    // A fresh decision for another table can run first. It cannot
    // consume the busy owner's timer or promote the owner's retry.
    schedule.committed("idle", 2, encoded, quantum);
    const early = CloseSchedule.minimum_spacing + 1;
    try std.testing.expectEqual(early, schedule.nextNotice(early - 1, quantum));
    schedule.dispatch(early);
    try std.testing.expect(schedule.includes("idle") and !schedule.includes("docs"));
    schedule.finish(early);
    try std.testing.expect(!schedule.due(quantum - 1));
    // A control tick just before the retry cannot consume its deadline.
    // Once checked, a failed job submission must not spin at that instant.
    try std.testing.expectEqual(quantum, schedule.nextNotice(quantum - 1, 2 * quantum));
    try std.testing.expectEqual(2 * quantum, schedule.nextNotice(quantum, 2 * quantum));
    try std.testing.expect(schedule.due(quantum));
    schedule.dispatch(quantum);
    _ = schedule.sweepTime(5 * quantum);
    const retry = schedule.target("docs", true);
    try std.testing.expectEqual(@as(?Time, at), try retry.through(progress));
    var covered = progress;
    covered.closed = at;
    try std.testing.expect(try retry.through(covered) == null);
    try std.testing.expectEqual(0, schedule.pendingSlots());
    // An expired slice yields to other ranges even on the first miss.
    try std.testing.expect(!try schedule.retryBusy("docs", retry, error.StorageBusy, 0, CloseSchedule.busy_retry_ns));
    try std.testing.expectEqual(1, schedule.pendingSlots());
}

fn checkPendingVisits(progress: visibility.Progress, mounted: bool, same_tick: bool) !void {
    const q = CloseSchedule.quantum;
    var schedule: CloseSchedule = .{};
    schedule.dispatch(0);
    _ = schedule.sweepTime(1);
    const first = try Time.tick(9).next();
    const second = if (same_tick) try first.next() else try Time.tick(12).next();
    const second_clock: u64 = if (same_tick) 9 else 12;
    var hint: [16]u8 = undefined;
    std.mem.writeInt(u128, &hint, @backingInt(first), .big);
    schedule.committed("docs", 1, hint, second_clock);
    // A periodic pass must keep its common wall-clock sample.
    try std.testing.expect(schedule.pendingVisit("docs", 20) == null);
    schedule.finish(0);
    schedule.dispatch(1);
    _ = schedule.sweepTime(10);
    const base = schedule.target("docs", mounted);
    try std.testing.expectEqual(@as(?Time, first), base.decision);

    var ranges: [16]visibility.Progress = @splat(progress);
    ranges[0].closed = first;
    ranges[1].closed = first;
    var closes: usize = 0;
    var retries: CloseSchedule.Retries = .{};
    for (&ranges, 0..) |*item, index| {
        if (index == 5) {
            // The last idle owner encountered before the next commit is
            // still busy. Its queued visit must not freeze the old target.
            const job = CloseSchedule.Visit{ .table = "docs", .table_id = 1, .group = 5, .catalog_until = q, .started_ns = 1 };
            try std.testing.expect(job.raised(&schedule, 10) == null);
            try std.testing.expect(try retries.busy(&schedule, job, base, error.StorageBusy, 1, q));
            continue;
        }
        if (index == 6) {
            // Both participants committed again after four idle visits.
            ranges[0].closed = second;
            ranges[1].closed = second;
            std.mem.writeInt(u128, &hint, @backingInt(second), .big);
            schedule.committed("docs", 1, hint, second_clock);
            schedule.committed("docs", 1, hint, second_clock);
            try std.testing.expect(schedule.pendingVisit("docs", second_clock - 1) == null);
        }
        const goal = schedule.pendingVisit("docs", second_clock) orelse base;
        if (index == 6) {
            // The visit can retry without suppressing the pending decision.
            try std.testing.expect(try schedule.retryBusy("docs", base, error.StorageBusy, 0, q));
            try std.testing.expectEqual(@as(?Time, second), goal.decision);
            schedule.retry("docs", base);
        }
        if (try goal.through(item.*)) |at| {
            item.closed = at;
            closes += 1;
        }
        try std.testing.expectEqual(if (index < 6) first else second, item.closed);
    }
    const retry = retries.pop();
    try std.testing.expectEqual(@as(?Time, first), retry.fallback.?.decision);
    try std.testing.expect(retry.raised(&schedule, second_clock - 1) == null);
    const latest = retry.raised(&schedule, second_clock) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(?Time, second), try latest.through(ranges[5]));
    ranges[5].closed = second;
    closes += 1;
    try std.testing.expectEqual(14, closes);
    try std.testing.expectEqual(@as(?Time, first), schedule.target("docs", mounted).decision);
    schedule.finish(retry.ready_ns);
    const next = 1 + CloseSchedule.minimum_spacing;
    try std.testing.expect(schedule.due(next));
    schedule.dispatch(next);
    _ = schedule.sweepTime(13);
    const follow = schedule.target("docs", mounted);
    try std.testing.expectEqual(@as(?Time, second), follow.decision);
    try std.testing.expect(schedule.pendingVisit("docs", 13) == null);
    for (&ranges) |*item| {
        if (try follow.through(item.*)) |at| {
            item.closed = at;
            closes += 1;
        }
        try std.testing.expectEqual(second, item.closed);
    }
    // The three earlier idle owners still close again. The retry has
    // already covered the second decision without an intermediate append.
    try std.testing.expectEqual(17, closes);
    schedule.finish(next);
    try std.testing.expectEqual(0, schedule.pendingSlots());
    schedule.committed("docs", 1, hint, second_clock);
    try std.testing.expect(!schedule.due(next + CloseSchedule.minimum_spacing));
}

pub fn checkObservedCloseRollback() !void {
    const low = @backingInt(try Time.tick(9).next());
    const high = @backingInt(try Time.tick(10).next());
    for ([_]bool{ false, true }) |lower_first| {
        var seen: CloseSchedule.Observed = .{};
        seen.record(if (lower_first) low else high, 10);
        seen.record(if (lower_first) high else low, 10);
        seen.record(@backingInt(Time.tick(99)), 10);
        seen.record(@backingInt(Time.tick(9)), 10);
        try std.testing.expectEqual(high, seen.sample(10));
        // No more observations. Only the physical clock advances or
        // retreats. Repeated transitions must preserve both logical suffixes.
        for (0..4) |_| {
            try std.testing.expectEqual(low, seen.sample(9));
            try std.testing.expectEqual(high, seen.sample(10));
        }
    }
}

fn checkStationaryClose(initial: visibility.Progress, mounted: bool) !void {
    const q = CloseSchedule.quantum;
    const period = std.time.ns_per_s;
    const physical = 2 * q;
    const base = Time.tick(physical);
    const decision = try base.next();
    const future = Time.tick(physical + 1);
    var d: [16]u8 = undefined;
    var f: [16]u8 = undefined;
    std.mem.writeInt(u128, &d, @backingInt(decision), .big);
    std.mem.writeInt(u128, &f, @backingInt(future), .big);
    var idle = initial;
    idle.last = base;
    idle.closed = base;
    try std.testing.expect(idle.idleClose(physical) == null);

    // The authority changed on the final visit, or its accepted suffix
    // was replaced before commitment. No active retry on a follower.
    var schedule: CloseSchedule = .{};
    schedule.dispatch(0);
    schedule.finish(0);
    schedule.committed("docs", 1, d, physical);
    schedule.dispatch(1);
    _ = schedule.sweepTime(physical);
    try std.testing.expectEqual(@as(?Time, decision), try schedule.target("docs", mounted).through(idle));
    schedule.finish(1);
    try std.testing.expect(!schedule.due(q + 1));
    schedule.dispatch(period);
    _ = schedule.sweepTime(physical);
    const retry = schedule.target("docs", mounted);
    try std.testing.expectEqual(@as(?Time, decision), try retry.through(idle));
    var current = idle;
    current.closed = decision;
    current.last = decision;
    try std.testing.expect(try retry.through(current) == null);
    current.last = try decision.next();
    try std.testing.expectEqual(@as(?Time, current.last), try retry.through(current));
    schedule.finish(period);

    // A fresh worker with no hints learns the same target from an
    // installed participant. Only its next sweep uses the new minimum.
    schedule = .{};
    schedule.dispatch(0);
    _ = schedule.sweepTime(physical);
    current.last = decision;
    schedule.observeProgress("docs", current);
    try std.testing.expect(try schedule.target("docs", mounted).through(idle) == null);
    schedule.finish(0);
    schedule.dispatch(period);
    _ = schedule.sweepTime(physical);
    try std.testing.expectEqual(@as(?Time, decision), try schedule.target("docs", mounted).through(idle));

    // Retry a cold owner's observed assignment. The first real delivery
    // after replacement is a new visit, even if the clocks coincide.
    schedule.retry("docs", schedule.target("docs", mounted));
    schedule.finish(period);
    schedule.dispatch(period + q);
    _ = schedule.sweepTime(physical);
    try std.testing.expect(schedule.includes("docs"));
    schedule.finish(period + q);
    schedule.committed("docs", 23, d, physical);
    schedule.dispatch(period + 2 * q);
    _ = schedule.sweepTime(physical);
    try std.testing.expect(schedule.includes("docs"));
    try std.testing.expectEqual(@as(?Time, decision), try schedule.target("docs", mounted).through(idle));

    // Independent workers with disjoint placements. The participant
    // never owns the idle shard. Restart both after snapshot restore.
    // There are no in-memory notifications or query-driven writes.
    var participant: CloseSchedule = .{};
    var sibling: CloseSchedule = .{};
    participant.dispatch(0);
    _ = participant.sweepTime(physical);
    participant.observeProgress("docs", current);
    participant.finish(0);
    sibling.dispatch(0);
    _ = sibling.sweepTime(physical);
    try std.testing.expect(!sibling.needsPeerClock());
    sibling.observeProgress("docs", idle);
    sibling.finish(0);
    sibling.dispatch(period);
    _ = sibling.sweepTime(physical);
    try std.testing.expect(sibling.needsPeerClock());
    sibling.observeAssignment("docs", @backingInt(future));
    sibling.observeAssignment("docs", @backingInt(current.last));
    try std.testing.expect(try sibling.target("docs", mounted).through(idle) == null);
    sibling.finish(period);
    try std.testing.expect(!sibling.due(period + q));
    sibling.dispatch(2 * period);
    _ = sibling.sweepTime(physical);
    const recovered = sibling.target("docs", mounted);
    try std.testing.expectEqual(@as(?Time, decision), try recovered.through(idle));
    try std.testing.expect(try recovered.through(current) == null);
    sibling.finish(2 * period);
    sibling.dispatch(3 * period);
    _ = sibling.sweepTime(physical + q);
    try std.testing.expect(!sibling.needsPeerClock());

    // A previous, higher physical sample must not permanently mask an
    // attainable assignment after a rollback, even if both sources of
    // hints have seen that higher sample.
    const higher_tick = try Time.tick(physical + q).next();
    var past: [16]u8 = undefined;
    std.mem.writeInt(u128, &past, @backingInt(higher_tick), .big);
    sibling.committed("docs", 1, past, physical + q);
    sibling.observeAssignment("docs", @backingInt(higher_tick));
    sibling.finish(3 * period);
    sibling.dispatch(4 * period);
    _ = sibling.sweepTime(physical);
    try std.testing.expect(sibling.needsPeerClock());
    sibling.observeAssignment("docs", @backingInt(current.last));
    sibling.finish(4 * period);
    sibling.dispatch(5 * period);
    _ = sibling.sweepTime(physical);
    try std.testing.expectEqual(@as(?Time, decision), try sibling.target("docs", mounted).through(idle));

    // A clock can oscillate across the same two physical samples.
    // Only the high end can accept a same-tick remote logical suffix.
    var alternating: CloseSchedule = .{};
    for (0..5) |turn| {
        const at = turn * period;
        alternating.dispatch(at);
        _ = alternating.sweepTime(physical - (turn % 2));
        if (turn == 0) {
            try std.testing.expect(!alternating.needsPeerClock());
        } else {
            try std.testing.expect(alternating.needsPeerClock());
            try std.testing.expectEqual(turn - 1, alternating.clock_round);
            alternating.observeAssignment("docs", @backingInt(decision));
        }
        if (turn == 4) try std.testing.expectEqual(@as(?Time, decision), try alternating.target("docs", mounted).through(idle));
        alternating.finish(at);
        // Dirtying every hash slot cannot substitute for a periodic
        // dispatch or move the next peer sample forward.
        alternating.changes.store(CloseSchedule.all, .release);
        alternating.dispatch(at + q);
        _ = alternating.sweepTime(physical);
        try std.testing.expect(!alternating.needsPeerClock());
        alternating.finish(at + q);
        try std.testing.expectEqual(at + period, alternating.periodic_ns);
    }

    // Compose the rollback with alternating ticks. The outlier remains
    // in the atomic publisher hint. On the lower tick the local owner
    // revisits its own earlier assignment before the next higher tick.
    const suffix = try future.next();
    for ([_]usize{ 2, 3 }) |cadence| {
        var rolled: CloseSchedule = .{};
        rolled.dispatch(0);
        _ = rolled.sweepTime(physical + q);
        rolled.observeAssignment("docs", @backingInt(higher_tick));
        rolled.finish(0);
        for (1..2 * cadence + 1) |turn| {
            const now = turn * period;
            const high = turn % cadence == 0;
            rolled.dispatch(now);
            _ = rolled.sweepTime(if (high) physical + 1 else physical);
            try std.testing.expect(rolled.needsPeerClock());
            const through = try rolled.target("docs", mounted).through(idle);
            if (high and turn == 2 * cadence) try std.testing.expectEqual(@as(?Time, suffix), through);
            if (!high and turn > 1) try std.testing.expectEqual(@as(?Time, decision), through);
            rolled.observeAssignment("docs", @backingInt(decision));
            // Two peers, both current. Or three rotating voters where the
            // only stale voter always coincides with the higher clock.
            if (cadence == 2 or !high) {
                rolled.observeAssignment("docs", @backingInt(higher_tick));
                rolled.observeAssignment("docs", @backingInt(suffix));
                rolled.observeAssignment("docs", @backingInt(future));
            }
            rolled.finish(now);
            try std.testing.expect(!rolled.due(now + q));
        }
    }

    // The worker's clock can roll back after the producer has already
    // recorded the decision as reachable. A wall-clock sweep in between
    // cannot certify that the future decision received a visit.
    const later = try future.next();
    var later_bytes: [16]u8 = undefined;
    std.mem.writeInt(u128, &later_bytes, @backingInt(later), .big);
    schedule = .{};
    schedule.dispatch(0);
    schedule.finish(0);
    schedule.committed("docs", 1, later_bytes, physical + 1);
    schedule.changed("docs");
    schedule.dispatch(q);
    _ = schedule.sweepTime(physical);
    try std.testing.expect(schedule.target("docs", mounted).decision == null);
    schedule.finish(q);
    schedule.committed("docs", 1, later_bytes, physical + 1);
    try std.testing.expect(schedule.due(2 * q));
    schedule.dispatch(2 * q);
    try std.testing.expect(schedule.includes("docs"));
    _ = schedule.sweepTime(physical + 1);
    try std.testing.expectEqual(@as(?Time, later), try schedule.target("docs", mounted).through(idle));
    schedule.finish(2 * q);
    // A completed, higher attempt must not hide a newly delivered
    // logical suffix while the worker clock is catching back up.
    var behind: CloseSchedule = .{};
    behind.dispatch(0);
    behind.finish(0);
    behind.committed("docs", 1, past, physical + q);
    behind.dispatch(1);
    _ = behind.sweepTime(physical + q);
    behind.finish(1);
    behind.committed("docs", 1, later_bytes, physical + 1);
    behind.dispatch(period);
    _ = behind.sweepTime(physical);
    try std.testing.expect(try behind.target("docs", mounted).through(idle) == null);
    behind.finish(period);
    behind.dispatch(2 * period);
    _ = behind.sweepTime(physical + 1);
    try std.testing.expectEqual(@as(?Time, later), try behind.target("docs", mounted).through(idle));

    // A recreated table can have the same name and logical time.
    var recreated = schedule;
    recreated.committed("docs", 23, later_bytes, physical + 1);
    recreated.dispatch(3 * q);
    _ = recreated.sweepTime(physical + 1);
    try std.testing.expect(recreated.includes("docs"));

    // Roll back again. This late duplicate wins the maximum, but the
    // lower clock now has a distinct eligible notification to serve.
    // The producers may both precede the rollback, in either order.
    for ([_]u64{ physical, physical + 1 }) |producer_clock| {
        for ([_]bool{ true, false }) |higher_first| {
            var rolled = schedule;
            rolled.committed("docs", 1, if (higher_first) later_bytes else d, producer_clock);
            rolled.committed("docs", 1, if (higher_first) d else later_bytes, producer_clock);
            rolled.dispatch(3 * q);
            _ = rolled.sweepTime(physical);
            try std.testing.expect(rolled.includes("docs"));
            try std.testing.expectEqual(@as(?Time, decision), try rolled.target("docs", mounted).through(idle));
            rolled.finish(3 * q);
            try std.testing.expect(!rolled.due(4 * q));
            rolled.dispatch(3 * q + period);
            _ = rolled.sweepTime(physical + 1);
            try std.testing.expectEqual(@as(?Time, later), try rolled.target("docs", mounted).through(current));
        }
    }

    // The only notification precedes clock catch-up and every group
    // returns NotLeader. A newly elected idle leader has no participant
    // progress to sample. The logical suffix must survive that handoff.
    const ahead = try future.next();
    var higher: [16]u8 = undefined;
    std.mem.writeInt(u128, &higher, @backingInt(ahead), .big);
    schedule = .{};
    schedule.dispatch(0);
    schedule.finish(0);
    schedule.committed("docs", 1, higher, physical);
    schedule.dispatch(1);
    _ = schedule.sweepTime(physical);
    schedule.finish(1);
    try std.testing.expect(!schedule.due(q + 1));
    schedule.dispatch(period);
    _ = schedule.sweepTime(physical + 1);
    try std.testing.expectEqual(@as(?Time, ahead), try schedule.target("docs", mounted).through(idle));

    // Receiving the same timestamp when it becomes attainable for
    // the first time is meaningful, even after a follower tried it.
    schedule = .{};
    schedule.dispatch(0);
    schedule.finish(0);
    schedule.committed("docs", 1, higher, physical);
    schedule.dispatch(1);
    _ = schedule.sweepTime(physical);
    schedule.finish(1);
    schedule.committed("docs", 1, higher, physical + 1);
    try std.testing.expect(schedule.due(q + 1));
    schedule.dispatch(q + 1);
    _ = schedule.sweepTime(physical + 1);
    try std.testing.expectEqual(@as(?Time, ahead), try schedule.target("docs", mounted).through(idle));
    schedule.finish(q + 1);
    schedule.committed("docs", 1, higher, physical + 1);
    schedule.dispatch(2 * q + 1);
    _ = schedule.sweepTime(physical + 1);
    try std.testing.expect(!schedule.includes("docs"));
    try std.testing.expectEqual(0, schedule.pendingSlots());

    // An older, paused sweep resumes after a publication and a still
    // higher future hint. Its frozen clock must not evict the ready one.
    schedule = .{};
    schedule.dispatch(0);
    _ = schedule.sweepTime(physical);
    schedule.committed("docs", 1, higher, physical + 1);
    std.mem.writeInt(u128, &higher, @backingInt(Time.tick(physical + 2)), .big);
    schedule.committed("docs", 1, higher, physical + 1);
    schedule.observeProgress("docs", current);
    schedule.finish(0);
    schedule.dispatch(1);
    _ = schedule.sweepTime(physical + 1);
    try std.testing.expectEqual(@as(?Time, ahead), try schedule.target("docs", mounted).through(idle));
    schedule.finish(1);
    try std.testing.expect(!schedule.due(q + 1));

    // Coalescing a future instant must not mask one available now.
    // Cover delivery before and after the first failed attempt.
    for ([_]bool{ false, true }) |delayed| {
        schedule = .{};
        schedule.dispatch(0);
        schedule.finish(0);
        schedule.committed("docs", 1, f, physical);
        if (delayed) {
            schedule.dispatch(1);
            _ = schedule.sweepTime(physical);
            const early = schedule.target("docs", mounted);
            try std.testing.expectError(error.StatementClockBehind, early.through(idle));
            schedule.retry("docs", early);
            schedule.finish(1);
        }
        schedule.committed("docs", 1, d, physical);
        schedule.dispatch(q + 1);
        _ = schedule.sweepTime(physical);
        try std.testing.expectEqual(@as(?Time, decision), try schedule.target("docs", mounted).through(idle));
        schedule.finish(q + 1);
        try std.testing.expectEqual(0, schedule.pendingSlots());
        try std.testing.expect(!schedule.due(2 * q + 1));
        schedule.dispatch(period);
        _ = schedule.sweepTime(physical);
        try std.testing.expect(try schedule.target("docs", mounted).through(current) == null);
        schedule.finish(period);
        try std.testing.expect(!schedule.due(period + q));
        schedule.dispatch(2 * period);
        _ = schedule.sweepTime(physical + 1);
        try std.testing.expectEqual(@as(?Time, future), try schedule.target("docs", mounted).through(current));
        try std.testing.expectEqual(0, schedule.pendingSlots());
    }
}

fn checkVisitCreditAfterOwnerLoss() !void {
    const q = CloseSchedule.quantum;
    var schedule: CloseSchedule = .{};
    schedule.dispatch(0);
    _ = schedule.sweepTime(1);
    schedule.finish(0);
    const at = try Time.tick(9).next();
    var encoded: [16]u8 = undefined;
    std.mem.writeInt(u128, &encoded, @backingInt(at), .big);

    // Lose leadership on the first attempt. Accept the same decision
    // after handoff, then deduplicate it after a successful visit.
    for ([_]u64{ 1, q, 2 * q }, 0..) |now, n| {
        schedule.committed("docs", 1, encoded, 12);
        if (n != 0) try std.testing.expect(!schedule.due(now - 1));
        try std.testing.expect(schedule.due(now));
        schedule.dispatch(now);
        _ = schedule.sweepTime(12);
        try std.testing.expectEqual(n != 2, schedule.includes("docs"));
        if (n == 0) schedule.lostOwner("docs");
        if (n == 1) for ([_]bool{ false, true }) |mounted| {
            try std.testing.expectEqual(@as(?Time, at), schedule.target("docs", mounted).decision);
        };
        schedule.finish(now);
    }
}

fn checkPrepareWindows(seed: visibility.Progress, mounted: bool) !void {
    const period = PrepareWindow.period;
    const start = 3 * period;
    const step = CloseSchedule.quantum;
    try std.testing.expectEqual(0, PrepareWindow.physical(0));
    try std.testing.expectEqual(2, PrepareWindow.physical(2));
    try std.testing.expectEqual(start - period, PrepareWindow.physical(start - 1));
    try std.testing.expectEqual(start, PrepareWindow.physical(start));
    try std.testing.expectEqual(start, PrepareWindow.physical(start + 1));

    var schedule: CloseSchedule = .{};
    schedule.dispatch(0);
    _ = schedule.sweepTime(start - 1);
    schedule.finish(0);
    var ranges: [16]visibility.Progress = @splat(seed);
    const job: CloseSchedule.Visit = .{ .table = "docs", .table_id = 9, .group = 7, .catalog_until = period, .started_ns = step };
    // Four hot participants replace one batch. Simulate a full close
    // dispatch against the twelve idle owners, then another decision
    // after those owners have already been pinned by a new reader.
    for (0..3) |round| {
        const now = (round + 2) * step;
        const sample = start + now;
        const vote = try ranges[0].propose(PrepareWindow.physical(sample), Time.tick(0));
        const at = vote.proposed;
        try std.testing.expectEqual(@backingInt(Time.tick(start)) + round, @backingInt(at));
        for (ranges[0..4]) |*hot| {
            hot.last = at;
            hot.closed = at;
        }
        var encoded: [16]u8 = undefined;
        std.mem.writeInt(u128, &encoded, @backingInt(at), .big);
        schedule.committed("docs", job.table_id, encoded, sample);
        schedule.dispatch(now);
        _ = schedule.sweepTime(sample);
        // A route owned by a different replica is visited first in catalog
        // order. It must not turn all subsequent idle siblings into one
        // proposal per decision. Retain no credit for the next dispatch.
        const before_loss = schedule.target("docs", mounted);
        schedule.lostOwner("docs");
        const exact = schedule.target("docs", mounted);
        try std.testing.expectEqual(before_loss.idle_limit, exact.idle_limit);
        try std.testing.expectEqual(0, schedule.visited[CloseSchedule.slot("docs")]);
        const ordered = job.orderedTarget(exact, null);
        try std.testing.expectEqual(@as(?Time, at), ordered.decision);
        try std.testing.expectEqual(@as(?Time, at), try exact.through(seed));
        var retry = job;
        retry.attempt = 1;
        try std.testing.expectEqual(@as(?Time, at), try retry.orderedTarget(exact, null).through(seed));
        var accepted: usize = 0;
        for (&ranges) |*owner| {
            if (try ordered.through(owner.*)) |through| {
                try std.testing.expect(@backingInt(through) < @backingInt(Time.tick(sample)));
                owner.closed = through;
                accepted += 1;
            }
            try std.testing.expect(@backingInt(owner.closed) >= @backingInt(at));
        }
        try std.testing.expectEqual(@as(usize, if (round == 0) 12 else 0), accepted);
        try std.testing.expectEqual(@backingInt(at), schedule.attempted[CloseSchedule.slot("docs")].load(.acquire));
        schedule.finish(now);
    }

    // The fast idle owner joins the next write. The slow owner can
    // cover its vote even with its physical clock stopped at start.
    const fast = ranges[6];
    const rotated = try fast.propose(PrepareWindow.physical(start + 8 * step), Time.tick(0));
    try std.testing.expectEqual(try fast.closed.next(), rotated.proposed);
    const slow: CloseSchedule.Target = .{ .physical_ns = start, .decision = rotated.proposed };
    try std.testing.expectEqual(@as(?Time, rotated.proposed), try slow.through(ranges[7]));
    try std.testing.expect(PrepareWindow.idleLimit(rotated.proposed, start + step) == null);
    const base = @backingInt(Time.tick(start));
    const ceiling: Time = @fromBackingInt(base + 65_535);
    try std.testing.expectEqual(ceiling, fast.closed);
    try std.testing.expectEqual(@as(?Time, ceiling), PrepareWindow.idleLimit(@fromBackingInt(base + 65_534), start + step));
    for ([_]u64{ 65_535, 65_536, 65_537, 131_071, 131_072, std.math.maxInt(u64) }) |counter|
        try std.testing.expect(PrepareWindow.idleLimit(@fromBackingInt(base + counter), start + step) == null);
    // Once a formerly idle voter takes over, the other owners may
    // follow the decision but cannot reserve another block of counters.
    var previous = ceiling;
    for (ranges[7..]) |owner| {
        const vote = (try owner.propose(start, previous)).proposed;
        try std.testing.expectEqual(try previous.next(), vote);
        try std.testing.expect(PrepareWindow.idleLimit(vote, start + step) == null);
        previous = vote;
    }
    try std.testing.expect(PrepareWindow.idleLimit(Time.tick(start), start) == null);
    const dependency = Time.tick(start + period);
    try std.testing.expectEqual(try dependency.next(), (try fast.propose(start, dependency)).proposed);
    try std.testing.expectError(error.ClockExhausted, fast.propose(start, @fromBackingInt(std.math.maxInt(u128) - 1)));
}

fn checkDecisionSchedule(progress: visibility.Progress) !void {
    try checkVisitCreditAfterOwnerLoss();
    for ([_]bool{ false, true }) |mounted| {
        try checkPrepareWindows(progress, mounted);
        try checkStationaryClose(progress, mounted);
        try checkPendingVisits(progress, mounted, false);
        try checkPendingVisits(progress, mounted, true);
    }
    try checkDecisionSpacing();
    try checkCloseRounds();
    try checkBusyClose(progress);
    const quantum = CloseSchedule.quantum;
    var schedule: CloseSchedule = .{};
    schedule.dispatch(0);
    _ = schedule.sweepTime(3 * quantum + 1);
    const periodic = schedule.target("docs", true);
    try std.testing.expectEqual(3 * quantum, periodic.physical_ns);
    try std.testing.expect(periodic.decision == null);
    schedule.finish(0);

    // The first decision can run before the clock-driven sweep. Coalesce
    // its deliveries, including an earlier vote arriving afterwards.
    const at = try Time.tick(9).next();
    var encoded: [16]u8 = undefined;
    std.mem.writeInt(u128, &encoded, @backingInt(at), .big);
    schedule.committed("docs", 1, encoded, 8);
    var prior: [16]u8 = undefined;
    std.mem.writeInt(u128, &prior, @backingInt(Time.tick(9)), .big);
    schedule.committed("docs", 1, prior, 8);
    try std.testing.expectEqual(1, schedule.pendingSlots());
    try std.testing.expect(schedule.due(1));
    schedule.dispatch(1);
    _ = schedule.sweepTime(8);
    const behind = schedule.target("docs", false);
    try std.testing.expectEqual(@as(?Time, at), behind.decision);
    try std.testing.expectError(error.StatementClockBehind, behind.through(progress));
    schedule.retry("docs", behind);
    schedule.finish(1);

    // Duplicates and failed probes do not create an immediate retry loop.
    schedule.committed("docs", 1, encoded, 8);
    try std.testing.expect(!schedule.due(2));
    try std.testing.expect(schedule.due(quantum + 1));
    schedule.dispatch(quantum + 1);
    _ = schedule.sweepTime(19);
    for ([_]bool{ false, true }) |mounted| {
        const goal = schedule.target("docs", mounted);
        try std.testing.expectEqual(@as(?Time, at), try goal.through(progress));
        var covered = progress;
        covered.closed = at;
        try std.testing.expect(try goal.through(covered) == null);
    }
    // A higher decision while the old sweep is running gets the next
    // turn. A failed visit carries the old target and cannot lower it.
    std.mem.writeInt(u128, &encoded, @backingInt(Time.tick(12)), .big);
    schedule.committed("docs", 1, encoded, 12);
    schedule.retry("docs", schedule.target("docs", false));
    try std.testing.expect(!schedule.due(quantum + 2));
    schedule.finish(quantum + 2);
    const next = quantum + 1 + CloseSchedule.minimum_spacing;
    try std.testing.expect(!schedule.due(quantum + 3));
    try std.testing.expectEqual(next, schedule.nextNotice(quantum + 3, 2 * quantum));
    try std.testing.expectEqual(next - 1, schedule.nextNotice(quantum + 3, next - 1));
    // No further publisher is required when a full control round wins
    // the first wait and runs across the end of the spacing interval.
    try std.testing.expectEqual(next, schedule.nextNotice(next - 1, next + quantum));
    try std.testing.expect(schedule.due(next));
    schedule.dispatch(next);
    _ = schedule.sweepTime(30);
    try std.testing.expectEqual(@as(?Time, Time.tick(12)), schedule.target("docs", false).decision);
    schedule.finish(next);
    try std.testing.expectEqual(3 * quantum, schedule.nextNotice(next, 3 * quantum));

    // The sampled wall clock covers the earlier exact decision.
    schedule.committed("docs", 1, encoded, 4 * quantum);
    schedule.changed("docs");
    schedule.dispatch(3 * quantum);
    _ = schedule.sweepTime(4 * quantum + 1);
    const full = schedule.target("docs", true);
    try std.testing.expect(full.decision == null);
    schedule.retry("docs", full);
    schedule.finish(3 * quantum);
    schedule.dispatch(4 * quantum);
    _ = schedule.sweepTime(5 * quantum);
    try std.testing.expectEqual(@as(?Time, Time.tick(4 * quantum)), schedule.target("docs", true).decision);
    schedule.finish(4 * quantum);
    try std.testing.expect(schedule.due(std.time.ns_per_s));

    // A mixed server can visit a mounted group and a Raft group in one
    // periodic pass. The mounted clock rounds down below this commit.
    const at_ns = 15 * quantum + quantum / 2;
    std.mem.writeInt(u128, &encoded, @backingInt(Time.tick(at_ns)), .big);
    schedule.changed("docs");
    schedule.committed("docs", 1, encoded, at_ns + 1);
    schedule.dispatch(std.time.ns_per_s);
    _ = schedule.sweepTime(at_ns + 1);
    const mounted = schedule.target("docs", true);
    try std.testing.expectEqual(@as(?Time, Time.tick(at_ns)), mounted.decision);
    try std.testing.expectEqual(@as(?Time, Time.tick(at_ns)), (try mounted.through(progress)));
    const raft = schedule.target("docs", false);
    try std.testing.expect(raft.decision == null);
    try std.testing.expectEqual(at_ns + 1, raft.physical_ns);
    schedule.finish(std.time.ns_per_s);
    schedule.dispatch(2 * std.time.ns_per_s);
    _ = schedule.sweepTime(at_ns + 1);
    // A previous local append might have been overwritten. Revalidate
    // the same goal on the next periodic pass until the rounded clock
    // covers it. An already covered voter suppresses a duplicate close.
    const recovered = schedule.target("docs", true);
    try std.testing.expectEqual(@as(?Time, Time.tick(at_ns)), recovered.decision);
    var caught_up = progress;
    caught_up.closed = Time.tick(at_ns);
    try std.testing.expect(try recovered.through(caught_up) == null);
    schedule.finish(2 * std.time.ns_per_s);

    std.mem.writeInt(u128, &encoded, @backingInt(Time.tick(at_ns + 9)), .big);
    schedule.committed("docs", 1, encoded, at_ns + 2);
    schedule.dispatch(3 * std.time.ns_per_s);
    _ = schedule.sweepTime(at_ns + 2);
    const idle = schedule.target("docs", false);
    try std.testing.expect(idle.decision == null);
    try std.testing.expectEqual(at_ns + 2, idle.physical_ns);
    try std.testing.expectEqual(0, schedule.pendingSlots());
    schedule.finish(3 * std.time.ns_per_s);
    try std.testing.expect(!schedule.due(3 * std.time.ns_per_s + quantum));
    schedule.dispatch(4 * std.time.ns_per_s);
    _ = schedule.sweepTime(at_ns + 10);
    try std.testing.expectEqual(@as(?Time, Time.tick(at_ns + 9)), schedule.target("docs", true).decision);
    try std.testing.expectEqual(at_ns + 10, schedule.target("docs", false).physical_ns);
}

fn checkLocalPeriodicTargets(fence: *const Fence, seed: visibility.Progress, mounted: bool) !void {
    const Table = struct {
        schedule: CloseSchedule = .{},
        owners: [16]visibility.Progress,
        closes: usize = 0,

        fn start(t: *@This(), now: u64, clock: u64) void {
            t.closes = 0;
            t.schedule.dispatch(now);
            _ = t.schedule.sweepTime(clock);
        }

        fn visit(t: *@This(), cut: *const Fence, i: usize, voter: bool, bounded: bool) !void {
            const plan = t.schedule.rangeVisit("docs", t.schedule.target("docs", voter), cut, i, t.owners.len);
            try std.testing.expectEqual(bounded, plan.bounded);
            const progress = &t.owners[i];
            plan.observe(&t.schedule, "docs", progress.*);
            if (try plan.target.through(progress.*)) |through| {
                t.closes += 1;
                progress.closed = through;
            }
        }
    };
    const period = std.time.ns_per_s;
    const quantum = CloseSchedule.quantum;
    var table = Table{ .owners = @splat(seed) };
    var now: u64 = 0;
    var clock: u64 = 2 * period + quantum / 3;
    table.start(now, clock);
    for (0..16) |i| try table.visit(fence, i, mounted, false);
    try std.testing.expectEqual(16, table.closes);
    table.schedule.finish(now);

    // Cross several periodic boundaries. Four participants close at commit.
    // Only the twelve idle ranges need a proposal, even when the sample is
    // much later than the announced decision.
    for (0..4) |_| {
        const at = try Time.tick(clock + quantum).next();
        for (table.owners[0..4]) |*owner| {
            owner.last = at;
            owner.closed = at;
        }
        var encoded: [16]u8 = undefined;
        std.mem.writeInt(u128, &encoded, @backingInt(at), .big);
        table.schedule.committed("docs", 1, encoded, clock + quantum);
        now += period;
        clock += period;
        table.start(now, clock);
        for (0..16) |i| try table.visit(fence, i, mounted, true);
        try std.testing.expectEqual(12, table.closes);
        for (table.owners) |owner| try std.testing.expectEqual(at, owner.closed);
        table.schedule.finish(now);
    }
    now += period;
    clock += period;
    table.start(now, clock);
    for (0..16) |i| try table.visit(fence, i, mounted, true);
    try std.testing.expectEqual(0, table.closes);
    table.schedule.finish(now);

    // The coordinator commits before the followers. Sweep the exact
    // decision as soon as it arrives, while three followers still have
    // only a vote. Their delivery can finish while idle siblings advance.
    {
        var dispatch = table;
        var reorder: CloseSchedule.Retries = .{};
        const vote = Time.tick(clock + quantum);
        const at = try vote.next();
        for (dispatch.owners[0..4]) |*participant| participant.last = vote;
        dispatch.owners[0].closed = at;
        dispatch.owners[0].last = at;
        var encoded: [16]u8 = undefined;
        std.mem.writeInt(u128, &encoded, @backingInt(at), .big);
        dispatch.schedule.committed("docs", 1, encoded, clock + quantum);
        const started = now + quantum;
        dispatch.start(started, clock + quantum);
        const exact = dispatch.schedule.target("docs", mounted);
        try std.testing.expectEqual(@as(?Time, at), exact.decision);
        try std.testing.expect(!exact.sample_last);
        for (dispatch.owners, 0..) |owner, i| {
            const job: CloseSchedule.Visit = .{ .table = "docs", .table_id = 1, .group = i + 1, .catalog_until = started + quantum, .started_ns = started };
            const target = job.orderedTarget(exact, null);
            if (i > 0 and i < 4) {
                try std.testing.expectError(error.StatementCloseAfterSiblings, target.through(owner));
                reorder.behindSiblings(job, exact, started);
            } else {
                try dispatch.visit(fence, i, mounted, false);
            }
        }
        try std.testing.expectEqual(12, dispatch.closes);
        try std.testing.expectEqual(3, reorder.count);
        for (1..4) |i| {
            const job = reorder.pop();
            try std.testing.expectEqual(i + 1, job.group);
            try std.testing.expectEqual(started + quantum, job.catalog_until);
            try std.testing.expectEqual(started, job.started_ns);
            try std.testing.expectEqual(0, job.attempt);
            const next = job.orderedTarget(exact, null);
            // An abort or delayed delivery leaves the vote behind. It
            // cannot suppress this ordinary close or cause another yield.
            try std.testing.expectEqual(@as(?Time, at), try next.through(dispatch.owners[i]));
            dispatch.owners[i].last = at;
            dispatch.owners[i].closed = at;
            try std.testing.expect(try next.through(dispatch.owners[i]) == null);
        }
        for (dispatch.owners) |owner| try std.testing.expectEqual(at, owner.closed);
        dispatch.schedule.finish(started);
    }

    // Only the last owner missed the previous decision. A busy proposal
    // followed by a failed preflight must not advance all sixteen owners.
    // If *all* preflights failed there is no planned target to credit.
    for ([_]bool{ false, true }) |planned| {
        var busy = table;
        busy.owners[15] = seed;
        const due = now + period;
        const sample = clock + period;
        busy.start(due, sample);
        for (0..15) |i| try busy.visit(fence, i, mounted, true);
        const goal = busy.schedule.target("docs", mounted);
        try std.testing.expect(goal.decision == null);
        var job = CloseSchedule.Visit{ .table = "docs", .table_id = 1, .group = 16, .catalog_until = due + quantum, .started_ns = due };
        var queue: CloseSchedule.Retries = .{};
        var retry_target = job.retryTarget(goal);
        try std.testing.expect(retry_target == null);
        if (planned) {
            const plan = busy.schedule.rangeVisit("docs", goal, fence, 15, 16);
            try std.testing.expect(plan.bounded);
            plan.observe(&busy.schedule, "docs", busy.owners[15]);
            retry_target = plan.target;
        }
        try std.testing.expect(try queue.busy(&busy.schedule, job, retry_target, error.StorageBusy, due, due + quantum));
        while (queue.count > 0) {
            job = queue.pop();
            _ = try queue.busy(&busy.schedule, job, job.retryTarget(goal), error.ReadUnavailable, job.ready_ns, due + quantum);
        }
        busy.schedule.finish(due + CloseSchedule.minimum_spacing);
        try std.testing.expect(!busy.schedule.due(due + quantum - 1));
        var promoted = busy.schedule;
        var encoded: [16]u8 = undefined;
        std.mem.writeInt(u128, &encoded, @backingInt(Time.tick(clock + quantum)), .big);
        promoted.committed("docs", 1, encoded, sample);
        try std.testing.expect(promoted.due(due + CloseSchedule.minimum_spacing));
        promoted.dispatch(due + CloseSchedule.minimum_spacing);
        _ = promoted.sweepTime(sample);
        try std.testing.expectEqual(@as(?Time, Time.tick(clock + quantum)), promoted.target("docs", mounted).decision);
        // Without a new decision, an unvisited owner still gets ordinary
        // wall repair. A validated exact retry only repairs that one owner.
        busy.start(due + quantum, sample + quantum);
        try std.testing.expectEqual(if (retry_target) |t| t.decision else null, busy.schedule.target("docs", mounted).decision);
        for (0..16) |i| try busy.visit(fence, i, mounted, false);
        try std.testing.expectEqual(@as(usize, if (planned) 1 else 16), busy.closes);
        busy.schedule.finish(due + quantum);
    }

    // No notification. The last owner has advanced below the rounded tick,
    // as can happen after a split. Earlier owners still owe its assignment.
    const lost = try Time.tick(clock + quantum).next();
    table.owners[15].last = lost;
    table.owners[15].closed = lost;
    now += period;
    clock += period;
    table.start(now, clock);
    for (0..16) |i| try table.visit(fence, i, mounted, true);
    try std.testing.expectEqual(1, table.schedule.pendingSlots());
    table.schedule.finish(now);
    table.start(now + quantum, clock + quantum);
    try std.testing.expectEqual(@as(?Time, lost), table.schedule.target("docs", mounted).decision);
    for (0..16) |i| try table.visit(fence, i, mounted, false);
    try std.testing.expectEqual(15, table.closes);
    table.schedule.finish(now + quantum);

    // An owner disappeared or changed leader before observation. A second
    // observation of the same ordinal cannot replace a missing owner.
    now += period;
    clock += period;
    table.start(now, clock);
    const remote_at = Time.tick(clock - quantum);
    table.owners[15].closed = remote_at;
    table.owners[15].last = remote_at;
    for (0..16) |i| try table.visit(fence, if (i == 15) 0 else i, mounted, true);
    table.schedule.finish(now);
    try std.testing.expect(table.schedule.due(now + quantum));
    table.start(now + quantum, clock + quantum);
    for (0..15) |i| {
        try table.visit(fence, i, mounted, false);
        try std.testing.expect(@backingInt(table.owners[i].closed) >= @backingInt(remote_at));
    }
    table.schedule.finish(now + quantum);
    try std.testing.expectEqual(0, table.schedule.pendingSlots());
    now += period;
    clock += period;
    table.start(now, clock);
    for (0..16) |i| try table.visit(fence, i, mounted, false);
    try std.testing.expectEqual(16, table.closes);
    table.schedule.finish(now);

    // A proposal after the mounted clock tick narrows just the Raft
    // visits. An even newer assignment on the final range must wake the
    // earlier owners regardless of which protocol serves that range.
    for ([_]bool{ false, true }) |last_mounted| {
        var mixed = table;
        const sample = clock + period;
        const notified = Time.tick(sample - quantum / 6);
        const missed = Time.tick(sample - quantum / 12);
        var decision: [16]u8 = undefined;
        std.mem.writeInt(u128, &decision, @backingInt(notified), .big);
        mixed.schedule.committed("docs", 1, decision, sample);
        mixed.owners[15].last = missed;
        mixed.owners[15].closed = missed;
        mixed.start(now + period, sample);
        // Don't demote a new decision delivered mid-sweep to the retry lane.
        std.mem.writeInt(u128, &decision, @backingInt(missed), .big);
        mixed.schedule.committed("docs", 1, decision, sample);
        for (0..16) |i| {
            const voter = if (i == 15) last_mounted else !last_mounted;
            try mixed.visit(fence, i, voter, !voter);
        }
        mixed.schedule.finish(now + period);
        const next = now + period + CloseSchedule.minimum_spacing;
        try std.testing.expect(!mixed.schedule.due(next - 1));
        try std.testing.expect(mixed.schedule.due(next));
        mixed.start(next, sample + CloseSchedule.minimum_spacing);
        try std.testing.expectEqual(@as(?Time, missed), mixed.schedule.target("docs", mounted).decision);
    }

    // Leadership changes after observing the last ordinal. Even though the
    // mask is full, the next visit must repair at the wall target. A node
    // that stays a follower must not keep waking at the early cadence.
    var handoff = table;
    const handoff_now = now + period;
    handoff.start(handoff_now, clock + period);
    for (0..16) |i| try handoff.visit(fence, i, mounted, true);
    handoff.schedule.lostOwner("docs");
    handoff.schedule.finish(handoff_now);
    try std.testing.expect(handoff.schedule.due(handoff_now + quantum));
    handoff.start(handoff_now + quantum, clock + period + quantum);
    try std.testing.expect(handoff.schedule.target("docs", mounted).decision == null);
    handoff.schedule.lostOwner("docs");
    handoff.schedule.finish(handoff_now + quantum);
    try std.testing.expect(!handoff.schedule.due(handoff_now + 2 * quantum));
    handoff.start(handoff_now + period, clock + 2 * period);
    for (0..16) |i| try handoff.visit(fence, i, mounted, false);
    handoff.schedule.finish(handoff_now + period);

    // Unknown row changes, rollback, a replacement topology, or a table
    // too large for the inline mask retain the existing clock sweep.
    const sampled = table;
    inline for (.{ .changed, .rollback, .split, .oversized, .restored, .realm, .group }) |reason| {
        table = sampled;
        var next = fence.*;
        if (reason == .changed) table.schedule.changed("docs");
        if (reason == .split) next.topology_epoch += 1;
        if (reason == .realm) next.metadata_incarnation.?[0] ^= 1;
        if (reason == .group) next.metadata_group_id += 1;
        if (reason == .restored) next.statement_timeline.?.lineage[0] ^= 1;
        table.start(now + period, if (reason == .rollback) clock - period else clock + period);
        const goal = table.schedule.target("docs", mounted);
        const plan = table.schedule.rangeVisit("docs", goal, &next, 0, if (reason == .oversized) 65 else 16);
        try std.testing.expect(!plan.bounded);
        try std.testing.expectEqualDeep(goal, plan.target);
    }
}

pub fn checkAdmission() !void { // idle close requires a stable activated leader caught up to commit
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
    var now = Admission.atRaftBarrier(2, timeline, proof, 13, true);
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, .{ .physical_ns = 9 }) == null);
    now = Admission.atRaftBarrier(2, timeline, proof, 12, true);
    try std.testing.expectEqual(Time.tick(9), (try eligibleThrough(&fence, proof, binding, progress, now, .{ .physical_ns = 9 })).?);
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, .{ .physical_ns = 7 }) == null);
    const voter: Proof = .{ .applied_index = 11, .quepaxa = .{
        .incarnation = realm,
        .configuration = 5,
        .mount_generation = 4,
        .prefix = @splat(9),
    } };
    const mounted = try Admission.atPrefix(2, timeline, voter);
    try checkLocalPeriodicTargets(&fence, progress, false);
    try checkLocalPeriodicTargets(&fence, progress, true);
    try checkDecisionSchedule(progress);
    const decision = try Time.tick(9).next();
    const target = CloseSchedule.Target{ .physical_ns = 15, .decision = decision };
    try std.testing.expectEqual(decision, (try eligibleThrough(&fence, proof, binding, progress, now, target)).?);
    try std.testing.expectEqual(decision, (try eligibleThrough(&fence, voter, binding, progress, mounted, target)).?);
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, mounted, target) == null);
    try std.testing.expect(try admitsProposal(&fence, voter, binding, progress, mounted));
    // A fresh mount serves its certified parent seal under the new
    // configuration until the first successor command commits.
    var inherited = voter;
    inherited.quepaxa.?.parent_seal = voter.applied_index;
    const successor_mount = try Admission.atPrefix(2, timeline, inherited);
    var sealed = progress;
    sealed.position.term -= 1;
    try std.testing.expectError(error.InvalidTimelinePosition, admitsProposal(&fence, inherited, binding, sealed, successor_mount));
    try std.testing.expect(!try admitsProposal(&fence, inherited, binding, sealed, mounted));
    try std.testing.expectError(error.InvalidTimelinePosition, admitsProposal(&fence, voter, binding, sealed, mounted));
    try std.testing.expectError(error.InvalidTimelinePosition, admitsProposal(&fence, inherited, binding, progress, successor_mount));
    // A seal itself carries no statement. Only this local proof may
    // admit the previous statement as the predecessor at the seal.
    sealed.position.index -= 1;
    try std.testing.expectError(error.InvalidTimelinePosition, admitsProposal(&fence, inherited, binding, sealed, successor_mount));
    inherited.local_statement = .{ .term = sealed.position.term, .index = sealed.position.index, .through = inherited.applied_index };
    const across_seal = try Admission.atPrefix(2, timeline, inherited);
    try std.testing.expect(try admitsProposal(&fence, inherited, binding, sealed, across_seal));
    try std.testing.expect(!try admitsProposal(&fence, inherited, binding, sealed, successor_mount));
    sealed.position.index -= 1;
    try std.testing.expectError(error.InvalidTimelinePosition, admitsProposal(&fence, inherited, binding, sealed, across_seal));
    inherited.applied_index += 1;
    try std.testing.expectError(error.InvalidTimelinePosition, Admission.atPrefix(2, timeline, inherited));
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
    try std.testing.expectError(error.NotLeader, eligibleThrough(&fence, proof, binding, progress, now, .{ .physical_ns = 9 }));
    now.mount = 7;
    now.activation = try Timeline.derive(realm, 1, 4);
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, .{ .physical_ns = 9 }) == null);
    now.activation = timeline;
    progress.owner.incarnation[0] ^= 1;
    try std.testing.expectError(error.InvalidTimelineOwner, eligibleThrough(&fence, proof, binding, progress, now, .{ .physical_ns = 9 }));
    fence.statement_timeline = null;
    try std.testing.expect(try eligibleThrough(&fence, proof, binding, progress, now, .{ .physical_ns = 9 }) == null);
}
