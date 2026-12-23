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

//! Hot-standby failover handoff under a Kubernetes Lease, on virtual clocks.
//!
//! Production code executed: `kubernetes_lease_watchdog.Watchdog.observe` /
//! `noteAPIFailure` / `persistFence` for the old primary and the candidate,
//! `public_gate_state.State` for both public gates (authority deadline read
//! through an injected monotonic clock), the process `MutationBarrier`, the
//! hot-standby `Primary` (append, slots, `evaluateDurability`), two `Standby`
//! receivers, `fencing.Store.acquirePromotionFence`, and `Standby.promote`.
//!
//! The driver plays the parts that need a live DataServer, HTTP client, or
//! Kubernetes: the Lease service and operator (renew, transfer, isolation
//! wait, LSN scrape, promotion), the HTTP boundary of
//! `RuntimeLeaseWatchdog.poll` (a GET snapshot, at most one tick of response
//! latency, or an API failure), `RuntimeLeaseWatchdog.applyDecision`, and the
//! commit order of mutation_commit.zig / commit_integration.zig (shared
//! barrier + gate check, HA append, barrier release, sync durability, final
//! gate recheck). Those owners are not executed here.
//!
//! Time is discrete: one tick is one second. Realtime samples sit 999 ms into
//! a tick and the old primary's realtime clock lags by `skew_ticks`; renewals
//! within one tick are ordered by millisecond. With tracing enabled
//! (`initWithContext`), every protocol step writes one NDJSON event for
//! `TraceAntflyHAFailoverHandoff` (zig/specs/tla/storage/hot_standby). Tracing
//! only writes to the caller's writer; it never changes the history.

const std = @import("std");
const vopr = @import("vopr");
const hot_standby = @import("../storage/hot_standby/mod.zig");
const storage_io = @import("antfly_local_sources").storage_lsm_backend_storage_io;
const wal_mod = @import("antfly_local_sources").storage_wal;

const lease_watchdog = hot_standby.kubernetes_lease_watchdog;
const gate_mod = hot_standby.public_gate_state;
const primary_mod = hot_standby.primary;
const standby_mod = hot_standby.standby;
const fencing = hot_standby.fencing;
const replication_log = hot_standby.replication_log;
const replication_record = hot_standby.replication_record;
const MutationBarrier = hot_standby.mutation_barrier.MutationBarrier;
const Allocator = std.mem.Allocator;

// Bounds shared with TraceAntflyHAFailoverHandoff.cfgs (keep in sync).
const tick_ns: u64 = std.time.ns_per_s;
const grace_ticks: u64 = 2;
const lease_duration_ticks: u64 = 3;
const response_latency_ticks: u64 = 1;
const skew_ticks: u64 = 1;
const max_writes: u64 = 3;
const sync_required: usize = 2;

const action_budget: u64 = 40;
pub const transition_budget: u64 = action_budget + 1;
const max_renewals_per_tick: u64 = 3;
const realtime_base_s: u64 = 1_784_116_800; // 2026-07-15T12:00:00Z
const monotonic_base_ticks: u64 = 1_000;
const sample_offset_ns: u64 = 999 * std.time.ns_per_ms;
const topology_id = "handoff-topology";
const cand_slot = "standby-cand";
const other_slot = "standby-other";
const sync_names = [_][]const u8{ cand_slot, other_slot };

const paths = struct {
    const primary_log: [:0]const u8 = "/handoff/old/log";
    const primary_slots: [:0]const u8 = "/handoff/old/slots";
    const old_sentinel: [:0]const u8 = "/handoff/old/lease-fenced";
    const cand_log: [:0]const u8 = "/handoff/cand/log";
    const cand_progress: [:0]const u8 = "/handoff/cand/progress";
    const cand_fence: [:0]const u8 = "/handoff/cand/fence";
    const cand_primary_log: [:0]const u8 = "/handoff/cand/primary-log";
    const cand_primary_slots: [:0]const u8 = "/handoff/cand/primary-slots";
    const cand_sentinel: [:0]const u8 = "/handoff/cand/lease-fenced";
    const other_log: [:0]const u8 = "/handoff/other/log";
    const other_progress: [:0]const u8 = "/handoff/other/progress";
};

// public_gate_state.State reads its authority clock through a context-free
// function pointer. Each world republishes its virtual monotonic time here
// before any gate call, so worlds on different threads never interfere.
threadlocal var sim_monotonic_ns: u64 = 0;
fn simMonotonicNow() u64 {
    return sim_monotonic_ns;
}

fn monotonicNs(tick: u64) u64 {
    return (monotonic_base_ticks + tick) * tick_ns;
}

fn realtimeNs(tick: u64, lag_ticks: u64) u64 {
    return (realtime_base_s + tick - lag_ticks) * tick_ns + sample_offset_ns;
}

fn remainingTicks(deadline_ns: u64, now_ns: u64) u64 {
    if (deadline_ns <= now_ns) return 0;
    return std.math.divCeil(u64, deadline_ns - now_ns, tick_ns) catch unreachable;
}

fn transitionId(comptime scenario_name: []const u8, comptime action: []const u8) u64 {
    return vopr.id.stable("transition", scenario_name ++ "." ++ action);
}

fn propertyId(comptime scenario_name: []const u8, comptime property: []const u8) u64 {
    return vopr.id.stable("property", scenario_name ++ "." ++ property);
}

const NoopApplier = struct {
    applied: u64 = 0,
    fn apply(ctx: *anyopaque, _: replication_record.RecordView) !void {
        const self: *NoopApplier = @ptrCast(@alignCast(ctx));
        self.applied += 1;
    }
};

/// The Colony controller promotes `operator_wait` ticks after the transfer.
/// The model's timing assumption needs grace + response latency
/// (`Scenario`); `ColonyWaitScenario` waits exactly grace, as
/// ha_physical_fence.go haPhysicalIsolationWatchdogBarrierElapsed does
/// (lead 1 in the model report).
pub const Scenario = HandoffScenario("ha-lease-handoff", grace_ticks + response_latency_ticks);
pub const ColonyWaitScenario = HandoffScenario("ha-lease-handoff-colony-wait", grace_ticks);

fn HandoffScenario(comptime scenario_name: []const u8, comptime operator_wait: u64) type {
    return struct {
        pub const name: []const u8 = scenario_name;
        pub const version: u32 = 1;

        const no_split_brain_id = propertyId(name, "no_split_brain_writable");
        const no_late_ack_id = propertyId(name, "no_old_primary_ack_after_promotion_allowed");
        const promoted_has_acked_id = propertyId(name, "promoted_has_all_sync_acked_writes");
        const pinned_consistent_id = propertyId(name, "pinned_check_matches_gate");
        const no_stale_commit_id = propertyId(name, "no_stale_generation_commit");
        pub const properties = &[_]vopr.property.Declaration{
            .{ .id = no_split_brain_id, .name = name ++ ".no_split_brain_writable", .kind = .always },
            .{ .id = no_late_ack_id, .name = name ++ ".no_old_primary_ack_after_promotion_allowed", .kind = .always },
            .{ .id = promoted_has_acked_id, .name = name ++ ".promoted_has_all_sync_acked_writes", .kind = .always },
            .{ .id = pinned_consistent_id, .name = name ++ ".pinned_check_matches_gate", .kind = .always },
            .{ .id = no_stale_commit_id, .name = name ++ ".no_stale_generation_commit", .kind = .always },
        };

        const tick_id = transitionId(name, "clock_tick");
        const renew_id = transitionId(name, "lease_renew");
        const transfer_id = transitionId(name, "lease_transfer");
        const scrape_id = transitionId(name, "operator_scrape_primary_lsn");
        const promote_id = transitionId(name, "operator_promote");
        const old_fetch_id = transitionId(name, "old_watchdog_fetch");
        const old_process_id = transitionId(name, "old_watchdog_process_response");
        const old_fetch_fail_id = transitionId(name, "old_watchdog_fetch_failed");
        const old_poll_fail_id = transitionId(name, "old_watchdog_poll_unreachable");
        const old_fence_id = transitionId(name, "old_apply_fence");
        const admit_id = transitionId(name, "old_write_admit");
        const append_id = transitionId(name, "old_write_append");
        const abort_admitted_id = transitionId(name, "old_write_abort_admitted");
        const ack_id = transitionId(name, "old_write_ack");
        const timeout_id = transitionId(name, "old_write_sync_timeout");
        const replicate_cand_id = transitionId(name, "replicate_cand");
        const replicate_other_id = transitionId(name, "replicate_other");
        const cand_observe_id = transitionId(name, "cand_watchdog_observe");
        const adopt_id = transitionId(name, "cand_publish_primary");
        const pin_id = transitionId(name, "cand_pinned_writer_pin");
        const pinned_check_id = transitionId(name, "cand_pinned_writer_check");
        const finish_id = transitionId(name, "finish");

        pub const TraceContext = struct { writer: *std.Io.Writer };

        const Holder = enum { old, cand };
        const WriterPhase = enum { idle, admitted, appended };
        const PinnedPhase = enum { idle, pinned, done };

        const State = struct {
            allocator: Allocator,
            vopr_io: vopr.vopr_io.VoprIo,
            storage: storage_io.IoStorage,
            wal_options: wal_mod.WalOptions,
            identity: standby_mod.Identity,
            primary: primary_mod.Primary,
            cand_primary: primary_mod.Primary,
            cand: standby_mod.Standby,
            other: standby_mod.Standby,
            fence_store: fencing.Store,
            receipt: ?fencing.Receipt = null,
            old_gate: gate_mod.State = .{},
            cand_gate: gate_mod.State = .{},
            barrier: MutationBarrier = .{},
            writer_lease: ?MutationBarrier.SharedLease = null,
            old_wd: lease_watchdog.Watchdog,
            cand_wd: lease_watchdog.Watchdog,
            now: u64 = 0,
            holder: Holder = .old,
            transitions: u64 = 1,
            renew_tick: u64 = 0,
            renew_sub_ms: u64 = 0,
            renewals_this_tick: u64 = 0,
            op_wait: u64 = 0,
            op_seen_lsn: u64 = 0,
            promoted: bool = false,
            cand_received_at_promotion: u64 = 0,
            adopted: bool = false,
            fetch_body: ?[]u8 = null,
            fetch_elapsed: u64 = 0,
            old_fence_published: bool = false,
            writer: WriterPhase = .idle,
            writer_lsn: u64 = 0,
            acked_max_lsn: u64 = 0,
            acks: u64 = 0,
            late_ack: bool = false,
            pinned: PinnedPhase = .idle,
            pinned_generation: u64 = 0,
            pinned_consistent: bool = true,
            stale_generation_commit: bool = false,
            split_brain: bool = false,
            actions: u64 = 0,
            finished: bool = false,
            trace: ?*std.Io.Writer = null,

            fn deinit(self: *State) void {
                if (self.writer_lease) |*lease| lease.release();
                self.writer_lease = null;
                if (self.fetch_body) |body| self.allocator.free(body);
                if (self.receipt) |receipt| fencing.freeReceipt(self.allocator, receipt);
                self.fence_store.close();
                self.other.close();
                self.cand.close();
                self.cand_primary.close();
                self.primary.close();
                self.vopr_io.deinit();
            }

            fn syncClock(self: *const State) void {
                sim_monotonic_ns = monotonicNs(self.now);
            }

            fn leaseRenewNs(self: *const State) u64 {
                return (realtime_base_s + self.renew_tick) * tick_ns + self.renew_sub_ms * std.time.ns_per_ms;
            }

            fn leaseAge(self: *const State) u64 {
                return self.now - self.renew_tick;
            }

            fn renew(self: *State) void {
                self.renew_tick = self.now;
                self.renew_sub_ms = self.renewals_this_tick;
                self.renewals_this_tick += 1;
            }

            fn candAuthorizedHolder(self: *const State) bool {
                return self.holder == .cand and self.cand_wd.authorized_once;
            }

            /// The Lease service is stable once it names the candidate: the
            /// candidate sees each renewal before the Lease expires (model
            /// StableLeaseService).
            fn stableLeaseService(self: *const State) bool {
                if (self.holder != .cand) return true;
                return self.cand_wd.last_renew_ns == self.leaseRenewNs() or self.leaseAge() + 1 < lease_duration_ticks;
            }

            fn tickEnabled(self: *const State) bool {
                if (self.fetch_body != null and self.fetch_elapsed >= response_latency_ticks) return false;
                return self.stableLeaseService();
            }

            fn promotionAllowed(self: *const State) bool {
                return self.holder == .cand and self.op_wait == 0;
            }

            fn durabilitySatisfied(self: *const State, lsn: u64) !bool {
                const decision = try self.primary.evaluateDurability(lsn, .{
                    .mode = .remote_write,
                    .selection = .any,
                    .required = sync_required,
                    .standby_names = &sync_names,
                });
                return decision.status == .satisfied;
            }

            fn leaseBody(self: *const State, buffer: []u8) ![]const u8 {
                const holder_name = holderName(self.holder);
                const boot_id = bootId(self.holder);
                return std.fmt.bufPrint(
                    buffer,
                    "{{\"metadata\":{{\"annotations\":{{\"antfly.io/ha-fence-topology-id\":\"" ++ topology_id ++
                        "\",\"antfly.io/ha-fence-process-boot-id\":\"{s}\"}}}},\"spec\":{{\"holderIdentity\":\"{s}\"," ++
                        "\"leaseDurationSeconds\":{d},\"renewTime\":\"2026-07-15T12:{d:0>2}:{d:0>2}.{d:0>3}Z\",\"leaseTransitions\":{d}}}}}",
                    .{ boot_id, holder_name, lease_duration_ticks, self.renew_tick / 60, self.renew_tick % 60, self.renew_sub_ms, self.transitions },
                );
            }

            fn emit(self: *const State, event_name: []const u8, node: []const u8, comptime fields: []const u8, args: anytype) !void {
                const writer = self.trace orelse return;
                try writer.print("{{\"tag\":\"antfly-trace\",\"event\":{{\"name\":\"{s}\",\"shardId\":\"{s}\",\"t\":{d}", .{ event_name, node, self.now });
                try writer.print(fields, args);
                try writer.writeAll("}}\n");
            }
        };

        pub const World = struct { state: *State };

        fn holderName(holder: Holder) []const u8 {
            return switch (holder) {
                .old => "old",
                .cand => "cand",
            };
        }

        fn bootId(holder: Holder) []const u8 {
            return switch (holder) {
                .old => "boot-old",
                .cand => "boot-cand",
            };
        }

        fn boolText(value: bool) []const u8 {
            return if (value) "true" else "false";
        }

        fn gateOpen(gate: *const gate_mod.State) bool {
            gate.checkWrite(null) catch return false;
            return true;
        }

        fn outcomeName(latched_before: bool, decision: lease_watchdog.Decision, reason: ?lease_watchdog.FenceReason) []const u8 {
            if (latched_before) return "latched";
            return switch (decision) {
                .fence => @tagName(reason orelse .persisted),
                else => @tagName(decision),
            };
        }

        fn watchdogConfig(node_id: []const u8, boot_id: []const u8, sentinel_path: []const u8) lease_watchdog.Config {
            return .{
                .scope = .{
                    .topology_id = topology_id,
                    .node_id = node_id,
                    .process_boot_id = boot_id,
                    .data_generation = "initial",
                },
                .grace_ns = grace_ticks * tick_ns,
                .sentinel_path = sentinel_path,
            };
        }

        pub fn init(allocator: Allocator) !World {
            return initWithContext(allocator, null);
        }

        pub fn initWithContext(allocator: Allocator, opaque_context: ?*anyopaque) !World {
            const state = try allocator.create(State);
            errdefer allocator.destroy(state);
            state.* = .{
                .allocator = allocator,
                .vopr_io = undefined,
                .storage = undefined,
                .wal_options = undefined,
                .identity = .{ .cluster_id = 100, .shard_id = 10, .table_id = 20, .timeline_id = 1, .epoch = 1 },
                .primary = undefined,
                .cand_primary = undefined,
                .cand = undefined,
                .other = undefined,
                .fence_store = undefined,
                .old_wd = try lease_watchdog.Watchdog.init(watchdogConfig("old", "boot-old", paths.old_sentinel), null, null),
                .cand_wd = try lease_watchdog.Watchdog.init(watchdogConfig("cand", "boot-cand", paths.cand_sentinel), null, null),
            };
            state.vopr_io = try vopr.vopr_io.VoprIo.init(.{ .file_allocator = allocator });
            errdefer state.vopr_io.deinit();
            state.storage = storage_io.IoStorage.init(state.vopr_io.io());
            state.wal_options = .{
                .backend = .lsm,
                .storage = state.storage.storage(),
                .clock = .{ .ctx = &state.vopr_io, .now_ns_fn = ioNow, .sleep_ns_fn = ioSleep },
            };
            const primary_options: primary_mod.OpenOptions = .{
                .replication_log_options = .{ .wal_options = state.wal_options },
                .slot_store_options = .{ .wal_options = state.wal_options },
            };
            const standby_options: standby_mod.OpenOptions = .{
                .receive_log_options = .{ .wal_options = state.wal_options },
                .progress_wal_options = state.wal_options,
            };
            state.primary = try primary_mod.Primary.open(allocator, paths.primary_log.ptr, paths.primary_slots.ptr, state.identity, primary_options);
            errdefer state.primary.close();
            try state.primary.createSlot(cand_slot, 0);
            try state.primary.createSlot(other_slot, 0);
            state.cand_primary = try primary_mod.Primary.open(allocator, paths.cand_primary_log.ptr, paths.cand_primary_slots.ptr, state.identity, primary_options);
            errdefer state.cand_primary.close();
            state.cand = try standby_mod.Standby.open(allocator, paths.cand_log.ptr, paths.cand_progress.ptr, state.identity, standby_options);
            errdefer state.cand.close();
            state.other = try standby_mod.Standby.open(allocator, paths.other_log.ptr, paths.other_progress.ptr, state.identity, standby_options);
            errdefer state.other.close();
            state.fence_store = try fencing.Store.open(allocator, paths.cand_fence.ptr, .{ .wal_options = state.wal_options });
            errdefer state.fence_store.close();

            state.old_gate.monotonic_now_fn = simMonotonicNow;
            state.cand_gate.monotonic_now_fn = simMonotonicNow;
            state.syncClock();

            // Model Init: the old primary already holds authority from a fresh
            // renewal. A new watchdog process first records a baseline, then a
            // strictly newer renewal authorizes it (Watchdog.observe).
            var buffer: [512]u8 = undefined;
            state.renew();
            if (try state.old_wd.observe(allocator, try state.leaseBody(&buffer), realtimeNs(state.now, skew_ticks), monotonicNs(state.now)) != .pending_authority)
                return error.HandoffInitialBaselineUnexpected;
            state.renew();
            if (try state.old_wd.observe(allocator, try state.leaseBody(&buffer), realtimeNs(state.now, skew_ticks), monotonicNs(state.now)) != .authorized)
                return error.HandoffInitialAuthorityUnexpected;
            state.old_gate.configurePrimary(&state.primary, false);
            state.old_gate.requireExternalAuthority();
            state.old_gate.publishExternalAuthorityUntil(true, state.old_wd.local_deadline_ns);
            if (remainingTicks(state.old_wd.local_deadline_ns, monotonicNs(state.now)) != grace_ticks)
                return error.HandoffInitialDeadlineUnexpected;
            state.cand_gate.configureStandby(.{});
            state.cand_gate.requireExternalAuthority();

            if (opaque_context) |context_ptr| {
                const context: *TraceContext = @ptrCast(@alignCast(context_ptr));
                state.trace = context.writer;
            }
            return .{ .state = state };
        }

        pub fn deinit(world: *World, allocator: Allocator) void {
            world.state.deinit();
            allocator.destroy(world.state);
            world.* = undefined;
        }

        pub fn enumerate(world: *World, list: *vopr.transition.List, allocator: Allocator) !void {
            const state = world.state;
            if (state.finished) return;
            if (state.actions >= action_budget) return add(list, allocator, finish_id, name ++ ".finish", .quiescence);

            if (state.tickEnabled()) try add(list, allocator, tick_id, name ++ ".clock_tick", .scheduler);

            // Operator and Lease service.
            if (!state.candAuthorizedHolder() and state.renewals_this_tick < max_renewals_per_tick)
                try add(list, allocator, renew_id, name ++ ".lease_renew", .maintenance);
            if (state.holder == .old) try add(list, allocator, transfer_id, name ++ ".lease_transfer", .maintenance);
            if (state.holder == .old and state.op_seen_lsn != state.primary.lastLsn())
                try add(list, allocator, scrape_id, name ++ ".operator_scrape_primary_lsn", .maintenance);
            // fencing.Store rejects a zero promotion boundary, so a promotion
            // needs at least one record on the candidate.
            if (state.promotionAllowed() and !state.promoted and state.cand.currentProgress().received_lsn >= @max(@as(u64, 1), state.op_seen_lsn))
                try add(list, allocator, promote_id, name ++ ".operator_promote", .workload);

            // Old primary watchdog. A latched watchdog stops polling.
            if (state.fetch_body == null and !state.old_wd.latched) {
                try add(list, allocator, old_fetch_id, name ++ ".old_watchdog_fetch", .scheduler);
                try add(list, allocator, old_poll_fail_id, name ++ ".old_watchdog_poll_unreachable", .fault);
            }
            if (state.fetch_body != null) {
                try add(list, allocator, old_process_id, name ++ ".old_watchdog_process_response", .scheduler);
                try add(list, allocator, old_fetch_fail_id, name ++ ".old_watchdog_fetch_failed", .fault);
            }
            // applyDecision(.fence) waits for the exclusive mutation barrier.
            if (state.old_wd.latched and !state.old_fence_published and state.writer_lease == null)
                try add(list, allocator, old_fence_id, name ++ ".old_apply_fence", .scheduler);

            // Old primary writer (one in flight).
            switch (state.writer) {
                .idle => if (state.primary.lastLsn() < max_writes) try add(list, allocator, admit_id, name ++ ".old_write_admit", .workload),
                .admitted => {
                    try add(list, allocator, append_id, name ++ ".old_write_append", .workload);
                    try add(list, allocator, abort_admitted_id, name ++ ".old_write_abort_admitted", .fault);
                },
                .appended => if (try state.durabilitySatisfied(state.writer_lsn))
                    try add(list, allocator, ack_id, name ++ ".old_write_ack", .workload)
                else
                    try add(list, allocator, timeout_id, name ++ ".old_write_sync_timeout", .fault),
            }

            // Replication from the old primary (a fenced primary still serves it).
            if (!state.promoted and state.cand.nextReceiveLsn() <= state.primary.lastLsn())
                try add(list, allocator, replicate_cand_id, name ++ ".replicate_cand", .scheduler);
            if (state.other.nextReceiveLsn() <= state.primary.lastLsn())
                try add(list, allocator, replicate_other_id, name ++ ".replicate_other", .scheduler);

            // Candidate watchdog and gate publication.
            if (!state.candAuthorizedHolder() and !state.cand_wd.latched)
                try add(list, allocator, cand_observe_id, name ++ ".cand_watchdog_observe", .scheduler);
            if (state.promoted and !state.adopted) {
                try add(list, allocator, adopt_id, name ++ ".cand_publish_primary", .workload);
                if (state.pinned == .idle) try add(list, allocator, pin_id, name ++ ".cand_pinned_writer_pin", .workload);
            }
            if (state.pinned == .pinned) try add(list, allocator, pinned_check_id, name ++ ".cand_pinned_writer_check", .workload);
        }

        pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, allocator: Allocator) !vopr.outcome.TransitionOutcome {
            const state = world.state;
            state.syncClock();
            if (selected.id == finish_id) {
                state.finished = true;
                return vopr.outcome.TransitionOutcome.targetReached(name ++ ".complete", state.actions);
            }
            state.actions += 1;

            if (selected.id == tick_id) {
                try tick(state);
            } else if (selected.id == renew_id) {
                state.renew();
                try state.emit("lease.renew", holderName(state.holder), "", .{});
            } else if (selected.id == transfer_id) {
                state.holder = .cand;
                state.transitions += 1;
                state.renew();
                state.op_wait = operator_wait;
                try state.emit("lease.transfer", "cand", ",\"transitions\":{d}", .{state.transitions});
            } else if (selected.id == scrape_id) {
                state.op_seen_lsn = state.primary.lastLsn();
                try state.emit("operator.primary_lsn", "old", ",\"lsn\":{d}", .{state.op_seen_lsn});
            } else if (selected.id == promote_id) {
                try promote(state);
            } else if (selected.id == old_fetch_id) {
                var buffer: [512]u8 = undefined;
                state.fetch_body = try state.allocator.dupe(u8, try state.leaseBody(&buffer));
                state.fetch_elapsed = 0;
                const fresh = state.leaseRenewNs() > state.old_wd.last_renew_ns;
                try state.emit("watchdog.fetch", "old", ",\"holder\":\"{s}\",\"fresh\":{s}", .{ holderName(state.holder), boolText(fresh) });
            } else if (selected.id == old_process_id) {
                const body = state.fetch_body.?;
                defer {
                    state.allocator.free(body);
                    state.fetch_body = null;
                }
                const latched_before = state.old_wd.latched;
                const decision = try state.old_wd.observe(state.allocator, body, realtimeNs(state.now, skew_ticks), monotonicNs(state.now));
                // RuntimeLeaseWatchdog.applyDecision(.authorized); .fence is the
                // separate old_apply_fence step (it waits for the barrier).
                if (decision == .authorized) state.old_gate.publishExternalAuthorityUntil(true, state.old_wd.local_deadline_ns);
                try state.emit("watchdog.decision", "old", ",\"outcome\":\"{s}\",\"deadline_rem\":{d}", .{
                    outcomeName(latched_before, decision, state.old_wd.fence_reason),
                    remainingTicks(state.old_wd.local_deadline_ns, monotonicNs(state.now)),
                });
            } else if (selected.id == old_fetch_fail_id) {
                state.allocator.free(state.fetch_body.?);
                state.fetch_body = null;
                const latched_before = state.old_wd.latched;
                const decision = state.old_wd.noteAPIFailure(monotonicNs(state.now));
                try state.emit("watchdog.fetch_failed", "old", ",\"outcome\":\"{s}\"", .{outcomeName(latched_before, decision, state.old_wd.fence_reason)});
            } else if (selected.id == old_poll_fail_id) {
                const latched_before = state.old_wd.latched;
                const decision = state.old_wd.noteAPIFailure(monotonicNs(state.now));
                try state.emit("watchdog.poll_failed", "old", ",\"outcome\":\"{s}\"", .{outcomeName(latched_before, decision, state.old_wd.fence_reason)});
            } else if (selected.id == old_fence_id) {
                var exclusive = state.barrier.tryAcquireExclusive() orelse return error.HandoffFenceBarrierBusy;
                defer exclusive.release();
                state.old_gate.publishExternalAuthority(false);
                state.old_gate.publishPrimaryFence(true);
                try state.old_wd.persistFence(state.allocator, state.vopr_io.io());
                state.old_fence_published = true;
                try state.emit("gate.fence_published", "old", "", .{});
            } else if (selected.id == admit_id) {
                // mutation_commit: shared barrier first, then the write gate.
                var lease = state.barrier.tryAcquireShared() orelse return error.HandoffMutationBarrierBusy;
                if (state.old_gate.checkWrite(null)) |_| {
                    state.writer_lease = lease;
                    state.writer = .admitted;
                    try state.emit("write.admit", "old", "", .{});
                } else |_| {
                    lease.release();
                    try state.emit("write.reject", "old", "", .{});
                }
            } else if (selected.id == append_id) {
                var payload: [8]u8 = undefined;
                std.mem.writeInt(u64, &payload, state.primary.lastLsn() + 1, .little);
                state.writer_lsn = try state.primary.append(.{ .payload = &payload });
                // The shared lease is released before the remote durability wait.
                state.writer_lease.?.release();
                state.writer_lease = null;
                state.writer = .appended;
                try state.emit("write.append", "old", ",\"lsn\":{d}", .{state.writer_lsn});
            } else if (selected.id == abort_admitted_id) {
                state.writer_lease.?.release();
                state.writer_lease = null;
                state.writer = .idle;
                try state.emit("write.abort", "old", ",\"stage\":\"admitted\"", .{});
            } else if (selected.id == ack_id) {
                // commit_integration.waitForDurabilityAndAuthority: durability has
                // passed (enumerate); the final gate recheck decides the ack.
                state.writer = .idle;
                if (state.old_gate.checkWrite(null)) |_| {
                    state.acks += 1;
                    state.acked_max_lsn = @max(state.acked_max_lsn, state.writer_lsn);
                    if (state.promotionAllowed()) state.late_ack = true;
                    try state.emit("write.ack", "old", ",\"lsn\":{d}", .{state.writer_lsn});
                } else |_| {
                    try state.emit("write.abort", "old", ",\"stage\":\"recheck\"", .{});
                }
            } else if (selected.id == timeout_id) {
                state.writer = .idle;
                try state.emit("write.abort", "old", ",\"stage\":\"timeout\"", .{});
            } else if (selected.id == replicate_cand_id) {
                try replicate(state, &state.cand, cand_slot, "cand");
            } else if (selected.id == replicate_other_id) {
                try replicate(state, &state.other, other_slot, "other");
            } else if (selected.id == cand_observe_id) {
                const decision = try candObserve(state);
                try state.emit("watchdog.decision", "cand", ",\"outcome\":\"{s}\",\"deadline_rem\":{d}", .{
                    outcomeName(false, decision, state.cand_wd.fence_reason),
                    remainingTicks(state.cand_wd.local_deadline_ns, monotonicNs(state.now)),
                });
            } else if (selected.id == adopt_id) {
                // DataServer.openPromotedPrimaryFromStandbyIfReady -> publishPrimary
                // (generation fetchAdd, then configurePrimary). One call, two events.
                state.cand_gate.publishPrimary(&state.cand_primary, false);
                state.adopted = true;
                try state.emit("gate.generation_bump", "cand", ",\"generation\":{d}", .{state.cand_gate.currentGeneration()});
                try state.emit("gate.role_published", "cand", ",\"role\":\"{s}\"", .{@tagName(state.cand_gate.currentRole())});
            } else if (selected.id == pin_id) {
                state.pinned_generation = state.cand_gate.currentGeneration();
                state.pinned = .pinned;
                try state.emit("gate.check", "cand", ",\"phase\":\"pin\",\"generation\":{d}", .{state.pinned_generation});
            } else if (selected.id == pinned_check_id) {
                try pinnedCheck(state);
            } else return error.UnknownHaLeaseHandoffTransition;

            try events.emitNamed(allocator, .domain, selected.name, state.now);
            return vopr.outcome.TransitionOutcome.applied();
        }

        fn tick(state: *State) !void {
            // Model StableLeaseService: renewals of an authorized candidate are
            // observed within grace, so its authority never lapses.
            if (state.candAuthorizedHolder()) {
                state.renew();
                const decision = try candObserve(state);
                try state.emit("lease.stable_renew", "cand", ",\"outcome\":\"{s}\"", .{outcomeName(false, decision, state.cand_wd.fence_reason)});
            }
            state.now += 1;
            state.renewals_this_tick = 0;
            state.op_wait -|= 1;
            if (state.fetch_body != null) state.fetch_elapsed += 1;
            try state.vopr_io.advance(tick_ns);
            state.syncClock();
            try state.emit("clock.tick", "", ",\"old_open\":{s},\"cand_open\":{s}", .{ boolText(gateOpen(&state.old_gate)), boolText(gateOpen(&state.cand_gate)) });
        }

        fn candObserve(state: *State) !lease_watchdog.Decision {
            var buffer: [512]u8 = undefined;
            const decision = try state.cand_wd.observe(state.allocator, try state.leaseBody(&buffer), realtimeNs(state.now, 0), monotonicNs(state.now));
            switch (decision) {
                .authorized => state.cand_gate.publishExternalAuthorityUntil(true, state.cand_wd.local_deadline_ns),
                .fence => {
                    state.cand_gate.publishExternalAuthority(false);
                    state.cand_gate.publishPrimaryFence(true);
                },
                .waiting, .observed, .pending_authority, .grace => {},
            }
            return decision;
        }

        fn promote(state: *State) !void {
            const progress = state.cand.currentProgress();
            const required = @max(@as(u64, 1), @max(state.op_seen_lsn, progress.applied_lsn));
            state.receipt = try state.fence_store.acquirePromotionFence(.{
                .identity = state.identity,
                .old_primary_id = "old",
                .promoted_node_id = "cand",
                .new_timeline_id = 2,
                .new_epoch = 2,
                .generation = state.transitions,
                .required_lsn = required,
                .observed_lsn = progress.applied_lsn,
                .reason = "lease-handoff",
            });
            _ = try state.cand.promote(state.receipt.?.promotionRequest());
            state.cand_gate.beginPromotion();
            state.promoted = true;
            state.cand_received_at_promotion = progress.received_lsn;
            try state.emit("operator.promote", "cand", ",\"required_lsn\":{d}", .{required});
        }

        fn replicate(state: *State, standby: *standby_mod.Standby, slot: []const u8, node: []const u8) !void {
            const entries = try state.primary.streamFrom(state.allocator, slot, standby.nextReceiveLsn());
            defer replication_log.freeEntries(state.allocator, entries);
            if (entries.len == 0) return error.NoHaRecordAvailable;
            _ = try standby.receive(entries[0].record);
            var applier = NoopApplier{};
            _ = try standby.applyAvailable(&applier, NoopApplier.apply);
            const progress = standby.currentProgress();
            try state.primary.standbyStatusUpdateWithSafeRead(slot, standby.identitySnapshot().timeline_id, progress.received_lsn, progress.applied_lsn, progress.safe_read_lsn);
            try state.emit("standby.receive", node, ",\"lsn\":{d}", .{progress.received_lsn});
        }

        fn pinnedCheck(state: *State) !void {
            // checkWriteWithHook is private and single-threaded here, so the
            // three checks are observed at one instant: the first check's inputs,
            // the role snapshot, and checkWrite's verdict.
            const first_check = state.cand_gate.externalAuthorityGranted() and
                state.pinned_generation == state.cand_gate.currentGeneration();
            const role = state.cand_gate.currentRole();
            const committed = if (state.cand_gate.checkWrite(state.pinned_generation)) |_| true else |_| false;
            state.pinned = .done;
            if (committed != (first_check and role == .primary)) state.pinned_consistent = false;
            if (committed and state.pinned_generation != state.cand_gate.currentGeneration()) state.stale_generation_commit = true;
            try state.emit("gate.check", "cand", ",\"phase\":\"check1\",\"pass\":{s}", .{boolText(first_check)});
            if (!first_check) return;
            try state.emit("gate.check", "cand", ",\"phase\":\"read_role\",\"role\":\"{s}\"", .{@tagName(role)});
            try state.emit("gate.check", "cand", ",\"phase\":\"decide\",\"committed\":{s}", .{boolText(committed)});
        }

        pub fn observe(world: *World, builder: *vopr.observation.Builder, allocator: Allocator) !void {
            const state = world.state;
            state.syncClock();
            try builder.addNamed(allocator, name ++ ".now", @intCast(state.now));
            try builder.addNamed(allocator, name ++ ".holder", @intFromBool(state.holder == .cand));
            try builder.addNamed(allocator, name ++ ".lease_transitions", @intCast(state.transitions));
            try builder.addNamed(allocator, name ++ ".lease_age", @intCast(state.leaseAge()));
            try builder.addNamed(allocator, name ++ ".operator_wait", @intCast(state.op_wait));
            try builder.addNamed(allocator, name ++ ".primary_lsn", @intCast(state.primary.lastLsn()));
            try builder.addNamed(allocator, name ++ ".cand_received", @intCast(state.cand.currentProgress().received_lsn));
            try builder.addNamed(allocator, name ++ ".other_received", @intCast(state.other.currentProgress().received_lsn));
            try builder.addNamed(allocator, name ++ ".acks", @intCast(state.acks));
            try builder.addNamed(allocator, name ++ ".old_latched", @intFromBool(state.old_wd.latched));
            try builder.addNamed(allocator, name ++ ".old_fenced", @intFromBool(state.old_fence_published));
            try builder.addNamed(allocator, name ++ ".old_open", @intFromBool(gateOpen(&state.old_gate)));
            try builder.addNamed(allocator, name ++ ".cand_authorized", @intFromBool(state.cand_wd.authorized_once));
            try builder.addNamed(allocator, name ++ ".cand_open", @intFromBool(gateOpen(&state.cand_gate)));
            try builder.addNamed(allocator, name ++ ".promoted", @intFromBool(state.promoted));
            try builder.addNamed(allocator, name ++ ".adopted", @intFromBool(state.adopted));
        }

        pub fn evaluate(world: *World, sink: *vopr.property.Sink, allocator: Allocator) !void {
            const state = world.state;
            state.syncClock();
            try state.vopr_io.ensureNoCapabilityViolation();
            if (gateOpen(&state.old_gate) and gateOpen(&state.cand_gate)) state.split_brain = true;
            try sink.check(allocator, no_split_brain_id, !state.split_brain);
            try sink.check(allocator, no_late_ack_id, !state.late_ack);
            try sink.check(allocator, promoted_has_acked_id, !state.promoted or state.acked_max_lsn <= state.cand_received_at_promotion);
            try sink.check(allocator, pinned_consistent_id, state.pinned_consistent);
            try sink.check(allocator, no_stale_commit_id, !state.stale_generation_commit);
        }

        pub fn done(world: *World) bool {
            return world.state.finished;
        }
    };
}

fn add(list: *vopr.transition.List, allocator: Allocator, id: u64, transition_name: []const u8, kind: vopr.transition.Kind) !void {
    try list.append(allocator, .{ .id = id, .name = transition_name, .kind = kind });
}

fn ioNow(ctx: ?*anyopaque) u64 {
    const vopr_io: *vopr.vopr_io.VoprIo = @ptrCast(@alignCast(ctx.?));
    return @intCast(@max(0, std.Io.Clock.now(.awake, vopr_io.io()).nanoseconds));
}

fn ioSleep(ctx: ?*anyopaque, ns: u64) void {
    const vopr_io: *vopr.vopr_io.VoprIo = @ptrCast(@alignCast(ctx.?));
    vopr_io.advance(ns) catch unreachable;
}

pub fn replayToTrace(allocator: Allocator, artifact: *const vopr.trace.Trace, writer: *std.Io.Writer) !vopr.trace.Trace {
    inline for (.{ Scenario, ColonyWaitScenario }) |Known| {
        if (std.mem.eql(u8, artifact.header.scenario, Known.name)) {
            var context = Known.TraceContext{ .writer = writer };
            return vopr.replay.exactWithContext(Known, allocator, artifact, &context);
        }
    }
    return error.UnsupportedDomainScenario;
}

test "ha lease handoff VOPR records, replays, and exports a trace" {
    var seeded = vopr.choice.Seeded.init(0xA17F_4A11);
    var artifact = try vopr.runner.run(Scenario, std.testing.allocator, seeded.source(), .{
        .system = "antfly",
        .seed = 0xA17F_4A11,
        .transition_budget = transition_budget,
    });
    defer artifact.deinit();
    try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
    var trace: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer trace.deinit();
    var replayed = try replayToTrace(std.testing.allocator, &artifact, &trace.writer);
    replayed.deinit();
    try std.testing.expect(std.mem.indexOf(u8, trace.written(), "\"clock.tick\"") != null);
}
