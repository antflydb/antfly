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

const std = @import("std");
const driver = @import("antfly_local_sources").storage_db_maintenance_transaction_recovery_driver;
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const lsm_backend = @import("antfly_local_sources").storage_lsm_backend;
const mem_backend = @import("antfly_local_sources").storage_mem_backend;
const transactions_mod = @import("antfly_local_sources").storage_transactions;
const types = @import("antfly_local_sources").storage_db_types;
const platform_clock = @import("antfly_platform").clock;
const background_runtime_mod = @import("antfly_local_sources").storage_background_runtime;

pub const Config = @import("server_transaction_recovery_contract.zig").Config;

fn resolveParticipant(config: Config, txn: transactions_mod.TxnSummary, participant: []const u8) !void {
    const ctx = config.resolver_ctx orelse return error.MissingParticipantResolver;
    if (txn.external_decision_owner) |owner| {
        const resolve = config.resolve_external_participant_fn orelse return error.ExternalTransactionDecisionRequired;
        try resolve(ctx, txn.txn_id, participant, txn.status, txn.commit_version, owner);
    } else {
        const resolve = config.resolve_participant_fn orelse return error.MissingParticipantResolver;
        try resolve(ctx, txn.txn_id, participant, txn.status, txn.commit_version);
    }
}

fn recoverTimeline(alloc: Allocator, manager: *transactions_mod.TxnManager, config: Config, txn: transactions_mod.TxnSummary, summary: *RunSummary, now_ns: u64) !bool {
    const owner = switch (txn.timeline_recovery) {
        .decision => |proof| proof.owner,
        .invalid => return error.InvalidTimelineDecision,
        .participant => return false,
        .pending => |candidate| {
            const authority = candidate orelse return false;
            const submit = config.enqueue_pending_fn orelse return false;
            if (!config.replicated_metadata or txn.created_at == 0 or txn.created_at >= now_ns -| config.cutoff_ns)
                return false;
            const pending = try manager.readRecoveryPending(alloc, txn);
            defer pending.deinit(alloc);
            const context = config.resolver_ctx orelse return error.MissingParticipantResolver;
            summary.notification_attempts += 1;
            submit(context, authority.owner, txn.txn_id, pending) catch |err| {
                summary.notification_failures += 1;
                return err;
            };
            // Pending work remains outstanding until a decision is durable.
            return false;
        },
        .legacy => unreachable,
    };
    if (!config.canEnqueueTimeline()) return false;
    const decision = try manager.readRecoveryDecision(alloc, txn);
    defer decision.deinit(alloc);
    const retry_cut = @min(now_ns -| config.cutoff_ns, now_ns -| config.retained_terminal_ns);
    // Retirement is certified by the local durable decision and all member
    // acknowledgements. Until ordered purge is eligible, replay would only
    // launch a redundant leader probe for every retained transaction. Leave
    // the record in the normal scan so GC can resume after a restart.
    if (decision.retired and decision.resolutionTimestamp() >= retry_cut) return true;
    // A queue receipt is not delivery. Keep a bounded follow-up on the
    // durable cursor even on saturation or a subsequent dispatch failure.
    if (!decision.retired and summary.pending_delivery == null) summary.pending_delivery = txn.txn_id;
    // A drained group can enqueue hints even when it cannot claim legacy work.
    const ctx = config.resolver_ctx orelse return error.MissingParticipantResolver;
    summary.notification_attempts += 1;
    config.enqueue_timeline_fn.?(ctx, owner, decision, retry_cut) catch |err| {
        summary.notification_failures += 1;
        return err;
    };
    return false;
}

const AcknowledgementWindow = struct {
    members: [64][]const u8 = undefined,
    count: usize = 0,

    fn flush(self: *@This(), manager: *transactions_mod.TxnManager, config: Config, txn_id: transactions_mod.TxnId, owner: ?[]const u8, summary: anytype) !bool {
        if (self.count == 0) return true;
        const participants = self.members[0..self.count];
        defer self.count = 0;
        if (!config.replicated_metadata) {
            try manager.markParticipantsResolvedExtraBatch(txn_id, participants, .{});
            summary.notification_successes += participants.len;
            return true;
        }
        if (config.acknowledge_participants_fn) |many| {
            const delivered = delivered: {
                many(config.resolver_ctx.?, txn_id, owner.?, participants) catch |err| {
                    if (err == error.UnsupportedOperation or err == error.UnsupportedRaftBatchProtocolVersion) break :delivered false;
                    // Even if a subset committed, no delivery was proven for
                    // this window. Durable resolution remains safe to retry.
                    summary.notification_failures += participants.len;
                    return false;
                };
                break :delivered true;
            };
            if (delivered) {
                summary.notification_successes += participants.len;
                return true;
            }
        }
        var complete = true;
        for (participants) |participant| {
            config.acknowledge_participant_fn.?(config.resolver_ctx.?, txn_id, owner.?, participant) catch {
                summary.notification_failures += 1;
                complete = false;
                continue;
            };
            summary.notification_successes += 1;
        }
        return complete;
    }
};

pub const default_lease_key = driver.default_lease_key;

pub const Runtime = driver.Driver(Policy);

const Policy = struct {
    pub const Config = @import("server_transaction_recovery_contract.zig").Config;
    pub fn deliver(alloc: Allocator, store: backend_erased.Store, config: @This().Config, id: transactions_mod.TxnId, now: u64) !RunSummary {
        var borrowed = store;
        var manager = try transactions_mod.TxnManager.init(alloc, &borrowed);
        defer manager.deinit();
        var summary = RunSummary{};
        const item = try manager.deliverySummary(id) orelse return summary;
        summary.recovery.scanned_records = 1;
        // The ordinary resolver rechecks the owner, roster, decision and
        // version. A notification supplies none of that authority.
        _ = recoverTimeline(alloc, &manager, config, item, &summary, now) catch |err| {
            if (err == error.InvalidTimelineDecision) return err;
            summary.record_failures += 1;
            summary.pending_delivery = id;
            return summary;
        };
        if (summary.pending_delivery != null) summary.recovery.deferred_unresolved = 1;
        return summary;
    }

    pub const runPage = runRecoveryPageWithConfig;
    pub fn validate(config: @This().Config) !void {
        if (config.enabled and (config.resolve_participant_fn == null or config.resolver_ctx == null)) return error.MissingParticipantResolver;
        if (config.enabled and config.replicated_metadata and
            (config.owns_recovery_fn == null or config.acknowledge_participant_fn == null or config.cleanup_transaction_fn == null)) return error.MissingReplicatedRecoveryHooks;
    }
};

pub fn recoverOnce(alloc: Allocator, store: anytype, config: Config) !types.TransactionRecoveryStats {
    if (!config.enabled) return .{};
    if (config.resolve_participant_fn == null or config.resolver_ctx == null) return error.MissingParticipantResolver;
    if (config.replicated_metadata and
        (config.owns_recovery_fn == null or config.acknowledge_participant_fn == null or config.cleanup_transaction_fn == null))
    {
        return error.MissingReplicatedRecoveryHooks;
    }

    var runtime_store = try initRuntimeStore(alloc, store);
    defer runtime_store.deinit();
    const now_ns = config.clock.nowRealtimeNs();
    const summary = try runRecoveryWithConfig(alloc, runtime_store.store, config, now_ns);
    const stats: types.TransactionRecoveryStats = .{
        .enabled = true,
        .runs = 1,
        .scanned_records = summary.recovery.scanned_records,
        .auto_aborted = summary.recovery.auto_aborted,
        .resolved_finalized = summary.recovery.resolved_finalized,
        .cleaned_records = summary.recovery.cleaned_records,
        .kept_recent_pending = summary.recovery.kept_recent_pending,
        .deferred_unresolved = summary.recovery.deferred_unresolved,
        .notification_attempts = summary.notification_attempts,
        .notification_successes = summary.notification_successes,
        .notification_failures = summary.notification_failures,
        .last_run_ns = now_ns,
        .error_count = summary.record_failures,
    };
    return stats;
}

pub const RunSummary = driver.RunSummary;

const RecordScope = struct {
    config: Config,
    scope: ?@import("server_transaction_recovery_contract.zig").Scope = null,

    fn open(config: Config, owner: ?[]const u8, summary: *RunSummary) ?RecordScope {
        const participant = owner orelse return .{ .config = config };
        if (config.open_scope_fn) |enter| {
            const scope = (enter(config.resolver_ctx.?, participant) catch {
                summary.record_failures += 1;
                return null;
            }) orelse return null;
            var scoped = config;
            scoped.resolver_ctx = scope.ctx;
            return .{ .config = scoped, .scope = scope };
        }
        if (config.owns_recovery_fn) |owns| if (!owns(config.resolver_ctx.?, participant)) return null;
        return .{ .config = config };
    }

    fn deinit(self: RecordScope) void {
        if (self.scope) |scope| scope.close(scope.ctx);
    }
};

/// One cursor page for a host that schedules recovery from a replicated log.
/// The worker sends through the supplied replicated callbacks and retains
/// debt whenever a destination cannot confirm durable application.
pub fn recoverReplicatedPage(alloc: Allocator, db: anytype, config: Config, now_ns: u64, after: ?transactions_mod.TxnId, limit: usize) !RunSummary {
    if (!config.enabled or !config.replicated_metadata or limit == 0 or limit > config.max_records_per_run) return error.InvalidRecoveryPage;
    try Policy.validate(config);
    var lease = try db.admitTransactionRecovery();
    defer if (lease) |*held| held.release();
    var store = try initRuntimeStore(alloc, db.core.batchExecutionResources().store);
    defer store.deinit();
    return runRecoveryPageWithConfig(alloc, store.store, config, now_ns, after, limit);
}

fn runRecoveryWithConfig(
    alloc: Allocator,
    store: anytype,
    config: Config,
    now_ns: u64,
) !RunSummary {
    return try runRecoveryPageWithConfig(alloc, store, config, now_ns, null, std.math.maxInt(usize));
}

fn runRecoveryPageWithConfig(
    alloc: Allocator,
    store: anytype,
    config: Config,
    now_ns: u64,
    after: ?transactions_mod.TxnId,
    limit: usize,
) !RunSummary {
    var summary: RunSummary = .{};
    var manager = try transactions_mod.TxnManager.init(alloc, try backend_erased.storeFrom(alloc, store));
    defer manager.deinit();
    const page = try manager.listTransactionsPage(alloc, after, limit);
    defer alloc.free(page.items);
    summary.next_scan_after = page.next_after;

    var legacy_records: std.ArrayList(transactions_mod.TxnSummary) = .empty;
    defer legacy_records.deinit(alloc);
    if (!config.replicated_metadata) try legacy_records.ensureTotalCapacity(alloc, page.items.len);
    var completion_scanned: u64 = 0;
    var last_visited = after;
    transaction: for (page.items) |txn| {
        defer last_visited = txn.txn_id;
        summary.recovery.scanned_records += 1;
        // A completion can also carry a statement vote. Its retained
        // admission owns delivery, certificate publication and release.
        // Generic timeline recovery cannot interpret completion locators
        // or prove that every history root has published the certificate.
        if (try manager.getCompletionAdmission(alloc, txn.txn_id)) |saved| {
            completion_scanned += 1;
            var retained = saved;
            defer retained.deinit();
            const admission = retained.value.admission;
            if (txn.external_decision_owner != null) {
                // Metadata owns the decision and certificate handoff. Once
                // collection removes the plan, ordinary terminal GC resumes.
                summary.recovery.deferred_unresolved += 1;
                continue;
            }
            // Never pass completion work through the unfenced legacy resolver.
            if (!txn.coordinator_known or !txn.coordinator) continue;
            if (admission.version < 3) {
                summary.recovery.deferred_unresolved += 1;
                continue;
            }
            const coordinator = try admission.coordinatorMember();
            if (config.owns_recovery_fn) |owns| if (!owns(config.resolver_ctx.?, coordinator.locator)) continue;
            const enqueue = config.enqueue_completion_fn orelse {
                summary.recovery.deferred_unresolved += 1;
                continue;
            };
            summary.notification_attempts += 1;
            enqueue(config.resolver_ctx.?, .{
                .owner = try admission.coordinatorOwner(),
                .transaction_id = txn.txn_id,
                .admission_digest = retained.value.digest,
                .coordinator_locator = coordinator.locator,
                .abort_before_ns = if (txn.source_purpose == null) now_ns -| config.cutoff_ns else 0,
                .resolution_timestamp_ns = now_ns,
                .collect_ordinary = txn.ordinary_producer,
            }) catch |err| {
                summary.notification_failures += 1;
                summary.recovery.deferred_unresolved += 1;
                switch (err) {
                    error.ResourceBudgetExceeded, error.OutOfMemory, error.ReadUnavailable, error.NotLeader, error.Canceled, error.Cancelled, error.DeadlineExceeded => {
                        // Resume at the first unscheduled record after capacity
                        // recovers; never let a full prefix starve this member.
                        summary.next_scan_after = last_visited;
                        break :transaction;
                    },
                    else => continue :transaction,
                }
            };
            summary.notification_successes += 1;
            summary.recovery.deferred_unresolved += 1;
            continue;
        }
        if (txn.timeline_recovery != .legacy) {
            completion_scanned += 1;
            const done = recoverTimeline(alloc, &manager, config, txn, &summary, now_ns) catch |err| blk: {
                summary.record_failures += 1;
                if (err == error.ResourceBudgetExceeded or err == error.OutOfMemory) {
                    // The prefix used the available worker slots. Retry the
                    // first unscheduled hint before wrapping to that prefix.
                    summary.recovery.deferred_unresolved += 1;
                    if (txn.timeline_recovery == .decision) summary.pending_delivery = txn.txn_id;
                    summary.next_scan_after = last_visited;
                    break :transaction;
                }
                break :blk false;
            };
            if (!done) summary.recovery.deferred_unresolved += 1;
            continue :transaction;
        }
        if (!config.replicated_metadata) legacy_records.appendAssumeCapacity(txn);
        if (txn.status == .pending) {
            if (txn.external_decision_owner) |owner| try owner.validate();
            if (txn.external_decision_owner != null or txn.source_purpose != null) {
                summary.recovery.kept_recent_pending += 1;
                continue;
            }
            const cutoff = now_ns -| config.cutoff_ns;
            if (txn.coordinator_known and txn.coordinator and txn.created_at > 0 and txn.created_at < cutoff) {
                const participants = try manager.getParticipants(alloc, txn.txn_id);
                defer transactions_mod.freeParticipantList(alloc, participants);
                if (participants.len > 0) {
                    const scope = RecordScope.open(config, participants[0], &summary) orelse continue;
                    defer scope.deinit();
                    summary.notification_attempts += 1;
                    scope.config.resolve_participant_fn.?(
                        scope.config.resolver_ctx.?,
                        txn.txn_id,
                        participants[0],
                        .aborted,
                        now_ns,
                    ) catch {
                        summary.notification_failures += 1;
                        continue;
                    };
                    summary.notification_successes += 1;
                }
            }
            continue;
        }

        const participants = try manager.getParticipants(alloc, txn.txn_id);
        defer transactions_mod.freeParticipantList(alloc, participants);
        const owner_participant = if (participants.len > 0) participants[0] else null;
        if (config.replicated_metadata and owner_participant == null) return error.InvalidParticipant;
        const unscoped = if (config.open_scope_fn == null)
            RecordScope.open(config, owner_participant, &summary) orelse continue
        else
            null;
        const has_intents = try manager.hasIntents(txn.txn_id);
        const has_replication_outbox = if (config.replicated_metadata) false else try manager.hasReplicationOutbox(txn.txn_id);
        const cutoff = now_ns -| config.cutoff_ns;
        const retained_cutoff = now_ns -| config.retained_terminal_ns;
        var observed_unresolved: ?[][]u8 = null;
        defer if (observed_unresolved) |items| transactions_mod.freeParticipantList(alloc, items);
        if (config.open_scope_fn != null and !has_intents and !has_replication_outbox and
            !transactions_mod.terminalRetentionElapsed(txn, cutoff, retained_cutoff))
        {
            observed_unresolved = try manager.getUnresolvedParticipants(alloc, txn.txn_id);
            if (observed_unresolved.?.len == 0) continue;
        }
        const scope = unscoped orelse RecordScope.open(config, owner_participant, &summary) orelse continue;
        defer scope.deinit();
        var local_effects_resolved = true;
        if (has_intents or has_replication_outbox) {
            if (config.replicated_metadata) {
                summary.notification_attempts += 1;
                resolveParticipant(scope.config, txn, owner_participant.?) catch {
                    summary.notification_failures += 1;
                    local_effects_resolved = false;
                };
                if (local_effects_resolved) summary.notification_successes += 1;
            } else if (config.resolve_local_fn) |resolve_local| {
                summary.notification_attempts += 1;
                resolve_local(
                    config.local_resolution_ctx orelse return error.MissingLocalTransactionResolver,
                    txn.txn_id,
                    txn.status,
                    txn.commit_version,
                ) catch {
                    // A corrupt or otherwise poison transaction must not pin the
                    // bounded cursor and starve work behind it. Leave its durable
                    // effects intact for the next keyspace rotation while still
                    // propagating the decision to independent remote participants
                    // and recovering later transactions in this page.
                    summary.notification_failures += 1;
                    local_effects_resolved = false;
                };
                if (local_effects_resolved) summary.notification_successes += 1;
            }
        }

        const unresolved = observed_unresolved orelse try manager.getUnresolvedParticipants(alloc, txn.txn_id);
        defer if (observed_unresolved == null) transactions_mod.freeParticipantList(alloc, unresolved);
        // Only the external registry has the complete source roster. A peer
        // replaying its own terminal decision cannot acknowledge the other
        // sources that still depend on this participant's DAG evidence.
        if (txn.dag_metadata_handoff and unresolved.len != 0) {
            summary.recovery.deferred_unresolved += 1;
            continue;
        }
        var all_resolved = local_effects_resolved;
        var acknowledgements: AcknowledgementWindow = .{};
        for (unresolved) |participant| {
            // Retained coordinators use their self-acknowledgement as the
            // durable handoff from the API session registry. Recovery must not
            // invent it during the advertised retry window. Once that window
            // has elapsed, an ordinary API session has expired and storage may
            // release its topology fence. External GIDs require the explicit
            // durable metadata handoff regardless of age.
            if (txn.status == .committed and txn.coordinator and txn.retain_terminal and owner_participant != null and
                std.mem.eql(u8, participant, owner_participant.?) and (txn.external_decision_owner != null or txn.finalized_at >= retained_cutoff))
            {
                all_resolved = false;
                continue;
            }
            summary.notification_attempts += 1;
            resolveParticipant(scope.config, txn, participant) catch {
                summary.notification_failures += 1;
                all_resolved = false;
                continue;
            };
            acknowledgements.members[acknowledgements.count] = participant;
            acknowledgements.count += 1;
            if (acknowledgements.count == acknowledgements.members.len) {
                if (!try acknowledgements.flush(&manager, scope.config, txn.txn_id, owner_participant, &summary)) all_resolved = false;
            }
        }
        if (!try acknowledgements.flush(&manager, scope.config, txn.txn_id, owner_participant, &summary)) all_resolved = false;
        if (config.replicated_metadata and all_resolved) {
            if (transactions_mod.terminalRetentionElapsed(txn, cutoff, retained_cutoff)) {
                scope.config.cleanup_transaction_fn.?(
                    scope.config.resolver_ctx.?,
                    txn.txn_id,
                    owner_participant.?,
                    cutoff,
                    retained_cutoff,
                ) catch {
                    // Cleanup is an idempotent record-local Raft operation. A
                    // failed proposal must remain retryable without pinning the
                    // bounded recovery cursor ahead of unrelated transactions.
                    summary.record_failures += 1;
                    continue :transaction;
                };
            }
        }
    }

    if (config.replicated_metadata) return summary;

    const cutoff = now_ns -| config.cutoff_ns;
    const completion_deferred = summary.recovery.deferred_unresolved;
    summary.recovery = try manager.recoverTransactionSummariesWithExtraBatchHooksAndOptions(
        legacy_records.items,
        cutoff,
        now_ns,
        config.resolution_extra_hooks,
        .{
            .presume_abort_distributed = false,
            .retained_cutoff_timestamp = now_ns -| config.retained_terminal_ns,
        },
    );
    summary.recovery.scanned_records += completion_scanned;
    summary.recovery.deferred_unresolved += completion_deferred;
    return summary;
}

const initRuntimeStore = driver.initRuntimeStore;

test "transaction recovery gives each coalesced decision its own initial window" {
    var schedule: driver.DeliverySchedule = .{ .scan_due = 5000 };
    const first: transactions_mod.TxnId = @splat(1);
    const next: transactions_mod.TxnId = @splat(2);
    var batch: [driver.DeliverySchedule.quantum]transactions_mod.TxnId = undefined;
    try std.testing.expect(schedule.offerAt(first, 0));
    try std.testing.expectEqual(0, schedule.take(0, &batch));
    try std.testing.expect(!schedule.offerAt(next, 249));
    try std.testing.expect(!schedule.offerAt(first, 249));
    try std.testing.expectEqual(1, schedule.take(250, &batch));
    try std.testing.expectEqual(first, batch[0]);
    schedule.finish(250, false);
    try std.testing.expectEqual(249, schedule.delay(250));
    schedule.fromScan(next, 400);
    try std.testing.expectEqual(0, schedule.take(498, &batch));
    try std.testing.expectEqual(1, schedule.take(499, &batch));
    try std.testing.expectEqual(next, batch[0]);
}

test "transaction recovery drains mature decisions under continuous arrivals" {
    var schedule: driver.DeliverySchedule = .{ .scan_due = 5000 };
    var batch: [driver.DeliverySchedule.quantum]transactions_mod.TxnId = undefined;
    const count = 2 * driver.DeliverySchedule.capacity;
    const ticks = 250 / 25;
    for (0..count + ticks) |i| {
        const now: u64 = @as(u64, @intCast(i)) * 25;
        if (i < count) _ = schedule.offerAt(@splat(@intCast(i)), now);
        const n = schedule.take(now, &batch);
        if (i < ticks) {
            try std.testing.expectEqual(0, n);
            continue;
        }
        try std.testing.expectEqual(1, n);
        try std.testing.expectEqual(i - ticks, @as(usize, batch[0][0]));
        schedule.finish(now, false);
    }
    try std.testing.expectEqual(0, schedule.count);
}

test "transaction recovery coalesces decision signals and bounds unresolved delivery delay" {
    var schedule: driver.DeliverySchedule = .{};
    schedule.scan_due = 5000;
    const id: transactions_mod.TxnId = @splat(42);
    try std.testing.expect(schedule.offer(id));
    var batch: [driver.DeliverySchedule.quantum]transactions_mod.TxnId = undefined;
    try std.testing.expectEqual(0, schedule.take(0, &batch));
    for (0..100) |_| try std.testing.expect(!schedule.offer(id));
    // Repeated maintenance observations cannot postpone a point.
    for (1..10) |i| schedule.fromScan(id, i * 25);
    try std.testing.expectEqual(0, schedule.take(249, &batch));
    try std.testing.expectEqual(1, schedule.delay(249));
    try std.testing.expectEqual(1, schedule.take(250, &batch));
    try std.testing.expectEqual(id, batch[0]);
    var now: u64 = 250;
    for ([_]u64{ 250, 500, 1000, 1000 }) |delay| {
        try std.testing.expect(schedule.offer(id));
        schedule.finish(now, true);
        try std.testing.expectEqual(delay, schedule.delay(now));
        now += delay;
        try std.testing.expectEqual(1, schedule.take(now, &batch));
    }
    schedule.finish(now, false);
    try std.testing.expectEqual(5000 - now, schedule.delay(now));
    for (0..driver.DeliverySchedule.capacity + 5) |i| {
        const key: transactions_mod.TxnId = @splat(@intCast(i));
        try std.testing.expectEqual(i == 0, schedule.offer(key));
    }
    try std.testing.expectEqual(driver.DeliverySchedule.capacity, schedule.count);
    try std.testing.expectEqual(0, schedule.take(4900, &batch));
    try std.testing.expectEqual(100, schedule.delay(4900));
    for (0..driver.DeliverySchedule.capacity / batch.len) |i| {
        try std.testing.expectEqual(batch.len, schedule.take(5150 + i * 25, &batch));
        for (batch, 0..) |key, j| try std.testing.expectEqual(i * batch.len + j, @as(usize, key[0]));
    }
    try std.testing.expectEqual(0, schedule.count);

    // Requeueing a full sweep of unresolved records must not turn the
    // short drain delay into an unbounded retry cadence.
    schedule.scan_due = 10000;
    for (0..driver.DeliverySchedule.capacity) |i| _ = schedule.offer(@splat(@intCast(i)));
    try std.testing.expectEqual(0, schedule.take(5500, &batch));
    now = 5750;
    for (0..driver.DeliverySchedule.capacity / batch.len) |_| {
        try std.testing.expectEqual(batch.len, schedule.take(now, &batch));
        for (batch) |key| _ = schedule.offer(key);
        schedule.finish(now, true);
        now += 25;
    }
    try std.testing.expectEqual(0, schedule.take(now, &batch));
    try std.testing.expectEqual(225, schedule.delay(now));
}

test "transaction recovery never sends a timeline abort through a version-only resolver" {
    const a = std.testing.allocator;
    const native = @import("antfly_local_sources").storage_statement_read_fence;
    const receipts = native.test_receipts;
    const identity = transactions_mod.RecoveryOwner{ .lineage = @splat(6), .incarnation = @splat(7) };
    var backend = mem_backend.Backend.init(a, .{});
    defer backend.close();
    var store = try backend.runtimeStore(a, .{ .name = "timeline-recovery" });
    defer store.deinit();
    var manager = try transactions_mod.TxnManager.init(a, &store);
    defer manager.deinit();
    {
        var write = try store.beginWrite();
        errdefer write.abort();
        _ = try receipts.stageVisibility(&write, .{ .owner = identity, .term = 1, .index = 1, .predecessor = 0 }, .{ .baseline = native.timeline.Time.tick(1) });
        try write.commit();
    }
    const id: transactions_mod.TxnId = @splat(11);
    try manager.initTransactionWithParticipantsCreatedAtAndRole(id, 100, 100, &.{ "A", "B" }, true);
    const Recorder = struct {
        legacy: usize = 0,
        queued: usize = 0,
        expect_retired: bool = false,
        hints: usize = 0,
        saturated: bool = false,
        fn hint(ptr: *anyopaque, owner: transactions_mod.RecoveryOwner, key: transactions_mod.TxnId, state: transactions_mod.ParticipantState) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(identity, owner);
            try std.testing.expectEqual(id, key);
            try std.testing.expect(state.phase == .begun and state.ordinal == 0 and state.created_at == 100 and state.timestamp == 100);
            try std.testing.expectEqualStrings("B", state.members[1]);
            self.hints += 1;
        }
        fn owns(ptr: *anyopaque, _: []const u8) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.legacy += 1;
            return false;
        }
        fn unavailable(ptr: *anyopaque, _: []const u8) !?@import("server_transaction_recovery_contract.zig").Scope {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.legacy += 1;
            return null;
        }
        fn old(ptr: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: transactions_mod.TxnStatus, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.legacy += 1;
            return error.InvalidTimelineDecision;
        }
        fn enqueue(ptr: *anyopaque, owner: transactions_mod.RecoveryOwner, decision: transactions_mod.CoordinatorDecision, retry_cut: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(identity, owner);
            if (self.saturated) return error.ResourceBudgetExceeded;
            try std.testing.expectEqual(id, decision.id);
            try std.testing.expectEqual(transactions_mod.TxnStatus.aborted, decision.status);
            try std.testing.expect(decision.logical == null);
            try std.testing.expectEqual(@as(u64, 0), decision.version);
            try std.testing.expectEqual(@as(u64, 200), decision.resolutionTimestamp());
            try std.testing.expectEqual(2, decision.participants.len);
            try std.testing.expectEqualStrings("B", decision.participants[1]);
            try std.testing.expectEqual(@as(u64, if (self.expect_retired) 300 else 0), retry_cut);
            try std.testing.expectEqual(self.expect_retired, decision.retired);
            self.queued += 1;
        }
    };
    var recorder = Recorder{};
    var cfg = Config{ .enabled = true, .cutoff_ns = 1, .replicated_metadata = true, .resolver_ctx = &recorder, .owns_recovery_fn = Recorder.owns, .resolve_participant_fn = Recorder.old };
    const pending = try runRecoveryPageWithConfig(a, store, cfg, 500, null, 1);
    try std.testing.expectEqual(1, pending.recovery.deferred_unresolved);
    cfg.enqueue_pending_fn = Recorder.hint;
    _ = try runRecoveryPageWithConfig(a, store, cfg, 101, null, 1);
    try std.testing.expectEqual(0, recorder.hints);
    cfg.replicated_metadata = false;
    const local_pending = try runRecoveryPageWithConfig(a, store, cfg, 102, null, 1);
    try std.testing.expectEqual(1, local_pending.recovery.deferred_unresolved);
    try std.testing.expectEqual(0, recorder.hints);
    cfg.replicated_metadata = true;
    const expired = try runRecoveryPageWithConfig(a, store, cfg, 102, null, 1);
    try std.testing.expectEqual(1, recorder.hints);
    try std.testing.expectEqual(1, expired.recovery.deferred_unresolved);
    const scanned = try manager.listTransactionsPage(a, null, 1);
    defer a.free(scanned.items);
    var stale = scanned.items[0];
    stale.created_at += 1;
    try std.testing.expectError(error.InvalidTimelineDecision, manager.readRecoveryPending(a, stale));
    _ = try manager.resolveIntentsWithExtraBatch(id, .aborted, 200, .{
        .timeline_decision = .{ .entry = .{ .owner = identity, .term = 1, .index = 2, .predecessor = 1 }, .commit = null },
    });
    try std.testing.expectError(error.InvalidTimelineDecision, manager.readRecoveryPending(a, scanned.items[0]));
    const missing = try runRecoveryPageWithConfig(a, store, cfg, 500, null, 1);
    try std.testing.expectEqual(1, missing.recovery.deferred_unresolved);
    try std.testing.expect(missing.pending_delivery == null);
    cfg.enqueue_timeline_fn = Recorder.enqueue;
    cfg.open_scope_fn = Recorder.unavailable;
    cfg.replicated_metadata = false;
    const local_decision = try runRecoveryPageWithConfig(a, store, cfg, 500, null, 1);
    try std.testing.expectEqual(1, local_decision.recovery.deferred_unresolved);
    try std.testing.expect(local_decision.pending_delivery == null);
    try std.testing.expectEqual(0, recorder.queued);
    cfg.replicated_metadata = true;
    recorder.saturated = true;
    const cursor: transactions_mod.TxnId = @splat(10);
    const blocked = try runRecoveryPageWithConfig(a, store, cfg, 500, cursor, 1);
    try std.testing.expectEqual(id, blocked.pending_delivery.?);
    try std.testing.expectEqual(cursor, blocked.next_scan_after.?);
    try std.testing.expectEqual(1, blocked.recovery.deferred_unresolved);
    try std.testing.expectEqual(0, recorder.queued);
    recorder.saturated = false;
    const queued = try runRecoveryPageWithConfig(a, store, cfg, 500, null, 1);
    try std.testing.expectEqual(id, queued.pending_delivery.?);
    try std.testing.expectEqual(0, queued.notification_successes);
    try std.testing.expectEqual(1, queued.recovery.deferred_unresolved);
    try std.testing.expectEqual(1, recorder.queued);
    // The normal page cursor is past this key. A point retry neither
    // waits for wraparound nor treats a queued hint as a delivery receipt.
    const behind = try runRecoveryPageWithConfig(a, store, cfg, 500, id, 1);
    try std.testing.expectEqual(0, behind.recovery.scanned_records);
    const direct = try Policy.deliver(a, store, cfg, id, 500);
    try std.testing.expectEqual(1, direct.recovery.scanned_records);
    try std.testing.expectEqual(id, direct.pending_delivery.?);
    try std.testing.expectEqual(0, direct.notification_successes);
    try std.testing.expectEqual(2, recorder.queued);
    const missing_id = try Policy.deliver(a, store, cfg, @splat(77), 500);
    try std.testing.expectEqual(0, missing_id.recovery.scanned_records);
    try std.testing.expect(missing_id.pending_delivery == null);
    try std.testing.expectEqual(0, recorder.legacy);

    // Model a fully retired coordinator. A fresh scan must still surface
    // the durable decision after all participant ACKs were installed.
    try manager.markParticipantsResolvedExtraBatch(id, &.{ "A", "B" }, .{});
    {
        var write = try store.beginWrite();
        errdefer write.abort();
        var buf: [29]u8 = undefined;
        const outcome = receipts.visibility.Outcome{ .commit = null, .ordinal = 0, .certified = true };
        try write.put(&receipts.visibility.decisionKey(id), outcome.encode(id, &buf));
        try write.commit();
    }
    cfg.retained_terminal_ns = 200;
    for ([_]u64{ 201, 399, 400 }) |now| {
        const retained = try runRecoveryPageWithConfig(a, store, cfg, now, null, 1);
        try std.testing.expectEqual(1, retained.recovery.scanned_records);
        try std.testing.expect(retained.pending_delivery == null);
        try std.testing.expectEqual(0, retained.notification_attempts);
        try std.testing.expectEqual(0, retained.recovery.deferred_unresolved);
        try std.testing.expectEqual(2, recorder.queued);
    }
    const closed = try Policy.deliver(a, store, cfg, id, 300);
    try std.testing.expect(closed.pending_delivery == null);
    try std.testing.expectEqual(0, closed.notification_attempts);
    recorder.expect_retired = true;
    const retired = try runRecoveryPageWithConfig(a, store, cfg, 500, null, 1);
    try std.testing.expectEqual(1, retired.notification_attempts);
    try std.testing.expectEqual(0, retired.notification_successes);
    try std.testing.expectEqual(1, retired.recovery.deferred_unresolved);
    try std.testing.expect(retired.pending_delivery == null);
    try std.testing.expectEqual(3, recorder.queued);
    try std.testing.expectEqual(0, recorder.legacy);
}

const TestResolver = struct {
    fn resolve(_: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: transactions_mod.TxnStatus, _: u64) !void {}
};

test "transaction recovery runtime recoverOnce works with memory backend store" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime_store.deinit();

    var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
    defer manager.deinit();

    const txn_id: transactions_mod.TxnId = .{ 9, 9, 9, 9, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3 };
    try manager.initTransaction(txn_id, 1_000);

    var clock = platform_clock.ManualClock{};
    clock.setRealtimeNs(5_000);
    var ctx: u8 = 0;

    const stats = try recoverOnce(alloc, &runtime_store, .{
        .enabled = true,
        .cutoff_ns = 3_000,
        .clock = clock.clock(),
        .resolver_ctx = &ctx,
        .resolve_participant_fn = TestResolver.resolve,
    });
    try std.testing.expectEqual(@as(u64, 1), stats.auto_aborted);
    try std.testing.expectEqual(transactions_mod.TxnStatus.aborted, try manager.getTransactionStatus(txn_id));
}

test "transaction recovery drains terminal HA outbox without remaining intents" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "ha-outbox" });
    defer runtime_store.deinit();

    const txn_id: transactions_mod.TxnId = @splat(5);
    var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
    defer manager.deinit();
    try manager.initTransaction(txn_id, 1_000);
    try manager.writeIntents(txn_id, &.{.{ .key = "doc:a", .value = "{}" }}, &.{});
    const outbox_key = transactions_mod.makeTransactionReplicationBatchOutboxKey(txn_id);
    _ = try manager.resolveIntentsWithExtraBatch(txn_id, .committed, 2_000, .{
        .writes = &.{.{ .key = &outbox_key, .value = "encoded-ha-batch" }},
    });
    try std.testing.expect(!try manager.hasIntents(txn_id));
    try std.testing.expect(try manager.hasReplicationOutbox(txn_id));

    const Recorder = struct {
        store: *backend_erased.Store,
        calls: usize = 0,

        fn resolveLocal(ptr: *anyopaque, actual_txn_id: transactions_mod.TxnId, status: transactions_mod.TxnStatus, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(txn_id, actual_txn_id);
            try std.testing.expectEqual(transactions_mod.TxnStatus.committed, status);
            var local_manager = try transactions_mod.TxnManager.init(std.testing.allocator, self.store);
            defer local_manager.deinit();
            try local_manager.clearReplicationOutbox(actual_txn_id, .batch);
        }
    };
    var recorder = Recorder{ .store = &runtime_store };
    const summary = try runRecoveryPageWithConfig(alloc, runtime_store, .{
        .enabled = true,
        .resolver_ctx = &recorder,
        .resolve_participant_fn = TestResolver.resolve,
        .local_resolution_ctx = &recorder,
        .resolve_local_fn = Recorder.resolveLocal,
    }, 3_000, null, 1);
    try std.testing.expectEqual(@as(usize, 1), recorder.calls);
    try std.testing.expectEqual(@as(u64, 1), summary.recovery.scanned_records);
    try std.testing.expect(!try manager.hasReplicationOutbox(txn_id));
}

test "transaction recovery advances past a failed local resolution" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "local-resolution-fairness" });
    defer runtime_store.deinit();

    const poison_txn: transactions_mod.TxnId = @splat(1);
    const healthy_txn: transactions_mod.TxnId = @splat(2);
    const later_txn: transactions_mod.TxnId = @splat(3);
    var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
    defer manager.deinit();
    try manager.initTransactionWithParticipants(poison_txn, 1_000, &.{"remote"});
    try manager.initTransaction(healthy_txn, 1_000);
    for ([_]transactions_mod.TxnId{ poison_txn, healthy_txn }) |txn_id| {
        try manager.writeIntents(txn_id, &.{.{ .key = "doc:a", .value = "{}" }}, &.{});
        const outbox_key = transactions_mod.makeTransactionReplicationBatchOutboxKey(txn_id);
        _ = try manager.resolveIntentsWithExtraBatch(txn_id, .committed, 2_000, .{
            .writes = &.{.{ .key = &outbox_key, .value = "encoded-ha-batch" }},
        });
    }
    try manager.initTransaction(later_txn, 2_500);

    const Recorder = struct {
        store: *backend_erased.Store,
        calls: [2]transactions_mod.TxnId = undefined,
        call_count: usize = 0,
        remote_calls: usize = 0,

        fn resolveLocal(ptr: *anyopaque, txn_id: transactions_mod.TxnId, _: transactions_mod.TxnStatus, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls[self.call_count] = txn_id;
            self.call_count += 1;
            if (std.mem.eql(u8, &txn_id, &poison_txn)) return error.PoisonTransaction;

            var local_manager = try transactions_mod.TxnManager.init(std.testing.allocator, self.store);
            defer local_manager.deinit();
            try local_manager.clearReplicationOutbox(txn_id, .batch);
        }

        fn resolveParticipant(ptr: *anyopaque, txn_id: transactions_mod.TxnId, participant: []const u8, status: transactions_mod.TxnStatus, commit_version: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.remote_calls += 1;
            try std.testing.expectEqual(poison_txn, txn_id);
            try std.testing.expectEqualStrings("remote", participant);
            try std.testing.expectEqual(transactions_mod.TxnStatus.committed, status);
            try std.testing.expectEqual(@as(u64, 2_000), commit_version);
        }
    };
    var recorder = Recorder{ .store = &runtime_store };
    const summary = try runRecoveryPageWithConfig(alloc, runtime_store, .{
        .enabled = true,
        .resolver_ctx = &recorder,
        .resolve_participant_fn = Recorder.resolveParticipant,
        .local_resolution_ctx = &recorder,
        .resolve_local_fn = Recorder.resolveLocal,
    }, 3_000, null, 2);

    try std.testing.expectEqual(@as(usize, 2), recorder.call_count);
    try std.testing.expectEqual(poison_txn, recorder.calls[0]);
    try std.testing.expectEqual(healthy_txn, recorder.calls[1]);
    try std.testing.expectEqual(@as(usize, 1), recorder.remote_calls);
    try std.testing.expectEqual(@as(u64, 3), summary.notification_attempts);
    try std.testing.expectEqual(@as(u64, 1), summary.notification_failures);
    try std.testing.expectEqual(@as(u64, 2), summary.notification_successes);
    try std.testing.expect(try manager.hasReplicationOutbox(poison_txn));
    try std.testing.expect(!try manager.hasReplicationOutbox(healthy_txn));
    const unresolved = try manager.getUnresolvedParticipants(alloc, poison_txn);
    defer transactions_mod.freeParticipantList(alloc, unresolved);
    try std.testing.expectEqual(@as(usize, 0), unresolved.len);
    try std.testing.expect(summary.next_scan_after != null);
}

test "transaction recovery advances past a failed replicated cleanup" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "replicated-cleanup-fairness" });
    defer runtime_store.deinit();

    const poison_txn: transactions_mod.TxnId = @splat(1);
    const healthy_txn: transactions_mod.TxnId = @splat(2);
    const later_txn: transactions_mod.TxnId = @splat(3);
    const owner = "owner";
    var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
    defer manager.deinit();
    for ([_]transactions_mod.TxnId{ poison_txn, healthy_txn }) |txn_id| {
        try manager.initTransactionWithParticipantsCreatedAtAndRole(txn_id, 1_000, 1_000, &.{owner}, true);
        try manager.resolveIntents(txn_id, .committed, 2_000);
        try manager.markParticipantResolved(txn_id, owner);
    }
    try manager.initTransaction(later_txn, 2_500);

    const Recorder = struct {
        calls: [2]transactions_mod.TxnId = undefined,
        call_count: usize = 0,

        fn owns(_: *anyopaque, _: []const u8) bool {
            return true;
        }

        fn resolve(_: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: transactions_mod.TxnStatus, _: u64) !void {
            return error.UnexpectedParticipantResolution;
        }

        fn acknowledge(_: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: []const u8) !void {
            return error.UnexpectedParticipantAcknowledgement;
        }

        fn cleanup(ptr: *anyopaque, txn_id: transactions_mod.TxnId, _: []const u8, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls[self.call_count] = txn_id;
            self.call_count += 1;
            if (std.mem.eql(u8, &txn_id, &poison_txn)) return error.PoisonCleanup;
        }
    };
    var recorder = Recorder{};
    const summary = try runRecoveryPageWithConfig(alloc, runtime_store, .{
        .enabled = true,
        .cutoff_ns = 1_000,
        .resolver_ctx = &recorder,
        .resolve_participant_fn = Recorder.resolve,
        .replicated_metadata = true,
        .owns_recovery_fn = Recorder.owns,
        .acknowledge_participant_fn = Recorder.acknowledge,
        .cleanup_transaction_fn = Recorder.cleanup,
    }, 10_000, null, 2);

    try std.testing.expectEqual(@as(usize, 2), recorder.call_count);
    try std.testing.expectEqual(poison_txn, recorder.calls[0]);
    try std.testing.expectEqual(healthy_txn, recorder.calls[1]);
    try std.testing.expectEqual(@as(u64, 1), summary.record_failures);
    try std.testing.expect(summary.next_scan_after != null);
}

test "non-replicated transaction recovery honors the per-run page limit" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "bounded-local" });
    defer runtime_store.deinit();

    var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
    defer manager.deinit();
    const txn_ids = [_]transactions_mod.TxnId{ @splat(1), @splat(2), @splat(3) };
    for (txn_ids) |txn_id| {
        try manager.initTransactionWithParticipantsCreatedAtAndRole(txn_id, 1_000, 1_000, &.{}, true);
    }
    var ctx: u8 = 0;
    const summary = try runRecoveryPageWithConfig(alloc, runtime_store, .{
        .enabled = true,
        .cutoff_ns = 1_000,
        .resolver_ctx = &ctx,
        .resolve_participant_fn = TestResolver.resolve,
    }, 5_000, null, 1);
    try std.testing.expectEqual(@as(u64, 1), summary.recovery.scanned_records);
    try std.testing.expectEqual(@as(u64, 1), summary.recovery.auto_aborted);
    try std.testing.expect(summary.next_scan_after != null);
    try std.testing.expectEqual(transactions_mod.TxnStatus.aborted, try manager.getTransactionStatus(txn_ids[0]));
    try std.testing.expectEqual(transactions_mod.TxnStatus.pending, try manager.getTransactionStatus(txn_ids[1]));
    try std.testing.expectEqual(transactions_mod.TxnStatus.pending, try manager.getTransactionStatus(txn_ids[2]));
}

test "transaction recovery runtime recoverOnce works with lsm backend store" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 2 });
    defer backend.close();

    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime_store.deinit();

    var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
    defer manager.deinit();

    const txn_id: transactions_mod.TxnId = .{ 8, 8, 8, 8, 1, 1, 1, 1, 4, 4, 4, 4, 5, 5, 5, 5 };
    try manager.initTransaction(txn_id, 1_000);

    var clock = platform_clock.ManualClock{};
    clock.setRealtimeNs(5_000);
    var ctx: u8 = 0;

    const stats = try recoverOnce(alloc, &runtime_store, .{
        .enabled = true,
        .cutoff_ns = 3_000,
        .clock = clock.clock(),
        .resolver_ctx = &ctx,
        .resolve_participant_fn = TestResolver.resolve,
    });
    try std.testing.expectEqual(@as(u64, 1), stats.auto_aborted);
    try std.testing.expectEqual(transactions_mod.TxnStatus.aborted, try manager.getTransactionStatus(txn_id));
}

test "transaction recovery never presumes abort for source-owned reservations" {
    const a = std.testing.allocator;
    var backend = mem_backend.Backend.init(a, .{});
    defer backend.close();
    var runtime_store = try backend.runtimeStore(a, .{ .name = "source-recovery" });
    defer runtime_store.deinit();
    var manager = try transactions_mod.TxnManager.init(a, &runtime_store);
    defer manager.deinit();
    const unprepared: transactions_mod.TxnId = @splat(12);
    const prepared: transactions_mod.TxnId = @splat(13);
    for ([_]transactions_mod.TxnId{ unprepared, prepared }, 0..) |id, index| {
        const proof: [32]u8 = @splat(@intCast(7 + index));
        try manager.initTransactionWithParticipantsCreatedAtRoleAndRetentionExtraBatch(id, 10_000, 1_000, &.{"docs:0"}, true, true, .{ .source_purpose = proof });
        if (index != 0) try manager.writeIntentsExtraBatch(id, &.{.{ .key = "a", .value = "source" }}, &.{}, .{ .source_purpose = proof });
    }
    const ordinary: transactions_mod.TxnId = @splat(14);
    try manager.initTransaction(ordinary, 1_000);
    const Recorder = struct {
        calls: usize = 0,
        fn resolve(ptr: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: transactions_mod.TxnStatus, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
        }
    };
    var recorder: Recorder = .{};
    var clock: platform_clock.ManualClock = .{};
    clock.setRealtimeNs(5_000);
    const stats = try recoverOnce(a, &runtime_store, .{ .enabled = true, .cutoff_ns = 3_000, .clock = clock.clock(), .resolver_ctx = &recorder, .resolve_participant_fn = Recorder.resolve });
    try std.testing.expectEqual(@as(usize, 0), recorder.calls);
    try std.testing.expectEqual(@as(u64, 1), stats.auto_aborted);
    try std.testing.expectEqual(@as(u64, 2), stats.kept_recent_pending);
    try std.testing.expectEqual(transactions_mod.TxnStatus.pending, try manager.getTransactionStatus(unprepared));
    try std.testing.expectEqual(transactions_mod.TxnStatus.pending, try manager.getTransactionStatus(prepared));
    try std.testing.expectEqual(transactions_mod.TxnStatus.aborted, try manager.getTransactionStatus(ordinary));
}

test "transaction recovery delegates stale coordinator abort to replicated resolver" {
    try staleCoordinatorRecovery(false);
}

test "transaction recovery external decision owner prevents replicated timeout abort" {
    try staleCoordinatorRecovery(true);
}

fn staleCoordinatorRecovery(external: bool) !void {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "coordinator" });
    defer runtime_store.deinit();

    const txn_id: transactions_mod.TxnId = @splat(7);
    var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
    defer manager.deinit();
    const external_owner: ?transactions_mod.ExternalDecisionOwner = if (external) .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 } else null;
    try manager.initTransactionWithParticipantsCreatedAtRoleAndRetentionExtraBatch(
        txn_id,
        10_000,
        1_000,
        &.{ "table2:4:docs:group:7", "table2:4:docs:group:8" },
        true,
        external,
        .{ .external_decision_owner = external_owner },
    );
    try manager.writeIntentsExtraBatch(txn_id, &.{.{ .key = "doc:a", .value = "{}" }}, &.{}, .{ .external_decision_owner = external_owner });

    const Recorder = struct {
        calls: usize = 0,
        expected_txn_id: transactions_mod.TxnId,
        fn resolve(ptr: *anyopaque, actual_txn_id: transactions_mod.TxnId, participant: []const u8, status: transactions_mod.TxnStatus, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(self.expected_txn_id, actual_txn_id);
            try std.testing.expectEqualStrings("table2:4:docs:group:7", participant);
            try std.testing.expectEqual(transactions_mod.TxnStatus.aborted, status);
        }
    };
    var recorder = Recorder{ .expected_txn_id = txn_id };
    var clock = platform_clock.ManualClock{};
    clock.setRealtimeNs(5_000);
    const stats = try recoverOnce(alloc, &runtime_store, .{
        .enabled = true,
        .cutoff_ns = 3_000,
        .clock = clock.clock(),
        .resolver_ctx = &recorder,
        .resolve_participant_fn = Recorder.resolve,
    });
    try std.testing.expectEqual(@as(usize, if (external) 0 else 1), recorder.calls);
    try std.testing.expectEqual(@as(u64, if (external) 0 else 1), stats.notification_attempts);
    try std.testing.expectEqual(@as(u64, 0), stats.auto_aborted);
    try std.testing.expectEqual(transactions_mod.TxnStatus.pending, try manager.getTransactionStatus(txn_id));
}

test "replicated recovery is coordinator-owned and acknowledges through hooks" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "replicated-coordinator" });
    defer runtime_store.deinit();

    const txn_id: transactions_mod.TxnId = @splat(6);
    const coordinator = "table2:4:docs:group:7";
    const remote = "table2:4:docs:group:8";
    var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
    defer manager.deinit();
    try manager.initTransactionWithParticipantsCreatedAtRoleAndRetention(
        txn_id,
        1_000,
        1_000,
        &.{ coordinator, remote },
        true,
        true,
    );
    try manager.resolveIntents(txn_id, .committed, 2_000);

    const Recorder = struct {
        resolve_calls: usize = 0,
        ack_calls: usize = 0,
        cleanup_calls: usize = 0,

        fn owns(_: *anyopaque, owner: []const u8) bool {
            std.testing.expectEqualStrings(coordinator, owner) catch return false;
            return true;
        }

        fn resolve(ptr: *anyopaque, actual_txn_id: transactions_mod.TxnId, participant: []const u8, status: transactions_mod.TxnStatus, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.resolve_calls += 1;
            try std.testing.expectEqual(txn_id, actual_txn_id);
            try std.testing.expect(std.mem.eql(u8, remote, participant) or std.mem.eql(u8, coordinator, participant));
            try std.testing.expectEqual(transactions_mod.TxnStatus.committed, status);
        }

        fn acknowledge(ptr: *anyopaque, actual_txn_id: transactions_mod.TxnId, owner: []const u8, participant: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.ack_calls += 1;
            try std.testing.expectEqual(txn_id, actual_txn_id);
            try std.testing.expectEqualStrings(coordinator, owner);
            try std.testing.expect(std.mem.eql(u8, remote, participant) or std.mem.eql(u8, coordinator, participant));
        }

        fn cleanup(ptr: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.cleanup_calls += 1;
        }
    };

    var recorder = Recorder{};
    var clock = platform_clock.ManualClock{};
    clock.setRealtimeNs(10_000);
    const stats = try recoverOnce(alloc, &runtime_store, .{
        .enabled = true,
        .clock = clock.clock(),
        .cutoff_ns = 1_000,
        .retained_terminal_ns = 20_000,
        .resolver_ctx = &recorder,
        .resolve_participant_fn = Recorder.resolve,
        .replicated_metadata = true,
        .owns_recovery_fn = Recorder.owns,
        .acknowledge_participant_fn = Recorder.acknowledge,
        .cleanup_transaction_fn = Recorder.cleanup,
    });
    try std.testing.expectEqual(@as(usize, 1), recorder.resolve_calls);
    try std.testing.expectEqual(@as(usize, 1), recorder.ack_calls);
    try std.testing.expectEqual(@as(usize, 0), recorder.cleanup_calls);
    try std.testing.expectEqual(@as(u64, 1), stats.notification_successes);

    // Recovery requested remote propagation only. It neither invented the
    // stable API handoff acknowledgement for the coordinator itself nor
    // mutated coordinator metadata behind Raft's back.
    const unresolved = try manager.getUnresolvedParticipants(alloc, txn_id);
    defer transactions_mod.freeParticipantList(alloc, unresolved);
    try std.testing.expectEqual(@as(usize, 2), unresolved.len);
    try std.testing.expectEqualStrings(coordinator, unresolved[0]);
    try std.testing.expectEqualStrings(remote, unresolved[1]);

    // After the complete stable-session retry window, storage recovery is the
    // final safety net for a permanently lost node-local API registry.
    clock.setRealtimeNs(30_000);
    const expired_stats = try recoverOnce(alloc, &runtime_store, .{
        .enabled = true,
        .clock = clock.clock(),
        .cutoff_ns = 1_000,
        .retained_terminal_ns = 20_000,
        .resolver_ctx = &recorder,
        .resolve_participant_fn = Recorder.resolve,
        .replicated_metadata = true,
        .owns_recovery_fn = Recorder.owns,
        .acknowledge_participant_fn = Recorder.acknowledge,
        .cleanup_transaction_fn = Recorder.cleanup,
    });
    try std.testing.expectEqual(@as(usize, 3), recorder.resolve_calls);
    try std.testing.expectEqual(@as(usize, 3), recorder.ack_calls);
    try std.testing.expectEqual(@as(usize, 1), recorder.cleanup_calls);
    try std.testing.expectEqual(@as(u64, 2), expired_stats.notification_successes);
}

test "transaction recovery executes production pass on borrowed VoprIo" {
    const vopr = @import("vopr");
    const alloc = std.testing.allocator;
    var vopr_io = try vopr.vopr_io.VoprIo.init(.{
        .required = .of(&.{ .clock_read, .task_scheduling, .synchronization, .sleep }),
    });
    defer vopr_io.deinit();

    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime_store = try backend.runtimeStore(alloc, .{ .name = "vopr-transaction-recovery" });
    defer runtime_store.deinit();
    var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
    defer manager.deinit();
    const txn_id: transactions_mod.TxnId = @splat(6);
    try manager.initTransaction(txn_id, 1_000);

    var runtime_owners_closed = false;
    var backend_runtime = try background_runtime_mod.BackendRuntimeHandle.init(alloc, .{
        .backend = .manual,
        .borrowed_io = .{ .general = vopr_io.io() },
    });
    defer if (!runtime_owners_closed) backend_runtime.deinit();
    var clock = platform_clock.ManualClock{};
    clock.setRealtimeNs(5_000);
    var resolver_ctx: u8 = 0;
    var runtime = try Runtime.init(alloc, &runtime_store, backend_runtime.ptr(), .{
        .enabled = true,
        .cutoff_ns = 3_000,
        .clock = clock.clock(),
        .resolver_ctx = &resolver_ctx,
        .resolve_participant_fn = TestResolver.resolve,
    });
    defer if (!runtime_owners_closed) runtime.deinit();

    try runtime.runOnce();
    try std.testing.expectEqual(transactions_mod.TxnStatus.aborted, try manager.getTransactionStatus(txn_id));
    try std.testing.expectEqual(@as(u64, 1), runtime.stats().runs);
    var lifecycle_ok = false;
    const Lifecycle = struct {
        fn run(target: *Runtime, backend_owner: *background_runtime_mod.BackendRuntimeHandle, closed: *bool, passed: *bool) void {
            // Shared executor ownership outlives the registration. Drain both
            // inside VoprIo before requiring the scheduler to be quiescent.
            defer {
                target.deinit();
                backend_owner.deinit();
                closed.* = true;
            }
            target.start() catch return;
            if (!target.isStarted()) return;
            if (!target.pause()) return;
            if (target.isStarted()) return;
            target.resumeAfterPause() catch return;
            if (!target.isStarted()) return;
            if (!target.stop()) return;
            if (target.isStarted()) return;
            passed.* = true;
        }
    };
    _ = vopr_io.io().async(Lifecycle.run, .{ &runtime, &backend_runtime, &runtime_owners_closed, &lifecycle_ok });
    const scheduler = vopr_io.scheduler();
    var enabled: vopr.transition.List = .{};
    defer enabled.deinit(alloc);
    var events: vopr.event.Sink = .{};
    defer events.deinit(alloc);
    while (!scheduler.quiescent()) {
        enabled.items.clearRetainingCapacity();
        try scheduler.enumerateReady(&enabled, alloc);
        try enabled.canonicalize();
        try std.testing.expect(enabled.items.items.len != 0);
        try scheduler.executeReady(enabled.items.items[0].id, &events, alloc);
    }
    try std.testing.expect(lifecycle_ok);
    try vopr_io.ensureNoCapabilityViolation();
}

test "transaction recovery worker retries a notified coordinator behind the scan cursor on borrowed VoprIo" {
    const vopr = @import("vopr");
    const alloc = std.testing.allocator;
    const identity = transactions_mod.RecoveryOwner{ .lineage = @splat(6), .incarnation = @splat(7) };
    const id: transactions_mod.TxnId = @splat(11);
    const Probe = struct {
        calls: usize = 0,

        fn owns(_: *anyopaque, _: []const u8) bool {
            return false;
        }
        fn ack(_: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: []const u8) !void {
            unreachable;
        }
        fn cleanup(_: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: u64, _: u64) !void {
            unreachable;
        }
        fn enqueue(ptr: *anyopaque, owner: transactions_mod.RecoveryOwner, decision: transactions_mod.CoordinatorDecision, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(identity, owner);
            try std.testing.expectEqual(id, decision.id);
            try std.testing.expectEqual(transactions_mod.TxnStatus.aborted, decision.status);
            self.calls += 1;
            if (self.calls == 1) return error.ResourceBudgetExceeded;
        }

        fn run(io: std.Io) !void {
            const native = @import("antfly_local_sources").storage_statement_read_fence;
            var backend = mem_backend.Backend.init(alloc, .{});
            defer backend.close();
            var store = try backend.runtimeStore(alloc, .{ .name = "vopr-point-recovery" });
            defer store.deinit();
            var manager = try transactions_mod.TxnManager.init(alloc, &store);
            defer manager.deinit();
            {
                var write = try store.beginWrite();
                errdefer write.abort();
                _ = try native.test_receipts.stageVisibility(&write, .{ .owner = identity, .term = 1, .index = 1, .predecessor = 0 }, .{ .baseline = native.timeline.Time.tick(1) });
                try write.commit();
            }
            // Leave a second record ahead of the one-record page cursor.
            for ([_]transactions_mod.TxnId{ id, @splat(12) }) |key|
                try manager.initTransactionWithParticipantsCreatedAtAndRole(key, 100, 100, &.{ "A", "B" }, true);

            var owner = try background_runtime_mod.BackendRuntimeHandle.init(alloc, .{
                .backend = .manual,
                .borrowed_io = .{ .general = io },
            });
            defer owner.deinit();
            var clock = platform_clock.ManualClock{ .now_realtime_ns = 500 };
            var probe: @This() = .{};
            const config = Config{
                .enabled = true,
                .interval_ms = 60_000,
                .max_records_per_run = 1,
                .replicated_metadata = true,
                .clock = clock.clock(),
                .resolver_ctx = &probe,
                .resolve_participant_fn = TestResolver.resolve,
                .owns_recovery_fn = owns,
                .acknowledge_participant_fn = ack,
                .cleanup_transaction_fn = cleanup,
                .enqueue_timeline_fn = enqueue,
            };
            // Notifications need both replication and a queue callback.
            for ([_]bool{ false, true }) |replicated| {
                var scan_only = config;
                scan_only.replicated_metadata = replicated;
                if (replicated) scan_only.enqueue_timeline_fn = null;
                var scanner = try Runtime.init(alloc, &store, owner.ptr(), scan_only);
                defer scanner.deinit();
                scanner.notifyDelivery(id);
                try std.testing.expectEqual(0, scanner.delivery_schedule.count);
            }
            var runtime = try Runtime.init(alloc, &store, owner.ptr(), config);
            defer runtime.deinit();
            try runtime.start();
            // Let the initial pass park while the coordinator is still pending.
            try io.sleep(.fromMilliseconds(1), .awake);
            try std.testing.expectEqual(1, runtime.stats().runs);
            try std.testing.expectEqual(@as(?transactions_mod.TxnId, id), runtime.scan_after);

            _ = try manager.resolveIntentsWithExtraBatch(id, .aborted, 200, .{
                .timeline_decision = .{ .entry = .{ .owner = identity, .term = 1, .index = 2, .predecessor = 1 }, .commit = null },
            });
            runtime.notifyDelivery(id);
            try io.sleep(.fromMilliseconds(249), .awake);
            try std.testing.expectEqual(0, probe.calls);
            try io.sleep(.fromMilliseconds(2), .awake);
            try std.testing.expectEqual(1, probe.calls);
            try io.sleep(.fromMilliseconds(250), .awake);
            try std.testing.expectEqual(2, probe.calls);
            const stats = runtime.stats();
            try std.testing.expectEqual(3, stats.runs);
            try std.testing.expectEqual(1, stats.notification_failures);
            try std.testing.expectEqual(0, stats.notification_successes);
            try std.testing.expectEqual(@as(?transactions_mod.TxnId, id), runtime.scan_after);
        }
    };

    var sim = try vopr.vopr_io.VoprIo.init(.{
        .required = .of(&.{ .clock_read, .task_scheduling, .synchronization, .sleep }),
    });
    defer sim.deinit();
    var future = try sim.io().concurrent(Probe.run, .{sim.io()});
    errdefer _ = sim.cancelAndDrainTasksForTeardown(alloc, 128) catch {};
    const scheduler = sim.scheduler();
    var enabled: vopr.transition.List = .{};
    defer enabled.deinit(alloc);
    var events: vopr.event.Sink = .{};
    defer events.deinit(alloc);
    for (0..128) |_| {
        if (scheduler.quiescent()) break;
        enabled.items.clearRetainingCapacity();
        try scheduler.enumerateReady(&enabled, alloc);
        try enabled.canonicalize();
        try std.testing.expect(enabled.items.items.len != 0);
        // Drain runnable work before advancing to the next virtual deadline.
        const next = for (enabled.items.items) |candidate| {
            if (!std.mem.eql(u8, candidate.name, "vopr-io.time_advance")) break candidate;
        } else enabled.items.items[0];
        try scheduler.executeReady(next.id, &events, alloc);
    }
    try std.testing.expect(scheduler.quiescent());
    try future.await(sim.io());
    try sim.ensureNoCapabilityViolation();
}

test "replicated recovery batches proven followers preserves uncertain debt and retains self handoff" {
    const alloc = std.testing.allocator;
    const Recorder = struct {
        const Mode = enum { success, unsupported, unknown, committed_reply_loss, revoked_scope };
        manager: *transactions_mod.TxnManager,
        mode: Mode,
        batches: usize = 0,
        singles: usize = 0,
        cleanups: usize = 0,
        scope_open: bool = false,
        revoked: bool = false,
        closed: usize = 0,
        fn openScope(ptr: *anyopaque, owner: []const u8) !?@import("server_transaction_recovery_contract.zig").Scope {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("owner", owner);
            try std.testing.expect(!self.scope_open);
            self.scope_open = true;
            return .{ .ctx = ptr, .close = closeScope };
        }
        fn closeScope(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            std.debug.assert(self.scope_open);
            self.scope_open = false;
            self.closed += 1;
        }
        fn owns(_: *anyopaque, owner: []const u8) bool {
            return std.mem.eql(u8, owner, "owner");
        }
        fn resolve(ptr: *anyopaque, _: transactions_mod.TxnId, participant: []const u8, _: transactions_mod.TxnStatus, _: u64) !void {
            if (std.mem.eql(u8, participant, "failed")) return error.GroupLeaderUnavailable;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.mode == .revoked_scope) {
                try std.testing.expect(self.scope_open);
                self.revoked = true;
            }
        }
        fn single(ptr: *anyopaque, txn: transactions_mod.TxnId, owner: []const u8, participant: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings("owner", owner);
            self.singles += 1;
            try self.manager.markParticipantResolved(txn, participant);
        }
        fn many(ptr: *anyopaque, txn: transactions_mod.TxnId, owner: []const u8, participants: []const []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.batches += 1;
            try std.testing.expectEqualStrings("owner", owner);
            try std.testing.expect(participants.len > 0 and participants.len <= 64);
            for (participants) |participant| try std.testing.expect(!std.mem.eql(u8, participant, "failed") and !std.mem.eql(u8, participant, "owner"));
            switch (self.mode) {
                .unsupported => return error.UnsupportedOperation,
                .unknown => return error.RaftBatchWriteOutcomeUnknown,
                .committed_reply_loss => {
                    try self.manager.markParticipantsResolvedExtraBatch(txn, participants, .{});
                    return error.RaftBatchWriteOutcomeUnknown;
                },
                .revoked_scope => {
                    try std.testing.expect(self.scope_open and self.revoked);
                    return error.ShardWorkChanged;
                },
                .success => try self.manager.markParticipantsResolvedExtraBatch(txn, participants, .{}),
            }
        }
        fn cleanup(ptr: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: u64, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.cleanups += 1;
        }
    };
    var participants: [132][]const u8 = undefined;
    participants[0] = "owner";
    participants[1] = "failed";
    var initialized: usize = 2;
    defer for (participants[2..initialized]) |participant| alloc.free(participant);
    for (participants[2..], 0..) |*participant, i| {
        participant.* = try std.fmt.allocPrint(alloc, "member-{d}", .{i});
        initialized += 1;
    }
    for ([_]Recorder.Mode{ .success, .unsupported, .unknown, .committed_reply_loss, .revoked_scope }) |mode| {
        var backend = mem_backend.Backend.init(alloc, .{});
        defer backend.close();
        var runtime_store = try backend.runtimeStore(alloc, .{});
        defer runtime_store.deinit();
        var manager = try transactions_mod.TxnManager.init(alloc, &runtime_store);
        defer manager.deinit();
        const txn: transactions_mod.TxnId = @splat(37);
        try manager.initTransactionWithParticipantsCreatedAtRoleAndRetention(txn, 1000, 1000, &participants, true, true);
        try manager.resolveIntents(txn, .committed, 2000);
        var recorder: Recorder = .{ .manager = &manager, .mode = mode };
        var clock: platform_clock.ManualClock = .{};
        clock.setRealtimeNs(5000);
        const stats = try recoverOnce(alloc, &runtime_store, .{
            .enabled = true,
            .clock = clock.clock(),
            .cutoff_ns = 3000,
            .resolver_ctx = &recorder,
            .replicated_metadata = true,
            .owns_recovery_fn = Recorder.owns,
            .open_scope_fn = if (mode == .revoked_scope) Recorder.openScope else null,
            .resolve_participant_fn = Recorder.resolve,
            .acknowledge_participant_fn = Recorder.single,
            .acknowledge_participants_fn = Recorder.many,
            .cleanup_transaction_fn = Recorder.cleanup,
        });
        try std.testing.expectEqual(@as(usize, 3), recorder.batches);
        try std.testing.expectEqual(@as(usize, if (mode == .unsupported) 130 else 0), recorder.singles);
        try std.testing.expectEqual(@as(usize, 0), recorder.cleanups);
        try std.testing.expectEqual(@as(usize, if (mode == .revoked_scope) 1 else 0), recorder.closed);
        try std.testing.expectEqual(@as(u64, if (mode == .unknown or mode == .committed_reply_loss or mode == .revoked_scope) 131 else 1), stats.notification_failures);
        const unresolved = try manager.getUnresolvedParticipants(alloc, txn);
        defer transactions_mod.freeParticipantList(alloc, unresolved);
        try std.testing.expectEqual(@as(usize, if (mode == .unknown or mode == .revoked_scope) 132 else 2), unresolved.len);
        try std.testing.expectEqual(transactions_mod.TxnStatus.committed, try manager.getTransactionStatus(txn));
    }
}

pub fn runDbRecoveryOnce(self: *@import("antfly_source_root").antfly_sources.physical_db.DB, config: Config) !types.TransactionRecoveryStats {
    var replication_mutation = try self.admitTransactionRecovery();
    defer if (replication_mutation) |*lease| lease.release();
    if (!config.enabled) return .{};
    if (config.replicated_metadata) {
        return try recoverOnce(
            self.alloc,
            self.core.batchExecutionResources().store,
            config,
        );
    }
    if (config.resolve_participant_fn == null or config.resolver_ctx == null) return error.MissingParticipantResolver;
    const now_ns = config.clock.nowRealtimeNs();
    const resolved_finalized = try self.recoverFinalizedTransactionIntents(now_ns);

    var recovery_stats: types.TransactionRecoveryStats = .{
        .enabled = true,
        .lease_owned = config.lease_owned,
        .runs = 1,
        .resolved_finalized = resolved_finalized,
        .last_run_ns = now_ns,
    };

    // Notification may perform network I/O or route back to this DB. Keep
    // it entirely outside the apply lock and acknowledge each successful
    // delivery with a separate short, idempotent locked update.
    const txns = try self.core.listTransactions(self.alloc);
    defer self.alloc.free(txns);
    for (txns) |txn| {
        if (txn.status == .pending) continue;
        const unresolved = self.core.getUnresolvedTransactionParticipants(self.alloc, txn.txn_id) catch |err| switch (err) {
            transactions_mod.TxnError.TxnNotFound => continue,
            else => return err,
        };
        defer transactions_mod.freeParticipantList(self.alloc, unresolved);
        var acknowledged: [64][]const u8 = undefined;
        var acknowledged_count: usize = 0;
        for (unresolved) |participant| {
            recovery_stats.notification_attempts += 1;
            const is_local = if (config.local_participant) |local| std.mem.eql(u8, local, participant) else false;
            if (!is_local) resolveParticipant(config, txn, participant) catch {
                recovery_stats.notification_failures += 1;
                continue;
            };
            acknowledged[acknowledged_count] = participant;
            acknowledged_count += 1;
            if (acknowledged_count == acknowledged.len) {
                self.markTransactionParticipantsResolved(txn.txn_id, acknowledged[0..acknowledged_count]) catch |err| switch (err) {
                    transactions_mod.TxnError.TxnNotFound => {},
                    else => return err,
                };
                recovery_stats.notification_successes += acknowledged_count;
                acknowledged_count = 0;
            }
        }
        if (acknowledged_count != 0) {
            self.markTransactionParticipantsResolved(txn.txn_id, acknowledged[0..acknowledged_count]) catch |err| switch (err) {
                transactions_mod.TxnError.TxnNotFound => {},
                else => return err,
            };
            recovery_stats.notification_successes += acknowledged_count;
        }
    }

    // Serialize presumed-abort and metadata cleanup with prepare/resolve,
    // but do not hold the lock across participant callbacks above.
    const local_stats = try self.recoverLocalTransactionRecords(now_ns -| config.cutoff_ns, now_ns);
    recovery_stats.scanned_records = local_stats.scanned_records;
    recovery_stats.auto_aborted = local_stats.auto_aborted;
    recovery_stats.resolved_finalized += local_stats.resolved_finalized;
    recovery_stats.cleaned_records = local_stats.cleaned_records;
    recovery_stats.kept_recent_pending = local_stats.kept_recent_pending;
    recovery_stats.deferred_unresolved = local_stats.deferred_unresolved;
    return recovery_stats;
}

const local_contract = @import("antfly_local_sources").storage_db_transaction_recovery_contract;

/// Config and its callback contexts must outlive DB initialization. The
/// constructed runtime snapshots Config and retains only its borrowed contexts.
pub fn borrowedConfig(config: *const Config) local_contract.Config {
    return .{ .enabled = config.enabled, .factory = .{ .ptr = @constCast(config), .create = createBorrowedRuntime } };
}
fn createBorrowedRuntime(ptr: *anyopaque, alloc: Allocator, store: backend_erased.Store, background: *background_runtime_mod.BackendRuntime, context: local_contract.CreateContext) !local_contract.OwnedRuntime {
    const config: *const Config = @ptrCast(@alignCast(ptr));
    return try createOwnedRuntime(config.*, alloc, store, background, context);
}

/// Keep configuration construction in the server owner whose borrowed context
/// already outlives the DB. No server DTO or coordinator policy enters DB.
pub fn configFor(comptime Context: type, ptr: *Context, comptime get: anytype) local_contract.Config {
    const Adapter = struct {
        fn create(raw: *anyopaque, alloc: Allocator, store: backend_erased.Store, background: *background_runtime_mod.BackendRuntime, context: local_contract.CreateContext) !local_contract.OwnedRuntime {
            const owner: *Context = @ptrCast(@alignCast(raw));
            return try createOwnedRuntime(get(owner), alloc, store, background, context);
        }
    };
    return .{ .enabled = get(ptr).enabled, .factory = .{ .ptr = ptr, .create = Adapter.create } };
}
fn createOwnedRuntime(config: Config, alloc: Allocator, store: backend_erased.Store, background: *background_runtime_mod.BackendRuntime, context: local_contract.CreateContext) !local_contract.OwnedRuntime {
    var effective = config;
    effective.resolution_extra_hooks = context.resolution_extra_hooks;
    effective.local_resolution_ctx = context.local_resolution_ctx;
    effective.resolve_local_fn = context.resolve_local_fn;
    const owner = try alloc.create(OwnedServerRuntime);
    errdefer alloc.destroy(owner);
    // The engine owns this adapter; Runtime snapshots the borrowed handle.
    var borrowed_store = store;
    owner.* = .{ .alloc = alloc, .runtime = try Runtime.init(alloc, &borrowed_store, background, effective) };
    return .{ .ptr = owner, .vtable = &OwnedServerRuntime.vtable };
}
const OwnedServerRuntime = struct {
    alloc: Allocator,
    runtime: Runtime,
    fn owner(ptr: *anyopaque) *@This() {
        return @ptrCast(@alignCast(ptr));
    }
    pub fn deinit(ptr: *anyopaque) void {
        const self = owner(ptr);
        const alloc = self.alloc;
        self.runtime.deinit();
        alloc.destroy(self);
    }
    fn start(ptr: *anyopaque) anyerror!void {
        return try owner(ptr).runtime.start();
    }
    fn stop(ptr: *anyopaque) bool {
        return owner(ptr).runtime.stop();
    }
    fn pause(ptr: *anyopaque) bool {
        return owner(ptr).runtime.pause();
    }
    fn resumeAfterPause(ptr: *anyopaque) anyerror!void {
        return try owner(ptr).runtime.resumeAfterPause();
    }
    fn ensureRunning(ptr: *anyopaque) anyerror!bool {
        return try owner(ptr).runtime.ensureRunning();
    }
    fn isStarted(ptr: *anyopaque) bool {
        return owner(ptr).runtime.isStarted();
    }
    fn teardown(ptr: *anyopaque) void {
        return owner(ptr).runtime.beginTeardown();
    }
    fn stats(ptr: *anyopaque) types.TransactionRecoveryStats {
        return owner(ptr).runtime.stats();
    }
    fn runOnce(ptr: *anyopaque) anyerror!void {
        return try owner(ptr).runtime.runOnce();
    }
    fn notifyDelivery(ptr: *anyopaque, id: transactions_mod.TxnId) void {
        owner(ptr).runtime.notifyDelivery(id);
    }
    const vtable: local_contract.OwnedRuntime.VTable = .{
        .notify_delivery = notifyDelivery,
        .deinit = deinit,
        .start = start,
        .stop = stop,
        .pause = pause,
        .resume_after_pause = resumeAfterPause,
        .ensure_running = ensureRunning,
        .is_started = isStarted,
        .teardown = teardown,
        .stats = stats,
        .run_once = runOnce,
    };
};

/// Inspect the owned server configuration only in server integration fixtures.
pub const test_support = if (builtin.is_test) struct {
    pub fn runtimeConfig(runtime: *@import("antfly_local_sources").storage_db_maintenance_transaction_runtime.Runtime) Config {
        return OwnedServerRuntime.owner(runtime.external.?.ptr).runtime.config;
    }
} else struct {};

test "transaction recovery external terminal delivery preserves admission and uncertain debt" {
    const a = std.testing.allocator;
    var backend = mem_backend.Backend.init(a, .{});
    defer backend.close();
    var store = try backend.runtimeStore(a, .{});
    defer store.deinit();
    var manager = try transactions_mod.TxnManager.init(a, &store);
    defer manager.deinit();
    const id: transactions_mod.TxnId = @splat(63);
    const admission: transactions_mod.ExternalDecisionOwner = .{ .metadata_incarnation = @splat('1'), .operation_id = @splat(2), .admission_digest = @splat(3), .expires_at_unix_ns = 1000 };
    try manager.initTransactionWithParticipantsCreatedAtRoleAndRetentionExtraBatch(id, 10, 1, &.{ "coordinator", "follower" }, true, true, .{ .external_decision_owner = admission });
    try manager.writeIntentsExtraBatch(id, &.{}, &.{}, .{ .external_decision_owner = admission });
    try manager.activateExternalDecision(id, admission, .{});
    _ = try manager.resolveIntentsWithExtraBatch(id, .committed, 20, .{ .external_decision_owner = admission });
    const Recorder = struct {
        fail: bool = true,
        calls: usize = 0,
        fn ordinary(_: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: transactions_mod.TxnStatus, _: u64) !void {
            return error.UnexpectedOrdinaryResolution;
        }
        fn external(ptr: *anyopaque, txn: transactions_mod.TxnId, _: []const u8, status: transactions_mod.TxnStatus, version: u64, owner: transactions_mod.ExternalDecisionOwner) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(id, txn);
            try std.testing.expectEqual(transactions_mod.TxnStatus.committed, status);
            try std.testing.expectEqual(@as(u64, 20), version);
            try std.testing.expect(admission.eql(owner));
            self.calls += 1;
            if (self.fail) return error.Timeout;
        }
    };
    var recorder: Recorder = .{};
    var config: Config = .{ .enabled = true, .resolver_ctx = &recorder, .resolve_participant_fn = Recorder.ordinary };
    const unsupported = try runRecoveryPageWithConfig(a, store, config, 30, null, 1);
    try std.testing.expectEqual(@as(u64, 1), unsupported.notification_failures);
    config.resolve_external_participant_fn = Recorder.external;
    const uncertain = try runRecoveryPageWithConfig(a, store, config, 30, null, 1);
    try std.testing.expectEqual(@as(u64, 1), uncertain.notification_failures);
    const debt = try manager.getUnresolvedParticipants(a, id);
    defer transactions_mod.freeParticipantList(a, debt);
    try std.testing.expectEqual(@as(usize, 2), debt.len);
    recorder.fail = false;
    const complete = try runRecoveryPageWithConfig(a, store, config, 30, null, 1);
    try std.testing.expectEqual(@as(u64, 1), complete.notification_successes);
    const drained = try manager.getUnresolvedParticipants(a, id);
    defer transactions_mod.freeParticipantList(a, drained);
    try std.testing.expectEqual(@as(usize, 1), drained.len);
    try std.testing.expectEqualStrings("coordinator", drained[0]);
    try std.testing.expectEqual(@as(usize, 2), recorder.calls);
    // Expiry of an ordinary retry window cannot substitute for the GID
    // registry's durable terminal handoff, including after all remote ACKs.
    const later = try runRecoveryPageWithConfig(a, store, config, std.math.maxInt(u64), null, 1);
    try std.testing.expectEqual(@as(u64, 0), later.notification_attempts);
    try std.testing.expectEqual(transactions_mod.TxnStatus.committed, try manager.getTransactionStatus(id));
    try manager.markParticipantResolved(id, "coordinator");
    _ = try runRecoveryPageWithConfig(a, store, config, std.math.maxInt(u64), null, 1);
    try std.testing.expectError(error.TxnNotFound, manager.getTransactionStatus(id));
    try std.testing.expectError(error.ExternalTransactionAdmissionExpired, manager.initTransactionWithParticipantsCreatedAtRoleAndRetentionExtraBatch(id, 10, 1, &.{ "coordinator", "follower" }, true, true, .{ .external_decision_owner = admission }));
}

test "transaction recovery completion enqueue preserves retained ownership and never uses legacy resolver" {
    try checkCompletionRecoveryEnqueue(false);
    try checkCompletionRecoveryEnqueue(true);
}

fn checkCompletionRecoveryEnqueue(ordered: bool) !void {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const completion = transactions_mod.completion;
    var backend = mem_backend.Backend.init(a, .{});
    defer backend.close();
    var store = try local.storage_docstore.DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    const namespace: [24]u8 = @splat(1);
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(&local.storage_internal_keys.identity_namespace_key, &namespace);
        try local.storage_source_authority.bind(&txn, .raft, namespace);
        _ = try local.storage_committed_history.admit(&txn, namespace, @splat(2), 4 * 1024 * 1024, 1000, 1);
        try txn.commit();
    }
    const owner: completion.RoutedOwner = .{ .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .namespace = namespace, .table_binding = @splat(3), .root_generation = 4, .group_id = 9, .topology_epoch = 5 };
    const members = [_]completion.Participant{.{ .namespace = namespace, .owner_fence = owner.digest(), .roles = completion.Roles.guards, .input_digest = @splat(6), .locator = "coordinator", .routed_owner = owner }};
    const admission: completion.Admission = .{ .version = 3, .transaction_id = @splat(7), .admission_digest = @splat(8), .coordinator_namespace = namespace, .coordinator_fence = owner.digest(), .participants = &members };
    var manager = try transactions_mod.TxnManager.init(a, &store);
    defer manager.deinit();
    if (ordered) {
        var write = try store.beginWriteTxn();
        errdefer write.abort();
        const receipts = local.storage_db_apply_receipts;
        _ = try receipts.stageVisibility(&write, .{
            .owner = .{ .lineage = @splat(3), .incarnation = @splat(4) },
            .term = 1,
            .index = 1,
            .predecessor = 0,
        }, .{ .baseline = local.storage_statement_read_fence.timeline.Time.tick(1) });
        try write.commit();
    }
    try manager.initTransactionWithCompletionAdmission(admission, 10, 11, true, .{});
    const Recorder = struct {
        enqueued: usize = 0,
        legacy: usize = 0,
        owns: bool = true,
        request: ?local.storage_history_recovery_wire.Request = null,
        fn enqueue(ptr: *anyopaque, request: local.storage_history_recovery_wire.Request) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try request.validate();
            self.enqueued += 1;
            // Only scalar fields are inspected after the borrowed callback.
            self.request = request;
        }
        fn resolve(ptr: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: transactions_mod.TxnStatus, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.legacy += 1;
        }
        fn ownsRecovery(ptr: *anyopaque, _: []const u8) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.owns;
        }
        fn ack(_: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: []const u8) !void {
            return error.TestUnexpectedResult;
        }
        fn cleanup(_: *anyopaque, _: transactions_mod.TxnId, _: []const u8, _: u64, _: u64) !void {
            return error.TestUnexpectedResult;
        }
    };
    var recorder: Recorder = .{};
    var clock = platform_clock.ManualClock{};
    clock.setRealtimeNs(5000);
    var config: Config = .{ .enabled = true, .replicated_metadata = true, .cutoff_ns = 1000, .clock = clock.clock(), .resolver_ctx = &recorder, .resolve_participant_fn = Recorder.resolve, .owns_recovery_fn = Recorder.ownsRecovery, .acknowledge_participant_fn = Recorder.ack, .cleanup_transaction_fn = Recorder.cleanup, .enqueue_completion_fn = Recorder.enqueue };
    const stats = try recoverOnce(a, &store, config);
    try std.testing.expectEqual(@as(usize, 1), recorder.enqueued);
    try std.testing.expectEqual(owner, recorder.request.?.owner);
    try std.testing.expectEqual(admission.digest(), recorder.request.?.admission_digest);
    try std.testing.expectEqual(@as(u64, 4000), recorder.request.?.abort_before_ns);
    try std.testing.expectEqual(@as(u64, 0), stats.cleaned_records);
    try std.testing.expectEqual(transactions_mod.TxnStatus.pending, try manager.getTransactionStatus(admission.transaction_id));
    recorder.owns = false;
    _ = try recoverOnce(a, &store, config);
    try std.testing.expectEqual(@as(usize, 1), recorder.enqueued);
    recorder.owns = true;
    config.enqueue_completion_fn = null;
    _ = try recoverOnce(a, &store, config);
    config.replicated_metadata = false;
    _ = try recoverOnce(a, &store, config);
    try std.testing.expectEqual(@as(usize, 0), recorder.legacy);
    try std.testing.expectEqual(transactions_mod.TxnStatus.pending, try manager.getTransactionStatus(admission.transaction_id));
}
