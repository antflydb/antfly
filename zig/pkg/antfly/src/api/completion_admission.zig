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

//! Normal transaction admission over the same qualified ports as recovery.
const std = @import("std");
const local = @import("antfly_local_sources");
const types = local.storage_db_selected_root.db.types;
const plan_mod = @import("completion_plan.zig");
const completion = plan_mod.completion;
const catalog_api = @import("table_catalog.zig");
const metadata = @import("../metadata/api.zig");
const Context = local.api_operation.RequestContext;
const A = std.mem.Allocator;
const HistoryOwners = @import("history_owner_operations.zig");
const HistoryControls = @import("history_control_operations.zig");
pub const Input = struct {
    table_name: []const u8,
    group_id: u64,
    topology_epoch: u64,
    intent: types.TransactionIntentRequest,
};
pub const Result = struct {
    coordinator_group_id: u64,
    coordinator_table_name: []const u8,
    propagation_pending: bool,
    visibility_pending: bool = false,
    visibility_retry_pending: bool = false,
    visibility_repair_required: bool = false,

    fn visibilityFailure(self: *Result, err: anyerror) void {
        self.visibility_pending = true;
        if (err == error.EnrichmentWorkerFailed) self.visibility_repair_required = true else self.visibility_retry_pending = true;
    }
};
const Route = struct { owner: completion.RoutedOwner, fence: metadata.CatalogRouteFence, table_name: []const u8, retention_limit_bytes: u64 };
const Captured = struct { input: plan_mod.Input, fence: metadata.CatalogRouteFence, table_name: []const u8, retention_limit_bytes: u64 };
/// The owned admission inputs, frozen before any transaction begins. Source
/// delivery retains the encoded plan before invoking commitPrepared.
pub const Prepared = struct {
    arena: std.heap.ArenaAllocator,
    plan: plan_mod.Plan,
    routes: []const Route,
    coordinator_index: usize,
    pub fn deinit(self: *Prepared) void {
        self.plan.deinit();
        self.arena.deinit();
        self.* = undefined;
    }
};

// Only the data service opts into concurrent, read-only owner checks.
// RoutingSession and the caller's allocator remain on the submitting task.
// Reply is a value (owner identity and publication cut), with no arena loans.
const HistoryPreflight = local.api_query_contract.operation_trace.HistoryPreflight;
const OwnerCheck = struct {
    wave_start: ?u64 = null,
    sample: ?HistoryPreflight.Sample = null,
    fence: metadata.CatalogRouteFence,
    request: HistoryOwners.Request,
    reply: anyerror!HistoryOwners.Reply = error.StorageReadTemporarilyUnavailable,

    fn run(check: *OwnerCheck, port: HistoryOwners.Port, table: []const u8, context: Context) void {
        var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer arena.deinit();
        check.read(port, arena.allocator(), table, context);
    }

    fn read(check: *OwnerCheck, port: HistoryOwners.Port, a: A, table: []const u8, context: Context) void {
        const watch = if (check.wave_start != null) HistoryPreflight.Watch.begin() else null;
        defer if (watch) |timer| {
            check.sample = timer.finish(check.wave_start.?, check.fence.route.group_id);
        };
        check.reply = port.read(a, check.fence, table, check.request, context);
    }
};

pub const Coordinator = struct {
    owners: HistoryOwners.Port,
    // Leave null for callbacks with side effects (including policy provisioning).
    owner_io: ?std.Io = null,
    recovery: @import("completion_recovery.zig").Recovery,
    policy_controls: ?HistoryControls.Port = null,

    /// Null means no participant currently supports retained history. When a
    /// qualifying participant already retains history, an ordered policy
    /// installation can qualify the remaining roots before any BEGIN. The
    /// resulting frozen admission still binds every participant's owner.
    pub fn prepare(self: Coordinator, a: A, transaction_id: [16]u8, begin_timestamp: u64, inputs: []const Input, original: Context) !?Prepared {
        return self.prepareProfiled(a, transaction_id, begin_timestamp, inputs, original, null);
    }

    fn prepareProfiled(self: Coordinator, a: A, transaction_id: [16]u8, begin_timestamp: u64, inputs: []const Input, original: Context, clocks: ?*HistoryPreflight) !?Prepared {
        if (inputs.len == 0) return null;
        var context = try original.platformDeadline();
        context.deadline_ns = @min(context.deadline_ns orelse std.math.maxInt(u64), @import("antfly_platform").time.monotonicNs() +| 5 * std.time.ns_per_s);
        try context.ensureActive();
        var budget = self.recovery.catalog.budget(null);
        budget.deadline_ns = budget.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        budget.cancellation = context.cancellation;
        const clock = @import("antfly_platform").time;
        const started = if (clocks != null) clock.monotonicNs() else 0;
        var session = timed_session: {
            defer if (clocks) |profile| {
                profile.session_ns = clock.monotonicNs() -| started;
            };
            break :timed_session try catalog_api.RoutingSession.initWithBudget(a, self.recovery.catalog, budget);
        };
        defer session.deinit();
        var arena = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        const scratch = arena.allocator();
        var captured: std.ArrayList(Captured) = .empty;
        const Unqualified = struct { input: *const Input, fence: metadata.CatalogRouteFence, query: HistoryOwners.Request };
        var unqualified: std.ArrayList(Unqualified) = .empty;
        const width = if (self.owner_io == null) 1 else @min(inputs.len, 8);
        const slots = try scratch.alloc(OwnerCheck, width);
        var offset: usize = 0;
        while (offset < inputs.len) : (offset += width) {
            const window = inputs[offset..][0..@min(width, inputs.len - offset)];
            const checks = slots[0..window.len];
            for (window, checks) |input, *check| {
                try context.ensureActive();
                const view = try session.tableRoutingView(input.table_name, budget);
                if (view.topology_epoch != input.topology_epoch) return error.TopologyChanged;
                const table = session.snapshot.value.tables[session.table_id_indexes.get(view.table_id) orelse return error.TableNotFound];
                var fence = try session.fenceForGroup(view.table_id, input.group_id, budget);
                fence.admission_deadline_ns = context.deadline_ns;
                fence.admission_deadline_io = context.deadline_io;
                fence.admission_cancellation = context.cancellation;
                check.* = .{ .fence = fence, .request = .{ .version = 1, .expected_table_binding = @import("../metadata/changefeed_control.zig").tableBinding(table) } };
            }
            const submitted = if (clocks != null) clock.monotonicNs() else null;
            if (submitted) |stamp| {
                for (checks) |*check| check.wave_start = stamp;
            }
            if (window.len == 1) {
                const check = &checks[0];
                check.read(self.owners, scratch, window[0].table_name, context);
            } else {
                const io = self.owner_io.?;
                var group: std.Io.Group = .init;
                for (window, checks) |input, *check| {
                    group.concurrent(io, OwnerCheck.run, .{ check, self.owners, input.table_name, context }) catch
                        OwnerCheck.run(check, self.owners, input.table_name, context);
                }
                // Join even on a failed read before releasing any borrowed inputs.
                try group.await(io);
            }
            if (clocks) |profile| profile.observe(clock.monotonicNs() -| submitted.?, checks);
            try context.ensureActive();
            for (window, checks) |*input, *check| {
                const fence = check.fence;
                const qualified = check.reply catch |err| switch (err) {
                    error.ChangefeedCapabilityUnsupported => {
                        try unqualified.append(scratch, .{ .input = input, .fence = fence, .query = check.request });
                        continue;
                    },
                    else => return err,
                };
                try captured.append(scratch, try captureInput(scratch, input.*, fence, qualified, transaction_id, begin_timestamp));
            }
        }
        if (unqualified.items.len == inputs.len) {
            // Ordinary producer identity can travel through the non-history
            // route. The caller still requires a producer-aware worker, and
            // native PREPARE refuses that route once retention is active.
            for (inputs) |input| if (input.intent.completion_legacy_producer or input.intent.completion_source_purpose != null or input.intent.completion_source_scope != null or input.intent.completion_source_checkpoint != null or input.intent.source_admission != null) return error.ChangefeedCapabilityUnsupported;
            arena.deinit();
            return null;
        }
        if (unqualified.items.len != 0) {
            const controls = self.policy_controls orelse return error.ChangefeedCapabilityUnsupported;
            const provision: @import("history_policy_provisioning.zig").Provisioner = .{ .controls = controls, .owners = self.owners };
            for (unqualified.items) |pending| {
                const qualified = try provision.ensure(scratch, pending.fence, pending.input.table_name, pending.query, context);
                try captured.append(scratch, try captureInput(scratch, pending.input.*, pending.fence, qualified, transaction_id, begin_timestamp));
            }
        }

        // Sort compact ordinals to avoid copying batch requests during comparisons
        // and swaps. Preserve input order if two owners compare equal.
        const order = try scratch.alloc(usize, captured.items.len);
        for (order, 0..) |*ordinal, index| ordinal.* = index;
        std.mem.sortUnstable(usize, order, @as([]const Captured, captured.items), struct {
            fn less(items: []const Captured, left: usize, right: usize) bool {
                const a_owner = items[left].input.owner;
                const b_owner = items[right].input.owner;
                if (completion.ownerLessThan(a_owner, b_owner)) return true;
                if (completion.ownerLessThan(b_owner, a_owner)) return false;
                return left < right;
            }
        }.less);
        const frozen_inputs = try scratch.alloc(plan_mod.Input, order.len);
        for (order, frozen_inputs) |ordinal, *input| input.* = captured.items[ordinal].input;
        var coordinator_index: usize = 0;
        for (order, 0..) |ordinal, index| if (captured.items[ordinal].input.roles & completion.Roles.checkpoint != 0) {
            coordinator_index = index;
            break;
        };
        const coordinator = &captured.items[order[coordinator_index]];
        const checkpoint = coordinator.input.prepare.transaction.?.prepare.source_checkpoint;
        // A source reservation must be able to verify the same plan bytes
        // across worker restarts before its immutable upload is sealed.
        const created_at_ns = if (checkpoint) |command| command.accepted_at_ns else @import("antfly_platform").time.realtimeNs();
        var plan = try plan_mod.Plan.freezeDerived(a, transaction_id, coordinator.input.owner, frozen_inputs, created_at_ns);
        errdefer plan.deinit();
        const reservation = try plan.admission.reservationBytes(plan.admission_bytes.len);
        for (captured.items) |item| if (reservation > item.retention_limit_bytes) return error.HistoryTooLarge;
        const routes = try scratch.alloc(Route, captured.items.len);
        for (order, routes) |ordinal, *route| {
            const item = &captured.items[ordinal];
            route.* = .{ .owner = item.input.owner, .fence = item.fence, .table_name = item.table_name, .retention_limit_bytes = item.retention_limit_bytes };
        }
        try context.ensureActive();
        return .{ .arena = arena, .plan = plan, .routes = routes, .coordinator_index = coordinator_index };
    }

    fn captureInput(a: A, input: Input, fence: metadata.CatalogRouteFence, qualified: HistoryOwners.Reply, transaction_id: [16]u8, begin_timestamp: u64) !Captured {
        var intent = input.intent;
        if (intent.completion_owner) |expected| if (!std.meta.eql(expected, qualified.owner)) return error.SourceBindingConflict;
        intent.completion_owner = qualified.owner;
        const request = try intent.completionBatch(transaction_id, begin_timestamp, input.topology_epoch);
        const locator = try local.api_local_transaction_contract.participantIdForGroup(a, input.table_name, input.group_id);
        var roles: u8 = 0;
        if (request.writes.len != 0 or request.deletes.len != 0 or request.transforms.len != 0 or request.graph_writes.len != 0 or request.graph_deletes.len != 0 or request.integrity.len != 0 or request.integrity_commands.len != 0 or request.relational_activation != null or request.relational_retirement != null or request.relational_index_maintenance != null)
            roles |= completion.Roles.effects;
        if (request.predicates.len != 0 or request.range_guards.len != 0) roles |= completion.Roles.guards;
        if (intent.completion_source_checkpoint != null) roles |= completion.Roles.checkpoint;
        if (roles == 0) roles = completion.Roles.guards;
        return .{
            .input = .{ .owner = qualified.owner, .locator = locator, .roles = roles, .prepare = request },
            .fence = fence,
            .table_name = try a.dupe(u8, input.table_name),
            .retention_limit_bytes = qualified.observation.retention_limit_bytes,
        };
    }

    /// Reopen retained bytes without rebuilding effects or changing any owner.
    /// Current routing supplies transport authority only; every original owner
    /// must still match a fresh qualified observation before admission.
    pub fn restorePrepared(self: Coordinator, a: A, bytes: []const u8, digest: completion.Digest, original: Context) !Prepared {
        var context = try original.platformDeadline();
        context.deadline_ns = @min(context.deadline_ns orelse std.math.maxInt(u64), @import("antfly_platform").time.monotonicNs() +| 5 * std.time.ns_per_s);
        try context.ensureActive();
        const plan = try plan_mod.Plan.restoreFrozen(a, bytes, digest);
        return self.qualifyRetained(a, plan, context);
    }

    /// Takes ownership on every path. The caller has already decoded and
    /// verified the retained plan; this captures fresh transport authority
    /// without copying or re-encoding its potentially large payload.
    pub fn qualifyRetained(self: Coordinator, a: A, retained: plan_mod.Plan, original: Context) !Prepared {
        var plan = retained;
        errdefer plan.deinit();
        var context = try original.platformDeadline();
        context.deadline_ns = @min(context.deadline_ns orelse std.math.maxInt(u64), @import("antfly_platform").time.monotonicNs() +| 5 * std.time.ns_per_s);
        try context.ensureActive();
        var arena = std.heap.ArenaAllocator.init(a);
        errdefer arena.deinit();
        const scratch = arena.allocator();
        var budget = self.recovery.catalog.budget(null);
        budget.deadline_ns = budget.deadlineFrom(.{ .deadline_ns = context.deadline_ns, .io = context.deadline_io });
        budget.cancellation = context.cancellation;
        var session = try catalog_api.RoutingSession.initWithBudget(a, self.recovery.catalog, budget);
        defer session.deinit();
        const routes = try scratch.alloc(Route, plan.participants.len);
        var coordinator_index: ?usize = null;
        const reservation = try plan.admission.reservationBytes(plan.admission_bytes.len);
        for (plan.participants, routes, 0..) |participant, *route, index| {
            const fence = try @import("completion_recovery.zig").routeRetainedOwner(&session, participant.owner, participant.locator, budget, context);
            const locator = local.api_local_transaction_contract.parseParticipantRef(participant.locator) orelse return error.InvalidParticipant;
            const qualified = try self.owners.read(scratch, fence, locator.table_name, .{ .version = 1, .expected_table_binding = participant.owner.table_binding }, context);
            if (!std.meta.eql(qualified.owner, participant.owner)) return error.SourceBindingConflict;
            if (reservation > qualified.observation.retention_limit_bytes) return error.HistoryTooLarge;
            route.* = .{ .owner = participant.owner, .fence = fence, .table_name = try scratch.dupe(u8, locator.table_name), .retention_limit_bytes = qualified.observation.retention_limit_bytes };
            if (std.mem.eql(u8, &participant.owner.digest(), &plan.admission.coordinator_fence)) coordinator_index = index;
        }
        try context.ensureActive();
        return .{ .arena = arena, .plan = plan, .routes = routes, .coordinator_index = coordinator_index orelse return error.InvalidParticipant };
    }

    pub fn commit(self: Coordinator, a: A, transaction_id: [16]u8, begin_timestamp: u64, commit_version: u64, inputs: []const Input, sync_level: types.SyncLevel, retain_terminal: bool, original: Context) !?Result {
        return self.commitProfiled(a, transaction_id, begin_timestamp, commit_version, inputs, sync_level, retain_terminal, original, null);
    }

    pub fn commitProfiled(self: Coordinator, a: A, transaction_id: [16]u8, begin_timestamp: u64, commit_version: u64, inputs: []const Input, sync_level: types.SyncLevel, retain_terminal: bool, original: Context, clocks: ?*HistoryPreflight) !?Result {
        if (commit_version <= begin_timestamp) return error.InvalidTxnRecord;
        // Only owner discovery is read-only. Once commitPrepared starts, a
        // deadline may hide a durable decision. A retained identity could
        // also have been submitted by an earlier attempt.
        var prepared = (self.prepareProfiled(a, transaction_id, begin_timestamp, inputs, original, clocks) catch |err| switch (err) {
            error.DeadlineExceeded, error.Timeout, error.CatalogRoutingSnapshotTimeout => {
                if (retain_terminal) return error.StorageReadTemporarilyUnavailable;
                return error.PreDispatchDecisionAdmissionUnavailable;
            },
            else => return err,
        }) orelse return null;
        defer prepared.deinit();
        prepared.plan.retain_terminal = retain_terminal;
        var result = try self.commitPrepared(a, &prepared, commit_version, sync_level, original);
        // Preserve commit's borrowed-input name contract after Prepared dies.
        for (inputs) |input| if (input.group_id == result.coordinator_group_id and std.mem.eql(u8, input.table_name, result.coordinator_table_name)) {
            result.coordinator_table_name = input.table_name;
            return result;
        };
        return error.InvalidParticipant;
    }

    /// Admit the original qualified plan, without consulting rows or rebuilding
    /// input. Expired captured route leases fail at the participant port.
    pub fn commitPrepared(self: Coordinator, a: A, prepared: *const Prepared, commit_version: u64, sync_level: types.SyncLevel, original: Context) !Result {
        return self.commitPreparedMode(a, prepared, commit_version, sync_level, original, .ordinary);
    }

    /// Source actors call this only after observing their sealed metadata grant
    /// and loading its original native artifact. A matching positive pending
    /// coordinator permits idempotent replay of that exact BEGIN/PREPARE input.
    /// Native scope fencing remains authoritative at every participant. Derived
    /// index visibility is independent of source commitment.
    pub fn commitSourcePrepared(self: Coordinator, a: A, prepared: *const Prepared, commit_version: u64, original: Context) !Result {
        if (prepared.plan.source_scope == null or prepared.plan.source_purpose == null or !prepared.plan.source_checkpoint_receipts) return error.UnsupportedOperation;
        return self.commitPreparedMode(a, prepared, commit_version, .write, original, .source);
    }

    /// Only the snapshot worker may call this after requalifying its durable
    /// page and the original coordinator's immutable admission.
    pub fn commitSnapshotPagePrepared(self: Coordinator, a: A, prepared: *const Prepared, commit_version: u64, sync_level: types.SyncLevel, original: Context) !Result {
        if (!prepared.plan.retain_terminal or !prepared.plan.legacy_producer or prepared.plan.source_scope != null or
            prepared.plan.source_purpose != null or self.recovery.guard == null)
            return error.UnsupportedOperation;
        return self.commitPreparedMode(a, prepared, commit_version, sync_level, original, .snapshot_page);
    }

    fn collectStatementVotes(self: Coordinator, a: A, prepared: *const Prepared, version: u64, context: Context) ![]const [16]u8 {
        const ops = @import("history_resolution_operations.zig");
        const plan = &prepared.plan;
        const digest = (try plan.admission.manifest(version)).digest();
        const votes = try a.alloc([16]u8, prepared.routes.len);
        errdefer a.free(votes);
        // The native coordinator records itself first, then the other
        // participants in frozen admission order, regardless of group ID.
        var next: usize = 1;
        for (prepared.routes, plan.participants, 0..) |route, participant, i| {
            try context.ensureActive();
            if (!std.meta.eql(route.owner, participant.owner)) return error.InvalidParticipant;
            const request: ops.Request = .{
                .version = ops.wire.vote_version,
                .authority = .raft,
                .namespace = route.owner.namespace,
                .owner_fence = route.owner.digest(),
                .transaction_id = plan.admission.transaction_id,
                .manifest_digest = digest,
                .commit_version = version,
                .minimum_applied_index = 1,
            };
            const result = try self.recovery.resolutions.read(a, route.fence, route.table_name, request, context);
            try result.validate(request.binding());
            const vote = result.statement_vote orelse return error.IncompletePrepare;
            if (i == prepared.coordinator_index) {
                votes[0] = vote;
            } else {
                votes[next] = vote;
                next += 1;
            }
        }
        return votes;
    }

    fn commitPreparedMode(self: Coordinator, a: A, prepared: *const Prepared, commit_version: u64, sync_level: types.SyncLevel, original: Context, mode: enum { ordinary, source, snapshot_page }) !Result {
        const plan = &prepared.plan;
        if (commit_version <= plan.begin_timestamp or prepared.routes.len != plan.participants.len or prepared.routes.len == 0 or prepared.coordinator_index >= prepared.routes.len) return error.InvalidTxnRecord;
        const captured = prepared.routes;
        const coordinator = captured[prepared.coordinator_index];
        const ordered = coordinator.fence.statement_timeline != null;
        for (captured) |route| {
            if (ordered != (route.fence.statement_timeline != null)) return error.IncompatibleTimeline;
        }
        const transaction_id = plan.admission.transaction_id;
        var context = try original.platformDeadline();
        context.deadline_ns = @min(context.deadline_ns orelse std.math.maxInt(u64), @import("antfly_platform").time.monotonicNs() +| 5 * std.time.ns_per_s);
        try context.ensureActive();
        const query: @import("history_decision_operations.zig").Request = .{ .version = 1, .owner = coordinator.owner, .transaction_id = transaction_id, .minimum_applied_index = 1 };
        var observed = try self.recovery.decisions.read(a, coordinator.fence, coordinator.table_name, query, context);
        defer observed.deinit();
        var dispatch = observed.value.decision == null;
        if (observed.value.decision) |existing| {
            if (!std.mem.eql(u8, &existing.admission.digest, &plan.admission.digest())) return error.SourceTransactionIdentityConflict;
            if (mode != .ordinary and (existing.record.begin_timestamp != plan.begin_timestamp or existing.record.created_at_ns != plan.created_at_ns or !std.meta.eql(existing.record.source_scope, plan.source_scope) or !std.meta.eql(existing.record.source_purpose, plan.source_purpose))) return error.SourceTransactionIdentityConflict;
            switch (existing.record.status) {
                .pending => if (mode != .ordinary) {
                    dispatch = true;
                } else return error.CommitDecisionUnknown,
                .aborted => return error.DecisionConflict,
                .committed => if (existing.record.commit_version != commit_version) return error.SourceTransactionIdentityConflict,
            }
        }
        if (mode == .snapshot_page) {
            const guard = self.recovery.guard.?;
            try guard.check_fn(guard.ptr, context);
        }
        if (dispatch) {
            // Every owner, complete payload, and quota reservation size has
            // been checked before the first mutation. Unknown results leave
            // retained recovery ownership; no phase is retried in this pass.
            // A coordinator-side non-admission fence is conclusive only
            // when no follower can enlist before the coordinator BEGIN.
            if (mode == .source) self.recovery.participants.submit(a, plan, prepared.coordinator_index, coordinator.fence, .begin, context) catch |err| {
                std.log.debug("retained source coordinator begin failed group={d} err={s}", .{ coordinator.owner.group_id, @errorName(err) });
                return error.CommitDecisionUnknown;
            };
            for (captured, 0..) |item, index| {
                if (mode == .source and index == prepared.coordinator_index) continue;
                self.recovery.participants.submit(a, plan, index, item.fence, .begin, context) catch |err| {
                    std.log.debug("retained transaction begin failed group={d} err={s}", .{ item.owner.group_id, @errorName(err) });
                    return error.CommitDecisionUnknown;
                };
            }
            for (captured, 0..) |item, index| self.recovery.participants.submit(a, plan, index, item.fence, .prepare, context) catch |err| {
                std.log.debug("retained transaction prepare failed group={d} err={s}", .{ item.owner.group_id, @errorName(err) });
                return error.CommitDecisionUnknown;
            };
            // Only an applied reservation authorizes a vote. Collect it from
            // the original participant under the frozen owner and manifest.
            // The source commit version is fixed before dispatch and cannot
            // substitute for the common statement visibility time.
            const votes = if (ordered) self.collectStatementVotes(a, prepared, commit_version, context) catch |err| {
                std.log.debug("retained transaction votes unavailable group={d} err={s}", .{ coordinator.owner.group_id, @errorName(err) });
                return error.CommitDecisionUnknown;
            } else &.{};
            defer if (ordered) a.free(votes);
            var at: ?[16]u8 = null;
            for (votes) |vote| {
                if (at == null or std.mem.order(u8, &vote, &at.?) == .gt) at = vote;
            }
            self.recovery.participants.submit(a, plan, prepared.coordinator_index, coordinator.fence, .{ .resolve = .{
                .status = .committed,
                .commit_version = commit_version,
                .statement_time = at,
                .completion_votes = votes,
            } }, context) catch |err| {
                std.log.debug("retained transaction decision failed group={d} err={s}", .{ coordinator.owner.group_id, @errorName(err) });
                return error.CommitDecisionUnknown;
            };
        }
        const wants_visibility = switch (sync_level) {
            .full_text, .enrichments, .full_index => true,
            .propose, .write => false,
        };
        const outcome = self.recovery.run(a, coordinator.owner, coordinator.fence, coordinator.table_name, transaction_id, context) catch {
            return .{ .coordinator_group_id = coordinator.owner.group_id, .coordinator_table_name = coordinator.table_name, .propagation_pending = true, .visibility_pending = wants_visibility, .visibility_retry_pending = wants_visibility };
        };
        var result: Result = .{ .coordinator_group_id = coordinator.owner.group_id, .coordinator_table_name = coordinator.table_name, .propagation_pending = outcome != .complete };
        if (!wants_visibility) return result;
        if (outcome != .complete) {
            result.visibilityFailure(error.CommitPropagationIncomplete);
            return result;
        }
        // Completion and derived visibility are separate obligations. A fresh
        // retained COMMIT authorizes only an idempotent terminal resolution
        // carrying the requested barrier; BEGIN/PREPARE are never replayed.
        var committed = self.recovery.decisions.read(a, coordinator.fence, coordinator.table_name, query, context) catch |err| {
            result.visibilityFailure(err);
            return result;
        };
        defer committed.deinit();
        const decision = committed.value.decision orelse {
            result.visibilityFailure(error.SourceOutcomeUnresolved);
            return result;
        };
        if (decision.record.status != .committed or decision.record.commit_version != commit_version or !std.mem.eql(u8, &decision.admission.digest, &plan.admission.digest())) {
            result.visibilityFailure(error.SourceTransactionIdentityConflict);
            return result;
        }
        for (captured, 0..) |item, index| {
            self.recovery.participants.submitRetained(a, query.binding(), committed.value, index, item.fence, .{ .visibility = sync_level }, context) catch |err| result.visibilityFailure(err);
        }
        return result;
    }
};
