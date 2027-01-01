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

//! Append-time membership barrier derived from the same replicated lifecycle
//! records used by apply. An unapplied acquisition fences immediately; an
//! unapplied release never unfences, because apply may reject a stale identity.
//! Consequently retries, log truncation, snapshots and restart need no separate
//! volatile barrier state and no second persistence protocol.
const std = @import("std");
const raft = @import("raft_engine").core;
const batch = @import("raft_batch.zig");
const source = @import("antfly_local_sources").storage_db_online_source_contract;
const types = @import("antfly_local_sources").storage_db_types;

pub const Receiver = struct {
    transition_id: u64,
    donor_group_id: u64,
    receiver_group_id: u64,
    copy_attempt: types.MergeCopyAttempt,
};

const receipts = @import("antfly_local_sources").storage_db_apply_receipts;

/// Preserve the exact effect even after Raft compacts the freeze entry.
/// A later administrative entry can advance applied_index without moving it.
pub const StatementHead = struct {
    position: receipts.OrderedApplyReceipt,
    seal: ?receipts.visibility.SourceSeal,
};

/// All fields must be read under the same apply-store lock. The raw projection
/// can precede native delegate apply; check also requires Raft's acknowledged
/// applied watermark before trusting its terminal release.
pub const Observation = struct {
    applied_index: u64 = 0,
    statement_head: ?StatementHead = null,

    statement_drain: ?[32]u8 = null,
    statement_target: ?[32]u8 = null,
    source_scope: ?source.Scope = null,
    receiver: ?Receiver = null,

    pub fn installed(self: Observation) bool {
        return self.statement_head != null;
    }

    pub fn isSealed(self: Observation) bool {
        const head = self.statement_head orelse return false;
        return head.seal != null;
    }
};

/// Every non-empty command must match the durable owner prefix,
/// including forwarded mutations. Empty Raft no-ops carry no effects.
pub fn needsObservation(entries: []const raft.Entry) bool {
    for (entries) |entry| {
        if (entry.entry_type != .normal or entry.data.len != 0) return true;
    }
    return false;
}

pub fn check(alloc: std.mem.Allocator, observed: Observation, context: raft.ProposalAdmission.Context) !void {
    return checkWithInstall(alloc, observed, context, null);
}

// An install proposal must match the exact locally prepared bytes. The
// caller can supply that permit only within the validated leader turn.
// A replicated entry can fence later proposals without a local permit.
fn installs(payload: []const u8) bool {
    return @import("statement_route.zig").isInstall(payload);
}

fn drains(payload: []const u8) bool {
    return @import("statement_route.zig").isDrain(payload);
}

pub fn checkWithInstall(alloc: std.mem.Allocator, observed: Observation, context: raft.ProposalAdmission.Context, permit: ?[]const u8) !void {
    return checkAuthorized(alloc, observed, context, permit, null);
}

/// Only set by the leader after deriving the next route from the durable
/// decision and validating the mounted parent or completed bootstrap.
pub const Successor = enum { retained, destination };

/// Only the local reconciliation turn owns this proof. The install itself
/// covers the original roster and never admits a new decoder by implication.
/// The two handoff stages are separate decisions over separate ConfStates.
pub const Addition = struct {
    group: u64,
    leader: u64,
    incarnation: u64,
    term: u64,
    applied: u64,
    target: [32]u8,
    conf: raft.ConfState,
    incoming: u64,
    promotion: bool,

    pub fn current(self: *const Addition, status: raft.Status, incarnation: u64) bool {
        return self.group != 0 and self.group == status.group_id and self.incarnation != 0 and self.incarnation == incarnation and
            self.leader != 0 and self.leader == status.id and self.leader == status.soft.leader_id and status.soft.role == .leader and
            self.term != 0 and self.term == status.hard.current_term and self.applied != 0 and self.applied == status.applied_index and
            self.conf.eql(status.conf_state);
    }

    fn admits(self: *const Addition, observed: Observation, context: raft.ProposalAdmission.Context) bool {
        const conf = context.conf_state;
        if (self.group != context.group_id or context.origin != .local or context.request_id != null or
            self.applied != context.applied_index or self.applied != observed.applied_index or
            !std.meta.eql(observed.statement_target orelse return false, self.target) or
            !self.conf.eql(conf) or conf.voters_outgoing.len != 0 or conf.learners_next.len != 0 or conf.auto_leave or
            std.mem.indexOfScalar(u64, conf.voters, self.leader) == null or self.incoming == 0 or
            std.mem.indexOfScalar(u64, conf.voters, self.incoming) != null or
            context.proposed_entries.len != 1 or context.proposed_entries[0].entry_type != .conf_change_v2) return false;
        if (self.promotion) {
            if (conf.learners.len != 1 or conf.learners[0] != self.incoming) return false;
        } else if (conf.learners.len != 0) return false;

        return canonicalEntry(context.proposed_entries[0], self.incoming, self.promotion);
    }

    /// Both the prospective append and the retained learner entry must use
    /// the reconciler's single change, default transition and empty context.
    pub fn canonicalEntry(entry: raft.Entry, incoming: u64, promotion: bool) bool {
        if (entry.entry_type != .conf_change_v2 or incoming == 0) return false;
        var changes = [_]raft.ConfChangeSingle{.{
            .node_id = incoming,
            .change_type = if (promotion) .add_node else .add_learner_node,
        }};
        var storage: [64]u8 = undefined;
        var temp = std.heap.FixedBufferAllocator.init(&storage);
        const expected = (raft.ConfChangeV2{ .changes = &changes }).encode(temp.allocator()) catch return false;
        return std.mem.eql(u8, expected, entry.data);
    }
};

pub fn checkAuthorized(alloc: std.mem.Allocator, observed: Observation, context: raft.ProposalAdmission.Context, permit: ?[]const u8, successor: ?Successor) !void {
    return checkStatementPermit(alloc, observed, context, permit, successor, null, &.{});
}

/// A probe result belongs to one local reconciliation round. The caller
/// checks term and incarnation under the host lock before exposing it.
pub const IncomingMembers = struct {
    group: u64,
    target: [32]u8,
    previous: raft.ConfState,
    change: []const u8,
    term: u64,
    incarnation: u64,

    fn matches(self: IncomingMembers, observed: Observation, context: raft.ProposalAdmission.Context, proposal: []const u8) bool {
        return context.origin == .local and context.proposed_entries.len == 1 and context.request_id == null and
            self.group == context.group_id and self.previous.eql(context.conf_state) and
            std.mem.eql(u8, &self.target, &(observed.statement_target orelse return false)) and
            std.mem.eql(u8, self.change, proposal);
    }
};

/// A typed history permit is issued only for an admitted drain control.
/// Match its whole head and exact command bytes under the proposal lock.
/// A new leader, a forwarded request or a different prefix must re-admit.
pub fn checkStatementPermit(alloc: std.mem.Allocator, observed: Observation, context: raft.ProposalAdmission.Context, permit: ?[]const u8, successor: ?Successor, history: ?StatementHead, incoming: []const IncomingMembers) !void {
    return checkMembership(alloc, observed, context, permit, successor, history, incoming, null);
}

pub fn checkWithAddition(alloc: std.mem.Allocator, observed: Observation, context: raft.ProposalAdmission.Context, permit: ?[]const u8, successor: ?Successor, addition: ?*const Addition) !void {
    return checkMembership(alloc, observed, context, permit, successor, null, &.{}, addition);
}

pub fn checkMembership(alloc: std.mem.Allocator, observed: Observation, context: raft.ProposalAdmission.Context, permit: ?[]const u8, successor: ?Successor, history: ?StatementHead, incoming: []const IncomingMembers, addition: ?*const Addition) !void {
    if (history) |expected| {
        if (successor != null or expected.seal == null or expected.seal.?.drain == null or
            !std.meta.eql(expected, observed.statement_head orelse return error.MembershipChangeFenced))
            return error.MembershipChangeFenced;
    }
    if (successor != null and (context.proposed_entries.len != 1 or
        !@import("statement_route.zig").changesRoute(context.proposed_entries[0].data) or
        installs(context.proposed_entries[0].data))) return error.MembershipChangeFenced;
    var installing = false;
    var changing_seal = false;
    // A standalone work-prefix seal belongs to a mounted voter. Even if
    // observed after a handoff, it cannot authorize a Raft install.
    var draining = observed.statement_drain != null;
    var fenced = observed.source_scope != null or observed.receiver != null;
    var pending_configuration = context.pending_conf_index > context.applied_index;
    // Missing compacted history or a raw projection ahead of delegate apply
    // cannot prove membership is safe, even if its current fence is absent.
    const uncertain = observed.applied_index < context.first_index -| 1 or
        observed.applied_index > context.applied_index;
    // Applied history can be large between snapshots. Locate the suffix by
    // index without decoding or linearly walking that already-projected prefix.
    var lower: usize = 0;
    var upper = context.retained_entries.len;
    while (lower < upper) {
        const middle = lower + (upper - lower) / 2;
        if (context.retained_entries[middle].index <= observed.applied_index)
            lower = middle + 1
        else
            upper = middle;
    }
    for (context.retained_entries[lower..]) |entry| {
        if (entry.entry_type != .normal) {
            pending_configuration = true;
        } else if (@import("statement_entry.zig").sealAction(entry.data) != null or @import("statement_entry.zig").sourceControl(entry.data)) {
            changing_seal = true;
        } else if (drains(entry.data)) {
            draining = true;
        } else if (@import("statement_route.zig").changesRoute(entry.data)) {
            installing = true;
        } else if (try acquires(alloc, entry.data)) {
            fenced = true;
        }
    }
    for (context.proposed_entries) |entry| {
        if (entry.entry_type != .normal) {
            if (fenced or installing or draining or uncertain or changing_seal or observed.isSealed()) return error.MembershipChangeFenced;
            // The installation established decoder capability only for
            // the original members. The reconciler can extend it with
            // a fresh probe for the exact incoming voters and learners.
            // Removal and leaving joint consensus need no new decoder.
            if (observed.installed()) switch (entry.entry_type) {
                .normal => unreachable,
                .conf_change => {
                    const change = raft.ConfChange.decode(entry.data) catch return error.MembershipChangeFenced;
                    if (change.change_type != .remove_node) return error.MembershipChangeFenced;
                },
                .conf_change_v2 => if (!raft.ConfChangeV2.removalsOnly(entry.data)) {
                    if (pending_configuration or context.conf_state.voters_outgoing.len != 0 or permit != null or
                        successor != null or history != null) return error.MembershipChangeFenced;
                    if (addition) |allowed| {
                        if (incoming.len != 0 or lower != context.retained_entries.len or
                            !allowed.admits(observed, context)) return error.MembershipChangeFenced;
                    } else {
                        for (incoming) |proof| {
                            if (proof.matches(observed, context, entry.data)) break;
                        } else return error.MembershipChangeFenced;
                    }
                },
            };
            pending_configuration = true;
        } else if (entry.data.len != 0 and changing_seal) {
            return error.MembershipChangeFenced;
        } else if (drains(entry.data)) {
            // A mounted work-prefix seal has no authority on a Raft group.
            return error.MembershipChangeFenced;
        } else if (@import("statement_route.zig").changesRoute(entry.data)) {
            if (context.origin != .local or uncertain or installing or fenced)
                return error.MembershipChangeFenced;
            if (pending_configuration) return error.PendingConfChange;
            if (context.conf_state.voters_outgoing.len != 0) return error.MustLeaveJointFirst;
            if (installs(entry.data)) {
                if (observed.installed() or draining) return error.MembershipChangeFenced;
            } else {
                const retained = (successor orelse return error.MembershipChangeFenced) == .retained;
                if (draining or retained != observed.installed() or retained != observed.isSealed() or
                    retained != (observed.statement_target != null)) return error.MembershipChangeFenced;
            }
            // Each transition is its own append. A legacy row in the
            // unapplied suffix could otherwise move the reserved position.
            if (context.proposed_entries.len != 1 or lower != context.retained_entries.len or
                observed.applied_index != context.applied_index) return error.MembershipChangeFenced;
            if (comptime @hasField(raft.ProposalAdmission.Context, "request_id")) {
                if (context.request_id != null) return error.MembershipChangeFenced;
            }
            if (!std.mem.eql(u8, permit orelse return error.MembershipChangeFenced, entry.data)) return error.MembershipChangeFenced;
            installing = true;
        } else if (entry.data.len == 0) {
            // A new leader may need its no-op to commit the installation.
            continue;
        } else if (installing or (observed.installed() != @import("statement_entry.zig").looksLikeEntry(entry.data))) {
            return error.MembershipChangeFenced;
        } else if (observed.installed()) {
            if (context.origin != .local or uncertain or pending_configuration or fenced) return error.MembershipChangeFenced;
            const action = @import("statement_entry.zig").sealAction(entry.data);
            if (action != null or @import("statement_entry.zig").sourceControl(entry.data)) {
                // The handoff preflight checks the exact draining -> frozen
                // transition before issuing a permit for the final seal.
                const finishing = action == .freeze and observed.isSealed() and observed.statement_head.?.seal.?.drain != null;
                if (history != null or observed.isSealed() != (action == .release or finishing) or lower != context.retained_entries.len)
                    return error.MembershipChangeFenced;
                if (comptime @hasField(raft.ProposalAdmission.Context, "request_id")) {
                    if (context.request_id != null) return error.MembershipChangeFenced;
                }
            } else if (observed.isSealed() and (history == null or lower != context.retained_entries.len)) return error.MembershipChangeFenced;
            // Every stamped command was checked against the leader's
            // current route. Never inherit that authority for another
            // member of a batch or for a forwarded proposal.
            if (context.conf_state.voters_outgoing.len != 0) return error.MustLeaveJointFirst;
            if (context.proposed_entries.len != 1 or observed.applied_index != context.applied_index or
                !std.mem.eql(u8, permit orelse return error.MembershipChangeFenced, entry.data))
                return error.MembershipChangeFenced;
        } else if ((draining or uncertain) and try beginsTransaction(alloc, entry.data)) {
            // Peers can forward a proposal built before they saw the drain.
            // Existing debts must still be able to prepare and resolve.
            return error.MembershipChangeFenced;
        } else if (try acquires(alloc, entry.data)) {
            if (draining or uncertain) return error.MembershipChangeFenced;
            if (pending_configuration) return error.PendingConfChange;
            if (context.conf_state.voters_outgoing.len != 0) return error.MustLeaveJointFirst;
            fenced = true;
        }
    }
}

// Use the apply decoder for every transaction dialect, including escaped
// JSON keys. Only a pending drain or an uncertain prefix pays this cost.
fn beginsTransaction(alloc: std.mem.Allocator, payload: []const u8) !bool {
    if (!batch.looksLikeEnvelope(payload) and std.mem.indexOf(u8, payload, "\\u") == null) return false;
    var decoded = try batch.decodeForApply(alloc, payload);
    defer decoded.deinit(alloc);
    const rows = switch (decoded) {
        .batch => |rows| rows,
        .source_plan => |plan| return plan.value().source_plan.action == .begin,
        else => return false,
    };
    if (rows.protocol_barrier_version != null) return false;
    const req = rows.batch.req;
    // A transaction-free control can also acquire lifetime debt. Preserve
    // resolution, release and cleanup for obligations that predate the gate.
    if (comptime @hasField(@TypeOf(req), "sql_lock")) {
        if (req.sql_lock) |cmd| if (cmd.operation == .begin) return true;
    }
    if (comptime @hasField(@TypeOf(req), "dag_source_fence")) {
        if (req.dag_source_fence) |cmd| if (cmd.action == .acquire) return true;
    }
    if (comptime @hasField(@TypeOf(req), "group_source")) {
        if (req.group_source) |cmd| if (cmd.action == .claim) return true;
    }
    if (req.online_source) |cmd| if (cmd == .admit) return true;
    const control = req.transaction orelse return false;
    return control == .begin;
}

fn acquires(alloc: std.mem.Allocator, payload: []const u8) !bool {
    if (payload.len == 0 or !batch.looksLikeEnvelope(payload)) return false;
    // The statement envelope admits only ordinary rows and idle closes.
    // Escaped strings in either descriptor or row are not merge controls.
    if (@import("statement_entry.zig").looksLikeEntry(payload)) return false;
    // Canonical encoders use literal field names. Escaped JSON keys must fall
    // back to the parser; a Unicode escape is the only way to disguise one
    // of these ASCII identifier characters in a valid JSON object key.
    if (std.mem.indexOf(u8, payload, "\"_merge_checkpoint\"") == null and
        std.mem.indexOf(u8, payload, "\\u") == null) return false;
    // The escape might be inside a native control's payload, rather than
    // in a merge key. Use the same envelope dispatch as ordered apply.
    var decoded = try batch.decodeForApply(alloc, payload);
    defer decoded.deinit(alloc);
    const rows = switch (decoded) {
        .batch => |rows| rows,
        else => return false,
    };
    if (rows.protocol_barrier_version != null) return false;
    if (rows.batch.req.online_source) |command| {
        if (command == .admit and command.scope().fence.role == .merge_source) return true;
    }
    if (rows.batch.req.merge_checkpoint) |checkpoint| {
        // Fence accept too: it precedes begin_copy, and membership must remain
        // stable while the donor's immutable source certificate is installed.
        if (checkpoint.kind == .accept or checkpoint.kind == .begin_copy) return true;
    }
    return false;
}

// The runtime and its linked consumer both import this module.
const consumer_tests = if (@hasDecl(@import("antfly_source_root"), "implementation_tests_only") and
    @import("antfly_source_root").implementation_tests_only) struct {} else struct {
    test "statement successor protocol preflight requires a dedicated local permit and clean applied prefix" {
        try checkSuccessorPreflight();
    }
    test "statement handoff binds learner and promotion to the exact local applied roster" {
        try checkStatementHandoff();
    }
    test "membership reducer rejects acquire plus configuration in either batch order" {
        try checkConfigurationOrder();
    }
    test "membership reducer fences new transactions through pending and applied statement drain" {
        try checkStatementDrain();
    }
    test "membership reducer never trusts an unapplied terminal release" {
        try checkTerminalRelease();
    }
    test "membership reducer gates donor admission on stable applied configuration" {
        try checkDonorAdmission();
    }
};
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

fn checkSuccessorPreflight() !void {
    const a = std.testing.allocator;
    const bytes = "{\"statement_v1\":\"successor\",\"decoder\":1}";
    const entry = raft.Entry{ .index = 4, .data = @constCast(bytes) };
    const context: raft.ProposalAdmission.Context = .{
        .group_id = 2,
        .origin = .local,
        .conf_state = .{},
        .applied_index = 3,
        .pending_conf_index = 0,
        .first_index = 4,
        .retained_entries = &.{},
        .proposed_entries = &.{entry},
    };
    try std.testing.expect(needsObservation(context.proposed_entries));
    const old = Observation{ .applied_index = 3, .statement_head = .{ .position = .{ .term = 1, .index = 3 }, .seal = .{ .plan = @splat(1), .bounds = @splat(2) } }, .statement_target = @as([32]u8, @splat(1)) };
    const fresh = Observation{ .applied_index = 3 };
    {
        var unsealed = old;
        unsealed.statement_head.?.seal = null;
        const step = raft.Entry{ .index = 4, .data = @constCast("{\"statement_source_step\":{}}") };
        var round = context;
        round.proposed_entries = &.{step};
        try checkAuthorized(a, unsealed, round, step.data, null);
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, old, round, step.data, null));
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, fresh, round, step.data, null));
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, unsealed, round, null, null));
        round.retained_entries = &.{step};
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, unsealed, round, step.data, null));
        round.retained_entries = &.{.{ .index = 4, .data = @constCast("") }};
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, unsealed, round, step.data, null));
    }
    for ([_]Observation{ old, fresh }, [_]Successor{ .retained, .destination }) |obs, kind| {
        try checkAuthorized(a, obs, context, bytes, kind);
        try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(a, obs, context, bytes));
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, obs, context, "other", kind));
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, obs, context, bytes, if (kind == .retained) .destination else .retained));
        // An installed but unsealed route is neither a frozen predecessor
        // nor a fresh destination.
        var wrong = old;
        wrong.statement_head.?.seal = null;
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, wrong, context, bytes, kind));
        var pending = context;
        pending.retained_entries = &.{entry};
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, obs, pending, bytes, kind));
        try std.testing.expectError(error.MembershipChangeFenced, check(a, obs, pending));
        pending = context;
        pending.pending_conf_index = 4;
        try std.testing.expectError(error.PendingConfChange, checkAuthorized(a, obs, pending, bytes, kind));
        pending = context;
        pending.proposed_entries = &.{ entry, entry };
        try std.testing.expectError(error.MembershipChangeFenced, checkAuthorized(a, obs, pending, bytes, kind));
    }
}

fn checkStatementHandoff() !void {
    const a = std.testing.allocator;
    var voters = [_]u64{ 1, 2, 3 };
    var learner = [_]u64{4};
    const route: [32]u8 = @splat(7);
    const installed = Observation{
        .applied_index = 9,
        .statement_target = route,
        .statement_head = .{ .position = .{ .index = 8, .term = 2 }, .seal = null },
    };
    const expect = std.testing.expect;
    const deny = error.MembershipChangeFenced;
    for ([_]bool{ false, true }) |promotion| {
        const conf = raft.ConfState{ .voters = &voters, .learners = if (promotion) &learner else &.{} };
        const permit = Addition{ .group = 12, .leader = 1, .term = 3, .incarnation = 6, .applied = 9, .target = route, .conf = conf, .incoming = 4, .promotion = promotion };
        var status = raft.Status{
            .id = 1,
            .group_id = 12,
            .soft = .{ .leader_id = 1, .role = .leader },
            .hard = .{ .current_term = 3, .commit_index = 9 },
            .applied_index = 9,
            .conf_state = conf,
        };
        try expect(permit.current(status, 6));
        try expect(!permit.current(status, 7));
        status.hard.current_term += 1;
        try expect(!permit.current(status, 6));
        status.hard.current_term -= 1;
        status.conf_state.voters = voters[0..2];
        try expect(!permit.current(status, 6));

        var changes = [_]raft.ConfChangeSingle{.{
            .node_id = 4,
            .change_type = if (promotion) .add_node else .add_learner_node,
        }};
        const data = try (raft.ConfChangeV2{ .changes = &changes }).encode(a);
        defer a.free(data);
        const proposed = raft.Entry{ .entry_type = .conf_change_v2, .data = data };
        const context = raft.ProposalAdmission.Context{
            .group_id = 12,
            .origin = .local,
            .conf_state = conf,
            .applied_index = 9,
            .pending_conf_index = 3,
            .first_index = 10,
            .retained_entries = &.{},
            .proposed_entries = &.{proposed},
        };
        try std.testing.expectError(deny, check(a, installed, context));
        try checkWithAddition(a, installed, context, null, null, &permit);
        var bad = context;
        bad.origin = .forwarded;
        try std.testing.expectError(deny, checkWithAddition(a, installed, bad, null, null, &permit));
        bad = context;
        bad.conf_state.voters_outgoing = &voters;
        try std.testing.expectError(deny, checkWithAddition(a, installed, bad, null, null, &permit));
        bad = context;
        bad.conf_state.learners = if (promotion) &.{} else &learner;
        try std.testing.expectError(deny, checkWithAddition(a, installed, bad, null, null, &permit));
        bad = context;
        bad.pending_conf_index = 10;
        try std.testing.expectError(deny, checkWithAddition(a, installed, bad, null, null, &permit));
        bad = context;
        bad.proposed_entries = &.{ proposed, proposed };
        try std.testing.expectError(deny, checkWithAddition(a, installed, bad, null, null, &permit));
        var stale = installed;
        stale.statement_target = null;
        try std.testing.expectError(deny, checkWithAddition(a, stale, context, null, null, &permit));
        stale.statement_target = @as([32]u8, @splat(9));
        try std.testing.expectError(deny, checkWithAddition(a, stale, context, null, null, &permit));
        var wrong = permit;
        wrong.incoming = 5;
        try std.testing.expectError(deny, checkWithAddition(a, installed, context, null, null, &wrong));
        wrong = permit;
        wrong.promotion = !promotion;
        try std.testing.expectError(deny, checkWithAddition(a, installed, context, null, null, &wrong));
        const joint = try (raft.ConfChangeV2{ .changes = &changes, .transition = .joint_explicit }).encode(a);
        defer a.free(joint);
        bad = context;
        bad.proposed_entries = &.{.{ .entry_type = .conf_change_v2, .data = joint }};
        try std.testing.expectError(deny, checkWithAddition(a, installed, bad, null, null, &permit));
    }
}

fn checkConfigurationOrder() !void {
    const alloc = std.testing.allocator;
    const payload = try batch.encode(alloc, "docs", .{ .merge_checkpoint = .{
        .kind = .accept,
        .transition_id = 7,
        .donor_group_id = 1,
        .receiver_group_id = 2,
        .receiver_base_start = "",
        .receiver_base_end = "",
        .merged_start = "",
        .merged_end = "",
    } });
    defer alloc.free(payload);
    try std.testing.expect(needsObservation(&.{.{ .index = 1, .data = payload }}));
    const escaped = try std.mem.replaceOwned(u8, alloc, payload, "\"_merge_checkpoint\"", "\"_merge_check\\u0070oint\"");
    defer alloc.free(escaped);
    try std.testing.expect(needsObservation(&.{.{ .index = 1, .data = escaped }}));
    const ordinary = try batch.encode(alloc, "docs", .{});
    defer alloc.free(ordinary);
    try std.testing.expect(needsObservation(&.{.{ .index = 1, .data = ordinary }}));
    var entries = [_]raft.Entry{ .{ .data = payload }, .{ .entry_type = .conf_change } };
    var context: raft.ProposalAdmission.Context = .{
        .group_id = 2,
        .conf_state = .{},
        .applied_index = 3,
        .pending_conf_index = 0,
        .first_index = 4,
        .retained_entries = &.{},
        .proposed_entries = &entries,
    };
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, .{ .applied_index = 3 }, context));
    std.mem.swap(raft.Entry, &entries[0], &entries[1]);
    try std.testing.expectError(error.PendingConfChange, check(alloc, .{ .applied_index = 3 }, context));
    context.proposed_entries = entries[0..1];
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, .{ .applied_index = 2 }, context));
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, .{ .applied_index = 4 }, context));
    try check(alloc, .{ .applied_index = 3 }, context);
    const install = "{\"statement_v1\":\"install\",\"table\":\"docs\",\"batch\":null}";
    const plain: Observation = .{ .applied_index = 3 };
    const pending = raft.Entry{ .index = 4, .data = @constCast(install) };
    const config = entries[0];
    const merge = entries[1];
    context.origin = .local;
    context.proposed_entries = &.{pending};
    try std.testing.expect(needsObservation(context.proposed_entries));
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, plain, context));
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, "other"));
    try checkWithInstall(alloc, plain, context, install);
    context.origin = .forwarded;
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, install));
    context.origin = .local;
    const drained: Observation = .{ .applied_index = 3, .statement_drain = @as([32]u8, @splat(1)) };
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, drained, context, install));
    context.proposed_entries = &.{ config, pending };
    try std.testing.expectError(error.PendingConfChange, checkWithInstall(alloc, plain, context, install));
    for ([_]raft.Entry{ config, merge, pending }) |other| {
        context.proposed_entries = &.{ pending, other };
        try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, install));
        context.retained_entries = &.{pending};
        context.proposed_entries = &.{other};
        try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, install));
        context.retained_entries = &.{};
    }
    context.proposed_entries = &.{ merge, pending };
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, install));
    context.proposed_entries = entries[0..1];
    const installed: Observation = .{ .applied_index = 3, .statement_head = .{ .position = .{ .term = 1, .index = 3 }, .seal = null } };
    const stamped = "{\"table\":\"docs\",\"batch\":null,\"statement_v1\":{}}";
    const proposal = raft.Entry{ .index = 4, .data = @constCast(stamped) };
    context.proposed_entries = &.{proposal};
    try std.testing.expect(needsObservation(context.proposed_entries));
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, installed, context));
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, installed, context, install));
    const freeze = raft.Entry{ .index = 4, .data = @constCast("{\"statement_freeze\":{}}") };
    const release = raft.Entry{ .index = 4, .data = @constCast("{\"statement_release\":{}}") };
    var sealed = installed;
    sealed.statement_head.?.seal = .{ .plan = @splat(1), .bounds = @splat(2) };
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, sealed, context, stamped));
    for ([_]raft.Entry{ freeze, release }) |pending_cut| {
        context.retained_entries = &.{pending_cut};
        try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, installed, context, stamped));
    }
    context.retained_entries = &.{};
    context.proposed_entries = &.{freeze};
    try checkWithInstall(alloc, installed, context, freeze.data);
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, sealed, context, freeze.data));
    context.proposed_entries = &.{release};
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, installed, context, release.data));
    try checkWithInstall(alloc, sealed, context, release.data);
    context.proposed_entries = &.{proposal};
    try checkWithInstall(alloc, installed, context, stamped);
    context.origin = .forwarded;
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, installed, context, stamped));
    context.origin = .local;
    context.proposed_entries = &.{ proposal, proposal };
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, installed, context, stamped));
    const legacy = raft.Entry{ .index = 4, .data = ordinary };
    context.proposed_entries = &.{legacy};
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, installed, context));
    context.retained_entries = &.{pending};
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, plain, context));
    context.proposed_entries = &.{.{}};
    try check(alloc, plain, context);
    try check(alloc, installed, context);
    context.retained_entries = &.{legacy};
    context.proposed_entries = &.{pending};
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, install));
    context.retained_entries = &.{};
    context.origin = .forwarded;
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, install));
    context.origin = .local;
    context.proposed_entries = entries[0..1];
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, installed, context));
    context.proposed_entries = entries[1..];
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, installed, context));
    const remove = try (raft.ConfChange{ .change_type = .remove_node, .node_id = 2 }).encode(alloc);
    defer alloc.free(remove);
    const add = try (raft.ConfChange{ .change_type = .add_learner_node, .node_id = 3 }).encode(alloc);
    defer alloc.free(add);
    context.proposed_entries = &.{.{ .entry_type = .conf_change, .data = remove }};
    try check(alloc, installed, context);
    context.proposed_entries = &.{.{ .entry_type = .conf_change, .data = add }};
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, installed, context));

    var observed = installed;
    observed.statement_target = @splat(4);
    var changes = [_]raft.ConfChangeSingle{.{ .node_id = 3, .change_type = .add_learner_node }};
    const incoming = try (raft.ConfChangeV2{ .changes = &changes }).encode(alloc);
    defer alloc.free(incoming);
    context.proposed_entries = &.{.{ .entry_type = .conf_change_v2, .data = incoming }};
    const proofs = [_]IncomingMembers{.{
        .group = context.group_id,
        .target = observed.statement_target.?,
        .change = incoming,
        .previous = context.conf_state,
        .term = 3,
        .incarnation = 1,
    }};
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, observed, context));
    try checkStatementPermit(alloc, observed, context, null, null, null, &proofs);
    var stale = observed;
    stale.statement_target = @splat(5);
    try std.testing.expectError(error.MembershipChangeFenced, checkStatementPermit(alloc, stale, context, null, null, null, &proofs));
    var other = context;
    other.group_id += 1;
    try std.testing.expectError(error.MembershipChangeFenced, checkStatementPermit(alloc, observed, other, null, null, null, &proofs));
    other = context;
    other.conf_state.voters = @constCast(&[_]u64{ 1, 3 });
    try std.testing.expectError(error.MembershipChangeFenced, checkStatementPermit(alloc, observed, other, null, null, null, &proofs));
    other = context;
    other.origin = .forwarded;
    try std.testing.expectError(error.MembershipChangeFenced, checkStatementPermit(alloc, observed, other, null, null, null, &proofs));
    other = context;
    other.pending_conf_index = other.applied_index + 1;
    try std.testing.expectError(error.MembershipChangeFenced, checkStatementPermit(alloc, observed, other, null, null, null, &proofs));
    changes[0].change_type = .add_node;
    const unverified = try (raft.ConfChangeV2{ .changes = &changes }).encode(alloc);
    defer alloc.free(unverified);
    context.proposed_entries = &.{.{ .entry_type = .conf_change_v2, .data = unverified }};
    try std.testing.expectError(error.MembershipChangeFenced, checkStatementPermit(alloc, observed, context, null, null, null, &proofs));
}

fn checkStatementDrain() !void {
    const alloc = std.testing.allocator;
    const plain: Observation = .{ .applied_index = 3 };
    const drained: Observation = .{ .applied_index = 4, .statement_drain = @as([32]u8, @splat(1)) };
    const drain = "{\"statement_v1\":\"drain\",\"table\":\"docs\",\"batch\":null}";
    const install = "{\"statement_v1\":\"install\",\"table\":\"docs\",\"batch\":null}";
    const barrier = raft.Entry{ .index = 4, .data = @constCast(drain) };
    const activation = raft.Entry{ .index = 5, .data = @constCast(install) };
    const begin = try batch.encode(alloc, "docs", .{ .transaction = .{ .begin = .{
        .txn_id = @splat(1),
        .begin_timestamp = 7,
        .created_at_ns = 8,
        .topology_epoch = 1,
        .participants = &.{"docs:2"},
    } } });
    defer alloc.free(begin);
    const prepare = try batch.encode(alloc, "docs", .{ .transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 1 } } });
    defer alloc.free(prepare);
    const resolve = try batch.encode(alloc, "docs", .{ .transaction = .{ .resolve = .{ .txn_id = @splat(1), .status = .aborted, .commit_version = 9 } } });
    defer alloc.free(resolve);
    const opening = raft.Entry{ .index = 5, .data = begin };
    var context: raft.ProposalAdmission.Context = .{
        .group_id = 2,
        .conf_state = .{},
        .applied_index = 3,
        .pending_conf_index = 0,
        .first_index = 4,
        .retained_entries = &.{},
        .proposed_entries = &.{barrier},
        .origin = .local,
    };
    try std.testing.expect(needsObservation(context.proposed_entries));
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, plain, context));
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, install));
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, drain));
    context.origin = .forwarded;
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, drain));
    context.origin = .local;
    context.proposed_entries = &.{ barrier, opening };
    try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, plain, context, drain));
    context.proposed_entries = &.{opening};
    try check(alloc, plain, context);
    context.retained_entries = &.{barrier};
    for ([_]Observation{ plain, drained }) |observed| {
        context.applied_index = observed.applied_index;
        for ([_]bool{ false, true }) |forwarded| {
            context.origin = if (forwarded) .forwarded else .local;
            context.proposed_entries = &.{opening};
            try std.testing.expectError(error.MembershipChangeFenced, check(alloc, observed, context));
            context.proposed_entries = &.{ .{ .data = prepare }, .{ .data = resolve } };
            try check(alloc, observed, context);
            context.proposed_entries = &.{.{ .entry_type = .conf_change }};
            try std.testing.expectError(error.MembershipChangeFenced, check(alloc, observed, context));
            context.proposed_entries = &.{barrier};
            try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, observed, context, drain));
            context.proposed_entries = &.{activation};
            try std.testing.expectError(error.MembershipChangeFenced, checkWithInstall(alloc, observed, context, install));
        }
    }
    // Compaction dropped the drain entry. The applied marker alone fences.
    context.first_index = 5;
    context.retained_entries = &.{};
    context.proposed_entries = &.{opening};
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, drained, context));
}

fn checkTerminalRelease() !void {
    const alloc = std.testing.allocator;
    const acquire = try batch.encode(alloc, "docs", .{ .merge_checkpoint = .{
        .kind = .begin_copy,
        .transition_id = 7,
        .donor_group_id = 1,
        .receiver_group_id = 2,
        .receiver_base_start = "",
        .receiver_base_end = "",
        .merged_start = "",
        .merged_end = "",
        .copy_attempt = .{ .donor_term = 8, .sequence = 1 },
    } });
    defer alloc.free(acquire);
    const release = try batch.encode(alloc, "docs", .{ .merge_checkpoint = .{
        .kind = .rollback,
        .transition_id = 7,
        .donor_group_id = 1,
        .receiver_group_id = 2,
        .receiver_base_start = "",
        .receiver_base_end = "",
        .merged_start = "",
        .merged_end = "",
        .copy_attempt = .{ .donor_term = 7, .sequence = 1 },
    } });
    defer alloc.free(release);
    const retained = [_]raft.Entry{ .{ .index = 4, .data = acquire }, .{ .index = 5, .data = release } };
    const context: raft.ProposalAdmission.Context = .{
        .group_id = 2,
        .conf_state = .{},
        .applied_index = 3,
        .pending_conf_index = 0,
        .first_index = 4,
        .retained_entries = &retained,
        .proposed_entries = &.{.{ .entry_type = .conf_change_v2 }},
    };
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, .{ .applied_index = 3 }, context));
}

fn checkDonorAdmission() !void {
    const alloc = std.testing.allocator;
    const scope: source.Scope = .{
        .fence = .{ .transition_id = 91, .attempt = 1, .admission_epoch = 1, .owner_group_id = 1, .peer_group_id = 2, .role = .merge_source, .namespace = .{ .table_id = 7, .shard_id = 1, .range_id = 700 }, .catalog_digest = @splat(8) },
        .receiver_namespace = .{ .table_id = 7, .shard_id = 2, .range_id = 701 },
        .consumer_epoch = 4,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    };
    const acquire = try batch.encode(alloc, "docs", .{ .online_source = .{ .admit = .{ .scope = scope } } });
    defer alloc.free(acquire);
    var context: raft.ProposalAdmission.Context = .{
        .group_id = 1,
        .conf_state = .{},
        .applied_index = 3,
        .pending_conf_index = 4,
        .first_index = 4,
        .retained_entries = &.{},
        .proposed_entries = &.{.{ .data = acquire }},
    };
    try std.testing.expectError(error.PendingConfChange, check(alloc, .{ .applied_index = 3 }, context));
    context.pending_conf_index = 3;
    context.conf_state.voters_outgoing = @constCast(&[_]u64{1});
    try std.testing.expectError(error.MustLeaveJointFirst, check(alloc, .{ .applied_index = 3 }, context));
    context.conf_state.voters_outgoing = &.{};
    try check(alloc, .{ .applied_index = 3 }, context);
    context.proposed_entries = &.{.{ .entry_type = .conf_change }};
    try std.testing.expectError(error.MembershipChangeFenced, check(alloc, .{ .applied_index = 3, .source_scope = scope }, context));
    // Applied exact terminal state, with no unapplied admission, releases it.
    try check(alloc, .{ .applied_index = 3 }, context);
}
