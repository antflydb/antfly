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

//! Concurrent local OCC transactions with stale-pending recovery on one
//! production `TxnManager`, the protocol of specs/tla/storage/db/
//! AntflyTransaction.tla. Three transactions share keys (t1 writes x, t2
//! writes x and y, t3 writes y). Each client begins, reads the committed
//! versions of its keys, writes intents with those versions as predicates,
//! then commits or aborts; a client may also crash. `recoverTransactions`
//! runs with a short stale window, so it can abort live or crashed pending
//! records and clean up terminal ones.
//!
//! With a trace context the manager's own TLA+ events are written, plus two
//! client-side events the manager cannot observe: `ReadSnapshot` (the read
//! whose versions become the predicates; the model's CheckPredicates step)
//! and `ClientCrash` (the model's OrchestratorCrashPrepare). Neither changes
//! any state or choice.

const std = @import("std");
const vopr = @import("vopr");
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const mem_backend = @import("antfly_local_sources").storage_mem_backend;
const transactions = @import("antfly_local_sources").storage_transactions;
const internal_keys = @import("antfly_local_sources").storage_internal_keys;
const ttl = @import("antfly_local_sources").storage_ttl;
const tracing = @import("antfly_local_sources").tracing_antfly_trace_writer;

const Allocator = std.mem.Allocator;

pub const Scenario = struct {
    pub const name: []const u8 = "transaction-occ-recovery";
    pub const version: u32 = 1;
    pub const transition_budget: u64 = 24;

    const consistent_id = vopr.id.stable("property", name ++ ".client_outcome_matches_record");
    const visible_id = vopr.id.stable("property", name ++ ".last_committed_value_visible");
    const committed_id = vopr.id.stable("property", name ++ ".some_transaction_committed");
    pub const properties = &[_]vopr.property.Declaration{
        .{ .id = consistent_id, .name = name ++ ".client_outcome_matches_record", .kind = .always },
        .{ .id = visible_id, .name = name ++ ".last_committed_value_visible", .kind = .always },
        .{ .id = committed_id, .name = name ++ ".some_transaction_committed", .kind = .reachable },
    };

    pub const TraceContext = struct { writer: *std.Io.Writer };

    const shard_id = "docs:1";
    const keys = [_][]const u8{ "doc:x", "doc:y" };
    /// Key indexes each transaction writes (and reads as predicates).
    const write_sets = [_][]const u8{ &.{0}, &.{ 0, 1 }, &.{1} };
    const values = [_][]const u8{ "t1", "t2", "t3" };
    const txn_count = write_sets.len;
    const max_recoveries = 3;
    /// Records created (or finalized) more than this many ticks ago are stale.
    const stale_ticks = 6;
    /// Generation-only weights (not part of replay): favor client progress so
    /// transactions overlap and conflict, keep aborts, crashes and recovery
    /// passes common enough to interleave with them.
    const progress_weight = 6;

    const Op = enum { begin, read, write, commit, abort, crash };
    const Phase = enum { idle, begun, read, wrote, failed, committed, aborted, crashed, lost };

    const op_count = std.meta.tags(Op).len;
    const names = blk: {
        var out: [txn_count][op_count][]const u8 = undefined;
        for (0..txn_count) |t| {
            for (std.meta.tags(Op), 0..) |op, o| {
                out[t][o] = std.fmt.comptimePrint("{s}.t{d}.{s}", .{ name, t + 1, @tagName(op) });
            }
        }
        break :blk out;
    };
    const ids = blk: {
        @setEvalBranchQuota(100_000);
        var out: [txn_count][op_count]u64 = undefined;
        for (0..txn_count) |t| {
            for (0..op_count) |o| out[t][o] = vopr.id.stable("transition", names[t][o]);
        }
        break :blk out;
    };
    const recover_name = name ++ ".recover";
    const recover_id = vopr.id.stable("transition", recover_name);

    const State = struct {
        allocator: Allocator,
        backend: mem_backend.Backend,
        store: backend_erased.Store,
        manager: transactions.TxnManager,
        trace_sink: ?tracing.AntflyNdjsonTraceWriter = null,
        now: u64 = 10_000,
        phases: [txn_count]Phase = @splat(.idle),
        snapshot: [txn_count][keys.len]u64 = @splat(@splat(0)),
        last_writer: [keys.len]?usize = @splat(null),
        recoveries: u8 = 0,

        fn deinit(self: *State) void {
            self.manager.deinit();
            self.store.deinit();
            self.backend.close();
        }

        /// Client-side event for the TLA+ trace; nothing when tracing is off.
        fn traceClient(self: *State, event_name: []const u8, t: usize) void {
            if (self.trace_sink) |*sink| sink.traceWriter().traceEvent(&.{
                .name = event_name,
                .txn_id = txnId(t),
                .shard_id = "",
            });
        }

        fn committedVersion(self: *State, key: []const u8) !u64 {
            const ts_key = try internal_keys.ttlKeyAlloc(self.allocator, key);
            defer self.allocator.free(ts_key);
            const value = self.manager.getAlloc(self.allocator, ts_key) catch |err| switch (err) {
                error.NotFound => return 0,
                else => return err,
            };
            defer self.allocator.free(value);
            return ttl.writeVersion(value) orelse error.InvalidTimestamp;
        }

        fn status(self: *State, t: usize) !?transactions.TxnStatus {
            return self.manager.getTransactionStatus(txnId(t)) catch |err| switch (err) {
                error.TxnNotFound => null,
                else => return err,
            };
        }
    };

    pub const World = struct { state: *State };

    fn txnId(t: usize) transactions.TxnId {
        return .{ 0xa1, 0x7f, 0x0c, @intCast(t + 1), 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 };
    }

    fn decode(id: u64) ?struct { usize, Op } {
        for (0..txn_count) |t| {
            for (std.meta.tags(Op)) |op| {
                if (ids[t][@intFromEnum(op)] == id) return .{ t, op };
            }
        }
        return null;
    }

    fn finished(phase: Phase) bool {
        return switch (phase) {
            .committed, .aborted, .crashed, .lost => true,
            else => false,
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
            .backend = mem_backend.Backend.init(allocator, .{}),
            .store = undefined,
            .manager = undefined,
        };
        errdefer state.backend.close();
        state.store = try state.backend.runtimeStore(allocator, .{ .name = shard_id });
        errdefer state.store.deinit();
        state.manager = try transactions.TxnManager.init(allocator, &state.store);
        state.manager.shard_id = shard_id;
        // VOPR controls formal tracing explicitly even in a with_tla build.
        state.manager.trace_writer = null;
        if (opaque_context) |context_ptr| {
            const context: *TraceContext = @ptrCast(@alignCast(context_ptr));
            state.trace_sink = .{ .writer = context.writer };
            state.manager.trace_writer = state.trace_sink.?.traceWriter();
        }
        return .{ .state = state };
    }

    pub fn deinit(world: *World, allocator: Allocator) void {
        world.state.deinit();
        allocator.destroy(world.state);
        world.* = undefined;
    }

    fn add(list: *vopr.transition.List, allocator: Allocator, t: usize, op: Op, kind: vopr.transition.Kind) !void {
        const o = @intFromEnum(op);
        const weight: u32 = if (kind == .workload and op != .abort) progress_weight else 1;
        try list.append(allocator, .{ .id = ids[t][o], .name = names[t][o], .kind = kind, .weight = weight });
    }

    pub fn enumerate(world: *World, list: *vopr.transition.List, allocator: Allocator) !void {
        const state = world.state;
        var any_begun = false;
        for (state.phases, 0..) |phase, t| {
            if (phase != .idle) any_begun = true;
            switch (phase) {
                .idle => try add(list, allocator, t, .begin, .workload),
                .begun => try add(list, allocator, t, .read, .workload),
                .read => try add(list, allocator, t, .write, .workload),
                .wrote => try add(list, allocator, t, .commit, .workload),
                else => {},
            }
            switch (phase) {
                .begun, .read, .wrote, .failed => {
                    try add(list, allocator, t, .abort, .workload);
                    try add(list, allocator, t, .crash, .fault);
                },
                else => {},
            }
        }
        if (any_begun and state.recoveries < max_recoveries)
            try list.append(allocator, .{ .id = recover_id, .name = recover_name, .kind = .maintenance });
    }

    pub fn execute(world: *World, selected: vopr.transition.Transition, events: *vopr.event.Sink, allocator: Allocator) !vopr.outcome.TransitionOutcome {
        const state = world.state;
        state.now += 1;
        if (selected.id == recover_id) {
            const stats = try state.manager.recoverTransactions(state.now - stale_ticks, state.now);
            state.recoveries += 1;
            try events.emitNamed(allocator, .domain, recover_name, stats.auto_aborted * 16 + stats.cleaned_records);
            return .applied();
        }
        const t, const op = decode(selected.id) orelse return error.InvalidTransactionOccTransition;
        const id = txnId(t);
        const result: Phase = switch (op) {
            .begin => blk: {
                try state.manager.initTransaction(id, state.now);
                break :blk .begun;
            },
            .read => blk: {
                // A client whose transaction recovery already decided learns
                // it here; it reads nothing for a dead transaction.
                const current = try state.status(t);
                if (current == null or current.? != .pending) break :blk .lost;
                for (write_sets[t]) |k| state.snapshot[t][k] = try state.committedVersion(keys[k]);
                state.traceClient("ReadSnapshot", t);
                break :blk .read;
            },
            .write => blk: {
                var intents: [keys.len]transactions.WriteIntent = undefined;
                var predicates: [keys.len]transactions.VersionPredicate = undefined;
                for (write_sets[t], 0..) |k, i| {
                    intents[i] = .{ .key = keys[k], .value = values[t] };
                    predicates[i] = .{ .key = keys[k], .expected_version = state.snapshot[t][k] };
                }
                const n = write_sets[t].len;
                state.manager.writeIntents(id, intents[0..n], predicates[0..n]) catch |err| switch (err) {
                    error.VersionConflict, error.IntentConflict => break :blk .failed,
                    error.DecisionConflict, error.TxnNotFound => break :blk .lost,
                    else => return err,
                };
                break :blk .wrote;
            },
            .commit, .abort => blk: {
                const decision: transactions.TxnStatus = if (op == .commit) .committed else .aborted;
                state.manager.resolveIntents(id, decision, state.now) catch |err| switch (err) {
                    error.DecisionConflict, error.TxnNotFound => break :blk .lost,
                    else => return err,
                };
                if (op == .commit) {
                    for (write_sets[t]) |k| state.last_writer[k] = t;
                    break :blk .committed;
                }
                break :blk .aborted;
            },
            .crash => blk: {
                state.traceClient("ClientCrash", t);
                break :blk .crashed;
            },
        };
        state.phases[t] = result;
        try events.emitNamed(allocator, .domain, selected.name, @intFromEnum(result));
        if (result == .committed) return .targetReached(name ++ ".committed", t);
        return .applied();
    }

    pub fn observe(world: *World, builder: *vopr.observation.Builder, allocator: Allocator) !void {
        const state = world.state;
        for (state.phases, 0..) |phase, t| {
            const status_code: i64 = if (phase == .idle) -1 else if (try state.status(t)) |s| @intCast(@backingInt(s)) else -2;
            try builder.addNamed(allocator, names[t][0], @as(i64, @intFromEnum(phase)) * 8 + status_code + 2);
        }
        try builder.addNamed(allocator, recover_name, state.recoveries);
    }

    pub fn evaluate(world: *World, sink: *vopr.property.Sink, allocator: Allocator) !void {
        const state = world.state;
        var consistent = true;
        var any_committed = false;
        for (state.phases, 0..) |phase, t| {
            const s = if (phase == .idle) null else try state.status(t);
            switch (phase) {
                .committed => {
                    any_committed = true;
                    consistent = consistent and (s == null or s.? == .committed);
                },
                .aborted, .lost => consistent = consistent and (s == null or s.? == .aborted),
                .begun, .read, .wrote, .failed => consistent = consistent and (s == null or s.? != .committed),
                .idle, .crashed => {},
            }
        }
        var visible = true;
        for (keys, state.last_writer) |key, writer| {
            const doc_key = try internal_keys.documentKeyAlloc(allocator, key);
            defer allocator.free(doc_key);
            const value: ?[]u8 = state.manager.getAlloc(allocator, doc_key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            defer if (value) |v| allocator.free(v);
            const matches = if (writer) |w| value != null and std.mem.eql(u8, value.?, values[w]) else value == null;
            visible = visible and matches;
        }
        try sink.check(allocator, consistent_id, consistent);
        try sink.check(allocator, visible_id, visible);
        try sink.check(allocator, committed_id, any_committed);
    }

    pub fn done(world: *World) bool {
        const state = world.state;
        for (state.phases) |phase| if (!finished(phase)) return false;
        return state.recoveries >= max_recoveries;
    }
};

pub fn replayToTrace(allocator: Allocator, artifact: *const vopr.trace.Trace, writer: *std.Io.Writer) !vopr.trace.Trace {
    if (!std.mem.eql(u8, artifact.header.scenario, Scenario.name)) return error.UnsupportedDomainScenario;
    var context = Scenario.TraceContext{ .writer = writer };
    return vopr.replay.exactWithContext(Scenario, allocator, artifact, &context);
}

test "transaction OCC VOPR replays exactly and exports client and manager events" {
    var seed: u64 = 1;
    var exported_any = false;
    while (seed <= 8) : (seed += 1) {
        var seeded = vopr.choice.Seeded.init(seed);
        var artifact = try vopr.runner.run(Scenario, std.testing.allocator, seeded.source(), .{
            .system = "antfly",
            .seed = seed,
            .transition_budget = Scenario.transition_budget,
            .source_revision = "transaction-occ-test",
            .target = "native",
            .optimize = @tagName(@import("builtin").mode),
        });
        defer artifact.deinit();
        try std.testing.expectEqual(@as(u64, 0), artifact.summary.?.property_failures);
        var out: std.Io.Writer.Allocating = .init(std.testing.allocator);
        defer out.deinit();
        var replayed = try replayToTrace(std.testing.allocator, &artifact, &out.writer);
        replayed.deinit();
        if (std.mem.indexOf(u8, out.written(), "\"name\":\"ReadSnapshot\"") != null) exported_any = true;
    }
    try std.testing.expect(exported_any);
}
