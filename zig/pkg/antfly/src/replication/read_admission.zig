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

//! Deployment admission precedes group admission. A primary requirement
//! cannot be satisfied by a group barrier on a deployment standby.
const std = @import("std");
const contract = @import("antfly_local_sources").storage_read_consistency;
const types = @import("antfly_local_sources").storage_db_types;
pub const ReadConsistency = contract.ReadConsistency;
pub const ReadSafetyBarrier = contract.ReadSafetyBarrier;
const hot_standby_public_gate_state = @import("../storage/hot_standby/public_gate_state.zig");
const hot_standby_read_gate_mod = @import("hot_standby/read_gate.zig");
const hot_standby_standby_mod = @import("hot_standby/standby.zig");

/// Report admission delays in diagnostic builds without recording table,
/// key, query, destination or credential data. Include failed attempts.
pub const AdmissionTrace = if (@hasDecl(@import("root"), "statement_terminal_trace") and @import("root").statement_terminal_trace) struct {
    const clock = @import("antfly_platform").time;
    started: ?u64,
    phase: []const u8,

    pub fn start(phase: []const u8) @This() {
        return .{ .started = if (std.c.getenv("ANTFLY_STATEMENT_PHASES") != null) clock.monotonicNs() else null, .phase = phase };
    }

    pub fn enter(self: *@This(), phase: []const u8) void {
        self.finish();
        self.phase = phase;
        if (self.started != null) self.started = clock.monotonicNs();
    }

    pub fn finish(self: @This()) void {
        const start_ns = self.started orelse return;
        const elapsed = clock.monotonicNs() -| start_ns;
        if (elapsed >= 5 * std.time.ns_per_ms)
            std.debug.print("statement_admission phase={s} total_us={d}\n", .{ self.phase, elapsed / std.time.ns_per_us });
    }
} else struct {
    pub inline fn start(_: []const u8) @This() {
        return .{};
    }
    pub inline fn enter(_: *@This(), _: []const u8) void {}
    pub inline fn finish(_: @This()) void {}
};

pub const HotStandbyReadGate = union(enum) {
    standby: *const hot_standby_standby_mod.Standby,
    shared: *const hot_standby_public_gate_state.State,

    /// Public state outlives every reader, including those opened before
    /// promotion. Never borrow the mutable standby or primary handles.
    pub const PrimaryStatement = struct {
        state: *const hot_standby_public_gate_state.State,
        generation: u64,

        pub fn validate(self: @This()) !void {
            if (self.generation != self.state.currentGeneration() or self.state.currentRole() != .primary)
                return error.HAReadRequiresPrimary;
            try self.state.checkRead(.{ .consistency = .primary });
            if (self.generation != self.state.currentGeneration()) return error.HAReadRequiresPrimary;
        }
    };

    /// Replay may advance within a standby generation. Promotion invalidates
    /// its outstanding reads even when a new primary could serve the request.
    pub const Delivery = union(enum) {
        primary: PrimaryStatement,
        stale: ?struct {
            state: *const hot_standby_public_gate_state.State,
            generation: u64,
            role: hot_standby_public_gate_state.Role,
        },

        pub fn validate(self: @This()) !void {
            switch (self) {
                .primary => |proof| try proof.validate(),
                .stale => |binding| if (binding) |proof| {
                    if (proof.generation != proof.state.currentGeneration() or proof.role != proof.state.currentRole())
                        return error.HAReadRequiresPrimary;
                    try proof.state.checkRead(.{ .consistency = .stale_ok });
                    if (proof.role != proof.state.currentRole() or proof.generation != proof.state.currentGeneration())
                        return error.HAReadRequiresPrimary;
                },
            }
        }
    };

    pub fn admitDelivery(self: HotStandbyReadGate, consistency: ReadConsistency) !Delivery {
        const state = switch (self) {
            .standby => {
                // This non-promoting adapter has no shared role state. Do
                // not retain a mutable Standby pointer past admission.
                try self.check(consistency);
                return .{ .stale = null };
            },
            .shared => |published| published,
        };
        const generation = state.currentGeneration();
        const role = state.currentRole();
        const proof: Delivery = if (consistency == .stale and role != .primary)
            .{ .stale = .{ .state = state, .generation = generation, .role = role } }
        else
            .{ .primary = .{ .state = state, .generation = generation } };
        try proof.validate();
        return proof;
    }

    /// A stale read can pass the deployment gate without acquiring primary
    /// authority. Such a read must keep using the standby's existing path.
    pub fn admitStatement(self: HotStandbyReadGate, consistency: ReadConsistency) !?PrimaryStatement {
        return switch (try self.admitDelivery(consistency)) {
            .primary => |proof| proof,
            .stale => null,
        };
    }

    pub fn check(self: HotStandbyReadGate, consistency: ReadConsistency) !void {
        const request = hot_standby_read_gate_mod.Request{
            .consistency = switch (consistency) {
                .stale => .stale_ok,
                .leader_lease, .read_index => .primary,
            },
        };
        switch (self) {
            .shared => |state| try state.checkRead(request),
            .standby => |standby| {
                const decision = try hot_standby_read_gate_mod.evaluateStandby(standby, request);
                try decision.requireLocalRead();
            },
        }
    }
};

/// Multiple catalog lookups can precede one submission. Use a single
/// absolute cutoff across the reads. Only the admission path can report an
/// internal timeout as unavailable before calling the destination.
pub const LookupBudget = struct {
    const Context = @import("antfly_local_sources").api_operation.RequestContext;
    pub const catalog_timeout_ms: u32 = 5000;
    cutoff: ?u64 = null,

    pub fn start(milliseconds: u32) LookupBudget {
        return .{ .cutoff = @import("antfly_platform").time.monotonicNs() +| @as(u64, milliseconds) * std.time.ns_per_ms };
    }

    pub fn bind(self: LookupBudget, request: Context) !Context {
        const cutoff = self.cutoff orelse return request;
        var local = try request.platformDeadline();
        local.deadline_ns = earliestDeadline(local.deadline_ns, cutoff);
        return local;
    }

    pub fn failure(self: LookupBudget, request: Context, err: anyerror) anyerror {
        if (self.cutoff == null or (err != error.Timeout and err != error.DeadlineExceeded)) return err;
        request.ensureActive() catch |caller_error| return caller_error;
        return error.ReadUnavailable;
    }
};

test "managed point route admission preserves one lookup budget and distinguishes the caller deadline" {
    const budget = LookupBudget.start(LookupBudget.catalog_timeout_ms);
    const first = try budget.bind(.{});
    const next = try budget.bind(.{ .setting_admin = true });
    try std.testing.expectEqual(first.deadline_ns, next.deadline_ns);
    try std.testing.expect(next.setting_admin);
    const io = std.testing.io;
    const borrow = @import("antfly_runtime_abi").io_abi.Borrow.init(&io);
    const clock_only: LookupBudget.Context = .{ .deadline_io = borrow, .fanout_io = borrow };
    const capped = try budget.bind(clock_only);
    try std.testing.expectEqual(first.deadline_ns, capped.deadline_ns);
    try std.testing.expect(capped.deadline_io == null);
    try std.testing.expect(capped.fanout_io != null);
    const cutoff = first.deadline_ns.? - std.time.ns_per_ms;
    try std.testing.expectEqual(cutoff, (try budget.bind(.{ .deadline_ns = cutoff })).deadline_ns.?);
    try std.testing.expectEqual(@as(anyerror, error.ReadUnavailable), budget.failure(.{}, error.DeadlineExceeded));
    try std.testing.expectEqual(@as(anyerror, error.DeadlineExceeded), budget.failure(.{ .deadline_ns = 1 }, error.Timeout));
    try std.testing.expectEqual(@as(anyerror, error.MetadataMutationOutcomeUnknown), budget.failure(.{}, error.MetadataMutationOutcomeUnknown));
}

pub fn earliestDeadline(a: ?u64, b: ?u64) ?u64 {
    if (a) |left| return if (b) |right| @min(left, right) else left;
    return b;
}

/// Use the caller's clock. Zero can disable a transport timeout, so round
/// positive fractions up and refuse an expired request before dispatch.
pub fn remainingTimeoutMs(deadline_ns: u64, now_ns: u64) error{Timeout}!u32 {
    if (now_ns >= deadline_ns) return error.Timeout;
    const ms = 1 + (deadline_ns - now_ns - 1) / std.time.ns_per_ms;
    return @intCast(@min(ms, std.math.maxInt(u32)));
}

test "read admission bounds forwarded timeouts without extending expired reads" {
    try std.testing.expectError(error.Timeout, remainingTimeoutMs(0, 0));
    try std.testing.expectError(error.Timeout, remainingTimeoutMs(5, 6));
    try std.testing.expectEqual(@as(u32, 1), try remainingTimeoutMs(6, 5));
    try std.testing.expectEqual(@as(u32, 1), try remainingTimeoutMs(std.time.ns_per_ms + 5, 5));
    try std.testing.expectEqual(@as(u32, 2), try remainingTimeoutMs(std.time.ns_per_ms + 6, 5));
    try std.testing.expectEqual(@as(u32, std.math.maxInt(u32)), try remainingTimeoutMs(std.math.maxInt(u64), 0));
}

pub const Request = union(enum) {
    search: types.SearchRequest,
    lookup: struct {
        key: []const u8,
        opts: types.LookupOptions,
    },
    scan: struct {
        from_key: []const u8,
        to_key: []const u8,
        opts: types.ScanOptions,
    },
};

fn prepare(reads: contract.FeatureReads, group: u64, request: Request, consistency: ReadConsistency) !void {
    return switch (request) {
        .search => |req| reads.prepareSearchWithConsistency(group, req, consistency),
        .lookup => |lookup| reads.prepareLookupWithConsistency(group, lookup.key, lookup.opts, consistency),
        .scan => |scan| reads.prepareScanWithConsistency(group, scan.from_key, scan.to_key, scan.opts, consistency),
    };
}

/// Preserve the original execution deadline and cancellation across fallback.
/// Only an explicit caller opt-in and a leadership refusal can weaken a read.
pub fn prepareGroup(barrier: ReadSafetyBarrier, group: u64, request: Request, consistency: ReadConsistency, allow_stale_on_not_leader: bool) !void {
    const reads = contract.FeatureReads.init(barrier);
    prepare(reads, group, request, consistency) catch |err| {
        if (err != error.NotLeader or !allow_stale_on_not_leader or consistency != .leader_lease) return err;
        if (request == .scan and request.scan.opts.isRelational()) return err;
        try prepare(reads, group, request, .stale);
    };
}

test "read admission preserves the tighter absolute deadline" {
    try std.testing.expectEqual(@as(?u64, 4), earliestDeadline(4, 8));
    try std.testing.expectEqual(@as(?u64, 4), earliestDeadline(null, 4));
    try std.testing.expectEqual(@as(?u64, 0), earliestDeadline(0, null));
    try std.testing.expectEqual(@as(?u64, null), earliestDeadline(null, null));
}

test "read admission never downgrades read-index or timeout to stale" {
    const Refusal = struct {
        fn wait(_: *anyopaque, group: u64, _: []const u8) anyerror!void {
            if (group == 1) return error.NotLeader;
            return error.ReadIndexTimeout;
        }
    };
    var context: u8 = 0;
    const barrier: ReadSafetyBarrier = .{ .ptr = &context, .vtable = &.{ .wait_read_safe = Refusal.wait } };
    const req: Request = .{ .lookup = .{ .key = "key", .opts = .{} } };
    try prepareGroup(barrier, 1, req, .leader_lease, true);
    try std.testing.expectError(error.NotLeader, prepareGroup(barrier, 1, req, .leader_lease, false));
    try std.testing.expectError(error.NotLeader, prepareGroup(barrier, 1, req, .read_index, true));
    try std.testing.expectError(error.ReadIndexTimeout, prepareGroup(barrier, 2, req, .leader_lease, true));
}
