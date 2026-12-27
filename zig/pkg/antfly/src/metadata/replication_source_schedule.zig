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

//! One pair of scheduling cursors belongs to one catalog assignment.
//! Durable progress is owned by the status journal. A cursor only changes
//! which source gets the first chance on the next bounded pass.
const std = @import("std");
const op = @import("antfly_local_sources").api_operation;
const time = @import("antfly_platform").time;
const backfill = @import("replication_backfill.zig");
const Token = op.GroupWorkToken;
const Request = op.RequestContext;
const Cursor = backfill.SourceRoundCursor;

pub const interval_ms: u64 = 1_000;
pub const Phase = enum { snapshot, streaming };

pub const Schedule = struct {
    assignment: ?Token = null,
    snapshot: Cursor = .{},
    streaming: Cursor = .{},

    pub fn matches(self: Schedule, owner: Token) bool {
        return std.meta.eql(self.assignment orelse return false, owner);
    }

    /// The host chooses when its queue can wake. Each phase has its own
    /// time slice, but neither can recapture a newer assignment in flight.
    pub fn run(
        self: *Schedule,
        owner: Token,
        stop: *const std.atomic.Value(bool),
        comptime execute: anytype,
        args: anytype,
    ) !void {
        if (owner.group == 0 or owner.generation == 0 or owner.node == 0) return error.NotLeader;
        if (!self.matches(owner)) self.* = .{ .assignment = owner };
        var source_error: ?anyerror = null;
        inline for (.{ Phase.snapshot, Phase.streaming }) |phase| {
            const request: Request = .{
                .metadata_work = owner,
                .cancellation = .fromAtomic(stop),
                .deadline_ns = time.monotonicNs() +| backfill.default_runtime_quantum_ns,
            };
            try request.ensureActive();
            @call(.auto, execute, args ++ .{ phase, &@field(self, @tagName(phase)), request }) catch |err| {
                // A provider-specific failure must not starve streams on
                // unrelated tables. Authority loss and unknown outcomes
                // stop the pass without replaying any delivery.
                if (!sourceLocal(err)) return err;
                source_error = source_error orelse err;
            };
        }
        if (source_error) |err| return err;
    }
};

/// The host owns cancellation and the next wakeup. A stopped pass must
/// never continue streaming or be diagnosed as a failed publication.
pub const Disposition = enum {
    canceled,
    suspended,
    deferred,
    failed,

    pub fn report(self: Disposition, err: anyerror) void {
        switch (self) {
            .canceled, .suspended => {},
            .deferred => std.log.warn("metadata CDC maintenance job deferred err={s}", .{@errorName(err)}),
            .failed => std.log.err("metadata CDC maintenance job failed err={s}", .{@errorName(err)}),
        }
    }
};

pub fn disposition(err: anyerror) Disposition {
    return switch (err) {
        error.Canceled, error.Cancelled, error.CdcWorkShuttingDown => .canceled,
        error.NotLeader, error.CdcWorkLeaseLost, error.DeadlineExceeded, error.MetadataSnapshotUnavailable => .suspended,
        error.MetadataMutationOutcomeUnknown => .deferred,
        else => if (isExpectedCdcRoundError(err)) .deferred else .failed,
    };
}

fn sourceLocal(err: anyerror) bool {
    return switch (err) {
        error.CdcWorkLeaseLost, error.CdcWorkShuttingDown, error.CdcWorkLeaseRenewalTimeout, error.ReplicationCutoverAuthorityLost, error.MetadataMutationApplyTimeout, error.Timeout, error.LmdbUnexpected, error.Corrupted => false,
        else => isExpectedCdcRoundError(err),
    };
}

/// Run the same coordinator over a local projection or a certified
/// catalog session. Authority is rechecked before a phase touches data.
pub fn runPhase(
    service: anytype,
    input: backfill.SnapshotBackfillRunner,
    phase: Phase,
    cursor: *Cursor,
    request: Request,
) !void {
    var runner = input;
    const permit = try (runner.work_permit orelse return error.NotLeader).forPhase(request);
    try permit.checkpoint(if (phase == .snapshot) .snapshot_step else .stream_step);
    runner.work_permit = permit;
    const budget_ns = (permit.cutoff_ns orelse return error.DeadlineExceeded) -| time.monotonicNs();
    if (budget_ns == 0) return error.DeadlineExceeded;
    switch (phase) {
        .snapshot => {
            const summary = try backfill.runSnapshotRound(runner.alloc, service, runner, budget_ns, cursor);
            if (summary.sources_considered > 0)
                std.log.info("metadata CDC snapshot tables={d} sources={d} started={d} resumed={d} completed={d} yielded={d}", .{
                    summary.tables_considered, summary.sources_considered, summary.sources_started, summary.sources_resumed,
                    summary.sources_completed, summary.sources_yielded,
                });
        },
        .streaming => {
            const summary = try backfill.runStreamingRound(runner.alloc, service, .{
                .alloc = runner.alloc,
                .io = runner.io,
                .registry = runner.registry,
                .write_source = runner.write_source,
                .external_destination = runner.external_destination,
                .secret_store = runner.secret_store,
                .destination_authorizer = runner.destination_authorizer,
                .work_permit = permit,
                .lifecycle_hook = runner.lifecycle_hook,
            }, budget_ns, cursor);
            if (summary.sources_considered > 0)
                std.log.info("metadata CDC streaming tables={d} sources={d} started={d} resumed={d} skipped={d} polled={d} changes={d}", .{
                    summary.tables_considered,                summary.sources_considered, summary.sources_started, summary.sources_resumed,
                    summary.sources_skipped_pending_snapshot, summary.sources_polled,     summary.changes_applied,
                });
        },
    }
}

pub fn isExpectedCdcRoundError(err: anyerror) bool {
    return switch (err) {
        error.UnknownReplicationSource,
        error.UnsupportedReplicationSource,
        error.UnsupportedReplicationStreaming,
        error.UnsupportedReplicationTransform,
        error.UnsupportedReplicationRoute,
        error.ReplicationExactCutoverRequired,
        error.InvalidReplicationSourceConfig,
        error.InvalidReplicationSourceRow,
        error.LibpqUnavailable,
        error.ForeignAuthFailed,
        error.ForeignConnectionFailed,
        error.ForeignConnectionPoolLimitExceeded,
        error.ForeignColumnCacheLimitExceeded,
        error.ForeignQueryFailed,
        error.ForeignProviderIdentityMismatch,
        error.ExactCutoverProviderIdentityMismatch,
        error.ReplicationCutoverAuthorityLost,
        error.ReplicationSourceConfigChanged,
        error.InvalidReplicationCutoverIntent,
        error.ForeignReplicationSlotMissing,
        error.ForeignTableNotFound,
        error.ExactCutoverCleanupPending,
        error.CdcWorkLeaseLost,
        error.CdcWorkShuttingDown,
        error.CdcWorkLeaseRenewalTimeout,
        // A newly provisioned data group can be temporarily leaderless while
        // its hosted owner installs and elects the group. That is source-local
        // CDC deferral, unlike loss of this metadata service's own authority.
        error.GroupLeaderUnavailable,
        error.MetadataMutationApplyTimeout,
        error.Timeout,
        error.FileNotFound,
        error.InvalidQueryRequest,
        // The hosted data owner serializes writers. CDC hitting an already
        // active local writer is ordinary bounded contention, not a failed
        // maintenance job; the next scheduled round owns the retry.
        error.LsmRootWriterAlreadyOpen,
        error.WriterLocked,
        error.LmdbUnexpected,
        error.Corrupted,
        error.UnknownColumn,
        => true,
        else => false,
    };
}

test "catalog CDC schedule separates shutdown and assignment loss from source failures" {
    for ([_]anyerror{ error.Canceled, error.Cancelled, error.CdcWorkShuttingDown }) |err| {
        try std.testing.expectEqual(.canceled, disposition(err));
        try std.testing.expect(!sourceLocal(err));
    }
    try std.testing.expectEqual(.suspended, disposition(error.NotLeader));
    try std.testing.expectEqual(.suspended, disposition(error.CdcWorkLeaseLost));
    try std.testing.expectEqual(.deferred, disposition(error.MetadataMutationOutcomeUnknown));
    try std.testing.expect(!sourceLocal(error.MetadataMutationOutcomeUnknown));
    try std.testing.expectEqual(.deferred, disposition(error.ForeignConnectionFailed));
    try std.testing.expect(sourceLocal(error.ForeignConnectionFailed));
    try std.testing.expectEqual(.failed, disposition(error.OutOfMemory));
}

test "catalog CDC schedule resumes separate scans only within the same assignment" {
    const Fixture = struct {
        owner: Token,
        stop: std.atomic.Value(bool) = .init(false),
        snapshots: usize = 0,
        streams: usize = 0,
        resumed: bool = false,
        failure: ?anyerror = null,
        stop_after_snapshot: bool = false,

        fn deliver(self: *@This(), phase: Phase, cursor: *Cursor, request: Request) !void {
            try std.testing.expectEqualDeep(self.owner, request.metadata_work.?);
            try std.testing.expect(request.deadline_ns != null);
            try request.ensureActive();
            try std.testing.expectEqual(self.resumed, cursor.valid);
            const expected: u64 = if (phase == .snapshot) 101 else 202;
            if (cursor.valid) try std.testing.expectEqual(expected, cursor.table_id);
            cursor.* = .{ .valid = true, .table_id = expected };
            if (phase == .snapshot) {
                self.snapshots += 1;
                if (self.failure) |err| return err;
                if (self.stop_after_snapshot) self.stop.store(true, .release);
            } else self.streams += 1;
        }

        fn run(self: *@This(), schedule: *Schedule) !void {
            try schedule.run(self.owner, &self.stop, deliver, .{self});
        }
    };
    inline for (.{ .raft, .quepaxa }) |engine| {
        var worker: Fixture = .{ .owner = .{ .group = 13, .node = 2, .generation = 9, .incarnation = @splat(2), .engine = engine } };
        var schedule: Schedule = .{};
        try worker.run(&schedule);
        worker.resumed = true;
        try worker.run(&schedule);
        worker.failure = error.ForeignConnectionFailed;
        try std.testing.expectError(error.ForeignConnectionFailed, worker.run(&schedule));
        try std.testing.expectEqual(3, worker.streams);
        for ([_]anyerror{ error.MetadataMutationOutcomeUnknown, error.NotLeader, error.CdcWorkLeaseLost, error.DeadlineExceeded }) |err| {
            worker.failure = err;
            try std.testing.expectError(err, worker.run(&schedule));
        }
        try std.testing.expectEqual(3, worker.streams);
        try std.testing.expectEqual(7, worker.snapshots);
        worker.failure = null;
        worker.resumed = false;
        worker.owner.node = 3;
        worker.owner.generation += 1;
        try worker.run(&schedule);
        worker.owner.node = 2;
        worker.owner.generation += 1;
        try worker.run(&schedule);
        worker.owner.incarnation = @splat(3);
        try worker.run(&schedule);
        worker.resumed = true;
        worker.stop_after_snapshot = true;
        try std.testing.expectError(error.Canceled, worker.run(&schedule));
        try std.testing.expectEqual(6, worker.streams);
        try std.testing.expectEqual(11, worker.snapshots);
        try std.testing.expectError(error.Canceled, worker.run(&schedule));
        try std.testing.expectEqual(11, worker.snapshots);
    }
}

test "catalog CDC schedule checks assignment and cancellation at a delayed publication" {
    const Fixture = struct {
        stop: std.atomic.Value(bool) = .init(false),
        deadline: u64 = std.math.maxInt(u64),
        checks: usize = 0,

        fn check(raw: *anyopaque, _: backfill.WorkKind) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.checks += 1;
            self.stop.store(true, .release);
        }
        fn budget(raw: *anyopaque) !u64 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.deadline;
        }
    };
    inline for (.{ .raft, .quepaxa }) |engine| {
        const token: Token = .{ .group = 13, .node = 2, .generation = 9, .incarnation = @splat(2), .engine = engine };
        var fixture: Fixture = .{};
        const permit: backfill.WorkPermit = .{ .ptr = &fixture, .catalog_work = token, .checkpoint_fn = Fixture.check, .deadline_fn = Fixture.budget };
        var request: Request = .{ .metadata_work = token, .deadline_ns = time.monotonicNs() +| backfill.default_runtime_quantum_ns, .cancellation = .fromAtomic(&fixture.stop) };
        const active = try permit.forPhase(request);
        try std.testing.expectEqual(request.deadline_ns.?, try active.deadlineNs());
        fixture.deadline = request.deadline_ns.? - std.time.ns_per_ms;
        try std.testing.expectEqual(fixture.deadline, try active.deadlineNs());
        request.metadata_work.?.generation += 1;
        try std.testing.expectError(error.NotLeader, permit.forPhase(request));
        request.metadata_work = token;
        request.metadata_work.?.incarnation = @splat(3);
        try std.testing.expectError(error.NotLeader, permit.forPhase(request));
        try std.testing.expectError(error.Canceled, active.checkpoint(.stream_step));
        try std.testing.expectError(error.Canceled, active.checkpoint(.stream_step));
        try std.testing.expectEqual(1, fixture.checks);
    }
}
