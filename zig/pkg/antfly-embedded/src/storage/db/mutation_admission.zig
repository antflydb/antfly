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

//! Mutation policy is independent of the log used to order an operation.
//! The caller authenticates the request, checks the write gate and binds a
//! route. Only a lookup at an authoritative applied cut can produce .absent.
//! A changing cut must cause conditional submission to fail before proposal.
const std = @import("std");

pub const Digest = [32]u8;
pub const ClientReceipt = struct {
    key: Digest,
    digest: Digest,

    /// The public id already includes the credential. Scope the physical
    /// marker by target, independently of the current leader or LSN.
    pub fn init(table: []const u8, group: u64, id: u128, fingerprint: Digest) !ClientReceipt {
        if (table.len == 0 or group == 0 or id == 0) return error.InvalidRequestIdentity;
        var scope: [24]u8 = undefined;
        std.mem.writeInt(u64, scope[0..8], group, .big);
        std.mem.writeInt(u128, scope[8..24], id, .big);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly:document-receipt:v1\x00");
        hash.update(&scope);
        hash.update(table);
        return .{ .key = hash.finalResult(), .digest = fingerprint };
    }
};

/// Facts applicable to this one ordered position, including its optional
/// original client identity. Replication adapters cannot re-plan a committed
/// operation when a newer catalog becomes available.
pub const Ordered = struct {
    worker: bool = false,
    client: ?ClientReceipt = null,
};

pub fn fingerprintOf(canonical: []const u8) Digest {
    var hash: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(canonical, &hash, .{});
    return hash;
}

/// Preserve the durable domain of existing graph claims.
pub fn graphReservation(fingerprint: Digest) Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:graph-reservation:v1\x00");
    hash.update(&fingerprint);
    return hash.finalResult();
}

/// Use the same inventory for a public request and the per-range buffers
/// built from it. Predicates and authority votes carry no source postimage.
pub fn mutatesSource(rows: anytype) bool {
    inline for (.{ "writes", "deletes", "transforms", "graph_writes", "graph_deletes" }) |name| {
        const values = @field(rows, name);
        const items = if (@typeInfo(@TypeOf(values)) == .pointer) values else values.items;
        if (items.len != 0) return true;
    }
    return false;
}

pub const Constraints = struct {
    graph: bool = false,
    integrity: bool = false,
    participants: bool = false,
    source: bool = false,

    /// Both planning and the final owner admission derive reservations
    /// from the actual source effects at their own authoritative route.
    pub fn routed(route: anytype, rows: anytype) Constraints {
        return .{ .graph = route.has_dag and mutatesSource(rows) };
    }

    pub fn reservation(self: Constraints) Intent {
        return if (self.graph) .reserve_graph else .rows;
    }

    pub fn coordinated(self: Constraints) bool {
        return self.graph or self.integrity or self.participants or self.source;
    }
};

/// Only deterministic, terminal decisions can consume a client identity.
/// Transport failures and indeterminate proposals never become receipts.
pub const Rejection = enum(u8) {
    intent_conflict = 3,
    version_conflict = 4,
    topology_busy = 5,
    history_full = 6,

    pub fn failure(self: Rejection) anyerror {
        return switch (self) {
            .intent_conflict => error.IntentConflict,
            .version_conflict => error.TimelineVersionConflict,
            .topology_busy => error.IntegrityTopologyBusy,
            .history_full => error.HistoryFull,
        };
    }
};

pub const History = union(enum) {
    absent,
    committed: Digest,
    // The request exists but its outcome is not yet covered by this read.
    pending,
    rejected: struct { fingerprint: Digest, reason: Rejection },

    // The storage owner and its isolated ABI share one bounded representation.
    // An unfilled result cannot certify absence. Only terminal outcomes may
    // be persisted in the document store.
    pub const Bytes = [33]u8;
    pub fn encode(self: History) Bytes {
        return switch (self) {
            .pending => @splat(0),
            .absent => [_]u8{1} ++ @as(Digest, @splat(0)),
            .committed => |digest| [_]u8{2} ++ digest,
            .rejected => |r| [_]u8{@backingInt(r.reason)} ++ r.fingerprint,
        };
    }

    pub fn decode(bytes: Bytes) !History {
        const value = bytes[1..].*;
        return switch (bytes[0]) {
            0, 1 => if (!std.mem.allEqual(u8, &value, 0)) error.CorruptOutcomeMarker else if (bytes[0] == 1) .absent else .pending,
            2 => .{ .committed = value },
            3, 4, 5, 6 => .{ .rejected = .{ .fingerprint = value, .reason = @fromBackingInt(@intCast(bytes[0])) } },
            else => error.CorruptOutcomeMarker,
        };
    }
};

/// A durable identity can attest either a completed row command or the
/// ownership of a still-resolvable graph transaction. The latter never
/// constitutes a successful document mutation on its own.
pub const Claim = enum { ordinary_applied, graph_reserved };

/// The planner selects an intent. Only the applied outcome determines what
/// the caller may report. In particular a reservation is never a row commit.
pub const Intent = enum {
    rows,
    reserve_graph,

    pub fn admittedDigest(self: Intent, fingerprint: Digest) Digest {
        return switch (self) {
            .rows => fingerprint,
            .reserve_graph => graphReservation(fingerprint),
        };
    }

    pub fn applied(self: Intent) Claim {
        return switch (self) {
            .rows => .ordinary_applied,
            .reserve_graph => .graph_reserved,
        };
    }

    pub fn validate(self: Intent, constraints: Constraints) !void {
        switch (self) {
            .rows => try requireOrdinary(constraints),
            .reserve_graph => if (!constraints.graph) return error.GraphConstraintNotReady,
        }
    }
};

pub const Applied = struct {
    claim: Claim,
    table_id: u64,
};

/// Borrowed for one synchronous submission, including any forwarding hop.
/// Keep this separate from persisted client identity and replicated bytes.
/// A receipt can report the opposite of the requested intent after a schema
/// change. No caller may infer an outcome from an attempted operation.
pub const Submission = struct {
    id: u128,
    intent: Intent,
    result: ?Claim = null,

    pub fn completed(self: Submission) !Claim {
        return self.result orelse error.RaftBatchWriteOutcomeUnknown;
    }

    pub fn requireRows(self: Submission) !void {
        if (try self.completed() != .ordinary_applied) return error.TopologyChanged;
    }
};

/// A replica locates evidence and verifies its local application. The
/// database owns the decision to return an old result or admit a new slot.
/// A sealed handoff has already certified its full cut. A live log must
/// supply the applied position witnessed by this particular attempt.
pub const ReceiptResolver = struct {
    fingerprint: Digest,
    submission: ?*Submission,

    pub const Cut = union(enum) { sealed, through: u64 };

    pub fn resolve(self: @This(), cut: Cut, reader: anytype) !?u64 {
        if (self.submission) |request| if (request.result != null) return error.InvalidRequestIdentity;
        const found = try reader.lookup() orelse return null;
        const at = reader.position(found);
        if (cut == .through and at > cut.through) return error.PrefixChanged;
        // Keep the authority check ahead of any payload conflict, including
        // deterministic errors. A failed result lookup is never absence.
        const outcome = try reader.authorizedResult(found);
        if (outcome.applied_index != at) return error.RaftBatchWriteOutcomeUnknown;
        try self.complete(try replayOutcome(self.fingerprint, found.fingerprint, outcome));
        return at;
    }

    pub fn complete(self: @This(), claim: Claim) !void {
        if (self.submission) |request| {
            if (request.result != null) return error.InvalidRequestIdentity;
            request.result = claim;
        } else if (claim != .ordinary_applied) return error.TopologyChanged;
    }
};

/// Both an applied quorum prefix and a handed-off prefix certify an exact
/// command result. The digest must match before exposing a terminal error.
/// Raw entries with no client digest have no authority over a logical retry.
fn replayOutcome(fingerprint: Digest, original: ?Digest, outcome: anytype) !Claim {
    const durable = original orelse return error.RequestConflict;
    const claim = try recorded(decide(fingerprint, .{ .committed = durable }, .{})) orelse
        return error.RaftBatchWriteOutcomeUnknown;
    _ = try outcome.requireSuccess();
    return claim;
}

pub const Decision = union(enum) {
    replay,
    conflict,
    ordinary,
    coordinate: Constraints,
    resume_graph,
    rejected: Rejection,
    retry,
};

/// Decide once, before computing a new postimage. A recorded reservation
/// survives removal of the constraint that created it. An incomplete lookup
/// is never authorization to submit a new command.
pub fn decide(fingerprint: Digest, history: History, constraints: Constraints) Decision {
    switch (history) {
        .pending => return .retry,
        .rejected => |r| return if (std.mem.eql(u8, &r.fingerprint, &fingerprint))
            .{ .rejected = r.reason }
        else
            .conflict,
        .committed => |original| {
            if (std.mem.eql(u8, &original, &fingerprint)) return .replay;
            if (std.mem.eql(u8, &original, &graphReservation(fingerprint))) return .resume_graph;
            return .conflict;
        },
        .absent => return plan(constraints),
    }
}

/// Adapters supply their authoritative lookup. Only absence permits the
/// caller to start preparing the selected kind of mutation.
pub fn recorded(decision: Decision) !?Claim {
    return switch (decision) {
        .replay => .ordinary_applied,
        .resume_graph => .graph_reserved,
        .conflict => error.RequestConflict,
        // The ordered apply result names the internal timeline failure.
        // A duplicate must return the same public result as the first attempt.
        .rejected => |reason| if (reason == .version_conflict) error.VersionConflict else reason.failure(),
        .retry => error.RaftBatchWriteOutcomeUnknown,
        .ordinary, .coordinate => null,
    };
}

pub fn requireOrdinary(constraints: Constraints) !void {
    if (plan(constraints) != .ordinary) return error.TopologyChanged;
}

pub fn plan(constraints: Constraints) Decision {
    if (constraints.coordinated()) return .{ .coordinate = constraints };
    return .ordinary;
}

test "mutation admission preserves original outcomes across constraint and leader changes" {
    const expect = std.testing.expect;
    const id = fingerprintOf("increment");
    const scope = try ClientReceipt.init("docs", 4, 8, id);
    try expect(!std.meta.eql(scope.key, (try ClientReceipt.init("other", 4, 8, id)).key));
    try expect(!std.meta.eql(scope.key, (try ClientReceipt.init("docs", 5, 8, id)).key));
    try std.testing.expectError(error.InvalidRequestIdentity, ClientReceipt.init("docs", 4, 0, id));
    try expect(decide(id, .absent, .{}) == .ordinary);
    inline for ([_]Intent{ .rows, .reserve_graph }) |intent| {
        const stored = intent.admittedDigest(id);
        try expect((try recorded(decide(id, .{ .committed = stored }, .{}))).? == intent.applied());
        try expect(decide(fingerprintOf("different"), .{ .committed = stored }, .{}) == .conflict);
    }
    try expect(try recorded(decide(id, .absent, .{})) == null);
    try expect(try recorded(decide(id, .{ .committed = id }, .{ .graph = true })) == .ordinary_applied);
    try expect(try recorded(decide(id, .{ .committed = graphReservation(id) }, .{})) == .graph_reserved);
    try std.testing.expectError(error.RequestConflict, recorded(.conflict));
    try std.testing.expectError(error.GraphConstraintNotReady, Intent.reserve_graph.validate(.{}));
    try std.testing.expectError(error.TopologyChanged, Intent.rows.validate(.{ .graph = true }));
    for ([_]Constraints{ .{ .graph = true }, .{ .participants = true }, .{ .source = true }, .{ .integrity = true } }) |constraints| {
        try expect(decide(id, .absent, constraints) == .coordinate);
        try expect(decide(id, .pending, constraints) == .retry);
        try expect(decide(id, .{ .committed = id }, constraints) == .replay);
        try expect(decide(id, .{ .committed = fingerprintOf("different") }, constraints) == .conflict);
    }
    try expect(decide(id, .{ .committed = graphReservation(id) }, .{}) == .resume_graph);
    for (std.enums.values(Rejection)) |reason| {
        const record: History = .{ .rejected = .{ .fingerprint = id, .reason = reason } };
        const durable = try History.decode(record.encode());
        try std.testing.expectEqualDeep(record, durable);
        try expect(decide(id, durable, .{ .graph = true }).rejected == reason);
        try std.testing.expectError(if (reason == .version_conflict) error.VersionConflict else reason.failure(), recorded(decide(id, durable, .{})));
        try expect(decide(fingerprintOf("other"), durable, .{}) == .conflict);
    }
    try expect(try History.decode(@splat(0)) == .pending);
    try std.testing.expectError(error.CorruptOutcomeMarker, History.decode(@splat(255)));
}

test "mutation admission binds replay to the recorded digest and applied result" {
    const Outcome = struct {
        rejected: bool = false,
        pub fn requireSuccess(self: @This()) !void {
            if (self.rejected) return error.VersionConflict;
        }
    };
    const fp = fingerprintOf("increment");
    const ok = Outcome{};
    const rejected = Outcome{ .rejected = true };
    var request = Submission{ .id = 7, .intent = .rows };
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, request.completed());
    request.result = try replayOutcome(fp, graphReservation(fp), ok);
    try std.testing.expectEqual(Claim.graph_reserved, try request.completed());
    try std.testing.expectError(error.TopologyChanged, request.requireRows());
    request.intent = .reserve_graph;
    request.result = try replayOutcome(fp, fp, ok);
    try request.requireRows();
    try std.testing.expectError(error.RequestConflict, replayOutcome(fp, null, ok));
    try std.testing.expectError(error.RequestConflict, replayOutcome(fp, fingerprintOf("different"), rejected));
    try std.testing.expectError(error.VersionConflict, replayOutcome(fp, fp, rejected));
}

test "mutation admission resolves sealed and live receipts through one authorized outcome" {
    const fp = fingerprintOf("same document");
    const Reader = struct {
        const Record = struct { index: u64, fingerprint: ?Digest };
        const Result = struct {
            applied_index: u64,
            rejection: ?anyerror = null,

            pub fn requireSuccess(self: @This()) !u64 {
                if (self.rejection) |err| return err;
                return self.applied_index;
            }
        };
        original: ?Record = null,
        result: Result = .{ .applied_index = 12 },
        lookup_error: ?anyerror = null,
        admission_error: ?anyerror = null,
        examined: usize = 0,

        pub fn lookup(self: *@This()) !?Record {
            if (self.lookup_error) |err| return err;
            return self.original;
        }
        pub fn position(_: *@This(), value: Record) u64 {
            return value.index;
        }
        pub fn authorizedResult(self: *@This(), _: Record) !Result {
            self.examined += 1;
            if (self.admission_error) |err| return err;
            return self.result;
        }
    };
    inline for ([_]ReceiptResolver.Cut{ .sealed, .{ .through = 12 } }) |cut| {
        var reader: Reader = .{};
        var request: Submission = .{ .id = 7, .intent = .rows };
        const client: ReceiptResolver = .{ .fingerprint = fp, .submission = &request };
        try std.testing.expect(try client.resolve(cut, &reader) == null);
        reader.lookup_error = error.RequestExpired;
        try std.testing.expectError(error.RequestExpired, client.resolve(cut, &reader));
        reader.lookup_error = null;
        reader.original = .{ .index = 12, .fingerprint = graphReservation(fp) };
        try std.testing.expectError(error.PrefixChanged, client.resolve(.{ .through = 11 }, &reader));
        try std.testing.expectEqual(0, reader.examined);
        reader.result.applied_index = 11;
        try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, client.resolve(cut, &reader));
        reader.result.applied_index = 12;
        reader.original.?.fingerprint = null;
        reader.admission_error = error.TopologyChanged;
        try std.testing.expectError(error.TopologyChanged, client.resolve(cut, &reader));
        reader.admission_error = null;
        try std.testing.expectError(error.RequestConflict, client.resolve(cut, &reader));
        reader.original.?.fingerprint = graphReservation(fp);
        const bounded: ReceiptResolver = .{ .submission = null, .fingerprint = fp };
        try std.testing.expectError(error.TopologyChanged, bounded.resolve(cut, &reader));
        try std.testing.expect(request.result == null);
        try std.testing.expectEqual(@as(u64, 12), (try client.resolve(cut, &reader)).?);
        try std.testing.expectEqual(Claim.graph_reserved, try request.completed());
    }
}
