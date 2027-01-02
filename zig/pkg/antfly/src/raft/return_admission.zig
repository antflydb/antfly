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

//! Admit commands by request identity on a Raft replica returned from QuePaxa.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const raft = @import("raft_engine");
const handoff = @import("../replication/handoff.zig");
const request_identity = @import("../replication/request_identity.zig");
const writes = @import("../common/replicated_write.zig");

pub const Invocation = union(enum) {
    admitted: []const u8,
    history,
};

pub const ReturnedRequest = struct {
    fingerprint: ?request_identity.Digest,
    outcome: writes.CommandResult,
};

/// Borrowed durable application verifier for an explicitly authorized shard.
pub const Format = enum { raw, native };

pub const Application = struct {
    format: Format = .raw,
    protected_native: bool = false,
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        verify: *const fn (*anyopaque, u64, u64, [32]u8, u64, ?[32]u8) anyerror!void,
        verify_checkpoint: ?*const fn (*anyopaque, u64, u64, [32]u8, u64, u64, u64, []const u8, *std.Io.Reader, [32]u8) anyerror!void = null,
        verify_staged: ?*const fn (*anyopaque, u64, u64, u64, [32]u8, @import("../replication/return_image.zig").Image, [32]u8) anyerror!void = null,
        lookup: *const fn (*anyopaque, std.mem.Allocator, u64, [32]u8, u128, Invocation) anyerror!?ReturnedRequest,
    };

    /// A usable protected mount can verify both the cut and every
    /// subsequent checkpoint, including a received follower snapshot.
    pub fn requireProtection(self: Application, protected: bool) !void {
        if (protected != self.protected_native or
            (protected and (self.format != .native or self.vtable.verify_staged == null or self.vtable.verify_checkpoint == null)))
            return error.UnsupportedRaftReturnHost;
    }

    pub fn verifyReturnCheckpoint(self: Application, group: u64, cut: u64, plan: [32]u8, index: u64, term: u64, size: u64, manifest: []const u8, input: *std.Io.Reader, expected_receipts: [32]u8) !void {
        if (!self.protected_native or self.format != .native or index <= cut) return error.UnsupportedRaftReturnHost;
        const verify = self.vtable.verify_checkpoint orelse return error.UnsupportedRaftReturnHost;
        try verify(self.ptr, group, cut, plan, index, term, size, manifest, input, expected_receipts);
    }

    pub fn verifyStagedNativeReturn(self: Application, group: u64, cut: u64, term: u64, digest: [32]u8, image: @import("../replication/return_image.zig").Image, expected_receipts: [32]u8) !void {
        if (!self.protected_native or self.format != .native) return error.UnsupportedRaftReturnHost;
        const verify = self.vtable.verify_staged orelse return error.UnsupportedRaftReturnHost;
        try verify(self.ptr, group, cut, term, digest, image, expected_receipts);
    }

    pub fn verifyRaftReturn(self: Application, group: u64, cut: u64, plan: [32]u8, applied: u64) !void {
        if (self.protected_native or self.format != .raw) return error.UnsupportedRaftReturnHost;
        try self.vtable.verify(self.ptr, group, cut, plan, applied, null);
    }

    pub fn verifyNativeRaftReturn(self: Application, group: u64, cut: u64, plan: [32]u8, applied: u64, expected_receipts: ?[32]u8) !void {
        if (self.format != .native or self.protected_native != (expected_receipts != null))
            return error.UnsupportedRaftReturnHost;
        try self.vtable.verify(self.ptr, group, cut, plan, applied, expected_receipts);
    }
};

/// Operator-provisioned plan and its independently approved digest.
pub const NativeAuthorization = struct {
    plan: handoff.ReturnPlan,
    authorized: [32]u8,

    pub fn validate(self: NativeAuthorization) !void {
        if (!std.mem.eql(u8, &try self.plan.digest(), &self.authorized)) return error.ConflictingHandoff;
    }
};

pub const NativeAuthorizations = struct {
    arena: std.heap.ArenaAllocator,
    entries: []const NativeAuthorization,

    pub fn load(alloc: std.mem.Allocator, io: std.Io, path: []const u8) !NativeAuthorizations {
        const encoded = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(1024 * 1024));
        defer alloc.free(encoded);
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const scratch = arena.allocator();
        const Item = struct { plan: handoff.ReturnPlan, authorized: []const u8 };
        const supplied = try record_reader.parseFromSliceLeaky([]const Item, scratch, encoded, .{ .allocate = .alloc_always });
        const entries = try scratch.alloc(NativeAuthorization, supplied.len);
        for (entries, supplied) |*entry, item| {
            entry.plan = item.plan;
            if (item.authorized.len != 64) return error.ConflictingHandoff;
            _ = std.fmt.hexToBytes(&entry.authorized, item.authorized) catch return error.ConflictingHandoff;
            try entry.validate();
        }
        return .{ .arena = arena, .entries = entries };
    }

    pub fn deinit(self: *NativeAuthorizations) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub const Binding = struct {
    plan: handoff.ReturnPlan,
    authorized: [32]u8,
    application: Application,

    pub fn find(items: []const Binding, group: u64) ?*const Binding {
        for (items) |*item| if (item.plan.target_group == group) return item;
        return null;
    }
};

pub fn validateBindings(bindings: []const Binding) !void {
    for (bindings, 0..) |binding, i| {
        if (binding.plan.identified_rows and binding.application.format != .native) return error.WrongHandoffApplication;
        try binding.application.requireProtection(binding.plan.protected_native);
        if (!std.mem.eql(u8, &try binding.plan.digest(), &binding.authorized)) return error.ConflictingHandoff;
        for (bindings[0..i]) |previous| {
            if (previous.plan.target_group == binding.plan.target_group) return error.ConflictingHandoff;
        }
    }
}

/// The WAL owns a copy of the approved voter order. A checkpoint can
/// advance the applied index, but cannot supply a replacement roster.
pub const FixedRoster = struct {
    group: u64,
    voters: []const u64,

    pub fn matches(self: FixedRoster, group: u64, conf: raft.core.ConfState) bool {
        return group == self.group and self.voters.len != 0 and
            std.mem.eql(u64, conf.voters, self.voters) and !conf.auto_leave and
            conf.voters_outgoing.len == 0 and conf.learners.len == 0 and conf.learners_next.len == 0;
    }

    pub fn normal(entries: []const raft.core.Entry) bool {
        for (entries) |entry| if (entry.entry_type != .normal) return false;
        return true;
    }

    /// Check the live log just before Raft.step. Let Raft answer a stale
    /// message or a mismatched prefix probe without consuming its entries.
    pub fn admitsInbound(self: FixedRoster, engine: *const raft.core.raft.Raft, msg: raft.core.Message) bool {
        if (msg.term < engine.hard_state.current_term) return true;
        return switch (msg.msg_type) {
            .append_entries => normal(msg.entries) or !engine.log.matchTerm(msg.log_index, msg.log_term),
            .snapshot => if (msg.snapshot) |snapshot|
                snapshot.metadata.index <= engine.log.committed or self.matches(engine.cfg.group_id, snapshot.metadata.conf_state)
            else
                false,
            else => true,
        };
    }

    pub fn requireReady(self: FixedRoster, group: u64, ready: raft.core.Ready) !void {
        if (group != self.group or !normal(ready.entries) or !normal(ready.committed_entries))
            return error.ConflictingHandoff;
        if (ready.conf_state) |conf| if (!self.matches(group, conf)) return error.ConflictingHandoff;
        if (ready.snapshot) |snapshot| if (!self.matches(group, snapshot.metadata.conf_state)) return error.ConflictingHandoff;
    }
};

/// Holds the lifetime of the mounted WAL. Inspecting a preloaded projection
/// never grants authority to mount a different or ordinary replica root.
pub const Guard = struct {
    alloc: std.mem.Allocator,
    roster: *const FixedRoster,
    plan: [32]u8,
    application: Application,
    downstream: ?raft.core.ProposalAdmission,
    identified_rows: bool = false,

    pub fn admission(self: *Guard) raft.core.ProposalAdmission {
        return .{ .ptr = self, .check = check };
    }

    pub fn fromAdmission(value: ?raft.core.ProposalAdmission) ?*Guard {
        const current = value orelse return null;
        if (current.check != &check) return null;
        return @ptrCast(@alignCast(current.ptr));
    }

    pub fn outcome(self: *const Guard, command: writes.Command) !?writes.CommandResult {
        const record = (try self.lookup(command.request_id, .{ .admitted = command.bytes })) orelse return null;
        return record.outcome;
    }

    pub fn lookup(self: *const Guard, request_id: u128, invocation: Invocation) !?ReturnedRequest {
        return self.application.vtable.lookup(self.application.ptr, self.alloc, self.roster.group, self.plan, request_id, invocation);
    }

    fn check(ptr: *anyopaque, context: raft.core.ProposalAdmission.Context) !void {
        const self: *Guard = @ptrCast(@alignCast(ptr));
        if (context.group_id != self.roster.group) return error.ConflictingHandoff;
        // Only the voters staged by the authorized plan have a durable guard.
        if (!FixedRoster.normal(context.proposed_entries)) return error.MembershipChangeFenced;
        for (context.proposed_entries) |entry| {
            if (entry.data.len == 0) continue;
            if (self.application.format == .native and context.origin != .local)
                return error.ReturnRequestIdentityRequired;
            if (try request_identity.RaftRequest.decode(entry.data)) |request| {
                if (self.application.format != .native or !self.identified_rows) return error.IdentifiedBatchUnsupported;
                if (context.request_id != request.id or context.proposed_entries.len != 1)
                    return error.ReturnRequestIdentityRequired;
                if (entry.data.len > @import("../storage/data_raft_projection_wire.zig").max_committed_entry_bytes)
                    return error.InvalidBatchRequest;
                var rows = try @import("../data/raft_batch.zig").decodeReturnedRows(self.alloc, request.admitted);
                defer rows.deinit(self.alloc);
            } else if (self.application.format == .native and context.request_id != null) {
                // The owner checks the installed route, applied prefix and
                // exact bytes of its statement permit below. An identity
                // alone cannot authorize a stamped proposal.
                if (!self.identified_rows or self.downstream == null) return error.IdentifiedBatchUnsupported;
                const statements = @import("../data/statement_entry.zig");
                if (entry.data.len > statements.max_bytes) return error.InvalidBatchRequest;
                const statement = try request_identity.Statement.decode(entry.data) orelse return error.IdentifiedBatchUnsupported;
                if (statement.id != context.request_id) return error.ReturnRequestIdentityRequired;
                if (!statements.looksLikeEntry(entry.data)) return error.InvalidReplicatedBatch;
            }
            if (context.request_id) |id| {
                if (context.proposed_entries.len != 1) return error.ReturnRequestIdentityRequired;
                if (try self.outcome(.{ .request_id = id, .bytes = entry.data }) != null)
                    return error.ReturnRequestAlreadyApplied;
            } else {
                if (self.application.format != .native or try request_identity.fromAdmitted(entry.data) != null)
                    return error.ReturnRequestIdentityRequired;
            }
        }
        if (self.downstream) |next| try next.check(next.ptr, context);
    }
};

test "returned statements require a local matching identity, unused key and exact owner permit" {
    const Fixture = struct {
        permit: ?[]const u8 = null,
        known: ?request_identity.Digest = null,

        const Receipt = struct {
            fingerprint: ?request_identity.Digest,
            index: u64 = 3,

            pub fn outcome(_: @This()) []const u8 {
                return &.{ 0, 0, 0, 0 };
            }

            pub fn deinit(_: @This(), _: std.mem.Allocator) void {}
        };

        pub fn verifyNativeRaftReturn(_: *@This(), _: u64, _: u64, _: [32]u8, _: u64, _: ?[32]u8) !void {}

        pub fn raftReturnReceiptMatching(self: *@This(), _: std.mem.Allocator, group: u64, plan: [32]u8, id: u128, match: @import("../storage/data_raft_projection_wire.zig").ReturnReceiptMatch) !?Receipt {
            if (group != 2 or id != 11 or !std.mem.allEqual(u8, &plan, 8)) return error.ConflictingHandoff;
            if (match == .encoded) return error.InvalidRequestIdentity;
            const original = self.known orelse return null;
            if (match == .logical and !std.mem.eql(u8, &original, &match.logical)) return error.RequestConflict;
            return .{ .fingerprint = original };
        }

        fn admit(ptr: *anyopaque, context: raft.core.ProposalAdmission.Context) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try @import("../data/merge_membership_admission.zig").checkWithInstall(std.testing.allocator, .{
                .applied_index = 3,
                .statement_head = .{ .position = .{ .term = 1, .index = 3 }, .seal = null },
            }, context, self.permit);
        }
    };
    const a = std.testing.allocator;
    const digest = request_identity.digest("ordinary request");
    const bytes = try request_identity.Statement.encode(a, 11, digest, "{\"table\":\"docs\",\"batch\":null,\"statement_v1\":{}}");
    defer a.free(bytes);
    const entry: raft.core.Entry = .{ .index = 4, .data = bytes };
    var context: raft.core.ProposalAdmission.Context = .{
        .group_id = 2,
        .conf_state = .{},
        .applied_index = 3,
        .pending_conf_index = 0,
        .first_index = 4,
        .retained_entries = &.{},
        .proposed_entries = &.{entry},
        .origin = .local,
        .request_id = 11,
    };
    var fixture: Fixture = .{};
    var guard: Guard = .{
        .alloc = a,
        .roster = &.{ .group = 2, .voters = &.{ 1, 2, 3 } },
        .plan = @splat(8),
        .application = @import("../data/raft_return_writer.zig").nativeApplication(&fixture),
        .downstream = null,
        .identified_rows = true,
    };
    const hook = guard.admission();
    try std.testing.expectError(error.IdentifiedBatchUnsupported, hook.check(hook.ptr, context));
    guard.downstream = .{ .ptr = &fixture, .check = Fixture.admit };
    try std.testing.expectError(error.MembershipChangeFenced, hook.check(hook.ptr, context));
    fixture.permit = "unrelated command";
    try std.testing.expectError(error.MembershipChangeFenced, hook.check(hook.ptr, context));
    fixture.permit = bytes;
    try hook.check(hook.ptr, context);
    guard.identified_rows = false;
    try std.testing.expectError(error.IdentifiedBatchUnsupported, hook.check(hook.ptr, context));
    guard.identified_rows = true;
    context.origin = .forwarded;
    try std.testing.expectError(error.ReturnRequestIdentityRequired, hook.check(hook.ptr, context));
    context.origin = .local;
    context.request_id = null;
    try std.testing.expectError(error.ReturnRequestIdentityRequired, hook.check(hook.ptr, context));
    context.request_id = 12;
    try std.testing.expectError(error.ReturnRequestIdentityRequired, hook.check(hook.ptr, context));
    context.request_id = 11;
    context.proposed_entries = &.{ entry, entry };
    try std.testing.expectError(error.ReturnRequestIdentityRequired, hook.check(hook.ptr, context));
    const unrelated = try request_identity.Statement.encode(a, 11, digest, "{\"table\":\"docs\",\"batch\":{}}");
    defer a.free(unrelated);
    context.proposed_entries = &.{.{ .data = unrelated }};
    try std.testing.expectError(error.InvalidReplicatedBatch, hook.check(hook.ptr, context));
    context.proposed_entries = &.{entry};
    fixture.known = digest;
    try std.testing.expectError(error.ReturnRequestAlreadyApplied, hook.check(hook.ptr, context));
    fixture.known = request_identity.graphReservation(digest);
    try std.testing.expectError(error.RequestConflict, hook.check(hook.ptr, context));
    const record = (try guard.lookup(11, .history)) orelse return error.MissingReturnReceipt;
    try std.testing.expectEqualDeep(fixture.known, record.fingerprint);
    try std.testing.expectEqual(3, try record.outcome.requireSuccess());
}
