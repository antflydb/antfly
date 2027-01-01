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
const raft_mod = @import("raft.zig");
const raw_node_mod = @import("raw_node.zig");
const storage_mod = @import("storage.zig");
const message_mod = @import("message.zig");
const logger_mod = @import("logger.zig");
const random_mod = @import("random.zig");
const types = @import("types.zig");

fn clearMessages(raft: *raft_mod.Raft) void {
    for (raft.messages.items) |*msg| msg.deinit(std.testing.allocator);
    raft.messages.clearRetainingCapacity();
}

const LeaderFixture = struct {
    storage: storage_mod.MemoryStorage,
    raft: raft_mod.Raft,
};

const AdmissionFenceFixture = struct {
    durable_fenced: bool = false,
    saw_pending_configuration: bool = false,
    calls: usize = 0,

    fn check(ptr: *anyopaque, context: raft_mod.ProposalAdmission.Context) !void {
        const self: *AdmissionFenceFixture = @ptrCast(@alignCast(ptr));
        self.calls += 1;
        var fenced = self.durable_fenced;
        for (context.retained_entries) |entry| {
            if (entry.index > context.applied_index and std.mem.eql(u8, entry.data, "acquire")) fenced = true;
        }
        for (context.proposed_entries) |entry| {
            if (entry.entry_type != .normal and fenced) return error.MembershipChangeFenced;
            if (std.mem.eql(u8, entry.data, "acquire")) {
                if (context.pending_conf_index > context.applied_index) {
                    self.saw_pending_configuration = true;
                    return error.PendingConfChange;
                }
                if (context.conf_state.voters_outgoing.len > 0) return error.MustLeaveJointFirst;
                fenced = true;
            }
        }
    }
};

test "append admission fences direct forwarded and batched membership before barrier apply" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();
    fixture.raft.storage = fixture.storage.storage();
    var fence = AdmissionFenceFixture{};
    fixture.raft.cfg.proposal_admission = .{ .ptr = &fence, .check = AdmissionFenceFixture.check };
    fixture.raft.pending_conf_index = 0;
    try fixture.raft.propose("acquire");
    const last = fixture.raft.log.lastIndex();
    const change = types.ConfChange{ .change_type = .add_learner_node, .node_id = 3 };
    try std.testing.expectError(error.MembershipChangeFenced, fixture.raft.proposeConfChange(change));
    try std.testing.expectError(error.MembershipChangeFenced, fixture.raft.proposeConfChangeV2(.{
        .changes = @constCast(&[_]types.ConfChangeSingle{.{ .change_type = .add_learner_node, .node_id = 3 }}),
    }));
    const encoded = try change.encode(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    try std.testing.expectError(error.MembershipChangeFenced, fixture.raft.step(.{
        .msg_type = .propose,
        .from = 2,
        .to = 1,
        .entries = @constCast(&[_]types.Entry{.{ .entry_type = .conf_change, .data = encoded }}),
    }));
    try std.testing.expectEqual(last, fixture.raft.log.lastIndex());

    // A committed/application-restored fence still guards configuration when
    // its acquisition entry has been compacted out of the retained suffix.
    fence.durable_fenced = true;
    fixture.raft.log.applied = last;
    try fixture.raft.compactAppliedLogTo(last);
    try std.testing.expectError(error.MembershipChangeFenced, fixture.raft.proposeConfChange(change));
}

test "append admission exposes pending configuration and validates complete atomic batches" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();
    fixture.raft.storage = fixture.storage.storage();
    var fence = AdmissionFenceFixture{};
    fixture.raft.cfg.proposal_admission = .{ .ptr = &fence, .check = AdmissionFenceFixture.check };
    fixture.raft.pending_conf_index = fixture.raft.log.lastIndex();
    const last = fixture.raft.log.lastIndex();
    var first_index: ?u64 = null;
    var last_index: ?u64 = null;
    try std.testing.expectError(error.PendingConfChange, fixture.raft.proposeBatchWithReceipt(
        &.{ "ordinary", "acquire" },
        &first_index,
        &last_index,
    ));
    try std.testing.expect(fence.saw_pending_configuration);
    try std.testing.expect(first_index == null and last_index == null);
    try std.testing.expectEqual(last, fixture.raft.log.lastIndex());

    fixture.raft.pending_conf_index = 0;
    try fixture.raft.proposeBatchWithReceipt(&.{ "ordinary", "acquire" }, &first_index, &last_index);
    try std.testing.expectEqual(last + 1, first_index.?);
    try std.testing.expectEqual(last + 2, last_index.?);
    try std.testing.expectError(error.MembershipChangeFenced, fixture.raft.proposeConfChange(.{
        .change_type = .add_learner_node,
        .node_id = 3,
    }));
}

test "append admission also fences implicit and explicit joint exit" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();
    fixture.raft.storage = fixture.storage.storage();
    var fence = AdmissionFenceFixture{ .durable_fenced = true };
    fixture.raft.cfg.proposal_admission = .{ .ptr = &fence, .check = AdmissionFenceFixture.check };
    fixture.raft.pending_conf_index = 0;
    const last = fixture.raft.log.lastIndex();
    _ = try fixture.raft.applyConfChangeV2(.{
        .transition = .joint_implicit,
        .changes = @constCast(&[_]types.ConfChangeSingle{.{ .change_type = .add_node, .node_id = 3 }}),
    });
    try std.testing.expect(fixture.raft.conf_state.auto_leave);
    try std.testing.expectEqual(last, fixture.raft.log.lastIndex());
    try std.testing.expectError(error.MembershipChangeFenced, fixture.raft.proposeConfChangeV2(.{}));
    fence.durable_fenced = false;
    try fixture.raft.proposeConfChangeV2(.{});
    try std.testing.expectEqual(last + 1, fixture.raft.log.lastIndex());
}

const CapturedLog = struct {
    level: logger_mod.LogLevel,
    message: []u8,
};

const CaptureLogger = struct {
    alloc: std.mem.Allocator,
    records: std.ArrayListUnmanaged(CapturedLog) = .empty,

    fn logger(self: *CaptureLogger) logger_mod.Logger {
        return .{
            .ptr = self,
            .vtable = &.{
                .log = logImpl,
            },
        };
    }

    pub fn deinit(self: *CaptureLogger) void {
        for (self.records.items) |record| self.alloc.free(record.message);
        self.records.deinit(self.alloc);
    }

    fn logImpl(ptr: *anyopaque, level: logger_mod.LogLevel, msg: []const u8) void {
        const self: *CaptureLogger = @ptrCast(@alignCast(ptr));
        self.records.append(self.alloc, .{
            .level = level,
            .message = self.alloc.dupe(u8, msg) catch return,
        }) catch return;
    }
};

const CaptureTraceLogger = struct {
    events: std.ArrayListUnmanaged(logger_mod.TraceEventType) = .empty,
    conf_change_event_count: usize = 0,
    last_conf_change_type: ?types.ConfChangeType = null,
    last_conf_change_node_id: ?types.NodeId = null,

    fn traceLogger(self: *CaptureTraceLogger) logger_mod.TraceLogger {
        return .{
            .ptr = self,
            .vtable = &.{
                .trace_event = traceEventImpl,
            },
        };
    }

    pub fn deinit(self: *CaptureTraceLogger, alloc: std.mem.Allocator) void {
        self.events.deinit(alloc);
    }

    fn traceEventImpl(ptr: *anyopaque, event: *const logger_mod.TraceEvent) void {
        const self: *CaptureTraceLogger = @ptrCast(@alignCast(ptr));
        self.events.append(std.testing.allocator, event.event_type) catch return;
        if (event.event_type != .change_conf and event.event_type != .apply_conf_change) return;
        self.conf_change_event_count += 1;
        if (event.conf_changes.len == 0) return;
        self.last_conf_change_type = event.conf_changes[0].change_type;
        self.last_conf_change_node_id = event.conf_changes[0].node_id;
    }
};

fn initLeaderFromSnapshot() !LeaderFixture {
    return try initLeaderFromSnapshotWithMaxInflight(256);
}

fn initLeaderFromSnapshotWithMaxInflight(max_inflight_msgs: u32) !LeaderFixture {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    errdefer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.applySnapshot(.{
        .metadata = .{
            .index = 11,
            .term = 11,
            .conf_state = .{
                .voters = voters[0..],
            },
        },
        .data = &.{},
    });
    storage.setHardState(.{
        .current_term = 11,
        .commit_index = 11,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .max_inflight_msgs = max_inflight_msgs,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    errdefer raft.deinit();

    try raft.campaign();
    clearMessages(&raft);
    try raft.step(.{
        .msg_type = .request_vote_response,
        .from = 2,
        .to = 1,
        .term = 12,
    });
    clearMessages(&raft);

    return .{
        .storage = storage,
        .raft = raft,
    };
}

test "raft rejects zero max_inflight_msgs" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    try std.testing.expectError(error.InvalidMaxInflightMsgs, raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .max_inflight_msgs = 0,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage()));
}

test "raft rejects max_inflight_bytes smaller than max_size_per_msg" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    try std.testing.expectError(error.InvalidMaxInflightBytes, raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 10,
        .heartbeat_tick = 1,
        .max_size_per_msg = 128,
        .max_inflight_bytes = 64,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage()));
}

test "raft validates local identity and election ticks" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    try std.testing.expectError(error.InvalidNodeId, raft_mod.Raft.init(std.testing.allocator, .{
        .id = 0,
        .group_id = 1,
        .peers = &.{1},
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage()));

    try std.testing.expectError(error.InvalidLocalNodeId, raft_mod.Raft.init(std.testing.allocator, .{
        .id = message_mod.LocalAppendThread,
        .group_id = 1,
        .peers = &.{message_mod.LocalAppendThread},
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage()));

    try std.testing.expectError(error.InvalidHeartbeatTick, raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .heartbeat_tick = 0,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage()));

    try std.testing.expectError(error.InvalidElectionTick, raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 1,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage()));
}

test "raft normalizes zero no-limit defaults" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .max_uncommitted_entries_size = 0,
        .max_inflight_bytes = 0,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try std.testing.expectEqual(std.math.maxInt(usize), raft.cfg.max_uncommitted_entries_size);
    try std.testing.expectEqual(std.math.maxInt(usize), raft.cfg.max_inflight_bytes);
}

test "failed election append cannot serve reads in the new term" {
    const Reject = struct {
        fn check(_: *anyopaque, _: raft_mod.ProposalAdmission.Context) !void {
            return error.ProposalDropped;
        }
    };
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 10,
        .heartbeat_tick = 1,
        .pre_vote = false,
        .proposal_admission = .{ .ptr = &storage, .check = Reject.check },
    }, storage.storage());
    defer raft.deinit();
    try std.testing.expectError(error.ProposalDropped, raft.campaign());
    try std.testing.expectError(error.NotLeader, raft.readIndex("rejected"));
    try std.testing.expectEqual(@as(usize, 0), raft.read_states.items.len);
}

test "new leader fences local and forwarded reads behind the inherited committed prefix" {
    for ([_]bool{ false, true }) |lease| {
        var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
        defer storage.deinit();
        // Voters 1 and 3 durably stored entry 2. Leader 3 replied to the
        // writer and died before telling 1 to advance its commit index.
        try storage.append(&.{
            .{ .index = 1, .term = 1, .data = @constCast("seed") },
            .{ .index = 2, .term = 1, .data = @constCast("acknowledged") },
        });
        storage.setHardState(.{ .current_term = 1, .commit_index = 1 });
        var raft = try raft_mod.Raft.init(std.testing.allocator, .{
            .id = 1,
            .group_id = 1,
            .peers = &.{ 1, 2, 3 },
            .election_tick = 10,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .check_quorum = true,
            .read_only_option = if (lease) .lease_based else .safe,
        }, storage.storage());
        defer raft.deinit();
        try raft.campaign();
        clearMessages(&raft);
        try raft.step(.{ .msg_type = .request_vote_response, .from = 2, .to = 1, .term = 2 });
        clearMessages(&raft);
        try raft.readIndex("local");
        try raft.step(.{ .msg_type = .read_index, .from = 2, .to = 1, .context = @constCast("remote") });
        raft.tick();
        try std.testing.expectEqual(@as(usize, 2), raft.pending_reads.items.len);
        try std.testing.expectEqual(@as(usize, 0), raft.read_states.items.len);
        for (raft.messages.items) |msg| {
            try std.testing.expect(msg.msg_type != .read_index_response);
            if (msg.msg_type == .heartbeat) try std.testing.expectEqual(@as(usize, 0), msg.context.len);
        }
        clearMessages(&raft);
        try raft.step(.{ .msg_type = .append_entries_response, .from = 2, .to = 1, .term = 2, .log_index = 3 });
        const ctx = for (raft.messages.items) |msg| {
            if (msg.msg_type == .heartbeat and msg.to == 2) break try std.testing.allocator.dupe(u8, msg.context);
        } else return error.MissingReadHeartbeat;
        defer std.testing.allocator.free(ctx);
        clearMessages(&raft);
        try raft.step(.{ .msg_type = .heartbeat_response, .from = 2, .to = 1, .term = 2, .context = ctx });
        try std.testing.expectEqual(@as(usize, 1), raft.read_states.items.len);
        try std.testing.expectEqual(@as(u64, 3), raft.read_states.items[0].index);
        try std.testing.expectEqualStrings("local", raft.read_states.items[0].request_ctx);
        for (raft.messages.items) |msg| {
            if (msg.msg_type != .read_index_response) continue;
            try std.testing.expectEqual(@as(u64, 2), msg.to);
            try std.testing.expectEqual(@as(u64, 3), msg.log_index);
            try std.testing.expectEqualStrings("remote", msg.context);
            break;
        } else return error.MissingReadResponse;
    }
}

test "duplicate read context ignores a delayed heartbeat for an earlier request" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.applySnapshot(.{
        .metadata = .{
            .index = 11,
            .term = 11,
            .conf_state = .{ .voters = voters[0..] },
        },
        .data = &.{},
    });
    storage.setHardState(.{ .current_term = 11, .commit_index = 11 });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();
    raft.batch_read_index_heartbeats = true;

    try raft.campaign();
    clearMessages(&raft);
    try raft.step(.{
        .msg_type = .request_vote_response,
        .from = 2,
        .to = 1,
        .term = 12,
    });
    clearMessages(&raft);
    try std.testing.expectEqual(types.StateRole.leader, raft.soft_state.role);

    try raft.step(.{ .msg_type = .append_entries_response, .from = 2, .to = 1, .term = 12, .log_index = 12 });
    clearMessages(&raft);

    // Confirm the original request via node 2, leaving node 3's response delayed.
    try raft.readIndex("retry-context");
    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
    const original_heartbeat_ctx = try std.testing.allocator.dupe(u8, raft.messages.items[0].context);
    defer std.testing.allocator.free(original_heartbeat_ctx);
    try std.testing.expect(!std.mem.eql(u8, "retry-context", original_heartbeat_ctx));
    clearMessages(&raft);
    try raft.step(.{
        .msg_type = .heartbeat_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .context = original_heartbeat_ctx,
    });
    try std.testing.expectEqual(@as(usize, 0), raft.pending_reads.items.len);
    try std.testing.expectEqual(@as(usize, 1), raft.read_states.items.len);
    for (raft.read_states.items) |*read_state| read_state.deinit(std.testing.allocator);
    raft.read_states.clearRetainingCapacity();
    clearMessages(&raft);

    // Queue an unrelated read, followed by a retry using the original caller context.
    try raft.readIndex("unrelated-context");
    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
    const unrelated_heartbeat_ctx = try std.testing.allocator.dupe(u8, raft.messages.items[0].context);
    defer std.testing.allocator.free(unrelated_heartbeat_ctx);
    clearMessages(&raft);
    try raft.readIndex("retry-context");
    try std.testing.expectEqual(@as(usize, 2), raft.pending_reads.items.len);
    try std.testing.expectEqual(@as(usize, 0), raft.messages.items.len);

    // Periodic heartbeats send the newest outstanding token, batching requests
    // that arrived while the first quorum round was in flight.
    raft.tick();
    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
    const retry_heartbeat_ctx = try std.testing.allocator.dupe(u8, raft.messages.items[0].context);
    defer std.testing.allocator.free(retry_heartbeat_ctx);
    try std.testing.expect(!std.mem.eql(u8, original_heartbeat_ctx, retry_heartbeat_ctx));
    try std.testing.expect(!std.mem.eql(u8, unrelated_heartbeat_ctx, retry_heartbeat_ctx));
    try std.testing.expectEqualSlices(u8, retry_heartbeat_ctx, raft.messages.items[1].context);
    clearMessages(&raft);

    // Node 3's delayed response to the original request must not acknowledge the
    // retry or release the unrelated read that precedes it.
    try raft.step(.{
        .msg_type = .heartbeat_response,
        .from = 3,
        .to = 1,
        .term = 12,
        .context = original_heartbeat_ctx,
    });
    try std.testing.expectEqual(@as(usize, 2), raft.pending_reads.items.len);
    try std.testing.expectEqual(@as(usize, 0), raft.read_states.items.len);
    clearMessages(&raft);

    // A response to the older outstanding probe releases only its own read.
    // The next probe starts immediately with the newest outstanding token.
    try raft.step(.{
        .msg_type = .heartbeat_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .context = unrelated_heartbeat_ctx,
    });
    try std.testing.expectEqual(@as(usize, 1), raft.pending_reads.items.len);
    try std.testing.expectEqual(@as(usize, 1), raft.read_states.items.len);
    var probes: usize = 0;
    for (raft.messages.items) |msg| {
        if (msg.msg_type != .heartbeat) continue;
        probes += 1;
        try std.testing.expectEqualSlices(u8, retry_heartbeat_ctx, msg.context);
    }
    try std.testing.expectEqual(@as(usize, 2), probes);

    // A response to the retry's own heartbeat safely confirms the remaining read.
    try raft.step(.{
        .msg_type = .heartbeat_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .context = retry_heartbeat_ctx,
    });
    try std.testing.expectEqual(@as(usize, 0), raft.pending_reads.items.len);
    try std.testing.expectEqual(@as(usize, 2), raft.read_states.items.len);
    try std.testing.expectEqualStrings("unrelated-context", raft.read_states.items[0].request_ctx);
    try std.testing.expectEqualStrings("retry-context", raft.read_states.items[1].request_ctx);

    clearMessages(&raft);
    const burst = [_][]const u8{ "first", "second", "third", "fourth", "fifth", "sixth" };
    for (burst) |context| try raft.readIndex(context);
    try std.testing.expectEqual(@as(usize, burst.len), raft.pending_reads.items.len);
    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
    clearMessages(&raft);
    raft.tick();
    const burst_heartbeat_ctx = try std.testing.allocator.dupe(u8, raft.messages.items[0].context);
    defer std.testing.allocator.free(burst_heartbeat_ctx);
    clearMessages(&raft);
    try raft.step(.{
        .msg_type = .heartbeat_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .context = burst_heartbeat_ctx,
    });
    try std.testing.expectEqual(@as(usize, 0), raft.pending_reads.items.len);
    try std.testing.expectEqual(@as(usize, 2 + burst.len), raft.read_states.items.len);
    for (burst, raft.read_states.items[2..]) |expected, actual| {
        try std.testing.expectEqualStrings(expected, actual.request_ctx);
    }
}

test "raft applied restart index suppresses already-applied committed entries" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    try storage.append(&.{
        .{ .index = 1, .term = 1, .data = @constCast("a"[0..1]) },
        .{ .index = 2, .term = 1, .data = @constCast("b"[0..1]) },
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 2,
    });

    var raw = try raw_node_mod.RawNode.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .applied = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raw.deinit();

    const rd = raw.ready();
    try std.testing.expectEqual(@as(usize, 1), rd.committed_entries.len);
    try std.testing.expectEqual(@as(types.Index, 2), rd.committed_entries[0].index);
}

test "raft restart restores persisted voters missing from configured peers" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.applySnapshot(.{
        .metadata = .{
            .index = 8,
            .term = 1,
            .conf_state = .{ .voters = voters[0..] },
        },
        .data = &.{},
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 8,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = true,
        .pre_vote = true,
    }, storage.storage());
    defer raft.deinit();

    try raft.campaign();

    const status = raft.status();
    try std.testing.expectEqual(types.StateRole.pre_candidate, status.soft.role);
    try std.testing.expectEqual(@as(usize, 1), status.votes_granted);
    try std.testing.expectEqual(@as(usize, 2), status.votes_unknown);
    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
    try std.testing.expectEqual(@as(types.NodeId, 2), raft.messages.items[0].to);
    try std.testing.expectEqual(@as(types.NodeId, 3), raft.messages.items[1].to);

    clearMessages(&raft);
    try raft.step(.{
        .msg_type = .pre_vote_response,
        .from = 2,
        .to = 1,
        .term = 2,
    });
    try std.testing.expectEqual(types.StateRole.candidate, raft.status().soft.role);

    clearMessages(&raft);
    try raft.step(.{
        .msg_type = .request_vote_response,
        .from = 2,
        .to = 1,
        .term = 2,
    });
    try std.testing.expectEqual(types.StateRole.leader, raft.status().soft.role);
}

test "raft restart restores every persisted membership role into peers" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    var voters_outgoing = [_]types.NodeId{ 1, 2, 5 };
    var learners = [_]types.NodeId{4};
    var learners_next = [_]types.NodeId{5};
    try storage.applySnapshot(.{
        .metadata = .{
            .index = 8,
            .term = 1,
            .conf_state = .{
                .voters = voters[0..],
                .voters_outgoing = voters_outgoing[0..],
                .learners = learners[0..],
                .learners_next = learners_next[0..],
            },
        },
        .data = &.{},
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 8,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = true,
        .pre_vote = true,
    }, storage.storage());
    defer raft.deinit();

    try raft.campaign();

    const status = raft.status();
    try std.testing.expectEqual(@as(usize, 3), status.votes_unknown);
    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
    try std.testing.expectEqual(@as(types.NodeId, 2), raft.messages.items[0].to);
    try std.testing.expectEqual(@as(types.NodeId, 5), raft.messages.items[1].to);
}

test "raft restart restores peers added by committed configuration replay" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{1};
    try storage.seedConfState(.{ .voters = voters[0..] });
    var change = types.ConfChangeV2{
        .changes = try std.testing.allocator.dupe(types.ConfChangeSingle, &.{.{
            .change_type = .add_node,
            .node_id = 2,
        }}),
    };
    defer change.deinit(std.testing.allocator);
    const encoded = try change.encode(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    try storage.append(&.{.{
        .index = 1,
        .term = 1,
        .entry_type = .conf_change_v2,
        .data = encoded,
    }});
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 1,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try raft.campaign();

    try std.testing.expectEqual(@as(usize, 1), raft.status().votes_unknown);
    try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
    try std.testing.expectEqual(@as(types.NodeId, 2), raft.messages.items[0].to);
}

test "raft restart replays only the suffix after persisted membership" {
    const alloc = std.testing.allocator;
    var storage = storage_mod.MemoryStorage.init(alloc);
    defer storage.deinit();
    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{ .voters = &voters });
    var admit = [_]types.ConfChangeSingle{.{ .change_type = .add_learner_node, .node_id = 3 }};
    var swap = [_]types.ConfChangeSingle{
        .{ .change_type = .add_node, .node_id = 3 },
        .{ .change_type = .add_learner_node, .node_id = 2 },
    };
    const first = try (types.ConfChangeV2{ .transition = .joint_implicit, .changes = &admit }).encode(alloc);
    defer alloc.free(first);
    const joint = try (types.ConfChangeV2{ .transition = .joint_explicit, .changes = &swap }).encode(alloc);
    defer alloc.free(joint);
    const leave = try (types.ConfChangeV2{}).encode(alloc);
    defer alloc.free(leave);
    try storage.append(&.{
        .{ .term = 1, .index = 1, .entry_type = .conf_change_v2, .data = first },
        .{ .term = 1, .index = 2, .entry_type = .conf_change_v2, .data = leave },
        .{ .term = 1, .index = 3, .entry_type = .conf_change_v2, .data = joint },
        .{ .term = 1, .index = 4, .entry_type = .conf_change_v2, .data = leave },
    });
    storage.setHardState(.{ .current_term = 1, .commit_index = 4 });
    for ([_]bool{ false, true }) |covered| {
        // Snapshot-only storage replays all four entries. A persisted joint
        // configuration needs only the committed but unapplied exit.
        var incoming = [_]types.NodeId{ 1, 3 };
        var pending = [_]types.NodeId{2};
        if (covered) try storage.setConfState(.{ .voters = &incoming, .voters_outgoing = &voters, .learners_next = &pending });
        var raft = try raft_mod.Raft.init(alloc, .{
            .id = 1,
            .group_id = 1,
            .peers = &.{ 1, 2, 3 },
            .applied = 3,
            .conf_state_covers_applied = covered,
        }, storage.storage());
        defer raft.deinit();
        const conf = raft.status().conf_state;
        try std.testing.expectEqualSlices(u64, &incoming, conf.voters);
        try std.testing.expectEqualSlices(u64, &pending, conf.learners);
    }
}

test "raft rejects applied restart index past committed" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    try storage.append(&.{
        .{ .index = 1, .term = 1 },
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 1,
    });

    try std.testing.expectError(error.InvalidApplied, raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .applied = 2,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage()));
}

test "custom trace logger observes init ready and role transitions" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var trace_logger = CaptureTraceLogger{};
    defer trace_logger.deinit(std.testing.allocator);

    var raw = try raw_node_mod.RawNode.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .check_quorum = false,
        .pre_vote = false,
        .trace_logger = trace_logger.traceLogger(),
    }, storage.storage());
    defer raw.deinit();

    _ = raw.ready();
    try raw.campaign();

    try std.testing.expect(trace_logger.events.items.len >= 4);
    try std.testing.expectEqual(logger_mod.TraceEventType.init_state, trace_logger.events.items[0]);
    try std.testing.expectEqual(logger_mod.TraceEventType.ready, trace_logger.events.items[1]);
    try std.testing.expectEqual(logger_mod.TraceEventType.become_candidate, trace_logger.events.items[2]);
    try std.testing.expectEqual(logger_mod.TraceEventType.become_leader, trace_logger.events.items[3]);

    var changes = [_]types.ConfChangeSingle{.{
        .change_type = .add_learner_node,
        .node_id = 2,
    }};
    try raw.proposeConfChangeV2(.{ .changes = changes[0..] });
    _ = try raw.applyConfChangeV2(.{ .changes = changes[0..] });

    try std.testing.expect(std.mem.indexOfScalar(logger_mod.TraceEventType, trace_logger.events.items, .change_conf) != null);
    try std.testing.expect(std.mem.indexOfScalar(logger_mod.TraceEventType, trace_logger.events.items, .apply_conf_change) != null);
    try std.testing.expectEqual(@as(usize, 2), trace_logger.conf_change_event_count);
    try std.testing.expectEqual(types.ConfChangeType.add_learner_node, trace_logger.last_conf_change_type.?);
    try std.testing.expectEqual(@as(types.NodeId, 2), trace_logger.last_conf_change_node_id.?);
}

test "custom logger records ignored stale snapshot" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    try storage.append(&.{
        .{ .index = 1, .term = 1 },
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 1,
    });

    var logger = CaptureLogger{ .alloc = std.testing.allocator };
    defer logger.deinit();

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .check_quorum = false,
        .pre_vote = false,
        .logger = logger.logger(),
    }, storage.storage());
    defer raft.deinit();

    var voters = [_]types.NodeId{1};
    try raft.step(.{
        .msg_type = .snapshot,
        .from = 2,
        .to = 1,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 1,
                .term = 1,
                .conf_state = .{
                    .voters = voters[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expect(logger.records.items.len > 0);
    try std.testing.expectEqual(logger_mod.LogLevel.warning, logger.records.items[0].level);
    try std.testing.expect(std.mem.indexOf(u8, logger.records.items[0].message, "stale snapshot") != null);
}

test "snapshot failure leaves follower probing from the same index" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.progress[1] = .{
        .match_index = 0,
        .next_index = 1,
        .state = .probe,
        .probe_sent = true,
        .pending_snapshot_attempt = .{
            .leader_term = 12,
            .snapshot_index = 11,
            .snapshot_term = 11,
            .generation = 1,
        },
    };

    try fixture.raft.step(.{
        .msg_type = .snapshot_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .reject = true,
        .log_index = 11,
    });

    try std.testing.expectEqual(types.ProgressState.probe, fixture.raft.progress[1].state);
    try std.testing.expectEqual(@as(types.Index, 0), fixture.raft.progress[1].match_index);
    try std.testing.expectEqual(@as(types.Index, 1), fixture.raft.progress[1].next_index);
    try std.testing.expect(!fixture.raft.progress[1].probe_sent);
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items.len);
}

test "asynchronous snapshot failure is fenced to the active snapshot probe" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.progress[1] = .{
        .match_index = 0,
        .next_index = 1,
        .state = .probe,
        .probe_sent = true,
        .pending_snapshot_attempt = .{
            .leader_term = 12,
            .snapshot_index = 11,
            .snapshot_term = 11,
            .generation = 7,
        },
    };

    _ = fixture.raft.reportSnapshotFailure(2, 11, 11, 11, 7);
    try std.testing.expect(fixture.raft.progress[1].probe_sent);
    _ = fixture.raft.reportSnapshotFailure(2, 12, 10, 11, 7);
    try std.testing.expect(fixture.raft.progress[1].probe_sent);
    _ = fixture.raft.reportSnapshotFailure(2, 12, 11, 10, 7);
    try std.testing.expect(fixture.raft.progress[1].probe_sent);
    _ = fixture.raft.reportSnapshotFailure(2, 12, 11, 11, 6);
    try std.testing.expect(fixture.raft.progress[1].probe_sent);

    try std.testing.expect(fixture.raft.reportSnapshotFailure(2, 12, 11, 11, 7));
    try std.testing.expect(!fixture.raft.progress[1].probe_sent);
    try std.testing.expect(fixture.raft.progress[1].pending_snapshot_attempt == null);
}

test "snapshot success resumes probing from the snapshot index" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.progress[1] = .{
        .match_index = 0,
        .next_index = 1,
        .state = .probe,
        .probe_sent = true,
        .pending_snapshot_attempt = .{
            .leader_term = 12,
            .snapshot_index = 11,
            .snapshot_term = 11,
            .generation = 1,
        },
    };

    try fixture.raft.step(.{
        .msg_type = .snapshot_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .log_index = 11,
    });

    try std.testing.expectEqual(types.ProgressState.probe, fixture.raft.progress[1].state);
    try std.testing.expectEqual(@as(types.Index, 11), fixture.raft.progress[1].match_index);
    try std.testing.expectEqual(@as(types.Index, 12), fixture.raft.progress[1].next_index);
    try std.testing.expect(fixture.raft.progress[1].probe_sent);
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.append_entries, fixture.raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(types.Index, 11), fixture.raft.messages.items[0].log_index);
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items[0].entries.len);
    try std.testing.expectEqual(@as(types.Index, 12), fixture.raft.messages.items[0].entries[0].index);
}

test "delivered snapshot attempt retries after a bounded acknowledgment wait" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.progress[1] = .{
        .match_index = 0,
        .next_index = 1,
        .state = .probe,
        .probe_sent = true,
        .pending_snapshot_attempt = .{
            .leader_term = 12,
            .snapshot_index = 11,
            .snapshot_term = 11,
            .generation = 7,
        },
    };

    try std.testing.expect(fixture.raft.reportSnapshotDelivered(2, 12, 11, 11, 7));
    for (0..fixture.raft.cfg.election_tick - 1) |_| fixture.raft.tick();
    try std.testing.expect(fixture.raft.progress[1].pending_snapshot_attempt != null);
    fixture.raft.tick();
    try std.testing.expect(fixture.raft.progress[1].pending_snapshot_attempt == null);
    try std.testing.expect(!fixture.raft.progress[1].probe_sent);
}

test "append response at snapshot index aborts snapshot catch-up and resumes replicate state" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.progress[1] = .{
        .match_index = 0,
        .next_index = 1,
        .state = .probe,
        .probe_sent = true,
    };

    try fixture.raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .log_index = 11,
    });

    try std.testing.expectEqual(types.ProgressState.replicate, fixture.raft.progress[1].state);
    try std.testing.expectEqual(@as(types.Index, 11), fixture.raft.progress[1].match_index);
    try std.testing.expectEqual(@as(types.Index, 13), fixture.raft.progress[1].next_index);
    try std.testing.expect(!fixture.raft.progress[1].probe_sent);
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.append_entries, fixture.raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(types.Index, 11), fixture.raft.messages.items[0].log_index);
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items[0].entries.len);
    try std.testing.expectEqual(@as(types.Index, 12), fixture.raft.messages.items[0].entries[0].index);
}

test "leader defers a busy snapshot read without consuming a transfer attempt" {
    const Reader = struct {
        fn busy(_: *anyopaque, _: std.mem.Allocator) !types.Snapshot {
            return error.SnapshotTemporarilyUnavailable;
        }
        fn invalid(_: *anyopaque, _: std.mem.Allocator) !types.Snapshot {
            return error.SnapshotPayloadIdentityMismatch;
        }
    };
    var fixture = try initLeaderFromSnapshot();
    defer fixture.storage.deinit();
    defer fixture.raft.deinit();
    const raft = &fixture.raft;
    const store = fixture.storage.storage();
    var methods = store.vtable.*;
    methods.snapshot = Reader.busy;
    raft.storage = .{ .ptr = store.ptr, .vtable = &methods };
    raft.progress[1] = .{ .match_index = 0, .next_index = 1, .state = .probe, .recent_active = true };
    const generation = raft.next_snapshot_attempt_generation;
    const heartbeat: message_mod.Message = .{ .msg_type = .heartbeat_response, .from = 2, .to = 1, .term = 12 };
    for (0..2) |_| {
        try raft.step(heartbeat);
        try std.testing.expectEqual(0, raft.messages.items.len);
        try std.testing.expectEqual(generation, raft.next_snapshot_attempt_generation);
        try std.testing.expectEqual(1, raft.progress[1].next_index);
        try std.testing.expect(!raft.progress[1].probe_sent);
        try std.testing.expect(raft.progress[1].pending_snapshot_attempt == null);
    }
    methods.snapshot = Reader.invalid;
    try std.testing.expectError(error.SnapshotPayloadIdentityMismatch, raft.step(heartbeat));
    try std.testing.expectEqual(0, raft.messages.items.len);
    raft.storage = store;
    try raft.step(heartbeat);
    try std.testing.expectEqual(1, raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.snapshot, raft.messages.items[0].msg_type);
    try std.testing.expectEqual(11, raft.messages.items[0].snapshot.?.metadata.index);
    try std.testing.expectEqual(generation, raft.progress[1].pending_snapshot_attempt.?.generation);
    try raft.step(heartbeat);
    try std.testing.expectEqual(1, raft.messages.items.len);
}

test "leader provides snapshot to active follower behind compaction" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.progress[1] = .{
        .match_index = 0,
        .next_index = 1,
        .state = .probe,
        .probe_sent = false,
        .recent_active = true,
    };

    try fixture.raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .log_index = 0,
        .reject = true,
        .reject_hint = 0,
    });

    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.snapshot, fixture.raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(types.Index, 11), fixture.raft.messages.items[0].snapshot.?.metadata.index);
    const attempt = fixture.raft.progress[1].pending_snapshot_attempt.?;
    try std.testing.expectEqual(attempt.generation, fixture.raft.messages.items[0].snapshot_attempt_generation);

    clearMessages(&fixture.raft);
    try fixture.raft.step(.{
        .msg_type = .heartbeat_response,
        .from = 2,
        .to = 1,
        .term = 12,
    });
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items.len);
    try std.testing.expectEqual(attempt, fixture.raft.progress[1].pending_snapshot_attempt.?);
}

test "leader incrementally catches up follower within retained snapshot suffix" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{ .voters = voters[0..] });
    var entries: [11]types.Entry = undefined;
    for (&entries, 1..) |*entry, index| {
        entry.* = .{ .index = @intCast(index), .term = @intCast(index) };
    }
    try storage.append(&entries);
    try storage.compactToSnapshot(.{
        .metadata = .{
            .index = 11,
            .term = 11,
            .conf_state = .{ .voters = voters[0..] },
        },
        .data = @constCast("latest-state"),
    }, 7);
    storage.setHardState(.{ .current_term = 11, .commit_index = 11 });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try raft.campaign();
    clearMessages(&raft);
    try raft.step(.{
        .msg_type = .request_vote_response,
        .from = 2,
        .to = 1,
        .term = 12,
    });
    clearMessages(&raft);

    raft.progress[1] = .{
        .match_index = 7,
        .next_index = 8,
        .state = .probe,
        .recent_active = true,
    };
    try raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .log_index = 7,
        .reject = true,
        .reject_hint = 8,
    });

    try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
    const append = raft.messages.items[0];
    try std.testing.expectEqual(message_mod.MessageType.append_entries, append.msg_type);
    try std.testing.expectEqual(@as(types.Index, 7), append.log_index);
    try std.testing.expectEqual(@as(types.Term, 7), append.log_term);
    try std.testing.expect(append.entries.len > 0);
    try std.testing.expectEqual(@as(types.Index, 8), append.entries[0].index);
}

test "leader ignores providing snapshot to inactive follower" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.progress[1] = .{
        .match_index = 0,
        .next_index = 1,
        .state = .probe,
        .probe_sent = false,
        .recent_active = false,
    };

    try fixture.raft.propose("somedata");

    try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items.len);
}

test "heartbeat response from probing follower triggers empty append and restore to replicate" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    const last_index = fixture.raft.log.lastIndex();
    fixture.raft.progress[1] = .{
        .match_index = last_index,
        .next_index = last_index + 1,
        .state = .probe,
        .probe_sent = true,
        .recent_active = true,
    };

    try fixture.raft.step(.{
        .msg_type = .heartbeat_response,
        .from = 2,
        .to = 1,
        .term = 12,
    });

    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.append_entries, fixture.raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(types.Index, last_index), fixture.raft.messages.items[0].log_index);
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items[0].entries.len);
    try std.testing.expect(!fixture.raft.progress[1].probe_sent);
    clearMessages(&fixture.raft);

    try fixture.raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = 12,
        .log_index = last_index,
    });

    try std.testing.expectEqual(types.ProgressState.replicate, fixture.raft.progress[1].state);
    try std.testing.expectEqual(last_index, fixture.raft.progress[1].match_index);
    try std.testing.expectEqual(last_index + 1, fixture.raft.progress[1].next_index);
}

test "max_inflight_msgs limits replicate append pipelining until ack" {
    var fixture = try initLeaderFromSnapshotWithMaxInflight(1);
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    const last_index = fixture.raft.log.lastIndex();
    fixture.raft.progress[1] = .{
        .match_index = last_index,
        .next_index = last_index + 1,
        .state = .replicate,
        .probe_sent = false,
        .recent_active = true,
    };

    clearMessages(&fixture.raft);

    try fixture.raft.propose("first");
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.append_entries, fixture.raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.inflights[1].items.len);
    clearMessages(&fixture.raft);

    try fixture.raft.propose("second");
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items.len);
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.inflights[1].items.len);

    try fixture.raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = fixture.raft.hard_state.current_term,
        .log_index = last_index + 1,
    });

    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.append_entries, fixture.raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.inflights[1].items.len);
    try std.testing.expectEqual(@as(types.Index, last_index + 2), fixture.raft.messages.items[0].entries[0].index);
}

test "append acknowledgements preserve pipelined progress under delayed and duplicate responses" {
    var fixture = try initLeaderFromSnapshotWithMaxInflight(256);
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    const base = fixture.raft.log.lastIndex();
    fixture.raft.progress[1] = .{
        .match_index = base,
        .next_index = base + 1,
        .state = .replicate,
        .recent_active = true,
    };
    for (0..32) |_| try fixture.raft.propose("pipelined");
    const sent_next = fixture.raft.progress[1].next_index;
    clearMessages(&fixture.raft);

    // An early acknowledgement must not rewind the optimistic send cursor.
    // Reordered and duplicated successes must not regress the matched prefix
    // or cause already-sent entries to be cloned into another Ready batch.
    for ([_]types.Index{ base + 1, base + 16, base + 2, base + 16, base + 32, base + 1 }) |index| {
        const previous_match = fixture.raft.progress[1].match_index;
        try fixture.raft.step(.{
            .msg_type = .append_entries_response,
            .from = 2,
            .to = 1,
            .term = fixture.raft.hard_state.current_term,
            .log_index = index,
        });
        try std.testing.expectEqual(@max(previous_match, index), fixture.raft.progress[1].match_index);
        try std.testing.expectEqual(sent_next, fixture.raft.progress[1].next_index);
        for (fixture.raft.messages.items) |msg| try std.testing.expectEqual(@as(usize, 0), msg.entries.len);
        clearMessages(&fixture.raft);
    }
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.inflights[1].items.len);
}

test "stale append rejections cannot reset replication or supersede a newer probe" {
    var fixture = try initLeaderFromSnapshotWithMaxInflight(256);
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();
    const base = fixture.raft.log.lastIndex();
    fixture.raft.progress[1] = .{
        .match_index = base,
        .next_index = base + 1,
        .state = .replicate,
        .recent_active = true,
    };
    try fixture.raft.propose("first");
    try fixture.raft.propose("second");
    clearMessages(&fixture.raft);
    try fixture.raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = fixture.raft.hard_state.current_term,
        .log_index = base,
        .reject = true,
        .reject_hint = 0,
    });
    try std.testing.expectEqual(types.ProgressState.replicate, fixture.raft.progress[1].state);
    try std.testing.expectEqual(base + 3, fixture.raft.progress[1].next_index);
    try std.testing.expectEqual(@as(usize, 2), fixture.raft.inflights[1].items.len);
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items.len);

    fixture.raft.progress[1].state = .probe;
    fixture.raft.progress[1].probe_sent = true;
    try fixture.raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = fixture.raft.hard_state.current_term,
        .log_index = base + 1,
        .reject = true,
        .reject_hint = 0,
    });
    try std.testing.expectEqual(base + 3, fixture.raft.progress[1].next_index);
    try std.testing.expect(fixture.raft.progress[1].probe_sent);
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items.len);
}

test "append rejection clears inflight window and retries immediately" {
    var fixture = try initLeaderFromSnapshotWithMaxInflight(2);
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    const last_index = fixture.raft.log.lastIndex();
    fixture.raft.progress[1] = .{
        .match_index = last_index,
        .next_index = last_index + 1,
        .state = .replicate,
        .probe_sent = false,
        .recent_active = true,
    };

    clearMessages(&fixture.raft);
    try fixture.raft.propose("first");
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.inflights[1].items.len);
    try fixture.raft.propose("second");
    clearMessages(&fixture.raft);

    try fixture.raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = fixture.raft.hard_state.current_term,
        .reject = true,
        .log_index = last_index + 1,
        .reject_hint = last_index,
    });

    try std.testing.expectEqual(types.ProgressState.probe, fixture.raft.progress[1].state);
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.inflights[1].items.len);
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.append_entries, fixture.raft.messages.items[0].msg_type);
}

test "full replication window recovers lost append or acknowledgement with an empty heartbeat probe" {
    for ([_]bool{ false, true }) |lost_append| {
        var fixture = try initLeaderFromSnapshotWithMaxInflight(1);
        defer fixture.raft.deinit();
        defer fixture.storage.deinit();
        const base = fixture.raft.log.lastIndex();
        fixture.raft.progress[1] = .{
            .match_index = base,
            .next_index = base + 1,
            .state = .replicate,
            .recent_active = true,
        };
        try fixture.raft.propose("first");
        try fixture.raft.propose("second");
        clearMessages(&fixture.raft);
        try fixture.raft.step(.{
            .msg_type = .heartbeat_response,
            .from = 2,
            .to = 1,
            .term = fixture.raft.hard_state.current_term,
        });
        try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
        const probe = fixture.raft.messages.items[0];
        try std.testing.expectEqual(message_mod.MessageType.append_entries, probe.msg_type);
        try std.testing.expectEqual(@as(usize, 0), probe.entries.len);
        try std.testing.expectEqual(base + 1, probe.log_index);
        try std.testing.expectEqual(@as(usize, 1), fixture.raft.inflights[1].items.len);
        clearMessages(&fixture.raft);
        try fixture.raft.step(.{
            .msg_type = .append_entries_response,
            .from = 2,
            .to = 1,
            .term = fixture.raft.hard_state.current_term,
            .log_index = base + 1,
            .reject = lost_append,
            .reject_hint = if (lost_append) base else 0,
        });
        try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
        const resumed = fixture.raft.messages.items[0];
        try std.testing.expectEqual(base + (if (lost_append) @as(u64, 1) else 2), resumed.entries[0].index);
        try std.testing.expectEqual(base + 2, resumed.entries[resumed.entries.len - 1].index);
        clearMessages(&fixture.raft);
        try fixture.raft.step(.{
            .msg_type = .append_entries_response,
            .from = 2,
            .to = 1,
            .term = fixture.raft.hard_state.current_term,
            .log_index = base + 2,
        });
        try std.testing.expectEqual(base + 2, fixture.raft.progress[1].match_index);
        try std.testing.expectEqual(@as(usize, 0), fixture.raft.inflights[1].items.len);
    }
}

test "append rejection identifies the rejected probe separately from follower last index" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();
    const last = fixture.raft.log.lastIndex();
    try fixture.raft.step(.{
        .msg_type = .append_entries,
        .from = 2,
        .to = 1,
        .term = fixture.raft.hard_state.current_term + 1,
        .log_index = last + 5,
        .log_term = fixture.raft.hard_state.current_term,
    });
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
    const response = fixture.raft.messages.items[0];
    try std.testing.expect(response.reject);
    try std.testing.expectEqual(last + 5, response.log_index);
    try std.testing.expectEqual(last, response.reject_hint);
}

test "replacement leader commits an older prefix only through a current term entry" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{ .voters = &voters });
    try storage.append(&.{ .{ .index = 1, .term = 1 }, .{ .index = 2, .term = 2 } });
    storage.setHardState(.{ .current_term = 2, .commit_index = 1 });
    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &voters,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();
    try raft.campaign();
    clearMessages(&raft);
    try raft.step(.{ .msg_type = .request_vote_response, .from = 2, .to = 1, .term = 3 });
    clearMessages(&raft);
    try raft.step(.{ .msg_type = .append_entries_response, .from = 2, .to = 1, .term = 3, .log_index = 2 });
    try std.testing.expectEqual(@as(types.Index, 1), raft.log.committed);
    try raft.step(.{ .msg_type = .append_entries_response, .from = 2, .to = 1, .term = 3, .log_index = 3 });
    try std.testing.expectEqual(@as(types.Index, 3), raft.log.committed);
}

test "append responses from earlier terms cannot acknowledge replacement leader entries" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();
    const previous = fixture.raft.progress[1];
    try fixture.raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = fixture.raft.hard_state.current_term - 1,
        .log_index = fixture.raft.log.lastIndex(),
    });
    try std.testing.expectEqual(previous.match_index, fixture.raft.progress[1].match_index);
    try std.testing.expectEqual(previous.next_index, fixture.raft.progress[1].next_index);
    try std.testing.expectEqual(previous.state, fixture.raft.progress[1].state);
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items.len);
}

test "max_inflight_bytes limits replicate append pipelining until ack" {
    var fixture = try initLeaderFromSnapshotWithMaxInflight(8);
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.cfg.max_inflight_bytes = 2 * (18 + 1);
    const last_index = fixture.raft.log.lastIndex();
    fixture.raft.progress[1] = .{
        .match_index = last_index,
        .next_index = last_index + 1,
        .state = .replicate,
        .probe_sent = false,
        .recent_active = true,
    };

    clearMessages(&fixture.raft);

    try fixture.raft.propose("a");
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.inflights[1].items.len);
    clearMessages(&fixture.raft);

    try fixture.raft.propose("b");
    try std.testing.expectEqual(@as(usize, 2), fixture.raft.inflights[1].items.len);
    clearMessages(&fixture.raft);

    try fixture.raft.propose("c");
    try std.testing.expectEqual(@as(usize, 2), fixture.raft.inflights[1].items.len);
    try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items.len);

    try fixture.raft.step(.{
        .msg_type = .append_entries_response,
        .from = 2,
        .to = 1,
        .term = fixture.raft.hard_state.current_term,
        .log_index = last_index + 1,
    });

    clearMessages(&fixture.raft);
    try fixture.raft.propose("d");
    try std.testing.expectEqual(@as(usize, 2), fixture.raft.inflights[1].items.len);
}

test "max_size_per_msg limits append batch to one entry" {
    var fixture = try initLeaderFromSnapshotWithMaxInflight(256);
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.cfg.max_size_per_msg = 1;
    const base_last_index = fixture.raft.log.lastIndex();

    try fixture.raft.propose("a");
    try fixture.raft.propose("b");
    clearMessages(&fixture.raft);
    for (fixture.raft.inflights) |*queue| queue.clearRetainingCapacity();

    fixture.raft.progress[1] = .{
        .match_index = base_last_index,
        .next_index = base_last_index + 1,
        .state = .replicate,
        .probe_sent = false,
        .recent_active = true,
    };

    try fixture.raft.propose("c");

    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.append_entries, fixture.raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items[0].entries.len);
    try std.testing.expectEqual(@as(types.Index, base_last_index + 1), fixture.raft.messages.items[0].entries[0].index);
}

test "max_uncommitted_entries_size drops new proposals until committed entries advance" {
    var fixture = try initLeaderFromSnapshotWithMaxInflight(256);
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.cfg.max_uncommitted_entries_size = 1;

    try fixture.raft.propose("ab");
    try std.testing.expectEqual(@as(usize, 2), fixture.raft.uncommitted_size);
    try std.testing.expectError(error.ProposalDropped, fixture.raft.propose("c"));

    fixture.raft.log.commitTo(fixture.raft.log.lastIndex());
    fixture.raft.hard_state.commit_index = fixture.raft.log.committed;
    const rd = fixture.raft.ready();
    fixture.raft.advance(rd);

    try std.testing.expectEqual(@as(usize, 0), fixture.raft.uncommitted_size);
    try fixture.raft.propose("d");
    try std.testing.expectEqual(@as(usize, 1), fixture.raft.uncommitted_size);
}

test "proposal receipt survives replication dispatch allocation failure" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    // The first Raft allocation owns the candidate entry. RaftLog uses its
    // stable allocator to append it; the second Raft allocation clones entries
    // for the peer message and fails after local acceptance.
    fixture.raft.messages.clearAndFree(std.testing.allocator);
    fixture.raft.progress[1].probe_sent = false;
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 1 });
    fixture.raft.alloc = failing.allocator();
    defer fixture.raft.alloc = std.testing.allocator;
    var accepted_index: ?types.Index = null;
    const expected_index = fixture.raft.status().last_index + 1;
    try std.testing.expectError(error.OutOfMemory, fixture.raft.proposeWithReceipt("accepted-before-dispatch", &accepted_index));
    fixture.raft.alloc = std.testing.allocator;

    try std.testing.expectEqual(@as(?types.Index, expected_index), accepted_index);
    try std.testing.expectEqual(expected_index, fixture.raft.status().last_index);

    // A pre-append rejection always clears a reused receipt.
    fixture.raft.lead_transferee = 2;
    try std.testing.expectError(error.LeaderTransferInProgress, fixture.raft.proposeWithReceipt("rejected", &accepted_index));
    try std.testing.expect(accepted_index == null);
}

test "proposal batch appends contiguously and never forwards without a local receipt" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    const before = fixture.raft.status().last_index;
    var first_index: ?types.Index = null;
    var last_index: ?types.Index = null;
    try fixture.raft.proposeBatchWithReceipt(
        &.{ "table", "range-a", "range-b" },
        &first_index,
        &last_index,
    );
    try std.testing.expectEqual(@as(?types.Index, before + 1), first_index);
    try std.testing.expectEqual(@as(?types.Index, before + 3), last_index);
    try std.testing.expectEqual(before + 3, fixture.raft.status().last_index);
    const appended = fixture.raft.log.entries.items[fixture.raft.log.entries.items.len - 3 ..];
    try std.testing.expectEqual(fixture.raft.hard_state.current_term, appended[0].term);
    try std.testing.expectEqual(appended[0].term, appended[1].term);
    try std.testing.expectEqual(appended[1].term, appended[2].term);
    try std.testing.expectEqualStrings("table", appended[0].data);
    try std.testing.expectEqualStrings("range-a", appended[1].data);
    try std.testing.expectEqualStrings("range-b", appended[2].data);

    fixture.raft.soft_state = .{ .role = .follower, .leader_id = 2 };
    const accepted_before_rejection = fixture.raft.status().last_index;
    try std.testing.expectError(
        error.NotLeader,
        fixture.raft.proposeBatchWithReceipt(&.{ "never", "forwarded" }, &first_index, &last_index),
    );
    try std.testing.expect(first_index == null);
    try std.testing.expect(last_index == null);
    try std.testing.expectEqual(accepted_before_rejection, fixture.raft.status().last_index);
}

test "proposal batch retains its terminal receipt after dispatch failure" {
    var fixture = try initLeaderFromSnapshot();
    defer fixture.raft.deinit();
    defer fixture.storage.deinit();

    fixture.raft.messages.clearAndFree(std.testing.allocator);
    fixture.raft.progress[1].probe_sent = false;
    const before = fixture.raft.status().last_index;
    var first_index: ?types.Index = null;
    var last_index: ?types.Index = null;

    var preappend_failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    fixture.raft.alloc = preappend_failing.allocator();
    try std.testing.expectError(
        error.OutOfMemory,
        fixture.raft.proposeBatchWithReceipt(&.{ "not", "admitted" }, &first_index, &last_index),
    );
    fixture.raft.alloc = std.testing.allocator;
    try std.testing.expect(first_index == null);
    try std.testing.expect(last_index == null);
    try std.testing.expectEqual(before, fixture.raft.status().last_index);

    // Failure while materializing a later payload must free the already-owned
    // prefix without exposing any of it through the log.
    var payload_failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 2 });
    fixture.raft.alloc = payload_failing.allocator();
    try std.testing.expectError(
        error.OutOfMemory,
        fixture.raft.proposeBatchWithReceipt(&.{ "still", "not", "admitted" }, &first_index, &last_index),
    );
    fixture.raft.alloc = std.testing.allocator;
    try std.testing.expect(first_index == null);
    try std.testing.expect(last_index == null);
    try std.testing.expectEqual(before, fixture.raft.status().last_index);

    // Entry-array and two payload allocations complete first. The next Raft
    // allocation builds the peer append message after the full local batch is
    // already owned by the log.
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 3 });
    fixture.raft.alloc = failing.allocator();
    defer fixture.raft.alloc = std.testing.allocator;
    try std.testing.expectError(
        error.OutOfMemory,
        fixture.raft.proposeBatchWithReceipt(&.{ "table", "range" }, &first_index, &last_index),
    );
    fixture.raft.alloc = std.testing.allocator;

    try std.testing.expectEqual(@as(?types.Index, before + 1), first_index);
    try std.testing.expectEqual(@as(?types.Index, before + 2), last_index);
    try std.testing.expectEqual(before + 2, fixture.raft.status().last_index);
}

test "max_committed_size_per_ready paginates committed entries without gaps" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 10,
        .heartbeat_tick = 1,
        .max_committed_size_per_ready = 2 * (18 + 1),
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try raft.campaign();
    var rd = raft.ready();
    try std.testing.expectEqual(@as(usize, 1), rd.committed_entries.len);
    raft.advance(rd);

    try raft.propose("a");
    try raft.propose("b");
    try raft.propose("c");

    rd = raft.ready();
    try std.testing.expectEqual(@as(usize, 2), rd.committed_entries.len);
    try std.testing.expectEqual(@as(types.Index, 2), rd.committed_entries[0].index);
    try std.testing.expectEqual(@as(types.Index, 3), rd.committed_entries[1].index);
    raft.advance(rd);

    rd = raft.ready();
    try std.testing.expectEqual(@as(usize, 1), rd.committed_entries.len);
    try std.testing.expectEqual(@as(types.Index, 4), rd.committed_entries[0].index);
    raft.advance(rd);
}

test "disable_conf_change_validation allows leave-joint proposal past pending unapplied joint config" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var disabled = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 10,
        .heartbeat_tick = 1,
        .max_committed_size_per_ready = 1,
        .check_quorum = false,
        .pre_vote = false,
        .disable_conf_change_validation = true,
    }, storage.storage());
    defer disabled.deinit();

    try disabled.campaign();
    var rd = disabled.ready();
    disabled.advance(rd);

    var changes = [_]types.ConfChangeSingle{
        .{ .change_type = .add_learner_node, .node_id = 2 },
        .{ .change_type = .add_learner_node, .node_id = 3 },
    };

    try disabled.propose("foo");
    try disabled.proposeConfChangeV2(.{
        .transition = .joint_explicit,
        .changes = changes[0..],
    });

    rd = disabled.ready();
    try std.testing.expectEqual(@as(usize, 1), rd.committed_entries.len);
    try std.testing.expectEqual(types.EntryType.normal, rd.committed_entries[0].entry_type);
    disabled.advance(rd);

    try disabled.proposeConfChangeV2(.{});

    rd = disabled.ready();
    try std.testing.expect(rd.entries.len > 0);
    try std.testing.expectEqual(types.EntryType.conf_change_v2, rd.entries[rd.entries.len - 1].entry_type);
    try std.testing.expectEqual(disabled.log.lastIndex(), disabled.pending_conf_index);

    var strict_storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer strict_storage.deinit();

    var strict = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 10,
        .heartbeat_tick = 1,
        .max_committed_size_per_ready = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, strict_storage.storage());
    defer strict.deinit();

    try strict.campaign();
    rd = strict.ready();
    strict.advance(rd);

    try strict.propose("foo");
    try strict.proposeConfChangeV2(.{
        .transition = .joint_explicit,
        .changes = changes[0..],
    });

    rd = strict.ready();
    strict.advance(rd);

    try std.testing.expectError(error.PendingConfChange, strict.proposeConfChangeV2(.{}));
}

test "applying voter changes keeps all peer-indexed leader state aligned" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    try storage.seedConfState(.{ .voters = @constCast((&[_]types.NodeId{2})[0..]) });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{2},
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try raft.campaign();
    try std.testing.expectEqual(types.StateRole.leader, raft.status().soft.role);

    _ = try raft.applyConfChange(.{ .change_type = .add_node, .node_id = 3 });
    _ = try raft.applyConfChange(.{ .change_type = .add_node, .node_id = 1 });
    try std.testing.expectEqualSlices(types.NodeId, &.{ 1, 2, 3 }, raft.status().conf_state.voters);

    _ = try raft.applyConfChange(.{ .change_type = .remove_node, .node_id = 1 });
    try std.testing.expectEqualSlices(types.NodeId, &.{ 2, 3 }, raft.status().conf_state.voters);
    try raft.propose("still-aligned");
}

test "removed leader rejects proposals without mutating its log" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    try storage.seedConfState(.{ .voters = @constCast((&[_]types.NodeId{1})[0..]) });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
        .step_down_on_removal = false,
    }, storage.storage());
    defer raft.deinit();

    try raft.campaign();
    _ = try raft.applyConfChange(.{ .change_type = .add_node, .node_id = 2 });
    _ = try raft.applyConfChange(.{ .change_type = .remove_node, .node_id = 1 });

    const last_index = raft.status().last_index;
    try std.testing.expectEqual(types.StateRole.leader, raft.status().soft.role);
    try std.testing.expectError(error.NotLeader, raft.propose("must-not-append"));
    var changes = [_]types.ConfChangeSingle{.{ .change_type = .add_node, .node_id = 3 }};
    try std.testing.expectError(error.NotLeader, raft.proposeConfChangeV2(.{
        .changes = changes[0..],
    }));
    try std.testing.expectEqual(last_index, raft.status().last_index);
}

test "memory storage compaction preserves snapshot term and trimmed bounds" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });
    try storage.append(&.{
        .{ .index = 1, .term = 1 },
        .{ .index = 2, .term = 2 },
        .{ .index = 3, .term = 3 },
        .{ .index = 4, .term = 4 },
        .{ .index = 5, .term = 5 },
    });

    try storage.compactTo(3, .{
        .voters = voters[0..],
    });

    try std.testing.expectEqual(@as(types.Index, 4), try storage.storage().firstIndex());
    try std.testing.expectEqual(@as(types.Index, 5), try storage.storage().lastIndex());
    try std.testing.expectEqual(@as(types.Term, 3), try storage.storage().term(3));
    try std.testing.expectError(error.IndexNotFound, storage.storage().term(2));

    const entries = try storage.storage().entries(std.testing.allocator, 4, 6, 0);
    defer types.freeEntries(std.testing.allocator, entries);
    try std.testing.expectEqual(@as(usize, 2), entries.len);
    try std.testing.expectEqual(@as(types.Index, 4), entries[0].index);
    try std.testing.expectEqual(@as(types.Index, 5), entries[1].index);
}

test "pre-vote rejection uses local term while granted pre-vote uses requested term" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });
    storage.setHardState(.{
        .current_term = 4,
        .commit_index = 0,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = true,
    }, storage.storage());
    defer raft.deinit();

    try raft.step(.{
        .msg_type = .pre_vote,
        .from = 1,
        .to = 2,
        .term = 3,
        .log_index = 0,
        .log_term = 0,
    });

    try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.pre_vote_response, raft.messages.items[0].msg_type);
    try std.testing.expect(raft.messages.items[0].reject);
    try std.testing.expectEqual(@as(types.Term, 4), raft.messages.items[0].term);
    clearMessages(&raft);

    try raft.step(.{
        .msg_type = .pre_vote,
        .from = 1,
        .to = 2,
        .term = 5,
        .log_index = 0,
        .log_term = 0,
    });

    try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.pre_vote_response, raft.messages.items[0].msg_type);
    try std.testing.expect(!raft.messages.items[0].reject);
    try std.testing.expectEqual(@as(types.Term, 5), raft.messages.items[0].term);
}

test "higher-term rejected pre-vote response steps pre-candidate down to follower" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = true,
    }, storage.storage());
    defer raft.deinit();

    try raft.campaign();
    try std.testing.expectEqual(types.StateRole.pre_candidate, raft.soft_state.role);
    clearMessages(&raft);

    try raft.step(.{
        .msg_type = .pre_vote_response,
        .from = 3,
        .to = 2,
        .term = 3,
        .reject = true,
    });

    try std.testing.expectEqual(types.StateRole.follower, raft.soft_state.role);
    try std.testing.expectEqual(@as(types.Term, 3), raft.hard_state.current_term);
    try std.testing.expectEqual(@as(?types.NodeId, null), raft.soft_state.leader_id);
    try std.testing.expectEqual(@as(?types.NodeId, null), raft.hard_state.voted_for);
}

test "seeded randomized election timeout is deterministic and bounded" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft_a = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .random_seed = 42,
        .check_quorum = false,
        .pre_vote = true,
    }, storage.storage());
    defer raft_a.deinit();

    var raft_b = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .random_seed = 42,
        .check_quorum = false,
        .pre_vote = true,
    }, storage.storage());
    defer raft_b.deinit();

    var raft_fixed = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = true,
    }, storage.storage());
    defer raft_fixed.deinit();

    try std.testing.expect(raft_a.randomized_election_timeout >= raft_a.cfg.election_tick);
    try std.testing.expect(raft_a.randomized_election_timeout < raft_a.cfg.election_tick * 2);
    try std.testing.expectEqual(raft_a.randomized_election_timeout, raft_b.randomized_election_timeout);
    try std.testing.expectEqual(raft_fixed.cfg.election_tick, raft_fixed.randomized_election_timeout);
}

test "raft accepts custom random source for election timeout jitter" {
    const SequenceRandom = struct {
        value: u32,

        fn source(self: *@This()) random_mod.RandomSource {
            return .{
                .ptr = self,
                .vtable = &.{
                    .next_below = nextBelow,
                },
            };
        }

        fn nextBelow(ptr: *anyopaque, upper_exclusive: u32) u32 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.value % upper_exclusive;
        }
    };

    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var random = SequenceRandom{ .value = 2 };
    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .random_source = random.source(),
        .check_quorum = false,
        .pre_vote = true,
    }, storage.storage());
    defer raft.deinit();

    try std.testing.expectEqual(@as(u32, 5), raft.randomized_election_timeout);
}

test "pre-candidate timeout resends pre-vote campaign after timeout elapses" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = true,
    }, storage.storage());
    defer raft.deinit();

    try raft.campaign();
    try std.testing.expectEqual(types.StateRole.pre_candidate, raft.soft_state.role);
    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
    clearMessages(&raft);
    raft.randomized_election_timeout = 4;

    raft.tick();
    raft.tick();
    raft.tick();

    try std.testing.expectEqual(types.StateRole.pre_candidate, raft.soft_state.role);
    try std.testing.expectEqual(@as(usize, 0), raft.messages.items.len);

    raft.tick();

    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
}

test "committed unapplied conf change blocks local campaign" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });
    const encoded = try (types.ConfChange{
        .change_type = .remove_node,
        .node_id = 2,
    }).encode(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    try storage.append(&.{
        .{
            .index = 1,
            .term = 1,
            .entry_type = .conf_change,
            .data = encoded,
        },
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 0,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try std.testing.expectEqual(@as(types.Index, 0), raft.log.applied);
    try std.testing.expect(raft.status().conf_state.voters.len == 3);
    raft.log.commitTo(1);
    raft.hard_state.commit_index = 1;
    try std.testing.expectError(error.NotPromotable, raft.campaign());
    try std.testing.expectEqual(types.StateRole.follower, raft.soft_state.role);
}

test "committed unapplied conf change causes timeout_now to be ignored" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });
    var conf_change_v2 = types.ConfChangeV2{
        .changes = try std.testing.allocator.dupe(types.ConfChangeSingle, &.{
            .{
                .change_type = .remove_node,
                .node_id = 2,
            },
        }),
    };
    defer conf_change_v2.deinit(std.testing.allocator);
    const encoded = try conf_change_v2.encode(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    try storage.append(&.{
        .{
            .index = 1,
            .term = 1,
            .entry_type = .conf_change_v2,
            .data = encoded,
        },
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 0,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try std.testing.expect(raft.status().conf_state.voters.len == 3);
    raft.log.commitTo(1);
    raft.hard_state.commit_index = 1;
    try raft.step(.{
        .msg_type = .timeout_now,
        .from = 1,
        .to = 2,
        .term = 1,
    });

    try std.testing.expectEqual(types.StateRole.follower, raft.soft_state.role);
    try std.testing.expectEqual(@as(usize, 0), raft.messages.items.len);
}

test "committed unapplied conf change adding the local node allows campaign" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });
    const encoded = try (types.ConfChange{
        .change_type = .add_node,
        .node_id = 2,
    }).encode(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    try storage.append(&.{
        .{
            .index = 1,
            .term = 1,
            .entry_type = .conf_change,
            .data = encoded,
        },
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 0,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try std.testing.expectEqual(@as(usize, 2), raft.status().conf_state.voters.len);
    raft.log.commitTo(1);
    raft.hard_state.commit_index = 1;
    try raft.campaign();
    try std.testing.expectEqual(types.StateRole.candidate, raft.soft_state.role);
    try std.testing.expectEqual(@as(types.Term, 2), raft.hard_state.current_term);
    try std.testing.expectEqual(@as(?types.NodeId, 2), raft.hard_state.voted_for);
    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
}

test "committed unapplied conf change adding the local node allows timeout_now election" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });
    var conf_change_v2 = types.ConfChangeV2{
        .changes = try std.testing.allocator.dupe(types.ConfChangeSingle, &.{
            .{
                .change_type = .add_node,
                .node_id = 2,
            },
        }),
    };
    defer conf_change_v2.deinit(std.testing.allocator);
    const encoded = try conf_change_v2.encode(std.testing.allocator);
    defer std.testing.allocator.free(encoded);
    try storage.append(&.{
        .{
            .index = 1,
            .term = 1,
            .entry_type = .conf_change_v2,
            .data = encoded,
        },
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 0,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 3,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try std.testing.expectEqual(@as(usize, 2), raft.status().conf_state.voters.len);
    raft.log.commitTo(1);
    raft.hard_state.commit_index = 1;
    try raft.step(.{
        .msg_type = .timeout_now,
        .from = 1,
        .to = 2,
        .term = 1,
    });

    try std.testing.expectEqual(types.StateRole.candidate, raft.soft_state.role);
    try std.testing.expectEqual(@as(types.Term, 2), raft.hard_state.current_term);
    try std.testing.expectEqual(@as(usize, 2), raft.messages.items.len);
}

test "learner can vote when it receives a valid request_vote" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{1};
    var learners = [_]types.NodeId{2};
    try storage.seedConfState(.{
        .voters = voters[0..],
        .learners = learners[0..],
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 0,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try raft.step(.{
        .msg_type = .request_vote,
        .from = 1,
        .to = 2,
        .term = 2,
        .log_term = 11,
        .log_index = 11,
    });

    try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.request_vote_response, raft.messages.items[0].msg_type);
    try std.testing.expect(!raft.messages.items[0].reject);
}

test "restoring snapshot with learners preserves learner membership" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    var learners = [_]types.NodeId{3};
    try storage.applySnapshot(.{
        .metadata = .{
            .index = 11,
            .term = 11,
            .conf_state = .{
                .voters = voters[0..],
                .learners = learners[0..],
            },
        },
        .data = &.{},
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 3,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 8,
        .heartbeat_tick = 2,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try std.testing.expectEqual(@as(types.Index, 11), raft.log.lastIndex());
    try std.testing.expectEqual(@as(types.Term, 11), raft.log.term(11).?);
    try std.testing.expectEqualSlices(types.NodeId, &.{ 1, 2 }, raft.status().conf_state.voters);
    try std.testing.expectEqualSlices(types.NodeId, &.{3}, raft.status().conf_state.learners);
    try std.testing.expectError(error.NotPromotable, raft.campaign());
}

test "snapshot can restore a voter into learner state" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 3,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    var snapshot_voters = [_]types.NodeId{ 1, 2 };
    var snapshot_learners = [_]types.NodeId{3};
    try raft.step(.{
        .msg_type = .snapshot,
        .from = 1,
        .to = 3,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = snapshot_voters[0..],
                    .learners = snapshot_learners[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectEqualSlices(types.NodeId, &.{ 1, 2 }, raft.status().conf_state.voters);
    try std.testing.expectEqualSlices(types.NodeId, &.{3}, raft.status().conf_state.learners);
    try std.testing.expectError(error.NotPromotable, raft.campaign());
}

test "snapshot can promote learner into voter state" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    var learners = [_]types.NodeId{3};
    try storage.seedConfState(.{
        .voters = voters[0..],
        .learners = learners[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 3,
        .group_id = 1,
        .peers = &.{ 1, 2, 3 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try std.testing.expectError(error.NotPromotable, raft.campaign());

    var snapshot_voters = [_]types.NodeId{ 1, 2, 3 };
    try raft.step(.{
        .msg_type = .snapshot,
        .from = 1,
        .to = 3,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = snapshot_voters[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectEqualSlices(types.NodeId, &.{ 1, 2, 3 }, raft.status().conf_state.voters);
    try std.testing.expectEqual(@as(usize, 0), raft.status().conf_state.learners.len);
    try std.testing.expectError(error.NotPromotable, raft.campaign());

    const rd = raft.ready();
    try std.testing.expect(rd.snapshot != null);
    raft.advance(rd);

    try raft.campaign();
    try std.testing.expectEqual(types.StateRole.candidate, raft.soft_state.role);
}

test "snapshot with outgoing voters blocks campaign until applied" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2, 3, 4 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    var snapshot_voters = [_]types.NodeId{ 2, 3, 4 };
    var snapshot_outgoing = [_]types.NodeId{ 1, 2, 3 };
    try raft.step(.{
        .msg_type = .snapshot,
        .from = 2,
        .to = 1,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = snapshot_voters[0..],
                    .voters_outgoing = snapshot_outgoing[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectEqualSlices(types.NodeId, &.{ 2, 3, 4 }, raft.status().conf_state.voters);
    try std.testing.expectEqualSlices(types.NodeId, &.{ 1, 2, 3 }, raft.status().conf_state.voters_outgoing);
    try std.testing.expectError(error.NotPromotable, raft.campaign());

    const rd = raft.ready();
    try std.testing.expect(rd.snapshot != null);
    raft.advance(rd);

    try raft.campaign();
    try std.testing.expectEqual(types.StateRole.candidate, raft.soft_state.role);
}

test "check_quorum snapshot with outgoing voters blocks campaign until applied" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2, 3, 4 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = true,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    var snapshot_voters = [_]types.NodeId{ 2, 3, 4 };
    var snapshot_outgoing = [_]types.NodeId{ 1, 2, 3 };
    try raft.step(.{
        .msg_type = .snapshot,
        .from = 2,
        .to = 1,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = snapshot_voters[0..],
                    .voters_outgoing = snapshot_outgoing[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectEqualSlices(types.NodeId, &.{ 2, 3, 4 }, raft.status().conf_state.voters);
    try std.testing.expectEqualSlices(types.NodeId, &.{ 1, 2, 3 }, raft.status().conf_state.voters_outgoing);
    try std.testing.expectEqual(types.StateRole.follower, raft.status().soft.role);
    try std.testing.expectError(error.NotPromotable, raft.campaign());

    const rd = raft.ready();
    try std.testing.expect(rd.snapshot != null);
    raft.advance(rd);

    try raft.campaign();
    try std.testing.expectEqual(types.StateRole.candidate, raft.soft_state.role);
}

test "check_quorum snapshot with outgoing voters ignores timeout_now until applied" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2, 3, 4 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = true,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    var snapshot_voters = [_]types.NodeId{ 2, 3, 4 };
    var snapshot_outgoing = [_]types.NodeId{ 1, 2, 3 };
    try raft.step(.{
        .msg_type = .snapshot,
        .from = 2,
        .to = 1,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = snapshot_voters[0..],
                    .voters_outgoing = snapshot_outgoing[0..],
                },
            },
            .data = &.{},
        },
    });

    try raft.step(.{
        .msg_type = .timeout_now,
        .from = 2,
        .to = 1,
        .term = 1,
    });
    try std.testing.expectEqual(types.StateRole.follower, raft.soft_state.role);

    const rd = raft.ready();
    try std.testing.expect(rd.snapshot != null);
    raft.advance(rd);

    try raft.step(.{
        .msg_type = .timeout_now,
        .from = 2,
        .to = 1,
        .term = 1,
    });
    try std.testing.expectEqual(types.StateRole.candidate, raft.soft_state.role);
}

test "pre_vote check_quorum snapshot with outgoing voters blocks campaign until applied" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2, 3, 4 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = true,
        .pre_vote = true,
    }, storage.storage());
    defer raft.deinit();

    var snapshot_voters = [_]types.NodeId{ 2, 3, 4 };
    var snapshot_outgoing = [_]types.NodeId{ 1, 2, 3 };
    try raft.step(.{
        .msg_type = .snapshot,
        .from = 2,
        .to = 1,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = snapshot_voters[0..],
                    .voters_outgoing = snapshot_outgoing[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectError(error.NotPromotable, raft.campaign());

    const rd = raft.ready();
    try std.testing.expect(rd.snapshot != null);
    raft.advance(rd);

    try raft.campaign();
    try std.testing.expectEqual(types.StateRole.pre_candidate, raft.soft_state.role);
}

test "obsolete snapshot is ignored and does not replace local state" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });
    try storage.append(&.{
        .{ .index = 1, .term = 1 },
        .{ .index = 2, .term = 1 },
        .{ .index = 3, .term = 1 },
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 3,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try raft.step(.{
        .msg_type = .snapshot,
        .from = 2,
        .to = 1,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 2,
                .term = 1,
                .conf_state = .{
                    .voters = voters[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectEqual(@as(types.Index, 3), raft.log.committed);
    try std.testing.expectEqual(@as(types.Index, 3), raft.log.lastIndex());
    try std.testing.expect(raft.pending_snapshot == null);
    try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.snapshot_response, raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(types.Index, 3), raft.messages.items[0].log_index);
}

test "matching snapshot fast-forwards commit without replacing local log" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });
    try storage.append(&.{
        .{ .index = 1, .term = 1 },
        .{ .index = 2, .term = 1 },
        .{ .index = 3, .term = 1 },
    });
    storage.setHardState(.{
        .current_term = 1,
        .commit_index = 1,
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try raft.step(.{
        .msg_type = .snapshot,
        .from = 2,
        .to = 1,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 2,
                .term = 1,
                .conf_state = .{
                    .voters = voters[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectEqual(@as(types.Index, 2), raft.log.committed);
    try std.testing.expectEqual(@as(types.Index, 3), raft.log.lastIndex());
    try std.testing.expect(raft.pending_snapshot == null);
    try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.snapshot_response, raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(types.Index, 2), raft.messages.items[0].log_index);
}

test "snapshot that does not include local node is ignored" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{ 1, 2, 3, 4 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    var snapshot_voters = [_]types.NodeId{ 2, 3, 4 };
    try raft.step(.{
        .msg_type = .snapshot,
        .from = 2,
        .to = 1,
        .term = 1,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = snapshot_voters[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectEqualSlices(types.NodeId, &.{ 1, 2 }, raft.status().conf_state.voters);
    try std.testing.expectEqual(@as(types.Index, 0), raft.log.committed);
    try std.testing.expect(raft.pending_snapshot == null);
    try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.snapshot_response, raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(types.Index, 0), raft.messages.items[0].log_index);
}

test "stepping a snapshot message restores follower state and leader" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var voters = [_]types.NodeId{ 1, 2 };
    try storage.seedConfState(.{
        .voters = voters[0..],
    });

    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 2,
        .group_id = 1,
        .peers = &.{ 1, 2 },
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();

    try raft.step(.{
        .msg_type = .snapshot,
        .from = 1,
        .to = 2,
        .term = 2,
        .snapshot = .{
            .metadata = .{
                .index = 11,
                .term = 11,
                .conf_state = .{
                    .voters = voters[0..],
                },
            },
            .data = &.{},
        },
    });

    try std.testing.expectEqual(@as(?types.NodeId, 1), raft.status().soft.leader_id);
    try std.testing.expectEqual(types.StateRole.follower, raft.status().soft.role);
    try std.testing.expectEqual(@as(types.Term, 2), raft.status().hard.current_term);
    try std.testing.expectEqual(@as(types.Index, 11), raft.log.committed);
    try std.testing.expect(raft.pending_snapshot != null);
    try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
    try std.testing.expectEqual(message_mod.MessageType.snapshot_response, raft.messages.items[0].msg_type);
    try std.testing.expectEqual(@as(types.Index, 11), raft.messages.items[0].log_index);
}

test "raw node async storage writes emits local append then local apply" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var node = try raw_node_mod.RawNode.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 1,
        .peers = &.{1},
        .election_tick = 10,
        .heartbeat_tick = 1,
        .check_quorum = false,
        .pre_vote = false,
        .async_storage_writes = true,
    }, storage.storage());
    defer node.deinit();

    try node.campaign();

    var rd = node.ready();
    try std.testing.expectEqual(@as(usize, 1), rd.entries.len);
    try std.testing.expectEqual(@as(usize, 0), rd.committed_entries.len);
    try std.testing.expectEqual(@as(usize, 1), rd.messages.len);
    try std.testing.expectEqual(message_mod.MessageType.storage_append, rd.messages[0].msg_type);
    try std.testing.expectEqual(message_mod.LocalAppendThread, rd.messages[0].to);
    try std.testing.expectEqual(@as(usize, 1), rd.messages[0].entries.len);

    storage.setHardState(.{
        .current_term = rd.messages[0].term,
        .voted_for = rd.messages[0].vote,
        .commit_index = rd.messages[0].commit_index,
    });
    try storage.append(rd.messages[0].entries);
    for (rd.messages[0].responses) |response| {
        try node.step(response);
    }

    rd = node.ready();
    try std.testing.expectEqual(@as(usize, 1), rd.committed_entries.len);
    try std.testing.expectEqual(@as(types.Index, 1), rd.committed_entries[0].index);
    try std.testing.expectEqual(@as(usize, 1), rd.messages.len);
    try std.testing.expectEqual(message_mod.MessageType.storage_apply, rd.messages[0].msg_type);
    try std.testing.expectEqual(message_mod.LocalApplyThread, rd.messages[0].to);
}

test "raw node persists replacement before apply and restart" {
    for ([_]bool{ false, true }) |async_storage_writes| {
        var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
        defer storage.deinit();
        try storage.append(&.{
            .{ .index = 1, .term = 2, .data = @constCast("begin") },
            .{ .index = 2, .term = 2, .data = @constCast("uncommitted prepare") },
        });
        storage.setHardState(.{ .current_term = 2, .voted_for = 1, .commit_index = 1 });
        const cfg = raft_mod.Config{
            .id = 1,
            .group_id = 7,
            .peers = &.{ 1, 2, 3 },
            .election_tick = 10,
            .heartbeat_tick = 1,
            .pre_vote = false,
            .async_storage_writes = async_storage_writes,
            .applied = 1,
        };
        var node = try raw_node_mod.RawNode.init(std.testing.allocator, cfg, storage.storage());
        defer node.deinit();
        try node.step(.{
            .msg_type = .append_entries,
            .from = 3,
            .to = 1,
            .term = 3,
            .log_index = 1,
            .log_term = 2,
            .commit_index = 2,
            .entries = @constCast(&[_]types.Entry{.{ .index = 2, .term = 3 }}),
        });
        const rd = node.ready();
        try std.testing.expectEqual(@as(usize, 1), rd.entries.len);
        try std.testing.expectEqual(@as(types.Index, 2), rd.entries[0].index);
        try std.testing.expectEqual(@as(types.Term, 3), rd.entries[0].term);
        if (async_storage_writes) {
            try std.testing.expectEqual(@as(usize, 0), rd.committed_entries.len);
            try std.testing.expectEqual(message_mod.MessageType.storage_append, rd.messages[0].msg_type);
            // RawNode.step releases the previous Ready's owned messages.
            // Retain only the completion that this test will deliver.
            const responses = rd.messages[0].responses;
            var completion = try responses[responses.len - 1].clone(std.testing.allocator);
            defer completion.deinit(std.testing.allocator);
            try storage.append(rd.messages[0].entries);
            if (rd.hard_state) |hard_state| storage.setHardState(hard_state);
            try node.step(completion);
            const apply = node.ready();
            try std.testing.expectEqual(@as(usize, 1), apply.committed_entries.len);
            try std.testing.expectEqual(@as(types.Term, 3), apply.committed_entries[0].term);
        } else {
            try storage.append(rd.entries);
            if (rd.hard_state) |hard_state| storage.setHardState(hard_state);
            node.advance(rd);
        }
        var restarted = try raw_node_mod.RawNode.init(std.testing.allocator, cfg, storage.storage());
        defer restarted.deinit();
        try std.testing.expectEqual(@as(types.Term, 3), restarted.raft.log.term(2).?);
        try std.testing.expectEqual(@as(usize, 0), restarted.raft.log.entriesFrom(2)[0].data.len);
    }
}

test "rolling upgrade leader catches up legacy follower rejection" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{ .voters = &voters });
    try storage.append(&.{ .{ .index = 1, .term = 1 }, .{ .index = 2, .term = 1 }, .{ .index = 3, .term = 1 } });
    storage.setHardState(.{ .current_term = 1, .commit_index = 1 });
    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 7,
        .peers = &voters,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();
    try raft.campaign();
    clearMessages(&raft);
    try raft.step(.{ .msg_type = .request_vote_response, .from = 2, .to = 1, .term = 2 });
    clearMessages(&raft);
    for ([_]types.Index{ 0, 1, 7 }) |follower_last| {
        clearMessages(&raft);
        raft.progress[1] = .{ .match_index = 0, .next_index = raft.log.lastIndex() + 1, .state = .probe, .probe_sent = true };
        // Released main reports the follower's last index in both fields; it
        // cannot echo the leader's rejected previous index during upgrade.
        // Include an empty follower and a longer conflicting follower tail.
        try raft.step(.{
            .msg_type = .append_entries_response,
            .from = 2,
            .to = 1,
            .term = 2,
            .reject = true,
            .log_index = follower_last,
            .reject_hint = follower_last,
        });
        const next = @min(raft.log.lastIndex(), follower_last + 1);
        try std.testing.expectEqual(next, raft.progress[1].next_index);
        try std.testing.expectEqual(@as(usize, 1), raft.messages.items.len);
        try std.testing.expectEqual(next, raft.messages.items[0].entries[0].index);
    }
}

test "leader status reports lagging voter replication without changing commit state" {
    var storage = storage_mod.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();
    var voters = [_]types.NodeId{ 1, 2, 3 };
    try storage.seedConfState(.{ .voters = &voters });
    var raft = try raft_mod.Raft.init(std.testing.allocator, .{
        .id = 1,
        .group_id = 7,
        .peers = &voters,
        .check_quorum = false,
        .pre_vote = false,
    }, storage.storage());
    defer raft.deinit();
    try raft.campaign();
    clearMessages(&raft);
    try raft.step(.{ .msg_type = .request_vote_response, .from = 2, .to = 1, .term = 1 });
    const last = raft.log.lastIndex();
    raft.progress[1].match_index = last;
    raft.progress[1].recent_active = true;
    const status = raft.status();
    try std.testing.expectEqual(types.StateRole.leader, status.soft.role);
    try std.testing.expectEqual(@as(usize, 2), status.voters_at_last_index);
    try std.testing.expectEqual(@as(usize, 2), status.recent_active_voters);
    try std.testing.expectEqual(@as(types.Index, 0), status.lowest_voter_match_index);
}

test "legacy append rejections coalesce until heartbeat and forward progress cancels fallback" {
    for ([_]bool{ false, true }) |ack_before_heartbeat| {
        var fixture = try initLeaderFromSnapshotWithMaxInflight(1);
        defer fixture.raft.deinit();
        defer fixture.storage.deinit();
        const base = fixture.raft.log.lastIndex();
        fixture.raft.progress[1] = .{
            .match_index = base,
            .next_index = base + 1,
            .state = .replicate,
            .recent_active = true,
        };
        try fixture.raft.propose("first");
        try fixture.raft.propose("second");
        const sent_next = fixture.raft.progress[1].next_index;
        clearMessages(&fixture.raft);
        for (0..32) |_| try fixture.raft.step(.{
            .msg_type = .append_entries_response,
            .from = 2,
            .to = 1,
            .term = fixture.raft.hard_state.current_term,
            .reject = true,
            .log_index = base,
            .reject_hint = base,
        });
        try std.testing.expectEqual(base, fixture.raft.progress[1].match_index);
        try std.testing.expectEqual(sent_next, fixture.raft.progress[1].next_index);
        try std.testing.expectEqual(@as(usize, 1), fixture.raft.inflights[1].items.len);
        try std.testing.expectEqual(@as(usize, 0), fixture.raft.messages.items.len);
        if (ack_before_heartbeat) {
            try fixture.raft.step(.{
                .msg_type = .append_entries_response,
                .from = 2,
                .to = 1,
                .term = fixture.raft.hard_state.current_term,
                .log_index = base + 1,
            });
            try std.testing.expect(!fixture.raft.progress[1].legacy_rejection_pending);
            clearMessages(&fixture.raft);
        }
        try fixture.raft.step(.{
            .msg_type = .heartbeat_response,
            .from = 2,
            .to = 1,
            .term = fixture.raft.hard_state.current_term,
        });
        try std.testing.expectEqual(@as(usize, 1), fixture.raft.messages.items.len);
        const retry = fixture.raft.messages.items[0];
        if (ack_before_heartbeat) {
            try std.testing.expectEqual(@as(usize, 0), retry.entries.len);
            try std.testing.expectEqual(types.ProgressState.replicate, fixture.raft.progress[1].state);
            try std.testing.expectEqual(base + 1, fixture.raft.progress[1].match_index);
        } else {
            try std.testing.expectEqual(base + 1, retry.entries[0].index);
            try std.testing.expectEqual(types.ProgressState.probe, fixture.raft.progress[1].state);
            try std.testing.expectEqual(base, fixture.raft.progress[1].match_index);
        }
        try std.testing.expect(!fixture.raft.progress[1].legacy_rejection_pending);
    }
}
