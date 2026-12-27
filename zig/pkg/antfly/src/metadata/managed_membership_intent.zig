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

//! Canonical managed Raft replacement steps. The caller authenticates the
//! operation and rosters, reads the applied membership entries from the WAL,
//! and retains Raft's normal proposal, catch-up and durability gates.
const std = @import("std");
const raft = @import("raft_engine").core;
const Owner = @import("../raft/storage/wal_replica_state.zig").WalReplicaState.PlacementOwner;
const max_replicas = @import("managed_replica_cohort.zig").max_replicas;

pub const Phase = enum(u8) { learner = 1, joint = 2, exit = 3 };
// ConfChangeV2 header and context length, two changes, operation digest.
pub const max_encoded_bytes = 10 + 2 * 9 + 32;
const phases = [_]Phase{ .learner, .joint, .exit };

pub const Intent = struct {
    group_id: u64,
    generation: u64,
    operation: [32]u8,
    previous: []const u64,
    successor: []const u64,

    pub fn validate(self: Intent) !void {
        _ = try self.replacementSlot();
    }

    fn replacementSlot(self: Intent) !usize {
        if (self.group_id == 0 or self.generation == 0 or std.mem.allEqual(u8, &self.operation, 0) or
            self.previous.len < 2 or self.previous.len > max_replicas or self.previous.len != self.successor.len)
            return error.InvalidCheckpointActivation;
        // Replica IDs are one-based positions in strictly ordered rosters.
        // A surviving donor is required and no survivor may move slots.
        var changed: ?usize = null;
        for (self.previous, self.successor, 0..) |old, new, i| {
            if (old == 0 or new == 0 or
                (i > 0 and (old <= self.previous[i - 1] or new <= self.successor[i - 1])))
                return error.InvalidCheckpointActivation;
            if (old == new) continue;
            if (changed != null) return error.InvalidCheckpointActivation;
            changed = i;
        }
        return changed orelse error.InvalidCheckpointActivation;
    }

    const Canonical = struct {
        transition: raft.ConfChangeTransition,
        changes: [2]raft.ConfChangeSingle,
        count: usize,
        context: [32]u8,
    };

    fn canonical(self: Intent, slot: usize, phase: Phase) Canonical {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/managed-membership-intent/v1");
        hash.update(&self.operation);
        hash.update(&.{@backingInt(phase)});
        var field: [8]u8 = undefined;
        for ([_]u64{ self.group_id, self.generation, self.previous.len }) |value| {
            std.mem.writeInt(u64, &field, value, .big);
            hash.update(&field);
        }
        for (self.previous, self.successor) |old, new| {
            std.mem.writeInt(u64, &field, old, .big);
            hash.update(&field);
            std.mem.writeInt(u64, &field, new, .big);
            hash.update(&field);
        }
        var context: [32]u8 = undefined;
        hash.final(&context);
        return .{
            .transition = if (phase == .joint) .joint_explicit else .auto,
            .changes = .{
                .{ .node_id = self.successor[slot], .change_type = if (phase == .learner) .add_learner_node else .add_node },
                .{ .node_id = self.previous[slot], .change_type = .remove_node },
            },
            .count = switch (phase) {
                .learner => 1,
                .joint => 2,
                .exit => 0,
            },
            .context = context,
        };
    }

    /// Caller owns the returned change and releases it with deinit(a).
    pub fn change(self: Intent, a: std.mem.Allocator, phase: Phase) !raft.ConfChangeV2 {
        const expected = self.canonical(try self.replacementSlot(), phase);
        const changes = try a.dupe(raft.ConfChangeSingle, expected.changes[0..expected.count]);
        errdefer a.free(changes);
        return .{
            .transition = expected.transition,
            .changes = changes,
            .context = try a.dupe(u8, &expected.context),
        };
    }

    pub fn verify(self: Intent, phase: Phase, actual: raft.ConfChangeV2) !void {
        const expected = self.canonical(try self.replacementSlot(), phase);
        if (actual.transition != expected.transition or actual.changes.len != expected.count or
            !std.mem.eql(u8, actual.context, &expected.context))
            return error.CheckpointActivationChanged;
        for (actual.changes, expected.changes[0..expected.count]) |item, want| {
            if (!std.meta.eql(item, want)) return error.CheckpointActivationChanged;
        }
    }

    /// Supply the complete ordered prefix of committed, applied changes for
    /// this operation, and the local configuration at that same durable cut.
    /// A matching stable successor without the entries cannot prove completion.
    pub fn next(self: Intent, owner: Owner, conf: raft.ConfState, applied: []const raft.ConfChangeV2) !?Phase {
        const slot = try self.replacementSlot();
        if (owner.group_id != self.group_id or owner.generation != self.generation or
            owner.replica == 0 or owner.replica > self.previous.len or applied.len > phases.len)
            return error.CheckpointActivationChanged;
        const index: usize = @intCast(owner.replica - 1);
        const prior = applied.len < phases.len and owner.node == self.previous[index];
        const incoming = applied.len > 0 and owner.node == self.successor[index];
        if (!prior and !incoming) return error.CheckpointActivationChanged;
        for (phases[0..applied.len], applied) |phase, entry| try self.verify(phase, entry);

        const voters = if (applied.len < 2) self.previous else self.successor;
        const outgoing: []const u64 = if (applied.len == 2) self.previous else &.{};
        const learners: []const u64 = if (applied.len == 1) self.successor[slot..][0..1] else &.{};
        if (conf.auto_leave or conf.learners_next.len != 0 or
            !std.mem.eql(u64, conf.voters, voters) or !std.mem.eql(u64, conf.voters_outgoing, outgoing) or
            !std.mem.eql(u64, conf.learners, learners))
            return error.CheckpointActivationChanged;
        return if (applied.len == phases.len) null else phases[applied.len];
    }
};

test "managed checkpoint activation resumes only the authenticated Raft membership prefix" {
    const t = std.testing;
    const a = t.allocator;
    var old = [_]u64{ 2, 5, 9 };
    var new = [_]u64{ 2, 7, 9 };
    const intent: Intent = .{ .group_id = 31, .generation = 4, .operation = @splat(8), .previous = &old, .successor = &new };
    const owner: Owner = .{ .group_id = 31, .generation = 4, .node = 2, .replica = 1 };
    const learner: Owner = .{ .group_id = 31, .generation = 4, .node = 7, .replica = 2 };
    const removed: Owner = .{ .group_id = 31, .generation = 4, .node = 5, .replica = 2 };
    const states = [_]raft.ConfState{
        .{ .voters = &old },
        .{ .voters = &old, .learners = new[1..2] },
        .{ .voters = &new, .voters_outgoing = &old },
        .{ .voters = &new },
    };
    var entries: [phases.len]raft.ConfChangeV2 = @splat(.{});
    defer for (&entries) |*entry| entry.deinit(a);
    for (phases, &entries) |phase, *entry| {
        var proposal = try intent.change(a, phase);
        defer proposal.deinit(a);
        const wire = try proposal.encode(a);
        defer a.free(wire);
        entry.* = try raft.ConfChangeV2.decode(wire, a);
        try intent.verify(phase, entry.*);
    }
    try t.expect(entries[0].changes.len == 1 and entries[0].changes[0].change_type == .add_learner_node and entries[0].changes[0].node_id == 7);
    try t.expect(entries[1].transition == .joint_explicit and entries[1].changes.len == 2);
    try t.expect(entries[1].changes[0].change_type == .add_node and entries[1].changes[0].node_id == 7);
    try t.expect(entries[1].changes[1].change_type == .remove_node and entries[1].changes[1].node_id == 5);
    try t.expect(entries[2].changes.len == 0 and entries[2].context.len == 32);
    for (states, 0..) |state, i| {
        const want: ?Phase = if (i == phases.len) null else phases[i];
        const prefix = entries[0..i];
        for (0..2) |_| try t.expectEqual(want, try intent.next(owner, state, prefix));
        if (i != 0) try t.expectEqual(want, try intent.next(learner, state, prefix));
        if (i != phases.len) try t.expectEqual(want, try intent.next(removed, state, prefix));
        for (states, 0..) |other, j| {
            if (j != i) try t.expectError(error.CheckpointActivationChanged, intent.next(owner, other, prefix));
        }
    }
    try t.expectError(error.CheckpointActivationChanged, intent.next(learner, states[0], &.{}));
    try t.expectError(error.CheckpointActivationChanged, intent.next(removed, states[3], &entries));
    try t.expectError(error.CheckpointActivationChanged, intent.next(owner, .{}, &.{}));
    try t.expectError(error.CheckpointActivationChanged, intent.next(owner, states[2], entries[1..]));
    var incorrect = owner;
    incorrect.generation -= 1;
    try t.expectError(error.CheckpointActivationChanged, intent.next(incorrect, states[3], &entries));
    incorrect = owner;
    incorrect.replica = 2;
    try t.expectError(error.CheckpointActivationChanged, intent.next(incorrect, states[1], entries[0..1]));
    var wrong = states[2];
    wrong.auto_leave = true;
    try t.expectError(error.CheckpointActivationChanged, intent.next(owner, wrong, entries[0..2]));
    wrong = states[2];
    wrong.learners_next = old[1..2];
    try t.expectError(error.CheckpointActivationChanged, intent.next(owner, wrong, entries[0..2]));

    var other = intent;
    other.operation[0] ^= 1;
    for (phases, entries) |phase, entry| {
        try t.expectError(error.CheckpointActivationChanged, other.verify(phase, entry));
    }
    other = intent;
    other.generation += 1;
    try t.expectError(error.CheckpointActivationChanged, other.verify(.exit, entries[2]));
    entries[1].transition = .joint_implicit;
    try t.expectError(error.CheckpointActivationChanged, intent.next(owner, states[3], &entries));
    entries[1].transition = .joint_explicit;
    entries[1].changes[1].node_id = 9;
    try t.expectError(error.CheckpointActivationChanged, intent.next(owner, states[3], &entries));
}

test "managed checkpoint activation requires one slot preserving voter replacement" {
    const t = std.testing;
    var intent: Intent = .{ .group_id = 31, .generation = 4, .operation = @splat(8), .previous = &.{ 2, 5, 9 }, .successor = &.{ 2, 7, 9 } };
    try intent.validate();
    for ([_][]const u64{ &.{}, &.{ 2, 7 }, &.{ 2, 5, 9 }, &.{ 2, 9, 10 }, &.{ 0, 5, 9 }, &.{ 2, 2, 9 }, &.{ 2, 10, 9 } }) |invalid| {
        intent.successor = invalid;
        try t.expectError(error.InvalidCheckpointActivation, intent.validate());
    }
    intent.successor = &.{ 2, 7, 9 };
    intent.generation = 0;
    try t.expectError(error.InvalidCheckpointActivation, intent.validate());
    intent.generation = 4;
    intent.operation = @splat(0);
    try t.expectError(error.InvalidCheckpointActivation, intent.validate());
}
