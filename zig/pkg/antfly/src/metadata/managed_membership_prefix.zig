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

//! Shared validation of the log following an authenticated managed checkpoint.
//! The caller holds the owner lock, authenticates the intent and confirms the
//! committed seal (including its term) independently of the incoming entries.
const std = @import("std");
const raft = @import("raft_engine").core;
const membership = @import("managed_membership_intent.zig");
const Owner = @import("../raft/storage/wal_replica_state.zig").WalReplicaState.PlacementOwner;
const A = std.mem.Allocator;
const Intent = membership.Intent;
const Phase = membership.Phase;
const phases = [_]Phase{ .learner, .joint, .exit };

pub const Seal = struct {
    index: u64,
    term: u64,

    fn check(self: Seal) !void {
        if (self.index == 0 or self.index == std.math.maxInt(u64) or self.term == 0)
            return error.InvalidCheckpointActivation;
    }
};

/// Borrows only the intent's rosters. At most three decoded changes are
/// owned, regardless of the number of elections or retransmissions.
pub const Prefix = struct {
    alloc: A,
    intent: Intent,
    seal: Seal,
    last: Seal,
    count: usize = 0,
    positions: [phases.len]Seal = undefined,
    changes: [phases.len]raft.ConfChangeV2 = undefined,

    pub fn deinit(self: *Prefix) void {
        for (self.changes[0..self.count]) |*change| change.deinit(self.alloc);
        self.* = undefined;
    }

    /// Use only when the entire validated prefix was applied at this cut.
    pub fn next(self: *const Prefix, owner: Owner, conf: raft.ConfState) !?Phase {
        return self.nextThrough(owner, conf, self.last.index);
    }

    /// A startup log may also contain an unapplied or uncommitted tail.
    /// Compare the configuration only with changes through its own watermark.
    pub fn nextThrough(self: *const Prefix, owner: Owner, conf: raft.ConfState, index: u64) !?Phase {
        if (index < self.seal.index or index > self.last.index) return error.MembershipEntryUnavailable;
        return self.intent.next(owner, conf, self.changes[0..self.countThrough(index)]);
    }

    fn countThrough(self: *const Prefix, index: u64) usize {
        var n: usize = 0;
        while (n < self.count and self.positions[n].index <= index) n += 1;
        return n;
    }

    fn extend(self: *Prefix, entries: []const raft.Entry) !void {
        for (entries) |entry| {
            if (self.last.index == std.math.maxInt(u64) or entry.index != self.last.index + 1 or entry.term < self.last.term)
                return error.CheckpointActivationChanged;
            const point: Seal = .{ .index = entry.index, .term = entry.term };
            switch (entry.entry_type) {
                .normal => if (entry.data.len != 0) return error.CheckpointActivationChanged,
                .conf_change => return error.CheckpointActivationChanged,
                .conf_change_v2 => {
                    if (self.count == phases.len) return error.CheckpointActivationChanged;
                    self.changes[self.count] = try decodeChange(self.alloc, self.intent, phases[self.count], entry.data);
                    self.positions[self.count] = point;
                    self.count += 1;
                },
            }
            self.last = point;
        }
    }
};

fn decodeChange(a: A, intent: Intent, phase: Phase, bytes: []const u8) !raft.ConfChangeV2 {
    if (bytes.len > membership.max_encoded_bytes) return error.CheckpointActivationChanged;
    var change = raft.ConfChangeV2.decode(bytes, a) catch |err| switch (err) {
        error.InvalidConfChangeEncoding => return error.CheckpointActivationChanged,
        else => return err,
    };
    errdefer change.deinit(a);
    try intent.verify(phase, change);
    return change;
}

/// Select the suffix from a live Raft log. Compaction through the seal is
/// allowed only when the caller separately confirmed its snapshot term.
pub fn afterSeal(seal: Seal, first_index: u64, retained: []const raft.Entry) ![]const raft.Entry {
    try seal.check();
    if (first_index == 0 or first_index > seal.index + 1) return error.MembershipEntryUnavailable;
    if (first_index == seal.index + 1) return retained;
    const offset = seal.index - first_index;
    if (offset >= retained.len) return error.MembershipEntryUnavailable;
    const entry = retained[@intCast(offset)];
    if (entry.index != seal.index or entry.term != seal.term) return error.CheckpointActivationChanged;
    return retained[@as(usize, @intCast(offset)) + 1 ..];
}

/// Entries must start immediately after the seal. The caller checks that the
/// last index reaches the required durable or live watermark.
pub fn validate(a: A, intent: Intent, seal: Seal, entries: []const raft.Entry) !Prefix {
    try seal.check();
    try intent.validate();
    var prefix: Prefix = .{ .alloc = a, .intent = intent, .seal = seal, .last = seal };
    errdefer prefix.deinit();
    try prefix.extend(entries);
    return prefix;
}

/// Raft submits local proposals before assigning an index or term. A new
/// leader must still be able to append its no-op with pending configuration.
pub fn requireProposal(a: A, intent: Intent, seal: Seal, owner: Owner, ctx: raft.ProposalAdmission.Context) !void {
    if (ctx.group_id != intent.group_id or ctx.origin != .local or ctx.request_id != null or ctx.proposed_entries.len != 1)
        return error.CheckpointActivationChanged;
    const entry = ctx.proposed_entries[0];
    if (entry.index != 0 or entry.term != 0) return error.CheckpointActivationChanged;
    const retained = try afterSeal(seal, ctx.first_index, ctx.retained_entries);
    var prefix = try validate(a, intent, seal, retained);
    defer prefix.deinit();
    const phase = try prefix.nextThrough(owner, ctx.conf_state, ctx.applied_index);
    if (entry.entry_type == .normal and entry.data.len == 0) return;
    if (entry.entry_type != .conf_change_v2 or phase == null) return error.CheckpointActivationChanged;
    if (ctx.pending_conf_index > ctx.applied_index or prefix.last.index != ctx.applied_index)
        return error.PlacementNotReady;
    var proposed = try decodeChange(a, intent, phase.?, entry.data);
    defer proposed.deinit(a);
}

/// Mirror RaftLog.maybeAppend without modifying the log. A matching short
/// retransmission leaves the existing tail in place. Only a term conflict
/// above the local commit index can replace a suffix. The result describes
/// the proposed log and does not attest to commitment or application.
pub fn validateAppend(a: A, intent: Intent, seal: Seal, retained: []const raft.Entry, committed: u64, msg: raft.Message) !Prefix {
    var prefix = try validate(a, intent, seal, retained);
    errdefer prefix.deinit();
    if (committed < seal.index or committed > prefix.last.index) return error.MembershipEntryUnavailable;
    if (msg.msg_type != .append_entries or msg.term < msg.log_term or msg.log_index < seal.index)
        return error.CheckpointActivationChanged;
    if (msg.log_index > prefix.last.index) return error.MembershipEntryUnavailable;
    const offset: usize = @intCast(msg.log_index - seal.index);
    const prev_term = if (offset == 0) seal.term else retained[offset - 1].term;
    if (msg.log_term != prev_term) return error.MembershipEntryUnavailable;

    const overlap = retained[offset..];
    for (msg.entries, 0..) |entry, i| {
        if (i >= overlap.len or overlap[i].term != entry.term) {
            if (i < overlap.len) {
                const replaced = overlap[i].index;
                if (replaced <= committed) return error.CheckpointActivationChanged;
                const keep = prefix.countThrough(replaced - 1);
                for (prefix.changes[keep..prefix.count]) |*change| change.deinit(a);
                prefix.count = keep;
                prefix.last = .{
                    .index = replaced - 1,
                    .term = if (i == 0) prev_term else overlap[i - 1].term,
                };
            }
            try prefix.extend(msg.entries[i..]);
            if (prefix.last.term > msg.term) return error.CheckpointActivationChanged;
            break;
        }
        const existing = overlap[i];
        if (entry.index != existing.index or entry.term > msg.term or entry.entry_type != existing.entry_type or
            !std.mem.eql(u8, entry.data, existing.data)) return error.CheckpointActivationChanged;
    }
    return prefix;
}

const Fixture = struct {
    const seal: Seal = .{ .index = 20, .term = 3 };
    const owner: Owner = .{ .group_id = 31, .node = 2, .replica = 1, .generation = 4 };
    const intent: Intent = .{
        .group_id = 31,
        .generation = 4,
        .operation = @splat(8),
        .previous = &.{ 2, 5, 9 },
        .successor = &.{ 2, 7, 9 },
    };
    entries: [6]raft.Entry = @splat(.{}),

    fn init() !Fixture {
        const a = std.testing.allocator;
        var self: Fixture = .{};
        errdefer self.deinit();
        for (phases, 0..) |phase, i| {
            var change = try intent.change(a, phase);
            defer change.deinit(a);
            self.entries[2 * i] = .{
                .index = seal.index + 2 * i + 1,
                .term = seal.term + i,
                .entry_type = .conf_change_v2,
                .data = try change.encode(a),
            };
            self.entries[2 * i + 1] = .{ .index = seal.index + 2 * i + 2, .term = seal.term + i + 1 };
        }
        return self;
    }

    fn deinit(self: *Fixture) void {
        for (&self.entries) |*entry| entry.deinit(std.testing.allocator);
    }

    fn append(entries: []raft.Entry) raft.Message {
        return .{ .msg_type = .append_entries, .from = 2, .to = 9, .term = 7, .log_index = seal.index, .log_term = seal.term, .entries = entries };
    }
};

test "managed checkpoint activation compares the applied prefix independently of later entries" {
    const t = std.testing;
    var fixture = try Fixture.init();
    defer fixture.deinit();
    var old = [_]u64{ 2, 5, 9 };
    var new = [_]u64{ 2, 7, 9 };
    const owner = Fixture.owner;
    var prefix = try validate(t.allocator, Fixture.intent, Fixture.seal, &fixture.entries);
    defer prefix.deinit();
    try t.expectEqual(@as(usize, 3), prefix.count);
    try t.expectEqual(Seal{ .index = 23, .term = 4 }, prefix.positions[1]);
    try t.expectEqual(@as(?Phase, .learner), try prefix.nextThrough(owner, .{ .voters = &old }, 20));
    try t.expectEqual(@as(?Phase, .joint), try prefix.nextThrough(owner, .{ .voters = &old, .learners = new[1..2] }, 22));
    try t.expectEqual(@as(?Phase, .exit), try prefix.nextThrough(owner, .{ .voters = &new, .voters_outgoing = &old }, 24));
    try t.expect(try prefix.next(owner, .{ .voters = &new }) == null);
    try t.expectError(error.MembershipEntryUnavailable, prefix.nextThrough(owner, .{ .voters = &old }, 19));
    try t.expectError(error.MembershipEntryUnavailable, prefix.nextThrough(owner, .{ .voters = &new }, 27));
    try t.expectError(error.CheckpointActivationChanged, prefix.nextThrough(owner, .{ .voters = &new }, 22));
    var wrong = owner;
    wrong.generation += 1;
    try t.expectError(error.CheckpointActivationChanged, prefix.next(wrong, .{ .voters = &new }));
}

test "managed checkpoint activation rejects gaps, writes, wrong intents and out of order changes" {
    const t = std.testing;
    const intent = Fixture.intent;
    const seal = Fixture.seal;
    var fixture = try Fixture.init();
    defer fixture.deinit();
    var entries = fixture.entries;
    var bytes: [membership.max_encoded_bytes + 1]u8 = @splat(0);
    const bad = error.CheckpointActivationChanged;
    for ([_]raft.Entry{
        .{ .index = 23, .term = 4 },
        .{ .index = 22, .term = 2 },
        .{ .index = 22, .term = 4, .data = bytes[0..1] },
        .{ .index = 22, .term = 4, .entry_type = .conf_change },
        .{ .index = 22, .term = 4, .entry_type = .conf_change_v2, .data = bytes[0..1] },
        .{ .index = 22, .term = 4, .entry_type = .conf_change_v2, .data = &bytes },
        .{ .index = 22, .term = 4, .entry_type = .conf_change_v2, .data = entries[0].data },
        .{ .index = 22, .term = 4, .entry_type = .conf_change_v2, .data = entries[4].data },
    }) |entry| {
        entries[1] = entry;
        try t.expectError(bad, validate(t.allocator, intent, seal, entries[0..2]));
    }
    entries = fixture.entries;
    entries[5].entry_type = .conf_change_v2;
    entries[5].data = entries[4].data;
    try t.expectError(bad, validate(t.allocator, intent, seal, &entries));
    var other = intent;
    other.operation[0] ^= 1;
    try t.expectError(bad, validate(t.allocator, other, seal, &fixture.entries));
}

test "managed checkpoint activation admits one local next change and election no-ops only" {
    const t = std.testing;
    const a = t.allocator;
    const intent = Fixture.intent;
    const owner = Fixture.owner;
    const seal = Fixture.seal;
    var fixture = try Fixture.init();
    defer fixture.deinit();
    var old = [_]u64{ 2, 5, 9 };
    var new = [_]u64{ 2, 7, 9 };
    var proposed = [_]raft.Entry{.{ .entry_type = .conf_change_v2, .data = fixture.entries[0].data }};
    var retained = [_]raft.Entry{ .{ .index = seal.index, .term = seal.term }, fixture.entries[0] };
    var ctx: raft.ProposalAdmission.Context = .{
        .group_id = intent.group_id,
        .origin = .local,
        .applied_index = seal.index,
        .pending_conf_index = 0,
        .conf_state = .{ .voters = &old },
        .first_index = seal.index,
        .retained_entries = retained[0..1],
        .proposed_entries = &proposed,
    };
    const bad = error.CheckpointActivationChanged;
    try requireProposal(a, intent, seal, owner, ctx);
    retained[0].term += 1;
    try t.expectError(bad, requireProposal(a, intent, seal, owner, ctx));
    retained[0].term -= 1;
    ctx.origin = .forwarded;
    try t.expectError(bad, requireProposal(a, intent, seal, owner, ctx));
    ctx.origin = .local;
    ctx.request_id = 1;
    try t.expectError(bad, requireProposal(a, intent, seal, owner, ctx));
    ctx.request_id = null;
    ctx.retained_entries = &retained;
    try t.expectError(error.PlacementNotReady, requireProposal(a, intent, seal, owner, ctx));
    ctx.pending_conf_index = 21;
    proposed[0] = .{};
    try requireProposal(a, intent, seal, owner, ctx);
    proposed[0].data = fixture.entries[0].data;
    try t.expectError(bad, requireProposal(a, intent, seal, owner, ctx));
    proposed[0].entry_type = .conf_change_v2;
    ctx.applied_index = 21;
    ctx.conf_state.learners = new[1..2];
    try t.expectError(bad, requireProposal(a, intent, seal, owner, ctx));
    proposed[0].data = fixture.entries[2].data;
    try requireProposal(a, intent, seal, owner, ctx);
    ctx.pending_conf_index = 22;
    try t.expectError(error.PlacementNotReady, requireProposal(a, intent, seal, owner, ctx));
    ctx.pending_conf_index = 0;
    ctx.first_index = 21;
    ctx.retained_entries = retained[1..2];
    try requireProposal(a, intent, seal, owner, ctx);
    ctx.first_index = 22;
    ctx.retained_entries = &.{};
    try t.expectError(error.MembershipEntryUnavailable, requireProposal(a, intent, seal, owner, ctx));
}

test "managed checkpoint activation stitches follower appends and preserves exact retransmitted tails" {
    const t = std.testing;
    const a = t.allocator;
    const intent = Fixture.intent;
    const seal = Fixture.seal;
    var fixture = try Fixture.init();
    defer fixture.deinit();
    var msg = Fixture.append(fixture.entries[1..5]);
    msg.log_index = 21;
    msg.log_term = 3;
    var extended = try validateAppend(a, intent, seal, fixture.entries[0..3], 22, msg);
    defer extended.deinit();
    try t.expectEqual(Seal{ .index = 25, .term = 5 }, extended.last);
    try t.expectEqual(@as(usize, 3), extended.count);
    for (0..fixture.entries.len + 1) |len| {
        var retry = try validateAppend(a, intent, seal, &fixture.entries, 24, Fixture.append(fixture.entries[0..len]));
        defer retry.deinit();
        try t.expectEqual(Seal{ .index = 26, .term = 6 }, retry.last);
        try t.expectEqual(@as(usize, 3), retry.count);
    }
    msg.log_term = 4;
    try t.expectError(error.MembershipEntryUnavailable, validateAppend(a, intent, seal, &fixture.entries, 24, msg));
    msg.log_index = 27;
    try t.expectError(error.MembershipEntryUnavailable, validateAppend(a, intent, seal, &fixture.entries, 24, msg));
    msg.log_index = 19;
    try t.expectError(error.CheckpointActivationChanged, validateAppend(a, intent, seal, &fixture.entries, 24, msg));
    msg = Fixture.append(&fixture.entries);
    try t.expectError(error.MembershipEntryUnavailable, validateAppend(a, intent, seal, &fixture.entries, 27, msg));
    msg.term = 4;
    try t.expectError(error.CheckpointActivationChanged, validateAppend(a, intent, seal, fixture.entries[0..2], 21, msg));
}

test "managed checkpoint activation permits term conflicts only beyond the committed prefix" {
    const t = std.testing;
    const a = t.allocator;
    const intent = Fixture.intent;
    const seal = Fixture.seal;
    var fixture = try Fixture.init();
    defer fixture.deinit();
    const retained = &fixture.entries;
    var replacement = [_]raft.Entry{
        retained[0],
        retained[1],
        .{ .index = 23, .term = 7 },
        .{ .index = 24, .term = 7, .entry_type = .conf_change_v2, .data = retained[2].data },
    };
    const msg = Fixture.append(&replacement);
    const bad = error.CheckpointActivationChanged;
    try t.expectError(bad, validateAppend(a, intent, seal, retained, 23, msg));
    try t.expectError(bad, validateAppend(a, intent, seal, retained, 25, msg));
    var changed = try validateAppend(a, intent, seal, retained, 22, msg);
    defer changed.deinit();
    try t.expectEqual(@as(usize, 2), changed.count);
    try t.expectEqual(Seal{ .index = 24, .term = 7 }, changed.positions[1]);
    try t.expectEqual(changed.positions[1], changed.last);
    replacement[3].data = retained[4].data;
    try t.expectError(bad, validateAppend(a, intent, seal, retained, 22, msg));
    replacement[3].data = retained[2].data;
    replacement[2].term = 4;
    try t.expectError(bad, validateAppend(a, intent, seal, retained, 22, msg));
    replacement[2] = retained[2];
    replacement[2].data = retained[4].data;
    try t.expectError(bad, validateAppend(a, intent, seal, retained, 22, msg));
    replacement[2] = .{ .index = 24, .term = 7 };
    try t.expectError(bad, validateAppend(a, intent, seal, retained, 22, msg));
}
