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

//! Transactional handoff from current voter approvals to the retained
//! post-quantum checkpoint floor. Each approval is one bounded command.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const policy = @import("managed_checkpoint_policy.zig");
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const A = std.mem.Allocator;

pub const max_command_bytes = 32 * 1024;

pub const Start = struct {
    metadata_incarnation: [32]u8,
    data_group: u64,
    nonce: [32]u8,

    pub fn validate(self: Start) !void {
        const local = @import("antfly_local_sources");
        if (!local.metadata_incarnation.isValid(self.metadata_incarnation) or
            !local.common_group_ids.isDataGroupId(self.data_group) or
            std.mem.allEqual(u8, &self.nonce, 0))
            return error.InvalidCheckpointActivation;
    }
};

pub const StartResult = union(enum) {
    collecting: activation.Cut,
    active: policy.Activation,

    pub const max_wire_bytes = 1024;
};

pub const StartPlan = struct {
    result: StartResult,
    needs_proposal: bool = false,
};

/// The client nonce identifies a rollout, but each election needs a new
/// signed cut. Delayed reports and queued begin commands must never revert
/// an election within the same durable cohort.
pub fn planBegin(prior: ?activation.Cut, cut: activation.Cut) !StartPlan {
    _ = try cut.encode();
    if (prior) |saved| {
        if (std.meta.eql(saved, cut)) return .{ .result = .{ .collecting = saved } };
        if (saved.data_group == cut.data_group and std.meta.eql(saved.metadata_incarnation, cut.metadata_incarnation) and
            std.meta.eql(saved.cohort, cut.cohort) and
            (cut.leader_term < saved.leader_term or (cut.leader_term == saved.leader_term and cut.leader != saved.leader)))
            return error.CheckpointActivationChanged;
    }
    return .{ .result = .{ .collecting = cut }, .needs_proposal = true };
}

const LeaderObservation = @import("managed_replica_cohort.zig").LeaderObservation;

pub const Command = union(enum) {
    begin: activation.Cut,
    approve: struct {
        cut: activation.Cut,
        node: u64,
        proof: activation.Approval,
    },
    publish: activation.Cut,

    pub fn cut(self: Command) activation.Cut {
        return switch (self) {
            .begin, .publish => |value| value,
            .approve => |value| value.cut,
        };
    }
};

/// All values come from the committing metadata transaction. Approving
/// copies only one enrolled key. Publication needs the live ordered roster
/// so even restored votes are checked against independent enrollment.
pub const Current = struct {
    cluster: [32]u8,
    group: u64,
    cohort: [32]u8,
    catalog_revision: u64,
    commit_index: u64,
    voters: []const activation.Voter,
    approving_key: ?*const signing.PqPublicKey = null,
    publication_keys: []const signing.PqPublicKey = &.{},
};

pub fn prefix(buf: []u8, metadata_group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:managed-checkpoint-proof-rollout:", .{metadata_group});
}

fn intentKey(buf: []u8, metadata_group: u64, group: u64) ![]const u8 {
    const base = try prefix(buf, metadata_group);
    const ending = try std.fmt.bufPrint(buf[base.len..], "{x:0>16}:intent", .{group});
    return buf[0 .. base.len + ending.len];
}

pub fn readIntent(a: A, txn: anytype, metadata_group: u64, data_group: u64) !?activation.Cut {
    var buf: [112]u8 = undefined;
    const raw = (try optional(txn, try intentKey(&buf, metadata_group, data_group))) orelse return null;
    var parsed = try record_reader.parseFromSlice(activation.Cut, a, raw, .{});
    defer parsed.deinit();
    const cut = parsed.value;
    _ = try cut.encode();
    if (cut.data_group != data_group) return error.InvalidCheckpointActivation;
    return cut;
}

fn approvalPrefix(buf: []u8, metadata_group: u64, group: u64) ![]const u8 {
    const base = try prefix(buf, metadata_group);
    const ending = try std.fmt.bufPrint(buf[base.len..], "{x:0>16}:approval:", .{group});
    return buf[0 .. base.len + ending.len];
}

fn approvalKey(buf: []u8, metadata_group: u64, group: u64, node: u64) ![]const u8 {
    const base = try approvalPrefix(buf, metadata_group, group);
    const ending = try std.fmt.bufPrint(buf[base.len..], "{x:0>16}", .{node});
    return buf[0 .. base.len + ending.len];
}

/// The roster may have changed since the intent was written. Collect
/// compact node IDs before mutating the transaction or closing its cursor.
fn clearApprovals(a: A, txn: anytype, metadata_group: u64, group: u64) !void {
    var buf: [144]u8 = undefined;
    var nodes: std.ArrayList(u64) = .empty;
    defer nodes.deinit(a);
    {
        const scope = try approvalPrefix(&buf, metadata_group, group);
        var cursor = try txn.openForwardPrefixCursor(scope);
        defer cursor.close();
        var entry = try cursor.seekAtOrAfter(scope);
        while (entry) |row| : (entry = try cursor.next()) {
            if (!std.mem.startsWith(u8, row.key, scope)) break;
            if (!isRecordKey(row.key)) return error.InvalidCheckpointActivation;
            try nodes.append(a, try std.fmt.parseInt(u64, row.key[scope.len..], 16));
        }
    }
    for (nodes.items) |node| try txn.delete(try approvalKey(&buf, metadata_group, group, node));
}

/// Only canonical addresses may enter the command journal, including
/// deletions for a completed or replaced rollout.
pub fn isRecordKey(address: []const u8) bool {
    const head = "metadata:";
    if (!std.mem.startsWith(u8, address, head) or address.len < head.len + 16) return false;
    const metadata_group = std.fmt.parseInt(u64, address[head.len..][0..16], 16) catch return false;
    if (metadata_group == 0) return false;
    var buf: [144]u8 = undefined;
    const floor = policy.keyPrefix(&buf, metadata_group) catch return false;
    if (std.mem.startsWith(u8, address, floor))
        return (policy.dataGroupForKey(floor, address) catch return false) != null;
    const base = prefix(&buf, metadata_group) catch return false;
    if (!std.mem.startsWith(u8, address, base) or address.len < base.len + 16) return false;
    const tail = address[base.len..];
    const group = std.fmt.parseInt(u64, tail[0..16], 16) catch return false;
    if (!@import("antfly_local_sources").common_group_ids.isDataGroupId(group)) return false;
    if (std.mem.eql(u8, address, intentKey(&buf, metadata_group, group) catch return false)) return true;
    if (tail.len != 16 + ":approval:".len + 16) return false;
    const node = std.fmt.parseInt(u64, tail[tail.len - 16 ..], 16) catch return false;
    return node != 0 and std.mem.eql(u8, address, approvalKey(&buf, metadata_group, group, node) catch return false);
}

fn optional(txn: anytype, key: []const u8) !?[]const u8 {
    return txn.get(key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

/// This is a scheduling hint only. Restarted followers can retain their
/// node, root, cohort and term. Skip unchanged reporters during collection,
/// then reauthenticate every vote in the publication transaction.
pub fn nextVoter(txn: anytype, metadata_group: u64, cut: activation.Cut, voters: []const activation.Voter) !?u64 {
    var buf: [144]u8 = undefined;
    for (voters) |voter| {
        const raw = (try optional(txn, try approvalKey(&buf, metadata_group, cut.data_group, voter.node))) orelse return voter.node;
        const receipt = try decodeReceipt(raw);
        if (receipt.node != voter.node) return error.InvalidCheckpointActivation;
        if (!std.mem.eql(u8, &receipt.message, &try voter.message(cut))) return voter.node;
    }
    return null;
}

fn snapshotContains(rows: anytype, key: []const u8) !bool {
    if (comptime @hasDecl(@typeInfo(@TypeOf(rows)).pointer.child, "contains")) return rows.contains(key);
    return try optional(rows, key) != null;
}

pub const SnapshotRow = struct {
    group: u64,
    // A receipt inherits the cluster from the intent of its data group.
    intent_cluster: ?[32]u8,
};

/// Offline inspection and installation share key and payload validation.
/// Each caller checks cross-row dependencies in its own store.
pub fn decodeSnapshotRow(a: A, metadata_group: u64, row_key: []const u8, value: []const u8) !SnapshotRow {
    if (!isRecordKey(row_key)) return error.InvalidCheckpointActivation;
    var key_buf: [144]u8 = undefined;
    const row_prefix = try prefix(&key_buf, metadata_group);
    if (!std.mem.startsWith(u8, row_key, row_prefix)) return error.InvalidCheckpointActivation;
    const tail = row_key[row_prefix.len..];
    if (tail.len < 16) return error.InvalidCheckpointActivation;
    const group = std.fmt.parseInt(u64, tail[0..16], 16) catch return error.InvalidCheckpointActivation;
    const intent = try intentKey(&key_buf, metadata_group, group);
    if (!std.mem.eql(u8, row_key, intent)) {
        const receipt = try decodeReceipt(value);
        if (receipt.node == 0) return error.InvalidCheckpointActivation;
        if (!std.mem.eql(u8, row_key, try approvalKey(&key_buf, metadata_group, group, receipt.node)))
            return error.InvalidCheckpointActivation;
        return .{ .group = group, .intent_cluster = null };
    }

    var parsed = try record_reader.parseFromSlice(activation.Cut, a, value, .{});
    defer parsed.deinit();
    const cut = parsed.value;
    _ = try cut.encode();
    if (cut.data_group != group) return error.InvalidCheckpointActivation;
    return .{ .group = group, .intent_cluster = cut.metadata_incarnation };
}

/// Restores may retain an intent invalidated by later catalog work. Its
/// records must still be canonical, belong to this cluster and agree on the
/// group. A committed proof floor and pending rollout cannot coexist.
pub fn validateSnapshotRow(a: A, metadata_group: u64, cluster: [32]u8, row_key: []const u8, value: []const u8, rows: anytype) !void {
    const decoded = try decodeSnapshotRow(a, metadata_group, row_key, value);
    var key_buf: [144]u8 = undefined;
    if (decoded.intent_cluster) |owner| {
        if (!std.meta.eql(owner, cluster) or try snapshotContains(rows, try policy.key(&key_buf, metadata_group, decoded.group)))
            return error.InvalidCheckpointActivation;
    } else if (!try snapshotContains(rows, try intentKey(&key_buf, metadata_group, decoded.group))) {
        return error.InvalidCheckpointActivation;
    }
}

fn deleteIfPresent(txn: anytype, key: []const u8) !void {
    txn.delete(key) catch |err| switch (err) {
        error.NotFound => {},
        else => return err,
    };
}

// Keep one bounded record per voter. The digest is only a restart hint,
// never a substitute for the signatures. No verifier is accepted from disk.
const hint_size = 8 + 48;
const receipt_size = hint_size + activation.Approval.encoded_size;

fn encodeReceipt(receipt: activation.Verified, approval: *const activation.Approval) [receipt_size]u8 {
    var bytes: [receipt_size]u8 = undefined;
    std.mem.writeInt(u64, bytes[0..8], receipt.node, .big);
    bytes[8..hint_size].* = receipt.message;
    bytes[hint_size..].* = approval.encode();
    return bytes;
}

const StoredReceipt = struct {
    node: u64,
    message: [48]u8,
    /// Borrowed until the next metadata read.
    approval: []const u8,

    fn verify(self: StoredReceipt, cut: activation.Cut, voter: activation.Voter, public: *const signing.PqPublicKey) !activation.Verified {
        if (self.node != voter.node or !std.mem.eql(u8, &self.message, &try voter.message(cut)))
            return error.InvalidCheckpointActivation;
        const proof = try activation.Approval.decode(self.approval);
        return activation.verify(cut, voter, public, &proof);
    }
};

fn decodeReceipt(bytes: []const u8) !StoredReceipt {
    if (bytes.len != receipt_size) return error.InvalidCheckpointActivation;
    return .{
        .node = std.mem.readInt(u64, bytes[0..8], .big),
        .message = bytes[8..hint_size].*,
        .approval = bytes[hint_size..],
    };
}

fn checkedRoster(current: Current, cut: activation.Cut) !void {
    if (cut.data_group != current.group or !std.mem.eql(u8, &cut.metadata_incarnation, &current.cluster) or
        !std.mem.eql(u8, &cut.cohort, &current.cohort) or cut.catalog_revision != current.catalog_revision)
        return error.CheckpointActivationChanged;
    var previous: u64 = 0;
    var leader = false;
    for (current.voters) |voter| {
        if (voter.node <= previous) return error.InvalidCheckpointActivation;
        previous = voter.node;
        leader = leader or voter.node == cut.leader;
        _ = try voter.message(cut);
    }
    if (!leader) return error.InvalidCheckpointActivation;
}

/// Execute inside one owner transaction. All expected admission failures are
/// detected before writes, and I/O failures abort the enclosing transaction.
pub fn apply(a: A, txn: anytype, metadata_group: u64, current: Current, command: Command, observe: bool) !void {
    const cut = command.cut();
    try checkedRoster(current, cut);
    const scope: policy.Scope = .{ .metadata_incarnation = current.cluster, .data_group = current.group };
    var floor_buf: [112]u8 = undefined;
    const floor_key = try policy.key(&floor_buf, metadata_group, current.group);
    if (try policy.readActivation(scope, try optional(txn, floor_key))) |retained| {
        if (command == .publish and std.mem.eql(u8, &retained.cohort, &cut.cohort)) return;
        return error.CheckpointPolicyAlreadyActivated;
    }
    if (observe and command == .publish) return error.MetadataMutationOutcomeUnknown;
    var intent_buf: [112]u8 = undefined;
    const intent = try intentKey(&intent_buf, metadata_group, current.group);
    const prior = try readIntent(a, txn, metadata_group, current.group);
    const same_intent = if (prior) |saved| std.meta.eql(saved, cut) else false;

    var approval_buf: [144]u8 = undefined;
    switch (command) {
        .begin => {
            if (!(try planBegin(prior, cut)).needs_proposal) return;
            if (observe) return error.MetadataMutationOutcomeUnknown;
            const encoded = try std.json.Stringify.valueAlloc(a, cut, .{});
            defer a.free(encoded);
            // A replacement cut must acquire every approval anew.
            try clearApprovals(a, txn, metadata_group, current.group);
            try txn.put(intent, encoded);
        },
        .approve => |vote| {
            if (!same_intent) return error.CheckpointActivationChanged;
            const voter = for (current.voters) |voter| {
                if (voter.node == vote.node) break voter;
            } else return error.InvalidCheckpointActivation;
            const key = try approvalKey(&approval_buf, metadata_group, current.group, voter.node);
            const public = current.approving_key orelse return error.InvalidCheckpointVerifier;
            const receipt = encodeReceipt(try activation.verify(cut, voter, public, &vote.proof), &vote.proof);
            if (try optional(txn, key)) |stored| {
                if (std.mem.eql(u8, stored, &receipt)) return;
                // A verified signature for the current identity supersedes
                // the pre-restart receipt. Never repair a foreign record.
                const previous = try decodeReceipt(stored);
                if (previous.node != voter.node) return error.InvalidCheckpointActivation;
                // A retry may have a different valid signature for the same
                // cut. Preserve the original once its proof is rechecked.
                if (std.mem.eql(u8, &previous.message, receipt[8..hint_size])) {
                    if (previous.verify(cut, voter, public)) |_| return else |err| switch (err) {
                        error.SignatureVerificationFailed => {},
                        else => return err,
                    }
                }
            }
            if (observe) return error.MetadataMutationOutcomeUnknown;
            try txn.put(key, &receipt);
        },
        .publish => {
            if (!same_intent or current.commit_index <= cut.catalog_revision) return error.CheckpointActivationChanged;
            if (current.publication_keys.len != current.voters.len) return error.InvalidCheckpointVerifier;
            const verified = try a.alloc(activation.Verified, current.voters.len);
            defer a.free(verified);
            for (current.voters, current.publication_keys, verified) |voter, *key_pin, *receipt| {
                const key = try approvalKey(&approval_buf, metadata_group, current.group, voter.node);
                const stored = try decodeReceipt((try optional(txn, key)) orelse return error.IncompleteCheckpointActivation);
                receipt.* = try stored.verify(cut, voter, key_pin);
            }
            try activation.requireAll(cut, current.voters, verified);
            const record: policy.Activation = .{ .scope = scope, .revision = current.commit_index, .cohort = current.cohort };
            const encoded = try record.encode();
            try clearApprovals(a, txn, metadata_group, current.group);
            try txn.put(floor_key, &encoded);
            try deleteIfPresent(txn, intent);
        },
    }
}

test "checkpoint policy activation persists each verified vote until every current voter approves" {
    const t = std.testing;
    const a = t.allocator;
    const Memory = struct {
        rows: std.StringHashMapUnmanaged([]const u8) = .empty,
        fn deinit(self: *@This()) void {
            var it = self.rows.iterator();
            while (it.next()) |row| {
                t.allocator.free(row.key_ptr.*);
                t.allocator.free(row.value_ptr.*);
            }
            self.rows.deinit(t.allocator);
        }
        const Cursor = struct {
            it: std.StringHashMapUnmanaged([]const u8).Iterator,
            scope: []const u8,
            const Row = struct { key: []const u8, value: []const u8 };
            pub fn close(_: *Cursor) void {}
            pub fn seekAtOrAfter(self: *Cursor, start: []const u8) !?Row {
                try t.expectEqualStrings(self.scope, start);
                return self.next();
            }
            pub fn next(self: *Cursor) !?Row {
                while (self.it.next()) |entry| {
                    if (std.mem.startsWith(u8, entry.key_ptr.*, self.scope))
                        return .{ .key = entry.key_ptr.*, .value = entry.value_ptr.* };
                }
                return null;
            }
        };
        pub fn openForwardPrefixCursor(self: *@This(), scope: []const u8) !Cursor {
            return .{ .it = self.rows.iterator(), .scope = scope };
        }
        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            return self.rows.get(key) orelse error.NotFound;
        }
        pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            const bytes = try t.allocator.dupe(u8, value);
            errdefer t.allocator.free(bytes);
            const owned = try t.allocator.dupe(u8, key);
            errdefer t.allocator.free(owned);
            const old = try self.rows.fetchPut(t.allocator, owned, bytes);
            if (old) |entry| {
                t.allocator.free(owned);
                t.allocator.free(entry.value);
            }
        }
        pub fn delete(self: *@This(), key: []const u8) anyerror!void {
            const row = self.rows.fetchRemove(key) orelse return error.NotFound;
            t.allocator.free(row.key);
            t.allocator.free(row.value);
        }
    };
    var memory: Memory = .{};
    defer memory.deinit();
    const cut: activation.Cut = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .data_group = 37,
        .catalog_revision = 42,
        .leader = 1,
        .leader_term = 3,
        .cohort = @splat(5),
        .nonce = @splat(6),
    };
    var previous = cut;
    previous.leader = 2;
    previous.leader_term -= 1;
    var previous_vote: activation.Approval = undefined;
    var voters: [3]activation.Voter = undefined;
    var public: [3]signing.PqPublicKey = undefined;
    var approvals: [3]activation.Approval = undefined;
    for (&voters, &public, &approvals, 1..) |*voter, *key, *approval, i| {
        const node: u8 = @intCast(i);
        const ed = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(node));
        const pq = try signing.MLDSA87.KeyPair.generateDeterministic(@splat(node + 3));
        key.* = pq.public_key.toBytes();
        voter.* = .{ .node = node, .store = node + 10, .physical_root = node + 20, .reporter = node + 30, .classical_key = ed.public_key.toBytes(), .pq_key_id = signing.pqKeyId(key) };
        const message = try voter.message(cut);
        approval.* = .{ .classical = (try ed.sign(&message, null)).toBytes(), .pq = (try pq.signWithContext(&message, null, activation.context)).toBytes() };
        if (node == previous.leader) {
            const old = try voter.message(previous);
            previous_vote = .{ .classical = (try ed.sign(&old, null)).toBytes(), .pq = (try pq.signWithContext(&old, null, activation.context)).toBytes() };
        }
    }
    var current: Current = .{ .cluster = cut.metadata_incarnation, .group = cut.data_group, .cohort = cut.cohort, .catalog_revision = cut.catalog_revision, .commit_index = 51, .voters = &voters };
    try t.expectError(error.MetadataMutationOutcomeUnknown, apply(a, &memory, 1, current, .{ .begin = cut }, true));
    // A data election changes neither the client nonce nor the catalog.
    // Retry must retire old votes and refuse delayed begin commands.
    current.approving_key = &public[1];
    const old_vote: Command = .{ .approve = .{ .cut = previous, .node = previous.leader, .proof = previous_vote } };
    try apply(a, &memory, 1, current, .{ .begin = previous }, false);
    try apply(a, &memory, 1, current, old_vote, false);
    try t.expect((try planBegin(previous, cut)).needs_proposal);
    try apply(a, &memory, 1, current, .{ .begin = cut }, false);
    try t.expectEqual(@as(usize, 1), memory.rows.count());
    try t.expect(!(try planBegin(cut, cut)).needs_proposal);
    try t.expectError(error.CheckpointActivationChanged, apply(a, &memory, 1, current, old_vote, false));
    try t.expectError(error.CheckpointActivationChanged, apply(a, &memory, 1, current, .{ .begin = previous }, false));
    previous.nonce = @splat(7);
    try t.expectError(error.CheckpointActivationChanged, planBegin(cut, previous));
    previous.leader_term = cut.leader_term;
    try t.expectError(error.CheckpointActivationChanged, planBegin(cut, previous));
    try t.expectEqual(cut, (try readIntent(a, &memory, 1, cut.data_group)).?);
    try t.expectEqual(@as(?u64, voters[0].node), try nextVoter(&memory, 1, cut, &voters));
    try apply(a, &memory, 1, current, .{ .begin = cut }, true);
    try t.expectError(error.InvalidCheckpointVerifier, apply(a, &memory, 1, current, .{ .publish = cut }, false));
    current.publication_keys = &public;
    try t.expectError(error.IncompleteCheckpointActivation, apply(a, &memory, 1, current, .{ .publish = cut }, false));
    // Voter three approves and then leaves. Replacing the cut must remove
    // that approval even though the new roster cannot enumerate its key.
    current.approving_key = &public[2];
    try apply(a, &memory, 1, current, .{ .approve = .{ .cut = cut, .node = voters[2].node, .proof = approvals[2] } }, false);
    var other_buf: [144]u8 = undefined;
    const other = try approvalKey(&other_buf, 1, cut.data_group + 1, voters[2].node);
    try memory.put(other, "unrelated");
    var replacement = cut;
    replacement.nonce = @splat(8);
    replacement.cohort = @splat(9);
    var reduced = current;
    reduced.voters = voters[0..2];
    reduced.cohort = replacement.cohort;
    try apply(a, &memory, 1, reduced, .{ .begin = replacement }, false);
    try t.expectEqualStrings("unrelated", try memory.get(other));
    try memory.delete(other);
    try t.expectEqual(@as(usize, 1), memory.rows.count());
    try apply(a, &memory, 1, current, .{ .begin = cut }, false);
    for (voters, &public, approvals) |voter, *key, signed| {
        current.approving_key = key;
        const command: Command = .{ .approve = .{ .cut = cut, .node = voter.node, .proof = signed } };
        try apply(a, &memory, 1, current, command, false);
        try apply(a, &memory, 1, current, command, true);
    }
    try t.expectEqual(@as(?u64, null), try nextVoter(&memory, 1, cut, &voters));
    var keys = memory.rows.iterator();
    while (keys.next()) |entry| {
        try t.expect(isRecordKey(entry.key_ptr.*));
        try validateSnapshotRow(a, 1, cut.metadata_incarnation, entry.key_ptr.*, entry.value_ptr.*, &memory.rows);
    }
    var snapshot_key_buf: [144]u8 = undefined;
    const intent_key = try intentKey(&snapshot_key_buf, 1, cut.data_group);
    const intent = try a.dupe(u8, try memory.get(intent_key));
    defer a.free(intent);
    try t.expectError(error.InvalidCheckpointActivation, validateSnapshotRow(a, 1, @splat(19), intent_key, intent, &memory.rows));
    const saved_receipt = try memory.get(try approvalKey(&snapshot_key_buf, 1, cut.data_group, voters[0].node));
    const foreign_key = try approvalKey(&snapshot_key_buf, 1, cut.data_group, voters[1].node);
    try t.expectError(error.InvalidCheckpointActivation, validateSnapshotRow(a, 1, cut.metadata_incarnation, foreign_key, saved_receipt, &memory.rows));
    voters[1].reporter += 1;
    try t.expectError(error.InvalidCheckpointActivation, apply(a, &memory, 1, current, .{ .publish = cut }, false));
    try t.expectEqual(@as(?u64, voters[1].node), try nextVoter(&memory, 1, cut, &voters));
    current.approving_key = &public[1];
    const stale: Command = .{ .approve = .{ .cut = cut, .node = voters[1].node, .proof = approvals[1] } };
    try t.expectError(error.SignatureVerificationFailed, apply(a, &memory, 1, current, stale, false));
    const fresh = try voters[1].message(cut);
    const ed2 = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(2));
    const pq2 = try signing.MLDSA87.KeyPair.generateDeterministic(@splat(5));
    var renewed = stale;
    renewed.approve.proof.classical = (try ed2.sign(&fresh, null)).toBytes();
    try t.expectError(error.SignatureVerificationFailed, apply(a, &memory, 1, current, renewed, false));
    renewed.approve.proof.pq = (try pq2.signWithContext(&fresh, null, activation.context)).toBytes();
    try t.expectError(error.MetadataMutationOutcomeUnknown, apply(a, &memory, 1, current, renewed, true));
    try t.expectEqual(@as(?u64, voters[1].node), try nextVoter(&memory, 1, cut, &voters));
    try apply(a, &memory, 1, current, renewed, false);
    try apply(a, &memory, 1, current, renewed, true);
    try t.expectError(error.SignatureVerificationFailed, apply(a, &memory, 1, current, stale, false));
    try t.expectEqual(@as(?u64, null), try nextVoter(&memory, 1, cut, &voters));
    // A pending record can have a current scheduling hint and classical
    // vote but a PQ approval from before the reporter restart. Publication
    // must recheck every vote. An observation may never repair it.
    const prior_key = try approvalKey(&snapshot_key_buf, 1, cut.data_group, voters[1].node);
    var prior = renewed.approve.proof;
    prior.pq = approvals[1].pq;
    const mixed = encodeReceipt(.{ .node = voters[1].node, .message = fresh }, &prior);
    try memory.put(prior_key, &mixed);
    try t.expectEqual(@as(?u64, null), try nextVoter(&memory, 1, cut, &voters));
    try t.expectError(error.SignatureVerificationFailed, apply(a, &memory, 1, current, .{ .publish = cut }, false));
    try t.expectError(error.MetadataMutationOutcomeUnknown, apply(a, &memory, 1, current, renewed, true));
    try apply(a, &memory, 1, current, renewed, false);
    // A restored pending rollout can also contain a stale receipt.
    const removed_key = try approvalKey(&snapshot_key_buf, 1, cut.data_group, 99);
    const removed = encodeReceipt(.{ .node = 99, .message = @splat(3) }, &previous_vote);
    try memory.put(removed_key, &removed);
    try apply(a, &memory, 1, current, .{ .publish = cut }, false);
    try apply(a, &memory, 1, current, .{ .publish = cut }, true);
    try t.expectError(error.CheckpointPolicyAlreadyActivated, apply(a, &memory, 1, current, .{ .begin = cut }, false));

    var buf: [112]u8 = undefined;
    const floor = try memory.get(try policy.key(&buf, 1, current.group));
    const decoded = try policy.Activation.decode(floor);
    try t.expectEqual(current.commit_index, decoded.revision);
    try t.expectEqual(@as(usize, 1), memory.rows.count());
    const restored_intent_key = try intentKey(&snapshot_key_buf, 1, cut.data_group);
    try t.expectError(error.InvalidCheckpointActivation, validateSnapshotRow(a, 1, cut.metadata_incarnation, restored_intent_key, intent, &memory.rows));
    try t.expectEqual(@as(?activation.Cut, null), try readIntent(a, &memory, 1, cut.data_group));
    try t.expectError(error.CheckpointProofDowngrade, policy.requireRetained(decoded.scope, floor, null, current.commit_index + 1));
}

test "managed checkpoint rollout requires one leader at the greatest reported term" {
    const t = std.testing;
    var observed: LeaderObservation = .{};
    observed.observe(7, 10);
    observed.observe(8, null);
    observed.observe(7, 10);
    try t.expectError(error.ReadUnavailable, observed.requireLeader());
    observed.observe(8, 12);
    observed.observe(8, 12);
    try t.expectEqual(@as(u64, 12), try observed.requireLeader());
    observed.observe(8, 13);
    try t.expectError(error.CheckpointActivationChanged, observed.requireLeader());
    observed.observe(9, 13);
    try t.expectEqual(@as(u64, 13), try observed.requireLeader());
}

test "managed checkpoint activation clears departed voter receipts across cold reopen" {
    const DocStore = @import("antfly_local_sources").storage_docstore.DocStore;
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/approval-replacement", .{tmp.sub_path}, 0);
    defer a.free(path);
    var buf: [144]u8 = undefined;
    {
        var store = try DocStore.open(a, path.ptr, .{});
        defer store.close();
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        for ([_]u64{ 1, 4, 57 }) |node| {
            // Prefix cleanup must remove even unusable receipts from a
            // departed cohort. It cannot require an active enrollment.
            const unusable: activation.Approval = .{ .classical = @splat(0), .pq = @splat(0) };
            const receipt = encodeReceipt(.{ .node = node, .message = @splat(5) }, &unusable);
            try txn.put(try approvalKey(&buf, 1, 37, node), &receipt);
            try txn.put(try approvalKey(&buf, 1, 38, node), &receipt);
            try txn.put(try approvalKey(&buf, 2, 37, node), &receipt);
        }
        try txn.commit();
        try store.sync(true);
    }
    {
        var store = try DocStore.open(a, path.ptr, .{});
        defer store.close();
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try clearApprovals(a, &txn, 1, 37);
        try txn.commit();
        try store.sync(true);
    }
    var store = try DocStore.open(a, path.ptr, .{});
    defer store.close();
    var read = try store.beginReadTxn();
    defer read.abort();
    try t.expectEqual(@as(u64, 0), try read.countPrefix(try approvalPrefix(&buf, 1, 37)));
    try t.expectEqual(@as(u64, 3), try read.countPrefix(try approvalPrefix(&buf, 1, 38)));
    try t.expectEqual(@as(u64, 3), try read.countPrefix(try approvalPrefix(&buf, 2, 37)));
}

test "managed checkpoint activation reapproves a replacement cohort across cold reopen" {
    // Simulate two successive committed membership cuts at the metadata
    // transaction boundary. Cohort admission itself is a separate protocol.
    const DocStore = @import("antfly_local_sources").storage_docstore.DocStore;
    const t = std.testing;
    const a = t.allocator;
    const Fixture = struct {
        fn vote(node: u8, cut: activation.Cut, voter: *activation.Voter, public: *signing.PqPublicKey) !Command {
            const ed = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(node));
            const pq = try signing.MLDSA87.KeyPair.generateDeterministic(@splat(node + 10));
            public.* = pq.public_key.toBytes();
            voter.* = .{ .node = node, .store = node + 10, .physical_root = node + 20, .reporter = node + 30, .classical_key = ed.public_key.toBytes(), .pq_key_id = signing.pqKeyId(public) };
            const message = try voter.message(cut);
            return .{ .approve = .{ .cut = cut, .node = node, .proof = .{
                .classical = (try ed.sign(&message, null)).toBytes(),
                .pq = (try pq.signWithContext(&message, null, activation.context)).toBytes(),
            } } };
        }

        fn commit(store: anytype, current: *Current, command: Command) !void {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            current.commit_index += 1;
            try apply(t.allocator, &txn, 1, current.*, command, false);
            try txn.commit();
        }
    };
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/checkpoint-cohort", .{tmp.sub_path}, 0);
    defer a.free(path);
    const original: activation.Cut = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .data_group = 37,
        .catalog_revision = 42,
        .leader = 3,
        .leader_term = 5,
        .cohort = @splat(5),
        .nonce = @splat(6),
    };
    var replacement = original;
    replacement.cohort = @splat(7);
    replacement.catalog_revision = 46;
    replacement.leader = 2;
    replacement.leader_term += 1;
    var voters: [4]activation.Voter = undefined;
    var public: [4]signing.PqPublicKey = undefined;
    const survivor = try Fixture.vote(1, original, &voters[0], &public[0]);
    const leader = try Fixture.vote(2, replacement, &voters[1], &public[1]);
    const departed = try Fixture.vote(3, original, &voters[2], &public[2]);
    const incoming = try Fixture.vote(4, replacement, &voters[3], &public[3]);
    var current: Current = .{
        .cluster = original.metadata_incarnation,
        .group = original.data_group,
        .cohort = original.cohort,
        .catalog_revision = original.catalog_revision,
        .commit_index = original.catalog_revision,
        .voters = voters[0..3],
    };
    var buf: [144]u8 = undefined;
    const approvals = try approvalPrefix(&buf, 1, current.group);
    var floor_buf: [112]u8 = undefined;
    const floor_key = try policy.key(&floor_buf, 1, current.group);
    {
        var store = try DocStore.open(a, path.ptr, .{});
        defer store.close();
        try Fixture.commit(&store, &current, .{ .begin = original });
        current.approving_key = &public[0];
        try Fixture.commit(&store, &current, survivor);
        current.approving_key = &public[2];
        try Fixture.commit(&store, &current, departed);
        try store.sync(true);
    }
    const successor = [_]activation.Voter{ voters[0], voters[1], voters[3] };
    const successor_keys = [_]signing.PqPublicKey{ public[0], public[1], public[3] };
    {
        var store = try DocStore.open(a, path.ptr, .{});
        defer store.close();
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            try t.expectEqual(original, (try readIntent(a, &read, 1, current.group)).?);
            try t.expectEqual(@as(u64, 2), try read.countPrefix(approvals));
            try t.expectEqual(@as(?u64, 2), try nextVoter(&read, 1, original, current.voters));
            try t.expectError(error.NotFound, read.get(floor_key));
        }
        current.voters = &successor;
        current.publication_keys = &successor_keys;
        current.catalog_revision = replacement.catalog_revision;
        current.commit_index = replacement.catalog_revision;
        current.cohort = replacement.cohort;
        try Fixture.commit(&store, &current, .{ .begin = replacement });
        try t.expectError(error.CheckpointActivationChanged, Fixture.commit(&store, &current, departed));
        var retired = departed;
        retired.approve.cut = replacement;
        try t.expectError(error.InvalidCheckpointActivation, Fixture.commit(&store, &current, retired));
        current.approving_key = &public[0];
        var replay = survivor;
        replay.approve.cut = replacement;
        try t.expectError(error.SignatureVerificationFailed, Fixture.commit(&store, &current, replay));
        current.approving_key = &public[1];
        try Fixture.commit(&store, &current, leader);
        try store.sync(true);
    }
    {
        var store = try DocStore.open(a, path.ptr, .{});
        defer store.close();
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            try t.expectEqual(replacement, (try readIntent(a, &read, 1, current.group)).?);
            try t.expectEqual(@as(u64, 1), try read.countPrefix(approvals));
            try t.expectEqual(@as(?u64, 1), try nextVoter(&read, 1, replacement, current.voters));
            try t.expectError(error.NotFound, read.get(floor_key));
        }
        current.approving_key = &public[0];
        const renewed = try Fixture.vote(1, replacement, &voters[0], &public[0]);
        try Fixture.commit(&store, &current, renewed);
        try t.expectError(error.IncompleteCheckpointActivation, Fixture.commit(&store, &current, .{ .publish = replacement }));
        current.approving_key = &public[2];
        try t.expectError(error.InvalidCheckpointVerifier, Fixture.commit(&store, &current, incoming));
        current.approving_key = &public[3];
        try Fixture.commit(&store, &current, incoming);
        current.publication_keys = public[0..3];
        try t.expectError(error.InvalidCheckpointVerifier, Fixture.commit(&store, &current, .{ .publish = replacement }));
        current.publication_keys = &successor_keys;
        try Fixture.commit(&store, &current, .{ .publish = replacement });
        try store.sync(true);
    }
    const published_revision = current.commit_index;
    var store = try DocStore.open(a, path.ptr, .{});
    defer store.close();
    try t.expectError(error.CheckpointActivationChanged, Fixture.commit(&store, &current, .{ .publish = original }));
    try Fixture.commit(&store, &current, .{ .publish = replacement });
    var read = try store.beginReadTxn();
    defer read.abort();
    try t.expectEqual(@as(u64, 0), try read.countPrefix(approvals));
    try t.expectEqual(@as(?activation.Cut, null), try readIntent(a, &read, 1, current.group));
    const scope: policy.Scope = .{ .metadata_incarnation = current.cluster, .data_group = current.group };
    const retained = (try policy.readActivation(scope, try read.get(floor_key))).?;
    try t.expectEqual(published_revision, retained.revision);
    try t.expectEqualDeep(replacement.cohort, retained.cohort);
}
