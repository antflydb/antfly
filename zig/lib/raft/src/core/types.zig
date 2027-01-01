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

pub const Allocator = std.mem.Allocator;

pub const NodeId = u64;
pub const GroupId = u64;
pub const Term = u64;
pub const Index = u64;

pub const StateRole = enum {
    follower,
    pre_candidate,
    candidate,
    leader,
};

pub const VoteResult = enum {
    pending,
    won,
    lost,
};

pub const ReadOnlyOption = enum {
    safe,
    lease_based,
};

pub const EntryType = enum {
    normal,
    conf_change,
    conf_change_v2,
};

pub const ConfChangeType = enum(u8) {
    add_node = 1,
    remove_node = 2,
    add_learner_node = 3,
};

pub const ConfChangeTransition = enum(u8) {
    auto = 0,
    joint_explicit = 1,
    joint_implicit = 2,
};

pub const ConfChange = struct {
    change_type: ConfChangeType,
    node_id: NodeId,

    pub fn encode(self: ConfChange, alloc: Allocator) ![]u8 {
        const out = try alloc.alloc(u8, 9);
        out[0] = @backingInt(self.change_type);
        std.mem.writeInt(u64, out[1..9], self.node_id, .little);
        return out;
    }

    pub fn decode(data: []const u8) !ConfChange {
        if (data.len != 9) return error.InvalidConfChangeEncoding;
        const change_tag = switch (data[0]) {
            @backingInt(ConfChangeType.add_node) => ConfChangeType.add_node,
            @backingInt(ConfChangeType.remove_node) => ConfChangeType.remove_node,
            @backingInt(ConfChangeType.add_learner_node) => ConfChangeType.add_learner_node,
            else => return error.InvalidConfChangeEncoding,
        };
        return .{
            .change_type = change_tag,
            .node_id = std.mem.readInt(u64, data[1..9], .little),
        };
    }
};

pub const ConfChangeSingle = struct {
    change_type: ConfChangeType,
    node_id: NodeId,
};

pub const ConfChangeV2 = struct {
    transition: ConfChangeTransition = .auto,
    changes: []ConfChangeSingle = &.{},
    context: []u8 = &.{},

    pub fn clone(self: ConfChangeV2, alloc: Allocator) !ConfChangeV2 {
        return .{
            .transition = self.transition,
            .changes = try alloc.dupe(ConfChangeSingle, self.changes),
            .context = try alloc.dupe(u8, self.context),
        };
    }

    pub fn deinit(self: *ConfChangeV2, alloc: Allocator) void {
        if (self.changes.len > 0) alloc.free(self.changes);
        if (self.context.len > 0) alloc.free(self.context);
        self.* = undefined;
    }

    pub fn encode(self: ConfChangeV2, alloc: Allocator) ![]u8 {
        const header_len: usize = 1 + 1 + 4;
        const changes_len: usize = self.changes.len * (1 + 8);
        const context_len: usize = 4 + self.context.len;
        const out = try alloc.alloc(u8, header_len + changes_len + context_len);

        out[0] = 2;
        out[1] = @backingInt(self.transition);
        std.mem.writeInt(u32, out[2..6], @intCast(self.changes.len), .little);

        var cursor: usize = 6;
        for (self.changes) |change| {
            out[cursor] = @backingInt(change.change_type);
            cursor += 1;
            writeIntAt(u64, out, cursor, change.node_id);
            cursor += 8;
        }

        writeIntAt(u32, out, cursor, @intCast(self.context.len));
        cursor += 4;
        @memcpy(out[cursor .. cursor + self.context.len], self.context);
        return out;
    }

    // Admission runs under the Raft lock. Validate the same wire frame as
    // decode without allocating changes or copying the opaque context.
    const Frame = struct {
        transition: ConfChangeTransition,
        changes: []const u8,
        context: []const u8,
    };

    fn frame(data: []const u8) !Frame {
        if (data.len < 10) return error.InvalidConfChangeEncoding;
        if (data[0] != 2) return error.InvalidConfChangeEncoding;

        const transition = switch (data[1]) {
            @backingInt(ConfChangeTransition.auto) => ConfChangeTransition.auto,
            @backingInt(ConfChangeTransition.joint_explicit) => ConfChangeTransition.joint_explicit,
            @backingInt(ConfChangeTransition.joint_implicit) => ConfChangeTransition.joint_implicit,
            else => return error.InvalidConfChangeEncoding,
        };

        const change_count: usize = std.mem.readInt(u32, data[2..6], .little);
        if (change_count > (data.len - 10) / 9) return error.InvalidConfChangeEncoding;
        const end = 6 + change_count * 9;
        const context_len = readIntAt(u32, data, end);
        if (data.len - (end + 4) != context_len) return error.InvalidConfChangeEncoding;
        return .{ .transition = transition, .changes = data[6..end], .context = data[end + 4 ..] };
    }

    pub fn removalsOnly(data: []const u8) bool {
        const view = frame(data) catch return false;
        if (view.changes.len == 0) return view.transition == .auto;
        var offset: usize = 0;
        while (offset < view.changes.len) : (offset += 9) {
            const bytes = view.changes[offset..][0..9];
            const change = ConfChange.decode(bytes) catch return false;
            if (change.change_type != .remove_node) return false;
        }
        return true;
    }

    pub fn decode(data: []const u8, alloc: Allocator) !ConfChangeV2 {
        const view = try frame(data);
        const changes = try alloc.alloc(ConfChangeSingle, view.changes.len / 9);
        errdefer alloc.free(changes);
        for (changes, 0..) |*change, i| {
            const item = try ConfChange.decode(view.changes[i * 9 ..][0..9]);
            change.* = .{ .change_type = item.change_type, .node_id = item.node_id };
        }
        return .{
            .transition = view.transition,
            .changes = changes,
            .context = try alloc.dupe(u8, view.context),
        };
    }
};

pub const Entry = struct {
    term: Term = 0,
    index: Index = 0,
    entry_type: EntryType = .normal,
    data: []u8 = &.{},

    pub fn clone(self: Entry, alloc: Allocator) !Entry {
        return .{
            .term = self.term,
            .index = self.index,
            .entry_type = self.entry_type,
            .data = try alloc.dupe(u8, self.data),
        };
    }

    pub fn deinit(self: *Entry, alloc: Allocator) void {
        if (self.data.len > 0) alloc.free(self.data);
        self.* = undefined;
    }
};

pub fn entryApproxEncodedSize(entry: Entry) usize {
    // Approximate enough for batching semantics: fixed metadata plus payload.
    return 18 + entry.data.len;
}

pub fn entriesApproxEncodedSize(entries: []const Entry) usize {
    var total: usize = 0;
    for (entries) |entry| total += entryApproxEncodedSize(entry);
    return total;
}

fn isEmptyAutoLeaveConfChangeV2Payload(data: []const u8) bool {
    const encoded = [_]u8{ 2, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    return std.mem.eql(u8, data, &encoded);
}

pub fn entryPayloadSize(entry: Entry) usize {
    return payloadSizeForEntry(entry.entry_type, entry.data);
}

pub fn payloadSizeForEntry(entry_type: EntryType, data: []const u8) usize {
    return switch (entry_type) {
        .conf_change_v2 => if (isEmptyAutoLeaveConfChangeV2Payload(data)) 0 else data.len,
        else => data.len,
    };
}

pub fn entriesPayloadSize(entries: []const Entry) usize {
    var total: usize = 0;
    for (entries) |entry| total += entryPayloadSize(entry);
    return total;
}

pub fn limitEntriesByBytes(entries: []const Entry, max_bytes: usize) []const Entry {
    if (entries.len == 0) return entries;

    var size = entryApproxEncodedSize(entries[0]);
    var limit: usize = 1;
    while (limit < entries.len) : (limit += 1) {
        size += entryApproxEncodedSize(entries[limit]);
        if (size > max_bytes) return entries[0..limit];
    }
    return entries;
}

pub const HardState = struct {
    current_term: Term = 0,
    voted_for: ?NodeId = null,
    commit_index: Index = 0,

    pub fn eql(a: HardState, b: HardState) bool {
        return a.current_term == b.current_term and
            a.voted_for == b.voted_for and
            a.commit_index == b.commit_index;
    }
};

pub const SoftState = struct {
    leader_id: ?NodeId = null,
    role: StateRole = .follower,

    pub fn eql(a: SoftState, b: SoftState) bool {
        return a.leader_id == b.leader_id and a.role == b.role;
    }
};

pub const ProgressState = enum {
    probe,
    replicate,
};

/// Immutable identity of the snapshot transfer currently owning a peer's
/// probe. The generation is local-only: snapshot bytes travel on the dedicated
/// transport, so this fence does not alter the replicated Raft wire format.
pub const SnapshotAttempt = struct {
    leader_term: Term,
    snapshot_index: Index,
    snapshot_term: Term,
    generation: u64,
    /// Transport delivery and Raft application acknowledgment are distinct.
    /// Only a delivered attempt ages toward the bounded acknowledgment retry.
    delivery_confirmed: bool = false,
    acknowledgment_elapsed_ticks: u32 = 0,
};

pub const Progress = struct {
    match_index: Index = 0,
    next_index: Index = 1,
    state: ProgressState = .probe,
    probe_sent: bool = false,
    /// Legacy rejections lack the rejected request's index. Coalesce their
    /// uncertain feedback until a heartbeat instead of rewinding each flight.
    legacy_rejection_pending: bool = false,
    pending_snapshot_attempt: ?SnapshotAttempt = null,
    recent_active: bool = false,
};

pub const ConfState = struct {
    voters: []NodeId = &.{},
    voters_outgoing: []NodeId = &.{},
    learners: []NodeId = &.{},
    learners_next: []NodeId = &.{},
    auto_leave: bool = false,

    pub fn eql(a: ConfState, b: ConfState) bool {
        return std.mem.eql(NodeId, a.voters, b.voters) and
            std.mem.eql(NodeId, a.voters_outgoing, b.voters_outgoing) and
            std.mem.eql(NodeId, a.learners, b.learners) and
            std.mem.eql(NodeId, a.learners_next, b.learners_next) and
            a.auto_leave == b.auto_leave;
    }

    pub fn clone(self: ConfState, alloc: Allocator) !ConfState {
        const voters = try alloc.dupe(NodeId, self.voters);
        errdefer alloc.free(voters);
        const outgoing = try alloc.dupe(NodeId, self.voters_outgoing);
        errdefer alloc.free(outgoing);
        const learners = try alloc.dupe(NodeId, self.learners);
        errdefer alloc.free(learners);
        const next = try alloc.dupe(NodeId, self.learners_next);
        return .{ .voters = voters, .voters_outgoing = outgoing, .learners = learners, .learners_next = next, .auto_leave = self.auto_leave };
    }

    pub fn deinit(self: *ConfState, alloc: Allocator) void {
        if (self.voters.len > 0) alloc.free(self.voters);
        if (self.voters_outgoing.len > 0) alloc.free(self.voters_outgoing);
        if (self.learners.len > 0) alloc.free(self.learners);
        if (self.learners_next.len > 0) alloc.free(self.learners_next);
        self.* = undefined;
    }
};

pub const ReadState = struct {
    // Local evidence only. Forwarded responses and lease reads do not
    // certify a quorum in this replica's term.
    local_quorum_term: ?Term = null,
    index: Index,
    request_ctx: []u8,

    pub fn clone(self: ReadState, alloc: Allocator) !ReadState {
        return .{
            .local_quorum_term = self.local_quorum_term,
            .index = self.index,
            .request_ctx = try alloc.dupe(u8, self.request_ctx),
        };
    }

    pub fn deinit(self: *ReadState, alloc: Allocator) void {
        if (self.request_ctx.len > 0) alloc.free(self.request_ctx);
        self.* = undefined;
    }
};

pub const SnapshotMetadata = struct {
    index: Index = 0,
    term: Term = 0,
    conf_state: ConfState = .{},

    pub fn clone(self: SnapshotMetadata, alloc: Allocator) !SnapshotMetadata {
        return .{
            .index = self.index,
            .term = self.term,
            .conf_state = try self.conf_state.clone(alloc),
        };
    }

    pub fn deinit(self: *SnapshotMetadata, alloc: Allocator) void {
        self.conf_state.deinit(alloc);
        self.* = undefined;
    }
};

/// Called exactly once when the final shared reference to snapshot data is
/// released. This lets an ingress layer keep byte admission charged for the
/// complete Raft persistence/apply lifetime instead of only while a message is
/// waiting in its first queue.
pub const SnapshotDataRelease = struct {
    ptr: *anyopaque,
    release: *const fn (ptr: *anyopaque, bytes: usize) void,
};

/// Releases externally owned immutable bytes such as a read-only file map.
/// Resource ownership is separate from the optional byte-admission callback.
pub const SnapshotDataOwner = struct {
    ptr: *anyopaque,
    release: *const fn (ptr: *anyopaque) void,
};

const SharedSnapshotData = struct {
    alloc: Allocator,
    bytes: []u8,
    references: std.atomic.Value(usize) = .init(1),
    external_owner: ?SnapshotDataOwner = null,
    on_release: ?SnapshotDataRelease = null,

    fn retain(self: *SharedSnapshotData) void {
        const previous = self.references.fetchAdd(1, .monotonic);
        if (previous == std.math.maxInt(usize)) @panic("snapshot data reference count overflow");
    }

    fn release(self: *SharedSnapshotData) void {
        const previous = self.references.fetchSub(1, .acq_rel);
        std.debug.assert(previous > 0);
        if (previous != 1) return;
        const alloc = self.alloc;
        const bytes = self.bytes;
        const byte_len = bytes.len;
        const external_owner = self.external_owner;
        const on_release = self.on_release;
        if (external_owner) |owner|
            owner.release(owner.ptr)
        else if (bytes.len > 0)
            alloc.free(bytes);
        alloc.destroy(self);
        if (on_release) |hook| hook.release(hook.ptr, byte_len);
    }

    fn attachRelease(self: *SharedSnapshotData, on_release: ?SnapshotDataRelease) !void {
        const hook = on_release orelse return;
        if (self.on_release != null) return error.SnapshotDataReleaseAlreadyAttached;
        self.on_release = hook;
    }
};

pub const Snapshot = struct {
    metadata: SnapshotMetadata = .{},
    data: []u8 = &.{},
    shared_data: ?*SharedSnapshotData = null,

    /// Converts an allocator-owned payload into immutable reference-counted
    /// storage. Cloning the snapshot after this call only clones its small
    /// metadata; all stages share the same payload and the optional admission
    /// lease remains live until the last stage releases it.
    pub fn shareOwnedData(
        self: *Snapshot,
        alloc: Allocator,
        on_release: ?SnapshotDataRelease,
    ) !void {
        if (self.shared_data) |shared| return shared.attachRelease(on_release);
        if (self.data.len == 0) {
            if (on_release) |hook| hook.release(hook.ptr, 0);
            return;
        }
        const shared = try alloc.create(SharedSnapshotData);
        shared.* = .{
            .alloc = alloc,
            .bytes = self.data,
            .on_release = on_release,
        };
        self.shared_data = shared;
    }

    /// Transfers external byte ownership into the shared snapshot lifetime.
    /// If this returns an error, ownership remains with the caller.
    pub fn shareExternalData(
        self: *Snapshot,
        alloc: Allocator,
        owner: SnapshotDataOwner,
        on_release: ?SnapshotDataRelease,
    ) !void {
        if (self.shared_data != null) return error.SnapshotDataAlreadyShared;
        if (self.data.len == 0) {
            owner.release(owner.ptr);
            if (on_release) |hook| hook.release(hook.ptr, 0);
            return;
        }
        const shared = try alloc.create(SharedSnapshotData);
        shared.* = .{
            .alloc = alloc,
            .bytes = self.data,
            .external_owner = owner,
            .on_release = on_release,
        };
        self.shared_data = shared;
    }

    pub fn clone(self: Snapshot, alloc: Allocator) !Snapshot {
        var metadata = try self.metadata.clone(alloc);
        errdefer metadata.deinit(alloc);
        if (self.shared_data) |shared| {
            shared.retain();
            return .{
                .metadata = metadata,
                .data = self.data,
                .shared_data = shared,
            };
        }
        return .{
            .metadata = metadata,
            .data = try alloc.dupe(u8, self.data),
        };
    }

    /// Creates an independent payload allocation. Long-lived in-memory storage
    /// uses this when it intentionally retains snapshot bytes beyond the
    /// ingress/apply lifetime represented by shared_data.
    pub fn cloneDetached(self: Snapshot, alloc: Allocator) !Snapshot {
        var metadata = try self.metadata.clone(alloc);
        errdefer metadata.deinit(alloc);
        return .{
            .metadata = metadata,
            .data = try alloc.dupe(u8, self.data),
        };
    }

    pub fn deinit(self: *Snapshot, alloc: Allocator) void {
        self.metadata.deinit(alloc);
        if (self.shared_data) |shared|
            shared.release()
        else if (self.data.len > 0)
            alloc.free(self.data);
        self.* = undefined;
    }
};

test "shared snapshot payload clones without copying and releases once" {
    const ReleaseTracker = struct {
        calls: usize = 0,
        bytes: usize = 0,

        fn release(ptr: *anyopaque, bytes: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.bytes += bytes;
        }
    };

    var tracker: ReleaseTracker = .{};
    var snapshot: Snapshot = .{
        .data = try std.testing.allocator.dupe(u8, "shared-snapshot-payload"),
    };
    try snapshot.shareOwnedData(std.testing.allocator, .{
        .ptr = &tracker,
        .release = ReleaseTracker.release,
    });
    var clone = try snapshot.clone(std.testing.allocator);
    try std.testing.expectEqual(snapshot.data.ptr, clone.data.ptr);

    snapshot.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), tracker.calls);
    clone.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), tracker.calls);
    try std.testing.expectEqual("shared-snapshot-payload".len, tracker.bytes);
}

test "external snapshot payload composes owner and admission release" {
    const Tracker = struct {
        owner_calls: usize = 0,
        admission_calls: usize = 0,

        fn releaseOwner(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.owner_calls += 1;
        }

        fn releaseAdmission(ptr: *anyopaque, _: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.admission_calls += 1;
        }
    };
    var tracker: Tracker = .{};
    var backing = [_]u8{ 1, 2, 3 };
    var snapshot: Snapshot = .{ .data = backing[0..] };
    try snapshot.shareExternalData(std.testing.allocator, .{
        .ptr = &tracker,
        .release = Tracker.releaseOwner,
    }, null);
    try snapshot.shareOwnedData(std.testing.allocator, .{
        .ptr = &tracker,
        .release = Tracker.releaseAdmission,
    });
    var cloned = try snapshot.clone(std.testing.allocator);
    snapshot.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 0), tracker.owner_calls);
    cloned.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 1), tracker.owner_calls);
    try std.testing.expectEqual(@as(usize, 1), tracker.admission_calls);
}

pub const Status = struct {
    id: NodeId,
    group_id: GroupId,
    soft: SoftState,
    hard: HardState,
    conf_state: ConfState,
    last_index: Index = 0,
    last_term: Term = 0,
    applied_index: Index = 0,
    election_elapsed: u32 = 0,
    randomized_election_timeout: u32 = 0,
    votes_granted: usize = 0,
    votes_rejected: usize = 0,
    votes_unknown: usize = 0,
    /// Leader-side progress at the time of the status snapshot. These counts
    /// distinguish a stalled WAL on the leader from a missing follower ACK.
    voters_at_last_index: usize = 0,
    recent_active_voters: usize = 0,
    lowest_voter_match_index: Index = 0,
};

pub fn cloneEntries(alloc: Allocator, entries: []const Entry) ![]Entry {
    const out = try alloc.alloc(Entry, entries.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |*entry| entry.deinit(alloc);
        alloc.free(out);
    }

    for (entries, 0..) |entry, i| {
        out[i] = try entry.clone(alloc);
        initialized += 1;
    }
    return out;
}

pub fn freeEntries(alloc: Allocator, entries: []Entry) void {
    for (entries) |*entry| entry.deinit(alloc);
    if (entries.len > 0) alloc.free(entries);
}

pub fn quorum(count: usize) usize {
    return count / 2 + 1;
}

fn readIntAt(comptime T: type, data: []const u8, cursor: usize) T {
    const int_len = @sizeOf(T);
    return std.mem.readInt(T, @ptrCast(data[cursor .. cursor + int_len].ptr), .little);
}

fn writeIntAt(comptime T: type, data: []u8, cursor: usize, value: T) void {
    const int_len = @sizeOf(T);
    std.mem.writeInt(T, @ptrCast(data[cursor .. cursor + int_len].ptr), value, .little);
}
