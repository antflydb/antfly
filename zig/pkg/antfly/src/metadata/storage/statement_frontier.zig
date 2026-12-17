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

//! A recoverable statement frontier describes coexisting primary versions.
//! It cannot retain storage, authorize access, or certify index coverage.
//! The ordered vector is captured under overlapping primary fences. Only
//! metadata apply may advance the head, after checking route and predecessor.
const std = @import("std");

/// Identifies the durable placement at capture. Still require an active
/// owner fence and the exact database domain when acquiring readers.
pub const Placement = @import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier.Placement;

pub const Participant = struct {
    placement: Placement,
    group: u64,
    shard: u64,
    range: u64,
    bounds: [32]u8,
    domain: [16]u8,
    revision: u64,
    identity: u64,

    pub fn sameOwner(self: Participant, other: Participant) bool {
        return std.meta.eql(self.placement, other.placement) and self.group == other.group and self.shard == other.shard and self.range == other.range and
            std.mem.eql(u8, &self.bounds, &other.bounds) and std.mem.eql(u8, &self.domain, &other.domain);
    }
};

/// Captured before data fences, from one metadata transaction. A sampled
/// projection is provisional until replicated apply validates it. Only
/// the recovery path may consume a linearizably confirmed head.
/// The caller owns the range slice. An absent predecessor requires a
/// second route check under the apply transaction before replacing a head.
pub const Base = struct {
    pub const Range = struct {
        /// Copied from the matching head under the same storage read
        /// as predecessor. Never compare sequence numbers across domains.
        previous: ?struct { domain: [16]u8, revision: u64, identity: u64 } = null,
        group: u64,
        shard: u64,
        range: u64,
        bounds: [32]u8,
    };

    generation: u64,
    definition: [32]u8,
    predecessor: ?[32]u8,
    ranges: []const Range,
};

pub const Head = struct {
    predecessor: ?[32]u8 = null,
    incarnation: [32]u8,
    metadata_group: u64,
    table: u64,
    generation: u64,
    definition: [32]u8,
    schema_version: ?u32,
    participants: []const Participant,

    pub fn validate(self: Head, a: std.mem.Allocator) !void {
        if (self.metadata_group == 0 or self.table == 0 or self.generation == 0 or
            self.participants.len == 0 or self.participants.len > 4096 or
            std.mem.allEqual(u8, &self.incarnation, '0')) return error.InvalidTableTransitionFence;
        for (self.incarnation) |c| if (!std.ascii.isHex(c)) return error.InvalidTableTransitionFence;
        var groups: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer groups.deinit(a);
        for (self.participants) |p| {
            const owner = p.placement;
            if (owner.node == 0 or owner.store == 0 or owner.replica == 0 or owner.version == 0 or owner.root == 0)
                return error.InvalidTableTransitionFence;
            if (p.group == 0 or p.shard == 0 or p.range == 0 or std.mem.allEqual(u8, &p.domain, 0) or
                (try groups.getOrPut(a, p.group)).found_existing) return error.InvalidTableTransitionFence;
        }
    }

    /// A refreshed placement may invalidate the previous route without
    /// invalidating other groups' revision histories. Match by sequence
    /// domain and group, never by vector offset after a split or merge.
    pub fn preservesHistories(next: Head, a: std.mem.Allocator, prior: Head) !bool {
        if (next.metadata_group != prior.metadata_group or next.table != prior.table or
            !std.mem.eql(u8, &next.incarnation, &prior.incarnation) or next.generation < prior.generation) return false;
        var previous: std.AutoHashMapUnmanaged(u64, *const Participant) = .empty;
        defer previous.deinit(a);
        try previous.ensureTotalCapacity(a, @intCast(prior.participants.len));
        for (prior.participants) |*row| previous.putAssumeCapacity(row.group, row);
        for (next.participants) |row| {
            const old = previous.get(row.group) orelse continue;
            if (!std.mem.eql(u8, &old.domain, &row.domain)) continue;
            if (row.revision < old.revision or (row.revision == old.revision and row.identity != old.identity)) return false;
        }
        return true;
    }

    pub fn advances(next: Head, prior: Head) bool {
        if (next.metadata_group != prior.metadata_group or next.table != prior.table or
            !std.mem.eql(u8, &next.incarnation, &prior.incarnation)) return false;
        // Only an independently validated topology transition may reset
        // the physical domains. Never infer a split from a higher sequence.
        if (next.generation != prior.generation) return next.generation > prior.generation;
        if (!std.mem.eql(u8, &next.definition, &prior.definition)) return false;
        if (next.participants.len != prior.participants.len or next.schema_version != prior.schema_version) return false;
        var advanced = false;
        for (next.participants, prior.participants) |n, p| {
            if (!n.sameOwner(p) or n.revision < p.revision) return false;
            if (n.revision == p.revision and n.identity != p.identity) return false;
            advanced = advanced or n.revision > p.revision;
        }
        return advanced;
    }

    pub fn matchesReaders(self: Head, readers: anytype) bool {
        if (self.participants.len != readers.len) return false;
        for (self.participants, readers) |p, reader| {
            const proof = reader.proof;
            if (proof.table_id != self.table or proof.group_id != p.group or proof.schema_version != self.schema_version or
                proof.read_revision != p.revision or proof.identity_generation != p.identity or
                !std.meta.eql(proof.range_digest, @as(?[32]u8, p.bounds)) or
                !std.meta.eql(proof.sequence_domain, @as(?[16]u8, p.domain))) return false;
        }
        return true;
    }
};

pub fn digest(bytes: []const u8) [32]u8 {
    var result: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(bytes, &result, .{});
    return result;
}

pub fn decode(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Head) {
    if (bytes.len == 0 or bytes.len > 2 * 1024 * 1024) return error.InvalidTableTransitionFence;
    var parsed = std.json.parseFromSlice(Head, a, bytes, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidTableTransitionFence,
    };
    errdefer parsed.deinit();
    try parsed.value.validate(a);
    return parsed;
}

/// Lossy scheduling only. The CAS in metadata apply remains the authority.
/// No reader, credential, or request arena survives the call to offer().
pub const Pending = struct {
    const Sample = struct { table: u64 = 0, until: u64 = 0 };
    const Entry = struct { table: u64, bytes: []u8 };
    mutex: std.atomic.Mutex = .unlocked,
    items: [16]Entry = undefined,
    count: usize = 0,
    bytes: usize = 0,
    // Bound both memory and admission rate across routing generations.
    // Track the full table ID so a hot table cannot suppress a peer that
    // happens to have the same low bits.
    samples: [64]Sample = @splat(.{}),
    const max_bytes = 4 * 1024 * 1024;

    pub fn sample(self: *@This(), table: u64, now: u64) bool {
        if (!self.mutex.tryLock()) return false;
        defer self.mutex.unlock();
        if (self.count == self.items.len) return false;
        for (self.items[0..self.count]) |item| if (item.table == table) return false;
        var expired: ?*Sample = null;
        for (&self.samples) |*entry| {
            if (entry.until <= now) {
                if (expired == null) expired = entry;
            } else if (entry.table == table) return false;
        }
        const slot = expired orelse return false;
        slot.* = .{ .table = table, .until = now +| std.time.ns_per_s };
        return true;
    }

    pub fn offer(self: *@This(), a: std.mem.Allocator, table: u64, bytes: []const u8) void {
        if (bytes.len == 0 or bytes.len > 2 * 1024 * 1024 or !self.mutex.tryLock()) return;
        defer self.mutex.unlock();
        if (self.count == self.items.len or self.bytes + bytes.len > max_bytes) return;
        // Keep the first proven cut. A delayed producer cannot replace a
        // newer proposal. Apply will discard a lost predecessor race.
        for (self.items[0..self.count]) |item| if (item.table == table) return;
        const owned = a.dupe(u8, bytes) catch return;
        self.items[self.count] = .{ .table = table, .bytes = owned };
        self.count += 1;
        self.bytes += owned.len;
    }

    pub fn take(self: *@This()) ?[]u8 {
        if (!self.mutex.tryLock()) return null;
        defer self.mutex.unlock();
        if (self.count == 0) return null;
        const item = self.items[0];
        self.count -= 1;
        self.bytes -= item.bytes.len;
        std.mem.copyForwards(Entry, self.items[0..self.count], self.items[1 .. self.count + 1]);
        return item.bytes;
    }

    pub fn deinit(self: *@This(), a: std.mem.Allocator) void {
        for (self.items[0..self.count]) |item| a.free(item.bytes);
        self.* = .{};
    }
};

test "retained read client search cohort publication owns bounded bytes without retaining pins" {
    const a = std.testing.allocator;
    var queue: Pending = .{};
    defer queue.deinit(a);
    try std.testing.expect(queue.sample(1, 0));
    try std.testing.expect(!queue.sample(1, 0));
    try std.testing.expect(queue.sample(65, 0));
    try std.testing.expect(!queue.sample(65, 1));
    for (2..64) |id| try std.testing.expect(queue.sample(id, 0));
    try std.testing.expect(!queue.sample(64, 0));
    try std.testing.expect(queue.sample(1, std.time.ns_per_s));
    try std.testing.expect(queue.sample(65, std.time.ns_per_s));
    var input = [_]u8{ 1, 2, 3 };
    queue.offer(a, 1, &input);
    input[0] = 9;
    queue.offer(a, 1, &input);
    for (2..24) |i| queue.offer(a, i, &input);
    try std.testing.expectEqual(16, queue.count);
    const first = queue.take().?;
    defer a.free(first);
    try std.testing.expectEqualSlices(u8, &.{ 1, 2, 3 }, first);
    try std.testing.expectEqual(45, queue.bytes);
}
