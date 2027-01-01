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

//! Deterministic in-process replication for Antfly campaigns. Each voter
//! delivers its *own* committed bytes, including on recovery. The caller
//! never populates a follower by copying its application state or by
//! dispatching the proposed command directly to the follower.
const std = @import("std");
const raft = @import("raft_engine");
const qp = @import("quepaxa");
const VoprIo = @import("vopr").vopr_io.VoprIo;
const Allocator = std.mem.Allocator;
const Wal = qp.testing.MemoryWal;
pub const voters = [_]u64{ 1, 2, 3 };
const Log = qp.ReplicaLog(voters.len, Wal);
pub const Engine = enum { raft, quepaxa };

pub fn backendIds(comptime engine: Engine) [5]u64 {
    const vopr = @import("vopr");
    var ids = vopr.vopr_io.artifactBackendIds() ++ [_]u64{vopr.id.stable("backend", @tagName(engine) ++ ".memory")};
    vopr.id.sort(&ids);
    return ids;
}

pub const Command = struct {
    request: u128,
    bytes: []const u8,
    first_index: u64,
};

/// Record physical deliveries separately from application executions. Raft
/// deduplicates in the application. QuePaxa also records a disposition in
/// the ordered log, which must agree with the independent application view.
const Delivery = struct {
    allocator: Allocator,
    entries: std.ArrayList(Command) = .empty,
    raft_offset: usize = 0,

    fn deinit(self: *Delivery) void {
        for (self.entries.items) |entry| self.allocator.free(entry.bytes);
        self.entries.deinit(self.allocator);
    }

    fn append(self: *Delivery, request: u128, bytes: []const u8) !u64 {
        const first = for (self.entries.items) |prev| {
            if (prev.request == request) {
                if (!std.mem.eql(u8, prev.bytes, bytes)) return error.ConflictingRequest;
                break prev.first_index;
            }
        } else self.entries.items.len + 1;
        const copy = try self.allocator.dupe(u8, bytes);
        errdefer self.allocator.free(copy);
        try self.entries.append(self.allocator, .{ .request = request, .bytes = copy, .first_index = first });
        return first;
    }

    pub fn appliedIndex(self: *Delivery, _: u64) !u64 {
        return self.entries.items.len;
    }
    pub fn applyEntry(self: *Delivery, entry: Log.Entry) !void {
        if (entry.slot.index != self.entries.items.len + 1) return error.NonContiguousDelivery;
        const first = try self.append(entry.content.request, entry.content.bytes());
        if (entry.first_index != first or (entry.disposition == .execute) != (first == entry.slot.index))
            return error.WrongDisposition;
    }
};

const Voter = struct {
    wal: Wal,
    log: ?Log = null,

    fn open(self: *Voter, group: u64, i: usize, fresh: bool) !void {
        var incarnation: [32]u8 = @splat(0);
        std.mem.writeInt(u64, incarnation[0..8], group, .little);
        const config: Log.Config = .{
            .node = voters[i],
            .group = group,
            .epoch = 1,
            .members = voters,
            .application = 11,
            .ordered_membership = true,
            .incarnation = incarnation,
        };
        self.log = if (fresh) try Log.create(self.wal.allocator, &self.wal, config) else try Log.recover(self.wal.allocator, &self.wal, config);
    }
    fn close(self: *Voter) void {
        if (self.log) |*log| log.deinit();
        self.log = null;
    }
};

pub const Group = struct {
    allocator: Allocator,
    id: u64,
    entropy: VoprIo,
    engine: union(Engine) {
        raft: raft.testing.Cluster,
        quepaxa: [voters.len]Voter,
    },
    // Index of the client contact. Only Raft requires it to be a leader.
    contact: usize = 0,
    delay_next: bool = false,
    delayed_count: usize = 0,
    online: [voters.len]bool = @splat(true),
    delivered: [voters.len]Delivery,

    pub fn init(allocator: Allocator, engine: Engine, id: u64, campaign_seed: u64) !*Group {
        // A group's internal entropy must not consume scheduler decisions or
        // depend on how many packets other groups happened to deliver.
        const seed = @import("vopr").id.derive("replicated-group", campaign_seed, id);
        var entropy = try VoprIo.init(.{ .required = .of(&.{.deterministic_entropy}), .seed = seed });
        const self = allocator.create(Group) catch |err| {
            entropy.deinit();
            return err;
        };
        self.* = .{
            .allocator = allocator,
            .id = id,
            .entropy = entropy,
            .delivered = @splat(.{ .allocator = allocator }),
            .engine = switch (engine) {
                .raft => .{ .raft = raft.testing.Cluster.initWithOptions(allocator, &voters, .{ .random_seed = seed }) catch |err| {
                    entropy.deinit();
                    allocator.destroy(self);
                    return err;
                } },
                .quepaxa => .{ .quepaxa = @splat(.{ .wal = .{ .allocator = allocator } }) },
            },
        };
        errdefer self.deinit();
        if (engine == .quepaxa) for (&self.engine.quepaxa, 0..) |*node, i| try node.open(id, i, true);
        try self.elect(0);
        return self;
    }

    pub fn deinit(self: *Group) void {
        switch (self.engine) {
            .raft => |*cluster| cluster.deinit(),
            .quepaxa => |*nodes| for (nodes) |*node| {
                node.close();
                node.wal.deinit();
            },
        }
        for (&self.delivered) |*d| d.deinit();
        self.entropy.deinit();
        self.allocator.destroy(self);
    }

    pub fn history(self: *const Group, i: usize) []const Command {
        return self.delivered[i].entries.items;
    }

    pub fn term(self: *Group) u64 {
        return self.engine.raft.node(voters[self.contact]).status().hard.current_term;
    }

    /// Expose a voter log only to the QuePaxa proof adapter. The shared
    /// workload observes application outcomes, never protocol rounds.
    pub fn logFor(self: *const Group, i: usize) *const Log {
        return &self.engine.quepaxa[i].log.?;
    }

    fn elect(self: *Group, next: usize) !void {
        if (!self.online[next]) return error.ContactIsolated;
        self.contact = next;
        if (self.engine == .raft) {
            const cluster = &self.engine.raft;
            try cluster.campaign(voters[next]);
            try cluster.deliverAll();
            if (cluster.node(voters[next]).status().soft.role != .leader) return error.NoLeader;
        }
        try self.settle();
    }

    /// Discard volatile consensus state. Preserve each independent application
    /// cursor and the engine's durable state. A surviving voter must be able
    /// to start serving even before the isolated voter returns.
    pub fn restart(self: *Group, next: usize) !void {
        return self.reopen(next, false);
    }

    /// Rebuild application state from the durable consensus logs alone.
    /// Raft's testing cluster keeps prior notifications in its queue. Skip
    /// those notifications and request a new stream starting at index zero.
    pub fn coldRestart(self: *Group, next: usize) !void {
        for (self.online) |online| if (!online) return error.ContactIsolated;
        var old = self.delivered;
        defer for (&old) |*d| d.deinit();
        self.delivered = @splat(.{ .allocator = self.allocator });
        try self.reopen(next, true);
        for (&old, 0..) |*d, i| {
            const recovered = self.history(i);
            if (recovered.len != d.entries.items.len) return error.RecoveryLostPrefix;
            for (d.entries.items, recovered) |prev, now| {
                if (prev.request != now.request or prev.first_index != now.first_index or !std.mem.eql(u8, prev.bytes, now.bytes))
                    return error.RecoveryChangedHistory;
            }
        }
    }

    fn reopen(self: *Group, next: usize, cold: bool) !void {
        switch (self.engine) {
            .raft => |*cluster| for (voters, 0..) |id, i| {
                // Cluster.restart uses the fixture's initial applied index.
                // Our durable application cursor includes election entries.
                const offset = self.delivered[i].raft_offset;
                const queued = cluster.queuedCommittedSlice(id);
                const index = if (offset == 0) 0 else queued[offset - 1].index;
                if (cold) self.delivered[i].raft_offset = queued.len;
                try cluster.restartWithApplied(id, index);
            },
            .quepaxa => |*nodes| {
                for (nodes) |*node| node.close();
                for (nodes, 0..) |*node, i| try node.open(self.id, i, false);
            },
        }
        try self.elect(next);
    }

    pub fn partition(self: *Group, online: [voters.len]bool) !void {
        self.online = online;
        if (self.engine == .raft) {
            const cluster = &self.engine.raft;
            cluster.clearBlocks();
            for (voters, 0..) |from, i| {
                for (voters, 0..) |to, j| {
                    if (i != j and (!online[i] or !online[j])) try cluster.block(from, to);
                }
            }
        }
    }

    pub fn heal(self: *Group) !void {
        try self.partition(@splat(true));
        if (self.engine == .raft) try self.engine.raft.tick(voters[self.contact], 1);
        try self.settle();
    }

    /// Attempt exactly one proposal. false means no receipt was observed.
    /// A timed out Raft entry may later commit, so callers reconcile or
    /// retry the same identity before issuing new work.
    pub fn submit(self: *Group, request: u128, bytes: []const u8) !bool {
        if (!self.online[self.contact]) return error.ContactIsolated;
        const before = self.history(self.contact).len;
        const delayed = self.delay_next;
        self.delay_next = false;
        switch (self.engine) {
            .raft => |*cluster| {
                const encoded = try self.allocator.alloc(u8, 16 + bytes.len);
                defer self.allocator.free(encoded);
                std.mem.writeInt(u128, encoded[0..16], request, .little);
                @memcpy(encoded[16..], bytes);
                try cluster.propose(voters[self.contact], encoded);
                if (delayed and cluster.pendingMessages() > 1) {
                    // Retain the first packet until a later packet arrives.
                    try cluster.deliverAt(1);
                    self.delayed_count += 1;
                }
            },
            .quepaxa => |*nodes| {
                const log = &nodes[self.contact].log.?;
                const value = Log.digest(request, bytes);
                try log.retain(value, request, bytes);
                var proposal = try log.propose(before + 1, value);
                // A non-preferred proposer must drive later rounds. Start
                // every broadcast with a new response set, including when
                // the proposer previously lost its reply before restart.
                rounds: for (0..64) |_| {
                    for (0..voters.len) |n| {
                        // Delay the first remote recorder. The other voter
                        // can complete the quorum before catch-up runs.
                        const ordinal = if (delayed and n != 0) voters.len - n else n;
                        const i = (self.contact + ordinal) % voters.len;
                        if (delayed and n == 1) self.delayed_count += 1;
                        if (!self.online[i]) continue;
                        const recipient = &nodes[i].log.?;
                        try recipient.retain(value, request, bytes);
                        const reply = try recipient.record(try proposal.request(i, self.entropy.randomSource()));
                        switch (try log.receive(&proposal, voters[i], reply)) {
                            .wait => {},
                            .broadcast => continue :rounds,
                            .decide => break :rounds,
                        }
                    }
                    break;
                } else return error.RoundBudgetExceeded;
                if (proposal.decided) |decided| if (decided != value) return error.UnexpectedDecision;
            },
        }
        try self.settle();
        const entries = self.history(self.contact);
        if (before == entries.len) return false;
        const last = entries[entries.len - 1];
        if (last.request != request or !std.mem.eql(u8, last.bytes, bytes)) return error.WrongReceipt;
        return true;
    }

    pub fn append(self: *Group, request: u128, bytes: []const u8) !void {
        if (!try self.submit(request, bytes)) return error.MissingReceipt;
    }

    fn settle(self: *Group) !void {
        switch (self.engine) {
            .raft => |*cluster| {
                try cluster.deliverAll();
                for (voters, 0..) |id, i| {
                    const entries = cluster.queuedCommittedSlice(id);
                    const d = &self.delivered[i];
                    for (entries[d.raft_offset..]) |e| {
                        if (e.data.len == 0) continue; // election
                        if (e.data.len < 16) return error.TruncatedCommand;
                        _ = try d.append(std.mem.readInt(u128, e.data[0..16], .little), e.data[16..]);
                    }
                    d.raft_offset = entries.len;
                }
            },
            .quepaxa => |*nodes| {
                const proposer = &nodes[self.contact].log.?;
                for (nodes, 0..) |*node, i| {
                    if (!self.online[i]) continue;
                    const log = &node.log.?;
                    while (log.committed < proposer.committed) {
                        const slot = try proposer.slot(log.committed + 1);
                        const value = try proposer.decision(slot) orelse return error.NoDurableDecision;
                        const payload = try proposer.fetch(self.allocator, value);
                        defer payload.deinit(self.allocator);
                        try log.catchUp(voters[self.contact], slot, value, payload.request, payload.bytes());
                    }
                    while (try log.applyOne(self.allocator, &self.delivered[i])) {}
                }
            },
        }
        const expected = self.history(self.contact);
        for (0..voters.len) |i| {
            const actual = self.history(i);
            if (actual.len > expected.len or (self.online[i] and actual.len != expected.len)) return error.ReplicaLag;
            for (actual, expected[0..actual.len]) |a, b| {
                if (a.request != b.request or a.first_index != b.first_index or !std.mem.eql(u8, a.bytes, b.bytes))
                    return error.ReplicaDiverged;
            }
        }
    }
};
