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
const vopr = @import("vopr");
const VoprIo = vopr.vopr_io.VoprIo;
const common = @import("antfly_local_sources").common_http_http_common;
const routing = @import("../quepaxa/router.zig");
const Router = routing.Router(qp.wire);
const Peer = @import("../quepaxa/peer.zig").Peer(Log);
const Allocator = std.mem.Allocator;
const Wal = qp.testing.MemoryWal;
pub const voters = [_]u64{ 1, 2, 3 };
const Log = qp.ReplicaLog(voters.len, Wal);
pub const Engine = enum { raft, quepaxa };

pub fn backendIds(comptime engine: Engine) [5]u64 {
    var ids = vopr.vopr_io.artifactBackendIds() ++ [_]u64{vopr.id.stable("backend", @tagName(engine) ++ ".memory")};
    vopr.id.sort(&ids);
    return ids;
}

/// The outer histories have identical choices and application events, but
/// each engine must also reproduce its own internal work. Reserve an event
/// before executing the transition so even a failed attempt binds the prefix.
pub const ProtocolEvidence = struct {
    pub const name = "replicated.protocol";
    sink: *vopr.event.Sink,
    slot: usize,

    pub fn begin(a: Allocator, sink: *vopr.event.Sink) !ProtocolEvidence {
        const slot = sink.events.items.len;
        try sink.emitNamed(a, .domain, name, vopr.id.stable("protocol", "groups"));
        return .{ .sink = sink, .slot = slot };
    }

    pub fn finish(self: ProtocolEvidence, groups: []const *const Group) void {
        const digest = &self.sink.events.items[self.slot].payload_digest;
        for (groups) |group| {
            digest.* = vopr.id.derive("group", digest.*, group.id);
            digest.* = vopr.id.derive("traffic", digest.*, group.protocol_digest);
            digest.* = vopr.id.derive("scheduler", digest.*, group.scheduler_digest);
            digest.* = vopr.id.derive("dropped", digest.*, group.dropped_calls);
            digest.* = vopr.id.derive("delayed", digest.*, group.delayed_count);
            digest.* = vopr.id.derive("blocked", digest.*, group.blocked_calls);
        }
    }

    pub fn valid(event: vopr.trace.EventRecord) bool {
        return std.mem.eql(u8, event.name, name) and
            event.id == vopr.id.stable("event", name) and event.kind == .domain and
            event.ordinal == 0 and event.actor_id == null and event.resource_id == null and
            event.payload_digest != 0;
    }
};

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
    peer: Peer = undefined,
    router: ?Router = null,
    link: Link = undefined,

    fn open(self: *Voter, owner: *Group, i: usize, fresh: bool) !void {
        const group = owner.id;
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
        const io = owner.entropy.io();
        self.link = .{ .group = owner, .sender = i };
        self.peer = .{
            .alloc = owner.allocator,
            .io = io,
            .log = &self.log.?,
            .config = .{ .key = @splat(71), .endpoints = Link.endpoints, .max_frame_bytes = 1 << 20, .request_timeout_ms = 2_000 },
            .transport = self.link.executor(),
        };
        self.router = .{ .alloc = owner.allocator, .io = io };
        _ = try self.router.?.mount(&self.peer);
    }
    fn close(self: *Voter) void {
        if (self.router) |*mounted| mounted.deinit();
        self.router = null;
        if (self.log) |*log| log.deinit();
        self.log = null;
    }
};

/// Model the HTTP boundary, leaving request encoding, peer checks, remote
/// votes, lookup replies and application under the ordinary shard code.
/// Each send has its own source. Partitioning must also block a follower
/// trying to fetch a missing decision from an isolated old proposer.
const Link = struct {
    const endpoints: [voters.len][]const u8 = .{
        "http://one" ++ routing.peer_route,
        "http://two" ++ routing.peer_route,
        "http://three" ++ routing.peer_route,
    };

    group: *Group,
    sender: usize,

    fn executor(self: *Link) common.RequestExecutor {
        return .{ .ptr = self, .vtable = &.{ .execute = execute, .supports_concurrent_requests = concurrent } };
    }

    fn concurrent(_: *const anyopaque) bool {
        return true;
    }

    fn execute(ptr: *anyopaque, a: Allocator, request: common.HttpRequest) !common.HttpResponse {
        const self: *Link = @ptrCast(@alignCast(ptr));
        const group = self.group;
        const dest = for (endpoints, 0..) |uri, i| {
            if (std.mem.eql(u8, uri, request.uri)) break i;
        } else return error.UnknownVoter;
        if (dest == self.sender) return error.UnexpectedLoopback;
        group.protocol_digest = vopr.id.derive("from", group.protocol_digest, self.sender);
        group.protocol_digest = vopr.id.derive("to", group.protocol_digest, dest);
        group.protocol_digest = vopr.id.derive("request", group.protocol_digest, vopr.id.digest(request.body));
        if (!group.online[self.sender] or !group.online[dest]) {
            group.blocked_calls += 1;
            return error.ConnectionRefused;
        }
        if (group.delay_next) {
            // The other RPC can now reach a quorum and cancel this call.
            group.delay_next = false;
            group.delayed_count += 1;
            try group.entropy.io().sleep(.fromMilliseconds(1), .awake);
        }
        var forwarded = request;
        forwarded.uri = routing.peer_route;
        var response = try group.engine.quepaxa[dest].router.?.executor().execute(a, forwarded);
        group.protocol_digest = vopr.id.derive("status", group.protocol_digest, response.status);
        group.protocol_digest = vopr.id.derive("response", group.protocol_digest, vopr.id.digest(response.body));
        if (response.status == 200) {
            if (group.drop_replies and self.sender == group.contact) {
                // Drop only after the recorder has returned its response.
                // Transport failure cannot undo its durable vote.
                response.deinit(a);
                group.dropped_calls += 1;
                return error.UpstreamResponseTruncated;
            }
            group.answered_calls += 1;
        }
        return response;
    }
};

pub const Group = struct {
    allocator: Allocator,
    id: u64,
    entropy: VoprIo,
    scheduling: vopr.choice.PrefixedCooperativeSeeded,
    protocol_digest: u64 = vopr.id.stable("replication", "traffic"),
    scheduler_digest: u64 = vopr.id.stable("replication", "scheduler"),
    engine: union(Engine) {
        raft: raft.testing.Cluster,
        quepaxa: [voters.len]Voter,
    },
    // Index of the client contact. Only Raft requires it to be a leader.
    contact: usize = 0,
    delay_next: bool = false,
    delayed_count: usize = 0,
    blocked_calls: usize = 0,
    answered_calls: usize = 0,
    drop_replies: bool = false,
    dropped_calls: usize = 0,
    online: [voters.len]bool = @splat(true),
    delivered: [voters.len]Delivery,

    pub fn init(allocator: Allocator, engine: Engine, id: u64, campaign_seed: u64) !*Group {
        // A group's internal entropy must not consume scheduler decisions or
        // depend on how many packets other groups happened to deliver.
        const seed = @import("vopr").id.derive("replicated-group", campaign_seed, id);
        var entropy = try VoprIo.init(.{
            .tasks = .{ .identity = .spawn_order },
            .required = .of(&.{ .deterministic_entropy, .task_scheduling, .synchronization, .sleep, .clock_read }),
            .seed = seed,
        });
        const self = allocator.create(Group) catch |err| {
            entropy.deinit();
            return err;
        };
        self.* = .{
            .allocator = allocator,
            .id = id,
            .entropy = entropy,
            .scheduling = .init(&.{}, seed),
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
        if (engine == .quepaxa) for (&self.engine.quepaxa, 0..) |*node, i| try node.open(self, i, true);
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
            self.protocol_digest = vopr.id.derive("campaign", self.protocol_digest, voters[next]);
            try cluster.campaign(voters[next]);
            try self.drainRaft();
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
                for (nodes, 0..) |*node, i| try node.open(self, i, false);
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

    /// Deliver the proposal, then cut the reverse link. Unlike losing a
    /// client reply after agreement, this leaves the proposer without a
    /// certificate. Recovery has to discover what the other voter stored.
    pub fn submitLosingReplies(self: *Group, request: u128, bytes: []const u8) !bool {
        const before = self.dropped_calls;
        self.drop_replies = true;
        defer self.drop_replies = false;
        const result = try self.submit(request, bytes);
        if (self.dropped_calls == before) return error.NoVoteReplyDropped;
        return result;
    }

    /// Attempt exactly one proposal. false means no receipt was observed.
    /// A timed out Raft entry may later commit, so callers reconcile or
    /// retry the same identity before issuing new work.
    pub fn submit(self: *Group, request: u128, bytes: []const u8) !bool {
        if (!self.online[self.contact]) return error.ContactIsolated;
        const before = self.history(self.contact).len;
        switch (self.engine) {
            .raft => |*cluster| {
                const delayed = self.delay_next;
                self.delay_next = false;
                const encoded = try self.allocator.alloc(u8, 16 + bytes.len);
                defer self.allocator.free(encoded);
                std.mem.writeInt(u128, encoded[0..16], request, .little);
                @memcpy(encoded[16..], bytes);
                try cluster.propose(voters[self.contact], encoded);
                if (self.drop_replies) {
                    while (cluster.pendingMessages() != 0) {
                        const next = cluster.pendingMessageSlice()[0];
                        if (next.to == voters[self.contact] and next.msg_type == .append_entries_response and !next.reject) {
                            try self.routeRaft(0, true);
                            self.dropped_calls += 1;
                        } else try self.routeRaft(0, false);
                    }
                }
                if (delayed and cluster.pendingMessages() > 1) {
                    // Retain the first packet until a later packet arrives.
                    try self.routeRaft(1, false);
                    self.delayed_count += 1;
                }
            },
            .quepaxa => {
                const receipt = try self.runPeer(.{ .request = request, .bytes = bytes });
                try self.checkReplicas();
                // A retry can return the original durable result without
                // advancing the log. Never infer its success from progress.
                const at = receipt orelse return false;
                const entries = self.history(self.contact);
                if (at == 0 or at > entries.len) return error.MissingReceipt;
                const entry = entries[@intCast(at - 1)];
                if (entry.first_index != at or entry.request != request or !std.mem.eql(u8, entry.bytes, bytes))
                    return error.WrongReceipt;
                return true;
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

    fn routeRaft(self: *Group, index: usize, drop: bool) !void {
        const cluster = &self.engine.raft;
        const packet = cluster.pendingMessageSlice()[index];
        self.scheduler_digest = vopr.id.derive("pending", self.scheduler_digest, cluster.pendingMessages());
        self.scheduler_digest = vopr.id.derive(if (drop) "drop" else "deliver", self.scheduler_digest, index);
        self.protocol_digest = vopr.id.derive("kind", self.protocol_digest, @backingInt(packet.msg_type));
        inline for (.{ "from", "to", "term", "log_index", "log_term", "commit_index", "reject_hint" }) |field|
            self.protocol_digest = vopr.id.derive(field, self.protocol_digest, @field(packet, field));
        self.protocol_digest = vopr.id.derive("reject", self.protocol_digest, @intFromBool(packet.reject));
        for (packet.entries) |entry| {
            self.protocol_digest = vopr.id.derive("term", self.protocol_digest, entry.term);
            self.protocol_digest = vopr.id.derive("index", self.protocol_digest, entry.index);
            self.protocol_digest = vopr.id.derive("command", self.protocol_digest, vopr.id.digest(entry.data));
        }
        if (drop) return cluster.dropMessageAt(index);
        try cluster.deliverAt(index);
    }

    fn drainRaft(self: *Group) !void {
        const cluster = &self.engine.raft;
        // Preserve the fixture's ordinary FIFO and Ready processing order.
        while (true) {
            while (cluster.pendingMessages() != 0) try self.routeRaft(0, false);
            if (!try cluster.collectOneReady()) break;
        }
    }

    fn settle(self: *Group) !void {
        switch (self.engine) {
            .raft => |*cluster| {
                try self.drainRaft();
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
            .quepaxa => _ = try self.runPeer(null),
        }
        try self.checkReplicas();
    }

    const Write = struct { request: u128, bytes: []const u8 };

    fn submitAndRepair(self: *Group, write: ?Write) !?u64 {
        const nodes = &self.engine.quepaxa;
        const proposer = &nodes[self.contact].peer;
        const result: ?u64 = if (write) |cmd|
            proposer.submitApplied(cmd.request, cmd.bytes, self.entropy.randomSource(), 64, &self.delivered[self.contact], 64) catch |err| switch (err) {
                error.QuorumUnavailable => null,
                else => return err,
            }
        else
            null;
        for (nodes, 0..) |*node, i| {
            if (!self.online[i]) continue;
            while (node.peer.log.committed < proposer.log.committed) {
                if (!try node.peer.catchUp(self.contact, node.peer.log.committed + 1)) return error.NoDurableDecision;
            }
            while (try node.peer.applyOne(&self.delivered[i])) {}
        }
        return result;
    }

    // Peer races the remote votes and joins cancelled calls. Drive those
    // tasks and all virtual deadlines to completion before exposing the
    // next application choice. There are no host sockets or worker threads.
    fn runPeer(self: *Group, write: ?Write) !?u64 {
        const sim = &self.entropy;
        const io = sim.io();
        const a = self.allocator;
        var task = try io.concurrent(submitAndRepair, .{ self, write });
        defer if (task.any_future != null) {
            _ = sim.cancelAndDrainTasksForTeardown(a, 8192) catch |err|
                std.debug.panic("replicated VOPR peer teardown failed with {s}", .{@errorName(err)});
            _ = task.cancel(io) catch {};
        };
        var scheduling_proof = vopr.choice.Digesting{ .inner = self.scheduling.source(), .digest = self.scheduler_digest };
        defer self.scheduler_digest = scheduling_proof.digest;
        if (task.any_future) |future| try sim.driveUntilFinished(a, future, scheduling_proof.source(), "replicated.peer", 8192);
        const result = task.await(io);
        try sim.ensureNoCapabilityViolation();
        if (sim.resourceSnapshot().active_tasks != 0) return error.PeerTaskLeak;
        return result;
    }

    fn checkReplicas(self: *Group) !void {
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
