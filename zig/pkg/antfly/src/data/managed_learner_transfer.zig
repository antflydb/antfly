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

//! A one-shot, non-serving learner channel. The prefix comes only from a
//! controlled leader and is admitted only by the signed replacement plan.
//! Keep the mount and server alive through each call. One coordinator owns
//! the receiver until deinit, including on failure or cancellation.
const std = @import("std");
const engine = @import("raft_engine");
const runtime = @import("runtime.zig");
const wire = @import("../raft/transport/managed_cohort.zig");
const change = @import("../metadata/managed_checkpoint_change.zig");
const successor = @import("../metadata/managed_checkpoint_successor.zig");
const learner = @import("managed_learner.zig");
const managed = @import("managed_replica.zig");
const Mount = runtime.IncomingLearnerMount;
const A = std.mem.Allocator;

/// Borrow the signed enrollment only for the duration of a call. The
/// incoming server supplies its own policy keys and storage handles.
pub const Target = struct {
    placement: managed.StoragePlacement,
    request: *const managed.Replica.IncomingMount,
};

pub const Files = struct {
    sealed_manifest: []const u8,
    projection_path: []const u8,
    primary_path: []const u8,
};

/// Correlation for the control channel. A cut is never itself an authority
/// to import a file or to synthesize a log entry.
pub const Cut = struct {
    ref: change.Reference,
    leader: learner.Leader,
    catalog_revision: u64,
    source_reporter: u64,
    recipient_reporter: u64,
    plan: @import("../metadata/managed_table_file.zig").Plan,
    wrapping_sha256: [32]u8,

    fn check(self: *const Cut, a: A, target: Target, live: *const change.Observation) !successor.Prepared {
        const request = target.request;
        const prepared = try request.require(a, target.placement);
        if (self.ref.data_group != prepared.cut.group or !std.meta.eql(self.ref.operation, prepared.operation) or
            !std.meta.eql(self.plan, request.ticket.entry.plan) or self.recipient_reporter != request.ticket.reporter or
            !std.meta.eql(self.wrapping_sha256, request.authorization.wrapping_sha256))
            return error.CheckpointActivationChanged;
        try requireReporters(live, @max(self.catalog_revision, prepared.catalog_revision), prepared.after[0..prepared.count], self.leader.node, self.source_reporter, request.owner.node, self.recipient_reporter);
        return prepared;
    }
};

fn requireReporters(live: *const change.Observation, revision: u64, voters: []const u64, source: u64, sender: u64, destination: u64, recipient: u64) !void {
    try live.validate();
    if (live.catalog_revision < revision or live.count != voters.len or source == destination)
        return error.CheckpointActivationChanged;
    const from = std.mem.indexOfScalar(u64, voters, source) orelse return error.PlacementIdentityMismatch;
    const to = std.mem.indexOfScalar(u64, voters, destination) orelse return error.PlacementIdentityMismatch;
    if (live.reporters[from] != sender or live.reporters[to] != recipient) return error.StoreRootEnrollmentChanged;
}

const Capture = struct {
    cut: Cut,
    owner: @import("../raft/storage/wal_replica_state.zig").WalReplicaState.PlacementOwner,
    prefix: learner.Transfer,
};

fn capturePrefix(mount: *Mount, target: Target) !Capture {
    const a = mount.alloc;
    const io = mount.link.io;
    const driver = &mount.driver;
    const observer = get: {
        try driver.lock.lock(io);
        defer driver.lock.unlock(io);
        break :get driver.observer orelse return error.ReadUnavailable;
    };
    try mount.floor.require(target.request.authorization.replacement);
    const live = try observer.read(observer.ptr, a, driver.ref);
    const prepared = try target.request.require(a, target.placement);
    try driver.lock.lock(io);
    defer driver.lock.unlock(io);
    try mount.requireCurrent();
    const host = mount.host.raft.host;
    const replica = &mount.host.replica;
    const slot = replica.membership_slot orelse return error.PlacementNotReady;
    try slot.requireMounted(&replica.wal, replica.placement);
    try slot.requirePrepared(&prepared);
    if (!host.storage_only or host.controlled_cohort != replica or !mount.link.membership_only or
        mount.link.local_node != slot.owner.node or mount.link.group != prepared.cut.group or
        driver.ref.data_group != prepared.cut.group or !std.meta.eql(driver.ref.operation, prepared.operation) or
        !std.meta.eql(mount.link.commitment, wire.Link.membershipCommitment(&prepared)))
        return error.CheckpointActivationChanged;
    try requireReporters(&live, @max(driver.prepared.catalog_revision, prepared.catalog_revision), prepared.after[0..prepared.count], slot.owner.node, driver.local_reporter, target.request.owner.node, target.request.ticket.reporter);
    const group = host.runtime_host.group(prepared.cut.group) orelse return error.UnknownGroup;
    // Every encoded entry costs at least one byte. Reject an impossible
    // prefix before cloning it, leaving the exact frame budget to the link.
    const applied = group.raw_node.raft.status().applied_index;
    if (applied -| prepared.cut.index > mount.link.max_bytes) return error.RequestTooLarge;
    const prefix = try learner.captureLearner(a, &prepared, &replica.wal, &group.raw_node.raft, slot.owner);
    return .{
        .cut = .{
            .ref = driver.ref,
            .leader = prefix.leader,
            .catalog_revision = live.catalog_revision,
            .source_reporter = driver.local_reporter,
            .recipient_reporter = target.request.ticket.reporter,
            .plan = target.request.ticket.entry.plan,
            .wrapping_sha256 = target.request.authorization.wrapping_sha256,
        },
        .owner = slot.owner,
        .prefix = prefix,
    };
}

/// Call after learner admission, before joint entry. A later send must
/// re-establish the exact same leader and durable applied position.
pub fn capture(mount: *Mount, target: Target) !Cut {
    var captured = try capturePrefix(mount, target);
    defer captured.prefix.deinit(mount.alloc);
    return captured.cut;
}

fn reject(_: *anyopaque, _: @import("../metadata/store_root_enrollment.zig").Identity, _: engine.runtime.transport_iface.PeerBatch) !void {
    return error.Forbidden;
}

/// The running link queues asynchronous Raft traffic. Use its same pinned
/// endpoints and operation on a send-only synchronous link, so a successful
/// return requires actual receiver acceptance. Never hold Raft over HTTP.
pub fn send(mount: *Mount, target: Target, expected: *const Cut) !void {
    const link = &mount.link;
    const a = mount.alloc;
    const endpoints = try a.alloc(wire.Endpoint, link.voter_ids.len);
    defer a.free(endpoints);
    var count: usize = 0;
    for (link.voter_ids) |node| {
        if (node == link.local_node) continue;
        endpoints[count] = .{ .node_id = node, .base_uri = try link.checkpointDonorBase(node) };
        count += 1;
    }
    var current = try capturePrefix(mount, target);
    defer current.prefix.deinit(a);
    if (current.cut.catalog_revision < expected.catalog_revision) return error.CheckpointActivationChanged;
    current.cut.catalog_revision = expected.catalog_revision;
    if (!std.meta.eql(current.cut, expected.*)) return error.CheckpointActivationChanged;
    var sender = try wire.Link.initMembership(a, link.io, mount.driver.local_root, target.request.authorization.replacement, current.owner, endpoints[0..count], link.executor, .{ .ptr = mount, .accept = reject }, link.max_bytes);
    defer sender.deinit();
    // Opening the signing channel did local I/O. Do not send through a
    // former leader if Raft advanced in the meantime.
    {
        try mount.driver.lock.lock(link.io);
        defer mount.driver.lock.unlock(link.io);
        try mount.requireCurrent();
        const group = mount.host.raft.host.runtime_host.group(link.group) orelse return error.UnknownGroup;
        const leader = &group.raw_node.raft;
        const status = leader.status();
        if (status.soft.role != .leader or status.soft.leader_id != expected.leader.node or
            status.hard.current_term != expected.leader.term or status.applied_index != expected.leader.applied_index or
            status.last_index != status.applied_index or leader.lead_transferee != null or
            leader.pending_snapshot != null or leader.snapshot_in_progress) return error.PlacementNotReady;
    }
    try current.prefix.send(&sender);
}

pub const Owner = struct {
    ptr: *anyopaque,
    router: *wire.Router,
    read: *const fn (*anyopaque, change.Reference) anyerror!Binding,
    release: *const fn (*wire.Router, u64) void,

    pub const Binding = struct {
        node: managed.Node,
        authority: managed.Authority,
        keys: runtime.ManagedRangeKeys,
        reporter: u64,
        live: change.Observation,
    };

    fn require(self: Owner, a: A, target: Target, cut: *const Cut) !Binding {
        const bound = try self.read(self.ptr, cut.ref);
        _ = try cut.check(a, target, &bound.live);
        if (bound.node.node_id != target.request.owner.node or bound.node.store_id != target.placement.store_id or
            !std.meta.eql(bound.authority, target.placement.authority) or
            bound.reporter != cut.recipient_reporter or self.router.local_node != bound.node.node_id)
            return error.StoreRootEnrollmentChanged;
        return bound;
    }
};

pub const Receiver = struct {
    owner: Owner,
    cut: Cut,
    plan: *learner.Plan,
    link: wire.Link,
    route: ?wire.Router.Registration,

    /// Takes ownership of the range reservation on success only.
    pub fn open(owner: Owner, a: A, io: std.Io, target: Target, cut: *const Cut, endpoints: []const wire.Endpoint, executor: @import("../raft/transport/http_common.zig").RequestExecutor, max_bytes: usize) !*Receiver {
        const bound = try owner.require(a, target, cut);
        const request = target.request;
        const replacement = request.authorization.replacement;
        const plan = try learner.Plan.preflight(a, io, replacement, target.placement, request.owner, cut.leader);
        errdefer plan.destroy();
        const self = try a.create(Receiver);
        errdefer a.destroy(self);
        self.* = .{
            .owner = owner,
            .cut = cut.*,
            .plan = plan,
            .link = try plan.openLink(bound.node.replica_root_dir, replacement, endpoints, executor, max_bytes),
            .route = null,
        };
        errdefer self.link.deinit();
        self.cut.catalog_revision = bound.live.catalog_revision;
        self.route = try owner.router.register(&self.link);
        return self;
    }

    fn drain(self: *Receiver) void {
        const registration = self.route orelse return;
        const removed = self.owner.router.unregister(registration);
        std.debug.assert(removed);
        self.route = null;
    }

    /// Missing delivery leaves the route open. After delivery, drain it
    /// before preparation. On uncertain publication close this receiver
    /// and try openManagedReplacementIncoming against fresh authority.
    pub fn publish(self: *Receiver, target: Target, files: Files) !void {
        if (self.route == null) return error.InvalidReplicaState;
        const plan = self.plan;
        const a = plan.alloc;
        try plan.requireReady(files.sealed_manifest);
        self.drain();
        const bound = try self.owner.require(a, target, &self.cut);
        var request = target.request.*;
        request.operator_secret = bound.keys.operator_secret;
        request.field_keyring_path = bound.keys.field_keyring_path;
        var candidate = try managed.Replica.prepareIncomingGeneration(a, plan.io, bound.node, target.placement, plan, .{
            .authorization = request.authorization,
            .ticket = request.ticket,
            .operator_secret = request.operator_secret,
            .field_keyring_path = request.field_keyring_path,
            .history = request.history,
            .sealed_manifest = files.sealed_manifest,
            .projection_path = files.projection_path,
            .primary_path = files.primary_path,
        });
        defer candidate.deinit();
        try candidate.replay(a, plan);
        const fresh = try self.owner.require(a, target, &self.cut);
        if (fresh.live.catalog_revision < bound.live.catalog_revision) return error.CheckpointActivationChanged;
        try candidate.publish(a, plan, &request);
    }

    pub fn deinit(self: *Receiver) void {
        const a = self.plan.alloc;
        self.drain();
        self.link.deinit();
        self.plan.destroy();
        self.owner.release(self.owner.router, self.cut.ref.data_group);
        a.destroy(self);
    }
};

test "managed replacement control learner bridge requires current reporters and a live private route" {
    const t = std.testing;
    const voters = [_]u64{ 1, 2, 4 };
    var live: change.Observation = .{ .catalog_revision = 16, .count = voters.len };
    live.reporters[0..3].* = .{ 8, 9, 3 };
    try requireReporters(&live, 16, &voters, 2, 9, 4, 3);
    try t.expectError(error.PlacementIdentityMismatch, requireReporters(&live, 16, &voters, 3, 9, 4, 3));
    try t.expectError(error.CheckpointActivationChanged, requireReporters(&live, 17, &voters, 2, 9, 4, 3));
    try t.expectError(error.CheckpointActivationChanged, requireReporters(&live, 16, &voters, 4, 3, 4, 3));
    live.reporters[1] = 7;
    try t.expectError(error.StoreRootEnrollmentChanged, requireReporters(&live, 16, &voters, 2, 9, 4, 3));
    live.reporters[2] = 5;
    try t.expectError(error.StoreRootEnrollmentChanged, requireReporters(&live, 16, &voters, 2, 7, 4, 3));

    var server: runtime.DataServer = undefined;
    server.managed_file_running = .init(true);
    const target: Target = undefined;
    const cut: Cut = undefined;
    try t.expectError(error.ReadUnavailable, server.beginManagedLearnerTransfer(target, &cut, &.{}));
    var mount: Mount = undefined;
    mount.alloc = t.allocator;
    mount.link.io = t.io;
    mount.driver.lock = .init;
    mount.driver.observer = null;
    try t.expectError(error.ReadUnavailable, capture(&mount, target));
    mount.link.voter_ids = &.{};
    try t.expectError(error.ReadUnavailable, send(&mount, target, &cut));
    var receiver: Receiver = undefined;
    receiver.route = null;
    try t.expectError(error.InvalidReplicaState, receiver.publish(target, undefined));
}
