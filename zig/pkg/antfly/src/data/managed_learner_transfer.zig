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
const file = @import("../metadata/managed_table_file.zig");
const membership = @import("managed_membership_round.zig");
const Mount = runtime.IncomingLearnerMount;
const A = std.mem.Allocator;

/// Borrow the signed enrollment only for the duration of a call. The
/// incoming server supplies its own policy keys and storage handles.
pub const Target = struct {
    placement: managed.StoragePlacement,
    request: *const managed.Replica.IncomingMount,
};

/// Public destination description. The donor supplies every voter, verifier
/// and endpoint from its own authenticated mount. The wrapping digest only
/// correlates the response; the incoming owner checks its independent pin.
pub const Recipient = struct {
    ref: change.Reference,
    catalog_revision: u64,
    reporter: u64,
    offer: file.ReservationOffer,
    wrapping_sha256: [32]u8,

    pub const max_bytes = file.max_offer_bytes + 1024;

    fn require(self: *const Recipient, a: A, replacement: successor.Replacement, prepared: *const successor.Prepared) !void {
        const plan = self.offer.plan;
        if (self.ref.data_group != prepared.cut.group or !std.meta.eql(self.ref.operation, prepared.operation) or
            self.catalog_revision < prepared.authorized_revision or std.mem.allEqual(u8, &self.wrapping_sha256, 0))
            return error.CheckpointActivationChanged;
        if (self.reporter == 0 or plan.replica_id == 0 or plan.replica_id > prepared.count)
            return error.StoreRootEnrollmentChanged;
        const i: usize = @intCast(plan.replica_id - 1);
        if (prepared.before[i] == prepared.after[i]) return error.StoreRootEnrollmentChanged;
        const next = replacement.successor;
        const member = &next.replicas[i];
        try self.offer.verify(a, .{
            .scope = next.scope,
            .cohort_digest = prepared.successor,
            .slot = .{ .identity = member.identity, .replica_id = i + 1 },
            .pq_key_id = member.activation_key_id,
        }, &prepared.keys[i]);
    }
};

/// Run on the incoming owner. No local configuration, history, callbacks or
/// signer material are needed to request transfer from another process.
pub fn recipient(target: Target, a: A) !Recipient {
    const request = target.request;
    const prepared = try request.require(a, target.placement);
    return .{
        .ref = .{ .data_group = prepared.cut.group, .operation = prepared.operation },
        .catalog_revision = prepared.catalog_revision,
        .reporter = request.ticket.reporter,
        .offer = request.authorization.offer,
        .wrapping_sha256 = request.authorization.wrapping_sha256,
    };
}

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
    plan: file.Plan,
    wrapping_sha256: [32]u8,

    fn check(self: *const Cut, a: A, target: Target, live: *const change.Observation) !successor.Prepared {
        const request = target.request;
        const prepared = try request.require(a, target.placement);
        if (self.catalog_revision < prepared.authorized_revision or self.ref.data_group != prepared.cut.group or
            !std.meta.eql(self.ref.operation, prepared.operation) or
            !std.meta.eql(self.plan, request.ticket.entry.plan) or self.recipient_reporter != request.ticket.reporter or
            !std.meta.eql(self.wrapping_sha256, request.authorization.wrapping_sha256))
            return error.CheckpointActivationChanged;
        try requireReporters(live, @max(self.catalog_revision, prepared.catalog_revision), prepared.after[0..prepared.count], self.leader.node, self.source_reporter, request.owner.node, self.recipient_reporter);
        return prepared;
    }
};

fn requireReporters(live: *const change.Observation, revision: u64, voters: []const u64, source: u64, sender: u64, destination: u64, destination_reporter: u64) !void {
    try live.validate();
    if (live.catalog_revision < revision or live.count != voters.len or source == destination)
        return error.CheckpointActivationChanged;
    const from = std.mem.indexOfScalar(u64, voters, source) orelse return error.PlacementIdentityMismatch;
    const to = std.mem.indexOfScalar(u64, voters, destination) orelse return error.PlacementIdentityMismatch;
    if (live.reporters[from] != sender or live.reporters[to] != destination_reporter) return error.StoreRootEnrollmentChanged;
}

const Capture = struct {
    cut: Cut,
    owner: @import("../raft/storage/wal_replica_state.zig").WalReplicaState.PlacementOwner,
    prefix: learner.Transfer,
};

fn requireObserver(mount: *Mount) !membership.Observer {
    const io = mount.link.io;
    const driver = &mount.driver;
    try driver.lock.lock(io);
    defer driver.lock.unlock(io);
    return driver.observer orelse error.ReadUnavailable;
}

fn localRecipient(mount: *Mount, target: Target) !Recipient {
    _ = try requireObserver(mount);
    try mount.floor.require(target.request.authorization.replacement);
    return recipient(target, mount.alloc);
}

/// The owner lock protects the driver's mutable voter reporters. A changed
/// registration must be refreshed by the membership driver before sending.
fn requireLive(mount: *Mount, live: *const change.Observation, info: *const Recipient, revision: u64) !void {
    const driver = &mount.driver;
    const prepared = &driver.prepared;
    const floor = @max(revision, info.catalog_revision, prepared.catalog_revision);
    if (prepared.count > prepared.after.len or prepared.voters.len != prepared.count) return error.CheckpointActivationChanged;
    try requireReporters(live, floor, prepared.after[0..prepared.count], mount.link.local_node, driver.local_reporter, info.offer.plan.identity.node_id, info.reporter);
    for (prepared.voters, live.reporters[0..live.count]) |voter, reporter| {
        if (voter.reporter != reporter) return error.StoreRootEnrollmentChanged;
    }
}

fn capturePrefix(mount: *Mount, info: *const Recipient, context: ?membership.Observer.Context) !Capture {
    const a = mount.alloc;
    const io = mount.link.io;
    const driver = &mount.driver;
    const observer = try requireObserver(mount);
    const replacement = driver.replacement;
    try mount.floor.require(replacement);
    const prepared = try replacement.prepare(a);
    try info.require(a, replacement, &prepared);
    if (!std.meta.eql(info.ref, driver.ref)) return error.CheckpointActivationChanged;
    const live = try observer.observe(a, driver.ref, context);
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
    try requireLive(mount, &live, info, prepared.catalog_revision);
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
            .recipient_reporter = info.reporter,
            .plan = info.offer.plan,
            .wrapping_sha256 = info.wrapping_sha256,
        },
        .owner = slot.owner,
        .prefix = prefix,
    };
}

/// Call after learner admission, before joint entry. A later send must
/// re-establish the exact same leader and durable applied position.
pub fn capture(mount: *Mount, target: Target) !Cut {
    const info = try localRecipient(mount, target);
    return captureFor(mount, &info);
}

pub fn captureFor(mount: *Mount, recipient_info: *const Recipient) !Cut {
    return captureControlled(mount, recipient_info, null);
}

pub fn captureControlled(mount: *Mount, recipient_info: *const Recipient, context: ?membership.Observer.Context) !Cut {
    if (context) |caller| try caller.ensureActive();
    const info = recipient_info.*;
    var captured = try capturePrefix(mount, &info, context);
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
    const info = try localRecipient(mount, target);
    return sendTo(mount, &info, expected);
}

pub fn sendTo(mount: *Mount, recipient_info: *const Recipient, expected: *const Cut) !void {
    return sendControlled(mount, recipient_info, expected, null);
}

pub fn sendControlled(mount: *Mount, recipient_info: *const Recipient, expected: *const Cut, context: ?membership.Observer.Context) !void {
    if (context) |caller| try caller.ensureActive();
    const link = &mount.link;
    const a = mount.alloc;
    const info = recipient_info.*;
    var current = try capturePrefix(mount, &info, context);
    defer current.prefix.deinit(a);
    const replacement = mount.driver.replacement;
    if (expected.catalog_revision < replacement.authorized_revision or current.cut.catalog_revision < expected.catalog_revision)
        return error.CheckpointActivationChanged;
    var selected = current.cut;
    selected.catalog_revision = expected.catalog_revision;
    if (!std.meta.eql(selected, expected.*)) return error.CheckpointActivationChanged;

    const endpoints = try a.alloc(wire.Endpoint, link.voter_ids.len);
    defer a.free(endpoints);
    var count: usize = 0;
    for (link.voter_ids) |node| {
        if (node == link.local_node) continue;
        endpoints[count] = .{ .node_id = node, .base_uri = try link.checkpointDonorBase(node) };
        count += 1;
    }
    var sender = try wire.Link.initMembership(a, link.io, mount.driver.local_root, replacement, current.owner, endpoints[0..count], link.executor, .{ .ptr = mount, .accept = reject }, link.max_bytes);
    defer sender.deinit();
    // Wait outside the Raft lock, then recheck the catalog, reporter set
    // and exact leader cut after any in-flight delivery has drained.
    const delivery = try link.reserveLearnerDelivery(current.prefix.message.to);
    defer delivery.release();
    const observer = try requireObserver(mount);
    const live = try observer.observe(a, mount.driver.ref, context);
    {
        try mount.driver.lock.lock(link.io);
        defer mount.driver.lock.unlock(link.io);
        try mount.floor.require(replacement);
        try requireLive(mount, &live, &info, current.cut.catalog_revision);
        const group = mount.host.raft.host.runtime_host.group(link.group) orelse return error.UnknownGroup;
        const leader = &group.raw_node.raft;
        const status = leader.status();
        if (status.soft.role != .leader or status.soft.leader_id != selected.leader.node or
            status.hard.current_term != selected.leader.term or status.applied_index != selected.leader.applied_index or
            status.last_index != status.applied_index or leader.lead_transferee != null or
            leader.pending_snapshot != null or leader.snapshot_in_progress) return error.PlacementNotReady;
    }
    if (context) |caller| try caller.ensureActive();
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
