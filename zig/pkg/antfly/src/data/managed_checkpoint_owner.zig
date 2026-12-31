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

//! One authenticated, resumable voter action. The operator carries only
//! public commitments, encrypted frames and evidence of publication. All
//! credentials, locations, file plans and Raft positions are local facts.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const change = @import("../metadata/managed_checkpoint_change.zig");
const assignment = @import("../metadata/managed_checkpoint_assignment.zig");
const successor = @import("../metadata/managed_checkpoint_successor.zig");
const Routes = @import("../metadata/http_routes.zig").Routes;
const managed = @import("managed_replica.zig");
const reservation = @import("managed_successor_reservation.zig");
const transfer = @import("managed_learner_transfer.zig");
const stream = @import("storage/managed_checkpoint_transfer.zig");
const donor = @import("storage/managed_checkpoint_donor.zig");
const conversion = @import("storage/managed_checkpoint_conversion.zig");
const wire = @import("storage/managed_apply_snapshot.zig");
const local = @import("antfly_local_sources");
const runtime = @import("runtime.zig");
const Context = local.api_operation.RequestContext;
const A = std.mem.Allocator;
const base64 = std.base64.standard_no_pad;
const Slot = @FieldType(stream.Binding, "phase");

pub const Envelope = struct {
    seal: successor.Seal,
    manifest: []const u8,
};

pub const Chunk = struct {
    request: stream.Request,
    data: []const u8,
    proof: stream.FrameProof,

    pub fn decode(self: *const Chunk, a: A) !stream.Chunk {
        const size = base64.Decoder.calcSizeForSlice(self.data) catch return error.InvalidArgument;
        if (size == 0 or size > stream.max_chunk_bytes) return error.InvalidArgument;
        const bytes = try a.alloc(u8, size);
        errdefer a.free(bytes);
        base64.Decoder.decode(bytes, self.data) catch return error.InvalidArgument;
        return .{ .request = self.request, .bytes = bytes, .proof = self.proof };
    }

    pub fn encode(a: A, frame: *const stream.Chunk) !Chunk {
        if (frame.bytes.len == 0 or frame.bytes.len > stream.max_chunk_bytes) return error.InvalidArgument;
        const encoded = try a.alloc(u8, base64.Encoder.calcSize(frame.bytes.len));
        return .{ .request = frame.request, .data = base64.Encoder.encode(encoded, frame.bytes), .proof = frame.proof };
    }
};

pub const Action = union(enum) {
    // No metadata write commands and no free-standing signing RPC.
    status,
    open,
    advance,
    capture: transfer.Recipient,
    listen: transfer.Cut,
    send: struct { recipient: transfer.Recipient, cut: transfer.Cut },
    start_source,
    start_converted: Envelope,
    fetch: struct { phase: Slot, request: stream.Request },
    receive: Chunk,
    discard: union(enum) { source, converted: successor.Seal },
    import_learner,
    convert,
    install: successor.Seal,
    ballot,
    approve,
    close,
    finish: struct {
        decision: successor.Decision,
        archive: change.ObservedArchive,
        // A cold outgoing voter no longer has a bootstrap ticket. Original
        // voters use the predecessor, the incoming host uses the successor.
        roster: @import("../metadata/managed_replica_cohort.zig").Cohort,
    },
};

pub const Step = struct { ref: change.Reference, action: Action };
pub const Request = union(enum) {
    seal: struct { data_group: u64, store_id: u64 },
    plan: struct { sealed: successor.Seal, outgoing_node: u64, incoming_store: u64 },
    step: Step,

    pub fn parse(a: A, bytes: []const u8) !std.json.Parsed(Request) {
        if (bytes.len > Routes.checkpoint_owner_max_bytes) return error.RequestTooLarge;
        const parsed = record_reader.parseFromSlice(Request, a, bytes, .{
            .duplicate_field_behavior = .@"error",
            .ignore_unknown_fields = false,
        }) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidArgument;
        errdefer parsed.deinit();
        switch (parsed.value) {
            .seal => |s| if (s.store_id == 0 or !local.common_group_ids.isDataGroupId(s.data_group)) return error.InvalidArgument,
            .plan => |s| if (s.outgoing_node == 0 or s.incoming_store == 0 or !local.common_group_ids.isDataGroupId(s.sealed.cut.group) or
                s.sealed.cut.donor == s.outgoing_node or s.sealed.cut.donor == 0) return error.InvalidArgument,
            .step => |*s| {
                try s.ref.validate();
                switch (s.action) {
                    .listen => |*cut| if (!std.meta.eql(s.ref, cut.ref)) return error.CheckpointActivationChanged,
                    .capture => |*recipient| if (!std.meta.eql(s.ref, recipient.ref)) return error.CheckpointActivationChanged,
                    .send => |*send| if (!std.meta.eql(s.ref, send.cut.ref) or !std.meta.eql(s.ref, send.recipient.ref)) return error.CheckpointActivationChanged,
                    .install => |*seal| if (seal.cut.group != s.ref.data_group) return error.CheckpointActivationChanged,
                    .start_converted => |*input| {
                        if (input.seal.cut.group != s.ref.data_group or input.manifest.len == 0 or input.manifest.len > change.max_manifest)
                            return error.InvalidArgument;
                    },
                    .finish => |*f| {
                        if (f.archive.revision == 0 or std.mem.allEqual(u8, &f.archive.checksum, 0) or f.decision.sealed.cut.group != s.ref.data_group)
                            return error.InvalidArgument;
                        _ = try f.decision.encode();
                    },
                    else => {},
                }
            },
        }
        return parsed;
    }
};

// Only this narrow set can leave the server. In particular a private mount,
// Reservation, Ticket, observer or checkpoint path cannot be serialized.
pub const Response = union(enum) {
    sealed: Envelope,
    current: successor.Current,
    status: struct {
        node: u64,
        role: enum { incoming, survivor, outgoing },
        mounted: bool,
        listening: bool,
        leader: u64,
        term: u64,
        applied: u64,
        replicated_phase: ?@import("../metadata/managed_membership_intent.zig").Phase = null,
        recipient: ?transfer.Recipient = null,
    },
    advance: @import("managed_membership_round.zig").Progress,
    cut: transfer.Cut,
    next: ?stream.Request,
    chunk: Chunk,
    staged: successor.Recipient,
    progress: change.Progress,
    ballot: struct { current: successor.Current, ballot: change.Ballot },
    done: bool,

    pub fn encode(self: *const Response, a: A) ![]u8 {
        const bytes = try std.json.Stringify.valueAlloc(a, self.*, .{});
        errdefer a.free(bytes);
        if (bytes.len > Routes.checkpoint_owner_max_bytes) return error.RequestTooLarge;
        return bytes;
    }
};

/// One synchronous owner call shares the operator deadline and both sources
/// of cancellation. The one-second cohort heartbeat budget does not apply to
/// durable installation or approval, which also wait for Raft application.
pub const CallBudget = struct {
    request: Context,
    shutdown: *const std.atomic.Value(bool),

    pub fn init(request: Context, shutdown: *const std.atomic.Value(bool)) !CallBudget {
        if (!request.setting_admin) return error.Forbidden;
        if (shutdown.load(.acquire)) return error.ReadUnavailable;
        var bounded = try request.platformDeadline();
        const limit = @import("antfly_platform").time.monotonicNs() +| 30 * std.time.ns_per_s;
        bounded.deadline_io = null;
        bounded.deadline_ns = @min(bounded.deadline_ns orelse limit, limit);
        return .{ .request = bounded, .shutdown = shutdown };
    }

    fn canceled(raw: *const anyopaque) bool {
        const self: *const CallBudget = @ptrCast(@alignCast(raw));
        return self.shutdown.load(.acquire) or self.request.cancellation.isCancelled();
    }

    fn check(raw: *const anyopaque) anyerror!void {
        const self: *const CallBudget = @ptrCast(@alignCast(raw));
        if (self.shutdown.load(.acquire)) return error.Canceled;
        try self.request.cancellation.check();
    }

    pub fn context(self: *const CallBudget) Context {
        var result = self.request;
        result.cancellation = .{ .ptr = self, .is_cancelled_fn = canceled, .check_fn = check };
        return result;
    }
};

/// Status and file replication share a store with the periodic provisioning
/// sweep. Wait only for admission. Once admitted, invoke the owner action
/// exactly once. The caller must release the flag on every exit.
pub fn acquireFiles(running: *std.atomic.Value(bool), context: Context, io: std.Io) !void {
    while (true) {
        const remaining = try context.remainingTimeoutMs();
        if (running.cmpxchgStrong(false, true, .acq_rel, .acquire) == null) return;
        const ms = remaining orelse return error.ReadUnavailable;
        try io.sleep(.fromMilliseconds(@min(5, ms)), .awake);
    }
}

test "managed checkpoint activation owner waits only before file admission and preserves the original budget" {
    const t = std.testing;
    const Probe = struct {
        running: std.atomic.Value(bool) = .init(true),
        checks: usize = 0,
        cancel: bool = false,

        fn check(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            if (self.checks == 2) {
                if (self.cancel) return error.Canceled;
                // The background sweep releases between two admission checks.
                self.running.store(false, .release);
            }
        }
    };
    var probe = Probe{};
    const context: Context = .{
        .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 5 * std.time.ns_per_s,
        .cancellation = .{ .ptr = &probe, .check_fn = Probe.check },
    };
    try acquireFiles(&probe.running, context, t.io);
    try t.expectEqual(@as(usize, 2), probe.checks);
    try t.expect(probe.running.load(.acquire));

    probe = .{ .cancel = true };
    try t.expectError(error.Canceled, acquireFiles(&probe.running, context, t.io));
    try t.expect(probe.running.load(.acquire));
    try t.expectError(error.ReadUnavailable, acquireFiles(&probe.running, .{}, t.io));
    probe.running.store(false, .release);
    try t.expectError(error.DeadlineExceeded, acquireFiles(&probe.running, .{ .deadline_ns = 0 }, t.io));
    try t.expect(!probe.running.load(.acquire));
}

test "managed checkpoint activation owner preserves one request budget through approval" {
    const t = std.testing;
    var shutdown = std.atomic.Value(bool).init(false);
    var disconnect = std.atomic.Value(bool).init(false);
    try t.expectError(error.Forbidden, CallBudget.init(.{}, &shutdown));
    try t.expectError(error.DeadlineExceeded, CallBudget.init(.{ .setting_admin = true, .deadline_ns = 0 }, &shutdown));
    const end = @import("antfly_platform").time.monotonicNs() +| 12 * std.time.ns_per_s;
    const budget = try CallBudget.init(.{
        .setting_admin = true,
        .deadline_ns = end,
        .cancellation = .fromAtomic(&disconnect),
    }, &shutdown);
    const call = budget.context();
    try t.expectEqual(end, call.deadline_ns.?);
    try t.expectEqual(end, budget.context().deadline_ns.?);
    try call.ensureActive();
    disconnect.store(true, .release);
    try t.expect(call.isCancellationRequested());
    try t.expectError(error.Canceled, call.ensureActive());
    disconnect.store(false, .release);
    const bounded = try CallBudget.init(.{ .setting_admin = true }, &shutdown);
    try t.expect(bounded.context().deadline_ns.? > end);
    shutdown.store(true, .release);
    try t.expect(bounded.context().isCancellationRequested());
    try t.expectError(error.Canceled, call.ensureActive());
    try t.expectError(error.ReadUnavailable, CallBudget.init(.{ .setting_admin = true }, &shutdown));
}

/// The allocator belongs to the server. Never retain an HTTP request,
/// its deadline, a borrowed peer endpoint or a caller's secret.
pub const State = struct {
    const Self = @This();
    const Mount = runtime.IncomingLearnerMount;
    const Chain = @import("managed_archive_recovery.zig").Chain;
    const Floor = @import("managed_learner.zig").Floor;
    const RetainedFloor = @import("../raft/transport/managed_checkpoint_signer.zig").RetainedFloor;
    const Sender = struct {
        phase: Slot,
        stream: stream.Sender,
    };
    alloc: A,
    io: std.Io,
    directory: []u8,
    ref: change.Reference,
    node: managed.Node,
    revision: u64,
    assignment: std.json.Parsed(assignment.Assignment),
    history: Chain = .{},
    retained: RetainedFloor = .{},
    reservation: ?reservation.Reservation = null,
    mount: ?*Mount = null,
    receiver: ?*transfer.Receiver = null,
    receiving: ?stream.Receiver = null,
    sending: ?Sender = null,

    pub fn destroy(self: *Self) void {
        const a = self.alloc;
        if (self.receiver) |value| value.deinit();
        if (self.mount) |value| value.deinit();
        if (self.receiving) |*value| value.deinit();
        if (self.sending) |*value| value.stream.deinit();
        self.history.deinit(a);
        self.assignment.deinit();
        a.free(self.directory);
        a.destroy(self);
    }

    pub fn floor(self: *Self) Floor {
        return .{ .observed = self.assignment.value.start.predecessor, .retained = &self.retained };
    }

    pub fn original(self: *const Self) ?usize {
        for (self.assignment.value.previous.replicas, 0..) |member, i|
            if (member.identity.node_id == self.node.node_id) return i;
        return null;
    }

    pub fn successorSlot(self: *const Self) ?usize {
        for (self.assignment.value.start.next.replicas, 0..) |member, i|
            if (member.identity.node_id == self.node.node_id) return i;
        return null;
    }

    pub fn incoming(self: *const Self) !managed.Replica.IncomingMount {
        if (self.reservation == null) return error.PlacementIdentityMismatch;
        var request = try self.reservation.?.mount();
        request.history = self.history.history;
        return request;
    }

    pub fn target(self: *const Self, request: *const managed.Replica.IncomingMount) transfer.Target {
        return .{ .placement = self.reservation.?.placement, .request = request };
    }

    pub fn mounted(self: *const Self) !*Mount {
        const mount = self.mount orelse return error.ReadUnavailable;
        try mount.requireCurrent();
        return mount;
    }

    pub fn status(self: *const Self, a: A) !Response {
        const learner = self.original() == null;
        var result = Response{ .status = .{
            .node = self.node.node_id,
            .role = if (learner) .incoming else if (self.successorSlot() != null) .survivor else .outgoing,
            .mounted = self.mount != null,
            .listening = self.receiver != null,
            .leader = 0,
            .term = 0,
            .applied = 0,
        } };
        if (learner) {
            const request = try self.incoming();
            result.status.recipient = try transfer.recipient(self.target(&request), a);
        }
        if (self.mount) |mount| {
            try mount.driver.lock.lock(self.io);
            defer mount.driver.lock.unlock(self.io);
            try mount.requireCurrent();
            const group = mount.host.raft.host.runtime_host.group(self.ref.data_group) orelse return error.ReadUnavailable;
            const engine = &group.raw_node.raft;
            const raft = engine.status();
            result.status.leader = raft.soft.leader_id orelse 0;
            result.status.term = raft.hard.current_term;
            const replica = &mount.host.replica;
            result.status.applied = @min(raft.applied_index, replica.wal.durableCompletedAppliedIndex());
            const slot = replica.membership_slot orelse return error.PlacementNotReady;
            result.status.replicated_phase = try mount.driver.prepared.replicatedPhase(a, &replica.wal, engine, slot.owner);
        }
        return result;
    }

    /// Recover the joint and final positions from the committed local WAL,
    /// including after a restart with intervening election no-ops.
    pub fn current(self: *const Self, a: A, replacement: successor.Replacement) !successor.Current {
        const mount = try self.mounted();
        try mount.driver.lock.lock(self.io);
        defer mount.driver.lock.unlock(self.io);
        try mount.floor.require(replacement);
        const replica = &mount.host.replica;
        const slot = replica.membership_slot orelse return error.PlacementNotReady;
        const raft = mount.host.raft.host.raftStatus(self.ref.data_group) orelse return error.ReadUnavailable;
        return replacement.mounted(a, &replica.wal, raft, slot.owner);
    }

    fn checkConverted(self: *const Self, a: A, replacement: successor.Replacement, seal: successor.Seal) !void {
        const prepared = try replacement.prepare(a);
        const cut = seal.cut;
        if (!std.meta.eql(self.ref.operation, prepared.operation) or
            !std.meta.eql(cut.cohort, prepared.successor) or cut.group != self.ref.data_group or
            std.mem.indexOfScalar(u64, prepared.after[0..prepared.count], cut.donor) == null or
            std.mem.indexOfScalar(u64, prepared.before[0..prepared.count], cut.donor) == null)
            return error.CheckpointActivationChanged;
        const exit = (try self.current(a, replacement)).membership;
        if (cut.index < exit.exit_index or cut.term < exit.exit_term or
            (cut.index == exit.exit_index and cut.term != exit.exit_term))
            return error.MembershipEntryUnavailable;
    }

    fn binding(self: *const Self, phase: Slot, seal: successor.Seal) stream.Binding {
        return .{ .ref = self.ref, .phase = if (phase == .source) .source else .converted, .seal = seal };
    }

    fn start(self: *Self, a: A, authority: wire.Authority, replacement: successor.Replacement, converted: ?Envelope, context: Context) !Response {
        const original_seal = self.assignment.value.start.sealed;
        const input = converted orelse Envelope{
            .seal = original_seal,
            .manifest = self.assignment.value.start.source_manifest,
        };
        if (self.successorSlot() == null) return error.PlacementIdentityMismatch;
        if (converted != null) try self.checkConverted(a, replacement, input.seal);
        const key = self.binding(if (converted != null) .converted else .source, input.seal);
        _ = try stream.Enrollment.resolve(replacement, key, self.node.node_id);
        if (self.receiving) |*previous| {
            if (previous.binding.phase == key.phase and !std.meta.eql(previous.binding, key))
                return error.CheckpointActivationChanged;
            if (previous.binding.phase != key.phase and (previous.closed or previous.next() != null))
                return error.InvalidSnapshot;
            previous.deinit();
            self.receiving = null;
        }
        self.receiving = try stream.Receiver.open(self.alloc, self.io, self.directory, authority, key, self.node.node_id, input.manifest, context);
        return self.next(context);
    }

    fn next(self: *const Self, context: Context) !Response {
        const pending = self.receiving.?.next();
        if (pending == null) _ = try self.receiving.?.finish(context);
        return .{ .next = pending };
    }

    fn fetch(self: *Self, a: A, authority: wire.Authority, replacement: successor.Replacement, phase: Slot, request: stream.Request, context: Context) !Response {
        if (self.sending) |*old| {
            if (old.phase != phase) {
                old.stream.deinit();
                self.sending = null;
            }
        }
        if (self.sending == null) {
            const slot: donor.Slot = if (phase == .source) .{ .source = replacement.sealed } else .{ .converted = self.ref };
            var stored = (try donor.load(a, self.io, self.directory, authority, slot, context)) orelse return error.NotFound;
            defer stored.deinit(a);
            const key = self.binding(phase, stored.seal);
            if (phase == .source) {
                if (self.node.node_id != replacement.sealed.cut.donor or !std.meta.eql(stored.seal, replacement.sealed))
                    return error.CheckpointActivationChanged;
                self.sending = .{ .phase = phase, .stream = try stream.Sender.open(a, self.io, authority, key, stored.files, context) };
            } else {
                try self.checkConverted(a, replacement, stored.seal);
                const view = try convertedView(a, authority, stored.seal, stored.files);
                self.sending = .{ .phase = phase, .stream = try stream.Sender.openConverted(a, self.io, authority, key, &view, context) };
            }
        }
        const sender = &self.sending.?.stream;
        const enrollment = try stream.Enrollment.resolve(replacement, sender.binding, request.recipient);
        const origin: stream.Origin = .{ .alloc = a, .root = self.node.replica_root_dir, .node = self.node.node_id };
        const scratch = try a.alloc(u8, stream.max_chunk_bytes);
        defer a.free(scratch);
        const frame = try sender.read(origin, enrollment, request, scratch, context);
        return .{ .chunk = try Chunk.encode(a, &frame) };
    }

    // These views borrow the authenticated donor or receiver's files. Only
    // the actual owner may delete a staging path, including on retry.
    fn convertedView(a: A, authority: wire.Authority, seal: successor.Seal, files: transfer.Files) !conversion.Converted {
        const reopened = try successor.Seal.open(a, authority, seal.cut, files.sealed_manifest);
        if (!std.meta.eql(reopened, seal)) return error.CheckpointActivationChanged;
        return .{
            .selection = .{ .cut = seal.cut, .manifest_sha256 = seal.manifest_sha256 },
            .manifest = try authority.openCohortManifest(a, seal.cut, files.sealed_manifest),
            .sealed_manifest = files.sealed_manifest,
            .projection_path = files.projection_path,
            .primary_path = files.primary_path,
        };
    }

    pub fn receiveFiles(self: *const Self, phase: Slot, context: Context) !transfer.Files {
        if (self.receiving) |*rx| {
            if (rx.binding.phase != phase)
                return error.CheckpointActivationChanged;
            return rx.finish(context);
        }
        return error.ReadUnavailable;
    }

    pub fn fileAction(self: *Self, a: A, authority: wire.Authority, replacement: successor.Replacement, action: *const Action, context: Context) !Response {
        switch (action.*) {
            .fetch => |query| return self.fetch(a, authority, replacement, query.phase, query.request, context),
            .start_source => return self.start(a, authority, replacement, null, context),
            .start_converted => |input| return self.start(a, authority, replacement, input, context),
            .receive => |*frame| {
                const rx = if (self.receiving) |*active| active else return error.ReadUnavailable;
                const enrollment = try stream.Enrollment.resolve(replacement, rx.binding, self.node.node_id);
                const chunk = try frame.decode(a);
                defer a.free(chunk.bytes);
                try rx.accept(enrollment, &chunk, context);
                return self.next(context);
            },
            .discard => |which| {
                const key = switch (which) {
                    .source => self.binding(.source, replacement.sealed),
                    .converted => |seal| self.binding(.converted, seal),
                };
                if (self.receiving) |*rx| {
                    if (!std.meta.eql(rx.binding, key)) return error.CheckpointActivationChanged;
                    rx.deinit();
                    self.receiving = null;
                }
                try key.cleanup(a, self.io, self.directory);
                return .{ .done = true };
            },
            else => return error.InvalidArgument,
        }
    }

    // Preserve the one immutable conversion across elections. The original
    // donor can disappear after this step. Any survivor holding both source
    // files may convert as long as metadata still identifies that operation.
    pub fn convert(self: *Self, a: A, authority: wire.Authority, replacement: successor.Replacement, primary: []const u8, context: Context) !Response {
        const mount = try self.mounted();
        if (self.original() == null or self.successorSlot() == null) return error.PlacementIdentityMismatch;
        const slot: donor.Slot = .{ .converted = self.ref };
        if (try donor.load(a, self.io, self.directory, authority, slot, context)) |saved| {
            var retained = saved;
            defer retained.deinit(a);
            try self.checkConverted(a, replacement, saved.seal);
            return .{ .sealed = .{ .seal = saved.seal, .manifest = try a.dupe(u8, saved.files.sealed_manifest) } };
        }
        const version = try self.current(a, replacement);
        var source = if (self.node.node_id == replacement.sealed.cut.donor)
            try donor.load(a, self.io, self.directory, authority, .{ .source = replacement.sealed }, context)
        else
            null;
        defer if (source) |*stored| stored.deinit(a);
        const files = if (source) |stored| stored.files else try self.receiveFiles(.source, context);
        if (!std.mem.eql(u8, files.sealed_manifest, self.assignment.value.start.source_manifest))
            return error.CheckpointActivationChanged;
        var pin = capture: {
            try mount.driver.lock.lock(self.io);
            defer mount.driver.lock.unlock(self.io);
            try mount.requireCurrent();
            const raft = mount.host.raft.host.raftStatus(self.ref.data_group) orelse return error.ReadUnavailable;
            const replica = &mount.host.replica;
            const owner = (replica.membership_slot orelse return error.PlacementNotReady).owner;
            break :capture try conversion.capture(a, replica, version, raft, owner);
        };
        defer pin.deinit();
        const input = conversion.Source{ .primary_path = files.primary_path, .projection_path = files.projection_path, .sealed_manifest = files.sealed_manifest };
        var output = try pin.convert(a, self.io, authority, input, primary, context);
        defer output.deinit(a, self.io);
        const seal = try successor.Seal.open(a, authority, output.manifest.cut, output.sealed_manifest);
        try self.checkConverted(a, replacement, seal);
        try donor.save(a, self.io, self.directory, authority, slot, seal, .{
            .projection_path = output.projection_path,
            .primary_path = output.primary_path,
            .sealed_manifest = output.sealed_manifest,
        }, context);
        return .{ .sealed = .{ .seal = seal, .manifest = try a.dupe(u8, output.sealed_manifest) } };
    }

    /// All allocations here belong to the single-action arena. Reopen a
    /// local installation with null on retry if transfer already completed.
    pub fn convertedFiles(self: *const Self, a: A, authority: wire.Authority, seal: successor.Seal, context: Context) !?conversion.Converted {
        if (self.node.node_id == seal.cut.donor) {
            const stored = (try donor.load(a, self.io, self.directory, authority, .{ .converted = self.ref }, context)) orelse return null;
            if (!std.meta.eql(stored.seal, seal)) return error.CheckpointActivationChanged;
            return try convertedView(a, authority, seal, stored.files);
        }
        if (self.receiving) |*rx| {
            if (rx.binding.phase != .converted) return null;
            if (!std.meta.eql(rx.binding.seal, seal)) return error.CheckpointActivationChanged;
            return try convertedView(a, authority, seal, try rx.finish(context));
        }
        return null;
    }

    pub fn installRequest(self: *const Self, a: A, version: successor.Current, seal: successor.Seal) !managed.Replica.SuccessorInstall {
        if (self.reservation == null) return error.PlacementIdentityMismatch;
        return self.reservation.?.install(a, version, self.assignment.value.start.source_manifest, seal);
    }

    pub fn ballot(self: *const Self, a: A, authority: wire.Authority, replacement: successor.Replacement, recipients: []const successor.Recipient, context: Context) !Response {
        const mount = try self.mounted();
        const converted = if (self.receiving != null and self.receiving.?.binding.phase == .converted)
            self.receiving.?.binding.seal
        else blk: {
            var saved = (try donor.load(a, self.io, self.directory, authority, .{ .converted = self.ref }, context)) orelse return error.ReadUnavailable;
            defer saved.deinit(a);
            break :blk saved.seal;
        };
        const view = (try self.convertedFiles(a, authority, converted, context)) orelse return error.ReadUnavailable;
        const exit = try mount.driver.recoverExit(mount, replacement);
        const ballot_target = try successor.Target.init(converted, exit.current.voters, recipients);
        const decision = try exit.ballot(a, ballot_target);
        var version = exit.current;
        version.target = ballot_target;
        return .{ .ballot = .{
            .current = version,
            .ballot = .{ .decision = decision, .converted_manifest = view.sealed_manifest },
        } };
    }
};

pub const Snapshot = struct {
    const policy = local.common_config.primary_key_policy;
    ring: local.common_secret_keyring.Keyring,
    scope: [16]u8,

    /// Use an action arena. Sender and Receiver retain verified open files
    /// across calls, with no provider or HTTP allocator borrowed afterwards.
    pub fn resolve(a: A, io: std.Io, node: managed.Node, id: [16]u8, group: policy.SnapshotBinding) !Snapshot {
        const keys = try node.snapshot_registry.resolve(a, io, .{ .bytes = id }, group);
        return .{ .ring = .{ .alloc = a, .io = io, .path = keys.keyring_path }, .scope = keys.scope };
    }

    pub fn authority(self: *Snapshot) wire.Authority {
        return .{ .scope = self.scope, .provider = self.ring.provider() };
    }

    pub fn transferKeys(self: *const Snapshot) policy.SnapshotKeyring {
        return .{ .scope = self.scope, .keyring_path = self.ring.path };
    }
};

test "managed checkpoint activation owner protocol excludes credentials, paths and raw catalog writes" {
    const t = std.testing;
    const a = t.allocator;
    for ([_][]const u8{
        "{}",
        "{\"seal\":{\"data_group\":17,\"store_id\":2,\"path\":\"/not-a-peer\"}}",
        "{\"seal\":{\"data_group\":17,\"store_id\":2,\"store_id\":3}}",
        "{\"seal\":{\"data_group\":17,\"store_id\":2,\"operator_secret\":\"x\"}}",
        "{\"step\":{\"action\":{\"install\":{\"candidate\":{}}}}}",
        "{\"publish\":{}}",
        "{\"approve\":{}}",
    }) |bytes| try t.expectError(error.InvalidArgument, Request.parse(a, bytes));
    const query = Request{ .step = .{ .ref = .{ .data_group = 37, .operation = @splat(7) }, .action = .status } };
    const body = try std.json.Stringify.valueAlloc(a, query, .{});
    defer a.free(body);
    const parsed = try Request.parse(a, body);
    defer parsed.deinit();
    try t.expectEqualDeep(query, parsed.value);
}

test "managed checkpoint activation owner relays arbitrary ciphertext under one bounded frame" {
    const t = std.testing;
    const a = t.allocator;
    const payload = try a.alloc(u8, stream.max_chunk_bytes);
    defer a.free(payload);
    @memset(payload, 255);
    const offset: stream.Request = .{ .component = .primary, .transfer = @splat(5), .recipient = 7, .offset = 1 << 40 };
    const proof: stream.FrameProof = .{ .signature = @splat(5), .mldsa87 = @splat('A') };
    const frame = try Chunk.encode(a, &.{ .request = offset, .bytes = payload, .proof = proof });
    defer a.free(frame.data);
    const response: Response = .{ .chunk = frame };
    const body = try response.encode(a);
    defer a.free(body);
    try t.expect(body.len < Routes.checkpoint_owner_max_bytes);
    const decoded = try frame.decode(a);
    defer a.free(decoded.bytes);
    try t.expectEqualDeep(offset, decoded.request);
    try t.expectEqualSlices(u8, payload, decoded.bytes);
    try t.expectEqualDeep(proof, decoded.proof);
    try t.expect(std.mem.indexOf(u8, body, "\"public\"") == null);
    try t.expectError(error.InvalidArgument, (Chunk{ .data = "!", .request = offset, .proof = proof }).decode(a));

    // All other fields are valid. Neither an unsigned nor a classical-only
    // relay can enter the handler under the signed transfer format.
    for ([_][]const u8{ "", ",\"proof\":{\"signature\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}" }) |extra| {
        const missing = try std.mem.concat(a, u8, &.{
            "{\"step\":{\"ref\":{\"data_group\":37,\"operation\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"},\"action\":{\"receive\":{",
            "\"request\":{\"transfer\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\",\"component\":\"primary\",\"recipient\":7,\"offset\":0},\"data\":\"AQ\"",
            extra,
            "}}}}",
        });
        defer a.free(missing);
        try t.expectError(error.InvalidArgument, Request.parse(a, missing));
    }
}
