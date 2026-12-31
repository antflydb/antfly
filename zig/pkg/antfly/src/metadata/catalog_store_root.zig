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

//! Catalog operations authorized by a durable store-root identity.
//! Only the state machine can confirm enrollment, initial FK cleanup and
//! checkpoint approvals. Reconciliation never issues a second proposal.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const Session = @import("catalog_session.zig");
const protocol = @import("topology_protocol.zig");
const ProofPolicy = @import("hybrid_proof.zig").Policy;
const operation = @import("antfly_local_sources").api_operation;
const wire = @import("fk_initial_retirement_wire.zig");
const enrollment = @import("store_root_enrollment.zig");
const rollout = @import("managed_checkpoint_rollout.zig");
const change = @import("managed_checkpoint_change.zig");
const A = std.mem.Allocator;
const Context = operation.RequestContext;

// Re-enrollment also advances the proof policy for roots staged during a
// rolling upgrade. Only a decoder incompatibility permits an older policy.
fn activateStoreRootProofDecoders(svc: anytype, context: Context) !void {
    // A lifetime-aware data owner must register before the first child
    // reservation. Advertise that capability when the whole membership
    // understands it, retaining the proof-only floors on an older quorum.
    for ([_]u16{protocol.native_fk_lifetime_version} ++ ProofPolicy.enrollment_versions) |version| {
        Session.ensureDecoderActivation(svc, context, version) catch |err| switch (err) {
            error.TableTopologyProtocolUpgradeRequired => continue,
            else => return err,
        };
        return;
    }
    // Older membership can still stage a root at pq_store_root_version.
    // storeRootMutation independently requires that decoder before enrollment.
}

test "store root enrollment activates the newest supported proof policy" {
    const Probe = struct {
        ceiling: u16,
        unavailable_at: ?u16 = null,
        attempts: [1 + ProofPolicy.enrollment_versions.len]u16 = @splat(0),
        count: usize = 0,

        pub fn ensureCatalogDecoderActivation(self: *@This(), _: operation.RequestContext, required: u16) !void {
            self.attempts[self.count] = required;
            self.count += 1;
            if (self.unavailable_at == required) return error.ReadUnavailable;
            if (required > self.ceiling) return error.TableTopologyProtocolUpgradeRequired;
        }
    };
    const versions = [_]u16{
        protocol.native_fk_lifetime_version,
        protocol.native_reporter_pq_version,
        protocol.schema_validation_pq_version,
        protocol.logical_capture_pq_version,
        protocol.logical_collection_pq_version,
        protocol.native_initial_child_version,
        protocol.fk_generation_pq_version,
        protocol.index_ack_pq_version,
        protocol.sql_binding_pq_version,
        protocol.initial_fk_retirement_pq_version,
        protocol.managed_file_installation_pq_version,
        protocol.native_restore_mldsa87_version,
    };
    try std.testing.expectEqualSlices(u16, versions[1..], &ProofPolicy.enrollment_versions);
    const context: Context = .{ .deadline_ns = 1 };
    for (versions, 1..) |ceiling, expected| {
        var probe: Probe = .{ .ceiling = ceiling };
        try activateStoreRootProofDecoders(&probe, context);
        try std.testing.expectEqualSlices(u16, versions[0..expected], probe.attempts[0..probe.count]);
        var unavailable: Probe = .{ .ceiling = ceiling, .unavailable_at = ceiling };
        try std.testing.expectError(error.ReadUnavailable, activateStoreRootProofDecoders(&unavailable, context));
        try std.testing.expectEqualSlices(u16, versions[0..expected], unavailable.attempts[0..unavailable.count]);
    }
    var staging: Probe = .{ .ceiling = protocol.pq_store_root_version };
    try activateStoreRootProofDecoders(&staging, context);
    try std.testing.expectEqualSlices(u16, &versions, staging.attempts[0..staging.count]);
}

pub fn storeRootMutation(svc: anytype, alloc: std.mem.Allocator, context: Context, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
    const enroll = input == .store_root_enroll;
    if (enroll and !context.setting_admin) return error.Forbidden;
    if (!enroll and input != .fk_initial_retirement_ack) return error.InvalidArgument;
    try context.ensureActive();
    const replacement = enroll and input.store_root_enroll.replaces_root != null;
    if (enroll and input.store_root_enroll.mldsa87 == null) return error.InvalidStoreRootEnrollment;
    if (!enroll and input.fk_initial_retirement_ack.signed.mldsa87 == null) {
        // A released worker may observe an authenticated terminal receipt.
        // Keep that read out of the conditional submission and activation paths.
        try input.fk_initial_retirement_ack.validate(svc.metadata_group_id);
        const observer = try Session.readConsistent(svc, context);
        return observer.storeRootControlJson(alloc, svc.metadata_group_id, .{ .ack_status = input.fk_initial_retirement_ack });
    }
    if (enroll) try activateStoreRootProofDecoders(svc, context);
    const required = if (enroll) protocol.pq_store_root_version else ProofPolicy.initial_fk_retirement.version();
    const readiness = try svc.ensureTableTopologyProtocolReadyWithContext(context, @max(required, if (replacement) protocol.store_root_replacement_version else protocol.store_root_enrollment_version));
    return if (enroll)
        submit(svc, alloc, context, .preflight_enrollment, input.store_root_enroll, readiness)
    else
        submit(svc, alloc, context, .preflight_ack, input.fk_initial_retirement_ack, readiness);
}

pub fn storeRootPage(svc: anytype, alloc: std.mem.Allocator, context: Context, request: wire.SignedPageRequest) ![]u8 {
    try request.verify();
    try context.ensureActive();
    const store = try Session.readConsistent(svc, context);
    return store.storeRootControlJson(alloc, svc.metadata_group_id, .{ .authorized_page = request });
}

pub fn storeRootEnrollmentStatus(svc: anytype, alloc: std.mem.Allocator, context: Context, identity: enrollment.Identity) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try identity.validate();
    try context.ensureActive();
    const store = try Session.readConsistent(svc, context);
    return store.storeRootControlJson(alloc, svc.metadata_group_id, .{ .enrollment_status = identity });
}

pub fn storeRootPqPins(svc: anytype, alloc: std.mem.Allocator, context: Context, identities: [2]enrollment.Identity) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    for (identities) |identity| try identity.validate();
    try context.ensureActive();
    const store = try Session.readConsistent(svc, context);
    return store.storeRootControlJson(alloc, svc.metadata_group_id, .{ .pq_pins = identities });
}

pub fn startManagedCheckpointPolicy(service: anytype, a: std.mem.Allocator, context: Context, request: rollout.Start) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try request.validate();
    try context.ensureActive();
    try Session.ensureDecoderActivation(service, context, protocol.managed_checkpoint_pq_version);
    const store = try Session.readConsistent(service, context);
    const response = store.storeRootControlJson(a, service.metadata_group_id, .{ .plan_checkpoint_policy = request }) catch |err| switch (err) {
        error.ReadUnavailable => return error.CheckpointLeaderUnavailable,
        else => return err,
    };
    defer a.free(response);
    const parsed = try record_reader.parseFromSlice(rollout.StartPlan, a, response, .{});
    defer parsed.deinit();
    const plan = parsed.value;
    if (plan.needs_proposal) {
        const committed = try activateManagedCheckpointPolicy(service, a, context, .{ .begin = plan.result.collecting });
        a.free(committed);
    }
    return std.json.Stringify.valueAlloc(a, plan.result, .{});
}

pub fn activateManagedCheckpointPolicy(service: anytype, a: std.mem.Allocator, context: Context, command: rollout.Command) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    try Session.ensureDecoderActivation(service, context, protocol.managed_checkpoint_pq_version);
    return submit(service, a, context, .preflight_checkpoint_policy, command, {});
}

/// A successor command already contains a bounded, signed wire image.
/// Reuse those exact bytes through preflight, conditional commit and readback.
pub fn changeManagedCheckpoint(service: anytype, a: A, context: Context, bytes: []const u8) ![]u8 {
    if (!context.setting_admin) return error.Forbidden;
    try context.ensureActive();
    if (bytes.len == 0 or bytes.len > change.max_command_bytes) return error.CatalogCommandTooLarge;
    try Session.ensureDecoderActivation(service, context, protocol.managed_checkpoint_successor_version);
    return submit(service, a, context, .preflight_checkpoint_change, bytes, {});
}

// Preflight, encoding and readback are selected together. In particular a
// replacement must prove the prior root points to this exact successor. An
// enrollment status naming only the new root cannot establish that link.
fn submit(
    svc: anytype,
    alloc: A,
    context: Context,
    comptime check: std.meta.Tag(wire.Control),
    input: @FieldType(wire.Control, @tagName(check)),
    ready: anytype,
) ![]u8 {
    const store = try Session.readConsistent(svc, context);
    const successor = check == .preflight_checkpoint_change;
    const checkpoint = successor or check == .preflight_checkpoint_policy;
    const bytes = if (successor) input else try std.json.Stringify.valueAlloc(alloc, input, .{});
    defer if (!successor) alloc.free(bytes);
    const limit: usize = switch (check) {
        .preflight_enrollment => enrollment.max_command_bytes,
        .preflight_ack => 8192,
        .preflight_checkpoint_policy => rollout.max_command_bytes,
        .preflight_checkpoint_change => change.max_command_bytes,
        else => @compileError("expected a store-root preflight"),
    };
    if (bytes.len > limit) return error.CatalogCommandTooLarge;
    const command: @import("storage/mod.zig").TransitionCommand = switch (check) {
        .preflight_enrollment => .{ .apply_store_root_enrollment = bytes },
        .preflight_ack => .{ .ack_initial_fk_retirement = bytes },
        .preflight_checkpoint_policy => .{ .apply_managed_checkpoint_policy = bytes },
        .preflight_checkpoint_change => .{ .apply_managed_checkpoint_successor = bytes },
        else => unreachable,
    };
    svc.lockCatalogMutation();
    var held = true;
    defer if (held) svc.unlockCatalogMutation();
    if (!checkpoint)
        try svc.validateTableTopologyProtocolReadinessWithContext(context, ready);
    var comparison: ?Session.ApplyCompare = null;
    const verified = store.storeRootControlJson(alloc, svc.metadata_group_id, @unionInit(wire.Control, @tagName(check), input)) catch |err| {
        // Missing or inconsistent voter reports may converge again. Preserve
        // the retryable status through the metadata proxy and operator HTTP
        // endpoint. Only a definitive refusal can release a fresh pin.
        if (successor and err == error.ReadUnavailable) return error.CheckpointLeaderUnavailable;
        return err;
    };
    if (check == .preflight_ack) {
        // A worker can lose the reply after both retirement indexes commit.
        // The linearizable preflight has authenticated the signed receipt,
        // current reporter and both indexes. Only that exact prior ACK can
        // complete the retry without another proposal.
        errdefer alloc.free(verified);
        const ack = try std.json.parseFromSlice(wire.AckResponse, alloc, verified, .{});
        defer ack.deinit();
        try ack.value.validate(input);
        if (ack.value.disposition == .already_acked) {
            try context.ensureActive();
            return verified;
        }
    }
    if (successor) {
        // A lost reply may have left an authenticated terminal receipt.
        // Never submit the next change or repeat it based on the cohort alone.
        errdefer alloc.free(verified);
        const progress = try record_reader.parseFromSlice(change.Progress, alloc, verified, .{});
        defer progress.deinit();
        if (progress.value.observed) return verified;
        // An inspection carries the live roster and is observation-only.
        // Never propose an incomplete inspection as a replacement command.
        if (progress.value.live != null) return error.MetadataMutationOutcomeUnknown;
        if (progress.value.published != null) {
            // Only the fully preflighted publication has a signed ballot,
            // a predecessor floor and a terminal archive to compare. Never
            // move a reservation, installation or approval to another cut.
            try change.requirePublication(alloc, bytes, &progress.value);
            comparison = .{ .checkpoint_publication = bytes };
        }
    }
    alloc.free(verified);
    const proposal = if (comparison) |guard|
        Session.commitComparedAtApply(svc, context, guard)
    else
        Session.commitConditional(svc, context, command);
    svc.unlockCatalogMutation();
    held = false;
    try Session.awaitEffect(svc, context, proposal, if (checkpoint) .current_authority else .applied_receipt);
    const observation: wire.Control = switch (check) {
        .preflight_enrollment => if (input.replaces_root != null)
            .{ .replacement_status = input }
        else
            .{ .enrollment_status = input.identity },
        .preflight_ack => .{ .ack_status = input },
        .preflight_checkpoint_policy => .{ .checkpoint_policy_status = input },
        .preflight_checkpoint_change => .{ .checkpoint_change_status = input },
        else => unreachable,
    };
    return store.storeRootControlJson(alloc, svc.metadata_group_id, observation) catch return error.MetadataMutationOutcomeUnknown;
}

test "catalog root control observes the original successor and checkpoint cut after admission" {
    // The storage layer validates and decodes the command. This fixture
    // checks that its bytes survive dispatch and lost replies unchanged.
    const payload = "{\"checkpoint\":\"exact wire bytes\"}";
    const reference: change.Reference = .{ .data_group = 37, .operation = @splat(8) };
    const replacement: enrollment.Request = .{
        .identity = .{
            .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
            .node_id = 3,
            .store_id = 4,
            .root_incarnation = 7,
            .public_key = @splat(2),
            .pq_key_id = @as([32]u8, @splat(3)),
        },
        .signature = @splat(4),
        .replaces_root = 5,
    };
    const checkpoint: rollout.Command = .{ .begin = .{
        .metadata_incarnation = replacement.identity.metadata_incarnation,
        .data_group = 37,
        .catalog_revision = 42,
        .leader = 1,
        .leader_term = 3,
        .cohort = @splat(5),
        .nonce = @splat(6),
    } };
    const Backend = struct {
        const Self = @This();
        const Mode = enum { applied, rejected, lost_reply, lost_wait, missing, unavailable };
        mode: Mode,
        metadata_group_id: u64 = 1,
        locked: bool = false,
        barriers: usize = 0,
        proposals: usize = 0,
        lookups: usize = 0,
        installed: bool = false,
        ack_digest: ?[32]u8 = null,
        preflight: enum { ordinary, missing_leader, higher_term, incomplete_inspection } = .ordinary,

        pub fn ensureLinearizableReadWithContext(self: *Self, _: Context) !void {
            try std.testing.expect(!self.locked);
            self.barriers += 1;
            if (self.barriers == 2 and self.mode == .unavailable) return error.ReadUnavailable;
        }
        pub fn projectedStore(self: *Self) ?*Self {
            return self;
        }
        pub fn lockCatalogMutation(self: *Self) void {
            std.debug.assert(!self.locked);
            self.locked = true;
        }
        pub fn unlockCatalogMutation(self: *Self) void {
            std.debug.assert(self.locked);
            self.locked = false;
        }
        pub fn validateTableTopologyProtocolReadinessWithContext(self: *Self, _: Context, _: u16) !void {
            try std.testing.expect(self.locked);
        }
        pub fn storeRootControlJson(self: *Self, a: A, group: u64, input: wire.Control) ![]u8 {
            try std.testing.expectEqual(self.metadata_group_id, group);
            if (self.locked) {
                if (input == .preflight_ack) {
                    try std.testing.expect(input.preflight_ack.signed.mldsa87 != null);
                    return std.json.Stringify.valueAlloc(a, wire.AckResponse{
                        .ticket_digest = self.ack_digest.?,
                        .disposition = if (self.installed) .already_acked else .newly_acked,
                    }, .{});
                }
                if (input == .preflight_checkpoint_change) {
                    try std.testing.expectEqualStrings(payload, input.preflight_checkpoint_change);
                    var progress: change.Progress = .{ .ref = reference, .observed = self.installed };
                    switch (self.preflight) {
                        .ordinary => {},
                        .missing_leader => return error.ReadUnavailable,
                        .higher_term => return error.CheckpointActivationChanged,
                        .incomplete_inspection => progress.live = .{ .catalog_revision = 42, .count = 2 },
                    }
                    return std.json.Stringify.valueAlloc(a, progress.bindObserved(payload), .{});
                }
                try std.testing.expect(input == .preflight_enrollment or input == .preflight_checkpoint_policy);
                try std.testing.expectEqual(0, self.proposals);
                return a.dupe(u8, "ready");
            }
            self.lookups += 1;
            switch (input) {
                .replacement_status => |observed| try std.testing.expectEqualDeep(replacement, observed),
                .checkpoint_policy_status => |observed| try std.testing.expectEqualDeep(checkpoint, observed),
                .checkpoint_change_status => |observed| try std.testing.expectEqualStrings(payload, observed),
                else => return error.WrongObservation,
            }
            if (self.mode == .missing) return error.StoreRootEnrollmentChanged;
            return a.dupe(u8, "confirmed");
        }
        pub fn proposeTransitionCommandWithReceipt(self: *Self, command: @import("storage/mod.zig").TransitionCommand) anyerror!u64 {
            try std.testing.expect(self.locked);
            if (command == .ack_initial_fk_retirement) {
                try std.testing.expect(self.ack_digest != null);
                self.installed = true;
            } else if (command == .apply_managed_checkpoint_successor) {
                try std.testing.expectEqualStrings(payload, command.apply_managed_checkpoint_successor);
            } else try std.testing.expect(command == .apply_store_root_enrollment or command == .apply_managed_checkpoint_policy);
            self.proposals += 1;
            return switch (self.mode) {
                .rejected => error.MetadataMutationNotApplied,
                .lost_reply, .unavailable, .missing => error.MetadataMutationOutcomeUnknown,
                else => 11,
            };
        }
        pub fn waitForTransitionAppliedWithContext(self: *Self, index: u64, _: Context) !void {
            if (self.locked or index != 11) return error.InvalidReceipt;
            if (self.mode == .lost_wait) return error.NotLeader;
        }
    };
    const a = std.testing.allocator;
    {
        const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
        const contract = @import("fk_initial_retirement_contract.zig");
        const auth = @import("fk_initial_retirement_auth.zig");
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const path = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
        defer a.free(path);
        var root = try signing.loadOrCreate(a, std.testing.io, path);
        defer std.crypto.secureZero(u8, &root.seed);
        var signer = try signing.preparePqIdentity(a, std.testing.io, path);
        defer std.crypto.secureZero(u8, &signer.seed);
        const ticket: contract.Ticket = .{
            .metadata_incarnation = replacement.identity.metadata_incarnation,
            .cancel_revision = 29,
            .replica = .{
                .plan_id = @splat(1),
                .plan_digest = @splat(2),
                .child_table_id = 3,
                .group_id = 5,
                .range_id = 7,
                .node_id = 11,
                .store_id = 13,
                .store_incarnation = 17,
                .store_root_incarnation = root.root_incarnation,
                .replica_id = 23,
                .root_generation = 27,
                .canceled = true,
            },
        };
        const receipt = try contract.Receipt.fromUnlinkedIntent(.{ .ticket = ticket, .phase = .unlinked }, 31);
        const ack: wire.AckRequest = .{ .signed = try auth.SignedReceipt.signHybrid(root, &signer, receipt) };
        const ready = protocol.initial_fk_retirement_pq_version;
        // The first call committed, but neither the reply nor the follow-up
        // barrier reached the worker. No successful outcome can be inferred.
        var replay: Backend = .{ .mode = .unavailable, .ack_digest = try ticket.digest() };
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, submit(&replay, a, .{}, .preflight_ack, ack, ready));
        try std.testing.expect(replay.installed and !replay.locked);
        try std.testing.expectEqual(1, replay.proposals);
        // A successful read of another receipt cannot discharge the intent.
        replay.ack_digest.?[0] ^= 1;
        try std.testing.expectError(error.InvalidInitialFkRetirementAck, submit(&replay, a, .{}, .preflight_ack, ack, ready));
        try std.testing.expect(!replay.locked);
        replay.ack_digest = try ticket.digest();
        const confirmed = try submit(&replay, a, .{}, .preflight_ack, ack, ready);
        defer a.free(confirmed);
        const response = try std.json.parseFromSlice(wire.AckResponse, a, confirmed, .{});
        defer response.deinit();
        try response.value.validate(ack);
        try std.testing.expectEqual(.already_acked, response.value.disposition);
        try std.testing.expect(!replay.locked);
        try std.testing.expectEqual(4, replay.barriers);
        try std.testing.expectEqual(1, replay.proposals);
        try std.testing.expectEqual(0, replay.lookups);
    }
    {
        var replay: Backend = .{ .mode = .applied, .installed = true };
        const confirmed = try submit(&replay, a, .{}, .preflight_checkpoint_change, payload, {});
        defer a.free(confirmed);
        const result = try std.json.parseFromSlice(change.Progress, a, confirmed, .{});
        defer result.deinit();
        try std.testing.expect(result.value.observed);
        try std.testing.expectEqual(change.Progress.commandDigest(payload), result.value.command_sha256.?);
        try std.testing.expect(!replay.locked);
        try std.testing.expectEqual(1, replay.barriers);
        try std.testing.expectEqual(0, replay.proposals);
        try std.testing.expectEqual(0, replay.lookups);
    }
    inline for (.{
        .{ .missing_leader, error.CheckpointLeaderUnavailable },
        .{ .higher_term, error.CheckpointActivationChanged },
        .{ .incomplete_inspection, error.MetadataMutationOutcomeUnknown },
    }) |case| {
        var refused: Backend = .{ .mode = .applied, .preflight = case[0] };
        try std.testing.expectError(case[1], submit(&refused, a, .{}, .preflight_checkpoint_change, payload, {}));
        try std.testing.expect(!refused.locked);
        try std.testing.expectEqual(1, refused.barriers);
        try std.testing.expectEqual(0, refused.proposals);
        try std.testing.expectEqual(0, refused.lookups);
    }
    const Action = enum { begin, replace, enroll };
    for (std.enums.values(Backend.Mode)) |mode| {
        for (std.enums.values(Action)) |action| {
            var backend: Backend = .{ .mode = mode };
            const result = switch (action) {
                .begin => submit(&backend, a, .{}, .preflight_checkpoint_policy, checkpoint, {}),
                .replace => submit(&backend, a, .{}, .preflight_checkpoint_change, payload, {}),
                .enroll => submit(&backend, a, .{}, .preflight_enrollment, replacement, @as(u16, 1)),
            };
            switch (mode) {
                .rejected => try std.testing.expectError(error.MetadataMutationNotApplied, result),
                .missing, .unavailable => try std.testing.expectError(error.MetadataMutationOutcomeUnknown, result),
                else => {
                    const bytes = try result;
                    defer a.free(bytes);
                    try std.testing.expectEqualStrings("confirmed", bytes);
                },
            }
            try std.testing.expect(!backend.locked);
            try std.testing.expectEqual(1, backend.proposals);
            try std.testing.expectEqual(@as(usize, if (mode == .rejected or (mode == .applied and action == .enroll)) 1 else 2), backend.barriers);
            try std.testing.expectEqual(@as(usize, if (mode == .rejected or mode == .unavailable) 0 else 1), backend.lookups);
        }
    }
}
