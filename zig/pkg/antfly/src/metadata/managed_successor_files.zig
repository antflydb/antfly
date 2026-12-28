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

//! Read-only file preflight for one managed checkpoint successor. The file
//! identity includes the cohort commitment, even for voters that stay in
//! place. Preserve the exact previous bytes for historical verification.
//! Rewriting a rotation's original plan invalidates its signatures.
//!
//! This checks enrollment and placement. The publication owner must also
//! prove that the staged generations carry the sealed primary, projection
//! and WAL cut, recheck membership approvals, and atomically publish the
//! new table installation and its history in the same metadata transaction.
const std = @import("std");
const local = @import("antfly_local_sources");
const signing = local.storage_db_root_signing_identity;
const cohort = @import("managed_replica_cohort.zig");
const files = @import("managed_table_file.zig");
const enrollment = @import("store_root_enrollment.zig");
const hybrid = @import("hybrid_proof.zig");
const policy = @import("managed_checkpoint_policy.zig");
const successor = @import("managed_checkpoint_successor.zig");
const A = std.mem.Allocator;

/// Placement comes from the current authenticated store report. Do not
/// reconstruct it from the proposed acknowledgment.
pub const Installation = struct {
    placement: files.Placement,
    offer: files.ReservationOffer,
    installed: files.Acknowledgment,
    /// Resolved by the owner from the approved destination wrapping policy.
    wrapping_sha256: [32]u8,

    pub fn recipient(self: *const Installation) successor.Recipient {
        return .{
            .node = self.placement.identity.node_id,
            .slot = self.placement.replica_id,
            .root_generation = self.placement.root_generation,
            .file_id = self.installed.file.file_id,
            .installed_digest = self.installed.file.installedDigest(),
            .wrapping_sha256 = self.wrapping_sha256,
        };
    }
};

/// A live rotation supersedes the wrapping inherited from the previous
/// published generation. Never move its signatures onto a different file.
pub const Wrapping = struct {
    digest: ?[32]u8 = null,
    refs: ?files.RotationWrappingKeyRefs = null,
};

pub const Row = struct {
    key: []const u8,
    value: []const u8,
    file_id: [16]u8,
    installed_digest: [32]u8,
    selected_wrapping: ?Wrapping = null,

    fn deinit(self: Row, a: A) void {
        a.free(self.key);
        a.free(self.value);
    }
};

pub const Slot = struct {
    previous: Row,
    next: Row,

    fn deinit(self: Slot, a: A) void {
        self.previous.deinit(a);
        self.next.deinit(a);
    }
};

pub const Plan = struct {
    /// One-based Raft replica ID of the departing and incoming roots.
    replacement_slot: u64,
    slots: []const Slot,
    recipients: []const successor.Recipient,

    pub fn deinit(self: Plan, a: A) void {
        for (self.slots) |slot| slot.deinit(a);
        a.free(self.slots);
        a.free(self.recipients);
    }
};

fn address(buf: []u8, scope: cohort.Scope, identity: enrollment.Identity) ![]const u8 {
    const range = scope.range;
    return files.keyFor(buf, range.metadata_group_id, range.namespace.table_id, range.group_id, identity.store_id);
}

fn verifyReceipt(a: A, reader: anytype, plan: files.Plan, installed: *const files.Acknowledgment, placement: files.Placement) !void {
    const id = plan.identity;
    var buf: [256]u8 = undefined;
    const registration = try reader.get(try enrollment.key(&buf, plan.group.metadata_group_id, id.store_id, id.root_incarnation));
    _ = try installed.verify(a, placement, registration, plan.policy_id, plan.policy_digest, plan.expected);
}

fn previousRow(a: A, reader: anytype, current: successor.Current, index: usize) !Row {
    return predecessorRow(a, reader, current.previous, current.predecessor, current.sealed, index);
}

/// A preview has no incoming signature yet. Check the same predecessor
/// files, installed receipts, rotation cut and uniqueness required at Start.
pub fn requirePredecessor(a: A, reader: anytype, previous: cohort.Cohort, floor: policy.Activation, sealed: successor.Seal) !void {
    var ids: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
    defer ids.deinit(a);
    try ids.ensureTotalCapacity(a, @intCast(previous.replicas.len));
    for (0..previous.replicas.len) |i| {
        const entry = try predecessorRow(a, reader, previous, floor, sealed, i);
        defer entry.deinit(a);
        if (ids.getOrPutAssumeCapacity(entry.file_id).found_existing) return error.StoreRootEnrollmentChanged;
    }
}

fn predecessorRow(a: A, reader: anytype, previous: cohort.Cohort, floor: policy.Activation, sealed: successor.Seal, index: usize) !Row {
    const scope = previous.scope;
    const member = &previous.replicas[index];
    const group = scope.range.metadata_group_id;
    var buf: [192]u8 = undefined;
    const key = try address(&buf, scope, member.identity);
    const raw = try reader.get(key);
    const entry = try files.validateStored(a, group, key, raw);
    const plan = entry.plan;
    if (!std.meta.eql(plan.group, scope.range) or !std.meta.eql(plan.identity, member.identity) or plan.replica_id != index + 1 or
        !std.meta.eql(plan.primary_policy, scope.primary_policy) or !std.meta.eql(plan.policy_id, scope.field_policy) or
        !std.meta.eql(plan.policy_digest, scope.definition_digest) or !std.meta.eql(plan.cohort_digest, @as(?[32]u8, floor.cohort)))
        return error.CheckpointActivationChanged;
    const ack = if (entry.installed) |*value| value else return error.CatalogPublicationProofPending;
    // Keep the same exclusion as requireManagedRotationSlot. Live cancellation
    // is not finished until the interrupted voter verifies its predecessor.
    if (entry.rotation) |*state| {
        if (state.completion == .none and (state.request.live or !state.cancelled))
            return error.ReadUnavailable;
    }
    if (entry.committedRotation()) |selected| {
        const cut = sealed.cut;
        if (selected.cut_index > cut.index or selected.cut_term > cut.term or
            (selected.cut_index == cut.index and selected.cut_term != cut.term)) return error.CheckpointActivationChanged;
    }

    // Copy the exact signed bytes before asking the reader for another row.
    const value = try a.dupe(u8, raw);
    errdefer a.free(value);
    const public = (try hybrid.retainedRootVerifier(a, reader, group, member.identity, true)) orelse return error.InvalidCheckpointVerifier;
    try member.verifyPq(scope, public);
    try ack.verifyEnrollment(public);
    try entry.verifyHybridRotationProofs(a, public);
    try verifyReceipt(a, reader, plan, ack, .{
        .identity = member.identity,
        .group = scope.range,
        .replica_id = index + 1,
        .reporter_incarnation = ack.root.reporter_incarnation,
        .root_generation = ack.root.root_generation,
    });
    return .{
        .key = try a.dupe(u8, key),
        .value = value,
        .file_id = ack.file.file_id,
        .installed_digest = ack.file.installedDigest(),
        .selected_wrapping = if (entry.committedRotation()) |selected| .{ .digest = selected.wrapping_sha256, .refs = selected.wrapping_key_refs } else null,
    };
}

fn nextRow(a: A, reader: anytype, current: successor.Current, digest: [32]u8, index: usize, installation: *const Installation) !Row {
    const scope = current.successor.scope;
    const member = &current.successor.replicas[index];
    const placement = installation.placement;
    if (!std.meta.eql(placement.identity, member.identity) or !std.meta.eql(placement.group, scope.range) or
        placement.replica_id != index + 1 or placement.reporter_incarnation != current.voters[index].reporter or placement.root_generation == 0)
        return error.StoreRootEnrollmentChanged;
    const public = (try hybrid.retainedRootVerifier(a, reader, scope.range.metadata_group_id, member.identity, true)) orelse return error.InvalidCheckpointVerifier;
    if (!std.mem.eql(u8, public, &current.keys[index])) return error.InvalidCheckpointVerifier;
    try installation.offer.verify(a, .{
        .scope = scope,
        .cohort_digest = digest,
        .slot = .{ .identity = member.identity, .replica_id = index + 1 },
        .pq_key_id = member.activation_key_id,
    }, public);
    const ack = &installation.installed;
    try ack.verifyEnrollment(public);
    const plan = installation.offer.plan;
    try verifyReceipt(a, reader, plan, ack, placement);

    var buf: [192]u8 = undefined;
    const key = try plan.key(&buf);
    if (current.previous.replicas[index].identity.store_id != member.identity.store_id) {
        // A staged candidate must live outside the authoritative file prefix.
        const existing = reader.get(key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (existing != null) return error.StoreRootEnrollmentChanged;
    }
    const value = try std.json.Stringify.valueAlloc(a, files.Entry{ .plan = plan, .installed = ack.* }, .{});
    errdefer a.free(value);
    return .{
        .key = try a.dupe(u8, key),
        .value = value,
        .file_id = ack.file.file_id,
        .installed_digest = ack.file.installedDigest(),
    };
}

/// Admit one candidate at a time without publishing anything to a live
/// address. Callers separately check the current report and wrapping policy.
/// The final pass checks uniqueness across the complete set of file IDs.
pub fn requireCandidate(a: A, reader: anytype, current: successor.Current, installation: *const Installation) !void {
    const prepared = try current.replacement().prepare(a);
    const slot = installation.placement.replica_id;
    if (slot == 0 or slot > prepared.count or std.mem.allEqual(u8, &installation.wrapping_sha256, 0))
        return error.InvalidCheckpointActivation;
    const index: usize = @intCast(slot - 1);
    const previous = try previousRow(a, reader, current, index);
    defer previous.deinit(a);
    const next = try nextRow(a, reader, current, prepared.successor, index, installation);
    defer next.deinit(a);
    if (std.meta.eql(previous.file_id, next.file_id)) return error.CheckpointActivationChanged;
}

/// Authenticate an incomplete checkpoint while restoring metadata. A
/// missing candidate is legal until voting, but every prior file is still
/// selected by the serving roster. Prepare the cohort once per range.
pub fn requirePending(a: A, reader: anytype, current: successor.Current, candidates: []const ?Installation) !void {
    _ = try pendingOperation(a, reader, current, candidates, &.{});
}

/// When supplied, pins are in predecessor slot order. Update them only
/// with verified live cutovers. Discard the entire slice on any error.
pub fn pendingOperation(a: A, reader: anytype, current: successor.Current, candidates: []const ?Installation, pins: []Wrapping) ![32]u8 {
    const prepared = try current.replacement().prepare(a);
    if ((candidates.len != 0 and candidates.len != prepared.count) or
        (pins.len != 0 and pins.len != prepared.count)) return error.IncompleteCheckpointActivation;
    if (candidates.len == 0 and pins.len == 0) {
        try requirePredecessor(a, reader, current.previous, current.predecessor, current.sealed);
        return prepared.operation;
    }
    var ids: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
    defer ids.deinit(a);
    try ids.ensureTotalCapacity(a, @intCast(prepared.count * 2));
    for (0..prepared.count) |i| {
        const previous = try previousRow(a, reader, current, i);
        defer previous.deinit(a);
        if (ids.getOrPutAssumeCapacity(previous.file_id).found_existing) return error.StoreRootEnrollmentChanged;
        const effective = previous.selected_wrapping orelse if (pins.len == 0) Wrapping{} else pins[i];
        if (pins.len != 0) pins[i] = effective;
        if (candidates.len == 0) continue;
        const candidate = if (candidates[i]) |*value| value else continue;
        if (std.mem.allEqual(u8, &candidate.wrapping_sha256, 0)) return error.InvalidCheckpointActivation;
        if (effective.digest) |expected| if (!std.meta.eql(expected, candidate.wrapping_sha256))
            return error.StoreRootEnrollmentChanged;
        const next = try nextRow(a, reader, current, prepared.successor, i, candidate);
        defer next.deinit(a);
        if (ids.getOrPutAssumeCapacity(next.file_id).found_existing) return error.StoreRootEnrollmentChanged;
    }
    return prepared.operation;
}

/// Read every old slot in the transaction that will publish the successor.
/// A caller must rerun this preflight if it releases that transaction.
pub fn preflight(a: A, reader: anytype, decision: successor.Decision, current: successor.Current, installations: []const Installation) !Plan {
    if (installations.len != current.successor.replicas.len) return error.IncompleteCheckpointActivation;
    try decision.validate(a, current);
    const plan = try collect(a, reader, current, installations, decision.cut.cohort);
    errdefer plan.deinit(a);
    const target = try successor.Target.init(decision.target.converted, current.voters, plan.recipients);
    if (!std.meta.eql(target, decision.target)) return error.CheckpointActivationChanged;
    return plan;
}

/// Derive the voting target from authenticated installations before soliciting
/// final approvals. Publication must independently rerun preflight above.
pub fn resolveTarget(a: A, reader: anytype, current: successor.Current, installations: []const Installation, converted: successor.Seal) !successor.Target {
    const prepared = try current.replacement().prepare(a);
    if (converted.cut.group != prepared.cut.group or !std.meta.eql(converted.cut.cohort, prepared.successor))
        return error.CheckpointActivationChanged;
    const plan = try collect(a, reader, current, installations, prepared.successor);
    defer plan.deinit(a);
    return successor.Target.init(converted, current.voters, plan.recipients);
}

fn collect(a: A, reader: anytype, current: successor.Current, installations: []const Installation, digest: [32]u8) !Plan {
    if (installations.len != current.successor.replicas.len) return error.IncompleteCheckpointActivation;
    const range = current.previous.scope.range;
    const group = range.metadata_group_id;
    var buf: [192]u8 = undefined;
    const floor = try reader.get(try policy.key(&buf, group, range.group_id));
    if (!std.meta.eql(try policy.Activation.decode(floor), current.predecessor)) return error.CheckpointActivationChanged;
    const roster = try reader.get(try cohort.key(&buf, group, range.group_id));
    if (roster.len == 0 or roster.len > cohort.max_bytes or !std.meta.eql(cohort.durableDigest(roster), current.predecessor.cohort))
        return error.CheckpointActivationChanged;

    var ids: std.AutoHashMapUnmanaged([16]u8, void) = .empty;
    defer ids.deinit(a);
    try ids.ensureTotalCapacity(a, @intCast(installations.len * 2));
    const recipients = try a.alloc(successor.Recipient, installations.len);
    errdefer a.free(recipients);
    const slots = try a.alloc(Slot, installations.len);
    var filled: usize = 0;
    errdefer {
        for (slots[0..filled]) |slot| slot.deinit(a);
        a.free(slots);
    }
    var replacement: ?u64 = null;
    for (installations, slots, 0..) |*installation, *slot, i| {
        const previous = try previousRow(a, reader, current, i);
        errdefer previous.deinit(a);
        const next = try nextRow(a, reader, current, digest, i, installation);
        errdefer next.deinit(a);
        if (ids.getOrPutAssumeCapacity(previous.file_id).found_existing or ids.getOrPutAssumeCapacity(next.file_id).found_existing)
            return error.StoreRootEnrollmentChanged;
        if (!std.mem.eql(u8, previous.key, next.key)) {
            if (replacement != null) return error.CheckpointActivationChanged;
            replacement = i + 1;
        }
        if (previous.selected_wrapping) |pin| if (!std.meta.eql(pin.digest.?, installation.wrapping_sha256))
            return error.CheckpointActivationChanged;
        recipients[i] = installation.recipient();
        slot.* = .{ .previous = previous, .next = next };
        filled += 1;
    }
    return .{ .replacement_slot = replacement orelse return error.CheckpointActivationChanged, .slots = slots, .recipients = recipients };
}

pub const testing = if (@import("builtin").is_test) struct {
    // Exercise the transaction contract in which a lookup reuses the
    // previous read buffer. All fixture allocations use a test arena.
    const Reader = struct {
        a: A,
        rows: std.StringHashMapUnmanaged([]const u8) = .empty,
        borrowed: std.ArrayList(u8) = .empty,

        fn put(self: *Reader, key: []const u8, value: []const u8) !void {
            try self.rows.put(self.a, try self.a.dupe(u8, key), try self.a.dupe(u8, value));
        }

        pub fn get(self: *Reader, key: []const u8) ![]const u8 {
            self.borrowed.clearRetainingCapacity();
            const value = self.rows.get(key) orelse return error.NotFound;
            try self.borrowed.appendSlice(self.a, value);
            return self.borrowed.items;
        }

        fn enroll(self: *Reader, group: u64, member: *const cohort.Replica, pq: *const signing.PqIdentity) !void {
            var identity = member.identity;
            identity.pq_key_id = pq.key_id;
            var buf: [256]u8 = undefined;
            try self.put(try enrollment.key(&buf, group, identity.store_id, identity.root_incarnation), try std.json.Stringify.valueAlloc(self.a, identity, .{}));
            try self.put(try enrollment.pqKey(&buf, group, identity.store_id, identity.root_incarnation), &try pq.verifier());
        }
    };

    /// Construct signed enrollment evidence without claiming a live mount.
    pub fn install(a: A, scope: cohort.Scope, digest: [32]u8, member: *const cohort.Replica, slot: u64, reporter: u64, root: signing.State, pq: *const signing.PqIdentity) !Installation {
        const secret = "managed-successor-fixture-secret-01";
        const request: files.OfferRequest = .{
            .scope = scope,
            .cohort_digest = digest,
            .slot = .{ .identity = member.identity, .replica_id = slot },
            .pq_key_id = member.activation_key_id,
        };
        const offer = try request.offer(a, secret, root, pq);
        const placement: files.Placement = .{
            .group = scope.range,
            .identity = member.identity,
            .replica_id = slot,
            .reporter_incarnation = reporter,
            .root_generation = 17,
        };
        const keys = local.common_config.primary_key_policy;
        const expected = offer.plan.expected;
        const receipt: keys.ManagedFileProof = .{
            .file_id = expected.file_id,
            .tag = keys.ManagedFileProof.tagFor(.installed, secret, expected.owner_binding, expected.file_id),
        };
        const unsigned: @import("store_root_attestation.zig").ProofFor(.managed_file) = .{
            .identity = member.identity,
            .reporter_incarnation = reporter,
            .authority = .{ .raft = slot },
            .root_generation = placement.root_generation,
            .signature = undefined,
        };
        var ack: files.Acknowledgment = .{
            .file = receipt,
            .root = try unsigned.sign(root, receipt.installedDigest()),
            .mldsa87 = undefined,
        };
        try ack.countersign(pq);
        return .{ .placement = placement, .offer = offer, .installed = ack, .wrapping_sha256 = @splat(@intCast(slot)) };
    }

    pub fn testFiles(a: A, commit: @import("managed_successor_archive.zig").Commit, authority: anytype, roots: []const signing.State, pq: []const signing.PqIdentity) !void {
        const decision = commit.decision;
        const current = commit.current;
        const verified_files = commit.installations;
        const t = std.testing;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        var reader: Reader = .{ .a = scratch };
        const scope = current.previous.scope;
        const group = scope.range.metadata_group_id;
        const data = scope.range.group_id;
        var buf: [256]u8 = undefined;
        const floor_key = try scratch.dupe(u8, try policy.key(&buf, group, data));
        try reader.put(floor_key, &try current.predecessor.encode());
        try reader.put(try cohort.key(&buf, group, data), try std.json.Stringify.valueAlloc(scratch, current.previous, .{}));

        const installations = try scratch.dupe(Installation, verified_files);
        for (current.successor.replicas) |*member| {
            const owner: usize = @intCast(member.identity.node_id - 1);
            try reader.enroll(group, member, &pq[owner]);
        }
        for (current.previous.replicas, 1..) |*member, slot| {
            const owner: usize = @intCast(member.identity.node_id - 1);
            try reader.enroll(group, member, &pq[owner]);
            const reporter = member.reporter_incarnation;
            const old = try install(a, scope, current.predecessor.cohort, member, slot, reporter, roots[owner], &pq[owner]);
            var entry: files.Entry = .{ .plan = old.offer.plan, .installed = old.installed };
            if (slot == 1) {
                const intent: files.RotationCommand = .{
                    .plan = entry.plan,
                    .rotation = .{
                        .sequence = 1,
                        .predecessor_sha256 = old.installed.rotationPredecessorDigest(),
                        .cut_term = current.sealed.cut.term,
                        .cut_index = current.sealed.cut.index,
                        .manifest_sha256 = current.sealed.manifest_sha256,
                        .wrapping_sha256 = verified_files[slot - 1].wrapping_sha256,
                        .resume_cutover = true,
                        .confirm_selection = true,
                        .live = true,
                    },
                };
                const generation = old.placement.root_generation;
                entry.rotation = .{
                    .request = intent.rotation,
                    .cutover = try files.RotationCutover.signHybrid(a, intent, reporter, generation, roots[owner], &pq[owner]),
                    .completion = .{ .selected = try files.RotationSelection.signHybrid(a, intent, reporter, generation, roots[owner], &pq[owner]) },
                };
            }
            const bytes = try std.json.Stringify.valueAlloc(scratch, entry, .{});
            try reader.put(try entry.plan.key(&buf), bytes);
        }

        var preparing = current;
        preparing.target = null;
        const target_files = try resolveTarget(a, &reader, preparing, installations, decision.target.converted);
        try t.expectEqual(decision.target, target_files);
        const saved = installations[0].wrapping_sha256;
        installations[0].wrapping_sha256[13] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, preflight(a, &reader, decision, current, installations));
        installations[0].wrapping_sha256 = saved;
        const plan = try preflight(a, &reader, decision, current, installations);
        defer plan.deinit(a);
        try t.expectEqual(@as(u64, 3), plan.replacement_slot);
        try t.expectEqual(current.successor.replicas.len, plan.slots.len);
        for (plan.slots, 1..) |slot, n| {
            try t.expectEqualSlices(u8, try reader.get(slot.previous.key), slot.previous.value);
            try t.expect(!std.meta.eql(slot.previous.file_id, slot.next.file_id));
            try t.expectEqual(n != plan.replacement_slot, std.mem.eql(u8, slot.previous.key, slot.next.key));
            const target = try files.validateStored(a, group, slot.next.key, slot.next.value);
            try t.expect(target.rotation == null and target.previous_selection == null);
            try t.expectEqual(decision.cut.cohort, target.plan.cohort_digest.?);
            try t.expectEqual(slot.next.installed_digest, target.installed.?.file.installedDigest());
        }
        try @import("managed_checkpoint_change.zig").testing.exercise(a, &reader, commit, roots, pq);
        try @import("managed_checkpoint_journal.zig").testing.exercise(a, &reader, commit, authority.provider);
        try @import("../cmd/managed_checkpoint.zig").testing.exercise(a, &reader, commit);
        try @import("managed_successor_archive.zig").testing.testArchive(a, &reader, commit, authority, roots, pq);
        const first = plan.slots[0].previous;
        var predecessor = try files.validateStored(a, group, first.key, first.value);
        try t.expect(predecessor.hasRotationSelection());
        try predecessor.verifyHybridRotationProofs(a, &try pq[0].verifier());
        // A valid cutover signature is not evidence of completed selection.
        predecessor.rotation.?.completion.selected.hybrid.mldsa87 = predecessor.rotation.?.cutover.?.hybrid.mldsa87;
        try reader.put(first.key, try std.json.Stringify.valueAlloc(scratch, predecessor, .{}));
        try t.expectError(error.Forbidden, preflight(a, &reader, decision, current, installations));
        predecessor.rotation.?.completion = .none;
        try reader.put(first.key, try std.json.Stringify.valueAlloc(scratch, predecessor, .{}));
        try t.expectError(error.ReadUnavailable, preflight(a, &reader, decision, current, installations));
        try reader.put(first.key, first.value);
        try t.expectError(error.IncompleteCheckpointActivation, preflight(a, &reader, decision, current, installations[1..]));
        installations[0].placement.reporter_incarnation += 1;
        try t.expectError(error.StoreRootEnrollmentChanged, preflight(a, &reader, decision, current, installations));
        installations[0].placement.reporter_incarnation -= 1;
        const installed = installations[0].installed;
        installations[0].installed = predecessor.installed.?;
        try t.expectError(error.Forbidden, preflight(a, &reader, decision, current, installations));
        installations[0].installed = installed;
        installations[0].offer.signature[0] ^= 1;
        try t.expectError(error.Forbidden, preflight(a, &reader, decision, current, installations));
        installations[0].offer.signature[0] ^= 1;
        var later = current.predecessor;
        later.revision += 1;
        try reader.put(floor_key, &try later.encode());
        try t.expectError(error.CheckpointActivationChanged, preflight(a, &reader, decision, current, installations));
        try reader.put(floor_key, &try current.predecessor.encode());
        const departed = current.previous.replicas[2].identity;
        try reader.put(try enrollment.pqKey(&buf, group, departed.store_id, departed.root_incarnation), &try pq[3].verifier());
        try t.expectError(error.InvalidCatalogRecord, preflight(a, &reader, decision, current, installations));
        try reader.enroll(group, &current.previous.replicas[2], &pq[2]);
        try reader.put(plan.slots[2].next.key, plan.slots[2].next.value);
        try t.expectError(error.StoreRootEnrollmentChanged, preflight(a, &reader, decision, current, installations));
    }
} else struct {};
