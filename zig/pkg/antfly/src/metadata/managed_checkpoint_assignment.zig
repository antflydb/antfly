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

//! Read one committed replacement for an authenticated member of its union.
//! Neither discovery nor ordinary file admission is implied by this read.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const birth = @import("managed_table_birth.zig");
const archive = @import("managed_successor_archive.zig");
const history_wire = @import("managed_checkpoint_handoff.zig");
const pins = @import("managed_successor_files.zig");
const files = @import("managed_table_file.zig");
const cohort = @import("managed_replica_cohort.zig");
const policy = @import("managed_checkpoint_policy.zig");
const change = @import("managed_checkpoint_change.zig");
const successor = @import("managed_checkpoint_successor.zig");
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const base64 = std.base64.standard_no_pad;
const Key = signing.PqPublicKey;
const Digest = [32]u8;
const A = std.mem.Allocator;

const max_verifiers = base64.Encoder.calcSize((cohort.max_replicas + 1) * @sizeOf(Key));
pub const max_wire_bytes = change.max_command_bytes + cohort.max_bytes + max_verifiers + change.Progress.max_wire_bytes +
    files.max_ticket_bytes + 512 * cohort.max_replicas;

pub const Assignment = struct {
    authority: birth.RangeAuthority,
    start: change.Start,
    previous: cohort.Cohort,
    wrapping: []const ?Digest,
    wrapping_refs: []?files.RotationWrappingKeyRefs,
    handoff: ?policy.Handoff,
    previous_keys: []const Key,
    keys: []const Key,
    live: change.Observation,
    voters: []const activation.Voter,

    requester: Digest,
    reporter: u64,

    /// Borrows this parsed assignment. No file identity, Raft position or
    /// ballot is authorized by the assignment alone.
    pub fn replacement(self: *const Assignment) successor.Replacement {
        return .{
            .predecessor = self.start.predecessor,
            .authorized_revision = self.start.authorized_revision,
            .sealed = self.start.sealed,
            .generation = self.start.generation,
            .catalog_revision = self.live.catalog_revision,
            .previous = self.previous,
            .successor = self.start.next,
            .voters = self.voters,
            .keys = self.keys,
        };
    }

    /// A new voter has no predecessor file ticket. The pending operation,
    /// live reporter and signed store root authorize only this chain.
    pub fn history(self: *const Assignment, ticket: files.TicketRequest) !policy.Query {
        const terminal = self.handoff orelse return error.CheckpointProofDowngrade;
        if (ticket.reporter != self.reporter or !std.meta.eql(self.requester, try ticket.identity.digest()))
            return error.StoreRootEnrollmentChanged;
        const operation = terminal.operation orelse return error.CheckpointActivationChanged;
        var result = try query(ticket, operation);
        try self.start.requireScope(ticket.metadata_group, ticket.range_group);
        result.handoff = .{ .terminal = terminal };
        return result;
    }

    /// Continue with managed_checkpoint_handoff.previous and the same
    /// assignment. On a single owner, finish the walk before using
    /// wrapping_refs. A non-active key may have been rotated several
    /// generations ago. Its authenticated digest is always pinned first.
    pub fn openHistory(self: *const Assignment, a: A, input: policy.Query, bytes: []const u8) !archive.Verified {
        const expected = try self.history(input.ticket);
        const request = input.handoff orelse return error.CheckpointActivationChanged;
        var proof = try history_wire.openAssignment(a, input, expected, bytes);
        errdefer proof.deinit(a);
        if (request.prior == null and (!std.meta.eql(proof.archive.anchors.published, self.start.predecessor) or
            !std.mem.eql(u8, std.mem.sliceAsBytes(proof.archive.anchors.next_keys), std.mem.sliceAsBytes(self.previous_keys))))
            return error.CheckpointActivationChanged;

        // A historical row can supply missing key-ID fingerprints, never
        // select a wrapping digest or replace a current reference.
        if (proof.plan.slots.len != self.wrapping.len) return error.CheckpointActivationChanged;
        for (proof.plan.slots, self.wrapping, self.wrapping_refs) |*slot, pin, *refs| {
            if (refs.* != null or pin == null) continue;
            const selected = slot.previous.selected_wrapping orelse continue;
            if (std.meta.eql(selected.digest, pin)) refs.* = selected.refs;
        }
        return proof;
    }
};

const Wire = struct {
    requester: Digest,
    reporter: u64,
    authority: birth.RangeAuthority,
    start: change.Start,
    previous: cohort.Cohort,
    wrapping: []const ?Digest,
    wrapping_refs: []?files.RotationWrappingKeyRefs,
    handoff: ?policy.Handoff,
    // All successor public verifiers, followed by the departing verifier.
    // Unchanged physical roots keep their exact pin in both rosters.
    verifiers: []const u8,
    live: change.Observation,
};

/// Use authenticatedManagedRead for the PQ countersignature and the existing
/// admin-authenticated request body. A learner has no current file or peer.
/// Neither the zero cohort nor a self peer selects an ordinary authority.
pub fn query(ticket: files.TicketRequest, operation: Digest) !policy.Query {
    const result: policy.Query = .{ .ticket = ticket, .assignment = operation, .peer = ticket.identity.node_id, .cohort = @splat(0) };
    try ticket.verify(.bootstrap);
    _ = try reference(result);
    return result;
}

pub fn reference(input: policy.Query) !change.Reference {
    if (input.preview != null or input.include_transfer_binding != null or input.include_activation_intent != null or
        input.activation != null or input.peer != input.ticket.identity.node_id or !std.mem.allEqual(u8, &input.cohort, 0))
        return error.CheckpointActivationChanged;
    const ref: change.Reference = .{ .data_group = input.ticket.range_group, .operation = input.assignment orelse return error.CheckpointActivationChanged };
    try ref.validate();
    return ref;
}

fn unionSlot(ticket: files.TicketRequest, start: change.Start, previous: cohort.Cohort, live: *const change.Observation) !usize {
    try live.validate();
    if (live.count != previous.replicas.len or live.count != start.next.replicas.len or
        !std.meta.eql(start.predecessor.scope.metadata_incarnation, ticket.identity.metadata_incarnation))
        return error.CheckpointActivationChanged;
    var departed: ?usize = null;
    var member = false;
    for (previous.replicas, start.next.replicas, 0..) |*old, *new, i| {
        if (!std.meta.eql(old.identity, new.identity)) {
            if (departed != null) return error.CheckpointActivationChanged;
            departed = i;
        } else if (!std.meta.eql(old.activation_key_id, new.activation_key_id)) return error.InvalidCheckpointVerifier;
        if (new.identity.matchesClaim(ticket.identity)) {
            if (live.reporters[i] != ticket.reporter) return error.StoreRootEnrollmentChanged;
            member = true;
        } else if (old.identity.matchesClaim(ticket.identity)) member = true;
    }
    if (!member) return error.StoreRootEnrollmentChanged;
    return departed orelse error.CheckpointActivationChanged;
}

pub fn initialWrapping(authority: birth.RangeAuthority) !pins.Wrapping {
    return if (authority.pending.definition.policy.initial_wrapping_keys) |key| .{
        .digest = try files.Rotation.wrappingDigest(key.file, key.field),
        .refs = try files.RotationWrappingKeyRefs.init(key.file, key.field),
    } else .{};
}

pub fn inherited(a: A, reader: anytype, authority: birth.RangeAuthority, floor: policy.Activation, count: usize) ![]pins.Wrapping {
    return archive.inheritedWrapping(a, reader, authority.pending.group, floor, count, try initialWrapping(authority));
}

/// Available only after an exact, read-only inspection in a single fenced
/// catalog transaction. No response includes an installation or ballot.
pub const Inspection = struct {
    authority: birth.RangeAuthority,
    start: change.Start,
    previous: cohort.Cohort,
    keys: []const Key,
    voters: []const activation.Voter,

    pub fn reply(self: Inspection, alloc: A, a: A, reader: anytype, input: policy.Query, progress: change.Progress) ![]u8 {
        const ref = try reference(input);
        if (!progress.observed or !std.meta.eql(ref, progress.ref)) return error.CheckpointActivationChanged;
        const ticket = input.ticket;
        const group = ticket.metadata_group;
        const live = progress.live orelse return error.CheckpointActivationChanged;
        const slot = try unionSlot(ticket, self.start, self.previous, &live);
        var terminal = try archive.handoff(reader, group, self.start.predecessor);
        if (terminal) |*tip| tip.operation = ref.operation;
        if (input.handoff) |request| {
            if (terminal == null or !std.meta.eql(terminal.?, request.terminal)) return error.CheckpointActivationChanged;
            return history_wire.reply(alloc, reader, group, request);
        }

        const count = self.previous.replicas.len;
        const effective = try inherited(a, reader, self.authority, self.start.predecessor, count);
        const current = try change.resolve(group, self.start, .{
            .current = self.start.predecessor,
            .previous = self.previous,
            .voters = self.voters,
            .keys = self.keys,
            .catalog_revision = live.catalog_revision,
            .commit_index = 0,
        });
        const operation = try pins.pendingOperation(a, reader, current, &.{}, effective);
        if (!std.meta.eql(operation, ref.operation)) return error.CheckpointActivationChanged;
        const wrapping = try a.alloc(?Digest, count);
        const refs = try a.alloc(?files.RotationWrappingKeyRefs, count);
        for (effective, wrapping, refs) |pin, *digest, *key_refs| {
            digest.* = pin.digest;
            key_refs.* = pin.refs;
        }

        if (self.keys.len != count) return error.InvalidCheckpointVerifier;
        const old = &self.previous.replicas[slot];
        const departed = (try @import("hybrid_proof.zig").retainedRootVerifier(a, reader, group, old.identity, true)) orelse return error.InvalidCheckpointVerifier;
        const keys = try a.alloc(Key, count + 1);
        @memcpy(keys[0..count], self.keys);
        keys[count] = departed.*;
        const raw = std.mem.sliceAsBytes(keys);
        const encoded = try a.alloc(u8, base64.Encoder.calcSize(raw.len));
        const response = try std.json.Stringify.valueAlloc(alloc, Wire{
            .requester = try ticket.identity.digest(),
            .reporter = ticket.reporter,
            .authority = self.authority,
            .start = self.start,
            .previous = self.previous,
            .wrapping = wrapping,
            .wrapping_refs = refs,
            .handoff = terminal,
            .verifiers = base64.Encoder.encode(encoded, raw),
            .live = live,
        }, .{});
        errdefer alloc.free(response);
        if (response.len > max_wire_bytes) return error.CatalogCommandTooLarge;
        return response;
    }
};

/// Use only the metadata response authenticated for this request and
/// incarnation. Recompute the operation from the complete signed rosters,
/// encrypted source manifest and live binding before exposing anything.
pub fn open(a: A, input: policy.Query, bytes: []const u8) !std.json.Parsed(Assignment) {
    const ticket = input.ticket;
    try ticket.verify(.bootstrap);
    const ref = try reference(input);
    if (input.handoff != null) return error.CheckpointActivationChanged;
    if (bytes.len == 0 or bytes.len > max_wire_bytes) return error.InvalidResponse;
    const parsed = try record_reader.parseFromSlice(Wire, a, bytes, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
    errdefer parsed.deinit();
    const value = &parsed.value;
    if (value.reporter != ticket.reporter or !std.meta.eql(value.requester, try ticket.identity.digest()))
        return error.StoreRootEnrollmentChanged;
    try value.start.requireScope(ticket.metadata_group, ticket.range_group);
    const slot = try unionSlot(ticket, value.start, value.previous, &value.live);
    try value.authority.pending.validate(a);
    try value.authority.requireInitialBounds(a);
    if (!value.authority.pending.reserve_ranges or value.authority.pending.serving_installation != null)
        return error.StoreRootEnrollmentChanged;
    try value.previous.requireAuthority(a, value.authority);
    if (value.handoff) |tip| {
        if (!std.meta.eql(tip.published, value.start.predecessor) or std.mem.allEqual(u8, &tip.checksum, 0) or
            !std.meta.eql(tip.operation orelse return error.CheckpointActivationChanged, ref.operation))
            return error.CheckpointActivationChanged;
    }
    const owner = parsed.arena.allocator();
    const n: usize = value.live.count;
    if (value.wrapping.len != n or value.wrapping_refs.len != n) return error.StoreRootEnrollmentChanged;
    for (value.wrapping, value.wrapping_refs) |pin, refs| {
        if (pin) |digest| {
            if (std.mem.allEqual(u8, &digest, 0)) return error.StoreRootEnrollmentChanged;
        } else if (refs != null or value.handoff != null or value.authority.pending.definition.policy.initial_wrapping_keys != null)
            return error.StoreRootEnrollmentChanged;
        if (refs) |pair| if (std.mem.allEqual(u8, &pair.file, 0) or std.mem.allEqual(u8, &pair.field, 0))
            return error.StoreRootEnrollmentChanged;
    }
    if (value.verifiers.len != base64.Encoder.calcSize((n + 1) * @sizeOf(Key))) return error.InvalidCheckpointVerifier;
    const keys = try owner.alloc(Key, n + 1);
    base64.Decoder.decode(std.mem.sliceAsBytes(keys), value.verifiers) catch return error.InvalidCheckpointVerifier;
    const prior_keys = try owner.dupe(Key, keys[0..n]);
    prior_keys[slot] = keys[n];
    const voters = try owner.alloc(activation.Voter, n);
    for (voters, value.start.next.replicas, value.live.reporters[0..n]) |*voter, *member, reporter| {
        const id = member.identity;
        voter.* = .{
            .node = id.node_id,
            .store = id.store_id,
            .physical_root = id.root_incarnation,
            .reporter = reporter,
            .classical_key = id.public_key,
            .pq_key_id = member.activation_key_id,
        };
    }
    const result: Assignment = .{
        .authority = value.authority,
        .start = value.start,
        .previous = value.previous,
        .wrapping = value.wrapping,
        .wrapping_refs = value.wrapping_refs,
        .handoff = value.handoff,
        .keys = keys[0..n],
        .previous_keys = prior_keys,
        .live = value.live,
        .voters = voters,
        .requester = value.requester,
        .reporter = value.reporter,
    };
    const prepared = try result.replacement().prepare(a);
    if (!std.meta.eql(prepared.operation, ref.operation)) return error.CheckpointActivationChanged;
    for (value.previous.replicas, prior_keys) |*member, *key| try member.verifyPq(value.previous.scope, key);
    return .{ .arena = parsed.arena, .value = result };
}
