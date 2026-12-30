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

//! Resolve one prospective replacement from an activated donor's current
//! registration. A preview is not a reservation. Start must still validate
//! the encrypted manifest and signed next roster in its own transaction.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const signing = local.storage_db_root_signing_identity;
const selection = @import("../data/cohort_selection.zig");
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const cohort = @import("managed_replica_cohort.zig");
const coordinator = @import("managed_cohort_coordinator.zig");
const files = @import("managed_table_file.zig");
const policy = @import("managed_checkpoint_policy.zig");
const successor = @import("managed_checkpoint_successor.zig");
const Context = local.api_operation.RequestContext;
const A = std.mem.Allocator;
const Key = signing.PqPublicKey;
const Digest = [32]u8;

pub const Request = struct {
    sealed: successor.Seal,
    incoming_store: u64,
};

/// The operation's existing bootstrap credential authenticates the caller.
/// The outgoing voter is the peer. The incoming node and both rosters are
/// discovered only through the metadata owner's authenticated response.
pub fn query(ticket: files.TicketRequest, sealed: successor.Seal, outgoing_node: u64, incoming_store: u64) !policy.Query {
    const input: policy.Query = .{
        .ticket = ticket,
        .peer = outgoing_node,
        .cohort = sealed.cut.cohort,
        .preview = .{ .sealed = sealed, .incoming_store = incoming_store },
    };
    try ticket.verify(.bootstrap);
    _ = try request(input);
    return input;
}

pub fn request(input: policy.Query) !Request {
    const desired = input.preview orelse return error.CheckpointActivationChanged;
    const ticket = input.ticket;
    const donor = ticket.identity;
    if (input.handoff != null or input.assignment != null or input.activation != null or
        input.include_transfer_binding != null or input.include_activation_intent != null or
        input.peer == 0 or input.peer == donor.node_id or desired.sealed.cut.donor != donor.node_id or
        desired.incoming_store == 0 or desired.incoming_store == donor.store_id or std.mem.allEqual(u8, &input.cohort, 0))
        return error.CheckpointActivationChanged;
    selection.validateSelection(ticket.range_group, input.cohort, .{
        .cut = desired.sealed.cut,
        .manifest_sha256 = desired.sealed.manifest_sha256,
    }) catch return error.CheckpointActivationChanged;
    return desired;
}

// JSON may escape URL bytes and encode a public key as a decimal array.
// Send no endpoint for a survivor whose signed attestation is still fresh.
const max_url = @import("managed_table_birth.zig").PointRoute.max_data_url_bytes;
pub const max_wire_bytes = cohort.max_bytes + (cohort.max_replicas + 1) * (6 * (@sizeOf(Key) + max_url) + 1024);

pub const Wire = struct {
    desired: Request,
    outgoing: u64,
    requester: Digest,
    reporter: u64,
    floor: policy.Activation,
    revision: u64,
    generation: u64,
    previous: cohort.Cohort,
    departed_key: Key,
    candidates: []const cohort.Candidate,

    fn requireLayout(self: *const Wire, input: policy.Query) !void {
        const desired = try request(input);
        const ticket = input.ticket;
        if (!std.meta.eql(self.desired, desired) or self.outgoing != input.peer or
            !std.meta.eql(self.requester, try ticket.identity.digest()) or self.reporter != ticket.reporter)
            return error.CheckpointActivationChanged;
        _ = try self.floor.encode();
        const scope = self.previous.scope;
        const members = self.previous.replicas;
        if (self.floor.scope.data_group != ticket.range_group or scope.range.group_id != ticket.range_group or
            scope.range.metadata_group_id != ticket.metadata_group or
            !std.meta.eql(self.floor.scope.metadata_incarnation, ticket.identity.metadata_incarnation) or
            !std.meta.eql(scope.range.metadata_incarnation, ticket.identity.metadata_incarnation) or
            !std.meta.eql(self.floor.cohort, input.cohort) or self.revision < self.floor.revision or
            self.generation <= scope.transition_generation or members.len < 2 or members.len > cohort.max_replicas or
            members.len != self.candidates.len)
            return error.CheckpointActivationChanged;

        var donor = false;
        var replaced = false;
        var last: u64 = 0;
        for (members, self.candidates) |*prior, *candidate| {
            const id = candidate.identity;
            try id.validate();
            if (candidate.reporter == 0 or id.node_id <= last or !std.meta.eql(id.metadata_incarnation, ticket.identity.metadata_incarnation))
                return error.StoreRootEnrollmentChanged;
            last = id.node_id;
            const changed = prior.identity.node_id == input.peer;
            if (changed) {
                if (replaced or id.store_id != desired.incoming_store or candidate.conflicts(members)) return error.StoreRootEnrollmentChanged;
                replaced = true;
            } else {
                if (!std.meta.eql(id, prior.identity) or !std.meta.eql(signing.pqKeyId(&candidate.verifier), prior.activation_key_id))
                    return error.StoreRootEnrollmentChanged;
                if (id.node_id == ticket.identity.node_id) {
                    if (!std.meta.eql(id, ticket.identity) or candidate.reporter != ticket.reporter) return error.StoreRootEnrollmentChanged;
                    donor = true;
                }
            }
            if (changed or prior.reporter_incarnation != candidate.reporter) {
                if (!cohort.Candidate.validUrl(candidate.api_url)) return error.StoreRootEnrollmentChanged;
            } else if (candidate.api_url.len != 0) return error.StoreRootEnrollmentChanged;
        }
        if (!donor or !replaced) return error.CheckpointActivationChanged;
    }

    pub fn reply(self: *const Wire, a: A, input: policy.Query) ![]u8 {
        try self.requireLayout(input);
        const raw = try std.json.Stringify.valueAlloc(a, self.*, .{});
        errdefer a.free(raw);
        if (raw.len > max_wire_bytes) return error.CatalogCommandTooLarge;
        return raw;
    }
};

pub const Preview = struct {
    wire: Wire,
    arena: *std.heap.ArenaAllocator,

    /// Borrow all returned slices from this parsed Preview. Re-attest only
    /// the incoming store and survivors whose process identity changed.
    pub fn current(self: *const Preview, a: A, context: Context, transport: coordinator.ReplicaTransport) !successor.Current {
        const bounded = try coordinator.setupDeadline(context);
        try bounded.ensureActive();
        const plan = &self.wire;
        const previous = plan.previous;
        const roster = previous.replicas;
        const owner = self.arena.allocator();
        const members = try owner.alloc(cohort.Replica, roster.len);
        const voters = try owner.alloc(activation.Voter, roster.len);
        const keys = try owner.alloc(Key, roster.len);
        for (roster, plan.candidates, members, voters, keys) |*prior, *candidate, *member, *voter, *key| {
            member.* = if (candidate.api_url.len == 0)
                prior.*
            else
                try transport.attestManagedCohort(a, bounded, previous.scope, candidate.*);
            key.* = candidate.verifier;
            voter.* = .{
                .node = member.identity.node_id,
                .store = member.identity.store_id,
                .physical_root = member.identity.root_incarnation,
                .reporter = member.reporter_incarnation,
                .classical_key = member.identity.public_key,
                .pq_key_id = member.activation_key_id,
            };
        }
        const result: successor.Current = .{
            .predecessor = plan.floor,
            .authorized_revision = plan.revision,
            .catalog_revision = plan.revision,
            .sealed = plan.desired.sealed,
            // Only a subsequently mounted WAL can supply the joint and exit positions.
            .membership = .{ .generation = plan.generation, .joint_term = 0, .joint_index = 0, .exit_term = 0, .exit_index = 0 },
            .previous = previous,
            .successor = .{ .scope = previous.scope, .replicas = members },
            .voters = voters,
            .keys = keys,
        };
        _ = try result.replacement().prepare(a);
        return result;
    }
};

/// The caller must use a response from the authenticated metadata owner.
/// Verify the retained roster against the donor's original cohort pin.
pub fn open(a: A, input: policy.Query, raw: []const u8) !std.json.Parsed(Preview) {
    try input.ticket.verify(.bootstrap);
    _ = try request(input);
    if (raw.len == 0 or raw.len > max_wire_bytes) return error.InvalidResponse;
    const parsed = try record_reader.parseFromSlice(Wire, a, raw, .{ .allocate = .alloc_always, .duplicate_field_behavior = .@"error" });
    errdefer parsed.deinit();
    const value = &parsed.value;
    try value.requireLayout(input);
    try value.previous.validate(a);
    const roster = try std.json.Stringify.valueAlloc(a, value.previous, .{});
    defer a.free(roster);
    if (roster.len > cohort.max_bytes or !std.meta.eql(cohort.durableDigest(roster), input.cohort))
        return error.CheckpointActivationChanged;
    for (value.previous.replicas, value.candidates) |*member, *candidate| {
        const pinned = if (member.identity.node_id == input.peer) &value.departed_key else &candidate.verifier;
        try member.verifyPq(value.previous.scope, pinned);
    }
    return .{ .arena = parsed.arena, .value = .{ .arena = parsed.arena, .wire = value.* } };
}

/// No metadata locks are held across attestation. Require a second
/// linearizable read of the exact same canonical input and reply before
/// returning the prospective roster for a separate operator Start.
pub fn resolve(a: A, context: Context, transport: coordinator.ReplicaTransport, catalog: anytype, input: policy.Query) !std.json.Parsed(successor.Current) {
    const bounded = try coordinator.setupDeadline(context);
    try bounded.ensureActive();
    const raw = try catalog.call(catalog.ptr, a, bounded, .{ .managed_checkpoint_authority = input });
    defer a.free(raw);
    if (raw.len > max_wire_bytes) return error.InvalidResponse;
    const parsed = try open(a, input, raw);
    errdefer parsed.deinit();
    const plan = try parsed.value.current(a, bounded, transport);
    try bounded.ensureActive();
    const after = try catalog.call(catalog.ptr, a, bounded, .{ .managed_checkpoint_authority = input });
    defer a.free(after);
    if (!std.mem.eql(u8, raw, after)) return error.CheckpointActivationChanged;
    return .{ .arena = parsed.arena, .value = plan };
}
