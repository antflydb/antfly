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

//! Reopen one published replacement through the existing authenticated
//! checkpoint-authority read. Historical reporters prove the installation.
//! Admission always uses the current signed voter ticket and active roster.
const std = @import("std");
const docstore = @import("antfly_local_sources").storage_docstore;
const framing = @import("storage/apply_store.zig").HandoffRows;
const archive = @import("managed_successor_archive.zig");
const cohort = @import("managed_replica_cohort.zig");
const files = @import("managed_table_file.zig");
const policy = @import("managed_checkpoint_policy.zig");
const enrollment = @import("store_root_enrollment.zig");
const base64 = std.base64.standard_no_pad;
const A = std.mem.Allocator;

// One archive plus predecessor slot comparisons, public verifiers for
// both rosters and the authenticated path from the current terminal.
const max_rows = archive.max_rows_per_transition + archive.max_ancestor_rows + 5 * cohort.max_replicas + 8;
const max_key_bytes = 256;
const max_frame_bytes = 2 * archive.max_transition_bytes + archive.max_ancestor_bytes + cohort.max_replicas * 16 * 1024 + max_rows * (max_key_bytes + 8) + 64;
pub const max_wire_bytes = base64.Encoder.calcSize(max_frame_bytes) + 2;

pub fn query(a: A, ticket: files.BootstrapTicket, request: files.TicketRequest) !policy.Query {
    try ticket.requireOrdinary();
    return makeQuery(a, ticket, request, null);
}

/// A reserved predecessor may recover its original selection for the
/// authenticated operation. This does not grant ordinary serving authority.
pub fn queryOriginal(a: A, ticket: files.BootstrapTicket, request: files.TicketRequest, operation: [32]u8) !policy.Query {
    if (!ticket.replacement_pending) return error.CheckpointActivationChanged;
    return makeQuery(a, ticket, request, operation);
}

fn makeQuery(a: A, ticket: files.BootstrapTicket, request: files.TicketRequest, operation: ?[32]u8) !policy.Query {
    const terminal = ticket.handoff orelse return error.CheckpointActivationChanged;
    if (!std.meta.eql(terminal.operation, operation)) return error.CheckpointActivationChanged;
    const roster = try ticket.verifiedCohort(a, request);
    defer roster.deinit();
    const peer = for (roster.value.replicas) |member| {
        if (member.identity.node_id != request.identity.node_id) break member.identity.node_id;
    } else request.identity.node_id;
    return .{ .ticket = request, .cohort = terminal.published.cohort, .peer = peer, .handoff = .{ .terminal = terminal } };
}

/// Only pass the previous() receipt of the last verified response. Keep
/// using the current ticket, never a credential from the retired roster.
pub fn previous(current: policy.Query, parent: archive.Terminal) !policy.Query {
    var next = current;
    const request = current.handoff orelse return error.CheckpointActivationChanged;
    const selected = request.selected();
    if (parent.metadata_group != current.ticket.metadata_group or
        parent.published.revision >= selected.published.revision or
        !std.meta.eql(parent.published.scope, selected.published.scope) or
        !std.meta.eql(cohort.durableDigest(parent.roster), parent.published.cohort))
        return error.CheckpointActivationChanged;
    next.handoff.?.prior = .{ .published = parent.published, .checksum = parent.checksum orelse return error.CheckpointActivationChanged };
    return next;
}

fn verify(a: A, reader: anytype, group: u64, request: policy.HandoffRead) !archive.Verified {
    // Capture and recheck the path on both sides. A valid older archive
    // alone is insufficient without its link to this pinned terminal.
    try archive.requireAncestor(reader, group, request);
    const selected = request.selected();
    return archive.read(a, reader, .{
        .metadata_group = group,
        .published = selected.published,
        .roster = try archive.handoffRoster(reader, group, selected),
        .checksum = selected.checksum,
        .snapshot_index = request.terminal.published.revision,
    });
}

/// Only the verifier chooses keys. Never serialize an arbitrary metadata
/// read, a live file, or provider material in an archive response.
fn Recorder(comptime Reader: type) type {
    return struct {
        source: Reader,
        a: A,
        group: u64,
        data: u64,
        rows: std.ArrayList(docstore.OwnedKVPair) = .empty,
        cache: std.StringHashMapUnmanaged([]const u8) = .empty,
        remaining: usize = max_frame_bytes - 64,

        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            if (self.cache.get(key)) |value| return value;
            if (try archive.decodeKey(self.group, key)) |address| {
                if (address.data != self.data) return error.InvalidCatalogRecord;
            } else {
                var buf: [128]u8 = undefined;
                const root = enrollment.recordParent(key) orelse return error.InvalidCatalogRecord;
                if (!std.mem.startsWith(u8, key, try enrollment.prefix(&buf, self.group)) or
                    (key.len != root.len and !std.mem.eql(u8, key[root.len..], enrollment.pq_key_suffix)))
                    return error.InvalidCatalogRecord;
            }
            const raw = try self.source.get(key);
            if (self.rows.items.len >= max_rows or key.len > max_key_bytes or raw.len > archive.max_value_bytes or
                key.len + 8 + raw.len > self.remaining) return error.InvalidCatalogRecord;
            self.remaining -= key.len + 8 + raw.len;
            const name = try self.a.dupe(u8, key);
            const value = try self.a.dupe(u8, raw);
            try self.cache.put(self.a, name, value);
            try self.rows.append(self.a, .{ .key = name, .value = value });
            return value;
        }
    };
}

/// Called only after the bootstrap, reservation and live pin checks in
/// managedCheckpointAuthorityJson, in that same linearizable transaction.
pub fn reply(a: A, reader: anytype, group: u64, request: policy.HandoffRead) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var recorder: Recorder(@TypeOf(reader)) = .{
        .source = reader,
        .a = arena.allocator(),
        .group = group,
        .data = request.terminal.published.scope.data_group,
    };
    {
        var proof = try verify(a, &recorder, group, request);
        defer proof.deinit(a);
        if (request.prior == null) try proof.requireCurrentFiles(a, reader);
    }
    const frame = try framing.encode(a, recorder.rows.items);
    defer a.free(frame);
    const wire = try a.alloc(u8, base64.Encoder.calcSize(frame.len) + 2);
    wire[0] = '"';
    _ = base64.Encoder.encode(wire[1 .. wire.len - 1], frame);
    wire[wire.len - 1] = '"';
    return wire;
}

const Rows = struct {
    const Value = struct { bytes: []const u8, read: bool = false };
    map: std.StringHashMapUnmanaged(Value) = .empty,
    consumed: usize = 0,

    pub fn get(self: *Rows, key: []const u8) anyerror![]const u8 {
        const value = self.map.getPtr(key) orelse return error.NotFound;
        if (!value.read) self.consumed += 1;
        value.read = true;
        return value.bytes;
    }
};

/// Verify the reply against the receipt obtained independently at bootstrap
/// or from the previous verified transition. The returned proof owns all of
/// its bytes and may outlive both the HTTP response and the bootstrap ticket.
pub fn open(a: A, input: policy.Query, ticket: files.BootstrapTicket, bytes: []const u8) !archive.Verified {
    const request = input.handoff orelse return error.CheckpointActivationChanged;
    const expected = if (request.terminal.operation) |op|
        try queryOriginal(a, ticket, input.ticket, op)
    else
        try query(a, ticket, input.ticket);
    if (!std.meta.eql(expected.handoff.?.terminal, request.terminal) or !std.meta.eql(input.cohort, expected.cohort) or
        input.peer != expected.peer or input.assignment != null or input.preview != null or
        input.include_transfer_binding != null or input.include_activation_intent != null or input.activation != null)
        return error.CheckpointActivationChanged;
    var proof = try openWire(a, input, bytes);
    errdefer proof.deinit(a);
    if (request.prior == null) {
        const slot = ticket.file.entry.plan.replica_id;
        if (slot == 0 or slot > proof.plan.slots.len) return error.CheckpointActivationChanged;
        const row = proof.plan.slots[@intCast(slot - 1)].next;
        const archived = try files.validateStored(a, input.ticket.metadata_group, row.key, row.value);
        if (!std.meta.eql(ticket.file.entry.plan, archived.plan) or !std.meta.eql(ticket.file.entry.installed, archived.installed))
            return error.CheckpointActivationChanged;
    }
    return proof;
}

/// The expected terminal comes from an independent assignment. An incoming
/// voter can verify the history but cannot claim a predecessor file.
pub fn openAssignment(a: A, input: policy.Query, expected: policy.Query, bytes: []const u8) !archive.Verified {
    var first = input;
    if (first.assignment == null or first.handoff == null or
        !std.meta.eql(first.assignment, first.handoff.?.terminal.operation)) return error.CheckpointActivationChanged;
    first.handoff.?.prior = null;
    if (!std.meta.eql(first, expected)) return error.CheckpointActivationChanged;
    return openWire(a, input, bytes);
}

fn openWire(a: A, input: policy.Query, bytes: []const u8) !archive.Verified {
    const request = input.handoff orelse return error.CheckpointActivationChanged;
    if (request.prior) |prior| {
        if (prior.operation != null or prior.published.revision >= request.terminal.published.revision or
            !std.meta.eql(prior.published.scope, request.terminal.published.scope)) return error.CheckpointActivationChanged;
    }
    if (bytes.len <= 2 or bytes.len > max_wire_bytes or bytes[0] != '"' or bytes[bytes.len - 1] != '"')
        return error.InvalidMetadataSnapshot;
    const encoded = bytes[1 .. bytes.len - 1];
    const size = base64.Decoder.calcSizeForSlice(encoded) catch return error.InvalidMetadataSnapshot;
    if (size > max_frame_bytes) return error.InvalidMetadataSnapshot;
    const frame = try a.alloc(u8, size);
    defer a.free(frame);
    base64.Decoder.decode(frame, encoded) catch return error.InvalidMetadataSnapshot;
    const rows = try framing.decode(a, frame, max_rows);
    defer a.free(rows);
    var replay: Rows = .{};
    defer replay.map.deinit(a);
    try replay.map.ensureTotalCapacity(a, @intCast(rows.len));
    for (rows) |row| {
        if (row.key.len > max_key_bytes or row.value.len > archive.max_value_bytes) return error.InvalidMetadataSnapshot;
        const entry = replay.map.getOrPutAssumeCapacity(row.key);
        if (entry.found_existing) return error.InvalidMetadataSnapshot;
        entry.value_ptr.* = .{ .bytes = row.value };
    }
    var proof = try verify(a, &replay, input.ticket.metadata_group, request);
    errdefer proof.deinit(a);
    if (replay.consumed != rows.len) return error.InvalidMetadataSnapshot;
    return proof;
}
