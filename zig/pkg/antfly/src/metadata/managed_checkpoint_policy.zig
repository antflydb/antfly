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

//! Durable proof requirement for a managed Raft group. Absence means the
//! upgrade has not activated. Once activated, no replacement metadata
//! image may return the group to the legacy policy.
const std = @import("std");
const local = @import("antfly_local_sources");
const incarnation = local.metadata_incarnation;
const group_ids = local.common_group_ids;

const magic = "AFCPQF1\x00";

/// Immutable receipt selected by the committed activation and current
/// bootstrap roster. The digest also pins the authenticated ancestry.
pub const Handoff = struct {
    published: Activation,
    checksum: [32]u8,
    /// Present only while the predecessor is fenced by another reservation.
    operation: ?[32]u8 = null,
};

pub const HandoffRead = struct {
    terminal: Handoff,
    prior: ?Handoff = null,

    pub fn selected(self: HandoffRead) Handoff {
        return self.prior orelse self.terminal;
    }
};

/// Read the retained policy together with the current pinned identities of
/// the requesting voter and its peer. The ticket authenticates the requester.
pub const Query = struct {
    ticket: @import("managed_table_file.zig").TicketRequest,
    peer: u64,
    cohort: [32]u8,
    /// Only snapshot transfer needs the exact, current file reservation.
    include_transfer_binding: ?bool = null,
    include_activation_intent: ?bool = null,
    handoff: ?HandoffRead = null,
    /// Scope this read to one committed replacement for a current member
    /// of either roster. A nested handoff is bound to the same operation.
    assignment: ?[32]u8 = null,
    /// Pre-reservation read from the activated seal donor. Mutually
    /// exclusive with a committed assignment or historical read.
    preview: ?@import("managed_checkpoint_preview.zig").Request = null,
    activation: ?@import("../raft/transport/managed_checkpoint_activation.zig").Cut = null,
};

pub const Authority = struct {
    pub const max_wire_bytes = 24 * 1024;

    cohort: [32]u8,
    file_plan_digest: [32]u8,
    policy_revision: ?u64,
    next_activation_voter: ?u64 = null,
    pending_activation: ?@import("../raft/transport/managed_checkpoint_activation.zig").Cut = null,
    local: ?@import("store_root_enrollment.zig").PqPin,
    remote: ?@import("store_root_enrollment.zig").PqPin,

    /// The ordered cohort authenticates membership. A file replacement can
    /// retain those voters, so the local reservation must still match in full.
    pub fn requirePlan(self: *const Authority, a: std.mem.Allocator, plan: @import("managed_table_file.zig").Plan) !void {
        const commitment = plan.cohort_digest orelse return error.StoreRootEnrollmentChanged;
        if (!std.crypto.timing_safe.eql([32]u8, self.cohort, commitment)) return error.StoreRootEnrollmentChanged;
        const digest = try @import("managed_table_file.zig").ReservationOffer.digest(a, plan);
        if (!std.crypto.timing_safe.eql([32]u8, self.file_plan_digest, digest)) return error.StoreRootEnrollmentChanged;
    }
};

/// A single linearizable read binds the pins and activation to the same
/// verified bootstrap ticket. Never accept an ordinary authority reply in
/// its place. In particular, the cohort alone does not bind the file ID.
pub const TransferAuthority = struct {
    pub const max_wire_bytes = Authority.max_wire_bytes + 8 * 1024;

    policy: Authority,
    plan: @import("managed_table_file.zig").Plan,
    reporter: u64,
    peer: @import("store_root_enrollment.zig").Identity,

    pub fn requireCurrent(self: *const TransferAuthority, a: std.mem.Allocator, plan: @import("managed_table_file.zig").Plan, reporter: u64, peer: u64) !void {
        if (!std.meta.eql(self.plan, plan) or self.reporter != reporter or self.peer.node_id != peer or peer == plan.identity.node_id)
            return error.StoreRootEnrollmentChanged;
        try self.policy.requirePlan(a, plan);
    }
};

pub const Scope = struct {
    metadata_incarnation: incarnation.MetadataClusterIncarnation,
    data_group: u64,

    fn validate(self: Scope) !void {
        if (!group_ids.isDataGroupId(self.data_group) or !incarnation.isValid(self.metadata_incarnation))
            return error.InvalidCheckpointProofPolicy;
    }
};

pub const Activation = struct {
    scope: Scope,
    /// Committed metadata apply index of the activation decision.
    revision: u64,
    /// Fixed cohort digest from the same metadata decision. Transition
    /// authorization must prove all voters of this cohort before publishing.
    cohort: [32]u8,

    pub const encoded_size = magic.len + 32 + 8 + 8 + 32;

    fn validate(self: Activation) !void {
        try self.scope.validate();
        if (self.revision == 0 or std.mem.allEqual(u8, &self.cohort, 0))
            return error.InvalidCheckpointProofPolicy;
    }

    pub fn encode(self: Activation) ![encoded_size]u8 {
        try self.validate();
        var bytes: [encoded_size]u8 = undefined;
        bytes[0..magic.len].* = magic.*;
        const fields = bytes[magic.len..];
        fields[0..32].* = self.scope.metadata_incarnation;
        std.mem.writeInt(u64, fields[32..40], self.scope.data_group, .big);
        std.mem.writeInt(u64, fields[40..48], self.revision, .big);
        fields[48..80].* = self.cohort;
        return bytes;
    }

    pub fn decode(input: []const u8) !Activation {
        if (input.len != encoded_size or !std.mem.startsWith(u8, input, magic))
            return error.InvalidCheckpointProofPolicy;
        const fields = input[magic.len..][0..80];
        const activation: Activation = .{
            .scope = .{
                .metadata_incarnation = fields[0..32].*,
                .data_group = std.mem.readInt(u64, fields[32..40], .big),
            },
            .revision = std.mem.readInt(u64, fields[40..48], .big),
            .cohort = fields[48..80].*,
        };
        try activation.validate();
        return activation;
    }
};

/// Use the metadata cluster's existing group prefix for snapshot coverage.
/// A cohort replacement still looks up the same policy key.
pub fn key(buf: []u8, metadata_group: u64, data_group: u64) ![]const u8 {
    if (!group_ids.isDataGroupId(data_group)) return error.InvalidCheckpointProofPolicy;
    const prefix = try keyPrefix(buf, metadata_group);
    const tail = try std.fmt.bufPrint(buf[prefix.len..], "{x:0>16}", .{data_group});
    return buf[0 .. prefix.len + tail.len];
}

pub fn keyPrefix(buf: []u8, metadata_group: u64) ![]const u8 {
    if (metadata_group == 0) return error.InvalidCheckpointProofPolicy;
    return std.fmt.bufPrint(buf, "metadata:{x:0>16}:managed-checkpoint-proof-floor:", .{metadata_group});
}

pub fn dataGroupForKey(prefix: []const u8, row_key: []const u8) !?u64 {
    if (!std.mem.startsWith(u8, row_key, prefix)) return null;
    const tail = row_key[prefix.len..];
    if (tail.len != 16) return error.InvalidCheckpointProofPolicy;
    for (tail) |c| {
        if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f')) return error.InvalidCheckpointProofPolicy;
    }
    const group = std.fmt.parseInt(u64, tail, 16) catch return error.InvalidCheckpointProofPolicy;
    if (!group_ids.isDataGroupId(group)) return error.InvalidCheckpointProofPolicy;
    return group;
}

pub fn decodeSnapshotRow(prefix: []const u8, row_key: []const u8, raw: []const u8) !Activation {
    const group = (try dataGroupForKey(prefix, row_key)) orelse return error.InvalidCheckpointProofPolicy;
    const current = try Activation.decode(raw);
    if (current.scope.data_group != group) return error.InvalidCheckpointProofPolicy;
    return current;
}

/// A floor is only meaningful with its own ordered, enrolled roster. The
/// snapshot and standby validators verify every cohort signature once, at
/// the cohort row. Bind that exact row here before admitting the policy.
pub fn validateSnapshotRow(metadata_group: u64, prefix: []const u8, cluster: incarnation.MetadataClusterIncarnation, row_key: []const u8, raw: []const u8, rows: anytype) !void {
    const current = try decodeSnapshotRow(prefix, row_key, raw);
    if (!std.meta.eql(current.scope.metadata_incarnation, cluster)) return error.InvalidCheckpointProofPolicy;
    const cohort = @import("managed_replica_cohort.zig");
    var buf: [128]u8 = undefined;
    const address = try cohort.key(&buf, metadata_group, current.scope.data_group);
    const bytes = if (comptime @typeInfo(@TypeOf(rows.get(address))) == .optional)
        rows.get(address) orelse return error.InvalidCheckpointProofPolicy
    else
        rows.get(address) catch |err| switch (err) {
            error.NotFound => return error.InvalidCheckpointProofPolicy,
            else => return err,
        };
    if (!std.mem.eql(u8, &current.cohort, &cohort.durableDigest(bytes))) return error.InvalidCheckpointProofPolicy;
}

/// Resolve the floor for a live route from the current catalog image.
/// This determines the minimum policy across membership changes. A live
/// transfer additionally checks the roster via readCohortActivation.
pub fn requiresMldsa87(scope: Scope, raw: ?[]const u8) !bool {
    return (try readActivation(scope, raw)) != null;
}

pub fn readActivation(scope: Scope, raw: ?[]const u8) !?Activation {
    try scope.validate();
    const encoded = raw orelse return null;
    const current = try Activation.decode(encoded);
    if (!std.meta.eql(scope, current.scope)) return error.InvalidCheckpointProofPolicy;
    return current;
}

/// A retained floor still prohibits downgrade after a membership change,
/// but it is not an approval of a different set of signing roots.
pub fn readCohortActivation(scope: Scope, raw: ?[]const u8, cohort: [32]u8) !?Activation {
    const active = (try readActivation(scope, raw)) orelse return null;
    if (!std.mem.eql(u8, &active.cohort, &cohort)) return error.CheckpointActivationChanged;
    return active;
}

/// Compare one live row to its authenticated replacement before installing
/// a metadata snapshot. A later committed activation may bind a successor
/// cohort, but the same revision cannot name a different cohort.
pub fn requireRetained(scope: Scope, previous: ?[]const u8, incoming: ?[]const u8, snapshot_index: u64) !void {
    try scope.validate();
    const candidate = if (incoming) |raw| blk: {
        const activation = try Activation.decode(raw);
        if (!std.meta.eql(scope, activation.scope) or activation.revision > snapshot_index)
            return error.InvalidCheckpointProofPolicy;
        break :blk activation;
    } else null;
    const raw = previous orelse return;
    const old = try Activation.decode(raw);
    if (!std.meta.eql(scope, old.scope)) return error.InvalidCheckpointProofPolicy;
    const new = candidate orelse return error.CheckpointProofDowngrade;
    if (new.revision < old.revision or
        (new.revision == old.revision and !std.mem.eql(u8, &new.cohort, &old.cohort)))
        return error.CheckpointProofDowngrade;
}

/// Called with the live rows and replacement rows from an authenticated
/// metadata Raft snapshot. Only policy rows require auxiliary storage.
pub fn requireSnapshotRetains(
    alloc: std.mem.Allocator,
    metadata_group: u64,
    cluster: incarnation.MetadataClusterIncarnation,
    existing: anytype,
    incoming: anytype,
    snapshot_index: u64,
) !void {
    var prefix_buf: [96]u8 = undefined;
    const prefix = try keyPrefix(&prefix_buf, metadata_group);
    const Retention = struct { previous: ?[]const u8 = null, observed: bool = false };
    var policies = std.AutoHashMapUnmanaged(u64, Retention).empty;
    defer policies.deinit(alloc);
    for (existing) |row| {
        const group = (try dataGroupForKey(prefix, row.key)) orelse continue;
        const entry = try policies.getOrPut(alloc, group);
        if (entry.found_existing) return error.InvalidCheckpointProofPolicy;
        entry.value_ptr.* = .{ .previous = row.value };
    }
    var remaining = policies.count();
    for (incoming) |row| {
        const group = (try dataGroupForKey(prefix, row.key)) orelse continue;
        const entry = try policies.getOrPut(alloc, group);
        if (!entry.found_existing) entry.value_ptr.* = .{};
        if (entry.value_ptr.observed) return error.InvalidCheckpointProofPolicy;
        const old = entry.value_ptr.previous;
        try requireRetained(.{ .metadata_incarnation = cluster, .data_group = group }, old, row.value, snapshot_index);
        entry.value_ptr.observed = true;
        if (old != null) remaining -= 1;
    }
    if (remaining != 0) return error.CheckpointProofDowngrade;
}

test "managed checkpoint proof binds the exact physical file within a cohort and fits the wire budget" {
    const a = std.testing.allocator;
    const file = @import("managed_table_file.zig");
    const cluster = "0123456789abcdef0123456789abcdef".*;
    const commitment: [32]u8 = @splat(255);
    const plan: file.Plan = .{
        .identity = .{ .metadata_incarnation = cluster, .node_id = 2, .store_id = 3, .root_incarnation = 5, .public_key = @splat(6) },
        .group = .{ .metadata_incarnation = cluster, .metadata_group_id = 1, .group_id = 11, .namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 11 } },
        .replica_id = 1,
        .primary_policy = @splat(7),
        .policy_id = @splat(8),
        .policy_digest = @splat(9),
        .expected = .{ .owner_binding = @splat(12), .file_id = @splat(10), .installed_digest = @splat(11) },
        .cohort_digest = commitment,
    };
    const pin: @import("store_root_enrollment.zig").PqPin = .{ .key_id = @splat(255), .public_key = @splat(255) };
    const proof: Authority = .{
        .cohort = commitment,
        .file_plan_digest = try file.ReservationOffer.digest(a, plan),
        .local = pin,
        .remote = pin,
        .policy_revision = null,
        .pending_activation = .{ .metadata_incarnation = cluster, .data_group = 11, .catalog_revision = 2, .leader_term = 4, .leader = 2, .cohort = commitment, .nonce = @splat(255) },
        .next_activation_voter = 2,
    };
    const bytes = try std.json.Stringify.valueAlloc(a, proof, .{});
    defer a.free(bytes);
    try std.testing.expect(bytes.len <= Authority.max_wire_bytes);
    const decoded = try std.json.parseFromSlice(Authority, a, bytes, .{});
    defer decoded.deinit();
    try decoded.value.requirePlan(a, plan);
    var stale = plan;
    stale.expected.installed_digest[0] ^= 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, decoded.value.requirePlan(a, stale));
    stale = plan;
    stale.cohort_digest = null;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, decoded.value.requirePlan(a, stale));
    stale.cohort_digest = @splat(1);
    try std.testing.expectError(error.StoreRootEnrollmentChanged, decoded.value.requirePlan(a, stale));
}

test "managed checkpoint activation transfer requires the current reservation and bounded pin pair" {
    const a = std.testing.allocator;
    const enrollment = @import("store_root_enrollment.zig");
    const wide = std.math.maxInt(u64);
    const local_identity: enrollment.Identity = .{
        .metadata_incarnation = @splat(255),
        .node_id = wide,
        .store_id = wide,
        .root_incarnation = std.math.maxInt(u128),
        .public_key = @splat(255),
        .pq_key_id = @splat(255),
    };
    var remote = local_identity;
    remote.node_id -= 1;
    remote.store_id -= 1;
    const pin: enrollment.PqPin = .{ .key_id = @splat(255), .public_key = @splat(255) };
    const file = @import("managed_table_file.zig");
    const plan: file.Plan = .{
        .identity = local_identity,
        .group = .{
            .metadata_incarnation = local_identity.metadata_incarnation,
            .metadata_group_id = wide,
            .group_id = wide - 1,
            .namespace = .{ .table_id = wide, .shard_id = wide, .range_id = wide },
        },
        .replica_id = wide,
        .primary_policy = @splat(255),
        .policy_id = @splat(255),
        .policy_digest = @splat(255),
        .expected = .{ .file_id = @splat(255), .owner_binding = @splat(255), .installed_digest = @splat(255) },
        .cohort_digest = @splat(255),
    };
    const reply: TransferAuthority = .{
        .policy = .{
            .cohort = @splat(255),
            .file_plan_digest = try file.ReservationOffer.digest(a, plan),
            .policy_revision = wide,
            .local = pin,
            .remote = pin,
        },
        .reporter = wide,
        .peer = remote,
        .plan = plan,
    };
    const bytes = try std.json.Stringify.valueAlloc(a, reply, .{});
    defer a.free(bytes);
    try std.testing.expect(bytes.len <= TransferAuthority.max_wire_bytes);
    const parsed = try std.json.parseFromSlice(TransferAuthority, a, bytes, .{});
    defer parsed.deinit();
    try parsed.value.requireCurrent(a, reply.plan, wide, remote.node_id);
    var stale = parsed.value;
    stale.policy.file_plan_digest[0] ^= 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, stale.requireCurrent(a, reply.plan, wide, remote.node_id));
    var other = reply.plan;
    other.expected.file_id[0] ^= 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, parsed.value.requireCurrent(a, other, wide, remote.node_id));
    try std.testing.expectError(error.StoreRootEnrollmentChanged, parsed.value.requireCurrent(a, reply.plan, wide - 1, remote.node_id));
    try std.testing.expectError(error.StoreRootEnrollmentChanged, parsed.value.requireCurrent(a, reply.plan, wide, local_identity.node_id));
    const ordinary = try std.json.Stringify.valueAlloc(a, reply.policy, .{});
    defer a.free(ordinary);
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(TransferAuthority, a, ordinary, .{}));
}

test "managed checkpoint activation survives cold decode and rejects policy rewind" {
    const t = std.testing;
    const scope: Scope = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .data_group = 37 };
    const activation: Activation = .{ .scope = scope, .revision = 51, .cohort = @splat(1) };
    const encoded = try activation.encode();
    try t.expectEqual(activation, try Activation.decode(&encoded));
    try t.expect(!try requiresMldsa87(scope, null));
    try t.expect(try requiresMldsa87(scope, &encoded));
    try requireRetained(scope, &encoded, &encoded, 51);
    try t.expectError(error.CheckpointProofDowngrade, requireRetained(scope, &encoded, null, 52));
    try t.expectError(error.InvalidCheckpointProofPolicy, requireRetained(scope, null, &encoded, 50));

    var replacement = activation;
    replacement.cohort = @splat(2);
    var replacement_bytes = try replacement.encode();
    try t.expectError(error.CheckpointProofDowngrade, requireRetained(scope, &encoded, &replacement_bytes, 52));
    replacement.revision = 50;
    replacement_bytes = try replacement.encode();
    try t.expectError(error.CheckpointProofDowngrade, requireRetained(scope, &encoded, &replacement_bytes, 52));
    replacement.revision = 52;
    replacement_bytes = try replacement.encode();
    try requireRetained(scope, &encoded, &replacement_bytes, 52);
    try t.expect(try requiresMldsa87(scope, &replacement_bytes));
    try t.expectEqual(@as(?Activation, null), try readCohortActivation(scope, null, activation.cohort));
    try t.expectError(error.CheckpointActivationChanged, readCohortActivation(scope, &encoded, replacement.cohort));
    try t.expectError(error.CheckpointActivationChanged, readCohortActivation(scope, &replacement_bytes, activation.cohort));
    try t.expectEqual(@as(?Activation, replacement), try readCohortActivation(scope, &replacement_bytes, replacement.cohort));
    replacement.scope.data_group += 1;
    replacement_bytes = try replacement.encode();
    try t.expectError(error.InvalidCheckpointProofPolicy, requiresMldsa87(scope, &replacement_bytes));
    try t.expectError(error.InvalidCheckpointProofPolicy, requireRetained(scope, &encoded, &replacement_bytes, 52));
    try t.expectError(error.InvalidCheckpointProofPolicy, requiresMldsa87(scope, encoded[1..]));
    const wrong_cluster: Scope = .{ .metadata_incarnation = "1123456789abcdef0123456789abcdef".*, .data_group = scope.data_group };
    try t.expectError(error.InvalidCheckpointProofPolicy, requiresMldsa87(wrong_cluster, &encoded));
    try t.expectError(error.InvalidCheckpointProofPolicy, key(&.{}, 1, group_ids.main_metadata_group_id));
    var buf: [96]u8 = undefined;
    try t.expectEqualStrings("metadata:0000000000000001:managed-checkpoint-proof-floor:0000000000000025", try key(&buf, 1, scope.data_group));
}

test "managed checkpoint snapshot retention keeps every activated group" {
    const t = std.testing;
    const Row = struct { key: []const u8, value: []const u8 };
    const cluster = "0123456789abcdef0123456789abcdef".*;
    var first_key: [96]u8 = undefined;
    var second_key: [96]u8 = undefined;
    const first = try key(&first_key, 1, 37);
    const second = try key(&second_key, 1, 38);
    const first_policy: Activation = .{ .scope = .{ .metadata_incarnation = cluster, .data_group = 37 }, .revision = 11, .cohort = @splat(1) };
    const second_policy: Activation = .{ .scope = .{ .metadata_incarnation = cluster, .data_group = 38 }, .revision = 12, .cohort = @splat(2) };
    const first_bytes = try first_policy.encode();
    const second_bytes = try second_policy.encode();
    const live = [_]Row{ .{ .key = first, .value = &first_bytes }, .{ .key = second, .value = &second_bytes } };
    const empty: []const Row = &.{};
    try requireSnapshotRetains(t.allocator, 1, cluster, empty, &live, 12);
    try requireSnapshotRetains(t.allocator, 1, cluster, &live, &live, 13);
    try t.expectError(error.CheckpointProofDowngrade, requireSnapshotRetains(t.allocator, 1, cluster, &live, live[0..1], 13));
    try t.expectError(error.InvalidCheckpointProofPolicy, requireSnapshotRetains(t.allocator, 1, cluster, empty, &live, 11));
    // A newer snapshot may advance one cohort while retaining an older
    // group. Its overall commit index cannot authorize a per-group rewind.
    var successor = first_policy;
    successor.revision = 14;
    successor.cohort = @splat(3);
    const successor_bytes = try successor.encode();
    const advanced = [_]Row{ live[1], .{ .key = first, .value = &successor_bytes } };
    try requireSnapshotRetains(t.allocator, 1, cluster, &live, &advanced, 14);
    try t.expectError(error.InvalidCheckpointProofPolicy, requireSnapshotRetains(t.allocator, 1, cluster, &live, &advanced, 13));
    var later = second_policy;
    later.revision = 15;
    later.cohort = @splat(4);
    const later_bytes = try later.encode();
    var mixed = [_]Row{ .{ .key = second, .value = &later_bytes }, live[0] };
    try t.expectError(error.CheckpointProofDowngrade, requireSnapshotRetains(t.allocator, 1, cluster, &advanced, &mixed, 15));
    mixed[1] = advanced[1];
    try requireSnapshotRetains(t.allocator, 1, cluster, &advanced, &mixed, 15);
    later.scope.metadata_incarnation[0] = 'f';
    const foreign = try later.encode();
    mixed[0].value = &foreign;
    try t.expectError(error.InvalidCheckpointProofPolicy, requireSnapshotRetains(t.allocator, 1, cluster, &advanced, &mixed, 15));
    const swapped = [_]Row{ .{ .key = first, .value = &second_bytes }, .{ .key = second, .value = &first_bytes } };
    try t.expectError(error.InvalidCheckpointProofPolicy, requireSnapshotRetains(t.allocator, 1, cluster, &live, &swapped, 13));
    const duplicate = [_]Row{ live[0], live[0] };
    try t.expectError(error.InvalidCheckpointProofPolicy, requireSnapshotRetains(t.allocator, 1, cluster, empty, &duplicate, 13));
    try t.expectError(error.InvalidCheckpointProofPolicy, requireSnapshotRetains(t.allocator, 1, cluster, &duplicate, &live, 13));
}
