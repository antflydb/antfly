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

//! Build a private replica reservation from one authenticated catalog read.
//! Never accept the file id, replica number, key ids or a storage path from
//! a donor. Neither the offer nor the provisional ticket grants a vote.
const std = @import("std");
const local = @import("antfly_local_sources");
const signing = local.storage_db_root_signing_identity;
const policy = local.common_config.primary_key_policy;
const Keyring = local.common_secret_keyring.Keyring;
const managed = @import("managed_replica.zig");
const Floor = @import("managed_learner.zig").Floor;
const Wal = @import("../raft/storage/wal_replica_state.zig").WalReplicaState;
const successor = @import("../metadata/managed_checkpoint_successor.zig");
const files = @import("../metadata/managed_table_file.zig");
const cohort = @import("../metadata/managed_replica_cohort.zig");
const RangeAuthority = @import("../metadata/managed_table_birth.zig").RangeAuthority;
const A = std.mem.Allocator;
const Digest = [32]u8;

/// The node, reporter and key configuration must come from the running
/// owner. The two pin arrays are from the same authenticated assignment as
/// the replacement, indexed by predecessor slot, including the retiring one.
pub const Local = struct {
    node: managed.Node,
    reporter: u64,
    operator_secret: []const u8,
    field_keyring_path: []const u8,
    predecessor: ?*const files.BootstrapTicket = null,
    wrapping: []const ?Digest,
    wrapping_refs: []const ?files.RotationWrappingKeyRefs,
};

/// Borrows local configuration, the activation floor and the authenticated
/// replacement and range bytes. Keep it at a stable address while a mount
/// borrows its authorization. Only the offer and installation go to metadata.
pub const Reservation = struct {
    floor: Floor,
    operation: Digest,
    incoming: bool,
    owner: Wal.PlacementOwner,
    placement: managed.StoragePlacement,
    destination: files.Placement,
    ticket: files.Ticket,
    authorization: managed.IncomingAuthorization,
    operator_secret: []const u8,
    field_keyring_path: []const u8,

    pub fn mount(self: *const Reservation) !managed.Replica.IncomingMount {
        if (!self.incoming) return error.PlacementIdentityMismatch;
        try self.floor.require(self.authorization.replacement);
        return .{
            .authority = self.floor,
            .owner = self.owner,
            .authorization = &self.authorization,
            .ticket = self.ticket,
            .operator_secret = self.operator_secret,
            .field_keyring_path = self.field_keyring_path,
        };
    }

    /// The caller obtains current from the committed exit. The storage
    /// owner independently checks that exit against the mounted WAL.
    pub fn install(self: *const Reservation, a: A, current: successor.Current, source_manifest: []const u8, converted: successor.Seal) !managed.Replica.SuccessorInstall {
        const replacement = current.replacement();
        try self.floor.require(replacement);
        if (current.catalog_revision < self.authorization.replacement.catalog_revision or
            converted.cut.index < current.membership.exit_index or converted.cut.term < current.membership.exit_term or
            (converted.cut.index == current.membership.exit_index and converted.cut.term != current.membership.exit_term))
            return error.CheckpointActivationChanged;
        if (current.target) |target| if (!std.meta.eql(target.converted, converted)) return error.CheckpointActivationChanged;
        var digest: Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(source_manifest, &digest, .{});
        if (!std.meta.eql(digest, current.sealed.manifest_sha256)) return error.CheckpointActivationChanged;
        var approval = self.authorization;
        approval.replacement = replacement;
        approval.converted = converted;
        const prepared = try approval.requireReservation(a, self.ticket);
        if (!std.meta.eql(prepared.operation, self.operation)) return error.CheckpointActivationChanged;
        try self.floor.require(replacement);
        return .{
            .floor = self.floor,
            .current = current,
            .source_manifest = source_manifest,
            .converted = converted,
            .placement = self.destination,
            .ticket = self.ticket,
            .offer = approval.offer,
            .wrapping_sha256 = approval.wrapping_sha256,
            .wrapping_key_refs = approval.wrapping_key_refs,
            .operator_secret = self.operator_secret,
            .field_keyring_path = self.field_keyring_path,
        };
    }
};

/// A survivor must hold the current, fenced predecessor enrollment. A fresh
/// learner has no such file and cannot use another owner's bootstrap ticket.
fn requirePrevious(a: A, cfg: Local, proof: successor.Replacement, prepared: *const successor.Prepared, i: usize) !void {
    const ticket = cfg.predecessor orelse return error.CatalogPublicationProofPending;
    if (!ticket.replacement_pending) return error.CheckpointActivationChanged;
    if (ticket.handoff) |receipt| {
        if (!std.meta.eql(receipt.published, proof.predecessor) or std.mem.allEqual(u8, &receipt.checksum, 0) or
            !std.meta.eql(receipt.operation orelse return error.CheckpointActivationChanged, prepared.operation))
            return error.CheckpointActivationChanged;
    }
    const file = &ticket.file;
    const entry = &file.entry;
    const prior = &proof.previous.replicas[i];
    if (file.reporter != cfg.reporter or entry.plan.replica_id != i + 1 or !std.meta.eql(entry.plan.identity, prior.identity) or
        !std.meta.eql(file.installation_pq_key_id, @as(?Digest, prior.activation_key_id)) or file.rotation_pq_key_id != null or
        !std.meta.eql(entry.plan.cohort_digest, @as(?Digest, proof.predecessor.cohort)) or ticket.cohort_json.len > cohort.max_bytes or
        !std.meta.eql(cohort.durableDigest(ticket.cohort_json), proof.predecessor.cohort))
        return error.StoreRootEnrollmentChanged;
    try file.validate(a);
    try proof.previous.requireAuthority(a, file.authority);
    const installed = if (entry.installed) |*ack| ack else return error.CatalogPublicationProofPending;
    try installed.verifyEnrollment(&prepared.keys[i]);
    try installed.file.verify(.installed, cfg.operator_secret, entry.plan.expected.owner_binding);
    if (entry.rotation) |*head| {
        _ = try entry.rotationDecision(a, head.request.sequence);
        try entry.verifyHybridRotationProofs(a, &prepared.keys[i]);
        if (head.completion == .none and (head.request.live or !head.cancelled)) return error.ReadUnavailable;
    } else if (entry.previous_selection != null) return error.StoreRootEnrollmentChanged;
    if (entry.committedRotation()) |rotation| {
        if (rotation.cut_index > prepared.cut.index or rotation.cut_term > prepared.cut.term or
            (rotation.cut_index == prepared.cut.index and rotation.cut_term != prepared.cut.term) or
            !std.meta.eql(cfg.wrapping[i], @as(?Digest, rotation.wrapping_sha256)) or
            (rotation.wrapping_key_refs != null and !std.meta.eql(cfg.wrapping_refs[i], rotation.wrapping_key_refs)))
            return error.CheckpointActivationChanged;
    } else if (ticket.handoff == null) {
        // A first-generation survivor has neither archived installations
        // nor a committed rotation which could have changed its birth pin.
        if (file.authority.pending.definition.policy.initial_wrapping_keys) |birth| {
            const initial = try policy.managedReplicaWrappingDigest(birth.file, birth.field);
            if (!std.meta.eql(cfg.wrapping[i], @as(?Digest, initial))) return error.CheckpointActivationChanged;
        }
    }
}

/// Resolve names locally and retain only their fingerprints. The kernel
/// repeats this lookup when staging, so changing a keyring's active entry
/// after reservation cannot silently redirect either envelope.
pub const Pins = struct {
    digest: Digest,
    refs: files.RotationWrappingKeyRefs,

    pub fn resolve(self: Pins, a: A, primary: *Keyring, fields: *Keyring) !managed.ReplicaCheckpointWrappingIds {
        const file = try primary.idByFingerprintAlloc(a, self.refs.file);
        errdefer a.free(file);
        const field = try fields.idByFingerprintAlloc(a, self.refs.field);
        errdefer a.free(field);
        if (!std.meta.eql(self.digest, try policy.managedReplicaWrappingDigest(file, field))) return error.Forbidden;
        return .{ .file = file, .field = field };
    }
};

fn resolvePins(a: A, io: std.Io, cfg: Local, range: RangeAuthority, i: usize) !Pins {
    const path = try cfg.node.registry.keyringPath(a, io, .{ .bytes = range.pending.primary_policy });
    defer a.free(path);
    var primary: Keyring = .{ .alloc = a, .io = io, .path = path };
    var fields: Keyring = .{ .alloc = a, .io = io, .path = cfg.field_keyring_path };
    const expected = cfg.wrapping[i];
    const initial = range.pending.definition.policy.initial_wrapping_keys;
    if (cfg.wrapping_refs[i]) |refs| {
        const pins: Pins = .{ .digest = expected orelse return error.CheckpointActivationChanged, .refs = refs };
        const ids = try pins.resolve(a, &primary, &fields);
        defer a.free(ids.file);
        defer a.free(ids.field);
        return pins;
    }
    if (initial) |ids| {
        const digest = try policy.managedReplicaWrappingDigest(ids.file, ids.field);
        if (expected == null or std.meta.eql(expected.?, digest)) {
            primary.wrapping_key_id = ids.file;
            fields.wrapping_key_id = ids.field;
            try primary.validate();
            try fields.validate();
            return .{ .digest = digest, .refs = try files.RotationWrappingKeyRefs.init(ids.file, ids.field) };
        }
    }
    // An archived installation may have only a digest. In that case a
    // local active pair is admissible only if it reproduces the exact pin.
    const file_id = try primary.activeIdAlloc(a);
    defer a.free(file_id);
    const field_id = try fields.activeIdAlloc(a);
    defer a.free(field_id);
    const digest = try policy.managedReplicaWrappingDigest(file_id, field_id);
    if (expected) |pin| if (!std.meta.eql(pin, digest)) return error.CheckpointActivationChanged;
    return .{ .digest = digest, .refs = try files.RotationWrappingKeyRefs.init(file_id, field_id) };
}

pub fn reserve(a: A, io: std.Io, cfg: Local, floor: Floor, replacement: successor.Replacement, range: RangeAuthority) !Reservation {
    try floor.require(replacement);
    const prepared = try replacement.prepare(a);
    if (cfg.wrapping.len != prepared.count or cfg.wrapping_refs.len != prepared.count or
        !range.pending.reserve_ranges or range.pending.placement == null) return error.CheckpointActivationChanged;
    const scope = replacement.successor.scope;
    try range.pending.validate(a);
    try range.requireInitialBounds(a);
    try replacement.successor.requireAuthority(a, range);
    const node = cfg.node;
    const i = std.mem.indexOfScalar(u64, prepared.after[0..prepared.count], node.node_id) orelse return error.PlacementIdentityMismatch;
    const member = &replacement.successor.replicas[i];
    const identity = member.identity;
    if (identity.store_id != node.store_id or cfg.reporter == 0 or prepared.voters[i].reporter != cfg.reporter)
        return error.StoreRootEnrollmentChanged;
    for (prepared.voters) |voter| if (voter.reporter == 0) return error.StoreRootEnrollmentChanged;
    if (cfg.operator_secret.len < 32) return error.Forbidden;
    for ([_][]const u8{ node.replica_root_dir, cfg.field_keyring_path }) |path| {
        if (!std.fs.path.isAbsolute(path) or path.len >= std.fs.max_path_bytes or std.mem.indexOfScalar(u8, path, 0) != null)
            return error.InvalidConfig;
    }
    const incoming = prepared.before[i] != prepared.after[i];
    if (incoming) {
        if (cfg.predecessor != null) return error.PlacementIdentityMismatch;
    } else try requirePrevious(a, cfg, replacement, &prepared, i);
    const pins = try resolvePins(a, io, cfg, range, i);
    const request: files.OfferRequest = .{
        .scope = scope,
        .cohort_digest = prepared.successor,
        .slot = .{ .identity = identity, .replica_id = i + 1 },
        .pq_key_id = member.activation_key_id,
    };
    const offer = signed: {
        var root = try signing.load(a, io, node.replica_root_dir);
        defer std.crypto.secureZero(u8, &root.seed);
        var pq = (try signing.loadPqIdentity(a, io, node.replica_root_dir, root.root_incarnation)) orelse return error.StoreRootEnrollmentChanged;
        defer std.crypto.secureZero(u8, &pq.seed);
        break :signed try request.offer(a, cfg.operator_secret, root, &pq);
    };
    try offer.verify(a, request, &prepared.keys[i]);
    const ticket: files.Ticket = .{
        .authority = range,
        .entry = .{ .plan = offer.plan, .installed = null },
        .reporter = cfg.reporter,
        .installation_pq_key_id = member.activation_key_id,
    };
    try ticket.validate(a);
    try floor.require(replacement);
    return .{
        .floor = floor,
        .operation = prepared.operation,
        .incoming = incoming,
        .owner = .{ .node = node.node_id, .group_id = scope.range.group_id, .replica = i + 1, .generation = prepared.generation },
        .placement = managed.Replica.bootstrapPlacement(offer.plan, scope.transition_generation, true),
        .destination = .{
            .identity = identity,
            .group = scope.range,
            .replica_id = i + 1,
            .reporter_incarnation = cfg.reporter,
            .root_generation = try signing.attestedRootGeneration(managed.ManagedFileOwnerRef.root_selection),
        },
        .ticket = ticket,
        .authorization = .{
            .replacement = replacement,
            .offer = offer,
            .wrapping_sha256 = pins.digest,
            .wrapping_key_refs = pins.refs,
        },
        .operator_secret = cfg.operator_secret,
        .field_keyring_path = cfg.field_keyring_path,
    };
}
