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

//! Historical managed decoder grants are restricted to exact signed rows in
//! an approved pair of checkpoint manifests. Verify all roster transitions at
//! open, then retain only the resulting receipt commitments. No old verifier
//! is installed in the proposal or WAL admission paths.
const std = @import("std");
const history = @import("../../metadata/managed_checkpoint_history.zig");
const policy = @import("../../metadata/managed_checkpoint_policy.zig");
const successor = @import("../../metadata/managed_checkpoint_successor.zig");
const cohort = @import("../../metadata/managed_replica_cohort.zig");
const row_log = @import("../managed_row_log.zig");
const wire = @import("managed_apply_snapshot.zig");
const A = std.mem.Allocator;
const Protocol = row_log.Activation.Protocol;
const Digest = [32]u8;

/// The owner resolves the approved decision and both sets of pinned keys
/// from authenticated catalog history independently of the retained files.
pub const Archive = struct {
    record: []const u8,
    anchors: history.Anchors,
    source_manifest: []const u8,
    converted_manifest: []const u8,
};

/// Current projection values, including their big-endian committed indexes.
/// A later activation may be present only in a descendant of an older cut.
pub const Rows = struct {
    initial: ?[]const u8 = null,
    operation: ?[]const u8 = null,
    no_match: ?[]const u8 = null,
};

const protocols = [_]Protocol{ .protected_wal, .operation_wal, .no_match_wal };
const fields = .{ "initial", "operation", "no_match" };

/// This value borrows no catalog, projection or provider memory. It is built
/// only after verifying the historical signatures with their original roster.
pub const Verified = struct {
    published: policy.Activation,
    generation: u64,
    converted: successor.Seal,
    manifest: wire.CohortManifest,

    /// Same-cut rewraps preserve the exact manifest. Subsequent snapshots
    /// may append a decoder activation, never replace or omit an earlier one.
    pub fn requireManifest(self: *const Verified, group: u64, current: Digest, next: wire.CohortManifest) !void {
        if (group != self.published.scope.data_group or group != next.cut.group or
            !std.meta.eql(current, self.published.cohort) or !std.meta.eql(current, next.cut.cohort))
            return error.InvalidManagedApplyIdentity;
        const floor = self.converted.cut;
        if (next.cut.index < floor.index or next.cut.term < floor.term) return error.InvalidManagedApplyIdentity;
        next.decoder.validate(next.cut) catch return error.InvalidManagedApplyIdentity;
        if (next.cut.index == floor.index) {
            if (!std.meta.eql(next, self.manifest)) return error.InvalidManagedApplyIdentity;
            return;
        }
        inline for (fields) |name| {
            const expected = @field(self.manifest.decoder, name);
            const actual = @field(next.decoder, name);
            if (expected != null) {
                if (!std.meta.eql(expected, actual)) return error.InvalidManagedApplyIdentity;
            } else if (actual) |proof| {
                if (proof.index <= floor.index or proof.term < floor.term) return error.InvalidManagedApplyIdentity;
            }
        }
    }

    pub fn requireSeal(self: *const Verified, seal: successor.Seal) !void {
        if (seal.cut.index == self.converted.cut.index and !std.meta.eql(seal, self.converted))
            return error.InvalidManagedApplyIdentity;
    }

    /// Called only for a receipt from a validated checkpoint, never a new
    /// WAL entry. A current-roster receipt still needs ordinary verification.
    pub fn inherited(self: *const Verified, proof: wire.CohortActivation) !bool {
        const expected = switch (proof.protocol) {
            .protected_wal => self.manifest.decoder.initial,
            .operation_wal => self.manifest.decoder.operation,
            .no_match_wal => self.manifest.decoder.no_match,
        };
        if (expected) |old| {
            if (!std.meta.eql(old, proof)) return error.InvalidManagedApplyIdentity;
            return true;
        }
        if (proof.index <= self.converted.cut.index or proof.term < self.converted.cut.term) return error.InvalidManagedApplyIdentity;
        return false;
    }
};

/// Records are in publication order. An earlier history segment may be
/// omitted only when every source row verifies against the first archived
/// roster itself. A wrong source, skipped signer or missing row fails closed.
pub fn recover(a: A, authority: wire.Authority, archives: []const Archive, rows: Rows) !Verified {
    var prior: ?Verified = null;
    for (archives) |*archive| {
        try history.verify(a, archive.record, archive.anchors);
        const decision = (try history.decode(archive.record)).decision;
        if (!std.meta.eql(archive.anchors.target, decision.target)) return error.InvalidManagedApplyIdentity;
        const scope = archive.anchors.previous.scope;
        if (!std.meta.eql(authority.scope, try scope.range.scope(.{ .bytes = scope.primary_policy }))) return error.InvalidManagedApplyIdentity;
        const source = try authenticate(a, authority, decision.sealed, archive.source_manifest);
        const converted = try authenticate(a, authority, decision.target.converted, archive.converted_manifest);
        prior = try advance(if (prior) |*p| p else null, decision, archive.anchors.published, archive.anchors.previous.replicas, source, converted, rows);
    }
    return prior orelse error.InvalidManagedApplyIdentity;
}

fn authenticate(a: A, authority: wire.Authority, seal: successor.Seal, encrypted: []const u8) !wire.CohortManifest {
    const manifest = try authority.openCohortManifest(a, seal.cut, encrypted);
    var hash: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(encrypted, &hash, .{});
    if (!std.meta.eql(seal.manifest_sha256, hash)) return error.InvalidManagedApplyIdentity;
    return manifest;
}

fn advance(prior: ?*const Verified, decision: successor.Decision, published: policy.Activation, members: []const cohort.Replica, source: wire.CohortManifest, converted: wire.CohortManifest, rows: Rows) !Verified {
    const old = decision.predecessor;
    const exit = decision.membership;
    if (!std.meta.eql(old.scope, published.scope) or published.revision <= old.revision or
        !std.meta.eql(source.cut, decision.sealed.cut) or !std.meta.eql(converted.cut, decision.target.converted.cut) or
        source.cut.group != old.scope.data_group or converted.cut.group != source.cut.group or
        !std.meta.eql(source.cut.cohort, old.cohort) or !std.meta.eql(converted.cut.cohort, published.cohort) or
        converted.cut.index < exit.exit_index or converted.cut.term < exit.exit_term or
        (converted.cut.index == exit.exit_index and converted.cut.term != exit.exit_term) or
        converted.cut.term > decision.cut.leader_term or
        !std.meta.eql(source.decoder, converted.decoder) or !std.meta.eql(source.primary_receipt, converted.primary_receipt))
        return error.InvalidManagedApplyIdentity;
    source.decoder.validate(source.cut) catch return error.InvalidManagedApplyIdentity;
    converted.decoder.validate(converted.cut) catch return error.InvalidManagedApplyIdentity;
    if (prior) |parent| {
        if (!std.meta.eql(old, parent.published) or exit.generation <= parent.generation) return error.InvalidManagedApplyIdentity;
        try parent.requireSeal(decision.sealed);
        try parent.requireManifest(old.scope.data_group, old.cohort, source);
    }
    inline for (fields, protocols) |name, protocol| {
        if (@field(source.decoder, name)) |proof| {
            const row = @field(rows, name) orelse return error.InvalidManagedApplyIdentity;
            if (row.len <= 8 or std.mem.readInt(u64, row[0..8], .big) != proof.index) return error.InvalidManagedApplyIdentity;
            const encoded = row[8..];
            const activation = try row_log.Activation.decode(encoded);
            if (activation.challenge.protocol != protocol or activation.challenge.term != proof.term or
                !std.meta.eql(proof, wire.CohortActivation.identify(proof.index, proof.term, protocol, encoded)))
                return error.InvalidManagedApplyIdentity;
            if (prior == null or !try prior.?.inherited(proof))
                try verifyRoster(activation, old.cohort, proof.term, members);
        }
    }
    return .{
        .published = published,
        .generation = exit.generation,
        .converted = decision.target.converted,
        .manifest = converted,
    };
}

/// Shared by live admission and archival replay. Which cohort is authorized
/// comes from the caller's authenticated scope, never the proof's challenge.
pub fn verifyRoster(activation: row_log.Activation, expected: Digest, term: u64, members: []const cohort.Replica) !void {
    if (members.len == 0 or members.len > row_log.Activation.max_voters) return error.InvalidManagedApplyIdentity;
    var keys: [row_log.Activation.max_voters]Digest = undefined;
    var pins: [row_log.Activation.max_voters]Digest = undefined;
    for (members, 0..) |*member, i| {
        keys[i] = member.identity.public_key;
        pins[i] = member.activation_key_id;
    }
    try activation.verifyPinned(expected, term, keys[0..members.len], pins[0..members.len]);
}

test "managed checkpoint activation rejects disordered or unbound decoder receipts" {
    const t = std.testing;
    const decoder: wire.CohortDecoderState = .{
        .initial = wire.CohortActivation.identify(1, 2, .protected_wal, "first"),
        .operation = wire.CohortActivation.identify(3, 3, .operation_wal, "second"),
        .no_match = wire.CohortActivation.identify(4, 3, .no_match_wal, "third"),
    };
    try decoder.validate(null);
    var stale = decoder;
    stale.operation.?.index = 1;
    try t.expectError(error.InvalidSnapshot, stale.validate(null));
    stale = decoder;
    stale.no_match.?.term = 2;
    try t.expectError(error.InvalidSnapshot, stale.validate(null));
    stale = decoder;
    stale.initial.?.proof_sha256 = @splat(0);
    try t.expectError(error.InvalidSnapshot, stale.validate(null));
    stale = decoder;
    stale.operation = null;
    try t.expectError(error.InvalidSnapshot, stale.validate(null));
}

pub const testing = if (@import("builtin").is_test) struct {
    const local = @import("antfly_local_sources");
    const signing = local.storage_db_root_signing_identity;
    const activation = @import("../../raft/transport/managed_checkpoint_activation.zig");

    fn signRow(a: A, roots: []const signing.State, pq: []const signing.PqIdentity, members: []const cohort.Replica, signer_digest: Digest, index: u64, term: u64, protocol: Protocol, nonce: u8) ![]u8 {
        const challenge: row_log.Activation.Challenge = .{ .cohort_digest = signer_digest, .term = term, .protocol = protocol, .nonce = @splat(nonce) };
        const transcript = try challenge.transcript();
        const signatures = try a.alloc([64]u8, members.len);
        defer a.free(signatures);
        const contributions = try a.alloc(row_log.Activation.Contribution, members.len);
        defer a.free(contributions);
        for (members, signatures, contributions) |*member, *signature, *contribution| {
            const slot: usize = @intCast(member.identity.node_id - 1);
            signature.* = try roots[slot].sign(&transcript);
            var signer = try row_log.Activation.Signer.init(&pq[slot], member.activation_key_id);
            defer std.crypto.secureZero(u8, &signer.root.seed);
            contribution.* = try signer.countersign(.approval, &transcript, signature.*);
        }
        const proof: row_log.Activation = .{ .challenge = challenge, .signatures = signatures, .contributions = contributions };
        const encoded = try proof.encode(a);
        defer a.free(encoded);
        const value = try a.alloc(u8, 8 + encoded.len);
        std.mem.writeInt(u64, value[0..8], index, .big);
        @memcpy(value[8..], encoded);
        return value;
    }

    /// Reuse independently enrolled roots from the managed successor fixture.
    /// The archive is signed anew with exact source and destination rows.
    pub fn testLineage(a: A, directory: []const u8, fixture: successor.Current, roots: []const signing.State, pq: []const signing.PqIdentity) !void {
        const t = std.testing;
        const io = t.io;
        var current = fixture;
        const scope = current.previous.scope;
        const registry: local.common_config.primary_key_policy.SnapshotRegistry = .{ .directory = directory };
        var transfer = try registry.resolve(a, io, .{ .bytes = scope.primary_policy }, scope.range);
        defer transfer.deinit(a);
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const authority: wire.Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
        const physical = @import("../managed_replica.zig").decoder_testing;
        const old = current.predecessor.cohort;
        const members = current.previous.replicas;
        const first = try signRow(a, roots, pq, members, old, 1, 6, .protected_wal, 1);
        defer a.free(first);
        const second = try signRow(a, roots, pq, members, old, 2, 7, .operation_wal, 2);
        defer a.free(second);
        const third = try signRow(a, roots, pq, members, old, 3, 8, .no_match_wal, 3);
        defer a.free(third);
        const rows: Rows = .{ .initial = first, .operation = second, .no_match = third };
        var cut = current.sealed.cut;
        cut.index = 4;
        cut.term = 8;
        var source: wire.CohortManifest = .{
            .cut = cut,
            .decoder = .{
                .initial = wire.CohortActivation.identify(1, 6, .protected_wal, first[8..]),
                .operation = wire.CohortActivation.identify(2, 7, .operation_wal, second[8..]),
                .no_match = wire.CohortActivation.identify(3, 8, .no_match_wal, third[8..]),
            },
            .primary_receipt = null,
            .projection = undefined,
            .primary = undefined,
        };
        try physical.components(a, directory, authority, "source", scope.definition_digest, &source, rows);
        const before = try authority.sealCohortManifest(a, io, source);
        defer a.free(before);
        current.sealed = try successor.Seal.open(a, authority, cut, before);
        current.membership.joint_index = 6;
        current.membership.exit_index = 8;
        var converted = source;
        converted.cut.cohort = (try current.replacement().prepare(a)).successor;
        converted.cut.index = 9;
        converted.cut.term = 9;
        try physical.components(a, directory, authority, "converted", scope.definition_digest, &converted, rows);
        const after = try authority.sealCohortManifest(a, io, converted);
        defer a.free(after);
        current.target = .{ .converted = try successor.Seal.open(a, authority, converted.cut, after), .recipients_sha256 = fixture.target.?.recipients_sha256 };
        const decision = try successor.plan(a, current, 2, 9);
        const approvals = try a.alloc(activation.Approval, current.voters.len);
        defer a.free(approvals);
        const receipts = try a.alloc(activation.Verified, current.voters.len);
        defer a.free(receipts);
        for (current.voters, approvals, receipts) |voter, *approval, *receipt| {
            const slot: usize = @intCast(voter.node - 1);
            const message = try voter.message(decision.cut);
            approval.* = .{ .classical = try roots[slot].sign(&message), .pq = try pq[slot].sign(&message, activation.context) };
            receipt.* = try decision.verifyApproval(current, voter.node, approval);
        }
        const published = try decision.publish(a, current, receipts, current.catalog_revision + 1);
        const keys = try a.alloc(signing.PqPublicKey, members.len);
        defer a.free(keys);
        for (members, keys) |*member, *key| key.* = try pq[@intCast(member.identity.node_id - 1)].verifier();
        const record = try history.encode(a, decision, .{ .current = current, .previous_keys = keys, .published = published }, approvals);
        defer a.free(record);
        const archive: Archive = .{
            .record = record,
            .anchors = .{
                .predecessor = current.predecessor,
                .previous = current.previous,
                .previous_keys = keys,
                .next = current.successor,
                .next_keys = current.keys,
                .approved = decision.cut,
                .target = decision.target,
                .published = published,
                .snapshot_index = published.revision,
            },
            .source_manifest = before,
            .converted_manifest = after,
        };
        try physical.reopen(a, directory, authority, .{ .scope = transfer.scope, .keyring_path = transfer.keyring_path }, archive, third);
        const verified = try recover(a, authority, &.{archive}, rows);
        try verified.requireSeal(decision.target.converted);
        try verified.requireManifest(cut.group, published.cohort, converted);
        try t.expect(try verified.inherited(source.decoder.initial.?));
        try t.expect(try verified.inherited(source.decoder.operation.?));
        try t.expect(try verified.inherited(source.decoder.no_match.?));
        const decoded = try row_log.Activation.decode(first[8..]);
        try t.expectError(error.InvalidManagedApplyIdentity, verifyRoster(decoded, published.cohort, 6, current.successor.replicas));
        try t.expectError(error.InvalidManagedApplyIdentity, verifyRoster(decoded, old, 6, current.successor.replicas));
        const alternate = try signRow(a, roots, pq, members, old, 1, 6, .protected_wal, 4);
        defer a.free(alternate);
        try verifyRoster(try row_log.Activation.decode(alternate[8..]), old, 6, members);
        var changed = rows;
        changed.initial = alternate;
        try t.expectError(error.InvalidManagedApplyIdentity, recover(a, authority, &.{archive}, changed));
        changed = rows;
        changed.operation = null;
        try t.expectError(error.InvalidManagedApplyIdentity, advance(null, decision, published, members, source, converted, changed));
        var wrong = archive;
        const resealed = try authority.sealCohortManifest(a, io, source);
        defer a.free(resealed);
        wrong.source_manifest = resealed;
        try t.expectError(error.InvalidManagedApplyIdentity, recover(a, authority, &.{wrong}, rows));
        try t.expectError(error.InvalidManagedApplyIdentity, advance(&verified, decision, published, members, source, converted, rows));
        var later = converted;
        later.cut.index += 1;
        try verified.requireManifest(cut.group, published.cohort, later);
        later.decoder.no_match.?.proof_sha256[0] ^= 1;
        try t.expectError(error.InvalidManagedApplyIdentity, verified.requireManifest(cut.group, published.cohort, later));
        later.decoder.no_match = null;
        try t.expectError(error.InvalidManagedApplyIdentity, verified.requireManifest(cut.group, published.cohort, later));
    }
} else struct {};
