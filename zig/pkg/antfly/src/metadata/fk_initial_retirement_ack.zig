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

//! The deterministic validation performed inside the metadata Raft ACK
//! transaction. Discovery tickets and the shared internal HTTP token are not
//! authority: the current registered physical root must sign the exact
//! unlinked receipt, and the canceled work must still match both indexes.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const auth = @import("fk_initial_retirement_auth.zig");
const contract = @import("fk_initial_retirement_contract.zig");
const retirement = @import("fk_initial_retirement.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;

pub const CanceledPublication = struct {
    child_table_id: u64,
    plan_id: [16]u8,
    plan_digest: [32]u8,
    revision: u64,
    hosted: bool,
    canceled: bool,
    published: bool = false,
};

pub const CanceledReservation = struct {
    child_table_id: u64,
    range_id: u64,
    plan_id: [16]u8,
    plan_digest: [32]u8,
    hosted: bool,
    canceled: bool,
    obsolete_placement: bool = false,
};

pub const RegisteredRoot = struct {
    reporter: contract.CurrentReporter,
    public_key: [32]u8,
    /// Enrolled verifier for this root at the ACK protocol activation cut.
    pq_public_key: ?*const auth.PqPublicKey = null,
};

pub const Disposition = enum { newly_acked, already_acked };

/// All inputs must be loaded from the *same* Raft write transaction. The
/// caller must compare the group and store index bytes before invoking this
/// function and write the returned replica to both keys atomically. No
/// caller-visible success is permitted after a failed comparison.
pub fn validate(
    signed: auth.SignedReceipt,
    metadata_cluster: incarnation.MetadataClusterIncarnation,
    publication: CanceledPublication,
    reservation: CanceledReservation,
    group_work: retirement.Replica,
    store_work: retirement.Replica,
    current: RegisteredRoot,
) !Disposition {
    const ticket = signed.receipt.ticket;
    try signed.receipt.validate();
    if (!std.meta.eql(group_work, store_work)) return error.InitialFkRetirementWorkChanged;
    try contract.requireExactWork(ticket, group_work, metadata_cluster, publication.revision);
    const phase_matches = switch (ticket.replica.retirement_authority) {
        .canceled_plan => publication.canceled and !publication.published,
        .published_obsolete => publication.published and !publication.canceled,
    };
    if (!phase_matches or !publication.hosted or
        publication.child_table_id != ticket.replica.child_table_id or
        !std.mem.eql(u8, &publication.plan_id, &ticket.replica.plan_id) or
        !std.mem.eql(u8, &publication.plan_digest, &ticket.replica.plan_digest))
        return error.InitialFkRetirementPublicationChanged;
    const reservation_matches = switch (ticket.replica.retirement_authority) {
        .canceled_plan => reservation.canceled and !reservation.obsolete_placement,
        .published_obsolete => reservation.obsolete_placement and !reservation.canceled,
    };
    if (!reservation_matches or !reservation.hosted or
        reservation.child_table_id != ticket.replica.child_table_id or
        reservation.range_id != ticket.replica.range_id or
        !std.mem.eql(u8, &reservation.plan_id, &ticket.replica.plan_id) or
        !std.mem.eql(u8, &reservation.plan_digest, &ticket.replica.plan_digest))
        return error.InitialFkRetirementReservationChanged;
    try contract.requireCurrentReporter(signed.receipt, current.reporter);
    if (std.mem.allEqual(u8, &current.public_key, 0)) return error.InitialFkRetirementSigningKeyUnavailable;
    // Both indexes must already agree on the exact terminal work before a
    // classical receipt may be observed under a later hybrid enrollment.
    if (group_work.acked and signed.mldsa87 == null) {
        try signed.verifyRetainedClassical(current.public_key);
        return .already_acked;
    }
    try signed.verifyEnrolled(current.public_key, current.pq_public_key orelse return error.InvalidInitialFkRetirementSignature);
    return if (group_work.acked) .already_acked else .newly_acked;
}

test "retirement ACK validates exact canceled work and current physical-root signature" {
    const root_identity = @import("antfly_local_sources").storage_db_root_signing_identity;
    const seed: [32]u8 = @splat(7);
    const key_pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: root_identity.State = .{
        .root_incarnation = 19,
        .seed = seed,
        .public_key = key_pair.public_key.toBytes(),
    };
    const work: retirement.Replica = .{
        .plan_id = @splat(1),
        .plan_digest = @splat(2),
        .child_table_id = 3,
        .group_id = 5,
        .range_id = 7,
        .node_id = 11,
        .store_id = 13,
        .store_incarnation = 17,
        .store_root_incarnation = 19,
        .replica_id = 23,
        .root_generation = 27,
        .canceled = true,
    };
    const ticket: contract.Ticket = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .cancel_revision = 29,
        .replica = work,
    };
    const receipt = try contract.Receipt.fromUnlinkedIntent(.{ .ticket = ticket, .phase = .unlinked }, 31);
    // Feed the released ACK through both durable work indexes and the
    // current reporter checks, independently of the current signer.
    const Fixture = struct {
        enrollment: @import("store_root_enrollment.zig").Request,
        ack: auth.SignedReceipt,
    };
    const released = try std.json.parseFromSlice(Fixture, std.testing.allocator, @embedFile("testdata/v0.3.12/fk.json"), .{});
    defer released.deinit();
    try released.value.enrollment.validate();
    try std.testing.expectEqualDeep(root.public_key, released.value.enrollment.identity.public_key);
    const signed = released.value.ack;
    try std.testing.expectEqualDeep(receipt, signed.receipt);
    const publication: CanceledPublication = .{
        .child_table_id = 3,
        .plan_id = work.plan_id,
        .plan_digest = work.plan_digest,
        .revision = 29,
        .hosted = true,
        .canceled = true,
    };
    const reservation: CanceledReservation = .{
        .child_table_id = 3,
        .range_id = 7,
        .plan_id = work.plan_id,
        .plan_digest = work.plan_digest,
        .hosted = true,
        .canceled = true,
    };
    const current: RegisteredRoot = .{
        .reporter = .{ .node_id = 11, .store_id = 13, .reporter_incarnation = 31, .store_root_incarnation = 19, .live = true },
        .public_key = root.public_key,
    };
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(signed, ticket.metadata_incarnation, publication, reservation, work, work, current));
    var obsolete = work;
    obsolete.retirement_authority = .published_obsolete;
    try std.testing.expectEqualDeep(obsolete, try retirement.Replica.decode(&try obsolete.encode()));
    var obsolete_ticket = ticket;
    obsolete_ticket.replica = obsolete;
    const obsolete_signed = try auth.SignedReceipt.sign(root, try contract.Receipt.fromUnlinkedIntent(.{ .ticket = obsolete_ticket, .phase = .unlinked }, 31));
    var published = publication;
    published.canceled = false;
    published.published = true;
    var exclusion = reservation;
    exclusion.canceled = false;
    exclusion.obsolete_placement = true;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(obsolete_signed, ticket.metadata_incarnation, published, exclusion, obsolete, obsolete, current));
    try std.testing.expectError(error.InitialFkRetirementPublicationChanged, validate(obsolete_signed, ticket.metadata_incarnation, publication, exclusion, obsolete, obsolete, current));
    try std.testing.expectError(error.InitialFkRetirementReservationChanged, validate(obsolete_signed, ticket.metadata_incarnation, published, reservation, obsolete, obsolete, current));
    try std.testing.expectError(error.InitialFkRetirementWorkChanged, validate(signed, ticket.metadata_incarnation, published, exclusion, obsolete, obsolete, current));
    var acked = work;
    acked.acked = true;
    try std.testing.expectEqual(Disposition.already_acked, try validate(signed, ticket.metadata_incarnation, publication, reservation, acked, acked, current));
    try testHybridRetirement(signed, root, publication, reservation, work, acked, current);
    var obsolete_acked = obsolete;
    obsolete_acked.acked = true;
    try testHybridRetirement(obsolete_signed, root, published, exclusion, obsolete, obsolete_acked, current);
    try std.testing.expectError(error.InitialFkRetirementWorkChanged, validate(signed, ticket.metadata_incarnation, publication, reservation, work, acked, current));
    var changed_publication = publication;
    changed_publication.revision += 1;
    try std.testing.expectError(error.InitialFkRetirementWorkChanged, validate(signed, ticket.metadata_incarnation, changed_publication, reservation, work, work, current));
    changed_publication = publication;
    changed_publication.canceled = false;
    try std.testing.expectError(error.InitialFkRetirementPublicationChanged, validate(signed, ticket.metadata_incarnation, changed_publication, reservation, work, work, current));
    try std.testing.expectError(error.InitialFkRetirementWorkChanged, validate(signed, "ffffffffffffffffffffffffffffffff".*, publication, reservation, work, work, current));
    var changed_reservation = reservation;
    changed_reservation.range_id += 1;
    try std.testing.expectError(error.InitialFkRetirementReservationChanged, validate(signed, ticket.metadata_incarnation, publication, changed_reservation, work, work, current));
    var changed_root = current;
    changed_root.reporter.store_root_incarnation += 1;
    try std.testing.expectError(error.InitialFkRetirementReporterChanged, validate(signed, ticket.metadata_incarnation, publication, reservation, work, work, changed_root));
    changed_root = current;
    changed_root.reporter.reporter_incarnation += 1;
    try std.testing.expectError(error.InitialFkRetirementReporterChanged, validate(signed, ticket.metadata_incarnation, publication, reservation, work, work, changed_root));
    changed_root = current;
    changed_root.reporter.store_id += 1;
    try std.testing.expectError(error.InitialFkRetirementReporterChanged, validate(signed, ticket.metadata_incarnation, publication, reservation, work, work, changed_root));
    changed_root = current;
    changed_root.reporter.live = false;
    try std.testing.expectError(error.InitialFkRetirementReporterChanged, validate(signed, ticket.metadata_incarnation, publication, reservation, work, work, changed_root));
    changed_root = current;
    changed_root.public_key = @splat(0);
    try std.testing.expectError(error.InitialFkRetirementSigningKeyUnavailable, validate(signed, ticket.metadata_incarnation, publication, reservation, work, work, changed_root));
    changed_root.public_key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(9))).public_key.toBytes();
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(signed, ticket.metadata_incarnation, publication, reservation, acked, acked, changed_root));
}

fn testHybridRetirement(
    signed: auth.SignedReceipt,
    root: @import("antfly_local_sources").storage_db_root_signing_identity.State,
    publication: CanceledPublication,
    reservation: CanceledReservation,
    work: retirement.Replica,
    acked: retirement.Replica,
    current: RegisteredRoot,
) !void {
    const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
    const Ack = @import("fk_initial_retirement_wire.zig").AckRequest;
    const a = std.testing.allocator;
    const cluster = signed.receipt.ticket.metadata_incarnation;
    const legacy_bytes = try std.json.Stringify.valueAlloc(a, .{ .signed = .{ .receipt = signed.receipt, .signature = signed.signature } }, .{});
    defer a.free(legacy_bytes);
    const protocol = @import("topology_protocol.zig");
    try std.testing.expectEqual(protocol.store_root_enrollment_version, try Ack.decoderVersion(a, legacy_bytes));
    try std.testing.expectEqual(protocol.initial_fk_retirement_pq_version, try Ack.decoderVersion(a, "{\"signed\":{\"mldsa87\":null}}"));
    const retained = try record_reader.parseFromSlice(Ack, a, legacy_bytes, .{});
    defer retained.deinit();
    const reencoded = try std.json.Stringify.valueAlloc(a, retained.value, .{});
    defer a.free(reencoded);
    try std.testing.expectEqualStrings(legacy_bytes, reencoded);

    const seed: [32]u8 = @splat(42);
    var pair = try signing.MLDSA87.KeyPair.generateDeterministic(seed);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
    const public = pair.public_key.toBytes();
    var pq: signing.PqIdentity = .{ .root_incarnation = root.root_incarnation, .seed = seed, .key_id = signing.pqKeyId(&public) };
    var enrolled = current;
    enrolled.pq_public_key = &public;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(retained.value.signed, cluster, publication, reservation, work, work, enrolled));
    try std.testing.expectEqual(Disposition.already_acked, try validate(retained.value.signed, cluster, publication, reservation, acked, acked, enrolled));
    try std.testing.expectError(error.InitialFkRetirementWorkChanged, validate(retained.value.signed, cluster, publication, reservation, acked, work, enrolled));

    const hybrid = try auth.SignedReceipt.signHybrid(root, &pq, signed.receipt);
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(hybrid, cluster, publication, reservation, work, work, current));
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, hybrid.verifyRetainedClassical(root.public_key));
    const bytes = try std.json.Stringify.valueAlloc(a, Ack{ .signed = hybrid }, .{});
    defer a.free(bytes);
    try std.testing.expect(bytes.len <= 8192);
    try std.testing.expectEqual(protocol.initial_fk_retirement_pq_version, try Ack.decoderVersion(a, bytes));
    // The Raft command bounds the entire JSON request, including numeric
    // arrays and decimal IDs. Exercise the longest encodings for each field.
    var widest = hybrid;
    widest.receipt.ticket.metadata_incarnation = @splat('f');
    widest.receipt.ticket.cancel_revision = std.math.maxInt(u64);
    const replica = &widest.receipt.ticket.replica;
    inline for (@typeInfo(retirement.Replica).@"struct".field_names) |field| {
        const value = &@field(replica, field);
        if (comptime @typeInfo(@TypeOf(value.*)) == .int)
            value.* = std.math.maxInt(@TypeOf(value.*));
    }
    replica.plan_digest = @splat(255);
    replica.plan_id = @splat(255);
    replica.retirement_authority = .published_obsolete;
    widest.receipt.reporter_incarnation = std.math.maxInt(u64);
    widest.receipt.unlinked_intent_digest = @splat(255);
    widest.signature = @splat(255);
    const envelope = try std.json.Stringify.valueAlloc(a, Ack{ .signed = widest }, .{});
    defer a.free(envelope);
    try std.testing.expect(envelope.len <= 8192);
    const parsed = try record_reader.parseFromSlice(Ack, a, bytes, .{});
    defer parsed.deinit();
    try parsed.value.validate(1);
    const recovered = parsed.value.signed;
    try std.testing.expectEqual(Disposition.newly_acked, try validate(recovered, cluster, publication, reservation, work, work, enrolled));
    try std.testing.expectEqual(Disposition.already_acked, try validate(recovered, cluster, publication, reservation, acked, acked, enrolled));
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(recovered, cluster, publication, reservation, acked, acked, current));

    var wrong_classical_key = enrolled;
    wrong_classical_key.public_key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(9))).public_key.toBytes();
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(recovered, cluster, publication, reservation, work, work, wrong_classical_key));
    var altered = recovered;
    altered.mldsa87.?[0] = if (altered.mldsa87.?[0] == 'A') 'B' else 'A';
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(altered, cluster, publication, reservation, acked, acked, enrolled));
    altered = recovered;
    altered.signature[0] ^= 1;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(altered, cluster, publication, reservation, work, work, enrolled));
    // A restarted reporter can finish historical work on the same physical
    // root. Neither a prior reporter nor a different retirement authority
    // can reuse the countersignature, even against terminal work.
    var restarted = enrolled;
    restarted.reporter.reporter_incarnation += 1;
    try std.testing.expectError(error.InitialFkRetirementReporterChanged, validate(recovered, cluster, publication, reservation, acked, acked, restarted));
    try std.testing.expectError(error.InitialFkRetirementReporterChanged, validate(retained.value.signed, cluster, publication, reservation, acked, acked, restarted));
    const later = try contract.Receipt.fromUnlinkedIntent(.{ .ticket = recovered.receipt.ticket, .phase = .unlinked }, restarted.reporter.reporter_incarnation);
    const resigned = try auth.SignedReceipt.signHybrid(root, &pq, later);
    try std.testing.expectEqual(Disposition.newly_acked, try validate(resigned, cluster, publication, reservation, work, work, restarted));
    try std.testing.expectEqual(Disposition.already_acked, try validate(resigned, cluster, publication, reservation, acked, acked, restarted));
    var other_ticket = recovered.receipt.ticket;
    other_ticket.replica.retirement_authority = if (work.retirement_authority == .canceled_plan) .published_obsolete else .canceled_plan;
    const other = try auth.SignedReceipt.signHybrid(root, &pq, try contract.Receipt.fromUnlinkedIntent(.{ .ticket = other_ticket, .phase = .unlinked }, current.reporter.reporter_incarnation));
    altered = recovered;
    altered.mldsa87 = other.mldsa87;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, validate(altered, cluster, publication, reservation, acked, acked, enrolled));
    var spliced = try auth.SignedReceipt.sign(root, later);
    spliced.mldsa87 = hybrid.mldsa87;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, spliced.verifyEnrolled(root.public_key, &public));
    var replacement = try signing.MLDSA87.KeyPair.generateDeterministic(@splat(43));
    defer std.crypto.secureZero(u8, std.mem.asBytes(&replacement.secret_key));
    const rotated = replacement.public_key.toBytes();
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, recovered.verifyEnrolled(root.public_key, &rotated));
    try recovered.verifyEnrolled(root.public_key, &public);
    pq.root_incarnation += 1;
    try std.testing.expectError(error.InitialFkRetirementRootChanged, auth.SignedReceipt.signHybrid(root, &pq, signed.receipt));
}
