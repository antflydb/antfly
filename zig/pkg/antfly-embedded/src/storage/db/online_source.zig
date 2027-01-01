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

//! Transactional source retention lifecycle. Exactly sixteen reusable catalog
//! slots bound metadata growth; the retained journal's epoch high-watermark
//! prevents old admissions from resurrecting after a terminal slot is reused.

const replication_ingress = @import("replication_ingress.zig");
const std = @import("std");
const record_reader = @import("antfly-json").records;
const retained = @import("../retained_effects.zig");
const topology = @import("relational/integrity/topology.zig");
const contract = @import("online_source_contract.zig");

test {
    _ = @import("guarded_vector_merge.zig");
    _ = @import("merge_guarded_rollback.zig");
}

pub const Scope = contract.Scope;
pub const Command = contract.Command;
const prefix = "\x00\x00__metadata__:online_source:";
const snapshot_contract = @import("../source_snapshot.zig");
const certificate_offset = 207;
const artifact_offset = certificate_offset + snapshot_contract.encoded_size;
const checksum_offset = artifact_offset + 74;
const encoded_size = checksum_offset + 32;
pub const Phase = enum(u8) { retaining = 1, fenced = 2, released = 3 };
pub const SnapshotPhase = enum(u8) { prepared = 1, pinned = 2, published = 3 };
pub const Progress = struct {
    /// Derived from the durable retained-language admission, never a new
    /// interpretation of the legacy progress record's fixed-size encoding.
    ttl_sources: bool = false,
    context_audiences: bool = false,
    guarded_vectors: bool = false,
    namespace: [24]u8,
    consumer_epoch: u64,
    pin: [32]u8,
    start: u64,
    acknowledged: u64,
    phase: Phase = .retaining,
    through_sequence: u64 = 0,
    applied_index: u64 = 0,
    cut_digest: [32]u8 = @splat(0),
    admitted_applied_index: u64 = 0,
    snapshot_certificate: [32]u8 = @splat(0),
    /// Publication authority must survive loss of the local sidecars and a
    /// metadata CAS response. The complete fixed-size certificate is committed
    /// with its digest, not reconstructed from the current live primary.
    published_certificate: ?snapshot_contract.Certificate = null,
    snapshot_phase: SnapshotPhase = .prepared,
    local_seal_digest: [32]u8 = @splat(0),
    local_cleanup_complete: bool = false,
    artifact_catalog: ?@import("artifact_inventory.zig").Binding = null,
    dag_enrollment: ?contract.DagEnrollment = null,
    dag_handoff_seal: ?[32]u8 = null,

    pub fn jsonStringify(self: Progress, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (@typeInfo(Progress).@"struct".field_names) |name| {
            const optional_proof = comptime std.mem.eql(u8, name, "dag_enrollment") or std.mem.eql(u8, name, "dag_handoff_seal");
            if ((!(comptime std.mem.eql(u8, name, "guarded_vectors")) or self.guarded_vectors) and
                (!optional_proof or @field(self, name) != null) and (!(comptime std.mem.eql(u8, name, "context_audiences")) or self.context_audiences))
            {
                try stream.objectField(name);
                try stream.write(@field(self, name));
            }
        }
        try stream.endObject();
    }
};

fn key(slot: usize) [prefix.len + 1]u8 {
    var result: [prefix.len + 1]u8 = undefined;
    @memcpy(result[0..prefix.len], prefix);
    result[prefix.len] = @intCast(slot);
    return result;
}
fn digest(bytes: []const u8) [32]u8 {
    var result: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &result, .{});
    return result;
}
fn encode(value: Progress) [encoded_size]u8 {
    var bytes: [encoded_size]u8 = undefined;
    @memcpy(bytes[0..4], "AOS6");
    @memcpy(bytes[4..28], &value.namespace);
    std.mem.writeInt(u64, bytes[28..36], value.consumer_epoch, .little);
    @memcpy(bytes[36..68], &value.pin);
    bytes[68] = @backingInt(value.phase);
    std.mem.writeInt(u64, bytes[69..77], value.start, .little);
    std.mem.writeInt(u64, bytes[77..85], value.acknowledged, .little);
    std.mem.writeInt(u64, bytes[85..93], value.through_sequence, .little);
    std.mem.writeInt(u64, bytes[93..101], value.applied_index, .little);
    @memcpy(bytes[101..133], &value.cut_digest);
    std.mem.writeInt(u64, bytes[133..141], value.admitted_applied_index, .little);
    @memcpy(bytes[141..173], &value.snapshot_certificate);
    bytes[173] = @backingInt(value.snapshot_phase);
    @memcpy(bytes[174..206], &value.local_seal_digest);
    bytes[206] = @as(u8, @intFromBool(value.local_cleanup_complete)) | (@as(u8, @intFromBool(value.dag_enrollment != null)) << 1) |
        (@as(u8, @intFromBool(value.dag_handoff_seal != null)) << 2) | (@as(u8, @intFromBool(value.guarded_vectors)) << 3);
    @memset(bytes[certificate_offset..checksum_offset], 0);
    if (value.published_certificate) |certificate| {
        const encoded = certificate.encode() catch unreachable; // Validated before atomic publication.
        @memcpy(bytes[certificate_offset..artifact_offset], &encoded);
    }
    if (value.artifact_catalog) |binding| {
        std.mem.writeInt(u64, bytes[artifact_offset..][0..8], binding.epoch, .little);
        @memcpy(bytes[artifact_offset + 8 .. artifact_offset + 40], &binding.digest);
        @memcpy(bytes[artifact_offset + 40 .. artifact_offset + 72], &binding.semantic_digest);
        std.mem.writeInt(u16, bytes[artifact_offset + 72 .. checksum_offset], binding.effect_protocol, .little);
    }
    @memcpy(bytes[checksum_offset..encoded_size], &digest(bytes[0..checksum_offset]));
    return bytes;
}
fn decode(bytes: []const u8) !Progress {
    // Preserve authenticated, artifact-free progress from AOS4, which
    // predates source catalog binding.
    if (bytes.len == artifact_offset + 32 and std.mem.eql(u8, bytes[0..4], "AOS4")) {
        if (!std.mem.eql(u8, bytes[artifact_offset..], &digest(bytes[0..artifact_offset]))) return error.OnlineSourceCorrupt;
        var upgraded: [encoded_size]u8 = @splat(0);
        @memcpy(upgraded[0..artifact_offset], bytes[0..artifact_offset]);
        @memcpy(upgraded[0..4], "AOS6");
        @memcpy(upgraded[checksum_offset..], &digest(upgraded[0..checksum_offset]));
        return decode(&upgraded);
    }
    if (bytes.len != encoded_size or !std.mem.eql(u8, bytes[0..4], "AOS6") or bytes[206] > 15 or
        !std.mem.eql(u8, bytes[checksum_offset..encoded_size], &digest(bytes[0..checksum_offset]))) return error.OnlineSourceCorrupt;
    const result: Progress = .{
        .namespace = bytes[4..28].*,
        .consumer_epoch = std.mem.readInt(u64, bytes[28..36], .little),
        .pin = bytes[36..68].*,
        .phase = std.enums.fromInt(Phase, bytes[68]) orelse return error.OnlineSourceCorrupt,
        .start = std.mem.readInt(u64, bytes[69..77], .little),
        .acknowledged = std.mem.readInt(u64, bytes[77..85], .little),
        .through_sequence = std.mem.readInt(u64, bytes[85..93], .little),
        .applied_index = std.mem.readInt(u64, bytes[93..101], .little),
        .cut_digest = bytes[101..133].*,
        .admitted_applied_index = std.mem.readInt(u64, bytes[133..141], .little),
        .snapshot_certificate = bytes[141..173].*,
        .published_certificate = if (std.mem.allEqual(u8, bytes[certificate_offset..artifact_offset], 0)) null else snapshot_contract.Certificate.decode(bytes[certificate_offset..artifact_offset]) catch return error.OnlineSourceCorrupt,
        .artifact_catalog = if (std.mem.allEqual(u8, bytes[artifact_offset..checksum_offset], 0)) null else .{ .epoch = std.mem.readInt(u64, bytes[artifact_offset..][0..8], .little), .digest = bytes[artifact_offset + 8 .. artifact_offset + 40].*, .semantic_digest = bytes[artifact_offset + 40 .. artifact_offset + 72].*, .effect_protocol = std.mem.readInt(u16, bytes[artifact_offset + 72 .. checksum_offset], .little) },
        .snapshot_phase = std.enums.fromInt(SnapshotPhase, bytes[173]) orelse return error.OnlineSourceCorrupt,
        .local_seal_digest = bytes[174..206].*,
        .local_cleanup_complete = (bytes[206] & 1) != 0,
        .guarded_vectors = (bytes[206] & 8) != 0,
    };
    if (result.artifact_catalog) |binding| if (!binding.valid()) return error.OnlineSourceCorrupt;
    if (result.guarded_vectors and (bytes[206] & 6 != 0 or result.artifact_catalog == null or result.artifact_catalog.?.effect_protocol < 17 or
        (result.published_certificate != null and !result.published_certificate.?.provenance_required))) return error.OnlineSourceCorrupt;
    if (result.consumer_epoch == 0 or result.admitted_applied_index == 0 or result.start > result.acknowledged or (result.local_cleanup_complete and result.phase != .released) or
        (result.phase == .fenced and result.acknowledged > result.through_sequence) or
        ((result.snapshot_phase == .prepared) != std.mem.allEqual(u8, &result.local_seal_digest, 0)) or
        ((result.snapshot_phase == .published) != !std.mem.allEqual(u8, &result.snapshot_certificate, 0)) or
        ((result.snapshot_phase == .published) != (result.published_certificate != null))) return error.OnlineSourceCorrupt;
    if (result.published_certificate) |certificate| {
        if (!std.mem.eql(u8, &contract.namespaceBytes(certificate.cut.namespace), &result.namespace) or
            certificate.cut.applied_index != result.admitted_applied_index or certificate.cut.retained_start != result.start or
            !std.mem.eql(u8, &try certificate.digest(), &result.snapshot_certificate)) return error.OnlineSourceCorrupt;
    }
    return result;
}
const dag_prefix = prefix ++ "dag:";
const dag_record_size = 32 + 24 + 1 + 32 + 32;
const dag_seal_prefix = prefix ++ "dag-seal:";

fn dagSealKey(slot: usize) [dag_seal_prefix.len + 1]u8 {
    return dag_seal_prefix.* ++ @as([1]u8, .{@intCast(slot)});
}

fn dagKey(slot: usize) [dag_prefix.len + 1]u8 {
    var result: [dag_prefix.len + 1]u8 = undefined;
    @memcpy(result[0..dag_prefix.len], dag_prefix);
    result[dag_prefix.len] = @intCast(slot);
    return result;
}

fn encodeDagEnrollment(pin: [32]u8, enrollment: contract.DagEnrollment) [dag_record_size]u8 {
    var bytes: [dag_record_size]u8 = undefined;
    bytes[0..32].* = pin;
    bytes[32..56].* = enrollment.authority_namespace;
    bytes[56] = enrollment.domain_count;
    bytes[57..89].* = enrollment.digest;
    bytes[89..].* = digest(bytes[0..89]);
    return bytes;
}

fn decodeDagEnrollment(raw: []const u8, pin: [32]u8) !contract.DagEnrollment {
    if (raw.len != dag_record_size or !std.mem.eql(u8, raw[0..32], &pin) or
        !std.mem.eql(u8, raw[89..], &digest(raw[0..89]))) return error.OnlineSourceCorrupt;
    const value: contract.DagEnrollment = .{ .authority_namespace = raw[32..56].*, .domain_count = raw[56], .digest = raw[57..89].* };
    if (!value.valid()) return error.OnlineSourceCorrupt;
    return value;
}

fn load(txn: anytype, slot: usize) !?Progress {
    const bytes = txn.get(&key(slot)) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    var progress = try decode(bytes);
    const flags = if (bytes.len == encoded_size) bytes[206] else 0;
    if (flags & 2 != 0) {
        const enrollment = txn.get(&dagKey(slot)) catch |err| if (err == error.NotFound) return error.OnlineSourceCorrupt else return err;
        progress.dag_enrollment = try decodeDagEnrollment(enrollment, progress.pin);
        if (progress.artifact_catalog == null or !progress.artifact_catalog.?.supportsProducerWitnesses())
            return error.OnlineSourceCorrupt;
    }
    if (flags & 4 != 0) {
        const seal = txn.get(&dagSealKey(slot)) catch |err| if (err == error.NotFound) return error.OnlineSourceCorrupt else return err;
        if (seal.len != 96 or !std.mem.eql(u8, seal[0..32], &progress.pin) or
            !std.mem.eql(u8, seal[64..96], &digest(seal[0..64])) or progress.phase == .retaining)
            return error.OnlineSourceCorrupt;
        progress.dag_handoff_seal = seal[32..64].*;
    }
    return progress;
}

/// Recheck the donor's ordered enrollment at the transaction's own cut.
/// Shape/ownership drift is a definite command rejection, while local
/// allocation or storage errors are propagated for retry.
pub fn requireDagEnrollment(alloc: std.mem.Allocator, txn: anytype, scope: Scope, expected: contract.DagEnrollment, check: @import("artifact_inventory.zig").DagMergeCatalogCheck) !void {
    const actual = @import("artifact_inventory.zig").dagMergeEnrollment(alloc, txn, scope.namespace(), scope, check) catch |err| switch (err) {
        error.GraphConstraintBusy,
        error.GraphConstraintNotReady,
        error.GraphConstraintOwnerChanged,
        error.GraphConstraintRevisionChanged,
        error.InvalidArtifactCatalogCommand,
        => return error.OnlineSourceScopeChanged,
        else => return err,
    };
    if (!std.meta.eql(actual, @as(?contract.DagEnrollment, expected))) return error.OnlineSourceScopeChanged;
}

test "relational index system source publication retains full certificate and rejects inconsistent authority" {
    const certificate: snapshot_contract.Certificate = .{
        .cut = .{ .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 }, .applied_index = 7, .retained_start = 3 },
        .objects = 1,
        .content_bytes = 19,
        .schema_manifest_digest = @splat(1),
        .ordered_content_digest = @splat(2),
    };
    var progress: Progress = .{
        .namespace = contract.namespaceBytes(certificate.cut.namespace),
        .consumer_epoch = 1,
        .pin = @splat(3),
        .start = 3,
        .acknowledged = 3,
        .admitted_applied_index = 7,
        .snapshot_certificate = try certificate.digest(),
        .published_certificate = certificate,
        .snapshot_phase = .published,
        .local_seal_digest = @splat(4),
        .artifact_catalog = .{ .epoch = 1, .digest = @splat(5), .semantic_digest = @splat(6), .effect_protocol = 15 },
    };
    var bytes = encode(progress);
    const recovered = try decode(&bytes);
    try std.testing.expect(certificate.eql(recovered.published_certificate.?));
    try std.testing.expectEqualDeep(progress.artifact_catalog, recovered.artifact_catalog);
    var guarded = progress;
    guarded.guarded_vectors = true;
    guarded.artifact_catalog.?.effect_protocol = 17;
    guarded.published_certificate.?.provenance_required = true;
    guarded.snapshot_certificate = try guarded.published_certificate.?.digest();
    try std.testing.expect((try decode(&encode(guarded))).guarded_vectors);
    guarded.artifact_catalog.?.effect_protocol = 14;
    try std.testing.expectError(error.OnlineSourceCorrupt, decode(&encode(guarded)));
    var old: [artifact_offset + 32]u8 = undefined;
    @memcpy(old[0..artifact_offset], bytes[0..artifact_offset]);
    @memcpy(old[0..4], "AOS4");
    @memcpy(old[artifact_offset..], &digest(old[0..artifact_offset]));
    const original = try decode(&old);
    try std.testing.expect(original.artifact_catalog == null and certificate.eql(original.published_certificate.?));
    // Supported extensions remain recoverable. Do not use the next protocol
    // number as a corruption fixture: it can become a valid extension.
    for ([_]u16{ 14, 15, 16 }) |protocol| {
        var compatible = progress;
        compatible.artifact_catalog.?.effect_protocol = protocol;
        const encoded = encode(compatible);
        try std.testing.expectEqualDeep(compatible.artifact_catalog, (try decode(&encoded)).artifact_catalog);
    }
    for ([_]u16{ 0, 13, std.math.maxInt(u16) }) |unsupported| {
        std.mem.writeInt(u16, bytes[artifact_offset + 72 .. checksum_offset], unsupported, .little);
        @memcpy(bytes[checksum_offset..], &digest(bytes[0..checksum_offset]));
        try std.testing.expectError(error.OnlineSourceCorrupt, decode(&bytes));
    }
    bytes = encode(progress);
    // A valid outer checksum must not hide a mismatched certificate digest.
    bytes[141] ^= 1;
    @memcpy(bytes[checksum_offset..], &digest(bytes[0..checksum_offset]));
    try std.testing.expectError(error.OnlineSourceCorrupt, decode(&bytes));
    progress.published_certificate.?.cut.applied_index += 1;
    progress.snapshot_certificate = try progress.published_certificate.?.digest();
    bytes = encode(progress);
    try std.testing.expectError(error.OnlineSourceCorrupt, decode(&bytes));
    progress.published_certificate = null;
    bytes = encode(progress);
    try std.testing.expectError(error.OnlineSourceCorrupt, decode(&bytes));

    const Txn = struct {
        bytes: []const u8,
        fn get(self: *@This(), target: []const u8) anyerror![]const u8 {
            if (!std.mem.eql(u8, target, &key(0))) return error.NotFound;
            return self.bytes;
        }
    };
    progress.snapshot_phase = .pinned;
    progress.snapshot_certificate = @splat(0);
    bytes = encode(progress);
    var txn = Txn{ .bytes = &bytes };
    try std.testing.expectError(error.OnlineSourcePinPending, requireTransferableSnapshots(&txn, progress.namespace));
    // A retired pin no longer needs to be replayed/materialized on a new peer.
    progress.phase = .released;
    bytes = encode(progress);
    try requireTransferableSnapshots(&txn, progress.namespace);
    bytes = encode(recovered);
    try requireTransferableSnapshots(&txn, recovered.namespace);
}

/// Native Raft checkpoints carry the primary ledger, not an unpublished
/// source cut's local checkpoint sidecars. Retain the admission WAL until the
/// cut has a replicated transferable certificate. This bounded eligibility
/// check does not fence ordinary source writes or require a table scan.
pub fn requireTransferableSnapshots(txn: anytype, namespace: [24]u8) !void {
    for (0..retained.max_consumers) |slot| if (try load(txn, slot)) |value| {
        if (std.mem.eql(u8, &value.namespace, &namespace) and value.phase != .released and
            value.snapshot_phase != .published) return error.OnlineSourcePinPending;
    };
}
fn requireNamespace(txn: anytype, scope: Scope) !void {
    const raw = txn.get(&@import("../internal_keys.zig").identity_namespace_key) catch |err| switch (err) {
        error.NotFound => return error.RetainedEffectsIdentityRequired,
        else => return err,
    };
    if (!std.mem.eql(u8, raw, &scope.namespace())) return error.RetainedEffectsNamespaceMismatch;
}
pub const Located = struct { slot: usize, progress: Progress };
pub fn locate(txn: anytype, scope: Scope) !Located {
    return try find(txn, scope) orelse error.OnlineSourceScopeChanged;
}
pub fn pendingCleanupAt(txn: anytype, slot: usize) !?Located {
    if (slot >= retained.max_consumers) return error.OnlineSourceCorrupt;
    if (try load(txn, slot)) |value| {
        if (value.phase == .released and !value.local_cleanup_complete) return .{ .slot = slot, .progress = value };
    }
    return null;
}
pub fn stageCleanupComplete(txn: anytype, expected: Located) !void {
    var current = try load(txn, expected.slot) orelse return error.OnlineSourceScopeChanged;
    if (current.phase != .released or !std.mem.eql(u8, &current.pin, &expected.progress.pin) or !std.mem.eql(u8, &current.namespace, &expected.progress.namespace)) return error.OnlineSourceScopeChanged;
    if (current.local_cleanup_complete) return;
    current.local_cleanup_complete = true;
    try txn.put(&key(expected.slot), &encode(current));
}
fn find(txn: anytype, scope: Scope) !?Located {
    try scope.validate();
    try requireNamespace(txn, scope);
    for (0..retained.max_consumers) |slot| if (try load(txn, slot)) |value| {
        if (!std.mem.eql(u8, &value.namespace, &scope.namespace()) or value.consumer_epoch != scope.consumer_epoch) continue;
        if (!std.mem.eql(u8, &value.pin, &scope.pin())) return error.OnlineSourceScopeChanged;
        return .{ .slot = slot, .progress = value };
    };
    return null;
}
fn requireGuard(txn: anytype, progress: Progress) !void {
    if (!progress.guarded_vectors or progress.phase == .released) return;
    const guard = @import("guarded_vector_merge.zig");
    const active = try guard.authority(txn, progress.namespace, progress.artifact_catalog orelse return error.OnlineSourceCorrupt);
    try guard.requireCut(txn, active, progress.pin);
}

pub fn status(txn: anytype, scope: Scope) !Progress {
    var progress = (try find(txn, scope) orelse return error.OnlineSourceScopeChanged).progress;
    if (progress.phase == .released) return progress;
    try requireGuard(txn, progress);
    const journal = try retained.load(txn) orelse return error.OnlineSourceCorrupt;
    if (!std.mem.eql(u8, &journal.namespace, &progress.namespace) or
        (progress.phase == .fenced and journal.latest != progress.through_sequence)) return error.OnlineSourceCorrupt;
    progress.ttl_sources = journal.ttl_sources;
    progress.context_audiences = journal.context_audiences;
    for (journal.consumers) |consumer| if (consumer.epoch == progress.consumer_epoch) {
        if (!std.mem.eql(u8, &consumer.pin, &progress.pin) or consumer.start != progress.start or
            consumer.acknowledged != progress.acknowledged) return error.OnlineSourceCorrupt;
        return progress;
    };
    return error.OnlineSourceCorrupt;
}

/// Native online sources bind their retained graph language to an ordered
/// catalog. The lower-level retention API can also exist without a source pin.
pub fn retainedArtifactBinding(txn: anytype, journal: retained.State) !?@import("artifact_inventory.zig").Binding {
    var binding: ?@import("artifact_inventory.zig").Binding = null;
    for (0..retained.max_consumers) |slot| {
        const progress = (try load(txn, slot)) orelse continue;
        if (progress.phase == .released) continue;
        if (!std.mem.eql(u8, &progress.namespace, &journal.namespace)) return error.OnlineSourceCorrupt;
        const matched = for (journal.consumers) |consumer| {
            if (consumer.epoch == progress.consumer_epoch and std.mem.eql(u8, &consumer.pin, &progress.pin)) break true;
        } else false;
        if (!matched) return error.OnlineSourceCorrupt;
        const expected = progress.artifact_catalog orelse return error.ArtifactCatalogDrift;
        if (binding) |prior| if (!std.meta.eql(prior, expected)) return error.ArtifactCatalogDrift;
        binding = expected;
    }
    return binding;
}

/// Called only by the native immutable snapshot publication path, never from
/// a user digest or a recaptured live owner. The full validated certificate
/// must describe this admission's exact source cut; retries are exact CAS.
pub fn stageCertificate(txn: anytype, scope: Scope, certificate: @import("../source_snapshot.zig").Certificate) !void {
    if (certificate.integrity) |binding| if (!std.mem.eql(u8, &binding.catalog_digest, &scope.fence.catalog_digest)) return error.SourceSnapshotCutMismatch;
    // An authority activated after the immutable pin cannot be represented by
    // a provenance-free certificate. Reject it in the replicated publication
    // transaction, not only in the donor's off-lock preparation path.
    if (try @import("artifact_publication.zig").authority(txn) != null and !certificate.provenance_required)
        return error.OnlineMergeProvenanceTransferRequired;
    const certificate_digest = try certificate.digest();
    const found = try find(txn, scope) orelse return error.OnlineSourceScopeChanged;
    var progress = found.progress;
    if (progress.snapshot_phase == .prepared) return error.OnlineSourcePinPending;
    try requireGuard(txn, progress);
    if (progress.phase == .released or !certificate.cut.namespace.eql(scope.fence.namespace) or
        certificate.cut.retained_start != progress.start or certificate.cut.applied_index != progress.admitted_applied_index)
        return error.SourceSnapshotCutMismatch;
    if (!std.mem.allEqual(u8, &progress.snapshot_certificate, 0)) {
        if (!std.mem.eql(u8, &progress.snapshot_certificate, &certificate_digest)) return error.SourceSnapshotCutMismatch;
        return;
    }
    progress.snapshot_certificate = certificate_digest;
    progress.published_certificate = certificate;
    progress.snapshot_phase = .published;
    try txn.put(&key(found.slot), &encode(progress));
}

/// Replica-local physical receipt. It is never copied into the replicated
/// command: inode-bound seal hashes differ across independently pinned owners.
pub fn stagePinned(txn: anytype, scope: Scope, seal_digest: [32]u8) !void {
    const found = try find(txn, scope) orelse return error.OnlineSourceScopeChanged;
    var progress = found.progress;
    if (progress.phase == .released or std.mem.allEqual(u8, &seal_digest, 0)) return error.OnlineSourceScopeChanged;
    if (progress.snapshot_phase != .prepared) {
        if (!std.mem.eql(u8, &progress.local_seal_digest, &seal_digest)) return error.SourceSnapshotCutMismatch;
        return;
    }
    const pending = try @import("../source_pin_state.zig").load(txn) orelse return error.OnlineSourceCorrupt;
    if (!std.mem.eql(u8, &pending.namespace, &progress.namespace) or !std.mem.eql(u8, &pending.pin, &progress.pin) or
        pending.applied_index != progress.admitted_applied_index or pending.retained_start != progress.start) return error.OnlineSourceCorrupt;
    progress.local_seal_digest = seal_digest;
    progress.snapshot_phase = .pinned;
    try txn.delete(@import("../source_pin_state.zig").key);
    try txn.put(&key(found.slot), &encode(progress));
}

/// The caller owns the native apply fence and commits this with its Raft/standby
/// marker and outbox. For final_fence it must additionally check transaction
/// drainage under that same apply fence before calling stage.
fn admitRetention(txn: anytype, admission: Command.Admission, retry: bool) !u64 {
    const scope = admission.scope;
    if (admission.artifact_catalog) |expected| if (expected.supportsProducerWitnesses()) {
        var ordered = (try @import("artifact_inventory.zig").load(std.heap.page_allocator, txn)) orelse return error.ArtifactCatalogDrift;
        defer ordered.deinit();
        if (!std.meta.eql(ordered.value.command.binding, expected)) return error.ArtifactCatalogDrift;
        if (admission.guarded_vectors) {
            if (!std.mem.eql(u8, &scope.namespace(), &ordered.value.command.namespace)) return error.OnlineSourceScopeChanged;
            // A submitted write can precede the admission in the ordered
            // log. Reject that attempt as a retryable fence conflict.
            @import("guarded_vector_merge.zig").seal(std.heap.page_allocator, txn, ordered.value.command, scope.pin(), retry) catch |err| switch (err) {
                error.ArtifactCatalogDrift => return error.RetainedEffectsFenceMismatch,
                else => return err,
            };
        }
        if (expected.effect_protocol == 15 and !try ordered.value.command.catalogs.hasGraph()) return error.OnlineMergeArtifactTailsUnsupported;
        return retained.admitWithContextAudiences(txn, scope.namespace(), scope.consumer_epoch, scope.pin(), admission.limit, true, true, true, admission.ttl_sources, admission.context_audiences);
    };
    if (admission.ttl_sources or admission.context_audiences) return retained.admitWithContextAudiences(txn, scope.namespace(), scope.consumer_epoch, scope.pin(), admission.limit, try directVectorMode(txn, admission.artifact_catalog), true, false, admission.ttl_sources, admission.context_audiences);
    return retained.admitWithDirectVectors(txn, scope.namespace(), scope.consumer_epoch, scope.pin(), admission.limit, try directVectorMode(txn, admission.artifact_catalog));
}
fn directVectorMode(txn: anytype, binding: ?@import("artifact_inventory.zig").Binding) !bool {
    const expected = binding orelse return false;
    // Never silently admit the wider effect language into a direct-only
    // retained journal. Extended capture must select its own admission path.
    if (expected.effect_protocol != 14) return error.OnlineMergeArtifactTailsUnsupported;
    const alloc = std.heap.page_allocator;
    var ordered = (try @import("artifact_inventory.zig").load(alloc, txn)) orelse return error.ArtifactCatalogDrift;
    defer ordered.deinit();
    if (!std.meta.eql(ordered.value.command.binding, expected)) return error.ArtifactCatalogDrift;
    const vectors = try @import("artifact_reconcile.zig").hasDirectVectors(alloc, ordered.value.command.catalogs);
    if (vectors and !@import("online_vector_artifacts.zig").isEnabled()) return error.OnlineMergeArtifactTailsUnsupported;
    // The certified effect language covers document-owned base artifacts,
    // including explicit embeddings and values left by dropped indexes. It
    // must not depend on whether a projection currently consumes those bytes.
    return @import("online_vector_artifacts.zig").isEnabled();
}

fn stageDagHandoffSeal(txn: anytype, command: contract.SealDagHandoff, slot: usize) !void {
    const scope = command.scope;
    var progress = try status(txn, scope);
    if (progress.phase != .fenced or progress.snapshot_phase != .published or
        progress.acknowledged != progress.through_sequence or !std.meta.eql(progress.cut_digest, command.final_cut_digest))
        return error.SourceSnapshotCutMismatch;
    const active = try topology.current(txn) orelse return error.IntegrityTopologyChanged;
    if (!active.eql(scope.fence)) return error.IntegrityTopologyChanged;
    const receipt = try command.receipt();
    if (progress.dag_handoff_seal) |previous| {
        if (!std.meta.eql(previous, receipt)) return error.GraphConstraintAttemptConflict;
        return;
    }

    const inventory = @import("artifact_inventory.zig");
    const binding = progress.artifact_catalog orelse return error.ArtifactCatalogDrift;
    const alloc = std.heap.page_allocator;
    const namespace = scope.namespace();
    try inventory.requireReady(alloc, txn, namespace, binding);
    const domains = try inventory.boundDagDomains(alloc, txn, namespace);
    defer if (domains.len != 0) alloc.free(domains);
    if (domains.len != command.cuts.len) return error.GraphConstraintOwnerChanged;
    for (domains, command.cuts) |domain, cut| {
        if (!std.meta.eql(domain.authority_namespace, namespace) or !std.meta.eql(domain.id, cut.domain))
            return error.GraphConstraintOwnerChanged;
    }
    // A failed seal aborts the surrounding writer, including any earlier
    // domain seals and the replicated apply receipt.
    const handoff = @import("../../graph/dag_authority.zig").AuthorityHandoff;
    for (command.cuts) |cut| try handoff.seal(txn, cut);
    const raw = progress.pin ++ receipt;
    try txn.put(&dagSealKey(slot), &(raw ++ digest(&raw)));
    progress.dag_handoff_seal = receipt;
    try txn.put(&key(slot), &encode(progress));
}

const Handoff = @import("../../graph/dag_authority.zig").AuthorityHandoff;
const ScanProgress = contract.DagHandoffManifestScan.Progress;
const dag_scan_prefix = prefix ++ "dag-scan:";

fn dagScanKey(slot: usize, ordinal: usize) [dag_scan_prefix.len + 2]u8 {
    return dag_scan_prefix.* ++ @as([2]u8, .{ @intCast(slot), @intCast(ordinal) });
}

fn readDagScan(alloc: std.mem.Allocator, txn: anytype, slot: usize, ordinal: usize, receipt: [32]u8, cut: Handoff.Cut) !?std.json.Parsed(ScanProgress) {
    const raw = txn.get(&dagScanKey(slot, ordinal)) catch |err| if (err == error.NotFound) return null else return err;
    if (raw.len < 96 or !std.mem.eql(u8, raw[0..32], &receipt) or
        !std.mem.eql(u8, raw[32..64], &try cut.digest()) or
        !std.mem.eql(u8, raw[64..96], &digest(raw[96..]))) return error.OnlineSourceCorrupt;
    const decoded = try record_reader.parseFromSlice(ScanProgress, alloc, raw[96..], .{ .allocate = .alloc_always });
    errdefer decoded.deinit();
    try decoded.value.validate(cut);
    return decoded;
}

pub const DagHandoffPlan = struct {
    seal: contract.SealDagHandoff,
    sealed: bool,
    catalog_semantics: [32]u8,
    domains: []const Domain,

    pub const Domain = struct { step: u64 = 0, manifest: ?Handoff.Manifest = null };
};

pub fn readDagHandoffPlan(alloc: std.mem.Allocator, txn: anytype, scope: Scope, incarnation: [32]u8, final_cut: [32]u8) !DagHandoffPlan {
    const located = try locate(txn, scope);
    const progress = try status(txn, scope);
    if (progress.phase != .fenced or progress.snapshot_phase != .published or
        progress.acknowledged != progress.through_sequence or !std.meta.eql(progress.cut_digest, final_cut))
        return error.SourceSnapshotCutMismatch;
    const inventory = @import("artifact_inventory.zig");
    const binding = progress.artifact_catalog orelse return error.ArtifactCatalogDrift;
    const namespace = scope.namespace();
    try inventory.requireReady(alloc, txn, namespace, binding);
    const roster = try inventory.boundDagDomains(alloc, txn, namespace);
    defer if (roster.len != 0) alloc.free(roster);
    if (roster.len == 0 or roster.len > 64) return error.GraphConstraintOwnerChanged;
    const cuts = try alloc.alloc(Handoff.Cut, roster.len);
    errdefer alloc.free(cuts);
    const domains = try alloc.alloc(DagHandoffPlan.Domain, roster.len);
    errdefer alloc.free(domains);
    const dag = @import("../../graph/dag_authority.zig");
    for (roster, cuts) |domain, *cut| {
        if (!std.meta.eql(domain.authority_namespace, namespace)) return error.GraphConstraintOwnerChanged;
        cut.* = if (progress.dag_handoff_seal != null)
            try Handoff.sealedCut(txn, domain.id)
        else active: {
            const state = try dag.Storage.requireActive(txn, domain.id);
            break :active .{
                .domain = domain.id,
                .transition = scope.fence.transition_id,
                .catalog_incarnation = incarnation,
                .donor = namespace,
                .receiver = contract.namespaceBytes(scope.receiver_namespace),
                .owner_epoch = state.owner_epoch,
                .revision = state.revision,
            };
        };
        if (!std.meta.eql(cut.catalog_incarnation, incarnation)) return error.GraphConstraintOwnerChanged;
    }
    const seal: contract.SealDagHandoff = .{ .scope = scope, .final_cut_digest = final_cut, .cuts = cuts };
    const receipt = try seal.receipt();
    if (progress.dag_handoff_seal) |saved| if (!std.meta.eql(saved, receipt)) return error.GraphConstraintAttemptConflict;
    for (cuts, domains, 0..) |cut, *domain, index| {
        domain.* = .{};
        if (progress.dag_handoff_seal == null) continue;
        if (try readDagScan(alloc, txn, located.slot, index, receipt, cut)) |scan| {
            defer scan.deinit();
            const value = scan.value;
            domain.step = value.step;
            if (value.next == null) domain.manifest = .{ .cut = cut, .activation_certificate = value.certificate, .final = value.hashed };
        }
    }
    return .{ .seal = seal, .sealed = progress.dag_handoff_seal != null, .catalog_semantics = binding.semantic_digest, .domains = domains };
}

fn requireDagScan(txn: anytype, scope: Scope, receipt: [32]u8, cut: Handoff.Cut) !Located {
    const found = try locate(txn, scope);
    if (found.progress.phase != .fenced or !std.meta.eql(found.progress.dag_handoff_seal, @as(?[32]u8, receipt)))
        return error.GraphConstraintAttemptConflict;
    if (!std.meta.eql(cut, try Handoff.sealedCut(txn, cut.domain))) return error.GraphConstraintAttemptConflict;
    return found;
}

/// Scan one read-indexed page on the work owner. Replicate the resulting
/// continuation, not a second physical scan on each replica.
pub fn prepareDagManifestScan(alloc: std.mem.Allocator, txn: anytype, seal: contract.SealDagHandoff, index: u8) !contract.DagHandoffManifestScan {
    if (index >= seal.cuts.len) return error.InvalidOnlineSourceCommand;
    const receipt = try seal.receipt();
    const cut = seal.cuts[index];
    const found = try requireDagScan(txn, seal.scope, receipt, cut);
    const saved = try readDagScan(alloc, txn, found.slot, index, receipt, cut);
    defer if (saved) |value| value.deinit();
    const previous = if (saved) |value| value.value else null;
    if (previous) |value| if (value.next == null) return error.GraphConstraintAttemptConflict;
    var page = try Handoff.readPage(alloc, txn, cut, if (previous) |value| value.next else null, .{
        .scanned = 128,
        .bytes = 512 * 1024,
        .report_oversized = true,
    });
    defer page.deinit();
    const certificate = page.activation_certificate;
    const current = if (previous) |value| value.hashed else try Handoff.Progress.start(cut, certificate);
    const hashed = if (page.oversized) |row| try Handoff.advanceOversized(txn, cut, current, row) else try current.advance(page.rows);
    const next = if (page.next) |cursor| Handoff.Cursor{ .digest = cursor.digest, .after = try alloc.dupe(u8, cursor.after) } else null;
    return .{
        .scope = seal.scope,
        .seal_receipt = receipt,
        .domain_index = index,
        .cut = cut,
        .progress = .{ .step = if (previous) |value| try std.math.add(u64, value.step, 1) else 1, .certificate = certificate, .hashed = hashed, .next = next },
    };
}

fn stageDagManifestScan(txn: anytype, command: contract.DagHandoffManifestScan) !void {
    const found = try requireDagScan(txn, command.scope, command.seal_receipt, command.cut);
    const alloc = std.heap.page_allocator;
    const namespace = command.scope.namespace();
    const roster = try @import("artifact_inventory.zig").boundDagDomains(alloc, txn, namespace);
    defer if (roster.len != 0) alloc.free(roster);
    if (command.domain_index >= roster.len or !std.meta.eql(roster[command.domain_index].id, command.cut.domain) or
        !std.meta.eql(roster[command.domain_index].authority_namespace, namespace)) return error.GraphConstraintOwnerChanged;
    const saved = try readDagScan(alloc, txn, found.slot, command.domain_index, command.seal_receipt, command.cut);
    defer if (saved) |value| value.deinit();
    const next = command.progress;
    if (!std.meta.eql(next.certificate, try Handoff.sealedCertificate(txn, command.cut)))
        return error.GraphConstraintAttemptConflict;
    if (saved) |value| {
        const previous = value.value;
        if (next.step < previous.step) return;
        if (next.step == previous.step) {
            const left = if (next.next) |cursor| cursor.digest else null;
            const right = if (previous.next) |cursor| cursor.digest else null;
            if (!std.meta.eql(next.hashed, previous.hashed) or !std.meta.eql(left, right) or !std.meta.eql(next.certificate, previous.certificate))
                return error.GraphConstraintAttemptConflict;
            return;
        }
        const cursor = previous.next orelse return error.GraphConstraintAttemptConflict;
        if (next.step != previous.step +| 1 or next.hashed.rows < previous.hashed.rows or
            (next.hashed.rows == previous.hashed.rows and !std.meta.eql(next.hashed, previous.hashed)) or
            !std.meta.eql(next.certificate, previous.certificate)) return error.GraphConstraintAttemptConflict;
        if (next.next) |position| if (std.mem.order(u8, cursor.after, position.after) != .lt)
            return error.GraphConstraintAttemptConflict;
    } else if (next.step != 1) return error.GraphConstraintAttemptConflict;
    const encoded = try std.json.Stringify.valueAlloc(alloc, next, .{ .emit_strings_as_arrays = true });
    defer alloc.free(encoded);
    const raw = try std.mem.concat(alloc, u8, &.{ &command.seal_receipt, &try command.cut.digest(), &digest(encoded), encoded });
    defer alloc.free(raw);
    try txn.put(&dagScanKey(found.slot, command.domain_index), raw);
}

pub fn stage(txn: anytype, command: Command, applied_index: u64) !void {
    return stageWithCatalogCheck(txn, command, applied_index, .materialized);
}

pub fn stageWithCatalogCheck(txn: anytype, command: Command, applied_index: u64, check: @import("artifact_inventory.zig").DagMergeCatalogCheck) !void {
    try command.validate();
    // Snapshot certificates bind the source's explicit authority clock: Raft
    // index or atomically allocated native sequence, never a caller's guess.
    if ((command == .admit or command == .final_fence or command == .seal_dag_handoff or command == .scan_dag_handoff_manifest) and applied_index == 0) return error.InvalidOnlineSourceCommand;
    const scope = command.scope();
    const existing = try find(txn, scope);
    if (command == .admit) {
        if (command.admit.dag_enrollment) |enrollment|
            try requireDagEnrollment(std.heap.page_allocator, txn, scope, enrollment, check);
        if (existing) |found| {
            if (found.progress.phase == .released) return error.OnlineSourceScopeChanged;
            if (!std.meta.eql(found.progress.artifact_catalog, command.admit.artifact_catalog)) return error.ArtifactCatalogDrift;
            if (!std.meta.eql(found.progress.dag_enrollment, command.admit.dag_enrollment)) return error.OnlineSourceScopeChanged;
            if (found.progress.guarded_vectors != command.admit.guarded_vectors) return error.OnlineSourceScopeChanged;
            _ = try admitRetention(txn, command.admit, true);
            return;
        }
        try @import("../source_pin_state.zig").requireNoPrepared(txn, scope.namespace());
        if (try topology.current(txn) != null) return error.IntegrityTopologyBusy;
        if (try topology.nextEpoch(txn) != scope.fence.admission_epoch) return error.IntegrityTopologyChanged;
        const catalog = try topology.catalogForFence(txn, scope.fence);
        var catalog_digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(catalog, &catalog_digest, .{});
        if (!std.mem.eql(u8, &catalog_digest, &scope.fence.catalog_digest)) return error.IntegrityCatalogChanged;
        var cleanup_pending = false;
        for (0..retained.max_consumers) |slot| {
            const prior = try load(txn, slot);
            if (prior) |old| if (!old.local_cleanup_complete) {
                cleanup_pending = cleanup_pending or old.phase == .released;
                continue;
            };
            const start = try admitRetention(txn, command.admit, false);
            if (command.admit.dag_enrollment) |enrollment| {
                try txn.put(&dagKey(slot), &encodeDagEnrollment(scope.pin(), enrollment));
            } else if (prior) |old| {
                if (old.dag_enrollment != null) try txn.delete(&dagKey(slot));
            }
            if (prior) |old| if (old.dag_handoff_seal != null) try txn.delete(&dagSealKey(slot));
            try txn.put(&key(slot), &encode(.{
                .namespace = scope.namespace(),
                .consumer_epoch = scope.consumer_epoch,
                .pin = scope.pin(),
                .start = start,
                .acknowledged = start,
                .admitted_applied_index = applied_index,
                .artifact_catalog = command.admit.artifact_catalog,
                .dag_enrollment = command.admit.dag_enrollment,
                .guarded_vectors = command.admit.guarded_vectors,
            }));
            try txn.put(@import("../source_pin_state.zig").key, &(@import("../source_pin_state.zig").Prepared{ .namespace = scope.namespace(), .pin = scope.pin(), .applied_index = applied_index, .retained_start = start, .scope_bytes = try scope.encode() }).encode());
            return;
        }
        if (cleanup_pending) return error.OnlineSourcePinPending;
        return error.RetainedEffectsConsumerLimit;
    }
    const found = existing orelse return error.OnlineSourceScopeChanged;
    var progress = found.progress;
    if (progress.phase == .released and command != .release and command != .reclaim) return error.OnlineSourceScopeChanged;
    switch (command) {
        .admit => unreachable,
        .seal_dag_handoff => |value| return stageDagHandoffSeal(txn, value, found.slot),
        .scan_dag_handoff_manifest => |value| return stageDagManifestScan(txn, value),
        .seal_merge_history => |value| {
            if (progress.phase != .fenced or !std.mem.eql(u8, &progress.cut_digest, &value.final_cut_digest))
                return error.OnlineSourceScopeChanged;
            return;
        },
        .publish_certificate => |value| return stageCertificate(txn, scope, value.certificate),
        .acknowledge => |value| {
            if (progress.phase == .fenced and value.next > progress.through_sequence) return error.RetainedEffectsCursorMismatch;
            try retained.acknowledge(txn, scope.namespace(), scope.consumer_epoch, scope.pin(), value.previous, value.next);
            progress.acknowledged = value.next;
        },
        .release => {
            if (progress.phase == .released) return;
            if (progress.dag_handoff_seal != null) {
                for (0..64) |ordinal| {
                    txn.delete(&dagScanKey(found.slot, ordinal)) catch |err| if (err != error.NotFound) return err;
                }
            }
            if (progress.guarded_vectors) {
                const active = try @import("guarded_vector_merge.zig").authority(txn, progress.namespace, progress.artifact_catalog.?);
                try @import("artifact_producer_obligations.zig").cancelSeal(std.heap.page_allocator, txn, active, progress.pin);
            }
            try retained.release(txn, scope.namespace(), scope.consumer_epoch, scope.pin());
            progress.phase = .released;
            if (try @import("../source_pin_state.zig").load(txn)) |pending| if (std.mem.eql(u8, &pending.namespace, &progress.namespace) and std.mem.eql(u8, &pending.pin, &progress.pin)) try txn.delete(@import("../source_pin_state.zig").key);
        },
        .final_fence => |value| {
            try requireGuard(txn, progress);
            if (progress.dag_enrollment) |enrollment| {
                try requireDagEnrollment(std.heap.page_allocator, txn, scope, enrollment, .materialized);
                if (try @import("../transactions.zig").TxnManager.hasRelationLifetimeDebtInView(std.heap.page_allocator, txn))
                    return error.TransactionTopologyBusy;
            }
            // Publication can race the snapshot even after its certificate
            // was accepted. The final source cut is the last replicated point
            // at which that race can be fenced before a receiver finishes.
            if (try @import("artifact_publication.zig").authority(txn) != null and
                (progress.published_certificate == null or !progress.published_certificate.?.provenance_required))
                return error.OnlineMergeProvenanceTransferRequired;
            const active = try topology.current(txn) orelse return error.IntegrityTopologyChanged;
            if (!active.eql(scope.fence)) return error.IntegrityTopologyChanged;
            const state = try retained.load(txn) orelse return error.OnlineSourceScopeChanged;
            if (!std.mem.eql(u8, &state.namespace, &scope.namespace()) or state.latest != value.expected_sequence)
                return error.RetainedEffectsCursorMismatch;
            if (progress.phase == .fenced) {
                if (progress.through_sequence != value.expected_sequence) return error.RetainedEffectsCursorMismatch;
                return;
            }
            progress.phase = .fenced;
            progress.through_sequence = state.latest;
            progress.applied_index = applied_index;
            progress.cut_digest = @import("online_source_contract.zig").finalCutDigest(scope, progress.through_sequence, applied_index);
        },
        .reclaim => |value| {
            _ = try retained.reclaim(txn, scope.namespace(), value.frame_limit, value.byte_limit);
            return;
        },
    }
    try txn.put(&key(found.slot), &encode(progress));
}

test "relational index system online source controls survive LSM reopen with atomic abort and final fences" {
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/online-source", .{tmp.sub_path});
    defer alloc.free(path);
    const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    var scope: Scope = undefined;
    {
        var db = try db_mod.DB.open(alloc, path, options);
        defer db.close();
        try db.setSchemaJson(alloc, "{}");
        const owner = try db.relationalTopologyIdentity();
        scope = .{
            .fence = .{ .admission_epoch = owner.next_epoch, .transition_id = 44, .attempt = 1, .peer_group_id = 3, .owner_group_id = 2, .role = .merge_source, .namespace = owner.namespace, .catalog_digest = owner.catalog_digest },
            .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 },
            .consumer_epoch = 1,
            .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        };
        var uncertifiable = scope;
        uncertifiable.fence.namespace.range_id = 0;
        try std.testing.expectError(error.InvalidOnlineSourceCommand, uncertifiable.validate());
        try std.testing.expectError(error.InvalidOnlineSourceCommand, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .admit = .{ .scope = uncertifiable, .limit = retained.max_frame_bytes } } }, .{ .term = 1, .index = 1 }));
        try std.testing.expectError(error.InvalidOnlineSourceCommand, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .admit = .{ .scope = scope } }, .restore_staging_plan_id = @splat(1) }, .{ .term = 1, .index = 1 }));
        {
            var read = try db.core.store.beginReadTxn();
            defer read.abort();
            try std.testing.expect(try retained.load(&read) == null);
        }
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .admit = .{ .scope = scope, .limit = retained.max_frame_bytes } } }, .{ .term = 1, .index = 1 });
        try std.testing.expectEqual(@as(u64, 0), (try db.onlineSourceStatus(scope)).start);
        try std.testing.expectEqual(@as(u64, 1), (try db.onlineSourceStatus(scope)).admitted_applied_index);
        const seal: Command = .{ .seal_merge_history = .{ .scope = scope, .final_cut_digest = @splat(1) } };
        try std.testing.expectError(error.OnlineSourceScopeChanged, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = seal }, .{ .term = 1, .index = 2 }));
        {
            var txn = try db.core.store.beginWriteTxn();
            defer txn.abort();
            const table = @import("table_catalog.zig");
            var facts = try table.Catalog.decode(try txn.get(table.key));
            facts.storage_mode = .relational;
            try txn.put(table.key, &facts.encode());
            try txn.delete(@import("relational/integrity/catalog.zig").key);
            var missing_catalog = scope;
            missing_catalog.consumer_epoch = 2;
            try std.testing.expectError(error.IntegrityCatalogChanged, stage(&txn, .{ .admit = .{ .scope = missing_catalog, .limit = retained.max_frame_bytes } }, 2));
        }
        // Admission itself leaves source writes online, with a single retained
        // after-image frame committed alongside the two rows and apply marker.
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .timestamp_ns = 111, .writes = &.{ .{ .key = "a", .value = "{\"v\":1}" }, .{ .key = "b", .value = "{\"v\":2}" } } }, .{ .term = 1, .index = 2 });
        try std.testing.expectEqual(@as(u64, 1), db.core.table_catalog.row_count);
        var second = scope;
        second.consumer_epoch = 2;
        // Reserve a complete maximum frame before admitting another consumer:
        // a lagging receiver cannot reduce write headroom to a zero-progress trap.
        try std.testing.expectError(error.RetainedEffectsFull, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .admit = .{ .scope = second, .limit = retained.max_frame_bytes } } }, .{ .term = 1, .index = 3 }));
        try std.testing.expectError(error.OnlineSourceScopeChanged, db.onlineSourceStatus(second));
        {
            var read = try db.core.store.beginReadTxn();
            defer read.abort();
            var frame = (try retained.read(&read, scope.namespace(), scope.consumer_epoch, scope.pin(), 0)).?;
            try std.testing.expectEqual(@as(u32, 2), frame.remaining);
            try std.testing.expect((try frame.next()) != null);
        }
        // A staged ACK that aborts cannot expose either catalog acknowledgement
        // or reclaimed history to the next transaction.
        {
            var txn = try db.core.store.beginWriteTxn();
            defer txn.abort();
            try stage(&txn, .{ .acknowledge = .{ .scope = scope, .previous = 0, .next = 1 } }, 0);
        }
        try std.testing.expectEqual(@as(u64, 0), (try db.onlineSourceStatus(scope)).acknowledged);
        try std.testing.expectError(error.IntegrityTopologyFenceMissing, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = 1 } } }, .{ .term = 1, .index = 3 }));
        var wrong = scope;
        wrong.fence.attempt += 1;
        try std.testing.expectError(error.OnlineSourceScopeChanged, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .acknowledge = .{ .scope = wrong, .previous = 0, .next = 1 } } }, .{ .term = 1, .index = 3 }));
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .acknowledge = .{ .scope = scope, .previous = 0, .next = 1 } } }, .{ .term = 1, .index = 3 });
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .relational_topology = .{ .fence = scope.fence, .action = .begin } }, .{ .term = 1, .index = 4 });
        try std.testing.expectError(error.RetainedEffectsCursorMismatch, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = 0 } } }, .{ .term = 1, .index = 5 }));
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = 1 } } }, .{ .term = 1, .index = 5 });
        const cut = try db.onlineSourceStatus(scope);
        try std.testing.expectEqual(Phase.fenced, cut.phase);
        try std.testing.expectEqual(@as(u64, 5), cut.applied_index);
        try std.testing.expect(!std.mem.allEqual(u8, &cut.cut_digest, 0));
    }
    {
        var db = try db_mod.DB.open(alloc, path, options);
        defer db.close();
        const cut = try db.onlineSourceStatus(scope);
        try std.testing.expectEqual(Phase.fenced, cut.phase);
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = 1 } } }, .{ .term = 1, .index = 5 });
        try std.testing.expectEqualSlices(u8, &cut.cut_digest, &(try db.onlineSourceStatus(scope)).cut_digest);
        const seal: Command = .{ .seal_merge_history = .{ .scope = scope, .final_cut_digest = cut.cut_digest } };
        var stale = seal;
        stale.seal_merge_history.final_cut_digest[0] ^= 1;
        const apply = @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered;
        try std.testing.expectError(error.OnlineSourceScopeChanged, apply(&db, .{ .online_source = stale }, .{ .term = 1, .index = 6 }));
        try apply(&db, .{ .online_source = seal }, .{ .term = 1, .index = 6 });
        {
            var read = try db.core.store.beginReadTxn();
            defer read.abort();
            const history = @import("../committed_history.zig");
            try std.testing.expect(try history.MergeCut.admissionFenced(&read));
            try std.testing.expectEqual(null, try history.MergeCut.load(&read, scope.fence.transition_id));
        }
        try apply(&db, .{ .online_source = .{ .release = scope } }, .{ .term = 1, .index = 7 });
        try apply(&db, .{ .online_source = .{ .reclaim = .{ .scope = scope, .frame_limit = 1, .byte_limit = 1 } } }, .{ .term = 1, .index = 8 });
        // An old admission receipt is still a no-op after release/reclaim;
        // replay must not resurrect the pin or require its removed files.
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .admit = .{ .scope = scope } } }, .{ .term = 1, .index = 1 });
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        const state = (try retained.load(&read)).?;
        try std.testing.expectEqual(@as(u64, 0), state.retained_bytes);
        try std.testing.expectEqual(@as(u64, 1), state.reclaimed);
        try std.testing.expectError(error.OnlineSourceScopeChanged, apply(&db, .{ .online_source = .{ .admit = .{ .scope = scope } } }, .{ .term = 1, .index = 9 }));
    }
}

test "relational index system online source standby replay preserves admission certificate and final cut clocks" {
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const effects = @import("replication_effects.zig");
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/source", .{tmp.sub_path});
    defer alloc.free(source_path);
    const standby_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/standby", .{tmp.sub_path});
    defer alloc.free(standby_path);
    const options: db_mod.OpenOptions = .{ .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    var source = try db_mod.DB.open(alloc, source_path, options);
    defer source.close();
    var standby = try db_mod.DB.open(alloc, standby_path, options);
    defer standby.close();
    try source.setSchemaJson(alloc, "{}");
    try standby.setSchemaJson(alloc, "{}");
    const owner = try source.relationalTopologyIdentity();
    const scope: Scope = .{
        .fence = .{ .admission_epoch = owner.next_epoch, .transition_id = 44, .attempt = 1, .peer_group_id = 3, .owner_group_id = 2, .role = .merge_source, .namespace = owner.namespace, .catalog_digest = owner.catalog_digest },
        .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    };
    var certificate: @import("../source_snapshot.zig").Certificate = .{
        .cut = .{ .namespace = scope.fence.namespace, .applied_index = 11, .retained_start = 0 },
        .objects = 1,
        .content_bytes = 100,
        .schema_manifest_digest = @splat(0x80),
        .ordered_content_digest = @splat(0x90),
    };
    var commands = [_]@import("types.zig").BatchRequest{
        .{ .online_source = .{ .admit = .{ .scope = scope } } },
        .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } } },
        .{ .relational_topology = .{ .fence = scope.fence, .action = .begin } },
        .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = 0 } } },
    };
    for (0..commands.len) |i| {
        const request = commands[i];
        const raft_index: u64 = 11 + @as(u64, @intCast(i));
        const lsn: u64 = 1 + @as(u64, @intCast(i));
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&source, request, .{ .term = 1, .index = raft_index });
        const payload = if (request.online_source != null)
            try effects.encodeOnlineSourceMutationRequestAlloc(alloc, request, raft_index)
        else
            try effects.encodeBatchMutationRequestAlloc(alloc, request);
        defer alloc.free(payload);
        const record: @import("replication_record.zig").RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = lsn, .previous_lsn = lsn - 1, .payload = payload };
        try replication_ingress.applyRecord(&standby, record);
        try replication_ingress.applyRecord(&standby, record);
        if (i == 0) {
            certificate = try source.prepareOnlineSourcePublication(scope, .none);
            const replica_certificate = try standby.prepareOnlineSourcePublication(scope, .none);
            try std.testing.expect(certificate.eql(replica_certificate));
            commands[1] = .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } } };
        }
        const primary_value = try source.onlineSourceStatus(scope);
        var standby_value = try standby.onlineSourceStatus(scope);
        // Local seals bind replica-local inode inventories; only logical cut,
        // consumer state and the transferable certificate must be identical.
        try std.testing.expect(!std.mem.allEqual(u8, &standby_value.local_seal_digest, 0));
        standby_value.local_seal_digest = primary_value.local_seal_digest;
        const primary_progress = encode(primary_value);
        const standby_progress = encode(standby_value);
        try std.testing.expectEqualSlices(u8, &primary_progress, &standby_progress);
        try std.testing.expectEqual(lsn, try standby.replicationAppliedSequence());
    }
    try std.testing.expectEqual(@as(u64, 11), (try standby.onlineSourceStatus(scope)).admitted_applied_index);
    try std.testing.expectEqual(@as(u64, 14), (try standby.onlineSourceStatus(scope)).applied_index);
    const expected_certificate = try certificate.digest();
    try std.testing.expectEqualSlices(u8, &expected_certificate, &(try standby.onlineSourceStatus(scope)).snapshot_certificate);
    var wrong = certificate;
    wrong.cut.retained_start = 1;
    try std.testing.expectError(error.SourceSnapshotCutMismatch, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&source, .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = wrong } } }, .{ .term = 1, .index = 15 }));
    try std.testing.expectEqualSlices(u8, &expected_certificate, &(try source.onlineSourceStatus(scope)).snapshot_certificate);
}

test "relational index system native rewrite authority clocks survive pin crash ordinary writes and exact standby replay" {
    const DB = @import("antfly_source_root").antfly_sources.physical_db;
    const clock = @import("../source_authority.zig");
    const effects = @import("replication_effects.zig");
    const pin = @import("source_pin.zig");
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const source_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/native-source", .{tmp.sub_path});
    const replica_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/native-replica", .{tmp.sub_path});
    const options: DB.OpenOptions = .{ .online_source_authority = .native, .identity_namespace = .{ .table_id = 1, .shard_id = 102, .range_id = 103 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    var primary = try DB.DB.open(alloc, source_path, options);
    defer primary.close();
    var replica = try DB.DB.open(alloc, replica_path, options);
    defer replica.close();
    try primary.setSchemaJson(alloc, "{}");
    try replica.setSchemaJson(alloc, "{}");
    const owner = try primary.relationalTopologyIdentity();
    const scope: Scope = .{ .authority = .native, .fence = .{ .role = .rewrite_source, .transition_id = 45, .attempt = 1, .admission_epoch = owner.next_epoch, .owner_group_id = 2, .peer_group_id = 3, .namespace = owner.namespace, .catalog_digest = owner.catalog_digest }, .receiver_namespace = .{ .table_id = 4, .shard_id = 3, .range_id = 3 }, .consumer_epoch = 1, .copy_attempt = .{ .donor_term = 0, .sequence = 1 } };
    const Helper = struct {
        fn sequence(db: *DB.DB) !u64 {
            var read = try db.core.store.beginReadTxn();
            defer read.abort();
            return (try clock.require(&read, .native, @import("online_source_contract.zig").namespaceBytes(db.core.identity_namespace))).sequence;
        }
        fn replay(db: *DB.DB, request: @import("types.zig").BatchRequest, sequence_value: u64, lsn: u64) !void {
            const payload = if (request.online_source != null) try effects.encodeOnlineSourceMutationRequestAlloc(alloc, request, sequence_value) else try effects.encodeBatchMutationRequestAlloc(alloc, request);
            defer alloc.free(payload);
            const record: @import("replication_record.zig").RecordView = .{ .kind = .batch_mutation, .payload_codec = .json, .cluster_id = 1, .timeline_id = 1, .epoch = 1, .lsn = lsn, .previous_lsn = lsn - 1, .payload = payload };
            try replication_ingress.applyRecord(db, record);
            try replication_ingress.applyRecord(db, record);
        }
    };
    const admit: @import("types.zig").BatchRequest = .{ .online_source = .{ .admit = .{ .scope = scope } } };
    pin.test_failure = .after_prepare;
    defer pin.test_failure = .none;
    try std.testing.expectError(error.InjectedSourcePinFailure, primary.batch(admit));
    try std.testing.expectError(error.OnlineSourcePinPending, primary.batch(.{ .writes = &.{.{ .key = "blocked", .value = "{}" }} }));
    try std.testing.expectEqual(@as(u64, 1), try Helper.sequence(&primary));
    pin.test_failure = .none;
    primary.close();
    primary = try DB.DB.open(alloc, source_path, options);
    try std.testing.expectEqual(@as(u64, 1), (try primary.onlineSourceStatus(scope)).admitted_applied_index);
    pin.test_failure = .after_prepare;
    try std.testing.expectError(error.InjectedSourcePinFailure, Helper.replay(&replica, admit, 1, 1));
    pin.test_failure = .none;
    // The already-applied LSN must repair its pending pin before ACK, too.
    try Helper.replay(&replica, admit, 1, 1);
    try std.testing.expectEqual(.pinned, (try replica.onlineSourceStatus(scope)).snapshot_phase);
    const certificate = try primary.prepareOnlineSourcePublication(scope, .none);
    try std.testing.expect(certificate.eql(try replica.prepareOnlineSourcePublication(scope, .none)));
    const publish: @import("types.zig").BatchRequest = .{ .online_source = .{ .publish_certificate = .{ .scope = scope, .certificate = certificate } } };
    try primary.batch(publish);
    try Helper.replay(&replica, publish, 2, 2);
    const mutation: @import("types.zig").BatchRequest = .{ .writes = &.{.{ .key = "after", .value = "{\"v\":7}" }}, .timestamp_ns = 71 };
    try primary.batch(mutation);
    try Helper.replay(&replica, mutation, 0, 3);
    try std.testing.expectEqual(@as(u64, 3), try Helper.sequence(&primary));
    try std.testing.expectEqual(@as(u64, 3), try Helper.sequence(&replica));
    const begin: @import("types.zig").BatchRequest = .{ .relational_topology = .{ .fence = scope.fence, .action = .begin } };
    try primary.batch(begin);
    try Helper.replay(&replica, begin, 0, 4);
    const finish: @import("types.zig").BatchRequest = .{ .online_source = .{ .final_fence = .{ .scope = scope, .expected_sequence = 1 } } };
    try std.testing.expectError(error.OnlineSourceScopeChanged, Helper.replay(&replica, finish, 9, 5));
    try std.testing.expectEqual(@as(u64, 4), try replica.replicationAppliedSequence());
    try primary.batch(finish);
    try Helper.replay(&replica, finish, try Helper.sequence(&primary), 5);
    const final = try primary.onlineSourceStatus(scope);
    try std.testing.expectEqual(try Helper.sequence(&primary), final.applied_index);
    try std.testing.expectEqualSlices(u8, &final.cut_digest, &(try replica.onlineSourceStatus(scope)).cut_digest);
    try std.testing.expect((try primary.orderedApplyReceipt()) == null);
    try std.testing.expect((try replica.orderedApplyReceipt()) == null);
    var forged = scope;
    forged.authority = .raft;
    forged.copy_attempt.donor_term = 1;
    try std.testing.expectError(error.OnlineSourceScopeChanged, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&primary, .{ .online_source = .{ .admit = .{ .scope = forged } } }, .{ .term = 1, .index = 1 }));
    try std.testing.expectError(error.OnlineSourceScopeChanged, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&primary, .{}, .{ .term = 1, .index = 1 }));
    try std.testing.expectEqual(final.applied_index, try Helper.sequence(&primary));
    replica.close();
    replica = try DB.DB.open(alloc, replica_path, options);
    try std.testing.expectEqual(final.applied_index, try Helper.sequence(&replica));
    try std.testing.expectEqualSlices(u8, &final.cut_digest, &(try replica.onlineSourceStatus(scope)).cut_digest);
}

test "relational index system unknown identity summary never preserves false empty admission after mutation" {
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const identity = @import("doc_identity.zig");
    const internal = @import("../internal_keys.zig");
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]bool{ false, true }, 0..) |delete_only, trial| {
        const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/unknown-summary-{d}", .{ tmp.sub_path, trial });
        defer alloc.free(path);
        var db = try db_mod.DB.open(alloc, path, .{ .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false });
        defer db.close();
        try db.setSchemaJson(alloc, "{}");
        // A no-op delete on a genuinely empty owner retains its empty proof.
        try db.batch(.{ .deletes = &.{"absent"} });
        try std.testing.expectEqual(@as(u64, 0), db.core.table_catalog.row_count);
        const old_key = try internal.documentKeyAlloc(alloc, "old");
        defer alloc.free(old_key);
        var namespace: [24]u8 = undefined;
        identity.encodeNamespace(&namespace, db.core.identity_namespace);
        // Reproduce an uncounted older primary row, without fabricating a
        // visibility summary that would falsely make the root countable.
        try db.core.store.putBatch(&.{ .{ .key = &internal.identity_namespace_key, .value = &namespace }, .{ .key = old_key, .value = "{}" } }, &.{&internal.identity_visibility_summary_key});
        try std.testing.expectEqual(@as(u64, 0), db.core.table_catalog.row_count);
        if (delete_only) {
            try db.batch(.{ .deletes = &.{"old"} });
        } else {
            try db.batch(.{ .writes = &.{.{ .key = "new", .value = "{}" }} });
        }
        try std.testing.expectEqual(@as(u64, 1), db.core.table_catalog.row_count);
        try db.batch(.{ .deletes = &.{ "old", "new" } });
        // Unknown history cannot be converted to an empty-table proof by
        // another mutation. Explicit reconciliation owns clearing that bit.
        try std.testing.expectEqual(@as(u64, 1), db.core.table_catalog.row_count);
    }
}

test "relational index system native source authority preserves same namespace and rebinds only durable adopted identity" {
    const DB = @import("antfly_source_root").antfly_sources.physical_db;
    const clock = @import("../source_authority.zig");
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/native-adoption", .{tmp.sub_path});
    defer alloc.free(path);
    const old: @import("doc_identity_namespace.zig").Namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 };
    const adopted: @import("doc_identity_namespace.zig").Namespace = .{ .table_id = 11, .shard_id = 12, .range_id = 12 };
    var options: DB.OpenOptions = .{ .online_source_authority = .native, .identity_namespace = old, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    {
        var db = try DB.DB.open(alloc, path, options);
        defer db.close();
        try db.setSchemaJson(alloc, "{}");
        try db.batch(.{ .writes = &.{.{ .key = "row", .value = "{}" }} });
        const owner = try db.relationalTopologyIdentity();
        const scope: Scope = .{ .authority = .native, .fence = .{ .role = .rewrite_source, .transition_id = 1, .attempt = 1, .admission_epoch = owner.next_epoch, .owner_group_id = 2, .peer_group_id = 3, .namespace = old, .catalog_digest = owner.catalog_digest }, .receiver_namespace = .{ .table_id = 4, .shard_id = 3, .range_id = 3 }, .consumer_epoch = 1, .copy_attempt = .{ .donor_term = 0, .sequence = 1 } };
        try db.batch(.{ .online_source = .{ .admit = .{ .scope = scope } } });
        try db.batch(.{ .online_source = .{ .release = scope } });
        {
            var txn = try db.core.store.beginWriteTxn();
            defer txn.abort();
            try std.testing.expectEqual(@as(u64, 2), (try clock.require(&txn, .native, scope.namespace())).sequence);
            try std.testing.expectError(error.OnlineSourceScopeChanged, clock.bind(&txn, .native, @import("online_source_contract.zig").namespaceBytes(adopted)));
        }
    }
    {
        var db = try DB.DB.open(alloc, path, options);
        defer db.close();
        {
            var txn = try db.core.store.beginReadTxn();
            defer txn.abort();
            try std.testing.expectEqual(@as(u64, 2), (try clock.require(&txn, .native, @import("online_source_contract.zig").namespaceBytes(old))).sequence);
        }
        try db.reassignIdentityNamespaceForInternalTransition(adopted);
    }
    options.identity_namespace = adopted;
    {
        var db = try DB.DB.open(alloc, path, options);
        defer db.close();
        var txn = try db.core.store.beginReadTxn();
        defer txn.abort();
        try std.testing.expectEqual(@as(u64, 0), (try clock.require(&txn, .native, @import("online_source_contract.zig").namespaceBytes(adopted))).sequence);
        const row = (try db.lookup(alloc, "row", .{})).?;
        defer alloc.free(row.json);
    }
    options.online_source_authority = .raft;
    try std.testing.expectError(error.OnlineSourceScopeChanged, DB.DB.open(alloc, path, options));
}
