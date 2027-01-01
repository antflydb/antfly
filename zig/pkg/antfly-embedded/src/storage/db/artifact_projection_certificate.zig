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

//! Receiver-local aggregate projection evidence: one current record per index,
//! not per document or historical epoch. Issuance requires a retained physical
//! generation guard, and consumers must fence the receiver's lifecycle epoch.
const std = @import("std");
const publication = @import("artifact_publication.zig");
const epoch = @import("artifact_projection_epoch.zig");
const prefix = "\x00\x00__artifact_publication__:projection:";
pub const Key = [prefix.len + 32]u8;
pub const Encoded = [318]u8;
const SourceGuard = @import("artifact_source_gap.zig").Guard;

pub fn key(index_name: []const u8) Key {
    var result: Key = undefined;
    @memcpy(result[0..prefix.len], prefix);
    std.crypto.hash.sha2.Sha256.hash(index_name, result[prefix.len..], .{});
    return result;
}

pub const Certificate = struct {
    authority: publication.Authority,
    root: u128,
    lifecycle: u64,
    requirement: publication.Digest,
    applied_sequence: u64,
    baseline: ?SourceGuard = null,

    pub fn sameIdentity(self: Certificate, other: Certificate) bool {
        return std.meta.eql(self.authority, other.authority) and self.root == other.root and
            self.lifecycle == other.lifecycle and std.mem.eql(u8, &self.requirement, &other.requirement) and std.meta.eql(self.baseline, other.baseline);
    }

    pub fn encode(self: Certificate, selected: *const Key) !Encoded {
        if (self.root == 0 or self.authority.epoch == 0 or std.mem.allEqual(u8, &self.authority.namespace, 0) or
            std.mem.allEqual(u8, &self.authority.catalog_digest, 0) or std.mem.allEqual(u8, &self.requirement, 0) or
            self.applied_sequence == std.math.maxInt(u64)) return error.ArtifactCatalogCorrupt;
        if (self.baseline) |guard| {
            const boundary = guard.boundary orelse return error.ArtifactCatalogCorrupt;
            if (!std.meta.eql(boundary.authority, self.authority) or self.applied_sequence < boundary.replay_sequence) return error.ArtifactCatalogCorrupt;
        }
        var raw: Encoded = @splat(0);
        @memcpy(raw[0..4], "APC2");
        @memcpy(raw[4..28], &self.authority.namespace);
        std.mem.writeInt(u64, raw[28..36], self.authority.epoch, .little);
        @memcpy(raw[36..68], &self.authority.catalog_digest);
        std.mem.writeInt(u128, raw[68..84], self.root, .little);
        std.mem.writeInt(u64, raw[84..92], self.lifecycle, .little);
        @memcpy(raw[92..124], &self.requirement);
        std.mem.writeInt(u64, raw[124..132], self.applied_sequence, .little);
        raw[132] = @intFromBool(self.baseline != null);
        if (self.baseline) |guard| @memcpy(raw[133..286], &try guard.encode());
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(selected);
        hash.update(raw[0..286]);
        hash.final(raw[286..318]);
        return raw;
    }

    pub fn decode(raw: []const u8, selected: *const Key) !Certificate {
        if (raw.len != @sizeOf(Encoded) or !std.mem.eql(u8, raw[0..4], "APC2") or raw[132] > 1 or (raw[132] == 0 and !std.mem.allEqual(u8, raw[133..286], 0))) return error.ArtifactCatalogCorrupt;
        const result: Certificate = .{ .authority = .{ .namespace = raw[4..28].*, .epoch = std.mem.readInt(u64, raw[28..36], .little), .catalog_digest = raw[36..68].* }, .root = std.mem.readInt(u128, raw[68..84], .little), .lifecycle = std.mem.readInt(u64, raw[84..92], .little), .requirement = raw[92..124].*, .applied_sequence = std.mem.readInt(u64, raw[124..132], .little), .baseline = if (raw[132] == 1) try SourceGuard.decode(raw[133..286]) else null };
        if (!std.mem.eql(u8, raw, &try result.encode(selected))) return error.ArtifactCatalogCorrupt;
        return result;
    }

    pub fn requireCurrent(self: Certificate, txn: anytype, root: u128, requirement: publication.Digest, through: u64) !void {
        if (root != self.root or !std.mem.eql(u8, &requirement, &self.requirement)) return error.EnrichmentSourceChanged;
        const active = (try publication.authority(txn)) orelse return error.ArtifactCatalogDrift;
        if (!std.meta.eql(active, self.authority)) return error.ArtifactCatalogDrift;
        try epoch.requireCurrent(txn, self.lifecycle);
        if (self.applied_sequence < through) return error.ArtifactPublicationPending;
    }

    pub fn requireBaseline(self: Certificate, txn: anytype) !SourceGuard {
        const guard = self.baseline orelse return error.ArtifactPublicationPending;
        try guard.requireCurrent(txn);
        return guard;
    }
};

pub fn load(txn: anytype, selected: *const Key) !?Certificate {
    const raw = txn.get(selected) catch |err| if (err == error.NotFound) return null else return err;
    return try Certificate.decode(raw, selected);
}

/// Both leases outlive this call and the caller's commit. The node must come
/// from the caller's canonical pinned completion plan; no command payload can
/// supply or install a certificate. The physical guard repeats all final
/// receiver-local metadata fences in this same transaction.
pub fn stageFullText(
    txn: anytype,
    guard: *const @import("catalog/index_manager.zig").IndexManager.FullTextProjectionGuard,
    node: *const @import("artifact_completion_plan.zig").Node,
) !bool {
    try node.requireValidIdentity();
    if (node.kind != .index_projection or node.index_kind != .full_text or
        node.generation != guard.seal.generation or !std.mem.eql(u8, node.name, guard.index_name)) return error.ArtifactCatalogDrift;
    try guard.requireCurrent(txn);
    const selected = key(node.name);
    const baseline = try verifiedBaseline(txn, guard.seal.baseline, guard.checkpoint.applied_sequence);
    const next: Certificate = .{ .authority = guard.snapshot.authority, .root = guard.seal.root, .lifecycle = guard.snapshot.epoch, .requirement = node.id, .applied_sequence = guard.checkpoint.applied_sequence, .baseline = baseline };
    return stageCertificate(txn, &selected, next);
}

fn verifiedBaseline(txn: anytype, candidate: ?SourceGuard, sequence: u64) !?SourceGuard {
    const source = candidate orelse return null;
    const boundary = source.boundary orelse return null;
    source.requireCurrent(txn) catch |err| switch (err) {
        error.EnrichmentSourceChanged, error.ArtifactCatalogDrift => return null,
        else => return err,
    };
    if (sequence < boundary.replay_sequence) return null;
    return source;
}

/// A serving checkpoint covers journaled rows through its verified watermark.
/// An unjournaled source still needs an independent baseline proof.
pub fn stageDense(txn: anytype, guard: *const @import("catalog/index_manager.zig").IndexManager.DenseProjectionGuard, node: *const @import("artifact_completion_plan.zig").Node) !bool {
    try node.requireValidIdentity();
    if (node.kind != .index_projection or node.index_kind != .dense_vector or
        node.generation != guard.generation or !std.mem.eql(u8, node.name, guard.index_name)) return error.ArtifactCatalogDrift;
    try guard.requireCurrent(txn);
    return stageCertificate(txn, &key(node.name), .{
        .authority = guard.snapshot.authority,
        .root = guard.root,
        .lifecycle = guard.snapshot.epoch,
        .requirement = node.id,
        .applied_sequence = guard.checkpoint.applied_sequence,
        .baseline = if (guard.leann_seal) |seal| try verifiedBaseline(txn, seal.baseline, guard.checkpoint.applied_sequence) else null,
    });
}

fn stageCertificate(txn: anytype, slot: *const Key, next: Certificate) !bool {
    // This is reconstructible evidence, not source authority. A fully checked
    // physical guard may replace a corrupt old cache record; readers still
    // fail closed until that replacement commits.
    const previous = load(txn, slot) catch |err| switch (err) {
        error.ArtifactCatalogCorrupt => null,
        else => return err,
    };
    if (previous) |old| {
        if (old.sameIdentity(next) and old.applied_sequence >= next.applied_sequence) return false;
    }
    try txn.put(slot, &try next.encode(slot));
    return true;
}

pub fn remove(txn: anytype, index_name: []const u8) !void {
    txn.delete(&key(index_name)) catch |err| if (err != error.NotFound) return err;
}

/// The projection's physical row and the producer's accepted output must
/// agree. Keep only fixed-size references across the primary writer handoff.
const SparsePublication = struct {
    const provenance = @import("artifact_producer_provenance.zig");
    artifact: provenance.ArtifactCertificate,
    source: @TypeOf(provenance.referenceKey(undefined, undefined)),
    slot: publication.ReceiptKey,
    receipt: publication.Receipt,

    fn capture(alloc: std.mem.Allocator, txn: anytype, authority: publication.Authority, document: []const u8, node: *const @import("artifact_completion_plan.zig").Node, artifact: []const u8, value: []const u8) !SparsePublication {
        var accepted = (try provenance.readCurrentForArtifact(alloc, txn, artifact, value)) orelse return error.ArtifactPublicationPending;
        defer accepted.deinit();
        const proof = accepted.proof;
        if (proof.producer_kind != .index or proof.producer_scope_key.len != 0 or proof.producer_generation != node.generation or
            !std.mem.eql(u8, proof.producer_name, node.name) or !std.mem.eql(u8, proof.producer_artifact_name, node.name) or
            proof.sources.len != 1 or proof.artifact_sources.len != 0 or proof.effects.len != 1 or
            proof.effects[0].family != .base_vector or proof.effects[0].source_index != 0)
            return error.ArtifactPublicationPending;
        const input = proof.sources[0];
        if (!input.exists or input.input_position == null or !std.mem.eql(u8, input.document_key, document)) return error.ArtifactPublicationPending;
        const command = proof.inputCommand();
        const receipt = (try publication.readReceipt(txn, command, input)) orelse return error.ArtifactPublicationPending;
        if (!std.meta.eql(receipt.publication_digest, proof.publication_digest)) return error.ArtifactPublicationPending;
        return .{
            .artifact = try provenance.captureCurrentArtifactCertificate(txn, authority, artifact, proof),
            .source = provenance.referenceKey(command, input),
            .slot = publication.receiptKey(command, input),
            .receipt = receipt,
        };
    }

    fn requireCurrent(self: *const SparsePublication, txn: anytype) !void {
        try self.artifact.requireCurrent(txn);
        const digest = txn.get(&self.source) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err;
        if (!std.mem.eql(u8, digest, &self.receipt.publication_digest)) return error.EnrichmentSourceChanged;
        const receipt = (try publication.receiptAt(txn, self.slot)) orelse return error.EnrichmentSourceChanged;
        if (!std.meta.eql(receipt, self.receipt)) return error.EnrichmentSourceChanged;
    }
};

/// Sparse evidence belongs to one document. Never reuse a row match to
/// certify the whole index, even when the replay watermark is current.
pub const SparseClosure = struct {
    arena: std.heap.ArenaAllocator,
    document: []const u8,
    index_name: []const u8,
    admission_key: []const u8,
    artifact_key: []const u8,
    artifact_revision: ?publication.Position,
    disposition: union(enum) {
        absent,
        authored: publication.Digest,
        generated: SparsePublication,
    } = .absent,
    observation: @import("artifact_stream_observation.zig").Observation,
    root: u128,
    lifecycle: u64,
    generation: u64,
    config_hash: u64,
    sequence: u64,

    pub fn deinit(self: *@This()) void {
        self.arena.deinit();
        self.* = undefined;
    }

    // The physical reader is already gone. Only durable point checks run
    // under the primary writer, including the sparse replay boundary.
    pub fn requireCurrent(self: SparseClosure, txn: anytype, root: u128) !void {
        if (root != self.root) return error.EnrichmentSourceChanged;
        try self.observation.requireCurrent(txn, self.document);
        try epoch.requireCurrent(txn, self.lifecycle);
        const ns = self.observation.authority.namespace;
        const source = (try publication.materializationState(txn, ns, self.document)) orelse return error.EnrichmentSourceChanged;
        if (source.replay_sequence != self.sequence or
            !std.meta.eql(self.artifact_revision, try publication.artifactRevision(txn, ns, self.artifact_key)))
            return error.EnrichmentSourceChanged;
        switch (self.disposition) {
            .absent => {},
            .generated => |*generated| try generated.requireCurrent(txn),
            .authored => |digest| {
                const accepted = (try @import("artifact_authored_acceptance.zig").readCurrent(txn, root, self.document, self.artifact_key)) orelse return error.EnrichmentSourceChanged;
                if (!std.mem.eql(u8, &digest, &accepted.record_digest)) return error.EnrichmentSourceChanged;
            },
        }
        const progress = (try @import("derived/apply_state.zig").loadProgressTxn(txn, self.index_name)) orelse return error.ArtifactPublicationPending;
        // Generic replay can omit the generation. The retained catalog
        // checked it independently before comparing the physical bytes.
        if (progress.status != .clean or progress.applied_sequence < self.sequence or progress.config_hash != self.config_hash or
            (progress.generation != 0 and progress.generation != self.generation)) return error.ArtifactPublicationPending;
        _ = txn.get(self.admission_key) catch |err| switch (err) {
            error.NotFound => return,
            else => return err,
        };
        return error.ArtifactPublicationPending;
    }
};

pub fn prepareSparse(alloc: std.mem.Allocator, txn: anytype, root: u128, document: []const u8, node: *const @import("artifact_completion_plan.zig").Node, manager: *@import("catalog/index_manager.zig").IndexManager) !SparseClosure {
    const keys = @import("../internal_keys.zig");
    const codec = @import("enrichment/artifact_codec.zig");
    if (node.kind != .index_projection or node.index_kind != .sparse_vector) return error.ArtifactCatalogDrift;
    try node.requireValidIdentity();
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();
    const observation = try @import("artifact_stream_observation.zig").Observation.capture(txn, document);
    const ns = observation.authority.namespace;
    const source = (try publication.materializationState(txn, ns, document)) orelse return error.ArtifactPublicationPending;
    const sequence = source.replay_sequence orelse return error.ArtifactPublicationPending;
    const artifact = try keys.embeddingArtifactKeyForDocumentAlloc(a, document, node.name);
    const progress = (try @import("derived/apply_state.zig").loadProgressTxn(txn, node.name)) orelse return error.ArtifactPublicationPending;
    const index_name = try a.dupe(u8, node.name);
    const name = try a.dupe(u8, document);
    const admission = try keys.managedIndexAdmissionKeyAlloc(a, node.name);
    var result: SparseClosure = .{
        .arena = arena,
        .document = name,
        .index_name = index_name,
        .admission_key = admission,
        .artifact_key = artifact,
        .artifact_revision = try publication.artifactRevision(txn, ns, artifact),
        .observation = observation,
        .root = root,
        .lifecycle = try epoch.load(txn),
        .generation = node.generation,
        .config_hash = progress.config_hash,
        .sequence = sequence,
    };
    try result.requireCurrent(txn, root);
    const raw: ?[]const u8 = txn.get(artifact) catch |err| if (err == error.NotFound) null else return err;
    const expected: ?[]const u8 = if (raw) |value| blk: {
        const header = try codec.decodeHeader(value);
        if (header.kind != .sparse_embedding) return error.ArtifactPublicationPending;
        @import("online_vector_artifacts.zig").validatePayload(value) catch return error.ArtifactPublicationPending;
        if (header.flags.authored) {
            // A restored flag alone cannot stand in for receiver-owned acceptance.
            var digest: publication.Digest = undefined;
            std.crypto.hash.sha2.Sha256.hash(value, &digest, .{});
            const accepted = (try @import("artifact_authored_acceptance.zig").readCurrent(txn, root, document, artifact)) orelse return error.ArtifactPublicationPending;
            if (!std.mem.eql(u8, &digest, &accepted.output_digest)) return error.ArtifactPublicationPending;
            result.disposition = .{ .authored = accepted.record_digest };
        } else {
            if (!header.flags.has_source_hash) return error.ArtifactPublicationPending;
            const proof = try SparsePublication.capture(alloc, txn, observation.authority, document, node, artifact, value);
            try proof.requireCurrent(txn);
            result.disposition = .{ .generated = proof };
        }
        break :blk value[codec.header_len..];
    } else absent: {
        // A missing posting cannot close a live, accepted output whose
        // body disappeared. A superseded source no longer owns the slot.
        if (try @import("artifact_producer_provenance.zig").currentArtifactProduced(alloc, txn, artifact) or
            try @import("artifact_authored_acceptance.zig").readCurrent(txn, root, document, artifact) != null)
            return error.ArtifactPublicationPending;
        break :absent null;
    };
    if (!try manager.tryVerifySparseProjection(alloc, root, node.name, node.generation, progress.config_hash, document, expected, result.disposition == .generated))
        return error.ArtifactPublicationPending;
    return result;
}

pub const Closure = struct {
    alloc: std.mem.Allocator,
    document: []u8,
    root: u128,
    requirement: publication.Digest,
    observation: @import("artifact_stream_observation.zig").Observation,
    selected: Key,
    lifecycle: u64,
    source_sequence: u64,
    baseline: ?SourceGuard = null,

    pub fn deinit(self: *@This()) void {
        self.alloc.free(self.document);
        self.* = undefined;
    }

    /// Fixed metadata probes only; never reopen a physical index in the
    /// serialized primary writer. A newer same-epoch certificate may satisfy
    /// this exact source cut without invalidating already prepared work.
    pub fn requireCurrent(self: Closure, txn: anytype, root: u128) !void {
        if (root != self.root) return error.EnrichmentSourceChanged;
        try self.observation.requireCurrent(txn, self.document);
        const source = try publication.materializationState(txn, self.observation.authority.namespace, self.document);
        if (self.baseline) |guard| {
            if (source != null and source.?.replay_sequence != null) return error.EnrichmentSourceChanged;
            try guard.requireCurrent(txn);
        } else if (source == null or source.?.replay_sequence != self.source_sequence) return error.EnrichmentSourceChanged;
        try epoch.requireCurrent(txn, self.lifecycle);
        const certificate = (try load(txn, &self.selected)) orelse return error.EnrichmentSourceChanged;
        try certificate.requireCurrent(txn, root, self.requirement, self.source_sequence);
        if (self.baseline) |guard| if (!std.meta.eql(guard, try certificate.requireBaseline(txn))) return error.EnrichmentSourceChanged;
    }
};

pub fn prepareClosure(alloc: std.mem.Allocator, txn: anytype, root: u128, document: []const u8, node: *const @import("artifact_completion_plan.zig").Node) !Closure {
    if (node.kind != .index_projection or (node.index_kind != .full_text and node.index_kind != .dense_vector)) return error.ArtifactPublicationPending;
    try node.requireValidIdentity();
    const observation = try @import("artifact_stream_observation.zig").Observation.capture(txn, document);
    const selected = key(node.name);
    const certificate = (try load(txn, &selected)) orelse return error.ArtifactPublicationPending;
    const source = try publication.materializationState(txn, observation.authority.namespace, document);
    const replay_sequence = if (source) |state| state.replay_sequence else null;
    const baseline = if (replay_sequence == null) try certificate.requireBaseline(txn) else null;
    // A full snapshot includes historical and already-unjournaled rows. Its
    // unchanged source-gap guard proves no later unjournaled mutation escaped
    // replay; the observation additionally fences this exact row revision.
    const sequence = replay_sequence orelse baseline.?.boundary.?.replay_sequence;
    certificate.requireCurrent(txn, root, node.id, sequence) catch |err| switch (err) {
        error.ArtifactCatalogDrift, error.EnrichmentSourceChanged => return error.ArtifactPublicationPending,
        else => return err,
    };
    return .{ .alloc = alloc, .document = try alloc.dupe(u8, document), .root = root, .requirement = node.id, .observation = observation, .selected = selected, .lifecycle = certificate.lifecycle, .source_sequence = sequence, .baseline = baseline };
}

test "ordered artifact inventory projection certificate binds every byte to its index slot" {
    const selected = key("text");
    const certificate: Certificate = .{ .authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) }, .root = 3, .lifecycle = 4, .requirement = @splat(5), .applied_sequence = 6 };
    const raw = try certificate.encode(&selected);
    try std.testing.expectEqualDeep(certificate, try Certificate.decode(&raw, &selected));
    try std.testing.expectError(error.ArtifactCatalogCorrupt, Certificate.decode(&raw, &key("other")));
    for (0..raw.len) |i| {
        var corrupt = raw;
        corrupt[i] ^= 1;
        try std.testing.expectError(error.ArtifactCatalogCorrupt, Certificate.decode(&corrupt, &selected));
        try std.testing.expectError(error.ArtifactCatalogCorrupt, Certificate.decode(raw[0..i], &selected));
    }
    var adopted = certificate;
    adopted.baseline = .{ .boundary = .{ .authority = certificate.authority, .replay_sequence = 2 }, .gap_epoch = 1 };
    try std.testing.expectEqualDeep(adopted, try Certificate.decode(&try adopted.encode(&selected), &selected));
    adopted.baseline.?.boundary.?.authority.epoch += 1;
    try std.testing.expectError(error.ArtifactCatalogCorrupt, adopted.encode(&selected));
}
