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

//! Transfer only complete, self-owned generated base vectors. Local
//! publication positions stay local. APF3 binds the donor's full causal
//! proof and the receiver issues its own proof inside the row transaction.
const std = @import("std");
const Allocator = std.mem.Allocator;
const codec = @import("enrichment/artifact_codec.zig");
const inventory = @import("artifact_inventory.zig");
const keys = @import("../internal_keys.zig");
const payload = @import("../artifact_payload.zig");
const publication = @import("artifact_publication.zig");
const provenance = @import("artifact_producer_provenance.zig");
const proof_batch = @import("source_proof_batch.zig");
const requests = @import("enrichment/enrichment_types.zig");
const types = @import("types.zig");
const hooks = @import("../commit_participant.zig");
const Digest = publication.Digest;
const VectorPublication = @import("merge_contract.zig").VectorPublication;
const max_proof_bytes = 128 * 1024;

fn digest(bytes: []const u8) Digest {
    var result: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &result, .{});
    return result;
}

fn invalid(err: anyerror) anyerror {
    return if (err == error.OutOfMemory) err else error.InvalidMergePage;
}

/// Flags, protocol and the two catalog identities are outside APF3. Bind
/// them alongside APF3's verified checksum. Receiver-owned proof positions
/// differ, but the selected donor checksum survives in the adoption origin.
pub const Witness = struct {
    progressive: bool,
    protocol: u16,
    semantic: Digest,
    definition: Digest,
    checksum: Digest,

    pub fn hash(self: Witness, hasher: *std.crypto.hash.Blake3) void {
        hashDefinition(hasher, self.progressive, self.protocol, self.semantic, self.definition);
        hasher.update(&self.checksum);
    }
};

fn hashDefinition(hasher: *std.crypto.hash.Blake3, progressive: bool, protocol: u16, semantic: Digest, definition: Digest) void {
    var raw: [2]u8 = undefined;
    std.mem.writeInt(u16, &raw, protocol, .big);
    hasher.update(&.{@intFromBool(progressive)});
    hasher.update(&raw);
    hasher.update(&semantic);
    hasher.update(&definition);
}

pub const Frame = struct {
    const magic = "AFMGV001";
    pub const header_len = magic.len + 1 + 2 + 32 + 32 + 4;
    witness: Witness,
    proof: []const u8,
    value: []const u8,

    pub fn tagged(bytes: []const u8) bool {
        return std.mem.startsWith(u8, bytes, magic);
    }

    pub fn parse(bytes: []const u8) !Frame {
        if (bytes.len < header_len or !tagged(bytes) or bytes[8] > 1) return error.InvalidMergePage;
        const len: usize = std.mem.readInt(u32, bytes[75..79], .big);
        if (len < 32 or len > max_proof_bytes or bytes.len - header_len <= len) return error.InvalidMergePage;
        const proof = bytes[header_len..][0..len];
        const frame: Frame = .{
            .witness = .{
                .progressive = bytes[8] == 1,
                .protocol = std.mem.readInt(u16, bytes[9..11], .big),
                .semantic = bytes[11..43].*,
                .definition = bytes[43..75].*,
                .checksum = proof[len - 32 ..][0..32].*,
            },
            .proof = proof,
            .value = bytes[header_len + len ..],
        };
        if (frame.witness.protocol < 17 or frame.witness.protocol > inventory.max_effect_protocol or
            std.mem.allEqual(u8, &frame.witness.semantic, 0) or std.mem.allEqual(u8, &frame.witness.definition, 0))
            return error.InvalidMergePage;
        return frame;
    }

    pub fn encode(self: Frame, a: Allocator) ![]u8 {
        if (self.proof.len > max_proof_bytes or self.proof.len < 32) return error.InvalidMergePage;
        const bytes = try a.alloc(u8, header_len + self.proof.len + self.value.len);
        @memcpy(bytes[0..8], magic);
        bytes[8] = @intFromBool(self.witness.progressive);
        std.mem.writeInt(u16, bytes[9..11], self.witness.protocol, .big);
        @memcpy(bytes[11..43], &self.witness.semantic);
        @memcpy(bytes[43..75], &self.witness.definition);
        std.mem.writeInt(u32, bytes[75..79], @intCast(self.proof.len), .big);
        @memcpy(bytes[header_len..][0..self.proof.len], self.proof);
        @memcpy(bytes[header_len + self.proof.len ..], self.value);
        return bytes;
    }

    pub fn validate(self: Frame, a: Allocator, key: []const u8, document: []const u8, source: Digest, version: u64) !void {
        var decoded = provenance.decodeBorrowed(a, self.proof) catch |err| return invalid(err);
        defer decoded.deinit();
        requireProof(a, decoded.proof, key, self.value, document, source, version) catch |err| return invalid(err);
    }
};

/// The compare-and-swap guard on an old output is historical, never a
/// second input. Reject derived, grouped and incomplete source closures.
fn requireProof(a: Allocator, proof: provenance.Proof, key: []const u8, value: []const u8, document: []const u8, source: Digest, version: u64) !void {
    if (proof.producer_kind != .index or proof.producer_scope_key.len != 0 or
        !std.mem.eql(u8, proof.producer_name, proof.producer_artifact_name) or
        proof.sources.len != 1 or proof.artifact_sources.len != 0 or proof.effects.len != 1 or
        proof.mutation_preconditions.len > 1 or proof.invocation_digest != null) return error.InvalidMergePage;
    try proof.validatePortableShape(a);
    const input = proof.sources[0];
    const effect = proof.effects[0];
    if (!input.exists or input.input_position == null or version == 0 or input.timestamp != version or
        !std.mem.eql(u8, input.document_key, document) or !std.meta.eql(input.content_digest, source) or
        effect.family != .base_vector or effect.source_index != 0 or !std.mem.eql(u8, effect.key, key) or
        effect.value_bytes != value.len or !std.meta.eql(effect.value_digest, @as(?Digest, digest(value))))
        return error.InvalidMergePage;
    if (proof.mutation_preconditions.len == 1 and !std.mem.eql(u8, proof.mutation_preconditions[0].key, key))
        return error.InvalidMergePage;
    const canonical = try keys.embeddingArtifactKeyForDocumentAlloc(a, document, proof.producer_name);
    defer a.free(canonical);
    if (!std.mem.eql(u8, canonical, key)) return error.InvalidMergePage;
    const header = try codec.decodeHeader(value);
    if (!header.flags.has_source_hash or header.flags.authored or header.flags.vector_elided or
        header.flags.seeded or header.flags.int8_payload) return error.InvalidMergePage;
    // The sparse codec does not set the dense-only text_input flag. The
    // installed document template proves text input for both representations.
    // An empty sparse posting is a valid output, distinct from absence.
    switch (header.kind) {
        .dense_embedding => if (!header.flags.text_input or header.payload_len <= 4) return error.InvalidMergePage,
        .sparse_embedding => if (header.flags.text_input) return error.InvalidMergePage,
        else => return error.InvalidMergePage,
    }
    try @import("online_vector_artifacts.zig").validatePayload(value);
    if (proof.origin == null) {
        // APF3 verifies inputDigest. Verify the original command digest too,
        // including execution revision, historical guard and exact mutation.
        var command = proof.inputCommand();
        command.mutations = &.{.{ .family = .base_vector, .source_index = 0, .key = key, .value = value }};
        if (!std.meta.eql(command.digest(), proof.publication_digest)) return error.InvalidMergePage;
    }
}

const Target = struct {
    definition: Digest,
    generation: u64,
    // Fixed width for dense outputs. Sparse postings have no fixed width.
    dims: ?u32,
    progressive: bool,

    fn check(self: Target, value: []const u8) !void {
        if (self.dims) |dims| {
            if ((codec.decodeDenseEmbeddingDims(value) catch return error.InvalidMergePage) != dims)
                return error.InvalidMergePage;
        } else if ((codec.decodeHeader(value) catch return error.InvalidMergePage).kind != .sparse_embedding)
            return error.InvalidMergePage;
    }
};

/// An explicit caller vector can satisfy a generated slot without a
/// producer. Only the pinned catalog can authorize that slot. Hash the
/// compatible definition, never the replica-local receipt or generation.
pub const Override = struct {
    name: []const u8,
    target: *const Target,
    protocol: u16,
    semantic: Digest,

    pub fn check(self: Override, value: []const u8) !void {
        try self.target.check(value);
    }

    pub fn hash(self: Override, hasher: *std.crypto.hash.Blake3) void {
        hashDefinition(hasher, self.target.progressive, self.protocol, self.semantic, self.target.definition);
    }
};

pub const Catalog = struct {
    binding: ?inventory.Binding = null,
    namespace: publication.Namespace = @splat(0),
    targets: std.StringHashMapUnmanaged(Target) = .empty,

    pub fn requireAtomic(self: Catalog) !void {
        var targets = self.targets.valueIterator();
        while (targets.next()) |target| if (target.progressive) return error.UnsupportedTimelineEffect;
    }

    // A frozen donor must be representable on this consensus path even
    // when its document sweep has not finished. A progressive definition
    // can never be certified on an atomic-only receiver. Waiting on work
    // for that producer would make an otherwise final refusal unbounded.
    fn requireDonorCut(self: Catalog, txn: anytype, authority: publication.Authority, mode: VectorPublication) !void {
        if (mode == .atomic_only) try self.requireAtomic();
        try @import("guarded_vector_merge.zig").requireCut(txn, authority, null);
    }

    fn generatedConfig(a: Allocator, entry: anytype, name: []const u8) !types.IndexConfig {
        if (entry.external or entry.managed_direct_field or entry.chunk_name != null or entry.embedding_names.len != 0 or
            !std.mem.eql(u8, name, entry.config.name) or !std.mem.eql(u8, name, entry.embedding_name orelse return error.UnsupportedTimelineEffect) or
            !try @import("catalog/index_manager.zig").onlineBaseGeneratedVectorConfig(a, entry.config, &.{}))
            return error.UnsupportedTimelineEffect;
        return entry.config;
    }

    /// Snapshot only the immutable requirements already authorized for this
    /// owner. A source still draining producer debt cannot certify a cut.
    pub fn capture(a: Allocator, manager: anytype, txn: anytype, namespace: publication.Namespace, donor: ?VectorPublication) !Catalog {
        // A cold or quarantined definition is still a live consumer. Without
        // its loaded identity, the sidecar would be classified as historical
        // and could pass the byte digest without the required local receipt.
        // This replica's missing handle cannot vote to roll back the donor.
        for (manager.status_only_index_configs) |cfg| switch (cfg.kind) {
            .dense_vector, .sparse_vector => return error.StorageOwnerAdmissionPending,
            else => {},
        };
        var required: usize = 0;
        inline for (.{ "dense_indexes", "sparse_indexes" }) |field| {
            for (@field(manager.*, field).items) |*entry| {
                if (!entry.external and !entry.managed_direct_field) required += 1;
            }
        }
        if (required == 0) return .{};
        var pinned = try manager.acquireWritePlanSnapshot();
        defer pinned.release();
        const plan = pinned.plan();
        const ordered = (try inventory.load(a, txn)) orelse return error.UnsupportedTimelineEffect;
        defer ordered.deinit();
        const binding = ordered.value.command.binding;
        if (binding.effect_protocol < 17 or !std.meta.eql(namespace, ordered.value.command.namespace))
            return error.UnsupportedTimelineEffect;
        var stage: enum { inventory, authority, obligations, producers } = .inventory;
        errdefer std.log.debug("statement vector catalog pending stage={s} donor={}", .{ @tagName(stage), donor != null });
        try inventory.requireReady(a, txn, namespace, binding);
        stage = .authority;
        const guarded = @import("guarded_vector_merge.zig");
        const authority = try guarded.authority(txn, namespace, binding);
        stage = .producers;
        var result = Catalog{ .namespace = namespace, .binding = binding };
        for (plan.generated_templates) |request| {
            const name = requests.requestEmbeddingName(request);
            const config = switch (request.kind) {
                .dense_embedding => blk: {
                    const entry = manager.denseIndex(name) orelse return error.UnsupportedTimelineEffect;
                    if (entry.leann_transient or entry.dims == 0 or request.expected_dims != entry.dims)
                        return error.UnsupportedTimelineEffect;
                    break :blk try generatedConfig(a, entry, name);
                },
                .sparse_embedding => blk: {
                    const entry = manager.sparseIndex(name) orelse return error.UnsupportedTimelineEffect;
                    if (request.expected_dims != 0) return error.UnsupportedTimelineEffect;
                    break :blk try generatedConfig(a, entry, name);
                },
                else => continue,
            };
            if (!std.mem.eql(u8, name, request.index_name) or request.reprocess_generation != 0 or
                @import("commit_requirements.zig").directEligibility(request) != .eligible)
                return error.UnsupportedTimelineEffect;
            const input = @import("artifact_producer_input.zig");
            const authorized = (input.authorizeDocument(a, txn, request, plan) catch |err| switch (err) {
                error.OnlineMergeArtifactTailsUnsupported => return error.UnsupportedTimelineEffect,
                else => return err,
            }) orelse return error.UnsupportedTimelineEffect;
            if (!std.meta.eql(authorized.authority, authority) or authorized.generation != config.coverage_generation or
                authorized.effect_protocol != binding.effect_protocol)
                return error.UnsupportedTimelineEffect;
            const slot = try result.targets.getOrPut(a, try a.dupe(u8, name));
            if (slot.found_existing) return error.UnsupportedTimelineEffect;
            slot.value_ptr.* = .{
                .definition = input.definitionDigest(request),
                .generation = authorized.generation,
                .dims = if (request.kind == .dense_embedding) request.expected_dims else null,
                .progressive = try types.indexPublicationPolicy(a, config) == .progressive,
            };
        }
        // Each distinct admitted template names its own active index. A
        // missing template in either family must fail even on a vacant cut.
        if (result.targets.count() != required) return error.UnsupportedTimelineEffect;
        if (donor) |mode| {
            stage = .obligations;
            try result.requireDonorCut(txn, authority, mode);
        }
        return result;
    }

    pub fn overrideSlot(self: Catalog, name: []const u8) !Override {
        const entry = self.targets.getEntry(name) orelse return error.UnsupportedTimelineEffect;
        const binding = self.binding orelse return error.UnsupportedTimelineEffect;
        return .{ .name = entry.key_ptr.*, .target = entry.value_ptr, .protocol = binding.effect_protocol, .semantic = binding.semantic_digest };
    }

    pub fn lookup(self: Catalog, a: Allocator, key: []const u8) !?Target {
        if (self.targets.count() == 0) return null;
        const owner = (try keys.parseEmbeddingArtifactKeyAlloc(a, key)) orelse return error.InvalidMergePage;
        defer a.free(owner.doc_key);
        defer a.free(owner.artifact_name);
        return self.targets.get(owner.artifact_name);
    }
};

pub const Cut = struct {
    namespace: publication.Namespace,
    pin: Digest,

    pub fn init(copy: anytype) Cut {
        return .{ .namespace = @import("online_source_contract.zig").namespaceBytes(copy.donor_namespace), .pin = copy.donor_copy };
    }
};

// Keep each proof lookup bounded independently of the enclosing row. In a
// write transaction the caller also holds the receiver's exclusive apply lock.
fn BoundedReader(comptime T: type) type {
    return struct {
        txn: T,
        document_prefix: []const u8,
        read_failure: ?anyerror = null,

        // The source-reference and receipt decoders can report the same
        // error as the backend. Only classify failures in their own bytes.
        fn evidenceError(self: *const @This(), err: anyerror) anyerror {
            if (self.read_failure) |failure| return failure;
            return if (err == error.ArtifactCatalogCorrupt) error.InvalidMergePage else err;
        }

        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            // readCurrentForMerge rechecks causal rows before returning
            // the decoded shape. Reject any dependency on another document
            // or a derived artifact before its body can be materialized.
            if (key.len != 0 and key[0] == keys.user_namespace and
                (key.len != self.document_prefix.len + 1 or !std.mem.startsWith(u8, key, self.document_prefix)))
                return error.InvalidMergePage;
            const value = self.txn.get(key) catch |err| {
                if (err != error.NotFound) self.read_failure = err;
                return err;
            };
            if (std.mem.startsWith(u8, key, provenance.prefix) and value.len > max_proof_bytes) return error.InvalidMergePage;
            return value;
        }
    };
}

pub const Verified = struct {
    witness: Witness,
    proof: []const u8 = &.{},
};

/// Reprocessing state belongs to the producer's namespace. An adopted
/// base vector must be reproducible without importing that mutable intent.
pub fn requireBaseGeneration(a: Allocator, reader: anytype, document: []const u8, name: []const u8) !void {
    @import("artifact_reprocess_intent.zig").requireEmbeddingGeneration(a, reader, document, name, 0) catch |err| switch (err) {
        error.EnrichmentSourceChanged => return error.UnsupportedTimelineEffect,
        else => return err,
    };
}

pub fn inspect(a: Allocator, reader: anytype, catalog: Catalog, cut: ?Cut, key: []const u8, value: []const u8, document: []const u8, source: Digest, version: u64) !?Verified {
    const target = (try catalog.lookup(a, key)) orelse return null;
    try target.check(value);
    const prefix = try keys.documentExactPrefixAlloc(a, document);
    defer a.free(prefix);
    var txn = BoundedReader(@TypeOf(reader)){ .txn = reader, .document_prefix = prefix };
    // This lookup runs entirely inside the signed copy's read transaction.
    // A mismatched artifact stamp or dependency cannot become current in
    // this image. A newer parent prefix must still invalidate the refusal.
    var owned = (provenance.readCurrentForMerge(a, &txn, key, value) catch |err| {
        if (txn.read_failure) |failure| return failure;
        return if (err == error.EnrichmentSourceChanged) error.UnsupportedTimelineEffect else err;
    }) orelse return error.UnsupportedTimelineEffect;
    defer owned.deinit();
    const proof = owned.proof;
    requireProof(a, proof, key, value, document, source, version) catch |err| return invalid(err);
    const binding = catalog.binding.?;
    if (proof.producer_generation != target.generation or !std.meta.eql(proof.namespace, catalog.namespace) or
        proof.authority_epoch != binding.epoch or !std.meta.eql(proof.catalog_digest, binding.digest))
        return error.InvalidMergePage;
    try requireBaseGeneration(a, reader, document, proof.producer_name);
    // The receipt, artifact and document indexes must all select this one
    // proof. A surviving output alone cannot authorize a cut.
    const selected = (provenance.selectedSourceBitmapAlloc(a, &txn, proof.inputCommand().planAuthority(), .{ .start = "", .end = "" }, proof) catch |err|
        return txn.evidenceError(err)) orelse return error.InvalidMergePage;
    defer a.free(selected);
    if (!std.mem.eql(u8, selected, &.{1})) return error.InvalidMergePage;
    const receipt = (publication.readReceipt(&txn, proof.inputCommand(), proof.sources[0]) catch |err|
        return txn.evidenceError(err)) orelse return error.InvalidMergePage;
    if (!std.meta.eql(receipt.publication_digest, proof.publication_digest)) return error.InvalidMergePage;
    var checksum: Digest = undefined;
    var encoded: []const u8 = &.{};
    if (cut) |expected| {
        // Adoption writes the primary and receipt in one ordered page.
        // An ordinary donor publication may legitimately lag its input.
        const applied = proof.sources[0].input_position orelse return error.InvalidMergePage;
        if (applied != .raft or applied.raft.index != receipt.sequence) return error.InvalidMergePage;
        const origin = proof.origin orelse return error.InvalidMergePage;
        if (!std.meta.eql(origin.source_pin, expected.pin) or !std.meta.eql(origin.namespace, expected.namespace) or
            !binding.compatible(origin.binding) or !std.mem.eql(u8, origin.selected_bitmap, &.{1}))
            return error.InvalidMergePage;
        checksum = origin.proof_checksum;
    } else {
        encoded = try provenance.encodeAlloc(a, proof);
        if (encoded.len > max_proof_bytes) return error.InvalidMergePage;
        checksum = encoded[encoded.len - 32 ..][0..32].*;
    }
    return .{
        .witness = .{
            .progressive = target.progressive,
            .protocol = binding.effect_protocol,
            .semantic = binding.semantic_digest,
            .definition = target.definition,
            .checksum = checksum,
        },
        .proof = encoded,
    };
}

pub const Supplied = struct {
    document: []const u8,
    name: []const u8,
};

const Pending = struct {
    donor: proof_batch.DonorIdentity,
    generation: u64,
    document: []const u8,
    source: Digest,
    version: u64,
    key: []const u8,
    value: []const u8,
};

/// Additional participant only for the ordered copy lane. The preparation
/// arena and the original envelope own all slices until the commit returns.
/// Neither a donor receipt nor its publication position is installed here.
pub const Prepared = struct {
    catalog: Catalog = .{},
    cut: ?Cut = null,
    records: std.ArrayListUnmanaged(Pending) = .empty,
    supplied: []const Supplied = &.{},
    alloc: Allocator,
    sequence: u64 = 0,

    pub fn init(self: *Prepared, a: Allocator, manager: anytype, txn: anytype, namespace: publication.Namespace, copy: anytype, index: u64) !void {
        if (index == 0) return error.InvalidMergePage;
        self.catalog = try Catalog.capture(a, manager, txn, namespace, null);
        self.cut = Cut.init(copy);
        self.sequence = index;
    }

    pub fn add(self: *Prepared, a: Allocator, row: anytype, sidecar: anytype) ![]const u8 {
        const frame = try Frame.parse(sidecar.value);
        const target = (try self.catalog.lookup(a, sidecar.key)) orelse return error.InvalidMergePage;
        try target.check(frame.value);
        const local = self.catalog.binding orelse return error.InvalidMergePage;
        const cut = self.cut orelse return error.InvalidMergePage;
        const version = (row.timestamp orelse return error.InvalidMergePage).version;
        const source = digest(row.value);
        var decoded = provenance.decodeBorrowed(a, frame.proof) catch |err| return invalid(err);
        defer decoded.deinit();
        const proof = decoded.proof;
        requireProof(a, proof, sidecar.key, frame.value, row.key, source, version) catch |err| return invalid(err);
        const donor: inventory.Binding = .{
            .epoch = proof.authority_epoch,
            .digest = proof.catalog_digest,
            .semantic_digest = frame.witness.semantic,
            .effect_protocol = frame.witness.protocol,
        };
        if (!std.meta.eql(proof.namespace, cut.namespace) or !donor.compatible(local) or
            !std.meta.eql(frame.witness.definition, target.definition) or frame.witness.progressive != target.progressive)
            return error.InvalidMergePage;
        // The names borrow canonical APF3 bytes from the command, not
        // decoded arrays owned by the short-lived proof parser.
        try self.records.append(a, .{
            .donor = .{
                .source_pin = cut.pin,
                .namespace = proof.namespace,
                .binding = donor,
                .publication_digest = proof.publication_digest,
                .input_digest = proof.input_digest,
                .proof_checksum = frame.witness.checksum,
                .record_digest = proof_batch.recordDigest(frame.witness.checksum, &.{1}),
                .producer_kind = .index,
                .producer_name = proof.producer_name,
                .producer_generation = proof.producer_generation,
                .producer_artifact_name = proof.producer_artifact_name,
                .producer_scope_key = "",
                .version = proof.version,
                .execution_identity = proof.execution_identity,
                .selected_bitmap = &.{1},
            },
            .generation = target.generation,
            .document = row.key,
            .source = source,
            .version = version,
            .key = sidecar.key,
            .value = frame.value,
        });
        return frame.value;
    }

    pub fn participant(self: *Prepared) hooks.Participant {
        return .{ .ptr = self, .reset = reset, .observe = observe, .stage = stage };
    }

    fn reset(_: *anyopaque) void {}
    fn observe(_: *anyopaque, _: []const u8, _: ?[]const u8) void {}

    fn stage(ptr: *anyopaque, view: hooks.View, encoded: []const u8) !void {
        const self: *Prepared = @ptrCast(@alignCast(ptr));
        const binding = self.catalog.binding orelse return error.InvalidMergePage;
        const namespace = self.catalog.namespace;
        const position = try publication.Position.decode(encoded);
        try position.requireNamespace(publication.namespaceFromBytes(namespace));
        if (position != .raft or position.raft.index != self.sequence) return error.InvalidMergePage;
        try inventory.requireReady(self.alloc, view, namespace, binding);
        _ = try @import("guarded_vector_merge.zig").authority(view, namespace, binding);
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        // The authored participant issues the new receipt. A follower
        // must also fence local reprocessing even on an override-only page.
        for (self.supplied) |slot| {
            _ = arena.reset(.retain_capacity);
            try requireBaseGeneration(arena.allocator(), view, slot.document, slot.name);
        }
        for (self.records.items) |record| {
            _ = arena.reset(.retain_capacity);
            const a = arena.allocator();
            try requireBaseGeneration(a, view, record.document, record.donor.producer_name);
            const source = try publication.capturePrimarySource(a, view, namespace, record.document);
            if (!std.meta.eql(source.input_position, @as(?publication.Position, position)) or
                source.timestamp != record.version or !std.meta.eql(source.content_digest, record.source))
                return error.EnrichmentSourceChanged;
            // A receiver may externalize even an inline donor. Compare the
            // key-bound reference, never a locator or provider-owned pointer.
            const actual = try view.get(record.key);
            if (payload.isReference(actual)) {
                const expected = (try payload.Reference.forArtifact(record.key, record.value)).encode();
                if (!std.mem.eql(u8, actual, &expected)) return error.EnrichmentSourceChanged;
            } else if (!std.mem.eql(u8, actual, record.value)) return error.EnrichmentSourceChanged;
            const effect: provenance.Effect = .{
                .family = .base_vector,
                .key = record.key,
                .source_index = 0,
                .value_digest = digest(record.value),
                .value_bytes = record.value.len,
            };
            const candidate = proof_batch.ReceiverCandidate{
                .arena = .init(a),
                .graph_rebinding = false,
                .donor = record.donor,
                .receiver = .{ .namespace = namespace, .binding = binding },
                .receiver_producer_generation = record.generation,
                .sources = &.{source},
                .artifact_sources = &.{},
                .effects = &.{.{ .effect = effect, .input_position = position }},
            };
            var adopted = try proof_batch.buildAdoptedProofAlloc(a, &candidate);
            defer adopted.deinit(a);
            var refs = try provenance.prepareAdoptedDocumentReferences(a, adopted.proof);
            defer refs.deinit();
            // stageAdoptedIndexed verifies the stamped local output revision
            // before installing the new receipt and proof. Coverage and all
            // index replay remain fenced until the successor expands bounds.
            try provenance.stageAdoptedIndexed(view, adopted.proof, adopted.encoded, &.{position}, position, &refs, self.sequence);
        }
    }
};

test "db ordered timeline merge reissues generated proofs at the local commit and rejects incomplete evidence" {
    try exerciseGeneratedReissue(false);
}

test "db ordered timeline merge authenticates sparse generated outputs and the replacement receipt" {
    try exerciseGeneratedReissue(true);
}

fn exerciseGeneratedReissue(sparse_model: bool) !void {
    const testing = std.testing;
    const contract = @import("merge_contract.zig");
    const Store = struct {
        a: Allocator,
        values: std.StringHashMapUnmanaged([]const u8) = .empty,
        fault_key: ?[]const u8 = null,
        fault: anyerror = error.StorageReadTemporarilyUnavailable,

        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            if (self.fault_key) |blocked| if (std.mem.eql(u8, blocked, key)) return self.fault;
            return self.values.get(key) orelse error.NotFound;
        }

        pub fn put(self: *@This(), key: []const u8, value: []const u8) anyerror!void {
            try self.values.put(self.a, try self.a.dupe(u8, key), try self.a.dupe(u8, value));
        }

        pub fn delete(self: *@This(), key: []const u8) anyerror!void {
            _ = self.values.remove(key);
        }
    };
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const catalogs: inventory.Catalogs = .{};
    const binding = inventory.Binding{
        .epoch = 1,
        .digest = catalogs.digest(),
        .semantic_digest = try catalogs.semanticDigest(a),
        .effect_protocol = 17,
    };
    const receiver: publication.Namespace = @splat(2);
    const document = "doc";
    const json = "{\"body\":\"example\"}";
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(a, document, "model");
    const value = if (sparse_model)
        try codec.encodeSparseEmbeddingAlloc(a, 123, &.{ 5, 23 }, &.{ 1, 2 })
    else
        try codec.encodeProducedDenseEmbeddingAlloc(a, 123, true, &.{ 1, 2 });
    var command = publication.Command{
        .namespace = @splat(1),
        .authority_epoch = 1,
        .catalog_digest = @splat(3),
        .producer_name = "model",
        .producer_generation = 9,
        .producer_artifact_name = "model",
        .execution_identity = @as(Digest, @splat(8)),
        .sources = &.{.{
            .document_key = document,
            .content_digest = digest(json),
            .timestamp = 7,
            .input_position = .{ .raft = .{ .term = 1, .index = 4 } },
        }},
        .mutation_preconditions = &.{.{ .key = key, .source_index = 0, .input_position = null, .content_digest = null }},
        .mutations = &.{.{ .family = .base_vector, .key = key, .value = value, .source_index = 0 }},
        .publication_digest = @splat(0),
    };
    command.publication_digest = command.digest();
    var donor = try provenance.fromPreparedCommand(a, command);
    defer donor.deinit();
    const proof = try provenance.encodeAlloc(a, donor.proof);
    const witness = Witness{
        .definition = @splat(7),
        .progressive = true,
        .semantic = binding.semantic_digest,
        .protocol = binding.effect_protocol,
        .checksum = proof[proof.len - 32 ..][0..32].*,
    };
    const raw = try (Frame{ .witness = witness, .proof = proof, .value = value }).encode(a);
    const row = contract.TimelineDocument{
        .key = document,
        .value = json,
        .timestamp = contract.TimelineTimestamp.init(7, 10),
        .vectors = &.{.{ .key = key, .value = raw }},
    };
    try row.validateVectors(a);
    try testing.expect(try row.vectors[0].progressive());
    var bad = row;
    bad.timestamp = null;
    try testing.expectError(error.InvalidMergePage, bad.validateVectors(a));
    bad.timestamp = contract.TimelineTimestamp.init(8, 10);
    try testing.expectError(error.InvalidMergePage, bad.validateVectors(a));
    bad = row;
    bad.value = "{}";
    try testing.expectError(error.InvalidMergePage, bad.validateVectors(a));
    for ([_]usize{ 8, Frame.header_len + 10, raw.len - 1 }) |i| {
        raw[i] ^= 2;
        try testing.expectError(error.InvalidMergePage, row.validateVectors(a));
        raw[i] ^= 2;
    }

    var prepared = Prepared{
        .alloc = a,
        .catalog = .{ .namespace = receiver, .binding = binding },
        .sequence = 11,
        .cut = .{ .namespace = command.namespace, .pin = @splat(9) },
    };
    // A valid frame cannot substitute a different physical representation
    // even when its name and all producer identities match.
    try prepared.catalog.targets.put(a, "model", .{
        .definition = witness.definition,
        .generation = 22,
        .dims = if (sparse_model) 2 else null,
        .progressive = true,
    });
    try testing.expectError(error.InvalidMergePage, prepared.add(a, row, row.vectors[0]));
    try testing.expectEqual(@as(usize, 0), prepared.records.items.len);
    prepared.catalog.targets.getPtr("model").?.dims = if (sparse_model) null else 2;
    {
        const obligations = @import("artifact_producer_obligations.zig");
        const validation = @import("artifact_producer_validation.zig");
        const active: publication.Authority = .{ .namespace = receiver, .epoch = binding.epoch, .catalog_digest = binding.digest };
        var probe = Store{ .a = a };
        try obligations.begin(a, &probe, active);
        try validation.begin(a, &probe, active);
        // Incompatibility is final. A compatible donor still needs both
        // independent proofs, even when it has no materialized output.
        try testing.expectError(error.UnsupportedTimelineEffect, prepared.catalog.requireDonorCut(&probe, active, .atomic_only));
        try testing.expectError(error.ArtifactCatalogDrift, prepared.catalog.requireDonorCut(&probe, active, .progressive));
        prepared.catalog.targets.getPtr("model").?.progressive = false;
        try testing.expectError(error.ArtifactCatalogDrift, prepared.catalog.requireDonorCut(&probe, active, .atomic_only));
        try obligations.advanceBaseline(a, &probe, active, "", "", true);
        try testing.expectError(error.ArtifactCatalogDrift, prepared.catalog.requireDonorCut(&probe, active, .atomic_only));
        try validation.advance(a, &probe, active, (try validation.load(&probe)).?, "", true);
        try prepared.catalog.requireDonorCut(&probe, active, .atomic_only);
        prepared.catalog.targets.getPtr("model").?.progressive = true;
        try prepared.catalog.requireDonorCut(&probe, active, .progressive);
    }
    // Producer definition, publication policy and the donor's catalog
    // semantics come from the authorized catalog, never the row.
    for ([_]usize{ 8, 11, 43 }) |i| {
        raw[i] ^= 1;
        try testing.expectError(error.InvalidMergePage, prepared.add(a, row, row.vectors[0]));
        raw[i] ^= 1;
    }
    try testing.expectEqualSlices(u8, value, try prepared.add(a, row, row.vectors[0]));
    var store = Store{ .a = a };
    const view = hooks.View.from(&store);
    const ordered = inventory.Ordered{
        .command = .{ .namespace = receiver, .previous = null, .binding = binding, .catalogs = catalogs },
        .applied_index = 4,
    };
    try store.put(inventory.ordered_key, try std.json.Stringify.valueAlloc(a, ordered, .{}));
    const position: publication.Position = .{ .raft = .{ .term = 3, .index = 11 } };
    const encoded = try position.encode();
    try store.put(try keys.documentKeyAlloc(a, document), json);
    try store.put(try keys.ttlKeyAlloc(a, document), try @import("../ttl.zig").encodeTimestampAlloc(a, 7, 10));
    try store.put(&publication.inputRevisionKey(receiver, document), &encoded);
    try store.put(key, value);
    const participant = prepared.participant();
    const foreign_page = try (publication.Position{ .raft = .{ .term = 3, .index = 12 } }).encode();
    try testing.expectError(error.InvalidMergePage, participant.stage(participant.ptr, view, &foreign_page));
    try testing.expectError(error.ArtifactCatalogDrift, participant.stage(participant.ptr, view, &encoded));
    try publication.stageAuthority(&store, .{
        .mode = .activate,
        .namespace = receiver,
        .authority_epoch = binding.epoch,
        .catalog_digest = binding.digest,
        .producer_name = "",
        .producer_generation = 0,
        .sources = &.{},
        .mutations = &.{},
        .publication_digest = @splat(0),
    });
    try testing.expectError(error.EnrichmentSourceChanged, participant.stage(participant.ptr, view, &encoded));
    try store.put(&publication.artifactRevisionKey(receiver, key), &encoded);
    try participant.stage(participant.ptr, view, &encoded);
    var adopted = (try provenance.readCurrentForArtifact(a, &store, key, value)).?;
    defer adopted.deinit();
    try testing.expectEqualDeep(receiver, adopted.proof.namespace);
    try testing.expectEqual(@as(u64, 22), adopted.proof.producer_generation);
    try testing.expectEqualDeep(command.execution_identity, adopted.proof.execution_identity);
    try testing.expectEqualDeep(position, adopted.proof.sources[0].input_position.?);
    try testing.expectEqualDeep(witness.checksum, adopted.proof.origin.?.proof_checksum);
    const verified = (try inspect(a, &store, prepared.catalog, prepared.cut, key, value, document, digest(json), 7)).?;
    try testing.expectEqualDeep(witness, verified.witness);
    // A well-formed receipt with the same publication digest still cannot
    // attest adoption at a different page index.
    {
        const accepted = adopted.proof.inputCommand();
        var owners = std.StaticBitSet(publication.max_source_documents).empty;
        owners.set(0);
        try publication.stageSelectedReceipts(&store, accepted, adopted.proof.input_digest, owners, prepared.sequence + 1);
        const later = (try publication.readReceipt(&store, accepted, adopted.proof.sources[0])).?;
        try testing.expectEqualDeep(adopted.proof.publication_digest, later.publication_digest);
        try testing.expectError(error.InvalidMergePage, inspect(a, &store, prepared.catalog, prepared.cut, key, value, document, digest(json), 7));
        try publication.stageSelectedReceipts(&store, accepted, adopted.proof.input_digest, owners, prepared.sequence);
    }
    // Bind rejection to evidence inside the pinned image, even when a valid
    // postimage and authority survive. Mutate one record at a time.
    {
        const apf = provenance.key(receiver, adopted.proof.publication_digest);
        const receipt = publication.receiptKey(adopted.proof.inputCommand(), adopted.proof.sources[0]);
        var refs = try provenance.prepareAdoptedDocumentReferences(a, adopted.proof);
        defer refs.deinit();
        for ([_][]const u8{ &apf, refs.entries[0].key, &receipt }) |evidence| {
            const saved = try store.get(evidence);
            try store.delete(evidence);
            try testing.expectError(error.InvalidMergePage, inspect(a, &store, prepared.catalog, null, key, value, document, digest(json), 7));
            try store.put(evidence, "truncated");
            try testing.expectError(error.InvalidMergePage, inspect(a, &store, prepared.catalog, prepared.cut, key, value, document, digest(json), 7));
            try store.put(evidence, saved);
            store.fault_key = evidence;
            store.fault = error.StorageReadTemporarilyUnavailable;
            try testing.expectError(store.fault, inspect(a, &store, prepared.catalog, null, key, value, document, digest(json), 7));
            store.fault = error.ArtifactCatalogCorrupt;
            try testing.expectError(store.fault, inspect(a, &store, prepared.catalog, null, key, value, document, digest(json), 7));
            store.fault_key = null;
        }
        const authority = try store.get(publication.authority_key);
        try store.put(publication.authority_key, "truncated");
        try testing.expectError(error.ArtifactCatalogCorrupt, inspect(a, &store, prepared.catalog, null, key, value, document, digest(json), 7));
        try store.put(publication.authority_key, authority);
    }
    var stale = prepared.catalog;
    stale.binding.?.epoch += 1;
    try testing.expectError(error.InvalidMergePage, inspect(a, &store, stale, prepared.cut, key, value, document, digest(json), 7));
    prepared.catalog.targets.getPtr("model").?.generation += 1;
    try testing.expectError(error.InvalidMergePage, inspect(a, &store, prepared.catalog, prepared.cut, key, value, document, digest(json), 7));
    prepared.catalog.targets.getPtr("model").?.generation -= 1;
    // Both the source and receiver inspect an immutable prefix. The same
    // discrepancy during an in-flight apply is still an ordinary conflict.
    const moved_stamp = try (publication.Position{ .raft = .{ .term = 3, .index = 12 } }).encode();
    inline for (.{ publication.artifactRevisionKey(receiver, key), publication.inputRevisionKey(receiver, document) }) |stamp| {
        try store.put(&stamp, &moved_stamp);
        try testing.expectError(error.UnsupportedTimelineEffect, inspect(a, &store, prepared.catalog, null, key, value, document, digest(json), 7));
        try testing.expectError(error.UnsupportedTimelineEffect, inspect(a, &store, prepared.catalog, prepared.cut, key, value, document, digest(json), 7));
        try store.put(&stamp, &encoded);
    }
    var other = prepared.cut.?;
    other.pin[0] ^= 1;
    try testing.expectError(error.InvalidMergePage, inspect(a, &store, prepared.catalog, other, key, value, document, digest(json), 7));
    var copied = contract.CopyHasher.init();
    copied.update(row);
    var installed = contract.CopyHasher.init();
    installed.document(document, json);
    installed.timestamp(row.timestamp);
    installed.generated(key, value, verified.witness);
    try testing.expectEqualDeep(copied.final(7), installed.final(7));
    // The primary has three adjacent records. Only the generated one
    // acquires a witness. Neither authored sibling is a producer input.
    {
        const dense: contract.TimelineVector = .{
            .key = try keys.embeddingArtifactKeyForDocumentAlloc(a, document, "dense"),
            .value = try codec.encodeAuthoredDenseEmbeddingAlloc(a, &.{ 4, 5 }),
        };
        const sparse: contract.TimelineVector = .{
            .key = try keys.embeddingArtifactKeyForDocumentAlloc(a, document, "sparse"),
            .value = try codec.encodeAuthoredSparseEmbeddingAlloc(a, &.{ 7, 1, 7 }, &.{ 1, 3, 2 }),
        };
        var mixed = row;
        mixed.vectors = &.{ dense, row.vectors[0], sparse };
        try mixed.validateVectors(a);
        var authored: contract.TimelineVectorCatalog = .{};
        try authored.targets.put(a, "dense", .{ .dense = 2 });
        try authored.targets.put(a, "model", .guarded);
        try authored.targets.put(a, "sparse", .sparse);
        for ([_]contract.TimelineVector{ dense, sparse }) |sidecar| {
            const direct = (try authored.authored(a, sidecar)) orelse return error.TestExpectedAuthoredVector;
            try testing.expect(direct.supplied == null);
            try testing.expect(!try sidecar.progressive());
            try testing.expect(try inspect(a, &store, prepared.catalog, prepared.cut, sidecar.key, sidecar.value, document, digest(json), 7) == null);
        }
        try testing.expectError(error.UnsupportedTimelineEffect, authored.authored(a, .{ .key = key, .value = dense.value }));
        try testing.expectError(error.InvalidMergePage, authored.authored(a, .{ .key = sparse.key, .value = dense.value }));
        var page = contract.CopyHasher.init();
        page.update(mixed);
        var scan = contract.CopyHasher.init();
        scan.document(document, json);
        scan.timestamp(row.timestamp);
        scan.vector(dense);
        scan.generated(key, value, verified.witness);
        scan.vector(sparse);
        try testing.expectEqualDeep(page.final(7), scan.final(7));
        mixed.vectors = &.{ dense, row.vectors[0], row.vectors[0], sparse };
        try testing.expectError(error.InvalidMergePage, mixed.validateVectors(a));
    }

    // An abandoned receiver can still have its hidden proof. An edit to
    // a non-model field changes the donor cut, even when the output bytes
    // are unchanged. A new adoption must supersede both old references.
    const edited = "{\"body\":\"example\",\"revision\":2}";
    var changed = command;
    changed.sources = &.{.{
        .document_key = document,
        .content_digest = digest(edited),
        .timestamp = 8,
        .input_position = .{ .raft = .{ .term = 2, .index = 10 } },
    }};
    changed.mutation_preconditions = &.{.{
        .key = key,
        .source_index = 0,
        .input_position = .{ .raft = .{ .term = 1, .index = 5 } },
        .content_digest = digest(value),
    }};
    changed.publication_digest = changed.digest();
    var next = try provenance.fromPreparedCommand(a, changed);
    defer next.deinit();
    const next_proof = try provenance.encodeAlloc(a, next.proof);
    var next_witness = witness;
    next_witness.checksum = next_proof[next_proof.len - 32 ..][0..32].*;
    const next_raw = try (Frame{ .witness = next_witness, .proof = next_proof, .value = value }).encode(a);
    var replacement = row;
    replacement.value = edited;
    replacement.timestamp = contract.TimelineTimestamp.init(8, 20);
    try testing.expectError(error.InvalidMergePage, replacement.validateVectors(a));
    replacement.vectors = &.{.{ .key = key, .value = next_raw }};
    try replacement.validateVectors(a);
    var retry: Prepared = .{ .alloc = a, .catalog = prepared.catalog, .sequence = 15, .cut = other };
    try testing.expectError(error.InvalidMergePage, retry.add(a, replacement, row.vectors[0]));
    try testing.expectEqualSlices(u8, value, try retry.add(a, replacement, replacement.vectors[0]));
    const retry_position: publication.Position = .{ .raft = .{ .term = 4, .index = 15 } };
    const retry_encoded = try retry_position.encode();
    try store.put(try keys.documentKeyAlloc(a, document), edited);
    try store.put(try keys.ttlKeyAlloc(a, document), try @import("../ttl.zig").encodeTimestampAlloc(a, 8, 20));
    try store.put(&publication.inputRevisionKey(receiver, document), &retry_encoded);
    const retry_participant = retry.participant();
    // An unchanged payload with the old revision is not the new afterimage.
    try testing.expectError(error.EnrichmentSourceChanged, retry_participant.stage(retry_participant.ptr, view, &retry_encoded));
    try store.put(&publication.artifactRevisionKey(receiver, key), &retry_encoded);
    try retry_participant.stage(retry_participant.ptr, view, &retry_encoded);
    try retry_participant.stage(retry_participant.ptr, view, &retry_encoded);
    try testing.expectError(error.NotFound, store.get(&provenance.key(receiver, adopted.proof.publication_digest)));
    const latest = (try inspect(a, &store, retry.catalog, retry.cut, key, value, document, digest(edited), 8)).?;
    try testing.expectEqualDeep(next_witness, latest.witness);
    try testing.expectError(error.InvalidMergePage, inspect(a, &store, retry.catalog, prepared.cut, key, value, document, digest(edited), 8));
    try store.delete(&provenance.referenceKey(adopted.proof.inputCommand(), adopted.proof.sources[0]));
    try testing.expectError(error.InvalidMergePage, inspect(a, &store, retry.catalog, retry.cut, key, value, document, digest(edited), 8));
}
