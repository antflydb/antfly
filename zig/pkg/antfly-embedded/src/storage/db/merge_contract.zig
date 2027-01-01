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

//! Durable receiver-side range-merge state shared by the direct coordinator
//! and data-Raft apply. Keeping one codec is required for leader failover: a
//! follower that applies a replicated checkpoint must be observable by the
//! ordinary MergeCoordinator after promotion.

const std = @import("std");
const db_types = @import("types.zig");
const doc_identity = @import("doc_identity_namespace.zig");
const generated_vectors = @import("timeline_vector_proof.zig");

/// Hash the full frozen donor interval in logical key order. Lengths make
/// the proof independent of page boundaries, including an empty interval.
pub const CopyHasher = struct {
    hash: std.crypto.hash.Blake3,
    max_version: u64 = 0,

    pub fn init() CopyHasher {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/merge-rows/v2");
        return .{ .hash = hash };
    }

    /// Rows containing overrides must use supplied() with the pinned
    /// catalog. Raw bytes alone never authorize a generated consumer.
    pub fn update(self: *CopyHasher, row: TimelineDocument) void {
        self.document(row.key, row.value);
        self.timestamp(row.timestamp);
        for (row.vectors) |sidecar| self.vector(sidecar);
    }

    /// An impossible next document length separates every sidecar from
    /// primary bytes. Vector-free images keep their existing v2 digest.
    pub fn vector(self: *CopyHasher, sidecar: TimelineVector) void {
        if (sidecar.isGraph()) {
            self.hash.update(&(@as([8]u8, @splat(0xfb))));
            return self.document(sidecar.key, sidecar.value);
        }
        if (generated_vectors.Frame.tagged(sidecar.value)) {
            const frame = generated_vectors.Frame.parse(sidecar.value) catch {
                // Invalid frames have a separate, impossible record prefix.
                // Every ingress rejects them before any mutation or receipt.
                self.hash.update(&(@as([8]u8, @splat(0xfd))));
                return;
            };
            return self.generated(sidecar.key, frame.value, frame.witness);
        }
        self.hash.update(&(@as([8]u8, @splat(0xff))));
        self.document(sidecar.key, sidecar.value);
    }

    /// Same authored bytes, different consumer. A receiver with a retired,
    /// external or incompatible generated index cannot match the sealed cut.
    pub fn supplied(self: *CopyHasher, sidecar: TimelineVector, slot: generated_vectors.Override) void {
        self.hash.update(&(@as([8]u8, @splat(0xfc))));
        self.document(sidecar.key, sidecar.value);
        slot.hash(&self.hash);
    }

    pub fn generated(self: *CopyHasher, key: []const u8, value: []const u8, witness: generated_vectors.Witness) void {
        self.hash.update(&(@as([8]u8, @splat(0xfe))));
        self.document(key, value);
        witness.hash(&self.hash);
    }

    /// The native verifier consumes adjacent records in physical order.
    /// External vectors are resolved from this same pinned transaction.
    pub fn document(self: *CopyHasher, key: []const u8, value: []const u8) void {
        for ([_][]const u8{ key, value }) |bytes| {
            var length: [8]u8 = undefined;
            std.mem.writeInt(u64, &length, bytes.len, .big);
            self.hash.update(&length);
            self.hash.update(bytes);
        }
    }

    pub fn timestamp(self: *CopyHasher, value: ?TimelineTimestamp) void {
        self.hash.update(&.{@intFromBool(value != null)});
        if (value) |at| {
            self.max_version = @max(self.max_version, at.version);
            var version: [8]u8 = undefined;
            std.mem.writeInt(u64, &version, at.version, .big);
            self.hash.update(&version);
            self.hash.update(&at.source);
        }
    }

    pub fn final(self: *CopyHasher, version_floor: u64) [32]u8 {
        var floor: [8]u8 = undefined;
        std.mem.writeInt(u64, &floor, version_floor, .big);
        self.hash.update(&floor);
        var digest: [32]u8 = undefined;
        self.hash.final(&digest);
        return digest;
    }
};

pub const Phase = enum(u8) {
    none = 0,
    accepting = 1,
    finalized = 2,
    rolling_back = 3,
    rolled_back = 4,
};

pub const State = struct {
    transition_id: u64 = 0,
    donor_group_id: u64,
    receiver_group_id: u64,
    phase: Phase,
    receiver_base_range: db_types.ByteRange,
    /// The exact range accepted by this transition. Older records did not
    /// carry it; the next checkpoint binds those records before advancing.
    merged_range: ?db_types.ByteRange = null,
    allow_doc_identity_reassignment: bool = false,
    receiver_identity_reassignment_namespace: ?doc_identity.Namespace = null,
    bootstrap_complete: bool = false,
    bootstrap_applied_index: u64 = 0,
    copy_attempt: db_types.MergeCopyAttempt = .{},
    /// Donor retirement and receiver admission release have both been proven.
    cutover_qualified: bool = false,
    /// Terminal identities remain fenced even after another merge takes over.
    retired_transition_ids: []const u64 = &.{},

    pub fn deinit(self: *State, alloc: std.mem.Allocator) void {
        alloc.free(self.retired_transition_ids);
        alloc.free(@constCast(self.receiver_base_range.start));
        alloc.free(@constCast(self.receiver_base_range.end));
        if (self.merged_range) |merged| {
            alloc.free(@constCast(merged.start));
            alloc.free(@constCast(merged.end));
        }
        self.* = undefined;
    }
};

/// Signed TTL source instants use all 128 bits on the internal wire.
/// Absence is separate from a stored zero or a pre-epoch timestamp.
pub const TimelineTimestamp = struct {
    version: u64,
    source: [16]u8,

    pub fn init(version: u64, instant: i128) TimelineTimestamp {
        var result: TimelineTimestamp = .{ .version = version, .source = undefined };
        std.mem.writeInt(i128, &result.source, instant, .little);
        return result;
    }

    pub fn sourceNs(self: TimelineTimestamp) i128 {
        return std.mem.readInt(i128, &self.source, .little);
    }
};

/// Capability of the replication path for generated base vectors. Authored
/// direct vectors carry no generation and do not require producer support.
pub const VectorPublication = enum { atomic_only, progressive };

pub const TimelinePage = struct {
    rows: []const TimelineDocument,
    /// Covers deleted documents too. Present on the terminal empty page.
    version_floor: u64,
};

/// Canonical base-document sidecar. References, coverage and local
/// acceptance records are never portable. Only exact vector bytes are.
pub const TimelineVector = struct {
    key: []const u8,
    value: []const u8,

    pub fn deinit(self: TimelineVector, a: std.mem.Allocator) void {
        a.free(self.key);
        a.free(self.value);
    }

    pub fn jsonStringify(self: TimelineVector, writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("relational/integrity/json.zig").writeCompact(self, writer);
    }

    /// The host applies its backend policy after full row validation.
    pub fn isGraph(self: TimelineVector) bool {
        return @import("online_graph_artifacts.zig").isKey(self.key);
    }

    pub fn progressive(self: TimelineVector) !bool {
        if (self.isGraph()) return false;
        if (generated_vectors.Frame.tagged(self.value))
            return (try generated_vectors.Frame.parse(self.value)).witness.progressive;
        _ = @import("enrichment/artifact_codec.zig").decodeHeader(self.value) catch return error.InvalidMergePage;
        return false;
    }

    pub fn validate(self: TimelineVector, a: std.mem.Allocator, document: []const u8) !void {
        const keys = @import("../internal_keys.zig");
        const privacy = @import("../../privacy/document.zig");
        const codec = @import("enrichment/artifact_codec.zig");
        if (self.key.len +| self.value.len > TimelineDocument.max_row_bytes) return error.InvalidMergePage;
        if (self.isGraph()) {
            return @import("online_graph_artifacts.zig").Timeline.validateDocument(a, document, self.key, self.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMergePage,
            };
        }
        const owner = (try keys.parseEmbeddingArtifactKeyAlloc(a, self.key)) orelse return error.InvalidMergePage;
        defer a.free(owner.doc_key);
        defer a.free(owner.artifact_name);
        if (!std.mem.eql(u8, document, owner.doc_key) or owner.artifact_name.len == 0 or
            privacy.isManagedArtifactName(owner.artifact_name) or privacy.consumerPolicyVersion(owner.artifact_name) != null)
            return error.InvalidMergePage;
        const canonical = try keys.embeddingArtifactKeyForDocumentAlloc(a, document, owner.artifact_name);
        defer a.free(canonical);
        if (!std.mem.eql(u8, canonical, self.key)) return error.InvalidMergePage;
        const raw = if (generated_vectors.Frame.tagged(self.value)) (try generated_vectors.Frame.parse(self.value)).value else self.value;
        const header = codec.decodeHeader(raw) catch return error.InvalidMergePage;
        if (header.flags.vector_elided or header.flags.int8_payload or header.flags.seeded or
            (!header.flags.has_source_hash and (header.flags.text_input or header.source_hash != 0)) or
            (header.kind == .dense_embedding and header.payload_len <= 4)) return error.InvalidMergePage;
        try @import("online_vector_artifacts.zig").validatePayload(raw);
    }
};

/// Capture ownership under the catalog fence. Never borrow the mutable
/// index manager while walking a pinned read snapshot. The operation arena
/// holds only names and the fields needed to classify source artifacts.
pub const TimelineVectorCatalog = struct {
    const Target = union(enum) { guarded, dense: u32, sparse, generated: generated_vectors.Override };
    const Authored = struct { supplied: ?generated_vectors.Override = null };
    targets: std.StringHashMapUnmanaged(Target) = .empty,

    /// The validated generated catalog lives in the same operation arena.
    pub fn capture(a: std.mem.Allocator, manager: anytype, generated: generated_vectors.Catalog) !TimelineVectorCatalog {
        var result = TimelineVectorCatalog{};
        inline for (.{ "dense_indexes", "sparse_indexes" }, 0..) |field, i| {
            for (@field(manager.*, field).items) |entry| {
                const target: Target = if (!entry.external and !entry.managed_direct_field)
                    .{ .generated = try generated.overrideSlot(entry.config.name) }
                else if (i == 0)
                    .{ .dense = entry.dims }
                else
                    .sparse;
                try result.targets.put(a, try a.dupe(u8, entry.config.name), target);
            }
        }
        // The inline generator also installs its own named enrichment.
        // Keep only that verified slot. A standalone producer, a producer
        // colliding with a direct field, and all aliases remain guarded.
        for (manager.enrichments.items) |entry| {
            if (entry.kind != .embedding) continue;
            if (result.targets.get(entry.name)) |target| if (target == .generated) continue;
            try result.targets.put(a, try a.dupe(u8, entry.name), .guarded);
        }
        inline for (.{ "dense_indexes", "sparse_indexes" }) |field| {
            for (@field(manager.*, field).items) |entry| {
                if (entry.embedding_name) |name| if (!std.mem.eql(u8, entry.config.name, name))
                    try result.targets.put(a, try a.dupe(u8, name), .guarded);
                for (entry.embedding_names) |name|
                    try result.targets.put(a, try a.dupe(u8, name), .guarded);
            }
        }
        return result;
    }

    /// Historical keys have no live consumer. Preserve their bytes without
    /// fabricating a receipt. Every active authored value must be reattached.
    pub fn authored(self: TimelineVectorCatalog, a: std.mem.Allocator, sidecar: TimelineVector) !?Authored {
        const owner = (try @import("../internal_keys.zig").parseEmbeddingArtifactKeyAlloc(a, sidecar.key)) orelse return error.InvalidMergePage;
        defer a.free(owner.doc_key);
        defer a.free(owner.artifact_name);
        const target = self.targets.get(owner.artifact_name) orelse return null;
        const codec = @import("enrichment/artifact_codec.zig");
        const header = codec.decodeHeader(sidecar.value) catch return error.InvalidMergePage;
        if (!header.flags.authored) return error.UnsupportedTimelineEffect;
        switch (target) {
            .guarded => return error.UnsupportedTimelineEffect,
            .generated => |slot| {
                try slot.check(sidecar.value);
                return .{ .supplied = slot };
            },
            .dense => |dims| if (header.kind != .dense_embedding or
                (codec.decodeDenseEmbeddingDims(sidecar.value) catch return error.InvalidMergePage) != dims) return error.InvalidMergePage,
            .sparse => if (header.kind != .sparse_embedding) return error.InvalidMergePage,
        }
        return .{};
    }
};

/// Exact primary afterimage without mapper or projection fields.
pub const TimelineDocument = struct {
    key: []const u8,
    value: []const u8,
    timestamp: ?TimelineTimestamp,
    vectors: []const TimelineVector = &.{},

    pub const max_vectors = @import("split_embeddings.zig").max_vectors;

    /// For owned page rows only. Decoded command rows borrow the command.
    pub fn deinit(self: TimelineDocument, a: std.mem.Allocator) void {
        a.free(self.key);
        a.free(self.value);
        for (self.vectors) |sidecar| sidecar.deinit(a);
        a.free(self.vectors);
    }

    pub fn nativeJsonSkipField(self: TimelineDocument, comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "vectors") and self.vectors.len == 0;
    }

    pub fn jsonStringify(self: TimelineDocument, writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("relational/integrity/json.zig").writeCompact(self, writer);
    }

    pub fn transferSize(self: TimelineDocument) usize {
        var bytes = size(self.key, self.value);
        for (self.vectors) |sidecar| bytes +|= 8 +| sidecar.key.len +| sidecar.value.len;
        return bytes;
    }

    pub fn validateVectors(self: TimelineDocument, a: std.mem.Allocator) !void {
        if (self.vectors.len > max_vectors or self.transferSize() > max_row_bytes) return error.InvalidMergePage;
        var source: ?[32]u8 = null;
        for (self.vectors, 0..) |sidecar, i| {
            if (i != 0 and !std.mem.lessThan(u8, self.vectors[i - 1].key, sidecar.key)) return error.InvalidMergePage;
            try sidecar.validate(a, self.key);
            if (sidecar.isGraph()) continue;
            if (generated_vectors.Frame.tagged(sidecar.value)) {
                const frame = try generated_vectors.Frame.parse(sidecar.value);
                const version = (self.timestamp orelse return error.InvalidMergePage).version;
                if (source == null) source = @import("split_embeddings.zig").Source.init(self.key, self.value).digest;
                try frame.validate(a, sidecar.key, self.key, source.?, version);
            }
        }
    }

    /// Transfer keys are logical document IDs. The mutation pipeline treats
    /// the user namespace as already encoded, including physical primary keys
    /// that are intentionally excluded from isControlRecordKey.
    pub fn validKey(key: []const u8) bool {
        const keys = @import("../internal_keys.zig");
        return key.len != 0 and key.len <= max_cursor_bytes and !keys.isInternalUserKey(key) and
            !keys.isMutationMetadataKey(key) and !keys.isControlRecordKey(key);
    }

    pub fn size(key: []const u8, value: []const u8) usize {
        // Two length words, the largest optional timestamp and AMP2's
        // vector count are reserved before consuming adjacent records.
        return key.len +| value.len +| 8 +| 25 +| 2;
    }

    pub const max_rows = @import("merge_page_contract.zig").max_rows;
    pub const max_bytes = @import("merge_page_contract.zig").max_bytes;
    pub const max_cursor_bytes = @import("merge_page_contract.zig").max_cursor_bytes;
    /// A single larger row can still progress within the command body cap.
    /// The proposer must also check the actual encoded envelope size.
    pub const max_row_bytes = 16 * 1024 * 1024 - 1024;
};

/// A statement receiver keeps the original live range throughout staging.
/// The legacy accepting/finalize record changes ownership immediately and
/// must never be used to authorize or expose these rows.
/// A timeline merge freezes every parent before publishing the new cover.
/// Bind the same ordered DAG catalog on the two copy participants to the
/// signed donor image. The enrollment includes both namespaces, transition,
/// prior authority, catalog semantics and ordered domain IDs.
pub const TimelineMergeScope = struct {
    transition: u64,
    donor_group: u64,
    receiver_group: u64,
    donor: doc_identity.Namespace,
    receiver: doc_identity.Namespace,

    pub const Side = enum { donor, receiver };

    pub fn validate(self: @This()) !void {
        // Splits preserve the complete namespace for ordinal lookups. Only
        // the physical groups distinguish the two sides of a sibling merge.
        if (self.transition == 0 or self.donor_group == 0 or self.receiver_group == 0 or self.donor_group == self.receiver_group or
            self.donor.table_id == 0 or self.donor.table_id != self.receiver.table_id or
            self.donor.shard_id == 0 or self.receiver.shard_id == 0 or self.donor.range_id == 0 or self.receiver.range_id == 0 or
            (self.donor.shard_id == self.receiver.shard_id and !self.donor.eql(self.receiver)))
            return error.InvalidTimelineOwner;
    }

    /// Ledger keys bind the physical group. The ordinal namespace used
    /// to read documents and their graph projections remains unchanged.
    pub fn dagOwner(self: @This(), which: Side) doc_identity.Namespace {
        var identity = if (which == .donor) self.donor else self.receiver;
        identity.shard_id = if (which == .donor) self.donor_group else self.receiver_group;
        return identity;
    }

    pub fn requireParticipant(self: @This(), local: doc_identity.Namespace) !void {
        try self.validate();
        if (!local.eql(self.donor) and !local.eql(self.receiver)) return error.InvalidTimelineOwner;
    }

    pub fn side(self: @This(), group: u64, local: doc_identity.Namespace) !Side {
        try self.validate();
        if (group == self.donor_group and local.eql(self.donor)) return .donor;
        if (group == self.receiver_group and local.eql(self.receiver)) return .receiver;
        return error.InvalidTimelineOwner;
    }

    pub fn requireProducer(self: @This(), group: u64, local: doc_identity.Namespace) !void {
        try self.validate();
        if (group == 0 or group == self.donor_group or group == self.receiver_group or
            local.table_id != self.donor.table_id or local.shard_id == 0 or local.range_id == 0 or
            (local.shard_id == self.donor.shard_id and !local.eql(self.donor)) or
            (local.shard_id == self.receiver.shard_id and !local.eql(self.receiver)))
            return error.InvalidTimelineOwner;
    }
};

pub const TimelineMergeQuery = struct {
    scope: TimelineMergeScope,
    incarnation: [32]u8,
    ledger: union(enum) {
        describe,
        export_page: []const u8,
        // Validate in a discarded writer at the receiver's observed
        // predecessor. Only an ordered entry can advance the cursor.
        validate_page: struct { predecessor: u64, pin: [32]u8, frame: []const u8 },
    } = .describe,
};

pub const TimelineCohort = struct {
    // History is consumed at its original owner. It gates the final proof,
    // but is not a component of the receiver's row and graph digest.
    history_pending: bool = false,
    graph: ?[32]u8 = null,
    dag: ?[32]u8 = null,
    moving_authority: bool = false,
    ledger: ?[32]u8 = null,
    // These are transient continuations. The cut commits to the entire
    // manifest independently of page boundaries and delivery attempts.
    ledger_request: ?[]const u8 = null,
    ledger_page: ?[]u8 = null,

    pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
        if (self.ledger_request) |bytes| alloc.free(bytes);
        if (self.ledger_page) |bytes| alloc.free(bytes);
    }

    pub fn requireCopy(self: @This(), rows: [32]u8, expected: [32]u8) !void {
        if (!std.meta.eql(try self.bind(rows), expected)) return error.InvalidMergeCheckpoint;
    }

    pub fn bind(self: @This(), rows: [32]u8) ![32]u8 {
        if (self.moving_authority != (self.ledger != null) or
            (self.moving_authority and (self.dag == null or self.graph == null))) return error.InvalidMergeCheckpoint;
        if (self.graph == null and self.dag == null) return rows;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/statement-merge/graph/v1");
        hash.update(&.{ @intFromBool(self.graph != null), @intFromBool(self.dag != null) });
        if (self.graph) |catalog| hash.update(&catalog);
        if (self.dag) |enrollment| hash.update(&enrollment);
        if (self.ledger) |snapshot| {
            hash.update("antfly/statement-merge/dag-ledger/v1");
            hash.update(&snapshot);
        }
        hash.update(&rows);
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        return digest;
    }
};

pub const TimelineCopy = struct {
    const visibility = @import("../statement_range.zig");
    const rangeDigest = @import("../statement_read_fence.zig").RankedRead.rangeDigest;
    pub const key = &visibility.merge_copy_key;

    state: State,
    donor_namespace: doc_identity.Namespace,
    sibling_domain: ?[16]u8 = null,
    donor_copy: [32]u8,
    version_floor: u64,
    last_key: ?[]const u8 = null,

    /// For owned records returned by load. Checkpoint constructions borrow
    /// the caller's bounds and do not need deinitialization.
    pub fn deinit(self: *TimelineCopy, alloc: std.mem.Allocator) void {
        if (self.last_key) |cursor| alloc.free(cursor);
        self.state.deinit(alloc);
        self.* = undefined;
    }

    /// The caller owns the checkpoint slices. A restart must supply the same
    /// source cut even if the leader's current term has changed.
    pub const max_dag_page_bytes = 6 * 1024 * 1024;

    pub fn fromCheckpoint(checkpoint: db_types.MergeReplicationCheckpoint, context: db_types.MergeReplicationContext, active: db_types.ByteRange) !TimelineCopy {
        if (checkpoint.timeline_dag_page) |page| {
            if (checkpoint.kind != .begin_copy or page.len == 0 or page.len > max_dag_page_bytes) return error.InvalidMergeCheckpoint;
        }
        const source = checkpoint.page_source orelse return error.InvalidMergeCheckpoint;
        try source.validate();
        if (source.retention != null or source.integrity != null or source.artifact_catalog != null or
            source.provenance_required or source.dag_enrollment != null or checkpoint.page_source_catalogs != null or
            checkpoint.allow_doc_identity_reassignment or checkpoint.receiver_identity_reassignment_namespace != null)
            return error.InvalidMergeCheckpoint;
        const dest = checkpoint.page_receiver_namespace orelse return error.InvalidMergeCheckpoint;
        if (!dest.eql(context.identity_namespace) or dest.table_id != source.namespace.table_id or
            dest.shard_id == 0 or dest.range_id == 0) return error.DocIdentityNamespaceMismatch;
        if (dest.eql(source.namespace)) {
            const domain = checkpoint.timeline_sibling_domain orelse return error.InvalidTimelineOwner;
            if (std.mem.allEqual(u8, &domain, 0)) return error.InvalidTimelineOwner;
        } else if (checkpoint.timeline_sibling_domain != null) return error.MergeCopyFenced;
        const complete = switch (checkpoint.kind) {
            .begin_copy, .rollback => false,
            .bootstrap_complete => true,
            else => return error.InvalidMergeCheckpoint,
        };
        if (checkpoint.bootstrap_applied_index != (if (complete) source.applied_index else @as(u64, 0)))
            return error.InvalidMergeCheckpoint;
        var state = stateFromCheckpoint(checkpoint, .accepting, false, source.applied_index);
        if (!copyAllowed(state, context)) return error.MergeCopyFenced;
        state.bootstrap_complete = complete;
        const copy = TimelineCopy{
            .state = state,
            .donor_namespace = source.namespace,
            .sibling_domain = checkpoint.timeline_sibling_domain,
            .donor_copy = source.pin_digest,
            .version_floor = checkpoint.timeline_version_floor,
        };
        _ = try copy.donorRange(active);
        return copy;
    }

    /// A checkpoint bearing the receiver's own ordinal namespace needs a
    /// distinct, certified root. Repeat this check on cold reads, then
    /// compare the exact frozen donor again before publishing the union.
    pub fn requireReceiver(self: TimelineCopy, binding: visibility.Binding) !void {
        if (self.donor_namespace.eql(binding.namespace) != (self.sibling_domain != null))
            return error.InvalidTimelineOwner;
        if (self.sibling_domain) |domain| {
            if (std.mem.allEqual(u8, &domain, 0) or std.meta.eql(domain, binding.domain() orelse return error.InvalidTimelineOwner))
                return error.InvalidTimelineOwner;
        }
    }

    pub fn scope(self: TimelineCopy, receiver: doc_identity.Namespace) TimelineMergeScope {
        return .{
            .transition = self.state.transition_id,
            .donor_group = self.state.donor_group_id,
            .receiver_group = self.state.receiver_group_id,
            .donor = self.donor_namespace,
            .receiver = receiver,
        };
    }

    pub fn requireSame(self: TimelineCopy, requested: TimelineCopy) !void {
        const a = self.state;
        const b = requested.state;
        if (!self.donor_namespace.eql(requested.donor_namespace) or !std.meta.eql(self.sibling_domain, requested.sibling_domain) or
            !std.meta.eql(self.donor_copy, requested.donor_copy) or
            self.version_floor != requested.version_floor or
            a.transition_id != b.transition_id or a.receiver_group_id != b.receiver_group_id or a.donor_group_id != b.donor_group_id or
            a.copy_attempt.order(b.copy_attempt) != .eq or a.bootstrap_applied_index != b.bootstrap_applied_index or
            !rangesEqual(a.receiver_base_range, b.receiver_base_range) or !rangesEqual(a.merged_range.?, b.merged_range.?))
            return error.MergeCopyFenced;
    }

    pub fn donorRange(self: TimelineCopy, active: db_types.ByteRange) !db_types.ByteRange {
        const s = self.state;
        const merged = s.merged_range orelse return error.InvalidMergeCheckpoint;
        if (s.phase != .accepting or s.transition_id == 0 or s.donor_group_id == 0 or s.receiver_group_id == 0 or
            s.donor_group_id == s.receiver_group_id or s.copy_attempt.sequence == 0 or s.copy_attempt.donor_term == 0 or
            s.bootstrap_applied_index == 0 or !rangesEqual(s.receiver_base_range, active) or
            !validRange(active) or !validRange(merged) or !rangeContains(merged, active)) return error.InvalidMergeCheckpoint;
        const same_start = std.mem.eql(u8, merged.start, active.start);
        const same_end = std.mem.eql(u8, merged.end, active.end);
        if (same_start == same_end) return error.InvalidMergeCheckpoint;
        return if (same_start)
            .{ .start = active.end, .end = merged.end }
        else
            .{ .start = merged.start, .end = active.start };
    }

    pub fn sealCopy(self: TimelineCopy, active: db_types.ByteRange) ![32]u8 {
        const donor = try self.donorRange(active);
        const s = self.state;
        if (!s.bootstrap_complete) return error.MergeCopyFenced;
        const merged = s.merged_range.?;
        return visibility.SourceSeal.mergeCopy(s.transition_id, s.copy_attempt.sequence, s.donor_group_id, s.receiver_group_id, rangeDigest(donor.start, donor.end), rangeDigest(active.start, active.end), rangeDigest(merged.start, merged.end), s.bootstrap_applied_index, self.donor_copy);
    }

    pub fn verifyParents(self: TimelineCopy, active: db_types.ByteRange, bounds: [32]u8, parents: []const visibility.Progress, slot: usize) !void {
        const donor_range = try self.donorRange(active);
        const merged = self.state.merged_range.?;
        if (parents.len != 2 or slot != @as(usize, @intFromBool(!std.mem.eql(u8, active.start, merged.start))) or
            !std.meta.eql(bounds, rangeDigest(merged.start, merged.end))) return error.InvalidTimelineOwner;
        const donor = parents[1 - slot];
        if (self.sibling_domain) |domain| {
            if (!std.meta.eql(donor.owner.incarnation, domain) or std.meta.eql(parents[slot].owner.incarnation, domain))
                return error.InvalidTimelineOwner;
        }
        const donor_seal = donor.seal orelse return error.InvalidTimelineOwner;
        const receiver_seal = parents[slot].seal orelse return error.InvalidTimelineOwner;
        if (donor.position.index != self.state.bootstrap_applied_index or donor.position.term != self.state.copy_attempt.donor_term or
            !std.meta.eql(donor_seal.bounds, rangeDigest(donor_range.start, donor_range.end)) or
            !std.meta.eql(donor_seal.copy, self.donor_copy) or
            !std.meta.eql(receiver_seal.bounds, rangeDigest(active.start, active.end)) or
            !std.meta.eql(receiver_seal.copy, try self.sealCopy(active))) return error.InvalidTimelineBaseline;
    }

    fn encodeAlloc(self: TimelineCopy, alloc: std.mem.Allocator) ![]u8 {
        const cursor = self.last_key orelse "";
        if (cursor.len > TimelineDocument.max_cursor_bytes) return error.InvalidMergeState;
        var buffer = std.ArrayListUnmanaged(u8).empty;
        defer buffer.deinit(alloc);
        // Sibling checkpoints carry a root domain after the cursor.
        try buffer.append(alloc, if (self.sibling_domain != null) 3 else 2);
        try buffer.appendSlice(alloc, &self.donor_copy);
        const ns = self.donor_namespace;
        for ([_]u64{ ns.table_id, ns.shard_id, ns.range_id, self.version_floor }) |id|
            try buffer.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, id)));
        try buffer.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u32, @intCast(cursor.len))));
        try buffer.appendSlice(alloc, cursor);
        if (self.sibling_domain) |domain| try buffer.appendSlice(alloc, &domain);
        try encode(&buffer, alloc, self.state);
        return buffer.toOwnedSlice(alloc);
    }

    pub fn store(self: TimelineCopy, alloc: std.mem.Allocator, txn: anytype) !void {
        const encoded = try self.encodeAlloc(alloc);
        defer alloc.free(encoded);
        try txn.put(key, encoded);
    }

    pub fn load(alloc: std.mem.Allocator, txn: anytype) !?TimelineCopy {
        const bytes = txn.get(key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        if (bytes.len <= 69 or (bytes[0] != 2 and bytes[0] != 3) or std.mem.allEqual(u8, bytes[1..33], 0)) return error.InvalidMergeState;
        const ns = doc_identity.Namespace{
            .table_id = std.mem.readInt(u64, bytes[33..41], .little),
            .shard_id = std.mem.readInt(u64, bytes[41..49], .little),
            .range_id = std.mem.readInt(u64, bytes[49..57], .little),
        };
        if (ns.table_id == 0 or ns.shard_id == 0 or ns.range_id == 0) return error.InvalidMergeState;
        const len: usize = std.mem.readInt(u32, bytes[65..69], .little);
        if (len > TimelineDocument.max_cursor_bytes or len >= bytes.len - 69) return error.InvalidMergeState;
        const tail = bytes[69 + len ..];
        const domain: ?[16]u8 = if (bytes[0] == 3) blk: {
            if (tail.len <= 16 or std.mem.allEqual(u8, tail[0..16], 0)) return error.InvalidMergeState;
            break :blk tail[0..16].*;
        } else null;
        var state = try decodeAlloc(alloc, if (domain != null) tail[16..] else tail);
        errdefer state.deinit(alloc);
        var copy = TimelineCopy{
            .state = state,
            .donor_namespace = ns,
            .sibling_domain = domain,
            .donor_copy = bytes[1..33].*,
            .version_floor = std.mem.readInt(u64, bytes[57..65], .little),
        };
        const donor = try copy.donorRange(state.receiver_base_range);
        if (len != 0) {
            const cursor = bytes[69..][0..len];
            if (!donor.contains(cursor)) return error.InvalidMergeState;
            copy.last_key = try alloc.dupe(u8, cursor);
        }
        return copy;
    }

    /// Prepare the cursor change under the same apply lock as the row batch.
    /// Cleanup restarts at the beginning until the first copied row arrives.
    // Only constructed from the durable receiver copy and ordered catalog.
    // A remote, surviving authority already owns the checked contributions
    // in the sealed image. Neither a client nor an imported graph key can
    // authorize skipping a local DAG reservation.
    pub const RemoteDag = struct {
        scope: TimelineMergeScope,
        pin: [32]u8,
        attempt: db_types.MergeCopyAttempt,
        enrollment: [32]u8,

        pub fn requireCurrent(proof: RemoteDag, alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8) !void {
            const bytes = @import("online_source_contract.zig").namespaceBytes;
            if (!std.meta.eql(bytes(proof.scope.receiver), namespace)) return error.IdentityNamespaceMismatch;
            var current = try TimelineCopy.load(alloc, txn) orelse return error.MergeCopyFenced;
            defer current.deinit(alloc);
            const observed = try current.remoteDag(alloc, txn, proof.scope.receiver) orelse return error.GraphConstraintOwnerChanged;
            if (!std.meta.eql(proof, observed)) return error.MergeCopyFenced;
        }
    };

    pub fn remoteDag(copy: TimelineCopy, alloc: std.mem.Allocator, txn: anytype, receiver: doc_identity.Namespace) !?RemoteDag {
        const bytes = @import("online_source_contract.zig").namespaceBytes;
        const participants = copy.scope(receiver);
        try participants.requireParticipant(receiver);
        if (copy.state.bootstrap_complete) return error.MergeCopyFenced;
        const source = try @import("artifact_inventory.zig").dagMergeSourceForTransition(
            alloc,
            txn,
            bytes(receiver),
            participants.transition,
            bytes(participants.dagOwner(.donor)),
            bytes(participants.dagOwner(.receiver)),
            .ordered,
        ) orelse return null;
        const enrollment = source.enrollment;
        const destination = participants.dagOwner(.receiver);
        if (!std.meta.eql(source.key, bytes(destination)) or
            !enrollment.matchesMerge(participants.dagOwner(.donor), destination)) return error.GraphConstraintOwnerChanged;
        if (enrollment.authority().eql(destination)) return null;
        return .{
            .scope = participants,
            .pin = copy.donor_copy,
            .attempt = copy.state.copy_attempt,
            .enrollment = enrollment.digest,
        };
    }

    pub fn advancePageAlloc(copy: TimelineCopy, alloc: std.mem.Allocator, active: db_types.ByteRange, namespace: doc_identity.Namespace, req: db_types.BatchRequest) !?[]u8 {
        const context = req.merge_replication orelse return error.InvalidBatchRequest;
        if (!context.identity_namespace.eql(namespace) or !copyAllowed(copy.state, context)) return error.MergeCopyFenced;
        const donor = try copy.donorRange(active);
        if (req.deletes.len != 0) {
            if (copy.last_key != null) return error.MergeCopyFenced;
            for (req.deletes) |document| {
                if (!TimelineDocument.validKey(document)) return error.InvalidMergePage;
                if (!donor.contains(document)) return error.KeyOutOfRange;
            }
            return null;
        }
        if (req.writes.len == 0) return error.InvalidBatchRequest;
        for (req.writes, 0..) |row, i| {
            if (!TimelineDocument.validKey(row.key)) return error.InvalidMergePage;
            if (!donor.contains(row.key)) return error.KeyOutOfRange;
            if (req.timeline_merge_vectors.len != 0) try req.timelineDocument(i).validateVectors(alloc);
        }
        if (copy.last_key) |last| if (!std.mem.lessThan(u8, last, req.writes[0].key)) return error.MergeCopyFenced;
        var next = copy;
        next.last_key = req.writes[req.writes.len - 1].key;
        return try next.encodeAlloc(alloc);
    }
};

/// One native apply-lock snapshot, served only through the authenticated,
/// metadata-scoped transition read-index boundary.
pub const CopyReceipt = struct {
    namespace: doc_identity.Namespace,
    range: db_types.ByteRange,
    state: ?State,
    /// Positive native proof: document rows with no independently authored
    /// artifacts or coordinated constraints. Missing proof never permits reuse.
    row_derived_document: bool = false,
};

pub fn encode(
    list: *std.ArrayListUnmanaged(u8),
    alloc: std.mem.Allocator,
    state: State,
) !void {
    try list.append(alloc, @backingInt(state.phase));
    try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, state.donor_group_id)));
    try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, state.receiver_group_id)));
    const start_len: u32 = @intCast(state.receiver_base_range.start.len);
    try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u32, start_len)));
    try list.appendSlice(alloc, state.receiver_base_range.start);
    const end_len: u32 = @intCast(state.receiver_base_range.end.len);
    try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u32, end_len)));
    try list.appendSlice(alloc, state.receiver_base_range.end);
    try list.append(alloc, if (state.allow_doc_identity_reassignment) 1 else 0);
    if (state.receiver_identity_reassignment_namespace) |namespace| {
        try list.append(alloc, 1);
        try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, namespace.table_id)));
        try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, namespace.shard_id)));
        try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, namespace.range_id)));
    } else {
        try list.append(alloc, 0);
    }
    try list.append(alloc, if (state.bootstrap_complete) 1 else 0);
    try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, state.bootstrap_applied_index)));
    try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, state.transition_id)));
    if (state.merged_range) |merged| {
        try list.append(alloc, 1);
        const merged_start_len: u32 = @intCast(merged.start.len);
        try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u32, merged_start_len)));
        try list.appendSlice(alloc, merged.start);
        const merged_end_len: u32 = @intCast(merged.end.len);
        try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u32, merged_end_len)));
        try list.appendSlice(alloc, merged.end);
    } else {
        try list.append(alloc, 0);
    }
    const retired_len: u32 = @intCast(state.retired_transition_ids.len);
    try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u32, retired_len)));
    for (state.retired_transition_ids) |id|
        try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, id)));
    try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, state.copy_attempt.donor_term)));
    try list.appendSlice(alloc, std.mem.asBytes(&std.mem.nativeToLittle(u64, state.copy_attempt.sequence)));
    if (state.cutover_qualified) try list.append(alloc, 1);
}

pub fn decodeAlloc(alloc: std.mem.Allocator, data: []const u8) !State {
    if (data.len < 1 + 8 + 8 + 4 + 4) return error.InvalidMergeState;
    var pos: usize = 0;
    if (data[pos] > @backingInt(Phase.rolled_back)) return error.InvalidMergeState;
    const phase: Phase = @fromBackingInt(data[pos]);
    pos += 1;
    const donor_group_id = std.mem.readInt(u64, data[pos..][0..8], .little);
    pos += 8;
    const receiver_group_id = std.mem.readInt(u64, data[pos..][0..8], .little);
    pos += 8;
    const start_len = std.mem.readInt(u32, data[pos..][0..4], .little);
    pos += 4;
    if (pos + start_len > data.len) return error.InvalidMergeState;
    const start = try alloc.dupe(u8, data[pos .. pos + start_len]);
    errdefer alloc.free(start);
    pos += start_len;
    if (data.len - pos < 4) return error.InvalidMergeState;
    const end_len = std.mem.readInt(u32, data[pos..][0..4], .little);
    pos += 4;
    if (pos + end_len > data.len) return error.InvalidMergeState;
    const end = try alloc.dupe(u8, data[pos .. pos + end_len]);
    errdefer alloc.free(end);
    pos += end_len;
    const allow_doc_identity_reassignment = if (pos < data.len) blk: {
        const allowed = data[pos] != 0;
        pos += 1;
        break :blk allowed;
    } else false;
    const receiver_identity_reassignment_namespace: ?doc_identity.Namespace = if (pos < data.len) blk: {
        const has_namespace = data[pos] != 0;
        pos += 1;
        if (!has_namespace) break :blk null;
        if (pos + 24 > data.len) return error.InvalidMergeState;
        const table_id = std.mem.readInt(u64, data[pos..][0..8], .little);
        pos += 8;
        const shard_id = std.mem.readInt(u64, data[pos..][0..8], .little);
        pos += 8;
        const range_id = std.mem.readInt(u64, data[pos..][0..8], .little);
        pos += 8;
        if (table_id == 0 or shard_id == 0 or range_id == 0) return error.InvalidMergeState;
        break :blk .{ .table_id = table_id, .shard_id = shard_id, .range_id = range_id };
    } else null;
    const bootstrap_complete = if (pos < data.len) blk: {
        const complete = data[pos] != 0;
        pos += 1;
        break :blk complete;
    } else false;
    const bootstrap_applied_index = if (pos < data.len) blk: {
        if (pos + 8 > data.len) return error.InvalidMergeState;
        const index = std.mem.readInt(u64, data[pos..][0..8], .little);
        pos += 8;
        break :blk index;
    } else 0;
    const transition_id = if (pos < data.len) blk: {
        if (pos + 8 > data.len) return error.InvalidMergeState;
        const value = std.mem.readInt(u64, data[pos..][0..8], .little);
        pos += 8;
        break :blk value;
    } else 0;
    var merged_start: ?[]u8 = null;
    errdefer if (merged_start) |value| alloc.free(value);
    var merged_end: ?[]u8 = null;
    errdefer if (merged_end) |value| alloc.free(value);
    const merged_range: ?db_types.ByteRange = if (pos < data.len) blk: {
        const has_merged_range = data[pos] != 0;
        pos += 1;
        if (!has_merged_range) break :blk null;
        if (pos + 4 > data.len) return error.InvalidMergeState;
        const merged_start_len = std.mem.readInt(u32, data[pos..][0..4], .little);
        pos += 4;
        if (pos + merged_start_len > data.len) return error.InvalidMergeState;
        merged_start = try alloc.dupe(u8, data[pos .. pos + merged_start_len]);
        pos += merged_start_len;
        if (pos + 4 > data.len) return error.InvalidMergeState;
        const merged_end_len = std.mem.readInt(u32, data[pos..][0..4], .little);
        pos += 4;
        if (pos + merged_end_len > data.len) return error.InvalidMergeState;
        merged_end = try alloc.dupe(u8, data[pos .. pos + merged_end_len]);
        pos += merged_end_len;
        break :blk .{ .start = merged_start.?, .end = merged_end.? };
    } else null;
    var retired: []u64 = &.{};
    errdefer alloc.free(retired);
    if (pos < data.len) {
        if (data.len - pos < 4) return error.InvalidMergeState;
        const count = std.mem.readInt(u32, data[pos..][0..4], .little);
        pos += 4;
        if (count > (data.len - pos) / 8) return error.InvalidMergeState;
        retired = try alloc.alloc(u64, count);
        for (retired) |*id| {
            id.* = std.mem.readInt(u64, data[pos..][0..8], .little);
            pos += 8;
        }
    }
    var copy_attempt: db_types.MergeCopyAttempt = .{};
    if (pos < data.len) {
        if (data.len - pos != 16 and data.len - pos != 17) return error.InvalidMergeState;
        copy_attempt.donor_term = std.mem.readInt(u64, data[pos..][0..8], .little);
        copy_attempt.sequence = std.mem.readInt(u64, data[pos + 8 ..][0..8], .little);
        pos += 16;
    }
    const cutover_qualified = pos < data.len;
    if (cutover_qualified) {
        if (data[pos] != 1 or phase != .finalized or transition_id == 0) return error.InvalidMergeState;
        pos += 1;
    }
    if (pos != data.len or donor_group_id == 0 or receiver_group_id == 0 or
        donor_group_id == receiver_group_id)
        return error.InvalidMergeState;
    return .{
        .transition_id = transition_id,
        .donor_group_id = donor_group_id,
        .receiver_group_id = receiver_group_id,
        .phase = phase,
        .receiver_base_range = .{ .start = start, .end = end },
        .merged_range = merged_range,
        .allow_doc_identity_reassignment = allow_doc_identity_reassignment,
        .receiver_identity_reassignment_namespace = receiver_identity_reassignment_namespace,
        .bootstrap_complete = bootstrap_complete,
        .bootstrap_applied_index = bootstrap_applied_index,
        .retired_transition_ids = retired,
        .copy_attempt = copy_attempt,
        .cutover_qualified = cutover_qualified,
    };
}

pub const ApplyPlan = struct {
    state: State,
    range: db_types.ByteRange,
    /// Only an admitted transition may apply checkpoint side effects. Replayed
    /// or fenced controls retain the receipt without changing derived metadata.
    applies_checkpoint: bool = true,
    owned_retired_ids: ?[]u64 = null,

    pub fn deinit(self: ApplyPlan, alloc: std.mem.Allocator) void {
        if (self.owned_retired_ids) |ids| alloc.free(ids);
    }
};

pub fn isRetired(state: State, transition_id: u64) bool {
    return std.mem.indexOfScalar(u64, state.retired_transition_ids, transition_id) != null;
}

pub fn retireCurrentAlloc(alloc: std.mem.Allocator, state: State) ![]u64 {
    const ids = try alloc.alloc(u64, state.retired_transition_ids.len + 1);
    @memcpy(ids[0..state.retired_transition_ids.len], state.retired_transition_ids);
    ids[ids.len - 1] = state.transition_id;
    return ids;
}

/// Copy payloads have authority only during their exact receiver transition.
/// A stale committed payload is a no-op, not a fatal Raft apply error.
pub fn copyAllowed(state: ?State, replication: db_types.MergeReplicationContext) bool {
    const current = state orelse return false;
    return current.phase == .accepting and !current.bootstrap_complete and
        current.copy_attempt.order(replication.copy_attempt) == .eq and
        current.transition_id == replication.transition_id and
        current.donor_group_id == replication.donor_group_id and
        current.receiver_group_id == replication.receiver_group_id;
}

/// Validate and monotonically fold one receiver-side data-Raft checkpoint.
/// Replayed or delayed commands may be idempotent, but can never move the
/// durable phase, range, or donor watermark backwards.
pub fn planCheckpointApply(
    alloc: std.mem.Allocator,
    existing: ?*const State,
    current_range: db_types.ByteRange,
    checkpoint: db_types.MergeReplicationCheckpoint,
) !ApplyPlan {
    const base: db_types.ByteRange = .{
        .start = checkpoint.receiver_base_start,
        .end = checkpoint.receiver_base_end,
    };
    const merged: db_types.ByteRange = .{
        .start = checkpoint.merged_start,
        .end = checkpoint.merged_end,
    };
    if (checkpoint.transition_id == 0 or checkpoint.donor_group_id == 0 or
        checkpoint.receiver_group_id == 0 or
        checkpoint.donor_group_id == checkpoint.receiver_group_id or
        !validRange(base) or !validRange(merged) or !rangeContains(merged, base) or
        rangesEqual(base, merged))
        return error.InvalidMergeCheckpoint;
    if ((checkpoint.kind == .accept or checkpoint.kind == .begin_copy or checkpoint.kind == .rollback or checkpoint.kind == .qualify_cutover) and
        checkpoint.bootstrap_applied_index != 0)
        return error.InvalidMergeCheckpoint;
    if ((checkpoint.kind == .bootstrap_complete or checkpoint.kind == .finalize) and
        checkpoint.bootstrap_applied_index == 0)
        return error.InvalidMergeCheckpoint;
    if (checkpoint.allow_doc_identity_reassignment !=
        (checkpoint.receiver_identity_reassignment_namespace != null))
        return error.InvalidMergeCheckpoint;

    if (existing == null) {
        if (checkpoint.kind != .accept or !rangesEqual(current_range, base))
            return error.MergeTransitionNotReady;
        return .{
            .state = stateFromCheckpoint(checkpoint, .accepting, false, 0),
            // Public routing remains on the metadata-owned base range, while
            // the private receiver generation must accept donor writes as soon
            // as bootstrap begins.
            .range = merged,
        };
    }

    const prior = existing.?;
    if (isRetired(prior.*, checkpoint.transition_id))
        return .{ .state = prior.*, .range = current_range, .applies_checkpoint = false };
    // Both terminal outcomes release the receiver for a fresh transition.
    // Retain retired identities so delayed accepts cannot resurrect them.
    if ((prior.phase == .rolled_back or prior.phase == .finalized) and
        prior.transition_id != checkpoint.transition_id)
    {
        if (checkpoint.kind != .accept or !rangesEqual(current_range, base))
            return error.ConflictingMergeTransition;
        const retired = try retireCurrentAlloc(alloc, prior.*);
        var next = stateFromCheckpoint(checkpoint, .accepting, false, 0);
        next.retired_transition_ids = retired;
        return .{
            .state = next,
            .range = merged,
            .owned_retired_ids = retired,
        };
    }
    if ((prior.transition_id != 0 and prior.transition_id != checkpoint.transition_id) or
        prior.donor_group_id != checkpoint.donor_group_id or
        prior.receiver_group_id != checkpoint.receiver_group_id or
        !rangesEqual(prior.receiver_base_range, base) or
        (prior.merged_range != null and !rangesEqual(prior.merged_range.?, merged)) or
        prior.allow_doc_identity_reassignment != checkpoint.allow_doc_identity_reassignment or
        !optionalNamespaceEqual(
            prior.receiver_identity_reassignment_namespace,
            checkpoint.receiver_identity_reassignment_namespace,
        ))
        return error.ConflictingMergeTransition;

    if (checkpoint.kind == .qualify_cutover) {
        if (prior.phase != .finalized or prior.transition_id != checkpoint.transition_id or
            checkpoint.copy_attempt.order(prior.copy_attempt) != .eq or prior.cutover_qualified)
            return .{ .state = prior.*, .range = current_range, .applies_checkpoint = false };
        var qualified = prior.*;
        qualified.cutover_qualified = true;
        return .{ .state = qualified, .range = current_range };
    }

    // An exact terminal identity is a durable no-op for delayed controls, not
    // a command error that can wedge replay at an already committed index.
    // A subsequent split may have changed the live range; only the historical
    // identity/range/namespace contract above must still match the receipt.
    if (prior.phase == .finalized or prior.phase == .rolled_back)
        return preserveAdvanced(prior, checkpoint, current_range);

    const expected_current = switch (prior.phase) {
        .accepting => merged,
        .rolling_back => base,
        .finalized, .rolled_back => unreachable,
        .none => return error.InvalidMergeState,
    };
    if (!rangesEqual(current_range, expected_current)) return error.MergeRangeStateMismatch;

    // Attempts are ordered first by the donor's elected term, then by its
    // node-local sequence. Delayed begins cannot reclaim a newer attempt;
    // delayed completion/finalization cannot certify a different copy.
    if (checkpoint.kind == .begin_copy) {
        if (checkpoint.copy_attempt.donor_term == 0 or checkpoint.copy_attempt.sequence == 0)
            return error.InvalidMergeCheckpoint;
        if (prior.phase != .accepting or checkpoint.copy_attempt.order(prior.copy_attempt) != .gt)
            return .{ .state = prior.*, .range = current_range, .applies_checkpoint = false };
        return .{
            .state = advanceState(prior, checkpoint, .accepting, false, 0),
            .range = merged,
        };
    }
    if (checkpoint.kind != .accept and checkpoint.copy_attempt.order(prior.copy_attempt) != .eq)
        return .{ .state = prior.*, .range = current_range, .applies_checkpoint = false };

    switch (checkpoint.kind) {
        .begin_copy, .qualify_cutover => unreachable,
        .accept => switch (prior.phase) {
            .accepting, .finalized => return preserveAdvanced(prior, checkpoint, expected_current),
            .rolling_back, .rolled_back => return preserveAdvanced(prior, checkpoint, expected_current),
            .none => unreachable,
        },
        .bootstrap_complete => switch (prior.phase) {
            .accepting => {
                if (prior.bootstrap_complete and
                    checkpoint.bootstrap_applied_index <= prior.bootstrap_applied_index)
                    return preserveAdvanced(prior, checkpoint, merged);
                return .{
                    .state = advanceState(
                        prior,
                        checkpoint,
                        .accepting,
                        true,
                        checkpoint.bootstrap_applied_index,
                    ),
                    .range = merged,
                };
            },
            .finalized => {
                if (checkpoint.bootstrap_applied_index > prior.bootstrap_applied_index)
                    return error.ConflictingMergeTransition;
                return preserveAdvanced(prior, checkpoint, merged);
            },
            .rolling_back, .rolled_back => return error.ConflictingMergeTransition,
            .none => unreachable,
        },
        .finalize => switch (prior.phase) {
            .accepting => {
                if (!prior.bootstrap_complete) return error.MergeTransitionNotReady;
                return .{
                    .state = advanceState(
                        prior,
                        checkpoint,
                        .finalized,
                        true,
                        @max(prior.bootstrap_applied_index, checkpoint.bootstrap_applied_index),
                    ),
                    .range = merged,
                };
            },
            .finalized => {
                if (checkpoint.bootstrap_applied_index > prior.bootstrap_applied_index)
                    return error.ConflictingMergeTransition;
                return preserveAdvanced(prior, checkpoint, merged);
            },
            .rolling_back, .rolled_back => return error.ConflictingMergeTransition,
            .none => unreachable,
        },
        .rollback => switch (prior.phase) {
            .accepting, .rolling_back => return .{
                .state = advanceState(prior, checkpoint, .rolled_back, false, 0),
                .range = base,
            },
            .rolled_back => return preserveAdvanced(prior, checkpoint, base),
            .finalized => return error.ConflictingMergeTransition,
            .none => unreachable,
        },
    }
}

test "db ordered timeline merge preserves retired vector bytes without promoting generated output to authored" {
    const a = std.testing.allocator;
    const keys = @import("../internal_keys.zig");
    const codec = @import("enrichment/artifact_codec.zig");
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(a, "doc", "retired");
    defer a.free(key);
    const value = try codec.encodeProducedDenseEmbeddingAlloc(a, 12, true, &.{ 1, 2 });
    defer a.free(value);
    const old: TimelineVector = .{ .key = key, .value = value };
    const row: TimelineDocument = .{ .key = "doc", .value = "{}", .timestamp = null, .vectors = &.{old} };
    try row.validateVectors(a);
    var catalog: TimelineVectorCatalog = .{};
    defer catalog.targets.deinit(a);
    try std.testing.expect((try catalog.authored(a, old)) == null);
    var preserved = CopyHasher.init();
    preserved.update(row);
    var stripped = CopyHasher.init();
    stripped.update(.{ .key = row.key, .value = row.value, .timestamp = null });
    try std.testing.expect(!std.meta.eql(preserved.final(1), stripped.final(1)));
    try catalog.targets.put(a, "retired", .{ .dense = 2 });
    try std.testing.expectError(error.UnsupportedTimelineEffect, catalog.authored(a, old));
}

test "merge cutover qualification binds to the finalized copy attempt" {
    const alloc = std.testing.allocator;
    const base: db_types.ByteRange = .{ .start = "m", .end = "" };
    const merged: db_types.ByteRange = .{ .start = "a", .end = "" };
    var prior: State = .{
        .transition_id = 10,
        .donor_group_id = 20,
        .receiver_group_id = 30,
        .phase = .accepting,
        .receiver_base_range = base,
        .merged_range = merged,
        .bootstrap_complete = true,
        .bootstrap_applied_index = 42,
        .copy_attempt = .{ .donor_term = 2, .sequence = 3 },
    };
    var checkpoint: db_types.MergeReplicationCheckpoint = .{
        .kind = .qualify_cutover,
        .transition_id = 10,
        .donor_group_id = 20,
        .receiver_group_id = 30,
        .receiver_base_start = base.start,
        .receiver_base_end = base.end,
        .merged_start = merged.start,
        .merged_end = merged.end,
        .copy_attempt = prior.copy_attempt,
    };
    var plan = try planCheckpointApply(alloc, &prior, merged, checkpoint);
    try std.testing.expect(!plan.applies_checkpoint);
    prior.phase = .finalized;
    checkpoint.copy_attempt.sequence -= 1;
    plan = try planCheckpointApply(alloc, &prior, merged, checkpoint);
    try std.testing.expect(!plan.applies_checkpoint);
    checkpoint.copy_attempt = prior.copy_attempt;
    plan = try planCheckpointApply(alloc, &prior, merged, checkpoint);
    try std.testing.expect(plan.applies_checkpoint and plan.state.cutover_qualified);
    try std.testing.expectEqual(prior.bootstrap_applied_index, plan.state.bootstrap_applied_index);
    try std.testing.expect(rangesEqual(merged, plan.range));

    var encoded: std.ArrayListUnmanaged(u8) = .empty;
    defer encoded.deinit(alloc);
    try encode(&encoded, alloc, prior);
    var legacy = try decodeAlloc(alloc, encoded.items);
    defer legacy.deinit(alloc);
    try std.testing.expect(!legacy.cutover_qualified);
    encoded.clearRetainingCapacity();
    try encode(&encoded, alloc, plan.state);
    var reopened = try decodeAlloc(alloc, encoded.items);
    defer reopened.deinit(alloc);
    try std.testing.expect(reopened.cutover_qualified);
    const duplicate = try planCheckpointApply(alloc, &reopened, merged, checkpoint);
    try std.testing.expect(!duplicate.applies_checkpoint and duplicate.state.cutover_qualified);
}

test "rolled back merge receiver admits only a fresh accept transition" {
    const prior = State{
        .transition_id = 500,
        .donor_group_id = 501,
        .receiver_group_id = 502,
        .phase = .rolled_back,
        .receiver_base_range = .{ .start = "doc:m", .end = "" },
        .merged_range = .{ .start = "doc:a", .end = "" },
    };
    const fresh = db_types.MergeReplicationCheckpoint{
        .kind = .accept,
        .transition_id = 600,
        .donor_group_id = 601,
        .receiver_group_id = 502,
        .receiver_base_start = "doc:m",
        .receiver_base_end = "",
        .merged_start = "doc:a",
        .merged_end = "",
    };

    const accepted = try planCheckpointApply(
        std.testing.allocator,
        &prior,
        .{ .start = "doc:m", .end = "" },
        fresh,
    );
    defer accepted.deinit(std.testing.allocator);
    try std.testing.expectEqual(Phase.accepting, accepted.state.phase);
    try std.testing.expectEqual(@as(u64, 600), accepted.state.transition_id);
    try std.testing.expectEqual(@as(u64, 601), accepted.state.donor_group_id);
    try std.testing.expectEqualStrings("doc:a", accepted.range.start);

    var not_accept = fresh;
    not_accept.kind = .bootstrap_complete;
    not_accept.bootstrap_applied_index = 7;
    try std.testing.expectError(
        error.ConflictingMergeTransition,
        planCheckpointApply(std.testing.allocator, &prior, .{ .start = "doc:m", .end = "" }, not_accept),
    );
    try std.testing.expectError(
        error.ConflictingMergeTransition,
        planCheckpointApply(std.testing.allocator, &prior, .{ .start = "doc:n", .end = "" }, fresh),
    );
}

fn advanceState(prior: *const State, checkpoint: db_types.MergeReplicationCheckpoint, phase: Phase, complete: bool, index: u64) State {
    var state = stateFromCheckpoint(checkpoint, phase, complete, index);
    state.retired_transition_ids = prior.retired_transition_ids;
    return state;
}

fn stateFromCheckpoint(
    checkpoint: db_types.MergeReplicationCheckpoint,
    phase: Phase,
    bootstrap_complete: bool,
    bootstrap_applied_index: u64,
) State {
    return .{
        .transition_id = checkpoint.transition_id,
        .copy_attempt = checkpoint.copy_attempt,
        .donor_group_id = checkpoint.donor_group_id,
        .receiver_group_id = checkpoint.receiver_group_id,
        .phase = phase,
        .receiver_base_range = .{
            .start = checkpoint.receiver_base_start,
            .end = checkpoint.receiver_base_end,
        },
        .merged_range = .{
            .start = checkpoint.merged_start,
            .end = checkpoint.merged_end,
        },
        .allow_doc_identity_reassignment = checkpoint.allow_doc_identity_reassignment,
        .receiver_identity_reassignment_namespace = checkpoint.receiver_identity_reassignment_namespace,
        .bootstrap_complete = bootstrap_complete,
        .bootstrap_applied_index = bootstrap_applied_index,
    };
}

fn preserveAdvanced(
    prior: *const State,
    checkpoint: db_types.MergeReplicationCheckpoint,
    range: db_types.ByteRange,
) ApplyPlan {
    var state = prior.*;
    if (state.transition_id == 0) state.transition_id = checkpoint.transition_id;
    if (state.merged_range == null) state.merged_range = .{
        .start = checkpoint.merged_start,
        .end = checkpoint.merged_end,
    };
    return .{ .state = state, .range = range, .applies_checkpoint = false };
}

fn optionalNamespaceEqual(
    left: ?doc_identity.Namespace,
    right: ?doc_identity.Namespace,
) bool {
    if (left == null or right == null) return left == null and right == null;
    return left.?.eql(right.?);
}

fn rangesEqual(left: db_types.ByteRange, right: db_types.ByteRange) bool {
    return std.mem.eql(u8, left.start, right.start) and std.mem.eql(u8, left.end, right.end);
}

fn validRange(range: db_types.ByteRange) bool {
    return range.end.len == 0 or std.mem.order(u8, range.start, range.end) == .lt;
}

fn rangeContains(outer: db_types.ByteRange, inner: db_types.ByteRange) bool {
    const starts_before = std.mem.order(u8, outer.start, inner.start) != .gt;
    const ends_after = if (outer.end.len == 0)
        true
    else if (inner.end.len == 0)
        false
    else
        std.mem.order(u8, outer.end, inner.end) != .lt;
    return starts_before and ends_after;
}
