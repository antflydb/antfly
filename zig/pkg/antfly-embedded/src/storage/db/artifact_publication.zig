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

//! Replicated producer results. Local leases and replay sequences are not
//! authority: ingress verifies the lease, while apply checks stable source
//! values and a committed producer epoch. Payloads contain final values, never
//! local staging paths or promotion keys.
const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const keys = @import("../internal_keys.zig");

pub const max_mutations = 4096;
pub const max_source_documents = 4096;
pub const max_payload_bytes = 64 * 1024 * 1024;
/// A public JSON document can devote almost its complete budget to its ID.
/// Owner cursors additionally carry namespace/name bytes. Identity accounting
/// is independent of the unchanged producer-value allowance.
pub const max_cursor_bytes = @import("antfly_public_limits").max_request_body_bytes + 1024 * 1024;
pub const max_identity_bytes = 4 * max_cursor_bytes + 4 * 1024 * 1024;
pub const Digest = [32]u8;
pub const Namespace = [24]u8;
pub const Position = @import("receipt_position.zig").Position;
pub fn namespaceFromBytes(value: Namespace) @import("doc_identity_namespace.zig").Namespace {
    return .{ .table_id = std.mem.readInt(u64, value[0..8], .big), .shard_id = std.mem.readInt(u64, value[8..16], .big), .range_id = std.mem.readInt(u64, value[16..24], .big) };
}
pub const Family = enum { base_vector, derived_vector, document_artifact, resolution, graph };
/// A scoped dense result owns one parent and one embedding consumer. Live
/// outputs use either the scalar or window layout. Tombstones can retire either.
pub fn isRevisionBoundChunkVectorSet(scope: []const u8, artifact: []const u8, effects: anytype) bool {
    if (!keys.isChunkArtifactRecordKey(scope) or keys.mediaWindowIndex(scope) != null) return false;
    var scalar_live = false;
    var window_live = false;
    for (effects) |effect| {
        if (effect.family != .derived_vector or effect.source_index != 0 or
            !std.mem.startsWith(u8, effect.key, scope) or effect.key.len <= scope.len or
            !keys.matchesDerivedEmbeddingArtifactName(effect.key, artifact)) return false;
        const live = if (comptime @hasField(@TypeOf(effect), "value")) effect.value != null else effect.value_digest != null;
        switch (effect.key[scope.len]) {
            keys.derived_embedding_kind => scalar_live = scalar_live or live,
            keys.media_window_kind => window_live = window_live or live,
            else => return false,
        }
    }
    return !(scalar_live and window_live);
}

pub fn executionIdentityEffectProtocol(scope: []const u8, effects: usize) u16 {
    if (effects > 1) return @import("artifact_inventory.zig").scalar_window_retirement_protocol;
    return if (scope.len == 0) 17 else 18;
}

pub const authority_key = "\x00\x00__artifact_publication__:authority";
pub const Authority = struct { namespace: Namespace, epoch: u64, catalog_digest: Digest };

pub fn authority(txn: anytype) !?Authority {
    const raw = txn.get(authority_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try decodeAuthority(raw);
}

pub fn requireCommandAuthority(txn: anytype, command: Command) !Authority {
    const current = (try authority(txn)) orelse return error.ArtifactCatalogDrift;
    if (current.epoch != command.authority_epoch or !std.mem.eql(u8, &current.namespace, &command.namespace) or
        !std.mem.eql(u8, &current.catalog_digest, &command.catalog_digest)) return error.ArtifactCatalogDrift;
    return current;
}

pub fn decodeAuthority(raw: []const u8) !Authority {
    if (raw.len != 100 or !std.mem.eql(u8, raw[0..4], "APA1")) return error.ArtifactCatalogCorrupt;
    var digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(raw[0..68], &digest, .{});
    if (!std.mem.eql(u8, raw[68..100], &digest)) return error.ArtifactCatalogCorrupt;
    const result: Authority = .{ .namespace = raw[4..28].*, .epoch = std.mem.readInt(u64, raw[28..36], .little), .catalog_digest = raw[36..68].* };
    if (result.epoch == 0 or std.mem.allEqual(u8, &result.namespace, 0) or std.mem.allEqual(u8, &result.catalog_digest, 0)) return error.ArtifactCatalogCorrupt;
    return result;
}

pub fn stageAuthority(txn: anytype, command: Command) !void {
    if (command.mode != .activate) return error.InvalidBatchRequest;
    try @import("artifact_activation_boundary.zig").stage(txn, .{ .namespace = command.namespace, .epoch = command.authority_epoch, .catalog_digest = command.catalog_digest });
    var raw: [100]u8 = undefined;
    @memcpy(raw[0..4], "APA1");
    @memcpy(raw[4..28], &command.namespace);
    std.mem.writeInt(u64, raw[28..36], command.authority_epoch, .little);
    @memcpy(raw[36..68], &command.catalog_digest);
    std.crypto.hash.Blake3.hash(raw[0..68], raw[68..100], .{});
    try txn.put(authority_key, &raw);
}

/// Local worker bookkeeping may continue after activation, but final artifact
/// bytes and terminal coverage must pass the ordered writer. This check runs
/// in the same backend write transaction as the legacy mutation, so authority
/// activation cannot race a provider that started before the barrier.
pub fn requiresOrderedMaterialization(key: []const u8) bool {
    const coverage_prefix = [_]u8{ keys.replay_namespace, 0xff, keys.derived_coverage_kind };
    return std.mem.startsWith(u8, key, &coverage_prefix) or std.mem.startsWith(u8, key, @import("artifact_coverage_epoch.zig").prefix) or
        keys.isEmbeddingArtifactKey(key) or keys.isDerivedEmbeddingArtifactKey(key) or
        keys.isChunkArtifactRecordKey(key) or keys.isAssetArtifactKey(key) or
        @import("artifact_generation_scope.zig").isKey(key) or
        @import("artifact_generation_scope.zig").isHead(key) or
        keys.isDocumentUnitArtifactRecordKey(key) or keys.isSummaryArtifactKey(key) or
        keys.isResolutionArtifactKey(key) or @import("online_graph_artifacts.zig").isKey(key);
}

pub fn requireLegacyMaterialization(txn: anytype, key: []const u8) !void {
    if (requiresOrderedMaterialization(key) and try authority(txn) != null) return error.ArtifactCatalogDrift;
}

/// Content and timestamp identify the prepared input; its commit position also
/// rejects delete/reinsert ABA even when both content and timestamp are reused.
pub const Source = struct {
    document_key: []const u8,
    exists: bool = true,
    content_digest: Digest,
    timestamp: u64,
    /// Null only for baseline rows predating producer authority activation.
    /// Native clocks and data-Raft positions remain distinct authority domains.
    input_position: ?Position,
};
pub const ArtifactSource = struct {
    key: []const u8,
    /// Null certifies absence, including a prior deletion's revision stamp.
    content_digest: ?Digest,
    input_position: ?Position,
    source_index: u32,
};
pub const Mutation = struct {
    family: Family,
    key: []const u8,
    value: ?[]const u8,
    source_index: u32,
};
/// A leader-discovered primary-key page. Discovery is not progress: only the
/// ordered owner transaction may install its obligations and advance cursor.
pub const BaselinePage = struct {
    observed_term: u64,
    observed_index: u64,
    expected_cursor: []const u8,
    next_cursor: []const u8,
    upper_bound: []const u8,
    row_keys: []const []const u8,
    at_end: bool,

    pub fn validate(self: BaselinePage) !void {
        if (self.observed_term == 0 or self.observed_index == 0 or self.row_keys.len > 128 or
            self.expected_cursor.len > max_cursor_bytes or self.next_cursor.len > max_cursor_bytes or self.upper_bound.len > max_cursor_bytes or
            std.mem.order(u8, self.next_cursor, self.upper_bound) == .gt)
            return error.InvalidBatchRequest;
        const order = std.mem.order(u8, self.next_cursor, self.expected_cursor);
        if (order == .lt or (!self.at_end and order != .gt)) return error.InvalidBatchRequest;
        var previous = self.expected_cursor;
        var remaining: usize = if (self.row_keys.len == 1) @max(2 * 1024 * 1024, self.row_keys[0].len) else 2 * 1024 * 1024;
        for (self.row_keys) |key| {
            if (key.len > max_cursor_bytes or !keys.isStoredSourceRowKey(key) or std.mem.order(u8, key, previous) != .gt or
                std.mem.order(u8, key, self.next_cursor) == .gt) return error.InvalidBatchRequest;
            remaining = std.math.sub(usize, remaining, key.len) catch return error.InvalidBatchRequest;
            previous = key;
        }
    }
};
/// An off-lock validation result, fenced by the durable mutation epoch and
/// exact scan cursor. Only the ordered transaction may advance this result.
pub const ValidationPage = struct {
    mutation_epoch: u64,
    expected_cursor: []const u8,
    next_cursor: []const u8,
    at_end: bool,
    repair_documents: []const []const u8,

    pub fn validate(self: ValidationPage) !void {
        if (self.expected_cursor.len > max_cursor_bytes or self.next_cursor.len > max_cursor_bytes or self.repair_documents.len > 128) return error.InvalidBatchRequest;
        const order = std.mem.order(u8, self.next_cursor, self.expected_cursor);
        if (order == .lt or (!self.at_end and order != .gt)) return error.InvalidBatchRequest;
        var remaining: usize = if (self.repair_documents.len == 1) @max(2 * 1024 * 1024, self.repair_documents[0].len) else 2 * 1024 * 1024;
        for (self.repair_documents) |document| {
            if (document.len > max_cursor_bytes) return error.InvalidBatchRequest;
            remaining = std.math.sub(usize, remaining, document.len) catch return error.InvalidBatchRequest;
        }
    }
};
pub const CensusPage = struct {
    document_key: []const u8,
    chunk_name: []const u8,
    visits: u32 = 128,
    bytes: u32 = 64 * 1024,
    before: Digest,
    after: Digest,
    pub fn validate(self: CensusPage) !void {
        if (self.document_key.len > max_cursor_bytes or self.chunk_name.len == 0 or self.chunk_name.len > 1024 * 1024 or
            self.visits == 0 or self.visits > 128 or self.bytes == 0 or self.bytes > 64 * 1024 or std.mem.eql(u8, &self.before, &self.after)) return error.InvalidBatchRequest;
    }
};
/// A portable request to verify one bounded prefix of the required-stream plan.
/// Claims exclude receiver-local root and obligation counters; they never
/// substitute for that receiver's own durable evidence.
pub const CompletionPage = struct {
    group_producers: bool = false,
    document_key: []const u8,
    visits: u32,
    bytes: u32,
    before: Digest,
    after: Digest,
    pub fn validate(self: CompletionPage) !void {
        if (self.group_producers and !@import("group_source_identity.zig").isAnchor(self.document_key)) return error.InvalidBatchRequest;
        if (self.document_key.len > max_cursor_bytes or
            self.visits == 0 or self.visits > 128 or self.bytes == 0 or self.bytes > 64 * 1024 or
            std.mem.eql(u8, &self.before, &self.after)) return error.InvalidBatchRequest;
    }
};
pub const ChunkGeneration = struct {
    spec: [252]u8,
    previous: ?@import("artifact_chunk_manifest.zig").Manifest = null,
    /// Each retirement page has its own immutable transport identity.
    retired_through: ?u32 = null,
};
/// The scan selects one revision per document. No source or provider bytes
/// enter the control command. The worker matches the target again immediately
/// before dispatch, even after leadership changes.
pub const InvocationPage = struct {
    generation: u64,
    catalog_revision: u64 = 0,
    rows: []const Row,

    pub const Row = struct { document: []const u8, target: Digest };

    pub const max_rows = 1000;
    pub const page_bytes = 512 * 1024;

    // Each retained worker group owns a copy of the producer name even
    // when a journal page stores it only once.
    pub fn retainedBytes(name: []const u8, document: []const u8) usize {
        return (4 + @sizeOf(@import("types.zig").ModelRotation.InvocationTarget)) +| name.len +| document.len;
    }
};

/// Short-lived admission observations are independent of output proofs.
/// Keep 16 recent requests in each of 4096 buckets, including under key
/// churn or concurrent advances starting at the same document. Eviction
/// can make a response ambiguous but must never acknowledge different work.
pub const ReplayProbe = struct {
    digest: Digest,
    after: u64 = 0,

    const prefix = "\x00\x00__artifact_publication__:invocation-request:";
    const record_len = @sizeOf(Digest) + @sizeOf(u64);
    const capacity = 16 * record_len;

    pub fn init(command: *const Command) ReplayProbe {
        std.debug.assert(command.mode == .request_invocation);
        return .{ .digest = command.publication_digest };
    }

    fn key(self: ReplayProbe) [prefix.len + 2]u8 {
        return prefix.* ++ [2]u8{ self.digest[0], self.digest[1] & 0x0f };
    }

    fn bucket(self: ReplayProbe, txn: anytype) ![]const u8 {
        const raw = txn.get(&self.key()) catch |err| if (err == error.NotFound) return "" else return err;
        if (raw.len == 0 or raw.len > capacity or raw.len % record_len != 0) return error.ArtifactCatalogCorrupt;
        return raw;
    }

    // Repeating an identical selection after a failed provider must
    // observe a new journal entry, even if the target is unchanged.
    pub fn acceptedIndex(self: ReplayProbe, txn: anytype) !u64 {
        var records = try self.bucket(txn);
        while (records.len != 0) : (records = records[record_len..]) {
            if (std.mem.eql(u8, records[0..32], &self.digest))
                return std.mem.readInt(u64, records[32..record_len], .little);
        }
        return 0;
    }

    pub fn stage(self: ReplayProbe, txn: anytype, index: u64) !void {
        var raw: [capacity]u8 = undefined;
        raw[0..32].* = self.digest;
        std.mem.writeInt(u64, raw[32..record_len], index, .little);
        var used: usize = record_len;
        var prior = try self.bucket(txn);
        while (prior.len != 0 and used < capacity) : (prior = prior[record_len..]) {
            if (std.mem.eql(u8, prior[0..32], &self.digest)) continue;
            @memcpy(raw[used..][0..record_len], prior[0..record_len]);
            used += record_len;
        }
        try txn.put(&self.key(), raw[0..used]);
    }
};

test "ordered artifact inventory model replay observes overlapping advances with bounded history" {
    const Bucket = struct {
        data: [ReplayProbe.capacity]u8 = undefined,
        len: usize = 0,

        pub fn get(self: *@This(), _: []const u8) ![]const u8 {
            if (self.len == 0) return error.NotFound;
            return self.data[0..self.len];
        }

        pub fn put(self: *@This(), _: []const u8, value: []const u8) !void {
            @memcpy(self.data[0..value.len], value);
            self.len = value.len;
        }
    };
    var bucket: Bucket = .{};
    const original = ReplayProbe{ .digest = @splat(0) };
    var other = original;
    try original.stage(&bucket, 1);
    for (2..17) |i| {
        other.digest[31] = @intCast(i);
        try std.testing.expectEqual(@as(u64, 0), try other.acceptedIndex(&bucket));
        try other.stage(&bucket, i);
    }
    try std.testing.expectEqual(ReplayProbe.capacity, bucket.len);
    try std.testing.expectEqual(@as(u64, 1), try original.acceptedIndex(&bucket));
    try other.stage(&bucket, 17);
    try std.testing.expectEqual(@as(u64, 17), try other.acceptedIndex(&bucket));
    try std.testing.expectEqual(@as(u64, 1), try original.acceptedIndex(&bucket));
    other.digest[31] = 18;
    try other.stage(&bucket, 18);
    try std.testing.expectEqual(@as(u64, 0), try original.acceptedIndex(&bucket));
    try std.testing.expectEqual(ReplayProbe.capacity, bucket.len);
    bucket.len -= 1;
    try std.testing.expectError(error.ArtifactCatalogCorrupt, other.acceptedIndex(&bucket));
}

/// The protocol-29 invocation envelope shares its optional fields
/// between the transport and stored proof. Older envelopes used bit 0
/// alone. Reject unknown bits so neither decoder loses alignment.
pub const InvocationFlags = packed struct(u8) {
    execution: bool = false,
    input: bool = false,
    reserved: u6 = 0,

    pub fn encode(value: anytype) u8 {
        return @bitCast(InvocationFlags{ .execution = value.execution_identity != null, .input = value.invocation_input != null });
    }

    pub fn decode(byte: u8) ?InvocationFlags {
        const flags: InvocationFlags = @bitCast(byte);
        return if (flags.reserved == 0) flags else null;
    }
};

pub const Command = struct {
    /// Null for ordinary work. Zero selects all review reasons.
    extraction_review_mask: ?u8 = null,
    extraction_model_binding: ?@import("types.zig").ModelRotation.Binding = null,
    extraction_model_revision: u64 = 0,
    extraction_digest_only: bool = false,
    extraction_guarded_all: bool = false,
    mode: enum(u8) { activate, publish, baseline, validate_inputs, census, complete_streams, reconcile_units, append_chunks, prune_chunks, request_extraction, request_invocation = 10 } = .publish,
    producer_kind: enum { index, enrichment, resolver, graph, promotion } = .index,
    namespace: Namespace,
    authority_epoch: u64,
    catalog_digest: Digest,
    producer_name: []const u8,
    producer_generation: u64,
    execution_identity: ?Digest = null,
    /// Identity of an actual direct provider invocation. Independent of
    /// vector revisions and rendered context, which can change separately.
    invocation_digest: ?Digest = null,
    /// The rendered producer input and immutable recipe at dispatch.
    /// Distinct from the complete causal read set used for acceptance.
    invocation_input: ?Digest = null,
    invocation_replay: ?InvocationPage = null,
    producer_artifact_name: []const u8 = "",
    /// Empty for document-wide work; otherwise the exact logical chunk/unit
    /// input guard. Distinct units never replace each other's receipts.
    producer_scope_key: []const u8 = "",
    sources: []const Source,
    artifact_sources: []const ArtifactSource = &.{},
    /// Physical compare-and-swap read set, not inference dependencies. A
    /// successful publication changes these values itself.
    mutation_preconditions: []const ArtifactSource = &.{},
    mutations: []const Mutation,
    publication_digest: Digest,
    baseline: ?BaselinePage = null,
    validation: ?ValidationPage = null,
    census: ?CensusPage = null,
    completion: ?CompletionPage = null,
    chunk_generation: ?ChunkGeneration = null,

    pub fn planAuthority(self: Command) Authority {
        return .{ .namespace = self.namespace, .epoch = self.authority_epoch, .catalog_digest = self.catalog_digest };
    }

    pub fn requestInvocation(owner: Authority, name: []const u8, page: InvocationPage) Command {
        var command: Command = .{
            .mode = .request_invocation,
            .producer_kind = .enrichment,
            .namespace = owner.namespace,
            .authority_epoch = owner.epoch,
            .catalog_digest = owner.catalog_digest,
            .producer_name = name,
            .producer_artifact_name = name,
            .producer_generation = owner.epoch,
            .invocation_replay = page,
            .sources = &.{},
            .mutations = &.{},
            .publication_digest = undefined,
        };
        command.publication_digest = command.digest();
        return command;
    }

    pub fn adoptsRepair(self: Command) bool {
        return self.mode == .request_extraction and self.artifact_sources.len == 1 and
            @import("artifact_seed_chunks.zig").isRepairKey(self.artifact_sources[0].key);
    }

    pub fn omitsExtraction(self: Command) bool {
        return self.mode == .publish and self.chunk_generation != null and self.mutations.len == 2 and
            self.mutations[0].value == null and keys.isAssetArtifactKey(self.mutations[0].key);
    }

    /// Omission can retire an old replay receipt in the same transaction.
    /// The accepted proof observes the resulting absence. Preparation
    /// requires the original receipt in the sorted output preconditions
    /// and the writer checks those as well.
    pub fn priorArtifactInputs(self: Command) []const ArtifactSource {
        if (self.omitsExtraction() and self.mutation_preconditions.len == 3) return &.{};
        return self.artifact_sources;
    }

    /// Retained unit references and proofs over an older directory
    /// require the same reader floor as ordered page repair. This applies
    /// to whole commands and to the beginning of a fragmented upload.
    pub fn requiresRepairReader(self: Command) bool {
        if (self.adoptsRepair() or self.omitsExtraction()) return true;
        const page = self.chunk_generation orelse return false;
        if (self.mode == .append_chunks)
            return (@import("artifact_chunk_staging.zig").retainedAppendBytes(self) catch return true) != 0;
        if (self.mode != .publish) return false;
        const spec = @import("artifact_chunk_generation.zig").Spec.decode(&page.spec) catch return true;
        return spec.authority.epoch != self.authority_epoch;
    }

    pub fn requiresModelReader(self: Command) bool {
        return self.mode == .request_invocation or self.invocation_digest != null or self.extraction_model_binding != null or self.extraction_guarded_all;
    }

    pub fn requiresLocalPlan(self: Command) bool {
        return switch (self.mode) {
            .census, .complete_streams, .reconcile_units => true,
            else => false,
        };
    }

    /// Dependencies participate in the immutable read set but do not earn a
    /// producer receipt. Only documents owning an authored output (including
    /// an explicit deletion) represent completed work for this stream.
    pub fn outputSources(self: Command) !std.StaticBitSet(max_source_documents) {
        if (self.sources.len > max_source_documents or self.mutations.len == 0) return error.InvalidBatchRequest;
        var result = std.StaticBitSet(max_source_documents).empty;
        for (self.mutations) |effect| {
            if (effect.source_index >= self.sources.len) return error.InvalidBatchRequest;
            result.set(effect.source_index);
        }
        return result;
    }

    pub fn jsonStringify(self: @This(), stream: anytype) !void {
        try @import("artifact_publication_wire.zig").write(self, stream);
    }
    pub fn jsonParse(alloc: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
        return @import("artifact_publication_wire.zig").parse(alloc, source, options);
    }
    pub fn jsonParseFromValue(alloc: std.mem.Allocator, value: std.json.Value, options: std.json.ParseOptions) !@This() {
        return @import("artifact_publication_wire.zig").parseValue(alloc, value, options);
    }

    pub fn digest(self: Command) Digest {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly-artifact-publication-v1\x00");
        bytes(&hash, @tagName(self.mode));
        if (self.invocation_replay) |page| {
            number(&hash, page.generation);
            if (page.catalog_revision != 0) {
                hash.update("invocation-catalog-revision\x00");
                number(&hash, page.catalog_revision);
            }
            number(&hash, page.rows.len);
            for (page.rows) |row| {
                bytes(&hash, row.document);
                hash.update(&row.target);
            }
        }
        if (self.extraction_model_binding) |binding| {
            hash.update("extraction-model-binding-v1\x00");
            hash.update(&binding);
            if (self.extraction_model_revision != 0) {
                hash.update("extraction-catalog-revision\x00");
                number(&hash, self.extraction_model_revision);
            }
        }
        if (self.extraction_guarded_all) hash.update("extraction-guarded-all-v1\x00");
        if (self.extraction_digest_only) hash.update("extraction-page-digests-v1\x00");
        if (self.extraction_review_mask) |mask| {
            hash.update("extraction-review-v1\x00");
            hash.update(&.{mask});
        }
        bytes(&hash, @tagName(self.producer_kind));
        hash.update(&self.namespace);
        number(&hash, self.authority_epoch);
        hash.update(&self.catalog_digest);
        bytes(&hash, self.producer_name);
        number(&hash, self.producer_generation);
        bytes(&hash, self.producer_artifact_name);
        bytes(&hash, self.producer_scope_key);
        if (self.execution_identity) |value| {
            hash.update("execution-identity-v1\x00");
            hash.update(&value);
        }
        if (self.invocation_digest) |value| {
            hash.update("direct-invocation-v1\x00");
            hash.update(&value);
        }
        if (self.invocation_input) |value| {
            hash.update("direct-invocation-input-v1\x00");
            hash.update(&value);
        }
        number(&hash, self.sources.len);
        for (self.sources) |source| {
            bytes(&hash, source.document_key);
            hash.update(&.{@intFromBool(source.exists)});
            hash.update(&source.content_digest);
            number(&hash, source.timestamp);
            hash.update(&positionBytes(source.input_position));
        }
        hashArtifactSources(&hash, self.artifact_sources);
        hashArtifactSources(&hash, self.mutation_preconditions);
        number(&hash, self.mutations.len);
        for (self.mutations) |mutation| {
            bytes(&hash, @tagName(mutation.family));
            bytes(&hash, mutation.key);
            number(&hash, mutation.source_index);
            hash.update(&.{@intFromBool(mutation.value != null)});
            if (mutation.value) |value| bytes(&hash, value);
        }
        hash.update(&.{@intFromBool(self.baseline != null)});
        if (self.baseline) |page| {
            number(&hash, page.observed_term);
            number(&hash, page.observed_index);
            bytes(&hash, page.expected_cursor);
            bytes(&hash, page.next_cursor);
            bytes(&hash, page.upper_bound);
            hash.update(&.{@intFromBool(page.at_end)});
            number(&hash, page.row_keys.len);
            for (page.row_keys) |key| bytes(&hash, key);
        }
        hash.update(&.{@intFromBool(self.validation != null)});
        if (self.validation) |page| {
            number(&hash, page.mutation_epoch);
            bytes(&hash, page.expected_cursor);
            bytes(&hash, page.next_cursor);
            hash.update(&.{@intFromBool(page.at_end)});
            number(&hash, page.repair_documents.len);
            for (page.repair_documents) |document| bytes(&hash, document);
        }
        hash.update(&.{@intFromBool(self.census != null)});
        if (self.census) |page| {
            bytes(&hash, page.document_key);
            bytes(&hash, page.chunk_name);
            number(&hash, page.visits);
            number(&hash, page.bytes);
            hash.update(&page.before);
            hash.update(&page.after);
        }
        hash.update(&.{@intFromBool(self.completion != null)});
        if (self.completion) |page| {
            if (page.group_producers) hash.update("antfly:group-producer-completion:v1:");
            bytes(&hash, page.document_key);
            number(&hash, page.visits);
            number(&hash, page.bytes);
            hash.update(&page.before);
            hash.update(&page.after);
        }
        if (self.chunk_generation) |page| {
            hash.update("antfly:staged-chunks:v2:");
            hash.update(&page.spec);
            hash.update(&.{@intFromBool(page.previous != null)});
            if (page.previous) |previous| hash.update(&previous.encode());
            hash.update(&.{@intFromBool(page.retired_through != null)});
            if (page.retired_through) |cursor| number(&hash, cursor);
        }
        var out: Digest = undefined;
        hash.final(&out);
        return out;
    }

    fn hashArtifactSources(hash: *std.crypto.hash.Blake3, inputs: []const ArtifactSource) void {
        number(hash, inputs.len);
        for (inputs) |source| {
            bytes(hash, source.key);
            number(hash, source.source_index);
            hash.update(&.{@intFromBool(source.content_digest != null)});
            if (source.content_digest) |digest_value| hash.update(&digest_value);
            hash.update(&positionBytes(source.input_position));
        }
    }

    /// Provider outputs are deliberately excluded. A winning result is
    /// canonical only for this complete immutable input read-set.
    pub fn inputDigest(self: Command) Digest {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly-producer-input-set-v1\x00");
        if (self.execution_identity) |value| {
            hash.update("execution-identity-v1\x00");
            hash.update(&value);
        }
        if (self.invocation_digest) |value| {
            hash.update("direct-invocation-v1\x00");
            hash.update(&value);
        }
        if (self.invocation_input) |value| {
            hash.update("direct-invocation-input-v1\x00");
            hash.update(&value);
        }
        number(&hash, self.sources.len);
        for (self.sources) |source| {
            bytes(&hash, source.document_key);
            hash.update(&.{@intFromBool(source.exists)});
            hash.update(&source.content_digest);
            number(&hash, source.timestamp);
            hash.update(&positionBytes(source.input_position));
        }
        hashArtifactSources(&hash, self.artifact_sources);
        // A model replay selects an output revision. Two attempts against
        // that revision must agree, but a later explicit full replay can
        // legitimately run the same model against its successor. Ordinary
        // producers retain their original precondition-independent identity.
        if (self.invocation_digest != null) hashArtifactSources(&hash, self.mutation_preconditions);
        var result: Digest = undefined;
        hash.final(&result);
        return result;
    }

    /// Structural validation is shared by proposal and apply. Family-specific
    /// codecs and catalog consumer authorization are checked by the owner too.
    pub fn validate(self: Command, alloc: std.mem.Allocator) !void {
        return self.validatePublication(alloc, .proposal);
    }

    /// A prepared direct write commits source and output in one transaction.
    /// Only its local proof builder may omit the asynchronous output guard.
    pub fn validatePublication(self: Command, alloc: std.mem.Allocator, mode: enum { proposal, prepared }) !void {
        if ((self.mode == .request_invocation) != (self.invocation_replay != null)) return error.InvalidBatchRequest;
        if (self.invocation_input != null and self.invocation_digest == null) return error.InvalidBatchRequest;
        if (self.extraction_model_revision != 0 and self.extraction_model_binding == null) return error.InvalidBatchRequest;
        if (self.extraction_model_binding) |binding| {
            if (@import("artifact_reprocess_intent.zig").ModelSelection.decode(&binding) == null or self.extraction_digest_only or self.extraction_review_mask != null or self.mode != .request_extraction or self.mutation_preconditions.len != 2) return error.InvalidBatchRequest;
        }
        if (self.extraction_guarded_all and (self.extraction_model_binding != null or self.extraction_review_mask != null or
            self.extraction_digest_only or self.mode != .request_extraction or self.mutation_preconditions.len != 2)) return error.InvalidBatchRequest;
        if (self.extraction_digest_only and self.extraction_review_mask != null) return error.InvalidBatchRequest;
        if ((self.extraction_review_mask != null or self.extraction_digest_only) and (self.mode != .request_extraction or self.mutation_preconditions.len != 2)) return error.InvalidBatchRequest;
        if (self.invocation_digest != null) {
            if (self.mode != .publish or self.producer_kind != .enrichment or self.producer_scope_key.len != 0 or
                self.mutations.len != 1 or self.mutations[0].family != .document_artifact or self.mutations[0].value == null or
                !keys.isAssetArtifactKey(self.mutations[0].key) or !keys.matchesAssetArtifactName(self.mutations[0].key, self.producer_artifact_name)) return error.InvalidBatchRequest;
            switch (mode) {
                .proposal => if (self.mutation_preconditions.len != 1 or
                    !std.mem.eql(u8, self.mutations[0].key, self.mutation_preconditions[0].key)) return error.InvalidBatchRequest,
                .prepared => if (self.mutation_preconditions.len != 0 or self.artifact_sources.len != 0 or
                    self.sources.len != 1 or self.execution_identity != null) return error.InvalidBatchRequest,
            }
        }
        if (self.execution_identity != null) {
            // Index vectors bind the deployed model revision; enrichment
            // assets built from context sources bind the rendered context.
            const family: @FieldType(Mutation, "family") = switch (self.producer_kind) {
                .index => if (self.producer_scope_key.len == 0) .base_vector else .derived_vector,
                .enrichment => .document_artifact,
                else => return error.InvalidBatchRequest,
            };
            if (self.mode != .publish) return error.InvalidBatchRequest;
            if (self.mutations.len > 1) {
                if (self.producer_kind != .index or self.mutation_preconditions.len != self.mutations.len or
                    !isRevisionBoundChunkVectorSet(self.producer_scope_key, self.producer_artifact_name, self.mutations)) return error.InvalidBatchRequest;
            } else if ((self.producer_kind == .enrichment and self.producer_scope_key.len != 0) or
                (self.producer_scope_key.len == 0 and self.sources.len != 1) or self.mutation_preconditions.len != 1 or self.mutations.len != 1 or
                self.mutations[0].family != family or !std.mem.eql(u8, self.mutations[0].key, self.mutation_preconditions[0].key)) return error.InvalidBatchRequest;
        }
        if (self.authority_epoch == 0 or std.mem.allEqual(u8, &self.namespace, 0) or
            std.mem.allEqual(u8, &self.catalog_digest, 0)) return error.InvalidBatchRequest;
        if (self.mode == .baseline) {
            try (self.baseline orelse return error.InvalidBatchRequest).validate();
        } else if (self.baseline != null) return error.InvalidBatchRequest;
        if (self.mode == .validate_inputs) {
            try (self.validation orelse return error.InvalidBatchRequest).validate();
        } else if (self.validation != null) return error.InvalidBatchRequest;
        if (self.mode == .complete_streams) {
            try (self.completion orelse return error.InvalidBatchRequest).validate();
        } else if (self.completion != null) return error.InvalidBatchRequest;
        if (self.mode == .census or self.mode == .reconcile_units) {
            try (self.census orelse return error.InvalidBatchRequest).validate();
            if (self.mode == .reconcile_units and (self.producer_kind != .enrichment or self.producer_scope_key.len != 0)) return error.InvalidBatchRequest;
            if ((self.producer_kind != .index and self.producer_kind != .enrichment) or self.producer_generation == 0 or
                self.producer_name.len == 0 or self.producer_name.len > 1024 * 1024 or
                self.producer_artifact_name.len == 0 or self.producer_artifact_name.len > 1024 * 1024 or
                self.producer_scope_key.len > max_cursor_bytes or self.sources.len != 0 or self.artifact_sources.len != 0 or
                self.mutation_preconditions.len != 0 or self.mutations.len != 0 or
                !std.mem.eql(u8, &self.publication_digest, &self.digest())) return error.InvalidBatchRequest;
            if (self.producer_kind == .index) {
                if (self.producer_scope_key.len != 0) return error.InvalidBatchRequest;
            } else {
                if (self.producer_generation != self.authority_epoch or
                    !std.mem.eql(u8, self.producer_name, self.producer_artifact_name) or
                    !std.mem.eql(u8, self.producer_name, self.census.?.chunk_name)) return error.InvalidBatchRequest;
            }
            return;
        } else if (self.census != null) return error.InvalidBatchRequest;
        if (self.chunk_generation != null or self.mode == .append_chunks or self.mode == .prune_chunks) {
            if (self.chunk_generation == null or (self.mode != .publish and self.mode != .append_chunks and self.mode != .prune_chunks) or
                self.producer_kind != .enrichment or self.producer_scope_key.len != 0 or
                self.producer_generation != self.authority_epoch or !std.mem.eql(u8, self.producer_name, self.producer_artifact_name)) return error.InvalidBatchRequest;
            if ((self.mode == .append_chunks) != (self.chunk_generation.?.previous != null)) return error.InvalidBatchRequest;
            if ((self.mode == .prune_chunks) != (self.chunk_generation.?.retired_through != null)) return error.InvalidBatchRequest;
            if (self.mode == .append_chunks and self.mutations.len > 128) return error.InvalidBatchRequest;
            if (self.mode == .prune_chunks and self.mutations.len != 0) return error.InvalidBatchRequest;
        }
        if (self.invocation_replay) |page| {
            if (mode != .proposal or self.producer_kind != .enrichment or self.producer_scope_key.len != 0 or
                self.producer_generation == 0 or self.producer_generation != self.authority_epoch or
                self.producer_name.len == 0 or self.producer_name.len > 1024 * 1024 or
                !std.mem.eql(u8, self.producer_name, self.producer_artifact_name) or
                std.mem.allEqual(u8, &self.namespace, 0) or std.mem.allEqual(u8, &self.catalog_digest, 0) or
                self.sources.len != 0 or self.artifact_sources.len != 0 or self.mutation_preconditions.len != 0 or self.mutations.len != 0 or
                page.generation > std.math.maxInt(i64) or page.rows.len == 0 or page.rows.len > InvocationPage.max_rows) return error.InvalidBatchRequest;
            // A single long key may fill a page. Bound the aggregate of
            // normal keys and reject duplicate or out-of-order witnesses.
            var remaining: usize = if (page.rows.len == 1) max_cursor_bytes + InvocationPage.retainedBytes(self.producer_name, "") else InvocationPage.page_bytes;
            // Previously admitted, unstamped pages used a 48-byte target.
            // Preserve that wire limit when recovering an old log.
            if (page.catalog_revision == 0 and page.rows.len > 1) remaining += page.rows.len * @sizeOf(u64);
            var previous: ?[]const u8 = null;
            for (page.rows) |row| {
                if (previous) |key| if (std.mem.order(u8, key, row.document) != .lt) return error.InvalidBatchRequest;
                try consume(&remaining, InvocationPage.retainedBytes(self.producer_name, row.document));
                previous = row.document;
            }
            if (!std.mem.eql(u8, &self.publication_digest, &self.digest())) return error.InvalidBatchRequest;
            return;
        }
        if (self.mode == .request_extraction) {
            if (self.adoptsRepair() and (self.mutation_preconditions.len != 2 or self.artifact_sources[0].content_digest == null or
                self.artifact_sources[0].input_position != null or self.extraction_model_binding != null or
                self.extraction_review_mask != null or self.extraction_digest_only or self.extraction_guarded_all))
                return error.InvalidBatchRequest;
            if (self.producer_kind != .enrichment or self.producer_scope_key.len != 0 or
                self.producer_generation != self.authority_epoch or !std.mem.eql(u8, self.producer_name, self.producer_artifact_name) or
                self.sources.len != 1 or !self.sources[0].exists or self.artifact_sources.len != 1 or
                (self.mutation_preconditions.len != 0 and self.mutation_preconditions.len != 2) or self.mutations.len != 0) return error.InvalidBatchRequest;
        } else if (self.mode != .publish and self.mode != .append_chunks and self.mode != .prune_chunks) {
            if (self.producer_kind != .index) return error.InvalidBatchRequest;
            if (self.producer_scope_key.len != 0) return error.InvalidBatchRequest;
            if (self.mutation_preconditions.len != 0) return error.InvalidBatchRequest;
            if (self.producer_name.len != 0 or self.producer_artifact_name.len != 0 or self.producer_generation != 0 or self.sources.len != 0 or self.artifact_sources.len != 0 or self.mutations.len != 0 or
                !std.mem.eql(u8, &self.publication_digest, &self.digest())) return error.InvalidBatchRequest;
            return;
        }
        if ((self.producer_generation == 0 and self.producer_kind != .resolver) or
            self.producer_name.len == 0 or self.producer_artifact_name.len == 0 or self.sources.len == 0 or
            self.sources.len > max_source_documents or (self.mutations.len == 0 and self.mode != .prune_chunks and self.mode != .append_chunks and self.mode != .request_extraction) or
            self.artifact_sources.len > max_source_documents or self.mutation_preconditions.len > max_source_documents - self.artifact_sources.len or
            self.mutations.len > max_mutations or
            std.mem.allEqual(u8, &self.namespace, 0) or
            std.mem.allEqual(u8, &self.catalog_digest, 0)) return error.InvalidBatchRequest;
        var remaining: usize = max_payload_bytes;
        var identities: usize = max_identity_bytes;
        try consume(&identities, self.producer_name.len);
        try consume(&identities, self.producer_artifact_name.len);
        try consume(&identities, self.producer_scope_key.len);
        try validateScopeGuard(alloc, self.producer_scope_key, self.artifact_sources);
        var documents: std.StringHashMapUnmanaged(void) = .empty;
        defer documents.deinit(alloc);
        for (self.sources, 0..) |source, source_order| {
            if (source.document_key.len > max_cursor_bytes) return error.InvalidBatchRequest;
            if (source.exists) {
                if (source.timestamp == 0) return error.InvalidBatchRequest;
            } else if (source.timestamp != 0 or !std.mem.allEqual(u8, &source.content_digest, 0) or source.input_position == null) return error.InvalidBatchRequest;
            if (source_order != 0 and std.mem.order(u8, self.sources[source_order - 1].document_key, source.document_key) != .lt) return error.InvalidBatchRequest;
            if (source.input_position) |position| position.requireNamespace(namespaceFromBytes(self.namespace)) catch return error.InvalidBatchRequest;
            try consume(&identities, source.document_key.len);
            if ((try documents.getOrPut(alloc, source.document_key)).found_existing) return error.InvalidBatchRequest;
        }
        var mutations: std.StringHashMapUnmanaged(void) = .empty;
        defer mutations.deinit(alloc);
        for ([_][]const ArtifactSource{ self.artifact_sources, self.mutation_preconditions }, 0..) |guards, set| {
            mutations.clearRetainingCapacity();
            for (guards, 0..) |source, source_order| {
                // The repair record can authorize only a one-time adoption.
                // Ordinary publications continue to guard the receipt.
                if (source.source_index >= self.sources.len or
                    (!guardedArtifactKey(source.key) and !(set == 0 and self.adoptsRepair()))) return error.InvalidBatchRequest;
                if (source_order != 0 and std.mem.order(u8, guards[source_order - 1].key, source.key) != .lt) return error.InvalidBatchRequest;
                try consume(&identities, source.key.len);
                if (source.input_position) |position| position.requireNamespace(namespaceFromBytes(self.namespace)) catch return error.InvalidBatchRequest;
                if ((try mutations.getOrPut(alloc, source.key)).found_existing) return error.InvalidBatchRequest;
                const document = try @import("artifact_publication_owner.zig").documentAlloc(alloc, source.key);
                defer alloc.free(document);
                if (!std.mem.eql(u8, document, self.sources[source.source_index].document_key)) return error.InvalidBatchRequest;
            }
        }
        mutations.clearRetainingCapacity();
        for (self.mutations) |mutation| {
            if (mutation.source_index >= self.sources.len or mutation.key.len == 0) return error.InvalidBatchRequest;
            try consume(&identities, mutation.key.len);
            if (mutation.value) |value| try consume(&remaining, value.len);
            if ((try mutations.getOrPut(alloc, mutation.key)).found_existing) return error.InvalidBatchRequest;
            const document = try @import("artifact_publication_owner.zig").documentAlloc(alloc, mutation.key);
            defer alloc.free(document);
            if (!std.mem.eql(u8, document, self.sources[mutation.source_index].document_key)) return error.InvalidBatchRequest;
            // A document prefix alone never authorizes primary rows, identity,
            // leases, catalog metadata, or arbitrary system records.
            const staged_head = self.mode == .publish and self.chunk_generation != null and mutation.family == .document_artifact and @import("artifact_generation_scope.zig").isHead(mutation.key);
            if (!staged_head and !validFamilyKey(mutation.family, mutation.key)) return error.InvalidBatchRequest;
            if (!self.sources[mutation.source_index].exists and mutation.value != null) {
                if (staged_head) {
                    const spec = @import("artifact_chunk_generation.zig").Spec.decode(mutation.value.?) catch return error.InvalidBatchRequest;
                    if (spec.output.count != 0) return error.InvalidBatchRequest;
                    continue;
                }
                // A deleted chunk source can retain only an authenticated
                // empty inventory, never live members. Producer preparation
                // additionally checks ownership and complete tail retirement.
                if (self.producer_kind == .enrichment and mutation.family == .document_artifact and @import("artifact_chunk_manifest.zig").isKey(mutation.key)) {
                    const manifest = @import("artifact_chunk_manifest.zig").Manifest.decode(mutation.value.?) catch return error.InvalidBatchRequest;
                    if (manifest.count != 0) return error.InvalidBatchRequest;
                    continue;
                }
                // Graph cleanup retains exact empty state/count witnesses,
                // preventing retries from mistaking cleaned-up ownership for
                // an inventory that still needs reconstruction. Neither can
                // resurrect edges or unverified segmented state.
                if (self.producer_kind != .graph or mutation.family != .graph) return error.InvalidBatchRequest;
                if (keys.isGraphAssetStateRootKey(mutation.key) and
                    keys.matchesGraphAssetStateIndexName(mutation.key, self.producer_name) and
                    @import("graph_asset_state.zig").isEmptyForGeneration(mutation.value.?, self.producer_generation)) continue;
                const count_key = try keys.graphEdgeContenderCountKeyAlloc(alloc, document, self.producer_name);
                defer alloc.free(count_key);
                if (!std.mem.eql(u8, count_key, mutation.key)) return error.InvalidBatchRequest;
                const count = @import("graph_edge_contender.zig").decodeVisibleCount(mutation.value.?, self.producer_generation) catch return error.InvalidBatchRequest;
                if (count == null or count.? != 0) return error.InvalidBatchRequest;
            }
        }
        if (!std.mem.eql(u8, &self.publication_digest, &self.digest())) return error.InvalidBatchRequest;
    }
};

pub const history_limit: u64 = 4096;
const history_head_key = "\x00\x00__artifact_publication__:history-head";
const history_prefix = "\x00\x00__artifact_publication__:history:";
pub const HistoryEvent = struct {
    sequence: u64,
    namespace: Namespace,
    authority_epoch: u64,
    producer_generation: u64,
    source_count: u32,
    catalog_digest: Digest,
    publication_digest: Digest,
    source_digest: Digest,
};

pub const HistoryRead = struct {
    namespace: Namespace,
    root_generation: u64,
    after: ?u64 = null,

    pub fn validateObservation(self: HistoryRead, value: HistoryObservation, minimum_applied_index: ?u64) !void {
        if (self.root_generation != value.root_generation or !std.mem.eql(u8, &self.namespace, &value.namespace))
            return error.HistoryResynchronizationRequired;
        if (minimum_applied_index) |minimum| {
            if (minimum == 0 or (value.applied_index orelse 0) < minimum) return error.StorageReadTemporarilyUnavailable;
        } else if (value.applied_index != null) return error.HistoryCorrupt;
        const after = self.after orelse {
            if (value.event != null) return error.HistoryCorrupt;
            return;
        };
        if (after > value.latest or after < value.latest -| history_limit) return error.ChangefeedResynchronizationRequired;
        if (after == value.latest) {
            if (value.event != null) return error.HistoryCorrupt;
            return;
        }
        const event = value.event orelse return error.HistoryCorrupt;
        if (event.sequence != after + 1 or !std.mem.eql(u8, &event.namespace, &self.namespace) or
            event.authority_epoch == 0 or event.producer_generation == 0 or event.source_count == 0 or event.source_count > max_source_documents or
            std.mem.allEqual(u8, &event.catalog_digest, 0) or std.mem.allEqual(u8, &event.publication_digest, 0) or std.mem.allEqual(u8, &event.source_digest, 0))
            return error.HistoryCorrupt;
    }
};
pub const OrderedHistoryRead = struct { request: HistoryRead, minimum_applied_index: u64 };
pub const max_history_read_bytes = 4096;
pub const HistoryObservation = struct {
    namespace: Namespace,
    root_generation: u64,
    latest: u64,
    applied_index: ?u64,
    event: ?HistoryEvent,
};

fn historyKey(sequence: u64) [history_prefix.len + 8]u8 {
    var key: [history_prefix.len + 8]u8 = undefined;
    @memcpy(key[0..history_prefix.len], history_prefix);
    std.mem.writeInt(u64, key[history_prefix.len..], sequence, .big);
    return key;
}

pub fn historyHead(txn: anytype) !u64 {
    const bytes_ = txn.get(history_head_key) catch |err| switch (err) {
        error.NotFound => return 0,
        else => return err,
    };
    if (bytes_.len != 8) return error.ArtifactCatalogCorrupt;
    return std.mem.readInt(u64, bytes_[0..8], .big);
}

pub fn historyAfter(a: std.mem.Allocator, txn: anytype, after: u64) !?HistoryEvent {
    const latest = try historyHead(txn);
    if (after > latest or after < latest -| history_limit) return error.ChangefeedResynchronizationRequired;
    if (after == latest) return null;
    const key = historyKey(after + 1);
    const encoded = txn.get(&key) catch |err| switch (err) {
        error.NotFound => return error.ArtifactCatalogCorrupt,
        else => return err,
    };
    const event = record_reader.parseFromSliceLeaky(HistoryEvent, a, encoded, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.ArtifactCatalogCorrupt,
    };
    if (event.sequence != after + 1 or event.authority_epoch == 0 or event.producer_generation == 0 or event.source_count == 0)
        return error.ArtifactCatalogCorrupt;
    return event;
}

/// Append only after all stable-source, catalog and final-output checks have
/// succeeded. The same write transaction makes output and history visible.
pub fn stageHistory(a: std.mem.Allocator, txn: anytype, command: Command) !void {
    if (command.mode != .publish) return error.InvalidBatchRequest;
    const sequence = try std.math.add(u64, try historyHead(txn), 1);
    var scope = std.crypto.hash.Blake3.init(.{});
    scope.update("antfly:artifact-history-sources:v1");
    const output = try command.outputSources();
    var docs = output.iterator(.{});
    while (docs.next()) |index| {
        const source = command.sources[index];
        bytes(&scope, source.document_key);
        scope.update(&source.content_digest);
        var stamp: [8]u8 = undefined;
        std.mem.writeInt(u64, &stamp, source.timestamp, .big);
        scope.update(&stamp);
    }
    var source_digest: Digest = undefined;
    scope.final(&source_digest);
    const event: HistoryEvent = .{
        .sequence = sequence,
        .namespace = command.namespace,
        .authority_epoch = command.authority_epoch,
        .producer_generation = command.producer_generation,
        .source_count = @intCast(output.count()),
        .catalog_digest = command.catalog_digest,
        .publication_digest = command.publication_digest,
        .source_digest = source_digest,
    };
    const body = try std.json.Stringify.valueAlloc(a, event, .{});
    defer a.free(body);
    try txn.put(&historyKey(sequence), body);
    if (sequence > history_limit) try txn.delete(&historyKey(sequence - history_limit));
    var head: [8]u8 = undefined;
    std.mem.writeInt(u64, &head, sequence, .big);
    try txn.put(history_head_key, &head);
}

pub const Receipt = struct { publication_digest: Digest, sequence: u64 };
pub const Rejection = enum(u8) {
    stale_source = 1,
    stale_catalog = 2,
    sealed_source = 3,
    invalid_output = 4,
    baseline_pending = 5,
    graph_cycle = 6,
    graph_constraint_capacity = 7,
    graph_constraint_pending = 8,

    pub fn preservesUpload(self: Rejection) bool {
        return switch (self) {
            .baseline_pending, .graph_constraint_capacity, .graph_constraint_pending => true,
            else => false,
        };
    }
};
// An ordered page may stop at the sender's time budget. Its bounds let a
// receiver rediscover the same page, but cannot certify any local work.
pub const RetryPage = struct { before: Digest, visits: u32, bytes: u32 };
pub const Rejected = struct { publication_digest: Digest, applied_index: u64, reason: Rejection, page: ?RetryPage = null };
const receipt_prefix = "\x00\x00__artifact_publication__:receipt:";
const receipt_bytes = 4 + 32 + 32 + 8 + 8 + Position.encoded_len + 32 + 32;
const input_prefix = "\x00\x00__artifact_publication__:input:";
const artifact_input_prefix = "\x00\x00__artifact_publication__:artifact-input:";
const materialization_prefix = "\x00\x00__artifact_publication__:materialization-input:";

/// Whole-document producer census witness, including absent/new unit scopes.
/// Unlike the primary input stamp, every visible owned artifact mutation moves
/// this position. Private upload/generation staging does not change visibility.
/// This is not a completion receipt or proof about cross-document dependencies.
pub fn materializationRevisionKey(namespace: Namespace, document: []const u8) [materialization_prefix.len + 32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-artifact-materialization-input-v1\x00");
    hash.update(&namespace);
    bytes(&hash, document);
    var result: [materialization_prefix.len + 32]u8 = undefined;
    @memcpy(result[0..materialization_prefix.len], materialization_prefix);
    hash.final(result[materialization_prefix.len..]);
    return result;
}

/// Exact local replay boundary of this owner's last visible mutation. A raw
/// physical/import write without a replay record has no projection entitlement;
/// an unrelated older journal tip must never be substituted for one.
pub const Materialization = struct {
    position: Position,
    replay_sequence: ?u64,
    pub const encoded_len = 4 + Position.encoded_len + 8;

    pub fn encode(self: Materialization) ![encoded_len]u8 {
        if (self.replay_sequence == 0 or self.replay_sequence == std.math.maxInt(u64)) return error.InvalidBatchRequest;
        var raw: [encoded_len]u8 = undefined;
        @memcpy(raw[0..4], "AMR1");
        @memcpy(raw[4..][0..Position.encoded_len], &try self.position.encode());
        std.mem.writeInt(u64, raw[4 + Position.encoded_len ..][0..8], self.replay_sequence orelse 0, .little);
        return raw;
    }

    pub fn decode(raw: []const u8, namespace: Namespace) !Materialization {
        if (raw.len != encoded_len or !std.mem.eql(u8, raw[0..4], "AMR1")) return error.ArtifactCatalogCorrupt;
        const position = Position.decode(raw[4..][0..Position.encoded_len]) catch return error.ArtifactCatalogCorrupt;
        position.requireNamespace(namespaceFromBytes(namespace)) catch return error.ArtifactCatalogCorrupt;
        const sequence = std.mem.readInt(u64, raw[4 + Position.encoded_len ..][0..8], .little);
        if (sequence == std.math.maxInt(u64)) return error.ArtifactCatalogCorrupt;
        return .{ .position = position, .replay_sequence = if (sequence == 0) null else sequence };
    }
};

test "ordered artifact inventory materialization boundary rejects invalid and foreign positions" {
    const namespace: Namespace = @splat(1);
    const state: Materialization = .{ .position = .{ .native = .{ .namespace = namespaceFromBytes(namespace), .sequence = 7 } }, .replay_sequence = 19 };
    const raw = try state.encode();
    try std.testing.expectEqualDeep(state, try Materialization.decode(&raw, namespace));
    var absent = state;
    absent.replay_sequence = null;
    try std.testing.expectEqualDeep(absent, try Materialization.decode(&try absent.encode(), namespace));
    try std.testing.expectError(error.ArtifactCatalogCorrupt, Materialization.decode(&raw, @splat(2)));
    for (0..raw.len) |len| try std.testing.expectError(error.ArtifactCatalogCorrupt, Materialization.decode(raw[0..len], namespace));
    var corrupt = raw;
    corrupt[0] ^= 1;
    try std.testing.expectError(error.ArtifactCatalogCorrupt, Materialization.decode(&corrupt, namespace));
    corrupt = raw;
    @memset(corrupt[4 + Position.encoded_len ..], 255);
    try std.testing.expectError(error.ArtifactCatalogCorrupt, Materialization.decode(&corrupt, namespace));
    absent.replay_sequence = 0;
    try std.testing.expectError(error.InvalidBatchRequest, absent.encode());
    absent.replay_sequence = std.math.maxInt(u64);
    try std.testing.expectError(error.InvalidBatchRequest, absent.encode());
}

pub fn materializationState(txn: anytype, namespace: Namespace, document: []const u8) !?Materialization {
    const raw = txn.get(&materializationRevisionKey(namespace, document)) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    return try Materialization.decode(raw, namespace);
}

pub fn materializationRevision(txn: anytype, namespace: Namespace, document: []const u8) !?Position {
    return if (try materializationState(txn, namespace, document)) |state| state.position else null;
}

pub fn artifactRevisionKey(namespace: Namespace, artifact_key: []const u8) [artifact_input_prefix.len + 32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-artifact-revision-v1\x00");
    hash.update(&namespace);
    bytes(&hash, artifact_key);
    var result: [artifact_input_prefix.len + 32]u8 = undefined;
    @memcpy(result[0..artifact_input_prefix.len], artifact_input_prefix);
    hash.final(result[artifact_input_prefix.len..]);
    return result;
}

const producer_scope_prefix = "\x00\x00__artifact_publication__:producer-scope-revision:v1:";
pub const ProducerScopeRevisionKey = [producer_scope_prefix.len + 32]u8;
pub fn producerScopeRevisionKey(namespace: Namespace, document: []const u8, stream: []const u8) ProducerScopeRevisionKey {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update(&namespace);
    bytes(&hash, document);
    bytes(&hash, stream);
    var key: ProducerScopeRevisionKey = undefined;
    @memcpy(key[0..producer_scope_prefix.len], producer_scope_prefix);
    hash.final(key[producer_scope_prefix.len..][0..32]);
    return key;
}
pub fn producerScopeRevision(txn: anytype, namespace: Namespace, document: []const u8, stream: []const u8) !?Position {
    const raw = txn.get(&producerScopeRevisionKey(namespace, document, stream)) catch |err| if (err == error.NotFound) return null else return err;
    const position = try Position.decode(raw);
    try position.requireNamespace(namespaceFromBytes(namespace));
    return position;
}

pub fn artifactRevision(txn: anytype, namespace: Namespace, artifact_key: []const u8) !?Position {
    const raw = txn.get(&artifactRevisionKey(namespace, artifact_key)) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    const position = Position.decode(raw) catch return error.ArtifactCatalogCorrupt;
    position.requireNamespace(namespaceFromBytes(namespace)) catch return error.ArtifactCatalogCorrupt;
    return position;
}

pub fn stageArtifactRevisions(alloc: std.mem.Allocator, txn: anytype, command: Command, position: Position) !void {
    try position.requireNamespace(namespaceFromBytes(command.namespace));
    const encoded = try position.encode();
    // Witness parsing belongs to the operation's allocator authority. Reuse
    // bounded scratch across mutations, including when alloc itself is an
    // arena whose individual frees cannot reclaim intermediate parser keys.
    var scratch = std.heap.ArenaAllocator.init(@import("antfly_platform").allocator.reclaimingScratch(alloc));
    defer scratch.deinit();
    for (command.mutations) |mutation| {
        _ = scratch.reset(.retain_capacity);
        try txn.put(&artifactRevisionKey(command.namespace, mutation.key), &encoded);
        if (try @import("artifact_vector_set.zig").forArtifactAlloc(scratch.allocator(), mutation.key)) |witness| {
            try txn.put(witness, &encoded);
            try txn.put(&artifactRevisionKey(command.namespace, witness), &encoded);
        }
    }
}

/// Bind a guarded auxiliary record (or tombstone) to its ordered write.
/// The caller compares the prior value and revision in this transaction.
pub fn stageArtifactRevision(txn: anytype, namespace: Namespace, artifact_key: []const u8, position: Position) !void {
    if (!guardedArtifactKey(artifact_key)) return error.InvalidBatchRequest;
    try position.requireNamespace(namespaceFromBytes(namespace));
    const encoded = try position.encode();
    try txn.put(&artifactRevisionKey(namespace, artifact_key), &encoded);
}

pub fn guardedArtifactKey(key_bytes: []const u8) bool {
    return guardedOutputKey(key_bytes) or keys.isAssetReprocessReceiptKey(key_bytes) or @import("artifact_seed_chunks.zig").isScalarSeedKey(key_bytes);
}

pub fn guardedOutputKey(key_bytes: []const u8) bool {
    if (@import("artifact_vector_set.zig").isKey(key_bytes)) return true;
    if (@import("group_source_identity.zig").isUnitContextEpochKey(key_bytes)) return true;
    // Head bytes are valid read-set witnesses, not generic artifact mutations.
    // Only the staged-output publication path may change generation visibility.
    if (@import("artifact_generation_scope.zig").isHead(key_bytes)) return true;
    inline for (std.meta.tags(Family)) |family| if (validFamilyKey(family, key_bytes)) return true;
    return false;
}

/// Scoped work must carry the exact inventory/head witness that authorized
/// its unit. Portable proof admission shares this rule with live publication.
pub fn validateScopeGuard(alloc: std.mem.Allocator, scope_key: []const u8, artifact_sources: []const ArtifactSource) !void {
    if (scope_key.len == 0) return;
    var scoped = (try @import("artifact_ids.zig").decodeArtifactRefAlloc(alloc, scope_key)) orelse return error.InvalidBatchRequest;
    defer scoped.deinit(alloc);
    if (scoped.kind != .chunk and !(scoped.kind == .asset and scoped.unit_id != null)) return error.InvalidBatchRequest;
    const head = if (scoped.kind == .chunk)
        try @import("artifact_chunk_manifest.zig").keyForMemberAlloc(alloc, scope_key)
    else
        try @import("artifact_extraction_generation.zig").headKeyAlloc(alloc, scoped.document_id, scoped.name);
    defer if (head) |key| alloc.free(key);
    if (scoped.kind == .chunk) if (head) |key| {
        key[keys.findComponentTerminator(key, 1).? + 2] = keys.producer_generation_head_kind;
    };
    for (artifact_sources) |source| {
        if (std.mem.eql(u8, source.key, scope_key)) return;
        if (head) |key| if (source.content_digest != null and std.mem.eql(u8, source.key, key)) return;
    }
    return error.InvalidBatchRequest;
}

test "ordered artifact inventory generation heads are read guards not generic mutation authority" {
    const alloc = std.testing.allocator;
    const chunks = @import("artifact_chunk_manifest.zig");
    const scope = try chunks.scopedKeyAlloc(alloc, "doc\x00", "producer\xff", "unit\x00");
    defer alloc.free(scope);
    const kind_offset = keys.findComponentTerminator(scope, 1).? + 2;
    scope[kind_offset] = keys.producer_generation_head_kind;
    try std.testing.expect(guardedArtifactKey(scope));
    try std.testing.expect(requiresOrderedMaterialization(scope));
    inline for (std.meta.tags(Family)) |family| try std.testing.expect(!validFamilyKey(family, scope));
    for ([_]u8{ keys.producer_generation_row_kind, keys.producer_generation_state_kind }) |kind| {
        scope[kind_offset] = kind;
        try std.testing.expect(!guardedArtifactKey(scope));
    }
    scope[kind_offset] = keys.producer_generation_head_kind;
    const malformed = try std.mem.concat(alloc, u8, &.{ scope, "suffix" });
    defer alloc.free(malformed);
    try std.testing.expect(!guardedArtifactKey(malformed));
}

/// Exclude mutable retry diagnostics, but bind the ordered command even
/// when a restored replica reuses a sequence and target generation.
pub fn guardDigest(key_bytes: []const u8, value: []const u8) !Digest {
    var result: Digest = undefined;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    if (keys.isAssetReprocessReceiptKey(key_bytes)) {
        const intent = @import("artifact_reprocess_intent.zig");
        hash.update(try intent.receiptIdentity(value));
        if (intent.orderedDigest(value)) |digest| hash.update(&digest);
    } else hash.update(value);
    hash.final(&result);
    return result;
}

pub fn validateArtifactSources(alloc: std.mem.Allocator, txn: anytype, namespace: Namespace, sources: []const Source, artifact_sources: []const ArtifactSource) !void {
    return validateArtifactSourcesWithBudget(alloc, txn, namespace, sources, artifact_sources, null);
}

pub fn validateArtifactSourcesWithBudget(alloc: std.mem.Allocator, txn: anytype, namespace: Namespace, sources: []const Source, artifact_sources: []const ArtifactSource, budget: ?*@import("../../graph/dag_validation.zig").Budget) !void {
    for (artifact_sources) |source| {
        if (budget) |limit| try limit.checkpoint();
        if (source.source_index >= sources.len or !guardedArtifactKey(source.key)) return error.InvalidBatchRequest;
        const document = try @import("artifact_publication_owner.zig").documentAlloc(alloc, source.key);
        defer alloc.free(document);
        if (!std.mem.eql(u8, document, sources[source.source_index].document_key)) return error.InvalidBatchRequest;
        if (!std.meta.eql(try artifactRevision(txn, namespace, source.key), source.input_position)) return error.EnrichmentSourceChanged;
        const raw = txn.get(source.key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (raw) |value| {
            const expected = source.content_digest orelse return error.EnrichmentSourceChanged;
            if (budget) |limit| try limit.consume(.bytes, value.len);
            const actual = try guardDigest(source.key, value);
            if (!std.mem.eql(u8, &expected, &actual)) return error.EnrichmentSourceChanged;
        } else if (source.content_digest != null) return error.EnrichmentSourceChanged;
    }
}

/// Capture one owned physical primary input in the caller's read snapshot.
/// AROW bytes remain physical here; cross-owner adoption uses logical proofs.
pub fn capturePrimarySource(alloc: std.mem.Allocator, txn: anytype, namespace: Namespace, document: []const u8) !Source {
    const doc_key = try keys.documentKeyAlloc(alloc, document);
    defer alloc.free(doc_key);
    const row_key = try keys.relationalRowKeyAlloc(alloc, document);
    defer alloc.free(row_key);
    const doc = txn.get(doc_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    const row = txn.get(row_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (doc != null and row != null) return error.EnrichmentSourceChanged;
    const raw = doc orelse row orelse return error.EnrichmentSourceChanged;
    var digest_value: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(raw, &digest_value, .{});
    const ttl_key = try keys.ttlKeyAlloc(alloc, document);
    defer alloc.free(ttl_key);
    const ttl = txn.get(ttl_key) catch |err| switch (err) {
        error.NotFound => return error.EnrichmentSourceChanged,
        else => return err,
    };
    const timestamp = @import("../ttl.zig").writeVersion(ttl) orelse return error.EnrichmentSourceChanged;
    if (timestamp == 0) return error.EnrichmentSourceChanged;
    const position = try inputRevision(txn, namespace, document);
    return .{ .document_key = try alloc.dupe(u8, document), .content_digest = digest_value, .timestamp = timestamp, .input_position = position };
}

pub fn capturePrimaryTombstoneSource(alloc: std.mem.Allocator, txn: anytype, namespace: Namespace, document: []const u8) !Source {
    const position = (try inputRevision(txn, namespace, document)) orelse return error.EnrichmentSourceChanged;
    const source: Source = .{ .document_key = document, .exists = false, .content_digest = @splat(0), .timestamp = 0, .input_position = position };
    try validateSources(alloc, txn, namespace, (&source)[0..1]);
    return .{ .document_key = try alloc.dupe(u8, document), .exists = false, .content_digest = @splat(0), .timestamp = 0, .input_position = position };
}

pub fn inputRevisionKey(namespace: Namespace, document: []const u8) [input_prefix.len + 32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-artifact-input-v1\x00");
    hash.update(&namespace);
    bytes(&hash, document);
    var result: [input_prefix.len + 32]u8 = undefined;
    @memcpy(result[0..input_prefix.len], input_prefix);
    hash.final(result[input_prefix.len..]);
    return result;
}

pub fn inputRevision(txn: anytype, namespace: Namespace, document: []const u8) !?Position {
    return inputRevisionAt(txn, namespace, inputRevisionKey(namespace, document));
}

pub fn inputRevisionAt(txn: anytype, namespace: Namespace, key: @TypeOf(inputRevisionKey(@splat(0), ""))) !?Position {
    const raw = txn.get(&key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    const revision = Position.decode(raw) catch return error.ArtifactCatalogCorrupt;
    revision.requireNamespace(namespaceFromBytes(namespace)) catch return error.ArtifactCatalogCorrupt;
    return revision;
}

fn positionBytes(position: ?Position) [Position.encoded_len]u8 {
    return if (position) |value| value.encode() catch @as([Position.encoded_len]u8, @splat(0)) else @splat(0);
}

/// One slot per namespace/producer incarnation/document, not one slot per
/// attempt. Retrying a lost response does not grow an unbounded receipt log.
pub const ReceiptKey = [receipt_prefix.len + 32]u8;
pub const RejectionKey = [receipt_prefix.len + 33]u8;

pub fn receiptKey(command: Command, source: Source) ReceiptKey {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-artifact-publication-receipt-v1\x00");
    hash.update(&command.namespace);
    number(&hash, command.authority_epoch);
    bytes(&hash, @tagName(command.producer_kind));
    bytes(&hash, command.producer_name);
    number(&hash, command.producer_generation);
    bytes(&hash, command.producer_artifact_name);
    bytes(&hash, command.producer_scope_key);
    bytes(&hash, source.document_key);
    var result: [receipt_prefix.len + 32]u8 = undefined;
    @memcpy(result[0..receipt_prefix.len], receipt_prefix);
    hash.final(result[receipt_prefix.len..]);
    return result;
}

const RejectionSlot = enum(u8) { retry = 0xff, cycle = 0xfe, output_cycle = 0xfd };

fn responseSource(command: Command) Source {
    return if (command.sources.len != 0) command.sources[0] else .{
        .document_key = "",
        .content_digest = @splat(0),
        .timestamp = 0,
        .input_position = null,
    };
}

fn rejectionKeyForSource(command: Command, source: Source, slot: RejectionSlot) [receipt_prefix.len + 33]u8 {
    var key: [receipt_prefix.len + 33]u8 = undefined;
    @memcpy(key[0 .. key.len - 1], &receiptKey(command, source));
    key[key.len - 1] = @backingInt(slot);
    return key;
}

pub fn rejectionKey(command: Command) RejectionKey {
    return rejectionSlotKey(command, .retry);
}

fn rejectionSlotKey(command: Command, slot: RejectionSlot) RejectionKey {
    // Completion controls have no sources or producer name. Their receiver
    // may need to finish many ordered commands after physical adoption. Keep
    // one retry per document and pass, independent of other control replies.
    if (slot == .retry and command.mode == .complete_streams and command.completion != null) {
        const page = command.completion.?;
        return completionRetryKey(command.namespace, command.authority_epoch, page.group_producers, page.document_key);
    }
    return rejectionKeyForSource(command, responseSource(command), slot);
}

fn completionRetryKey(namespace: Namespace, epoch: u64, grouped: bool, document: []const u8) RejectionKey {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly-artifact-completion-retry-v1\x00");
    hash.update(&namespace);
    number(&hash, epoch);
    number(&hash, @intFromBool(grouped));
    bytes(&hash, document);
    var key: RejectionKey = undefined;
    @memcpy(key[0..receipt_prefix.len], receipt_prefix);
    hash.final(key[receipt_prefix.len..][0..32]);
    key[key.len - 1] = @backingInt(RejectionSlot.retry);
    return key;
}

pub fn completionRetryPage(txn: anytype, active: Authority, document: []const u8) !?RetryPage {
    const key = completionRetryKey(active.namespace, active.epoch, false, document);
    const rejection = (try readRejectionSlot(txn, &key, .retry)) orelse return null;
    return rejection.page;
}

/// A separate bounded response slot must never overwrite accepted provenance
/// when a delayed old command is rejected after a newer source was published.
pub fn stageRejection(txn: anytype, command: Command, index: u64, reason: Rejection) !void {
    if (index == 0) return error.InvalidBatchRequest;
    var raw: [77]u8 = undefined;
    @memcpy(raw[0..4], "APX1");
    raw[4] = @backingInt(reason);
    @memcpy(raw[5..37], &command.publication_digest);
    std.mem.writeInt(u64, raw[37..45], index, .little);
    if (reason == .baseline_pending and command.mode == .complete_streams and !command.completion.?.group_producers) {
        const page = command.completion.?;
        try page.validate();
        var pending: [117]u8 = undefined;
        @memcpy(pending[0..4], "ACR1");
        @memcpy(pending[4..45], raw[4..45]);
        @memcpy(pending[45..77], &page.before);
        std.mem.writeInt(u32, pending[77..81], page.visits, .little);
        std.mem.writeInt(u32, pending[81..85], page.bytes, .little);
        std.crypto.hash.Blake3.hash(pending[0..85], pending[85..117], .{});
        return txn.put(&rejectionKey(command), &pending);
    }
    std.crypto.hash.Blake3.hash(raw[0..45], raw[45..77], .{});
    if (reason != .graph_cycle) return txn.put(&rejectionSlotKey(command, .retry), &raw);
    _ = try stageCycleSlot(txn, command, responseSource(command), .cycle, index, &raw);
    if (command.producer_kind != .graph) return;
    const owners = try command.outputSources();
    for (command.sources, 0..) |source, source_index| {
        if (!owners.isSet(source_index)) continue;
        if (!try stageCycleSlot(txn, command, source, .output_cycle, index, &raw)) continue;
        // Epochs change on unrelated catalog updates. A held downstream
        // certificate must still observe a later rejection of this output.
        _ = try stageCycleSlot(txn, graphOutputScope(command), source, .output_cycle, index, &raw);
        try @import("artifact_graph_failure.zig").stage(txn, command, source, index);
    }
}

fn stageCycleSlot(txn: anytype, command: Command, source: Source, slot: RejectionSlot, index: u64, raw: *const [77]u8) !bool {
    const key = rejectionKeyForSource(command, source, slot);
    if (try readRejectionSlot(txn, &key, slot)) |existing| {
        // Preserve the first terminal response and keep newer source failures.
        if (std.mem.eql(u8, &existing.publication_digest, &command.publication_digest) or existing.applied_index >= index) return false;
    }
    try txn.put(&key, raw);
    return true;
}

/// Read the last terminal DAG rejection for the command's response slot.
pub fn latestGraphCycle(txn: anytype, command: Command) !?Rejected {
    return readRejectionSlot(txn, &rejectionSlotKey(command, .cycle), .cycle);
}

pub fn latestGraphCycleForSource(txn: anytype, command: Command, source: Source) !?Rejected {
    return readRejectionSlot(txn, &rejectionKeyForSource(command, source, .output_cycle), .output_cycle);
}

fn graphOutputScope(command: Command) Command {
    var scope = command;
    // Real publication authorities always have a positive epoch.
    scope.authority_epoch = 0;
    return scope;
}

/// Point fence for a previously accepted graph output in this Raft history.
pub const GraphOutputFence = struct {
    rejection_key: RejectionKey,
    scope_key: RejectionKey,
    accepted_index: u64,

    pub fn init(command: Command, source: Source, position: Position) ?GraphOutputFence {
        if (command.producer_kind != .graph or position != .raft) return null;
        return .{
            .rejection_key = rejectionKeyForSource(command, source, .output_cycle),
            .scope_key = rejectionKeyForSource(graphOutputScope(command), source, .output_cycle),
            .accepted_index = position.raft.index,
        };
    }

    pub fn requireCurrent(self: GraphOutputFence, txn: anytype) !void {
        // Older stored failures have only the epoch-bound slot.
        for ([_]*const RejectionKey{ &self.scope_key, &self.rejection_key }) |key| {
            const rejection = (try readRejectionSlot(txn, key, .output_cycle)) orelse continue;
            if (rejection.applied_index >= self.accepted_index) return error.EnrichmentSourceChanged;
        }
    }
};

fn matchingGraphCycle(txn: anytype, command: Command) !?Rejected {
    if (try latestGraphCycle(txn, command)) |cycle| {
        if (std.mem.eql(u8, &command.publication_digest, &cycle.publication_digest)) return cycle;
    }
    if (command.producer_kind != .graph or command.mode != .publish) return null;
    const owners = try command.outputSources();
    for (command.sources, 0..) |source, source_index| {
        if (!owners.isSet(source_index)) continue;
        if (try latestGraphCycleForSource(txn, command, source)) |cycle| {
            if (std.mem.eql(u8, &command.publication_digest, &cycle.publication_digest)) return cycle;
        }
    }
    return null;
}

pub fn requireUnrejectedGraphCandidate(txn: anytype, command: Command) !void {
    if (command.producer_kind == .graph and try matchingGraphCycle(txn, command) != null) return error.GraphCycle;
}

pub fn rejected(txn: anytype, command: Command) !?Rejected {
    if (try matchingGraphCycle(txn, command)) |cycle| return cycle;
    return matchingRetryRejection(txn, command);
}

fn matchingRetryRejection(txn: anytype, command: Command) !?Rejected {
    const response = (try readRejectionSlot(txn, &rejectionKey(command), .retry)) orelse blk: {
        // Older stores shared one response slot across all completion pages.
        // A newer scoped response always wins, even for a different digest.
        if (command.mode != .complete_streams) return null;
        break :blk (try readRejectionSlot(txn, &rejectionKeyForSource(command, responseSource(command), .retry), .retry)) orelse return null;
    };
    return if (std.mem.eql(u8, &command.publication_digest, &response.publication_digest)) response else null;
}

/// Clear only the accepted command in the same transaction as its effects.
/// A matching historical receipt must not resurface after scoped deletion.
pub fn clearRetryRejection(txn: anytype, command: Command) !void {
    try clearMatchingRetrySlot(txn, rejectionKey(command), command.publication_digest);
    if (command.mode == .complete_streams) {
        try clearMatchingRetrySlot(txn, rejectionKeyForSource(command, responseSource(command), .retry), command.publication_digest);
    }
}

fn clearMatchingRetrySlot(txn: anytype, key: RejectionKey, digest: Digest) !void {
    const response = (try readRejectionSlot(txn, &key, .retry)) orelse return;
    if (std.mem.eql(u8, &digest, &response.publication_digest)) try txn.delete(&key);
}

pub fn rejectedAt(txn: anytype, key: RejectionKey, publication_digest: Digest) !?Rejected {
    var cycle_key = key;
    cycle_key[cycle_key.len - 1] = @backingInt(RejectionSlot.cycle);
    if (try readRejectionSlot(txn, &cycle_key, .cycle)) |cycle| {
        if (std.mem.eql(u8, &cycle.publication_digest, &publication_digest)) return cycle;
    }
    const response = (try readRejectionSlot(txn, &key, .retry)) orelse return null;
    return if (std.mem.eql(u8, &response.publication_digest, &publication_digest)) response else null;
}

fn readRejectionSlot(txn: anytype, key: []const u8, slot: RejectionSlot) !?Rejected {
    const raw = txn.get(key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    const retry = raw.len == 117 and std.mem.eql(u8, raw[0..4], "ACR1");
    if (!retry and (raw.len != 77 or !std.mem.eql(u8, raw[0..4], "APX1"))) return error.ArtifactCatalogCorrupt;
    var digest: Digest = undefined;
    const end = raw.len - digest.len;
    std.crypto.hash.Blake3.hash(raw[0..end], &digest, .{});
    if (!std.mem.eql(u8, &digest, raw[end..])) return error.ArtifactCatalogCorrupt;
    const reason = std.enums.fromInt(Rejection, raw[4]) orelse return error.ArtifactCatalogCorrupt;
    const index = std.mem.readInt(u64, raw[37..45], .little);
    if (index == 0) return error.ArtifactCatalogCorrupt;
    if ((reason == .graph_cycle) != (slot != .retry)) return error.ArtifactCatalogCorrupt;
    var rejected_page: ?RetryPage = null;
    if (retry) {
        const visits = std.mem.readInt(u32, raw[77..81], .little);
        const size = std.mem.readInt(u32, raw[81..85], .little);
        if (reason != .baseline_pending or visits == 0 or visits > 128 or size == 0 or size > 64 * 1024) return error.ArtifactCatalogCorrupt;
        rejected_page = .{ .before = raw[45..77].*, .visits = visits, .bytes = size };
    }
    return .{ .publication_digest = raw[5..37].*, .applied_index = index, .reason = reason, .page = rejected_page };
}

pub fn readReceipt(txn: anytype, command: Command, source: Source) !?Receipt {
    return ReceiptSet.init(command).read(txn, source);
}

/// One logical read-set digest per command, not per source receipt. Commands
/// with many source documents otherwise perform quadratic hashing under the
/// writer admission lock. The borrowed command must remain immutable.
pub const ReceiptSet = struct {
    command: Command,
    input_digest: Digest,

    pub fn init(command: Command) ReceiptSet {
        return .{ .command = command, .input_digest = command.inputDigest() };
    }

    pub fn read(self: ReceiptSet, txn: anytype, source: Source) !?Receipt {
        return readReceiptWithDigest(txn, self.command, source, self.input_digest);
    }

    /// Compare every output owner's accepted receipt at one storage cut.
    /// Other inputs can be read dependencies without owning an output.
    pub fn alreadyPublished(self: ReceiptSet, txn: anytype) !bool {
        const owners = try self.command.outputSources();
        var complete = true;
        for (self.command.sources, 0..) |source, index| {
            if (!owners.isSet(index)) continue;
            const receipt = (try self.read(txn, source)) orelse {
                complete = false;
                continue;
            };
            if (!std.mem.eql(u8, &receipt.publication_digest, &self.command.publication_digest))
                return error.EnrichmentSourceChanged;
        }
        return complete;
    }
};

fn readReceiptWithDigest(txn: anytype, command: Command, source: Source, input_digest: Digest) !?Receipt {
    const raw = (try verifiedReceiptBytes(txn, receiptKey(command, source))) orelse return null;
    if (!std.mem.eql(u8, raw[36..68], &source.content_digest) or
        std.mem.readInt(u64, raw[68..76], .little) != source.timestamp or
        !std.mem.eql(u8, raw[84 .. 84 + Position.encoded_len], &positionBytes(source.input_position)) or
        !std.mem.eql(u8, raw[84 + Position.encoded_len ..][0..32], &input_digest)) return null;
    return try receiptFromVerifiedBytes(raw);
}

pub fn receiptAt(txn: anytype, key: ReceiptKey) !?Receipt {
    const raw = (try verifiedReceiptBytes(txn, key)) orelse return null;
    return try receiptFromVerifiedBytes(raw);
}

fn verifiedReceiptBytes(txn: anytype, key: ReceiptKey) !?[]const u8 {
    const raw = txn.get(&key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (raw.len != receipt_bytes or !std.mem.eql(u8, raw[0..4], "APR2")) return error.ArtifactCatalogCorrupt;
    var digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(raw[0 .. receipt_bytes - 32], &digest, .{});
    if (!std.mem.eql(u8, raw[receipt_bytes - 32 ..], &digest)) return error.ArtifactCatalogCorrupt;
    return raw;
}

fn receiptFromVerifiedBytes(raw: []const u8) !Receipt {
    const sequence = std.mem.readInt(u64, raw[76..84], .little);
    if (sequence == 0) return error.ArtifactCatalogCorrupt;
    return .{ .publication_digest = raw[4..36].*, .sequence = sequence };
}

pub fn stageReceipts(txn: anytype, command: Command, sequence: u64) !void {
    const owners = try command.outputSources();
    return stageSelectedReceipts(txn, command, command.inputDigest(), owners, sequence);
}

/// Adopted APF3 proofs have authenticated effects but no replayable mutation
/// bodies. Their selected output-source set is supplied by the validated
/// proof, not synthesized from placeholder Mutation values. The caller must
/// revalidate inputs and postimages in this same writer transaction.
pub fn stageSelectedReceipts(txn: anytype, command: Command, input_digest: Digest, owners: std.StaticBitSet(max_source_documents), sequence: u64) !void {
    if (sequence == 0 or command.sources.len > max_source_documents) return error.InvalidBatchRequest;
    const track_dag = command.producer_kind == .graph and try LocalDagBinding.hasBindings(txn);
    for (command.sources, 0..) |source, source_index| {
        if (!owners.isSet(source_index)) continue;
        const key = receiptKey(command, source);
        var raw: [receipt_bytes]u8 = undefined;
        @memcpy(raw[0..4], "APR2");
        @memcpy(raw[4..36], &command.publication_digest);
        @memcpy(raw[36..68], &source.content_digest);
        std.mem.writeInt(u64, raw[68..76], source.timestamp, .little);
        std.mem.writeInt(u64, raw[76..84], sequence, .little);
        @memcpy(raw[84 .. 84 + Position.encoded_len], &positionBytes(source.input_position));
        @memcpy(raw[84 + Position.encoded_len ..][0..32], &input_digest);
        std.crypto.hash.Blake3.hash(raw[0 .. receipt_bytes - 32], raw[receipt_bytes - 32 ..], .{});
        try txn.put(&key, &raw);
        if (track_dag) try @import("artifact_graph_failure.zig").stageAcceptance(txn, command, source, sequence);
    }
    // A successful retry supersedes its temporary rejection, atomically with
    // acceptance. Do not erase another command's response in the shared slot.
    try clearRetryRejection(txn, command);
}

pub fn validateRequest(alloc: std.mem.Allocator, request: anytype) !void {
    const command = request.artifact_publication orelse return;
    try command.validate(alloc);
    const defaults: @TypeOf(request) = .{};
    inline for (@typeInfo(@TypeOf(request)).@"struct".field_names, @typeInfo(@TypeOf(request)).@"struct".field_types) |reflected_name, field_type| {
        if (comptime std.mem.eql(u8, reflected_name, "document_version_scheme")) continue;
        if (comptime std.mem.eql(u8, reflected_name, "bind_context_artifact_output") or
            std.mem.eql(u8, reflected_name, "record_context_artifact_audience")) continue;
        if (comptime !std.mem.eql(u8, reflected_name, "artifact_publication") and
            !std.mem.eql(u8, reflected_name, "sync_level") and !std.mem.eql(u8, reflected_name, "timestamp"))
        {
            if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                if (@field(request, reflected_name).len != 0) return error.InvalidBatchRequest;
            } else if (!@import("../control_field_defaults.zig").isolatedFieldMatchesDefault(reflected_name, @field(request, reflected_name), @field(defaults, reflected_name))) return error.InvalidBatchRequest;
        }
    }
}

/// Must run inside the same writer transaction as final publication. An empty
/// artifact source guard is never interpreted as a missing document permission.
pub fn validateSources(alloc: std.mem.Allocator, txn: anytype, namespace: Namespace, sources: []const Source) !void {
    return validateSourcesWithBudget(alloc, txn, namespace, sources, null);
}

pub fn validateSourcesWithBudget(alloc: std.mem.Allocator, txn: anytype, namespace: Namespace, sources: []const Source, budget: ?*@import("../../graph/dag_validation.zig").Budget) !void {
    for (sources) |source| {
        if (budget) |limit| try limit.checkpoint();
        if (!std.meta.eql(try inputRevision(txn, namespace, source.document_key), source.input_position)) return error.EnrichmentSourceChanged;
        const primary_key = try keys.documentKeyAlloc(alloc, source.document_key);
        defer alloc.free(primary_key);
        const relational_key = try keys.relationalRowKeyAlloc(alloc, source.document_key);
        defer alloc.free(relational_key);
        const primary = txn.get(primary_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        const relational = txn.get(relational_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (!source.exists) {
            if (source.input_position == null or primary != null or relational != null) return error.EnrichmentSourceChanged;
            continue;
        }
        if (primary != null and relational != null) return error.EnrichmentSourceChanged;
        const raw = primary orelse relational orelse return error.EnrichmentSourceChanged;
        if (budget) |limit| try limit.consume(.bytes, raw.len);
        var digest: Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(raw, &digest, .{});
        if (!std.mem.eql(u8, &digest, &source.content_digest)) return error.EnrichmentSourceChanged;
        const timestamp_key = try keys.ttlKeyAlloc(alloc, source.document_key);
        defer alloc.free(timestamp_key);
        const timestamp = txn.get(timestamp_key) catch |err| switch (err) {
            error.NotFound => return error.EnrichmentSourceChanged,
            else => return err,
        };
        if ((@import("../ttl.zig").writeVersion(timestamp) orelse return error.EnrichmentSourceChanged) != source.timestamp) return error.EnrichmentSourceChanged;
    }
}

pub const UploadRecoveryTick = struct {
    now_ns: u64,
    trigger: enum { maintenance, explicit },
};

pub const UploadRecoveryInvocation = struct {
    io: std.Io,
    now_ns: u64,
    inventory: @import("artifact_publication_transport.zig").RecoveryInventory,
    trigger: @FieldType(UploadRecoveryTick, "trigger"),
};

pub const UploadRecovery = struct {
    should_poll: *const fn (*anyopaque, UploadRecoveryTick) bool,
    recover: *const fn (*anyopaque, UploadRecoveryInvocation) anyerror!bool,
};

const owner_abi = @import("kernel_owner_abi");
pub const DispatchReceipt = owner_abi.ArtifactDispatchReceipt;
pub const WorkToken = owner_abi.ArtifactWorkToken;

pub const Dispatcher = struct {
    pub fn catalogRevision(self: Dispatcher) u64 {
        const revision = self.catalog_revision orelse return 0;
        // A single-threaded wasm32 reader has no concurrent publisher and
        // cannot issue a 64-bit atomic load. Keep the full revision width.
        return if (comptime @import("builtin").single_threaded) revision.* else @atomicLoad(u64, revision, .acquire);
    }

    const named = @import("../named_callback.zig");
    const native = @import("antfly_runtime_abi").native_abi;
    const RecoveryInvocation = struct {
        io: native.IoBorrow,
        now_ns: u64,
        inventory: @FieldType(UploadRecoveryInvocation, "inventory"),
        trigger: @FieldType(UploadRecoveryInvocation, "trigger"),
    };
    const RecoveryReceiver = *const fn (*anyopaque, @FieldType(UploadRecovery, "recover"), RecoveryInvocation) anyerror!bool;
    const EnqueueCallback = *const fn (*anyopaque, Namespace, []const u8) anyerror!void;
    const NativeCallbacks = struct { enqueue: EnqueueCallback, recover: RecoveryReceiver };
    const NativeBoundary = named.Boundary(NativeCallbacks);
    catalog_revision: ?*const u64 = null,
    callback_dispatch: named.Dispatch = NativeBoundary.local_dispatch,
    recovery_receiver: RecoveryReceiver = receiveRecovery,

    ptr: *anyopaque,
    /// Borrowed synchronous owner capability. Storage releases its snapshot
    /// before recovery; absence leaves external publication recovery inert.
    upload_recovery: ?UploadRecovery = null,
    /// No storage/apply lock may be held here. Success means bounded queue
    /// admission only; output remains pending until the local durable receipt.
    enqueue: ?*const fn (*anyopaque, Namespace, []const u8) anyerror!void = null,
    /// Compiled owner callbacks must transport stable semantic statuses.
    /// Zig's process-local error integers cannot cross compilation units.
    enqueue_status: ?*const fn (*anyopaque, *const Namespace, [*]const u8, usize) callconv(.c) @import("kernel_error_identity").Status = null,
    enqueue_tracked_status: ?*const fn (*anyopaque, *const Namespace, [*]const u8, usize, *DispatchReceipt) callconv(.c) @import("kernel_error_identity").Status = null,
    applied_fn: ?*const fn (*anyopaque, *DispatchReceipt.Applied) callconv(.c) void = null,

    acquire_work_status: ?*const fn (*anyopaque, *WorkToken) callconv(.c) owner_abi.Status = null,
    enqueue_owned_status: ?*const fn (*anyopaque, *const Namespace, [*]const u8, usize, *const WorkToken, *DispatchReceipt) callconv(.c) owner_abi.Status = null,
    work_token: ?WorkToken = null,

    /// Run before provider execution and outside storage/apply locks.
    pub fn acquireWork(self: Dispatcher) !?WorkToken {
        const acquire = self.acquire_work_status orelse return null;
        var token: WorkToken = @splat(0);
        @import("kernel_error_identity").statusToError(acquire(self.ptr, &token)) catch |err|
            return submissionError(err);
        return if (std.mem.allEqual(u8, &token, 0)) null else token;
    }

    pub fn appliedPosition(self: Dispatcher) DispatchReceipt.Applied {
        var applied: DispatchReceipt.Applied = .{};
        if (self.applied_fn) |observe| observe(self.ptr, &applied);
        return applied;
    }

    fn enqueueOwned(self: Dispatcher, namespace: Namespace, command: []const u8, token: *const WorkToken) !DispatchReceipt {
        const enqueue = self.enqueue_owned_status orelse return error.ArtifactPublicationPending;
        var receipt: DispatchReceipt = .{};
        errdefer receipt.release();
        try @import("kernel_error_identity").statusToError(enqueue(self.ptr, &namespace, command.ptr, command.len, token, &receipt));
        return receipt;
    }

    pub fn submitTracked(self: Dispatcher, namespace: Namespace, command: []const u8) !DispatchReceipt {
        if (self.work_token) |*token|
            return self.enqueueOwned(namespace, command, token) catch |err| return submissionError(err);
        const enqueue = self.enqueue_tracked_status orelse {
            try self.submit(namespace, command);
            return .{};
        };
        var receipt: DispatchReceipt = .{};
        errdefer receipt.release();
        @import("kernel_error_identity").statusToError(enqueue(self.ptr, &namespace, command.ptr, command.len, &receipt)) catch |err|
            return submissionError(err);
        return receipt;
    }

    pub fn enqueueCommand(self: Dispatcher, namespace: Namespace, command: []const u8) !void {
        // Forgoing receipt observation must never drop the producer fence.
        if (self.work_token) |*token| {
            var receipt = try self.enqueueOwned(namespace, command, token);
            receipt.release();
            return;
        }
        if (self.enqueue_status) |enqueue|
            return @import("kernel_error_identity").statusToError(enqueue(self.ptr, &namespace, command.ptr, command.len));
        const enqueue = self.enqueue orelse return error.ArtifactCatalogDrift;
        return NativeBoundary.call("enqueue", self.callback_dispatch, enqueue, .{ self.ptr, namespace, command });
    }

    fn receiveRecovery(ptr: *anyopaque, callback: @FieldType(UploadRecovery, "recover"), invocation: RecoveryInvocation) !bool {
        var receiver = try invocation.io.receive();
        return callback(ptr, .{ .io = receiver.io(), .now_ns = invocation.now_ns, .inventory = invocation.inventory, .trigger = invocation.trigger });
    }
    pub fn recoverUploads(self: Dispatcher, invocation: UploadRecoveryInvocation) !bool {
        const recovery = self.upload_recovery orelse return false;
        return NativeBoundary.call("recover", self.callback_dispatch, self.recovery_receiver, .{ self.ptr, recovery.recover, RecoveryInvocation{ .io = native.IoBorrow.init(&invocation.io), .now_ns = invocation.now_ns, .inventory = invocation.inventory, .trigger = invocation.trigger } });
    }
    /// Submit an already validated, bounded producer command. Queue/resource
    /// admission and leadership are transient control state, never evidence
    /// that inference failed or that this stream completed. Keep that boundary
    /// shared across asset, vector, graph and resolver callbacks.
    pub fn submit(self: Dispatcher, namespace: Namespace, command: []const u8) !void {
        self.enqueueCommand(namespace, command) catch |err| return submissionError(err);
    }

    fn submissionError(err: anyerror) anyerror {
        return switch (err) {
            error.ResourceLimitExceeded, error.ResourceBudgetExceeded, error.ResourceTemporarilyUnavailable, error.NotLeader => error.ArtifactPublicationPending,
            error.Canceled => error.EnrichmentRetryAborted,
            else => err,
        };
    }
};

test "ordered artifact inventory producer dispatch keeps all catalog revision bits" {
    var owner: u8 = 0;
    var dispatcher = Dispatcher{ .ptr = &owner };
    try std.testing.expectEqual(0, dispatcher.catalogRevision());
    var revision: u64 = (@as(u64, 1) << 40) + 7;
    dispatcher.catalog_revision = &revision;
    try std.testing.expectEqual(revision, dispatcher.catalogRevision());
    revision += 1;
    try std.testing.expectEqual(revision, dispatcher.catalogRevision());
}

test "ordered artifact inventory producer dispatch backpressure is not terminal inference failure" {
    const Harness = struct {
        failure: anyerror,
        fn enqueue(ptr: *anyopaque, _: Namespace, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.failure;
        }
    };
    var harness: Harness = .{ .failure = error.ResourceLimitExceeded };
    const dispatcher: Dispatcher = .{ .ptr = &harness, .enqueue = Harness.enqueue };
    for ([_]anyerror{ error.ResourceLimitExceeded, error.ResourceBudgetExceeded, error.ResourceTemporarilyUnavailable, error.NotLeader }) |failure| {
        harness.failure = failure;
        try std.testing.expectError(error.ArtifactPublicationPending, dispatcher.submit(@splat(1), "bounded command"));
    }
    harness.failure = error.Canceled;
    try std.testing.expectError(error.EnrichmentRetryAborted, dispatcher.submit(@splat(1), "bounded command"));
    harness.failure = error.OutOfMemory;
    try std.testing.expectError(error.OutOfMemory, dispatcher.submit(@splat(1), "bounded command"));
    harness.failure = error.InvalidBatchRequest;
    try std.testing.expectError(error.InvalidBatchRequest, dispatcher.submit(@splat(1), "bounded command"));
}

test "ordered artifact inventory producer dispatch preserves authority without a receipt" {
    const Harness = struct {
        owner: WorkToken = @splat(1),
        accepted: usize = 0,
        released: usize = 0,
        fn release(ctx: ?*anyopaque) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.released += 1;
        }
        fn owned(ptr: *anyopaque, _: *const Namespace, _: [*]const u8, _: usize, token: *const WorkToken, receipt: *DispatchReceipt) callconv(.c) owner_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            receipt.* = .{ .ctx = ptr, .release_fn = release };
            if (!std.mem.eql(u8, &self.owner, token)) return .not_leader;
            self.accepted += 1;
            return .ok;
        }
        fn unowned(_: *anyopaque, _: Namespace, _: []const u8) !void {
            return error.TestUnexpectedResult;
        }
    };
    var harness: Harness = .{};
    var dispatcher: Dispatcher = .{ .ptr = &harness, .work_token = harness.owner, .enqueue = Harness.unowned };
    try std.testing.expectError(error.ArtifactPublicationPending, dispatcher.submit(@splat(1), "missing callback"));
    dispatcher.enqueue_owned_status = Harness.owned;
    harness.owner = @splat(2);
    try std.testing.expectError(error.NotLeader, dispatcher.enqueueCommand(@splat(1), "old"));
    try std.testing.expectError(error.ArtifactPublicationPending, dispatcher.submit(@splat(1), "old"));
    try std.testing.expectError(error.ArtifactPublicationPending, dispatcher.submitTracked(@splat(1), "old"));
    try std.testing.expectEqual(0, harness.accepted);
    try std.testing.expectEqual(3, harness.released);
    dispatcher.work_token = harness.owner;
    try dispatcher.submit(@splat(1), "fresh");
    try std.testing.expectEqual(1, harness.accepted);
    try std.testing.expectEqual(4, harness.released);
}

test "privacy publication callback carries stable backpressure statuses" {
    const Identity = @import("kernel_error_identity");
    const Capture = struct {
        status: Identity.Status = .resource_limit_exceeded,
        fn raw(_: *anyopaque, _: Namespace, _: []const u8) anyerror!void {
            return error.TestUnexpectedResult;
        }
        fn stable(ptr: *anyopaque, _: *const Namespace, _: [*]const u8, _: usize) callconv(.c) Identity.Status {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.status;
        }
    };
    var capture: Capture = .{};
    const dispatcher: Dispatcher = .{ .ptr = &capture, .enqueue = Capture.raw, .enqueue_status = Capture.stable };
    try std.testing.expectError(error.ResourceLimitExceeded, dispatcher.enqueueCommand(@splat(1), "bounded"));
    try std.testing.expectError(error.ArtifactPublicationPending, dispatcher.submit(@splat(1), "bounded"));
    capture.status = .not_leader;
    try std.testing.expectError(error.ArtifactPublicationPending, dispatcher.submit(@splat(1), "bounded"));
    capture.status = .canceled;
    try std.testing.expectError(error.EnrichmentRetryAborted, dispatcher.submit(@splat(1), "bounded"));
    capture.status = .ok;
    try dispatcher.submit(@splat(1), "bounded");
}

pub const PreparedEffects = struct {
    arena: std.heap.ArenaAllocator,
    batch: @import("derived/derived_types.zig").DerivedBatch,
    graph_publication_digest: ?Digest = null,
    coverage: []const Coverage = &.{},
    chunk_fence: ?@import("artifact_chunk_publication.zig").Fence = null,
    extraction_arena: ?std.heap.ArenaAllocator = null,
    empty_extraction: ?*@import("artifact_extraction_generation.zig").Plan = null,
    extraction_projection: []const @import("../docstore.zig").KVPair = &.{},
    extraction_deletes: []const []const u8 = &.{},
    extraction_text: ?struct {
        targets: []const @import("derived/derived_types.zig").DerivedTargetRef,
        changed: []const []const u8 = &.{},
    } = null,
    chunk_vector_fence: ?@import("artifact_chunk_vector_publication.zig").Fence = null,
    asset_upstream_fences: []@import("artifact_asset_publication.zig").UpstreamFence = &.{},
    target_hints: ?[]const @import("derived/change_journal.zig").TargetHint = null,
    /// Retained directory metadata uses the same budget as transient page
    /// scopes. The caller owns the backing allocator through deinit, even
    /// when a writer guard rejects the prepared projection.
    pub fn extractionAllocator(self: *PreparedEffects, backing: std.mem.Allocator) std.mem.Allocator {
        if (self.extraction_arena == null) self.extraction_arena = .init(backing);
        return self.extraction_arena.?.allocator();
    }

    /// Directory membership is unique by construction. Encode its borrowed
    /// logical keys directly, without cloning page bodies or rebuilding sets
    /// of keys for each index. Only an inline executor needs document structs.
    pub fn encodeExtractionReplay(self: *PreparedEffects, alloc: std.mem.Allocator, apply_inline: bool) ![]u8 {
        const text = self.extraction_text.?;
        if (apply_inline) {
            const docs = try self.extractionAllocator(alloc).alloc(@import("derived/derived_types.zig").DerivedDocument, text.changed.len);
            for (docs, text.changed, 1..) |*doc, key, position| {
                doc.* = .{ .key = key, .action = .upsert, .targets = text.targets };
                doc.setTextPosition(std.math.cast(u24, position) orelse return error.InvalidDocVersion);
            }
            self.batch.documents = docs;
        }
        return @import("derived/change_journal.zig").encodeRecord(alloc, .{
            .changed_doc_keys = text.changed,
            .deleted_doc_keys = self.batch.deleted_keys,
            .changed_artifact_keys = self.batch.changed_artifact_keys,
            .target_hints = self.target_hints.?,
        });
    }

    /// Derive authority inputs from the authenticated final graph replay
    /// effects. The caller supplies the constrained index and edge type.
    pub fn dagReplacements(self: *@This(), index: []const u8, edge_type: []const u8) ![]const @import("../../graph/dag_authority.zig").Contributions.Replacement {
        return @import("dag_graph_effects.zig").collect(self.arena.allocator(), index, edge_type, self.batch.graph_writes, self.batch.graph_deletes);
    }

    /// Construct the authority vote for this immutable publication and
    /// reserved domain revision from the exact physical writer preview.
    /// The coordinator owns the pinned owner route.
    pub fn dagPrepare(
        self: *@This(),
        command: Command,
        table_identity: [16]u8,
        edge_type: []const u8,
        source: @import("dag_graph_effects.zig").PreparedSource,
        owner_epoch: u64,
        revision: u64,
    ) !?@import("../transactions.zig").DagDomainPrepare {
        const dag = @import("../../graph/dag_authority.zig");
        if (command.mode != .publish or command.producer_kind != .graph) return error.InvalidBatchRequest;
        const prepared_digest = self.graph_publication_digest orelse return error.InvalidBatchRequest;
        const versions = command.digest();
        if (!std.mem.eql(u8, &versions, &command.publication_digest) or
            !std.mem.eql(u8, &versions, &prepared_digest)) return error.InvalidBatchRequest;
        const domain_id = try dag.domain(table_identity, command.producer_generation, command.producer_name, edge_type);
        const effects = @import("dag_graph_effects.zig");
        const transaction = effects.publicationTransaction(versions);
        if (!std.mem.eql(u8, &source.namespace, &command.namespace)) return error.GraphConstraintOwnerChanged;
        const image = try effects.mergePreparedSources(self.arena.allocator(), domain_id, transaction, &.{source});
        if (image.replacements.len == 0) return null;
        return @import("../transactions.zig").DagDomainPrepare.fromSourceEffects(domain_id, owner_epoch, revision, transaction, image.versions, image.replacements);
    }

    /// Bind the guarded publication to the physical writer. Authority validation
    /// runs once, after the writer has staged all final primary effects.
    pub fn bindDagPublication(self: *const @This(), txn: anytype, command: Command) !void {
        if (command.mode != .publish or command.producer_kind != .graph) return;
        const bound = txn.artifact_inputs.dag_bindings orelse try LocalDagBinding.hasBindings(txn);
        txn.artifact_inputs.dag_bindings = bound;
        if (!bound) return;
        const prepared_digest = self.graph_publication_digest orelse return error.InvalidBatchRequest;
        if (!std.mem.eql(u8, &prepared_digest, &command.publication_digest) or
            !std.mem.eql(u8, &prepared_digest, &command.digest())) return error.InvalidBatchRequest;
        if (txn.artifact_inputs.dag_publication != null) return error.InvalidBatchRequest;
        txn.artifact_inputs.dag_publication = prepared_digest;
    }

    /// Join a generated publication to accepted authority votes before
    /// allowing its physical writer to install artifacts and coverage.
    /// Remote receipts must come from a trusted, route-fenced authority read.
    pub fn bindAcceptedDagPublication(self: *const @This(), txn: anytype, command: Command, source: @import("dag_graph_effects.zig").PreparedSource, acceptances: []const @import("dag_graph_effects.zig").PreparedSource.Acceptance) !void {
        const effects = @import("dag_graph_effects.zig");
        if (command.mode != .publish or command.producer_kind != .graph or
            !std.mem.eql(u8, &source.transaction, &effects.publicationTransaction(command.publication_digest)) or
            !std.mem.eql(u8, &source.namespace, &command.namespace))
            return error.GraphConstraintAttemptConflict;
        if (txn.artifact_inputs.dag_expected_source != null) return error.GraphConstraintAttemptConflict;
        try source.requireAcceptances(txn, acceptances);
        var image = source.image();
        image.authority_binding_digest = try source.authorityBindingDigest();
        try self.bindDagPublication(txn, command);
        if (txn.artifact_inputs.dag_publication == null) return error.GraphConstraintNotReady;
        txn.artifact_inputs.dag_expected_source = image;
    }

    pub fn deinit(self: *@This()) void {
        if (self.empty_extraction) |plan| plan.deinit();
        if (self.extraction_arena) |*arena| arena.deinit();
        self.arena.deinit();
        self.* = undefined;
    }
};

const local_dag_prefix = "\x00\x00__metadata__:dag-publication-owner:";
const local_dag_max_bytes = 64 * 1024;

/// The catalog installs this binding in the same transaction as the co-located
/// authority. Shard-separated owners use transaction enlistment.
pub const LocalDagBinding = struct {
    const Field = @import("../../graph/dag_authority.zig").SourceFenceCommand.Field;
    fields: ?[]const Field = null,
    table_identity: [16]u8,
    edge_types: []const []const u8,
    authority_namespace: ?[24]u8 = null,
    source_group: ?u64 = null,

    const SourceIdentity = @import("../../graph/dag_authority.zig").SourceIdentity;

    pub fn sourceKey(self: LocalDagBinding, namespace: [24]u8) [24]u8 {
        return SourceIdentity.key(namespace, self.source_group);
    }

    pub fn authorityKey(self: LocalDagBinding, namespace: [24]u8) [24]u8 {
        return self.authority_namespace orelse self.sourceKey(namespace);
    }

    const present_key = "\x00\x00__metadata__:dag-publication-owner-present";

    const fields_key = present_key ++ "/fields";
    pub fn hasFieldBindings(txn: anytype) !bool {
        return hasMarker(txn, fields_key);
    }

    // Every producer in one physical root shares one source identity.
    // Keep it in the existing presence marker so local writers can check
    // even a field-only change without scanning the artifact catalog.
    const SourceMarker = struct { group: ?u64 = null };

    fn readSource(txn: anytype) !?SourceMarker {
        const raw = txn.get(present_key) catch |err| {
            if (err == error.NotFound) return null;
            return err;
        };
        if (std.mem.eql(u8, raw, "1")) return .{};
        if (raw.len != 9 or raw[0] != '2') return error.InvalidDagAuthority;
        const id = std.mem.readInt(u64, raw[1..9], .big);
        if (id == 0) return error.InvalidDagAuthority;
        return .{ .group = id };
    }

    pub fn hasBindings(txn: anytype) !bool {
        return try readSource(txn) != null;
    }

    pub fn localSourceKey(txn: anytype, namespace: [24]u8) ![24]u8 {
        const source = (try readSource(txn)) orelse return namespace;
        try SourceIdentity.validate(namespace, source.group);
        return SourceIdentity.key(namespace, source.group);
    }

    fn hasMarker(txn: anytype, key: []const u8) !bool {
        const raw = txn.get(key) catch |err| {
            if (err == error.NotFound) return false;
            return err;
        };
        if (!std.mem.eql(u8, raw, "1")) return error.InvalidDagAuthority;
        return true;
    }

    fn read(alloc: std.mem.Allocator, txn: anytype, command: Command) !?std.json.Parsed(LocalDagBinding) {
        return readForProducer(alloc, txn, command.namespace, command.producer_name, command.producer_generation);
    }

    pub fn readForProducer(alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, name: []const u8, generation: u64) !?std.json.Parsed(LocalDagBinding) {
        const raw = txn.get(&localDagBindingKeyFor(namespace, name, generation)) catch |err| {
            if (err == error.NotFound) return null;
            return err;
        };
        if (raw.len > local_dag_max_bytes) return error.InvalidDagAuthority;
        const parsed = record_reader.parseFromSlice(LocalDagBinding, alloc, raw, .{ .allocate = .alloc_always }) catch |err| {
            if (err == error.OutOfMemory) return err;
            return error.InvalidDagAuthority;
        };
        errdefer parsed.deinit();
        try parsed.value.validate();
        try SourceIdentity.validate(namespace, parsed.value.source_group);
        const source = (try readSource(txn)) orelse return error.InvalidDagAuthority;
        if (source.group != parsed.value.source_group) return error.GraphConstraintOwnerChanged;
        return parsed;
    }

    /// Catalog refreshes can reuse a binding for the same incarnation, but
    /// every declared type must still have an active certified authority.
    pub fn requireDeclared(alloc: std.mem.Allocator, txn: anytype, command: Command, config_json: []const u8) !void {
        return requireDeclaredForProducer(alloc, txn, command.namespace, command.producer_name, command.producer_generation, config_json);
    }

    pub fn requireDeclaredForProducer(alloc: std.mem.Allocator, txn: anytype, source_namespace: [24]u8, producer_name: []const u8, generation: u64, config_json: []const u8) !void {
        _ = try checkDeclaredForProducer(alloc, txn, source_namespace, producer_name, generation, config_json, null);
    }

    /// Read admission for a previously published projection. New index
    /// admission and catalog publication still require active authority.
    pub fn requirePublishedProjection(alloc: std.mem.Allocator, txn: anytype, source_namespace: [24]u8, producer_name: []const u8, generation: u64, config_json: []const u8) !bool {
        const topology = @import("relational/integrity/topology.zig");
        const fence = try topology.current(txn);
        return checkDeclaredForProducer(alloc, txn, source_namespace, producer_name, generation, config_json, if (fence) |value|
            if (value.role == .merge_source and std.meta.eql(@import("online_source_contract.zig").namespaceBytes(value.namespace), source_namespace)) value else null
        else
            null);
    }

    fn checkDeclaredForProducer(alloc: std.mem.Allocator, txn: anytype, source_namespace: [24]u8, producer_name: []const u8, generation: u64, config_json: []const u8, donor_fence: ?@import("relational/integrity/topology.zig").Fence) !bool {
        const syntax = try std.json.parseFromSlice(std.json.Value, alloc, config_json, .{ .parse_numbers = false });
        defer syntax.deinit();
        var constrained: usize = 0;
        const edges = if (syntax.value == .object) syntax.value.object.get("edge_types") else null;
        if (edges) |edge_types| {
            if (edge_types == .array) for (edge_types.array.items) |edge| {
                if (edge != .object) continue;
                const topology = edge.object.get("topology") orelse continue;
                if (topology == .string and std.mem.eql(u8, topology.string, "dag")) constrained += 1;
            };
        }
        if (constrained == 0 and !try hasBindings(txn)) return false;
        const parsed = (try readForProducer(alloc, txn, source_namespace, producer_name, generation)) orelse {
            if (constrained == 0) return false;
            return error.GraphConstraintNotReady;
        };
        // A certified generation keeps its original domain membership.
        // Publishing a replacement configuration requires a new generation.
        defer parsed.deinit();
        if (constrained != parsed.value.edge_types.len) return error.InvalidDagDomain;
        var config = try @import("catalog/index_manager.zig").parseGraphActivationConfig(alloc, config_json);
        defer config.deinit(alloc);
        const remote = parsed.value.authority_namespace;
        if (remote) |namespace| {
            if (std.meta.eql(namespace, parsed.value.sourceKey(source_namespace)) or
                !std.mem.eql(u8, namespace[0..8], source_namespace[0..8]))
                return error.InvalidDagDomain;
        }
        const dag = @import("../../graph/dag_authority.zig");
        var sealed = false;
        for (config.edge_type_configs) |edge| {
            if (edge.topology != .dag) continue;
            try parsed.value.requireDeclaredEdge(edge);
            const id = try dag.domain(parsed.value.table_identity, generation, producer_name, edge.name);
            // A remote source binding was installed under the activation
            // fence. Catalog refresh preserves that binding while mutations
            // still require read-indexed evidence from its authority root.
            if (remote == null) {
                _ = dag.Storage.requireActive(txn, id) catch |err| {
                    if (err != error.GraphConstraintNotReady) return err;
                    const fence = donor_fence orelse return err;
                    try dag.AuthorityHandoff.requireSealedProjection(txn, id, source_namespace, fence.transition_id, fence.peer_group_id);
                    sealed = true;
                    continue;
                };
            }
        }
        return sealed;
    }

    fn requireDeclaredEdge(self: LocalDagBinding, edge: anytype) !void {
        const found = for (self.edge_types) |name| {
            if (std.mem.eql(u8, name, edge.name)) break true;
        } else false;
        if (!found) return error.InvalidDagDomain;
        const certified_field = for (self.fields orelse &.{}) |field| {
            if (std.mem.eql(u8, field.edge_type, edge.name)) break field.field_name;
        } else null;
        if ((certified_field == null) != (edge.field_name == null) or
            (certified_field != null and !std.mem.eql(u8, certified_field.?, edge.field_name.?))) return error.InvalidDagDomain;
    }

    /// The catalog definition and the physical binding travel separately.
    /// Reject a different edge or field before agreeing to a checkpoint
    /// that cannot be activated at the destination.
    pub fn requireSplitProducerConfig(alloc: std.mem.Allocator, producer: @import("../../graph/dag_authority.zig").SourceFenceCommand.Producer) !void {
        const binding: LocalDagBinding = .{ .table_identity = producer.table_identity, .edge_types = producer.edge_types, .fields = producer.fields };
        try binding.validate();
        var config = try @import("catalog/index_manager.zig").parseGraphActivationConfig(alloc, producer.config_json orelse return error.InvalidDagDomain);
        defer config.deinit(alloc);
        var count: usize = 0;
        for (config.edge_type_configs) |edge| {
            if (edge.topology != .dag) continue;
            try binding.requireDeclaredEdge(edge);
            count += 1;
        }
        if (count != binding.edge_types.len) return error.InvalidDagDomain;
    }

    fn validate(self: LocalDagBinding) !void {
        try @import("../../graph/dag_authority.zig").SourceFenceCommand.Producer.requireDomains(self.edge_types, self.fields);
    }

    pub const Activation = struct {
        edge_type: []const u8,
        owner_epoch: u64,
        proof: union(enum) {
            empty,
            scanned: struct { snapshot: Digest, after: []const u8 },
        },
    };

    /// Finish exactly the constrained types declared for this incarnation and
    /// install their publication binding in the same writer. The catalog must
    /// already fence source writes and prove empty input or scan completion.
    pub fn stageFromConfig(alloc: std.mem.Allocator, txn: anytype, command: Command, table_identity: [16]u8, config_json: []const u8, activations: []const Activation) !void {
        return stageForSource(alloc, txn, command, table_identity, config_json, activations, null);
    }

    pub fn stageForSource(alloc: std.mem.Allocator, txn: anytype, command: Command, table_identity: [16]u8, config_json: []const u8, activations: []const Activation, source_group: ?u64) !void {
        var config = try @import("catalog/index_manager.zig").parseGraphActivationConfig(alloc, config_json);
        defer config.deinit(alloc);
        var edge_types: std.ArrayList([]const u8) = .empty;
        defer edge_types.deinit(alloc);
        for (config.edge_type_configs) |edge| {
            if (edge.topology == .dag) try edge_types.append(alloc, edge.name);
        }
        if (edge_types.items.len != activations.len) return error.InvalidDagMutation;
        if (edge_types.items.len == 0) return;
        @import("../sort_strings.zig").sort(edge_types.items);
        if (command.producer_kind != .graph or command.producer_generation == 0) return error.InvalidDagDomain;
        for (edge_types.items, activations) |edge_type, activation| {
            if (!std.mem.eql(u8, edge_type, activation.edge_type)) return error.InvalidDagMutation;
        }
        const dag = @import("../../graph/dag_authority.zig");
        for (activations) |activation| {
            const domain = try dag.domain(table_identity, command.producer_generation, command.producer_name, activation.edge_type);
            switch (activation.proof) {
                .empty => try dag.Storage.activateNewIncarnation(txn, domain, activation.owner_epoch),
                .scanned => |scan| try dag.Contributions.finishActivation(txn, domain, activation.owner_epoch, scan.snapshot, scan.after),
            }
        }
        var fields: std.ArrayList(Field) = .empty;
        defer fields.deinit(alloc);
        for (config.edge_type_configs) |edge| {
            if (edge.topology != .dag) continue;
            if (edge.field_name) |field| try fields.append(alloc, .{ .edge_type = edge.name, .field_name = field });
        }
        stable_sort.sort(Field, fields.items, {}, Field.before);
        try (LocalDagBinding{ .table_identity = table_identity, .source_group = source_group, .edge_types = edge_types.items, .fields = if (fields.items.len != 0) fields.items else null }).stage(alloc, txn, command);
    }

    pub fn stage(self: LocalDagBinding, alloc: std.mem.Allocator, txn: anytype, command: Command) !void {
        if (self.authority_namespace != null) return error.InvalidDagAuthority;
        try SourceIdentity.validate(command.namespace, self.source_group);
        if (command.producer_kind != .graph or command.producer_generation == 0) return error.InvalidDagDomain;
        try self.validate();
        const dag = @import("../../graph/dag_authority.zig");
        for (self.edge_types) |edge_type| {
            const domain = try dag.domain(self.table_identity, command.producer_generation, command.producer_name, edge_type);
            _ = try dag.Storage.requireActive(txn, domain);
        }
        try self.save(alloc, txn, localDagBindingKey(command));
    }

    /// Install the discovery and capture binding on a remote source whose
    /// input cut is still fenced. The activation publisher supplies the
    /// authority namespace after certifying that exact generation.
    pub fn stageRemoteSource(self: LocalDagBinding, alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, name: []const u8, generation: u64, fence: @import("../../graph/dag_authority.zig").SourceFence) !void {
        const dag = @import("../../graph/dag_authority.zig");
        const current = (try dag.SourceFence.read(txn)) orelse return error.GraphConstraintNotReady;
        if (!std.meta.eql(current, fence)) return error.GraphConstraintAttemptConflict;
        try self.saveRemote(alloc, txn, namespace, name, generation);
    }

    /// A hidden child has no previous producer to fence. Require the
    /// completed copy receipt in this transaction before first publication.
    pub fn stageSplitSource(self: LocalDagBinding, alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, name: []const u8, generation: u64, expected: @import("range_state.zig").SplitBootstrapMarker) !void {
        const ranges = @import("range_state.zig");
        const actual = try ranges.readSplitBootstrapMarker(txn) orelse return error.SplitBootstrapIncomplete;
        if (!actual.bootstrap_complete or !std.meta.eql(actual, expected) or
            self.source_group != SourceIdentity.override(namespace, actual.destination_group_id)) return error.ConflictingSplitTransition;
        try self.saveRemote(alloc, txn, namespace, name, generation);
    }

    fn saveRemote(self: LocalDagBinding, alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, name: []const u8, generation: u64) !void {
        const remote = self.authority_namespace orelse return error.InvalidDagAuthority;
        try SourceIdentity.validate(namespace, self.source_group);
        if (name.len == 0 or generation == 0 or std.meta.eql(self.sourceKey(namespace), remote) or !std.mem.eql(u8, namespace[0..8], remote[0..8]))
            return error.InvalidDagDomain;
        const actual = try txn.get(&@import("../internal_keys.zig").identity_namespace_key);
        if (!std.mem.eql(u8, actual, &namespace)) return error.GraphConstraintOwnerChanged;
        try self.validate();
        try self.save(alloc, txn, localDagBindingKeyFor(namespace, name, generation));
    }

    /// The ordered handoff publisher has checked the exact producer roster
    /// and holds its source fence. Keep the existing generation and fields.
    pub fn rebindAuthority(self: LocalDagBinding, alloc: std.mem.Allocator, txn: anytype, namespace: [24]u8, name: []const u8, generation: u64, donor: [24]u8, receiver: [24]u8) !void {
        if (!std.meta.eql(self.authorityKey(namespace), donor)) return error.GraphConstraintOwnerChanged;
        var updated = self;
        updated.authority_namespace = if (std.meta.eql(self.sourceKey(namespace), receiver)) null else receiver;
        const raw = try updated.encode(alloc);
        defer alloc.free(raw);
        try txn.put(&localDagBindingKeyFor(namespace, name, generation), raw);
    }

    fn encode(self: LocalDagBinding, alloc: std.mem.Allocator) ![]u8 {
        const raw = try std.json.Stringify.valueAlloc(alloc, self, .{ .emit_strings_as_arrays = true, .emit_null_optional_fields = false });
        errdefer alloc.free(raw);
        if (raw.len > local_dag_max_bytes) return error.GraphConstraintCapacity;
        return raw;
    }

    fn save(self: LocalDagBinding, alloc: std.mem.Allocator, txn: anytype, key: [local_dag_prefix.len + 32]u8) !void {
        const raw = try self.encode(alloc);
        defer alloc.free(raw);
        if (txn.get(&key)) |old| {
            if (!std.mem.eql(u8, old, raw)) return error.GraphConstraintAttemptConflict;
        } else |err| {
            if (err != error.NotFound) return err;
            try txn.put(&key, raw);
        }
        if (try readSource(txn)) |source| {
            if (source.group != self.source_group) return error.GraphConstraintOwnerChanged;
        } else if (self.source_group) |id| {
            var marker: [9]u8 = undefined;
            marker[0] = '2';
            std.mem.writeInt(u64, marker[1..9], id, .big);
            try txn.put(present_key, &marker);
        } else try txn.put(present_key, "1");
        if (self.fields != null and !try hasFieldBindings(txn)) try txn.put(fields_key, "1");
    }
};

fn localDagBindingKey(command: Command) [local_dag_prefix.len + 32]u8 {
    return localDagBindingKeyFor(command.namespace, command.producer_name, command.producer_generation);
}

fn localDagBindingKeyFor(namespace: [24]u8, name: []const u8, generation: u64) [local_dag_prefix.len + 32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update(local_dag_prefix);
    hash.update(&namespace);
    bytes(&hash, name);
    number(&hash, generation);
    var key: [local_dag_prefix.len + 32]u8 = undefined;
    key[0..local_dag_prefix.len].* = local_dag_prefix.*;
    hash.final(key[local_dag_prefix.len..]);
    return key;
}

pub const PreparedBaseVectors = PreparedEffects;
pub const Coverage = struct { index_name: []const u8, generation: u64, document_key: []const u8, artifact_names: []const []const u8 = &.{}, artifact_keys: []const []const u8 = &.{}, outcome: ?enum { produced, skipped, terminal_failed } = null };

pub fn prepareEffects(alloc: std.mem.Allocator, command: Command, catalogs: @import("artifact_inventory.zig").Catalogs) !PreparedEffects {
    return switch (command.producer_kind) {
        .index => if (command.producer_scope_key.len != 0) @import("artifact_chunk_vector_publication.zig").prepare(alloc, command, catalogs) else prepareBaseVectors(alloc, command, catalogs),
        .resolver => @import("artifact_publication_resolution.zig").prepareResolution(alloc, command, catalogs),
        .graph => @import("artifact_graph_publication.zig").prepare(alloc, command, catalogs),
        .enrichment => if (command.chunk_generation != null) @import("artifact_chunk_staging.zig").prepareSelection(alloc, command, catalogs) else @import("artifact_asset_publication.zig").prepare(alloc, command, catalogs),
        .promotion => error.OnlineMergeArtifactTailsUnsupported,
    };
}

/// Derive projection work from the authenticated artifact bytes and exact
/// ordered producer definition. Callers cannot supply arbitrary replay JSON.
pub fn prepareBaseVectors(alloc: std.mem.Allocator, command: Command, catalogs: @import("artifact_inventory.zig").Catalogs) !PreparedBaseVectors {
    if (command.producer_kind != .index) return error.InvalidBatchRequest;
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const scratch = arena.allocator();
    const manager = @import("catalog/index_manager.zig");
    const configs = try manager.deserializeCatalog(scratch, catalogs.indexes);
    const producer_catalog = @import("catalog/enrichment_catalog.zig");
    const producers = if (catalogs.enrichments.len == 0) try scratch.alloc(producer_catalog.EnrichmentConfig, 0) else try producer_catalog.deserializeCatalog(scratch, catalogs.enrichments);
    const producer = for (configs) |config| {
        if (std.mem.eql(u8, config.name, command.producer_name)) break config;
    } else return error.EnrichmentSourceChanged;
    if (keys.derivedCoverageGenerationForConfig(producer.coverage_generation, producer.config_json) != command.producer_generation or
        (producer.kind != .dense_vector and producer.kind != .sparse_vector)) return error.EnrichmentSourceChanged;
    if (!try manager.onlineBaseGeneratedVectorConfig(scratch, producer, producers)) return error.OnlineMergeArtifactTailsUnsupported;
    const producer_names = try manager.baseVectorArtifactNamesAlloc(scratch, producer);
    const name = command.producer_artifact_name;
    const authorized = for (producer_names) |candidate| {
        if (std.mem.eql(u8, candidate, name)) break true;
    } else false;
    if (!authorized) return error.InvalidBatchRequest;
    const dims = if (producer.kind == .dense_vector) try manager.denseConfigDimensions(scratch, producer) else 0;
    const Consumer = struct { name: []const u8, generation: u64, artifact_names: []const []const u8 };
    var consumers: std.ArrayList(Consumer) = .empty;
    for (configs) |config| {
        if (config.kind != producer.kind) continue;
        if (config.kind == .dense_vector and try manager.denseConfigDimensions(scratch, config) != dims) continue;
        const names = try manager.baseVectorArtifactNamesAlloc(scratch, config);
        const consumes = for (names) |candidate| {
            if (std.mem.eql(u8, candidate, name)) break true;
        } else false;
        if (consumes) try consumers.append(scratch, .{ .name = config.name, .generation = keys.derivedCoverageGenerationForConfig(config.coverage_generation, config.config_json), .artifact_names = names });
    }
    const derived = @import("derived/derived_types.zig");
    const codec = @import("enrichment/artifact_codec.zig");
    var dense: std.ArrayList(derived.DerivedDenseEmbeddingWrite) = .empty;
    var sparse: std.ArrayList(derived.DerivedSparseEmbeddingWrite) = .empty;
    var changed: std.ArrayList([]const u8) = .empty;
    var deleted: std.ArrayList([]const u8) = .empty;
    var coverage: std.ArrayList(Coverage) = .empty;
    for (command.mutations) |mutation| {
        if (mutation.family != .base_vector) return error.OnlineMergeArtifactTailsUnsupported;
        @import("online_vector_artifacts.zig").validate(mutation.key, mutation.value) catch return error.InvalidBatchRequest;
        const identity = (try keys.parseEmbeddingArtifactKeyAlloc(scratch, mutation.key)) orelse return error.InvalidBatchRequest;
        if (!std.mem.eql(u8, identity.artifact_name, name)) return error.InvalidBatchRequest;
        const artifact_key = try scratch.dupe(u8, mutation.key);
        if (mutation.value) |value| {
            const header = try codec.decodeHeader(value);
            if (producer.kind == .dense_vector) {
                if (header.kind != .dense_embedding) return error.InvalidBatchRequest;
                const vector = try codec.decodeDenseEmbeddingAlloc(scratch, value);
                if (vector.len != dims) return error.InvalidBatchRequest;
                for (consumers.items) |consumer| try dense.append(scratch, .{ .index_name = consumer.name, .doc_key = identity.doc_key, .artifact_key = artifact_key, .vector = vector });
            } else {
                if (header.kind != .sparse_embedding) return error.InvalidBatchRequest;
                const vector = try codec.decodeSparseEmbeddingAlloc(scratch, value);
                for (consumers.items) |consumer| try sparse.append(scratch, .{ .index_name = consumer.name, .doc_key = identity.doc_key, .artifact_key = artifact_key, .indices = vector.indices, .values = vector.values });
            }
            try changed.append(scratch, artifact_key);
        } else try deleted.append(scratch, artifact_key);
        for (consumers.items) |consumer| try coverage.append(scratch, .{ .index_name = consumer.name, .generation = consumer.generation, .document_key = identity.doc_key, .artifact_names = consumer.artifact_names });
    }
    const owned_result_coverage = try coverage.toOwnedSlice(scratch);
    const owned_result_dense = try dense.toOwnedSlice(scratch);
    const owned_result_sparse = try sparse.toOwnedSlice(scratch);
    const owned_result_changed = try changed.toOwnedSlice(scratch);
    const owned_result_deleted = try deleted.toOwnedSlice(scratch);
    return .{ .arena = arena, .coverage = owned_result_coverage, .batch = .{ .dense_embeddings = owned_result_dense, .sparse_embeddings = owned_result_sparse, .changed_artifact_keys = owned_result_changed, .deleted_keys = owned_result_deleted } };
}

/// Point-only accounting in the final writer snapshot. Counter migration is
/// an admission/baseline responsibility: apply never starts a legacy full
/// scan, nor fabricates a zero counter over possibly existing markers.
pub fn stageCoverage(alloc: std.mem.Allocator, txn: anytype, command: Command, coverage: []const Coverage) !void {
    return stageCoverageForSources(alloc, txn, @import("artifact_coverage_epoch.zig").forCommand(command), command.sources, command.mutations, coverage);
}

pub fn stageCoverageForSources(alloc: std.mem.Allocator, txn: anytype, scope: Authority, sources: []const Source, mutations: []const Mutation, coverage: []const Coverage) !void {
    const epoch = @import("artifact_coverage_epoch.zig");
    const layout = @import("artifact_coverage_layout.zig").Layout;
    if (coverage.len == 0) return;
    const ranges = @import("range_state.zig");
    const owned = try ranges.loadRangeTxn(alloc, txn);
    defer ranges.freeRange(alloc, owned);
    for (coverage) |item| {
        // A late publication or census can still have valid evidence for a
        // retained row. Only the current owner can change its coverage.
        if (!owned.contains(item.document_key)) continue;
        var produced = false;
        for (item.artifact_keys) |key| {
            const present = for (mutations) |effect| {
                if (std.mem.eql(u8, effect.key, key)) break effect.value != null;
            } else try @import("artifact_producer_provenance.zig").currentArtifactProduced(alloc, txn, key);
            if (present) {
                produced = true;
                break;
            }
        }
        for (item.artifact_names) |name| {
            const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, item.document_key, name);
            defer alloc.free(key);
            const present = for (mutations) |effect| {
                if (std.mem.eql(u8, effect.key, key)) break effect.value != null;
            } else blk: {
                _ = txn.get(key) catch |err| switch (err) {
                    error.NotFound => break :blk false,
                    else => return err,
                };
                break :blk true;
            };
            if (present) {
                produced = true;
                break;
            }
        }
        const target: ?usize = if (tombstonedSource(sources, item.document_key)) null else if (item.outcome) |outcome| switch (outcome) {
            .produced => 0,
            .skipped => 1,
            .terminal_failed => 2,
        } else if (produced) 0 else 1;
        const marker = try epoch.marker(alloc, scope, item.index_name, item.generation, item.document_key);
        defer alloc.free(marker);
        var counters: [3][]const u8 = undefined;
        var initialized: usize = 0;
        defer for (counters[0..initialized]) |counter| alloc.free(counter);
        for (layout.outcomes, 0..) |name, index| {
            const counter = try epoch.counter(alloc, scope, item.index_name, item.generation, name);
            counters[index] = counter;
            initialized += 1;
        }
        try layout.transition(txn, marker, counters, target, .publication);
    }
}

/// A cyclic candidate never changes accepted artifacts. Its output owners
/// still become incomplete for coordinated publication until a repair succeeds.
pub fn stageGraphCycleCoverage(alloc: std.mem.Allocator, txn: anytype, command: Command) !void {
    if (command.mode != .publish or command.producer_kind != .graph) return error.InvalidBatchRequest;
    const owners = try command.outputSources();
    const coverage = try alloc.alloc(Coverage, owners.count());
    defer alloc.free(coverage);
    var count: usize = 0;
    for (command.sources, 0..) |source, source_index| {
        if (!owners.isSet(source_index)) continue;
        coverage[count] = .{
            .index_name = command.producer_name,
            .generation = command.producer_generation,
            .document_key = source.document_key,
            .outcome = .terminal_failed,
        };
        count += 1;
    }
    stageCoverage(alloc, txn, command, coverage) catch |err| switch (err) {
        // All items share the same counter baseline. An absent baseline
        // blocks publication on its own and leaves receipts inspectable.
        error.ArtifactCoverageBaselinePending => {},
        else => return err,
    };
}

fn tombstonedSource(sources: []const Source, document: []const u8) bool {
    var lower: usize = 0;
    var upper = sources.len;
    while (lower < upper) {
        const middle = lower + (upper - lower) / 2;
        switch (std.mem.order(u8, sources[middle].document_key, document)) {
            .lt => lower = middle + 1,
            .gt => upper = middle,
            .eq => return !sources[middle].exists,
        }
    }
    return false;
}

pub fn validFamilyKey(family: Family, key: []const u8) bool {
    return switch (family) {
        .base_vector => keys.isEmbeddingArtifactKey(key),
        .derived_vector => keys.isDerivedEmbeddingArtifactKey(key),
        .document_artifact => keys.isChunkArtifactRecordKey(key) or keys.isAssetArtifactKey(key) or keys.isDocumentUnitArtifactRecordKey(key) or keys.isSummaryArtifactKey(key) or @import("artifact_chunk_manifest.zig").isKey(key),
        .resolution => keys.isResolutionArtifactKey(key),
        .graph => @import("online_graph_artifacts.zig").isKey(key),
    };
}
fn consume(remaining: *usize, amount: usize) !void {
    remaining.* = std.math.sub(usize, remaining.*, amount) catch return error.TransactionTooLarge;
}
fn number(hash: *std.crypto.hash.Blake3, value: u64) void {
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded, value, .little);
    hash.update(&encoded);
}
fn bytes(hash: *std.crypto.hash.Blake3, value: []const u8) void {
    number(hash, value.len);
    hash.update(value);
}

test "ordered artifact inventory publication binds exact sources families values and authority" {
    _ = @import("antfly_server_test_sources").local_test_sources.storage_artifact_publication_dispatch;
    const alloc = std.testing.allocator;
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    var mutations = [_]Mutation{.{ .family = .base_vector, .key = key, .value = "payload", .source_index = 0 }};
    var command: Command = .{
        .namespace = @splat(1),
        .authority_epoch = 1,
        .catalog_digest = @splat(2),
        .producer_name = "model",
        .producer_generation = 3,
        .producer_artifact_name = "model",
        .sources = &.{.{ .document_key = "doc", .content_digest = @splat(4), .timestamp = 5, .input_position = .{ .raft = .{ .term = 1, .index = 6 } } }},
        .mutations = &mutations,
        .publication_digest = @splat(0),
    };
    command.publication_digest = command.digest();
    try command.validate(alloc);
    const logical_input = command.inputDigest();
    const before_precondition = command.digest();
    command.mutation_preconditions = &.{.{ .key = key, .content_digest = null, .input_position = null, .source_index = 0 }};
    try std.testing.expectEqualSlices(u8, &logical_input, &command.inputDigest());
    try std.testing.expect(!std.mem.eql(u8, &before_precondition, &command.digest()));
    try std.testing.expectError(error.InvalidBatchRequest, command.validate(alloc));
    command.publication_digest = command.digest();
    try command.validate(alloc);
    command.mutation_preconditions = &.{};
    command.publication_digest = command.digest();
    var history_arena = std.heap.ArenaAllocator.init(alloc);
    defer history_arena.deinit();
    const ha = history_arena.allocator();
    const HistoryTxn = struct {
        a: std.mem.Allocator,
        entries: std.StringHashMapUnmanaged([]const u8) = .empty,
        pub fn get(self: *@This(), name: []const u8) anyerror![]const u8 {
            return self.entries.get(name) orelse error.NotFound;
        }
        pub fn put(self: *@This(), name: []const u8, value: []const u8) !void {
            try self.entries.put(self.a, try self.a.dupe(u8, name), try self.a.dupe(u8, value));
        }
        pub fn delete(self: *@This(), name: []const u8) !void {
            _ = self.entries.remove(name);
        }
    };
    var history: HistoryTxn = .{ .a = ha };
    try std.testing.expect((try historyAfter(ha, &history, 0)) == null);
    try stageHistory(ha, &history, command);
    const published = (try historyAfter(ha, &history, 0)).?;
    try std.testing.expectEqual(command.producer_generation, published.producer_generation);
    try std.testing.expectEqual(command.publication_digest, published.publication_digest);
    try std.testing.expectEqual(@as(u32, 1), published.source_count);
    try std.testing.expect((try historyAfter(ha, &history, 1)) == null);
    const first_receipt = receiptKey(command, command.sources[0]);
    command.producer_artifact_name = "second-model";
    try std.testing.expect(!std.mem.eql(u8, &first_receipt, &receiptKey(command, command.sources[0])));
    command.producer_artifact_name = "model";
    mutations[0].value = "changed";
    try std.testing.expectError(error.InvalidBatchRequest, command.validate(alloc));
    command.publication_digest = command.digest();
    mutations[0].source_index = 1;
    try std.testing.expectError(error.InvalidBatchRequest, command.validate(alloc));
    mutations[0].source_index = 0;
    mutations[0].key = "\x00\x00__metadata__:indexes";
    command.publication_digest = command.digest();
    try std.testing.expectError(error.InvalidBatchRequest, command.validate(alloc));
}

test "ordered artifact inventory tombstone input requires exact position and cannot create live output" {
    const alloc = std.testing.allocator;
    const namespace: Namespace = @splat(1);
    const Fake = struct {
        revision_key: []const u8,
        revision: [Position.encoded_len]u8,
        live: bool = false,
        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            if (std.mem.eql(u8, key, self.revision_key)) return &self.revision;
            if (self.live and keys.isStoredDocumentRowKey(key)) return "{}";
            return error.NotFound;
        }
    };
    const revision_key = inputRevisionKey(namespace, "doc");
    var txn: Fake = .{ .revision_key = &revision_key, .revision = try (Position{ .raft = .{ .term = 1, .index = 2 } }).encode() };
    const source = try capturePrimaryTombstoneSource(alloc, &txn, namespace, "doc");
    defer alloc.free(source.document_key);
    try std.testing.expect(!source.exists);
    try validateSources(alloc, &txn, namespace, (&source)[0..1]);
    txn.live = true;
    try std.testing.expectError(error.EnrichmentSourceChanged, validateSources(alloc, &txn, namespace, (&source)[0..1]));
    txn.live = false;
    txn.revision = try (Position{ .raft = .{ .term = 1, .index = 3 } }).encode();
    try std.testing.expectError(error.EnrichmentSourceChanged, validateSources(alloc, &txn, namespace, (&source)[0..1]));
    const output = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(output);
    var mutation: Mutation = .{ .family = .base_vector, .key = output, .value = null, .source_index = 0 };
    var command: Command = .{ .namespace = namespace, .authority_epoch = 1, .catalog_digest = @splat(2), .producer_name = "index", .producer_generation = 1, .producer_artifact_name = "model", .sources = (&source)[0..1], .mutations = (&mutation)[0..1], .publication_digest = @splat(0) };
    command.publication_digest = command.digest();
    try command.validate(alloc);
    mutation.value = "must not resurrect";
    command.publication_digest = command.digest();
    try std.testing.expectError(error.InvalidBatchRequest, command.validate(alloc));
}

test "ordered artifact inventory graph tombstones retain only exact empty ownership witnesses" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const alloc = arena.allocator();
    const states = @import("graph_asset_state.zig");
    var name: std.ArrayList(u8) = .empty;
    try keys.appendDocumentPrefix(&name, alloc, "doc");
    try name.append(alloc, keys.graph_asset_state_kind);
    try keys.appendEncodedComponent(&name, alloc, "graph");
    try keys.appendEncodedComponent(&name, alloc, "asset");
    const root = try name.toOwnedSlice(alloc);
    const edge = try keys.graphEdgeArtifactKeyWithSourceAlloc(alloc, "doc", "graph", "links", "other", "doc");
    const empty = try states.encodeAlloc(alloc, 17, @as([]const struct { key: []const u8 }, &.{}));
    const segmented = try states.encodeSegmentedRootAlloc(alloc, 17, 0, 0);
    const nonempty = try states.encodeAlloc(alloc, 17, @as([]const struct { key: []const u8 }, &.{.{ .key = edge }}));
    const nonempty_segmented = try states.encodeSegmentedRootAlloc(alloc, 17, 1, 1);
    const trailing = try std.mem.concat(alloc, u8, &.{ empty, "\x00" });
    const source: Source = .{ .document_key = "doc", .exists = false, .content_digest = @splat(0), .timestamp = 0, .input_position = .{ .raft = .{ .term = 1, .index = 1 } } };
    var effect: Mutation = .{ .family = .graph, .key = root, .value = empty, .source_index = 0 };
    var command: Command = .{ .namespace = @splat(1), .authority_epoch = 1, .catalog_digest = @splat(2), .producer_kind = .graph, .producer_name = "graph", .producer_generation = 17, .producer_artifact_name = "asset", .sources = (&source)[0..1], .mutations = (&effect)[0..1], .publication_digest = @splat(0) };
    for ([_][]const u8{ empty, segmented }) |raw| {
        effect.value = raw;
        command.publication_digest = command.digest();
        try command.validate(alloc);
        command.producer_generation = 18;
        command.publication_digest = command.digest();
        try std.testing.expectError(error.InvalidBatchRequest, command.validate(alloc));
        command.producer_generation = 17;
    }
    for ([_][]const u8{ nonempty, nonempty_segmented, trailing, "AGS4", "AGB1" }) |raw| {
        effect.value = raw;
        command.publication_digest = command.digest();
        try std.testing.expectError(error.InvalidBatchRequest, command.validate(alloc));
    }
    effect.value = empty;
    command.producer_name = "other-graph";
    command.publication_digest = command.digest();
    try std.testing.expectError(error.InvalidBatchRequest, command.validate(alloc));
    command.producer_name = "graph";
    effect.key = try keys.graphAssetStateSegmentKeyAlloc(alloc, root, 0);
    command.publication_digest = command.digest();
    try std.testing.expectError(error.InvalidBatchRequest, command.validate(alloc));
}

test "ordered artifact inventory publication projects every shared consumer and rejects another producer stream including privacy base vectors" {
    const alloc = std.testing.allocator;
    const Config = @import("types.zig").IndexConfig;
    const configs = [_]Config{
        .{ .name = "first", .kind = .dense_vector, .config_json = "{\"field\":\"body\",\"dims\":2,\"embedding_name\":\"model\",\"generator\":{\"kind\":\"dense_embedding\",\"source_field\":\"body\",\"embedding_name\":\"model\"}}", .coverage_generation = 7 },
        .{ .name = "second", .kind = .dense_vector, .config_json = "{\"field\":\"body\",\"dims\":2,\"embedding_name\":\"model\"}", .coverage_generation = 9 },
        .{ .name = "other", .kind = .dense_vector, .config_json = "{\"field\":\"body\",\"dims\":2,\"embedding_name\":\"other-model\"}", .coverage_generation = 11 },
        .{ .name = "legacy", .kind = .dense_vector, .config_json = "{\"field\":\"body\",\"dims\":2,\"embedding_name\":\"legacy\",\"generator\":{\"kind\":\"dense_embedding\",\"source_field\":\"body\",\"embedding_name\":\"legacy\"}}", .coverage_generation = 13 },
    };
    var catalog: std.ArrayList(u8) = .empty;
    defer catalog.deinit(alloc);
    try catalog.appendSlice(alloc, "AIDX\x02\x00\x00\x00\x04\x00\x00\x00");
    for (configs) |config| {
        var length: [4]u8 = undefined;
        std.mem.writeInt(u32, &length, @intCast(config.name.len), .little);
        try catalog.appendSlice(alloc, &length);
        try catalog.appendSlice(alloc, config.name);
        try catalog.append(alloc, @backingInt(config.kind));
        std.mem.writeInt(u32, &length, @intCast(config.config_json.len), .little);
        try catalog.appendSlice(alloc, &length);
        try catalog.appendSlice(alloc, config.config_json);
        var generation: [8]u8 = undefined;
        std.mem.writeInt(u64, &generation, config.coverage_generation, .little);
        try catalog.appendSlice(alloc, &generation);
    }
    const catalogs: @import("artifact_inventory.zig").Catalogs = .{
        .indexes = catalog.items,
        .enrichments = "[{\"name\":\"model\",\"kind\":\"embedding\",\"source_field\":\"body\",\"expected_dims\":2},{\"name\":\"other-model\",\"kind\":\"embedding\",\"source_field\":\"other\",\"expected_dims\":2}]",
    };
    // The public managed dense translator names its own output both on the
    // index and its generator. That redundant name is not an external source;
    // a genuinely different name must still fail admission.
    var conflicting = configs[0];
    conflicting.config_json = "{\"field\":\"body\",\"dims\":2,\"embedding_name\":\"other-model\",\"generator\":{\"kind\":\"dense_embedding\",\"source_field\":\"body\",\"embedding_name\":\"model\"}}";
    try std.testing.expect(!try @import("catalog/index_manager.zig").onlineBaseGeneratedVectorConfig(alloc, conflicting, &.{}));
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "model");
    defer alloc.free(key);
    const payload = try @import("enrichment/artifact_codec.zig").encodeDenseEmbeddingAlloc(alloc, 3, &.{ 1, 2 });
    defer alloc.free(payload);
    var command: Command = .{ .namespace = @splat(1), .authority_epoch = 1, .catalog_digest = catalogs.digest(), .producer_name = "first", .producer_generation = 7, .producer_artifact_name = "model", .sources = &.{.{ .document_key = "doc", .content_digest = @splat(1), .timestamp = 2, .input_position = .{ .raft = .{ .term = 1, .index = 1 } } }}, .mutations = &.{.{ .family = .base_vector, .key = key, .value = payload, .source_index = 0 }}, .publication_digest = @splat(0) };
    command.publication_digest = command.digest();
    var prepared = try prepareBaseVectors(alloc, command, catalogs);
    defer prepared.deinit();
    try std.testing.expectEqual(@as(usize, 2), prepared.batch.dense_embeddings.len);
    try std.testing.expectEqualStrings("first", prepared.batch.dense_embeddings[0].index_name);
    try std.testing.expectEqualStrings("second", prepared.batch.dense_embeddings[1].index_name);
    try std.testing.expectEqual(@as(usize, 2), prepared.coverage.len);
    try std.testing.expectEqual(@as(u64, 9), prepared.coverage[1].generation);
    command.producer_artifact_name = "other-model";
    command.publication_digest = command.digest();
    try std.testing.expectError(error.InvalidBatchRequest, prepareBaseVectors(alloc, command, catalogs));
    const legacy_key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "legacy");
    defer alloc.free(legacy_key);
    command.producer_name = "legacy";
    command.producer_generation = 13;
    command.producer_artifact_name = "legacy";
    command.mutations = &.{.{ .family = .base_vector, .key = legacy_key, .value = payload, .source_index = 0 }};
    command.publication_digest = command.digest();
    var legacy = try prepareBaseVectors(alloc, command, catalogs);
    defer legacy.deinit();
    try std.testing.expectEqual(@as(usize, 1), legacy.batch.dense_embeddings.len);
    try std.testing.expectEqualStrings("legacy", legacy.batch.dense_embeddings[0].index_name);
}

test "ordered artifact inventory final materialization observes activation in its write snapshot" {
    const boundary = @import("artifact_activation_boundary.zig");
    const Txn = struct {
        raw: ?[100]u8 = null,
        baseline: ?boundary.Encoded = null,
        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            if (std.mem.eql(u8, key, boundary.key)) return if (self.baseline) |*value| value else error.NotFound;
            if (!std.mem.eql(u8, key, authority_key)) return error.NotFound;
            return if (self.raw) |*value| value else error.NotFound;
        }
        pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            if (std.mem.eql(u8, key, boundary.key)) {
                self.baseline = value[0..@sizeOf(boundary.Encoded)].*;
                return;
            }
            try std.testing.expectEqualStrings(authority_key, key);
            self.raw = value[0..100].*;
        }
    };
    var txn: Txn = .{};
    const key = try keys.embeddingArtifactKeyForDocumentAlloc(std.testing.allocator, "doc", "model");
    defer std.testing.allocator.free(key);
    try requireLegacyMaterialization(&txn, key);
    var activation: Command = .{ .mode = .activate, .namespace = @splat(1), .authority_epoch = 1, .catalog_digest = @splat(2), .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) };
    activation.publication_digest = activation.digest();
    try stageAuthority(&txn, activation);
    try std.testing.expectError(error.ArtifactCatalogDrift, requireLegacyMaterialization(&txn, key));
    const coverage = try keys.derivedCoverageOutcomeKeyAlloc(std.testing.allocator, "model", 1, "doc");
    defer std.testing.allocator.free(coverage);
    try std.testing.expectError(error.ArtifactCatalogDrift, requireLegacyMaterialization(&txn, coverage));
    try requireLegacyMaterialization(&txn, "private-worker-heartbeat");
}

fn publicationTestTxn() type {
    return struct {
        rows: std.StringHashMap([]u8),
        pub fn deinit(self: *@This()) void {
            var iterator = self.rows.iterator();
            while (iterator.next()) |entry| {
                std.testing.allocator.free(entry.key_ptr.*);
                std.testing.allocator.free(entry.value_ptr.*);
            }
            self.rows.deinit();
        }
        pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            return self.rows.get(key) orelse error.NotFound;
        }
        pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            const copy = try std.testing.allocator.dupe(u8, value);
            errdefer std.testing.allocator.free(copy);
            const slot = try self.rows.getOrPut(key);
            if (slot.found_existing) std.testing.allocator.free(slot.value_ptr.*) else slot.key_ptr.* = try std.testing.allocator.dupe(u8, key);
            slot.value_ptr.* = copy;
        }
        pub fn delete(self: *@This(), key: []const u8) !void {
            const old = self.rows.fetchRemove(key) orelse return error.NotFound;
            std.testing.allocator.free(old.key);
            std.testing.allocator.free(old.value);
        }
    };
}

test "ordered artifact inventory completion retries survive interleaved documents and historical replies" {
    const alloc = std.testing.allocator;
    var txn: publicationTestTxn() = .{ .rows = std.StringHashMap([]u8).init(alloc) };
    defer txn.deinit();
    const anchor = try @import("group_source_identity.zig").anchor(alloc, 7, @splat(1), @splat(2));
    defer alloc.free(anchor);
    var activation: Command = .{ .mode = .activate, .namespace = @splat(1), .authority_epoch = 1, .catalog_digest = @splat(2), .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) };
    activation.publication_digest = activation.digest();
    var first = activation;
    first.mode = .complete_streams;
    first.completion = .{ .document_key = anchor, .visits = 1, .bytes = 1024, .before = @splat(1), .after = @splat(2) };
    first.publication_digest = first.digest();
    var grouped = first;
    grouped.completion.?.group_producers = true;
    grouped.publication_digest = grouped.digest();
    var second = first;
    second.completion.?.document_key = "";
    second.publication_digest = second.digest();
    for ([_]Command{ activation, first, grouped, second }) |command| try command.validate(alloc);

    // Reconstruct the old shared slot without changing the APX1 encoding.
    const historical = rejectionKeyForSource(first, responseSource(first), .retry);
    try std.testing.expectEqualDeep(historical, rejectionKey(activation));
    var prior = activation;
    prior.publication_digest = first.publication_digest;
    try stageRejection(&txn, prior, 4, .baseline_pending);
    try std.testing.expectEqual(@as(usize, 77), (try txn.get(&historical)).len);
    try std.testing.expectEqual(@as(u64, 4), (try rejected(&txn, first)).?.applied_index);
    try std.testing.expectEqual(null, try rejected(&txn, second));
    try std.testing.expectEqual(null, try rejected(&txn, grouped));

    var next = first;
    next.completion.?.after = @splat(3);
    next.publication_digest = next.digest();
    try stageRejection(&txn, next, 5, .baseline_pending);
    try std.testing.expectEqual(null, try rejected(&txn, first));
    try clearRetryRejection(&txn, first);
    try std.testing.expectEqual(@as(u64, 5), (try rejected(&txn, next)).?.applied_index);
    try std.testing.expectError(error.NotFound, txn.get(&historical));

    try stageRejection(&txn, second, 6, .baseline_pending);
    try stageRejection(&txn, grouped, 7, .baseline_pending);
    try stageRejection(&txn, activation, 8, .stale_catalog);
    try stageRejection(&txn, second, 9, .baseline_pending);
    try std.testing.expectEqual(@as(usize, 4), txn.rows.count());
    const active: Authority = .{ .namespace = activation.namespace, .epoch = activation.authority_epoch, .catalog_digest = activation.catalog_digest };
    try std.testing.expectEqualDeep(RetryPage{ .before = @splat(1), .visits = 1, .bytes = 1024 }, (try completionRetryPage(&txn, active, "")).?);
    try std.testing.expectEqual(null, try completionRetryPage(&txn, active, "another"));
    const slot = rejectionKey(second);
    var damaged = (try txn.get(&slot))[0..117].*;
    damaged[77] ^= 1;
    try txn.put(&slot, &damaged);
    try std.testing.expectError(error.ArtifactCatalogCorrupt, completionRetryPage(&txn, active, ""));
    std.crypto.hash.Blake3.hash(damaged[0..85], damaged[85..117], .{});
    try txn.put(&slot, &damaged);
    try std.testing.expectError(error.ArtifactCatalogCorrupt, completionRetryPage(&txn, active, ""));
    try stageRejection(&txn, second, 9, .baseline_pending);
    try std.testing.expectEqual(@as(u64, 5), (try rejected(&txn, next)).?.applied_index);
    try std.testing.expectEqual(@as(u64, 9), (try rejectedAt(&txn, rejectionKey(second), second.publication_digest)).?.applied_index);
    try clearRetryRejection(&txn, second);
    try clearRetryRejection(&txn, second);
    try std.testing.expectEqual(null, try rejected(&txn, second));
    try std.testing.expectEqual(@as(u64, 7), (try rejected(&txn, grouped)).?.applied_index);
    try std.testing.expectEqual(@as(u64, 8), (try rejected(&txn, activation)).?.applied_index);
    try std.testing.expectEqual(@as(u64, 5), (try rejected(&txn, next)).?.applied_index);
}

test "ordered artifact inventory guarded merge counts selected receiver outcomes once" {
    const a = std.testing.allocator;
    var txn: publicationTestTxn() = .{ .rows = std.StringHashMap([]u8).init(a) };
    defer txn.deinit();
    const configs = [_]@import("types.zig").IndexConfig{
        .{ .name = "profiles", .kind = .dense_vector, .coverage_generation = 8, .config_json =
        \\{"field":"embedding","dims":8,"external":true,"embedding_name":"profiles","algorithm":"leann","leann":{"vector_storage":"persistent"}}
        },
        .{ .name = "generated", .kind = .dense_vector, .coverage_generation = 9, .config_json =
        \\{"field":"content","dims":3,"embedding_name":"generated","publication_policy":"atomic","generator":{"kind":"dense_embedding","source_field":"content","artifact_name":"generated_chunks","embedding_name":"generated"}}
        },
    };
    const raw =
        \\[{"kind":"embedding","name":"generated","source_field":"content","expected_dims":3}]
    ;
    const produced = try keys.embeddingArtifactKeyForDocumentAlloc(a, "a", "generated");
    defer a.free(produced);
    const skipped = try keys.embeddingArtifactKeyForDocumentAlloc(a, "b", "generated");
    defer a.free(skipped);
    var proof: @import("artifact_producer_provenance.zig").Proof = .{
        .namespace = @splat(1),
        .authority_epoch = 7,
        .catalog_digest = @splat(2),
        .producer_kind = .index,
        .producer_name = "generated",
        .producer_generation = 9,
        .producer_artifact_name = "generated",
        .publication_digest = undefined,
        .input_digest = undefined,
        .sources = &.{
            .{ .document_key = "a", .content_digest = @splat(1), .timestamp = 1, .input_position = null },
            .{ .document_key = "b", .content_digest = @splat(2), .timestamp = 2, .input_position = null },
            .{ .document_key = "c", .content_digest = @splat(3), .timestamp = 3, .input_position = null },
        },
        .artifact_sources = &.{},
        .effects = &.{
            .{ .family = .base_vector, .key = produced, .source_index = 0, .value_digest = @splat(5), .value_bytes = 32 },
            .{ .family = .base_vector, .key = skipped, .source_index = 1, .value_digest = null, .value_bytes = 0 },
        },
        .origin = .{ .source_pin = @splat(3), .namespace = @splat(4), .binding = .{ .epoch = 2, .digest = @splat(5), .semantic_digest = @splat(6), .effect_protocol = 17 }, .publication_digest = @splat(7), .input_digest = @splat(8), .proof_checksum = @splat(9), .selected_bitmap = &.{3} },
    };
    proof.input_digest = proof.inputCommand().inputDigest();
    proof.publication_digest = proof.adoptionDigest();
    try proof.validatePortableShape(a);
    const epoch = @import("artifact_coverage_epoch.zig");
    const scope = epoch.forCommand(proof.inputCommand());
    const transitions = try @import("guarded_vector_merge.zig").adoptionCoverage(a, a, &configs, raw, proof);
    defer a.free(transitions);
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, stageCoverageForSources(a, &txn, scope, proof.sources, &.{}, transitions));
    const outcomes = @import("artifact_coverage_layout.zig").Layout.outcomes;
    for (outcomes) |tag| {
        const key = try epoch.counter(a, scope, "generated", 9, tag);
        defer a.free(key);
        try txn.put(key, &@as([8]u8, @splat(0)));
    }
    try stageCoverageForSources(a, &txn, scope, &.{}, &.{}, &.{.{ .index_name = "generated", .generation = 9, .document_key = "z", .outcome = .produced }});
    for (0..2) |_| try stageCoverageForSources(a, &txn, scope, proof.sources, &.{}, transitions);
    for (outcomes, [_]u64{ 2, 1, 0 }) |tag, expected| {
        const key = try epoch.counter(a, scope, "generated", 9, tag);
        defer a.free(key);
        try std.testing.expectEqual(expected, try keys.decodeDerivedCoverageOutcomeCount(try txn.get(key)));
    }
    const unselected = try epoch.marker(a, scope, "generated", 9, "c");
    defer a.free(unselected);
    try std.testing.expectError(error.NotFound, txn.get(unselected));
}

test "ordered artifact inventory publication coverage is point bounded idempotent and accounts sibling streams" {
    const alloc = std.testing.allocator;
    var txn: publicationTestTxn() = .{ .rows = std.StringHashMap([]u8).init(alloc) };
    defer txn.deinit();
    const first = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "a");
    defer alloc.free(first);
    const second = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "b");
    defer alloc.free(second);
    try txn.put(second, "existing sibling output");
    const transitions = [_]Coverage{.{ .index_name = "shared", .generation = 1, .document_key = "doc", .artifact_names = &.{ "a", "b" } }};
    var command: Command = .{ .namespace = @splat(1), .authority_epoch = 1, .catalog_digest = @splat(2), .producer_name = "shared", .producer_generation = 1, .producer_artifact_name = "a", .sources = &.{}, .mutations = &.{.{ .family = .base_vector, .key = first, .value = null, .source_index = 0 }}, .publication_digest = @splat(0) };
    const epoch = @import("artifact_coverage_epoch.zig");
    const scope = epoch.forCommand(command);
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, stageCoverage(alloc, &txn, command, &transitions));
    for ([_][]const u8{ "produced", "skipped", "terminal_failed" }) |outcome| {
        const key = try epoch.counter(alloc, scope, "shared", 1, outcome);
        defer alloc.free(key);
        try txn.put(key, &@as([8]u8, @splat(0)));
    }
    try stageCoverage(alloc, &txn, command, &transitions);
    try stageCoverage(alloc, &txn, command, &transitions);
    const marker = try epoch.marker(alloc, scope, "shared", 1, "doc");
    defer alloc.free(marker);
    try std.testing.expectEqualStrings("produced", try txn.get(marker));
    const missing = try epoch.counter(alloc, scope, "shared", 1, "terminal_failed");
    defer alloc.free(missing);
    var failed_graph = command;
    failed_graph.producer_kind = .graph;
    failed_graph.sources = &.{.{ .document_key = "doc", .content_digest = @splat(3), .timestamp = 1, .input_position = null }};
    try stageGraphCycleCoverage(alloc, &txn, failed_graph);
    try stageGraphCycleCoverage(alloc, &txn, failed_graph);
    try std.testing.expectEqualStrings("existing sibling output", try txn.get(second));
    try std.testing.expectEqualStrings("terminal_failed", try txn.get(marker));
    try std.testing.expectEqual(@as(u64, 1), try keys.decodeDerivedCoverageOutcomeCount(try txn.get(missing)));
    try stageCoverage(alloc, &txn, command, &transitions);
    try std.testing.expectEqualStrings("produced", try txn.get(marker));
    try std.testing.expectEqual(@as(u64, 0), try keys.decodeDerivedCoverageOutcomeCount(try txn.get(missing)));
    try txn.delete(missing);
    try std.testing.expectError(error.ArtifactCoverageBaselinePending, stageCoverage(alloc, &txn, command, &transitions));
    try txn.put(missing, &@as([8]u8, @splat(0)));
    command.mutations = &.{ .{ .family = .base_vector, .key = first, .value = null, .source_index = 0 }, .{ .family = .base_vector, .key = second, .value = null, .source_index = 0 } };
    try stageCoverage(alloc, &txn, command, &transitions);
    try stageCoverage(alloc, &txn, command, &transitions);
    try std.testing.expectEqualStrings("skipped", try txn.get(marker));
    const produced = try epoch.counter(alloc, scope, "shared", 1, "produced");
    defer alloc.free(produced);
    const skipped = try epoch.counter(alloc, scope, "shared", 1, "skipped");
    defer alloc.free(skipped);
    try std.testing.expectEqual(@as(u64, 0), try keys.decodeDerivedCoverageOutcomeCount(try txn.get(produced)));
    try std.testing.expectEqual(@as(u64, 1), try keys.decodeDerivedCoverageOutcomeCount(try txn.get(skipped)));
    command.sources = &.{.{ .document_key = "doc", .exists = false, .content_digest = @splat(0), .timestamp = 0, .input_position = .{ .raft = .{ .term = 1, .index = 2 } } }};
    try stageCoverage(alloc, &txn, command, &transitions);
    try std.testing.expectError(error.NotFound, txn.get(marker));
    try std.testing.expectEqual(@as(u64, 0), try keys.decodeDerivedCoverageOutcomeCount(try txn.get(skipped)));
    const sources = [_]Source{
        .{ .document_key = "doc", .content_digest = @splat(3), .timestamp = 1, .input_position = null },
        .{ .document_key = "other", .content_digest = @splat(4), .timestamp = 2, .input_position = null },
    };
    command.sources = &sources;
    command.publication_digest = command.digest();
    try command.validate(alloc);
    try stageRejection(&txn, command, 7, .baseline_pending);
    try stageReceipts(&txn, command, 8);
    const receipts = ReceiptSet.init(command);
    try std.testing.expectEqual(@as(u64, 8), (try receipts.read(&txn, sources[0])).?.sequence);
    try std.testing.expect((try receipts.read(&txn, sources[1])) == null);
    try std.testing.expect((try rejected(&txn, command)) == null);

    // A changed dependency invalidates even the unchanged first source's
    // receipt. A different command's rejection shares the response slot but
    // must not be removed by acceptance of this command.
    var changed_sources = sources;
    changed_sources[1].content_digest = @splat(5);
    var changed = command;
    changed.sources = &changed_sources;
    changed.publication_digest = changed.digest();
    try std.testing.expect((try ReceiptSet.init(changed).read(&txn, sources[0])) == null);
    try stageRejection(&txn, changed, 9, .stale_source);
    try stageReceipts(&txn, command, 10);
    try std.testing.expect((try rejected(&txn, changed)) != null);
    try stageRejection(&txn, changed, 11, .graph_cycle);
    try stageRejection(&txn, changed, 12, .baseline_pending);
    try stageRejection(&txn, changed, 13, .graph_cycle);
    try stageReceipts(&txn, command, 14);
    const cycle = (try rejected(&txn, changed)).?;
    try std.testing.expectEqual(.graph_cycle, cycle.reason);
    try std.testing.expectEqual(@as(u64, 11), cycle.applied_index);
    try std.testing.expectEqualDeep(cycle, (try latestGraphCycle(&txn, command)).?);
    try std.testing.expect((try rejected(&txn, command)) == null);
    var graph = changed;
    graph.producer_kind = .graph;
    graph.publication_digest = graph.digest();
    try stageRejection(&txn, graph, 14, .graph_constraint_capacity);
    const capacity = (try rejected(&txn, graph)).?;
    try std.testing.expectEqual(.graph_constraint_capacity, capacity.reason);
    try std.testing.expect(capacity.reason.preservesUpload());
    try requireUnrejectedGraphCandidate(&txn, graph);
    try stageRejection(&txn, graph, 15, .graph_cycle);
    try stageRejection(&txn, graph, 16, .graph_constraint_pending);
    try std.testing.expectEqual(.graph_cycle, (try rejected(&txn, graph)).?.reason);
    try std.testing.expectError(error.GraphCycle, requireUnrejectedGraphCandidate(&txn, graph));
    try std.testing.expect((try latestGraphCycleForSource(&txn, graph, sources[1])) == null);
    var multi = graph;
    multi.mutations = &.{
        graph.mutations[0],
        .{ .family = .graph, .key = second, .value = null, .source_index = 1 },
    };
    multi.publication_digest = multi.digest();
    const prior_position: Position = .{ .raft = .{ .term = 1, .index = 16 } };
    const prior_output = GraphOutputFence.init(multi, sources[1], prior_position).?;
    try prior_output.requireCurrent(&txn);
    try stageRejection(&txn, multi, 17, .graph_cycle);
    try std.testing.expectError(error.EnrichmentSourceChanged, prior_output.requireCurrent(&txn));
    const repaired_position: Position = .{ .raft = .{ .term = 2, .index = 18 } };
    try GraphOutputFence.init(multi, sources[1], repaired_position).?.requireCurrent(&txn);
    var dependency_first = multi;
    dependency_first.producer_scope_key = "another-scope";
    dependency_first.mutations = multi.mutations[1..];
    dependency_first.publication_digest = dependency_first.digest();
    try stageRejection(&txn, dependency_first, 17, .graph_cycle);
    try GraphOutputFence.init(dependency_first, sources[0], prior_position).?.requireCurrent(&txn);
    try std.testing.expectError(error.EnrichmentSourceChanged, GraphOutputFence.init(dependency_first, sources[1], prior_position).?.requireCurrent(&txn));
    try std.testing.expectEqual(multi.publication_digest, (try latestGraphCycleForSource(&txn, multi, sources[1])).?.publication_digest);
    // Updating the first source's response slot keeps the second source's
    // terminal response available to a retry of the original batch.
    try stageRejection(&txn, graph, 18, .graph_cycle);
    try std.testing.expectError(error.GraphCycle, requireUnrejectedGraphCandidate(&txn, multi));
    try std.testing.expectEqual(@as(u64, 17), (try rejected(&txn, multi)).?.applied_index);
    var second_owner_only = multi;
    second_owner_only.mutations = multi.mutations[1..];
    second_owner_only.publication_digest = second_owner_only.digest();
    try stageRejection(&txn, second_owner_only, 19, .graph_cycle);
    try std.testing.expectError(error.GraphCycle, requireUnrejectedGraphCandidate(&txn, graph));

    // Keep last-good status and semantic failure provenance across unrelated
    // catalog changes, even though each epoch has a different receipt key.
    const inspection = @import("artifact_graph_failure.zig");
    try txn.put(LocalDagBinding.present_key, "1");
    var new_epoch = graph;
    new_epoch.authority_epoch += 1;
    new_epoch.publication_digest = new_epoch.digest();
    try stageReceipts(&txn, new_epoch, 20);
    const held = GraphOutputFence.init(new_epoch, sources[0], .{ .raft = .{ .term = 2, .index = 20 } }).?;
    try held.requireCurrent(&txn);
    new_epoch.authority_epoch += 1;
    new_epoch.publication_digest = new_epoch.digest();
    try stageRejection(&txn, new_epoch, 21, .graph_cycle);
    try std.testing.expectError(error.EnrichmentSourceChanged, held.requireCurrent(&txn));
    var stale = (try inspection.inspect(alloc, &txn, graph.namespace, graph.producer_generation, graph.producer_name, sources[0].document_key)).?;
    defer stale.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, stale.manifest_json, "\"output_status\":\"stale\"") != null);
    new_epoch.authority_epoch += 1;
    new_epoch.publication_digest = new_epoch.digest();
    try stageReceipts(&txn, new_epoch, 22);
    try std.testing.expectError(error.EnrichmentSourceChanged, held.requireCurrent(&txn));
    try GraphOutputFence.init(new_epoch, sources[0], .{ .raft = .{ .term = 2, .index = 22 } }).?.requireCurrent(&txn);
    var repaired = (try inspection.inspect(alloc, &txn, graph.namespace, graph.producer_generation, graph.producer_name, sources[0].document_key)).?;
    defer repaired.deinit(alloc);
    try std.testing.expect(repaired.last_error_code == null);
    try std.testing.expect(std.mem.indexOf(u8, repaired.manifest_json, "\"output_status\":\"repaired\"") != null);

    graph.publication_digest = @splat(92);
    try requireUnrejectedGraphCandidate(&txn, graph);
}

test "ordered artifact inventory producer dispatch preserves foreign named failures" {
    const Harness = struct {
        fn enqueue(_: *anyopaque, _: Namespace, _: []const u8) !void {
            return error.NotLeader;
        }
        fn dispatch(contract: *const @import("antfly_runtime_abi").native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: *anyopaque) callconv(.c) @import("antfly_runtime_abi").error_abi.Status {
            return Dispatcher.NativeBoundary.local_dispatch(contract, callback, args, output);
        }
    };
    var context: u8 = 0;
    const dispatcher: Dispatcher = .{ .ptr = &context, .enqueue = Harness.enqueue, .callback_dispatch = Harness.dispatch };
    try std.testing.expectError(error.NotLeader, dispatcher.enqueueCommand(@splat(1), "control"));
    try std.testing.expectError(error.ArtifactPublicationPending, dispatcher.submit(@splat(1), "output"));
}

test "privacy publication control pages admit one large key within bounded identity budgets" {
    const a = std.testing.allocator;
    const document = try a.alloc(u8, 5 * 1024 * 1024);
    defer a.free(document);
    @memset(document, 'x');
    const physical = try keys.documentKeyAlloc(a, document);
    defer a.free(physical);
    const page = BaselinePage{ .observed_term = 1, .observed_index = 1, .expected_cursor = "", .next_cursor = physical, .upper_bound = physical, .row_keys = &.{physical}, .at_end = true };
    try page.validate();
    var too_many = page;
    const second = try std.mem.concat(a, u8, &.{ physical, "z" });
    defer a.free(second);
    too_many.next_cursor = second;
    too_many.upper_bound = second;
    too_many.row_keys = &.{ physical, second };
    try std.testing.expectError(error.InvalidBatchRequest, too_many.validate());
    try (ValidationPage{ .mutation_epoch = 1, .expected_cursor = "", .next_cursor = "x", .at_end = true, .repair_documents = &.{document} }).validate();
    try (CompletionPage{ .document_key = document, .visits = 1, .bytes = 1024, .before = @splat(1), .after = @splat(2) }).validate();
    try (CensusPage{ .document_key = document, .chunk_name = "chunk", .visits = 1, .bytes = 1024, .before = @splat(1), .after = @splat(2) }).validate();
    try (CompletionPage{ .document_key = "", .visits = 1, .bytes = 1024, .before = @splat(1), .after = @splat(2) }).validate();
    try (CensusPage{ .document_key = "", .chunk_name = "chunk", .visits = 1, .bytes = 1024, .before = @splat(1), .after = @splat(2) }).validate();
    try std.testing.expectEqual(@as(usize, 64 * 1024 * 1024), max_payload_bytes);
    try std.testing.expect(max_identity_bytes >= 4 * physical.len);
}
