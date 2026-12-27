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
    mode: enum(u8) { activate, publish, baseline, validate_inputs, census, complete_streams, reconcile_units, append_chunks, prune_chunks, request_invocation = 10 } = .publish,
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

    pub fn requiresModelReader(self: Command) bool {
        return self.mode == .request_invocation or self.invocation_digest != null;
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
            if (self.mode != .publish or self.producer_kind != .index) return error.InvalidBatchRequest;
            if (self.mutations.len > 1) {
                if (self.mutation_preconditions.len != self.mutations.len or
                    !isRevisionBoundChunkVectorSet(self.producer_scope_key, self.producer_artifact_name, self.mutations)) return error.InvalidBatchRequest;
            } else if ((self.producer_scope_key.len == 0 and self.sources.len != 1) or self.mutation_preconditions.len != 1 or self.mutations.len != 1 or
                self.mutations[0].family != (if (self.producer_scope_key.len == 0) @as(@FieldType(Mutation, "family"), .base_vector) else @as(@FieldType(Mutation, "family"), .derived_vector)) or !std.mem.eql(u8, self.mutations[0].key, self.mutation_preconditions[0].key)) return error.InvalidBatchRequest;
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
        if (self.mode != .publish and self.mode != .append_chunks and self.mode != .prune_chunks) {
            if (self.producer_kind != .index) return error.InvalidBatchRequest;
            if (self.producer_scope_key.len != 0) return error.InvalidBatchRequest;
            if (self.mutation_preconditions.len != 0) return error.InvalidBatchRequest;
            if (self.producer_name.len != 0 or self.producer_artifact_name.len != 0 or self.producer_generation != 0 or self.sources.len != 0 or self.artifact_sources.len != 0 or self.mutations.len != 0 or
                !std.mem.eql(u8, &self.publication_digest, &self.digest())) return error.InvalidBatchRequest;
            return;
        }
        if ((self.producer_generation == 0 and self.producer_kind != .resolver) or
            self.producer_name.len == 0 or self.producer_artifact_name.len == 0 or self.sources.len == 0 or
            self.sources.len > max_source_documents or (self.mutations.len == 0 and self.mode != .prune_chunks and self.mode != .append_chunks) or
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
        for ([_][]const ArtifactSource{ self.artifact_sources, self.mutation_preconditions }) |guards| {
            mutations.clearRetainingCapacity();
            for (guards, 0..) |source, source_order| {
                if (source.source_index >= self.sources.len or !guardedArtifactKey(source.key)) return error.InvalidBatchRequest;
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

pub const Receipt = struct { publication_digest: Digest, sequence: u64 };
pub const Rejection = enum(u8) { stale_source = 1, stale_catalog = 2, sealed_source = 3, invalid_output = 4, baseline_pending = 5 };
pub const Rejected = struct { publication_digest: Digest, applied_index: u64, reason: Rejection };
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

/// Adoption of an absent output can create its first local tombstone witness
/// without replaying a donor mutation. The caller must CAS both absence and
/// missing revision before staging this in the same writer transaction.
pub fn stageArtifactTombstoneRevision(txn: anytype, namespace: Namespace, artifact_key: []const u8, position: Position) !void {
    if (!guardedArtifactKey(artifact_key)) return error.InvalidBatchRequest;
    try position.requireNamespace(namespaceFromBytes(namespace));
    const encoded = try position.encode();
    try txn.put(&artifactRevisionKey(namespace, artifact_key), &encoded);
}

pub fn guardedArtifactKey(key_bytes: []const u8) bool {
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

pub fn validateArtifactSources(alloc: std.mem.Allocator, txn: anytype, namespace: Namespace, sources: []const Source, artifact_sources: []const ArtifactSource) !void {
    for (artifact_sources) |source| {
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
            var actual: Digest = undefined;
            std.crypto.hash.sha2.Sha256.hash(value, &actual, .{});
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

pub fn rejectionKey(command: Command) RejectionKey {
    const source: Source = if (command.sources.len != 0) command.sources[0] else .{
        .document_key = "",
        .content_digest = @splat(0),
        .timestamp = 0,
        .input_position = null,
    };
    var key: [receipt_prefix.len + 33]u8 = undefined;
    @memcpy(key[0 .. key.len - 1], &receiptKey(command, source));
    key[key.len - 1] = 0xff;
    return key;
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
    std.crypto.hash.Blake3.hash(raw[0..45], raw[45..77], .{});
    try txn.put(&rejectionKey(command), &raw);
}

pub fn rejected(txn: anytype, command: Command) !?Rejected {
    return rejectedAt(txn, rejectionKey(command), command.publication_digest);
}

pub fn rejectedAt(txn: anytype, key: RejectionKey, publication_digest: Digest) !?Rejected {
    const raw = txn.get(&key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (raw.len != 77 or !std.mem.eql(u8, raw[0..4], "APX1")) return error.ArtifactCatalogCorrupt;
    var digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(raw[0..45], &digest, .{});
    if (!std.mem.eql(u8, &digest, raw[45..77])) return error.ArtifactCatalogCorrupt;
    const reason = std.enums.fromInt(Rejection, raw[4]) orelse return error.ArtifactCatalogCorrupt;
    const index = std.mem.readInt(u64, raw[37..45], .little);
    if (index == 0) return error.ArtifactCatalogCorrupt;
    if (!std.mem.eql(u8, &publication_digest, raw[5..37])) return null;
    return .{ .publication_digest = raw[5..37].*, .applied_index = index, .reason = reason };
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
    }
    // A successful retry supersedes its temporary rejection, atomically with
    // acceptance. Do not erase another command's response in the shared slot.
    if (try rejected(txn, command) != null) try txn.delete(&rejectionKey(command));
}

pub fn validateRequest(alloc: std.mem.Allocator, request: anytype) !void {
    const command = request.artifact_publication orelse return;
    try command.validate(alloc);
    const defaults: @TypeOf(request) = .{};
    inline for (@typeInfo(@TypeOf(request)).@"struct".field_names, @typeInfo(@TypeOf(request)).@"struct".field_types) |reflected_name, field_type| {
        if (comptime std.mem.eql(u8, reflected_name, "document_version_scheme")) continue;
        if (comptime !std.mem.eql(u8, reflected_name, "artifact_publication") and
            !std.mem.eql(u8, reflected_name, "sync_level") and !std.mem.eql(u8, reflected_name, "timestamp"))
        {
            if (comptime @typeInfo(field_type) == .pointer and @typeInfo(field_type).pointer.size == .slice) {
                if (@field(request, reflected_name).len != 0) return error.InvalidBatchRequest;
            } else if (!std.meta.eql(@field(request, reflected_name), @field(defaults, reflected_name))) return error.InvalidBatchRequest;
        }
    }
}

/// Must run inside the same writer transaction as final publication. An empty
/// artifact source guard is never interpreted as a missing document permission.
pub fn validateSources(alloc: std.mem.Allocator, txn: anytype, namespace: Namespace, sources: []const Source) !void {
    for (sources) |source| {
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

pub const DispatchReceipt = @import("kernel_owner_abi").ArtifactDispatchReceipt;

pub const Dispatcher = struct {
    pub fn catalogRevision(self: Dispatcher) u64 {
        return @atomicLoad(u64, self.catalog_revision orelse return 0, .acquire);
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
    /// A scheduling hint only. The owner checks leadership again on
    /// submission and ordered apply checks the captured input revisions.
    can_produce_fn: ?*const fn (*anyopaque) callconv(.c) u8 = null,

    pub fn canProduce(self: Dispatcher) bool {
        const current = self.can_produce_fn orelse return true;
        return current(self.ptr) != 0;
    }

    pub fn appliedPosition(self: Dispatcher) DispatchReceipt.Applied {
        var applied: DispatchReceipt.Applied = .{};
        if (self.applied_fn) |observe| observe(self.ptr, &applied);
        return applied;
    }

    pub fn submitTracked(self: Dispatcher, namespace: Namespace, command: []const u8) !DispatchReceipt {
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
    coverage: []const Coverage = &.{},
    chunk_fence: ?@import("artifact_chunk_publication.zig").Fence = null,
    chunk_vector_fence: ?@import("artifact_chunk_vector_publication.zig").Fence = null,
    asset_upstream_fences: []@import("artifact_asset_publication.zig").UpstreamFence = &.{},
    target_hints: ?[]const @import("derived/change_journal.zig").TargetHint = null,
    pub fn deinit(self: *@This()) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub const PreparedBaseVectors = PreparedEffects;
pub const Coverage = struct { index_name: []const u8, generation: u64, document_key: []const u8, artifact_names: []const []const u8 = &.{}, artifact_keys: []const []const u8 = &.{}, outcome: ?enum { produced, skipped } = null };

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
    const epoch = @import("artifact_coverage_epoch.zig");
    const scope = epoch.forCommand(command);
    const outcomes = [_][]const u8{ "produced", "skipped", "terminal_failed" };
    for (coverage) |item| {
        var produced = false;
        for (item.artifact_keys) |key| {
            const present = for (command.mutations) |effect| {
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
            const present = for (command.mutations) |effect| {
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
        const target: ?usize = if (tombstonedSource(command.sources, item.document_key)) null else if (item.outcome) |outcome| (if (outcome == .produced) @as(usize, 0) else 1) else if (produced) 0 else 1;
        const marker = try epoch.marker(alloc, scope, item.index_name, item.generation, item.document_key);
        defer alloc.free(marker);
        const previous_raw = txn.get(marker) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        const previous: ?usize = if (previous_raw) |raw| for (outcomes, 0..) |name, index| {
            if (std.mem.eql(u8, name, raw)) break index;
        } else return error.InvalidDerivedCoverageOutcome else null;
        var counters: [3][]u8 = undefined;
        var initialized: usize = 0;
        defer for (counters[0..initialized]) |counter| alloc.free(counter);
        var counts: [3]u64 = undefined;
        for (outcomes, 0..) |name, index| {
            const counter = try epoch.counter(alloc, scope, item.index_name, item.generation, name);
            counters[index] = counter;
            initialized += 1;
            const raw = txn.get(counter) catch |err| switch (err) {
                error.NotFound => return error.ArtifactCoverageBaselinePending,
                else => return err,
            };
            counts[index] = try keys.decodeDerivedCoverageOutcomeCount(raw);
        }
        // Even an unchanged marker needs a complete accounting baseline.
        // Otherwise an old marker can certify a new publication while its
        // generation is still missing the counters required for drain/seal.
        if (previous == target) continue;
        for (counts, 0..) |old_count, index| {
            if (previous != index and target != index) continue;
            var count = old_count;
            if (previous == index) count = std.math.sub(u64, count, 1) catch return error.InvalidDerivedCoverageCounter;
            if (target == index) count = std.math.add(u64, count, 1) catch return error.InvalidDerivedCoverageCounter;
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, count, .little);
            try txn.put(counters[index], &encoded);
        }
        if (target) |index| try txn.put(marker, outcomes[index]) else try txn.delete(marker);
    }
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

test "ordered artifact inventory publication coverage is point bounded idempotent and accounts sibling streams" {
    const alloc = std.testing.allocator;
    const Txn = struct {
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
    var txn: Txn = .{ .rows = std.StringHashMap([]u8).init(alloc) };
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
