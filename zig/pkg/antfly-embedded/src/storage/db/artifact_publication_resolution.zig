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

//! Resolver input authority. Provider execution does not retain a storage
//! snapshot: every observed input is checked together at ordered publication.
const std = @import("std");
const publication = @import("artifact_publication.zig");
const inventory = @import("artifact_inventory.zig");
const catalog = @import("catalog/resolver_catalog.zig");
const resolver_lib = @import("antfly_resolver");
const runtime = @import("resolution_runtime.zig");
const keys = @import("../internal_keys.zig");
const resources = @import("../resource_manager.zig");
const transport_codec = @import("artifact_publication_transport_codec.zig");
const Clock = @import("antfly_platform").clock.Clock;

pub const Token = @import("artifact_producer_context.zig").Token;

/// The caller reads authority, catalog and primary input in one read
/// transaction. No local replay number substitutes for owner position.
fn capture(alloc: std.mem.Allocator, txn: anytype, config: catalog.ResolverConfig, doc_key: []const u8) !?Token {
    const authority = (try publication.authority(txn)) orelse return null;
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    const ordered = (try inventory.load(owned, txn)) orelse return error.ArtifactCatalogDrift;
    const binding = ordered.value.command.binding;
    if (binding.effect_protocol < 15 or binding.epoch != authority.epoch or
        !std.mem.eql(u8, &binding.digest, &authority.catalog_digest) or
        !std.mem.eql(u8, &ordered.value.command.namespace, &authority.namespace))
    {
        std.log.debug("resolver publication ordered authority differs", .{});
        return error.ArtifactCatalogDrift;
    }
    const local = try inventory.catalogs(txn);
    if (!std.mem.eql(u8, &local.digest(), &binding.digest)) {
        std.log.debug("resolver publication local catalog differs", .{});
        return error.ArtifactCatalogDrift;
    }
    const resolvers = try catalog.deserializeCatalog(owned, local.resolvers);
    const expected = try std.json.Stringify.valueAlloc(owned, config, .{});
    const matched = for (resolvers) |resolver| {
        if (!std.mem.eql(u8, resolver.name, config.name)) continue;
        const actual = try std.json.Stringify.valueAlloc(owned, resolver, .{});
        break std.mem.eql(u8, expected, actual);
    } else false;
    if (!matched) {
        std.log.debug("resolver publication config differs name={s} generation={d}", .{ config.name, config.config_generation });
        return error.ArtifactCatalogDrift;
    }
    const producer_name = try owned.dupe(u8, config.name);
    const artifact_name = try owned.dupe(u8, config.resolution_artifact);
    const source = publication.capturePrimarySource(owned, txn, authority.namespace, doc_key) catch |err| switch (err) {
        error.EnrichmentSourceChanged => try publication.capturePrimaryTombstoneSource(owned, txn, authority.namespace, doc_key),
        else => return err,
    };
    return .{
        .arena = arena,
        .namespace = authority.namespace,
        .epoch = authority.epoch,
        .catalog_digest = authority.catalog_digest,
        .producer_name = producer_name,
        .producer_kind = .resolver,
        .producer_generation = config.config_generation,
        .artifact_name = artifact_name,
        .source = source,
    };
}

fn setSourceScope(self: *Token, source_key: []const u8) !void {
    const alloc = self.arena.allocator();
    var parsed = (try runtime.parseSourceArtifactKeyAlloc(alloc, source_key)) orelse return error.InvalidBatchRequest;
    defer parsed.deinit(alloc);
    if (!std.mem.eql(u8, parsed.doc_key, self.source.document_key)) return error.InvalidBatchRequest;
    self.producer_scope_key = if (std.mem.eql(u8, parsed.resolution_scope_key, parsed.doc_key)) "" else try alloc.dupe(u8, source_key);
}

pub const EncodingAdmission = struct {
    const Input = struct {
        receipt: publication.ReceiptKey,
        primary_revision: ?publication.Position,
        upstream_revision: ?publication.Position,
    };
    const refresh_interval_ns: u64 = 5 * std.time.ns_per_s;
    const hard_limit_refresh_ns: u64 = runtime.publication_limit_retry_ms * std.time.ns_per_ms;
    clock: Clock = Clock.real(),
    denied: ?struct { input: Input, bytes: usize, refresh_at_ns: u64 } = null,
    hard_limit_blocked: bool = false,

    fn preflight(self: *EncodingAdmission, manager: *resources.ResourceManager, input: Input, minimum: usize) !void {
        // The estimate does not describe the complete causal read set. Let
        // one fresh attempt observe changed candidates, overrides and
        // siblings even if the primary and upstream revisions stayed fixed.
        if (self.denied) |old| {
            if (!std.meta.eql(old.input, input) or self.clock.nowRealtimeNs() >= old.refresh_at_ns)
                self.denied = null;
        }
        const required = if (self.denied) |old| @max(old.bytes, minimum) else minimum;
        // This is a capacity check only. Candidate search and inference
        // admit their own working sets, so never overlap their memory with
        // the encoder reservation.
        const slice: resources.Slice = .relational_preparation_working_set;
        if (manager.availableAdmissionBytes(slice) >= required) return;
        const denial = manager.classifyRequestDenial(slice, required);
        if (denial == error.ResourceRequestTooLarge) {
            self.hard_limit_blocked = true;
            return denial;
        }
        _ = manager.reclaimForAllocation(slice, required);
        if (manager.availableAdmissionBytes(slice) < required) return error.ResourceTemporarilyUnavailable;
    }

    fn encode(self: *EncodingAdmission, budget: *resources.BudgetedAllocator, input: Input, command: publication.Command) ![]u8 {
        const bytes = transport_codec.encodeAlloc(budget.allocator(), command) catch |err| {
            if (err == error.OutOfMemory) if (budget.allocationFailureThreadSafe()) |failure| if (failure.cause == .admission) {
                const previous = if (self.denied) |old| if (std.meta.eql(old.input, input)) old.bytes else 0 else 0;
                const demand = failure.requested_bytes +| @as(usize, @intCast(failure.live_bytes));
                const denial = budget.reservation.manager.classifyRequestDenial(budget.reservation.slice, demand);
                self.hard_limit_blocked = denial == error.ResourceRequestTooLarge;
                self.denied = .{
                    .input = input,
                    .bytes = @max(previous, demand),
                    .refresh_at_ns = self.clock.nowRealtimeNs() +| if (self.hard_limit_blocked) hard_limit_refresh_ns else refresh_interval_ns,
                };
                return denial;
            };
            return err;
        };
        self.denied = null;
        return bytes;
    }
};

/// Process one replay window through the ordered owner. A successful enqueue
/// never advances the resolver watermark. Each sibling starts only after the
/// previous resolver's input-bound receipt is locally durable.
pub fn process(
    alloc: std.mem.Allocator,
    store: anytype,
    dispatcher: ?publication.Dispatcher,
    resource_manager: ?*resources.ResourceManager,
    encoding_admission: *EncodingAdmission,
    resolvers: []const catalog.ResolverConfig,
    fallback: resolver_lib.ArtifactStore,
    provider: ?resolver_lib.CandidateProvider,
    changed_keys: []const []const u8,
    candidate_source: ?runtime.CandidateSource,
    embedder: ?@import("enrichment/embedder.zig").DenseEmbedder,
) !bool {
    encoding_admission.hard_limit_blocked = false;
    {
        var read = try store.beginReadTxnWithBlockCacheAdmission(.transient);
        defer read.abort();
        if (try publication.authority(&read) == null) {
            return false;
        }
    }
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    var sources: std.ArrayList([]const u8) = .empty;

    for (changed_keys) |key| {
        try runtime.appendDescriptionSources(scratch, resolvers, key, &sources);
        const source_key = if (try runtime.parseSourceArtifactKeyAlloc(scratch, key) != null) key else blk: {
            const source = (try runtime.sourceExtractionKeyForResolutionKeyAlloc(scratch, resolvers, key)) orelse continue;
            // Retirement deletes do not re-drive and resurrect their output.
            if (try fallback.get(scratch, key) == null) continue;
            break :blk source;
        };
        for (sources.items) |existing| {
            if (std.mem.eql(u8, existing, source_key)) break;
        } else try sources.append(scratch, source_key);
    }
    for (sources.items) |key| {
        var parsed = (try runtime.parseSourceArtifactKeyAlloc(scratch, key)) orelse continue;
        defer parsed.deinit(scratch);
        for (resolvers) |*config| {
            if (!runtime.resolverMatchesArtifact(config, parsed.source_artifact_kind, parsed.artifact_name)) continue;
            var work_arena = std.heap.ArenaAllocator.init(alloc);
            defer work_arena.deinit();
            const work = work_arena.allocator();

            var token = blk: {
                var read = try store.beginReadTxnWithBlockCacheAdmission(.transient);
                defer read.abort();
                break :blk (try capture(alloc, &read, config.*, parsed.doc_key)) orelse return error.ArtifactCatalogDrift;
            };
            defer token.deinit();

            try setSourceScope(&token, key);
            const selector = try token.command(&.{});
            const input: EncodingAdmission.Input = blk: {
                // Discover the accepted input set by stable stream identity
                // before candidate lookup or provider execution. Comparing a
                // freshly empty recorder with the receipt cannot find an
                // accepted causal read set, and would repeat inference after
                // every lost reply/restarted replay window.
                var read = try store.beginReadTxnWithBlockCacheAdmission(.transient);
                defer read.abort();

                var accepted = @import("artifact_producer_provenance.zig").readCurrentForSource(alloc, &read, selector, token.source) catch |err| switch (err) {
                    error.EnrichmentSourceChanged => null,
                    else => return err,
                };
                if (accepted) |*value| {
                    value.deinit();
                    continue;
                }
                break :blk .{
                    .receipt = publication.receiptKey(selector, token.source),
                    .primary_revision = token.source.input_position,
                    .upstream_revision = try publication.artifactRevision(&read, token.namespace, key),
                };
            };

            // Check the measured demand on retry before provider work.
            // Reserve the actual encoder memory after candidate search.
            if (resource_manager) |owner|
                try encoding_admission.preflight(owner, input, try transport_codec.encodedLength(selector));

            var port = dispatcher orelse return error.ArtifactCatalogDrift;
            port.work_token = try port.acquireWork();
            const output_key = try keys.resolutionArtifactKeyAlloc(work, parsed.resolution_scope_key, config.resolution_artifact);
            const control_key = try runtime.reviewOverrideArtifactKeyAlloc(work, parsed.resolution_scope_key, config.source_artifact, config.resolution_artifact);
            var recorder: RecordingStore(@TypeOf(store.*)) = .{ .store = store, .fallback = fallback, .token = &token, .output_key = output_key, .upstream_key = key, .control_key = control_key };
            const value: ?[]const u8 = if (!token.source.exists) blk: {
                // A genuine primary tombstone authorizes cleanup only. Never
                // run inference on an orphaned extraction or resurrect output.
                _ = try recorder.artifactStore().get(work, key);
                _ = try recorder.artifactStore().get(work, output_key);
                break :blk null;
            } else blk: {
                const outcome = (try runtime.processChangedExtractionWithConfig(work, resolvers, config, recorder.artifactStore(), provider, key, candidate_source, embedder, .deferred, &.{})) orelse return error.ArtifactCatalogDrift;
                break :blk switch (outcome.result) {
                    .written => outcome.resolution_value,
                    .unchanged => try recorder.artifactStore().get(work, output_key),
                    .cleared, .source_missing => null,
                };
            };

            const command = try token.command(&.{.{ .family = .resolution, .key = output_key, .value = value, .source_index = 0 }});
            try command.validate(work);
            {
                var read = try store.beginReadTxnWithBlockCacheAdmission(.transient);
                defer read.abort();

                try token.validateInputs(work, &read);
                // The accepted receipt precedes CAS validation: accepting this
                // very output necessarily changes its old-value precondition.
                if (try publication.readReceipt(&read, command, token.source) != null) continue;
                try publication.validateArtifactSources(work, &read, token.namespace, token.sources(), token.preconditions.items);
            }

            var budget = if (resource_manager) |owner|
                resources.BudgetedAllocator.initReclaiming(owner, .relational_preparation_working_set, alloc, 1)
            else
                null;
            defer if (budget) |*tracked| tracked.deinit();
            const transport = if (budget) |*tracked| tracked.allocator() else alloc;
            const bytes = if (budget) |*tracked|
                try encoding_admission.encode(tracked, input, command)
            else
                try transport_codec.encodeAlloc(transport, command);
            defer transport.free(bytes);
            var receipt = try port.submitTracked(command.namespace, bytes);
            receipt.release();
            return error.ArtifactPublicationPending;
        }
    }
    return true;
}

/// Reads authored artifact inputs and their mutation position from the same
/// short snapshot. The resolver's own existing output is a CAS precondition,
/// not an input dependency (otherwise publishing would change its job key).
/// Metadata handoff records and candidate queries use the original adapter.
pub fn RecordingStore(comptime Store: type) type {
    return struct {
        store: *Store,
        fallback: resolver_lib.ArtifactStore,
        token: *Token,
        output_key: []const u8,
        upstream_key: []const u8,
        control_key: []const u8,
        const Self = @This();

        pub fn artifactStore(self: *Self) resolver_lib.ArtifactStore {
            return .{ .ptr = self, .vtable = &.{ .get = get, .put = put, .delete = delete, .scan_prefix = scan, .materialize_row = materialize } };
        }

        fn get(ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8) anyerror!?[]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!publication.guardedArtifactKey(key))
                return self.fallback.get(alloc, key);
            var txn = try self.store.beginReadTxnWithBlockCacheAdmission(.transient);
            defer txn.abort();
            if (std.mem.eql(u8, key, self.control_key)) {
                // Curator decisions are primary control state. Guard their
                // presence and bytes in the resolver's causal read set; they
                // have no derived producer whose receipt could authorize them.
                const raw = txn.get(key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                try self.token.observe(key, raw, try publication.artifactRevision(&txn, self.token.namespace, key));
                return if (raw) |value| try alloc.dupe(u8, value) else null;
            }
            var input = try @import("artifact_extraction_generation.zig").captureInput(alloc, &txn, key);
            defer input.deinit();
            const raw = input.value;
            if (std.mem.eql(u8, self.output_key, key)) {
                const position = try publication.artifactRevision(&txn, self.token.namespace, key);
                try self.token.observePrecondition(key, raw, position);
            } else {
                if (self.token.source.exists) {
                    var upstream = try @import("artifact_producer_provenance.zig").readCurrentForArtifact(alloc, &txn, input.proofKey(key), input.proofValue());
                    defer if (upstream) |*proof| proof.deinit();
                    if (upstream) |proof| {
                        try self.token.inheritProof(proof.proof);
                    } else if (input.head_value != null or input.require_absence_proof or (raw != null and std.mem.eql(u8, key, self.upstream_key))) return error.ArtifactPublicationPending;
                }
                try input.observe(self.token, &txn, key);
            }
            return if (raw) |value| try alloc.dupe(u8, value) else null;
        }

        fn put(_: *anyopaque, _: []const u8, _: []const u8) anyerror!void {
            return error.ArtifactCatalogDrift;
        }
        fn delete(_: *anyopaque, _: []const u8) anyerror!void {
            return error.ArtifactCatalogDrift;
        }
        fn scan(ptr: *anyopaque, lower: []const u8, upper: []const u8, ctx: *anyopaque, consume: *const fn (*anyopaque, []const u8, []const u8) anyerror!void) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.fallback.scanPrefix(lower, upper, ctx, consume);
        }
        fn materialize(ptr: *anyopaque, alloc: std.mem.Allocator, key: []const u8, raw: []const u8) anyerror![]u8 {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.fallback.materializeRow(alloc, key, raw);
        }
    };
}

/// Ordered apply derives replay work from validated final resolution bytes;
/// neither provider callers nor the wire supply replay payloads or hints.
pub fn prepareResolution(alloc: std.mem.Allocator, command: publication.Command, catalogs: inventory.Catalogs) !publication.PreparedEffects {
    try command.validate(alloc);
    if (command.mode != .publish or command.producer_kind != .resolver) return error.InvalidBatchRequest;
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    const configs = try catalog.deserializeCatalog(owned, catalogs.resolvers);
    const config = for (configs) |candidate| {
        if (std.mem.eql(u8, candidate.name, command.producer_name)) break candidate;
    } else return error.EnrichmentSourceChanged;
    if (config.config_generation != command.producer_generation or
        !std.mem.eql(u8, config.resolution_artifact, command.producer_artifact_name)) return error.EnrichmentSourceChanged;
    const changed = try owned.alloc([]const u8, command.mutations.len);
    for (command.mutations, 0..) |mutation, i| {
        if (mutation.family != .resolution or !keys.isResolutionArtifactKey(mutation.key)) return error.InvalidBatchRequest;
        var approved_prefix: ?[]const u8 = null;
        for (command.artifact_sources) |source| {
            if (source.source_index != mutation.source_index) continue;
            var parsed = (try runtime.parseSourceArtifactKeyAlloc(owned, source.key)) orelse continue;
            defer parsed.deinit(owned);
            if (!runtime.resolverMatchesArtifact(&config, parsed.source_artifact_kind, parsed.artifact_name)) continue;
            const expected = try keys.resolutionArtifactKeyAlloc(owned, parsed.resolution_scope_key, config.resolution_artifact);
            if (!std.mem.eql(u8, expected, mutation.key)) continue;
            if (mutation.value != null and source.content_digest == null) return error.InvalidBatchRequest;
            approved_prefix = (try @import("resolver_domain.zig").bind(owned, config.candidate_key_prefix, config.key_template, parsed.doc_key)).prefix;
            break;
        }
        const prefix = approved_prefix orelse return error.InvalidBatchRequest;
        if (mutation.value) |raw| {
            var result = resolver_lib.parseResolution(owned, raw) catch return error.InvalidBatchRequest;
            defer result.deinit();
            // The producer identity tracks the definition generation. Curation
            // advances the effective resolution generation without changing that
            // identity; the catalog digest fences both in this transaction.
            if (result.config_generation != config.effectiveGeneration()) return error.InvalidBatchRequest;
            for (result.entities) |entity| {
                if (!std.mem.eql(u8, entity.doc_ref.table, config.table)) return error.InvalidBatchRequest;
                @import("resolver_domain.zig").validateEntity(prefix, config.table, entity) catch return error.InvalidBatchRequest;
            }
        }
        changed[i] = try owned.dupe(u8, mutation.key);
    }
    return .{ .arena = arena, .batch = .{ .changed_artifact_keys = changed }, .target_hints = &.{ .graph, .promotion, .resolution } };
}

/// A handoff marker certifies the atomic durable replay/outbox obligation,
/// not that graph or remote entity consumers have already completed it.
pub fn stageHandoff(alloc: std.mem.Allocator, txn: anytype, command: publication.Command) !void {
    if (command.producer_kind != .resolver) return error.InvalidBatchRequest;
    const handoff = @import("resolution_handoff.zig");
    const active = (try publication.authority(txn)) orelse return error.ArtifactCatalogDrift;
    for (command.mutations) |mutation| {
        if (mutation.family != .resolution) return error.InvalidBatchRequest;
        // Resolution changes invalidate graph consumers even when the primary
        // document is unchanged. Persist the producer revisit with the handoff;
        // accepted asset/provider output is reused during that bounded retry.
        const source = command.sources[mutation.source_index];
        _ = try @import("artifact_producer_obligations.zig").mark(alloc, txn, active, source.document_key, source.input_position);
        const marker = try handoff.keyAlloc(alloc, mutation.key);
        defer alloc.free(marker);
        if (mutation.value) |raw| {
            try txn.put(marker, &handoff.value(raw));
        } else txn.delete(marker) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
    }
}

test "ordered resolver input read set rejects mixed values and changed absences" {
    var token: Token = .{
        .arena = std.heap.ArenaAllocator.init(std.testing.allocator),
        .namespace = @splat(1),
        .epoch = 1,
        .catalog_digest = @splat(2),
        .producer_name = "resolver",
        .producer_kind = .resolver,
        .producer_generation = 7,
        .artifact_name = "decisions",
        .source = .{ .document_key = "doc", .content_digest = @splat(3), .timestamp = 10, .input_position = null },
    };
    defer token.deinit();
    try token.observe("source-artifact", "original", null);
    try token.observe("source-artifact", "original", null);
    try std.testing.expectEqual(@as(usize, 1), token.reads.items.len);
    try std.testing.expectError(error.EnrichmentSourceChanged, token.observe("source-artifact", "replacement", null));
    try token.observe("review-override", null, null);
    try std.testing.expectError(error.EnrichmentSourceChanged, token.observe("review-override", "new override", null));
    try token.observe("sibling", "same bytes", .{ .raft = .{ .term = 1, .index = 8 } });
    try std.testing.expectError(error.EnrichmentSourceChanged, token.observe("sibling", "same bytes", .{ .raft = .{ .term = 1, .index = 10 } }));
    try std.testing.expectEqual(@as(usize, 3), token.reads.items.len);
    try std.testing.expectEqualStrings("review-override", token.reads.items[0].key);
    try std.testing.expectEqualStrings("sibling", token.reads.items[1].key);
    const before = try token.command(&.{});
    const logical_digest = before.inputDigest();
    const full_digest = before.digest();
    try token.observePrecondition("own-output", null, null);
    const after = try token.command(&.{});
    try std.testing.expectEqualSlices(u8, &logical_digest, &after.inputDigest());
    try std.testing.expect(!std.mem.eql(u8, &full_digest, &after.digest()));
    try std.testing.expectError(error.EnrichmentSourceChanged, token.observePrecondition("own-output", "changed", null));
}

test "ordered artifact inventory resolver inherits causal sources with stable sorted ordinals" {
    const alloc = std.testing.allocator;
    var token: Token = .{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .namespace = @splat(1),
        .epoch = 1,
        .catalog_digest = @splat(2),
        .producer_name = "resolver",
        .producer_kind = .resolver,
        .producer_generation = 7,
        .artifact_name = "decisions",
        .source = .{ .document_key = "middle", .content_digest = @splat(3), .timestamp = 10, .input_position = null },
    };
    defer token.deinit();
    const input_key = try keys.artifactNamedPrefixAlloc(alloc, "middle", "asset", "extraction");
    defer alloc.free(input_key);
    const neighbor_key = try keys.artifactNamedPrefixAlloc(alloc, "ahead", "asset", "context");
    defer alloc.free(neighbor_key);
    const output_key = try keys.resolutionArtifactKeyAlloc(alloc, "middle", "decisions");
    defer alloc.free(output_key);
    try token.observe(input_key, "source", null);
    try token.observePrecondition(output_key, null, null);
    const sources_value = [_]publication.Source{
        .{ .document_key = "ahead", .content_digest = @splat(4), .timestamp = 9, .input_position = null },
        token.source,
        .{ .document_key = "tail", .content_digest = @splat(5), .timestamp = 11, .input_position = null },
    };
    const upstream: publication.Command = .{
        .namespace = token.namespace,
        .authority_epoch = token.epoch,
        .catalog_digest = token.catalog_digest,
        .producer_kind = .enrichment,
        .producer_name = "extractor",
        .producer_generation = 1,
        .producer_artifact_name = "extraction",
        .sources = &sources_value,
        .artifact_sources = &.{.{ .key = neighbor_key, .content_digest = @splat(6), .input_position = null, .source_index = 0 }},
        .mutations = &.{},
        .publication_digest = @splat(7),
    };
    const proof: @import("artifact_producer_provenance.zig").Proof = .{
        .namespace = upstream.namespace,
        .authority_epoch = upstream.authority_epoch,
        .catalog_digest = upstream.catalog_digest,
        .producer_kind = upstream.producer_kind,
        .producer_name = upstream.producer_name,
        .producer_generation = upstream.producer_generation,
        .producer_artifact_name = upstream.producer_artifact_name,
        .publication_digest = upstream.publication_digest,
        .input_digest = upstream.inputDigest(),
        .sources = upstream.sources,
        .artifact_sources = upstream.artifact_sources,
        .effects = &.{.{ .family = .document_artifact, .key = input_key, .source_index = 1, .value_digest = @splat(8), .value_bytes = 6 }},
    };
    try token.inheritProof(proof);
    try token.inheritProof(proof);
    const command_value = try token.command(&.{.{ .family = .resolution, .key = output_key, .source_index = 0, .value = null }});
    try command_value.validate(alloc);
    try std.testing.expectEqualDeep(&sources_value, command_value.sources);
    try std.testing.expectEqual(@as(u32, 1), command_value.mutations[0].source_index);
    try std.testing.expectEqual(@as(u32, 1), command_value.mutation_preconditions[0].source_index);
    try std.testing.expectEqual(@as(usize, 2), command_value.artifact_sources.len);
    for (command_value.artifact_sources) |guard| {
        try std.testing.expectEqual(@as(u32, if (std.mem.eql(u8, guard.key, neighbor_key)) 0 else 1), guard.source_index);
    }
    var changed = sources_value[0];
    changed.timestamp += 1;
    try std.testing.expectError(error.EnrichmentSourceChanged, token.inheritSources((&changed)[0..1]));
    var foreign = proof;
    foreign.authority_epoch += 1;
    try std.testing.expectError(error.ArtifactCatalogDrift, token.inheritProof(foreign));
    const AllocationFailure = struct {
        fn run(a: std.mem.Allocator, upstream_proof: @import("artifact_producer_provenance.zig").Proof, input: []const u8, output_key_value: []const u8) !void {
            var value: Token = .{
                .arena = std.heap.ArenaAllocator.init(a),
                .namespace = upstream_proof.namespace,
                .epoch = upstream_proof.authority_epoch,
                .catalog_digest = upstream_proof.catalog_digest,
                .producer_name = "resolver",
                .producer_kind = .resolver,
                .producer_generation = 7,
                .artifact_name = "decisions",
                .source = upstream_proof.sources[1],
            };
            defer value.deinit();
            try value.observe(input, "source", null);
            try value.observePrecondition(output_key_value, null, null);
            try value.inheritProof(upstream_proof);
            try value.inheritProof(upstream_proof);
            const result = try value.command(&.{.{ .family = .resolution, .key = output_key_value, .source_index = 0, .value = null }});
            try result.validate(a);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, AllocationFailure.run, .{ proof, input_key, output_key });
}

test "ordered resolver preparation binds output to exact source and configured generation" {
    const alloc = std.testing.allocator;
    const config: catalog.ResolverConfig = .{ .name = "people", .table = "entities", .source_artifact = "extraction", .resolution_artifact = "resolved", .key_template = "{{canonical_name}}", .config_generation = 7 };
    const encoded = try catalog.serializeCatalog(alloc, &.{config});
    defer alloc.free(encoded);
    const input = try keys.artifactNamedPrefixAlloc(alloc, "doc", "asset", "extraction");
    defer alloc.free(input);
    const output = try keys.resolutionArtifactKeyAlloc(alloc, "doc", "resolved");
    defer alloc.free(output);
    var mutation = publication.Mutation{ .family = .resolution, .key = output, .value = "{\"config_generation\":7,\"entities\":[]}", .source_index = 0 };
    var command: publication.Command = .{
        .namespace = @splat(1),
        .authority_epoch = 1,
        .catalog_digest = @splat(2),
        .producer_kind = .resolver,
        .producer_name = "people",
        .producer_generation = 7,
        .producer_artifact_name = "resolved",
        .sources = &.{.{ .document_key = "doc", .content_digest = @splat(3), .timestamp = 1, .input_position = null }},
        .artifact_sources = &.{.{ .key = input, .content_digest = @as(publication.Digest, @splat(4)), .input_position = null, .source_index = 0 }},
        .mutations = (&mutation)[0..1],
        .publication_digest = @splat(0),
    };
    command.publication_digest = command.digest();
    {
        const limit = 1024 * 1024;
        const slice: resources.Slice = .relational_preparation_working_set;
        var manager = resources.ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = limit } });
        defer manager.deinit(alloc);
        var clock: @import("antfly_platform").clock.ManualClock = .{};
        var admission: EncodingAdmission = .{ .clock = clock.clock() };
        const admission_input: EncodingAdmission.Input = .{
            .receipt = publication.receiptKey(command, command.sources[0]),
            .primary_revision = null,
            .upstream_revision = null,
        };
        const large_value = try alloc.alloc(u8, 64 * 1024);
        defer alloc.free(large_value);
        @memset(large_value, ' ');
        var large_mutation = mutation;
        large_mutation.value = large_value;
        var large_command = command;
        large_command.mutations = (&large_mutation)[0..1];
        large_command.publication_digest = large_command.digest();
        const available = 16 * 1024;
        var blocker = try manager.reserve(slice, limit - available);
        defer blocker.release();
        {
            var budget = resources.BudgetedAllocator.init(&manager, slice, alloc, 1);
            defer budget.deinit();
            try admission.preflight(&manager, admission_input, 1);
            try std.testing.expectError(error.ResourceTemporarilyUnavailable, admission.encode(&budget, admission_input, large_command));
        }
        {
            var budget = resources.BudgetedAllocator.init(&manager, slice, alloc, 1);
            defer budget.deinit();
            const refresh = EncodingAdmission.refresh_interval_ns;
            clock.advanceNs(refresh - 1);
            try std.testing.expectError(error.ResourceTemporarilyUnavailable, admission.preflight(&manager, admission_input, 1));
            // Identical input stamps and available bytes. Only the untracked
            // dependency changed, so the refreshed provider output is smaller.
            clock.advanceNs(1);
            try admission.preflight(&manager, admission_input, 1);
            const wire = try admission.encode(&budget, admission_input, command);
            defer budget.allocator().free(wire);
            try std.testing.expect(manager.sliceStats(slice).used_bytes >= limit - available + wire.len);
            try std.testing.expect(admission.denied == null);
        }
        blocker.release();
        const encoder_demand = limit / 2;
        admission.denied = .{
            .input = admission_input,
            .bytes = encoder_demand,
            .refresh_at_ns = clock.clock().nowRealtimeNs() + EncodingAdmission.refresh_interval_ns,
        };
        try admission.preflight(&manager, admission_input, 1);
        // ANN and serialization each fit on their own. The capacity check
        // must leave room for a candidate query larger than half the budget.
        var ann = try manager.reserveWithoutReclaim(.dense_search_working_set, encoder_demand + 1);
        ann.release();
        try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(slice).used_bytes);

        var limited = resources.ResourceManager.init(.{ .memory_budget = .{ .hard_limit_bytes = available } });
        defer limited.deinit(alloc);
        {
            var budget = resources.BudgetedAllocator.initReclaiming(&limited, slice, alloc, 1);
            defer budget.deinit();
            try std.testing.expectError(error.ResourceRequestTooLarge, admission.encode(&budget, admission_input, large_command));
            try std.testing.expect(admission.hard_limit_blocked);
            admission.hard_limit_blocked = false;
            try std.testing.expectError(error.ResourceRequestTooLarge, admission.preflight(&limited, admission_input, 1));
            try std.testing.expect(admission.hard_limit_blocked);
        }
        clock.advanceNs(EncodingAdmission.hard_limit_refresh_ns - 1);
        try std.testing.expectError(error.ResourceRequestTooLarge, admission.preflight(&limited, admission_input, 1));
        clock.advanceNs(1);
        const Cache = struct {
            reservation: resources.Reservation,

            fn reclaim(raw: *anyopaque, _: u64) u64 {
                const self: *@This() = @ptrCast(@alignCast(raw));
                const bytes = self.reservation.bytes;
                self.reservation.release();
                return bytes;
            }
        };
        var cache: Cache = .{ .reservation = try limited.reserve(.hbc_node_metadata_cache, available) };
        defer cache.reservation.release();
        const reclaimer = try limited.registerReclaimer(.hbc_node_metadata_cache, &cache, Cache.reclaim);
        defer limited.unregisterReclaimer(reclaimer);
        const wire_size = try transport_codec.encodedLength(command);
        try admission.preflight(&limited, admission_input, wire_size);
        try std.testing.expectEqual(@as(u64, 0), limited.sliceStats(.hbc_node_metadata_cache).used_bytes);
    }
    var prepared = try prepareResolution(alloc, command, .{ .resolvers = encoded });
    defer prepared.deinit();
    try std.testing.expectEqualStrings(output, prepared.batch.changed_artifact_keys[0]);
    try std.testing.expectEqual(@as(usize, 3), prepared.target_hints.?.len);
    mutation.value = "{\"config_generation\":6,\"entities\":[]}";
    command.publication_digest = command.digest();
    try std.testing.expectError(error.InvalidBatchRequest, prepareResolution(alloc, command, .{ .resolvers = encoded }));
    // A merge/suppression changes the effective output generation while
    // preserving the producer definition's generation and receipt identity.
    var curated_config = config;
    curated_config.resolution_generation = 9;
    curated_config.merge_generation = 8;
    const curated = try catalog.serializeCatalog(alloc, &.{curated_config});
    defer alloc.free(curated);
    mutation.value = "{\"config_generation\":9,\"entities\":[]}";
    command.publication_digest = command.digest();
    var curated_prepared = try prepareResolution(alloc, command, .{ .resolvers = curated });
    defer curated_prepared.deinit();
    mutation.value = "{\"config_generation\":7,\"entities\":[]}";
    command.publication_digest = command.digest();
    try std.testing.expectError(error.InvalidBatchRequest, prepareResolution(alloc, command, .{ .resolvers = curated }));
    mutation.value = null;
    command.producer_generation = 8;
    command.publication_digest = command.digest();
    try std.testing.expectError(error.EnrichmentSourceChanged, prepareResolution(alloc, command, .{ .resolvers = encoded }));
}

test "ordered artifact inventory resolver authored review absence and same-value revisions are causal inputs" {
    const alloc = std.testing.allocator;
    const review = try runtime.reviewOverrideArtifactKeyAlloc(alloc, "doc", "kg", "resolved");
    defer alloc.free(review);
    const namespace: publication.Namespace = @splat(1);
    const Fixture = struct {
        review: []const u8,
        revision_key: []const u8,
        value: ?[]const u8,
        revision: [publication.Position.encoded_len]u8,
        const Self = @This();
        const Read = struct {
            fixture: *Self,
            pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
                if (std.mem.eql(u8, key, self.fixture.review)) return self.fixture.value orelse error.NotFound;
                if (std.mem.eql(u8, key, self.fixture.revision_key)) return &self.fixture.revision;
                return error.NotFound;
            }
            pub fn abort(_: *@This()) void {}
        };
        pub fn beginReadTxnWithBlockCacheAdmission(self: *@This(), _: anytype) !Read {
            return .{ .fixture = self };
        }
    };
    const output = try keys.resolutionArtifactKeyAlloc(alloc, "doc", "resolved");
    defer alloc.free(output);
    for ([_]bool{ false, true }) |own_output| {
        const selected = if (own_output) output else review;
        const revision_key = publication.artifactRevisionKey(namespace, selected);
        for ([_]bool{ false, true }) |present| {
            var fixture: Fixture = .{ .review = selected, .revision_key = &revision_key, .value = if (present) "{\"a\":{\"decision\":\"new\"}}" else null, .revision = try (publication.Position{ .raft = .{ .term = 1, .index = 1 } }).encode() };
            var token: Token = .{ .arena = std.heap.ArenaAllocator.init(alloc), .namespace = namespace, .epoch = 1, .catalog_digest = @splat(2), .producer_kind = .resolver, .producer_name = "entities", .producer_generation = 1, .artifact_name = "resolved", .source = .{ .document_key = "doc", .content_digest = @splat(3), .timestamp = 1, .input_position = null } };
            defer token.deinit();
            var recording: RecordingStore(Fixture) = .{ .store = &fixture, .fallback = undefined, .token = &token, .output_key = output, .upstream_key = "unused-upstream", .control_key = review };
            const store = recording.artifactStore();
            const value = try store.get(alloc, selected);
            defer if (value) |raw| alloc.free(raw);
            try std.testing.expectEqual(present, value != null);
            try std.testing.expectEqual(@as(usize, 1), if (own_output) token.preconditions.items.len else token.reads.items.len);
            const original = fixture.value;
            fixture.value = "changed override";
            try std.testing.expectError(error.EnrichmentSourceChanged, store.get(alloc, selected));
            fixture.value = original;
            fixture.revision = try (publication.Position{ .raft = .{ .term = 1, .index = 2 } }).encode();
            try std.testing.expectError(error.EnrichmentSourceChanged, store.get(alloc, selected));
        }
    }
}

test "resolver curation ordered publication guards primary review state without producer receipts" {
    const DB = @import("selected_root.zig").db.DB;
    const a = std.testing.allocator;
    var tmp = try @import("../../common/test_directory.zig").TestDirectory.init("resolver-control-read");
    defer tmp.cleanup();
    var db = try DB.open(a, tmp.path(), .{ .start_index_workers = false, .start_optional_runtimes = false });
    defer db.close();
    var namespace: [24]u8 = undefined;
    @import("doc_identity.zig").encodeNamespace(&namespace, db.core.identity_namespace);
    const Scope = struct {
        fn init(alloc: std.mem.Allocator, ns: [24]u8) Token {
            return .{ .arena = std.heap.ArenaAllocator.init(alloc), .namespace = ns, .epoch = 1, .catalog_digest = @splat(2), .producer_kind = .resolver, .producer_name = "concepts", .producer_generation = 1, .artifact_name = "resolved", .source = .{ .document_key = "doc", .content_digest = @splat(3), .timestamp = 1, .input_position = null } };
        }
    };
    const control = try runtime.reviewOverrideArtifactKeyAlloc(a, "doc", "kg", "resolved");
    defer a.free(control);
    var fallback: runtime.DbArtifactStore(@TypeOf(db.core.store.runtime_store)) = .{ .store = &db.core.store.runtime_store };
    var before = Scope.init(a, namespace);
    defer before.deinit();
    var recorder: RecordingStore(@TypeOf(db.core.store.*)) = .{ .store = db.core.store, .fallback = fallback.artifactStore(), .token = &before, .output_key = "unused", .upstream_key = "unused", .control_key = control };
    try std.testing.expect(try recorder.artifactStore().get(a, control) == null);
    try std.testing.expectEqual(@as(usize, 1), before.reads.items.len);
    try std.testing.expect(before.reads.items[0].content_digest == null);
    const value = "{\"a\":{\"decision\":\"suppressed\",\"table\":\"entities\",\"key\":\"\"}}";
    try db.core.store.put(control, value);
    try std.testing.expectError(error.EnrichmentSourceChanged, recorder.artifactStore().get(a, control));
    var after = Scope.init(a, namespace);
    defer after.deinit();
    recorder.token = &after;
    const observed = (try recorder.artifactStore().get(a, control)).?;
    defer a.free(observed);
    try std.testing.expectEqualStrings(value, observed);
    try std.testing.expectEqual(@as(usize, 1), after.reads.items.len);
    try std.testing.expect(after.reads.items[0].content_digest != null);
}
