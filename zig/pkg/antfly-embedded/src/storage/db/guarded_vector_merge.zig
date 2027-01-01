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

//! The retained row tail cannot transport new producer proofs. Seal all
//! document mutation and producer activity before pinning, then require
//! ordinary certified snapshot proof adoption on the receiver.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const inventory = @import("artifact_inventory.zig");
const publication = @import("artifact_publication.zig");
const obligations = @import("artifact_producer_obligations.zig");
const validation = @import("artifact_producer_validation.zig");
const indexes = @import("catalog/index_manager.zig");
const types = @import("types.zig");

/// Only self-owned, durable, base document values are transferred. In
/// particular, an external consumer of a named enrichment is not a producer.
pub fn supports(alloc: std.mem.Allocator, configs: []const types.IndexConfig, raw: []const u8) !bool {
    if (raw.len == 0) return false;
    const catalog = @import("catalog/enrichment_catalog.zig");
    const producers = try record_reader.parseFromSlice([]const catalog.EnrichmentConfig, alloc, raw, .{});
    defer producers.deinit();
    var pending: std.StringHashMapUnmanaged(catalog.EnrichmentConfig) = .empty;
    defer pending.deinit(alloc);
    for (producers.value) |producer| {
        if (!indexes.onlineBaseEmbeddingProducer(producer)) return false;
        const slot = try pending.getOrPut(alloc, producer.name);
        if (slot.found_existing) return false;
        slot.value_ptr.* = producer;
    }
    var external = false;
    var generated = false;
    for (configs) |cfg| {
        if (cfg.kind == .full_text) continue;
        if (cfg.kind != .dense_vector or cfg.name.len == 0) return false;
        const config = try indexes.DenseArtifactConfig.init(alloc, cfg);
        defer config.deinit(alloc);
        if (config.dense.embedding_names.len != 0 or config.dense.dims == 0 or
            !std.mem.eql(u8, config.names()[0], cfg.name) or try indexes.denseArtifactFlagsRequired(alloc, cfg)) return false;
        if (config.dense.external) {
            if (config.generator != null or config.dense.embedding_name == null) return false;
            external = true;
        } else {
            if (config.generator == null or try types.indexPublicationPolicy(alloc, cfg) != .atomic or
                !try indexes.onlineBaseGeneratedVectorConfig(alloc, cfg, &.{})) return false;
            // The inline generator also owns an entry in the enrichment
            // catalog. Require its complete semantic definition, with no
            // extra producers or references to other artifact namespaces.
            const entry = pending.fetchRemove(cfg.name) orelse return false;
            const inline_config = try record_reader.parseFromSlice(struct {
                semantic_producer: []const u8 = "",
            }, alloc, cfg.config_json, .{ .ignore_unknown_fields = true });
            defer inline_config.deinit();
            const generator = config.generator.?;
            if (!try indexes.enrichmentDefinitionsEqual(alloc, entry.value, .{
                .name = cfg.name,
                .kind = .embedding,
                .source_field = generator.source_field,
                .source_template = generator.source_template,
                .embedding_input = generator.embedding_input,
                .expected_dims = config.dense.dims,
                .producer_json = inline_config.value.semantic_producer,
            })) return false;
            generated = true;
        }
    }
    return external and generated and pending.count() == 0;
}

/// The ordered receiver catalog and producer generation have already been
/// mapped. Only a guarded, self-owned base embedding has one terminal outcome
/// per selected effect. Other sources in this proof are input witnesses.
pub fn adoptionCoverage(
    alloc: std.mem.Allocator,
    owned: std.mem.Allocator,
    configs: []const types.IndexConfig,
    enrichments: []const u8,
    proof: @import("artifact_producer_provenance.zig").Proof,
) ![]const publication.Coverage {
    if (!try supports(alloc, configs, enrichments)) return &.{};
    const producer = for (configs) |cfg| {
        if (std.mem.eql(u8, cfg.name, proof.producer_name)) break cfg;
    } else return error.ArtifactCatalogDrift;
    if (!try indexes.onlineBaseGeneratedVectorConfig(alloc, producer, &.{})) return &.{};
    if (proof.producer_scope_key.len != 0 or !std.mem.eql(u8, proof.producer_artifact_name, producer.name))
        return error.ArtifactAdoptionUnsupported;

    const keys = @import("../internal_keys.zig");
    const coverage = try owned.alloc(publication.Coverage, proof.effects.len);
    errdefer owned.free(coverage);
    for (proof.effects, coverage) |effect, *item| {
        const document = proof.sources[effect.source_index].document_key;
        const key = try keys.embeddingArtifactKeyForDocumentAlloc(alloc, document, producer.name);
        defer alloc.free(key);
        if (effect.family != .base_vector or !std.mem.eql(u8, key, effect.key)) return error.ArtifactAdoptionUnsupported;
        item.* = .{
            .index_name = proof.producer_name,
            .generation = proof.producer_generation,
            .document_key = document,
            .outcome = if (effect.value_digest != null) .produced else .skipped,
        };
    }
    return coverage;
}

pub fn authority(txn: anytype, namespace: publication.Namespace, binding: inventory.Binding) !publication.Authority {
    const active = (try publication.authority(txn)) orelse return error.ArtifactCatalogDrift;
    if (!binding.valid() or binding.effect_protocol < 17 or active.epoch != binding.epoch or
        !std.mem.eql(u8, &active.namespace, &namespace) or
        !std.mem.eql(u8, &active.catalog_digest, &binding.digest)) return error.ArtifactCatalogDrift;
    return active;
}

/// Called only after the copy attempt, pin, page digest, range and ordered
/// receiver catalog have been checked under the apply lock. The proof-bearing
/// snapshot is the only source of guarded values. A retained tail has no
/// producer proof channel and must never overwrite them.
pub fn requireSnapshotOutput(
    alloc: std.mem.Allocator,
    txn: anytype,
    namespace: publication.Namespace,
    page: @import("merge_page_contract.zig").Command,
    name: []const u8,
    value: ?[]const u8,
) !void {
    const ordered = (try inventory.load(alloc, txn)) orelse return error.ArtifactCatalogDrift;
    defer ordered.deinit();
    const local = ordered.value.command;
    if (!std.mem.eql(u8, &local.namespace, &namespace)) return error.ArtifactCatalogDrift;
    _ = try authority(txn, namespace, local.binding);
    const configs = try indexes.deserializeCatalog(alloc, local.catalogs.indexes);
    defer types.freeIndexConfigs(alloc, configs);
    try validateSnapshotOutput(alloc, page, local.binding, configs, local.catalogs.enrichments, name, value);
}

fn validateSnapshotOutput(
    alloc: std.mem.Allocator,
    page: @import("merge_page_contract.zig").Command,
    receiver: inventory.Binding,
    configs: []const types.IndexConfig,
    enrichments: []const u8,
    name: []const u8,
    value: ?[]const u8,
) !void {
    try page.source.validate();
    const donor = page.source.artifact_catalog orelse return error.InvalidMergePage;
    if (page.phase != .artifacts or page.next_snapshot_position == null or !page.source.provenance_required or
        page.source.integrity != null or page.source.dag_enrollment != null or donor.effect_protocol < 17 or
        !donor.compatible(receiver)) return error.InvalidMergePage;
    const bytes = value orelse return error.InvalidMergePage;
    const codec = @import("enrichment/artifact_codec.zig");
    // The common vector verifier has already checked payload size, strides
    // and finite scalars. Direct vectors can carry stubs, guarded ones cannot.
    const header = try codec.decodeHeader(bytes);
    if (header.kind != .dense_embedding or header.flags.vector_elided or header.payload_len < 4) return error.InvalidMergePage;
    if (!try supports(alloc, configs, enrichments)) return error.InvalidMergePage;
    for (configs) |cfg| {
        if (cfg.kind != .dense_vector or !std.mem.eql(u8, cfg.name, name)) continue;
        const config = try indexes.DenseArtifactConfig.init(alloc, cfg);
        defer config.deinit(alloc);
        if (std.mem.readInt(u32, bytes[codec.header_len..][0..4], .little) != config.dense.dims) return error.InvalidMergePage;
        return;
    }
    return error.InvalidMergePage;
}

pub fn requireCut(txn: anytype, active: publication.Authority, pin: ?[32]u8) !void {
    var stage: enum { drain, validation, seal } = .drain;
    errdefer std.log.debug("vector transfer pending stage={s} sealed={}", .{ @tagName(stage), pin != null });
    const state = try obligations.requireDrained(txn, active);
    stage = .validation;
    try validation.requireComplete(txn, active);
    stage = .seal;
    if (!std.meta.eql(state.sealed_attempt, pin)) return error.ArtifactCatalogDrift;
}

pub fn seal(alloc: std.mem.Allocator, txn: anytype, command: inventory.Command, pin: [32]u8, retry: bool) !void {
    const configs = try indexes.deserializeCatalog(alloc, command.catalogs.indexes);
    defer types.freeIndexConfigs(alloc, configs);
    if (!try supports(alloc, configs, command.catalogs.enrichments)) return error.InvalidOnlineSourceCommand;
    const active = try authority(txn, command.namespace, command.binding);
    if (retry) return requireCut(txn, active, pin);
    try requireCut(txn, active, null);
    try obligations.stageSeal(alloc, txn, active, pin);
}

test "online direct vector guarded merge requires persistent atomic index outputs and self-owned external artifacts" {
    const a = std.testing.allocator;
    const external: types.IndexConfig = .{ .name = "profiles", .kind = .dense_vector, .config_json =
        \\{"field":"embedding","dims":8,"external":true,"embedding_name":"profiles","algorithm":"leann","leann":{"vector_storage":"persistent"}}
    };
    const atomic: types.IndexConfig = .{ .name = "generated", .kind = .dense_vector, .config_json =
        \\{"field":"content","dims":3,"embedding_name":"generated","publication_policy":"atomic","generator":{"kind":"dense_embedding","source_field":"content","artifact_name":"generated_chunks","embedding_name":"generated"}}
    };
    const raw =
        \\[{"kind":"embedding","name":"generated","source_field":"content","expected_dims":3}]
    ;
    const mismatched =
        \\[{"kind":"embedding","name":"generated","source_field":"different","expected_dims":3}]
    ;
    try std.testing.expect(try supports(a, &.{ external, atomic }, raw));
    try std.testing.expect(!try supports(a, &.{ external, atomic }, mismatched));
    try std.testing.expect(!try supports(a, &.{ external, atomic }, "[]"));
    try std.testing.expect(try supports(a, &.{ atomic, external }, raw));
    try std.testing.expect(!try supports(a, &.{atomic}, raw));
    var foreign = external;
    foreign.name = "other";
    try std.testing.expect(!try supports(a, &.{ atomic, foreign }, raw));
    for ([_][]const u8{
        \\{"field":"content","dims":3,"generator":{"kind":"dense_embedding","source_field":"content","artifact_name":"chunks"}}
        ,
        \\{"field":"content","dims":3,"publication_policy":"atomic","generator":{"kind":"dense_embedding","source_field":"content","artifact_name":"chunks","chunk_size":32}}
        ,
        \\{"field":"content","dims":3,"publication_policy":"atomic","embedding_name":"generated"}
        ,
    }) |json| {
        var invalid = atomic;
        invalid.config_json = json;
        try std.testing.expect(!try supports(a, &.{ external, invalid }, raw));
    }
}

test "online direct vector guarded merge receiver admits only certified retained snapshot outputs" {
    const a = std.testing.allocator;
    const external: types.IndexConfig = .{ .name = "profiles", .kind = .dense_vector, .config_json =
        \\{"field":"embedding","dims":8,"external":true,"embedding_name":"profiles","algorithm":"leann","leann":{"vector_storage":"persistent"}}
    };
    const atomic: types.IndexConfig = .{ .name = "generated", .kind = .dense_vector, .config_json =
        \\{"field":"content","dims":3,"embedding_name":"generated","publication_policy":"atomic","generator":{"kind":"dense_embedding","source_field":"content","artifact_name":"generated_chunks","embedding_name":"generated"}}
    };
    const raw =
        \\[{"kind":"embedding","name":"generated","source_field":"content","expected_dims":3}]
    ;
    const configs = &[_]types.IndexConfig{ external, atomic };
    const donor: inventory.Binding = .{ .epoch = 2, .digest = @splat(2), .semantic_digest = @splat(3), .effect_protocol = 17 };
    var receiver = donor;
    receiver.epoch = 7;
    receiver.digest = @splat(4);
    const page: @import("merge_page_contract.zig").Command = .{
        .source = .{
            .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
            .pin_digest = @splat(5),
            .applied_index = 30,
            .retention = .{ .epoch = 1, .after_sequence = 7 },
            .provenance_required = true,
            .artifact_catalog = donor,
        },
        .sequence = 3,
        .phase = .artifacts,
        .next_snapshot_position = .{ .object = 1, .offset = 64, .remaining = 1 },
        .exhausted = false,
        .digest = @splat(6),
    };
    const codec = @import("enrichment/artifact_codec.zig");
    const generated = try codec.encodeDenseEmbeddingAlloc(a, 9, &.{ 1, 2, 3 });
    defer a.free(generated);
    const profile = try codec.encodeDenseEmbeddingAlloc(a, 9, &.{ 1, 2, 3, 4, 5, 6, 7, 8 });
    defer a.free(profile);
    const stub = try codec.encodeElidedDenseEmbeddingAlloc(a, try codec.decodeHeader(profile), 8, 99);
    defer a.free(stub);
    try validateSnapshotOutput(a, page, receiver, configs, raw, "generated", generated);
    try validateSnapshotOutput(a, page, receiver, configs, raw, "profiles", profile);
    for ([_]?[]const u8{ null, stub, generated }) |unsupported| {
        try std.testing.expectError(error.InvalidMergePage, validateSnapshotOutput(a, page, receiver, configs, raw, "profiles", unsupported));
    }
    try std.testing.expectError(error.InvalidMergePage, validateSnapshotOutput(a, page, receiver, configs, raw, "other", generated));
    try std.testing.expectError(error.InvalidMergePage, validateSnapshotOutput(a, page, receiver, configs, "[]", "generated", generated));
    var invalid = page;
    invalid.source.retention = null;
    try std.testing.expectError(error.InvalidMergePage, validateSnapshotOutput(a, invalid, receiver, configs, raw, "generated", generated));
    invalid = page;
    invalid.source.provenance_required = false;
    try std.testing.expectError(error.InvalidMergePage, validateSnapshotOutput(a, invalid, receiver, configs, raw, "generated", generated));
    invalid = page;
    invalid.next_snapshot_position = null;
    try std.testing.expectError(error.InvalidMergePage, validateSnapshotOutput(a, invalid, receiver, configs, raw, "generated", generated));
    invalid.phase = .tail;
    try std.testing.expectError(error.InvalidMergePage, validateSnapshotOutput(a, invalid, receiver, configs, raw, "generated", generated));
    invalid = page;
    invalid.source.artifact_catalog.?.effect_protocol = 16;
    receiver.effect_protocol = 16;
    try std.testing.expectError(error.InvalidMergePage, validateSnapshotOutput(a, invalid, receiver, configs, raw, "generated", generated));
    receiver.effect_protocol = 17;
    receiver.semantic_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidMergePage, validateSnapshotOutput(a, page, receiver, configs, raw, "generated", generated));
}

test "online direct vector guarded merge seal survives recovery and cancels only its own cut" {
    const a = std.testing.allocator;
    const Memory = struct {
        bytes: [3][122]u8 = undefined,
        lengths: [3]usize = @splat(0),

        fn slot(name: []const u8) !usize {
            for ([_][]const u8{ obligations.key, obligations.metadata_key, validation.key }, 0..) |item, i| {
                if (std.mem.eql(u8, name, item)) return i;
            }
            return error.NotFound;
        }

        pub fn get(self: *@This(), name: []const u8) anyerror![]const u8 {
            const i = try slot(name);
            if (self.lengths[i] == 0) return error.NotFound;
            return self.bytes[i][0..self.lengths[i]];
        }

        pub fn put(self: *@This(), name: []const u8, raw: []const u8) anyerror!void {
            const i = try slot(name);
            if (raw.len > self.bytes[i].len) return error.TestUnexpectedResult;
            @memcpy(self.bytes[i][0..raw.len], raw);
            self.lengths[i] = raw.len;
        }
    };
    const active: publication.Authority = .{ .namespace = @splat(1), .epoch = 3, .catalog_digest = @splat(2) };
    const pin: [32]u8 = @splat(41);
    var txn: Memory = .{};
    try obligations.begin(a, &txn, active);
    try validation.begin(a, &txn, active);
    try std.testing.expectError(error.ArtifactCatalogDrift, requireCut(&txn, active, null));
    try obligations.advanceBaseline(a, &txn, active, "", "", true);
    try std.testing.expectError(error.ArtifactCatalogDrift, requireCut(&txn, active, null));
    try validation.advance(a, &txn, active, (try validation.load(&txn)).?, "", true);
    try requireCut(&txn, active, null);
    try obligations.stageSeal(a, &txn, active, pin);
    var recovered = txn;
    try requireCut(&recovered, active, pin);
    try std.testing.expectError(error.RetainedEffectsFenceMismatch, obligations.mark(a, &recovered, active, "doc", null));
    try std.testing.expectError(error.ArtifactCatalogDrift, obligations.cancelSeal(a, &recovered, active, @splat(42)));
    try requireCut(&recovered, active, pin);
    try obligations.cancelSeal(a, &recovered, active, pin);
    try requireCut(&recovered, active, null);
    try std.testing.expectError(error.ArtifactCatalogDrift, requireCut(&recovered, active, pin));
}
