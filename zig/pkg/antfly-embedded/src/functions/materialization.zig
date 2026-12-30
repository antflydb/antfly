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

//! Versioned, immutable decision specifications stored by asset enrichment.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const d = @import("decisions.zig");
const embeddings = @import("antfly_embeddings");
const providers = @import("../common/provider_registry.zig");
pub const Specification = struct {
    version: []const u8,
    decider: d.DeciderConfig,
    questions: d.Json,
    /// Frozen provider dependencies travel with the durable specification.
    /// Names resolve here, never against mutable process configuration.
    embedders: d.Json = .null,
};
pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Specification) {
    var parsed = try record_reader.parseFromSlice(Specification, a, bytes, .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    _ = try d.text(.{ .string = parsed.value.version });
    try parsed.value.decider.validate();
    if (parsed.value.decider.cascade) |*body| _ = d.cascade_contract.omitDisabledAgreementDefinition(body);
    var dependencies = try registry(a, parsed.value);
    defer dependencies.deinit();
    parsed.value.questions = if (parsed.value.decider.decision_method == .generated) try d.generatedQuestions(parsed.arena.allocator(), parsed.value.questions, parsed.value.decider.instructions) else try d.publicQuestions(parsed.arena.allocator(), parsed.value.questions);
    try d.validateQuestions(parsed.value.questions, parsed.value.decider.resolvedCapabilities());
    if (parsed.value.decider.generator) |generator| if (generator.provider != .antfly) {
        const c = @import("antfly_structured");
        try c.validateProviderSchema(generator, try c.hostedCapabilities(generator).select(parsed.value.decider.output, parsed.value.decider.probabilities), try @import("generated.zig").questionSchema(parsed.arena.allocator(), parsed.value.questions));
    };
    if (parsed.value.decider.decision_method == .cascade) {
        // Hosted generated stages must accept the frozen questions too.
        const arena = parsed.arena.allocator();
        const definition = &(try dependencies.getCascade("materialized")).definition;
        try d.cascade_contract.validateBands(definition, parsed.value.questions);
        for (definition.stages) |stage| {
            const stage_config = try dependencies.getDeciderConfig(try providers.Registry.cascadeStageName(arena, "materialized", stage.name));
            const generator = stage_config.generator orelse continue;
            if (generator.provider == .antfly) continue;
            const c = @import("antfly_structured");
            try c.validateProviderSchema(generator, try c.hostedCapabilities(generator).select(stage_config.output, stage_config.probabilities), try @import("generated.zig").questionSchema(arena, parsed.value.questions));
        }
    }
    return parsed;
}
pub fn registry(a: std.mem.Allocator, spec: Specification) !providers.Registry {
    var result = providers.Registry.init(a);
    errdefer result.deinit();
    if (spec.embedders != .null) {
        if (spec.decider.embedder == null or spec.embedders != .object or spec.embedders.object.count() != 1) return error.InvalidDecisionSpecification;
        const name = spec.decider.embedder.?;
        const value = spec.embedders.object.get(name) orelse return error.UnknownEmbedder;
        var config = try embeddings.parseStoredConfigFromValue(a, value, .{});
        defer config.deinit(a);
        try result.registerEmbedderConfig(name, config);
    }
    try result.registerDeciderConfig("materialized", spec.decider);
    if (spec.decider.embedder) |name| {
        const cfg = try result.getEmbedderConfig(name);
        if ((cfg.sparse orelse false) or (cfg.dimensions orelse cfg.dimension orelse return error.InvalidDeciderConfig) != (spec.decider.embedding_options orelse d.EmbeddingOptions{}).dimensions) return error.InvalidDeciderConfig;
    }
    return result;
}

pub fn provenance(a: std.mem.Allocator, spec: Specification, source_fingerprint: ?[]const u8) !d.Json {
    return provenanceWithRevision(a, spec, source_fingerprint, null);
}
pub fn provenanceWithRevision(a: std.mem.Allocator, spec: Specification, source_fingerprint: ?[]const u8, revision: ?d.Json) !d.Json {
    return provenanceWithDefinition(a, spec, source_fingerprint, revision, null);
}

pub fn provenanceWithDefinition(a: std.mem.Allocator, spec: Specification, source_fingerprint: ?[]const u8, revision: ?d.Json, compiled: ?*const d.cascade_contract.Definition) !d.Json {
    var generator = spec.decider.generator;
    if (generator) |*config| config.api_key = null;
    const bytes = try std.json.Stringify.valueAlloc(a, .{ .model_revision = revision, .generator = generator, .instructions = spec.decider.instructions, .output = spec.decider.output, .probabilities = spec.decider.probabilities, .batch = spec.decider.batch, .version = spec.version, .provider = spec.decider.provider, .decision_method = spec.decider.decision_method, .model = spec.decider.modelName(), .model_identity = spec.decider.model_identity, .embedding_options = spec.decider.embedding_options, .url = spec.decider.baseUrl(), .questions = spec.questions }, .{});
    defer a.free(bytes);
    var hash: [32]u8 = undefined;
    if (spec.decider.embedder) |name| {
        var dependencies = try registry(a, spec);
        defer dependencies.deinit();
        var config = try dependencies.getEmbedderConfig(name);
        config.api_key = null;
        config.gateway_id = null;
        config.rate_limit = null;
        config.credentials_path = "";
        const dependency = try embeddings.stringifyAlloc(a, config);
        defer a.free(dependency);
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        digest.update(bytes);
        digest.update("antfly-frozen-embedder-v1");
        digest.update(dependency);
        digest.final(&hash);
    } else if (spec.decider.decision_method == .cascade) {
        // Stages, bands and budgets are behavior; credentials are not.
        const sha256 = if (compiled) |definition| definition.sha256 else (try d.cascade_contract.compile(a, spec.decider.cascade orelse return error.InvalidDeciderConfig)).sha256;
        var digest = std.crypto.hash.sha2.Sha256.init(.{});
        digest.update(bytes);
        digest.update("antfly-decider-cascade-v1");
        digest.update(&sha256);
        digest.final(&hash);
    } else std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
    var value = d.jsonObject();
    if (revision) |actual| try d.put(a, &value, "model_revision", actual);
    try d.put(a, &value, "version", .{ .string = spec.version });
    try d.put(a, &value, "provider", .{ .string = if (spec.decider.generator) |cfg| @tagName(cfg.provider) else if (spec.decider.decision_method == .cascade) "cascade" else @tagName(spec.decider.provider) });
    try d.put(a, &value, "specification_hash", .{ .string = try std.fmt.allocPrint(a, "{x}", .{&hash}) });
    try d.put(a, &value, "source_fingerprint", if (source_fingerprint) |fingerprint| .{ .string = fingerprint } else .null);
    return value;
}
