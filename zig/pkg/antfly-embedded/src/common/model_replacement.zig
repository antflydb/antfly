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

//! Model selection can change an adapter's model, never its input space
//! or the configured connection used to deliver requests.
const std = @import("std");

pub fn validName(id: []const u8) bool {
    if (id.len > 256 or std.mem.indexOf(u8, id, "..") != null) return false;
    var parts = std.mem.splitScalar(u8, id, '/');
    while (parts.next()) |part| {
        if (part.len == 0 or std.mem.eql(u8, part, ".")) return false;
        for (part) |c| if (!std.ascii.isAlphanumeric(c) and std.mem.indexOfScalar(u8, "._-@:", c) == null) return false;
    }
    return true;
}

pub fn sameConnection(current: []const u8, next: []const u8) bool {
    return replacementName(current, next) != null;
}

/// A qualified adapter resolves its connection before passing the model
/// to the provider. Only strip that route for provider-specific checks.
pub fn replacementName(current: []const u8, next: []const u8) ?[]const u8 {
    const Reference = @import("config.zig").InferenceModelReference;
    const prior = Reference.parse(current) catch return null;
    const replacement = Reference.parse(next) catch return null;
    if (prior) |old| {
        const new = replacement orelse return null;
        if (!std.mem.eql(u8, old.connection, new.connection)) return null;
        return new.model;
    }
    return if (replacement == null) next else null;
}

/// A typed decider defaults to Antfly. Generated decisions dispatch
/// through their nested generator, which has its own explicit provider.
pub fn providerName(adapter: std.json.Value, is_decider: bool) ?[]const u8 {
    if (adapter != .object) return null;
    const value = adapter.object.get("provider") orelse return if (is_decider) "antfly" else null;
    if (value != .string or value.string.len == 0) return null;
    return value.string;
}

/// Use the dispatch default only for adapters that actually send one.
/// Never infer a model for a device-selected reader or a generator.
pub fn modelName(adapter: std.json.Value, kind: enum { reader, transcriber, decision, other }) ?[]const u8 {
    if (adapter != .object) return null;
    if (adapter.object.get("model")) |model| switch (model) {
        .null => if (kind == .decision) return null,
        .string => |name| {
            if (name.len > 0) return name;
            if (kind != .decision) return null;
        },
        else => return null,
    };
    const provider = providerName(adapter, false) orelse return null;
    switch (kind) {
        .reader => {
            const reader = std.meta.stringToEnum(@import("antfly_reader_config").Provider, provider) orelse return null;
            return reader.defaultModel();
        },
        .transcriber => {
            const transcriber = std.meta.stringToEnum(@import("antfly_transcribing").Provider, provider) orelse return null;
            return transcriber.defaultModel();
        },
        .decision => return if (std.mem.eql(u8, provider, "jev")) @import("../functions/decisions.zig").DeciderConfig.default_jev_model else null,
        .other => return null,
    }
}

/// Ignore null optionals emitted by typed clients. An embedding-based
/// decision can name a remote model directly without an embedder field.
pub fn compatible(adapter: std.json.Value) bool {
    if (adapter != .object) return false;
    inline for (.{ "embedder", "cascade", "embedding_options", "model_identity" }) |key| {
        if (adapter.object.get(key)) |value| if (value != .null) return false;
    }
    if (adapter.object.get("decision_method")) |method| {
        if (method != .string or (!std.mem.eql(u8, method.string, "typed") and !std.mem.eql(u8, method.string, "generated"))) return false;
    }
    return true;
}

const ReplacementGroup = enum {
    generators,
    readers,
    deciders,
    extractors,
    predictors,
    rerankers,
    rewriters,
    transcribers,
    text_to_speech,

    fn runtimeBinding(group: ReplacementGroup) bool {
        return switch (group) {
            .extractors, .predictors, .rewriters => true,
            else => false,
        };
    }
};

const NamedModel = struct {
    const synthesizing = @import("antfly_synthesizing");

    field: []const u8 = "model",
    current: []const u8,

    fn select(group: ReplacementGroup, target: std.json.Value) !NamedModel {
        const provider = providerName(target, group == .deciders) orelse "";
        if (group == .text_to_speech) {
            const speech = std.meta.stringToEnum(synthesizing.Provider, provider) orelse return error.InvalidConfig;
            const field = synthesizing.modelField(speech) orelse return error.InvalidConfig;
            const model = try stringValue(target, "model");
            if (speech == .elevenlabs and model != null) {
                // Managed adapters use model for the route, and materialize
                // model_id only after the connection has been resolved.
                if (try stringValue(target, "model_id") != null or
                    try @import("config.zig").InferenceModelReference.parse(model.?) == null) return error.InvalidConfig;
                return .{ .current = model.? };
            }
            // No history is selected for a named operation. An omitted
            // selector with a wire default has no connection qualifier.
            const current = try stringValue(target, field) orelse if (speech == .cloudflare) return error.InvalidConfig else "";
            return .{ .field = field, .current = current };
        }
        if (group == .rerankers) {
            const reranking = @import("antfly_reranking");
            const ranker = std.meta.stringToEnum(reranking.Provider, provider) orelse return error.InvalidConfig;
            return .{ .current = try stringValue(target, "model") orelse reranking.defaultModelForProvider(ranker) };
        }
        return .{ .current = modelName(target, switch (group) {
            .readers => .reader,
            .transcribers => .transcriber,
            .deciders => .decision,
            else => .other,
        }) orelse return error.InvalidConfig };
    }

    fn stringValue(target: std.json.Value, field: []const u8) !?[]const u8 {
        const value = target.object.get(field) orelse return null;
        return switch (value) {
            .null => null,
            .string => |name| name,
            else => error.InvalidConfig,
        };
    }

    fn validateCloudflare(group: ReplacementGroup, target: std.json.Value, model: []const u8) !void {
        const routes = @import("antfly_reader_config").cloudflare;
        switch (group) {
            .deciders => if (routes.nativeTask(model) != .decide) return error.InvalidConfig,
            .transcribers => if (!routes.transcriptionModel(model)) return error.InvalidConfig,
            .rerankers => if (!std.mem.eql(u8, model, @import("antfly_reranking").defaultModelForProvider(.cloudflare))) return error.InvalidConfig,
            .text_to_speech => synthesizing.validateCloudflareModel(model, try stringValue(target, "language_code")) catch return error.InvalidConfig,
            else => routes.modelId(model) catch return error.InvalidConfig,
        }
    }
};

/// Named inference operations have no corpus or reprocess journal.
/// Apply model-only changes while building the new, immutable registry,
/// before any connection is opened. Both parsed trees own the source names.
pub fn applyRegistry(arena: std.mem.Allocator, tree: *std.json.Value) !void {
    if (tree.* != .object) return error.InvalidConfig;
    const replacements = tree.object.get("model_replacements") orelse return;
    if (replacements != .object) return error.InvalidConfig;
    var iter = replacements.object.iterator();
    while (iter.next()) |entry| {
        const key = entry.key_ptr.*;
        const slash = std.mem.indexOfScalar(u8, key, '/') orelse return error.InvalidConfig;
        var group = std.meta.stringToEnum(ReplacementGroup, key[0..slash]) orelse return error.InvalidConfig;
        const name = key[slash + 1 ..];
        if (name.len == 0) return error.InvalidConfig;
        const entries = tree.object.get(@tagName(group)) orelse return error.InvalidConfig;
        if (entries != .object) return error.InvalidConfig;
        var target = entries.object.getPtr(name) orelse return error.InvalidConfig;
        if (!compatible(target.*)) return error.InvalidConfig;
        if (target.object.getPtr("generator")) |inner| {
            if (inner.* != .null) {
                if (group != .deciders or inner.* != .object) return error.InvalidConfig;
                target = inner;
                group = .generators;
            }
        }
        const slot = try NamedModel.select(group, target.*);
        const model = slot.current;
        const replacement = entry.value_ptr.*;
        if (replacement != .object) return error.InvalidConfig;
        const next = replacement.object.get("model") orelse return error.InvalidConfig;
        if (next != .string or !validName(next.string)) return error.InvalidConfig;
        const provider_model = replacementName(model, next.string) orelse return error.InvalidConfig;
        const provider = providerName(target.*, group == .deciders);
        if (std.mem.eql(u8, provider orelse "", "cloudflare")) try NamedModel.validateCloudflare(group, target.*, provider_model);
        var keys = replacement.object.iterator();
        while (keys.next()) |field| {
            const k = field.key_ptr.*;
            if (std.mem.eql(u8, k, "model")) continue;
            if (std.mem.eql(u8, k, "reprocess")) {
                const work = field.value_ptr.*;
                if (work != .object or work.object.count() != 1) return error.InvalidConfig;
                const selection = work.object.get("selection") orelse return error.InvalidConfig;
                if (selection != .string or !std.mem.eql(u8, selection.string, "none")) return error.InvalidConfig;
                continue;
            }
            if (field.value_ptr.* != .string) return error.InvalidConfig;
            if (std.mem.eql(u8, k, "provider")) {
                const prior = provider orelse return error.InvalidConfig;
                if (!std.mem.eql(u8, prior, field.value_ptr.string)) return error.InvalidConfig;
                continue;
            }
            if (!std.mem.eql(u8, k, "connection")) return error.InvalidConfig;
            const prior = if (group.runtimeBinding())
                try NamedModel.stringValue(target.*, "connection") orelse (@import("provider_registry.zig").RuntimeBinding{}).connection
            else if (try @import("config.zig").InferenceModelReference.parse(model)) |reference|
                reference.connection
            else if (group == .generators and std.mem.eql(u8, provider orelse "", "chatgpt"))
                try NamedModel.stringValue(target.*, "connection_id") orelse return error.InvalidConfig
            else
                return error.InvalidConfig;
            if (!std.mem.eql(u8, prior, field.value_ptr.string)) return error.InvalidConfig;
        }
        try target.object.put(arena, slot.field, next);
    }
}
