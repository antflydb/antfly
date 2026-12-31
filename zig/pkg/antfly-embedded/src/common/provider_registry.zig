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

const std = @import("std");
const record_reader = @import("antfly-json").records;
const embeddings = @import("antfly_embeddings");
const chunking = @import("antfly_chunking");
const generating = @import("antfly_generating");
const reranking = @import("antfly_reranking");
const decisions = @import("../functions/decisions.zig");

const Allocator = std.mem.Allocator;
const capabilities = @import("inference_capabilities.zig");

test {
    _ = @import("inference_gateway.zig");
    _ = @import("inference_tasks.zig");
    _ = @import("inference_telemetry.zig");
    _ = @import("inference_stream.zig");
}

/// Tasks without an inline vendor adapter bind a runtime model to an existing
/// physical connection. Credentials stay owned by that connection.
pub const RuntimeBinding = struct {
    generator: ?[]const u8 = null,
    instructions: []const u8 = "",
    model: []const u8 = "",
    connection: []const u8 = "local-inference",
};

pub const ChainLinkConfig = struct {
    generator_name: ?[]const u8 = null,
    generator_config: ?generating.GeneratorConfig = null,
    retry: ?generating.RetryConfig = null,
    condition: ?generating.ChainCondition = null,

    pub fn clone(self: ChainLinkConfig, alloc: Allocator) !ChainLinkConfig {
        return .{
            .generator_name = if (self.generator_name) |generator_name| try alloc.dupe(u8, generator_name) else null,
            .generator_config = if (self.generator_config) |generator_config| try generator_config.clone(alloc) else null,
            .retry = self.retry,
            .condition = self.condition,
        };
    }

    pub fn deinit(self: *ChainLinkConfig, alloc: Allocator) void {
        if (self.generator_name) |generator_name| alloc.free(generator_name);
        if (self.generator_config) |*generator_config| generator_config.deinit(alloc);
        self.* = undefined;
    }

    pub fn validate(self: ChainLinkConfig) !void {
        if ((self.generator_name == null) == (self.generator_config == null)) {
            return error.InvalidChainLinkConfig;
        }
        if (self.generator_name) |generator_name| {
            if (generator_name.len == 0) return error.InvalidChainLinkConfig;
        }
        if (self.generator_config) |generator_config| {
            try generator_config.validate();
        }
        if (self.retry) |retry| try retry.validate();
    }
};

pub const Registry = struct {
    allocator: Allocator,
    generator_configs: std.StringArrayHashMapUnmanaged(generating.GeneratorConfig) = .{},
    default_generator: ?[]const u8 = null,
    chains: std.StringArrayHashMapUnmanaged([]ChainLinkConfig) = .{},
    default_chain: ?[]const u8 = null,
    reranker_configs: std.StringArrayHashMapUnmanaged(reranking.Config) = .{},
    default_reranker: ?[]const u8 = null,
    decider_configs: std.StringArrayHashMapUnmanaged(decisions.DeciderConfig) = .{},
    compiled_cascades: std.StringArrayHashMapUnmanaged(CompiledCascade) = .{},
    default_decider: ?[]const u8 = null,
    embedder_configs: std.StringArrayHashMapUnmanaged(embeddings.Config) = .{},
    default_embedder: ?[]const u8 = null,
    chunker_configs: std.StringArrayHashMapUnmanaged(chunking.Config) = .{},
    default_chunker: ?[]const u8 = null,
    extractor_configs: std.StringArrayHashMapUnmanaged(RuntimeBinding) = .{},
    rewriter_configs: std.StringArrayHashMapUnmanaged(RuntimeBinding) = .{},
    predictor_configs: std.StringArrayHashMapUnmanaged(RuntimeBinding) = .{},
    inference_capabilities: std.StringArrayHashMapUnmanaged(capabilities.Capabilities) = .{},

    pub const CompiledCascade = struct {
        arena: std.heap.ArenaAllocator,
        definition: decisions.cascade_contract.Definition,
        capabilities: decisions.Capabilities,
    };

    pub fn init(alloc: Allocator) Registry {
        return .{ .allocator = alloc };
    }

    pub fn deinit(self: *Registry) void {
        var generator_it = self.generator_configs.iterator();
        while (generator_it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit(self.allocator);
        }
        self.generator_configs.deinit(self.allocator);

        var chain_it = self.chains.iterator();
        while (chain_it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            for (entry.value_ptr.*) |*link| link.deinit(self.allocator);
            self.allocator.free(entry.value_ptr.*);
        }
        self.chains.deinit(self.allocator);

        var reranker_it = self.reranker_configs.iterator();
        while (reranker_it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit(self.allocator);
        }
        self.reranker_configs.deinit(self.allocator);

        var embedder_it = self.embedder_configs.iterator();
        while (embedder_it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit(self.allocator);
        }
        self.embedder_configs.deinit(self.allocator);

        var chunker_it = self.chunker_configs.iterator();
        while (chunker_it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit(self.allocator);
        }
        self.chunker_configs.deinit(self.allocator);

        for (self.compiled_cascades.values()) |*cascade| cascade.arena.deinit();
        self.compiled_cascades.deinit(self.allocator);
        var decider_it = self.decider_configs.iterator();
        while (decider_it.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            entry.value_ptr.deinit(self.allocator);
        }
        self.decider_configs.deinit(self.allocator);
        inline for (.{ "extractor_configs", "rewriter_configs", "predictor_configs" }) |field| {
            var it = @field(self, field).iterator();
            while (it.next()) |entry| {
                self.allocator.free(entry.key_ptr.*);
                self.allocator.free(entry.value_ptr.model);
                self.allocator.free(entry.value_ptr.connection);
                if (entry.value_ptr.generator) |name| self.allocator.free(name);
                self.allocator.free(entry.value_ptr.instructions);
            }
            @field(self, field).deinit(self.allocator);
        }
        for (self.inference_capabilities.keys()) |key| self.allocator.free(key);
        self.inference_capabilities.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn parseFromSlice(alloc: Allocator, raw: []const u8) !Registry {
        const parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{});
        defer parsed.deinit();
        return try parseFromValue(alloc, parsed.value);
    }

    pub fn parseFromValue(alloc: Allocator, value: std.json.Value) !Registry {
        if (value != .object) return error.InvalidRegistryConfig;

        var registry = Registry.init(alloc);
        errdefer registry.deinit();

        inline for (.{ .{ "extractors", "extractor_configs" }, .{ "rewriters", "rewriter_configs" }, .{ "predictors", "predictor_configs" } }) |field| {
            if (value.object.get(field[0])) |configs| {
                if (configs != .object) return error.InvalidRegistryConfig;
                var it = configs.object.iterator();
                while (it.next()) |entry| {
                    const parsed = try record_reader.parseFromValue(RuntimeBinding, alloc, entry.value_ptr.*, .{ .allocate = .alloc_always });
                    defer parsed.deinit();
                    if (entry.key_ptr.*.len == 0 or parsed.value.connection.len == 0 or parsed.value.instructions.len > 65536) return error.InvalidRegistryConfig;
                    if (parsed.value.generator) |name| {
                        if (!std.mem.eql(u8, field[0], "rewriters") or name.len == 0 or parsed.value.model.len != 0 or !std.mem.eql(u8, parsed.value.connection, "local-inference")) return error.InvalidRegistryConfig;
                    } else if (parsed.value.model.len == 0 or parsed.value.instructions.len != 0) return error.InvalidRegistryConfig;
                    const key = try alloc.dupe(u8, entry.key_ptr.*);
                    errdefer alloc.free(key);
                    const model = try alloc.dupe(u8, parsed.value.model);
                    errdefer alloc.free(model);
                    const connection = try alloc.dupe(u8, parsed.value.connection);
                    errdefer alloc.free(connection);
                    const generator = if (parsed.value.generator) |name| try alloc.dupe(u8, name) else null;
                    errdefer if (generator) |name| alloc.free(name);
                    const instructions = try alloc.dupe(u8, parsed.value.instructions);
                    errdefer alloc.free(instructions);
                    try @field(registry, field[1]).put(alloc, key, .{ .model = model, .connection = connection, .generator = generator, .instructions = instructions });
                }
            }
        }
        if (value.object.get("inference_capabilities")) |configs| {
            if (configs != .object) return error.InvalidRegistryConfig;
            var it = configs.object.iterator();
            while (it.next()) |entry| {
                const parsed = try record_reader.parseFromValue(capabilities.Capabilities, alloc, entry.value_ptr.*, .{});
                defer parsed.deinit();
                const key = try alloc.dupe(u8, entry.key_ptr.*);
                errdefer alloc.free(key);
                try registry.inference_capabilities.put(alloc, key, parsed.value);
            }
        }
        if (value.object.get("deciders")) |configs| {
            if (configs != .object) return error.InvalidRegistryConfig;
            var it = configs.object.iterator();
            while (it.next()) |entry| {
                var cfg = try decisions.parseConfig(alloc, entry.value_ptr.*);
                defer cfg.deinit(alloc);
                try registry.registerDeciderConfig(entry.key_ptr.*, cfg);
            }
        }
        if (value.object.get("generators")) |generators_value| {
            try parseGenerators(&registry, generators_value);
        }
        if (value.object.get("rerankers")) |rerankers_value| {
            try parseRerankers(&registry, rerankers_value);
        }
        if (value.object.get("embedders")) |embedders_value| {
            try parseEmbedders(&registry, embedders_value);
        }
        if (value.object.get("chains")) |chains_value| {
            try parseChains(&registry, chains_value);
        }
        if (value.object.get("chunkers")) |chunkers_value| {
            try parseChunkers(&registry, chunkers_value);
        }

        for (registry.decider_configs.values()) |decider| if (decider.embedder) |name| {
            if (!registry.embedder_configs.contains(name)) return error.UnknownEmbedder;
        };
        for (registry.rewriter_configs.values()) |rewriter| if (rewriter.generator) |name| {
            if (!registry.generator_configs.contains(name)) return error.UnknownGenerator;
        };
        return registry;
    }

    pub fn getDeciderConfig(self: *const Registry, name: ?[]const u8) !decisions.DeciderConfig {
        const resolved = name orelse self.default_decider orelse return error.NoDefaultDecider;
        return self.decider_configs.get(stripNamespace(resolved, "deciders/")) orelse error.UnknownDecider;
    }

    /// Compiled definitions borrow the registry's owned config and live for
    /// exactly as long as that config. Namespaced references share one plan.
    pub fn getCascade(self: *const Registry, name: []const u8) !*const CompiledCascade {
        return self.compiled_cascades.getPtr(stripNamespace(name, "deciders/")) orelse error.InvalidDeciderConfig;
    }

    /// The shared decision contract intersects adapter support with any
    /// explicit backend declaration. HTTP, SQL and expressions all use this.
    pub fn getDeciderCapabilities(self: *const Registry, name: []const u8) !decisions.Capabilities {
        const cfg = try self.getDeciderConfig(name);
        const compiled = if (cfg.decision_method == .cascade) try self.getCascade(name) else null;
        var caps = if (compiled) |plan| plan.capabilities else cfg.resolvedCapabilities();
        if (compiled) |plan| {
            // Media must be admitted by every stage, each under its own bounds.
            var buffer: [512]u8 = undefined;
            var storage = std.heap.BufferFirstAllocator.init(&buffer, std.heap.smp_allocator);
            const a = storage.allocator();
            for (plan.definition.stages) |stage| {
                const stage_name = try cascadeStageName(a, name, stage.name);
                defer a.free(stage_name);
                const stage_caps = try self.getDeciderCapabilities(stage_name);
                caps.images = caps.images and stage_caps.images;
                caps.messages = caps.messages and stage_caps.messages;
            }
        } else caps.images = caps.images and cfg.max_image_input_tokens != null;
        // Declarations on the public composite narrow its stage intersection,
        // exactly as they narrow an ordinary named decider.
        if (!caps.images or self.inference_capabilities.count() == 0) return caps;
        var buffer: [1024]u8 = undefined;
        var storage = std.heap.BufferFirstAllocator.init(&buffer, std.heap.smp_allocator);
        const a = storage.allocator();
        const id = try std.fmt.allocPrint(a, "deciders/{s}", .{stripNamespace(name, "deciders/")});
        defer a.free(id);
        if (self.inference_capabilities.get(id)) |declared| caps.images = caps.images and declared.images == .supported;
        return caps;
    }

    pub fn registerDeciderConfig(self: *Registry, name: []const u8, cfg: decisions.DeciderConfig) !void {
        try cfg.validate();
        if (name.len == 0 or std.mem.indexOfScalar(u8, name, decisions.cascade_stage_separator) != null) return error.InvalidDeciderConfig;
        if (self.decider_configs.contains(name)) return error.DuplicateDeciderName;
        const previous_default = self.default_decider;
        errdefer self.default_decider = previous_default;
        const before = self.decider_configs.count();
        errdefer while (self.decider_configs.count() > before) {
            const last = self.decider_configs.count() - 1;
            const key = self.decider_configs.keys()[last];
            var value = self.decider_configs.values()[last];
            self.decider_configs.orderedRemoveAt(last);
            value.deinit(self.allocator);
            self.allocator.free(key);
        };
        if (cfg.decision_method == .cascade) {
            // Stages are ordinary deciders under derived names, so quotas,
            // generator resolution and normalization stay shared. They are
            // hidden from public resolution and never become the default.
            var arena = std.heap.ArenaAllocator.init(self.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            const definition = try decisions.cascade_contract.compile(a, cfg.cascade.?);
            for (definition.stages) |stage| {
                const stage_name = try cascadeStageName(a, name, stage.name);
                try self.putDeciderConfig(stage_name, try decisions.DeciderConfig.parseStage(a, stage.decider), false);
            }
        }
        try self.putDeciderConfig(name, cfg, true);
        if (cfg.decision_method == .cascade) {
            var arena = std.heap.ArenaAllocator.init(self.allocator);
            errdefer arena.deinit();
            const parent = self.decider_configs.getEntry(name).?;
            const definition = try decisions.cascade_contract.compile(arena.allocator(), parent.value_ptr.cascade.?);
            var caps = decisions.Capabilities{ .cascade = true, .max_levels = 0, .images = true, .messages = true };
            for (definition.stages) |stage| {
                const stage_cfg = try self.getDeciderConfig(try cascadeStageName(arena.allocator(), name, stage.name));
                const stage_caps = stage_cfg.resolvedCapabilities();
                caps.max_questions = @min(caps.max_questions, stage_caps.max_questions);
                caps.max_choices = @min(caps.max_choices, stage_caps.max_choices);
                caps.max_input_bytes = @min(caps.max_input_bytes, stage_caps.max_input_bytes);
                caps.images = caps.images and stage_caps.images;
                caps.messages = caps.messages and stage_caps.messages;
            }
            try self.compiled_cascades.put(self.allocator, parent.key_ptr.*, .{ .arena = arena, .definition = definition, .capabilities = caps });
        }
    }

    /// Registry key for one cascade stage. Owned by `a`.
    pub fn cascadeStageName(a: Allocator, cascade: []const u8, stage: []const u8) ![]u8 {
        return std.fmt.allocPrint(a, "{s}{c}{s}", .{ stripNamespace(cascade, "deciders/"), decisions.cascade_stage_separator, stage });
    }

    pub fn isCascadeStageName(name: []const u8) bool {
        return std.mem.indexOfScalar(u8, name, decisions.cascade_stage_separator) != null;
    }

    fn putDeciderConfig(self: *Registry, name: []const u8, cfg: decisions.DeciderConfig, may_default: bool) !void {
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        var owned = try cfg.clone(self.allocator);
        errdefer owned.deinit(self.allocator);
        const entry = try self.decider_configs.getOrPut(self.allocator, key);
        if (entry.found_existing) return error.DuplicateDeciderName;
        entry.key_ptr.* = key;
        entry.value_ptr.* = owned;
        if (may_default and self.default_decider == null) self.default_decider = key;
    }

    pub fn defaultGeneratorName(self: *const Registry) ?[]const u8 {
        return self.default_generator;
    }

    pub fn defaultChainName(self: *const Registry) ?[]const u8 {
        return self.default_chain;
    }

    pub fn defaultRerankerName(self: *const Registry) ?[]const u8 {
        return self.default_reranker;
    }

    pub fn defaultEmbedderName(self: *const Registry) ?[]const u8 {
        return self.default_embedder;
    }

    pub fn defaultChunkerName(self: *const Registry) ?[]const u8 {
        return self.default_chunker;
    }

    pub fn getGeneratorConfig(self: *const Registry, name: ?[]const u8) !generating.GeneratorConfig {
        const resolved = name orelse self.default_generator orelse return error.NoDefaultGenerator;
        return self.generator_configs.get(stripNamespace(resolved, "generators/")) orelse return error.UnknownGenerator;
    }

    pub fn getRerankerConfig(self: *const Registry, name: ?[]const u8) !reranking.Config {
        const resolved = name orelse self.default_reranker orelse return error.NoDefaultReranker;
        return self.reranker_configs.get(stripNamespace(resolved, "rerankers/")) orelse return error.UnknownReranker;
    }

    pub fn getEmbedderConfig(self: *const Registry, name: ?[]const u8) !embeddings.Config {
        const resolved = name orelse self.default_embedder orelse return error.NoDefaultEmbedder;
        return self.embedder_configs.get(stripNamespace(resolved, "embedders/")) orelse return error.UnknownEmbedder;
    }

    pub fn getChain(self: *const Registry, name: ?[]const u8) ![]const ChainLinkConfig {
        const resolved = name orelse self.default_chain orelse return error.NoDefaultChain;
        return self.chains.get(stripNamespace(resolved, "chains/")) orelse return error.UnknownChain;
    }

    pub fn getChunkerConfig(self: *const Registry, name: ?[]const u8) !chunking.Config {
        const resolved = name orelse self.default_chunker orelse return error.NoDefaultChunker;
        return self.chunker_configs.get(stripNamespace(resolved, "chunkers/")) orelse return error.UnknownChunker;
    }

    pub fn registerGeneratorConfig(self: *Registry, name: []const u8, cfg: generating.GeneratorConfig) !void {
        if (cfg.provider == .chatgpt) return error.ChatGPTInteractiveOnly;
        try cfg.validate();
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        var owned_cfg = try cfg.clone(self.allocator);
        errdefer owned_cfg.deinit(self.allocator);

        const gop = try self.generator_configs.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            self.allocator.free(key);
            owned_cfg.deinit(self.allocator);
            return error.DuplicateGeneratorName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = owned_cfg;
        if (self.default_generator == null) self.default_generator = gop.key_ptr.*;
    }

    pub fn registerRerankerConfig(self: *Registry, name: []const u8, cfg: reranking.Config) !void {
        try cfg.validateForRegistry();
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        var owned_cfg = try cfg.clone(self.allocator);
        errdefer owned_cfg.deinit(self.allocator);

        const gop = try self.reranker_configs.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            self.allocator.free(key);
            owned_cfg.deinit(self.allocator);
            return error.DuplicateRerankerName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = owned_cfg;
        if (self.default_reranker == null) self.default_reranker = gop.key_ptr.*;
    }

    pub fn registerEmbedderConfig(self: *Registry, name: []const u8, cfg: embeddings.Config) !void {
        try cfg.validate();
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        var owned_cfg = try cfg.clone(self.allocator);
        errdefer owned_cfg.deinit(self.allocator);

        const gop = try self.embedder_configs.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            self.allocator.free(key);
            owned_cfg.deinit(self.allocator);
            return error.DuplicateEmbedderName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = owned_cfg;
        if (self.default_embedder == null) self.default_embedder = gop.key_ptr.*;
    }

    pub fn registerChunkerConfig(self: *Registry, name: []const u8, cfg: chunking.Config) !void {
        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        var owned_cfg = try cfg.clone(self.allocator);
        errdefer owned_cfg.deinit(self.allocator);

        const gop = try self.chunker_configs.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            self.allocator.free(key);
            owned_cfg.deinit(self.allocator);
            return error.DuplicateChunkerName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = owned_cfg;
        if (self.default_chunker == null) self.default_chunker = gop.key_ptr.*;
    }

    pub fn registerChain(self: *Registry, name: []const u8, links: []const ChainLinkConfig) !void {
        if (links.len == 0) return error.InvalidChainConfig;

        const key = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(key);
        const owned_links = try cloneChainLinks(self.allocator, links);
        errdefer {
            for (owned_links) |*link| link.deinit(self.allocator);
            self.allocator.free(owned_links);
        }

        for (owned_links) |link| {
            try link.validate();
            if (link.generator_name) |generator_name| {
                if (!self.generator_configs.contains(generator_name)) {
                    if ((try @import("config.zig").InferenceModelReference.parse(generator_name)) == null) return error.UnknownGenerator;
                }
            }
        }

        const gop = try self.chains.getOrPut(self.allocator, key);
        if (gop.found_existing) {
            self.allocator.free(key);
            for (owned_links) |*link| link.deinit(self.allocator);
            self.allocator.free(owned_links);
            return error.DuplicateChainName;
        }
        gop.key_ptr.* = key;
        gop.value_ptr.* = owned_links;
        if (self.default_chain == null) self.default_chain = gop.key_ptr.*;
    }
};

fn parseGenerators(registry: *Registry, value: std.json.Value) !void {
    if (value != .object) return error.InvalidRegistryConfig;

    var it = value.object.iterator();
    while (it.next()) |entry| {
        var cfg = try generating.parseConfigFromValue(registry.allocator, entry.value_ptr.*);
        defer cfg.deinit(registry.allocator);
        try registry.registerGeneratorConfig(entry.key_ptr.*, cfg);
    }
}

fn parseRerankers(registry: *Registry, value: std.json.Value) !void {
    if (value != .object) return error.InvalidRegistryConfig;

    var it = value.object.iterator();
    while (it.next()) |entry| {
        var cfg = try reranking.parseConfigFromValue(registry.allocator, entry.value_ptr.*);
        defer cfg.deinit(registry.allocator);
        try registry.registerRerankerConfig(entry.key_ptr.*, cfg);
    }
}

fn parseEmbedders(registry: *Registry, value: std.json.Value) !void {
    if (value != .object) return error.InvalidRegistryConfig;

    var it = value.object.iterator();
    while (it.next()) |entry| {
        var cfg = try embeddings.parseConfigFromValue(registry.allocator, entry.value_ptr.*);
        defer cfg.deinit(registry.allocator);
        try registry.registerEmbedderConfig(entry.key_ptr.*, cfg);
    }
}

fn parseChains(registry: *Registry, value: std.json.Value) !void {
    if (value != .object) return error.InvalidRegistryConfig;

    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (entry.value_ptr.* != .array) return error.InvalidRegistryConfig;
        const links = try registry.allocator.alloc(ChainLinkConfig, entry.value_ptr.array.items.len);
        var parsed_len: usize = 0;
        defer {
            for (links[0..parsed_len]) |*link| link.deinit(registry.allocator);
            registry.allocator.free(links);
        }

        for (entry.value_ptr.array.items, 0..) |item, i| {
            links[i] = try parseNamedChainLink(registry.allocator, item);
            parsed_len = i + 1;
        }
        try registry.registerChain(entry.key_ptr.*, links);
    }
}

fn parseChunkers(registry: *Registry, value: std.json.Value) !void {
    if (value != .object) return error.InvalidRegistryConfig;

    var it = value.object.iterator();
    while (it.next()) |entry| {
        var cfg = try chunking.parseConfigFromValue(registry.allocator, entry.value_ptr.*);
        defer cfg.deinit(registry.allocator);
        try registry.registerChunkerConfig(entry.key_ptr.*, cfg);
    }
}

fn parseNamedChainLink(alloc: Allocator, value: std.json.Value) !ChainLinkConfig {
    if (value != .object) return error.InvalidChainLinkConfig;

    var out = ChainLinkConfig{};
    errdefer out.deinit(alloc);

    if (value.object.get("generator")) |generator_value| {
        if (generator_value != .string) return error.InvalidChainLinkConfig;
        out.generator_name = try alloc.dupe(u8, generator_value.string);
    }
    if (value.object.get("generator_config")) |generator_config_value| {
        out.generator_config = try generating.parseConfigFromValue(alloc, generator_config_value);
    }
    if (value.object.get("retry")) |retry_value| {
        out.retry = try generating.parseRetryConfigFromValue(alloc, retry_value);
    }
    if (value.object.get("condition")) |condition_value| {
        if (condition_value != .string) return error.InvalidChainLinkConfig;
        out.condition = try parseChainCondition(condition_value.string);
    }

    try out.validate();
    return out;
}

fn parseChainCondition(raw: []const u8) !generating.ChainCondition {
    if (std.mem.eql(u8, raw, "always")) return .always;
    if (std.mem.eql(u8, raw, "on_error")) return .on_error;
    if (std.mem.eql(u8, raw, "on_timeout")) return .on_timeout;
    if (std.mem.eql(u8, raw, "on_rate_limit")) return .on_rate_limit;
    return error.InvalidChainLinkConfig;
}

fn cloneChainLinks(alloc: Allocator, links: []const ChainLinkConfig) ![]ChainLinkConfig {
    const owned = try alloc.alloc(ChainLinkConfig, links.len);
    var cloned_len: usize = 0;
    errdefer {
        for (owned[0..cloned_len]) |*link| link.deinit(alloc);
        alloc.free(owned);
    }

    for (links, 0..) |link, i| {
        owned[i] = try link.clone(alloc);
        cloned_len = i + 1;
    }
    return owned;
}

test "decision provider cascade registration rolls back every allocation failure" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer arena.deinit();
            const scratch = arena.allocator();
            const value = try std.json.parseFromSliceLeaky(decisions.Json, scratch,
                \\{"decision_method":"cascade","cascade":{"stages":[{"name":"a","decider":{"model":"fast"}},{"name":"b","decider":{"model":"strong"},"when":{"probability_between":[0.3,0.9]}}]}}
            , .{});
            var cfg = try decisions.parseConfig(scratch, value);
            defer cfg.deinit(scratch);
            var registry = Registry.init(a);
            defer registry.deinit();
            registry.registerDeciderConfig("c", cfg) catch |err| {
                try std.testing.expectEqual(@as(usize, 0), registry.decider_configs.count());
                try std.testing.expectEqual(@as(usize, 0), registry.compiled_cascades.count());
                try std.testing.expect(registry.default_decider == null);
                return err;
            };
            try std.testing.expectEqual(@as(usize, 3), registry.decider_configs.count());
            try std.testing.expectEqual(@as(usize, 1), registry.compiled_cascades.count());
            try std.testing.expect(try registry.getCascade("c") == try registry.getCascade("deciders/c"));
            try std.testing.expectError(error.DuplicateDeciderName, registry.registerDeciderConfig("c", cfg));
            try std.testing.expectEqual(@as(usize, 3), registry.decider_configs.count());
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "provider registry parses named generators rerankers and chains" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "generators": {
        \\    "primary": { "provider": "antfly", "model": "m1", "api_url": "http://localhost:8082" },
        \\    "fallback": { "provider": "ollama", "model": "llama3", "url": "http://localhost:11434" }
        \\  },
        \\  "chains": {
        \\    "default": [
        \\      { "generator": "primary", "retry": { "max_attempts": 2 } },
        \\      { "generator_config": { "provider": "antfly", "model": "embedded-fallback" }, "condition": "always" }
        \\    ]
        \\  },
        \\  "rerankers": {
        \\    "cross-encoder": { "provider": "antfly", "model": "rerank", "field": "body", "url": "http://localhost:8082" }
        \\  }
        \\}
    ;

    var registry = try Registry.parseFromSlice(alloc, raw);
    defer registry.deinit();

    try std.testing.expectEqualStrings("primary", registry.defaultGeneratorName().?);
    try std.testing.expectEqualStrings("default", registry.defaultChainName().?);
    try std.testing.expectEqualStrings("cross-encoder", registry.defaultRerankerName().?);

    const generator_cfg = try registry.getGeneratorConfig(null);
    try std.testing.expectEqual(.antfly, generator_cfg.provider);

    const chain = try registry.getChain(null);
    try std.testing.expectEqual(@as(usize, 2), chain.len);
    try std.testing.expectEqualStrings("primary", chain[0].generator_name.?);
    try std.testing.expect(chain[1].generator_config != null);

    const reranker_cfg = try registry.getRerankerConfig(null);
    try std.testing.expectEqual(.antfly, reranker_cfg.provider);
    try std.testing.expectEqualStrings("body", reranker_cfg.field);
}

test "provider registry parses named embedders and tracks default" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "embedders": {
        \\    "semantic-default": {
        \\      "provider": "openai",
        \\      "model": "text-embedding-3-small",
        \\      "url": "https://api.openai.com",
        \\      "dimensions": 1536
        \\    }
        \\  }
        \\}
    ;

    var registry = try Registry.parseFromSlice(alloc, raw);
    defer registry.deinit();

    try std.testing.expectEqualStrings("semantic-default", registry.defaultEmbedderName().?);
    const cfg = try registry.getEmbedderConfig(null);
    try std.testing.expectEqual(.openai, cfg.provider);
    try std.testing.expectEqual(@as(?u32, 1536), cfg.dimensions);
}

test "provider registry parses named chunkers and tracks default" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "chunkers": {
        \\    "fixed": {
        \\      "provider": "antfly",
        \\      "api_url": "http://localhost:8082",
        \\      "model": "fixed",
        \\      "text": { "target_tokens": 256, "overlap_tokens": 32 }
        \\    }
        \\  }
        \\}
    ;

    var registry = try Registry.parseFromSlice(alloc, raw);
    defer registry.deinit();

    try std.testing.expectEqualStrings("fixed", registry.defaultChunkerName().?);
    const cfg = try registry.getChunkerConfig(null);
    try std.testing.expectEqual(.antfly, cfg.provider);
    try std.testing.expectEqual(@as(u32, 256), cfg.text.target_tokens);
}

test "provider registry rejects unknown named generators in chains" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "generators": {
        \\    "primary": { "provider": "antfly", "model": "m1" }
        \\  },
        \\  "chains": {
        \\    "default": [
        \\      { "generator": "missing" }
        \\    ]
        \\  }
        \\}
    ;

    try std.testing.expectError(error.UnknownGenerator, Registry.parseFromSlice(alloc, raw));
}

test "provider registry rejects invalid chain link sources" {
    const alloc = std.testing.allocator;
    const raw =
        \\{
        \\  "chains": {
        \\    "default": [
        \\      {
        \\        "generator": "primary",
        \\        "generator_config": { "provider": "antfly", "model": "m2" }
        \\      }
        \\    ]
        \\  }
        \\}
    ;

    try std.testing.expectError(error.InvalidChainLinkConfig, Registry.parseFromSlice(alloc, raw));
}

fn stripNamespace(name: []const u8, prefix: []const u8) []const u8 {
    return if (std.mem.startsWith(u8, name, prefix)) name[prefix.len..] else name;
}

test "provider registry gateway generated rewriting shares task execution and preserves batch order" {
    const Check = struct {
        calls: usize = 0,
        truncate: bool = false,

        fn generate(raw: *anyopaque, a: Allocator, body: []const u8, context: ?@import("antfly_inference_execution_context").RequestContext) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try context.?.check();
            const parsed = try std.json.parseFromSlice(std.json.Value, a, body, .{});
            defer parsed.deinit();
            const messages = parsed.value.object.get("messages").?.array.items;
            try std.testing.expectEqualStrings("Preserve meaning.", messages[0].object.get("content").?.string);
            const text = messages[1].object.get("content").?.string;
            self.calls += 1;
            return std.json.Stringify.valueAlloc(a, .{
                .choices = .{.{ .message = .{ .content = text }, .finish_reason = if (self.truncate) @as([]const u8, "length") else "stop" }},
                .usage = .{ .prompt_tokens = @as(u64, 2), .completion_tokens = @as(u64, 1), .total_tokens = @as(u64, 3) },
            }, .{});
        }
    };
    const a = std.testing.allocator;
    var registry = try Registry.parseFromSlice(a,
        \\{"generators":{"chat":{"provider":"antfly","model":"local"}},"rewriters":{"clean":{"generator":"chat","instructions":"Preserve meaning."}}}
    );
    defer registry.deinit();
    var client = @import("httpx").Client.initWithConfig(a, std.testing.io, .{});
    defer client.deinit();
    var state = Check{};
    const executor = @import("inference_tasks.zig").Executor{
        .view = .{ .providers = &registry },
        .http = &client,
        .context = .{ .io = std.testing.io, .deadline_ns = null },
        .antfly_provider = .{ .ptr = &state, .embed_dense_texts = undefined, .embed_sparse_texts = undefined, .generate_json = Check.generate },
    };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const result = try executor.rewrite(arena.allocator(), "clean", "rewriters/clean", &.{ "first", "second" });
    try std.testing.expectEqual(@as(usize, 2), state.calls);
    try std.testing.expectEqualStrings("first", result.data[0].texts[0]);
    try std.testing.expectEqualStrings("second", result.data[1].texts[0]);
    try std.testing.expectEqual(@as(usize, 1), result.data[1].index);
    try std.testing.expectEqual(@as(u64, 4), result.usage.prompt_tokens);
    try std.testing.expectEqual(@as(u64, 2), result.usage.completion_tokens);
    try std.testing.expectEqual(@as(u64, 6), result.usage.total_tokens);
    state.truncate = true;
    try std.testing.expectError(error.InferenceOutputIncomplete, executor.rewrite(a, "clean", "rewriters/clean", &.{"too long"}));
    try std.testing.expectError(error.InvalidInferenceRequest, executor.rewrite(a, "clean", "rewriters/clean", &.{}));
}

test "provider registry generated rewriters reject missing generators and incompatible bindings" {
    const a = std.testing.allocator;
    try std.testing.expectError(error.UnknownGenerator, Registry.parseFromSlice(a,
        \\{"rewriters":{"clean":{"generator":"missing"}}}
    ));
    for ([_][]const u8{
        \\{"extractors":{"clean":{"generator":"chat"}}}
        ,
        \\{"rewriters":{"clean":{"generator":"chat","model":"ambiguous"}}}
        ,
        \\{"rewriters":{"clean":{"generator":"chat","connection":"remote"}}}
        ,
        \\{"rewriters":{"clean":{"model":"legacy","instructions":"unused"}}}
        ,
    }) |raw| try std.testing.expectError(error.InvalidRegistryConfig, Registry.parseFromSlice(a, raw));
}
