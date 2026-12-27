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
const chatgpt_manager = @import("../chatgpt/manager.zig");
const chatgpt_responses = @import("../chatgpt/responses.zig");
const httpx = @import("httpx");
const lib = @import("antfly_generating");
const inference = @import("../inference/mod.zig");
const managed_embedder = @import("../inference/managed_embedder.zig");
const RequestContext = @import("antfly_inference_execution_context").RequestContext;
const openai_provider = @import("antfly_inference_openai");
const antfly_provider = @import("antfly_inference_local");
const vertex_provider = @import("antfly_inference_vertex");
const anthropic_provider = @import("../inference/providers/anthropic.zig");
const bedrock_provider = @import("antfly_inference_bedrock");
const common_secrets = @import("../common/secrets.zig");
const execution_context = @import("antfly_inference_execution_context");
const platform_time = @import("antfly_platform").time;
const provider_limits = @import("../common/provider_limits.zig");
const credential_identity = @import("../common/credential_source_identity.zig");
const provider_defaults = @import("antfly_inference_provider_defaults");
const repair_failure = @import("../storage/db/repair_failure.zig");

const remote_generate_max_timeout_ms: u64 = 300_000;

/// The embedded engine reports an admission refusal (work that never ran)
/// differently depending on the call route: the ABI boundary preserves the
/// raw `error.ResourceTemporarilyUnavailable`-class error the shared
/// `repair_failure` classifier recognizes, while the JSON/tool-calling route
/// decodes a structured 503 into `error.GenerationCapacityUnavailable`.
/// Treat either as retryable with a bounded wait, like the enrichment and
/// probe paths.
fn isEmbeddedGenerationAdmissionRefusal(err: anyerror) bool {
    return repair_failure.isAdmissionRefusal(err) or err == error.GenerationCapacityUnavailable;
}

pub const ChatGPTFailure = chatgpt_responses.Failure;
pub const Role = lib.Role;
pub const ContentPart = lib.ContentPart;
pub const ChatMessageContent = lib.ChatMessageContent;
pub const ToolCall = lib.ToolCall;
pub const ChatMessage = lib.ChatMessage;
pub const GenerateResult = lib.GenerateResult;
pub const Provider = lib.Provider;
pub const OpenAIConfig = lib.OpenAIConfig;
pub const OllamaConfig = lib.OllamaConfig;
pub const AntflyConfig = lib.AntflyConfig;
pub const GeneratorConfig = lib.GeneratorConfig;
pub const RetryConfig = lib.RetryConfig;
pub const ChainCondition = lib.ChainCondition;
pub const ChainLink = lib.ChainLink;
pub const ChainControl = lib.ChainControl;
pub const GeneratorFactory = lib.GeneratorFactory;
pub const default_max_tokens = lib.default_max_tokens;
pub const parseConfigFromSlice = lib.parseConfigFromSlice;

test "provider registry gateway embedded canonical generation preserves tools usage and cancellation" {
    const Fake = struct {
        fn submitted(raw: *anyopaque) void {
            const sent: *bool = @ptrCast(@alignCast(raw));
            sent.* = true;
        }
        fn generate(raw: *anyopaque, alloc: std.mem.Allocator, body: []const u8, context: ?RequestContext) ![]u8 {
            try std.testing.expect(@as(*bool, @ptrCast(@alignCast(raw))).*);
            try std.testing.expect(context != null);
            try context.?.check();
            try std.testing.expect(std.mem.indexOf(u8, body, "\"tools\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, body, "\"temperature\":0") != null);
            return alloc.dupe(u8,
                \\{"choices":[{"message":{"content":null,"tool_calls":[{"id":"call-1","function":{"name":"search","arguments":"{\"query_index\":0}"}}]}}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":5}}
            );
        }
    };
    var client = httpx.Client.initWithConfig(std.testing.allocator, std.testing.io, .{});
    defer client.deinit();
    var sent = false;
    var factory = BackendFactory.initWithOptions(std.testing.allocator, &client, .{
        .antfly_provider = .{ .ptr = &sent, .embed_dense_texts = undefined, .embed_sparse_texts = undefined, .generate_json = Fake.generate },
        .request_context = .{ .io = std.testing.io, .deadline_ns = null, .submission = .{ .ptr = &sent, .notify = Fake.submitted } },
    });
    var cfg = GeneratorConfig.fromAntfly(.{ .model = "gemma", .url = "" });
    cfg.tools_json = "[{\"type\":\"function\",\"function\":{\"name\":\"search\",\"parameters\":{\"type\":\"object\"}}}]";
    cfg.temperature = 0;
    var generator = try factory.factory().create(std.testing.allocator, cfg);
    defer generator.deinit();
    var result = try generator.generate(std.testing.allocator, "gemma", &.{.{ .role = .user, .content = .{ .text = "search" } }});
    defer result.deinit();
    try std.testing.expectEqual(@as(usize, 1), result.tool_calls.len);
    try std.testing.expectEqualStrings("call-1", result.tool_calls[0].id);
    try std.testing.expectEqual(@as(?u64, 5), result.usage.?.total_tokens);
}
pub const parseConfigFromValue = lib.parseConfigFromValue;

test "provider registry gateway typed vendor chains preserve HTTP failure policy without public gateway" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Case = struct {
        status: u16,
        condition: ?ChainCondition = .on_error,
        fallback: bool = false,
        expected_error: ?anyerror = error.GenerateRequestFailed,
        body: []const u8 = "{}",
    };
    const cases = [_]Case{
        .{ .status = 502, .fallback = true },
        .{ .status = 503, .fallback = true },
        .{ .status = 503, .condition = .always, .fallback = true },
        .{ .status = 503, .condition = null, .expected_error = error.ServiceUnavailable },
        .{ .status = 503, .condition = .on_rate_limit, .expected_error = error.ServiceUnavailable },
        .{ .status = 503, .condition = .on_timeout, .expected_error = error.ServiceUnavailable },
        .{ .status = 429, .fallback = true },
        .{ .status = 429, .condition = .on_rate_limit, .fallback = true },
        .{ .status = 504, .condition = .on_timeout, .fallback = true },
        .{ .status = 504, .expected_error = error.Timeout },
        .{ .status = 504, .condition = .always, .expected_error = error.Timeout },
        .{ .status = 400 },
        .{ .status = 401 },
        .{ .status = 403 },
        .{ .status = 500 },
        // Successful HTTP responses with unusable output are never retried.
        .{ .status = 200, .body = "{\"choices\":[],\"candidates\":[]}" },
        .{ .status = 200, .body = "{", .expected_error = null },
    };
    for ([_]Provider{ .openai, .openrouter, .trustedrouter, .ollama, .gemini, .vertex }) |provider| {
        for (cases) |case| {
            errdefer std.debug.print("typed chain provider={s} status={d} condition={any}\n", .{ @tagName(provider), case.status, case.condition });
            const path = switch (provider) {
                .gemini => "/primary/models/primary:generateContent",
                .vertex => "/primary/projects/fixture/locations/us-central1/publishers/google/models/primary:generateContent",
                else => "/primary/chat/completions",
            };
            var server = try httpx.TestServer.start(a, io, &.{
                .{ .method = .POST, .path = path, .respond = .{ .status = case.status, .body = case.body } },
                .{ .method = .POST, .path = "/backup/chat/completions", .respond = .{ .body = "{\"choices\":[{\"message\":{\"content\":\"backup\"}}]}" } },
            });
            defer server.deinit();
            const primary = try std.fmt.allocPrint(a, "{s}/primary", .{server.baseUrl()});
            defer a.free(primary);
            const backup = try std.fmt.allocPrint(a, "{s}/backup", .{server.baseUrl()});
            defer a.free(backup);
            const Serve = struct {
                fn run(peer: *httpx.TestServer, failure: *?anyerror) std.Io.Cancelable!void {
                    // Always accept a possible backup so an erroneous fallback
                    // fails assertions instead of blocking on a missing peer.
                    for (0..2) |_| peer.handleOne() catch |err| {
                        failure.* = err;
                        return;
                    };
                }
            };
            var failure: ?anyerror = null;
            var group: std.Io.Group = .init;
            try group.concurrent(io, Serve.run, .{ &server, &failure });
            defer group.cancel(io);
            var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
            defer client.deinit();
            const chain = [_]ChainLink{
                .{ .generator = .{ .provider = provider, .model = "primary", .url = primary, .api_key = "fixture", .project_id = if (provider == .vertex) "fixture" else null }, .condition = case.condition },
                .{ .generator = .{ .provider = .openai, .model = "backup", .url = backup, .api_key = "fixture" } },
            };
            // Exercise the same internal entry point used by agents and RAG,
            // with no public gateway configuration or HTTP handlers installed.
            if (executeChain(a, &client, &chain, &.{.{ .role = .user, .content = .{ .text = "hello" } }})) |value| {
                var result = value;
                defer result.deinit();
                try std.testing.expect(case.fallback);
                try std.testing.expectEqualStrings("backup", result.content);
                try group.await(io);
                if (failure) |err| return err;
                try std.testing.expectEqual(@as(usize, 1), server.route_hits[1]);
            } else |err| {
                try std.testing.expect(!case.fallback);
                if (case.expected_error) |expected| try std.testing.expectEqual(expected, err);
                // Join before reading counters written by the server task.
                group.cancel(io);
                try std.testing.expectEqual(@as(usize, 0), server.route_hits[1]);
            }
            try std.testing.expectEqual(@as(usize, 1), server.route_hits[0]);
        }
    }
}

test "Apple generation backend bypasses HTTP quotas and honors request deadlines" {
    const alloc = std.testing.allocator;
    var client = httpx.Client.initWithConfig(alloc, std.testing.io, .{});
    defer client.deinit();
    var factory = BackendFactory.initWithOptions(alloc, &client, .{
        .request_context = .{ .io = std.testing.io, .deadline_ns = 1 },
    });
    const cfg = GeneratorConfig{ .provider = .apple, .model = "", .url = "" };
    if (!lib.apple_native.enabled) {
        try std.testing.expectError(error.AppleIntelligenceProviderUnavailable, factory.factory().create(alloc, cfg));
        return;
    }
    var generator = try factory.factory().create(alloc, cfg);
    defer generator.deinit();
    const state: *BackendState = @ptrCast(@alignCast(generator.ptr));
    try std.testing.expect(state.quota == null);
    try std.testing.expectError(error.Timeout, generator.generate(alloc, "", &.{.{ .role = .user, .content = .{ .text = "hello" } }}));
}

pub const ManagedConnections = struct {
    connections: *const @import("../common/config.zig").Config.ConnectionsConfig,
    principal: ?[]const u8 = null,
    metadata_json: []const u8 = "",
};

pub const BackendFactory = struct {
    chatgpt: ?*chatgpt_manager.Manager = null,
    personal_owner: ?[]const u8 = null,
    chatgpt_failure: ?*ChatGPTFailure = null,
    chatgpt_pin: ?chatgpt_manager.Pin = null,
    alloc: std.mem.Allocator,
    http: *httpx.Client,
    antfly_provider: ?managed_embedder.AntflyProvider = null,
    secret_store: ?*common_secrets.FileStore = null,
    inference_api_key: ?[]const u8 = null,
    max_response_bytes: ?usize = null,
    source_table: []const u8 = "",
    execution: execution_context.Context = .{},
    request_context: ?RequestContext = null,
    authorization: ChainControl = .{},
    limits: *provider_limits.Registry = &provider_limits.process_registry,
    usage_observer: ?provider_limits.UsageObserver = null,
    provider_runtime: ?*managed_embedder.ProviderRuntime = null,
    require_completion: bool = false,
    managed_connections: ?ManagedConnections = null,

    pub fn init(alloc: std.mem.Allocator, http: *httpx.Client) BackendFactory {
        return .{ .alloc = alloc, .http = http };
    }

    pub fn initWithAntflyProvider(
        alloc: std.mem.Allocator,
        http: *httpx.Client,
        embedded_antfly_provider: ?managed_embedder.AntflyProvider,
    ) BackendFactory {
        return initWithOptions(alloc, http, .{ .antfly_provider = embedded_antfly_provider });
    }

    pub const Options = struct {
        chatgpt: ?*chatgpt_manager.Manager = null,
        personal_owner: ?[]const u8 = null,
        chatgpt_failure: ?*ChatGPTFailure = null,
        chatgpt_pin: ?chatgpt_manager.Pin = null,
        antfly_provider: ?managed_embedder.AntflyProvider = null,
        secret_store: ?*common_secrets.FileStore = null,
        inference_api_key: ?[]const u8 = null,
        max_response_bytes: ?usize = null,
        source_table: []const u8 = "",
        execution: execution_context.Context = .{},
        request_context: ?RequestContext = null,
        authorization: ChainControl = .{},
        limits: *provider_limits.Registry = &provider_limits.process_registry,
        usage_observer: ?provider_limits.UsageObserver = null,
        provider_runtime: ?*managed_embedder.ProviderRuntime = null,
        require_completion: bool = false,
        managed_connections: ?ManagedConnections = null,
    };

    pub fn initWithOptions(
        alloc: std.mem.Allocator,
        http: *httpx.Client,
        options: Options,
    ) BackendFactory {
        var execution = options.execution;
        if (execution.routing.source_table.len == 0)
            execution.routing.source_table = options.source_table;
        return .{
            .chatgpt = options.chatgpt,
            .personal_owner = options.personal_owner,
            .chatgpt_failure = options.chatgpt_failure,
            .chatgpt_pin = options.chatgpt_pin,
            .alloc = alloc,
            .http = http,
            .antfly_provider = options.antfly_provider,
            .secret_store = options.secret_store,
            .inference_api_key = options.inference_api_key,
            .max_response_bytes = options.max_response_bytes,
            .source_table = options.source_table,
            .execution = execution,
            .request_context = options.request_context,
            .authorization = options.authorization,
            .limits = options.limits,
            .usage_observer = options.usage_observer,
            .provider_runtime = options.provider_runtime,
            .require_completion = options.require_completion,
            .managed_connections = options.managed_connections,
        };
    }

    pub fn factory(self: *BackendFactory) GeneratorFactory {
        return .{
            .ptr = self,
            .vtable = &.{ .create = create },
        };
    }

    fn create(ptr: *anyopaque, alloc: std.mem.Allocator, cfg: GeneratorConfig) !lib.Generator {
        const self: *BackendFactory = @ptrCast(@alignCast(ptr));
        if (std.mem.startsWith(u8, cfg.model, "connections/"))
            return ManagedBackend.init(alloc, self, cfg);
        if (cfg.provider == .chatgpt) {
            try cfg.validate();
            const manager = self.chatgpt orelse return error.ChatGPTDisabled;
            const owner = self.personal_owner orelse return error.ChatGPTInteractiveOnly;
            const state = try alloc.create(ChatGPTBackend);
            state.* = .{ .alloc = alloc, .provider = .{ .http = self.http, .failure = self.chatgpt_failure, .pin = self.chatgpt_pin, .registrations = manager, .owner = owner, .connection_id = cfg.connection_id.?, .tools_json = cfg.tools_json, .tool_choice_json = cfg.tool_choice_json, .reasoning_effort = if (cfg.reasoning_effort) |effort| @tagName(effort) else null, .max_response_bytes = self.max_response_bytes orelse 16 * 1024 * 1024 }, .context = self.request_context };
            return .{ .ptr = state, .vtable = &.{ .generate = ChatGPTBackend.generate, .deinit = ChatGPTBackend.deinit } };
        }
        return try BackendState.init(alloc, self.http, cfg, self.antfly_provider, self.secret_store, self.inference_api_key, self.max_response_bytes, self.execution, self.request_context, self.authorization, self.limits, self.usage_observer, self.provider_runtime, self.require_completion);
    }
};

const ManagedBackend = struct {
    const connection_runtime = @import("connection_runtime.zig");

    arena: std.heap.ArenaAllocator,
    client: httpx.Client,
    inner: lib.Generator,
    model: []const u8,

    fn init(alloc: std.mem.Allocator, factory: *BackendFactory, cfg: GeneratorConfig) !lib.Generator {
        const binding = factory.managed_connections orelse return error.ConnectionNotFound;
        const state = try alloc.create(ManagedBackend);
        errdefer alloc.destroy(state);
        state.arena = std.heap.ArenaAllocator.init(alloc);
        errdefer state.arena.deinit();
        const a = state.arena.allocator();
        var resolved_cfg = cfg;
        const resolved = (try connection_runtime.resolveGenerator(binding.connections, a, &resolved_cfg, .generate)) orelse unreachable;
        state.model = resolved_cfg.model;
        state.client = try connection_runtime.client(a, alloc, factory.http.io, resolved, resolved_cfg.url, "generate", .{
            .principal = binding.principal,
            .metadata_json = binding.metadata_json,
            .secret_store = factory.secret_store,
            .max_response_bytes = factory.max_response_bytes orelse 0,
        });
        errdefer state.client.deinit();
        state.inner = try BackendState.init(alloc, &state.client, resolved_cfg, null, factory.secret_store, null, factory.max_response_bytes, factory.execution, factory.request_context, factory.authorization, factory.limits, factory.usage_observer, factory.provider_runtime, factory.require_completion);
        return .{ .ptr = state, .vtable = &.{ .generate = generate, .deinit = deinit } };
    }

    fn generate(raw: *anyopaque, alloc: std.mem.Allocator, _: []const u8, messages: []const ChatMessage) !GenerateResult {
        const self: *ManagedBackend = @ptrCast(@alignCast(raw));
        return self.inner.generate(alloc, self.model, messages);
    }

    fn deinit(raw: *anyopaque) void {
        const self: *ManagedBackend = @ptrCast(@alignCast(raw));
        const alloc = self.arena.child_allocator;
        self.inner.deinit();
        self.client.deinit();
        self.arena.deinit();
        alloc.destroy(self);
    }
};

const ChatGPTBackend = struct {
    alloc: std.mem.Allocator,
    provider: chatgpt_responses.Provider,
    context: ?RequestContext,
    fn generate(raw: *anyopaque, alloc: std.mem.Allocator, model: []const u8, messages: []const ChatMessage) !GenerateResult {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.context) |context| {
            try context.check();
            self.provider.timeout_ms = try context.remainingTimeoutMs() orelse 120_000;
            self.provider.request_context = context;
        }
        return self.provider.generate(alloc, model, messages);
    }
    fn deinit(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.alloc.destroy(self);
    }
};

const BackendState = struct {
    http: *httpx.Client,
    quota: ?provider_limits.Handle = null,
    limits: *provider_limits.Registry = &provider_limits.process_registry,
    usage_observer: ?provider_limits.UsageObserver = null,
    alloc: std.mem.Allocator,
    io: ?std.Io = null,
    cfg: GeneratorConfig,
    api_key: ?common_secrets.SecretValue = null,
    auth_header_cache: common_secrets.BearerAuthHeaderCache = .{},
    owned_base_url: ?[]u8 = null,
    secret_store: ?*common_secrets.FileStore = null,
    max_response_bytes: ?usize = null,
    execution: execution_context.Context = .{},
    request_context: ?RequestContext = null,
    authorization: ChainControl = .{},
    require_completion: bool = false,
    provider: union(enum) {
        openai: openai_provider.Provider,
        remote_antfly: antfly_provider.Provider,
        embedded_antfly: managed_embedder.AntflyProvider,
        apple: void,
        vertex: vertex_provider.Provider,
        bedrock: bedrock_provider.Provider,
        anthropic: anthropic_provider.Provider,
        gemini: vertex_provider.GeminiProvider,
    },

    fn init(
        alloc: std.mem.Allocator,
        http: *httpx.Client,
        cfg: GeneratorConfig,
        embedded_antfly_provider: ?managed_embedder.AntflyProvider,
        secret_store: ?*common_secrets.FileStore,
        inference_api_key: ?[]const u8,
        max_response_bytes: ?usize,
        execution: execution_context.Context,
        request_context: ?RequestContext,
        authorization: ChainControl,
        limits: *provider_limits.Registry,
        usage_observer: ?provider_limits.UsageObserver,
        provider_runtime: ?*managed_embedder.ProviderRuntime,
        require_completion: bool,
    ) !lib.Generator {
        const state = try alloc.create(BackendState);
        errdefer alloc.destroy(state);
        // Allocator.create does not apply field defaults. In particular, the
        // native Apple path returns before acquiring a quota, but deinit still
        // inspects it. Initialize every default before any provider can return.
        state.* = .{
            .http = http,
            .alloc = alloc,
            .cfg = cfg,
            // Assigned below after fallible credential/provider setup; error
            // paths before that point only destroy the allocation.
            .provider = undefined,
        };

        try cfg.validate();
        if (cfg.provider == .apple) try lib.apple_native.checkAvailable();
        state.require_completion = require_completion;
        state.limits = limits;
        state.authorization = authorization;
        state.usage_observer = usage_observer;
        _ = try provider_limits.Policy.fromConfig(cfg.rate_limit);
        state.io = http.io;
        state.owned_base_url = if (cfg.provider == .antfly and cfg.url.len == 0 and embedded_antfly_provider == null)
            if (execution.resolveAntflyEndpoint(null, false)) |endpoint|
                try @import("../common/inference_gateway.zig").apiBaseAlloc(alloc, endpoint)
            else
                null
        else
            null;
        errdefer if (state.owned_base_url) |endpoint| alloc.free(endpoint);
        if (cfg.provider == .cloudflare and cfg.url.len == 0) state.owned_base_url = try lib.cloudflare.baseUrl(alloc, cfg.account_id, null);
        if (cfg.provider == .bedrock and cfg.url.len == 0) {
            state.owned_base_url = try std.fmt.allocPrint(alloc, "https://bedrock-runtime.{s}.amazonaws.com", .{cfg.region orelse @import("antfly_platform").env.getenv("AWS_REGION") orelse @import("antfly_platform").env.getenv("AWS_DEFAULT_REGION") orelse "us-east-1"});
        }
        state.api_key = switch (cfg.provider) {
            .antfly => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, cfg.api_key orelse (if (cfg.url.len == 0) inference_api_key else null), "ANTFLY_INFERENCE_API_KEY"),
            .cloudflare => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, cfg.api_key, "CLOUDFLARE_API_TOKEN"),
            .openai => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, cfg.api_key, "OPENAI_API_KEY"),
            .openrouter => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, cfg.api_key, "OPENROUTER_API_KEY"),
            .trustedrouter => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, cfg.api_key, "TRUSTEDROUTER_API_KEY"),
            .anthropic => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, cfg.api_key, "ANTHROPIC_API_KEY"),
            .gemini => try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, cfg.api_key, "GEMINI_API_KEY"),
            else => try common_secrets.SecretValue.initConfig(alloc, cfg.api_key),
        };
        errdefer if (state.api_key) |*api_key| api_key.deinit(alloc);
        state.auth_header_cache = .{};
        state.secret_store = secret_store;
        // A pooled transport's defaults belong to its original family (embedding).
        // Generation always supplies its own bounded ceiling, intersecting the
        // caller's limit without allocating that many bytes or buffering streams.
        state.max_response_bytes = @min(max_response_bytes orelse httpx.types.default_max_body_size, execution.max_response_bytes orelse std.math.maxInt(usize));
        state.execution = execution;
        state.request_context = request_context;
        state.provider = switch (cfg.provider) {
            .cloudflare, .openai, .openrouter, .trustedrouter, .ollama => blk: {
                var provider = openai_provider.Provider.init(alloc, http, state.owned_base_url orelse cfg.url);
                provider.gateway_id = cfg.gateway_id;
                break :blk .{ .openai = provider };
            },
            .gemini => blk: {
                const api_key_ref = state.api_key orelse return error.MissingGeneratorCredentials;
                const api_key = (try api_key_ref.resolveOwned(alloc, secret_store)) orelse return error.MissingGeneratorCredentials;
                defer alloc.free(api_key);
                break :blk .{ .gemini = try vertex_provider.GeminiProvider.init(alloc, http, .{
                    .base_url = provider_defaults.normalizedBase(cfg.url, provider_defaults.gemini_v1beta_base),
                    .api_key = api_key,
                }) };
            },
            .vertex => blk: {
                const bearer_token = if (state.api_key) |*api_key_ref| try api_key_ref.resolveOwned(alloc, secret_store) else null;
                defer if (bearer_token) |value| alloc.free(value);
                const auth_control = if (request_context) |context| @import("antfly_google").RequestControl{
                    .deadline_ns = context.deadline_ns,
                    .cancellation = if (context.cancellation) |token| httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn) else null,
                } else @import("antfly_google").RequestControl{};
                const token_source = if (bearer_token == null and provider_runtime != null)
                    try provider_runtime.?.google_credentials.tokenSourceWithControl(cfg.credentials_path, vertex_provider.vertex_auth_scope, auth_control)
                else
                    null;
                break :blk .{ .vertex = try vertex_provider.Provider.init(alloc, http, .{
                    .base_url = provider_defaults.normalizedBase(cfg.url, provider_defaults.vertex_v1_base),
                    .project_id = cfg.project_id,
                    .location = cfg.location orelse provider_defaults.default_google_location,
                    .credentials_path = cfg.credentials_path,
                    .bearer_token = bearer_token,
                    .token_source = token_source,
                    .request_control = if (request_context) |context| .{
                        .deadline_ns = context.deadline_ns,
                        .cancellation = if (context.cancellation) |token|
                            httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn)
                        else
                            null,
                    } else .{},
                }) };
            },
            .anthropic => .{ .anthropic = .{ .http = http, .base_url = if (cfg.url.len > 0) cfg.url else lib.anthropic_default_url, .cfg = cfg } },
            .bedrock => blk: {
                const options = bedrock_provider.Options{
                    .region = cfg.region orelse @import("antfly_platform").env.getenv("AWS_REGION") orelse @import("antfly_platform").env.getenv("AWS_DEFAULT_REGION") orelse "us-east-1",
                    .endpoint = if (cfg.url.len > 0) cfg.url else state.owned_base_url.?,
                    .timeout_ms = remote_generate_max_timeout_ms,
                    .cancellation = execution.cancellation,
                };
                if (provider_runtime) |runtime| if (state.api_key == null) {
                    break :blk .{ .bedrock = bedrock_provider.Provider.initWithCredentialCache(alloc, http, options, try runtime.bedrockCredentialsForRegion(options.region)) };
                };
                break :blk .{ .bedrock = bedrock_provider.Provider.init(alloc, http, options) };
            },
            .antfly => if (cfg.url.len == 0 and embedded_antfly_provider != null)
                .{ .embedded_antfly = embedded_antfly_provider.? }
            else blk: {
                var provider = antfly_provider.Provider.init(alloc, http, if (cfg.url.len > 0) cfg.url else state.owned_base_url orelse "http://127.0.0.1:8082");
                errdefer provider.deinit();
                try provider.setSourceTable(execution.routing.source_table);
                if (cfg.capability_token) |token| try provider.setCapabilityToken(token);
                if (cfg.capability_revision) |revision| try provider.setCapabilityRevision(revision);
                break :blk .{ .remote_antfly = provider };
            },
            .apple => .{ .apple = {} },
            else => return error.UnsupportedGeneratorProvider,
        };

        errdefer switch (state.provider) {
            inline .openai, .remote_antfly, .vertex, .gemini, .bedrock, .anthropic => |*provider| provider.deinit(),
            .embedded_antfly, .apple => {},
        };
        if (state.provider == .apple) return .{ .ptr = state, .vtable = &.{ .generate = generate, .deinit = deinit } };
        const policy = try provider_limits.Policy.fromConfig(cfg.rate_limit);
        if (state.provider == .embedded_antfly and policy.enabled()) return error.UnsupportedLocalRateLimit;
        state.quota = try limits.acquire(state.quotaIdentity(cfg.model), policy);

        return .{
            .ptr = state,
            .vtable = &.{
                .generate = generate,
                .deinit = deinit,
                .chat = chat,
            },
        };
    }

    fn chat(ptr: *anyopaque, alloc: std.mem.Allocator, request: lib.ChatRequest) !lib.ChatResponse {
        const self: *BackendState = @ptrCast(@alignCast(ptr));
        var response = try chatResponseWithState(alloc, self, request);
        defer response.deinit();
        var result = lib.ChatResponse{ .allocator = alloc, .status = response.status.code, .body = try alloc.dupe(u8, response.body orelse "") };
        errdefer result.deinit();
        if (response.contentType()) |value| result.content_type = try alloc.dupe(u8, value);
        if (response.header("retry-after")) |value| result.retry_after = try alloc.dupe(u8, value);
        if (response.header("x-request-id")) |value| result.request_id = try alloc.dupe(u8, value);
        return result;
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *BackendState = @ptrCast(@alignCast(ptr));
        switch (self.provider) {
            .openai => |*provider| provider.deinit(),
            .remote_antfly => |*provider| provider.deinit(),
            .embedded_antfly, .apple => {},
            .vertex => |*provider| provider.deinit(),
            .bedrock => |*provider| provider.deinit(),
            .anthropic => |*provider| provider.deinit(),
            .gemini => |*provider| provider.deinit(),
        }
        if (self.quota) |*quota| quota.release();
        self.auth_header_cache.deinit(self.alloc);
        if (self.owned_base_url) |endpoint| self.alloc.free(endpoint);
        if (self.api_key) |*api_key| api_key.deinit(self.alloc);
        self.alloc.destroy(self);
    }

    fn quotaIdentity(self: *const BackendState, model: []const u8) provider_limits.QuotaIdentity {
        const source = if (self.cfg.provider == .vertex and self.api_key == null)
            credential_identity.CredentialSourceIdentity.googleAdc(self.cfg.credentials_path)
        else if (self.cfg.provider == .bedrock and self.api_key == null)
            credential_identity.CredentialSourceIdentity.awsDefaultChain()
        else
            credential_identity.fromSecretValue(self.api_key);
        const endpoint = switch (self.provider) {
            .openai => |provider| provider.base_url,
            .remote_antfly => |provider| provider.base_url,
            .vertex => |provider| provider.base_url,
            .gemini => |provider| provider.base_url,
            .bedrock => |provider| provider.options.endpoint,
            .anthropic => |provider| provider.base_url,
            .embedded_antfly, .apple => "",
        };
        return .{
            .operation = .generation,
            .endpoint = .{
                .provider = std.meta.stringToEnum(provider_limits.Provider, @tagName(self.cfg.provider)).?,
                .endpoint = endpoint,
                .model = model,
                .credentials = source,
                .gateway_id = self.cfg.gateway_id orelse "",
                .project = if (self.provider == .vertex) self.provider.vertex.project_id else if (self.provider == .anthropic) self.cfg.workspace_id orelse @import("antfly_platform").env.getenv("ANTHROPIC_WORKSPACE_ID") orelse "" else "",
                .location = if (self.provider == .vertex) self.provider.vertex.location else if (self.provider == .bedrock) self.provider.bedrock.options.region else "",
            },
        };
    }

    // Borrow both callbacks for one synchronous generation, including transport retries.
    const AuthorizedAttempt = struct {
        authorization: ChainControl,
        inner: httpx.AttemptObserver,

        fn observer(self: *@This()) httpx.AttemptObserver {
            var result = self.inner;
            if (self.authorization.check_fn == null) return result;
            result.ptr = self;
            result.before = before;
            result.after = after;
            return result;
        }

        fn before(raw: *anyopaque, ctx: httpx.AttemptObserver.Context) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try self.authorization.check();
            try self.inner.before(self.inner.ptr, ctx);
            // Quota admission can block. Balance it if permission changed during the wait.
            errdefer self.inner.after(self.inner.ptr, null);
            try self.authorization.check();
        }

        fn after(raw: *anyopaque, response: ?*const httpx.Response) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.inner.after(self.inner.ptr, response);
        }
    };

    fn observeSubmission(self: *BackendState, observer: httpx.AttemptObserver) httpx.AttemptObserver {
        var result = observer;
        if (self.request_context) |context| if (context.submission) |callback| {
            result.delivery = .{ .context = callback.ptr, .before_send = callback.notify };
        };
        return result;
    }

    fn notifyLocalSubmission(self: *BackendState) void {
        if (self.request_context) |context| if (context.submission) |callback| callback.notify(callback.ptr);
    }

    fn generate(ptr: *anyopaque, alloc: std.mem.Allocator, model: []const u8, messages: []const ChatMessage) !GenerateResult {
        const self: *BackendState = @ptrCast(@alignCast(ptr));
        if (self.request_context) |context| {
            try context.updateDetail(.executing, 0, 1, model, @tagName(std.meta.activeTag(self.provider)));
            const timeout_ms = try context.remainingTimeoutMs();
            const cancellation = if (context.cancellation) |token|
                httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn)
            else
                null;
            switch (self.provider) {
                inline .openai, .anthropic => |*provider| provider.setRequestControl(timeout_ms, cancellation),
                .remote_antfly => |*provider| {
                    provider.setRequestTimeoutMs(timeout_ms);
                    provider.setRequestCancellation(context.cancellation);
                },
                .vertex => |*provider| provider.setAbsoluteRequestControl(.{
                    .deadline_ns = context.deadline_ns,
                    .cancellation = cancellation,
                }),
                .gemini => |*provider| provider.setRequestControl(timeout_ms, cancellation),
                .bedrock => |*provider| provider.setRequestControl(timeout_ms, context.cancellation),
                .embedded_antfly, .apple => {},
            }
        }
        if (self.provider == .apple) {
            const timeout = if (self.request_context) |context| try context.remainingTimeoutMs() else try self.execution.remainingTimeoutMs(platform_time.monotonicNs(), 120_000);
            const cancellation = if (self.request_context) |context| if (context.cancellation) |token| httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn) else null else httpx.CancellationToken.fromCallback(self.execution.cancellation.ptr, self.execution.cancellation.is_cancelled_fn);
            if (model.len > 0) return error.UnsupportedAppleGenerationOptions;
            self.notifyLocalSubmission();
            return lib.generateApple(alloc, self.cfg, messages, self.max_response_bytes orelse (8 * 1024 * 1024), .{ .timeout_ms = timeout, .cancellation = cancellation, .require_completion = self.require_completion });
        }
        const policy = try provider_limits.Policy.fromConfig(self.cfg.rate_limit);
        try validateGenerationMessagesTokenBudget(self.cfg, messages);
        if (self.provider == .embedded_antfly and policy.enabled()) return error.UnsupportedLocalRateLimit;
        var temporary: ?provider_limits.Handle = if (std.mem.eql(u8, model, self.cfg.model))
            null
        else
            try self.limits.acquire(self.quotaIdentity(model), policy);
        defer if (temporary) |*handle| handle.release();
        const quota = temporary orelse self.quota.?;
        const media = try generationMediaReservation(self.cfg, messages);
        var reservation = provider_limits.TokenReservation{ .limiter = quota.limiter(), .input_tokens = media.tokens, .include_body_bytes = true, .body_bytes_discount = media.inline_bytes, .output_tokens = try generationOutputBudget(self.cfg, 1), .usage_observer = self.usage_observer };
        var gate = AuthorizedAttempt{ .authorization = self.authorization, .inner = self.observeSubmission(if (media.tokens > 0 or self.usage_observer != null) reservation.observer() else quota.limiter().observer(try generationOutputBudget(self.cfg, 1))) };
        const observer = gate.observer();
        switch (self.provider) {
            inline .openai, .remote_antfly, .vertex, .gemini, .anthropic => |*provider| provider.attempt_observer = observer,
            .bedrock => |*provider| provider.options.attempt_observer = observer,
            .embedded_antfly, .apple => {},
        }
        defer switch (self.provider) {
            inline .openai, .remote_antfly, .vertex, .gemini, .anthropic => |*provider| provider.attempt_observer = null,
            .bedrock => |*provider| provider.options.attempt_observer = null,
            .embedded_antfly, .apple => {},
        };
        var result = switch (self.provider) {
            .apple => unreachable,
            .openai => |*provider| blk: {
                if (self.api_key) |*api_key_ref| {
                    if (try optionalBearerAuthHeaderOwned(self, alloc, api_key_ref)) |auth_header| {
                        defer alloc.free(auth_header);
                        try provider.setAuthorizationHeader(auth_header);
                    }
                }
                provider.setToolOptions(self.cfg.tools_json, self.cfg.tool_choice_json);
                provider.response_format_json = self.cfg.response_format_json;
                provider.logprobs = self.cfg.logprobs;
                provider.setMaxTokens(self.cfg.max_tokens);
                provider.setCompletionOptions(self.cfg.max_completion_tokens, if (self.cfg.reasoning_effort) |effort| @tagName(effort) else null);
                provider.setMaxResponseBytes(self.max_response_bytes);
                provider.setSamplingOptions(self.cfg.temperature, self.cfg.top_p, self.cfg.top_k, self.cfg.frequency_penalty, self.cfg.presence_penalty);
                break :blk try provider.generator().generate(alloc, model, messages);
            },
            .remote_antfly => |*provider| blk: {
                if (self.api_key) |*api_key_ref| {
                    if (try optionalBearerAuthHeaderOwned(self, alloc, api_key_ref)) |auth_header| {
                        defer alloc.free(auth_header);
                        try provider.setAuthorizationHeader(auth_header);
                    }
                }
                provider.setToolOptions(self.cfg.tools_json, self.cfg.tool_choice_json);
                provider.response_format_json = self.cfg.response_format_json;
                provider.logprobs = self.cfg.logprobs;
                provider.setMaxTokens(self.cfg.max_tokens);
                const response_limit = if (self.execution.max_response_bytes) |execution_limit|
                    if (self.max_response_bytes) |family_limit| @min(execution_limit, family_limit) else execution_limit
                else
                    self.max_response_bytes;
                provider.setMaxResponseBytes(response_limit);
                provider.setRequestCancellation(self.execution.cancellation);
                provider.setRequestTimeoutMs(try self.execution.remainingTimeoutMs(
                    platform_time.monotonicNs(),
                    remote_generate_max_timeout_ms,
                ));
                provider.setSamplingOptions(self.cfg.temperature, self.cfg.top_p, self.cfg.top_k, self.cfg.frequency_penalty, self.cfg.presence_penalty);
                break :blk try provider.generator().generate(alloc, model, messages);
            },
            .anthropic => |*provider| blk: {
                const key = if (self.api_key) |*ref| (try ref.resolveOwned(alloc, self.secret_store)) orelse return error.MissingGeneratorCredentials else return error.MissingGeneratorCredentials;
                defer alloc.free(key);
                provider.api_key = key;
                defer provider.api_key = null;
                provider.cfg = self.cfg;
                provider.max_response_bytes = self.max_response_bytes;
                if (self.request_context == null) provider.setRequestControl(try self.execution.remainingTimeoutMs(platform_time.monotonicNs(), remote_generate_max_timeout_ms), httpx.CancellationToken.fromCallback(self.execution.cancellation.ptr, self.execution.cancellation.is_cancelled_fn));
                break :blk try provider.generate(alloc, model, messages);
            },
            .bedrock => |*provider| blk: {
                const token = if (self.api_key) |*key| (try key.resolveOwned(alloc, self.secret_store)) orelse return error.MissingGeneratorCredentials else null;
                defer if (token) |value| alloc.free(value);
                provider.bearer_token = token;
                defer provider.bearer_token = null;
                provider.tools_json = self.cfg.tools_json;
                provider.tool_choice_json = self.cfg.tool_choice_json;
                provider.response_format_json = self.cfg.response_format_json;
                provider.max_tokens = self.cfg.max_tokens;
                provider.max_response_bytes = self.max_response_bytes;
                provider.temperature = self.cfg.temperature;
                provider.top_p = self.cfg.top_p;
                if (self.request_context == null) provider.setRequestControl(try self.execution.remainingTimeoutMs(platform_time.monotonicNs(), remote_generate_max_timeout_ms), self.execution.cancellation);
                break :blk try provider.generator().generate(alloc, model, messages);
            },
            .vertex => |*provider| blk: {
                provider.setToolOptions(self.cfg.tools_json, self.cfg.tool_choice_json);
                provider.setMaxTokens(self.cfg.max_tokens);
                provider.setMaxResponseBytes(self.max_response_bytes);
                provider.setSamplingOptions(self.cfg.temperature, self.cfg.top_p, self.cfg.top_k);
                break :blk try provider.generator().generate(alloc, model, messages);
            },
            .gemini => |*provider| blk: {
                provider.setToolOptions(self.cfg.tools_json, self.cfg.tool_choice_json);
                provider.setMaxTokens(self.cfg.max_tokens);
                provider.setMaxResponseBytes(self.max_response_bytes);
                provider.setSamplingOptions(self.cfg.temperature, self.cfg.top_p, self.cfg.top_k);
                break :blk try provider.generator().generate(alloc, model, messages);
            },
            .embedded_antfly => |local| blk: {
                // A terminal agent turn may omit tool definitions while still
                // carrying tool calls/results. Keep that conversation on the
                // JSON path, including for providers with only generate_json.
                const has_tool_history = for (messages) |message| {
                    if (message.tool_calls != null or message.tool_call_id != null or message.role == .tool) break true;
                } else false;
                // Used only to check and wait during admission retries below;
                // the dispatch calls keep passing self.request_context (which
                // may be null) unchanged. Hoisted above the JSON branch so
                // every admission-retry loop in this provider arm shares one
                // deadline/cancellation view instead of each guarding
                // self.request_context separately.
                const linked_context = self.request_context orelse self.execution.requestContext(
                    self.execution.io orelse self.io orelse std.Io.Threaded.global_single_threaded.io(),
                );
                if (self.require_completion and local.generate_json == null) return error.UnsupportedInferenceFeature;
                if (local.generate_json != null and (self.require_completion or self.cfg.tools_json != null or self.cfg.tool_choice_json != null or self.cfg.response_format_json != null or has_tool_history)) {
                    const body = try inference.types.chatRequestJsonWithOptionsAlloc(alloc, model, messages, .antfly_native, .{
                        .response_format_json = self.cfg.response_format_json,
                        .logprobs = self.cfg.logprobs,
                        .top_logprobs = 64,
                        .tools_json = self.cfg.tools_json,
                        .tool_choice_json = self.cfg.tool_choice_json,
                        .max_tokens = self.cfg.max_tokens,
                        .temperature = self.cfg.temperature,
                        .top_p = self.cfg.top_p,
                        .top_k = self.cfg.top_k,
                        .frequency_penalty = self.cfg.frequency_penalty,
                        .presence_penalty = self.cfg.presence_penalty,
                        // Agent tool turns spend the bounded output budget on
                        // calls and answers, not optional private reasoning.
                        .enable_thinking = if (self.cfg.tools_json != null or self.cfg.response_format_json != null or has_tool_history) false else null,
                    });
                    defer alloc.free(body);
                    self.notifyLocalSubmission();
                    // An admission refusal means this generation request never
                    // ran: retry it with a bounded wait, like the enrichment and
                    // probe paths, instead of failing the query immediately on a
                    // transient model-loading or scratch-budget race.
                    const response = admit_json: {
                        var attempt: u32 = 1;
                        var remaining_budget_ns: u64 = repair_failure.default_admission_retry_budget_ns;
                        while (true) {
                            try repair_failure.checkAdmissionDispatch(linked_context);
                            try self.authorization.check();
                            if (local.generateJson(alloc, body, self.request_context)) |value| break :admit_json value else |err| {
                                if (!isEmbeddedGenerationAdmissionRefusal(err)) return err;
                                const delay_ns = (try repair_failure.nextAdmissionRetryDelayNs(linked_context, attempt, &remaining_budget_ns)) orelse return err;
                                try repair_failure.admissionRetryWaitNs(linked_context, delay_ns);
                                attempt += 1;
                            }
                        }
                    };
                    defer alloc.free(response);
                    if (self.usage_observer) |usage_sink| if (provider_limits.responseUsage(response)) |usage| usage_sink.record(usage.input_tokens, usage.output_tokens);
                    break :blk try antfly_provider.Provider.parseGenerationResponse(alloc, response, self.cfg.tools_json, self.cfg.tool_choice_json);
                }
                if (self.cfg.tools_json != null or self.cfg.tool_choice_json != null or self.cfg.response_format_json != null) return error.UnsupportedGeneratorProvider;
                const options = try inference.GenerationOptions.fromMaxTokens(self.cfg.max_tokens);
                if (local.generate_messages_with_context) |generate_messages| {
                    self.notifyLocalSubmission();
                    const content = admit_msg_ctx: {
                        var attempt: u32 = 1;
                        var remaining_budget_ns: u64 = repair_failure.default_admission_retry_budget_ns;
                        while (true) {
                            try repair_failure.checkAdmissionDispatch(linked_context);
                            try self.authorization.check();
                            if (managed_embedder.AntflyProviderBoundary.call(
                                "generate_messages_with_context",
                                local.boundary_dispatch,
                                generate_messages,
                                .{ local.ptr, alloc, model, messages, options, linked_context },
                            )) |value| break :admit_msg_ctx value else |err| {
                                if (!isEmbeddedGenerationAdmissionRefusal(err)) return err;
                                const delay_ns = (try repair_failure.nextAdmissionRetryDelayNs(linked_context, attempt, &remaining_budget_ns)) orelse return err;
                                try repair_failure.admissionRetryWaitNs(linked_context, delay_ns);
                                attempt += 1;
                            }
                        }
                    };
                    break :blk inference.GenerateResult{
                        .content = content,
                        .allocator = alloc,
                    };
                }
                if (local.generate_messages) |generate_messages| {
                    self.notifyLocalSubmission();
                    const content = admit_msg: {
                        var attempt: u32 = 1;
                        var remaining_budget_ns: u64 = repair_failure.default_admission_retry_budget_ns;
                        while (true) {
                            try repair_failure.checkAdmissionDispatch(linked_context);
                            try self.authorization.check();
                            if (managed_embedder.AntflyProviderBoundary.call(
                                "generate_messages",
                                local.boundary_dispatch,
                                generate_messages,
                                .{ local.ptr, alloc, model, messages, options },
                            )) |value| break :admit_msg value else |err| {
                                if (!isEmbeddedGenerationAdmissionRefusal(err)) return err;
                                const delay_ns = (try repair_failure.nextAdmissionRetryDelayNs(linked_context, attempt, &remaining_budget_ns)) orelse return err;
                                try repair_failure.admissionRetryWaitNs(linked_context, delay_ns);
                                attempt += 1;
                            }
                        }
                    };
                    break :blk inference.GenerateResult{
                        .content = content,
                        .allocator = alloc,
                    };
                }
                const roles = try alloc.alloc([]const u8, messages.len);
                defer alloc.free(roles);
                const contents = try alloc.alloc([]const u8, messages.len);
                defer alloc.free(contents);
                for (messages, 0..) |message, i| {
                    // A legacy text-only callback cannot preserve tool identity.
                    if (message.tool_calls != null or message.tool_call_id != null or message.role == .tool)
                        return error.UnsupportedGeneratorProvider;
                    roles[i] = message.role.toSlice();
                    contents[i] = textContent(message) orelse return error.UnsupportedGeneratorProvider;
                }
                if (local.generate_text_with_context != null or local.generate_text != null) self.notifyLocalSubmission();
                const content = admit_text: {
                    var attempt: u32 = 1;
                    var remaining_budget_ns: u64 = repair_failure.default_admission_retry_budget_ns;
                    while (true) {
                        try repair_failure.checkAdmissionDispatch(linked_context);
                        try self.authorization.check();
                        const attempt_result = if (local.generate_text_with_context) |generate_text|
                            managed_embedder.AntflyProviderBoundary.call(
                                "generate_text_with_context",
                                local.boundary_dispatch,
                                generate_text,
                                .{ local.ptr, alloc, model, roles, contents, options, linked_context },
                            )
                        else if (local.generate_text) |generate_text|
                            managed_embedder.AntflyProviderBoundary.call(
                                "generate_text",
                                local.boundary_dispatch,
                                generate_text,
                                .{ local.ptr, alloc, model, roles, contents, options },
                            )
                        else
                            return error.UnsupportedGeneratorProvider;
                        if (attempt_result) |value| break :admit_text value else |err| {
                            if (!isEmbeddedGenerationAdmissionRefusal(err)) return err;
                            const delay_ns = (try repair_failure.nextAdmissionRetryDelayNs(linked_context, attempt, &remaining_budget_ns)) orelse return err;
                            try repair_failure.admissionRetryWaitNs(linked_context, delay_ns);
                            attempt += 1;
                        }
                    }
                };
                break :blk inference.GenerateResult{
                    .content = content,
                    .allocator = alloc,
                };
            },
        };
        defer result.deinit();
        if (self.require_completion and result.finish_reason != .stop) return error.InferenceOutputIncomplete;
        if (self.request_context) |context| try context.check();

        const content = try alloc.dupe(u8, result.content);
        errdefer alloc.free(content);
        const calls = try cloneToolCalls(alloc, result.tool_calls);
        errdefer {
            for (calls) |*call| call.deinit(alloc);
            if (calls.len > 0) alloc.free(calls);
        }
        const proof = if (result.token_logprobs_json) |evidence| try alloc.dupe(u8, evidence) else null;
        errdefer if (proof) |value| alloc.free(value);
        const google_parts = if (result.google_parts_json) |parts| try alloc.dupe(u8, parts) else null;
        errdefer if (google_parts) |parts| alloc.free(parts);
        const anthropic_parts = if (result.anthropic_content_json) |parts| try alloc.dupe(u8, parts) else null;
        errdefer if (anthropic_parts) |parts| alloc.free(parts);
        return .{
            .content = content,
            .finish_reason = result.finish_reason,
            .usage = result.usage,
            .tool_calls = calls,
            .tool_calls_synthesized = result.tool_calls_synthesized,
            .token_logprobs_json = proof,
            .google_parts_json = google_parts,
            .anthropic_content_json = anthropic_parts,
            .bedrock_content_json = if (result.bedrock_content_json) |parts| try alloc.dupe(u8, parts) else null,
            .allocator = alloc,
        };
    }
};

fn cloneToolCalls(alloc: std.mem.Allocator, calls: []const inference.types.ToolCall) ![]lib.ToolCall {
    if (calls.len == 0) return &.{};
    const out = try alloc.alloc(lib.ToolCall, calls.len);
    errdefer alloc.free(out);
    for (calls, 0..) |call, i| {
        out[i] = .{
            .id = try alloc.dupe(u8, call.id),
            .name = try alloc.dupe(u8, call.name),
            .arguments = try alloc.dupe(u8, call.arguments),
        };
    }
    return out;
}

fn optionalBearerAuthHeaderOwned(
    state: *BackendState,
    alloc: std.mem.Allocator,
    api_key_ref: *const common_secrets.SecretValue,
) !?[]u8 {
    return state.auth_header_cache.getOwned(state.alloc, alloc, api_key_ref, state.secret_store) catch |err| switch (err) {
        error.SecretNotFound => switch (api_key_ref.*) {
            .env_var, .provider_default => return null,
            else => return err,
        },
        else => return err,
    };
}

fn textContent(message: ChatMessage) ?[]const u8 {
    const content = message.content orelse return "";
    return switch (content) {
        .text => |text| text,
        .parts => null,
    };
}

test "generating optional env auth is skipped when unset" {
    const alloc = std.testing.allocator;
    var api_key = try common_secrets.SecretValue.initConfigOrProviderDefault(alloc, null, "ANTFLY_TEST_GENERATING_MISSING_API_KEY");
    defer api_key.deinit(alloc);

    var state = BackendState{
        .alloc = alloc,
        .cfg = undefined,
        .api_key = null,
        .auth_header_cache = .{},
        .secret_store = null,
        .provider = undefined,
    };
    defer state.auth_header_cache.deinit(alloc);

    const header = try optionalBearerAuthHeaderOwned(&state, alloc, &api_key);
    try std.testing.expectEqual(@as(?[]u8, null), header);
}

test "generating explicit missing secret auth remains strict" {
    const alloc = std.testing.allocator;
    var api_key = try common_secrets.SecretValue.initConfig(alloc, "${secret:missing.generator_key}") orelse return error.TestUnexpectedResult;
    defer api_key.deinit(alloc);

    var state = BackendState{
        .alloc = alloc,
        .cfg = undefined,
        .api_key = null,
        .auth_header_cache = .{},
        .secret_store = null,
        .provider = undefined,
    };
    defer state.auth_header_cache.deinit(alloc);

    try std.testing.expectError(error.SecretNotFound, optionalBearerAuthHeaderOwned(&state, alloc, &api_key));
}

pub fn executeChain(
    alloc: std.mem.Allocator,
    http: *httpx.Client,
    chain: []const ChainLink,
    messages: []const ChatMessage,
) !GenerateResult {
    return executeChainWithOptions(alloc, http, chain, .{}, messages);
}

pub fn executeChainWithAntflyProvider(
    alloc: std.mem.Allocator,
    http: *httpx.Client,
    chain: []const ChainLink,
    embedded_antfly_provider: ?managed_embedder.AntflyProvider,
    messages: []const ChatMessage,
) !GenerateResult {
    return executeChainWithOptions(alloc, http, chain, .{ .antfly_provider = embedded_antfly_provider }, messages);
}

pub fn executeChainWithOptions(
    alloc: std.mem.Allocator,
    http: *httpx.Client,
    chain: []const ChainLink,
    options: BackendFactory.Options,
    messages: []const ChatMessage,
) !GenerateResult {
    for (chain) |link| if (link.generator.provider == .chatgpt and (chain.len != 1 or link.retry != null)) return error.ChatGPTBillingFallbackForbidden;
    var effective = options;
    if (effective.request_context == null) effective.request_context = effective.execution.requestContext(http.io);
    if (effective.request_context.?.deadline_ns == null) effective.request_context.?.deadline_ns = platform_time.monotonicNs() + 120 * std.time.ns_per_s;
    var factory_impl = BackendFactory.initWithOptions(alloc, http, effective);
    const Control = struct {
        options: BackendFactory.Options,
        fn check(raw: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            try self.options.authorization.check();
            if (self.options.request_context) |context| try context.check() else try self.options.execution.check(platform_time.monotonicNs());
        }
    };
    const control = Control{ .options = effective };
    var result = lib.executeChainWithControl(alloc, http.io, chain, factory_impl.factory(), messages, .{ .context = &control, .check_fn = Control.check }) catch |err| {
        try effective.authorization.check();
        return err;
    };
    errdefer result.deinit();
    try effective.authorization.check();
    return result;
}

test "generating backend releases quota once when admission changes while waiting" {
    const Fixture = struct {
        revoked: bool = false,
        starts: usize = 0,
        finishes: usize = 0,

        fn check(raw: *const anyopaque) !void {
            const self: *const @This() = @ptrCast(@alignCast(raw));
            if (self.revoked) return error.Forbidden;
        }

        fn before(raw: *anyopaque, _: httpx.AttemptObserver.Context) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.starts += 1;
            self.revoked = true;
        }

        fn after(raw: *anyopaque, response: ?*const httpx.Response) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(response == null);
            self.finishes += 1;
        }

        fn cancelled(_: *const anyopaque) bool {
            return false;
        }
    };
    var fixture = Fixture{};
    var gate = BackendState.AuthorizedAttempt{
        .authorization = .{ .context = &fixture, .check_fn = Fixture.check },
        .inner = .{ .ptr = &fixture, .before = Fixture.before, .after = Fixture.after, .output_tokens = 17 },
    };
    const observer = gate.observer();
    try std.testing.expectEqual(17, observer.output_tokens);
    for (0..2) |_| try std.testing.expectError(error.Forbidden, observer.before(observer.ptr, .{
        .io = std.testing.io,
        .deadline_ms = null,
        .cancellation_ptr = &fixture,
        .is_cancelled = Fixture.cancelled,
        .body_bytes = 10,
        .output_tokens = observer.output_tokens,
    }));
    try std.testing.expectEqual(1, fixture.starts);
    try std.testing.expectEqual(1, fixture.finishes);
}

test "generating backend binds each managed chain link and enforces attribution" {
    const a = std.testing.allocator;
    var config = try @import("../common/config.zig").Config.parseFromSlice(a,
        \\{"connections":{"private":{"kind":"inference","capabilities":["models.generate"],"inference":{"provider":"openai","url":"https://gateway.internal/v1","api_key":"key","attribution":{"header":"X-Billing","principals":{"alice":"team-a"}}}}}}
    );
    defer config.deinit();
    var shared = httpx.Client.init(a, std.testing.io);
    defer shared.deinit();
    const cfg = GeneratorConfig{ .provider = .openai, .model = "connections/private/models/gpt-4.1", .url = "" };
    var factory = BackendFactory.initWithOptions(a, &shared, .{ .managed_connections = .{ .connections = &config.connections, .principal = "bob" } });
    try std.testing.expectError(error.InferenceAttributionDenied, factory.factory().create(a, cfg));
    factory.managed_connections.?.principal = "alice";
    var backend = try factory.factory().create(a, cfg);
    defer backend.deinit();
    const managed: *ManagedBackend = @ptrCast(@alignCast(backend.ptr));
    try std.testing.expectEqualStrings("gpt-4.1", managed.model);
    try std.testing.expectEqualStrings("gateway.internal", managed.client.config.request_origin.?.host.?);
    const header = managed.client.config.default_headers.?[0];
    try std.testing.expectEqualStrings("X-Billing", header[0]);
    try std.testing.expectEqualStrings("team-a", header[1]);
}

test "generating backend fails closed for an unresolved connection model" {
    const a = std.testing.allocator;
    var client = httpx.Client.init(a, std.testing.io);
    defer client.deinit();
    var factory = BackendFactory.initWithOptions(a, &client, .{});
    try std.testing.expectError(error.ConnectionNotFound, factory.factory().create(a, .{
        .provider = .openai,
        .model = "connections/private/models/example",
        .url = "https://api.openai.com/v1",
    }));
}

test "generating backend Bedrock borrows service credential caches by region" {
    const a = std.testing.allocator;
    var runtime = managed_embedder.ProviderRuntime.init(a, std.testing.io);
    defer runtime.deinit();
    var limits = provider_limits.Registry.init(a);
    defer limits.deinit();
    var client = httpx.Client.initWithConfig(a, std.testing.io, .{});
    defer client.deinit();
    var factory = BackendFactory.initWithOptions(a, &client, .{ .provider_runtime = &runtime, .limits = &limits });
    const cfg = GeneratorConfig{ .provider = .bedrock, .model = "new-vision-model", .url = "https://fixture", .region = "us-east-1" };
    var first = try factory.factory().create(a, cfg);
    defer first.deinit();
    var second = try factory.factory().create(a, cfg);
    defer second.deinit();
    const left: *BackendState = @ptrCast(@alignCast(first.ptr));
    const right: *BackendState = @ptrCast(@alignCast(second.ptr));
    try std.testing.expect(left.provider.bedrock.credential_cache != null);
    try std.testing.expect(left.provider.bedrock.credential_cache == right.provider.bedrock.credential_cache);
    try std.testing.expect(left.provider.bedrock.credential_cache == try runtime.bedrockCredentialsForRegion("us-east-1"));
    try std.testing.expect(left.provider.bedrock.credential_cache != try runtime.bedrockCredentialsForRegion("eu-west-1"));
}

test "generating backend enforces shared policies and token budgets before dispatch" {
    const alloc = std.testing.allocator;
    var limits = provider_limits.Registry.init(alloc);
    defer limits.deinit();
    var client = httpx.Client.initWithConfig(alloc, std.testing.io, .{});
    defer client.deinit();
    var factory = BackendFactory.initWithOptions(alloc, &client, .{ .limits = &limits });
    var cfg = GeneratorConfig.fromOpenAI(.{ .model = "quota-test", .url = "http://127.0.0.1:1" });
    cfg.rate_limit = .{ .requests_per_minute = 60, .tokens_per_minute = 1 };
    var first = try factory.factory().create(alloc, cfg);
    defer first.deinit();
    var same = try factory.factory().create(alloc, cfg);
    defer same.deinit();
    var conflicting = cfg;
    conflicting.rate_limit.?.requests_per_minute = 120;
    try std.testing.expectError(error.ConflictingRateLimitPolicy, factory.factory().create(alloc, conflicting));
    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "hello" } }};
    try std.testing.expectError(error.ProviderTokenBudgetExceeded, first.generate(alloc, cfg.model, &messages));
    const state: *BackendState = @ptrCast(@alignCast(first.ptr));
    try std.testing.expectEqual(@as(u32, 0), state.quota.?.limiter().in_flight);
}

test "generating backend factory executes fallback chain across providers" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var ts = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/openai/chat/completions", .respond = .{
            .status = 429,
            .body = "{\"error\":\"rate limit\"}",
        } },
        .{ .method = .POST, .path = "/antfly/generate", .respond = .{
            .body = "{\"choices\":[{\"message\":{\"role\":\"assistant\",\"content\":\"fallback ok\"}}]}",
        } },
    });
    defer ts.deinit();

    const openai_url = try std.fmt.allocPrint(alloc, "{s}/openai", .{ts.baseUrl()});
    defer alloc.free(openai_url);
    const antfly_url = try std.fmt.allocPrint(alloc, "{s}/antfly", .{ts.baseUrl()});
    defer alloc.free(antfly_url);

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const chain = [_]ChainLink{
        .{
            .generator = GeneratorConfig.fromOpenAI(.{ .model = "gpt-4.1", .url = openai_url }),
            .condition = .on_rate_limit,
        },
        .{
            .generator = GeneratorConfig.fromAntfly(.{ .model = "local", .url = antfly_url }),
        },
    };

    var group = std.Io.Group.init;
    var content: ?[]u8 = null;
    defer if (content) |value| alloc.free(value);
    var run_err: ?anyerror = null;

    const Fiber = struct {
        fn run(
            a: std.mem.Allocator,
            h: *httpx.Client,
            chain_arg: []const ChainLink,
            out: *?[]u8,
            err_out: *?anyerror,
        ) std.Io.Cancelable!void {
            const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "hello" } }};
            var result = executeChain(a, h, chain_arg, &messages) catch |err| {
                err_out.* = err;
                return;
            };
            defer result.deinit();
            out.* = a.dupe(u8, result.content) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, &client, &chain, &content, &run_err }) catch return;
    try ts.handleOne();
    try ts.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    try std.testing.expectEqualStrings("fallback ok", content.?);
}

test "generating backend routes antfly and url-less antfly to local provider" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const FakeLocal = struct {
        calls: usize = 0,

        fn embedDenseTexts(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            model: []const u8,
            texts: []const []const u8,
        ) anyerror![][]f32 {
            _ = ptr;
            _ = a;
            _ = model;
            _ = texts;
            return error.TestUnexpectedResult;
        }

        fn embedSparseTexts(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            model: []const u8,
            texts: []const []const u8,
        ) anyerror![]@import("../storage/db/enrichment/embedder.zig").SparseEmbedding {
            _ = ptr;
            _ = a;
            _ = model;
            _ = texts;
            return error.TestUnexpectedResult;
        }

        fn generateText(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            model: []const u8,
            roles: []const []const u8,
            contents: []const []const u8,
            options: inference.GenerationOptions,
        ) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("local-model", model);
            try std.testing.expectEqual(@as(usize, 1), roles.len);
            try std.testing.expectEqualStrings("user", roles[0]);
            try std.testing.expectEqualStrings("hello", contents[0]);
            try std.testing.expectEqual(@as(i32, 128), options.max_tokens);
            return try a.dupe(u8, "local ok");
        }

        fn generateTextWithContext(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            model: []const u8,
            roles: []const []const u8,
            contents: []const []const u8,
            options: inference.GenerationOptions,
            context: RequestContext,
        ) anyerror![]u8 {
            try context.check();
            return generateText(ptr, a, model, roles, contents, options);
        }
    };

    var fake = FakeLocal{};
    const local_provider = managed_embedder.AntflyProvider{
        .ptr = &fake,
        .embed_dense_texts = FakeLocal.embedDenseTexts,
        .embed_sparse_texts = FakeLocal.embedSparseTexts,
        .generate_text = FakeLocal.generateText,
        .generate_text_with_context = FakeLocal.generateTextWithContext,
    };

    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "hello" } }};
    const antfly_chain = [_]ChainLink{.{
        .generator = .{
            .provider = .antfly,
            .model = "local-model",
            .url = "",
            .max_tokens = 128,
        },
    }};
    var antfly_result = try executeChainWithAntflyProvider(alloc, &client, &antfly_chain, local_provider, &messages);
    defer antfly_result.deinit();
    try std.testing.expectEqualStrings("local ok", antfly_result.content);

    try std.testing.expectEqual(@as(usize, 1), fake.calls);

    var controlled_result = try executeChainWithOptions(alloc, &client, &antfly_chain, .{
        .antfly_provider = local_provider,
        .request_context = .{ .io = io, .deadline_ns = null },
    }, &messages);
    defer controlled_result.deinit();
    try std.testing.expectEqualStrings("local ok", controlled_result.content);
    try std.testing.expectEqual(@as(usize, 2), fake.calls);
    const tool_messages = [_]ChatMessage{.{ .role = .assistant, .content = .{ .text = "" }, .tool_calls = &.{.{
        .id = "c1",
        .name = "search",
        .arguments = "{}",
    }} }};
    try std.testing.expectError(error.UnsupportedGeneratorProvider, executeChainWithAntflyProvider(alloc, &client, &antfly_chain, local_provider, &tool_messages));
    try std.testing.expectError(error.UnsupportedGeneratorProvider, executeChainWithOptions(alloc, &client, &antfly_chain, .{
        .antfly_provider = local_provider,
        .request_context = .{ .io = io, .deadline_ns = null },
    }, &tool_messages));
    try std.testing.expectEqual(@as(usize, 2), fake.calls);
}

test "generating backend retries embedded antfly admission refusals within budget" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const FakeLocal = struct {
        calls: usize = 0,
        failures_remaining: usize,

        fn embedDenseTexts(_: *anyopaque, a: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            return a.alloc([]f32, 0);
        }
        fn embedSparseTexts(_: *anyopaque, a: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]@import("../storage/db/enrichment/embedder.zig").SparseEmbedding {
            return a.alloc(@import("../storage/db/enrichment/embedder.zig").SparseEmbedding, 0);
        }
        fn generateTextWithContext(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            _: []const u8,
            _: []const []const u8,
            _: []const []const u8,
            _: inference.GenerationOptions,
            context: RequestContext,
        ) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try context.check();
            self.calls += 1;
            if (self.failures_remaining > 0) {
                self.failures_remaining -= 1;
                return error.ResourceTemporarilyUnavailable;
            }
            return try a.dupe(u8, "recovered");
        }
    };

    var fake = FakeLocal{ .failures_remaining = 2 };
    const local_provider = managed_embedder.AntflyProvider{
        .ptr = &fake,
        .embed_dense_texts = FakeLocal.embedDenseTexts,
        .embed_sparse_texts = FakeLocal.embedSparseTexts,
        .generate_text_with_context = FakeLocal.generateTextWithContext,
    };
    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "hello" } }};
    const antfly_chain = [_]ChainLink{.{
        .generator = .{ .provider = .antfly, .model = "local-model", .url = "", .max_tokens = 128 },
    }};
    // No deadline: only the shared admission-retry budget bounds the wait,
    // which has generous headroom above the two short backoffs below spend.
    var result = try executeChainWithOptions(alloc, &client, &antfly_chain, .{
        .antfly_provider = local_provider,
        .request_context = .{ .io = io, .deadline_ns = null },
    }, &messages);
    defer result.deinit();
    try std.testing.expectEqualStrings("recovered", result.content);
    try std.testing.expectEqual(@as(usize, 3), fake.calls);
}

test "generating backend review retry must not dispatch after deadline" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const FakeLocal = struct {
        calls: usize = 0,
        fn embedDenseTexts(_: *anyopaque, a: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            return a.alloc([]f32, 0);
        }
        fn embedSparseTexts(_: *anyopaque, a: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]@import("../storage/db/enrichment/embedder.zig").SparseEmbedding {
            return a.alloc(@import("../storage/db/enrichment/embedder.zig").SparseEmbedding, 0);
        }
        fn generateTextWithContext(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            _: []const u8,
            _: []const []const u8,
            _: []const []const u8,
            _: inference.GenerationOptions,
            _: RequestContext,
        ) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = a;
            self.calls += 1;
            // Always an admission refusal: a real provider never admits this
            // call, so any retry attempt beyond the first proves the loop
            // dispatched again after the deadline should have stopped it.
            return error.ResourceTemporarilyUnavailable;
        }
    };

    var fake = FakeLocal{};
    const local_provider = managed_embedder.AntflyProvider{
        .ptr = &fake,
        .embed_dense_texts = FakeLocal.embedDenseTexts,
        .embed_sparse_texts = FakeLocal.embedSparseTexts,
        .generate_text_with_context = FakeLocal.generateTextWithContext,
    };
    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "hello" } }};
    const antfly_chain = [_]ChainLink{.{
        .generator = .{ .provider = .antfly, .model = "local-model", .url = "", .max_tokens = 128 },
    }};
    const started = platform_time.monotonicNs();
    const result = executeChainWithOptions(alloc, &client, &antfly_chain, .{
        .antfly_provider = local_provider,
        .request_context = .{ .io = io, .deadline_ns = started + 50 * std.time.ns_per_ms },
    }, &messages);
    const elapsed_ms = (platform_time.monotonicNs() - started) / std.time.ns_per_ms;
    if (result) |value| {
        var mutable = value;
        mutable.deinit();
    } else |err| {
        try std.testing.expect(err == error.Timeout or err == error.Cancelled);
    }
    try std.testing.expectEqual(@as(usize, 1), fake.calls);
    // The pre-fix unconditional sleep held this for the full first backoff
    // (500ms) regardless of the 50ms deadline; a correct bounded wait never
    // sleeps meaningfully past the deadline.
    try std.testing.expect(elapsed_ms < 500);
}

test "generating backend admission retry cancellation returns promptly" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const FakeLocal = struct {
        calls: usize = 0,
        fn embedDenseTexts(_: *anyopaque, a: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            return a.alloc([]f32, 0);
        }
        fn embedSparseTexts(_: *anyopaque, a: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]@import("../storage/db/enrichment/embedder.zig").SparseEmbedding {
            return a.alloc(@import("../storage/db/enrichment/embedder.zig").SparseEmbedding, 0);
        }
        fn generateTextWithContext(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            _: []const u8,
            _: []const []const u8,
            _: []const []const u8,
            _: inference.GenerationOptions,
            _: RequestContext,
        ) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = a;
            self.calls += 1;
            return error.ResourceTemporarilyUnavailable;
        }
    };

    var fake = FakeLocal{};
    const local_provider = managed_embedder.AntflyProvider{
        .ptr = &fake,
        .embed_dense_texts = FakeLocal.embedDenseTexts,
        .embed_sparse_texts = FakeLocal.embedSparseTexts,
        .generate_text_with_context = FakeLocal.generateTextWithContext,
    };
    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "hello" } }};
    const antfly_chain = [_]ChainLink{.{
        .generator = .{ .provider = .antfly, .model = "local-model", .url = "", .max_tokens = 128 },
    }};

    var cancelled = std.atomic.Value(bool).init(false);
    const Canceller = struct {
        fn run(flag: *std.atomic.Value(bool)) void {
            platform_time.sleepNs(30 * std.time.ns_per_ms);
            flag.store(true, .release);
        }
    };
    const canceller = try std.Thread.spawn(.{}, Canceller.run, .{&cancelled});
    defer canceller.join();

    const started = platform_time.monotonicNs();
    const result = executeChainWithOptions(alloc, &client, &antfly_chain, .{
        .antfly_provider = local_provider,
        .request_context = .{
            .io = io,
            .deadline_ns = null,
            .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&cancelled),
        },
    }, &messages);
    const elapsed_ms = (platform_time.monotonicNs() - started) / std.time.ns_per_ms;
    if (result) |value| {
        var mutable = value;
        mutable.deinit();
        return error.TestUnexpectedResult;
    } else |err| {
        try std.testing.expectEqual(error.Cancelled, err);
    }
    // The first backoff is 500ms; cancelling at 30ms must cut the wait short
    // well before that instead of occupying the worker for the full backoff.
    try std.testing.expect(elapsed_ms < 300);
}

test "generating backend passes multimodal messages to local provider callback" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const FakeLocal = struct {
        calls: usize = 0,

        fn embedDenseTexts(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![][]f32 {
            return error.TestUnexpectedResult;
        }

        fn embedSparseTexts(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const []const u8) anyerror![]@import("../storage/db/enrichment/embedder.zig").SparseEmbedding {
            return error.TestUnexpectedResult;
        }

        fn generateMessages(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            model: []const u8,
            messages: []const ChatMessage,
            options: inference.GenerationOptions,
        ) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqualStrings("local-model", model);
            try std.testing.expectEqual(@as(i32, 37), options.max_tokens);
            try std.testing.expectEqual(@as(usize, 1), messages.len);
            const content = messages[0].content orelse return error.TestUnexpectedResult;
            const parts = switch (content) {
                .parts => |items| items,
                else => return error.TestUnexpectedResult,
            };
            try std.testing.expectEqual(@as(usize, 2), parts.len);
            switch (parts[0]) {
                .text => |text| try std.testing.expectEqualStrings("describe", text),
                else => return error.TestUnexpectedResult,
            }
            switch (parts[1]) {
                .media => |media| try std.testing.expectEqualStrings("image/png", media.mime_type),
                else => return error.TestUnexpectedResult,
            }
            return try a.dupe(u8, "local multimodal ok");
        }

        fn generateMessagesWithContext(
            ptr: *anyopaque,
            a: std.mem.Allocator,
            model: []const u8,
            messages: []const ChatMessage,
            options: inference.GenerationOptions,
            context: RequestContext,
        ) anyerror![]u8 {
            try context.check();
            return generateMessages(ptr, a, model, messages, options);
        }
    };

    var fake = FakeLocal{};
    const local_provider = managed_embedder.AntflyProvider{
        .ptr = &fake,
        .embed_dense_texts = FakeLocal.embedDenseTexts,
        .embed_sparse_texts = FakeLocal.embedSparseTexts,
        .generate_messages = FakeLocal.generateMessages,
        .generate_messages_with_context = FakeLocal.generateMessagesWithContext,
    };

    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .parts = &.{
        .{ .text = "describe" },
        .{ .media = .{ .mime_type = "image/png", .data = "AA==" } },
    } } }};
    const chain = [_]ChainLink{.{
        .generator = .{
            .provider = .antfly,
            .model = "local-model",
            .url = "",
            .max_tokens = 37,
        },
    }};
    var result = try executeChainWithAntflyProvider(alloc, &client, &chain, local_provider, &messages);
    defer result.deinit();
    try std.testing.expectEqualStrings("local multimodal ok", result.content);
    try std.testing.expectEqual(@as(usize, 1), fake.calls);

    var controlled_result = try executeChainWithOptions(alloc, &client, &chain, .{
        .antfly_provider = local_provider,
        .request_context = .{ .io = io, .deadline_ns = null },
    }, &messages);
    defer controlled_result.deinit();
    try std.testing.expectEqualStrings("local multimodal ok", controlled_result.content);
    try std.testing.expectEqual(@as(usize, 2), fake.calls);
}

test "generating antfly backend treats missing default api key env as optional" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var ts = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/generate", .respond = .{
            .body = "{\"choices\":[{\"message\":{\"role\":\"assistant\",\"content\":\"no auth ok\"}}]}",
        } },
    });
    defer ts.deinit();

    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();

    const chain = [_]ChainLink{.{
        .generator = .{
            .provider = .antfly,
            .model = "local",
            .url = ts.baseUrl(),
        },
    }};
    const messages = [_]ChatMessage{.{ .role = .user, .content = .{ .text = "hello" } }};

    var group = std.Io.Group.init;
    var content: ?[]u8 = null;
    defer if (content) |value| alloc.free(value);
    var run_err: ?anyerror = null;

    const Fiber = struct {
        fn run(
            a: std.mem.Allocator,
            test_io: std.Io,
            test_client: *httpx.Client,
            links: []const ChainLink,
            test_messages: []const ChatMessage,
            out: *?[]u8,
            err_out: *?anyerror,
        ) std.Io.Cancelable!void {
            _ = test_io;
            var result = executeChain(a, test_client, links, test_messages) catch |err| {
                err_out.* = err;
                return;
            };
            defer result.deinit();
            out.* = a.dupe(u8, result.content) catch |err| {
                err_out.* = err;
                return;
            };
        }
    };

    group.concurrent(io, Fiber.run, .{ alloc, io, &client, &chain, &messages, &content, &run_err }) catch return;
    try ts.handleOne();
    group.await(io) catch {};
    if (run_err) |err| return err;

    try std.testing.expectEqualStrings("no auth ok", content orelse return error.TestUnexpectedResult);
}

/// Text-only batch dispatch shares BackendState's quota identity and credential
/// resolution with single generation. The caller owns the returned response.
pub fn generateAntflyTextBatchResponse(
    alloc: std.mem.Allocator,
    http: *httpx.Client,
    cfg: GeneratorConfig,
    options: BackendFactory.Options,
    texts: []const []const u8,
) !httpx.Response {
    if (options.request_context) |context| try context.check();
    try cfg.validate();
    if (cfg.provider != .antfly or cfg.url.len == 0 or texts.len == 0)
        return error.InvalidGeneratorConfig;
    if (cfg.tools_json != null or cfg.tool_choice_json != null) return error.InvalidGeneratorConfig;
    var factory = BackendFactory.initWithOptions(alloc, http, options);
    var generator = try factory.factory().create(alloc, cfg);
    defer generator.deinit();
    const state: *BackendState = @ptrCast(@alignCast(generator.ptr));
    const output_tokens = try generationOutputBudget(cfg, texts.len);
    const body = try antflyGenerateBatchRequestJsonAlloc(alloc, cfg, texts);
    defer alloc.free(body);
    const url = try std.fmt.allocPrint(alloc, "{s}/generate/batch", .{std.mem.trimEnd(u8, state.provider.remote_antfly.base_url, "/")});
    defer alloc.free(url);
    const authorization = if (state.api_key) |*key| try optionalBearerAuthHeaderOwned(state, alloc, key) else null;
    defer if (authorization) |value| alloc.free(value);
    var headers: [1][2][]const u8 = undefined;
    if (authorization) |value| headers[0] = .{ "Authorization", value };
    return http.post(url, .{
        .follow_redirects = false,
        .json = body,
        .headers = if (authorization != null) &headers else null,
        .timeout_ms = if (options.request_context) |context| try context.remainingTimeoutMs() else 300_000,
        .remaining_timeout_header = "X-Antfly-Inference-Timeout-Ms",
        .cancellation = if (options.request_context) |context|
            if (context.cancellation) |token|
                httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn)
            else
                null
        else
            null,
        .attempt_observer = state.observeSubmission(state.quota.?.limiter().observer(output_tokens)),
    });
}

/// Acquire the task-scoped provider quota used by custom Antfly generation
/// transports (for example framed multimodal batches). This keeps quota
/// identity and credential-source semantics identical to the normal generator
/// backend while allowing the caller to retain its richer wire format.
pub fn acquireGenerationQuota(
    alloc: std.mem.Allocator,
    cfg: GeneratorConfig,
    options: BackendFactory.Options,
) !provider_limits.Handle {
    try cfg.validate();
    if (cfg.provider != .antfly or cfg.url.len == 0)
        return error.InvalidGeneratorConfig;
    const policy = try provider_limits.Policy.fromConfig(cfg.rate_limit);
    var secret = try common_secrets.SecretValue.initConfigOrProviderDefault(
        alloc,
        cfg.api_key orelse options.inference_api_key,
        "ANTFLY_INFERENCE_API_KEY",
    );
    defer secret.deinit(alloc);
    return options.limits.acquire(.{
        .operation = .generation,
        .endpoint = .{
            .provider = .antfly,
            .endpoint = cfg.url,
            .model = cfg.model,
            .credentials = credential_identity.fromSecretValue(secret),
        },
    }, policy);
}

pub fn generationOutputTokenBudget(cfg: GeneratorConfig, count: usize) !u64 {
    return generationOutputBudget(cfg, count);
}

pub fn validateGenerationOutputTokenBudget(cfg: GeneratorConfig, count: usize) !void {
    const output_tokens = try generationOutputBudget(cfg, count);
    const policy = try provider_limits.Policy.fromConfig(cfg.rate_limit);
    if (policy.tokens_per_minute != 0 and output_tokens > policy.tokens_per_minute)
        return error.ProviderTokenBudgetExceeded;
}

const MediaReservation = struct { tokens: u64 = 0, inline_bytes: usize = 0 };
fn generationMediaReservation(cfg: GeneratorConfig, messages: []const ChatMessage) !MediaReservation {
    const token_quota = (try provider_limits.Policy.fromConfig(cfg.rate_limit)).tokens_per_minute != 0;
    var result: MediaReservation = .{};
    for (messages) |message| if (message.content) |content| {
        if (content == .parts) for (content.parts) |part| {
            if (part == .text) continue;
            // Image reservations never estimate audio/video tokens. Preserve
            // ordinary media transport when no token quota needs that estimate.
            if (part == .media and !std.mem.startsWith(u8, part.media.mime_type, "image/")) {
                if (token_quota) return error.UnsupportedMediaTokenBudget;
                continue;
            }
            const bound = cfg.image_input_token_bound orelse {
                if (token_quota) return error.UnsupportedMediaTokenBudget;
                continue;
            };
            result.tokens = std.math.add(u64, result.tokens, bound) catch return error.ProviderTokenBudgetExceeded;
            switch (part) {
                .text => unreachable,
                .media => |media| {
                    if (media.url == null) result.inline_bytes += media.data.len;
                },
                .image_url => |image| if (std.mem.startsWith(u8, image.url, "data:")) {
                    const start = std.mem.indexOf(u8, image.url, ";base64,") orelse return error.UnsupportedMediaTokenBudget;
                    result.inline_bytes += image.url.len - start - 8;
                },
            }
        };
    };
    return result;
}

pub fn validateGenerationMessagesTokenBudget(cfg: GeneratorConfig, messages: []const ChatMessage) !void {
    try validateGenerationOutputTokenBudget(cfg, 1);
    const policy = try provider_limits.Policy.fromConfig(cfg.rate_limit);
    if (policy.tokens_per_minute == 0) return;
    _ = try generationMediaReservation(cfg, messages);
}

test "generating backend image reservations leave unmetered audio transport intact" {
    var cfg = GeneratorConfig{ .provider = .openai, .model = "multimodal", .url = "https://fixture", .image_input_token_bound = 2000 };
    const audio = ChatMessage{ .role = .user, .content = .{ .parts = &.{.{ .media = .{ .mime_type = "audio/wav", .data = "cGNt" } }} } };
    const mixed = [_]ChatMessage{ audio, .{ .role = .user, .content = .{ .parts = &.{.{ .media = .{ .mime_type = "image/png", .data = "aW1hZ2U=" } }} } } };
    cfg.rate_limit = .{ .requests_per_minute = 60 };
    const unmetered = try generationMediaReservation(cfg, &mixed);
    try std.testing.expectEqual(@as(u64, 2000), unmetered.tokens);
    try std.testing.expectEqual(@as(usize, 8), unmetered.inline_bytes);
    cfg.rate_limit = .{ .tokens_per_minute = 10000 };
    try std.testing.expectError(error.UnsupportedMediaTokenBudget, generationMediaReservation(cfg, &.{audio}));
    cfg.image_input_token_bound = null;
    try std.testing.expectError(error.UnsupportedMediaTokenBudget, generationMediaReservation(cfg, &.{audio}));
    cfg.rate_limit = null;
    const no_quota = try generationMediaReservation(cfg, &.{audio});
    try std.testing.expectEqual(@as(u64, 0), no_quota.tokens);
    try std.testing.expectEqual(@as(usize, 0), no_quota.inline_bytes);
}

test "generating backend batch preserves cancellation alongside quota policy" {
    const alloc = std.testing.allocator;
    var limits = provider_limits.Registry.init(alloc);
    defer limits.deinit();
    var client = httpx.Client.initWithConfig(alloc, std.testing.io, .{});
    defer client.deinit();
    var cfg = GeneratorConfig.fromAntfly(.{ .model = "budget", .url = "http://127.0.0.1:1" });
    cfg.rate_limit = .{ .requests_per_minute = 1 };
    var context = RequestContext{ .io = std.testing.io, .deadline_ns = 0 };
    try std.testing.expectError(error.Timeout, generateAntflyTextBatchResponse(alloc, &client, cfg, .{
        .limits = &limits,
        .request_context = context,
    }, &.{"hello"}));
    var cancelled = std.atomic.Value(bool).init(true);
    context.deadline_ns = null;
    context.cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&cancelled);
    try std.testing.expectError(error.Cancelled, generateAntflyTextBatchResponse(alloc, &client, cfg, .{
        .limits = &limits,
        .request_context = context,
    }, &.{"hello"}));
}

test "generating backend batch reserves all output caps before dispatch" {
    const alloc = std.testing.allocator;
    var limits = provider_limits.Registry.init(alloc);
    defer limits.deinit();
    var client = httpx.Client.initWithConfig(alloc, std.testing.io, .{});
    defer client.deinit();
    var cfg = GeneratorConfig.fromAntfly(.{ .model = "budget", .url = "http://127.0.0.1:1" });
    cfg.max_tokens = 100;
    const texts = [_][]const u8{ "one", "two" };
    const body = try antflyGenerateBatchRequestJsonAlloc(alloc, cfg, &texts);
    defer alloc.free(body);
    // A budget that fits one output cap must still reject a two-item batch.
    cfg.rate_limit = .{ .tokens_per_minute = @intCast(body.len + 100) };
    try std.testing.expectError(error.ProviderTokenBudgetExceeded, generateAntflyTextBatchResponse(alloc, &client, cfg, .{ .limits = &limits }, &texts));
}

test "generating backend batch shares single-request quotas and credentials" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var limits = provider_limits.Registry.init(alloc);
    defer limits.deinit();
    const Check = struct {
        fn request(req: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer batch-test", req.header("Authorization") orelse return error.TestUnexpectedResult);
        }
    };
    var server = try httpx.TestServer.start(alloc, io, &.{.{ .method = .POST, .path = "/generate/batch", .assert_request = Check.request, .respond = .{ .status = 429 } }});
    defer server.deinit();
    var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
    defer client.deinit();
    var cfg = GeneratorConfig.fromAntfly(.{ .model = "shared", .url = server.baseUrl() });
    cfg.api_key = "batch-test";
    cfg.rate_limit = .{ .requests_per_minute = 1, .max_concurrency = 1 };
    var factory = BackendFactory.initWithOptions(alloc, &client, .{ .limits = &limits });
    var single = try factory.factory().create(alloc, cfg);
    defer single.deinit();
    var conflicting = cfg;
    conflicting.rate_limit.?.requests_per_minute = 2;
    try std.testing.expectError(error.ConflictingRateLimitPolicy, generateAntflyTextBatchResponse(alloc, &client, conflicting, .{ .limits = &limits }, &.{"hello"}));
    const Run = struct {
        fn run(a: std.mem.Allocator, h: *httpx.Client, c: GeneratorConfig, r: *provider_limits.Registry, err_out: *?anyerror) !void {
            var response = generateAntflyTextBatchResponse(a, h, c, .{ .limits = r }, &.{ "one", "two" }) catch |err| {
                err_out.* = err;
                return;
            };
            defer response.deinit();
            std.testing.expectEqual(@as(u16, 429), response.status.code) catch |err| {
                err_out.* = err;
            };
        }
    };
    var failure: ?anyerror = null;
    var group = std.Io.Group.init;
    defer group.cancel(io);
    try group.concurrent(io, Run.run, .{ alloc, &client, cfg, &limits, &failure });
    try server.handleOne();
    try group.await(io);
    if (failure) |err| return err;
    const state: *BackendState = @ptrCast(@alignCast(single.ptr));
    try std.testing.expect(state.quota.?.limiter().requests < 1);
    try std.testing.expect(state.quota.?.limiter().cooldown_ns != 0);
    try std.testing.expectEqual(@as(u32, 0), state.quota.?.limiter().in_flight);
}

fn generationOutputBudget(cfg: GeneratorConfig, count: usize) !u64 {
    const policy = try provider_limits.Policy.fromConfig(cfg.rate_limit);
    if (policy.tokens_per_minute != 0 and cfg.outputTokenBudget() <= 0) return error.InvalidRateLimitPolicy;
    return std.math.mul(u64, @intCast(@max(0, cfg.outputTokenBudget())), @intCast(count)) catch error.ProviderTokenBudgetExceeded;
}

fn antflyGenerateBatchRequestJsonAlloc(
    alloc: std.mem.Allocator,
    cfg: GeneratorConfig,
    texts: []const []const u8,
) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);

    try out.appendSlice(alloc, "{\"mode\":\"sync\",\"requests\":[");
    for (texts, 0..) |text, i| {
        if (i > 0) try out.append(alloc, ',');
        const item = try std.fmt.allocPrint(
            alloc,
            "{{\"custom_id\":\"{d}\",\"body\":{{\"model\":{f},\"messages\":[{{\"role\":\"user\",\"content\":{f}}}],\"mode\":\"eager\"",
            .{
                i,
                std.json.fmt(cfg.model, .{}),
                std.json.fmt(text, .{}),
            },
        );
        defer alloc.free(item);
        try out.appendSlice(alloc, item);
        try appendBatchI64Field(alloc, &out, "max_tokens", cfg.max_tokens);
        if (cfg.temperature) |temperature| try appendBatchFloatField(alloc, &out, "temperature", temperature);
        if (cfg.top_p) |top_p| try appendBatchFloatField(alloc, &out, "top_p", top_p);
        if (cfg.top_k) |top_k| try appendBatchI64Field(alloc, &out, "top_k", top_k);
        if (cfg.frequency_penalty) |frequency_penalty| try appendBatchFloatField(alloc, &out, "frequency_penalty", frequency_penalty);
        if (cfg.presence_penalty) |presence_penalty| try appendBatchFloatField(alloc, &out, "presence_penalty", presence_penalty);
        try out.appendSlice(alloc, "}}");
    }
    try out.appendSlice(alloc, "]}");
    return try out.toOwnedSlice(alloc);
}

fn appendBatchI64Field(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), name: []const u8, value: i64) !void {
    const fragment = try std.fmt.allocPrint(alloc, ",\"{s}\":{d}", .{ name, value });
    defer alloc.free(fragment);
    try out.appendSlice(alloc, fragment);
}

fn appendBatchFloatField(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), name: []const u8, value: f32) !void {
    const fragment = try std.fmt.allocPrint(alloc, ",\"{s}\":{f}", .{ name, std.json.fmt(value, .{}) });
    defer alloc.free(fragment);
    try out.appendSlice(alloc, fragment);
}

test "generating backend sends OpenAI completion options and preserves compatible providers" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Check = struct {
        fn modern(req: httpx.testing_mod.RequestInfo) !void {
            const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
            defer parsed.deinit();
            const obj = parsed.value.object;
            try std.testing.expectEqual(@as(i64, 1024), obj.get("max_completion_tokens").?.integer);
            try std.testing.expectEqualStrings("none", obj.get("reasoning_effort").?.string);
            try std.testing.expect(!obj.contains("max_tokens"));
            try std.testing.expect(!obj.contains("temperature"));
            try std.testing.expect(obj.contains("tools"));
            try std.testing.expectEqual(@as(usize, 5), obj.get("messages").?.array.items.len);
            try std.testing.expectEqualStrings("call-1", obj.get("messages").?.array.items[2].object.get("tool_call_id").?.string);
        }
        fn legacy(req: httpx.testing_mod.RequestInfo) !void {
            const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
            defer parsed.deinit();
            const obj = parsed.value.object;
            try std.testing.expectEqual(@as(i64, 128), obj.get("max_tokens").?.integer);
            try std.testing.expect(!obj.contains("max_completion_tokens"));
            try std.testing.expect(!obj.contains("reasoning_effort"));
        }
        fn compatible(req: httpx.testing_mod.RequestInfo) !void {
            try legacy(req);
            const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
            defer parsed.deinit();
            try std.testing.expectEqual(@as(i64, 40), parsed.value.object.get("top_k").?.integer);
        }
        fn thinking(req: httpx.testing_mod.RequestInfo) !void {
            const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
            defer parsed.deinit();
            const obj = parsed.value.object;
            try std.testing.expectEqualStrings("none", obj.get("reasoning_effort").?.string);
            try std.testing.expectEqual(@as(i64, 128), obj.get("max_tokens").?.integer);
            try std.testing.expectEqual(@as(i64, 40), obj.get("top_k").?.integer);
            try std.testing.expect(!obj.contains("max_completion_tokens"));
            const messages = obj.get("messages").?.array.items;
            try std.testing.expectEqualStrings("", messages[messages.len - 1].object.get("content").?.string);
        }
    };
    var server = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/modern/chat/completions", .assert_request = Check.modern, .respond = .{ .body = "{\"choices\":[{\"message\":{\"content\":\"ok\"}}]}" } },
        .{ .method = .POST, .path = "/legacy/chat/completions", .assert_request = Check.legacy, .respond = .{ .body = "{\"choices\":[{\"message\":{\"content\":\"ok\"}}]}" } },
        .{ .method = .POST, .path = "/compatible/chat/completions", .assert_request = Check.compatible, .respond = .{ .body = "{\"choices\":[{\"message\":{\"content\":\"ok\"}}]}" } },
        .{ .method = .POST, .path = "/thinking/chat/completions", .assert_request = Check.thinking, .respond = .{ .body = "{\"choices\":[{\"message\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}" } },
        .{ .method = .POST, .path = "/empty-thinking/chat/completions", .assert_request = Check.thinking, .respond = .{ .body = "{\"choices\":[{\"message\":{\"content\":\"\",\"reasoning\":\"thinking\"},\"finish_reason\":\"length\"}]}" } },
        .{ .method = .POST, .path = "/partial-thinking/chat/completions", .assert_request = Check.thinking, .respond = .{ .body = "{\"choices\":[{\"message\":{\"content\":\"partial\"},\"finish_reason\":\"length\"}]}" } },
    });
    defer server.deinit();
    const cases = [_]struct { path: []const u8, provider: []const u8, options: []const u8, expected_error: ?anyerror = null }{
        .{ .path = "modern", .provider = "openai", .options = "\"max_completion_tokens\":1024,\"reasoning_effort\":\"none\"" },
        .{ .path = "legacy", .provider = "openai", .options = "\"max_tokens\":128" },
        .{ .path = "compatible", .provider = "ollama", .options = "\"max_tokens\":128,\"top_k\":40" },
        .{ .path = "thinking", .provider = "ollama", .options = "\"max_tokens\":128,\"top_k\":40,\"reasoning_effort\":\"none\"" },
        .{ .path = "empty-thinking", .provider = "ollama", .options = "\"max_tokens\":128,\"top_k\":40,\"reasoning_effort\":\"none\"", .expected_error = error.InferenceOutputIncomplete },
        .{ .path = "partial-thinking", .provider = "ollama", .options = "\"max_tokens\":128,\"top_k\":40,\"reasoning_effort\":\"none\"", .expected_error = error.InferenceOutputIncomplete },
    };
    for (cases) |case| {
        const raw = try std.fmt.allocPrint(alloc, "{{\"provider\":\"{s}\",\"model\":\"m\",\"url\":\"{s}/{s}\",{s}}}", .{ case.provider, server.baseUrl(), case.path, case.options });
        defer alloc.free(raw);
        var cfg = try parseConfigFromSlice(alloc, raw);
        defer cfg.deinit(alloc);
        cfg.tools_json = try alloc.dupe(u8, "[{\"type\":\"function\",\"function\":{\"name\":\"search\",\"parameters\":{\"type\":\"object\"}}}]");
        var failure: ?anyerror = null;
        const Run = struct {
            fn serve(srv: *httpx.TestServer, err: *?anyerror) void {
                srv.handleOne() catch |e| {
                    err.* = e;
                };
            }
            fn execute(a: std.mem.Allocator, test_io: std.Io, config: GeneratorConfig, expected_error: ?anyerror) !void {
                var client = httpx.Client.initWithConfig(a, test_io, .{ .keep_alive = false });
                defer client.deinit();
                var factory = BackendFactory.init(a, &client);
                factory.require_completion = config.provider == .ollama and config.reasoning_effort != null;
                var generator = try factory.factory().create(a, config);
                defer generator.deinit();
                const generated = generator.generate(
                    a,
                    "m",
                    &.{
                        .{ .role = .user, .content = .{ .text = "search" } },
                        .{ .role = .assistant, .tool_calls = &.{.{ .id = "call-1", .name = "search", .arguments = "{}" }} },
                        .{ .role = .tool, .content = .{ .text = "evidence" }, .tool_call_id = "call-1" },
                        .{ .role = .user, .content = .{ .parts = &.{.{ .text = "finish" }} } },
                        .{ .role = .assistant },
                    },
                );
                if (expected_error) |err| return std.testing.expectError(err, generated);
                var result = try generated;
                defer result.deinit();
                try std.testing.expectEqualStrings("ok", result.content);
            }
        };
        var group = std.Io.Group.init;
        defer group.cancel(io);
        try group.concurrent(io, Run.serve, .{ &server, &failure });
        try Run.execute(alloc, io, cfg, case.expected_error);
        try group.await(io);
        if (failure) |err| return err;
    }
}

test "generating backend quota charges the completion budget including reasoning" {
    var cfg = GeneratorConfig.fromOpenAI(.{ .model = "m" });
    cfg.max_completion_tokens = 1024;
    cfg.rate_limit = .{ .tokens_per_minute = 4096 };
    try std.testing.expectEqual(@as(u64, 2048), try generationOutputBudget(cfg, 2));
}

test "generating backend tools complete agent conversations across all remote adapters" {
    const agent_tools = @import("antfly_server_test_sources").local_test_sources.api_agent_tools;
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Check = struct {
        fn request(req: httpx.testing_mod.RequestInfo) !void {
            const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, req.body, .{});
            defer parsed.deinit();
            const root = parsed.value.object;
            if (root.get("contents")) |contents| {
                const declaration = root.get("tools").?.array.items[0].object.get("functionDeclarations").?.array.items[0].object;
                try std.testing.expectEqualStrings("search", declaration.get("name").?.string);
                try std.testing.expectEqualStrings("AUTO", root.get("toolConfig").?.object.get("functionCallingConfig").?.object.get("mode").?.string);
                if (contents.array.items.len > 1) {
                    const assistant = contents.array.items[1].object.get("parts").?.array.items;
                    try std.testing.expectEqualStrings("opaque-signature", assistant[0].object.get("thoughtSignature").?.string);
                    const response = contents.array.items[2].object.get("parts").?.array.items[0].object.get("functionResponse").?.object;
                    try std.testing.expectEqualStrings("search", response.get("name").?.string);
                    try std.testing.expectEqualStrings("found", response.get("response").?.object.get("result").?.string);
                }
            } else {
                try std.testing.expectEqualStrings("search", root.get("tools").?.array.items[0].object.get("function").?.object.get("name").?.string);
                try std.testing.expectEqualStrings("auto", root.get("tool_choice").?.string);
                const messages = root.get("messages").?.array.items;
                if (messages.len > 1) {
                    try std.testing.expectEqualStrings("call-1", messages[1].object.get("tool_calls").?.array.items[0].object.get("id").?.string);
                    try std.testing.expectEqualStrings("call-1", messages[2].object.get("tool_call_id").?.string);
                    try std.testing.expectEqualStrings("found", messages[2].object.get("content").?.string);
                }
            }
        }
        fn serve(server: *httpx.TestServer, failure: *?anyerror) void {
            for (0..2) |_| server.handleOne() catch |err| {
                failure.* = err;
                return;
            };
        }
    };
    for ([_]Provider{ .openai, .openrouter, .trustedrouter, .ollama, .antfly, .gemini, .vertex }) |provider| {
        const google = provider == .gemini or provider == .vertex;
        const path: []const u8 = switch (provider) {
            .gemini => "/models/m:generateContent",
            .vertex => "/projects/test/locations/us-central1/publishers/google/models/m:generateContent",
            .antfly => "/generate",
            else => "/chat/completions",
        };
        const call_response = if (google)
            "{\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"name\":\"search\",\"args\":{}},\"thoughtSignature\":\"opaque-signature\"}]}}]}"
        else
            "{\"choices\":[{\"message\":{\"content\":null,\"tool_calls\":[{\"id\":\"call-1\",\"type\":\"function\",\"function\":{\"name\":\"search\",\"arguments\":\"{}\"}}]}}]}";
        const final_response = if (google)
            "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"done\"}]}}]}"
        else
            "{\"choices\":[{\"message\":{\"content\":\"done\"}}]}";
        var server = try httpx.TestServer.start(alloc, io, &.{
            .{ .method = .POST, .path = path, .assert_request = Check.request, .respond = .{ .body = call_response }, .max_uses = 1 },
            .{ .method = .POST, .path = path, .assert_request = Check.request, .respond = .{ .body = final_response } },
        });
        defer server.deinit();
        var failure: ?anyerror = null;
        var group = std.Io.Group.init;
        defer group.cancel(io);
        try group.concurrent(io, Check.serve, .{ &server, &failure });
        var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
        defer client.deinit();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const chain = try agent_tools.withTools(arena.allocator(), &.{.{ .generator = .{
            .provider = provider,
            .model = "m",
            .url = server.baseUrl(),
            .api_key = "test-key",
            .project_id = "test",
        } }}, "[{\"type\":\"function\",\"function\":{\"name\":\"search\",\"parameters\":{\"type\":\"object\"}}}]");
        var factory = BackendFactory.init(alloc, &client);
        var generator = try factory.factory().create(alloc, chain[0].generator);
        defer generator.deinit();
        var history = agent_tools.Conversation{ .alloc = arena.allocator() };
        try history.append(.user, "search", null);
        {
            var result = try generator.generate(alloc, "m", history.messages.items);
            defer result.deinit();
            const calls = try history.accept(result, 1);
            try std.testing.expectEqual(@as(usize, 1), calls.len);
            try std.testing.expectEqualStrings("search", calls[0].name);
            try history.append(.tool, "found", calls[0].id);
        }
        var final = try generator.generate(alloc, "m", history.messages.items);
        defer final.deinit();
        try std.testing.expectEqualStrings("done", final.content);
        try std.testing.expectEqual(@as(usize, 0), final.tool_calls.len);
        try group.await(io);
        if (failure) |err| return err;
    }
}

test "chatgpt disabled factory rejects inference without upstream work" {
    const a = std.testing.allocator;
    var client = httpx.Client.initWithConfig(a, std.testing.io, .{});
    defer client.deinit();
    try std.testing.expectError(error.ChatGPTDisabled, executeChainWithOptions(a, &client, &.{.{ .generator = .{ .provider = .chatgpt, .connection_id = "one", .model = "model", .url = "" } }}, .{}, &.{}));
}

test "generating backend defaults OpenAI, OpenRouter, and TrustedRouter credentials from the store" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/test-generator-defaults-{d}.json", .{std.Io.Clock.awake.now(io).nanoseconds});
    defer alloc.free(path);
    defer std.Io.Dir.cwd().deleteFile(io, path) catch {};
    var store = try common_secrets.FileStore.init(alloc, path);
    defer store.deinit();
    const Check = struct {
        fn request(req: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer stored-key", req.header("Authorization") orelse return error.TestUnexpectedResult);
        }
        fn serve(server: *httpx.TestServer, failure: *?anyerror) void {
            server.handleOne() catch |err| {
                failure.* = err;
            };
        }
    };
    inline for (.{ Provider.openai, Provider.openrouter, Provider.trustedrouter }) |provider| {
        const key = @tagName(provider) ++ ".api_key";
        var entry = try store.put(alloc, key, "stored-key");
        defer entry.deinit(alloc);
        var server = try httpx.TestServer.start(alloc, io, &.{.{
            .method = .POST,
            .path = "/chat/completions",
            .assert_request = Check.request,
            .respond = .{ .body = "{\"choices\":[{\"message\":{\"content\":\"ok\"}}]}" },
        }});
        defer server.deinit();
        var client = httpx.Client.initWithConfig(alloc, io, .{ .keep_alive = false });
        defer client.deinit();
        var factory = BackendFactory.initWithOptions(alloc, &client, .{ .secret_store = &store });
        var generator = try factory.factory().create(alloc, .{ .provider = provider, .model = "test", .url = server.baseUrl() });
        defer generator.deinit();
        var failure: ?anyerror = null;
        var group = std.Io.Group.init;
        defer group.cancel(io);
        try group.concurrent(io, Check.serve, .{ &server, &failure });
        var result = try generator.generate(alloc, "test", &.{.{ .role = .user, .content = .{ .text = "hello" } }});
        defer result.deinit();
        try std.testing.expectEqualStrings("ok", result.content);
        try group.await(io);
        if (failure) |err| return err;
    }
}

/// Rich Chat Completions transport for adapters that can preserve the wire
/// contract. Uses the same state, credential identity and quotas as SQL. The
/// sink receives actual upstream chunks, never a completed-result simulation.
fn chatResponseWithState(alloc: std.mem.Allocator, state: *BackendState, request: lib.ChatRequest) !httpx.Response {
    const cfg = state.cfg;
    const http = state.http;
    if (state.request_context) |context| try context.check();
    try validateGenerationMessagesTokenBudget(cfg, request.messages);
    if (state.provider == .gemini or state.provider == .vertex) return googleChatResponseWithState(alloc, state, request);
    if (state.provider == .bedrock) return bedrockChatResponseWithState(alloc, state, request);
    if (state.provider == .anthropic) return anthropicChatResponseWithState(alloc, state, request);
    const base = switch (state.provider) {
        .openai => |provider| provider.base_url,
        .remote_antfly => |provider| provider.base_url,
        else => return error.UnsupportedInferenceFeature,
    };
    const operation = if (cfg.provider == .antfly and request.operation == .generate) "generate" else "chat/completions";
    const url = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ std.mem.trimEnd(u8, base, "/"), operation });
    defer alloc.free(url);
    const authorization = if (state.api_key) |*key| try optionalBearerAuthHeaderOwned(state, alloc, key) else null;
    defer if (authorization) |value| alloc.free(value);
    var headers: [4][2][]const u8 = undefined;
    var header_count: usize = 0;
    if (authorization) |value| {
        headers[header_count] = .{ "Authorization", value };
        header_count += 1;
    }
    const timeout_ms = if (state.request_context) |context| try context.remainingTimeoutMs() else @as(?u64, 120_000);
    const timeout_header = try std.fmt.allocPrint(alloc, "{d}", .{timeout_ms orelse 120_000});
    defer alloc.free(timeout_header);
    if (cfg.gateway_id) |id| {
        headers[header_count] = .{ "cf-aig-gateway-id", id };
        header_count += 1;
    }
    if (cfg.provider == .antfly) {
        headers[header_count] = .{ "X-Antfly-Inference-Attempts-Remaining", "1" };
        header_count += 1;
    }
    // OpenAI-compatible private bridges can consume the same bounded budget.
    headers[header_count] = .{ "X-Antfly-Inference-Timeout-Ms", timeout_header };
    header_count += 1;
    const media = try generationMediaReservation(cfg, request.messages);
    var reservation = provider_limits.TokenReservation{ .limiter = state.quota.?.limiter(), .input_tokens = media.tokens, .include_body_bytes = true, .body_bytes_discount = media.inline_bytes, .output_tokens = try generationOutputBudget(cfg, 1), .usage_observer = state.usage_observer };
    const request_options = httpx.RequestOptions{
        .remaining_timeout_header = "X-Antfly-Inference-Timeout-Ms",
        .json = request.body_json,
        .headers = headers[0..header_count],
        .timeout_ms = timeout_ms,
        .cancellation = if (state.request_context) |context| if (context.cancellation) |token| httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn) else null else null,
        .attempt_observer = state.observeSubmission(if (media.tokens > 0 or state.usage_observer != null) reservation.observer() else state.quota.?.limiter().observer(try generationOutputBudget(cfg, 1))),
        .max_retries = 0,
        .follow_redirects = false,
        .cookies_enabled = false,
    };
    return sendChatRequest(http, url, request_options, request.stream);
}

fn bedrockChatResponseWithState(alloc: std.mem.Allocator, state: *BackendState, request: lib.ChatRequest) !httpx.Response {
    const sink = request.stream orelse return error.UnsupportedInferenceFeature;
    const provider = &state.provider.bedrock;
    const timeout_ms = if (state.request_context) |context| try context.remainingTimeoutMs() else try state.execution.remainingTimeoutMs(platform_time.monotonicNs(), remote_generate_max_timeout_ms);
    provider.setRequestControl(timeout_ms, if (state.request_context) |context| context.cancellation else state.execution.cancellation);
    const token = if (state.api_key) |*key| (try key.resolveOwned(alloc, state.secret_store)) orelse return error.MissingGeneratorCredentials else null;
    defer if (token) |value| alloc.free(value);
    provider.bearer_token = token;
    defer provider.bearer_token = null;
    provider.tools_json = state.cfg.tools_json;
    provider.tool_choice_json = state.cfg.tool_choice_json;
    provider.response_format_json = state.cfg.response_format_json;
    provider.max_tokens = state.cfg.max_tokens;
    provider.max_response_bytes = state.max_response_bytes;
    provider.temperature = state.cfg.temperature;
    provider.top_p = state.cfg.top_p;
    const media = try generationMediaReservation(state.cfg, request.messages);
    var reservation = provider_limits.TokenReservation{ .limiter = state.quota.?.limiter(), .input_tokens = media.tokens, .include_body_bytes = true, .body_bytes_discount = media.inline_bytes, .output_tokens = try generationOutputBudget(state.cfg, 1), .usage_observer = state.usage_observer };
    var attempt = provider_limits.DeferredUsageAttempt{ .delegate = reservation.observer() };
    defer attempt.finish(null);
    provider.options.attempt_observer = state.observeSubmission(attempt.observer());
    defer provider.options.attempt_observer = null;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, request.body_json, .{});
    defer parsed.deinit();
    const include_usage = if (parsed.value.object.get("stream_options")) |options|
        if (options == .object) if (options.object.get("include_usage")) |value| value == .bool and value.bool else false else false
    else
        false;
    const response = try provider.chatStream(alloc, state.cfg.model, request.messages, sink, include_usage);
    attempt.finish(&response);
    return response;
}

fn anthropicChatResponseWithState(alloc: std.mem.Allocator, state: *BackendState, request: lib.ChatRequest) !httpx.Response {
    const provider = &state.provider.anthropic;
    const key = if (state.api_key) |*ref| (try ref.resolveOwned(alloc, state.secret_store)) orelse return error.MissingGeneratorCredentials else return error.MissingGeneratorCredentials;
    defer alloc.free(key);
    provider.api_key = key;
    defer provider.api_key = null;
    provider.cfg = state.cfg;
    provider.max_response_bytes = state.max_response_bytes;
    const timeout = if (state.request_context) |context| try context.remainingTimeoutMs() else try state.execution.remainingTimeoutMs(platform_time.monotonicNs(), remote_generate_max_timeout_ms);
    const cancellation = if (state.request_context) |context| context.cancellation else state.execution.cancellation;
    provider.setRequestControl(timeout, if (cancellation) |token| httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn) else null);
    const media = try generationMediaReservation(state.cfg, request.messages);
    var reservation = provider_limits.TokenReservation{ .limiter = state.quota.?.limiter(), .input_tokens = media.tokens, .include_body_bytes = true, .body_bytes_discount = media.inline_bytes, .output_tokens = try generationOutputBudget(state.cfg, 1), .usage_observer = state.usage_observer };
    var attempt = provider_limits.DeferredUsageAttempt{ .delegate = reservation.observer() };
    defer attempt.finish(null);
    provider.attempt_observer = state.observeSubmission(attempt.observer());
    defer provider.attempt_observer = null;
    const response = try provider.chatResponse(alloc, request);
    attempt.finish(&response);
    return response;
}

fn googleChatResponseWithState(alloc: std.mem.Allocator, state: *BackendState, request: lib.ChatRequest) !httpx.Response {
    const timeout_ms = if (state.request_context) |context| try context.remainingTimeoutMs() else try state.execution.remainingTimeoutMs(platform_time.monotonicNs(), remote_generate_max_timeout_ms);
    const cancellation = if (state.request_context) |context|
        if (context.cancellation) |token| httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn) else null
    else
        httpx.CancellationToken.fromCallback(state.execution.cancellation.ptr, state.execution.cancellation.is_cancelled_fn);
    const control = if (state.request_context) |context| @import("antfly_google").RequestControl{ .deadline_ns = context.deadline_ns, .cancellation = cancellation } else @import("antfly_google").RequestControl.fromTimeout(timeout_ms, cancellation);
    var headers: std.ArrayList([2][]const u8) = .empty;
    defer headers.deinit(alloc);
    var minted_auth: ?[]u8 = null;
    defer if (minted_auth) |value| alloc.free(value);
    const url = switch (state.provider) {
        .gemini => |provider| blk: {
            minted_auth = try std.fmt.allocPrint(alloc, "Bearer {s}", .{provider.api_key_header[1]});
            try headers.append(alloc, .{ "Authorization", minted_auth.? });
            const base = std.mem.trimEnd(u8, provider.base_url, "/");
            break :blk try std.fmt.allocPrint(alloc, "{s}{s}/chat/completions", .{ base, if (std.mem.endsWith(u8, base, "/openai")) @as([]const u8, "") else "/openai" });
        },
        .vertex => |*provider| blk: {
            try provider.appendAuthHeaders(alloc, &headers, &minted_auth, control);
            break :blk try provider.openAiChatUrlAlloc(alloc, state.cfg.model);
        },
        else => unreachable,
    };
    defer alloc.free(url);
    const media = try generationMediaReservation(state.cfg, request.messages);
    var reservation = provider_limits.TokenReservation{ .limiter = state.quota.?.limiter(), .input_tokens = media.tokens, .include_body_bytes = true, .body_bytes_discount = media.inline_bytes, .output_tokens = try generationOutputBudget(state.cfg, 1), .usage_observer = state.usage_observer };
    return sendChatRequest(state.http, url, .{
        .json = request.body_json,
        .headers = headers.items,
        .timeout_ms = try control.remainingTimeoutMs(),
        .cancellation = cancellation,
        .attempt_observer = state.observeSubmission(if (media.tokens > 0 or state.usage_observer != null) reservation.observer() else state.quota.?.limiter().observer(try generationOutputBudget(state.cfg, 1))),
        .max_response_size = state.max_response_bytes,
        .max_retries = 0,
        .follow_redirects = false,
        .cookies_enabled = false,
    }, request.stream);
}

fn sendChatRequest(http: *httpx.Client, url: []const u8, options: httpx.RequestOptions, stream: ?lib.ChatStream) !httpx.Response {
    if (stream) |sink| {
        const Writer = struct {
            sink: lib.ChatStream,
            pub fn startResponse(self: *@This(), response: httpx.Response) !void {
                try self.sink.start(self.sink.context, response.status.code, response.contentType() orelse "application/json", response.header("retry-after"), response.header("x-request-id"));
            }
            pub fn writeAll(self: *@This(), bytes: []const u8) !void {
                try self.sink.write(self.sink.context, bytes);
            }
        };
        var writer = Writer{ .sink = sink };
        var response = try http.requestToWriter(.POST, url, options, &writer, null, null);
        errdefer response.deinit();
        try sink.close(sink.context);
        return response;
    }
    return http.post(url, options);
}

test "generating remote-only default endpoint is shared with named gateway execution" {
    const a = std.testing.allocator;
    var client = httpx.Client.initWithConfig(a, std.testing.io, .{});
    defer client.deinit();
    var factory = BackendFactory.initWithOptions(a, &client, .{ .execution = .{ .default_endpoint = "http://runtime.internal:8080" } });
    var generator = try factory.factory().create(a, .{ .provider = .antfly, .model = "configured", .url = "" });
    defer generator.deinit();
    const state: *BackendState = @ptrCast(@alignCast(generator.ptr));
    try std.testing.expectEqualStrings("http://runtime.internal:8080/ai/v1", state.provider.remote_antfly.base_url);
    try std.testing.expectEqualStrings("http://runtime.internal:8080/ai/v1", state.quotaIdentity("configured").endpoint.endpoint);
}

test "generating backend Anthropic constrained extraction uses supported wire modes and schemas" {
    try @import("../inference/providers/anthropic_constrained_test.zig").run();
}

test "generating backend Anthropic native wire preserves images signed replay and stream lifecycle" {
    try @import("../inference/providers/anthropic_test.zig").run();
}

test "generating backend Cloudflare uses ordinary chat transport and Gateway headers" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const Check = struct {
        fn request(req: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer fixture", req.header("authorization").?);
            try std.testing.expectEqualStrings("gateway", req.header("cf-aig-gateway-id").?);
        }
    };
    var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/chat/completions", .assert_request = Check.request, .respond = .{ .body = "{\"choices\":[{\"message\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":1,\"total_tokens\":3}}" } }});
    defer server.deinit();
    var client = httpx.Client.init(a, io);
    defer client.deinit();
    var failure: ?anyerror = null;
    var group = std.Io.Group.init;
    const Fiber = struct {
        fn run(alloc: std.mem.Allocator, http: *httpx.Client, url: []const u8, out: *?anyerror) std.Io.Cancelable!void {
            var result = executeChain(alloc, http, &.{.{ .generator = .{ .provider = .cloudflare, .account_id = "account", .gateway_id = "gateway", .model = "@cf/meta/llama-3.3-70b-instruct-fp8-fast", .url = url, .api_key = "fixture" } }}, &.{.{ .role = .user, .content = .{ .text = "hello" } }}) catch |err| {
                out.* = err;
                return;
            };
            defer result.deinit();
            std.testing.expectEqualStrings("done", result.content) catch |err| {
                out.* = err;
            };
        }
    };
    group.concurrent(io, Fiber.run, .{ a, &client, server.baseUrl(), &failure }) catch return;
    try server.handleOne();
    group.await(io) catch {};
    if (failure) |err| return err;
}

test "generating backend Cloudflare configuration owns routing through parse clone and allocation failures" {
    const Check = struct {
        fn run(a: std.mem.Allocator) !void {
            var cfg = try lib.parseConfigFromSlice(a,
                \\{"provider":"cloudflare","account_id":"account","gateway_id":"gateway","model":"@cf/meta/llama-3.3-70b-instruct-fp8-fast","api_key":"fixture"}
            );
            defer cfg.deinit(a);
            var copy = try cfg.clone(a);
            defer copy.deinit(a);
            try std.testing.expectEqualStrings("account", copy.account_id.?);
            try std.testing.expectEqualStrings("gateway", copy.gateway_id.?);
            try std.testing.expect(copy.account_id.?.ptr != cfg.account_id.?.ptr);
            try std.testing.expect(copy.gateway_id.?.ptr != cfg.gateway_id.?.ptr);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

pub const dictation = lib.dictation;

test "Apple strict completion factory accepts completion-aware native bridge" {
    if (!lib.apple_native.enabled) return error.SkipZigTest;
    try lib.apple_native.checkAvailable();
    const a = std.testing.allocator;
    var client = httpx.Client.initWithConfig(a, std.testing.io, .{});
    defer client.deinit();
    var factory = BackendFactory.initWithOptions(a, &client, .{ .require_completion = true });
    var generator = try factory.factory().create(a, .{ .provider = .apple, .model = "", .url = "" });
    defer generator.deinit();
    const state: *BackendState = @ptrCast(@alignCast(generator.ptr));
    try std.testing.expect(state.require_completion);
}

test "Apple strict completion factory initializes quota in reused allocation" {
    if (!lib.apple_native.enabled) return error.SkipZigTest;
    try lib.apple_native.checkAvailable();
    var client = httpx.Client.initWithConfig(std.testing.allocator, std.testing.io, .{});
    defer client.deinit();
    // Run this target in ReleaseFast as well as safe modes: Allocator.create's
    // safety poisoning masks the caller-supplied bytes in Debug/ReleaseSafe.
    for ([_]u8{ 0x01, 0x41, 0xa5, 0xff }) |poison| {
        var bytes: [8192]u8 align(@alignOf(BackendState)) = undefined;
        @memset(&bytes, poison);
        var arena = std.heap.FixedBufferAllocator.init(&bytes);
        const alloc = arena.allocator();
        var factory = BackendFactory.initWithOptions(alloc, &client, .{});
        var generator = try factory.factory().create(alloc, .{ .provider = .apple, .model = "", .url = "" });
        const state: *BackendState = @ptrCast(@alignCast(generator.ptr));
        try std.testing.expect(state.quota == null);
        // Exercise the real destructor: an uninitialized quota is interpreted
        // as a registry pointer after request memory has held generated text.
        generator.deinit();
        try std.testing.expectEqual(@as(usize, 0), arena.end_index);
    }
}
