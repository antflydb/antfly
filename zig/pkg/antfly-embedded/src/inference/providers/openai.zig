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

// OpenAI-compatible inference provider.
//
// Works with OpenAI, Ollama, vLLM, and any OpenAI-compatible API.
// Uses the generated client from the official OpenAI 3.1 spec.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const httpx = @import("httpx");
const openai_api = @import("openai_api");
const inference = @import("antfly_inference_types");

pub const Provider = struct {
    allocator: std.mem.Allocator,
    http: *httpx.Client,
    attempt_observer: ?httpx.AttemptObserver = null,
    base_url: []const u8,
    auth_header: ?[2][]const u8 = null,
    gateway_id: ?[]const u8 = null,
    header_storage: [2][2][]const u8 = undefined,
    response_format_json: ?[]const u8 = null,
    logprobs: bool = false,
    tools_json: ?[]const u8 = null,
    tool_choice_json: ?[]const u8 = null,
    max_tokens: ?i64 = null,
    max_completion_tokens: ?i64 = null,
    reasoning_effort: ?[]const u8 = null,
    temperature: ?f32 = null,
    top_p: ?f32 = null,
    top_k: ?i64 = null,
    frequency_penalty: ?f32 = null,
    presence_penalty: ?f32 = null,
    max_response_bytes: ?usize = null,
    request_timeout_ms: ?u64 = null,
    cancellation: ?httpx.CancellationToken = null,

    pub fn init(allocator: std.mem.Allocator, http: *httpx.Client, base_url: []const u8) Provider {
        return .{
            .allocator = allocator,
            .http = http,
            .base_url = base_url,
        };
    }

    pub fn deinit(self: *Provider) void {
        if (self.auth_header) |h| {
            self.allocator.free(h[1]);
            self.auth_header = null;
        }
    }

    /// Set Bearer token for authentication (OpenAI API key).
    pub fn setApiKey(self: *Provider, api_key: []const u8) !void {
        const auth_header = try std.fmt.allocPrint(self.allocator, "Bearer {s}", .{api_key});
        defer self.allocator.free(auth_header);
        try self.setAuthorizationHeader(auth_header);
    }

    pub fn setAuthorizationHeader(self: *Provider, auth_header: []const u8) !void {
        if (self.auth_header) |h| {
            if (std.mem.eql(u8, h[1], auth_header)) return;
            self.allocator.free(h[1]);
        }
        self.auth_header = .{ "Authorization", try self.allocator.dupe(u8, auth_header) };
    }

    pub fn setToolOptions(self: *Provider, tools_json: ?[]const u8, tool_choice_json: ?[]const u8) void {
        self.tools_json = tools_json;
        self.tool_choice_json = tool_choice_json;
    }

    pub fn setMaxTokens(self: *Provider, max_tokens: i64) void {
        self.max_tokens = max_tokens;
    }

    pub fn setCompletionOptions(self: *Provider, max_completion_tokens: ?i64, reasoning_effort: ?[]const u8) void {
        self.max_completion_tokens = max_completion_tokens;
        self.reasoning_effort = reasoning_effort;
    }

    pub fn setMaxResponseBytes(self: *Provider, max_response_bytes: ?usize) void {
        self.max_response_bytes = max_response_bytes;
    }

    pub fn setSamplingOptions(
        self: *Provider,
        temperature: ?f32,
        top_p: ?f32,
        top_k: ?i64,
        frequency_penalty: ?f32,
        presence_penalty: ?f32,
    ) void {
        self.temperature = temperature;
        self.top_p = top_p;
        self.top_k = top_k;
        self.frequency_penalty = frequency_penalty;
        self.presence_penalty = presence_penalty;
    }

    pub fn setRequestControl(self: *Provider, timeout_ms: ?u64, cancellation: ?httpx.CancellationToken) void {
        self.request_timeout_ms = timeout_ms;
        self.cancellation = cancellation;
    }

    pub fn embedder(self: *Provider) inference.Embedder {
        return .{
            .ptr = @ptrCast(self),
            .vtable = &embedder_vtable,
        };
    }

    pub fn generator(self: *Provider) inference.Generator {
        return .{
            .ptr = @ptrCast(self),
            .vtable = &generator_vtable,
        };
    }

    fn embedImpl(ptr: *anyopaque, alloc: std.mem.Allocator, model: []const u8, inputs: []const []const u8) anyerror!inference.EmbedResult {
        const self: *Provider = @ptrCast(@alignCast(ptr));

        var input_array = std.json.Array.init(alloc);
        defer input_array.deinit();
        for (inputs) |input| try input_array.append(.{ .string = input });

        const url = try std.fmt.allocPrint(self.allocator, "{s}/embeddings", .{self.base_url});
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringify(self.allocator, openai_api.types.CreateEmbeddingRequest{
            .model = .{ .string = model },
            .input = .{ .array = input_array },
        });
        defer self.allocator.free(json_body);
        var resp = try self.http.post(url, .{
            .follow_redirects = false,
            .attempt_observer = self.attempt_observer,
            .json = json_body,
            .headers = self.authHeaders(),
            .max_response_size = self.max_response_bytes,
            .timeout_ms = self.request_timeout_ms,
            .cancellation = self.cancellation,
        });
        defer resp.deinit();
        if (!resp.ok()) return mapEmbedStatus(resp.status.code);
        const body = resp.body orelse return error.EmptyResponse;
        const EmbeddingResponse = struct {
            data: []const struct {
                embedding: []const f32,
            },
        };
        var parsed = try record_reader.parseFromSlice(EmbeddingResponse, alloc, body, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();

        const data = parsed.value.data;
        const vectors = try alloc.alloc([]const f32, data.len);
        errdefer {
            for (vectors) |v| if (v.len > 0) alloc.free(v);
            alloc.free(vectors);
        }

        var dimension: usize = 0;
        for (data, 0..) |item, i| {
            const embedding = item.embedding;
            if (dimension == 0) dimension = embedding.len;
            vectors[i] = try alloc.dupe(f32, embedding);
        }

        return .{
            .vectors = vectors,
            .dimension = dimension,
            .allocator = alloc,
        };
    }

    /// All Chat Completions providers share the generated upstream request.
    /// Keep vendor extensions outside that schema instead of maintaining a
    /// second encoder for compatible servers.
    fn chatRequestJsonAlloc(self: *const Provider, alloc: std.mem.Allocator, model: []const u8, messages: []const inference.ChatMessage) ![]u8 {
        // Reuse multimodal/tool message adaptation, then let the generated
        // upstream type own provider parameter names and optional-field encoding.
        const envelope = try inference.chatRequestJsonWithOptionsAlloc(alloc, model, messages, .openai_compatible, .{
            .response_format_json = self.response_format_json,
            .logprobs = self.logprobs,
            .tools_json = self.tools_json,
            .tool_choice_json = self.tool_choice_json,
        });
        defer alloc.free(envelope);
        const parsed = try @import("antfly-json").parseValueLossless(alloc, envelope);
        defer parsed.deinit();
        const wire_messages = try alloc.alloc(openai_api.types.ChatCompletionRequestMessage, messages.len);
        defer alloc.free(wire_messages);
        for (messages, parsed.value.object.get("messages").?.array.items, wire_messages) |message, raw, *wire| {
            const obj = raw.object;
            const content = obj.get("content") orelse .null;
            // Construct the generated union directly: its schema discriminator
            // names are not the role strings used by Chat Completions.
            wire.* = switch (message.role) {
                .system => .{ .chat_completion_request_system_message = .{ .role = "system", .content = content } },
                .user => .{ .chat_completion_request_user_message = .{ .role = "user", .content = content } },
                .assistant => .{ .chat_completion_request_assistant_message = .{
                    .role = "assistant",
                    .content = obj.get("content"),
                    .tool_calls = if (obj.get("tool_calls")) |calls| calls.array.items else null,
                } },
                .tool => .{ .chat_completion_request_tool_message = .{
                    .role = "tool",
                    .content = content,
                    .tool_call_id = message.tool_call_id orelse return error.InvalidGeneratorConfig,
                } },
            };
        }
        var request = openai_api.types.CreateChatCompletionRequest{
            .model = .{ .string = model },
            .messages = wire_messages,
            .tools = try inference.chatToolsFromValue(parsed.value.object.get("tools")),
            .tool_choice = parsed.value.object.get("tool_choice"),
            .response_format = parsed.value.object.get("response_format"),
            .logprobs = if (self.logprobs) .{ .value = true } else .absent,
            .top_logprobs = if (self.logprobs) .{ .integer = 20 } else null,
        };
        if (self.max_completion_tokens) |limit| {
            request.max_completion_tokens = .{ .value = limit };
        } else if (self.max_tokens) |limit| request.max_tokens = .{ .value = limit };
        if (self.reasoning_effort) |effort| request.reasoning_effort = .{ .string = effort };
        if (self.temperature) |value| request.temperature = .{ .float = value };
        if (self.top_p) |value| request.top_p = .{ .float = value };
        if (self.frequency_penalty) |value| request.frequency_penalty = .{ .value = value };
        if (self.presence_penalty) |value| request.presence_penalty = .{ .value = value };
        const encoded = try httpx.json.Json.stringify(alloc, request);
        // Some custom OpenAI endpoints accept top_k, which is not in the
        // upstream schema. Preserve that existing opt-in extension.
        if (self.top_k) |value| {
            defer alloc.free(encoded);
            return std.fmt.allocPrint(alloc, "{s},\"top_k\":{d}}}", .{ encoded[0 .. encoded.len - 1], value });
        }
        return encoded;
    }

    fn generateImpl(ptr: *anyopaque, alloc: std.mem.Allocator, model: []const u8, messages: []const inference.ChatMessage) anyerror!inference.GenerateResult {
        const self: *Provider = @ptrCast(@alignCast(ptr));

        const Response = struct {
            usage: std.json.Value = .null,
            choices: []const struct {
                finish_reason: ?[]const u8 = null,
                logprobs: ?std.json.Value = null,
                message: struct {
                    content: ?[]const u8 = null,
                    tool_calls: ?[]const struct {
                        id: ?[]const u8 = null,
                        function: struct {
                            name: []const u8,
                            arguments: []const u8,
                        },
                    } = null,
                },
            },
        };

        const url = try std.fmt.allocPrint(self.allocator, "{s}/chat/completions", .{self.base_url});
        defer self.allocator.free(url);
        const json_body = try self.chatRequestJsonAlloc(self.allocator, model, messages);
        defer self.allocator.free(json_body);
        var resp = try self.http.post(url, .{
            .follow_redirects = false,
            .attempt_observer = self.attempt_observer,
            .json = json_body,
            .headers = self.authHeaders(),
            .max_response_size = self.max_response_bytes,
            .timeout_ms = self.request_timeout_ms,
            .cancellation = self.cancellation,
        });
        defer resp.deinit();
        if (!resp.ok()) return inference.remoteGenerationStatusError(resp.status.code);
        const body = resp.body orelse return error.EmptyResponse;
        var parsed = try record_reader.parseFromSlice(Response, alloc, body, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();

        const choices = parsed.value.choices;
        var synthesized = false;
        if (choices.len > 0) {
            const choice = choices[0];
            // Compatible servers may omit upstream envelope fields, and the
            // generated response represents choices as untyped JSON. Project
            // the fields we consume, including the completion outcome.
            const finish_reason = if (choice.finish_reason) |reason|
                std.meta.stringToEnum(inference.GenerationFinishReason, reason)
            else
                null;
            const content = choice.message.content orelse "";
            const call_count = if (choice.message.tool_calls) |calls| calls.len else 0;
            if (content.len == 0 and call_count == 0 and finish_reason == .length)
                return error.InferenceOutputIncomplete;
            const proof = if (choices[0].logprobs) |evidence| try std.json.Stringify.valueAlloc(alloc, evidence, .{}) else null;
            errdefer if (proof) |value| alloc.free(value);
            var tool_calls = try cloneOpenAIToolCalls(alloc, choices[0].message.tool_calls);
            errdefer freeToolCalls(alloc, tool_calls);
            if (choices[0].message.content) |text| {
                if (tool_calls.len == 0) {
                    tool_calls = try inference.synthesizeForcedToolCallFromContent(alloc, text, self.tools_json, self.tool_choice_json);
                    synthesized = tool_calls.len > 0;
                }
                return .{
                    .content = try alloc.dupe(u8, text),
                    .finish_reason = finish_reason,
                    .tool_calls = tool_calls,
                    .tool_calls_synthesized = synthesized,
                    .token_logprobs_json = proof,
                    .usage = inference.GenerationUsage.fromValue(parsed.value.usage, "prompt_tokens", "completion_tokens", "total_tokens"),
                    .allocator = alloc,
                };
            }
            if (tool_calls.len > 0) {
                return .{
                    .content = try alloc.dupe(u8, ""),
                    .finish_reason = finish_reason,
                    .tool_calls = tool_calls,
                    .tool_calls_synthesized = synthesized,
                    .token_logprobs_json = proof,
                    .usage = inference.GenerationUsage.fromValue(parsed.value.usage, "prompt_tokens", "completion_tokens", "total_tokens"),
                    .allocator = alloc,
                };
            }
        }

        return error.GenerateRequestFailed;
    }

    fn cloneOpenAIToolCalls(alloc: std.mem.Allocator, maybe_calls: anytype) ![]inference.ToolCall {
        const calls = maybe_calls orelse return &.{};
        const out = try alloc.alloc(inference.ToolCall, calls.len);
        errdefer alloc.free(out);
        for (calls, 0..) |call, i| {
            out[i] = .{
                .id = try alloc.dupe(u8, call.id orelse ""),
                .name = try alloc.dupe(u8, call.function.name),
                .arguments = try alloc.dupe(u8, call.function.arguments),
            };
        }
        return out;
    }

    fn freeToolCalls(alloc: std.mem.Allocator, calls: []inference.ToolCall) void {
        for (calls) |*call| call.deinit(alloc);
        if (calls.len > 0) alloc.free(calls);
    }

    fn authHeaders(self: *Provider) ?[]const [2][]const u8 {
        var count: usize = 0;
        if (self.auth_header) |h| {
            self.header_storage[count] = h;
            count += 1;
        }
        if (self.gateway_id) |id| {
            self.header_storage[count] = .{ "cf-aig-gateway-id", id };
            count += 1;
        }
        return if (count > 0) self.header_storage[0..count] else null;
    }

    const embedder_vtable = inference.Embedder.VTable{
        .embed = &embedImpl,
    };
    const generator_vtable = inference.Generator.VTable{
        .generate = &generateImpl,
    };
};

fn mapEmbedStatus(status: u16) anyerror {
    return switch (status) {
        429 => error.EmbedRateLimited,
        408, 502, 503, 504 => error.EmbedTransientFailure,
        else => if (status >= 500 and status <= 599) error.EmbedTransientFailure else error.EmbedRequestFailed,
    };
}

test "openai provider compiles" {
    _ = Provider;
}

test "openai embed round trip and non-200 response" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var ts = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/ok/embeddings", .respond = .{
            .body =
            \\{"data":[{"embedding":[1.0,2.0,3.0],"index":0}],"model":"text-embedding-3-small","usage":{"prompt_tokens":1,"total_tokens":1}}
            ,
        } },
        .{ .method = .POST, .path = "/err/embeddings", .respond = .{
            .status = 401,
            .body = "{\"error\":\"unauthorized\"}",
        } },
    });
    defer ts.deinit();

    const ok_base = try std.fmt.allocPrint(alloc, "{s}/ok", .{ts.baseUrl()});
    defer alloc.free(ok_base);
    const err_base = try std.fmt.allocPrint(alloc, "{s}/err", .{ts.baseUrl()});
    defer alloc.free(err_base);

    var state: struct {
        ok: bool = false,
        dim: usize = 0,
        vec_count: usize = 0,
        first_vec: ?[]const f32 = null,
        err: anyerror = error.None,
    } = .{};

    const Fiber = struct {
        fn run(a: std.mem.Allocator, test_io: std.Io, base: []const u8, ok_out: *bool, dim_out: *usize, count_out: *usize, vec_out: *?[]const f32) std.Io.Cancelable!void {
            var client = httpx.Client.initWithConfig(a, test_io, .{ .keep_alive = false });
            defer client.deinit();

            var provider = Provider.init(a, &client, base);
            defer provider.deinit();

            var emb = provider.embedder();
            var result = emb.embed(a, "text-embedding-3-small", &.{"hello"}) catch return;
            defer result.deinit();

            ok_out.* = true;
            dim_out.* = result.dimension;
            count_out.* = result.vectors.len;
            if (result.vectors.len > 0) {
                vec_out.* = a.dupe(f32, result.vectors[0]) catch null;
            }
        }

        fn runErr(a: std.mem.Allocator, test_io: std.Io, base: []const u8, err_out: *anyerror) std.Io.Cancelable!void {
            var client = httpx.Client.initWithConfig(a, test_io, .{ .keep_alive = false });
            defer client.deinit();

            var provider = Provider.init(a, &client, base);
            defer provider.deinit();
            provider.setApiKey("secret") catch |e| {
                err_out.* = e;
                return;
            };

            var emb = provider.embedder();
            _ = emb.embed(a, "text-embedding-3-small", &.{"hello"}) catch |e| {
                err_out.* = e;
                return;
            };
            err_out.* = error.TestUnexpectedResult;
        }
    };

    var group = std.Io.Group.init;
    group.concurrent(io, Fiber.run, .{ alloc, io, ok_base, &state.ok, &state.dim, &state.vec_count, &state.first_vec }) catch return;
    group.concurrent(io, Fiber.runErr, .{ alloc, io, err_base, &state.err }) catch return;

    try ts.handleOne();
    try ts.handleOne();
    group.await(io) catch {};

    defer if (state.first_vec) |v| alloc.free(v);

    try std.testing.expect(state.ok);
    try std.testing.expectEqual(@as(usize, 3), state.dim);
    try std.testing.expectEqual(@as(usize, 1), state.vec_count);
    const vec = state.first_vec orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(f32, 1.0), vec[0]);
    try std.testing.expectEqual(@as(f32, 2.0), vec[1]);
    try std.testing.expectEqual(@as(f32, 3.0), vec[2]);

    try std.testing.expectEqual(error.EmbedRequestFailed, state.err);
}

test "openai generate round trip and empty choices failure" {
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();

    var ts = try httpx.TestServer.start(alloc, io, &.{
        .{ .method = .POST, .path = "/ok/chat/completions", .respond = .{
            .body =
            \\{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"gpt-4","choices":[{"index":0,"message":{"role":"assistant","content":"Hello there!"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}
            ,
        } },
        .{ .method = .POST, .path = "/empty/chat/completions", .respond = .{
            .body = "{\"choices\":[]}",
        } },
    });
    defer ts.deinit();

    const ok_base = try std.fmt.allocPrint(alloc, "{s}/ok", .{ts.baseUrl()});
    defer alloc.free(ok_base);
    const empty_base = try std.fmt.allocPrint(alloc, "{s}/empty", .{ts.baseUrl()});
    defer alloc.free(empty_base);

    var state: struct {
        err: anyerror = error.None,
        ok: bool = false,
        content: ?[]const u8 = null,
    } = .{};

    const Fiber = struct {
        fn runOk(a: std.mem.Allocator, test_io: std.Io, base: []const u8, ok_out: *bool, content_out: *?[]const u8) std.Io.Cancelable!void {
            var client = httpx.Client.initWithConfig(a, test_io, .{ .keep_alive = false });
            defer client.deinit();

            var provider = Provider.init(a, &client, base);
            defer provider.deinit();

            var gen = provider.generator();
            var result = gen.generate(a, "gpt-4", &.{.{ .role = .user, .content = .{ .text = "Hi" } }}) catch return;
            defer result.deinit();

            ok_out.* = true;
            content_out.* = a.dupe(u8, result.content) catch null;
        }

        fn runErr(a: std.mem.Allocator, test_io: std.Io, base: []const u8, err_out: *anyerror) std.Io.Cancelable!void {
            var client = httpx.Client.initWithConfig(a, test_io, .{ .keep_alive = false });
            defer client.deinit();

            var provider = Provider.init(a, &client, base);
            defer provider.deinit();

            var gen = provider.generator();
            _ = gen.generate(a, "gpt-4", &.{.{ .role = .user, .content = .{ .text = "Hi" } }}) catch |e| {
                err_out.* = e;
                return;
            };
            err_out.* = error.TestUnexpectedResult;
        }
    };

    var group = std.Io.Group.init;
    group.concurrent(io, Fiber.runOk, .{ alloc, io, ok_base, &state.ok, &state.content }) catch return;
    try ts.handleOne();
    group.await(io) catch {};

    defer if (state.content) |c| alloc.free(c);

    try std.testing.expect(state.ok);
    try std.testing.expectEqualStrings("Hello there!", state.content orelse "NO CONTENT");

    group = std.Io.Group.init;
    group.concurrent(io, Fiber.runErr, .{ alloc, io, empty_base, &state.err }) catch return;

    try ts.handleOne();
    group.await(io) catch {};

    try std.testing.expectEqual(error.GenerateRequestFailed, state.err);
}

test "openai compatible generation preserves finish reasons and rejects empty truncation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Case = struct {
        choice: []const u8,
        reason: ?inference.GenerationFinishReason = null,
        content: []const u8 = "",
        calls: usize = 0,
        failure: ?anyerror = null,
    };
    const cases = [_]Case{
        .{ .choice = "{\"message\":{\"content\":\"\",\"reasoning\":\"thinking\"},\"finish_reason\":\"length\"}", .failure = error.InferenceOutputIncomplete },
        .{ .choice = "{\"message\":{\"content\":null,\"reasoning_content\":\"thinking\"},\"finish_reason\":\"length\"}", .failure = error.InferenceOutputIncomplete },
        .{ .choice = "{\"message\":{\"tool_calls\":[]},\"finish_reason\":\"length\"}", .failure = error.InferenceOutputIncomplete },
        .{ .choice = "{\"message\":{\"content\":\"partial\"},\"finish_reason\":\"length\"}", .reason = .length, .content = "partial" },
        .{ .choice = "{\"message\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}", .reason = .stop, .content = "ok" },
        .{ .choice = "{\"message\":{\"content\":\"\"},\"finish_reason\":\"content_filter\"}", .reason = .content_filter },
        .{ .choice = "{\"message\":{\"content\":\"legacy\"}}", .content = "legacy" },
        .{ .choice = "{\"message\":{\"content\":null,\"tool_calls\":[{\"id\":\"call-1\",\"function\":{\"name\":\"search\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}", .reason = .tool_calls, .calls = 1 },
        .{ .choice = "{\"message\":{\"content\":\"\",\"tool_calls\":[{\"id\":\"call-1\",\"function\":{\"name\":\"search\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"length\"}", .reason = .length, .calls = 1 },
    };
    const Run = struct {
        fn serve(server: *httpx.TestServer, failure: *?anyerror) void {
            server.handleOne() catch |err| {
                failure.* = err;
            };
        }
    };
    for (cases) |case| {
        const body = try std.fmt.allocPrint(a, "{{\"choices\":[{s}],\"usage\":{{\"prompt_tokens\":2,\"completion_tokens\":256,\"total_tokens\":258}}}}", .{case.choice});
        defer a.free(body);
        var server = try httpx.TestServer.start(a, io, &.{.{ .method = .POST, .path = "/chat/completions", .respond = .{ .body = body } }});
        defer server.deinit();
        var failure: ?anyerror = null;
        var group = std.Io.Group.init;
        defer group.cancel(io);
        try group.concurrent(io, Run.serve, .{ &server, &failure });
        var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
        defer client.deinit();
        var provider = Provider.init(a, &client, server.baseUrl());
        defer provider.deinit();
        const result = provider.generator().generate(a, "thinking-model", &.{.{ .role = .user, .content = .{ .text = "Hi" } }});
        if (case.failure) |err| {
            try std.testing.expectError(err, result);
        } else {
            var generated = try result;
            defer generated.deinit();
            try std.testing.expectEqual(case.reason, generated.finish_reason);
            try std.testing.expectEqualStrings(case.content, generated.content);
            try std.testing.expectEqual(case.calls, generated.tool_calls.len);
            try std.testing.expectEqual(@as(u64, 256), generated.usage.?.output_tokens);
        }
        try group.await(io);
        if (failure) |err| return err;
    }
}

test "openai generated request omits null tools and rejects invalid tool shapes" {
    const a = std.testing.allocator;
    var provider = Provider{ .allocator = a, .http = undefined, .base_url = "http://localhost/v1", .tools_json = "null" };
    const body = try provider.chatRequestJsonAlloc(a, "m", &.{});
    defer a.free(body);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, body, .{});
    defer parsed.deinit();
    try std.testing.expect(!parsed.value.object.contains("tools"));
    provider.tools_json = "{}";
    try std.testing.expectError(error.InvalidGeneratorToolConfig, provider.chatRequestJsonAlloc(a, "m", &.{}));
}

test "generating backend OpenAI preserves numeric literals in tools and response schemas" {
    const a = std.testing.allocator;
    const provider = Provider{
        .allocator = a,
        .http = undefined,
        .base_url = "https://api.openai.com/v1",
        .tools_json = "[{\"type\":\"function\",\"function\":{\"name\":\"antfly_output\",\"parameters\":{\"type\":\"number\",\"const\":1.0000000000000001}}}]",
        .response_format_json = "{\"type\":\"json_schema\",\"json_schema\":{\"name\":\"test\",\"schema\":{\"type\":\"number\",\"minimum\":1e-400}}}",
    };
    const body = try provider.chatRequestJsonAlloc(a, "model", &.{});
    defer a.free(body);
    try std.testing.expect(std.mem.indexOf(u8, body, "1.0000000000000001") != null);
    try std.testing.expect(std.mem.indexOf(u8, body, "1e-400") != null);
}
