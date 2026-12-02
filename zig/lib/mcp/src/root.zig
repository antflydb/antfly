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
const json = @import("antfly-json");

pub const testing = @import("testing.zig");

test {
    _ = testing;
}

pub const skills = @import("skills.zig");
pub const tasks = @import("tasks.zig");
pub const request_state = @import("request_state.zig");

test {
    _ = skills;
    _ = tasks;
    _ = request_state;
}

/// Legacy handshake revision answered by `initialize`.
pub const protocol_version = "2025-06-18";
/// Stateless revision: no handshake, version and client capabilities ride in
/// every request's `params._meta`.
pub const modern_protocol_version = "2026-07-28";
pub const modern_protocol_versions = [_][]const u8{modern_protocol_version};
/// Every revision this server answers, newest first.
pub const supported_protocol_versions = [_][]const u8{ modern_protocol_version, protocol_version };
pub const session_id_header = "Mcp-Session-Id";
pub const protocol_version_header = "Mcp-Protocol-Version";
pub const method_header = "Mcp-Method";
pub const name_header = "Mcp-Name";
pub const last_event_id_header = "Last-Event-ID";

pub const meta_protocol_version = "io.modelcontextprotocol/protocolVersion";
pub const meta_client_capabilities = "io.modelcontextprotocol/clientCapabilities";
pub const meta_client_info = "io.modelcontextprotocol/clientInfo";
pub const meta_server_info = "io.modelcontextprotocol/serverInfo";

pub const error_header_mismatch: i64 = -32020;
pub const error_missing_client_capability: i64 = -32021;
pub const error_unsupported_protocol_version: i64 = -32022;

pub const Implementation = struct {
    name: []const u8 = "antfly",
    version: []const u8 = "0.0.0",
};

pub const CacheScope = enum { public, private };

/// What the client declared for this request. Legacy (handshake) requests
/// declare nothing here: their capabilities were negotiated by `initialize`,
/// which this server does not rely on.
pub const ClientCapabilities = struct {
    elicitation_form: bool = false,
    elicitation_url: bool = false,
    sampling: bool = false,
    tasks: bool = false,
};

pub const RequestEra = enum { legacy, modern };

pub const CallContext = struct {
    era: RequestEra = .legacy,
    client: ClientCapabilities = .{},
    tool_name: []const u8 = "",
    /// `params.inputResponses` on an MRTR retry, keyed like the
    /// `inputRequests` the previous response carried.
    input_responses: ?std.json.Value = null,
    /// `params.requestState` echoed verbatim from the previous response.
    request_state: ?[]const u8 = null,

    pub fn inputResponse(self: CallContext, key: []const u8) ?std.json.Value {
        const responses = self.input_responses orelse return null;
        if (responses != .object) return null;
        return responses.object.get(key);
    }

    pub fn canElicitForm(self: CallContext) bool {
        return self.era == .modern and self.client.elicitation_form;
    }

    pub fn canCreateTasks(self: CallContext) bool {
        return self.era == .modern and self.client.tasks;
    }
};

pub const CallToolResult = struct {
    is_error: bool = false,
    text: []const u8 = "",
    structured: ?std.json.Value = null,
};

/// Build a compatibility-safe JSON tool result. MCP clients are allowed to
/// consume either TextContent or structuredContent, so useful JSON must be
/// complete in both representations.
pub fn jsonToolResultAlloc(alloc: std.mem.Allocator, value: std.json.Value) !CallToolResult {
    return .{
        .text = try stringifyValue(alloc, value),
        .structured = value,
    };
}

/// `InputRequiredResult`: the server needs client input before it can
/// finish. The client retries the same request with `inputResponses` and the
/// echoed `requestState`.
pub const InputRequired = struct {
    /// Object keyed by server-chosen ids; values are `{method, params}`.
    input_requests: ?std.json.Value = null,
    request_state: ?[]const u8 = null,
};

pub const ToolOutcome = union(enum) {
    requires_tasks: []const u8,
    complete: CallToolResult,
    input_required: InputRequired,
    task: tasks.Task,
};

pub const ToolHandler = struct {
    ptr: *anyopaque,
    call_fn: *const fn (*anyopaque, std.mem.Allocator, std.json.Value) anyerror!CallToolResult = requiresContext,
    /// Optional context-aware entry point. When set it is used for every call
    /// and may answer with input requests or a task.
    call_with_context_fn: ?*const fn (*anyopaque, std.mem.Allocator, std.json.Value, CallContext) anyerror!ToolOutcome = null,

    pub fn call(self: ToolHandler, alloc: std.mem.Allocator, args: std.json.Value) !CallToolResult {
        return try self.call_fn(self.ptr, alloc, args);
    }

    pub fn invoke(self: ToolHandler, alloc: std.mem.Allocator, args: std.json.Value, context: CallContext) !ToolOutcome {
        if (self.call_with_context_fn) |call_with_context| return try call_with_context(self.ptr, alloc, args, context);
        return .{ .complete = try self.call_fn(self.ptr, alloc, args) };
    }

    fn requiresContext(_: *anyopaque, _: std.mem.Allocator, _: std.json.Value) anyerror!CallToolResult {
        return error.ToolRequiresContext;
    }
};

pub const Tool = struct {
    name: []const u8,
    description: []const u8,
    input_schema_json: []const u8 = "{\"type\":\"object\"}",
    handler: ToolHandler,
};

/// Durable task lookups for the tasks extension. The provider authorizes
/// every call: a task that belongs to another principal is reported as
/// unknown so task ids do not disclose existence.
pub const TaskProvider = struct {
    ptr: *anyopaque,
    get_fn: *const fn (*anyopaque, std.mem.Allocator, []const u8) anyerror!?tasks.Task,
    /// Returns false for an unknown task. Unknown or already satisfied
    /// response keys are ignored by contract.
    update_fn: *const fn (*anyopaque, std.mem.Allocator, []const u8, std.json.Value) anyerror!bool,
    /// Cooperative: returns false for an unknown task, true once recorded.
    cancel_fn: *const fn (*anyopaque, std.mem.Allocator, []const u8) anyerror!bool,
};

pub const elicitation = struct {
    pub const Action = enum { accept, decline, cancel };

    pub const Response = struct {
        action: Action,
        content: ?std.json.Value = null,
    };

    /// A form-mode `elicitation/create` input request. `requested_schema_json`
    /// must be a flat object schema of primitive properties. Never use form
    /// mode for passwords, API keys, tokens or payment details.
    pub fn formRequest(alloc: std.mem.Allocator, message: []const u8, requested_schema_json: []const u8) !std.json.Value {
        var params = std.json.ObjectMap.empty;
        try params.put(alloc, "mode", .{ .string = "form" });
        try params.put(alloc, "message", .{ .string = message });
        try params.put(alloc, "requestedSchema", try std.json.parseFromSliceLeaky(std.json.Value, alloc, requested_schema_json, .{}));
        var request = std.json.ObjectMap.empty;
        try request.put(alloc, "method", .{ .string = "elicitation/create" });
        try request.put(alloc, "params", .{ .object = params });
        return .{ .object = request };
    }

    pub fn parseResponse(value: std.json.Value) ?Response {
        if (value != .object) return null;
        const action_value = value.object.get("action") orelse return null;
        if (action_value != .string) return null;
        const action = std.meta.stringToEnum(Action, action_value.string) orelse return null;
        const content = value.object.get("content");
        if (content) |object| if (object != .object) return null;
        return .{ .action = action, .content = content };
    }

    /// The string a form `accept` returned for `field`, if any.
    pub fn acceptedString(response: Response, field: []const u8) ?[]const u8 {
        if (response.action != .accept) return null;
        const content = response.content orelse return null;
        const value = content.object.get(field) orelse return null;
        return if (value == .string) value.string else null;
    }
};

pub const HttpResult = struct {
    status: u16,
    content_type: []const u8,
    headers: []const HttpHeader = &.{},
    body: []u8,

    pub fn deinit(self: *HttpResult, alloc: std.mem.Allocator) void {
        if (self.headers.len > 0) {
            for (self.headers) |header| {
                if (header.owns_value) alloc.free(@constCast(header.value));
            }
            alloc.free(self.headers);
        }
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const HttpHeader = struct {
    name: []const u8,
    value: []const u8,
    owns_value: bool = false,
};

pub const SessionStore = struct {
    ptr: *anyopaque,
    create_fn: *const fn (*anyopaque, std.mem.Allocator) anyerror![]u8,
    exists_fn: *const fn (*anyopaque, []const u8) bool,
    close_fn: *const fn (*anyopaque, []const u8) bool,
    next_event_id_fn: *const fn (*anyopaque, []const u8, ?[]const u8) anyerror!?u64,

    pub fn create(self: SessionStore, alloc: std.mem.Allocator) ![]u8 {
        return try self.create_fn(self.ptr, alloc);
    }

    pub fn exists(self: SessionStore, session_id: []const u8) bool {
        return self.exists_fn(self.ptr, session_id);
    }

    pub fn close(self: SessionStore, session_id: []const u8) bool {
        return self.close_fn(self.ptr, session_id);
    }

    pub fn nextEventId(self: SessionStore, session_id: []const u8, last_event_id: ?[]const u8) !?u64 {
        return try self.next_event_id_fn(self.ptr, session_id, last_event_id);
    }
};

pub const InMemorySessionStore = struct {
    pub const Options = struct {
        max_sessions: usize = 1024,
        idle_ttl_ns: u64 = std.time.ns_per_hour,
        cleanup_interval_ns: u64 = std.time.ns_per_min,
        now_ns_fn: ?*const fn () u64 = null,
    };

    const SessionState = struct {
        next_event_id: u64 = 1,
        last_activity_ns: u64,
    };

    alloc: ?std.mem.Allocator = null,
    io: ?std.Io = null,
    options: Options = .{},
    mutex: std.Io.Mutex = .init,
    sessions: std.StringHashMapUnmanaged(SessionState) = .empty,
    next_cleanup_ns: u64 = 0,

    pub fn init(alloc: std.mem.Allocator) InMemorySessionStore {
        return .{
            .alloc = alloc,
            .io = std.Io.Threaded.global_single_threaded.io(),
        };
    }

    pub fn initWithOptions(alloc: std.mem.Allocator, io: std.Io, options: Options) InMemorySessionStore {
        return .{ .alloc = alloc, .io = io, .options = options };
    }

    pub fn deinit(self: *InMemorySessionStore, alloc: std.mem.Allocator) void {
        const store_alloc = self.alloc orelse alloc;
        const io = self.io orelse std.Io.Threaded.global_single_threaded.io();
        self.mutex.lockUncancelable(io);
        var iter = self.sessions.keyIterator();
        while (iter.next()) |key| store_alloc.free(key.*);
        self.sessions.deinit(store_alloc);
        self.mutex.unlock(io);
        self.* = undefined;
    }

    pub fn iface(self: *InMemorySessionStore) SessionStore {
        return .{
            .ptr = self,
            .create_fn = create,
            .exists_fn = exists,
            .close_fn = close,
            .next_event_id_fn = nextEventId,
        };
    }

    fn create(ptr: *anyopaque, response_alloc: std.mem.Allocator) ![]u8 {
        const self: *InMemorySessionStore = @ptrCast(@alignCast(ptr));
        const store_alloc = self.alloc orelse return error.MissingAllocator;
        const io = self.io orelse return error.MissingSecureRandomSource;

        for (0..8) |_| {
            var entropy: [16]u8 = undefined;
            try io.randomSecure(&entropy);
            const encoded = std.fmt.bytesToHex(entropy, .lower);
            const response_id = try std.fmt.allocPrint(response_alloc, "mcp-session-{s}", .{&encoded});
            errdefer response_alloc.free(response_id);
            const stored_id = try store_alloc.dupe(u8, response_id);
            errdefer store_alloc.free(stored_id);

            const now_ns = self.nowNs();
            self.mutex.lockUncancelable(io);
            self.cleanupExpiredLocked(store_alloc, now_ns, false);
            if (self.sessions.count() >= self.options.max_sessions) {
                self.cleanupExpiredLocked(store_alloc, now_ns, true);
            }
            if (self.sessions.count() >= self.options.max_sessions) {
                self.mutex.unlock(io);
                return error.McpSessionCapacityExceeded;
            }
            if (self.sessions.contains(stored_id)) {
                self.mutex.unlock(io);
                store_alloc.free(stored_id);
                response_alloc.free(response_id);
                continue;
            }
            self.sessions.put(store_alloc, stored_id, .{ .last_activity_ns = now_ns }) catch |err| {
                self.mutex.unlock(io);
                return err;
            };
            self.mutex.unlock(io);
            return response_id;
        }
        return error.McpSessionIdCollision;
    }

    fn exists(ptr: *anyopaque, session_id: []const u8) bool {
        const self: *InMemorySessionStore = @ptrCast(@alignCast(ptr));
        const alloc = self.alloc orelse return false;
        const io = self.io orelse return false;
        const now_ns = self.nowNs();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.cleanupExpiredLocked(alloc, now_ns, false);
        const state = self.sessions.getPtr(session_id) orelse return false;
        if (self.isExpired(state.*, now_ns)) {
            _ = self.removeLocked(alloc, session_id);
            return false;
        }
        state.last_activity_ns = now_ns;
        return true;
    }

    fn close(ptr: *anyopaque, session_id: []const u8) bool {
        const self: *InMemorySessionStore = @ptrCast(@alignCast(ptr));
        const alloc = self.alloc orelse return false;
        const io = self.io orelse return false;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.removeLocked(alloc, session_id);
    }

    fn nextEventId(ptr: *anyopaque, session_id: []const u8, last_event_id: ?[]const u8) !?u64 {
        const self: *InMemorySessionStore = @ptrCast(@alignCast(ptr));
        const alloc = self.alloc orelse return error.MissingAllocator;
        const io = self.io orelse return error.MissingSecureRandomSource;
        const now_ns = self.nowNs();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.cleanupExpiredLocked(alloc, now_ns, false);
        const entry = self.sessions.getEntry(session_id) orelse return null;
        if (self.isExpired(entry.value_ptr.*, now_ns)) {
            _ = self.removeLocked(alloc, session_id);
            return null;
        }
        if (last_event_id) |raw| {
            const seen = std.fmt.parseUnsigned(u64, raw, 10) catch return error.InvalidLastEventId;
            if (seen == std.math.maxInt(u64)) return error.McpEventIdExhausted;
            if (entry.value_ptr.next_event_id <= seen) entry.value_ptr.next_event_id = seen + 1;
        }
        if (entry.value_ptr.next_event_id == std.math.maxInt(u64)) return error.McpEventIdExhausted;
        const event_id = entry.value_ptr.next_event_id;
        entry.value_ptr.next_event_id += 1;
        entry.value_ptr.last_activity_ns = now_ns;
        return event_id;
    }

    fn nowNs(self: *const InMemorySessionStore) u64 {
        if (self.options.now_ns_fn) |now_ns_fn| return now_ns_fn();
        const io = self.io orelse return 0;
        return @intCast(std.Io.Timestamp.now(io, .awake).toNanoseconds());
    }

    fn cleanupExpiredLocked(self: *InMemorySessionStore, alloc: std.mem.Allocator, now_ns: u64, force: bool) void {
        if (self.options.idle_ttl_ns == 0) return;
        if (!force and self.next_cleanup_ns != 0 and now_ns < self.next_cleanup_ns) return;
        self.next_cleanup_ns = now_ns +| @min(
            self.options.cleanup_interval_ns,
            self.options.idle_ttl_ns,
        );
        var iter = self.sessions.iterator();
        while (iter.next()) |entry| {
            if (!self.isExpired(entry.value_ptr.*, now_ns)) continue;
            alloc.free(@constCast(entry.key_ptr.*));
            self.sessions.removeByPtr(entry.key_ptr);
        }
    }

    fn isExpired(self: *const InMemorySessionStore, state: SessionState, now_ns: u64) bool {
        return self.options.idle_ttl_ns != 0 and
            now_ns >= state.last_activity_ns and
            now_ns - state.last_activity_ns >= self.options.idle_ttl_ns;
    }

    fn removeLocked(self: *InMemorySessionStore, alloc: std.mem.Allocator, session_id: []const u8) bool {
        const removed = self.sessions.fetchRemove(session_id) orelse return false;
        alloc.free(removed.key);
        return true;
    }
};

/// Inbound transport metadata for one streamable HTTP POST.
pub const HttpRequestInfo = struct {
    session_id: ?[]const u8 = null,
    /// `MCP-Protocol-Version`; required on every 2026-07-28 POST and must
    /// match `params._meta`.
    protocol_version: ?[]const u8 = null,
    method: ?[]const u8 = null,
    name: ?[]const u8 = null,
};

const Dispatch = struct {
    response: ?std.json.Value,
    http_status: u16 = 200,
};

const Envelope = struct {
    era: RequestEra,
    version: ?[]const u8 = null,
    client: ClientCapabilities = .{},
};

const EnvelopeError = struct {
    code: i64,
    message: []const u8,
    data: ?std.json.Value = null,
};

const skills_page_size = 50;
const resources_page_size = 100;

pub const Server = struct {
    implementation: Implementation = .{},
    /// Optional `server/discover` and `initialize` instructions.
    instructions: ?[]const u8 = null,
    tools: std.ArrayListUnmanaged(Tool) = .empty,
    skills: std.ArrayListUnmanaged(skills.PreparedSkill) = .empty,
    session_store: ?SessionStore = null,
    task_provider: ?TaskProvider = null,
    /// Freshness hints for cacheable results. Results that depend on the
    /// caller's grants must stay `private`.
    cache_scope: CacheScope = .private,
    cache_ttl_ms: u64 = 60_000,
    /// Maximum serialized `tools/call` result size. Zero disables the guard.
    /// This includes both TextContent and structuredContent when both are present.
    /// Completed task results returned by `tasks/get` obey the same budget.
    max_tool_result_bytes: usize = 0,
    tool_result_too_large_text: []const u8 = "Tool result exceeds the configured MCP response budget. Reduce the result limit or requested fields and retry.",

    /// Per-request hosts can defer skill rendering and hashing until discovery.
    skill_loader: ?struct { ptr: *anyopaque, load: *const fn (*anyopaque, *Server) anyerror!void } = null,

    pub fn deinit(self: *Server, alloc: std.mem.Allocator) void {
        self.tools.deinit(alloc);
        for (self.skills.items) |*prepared| prepared.deinit(alloc);
        self.skills.deinit(alloc);
    }

    pub fn addTool(self: *Server, alloc: std.mem.Allocator, tool: Tool) !void {
        try self.tools.append(alloc, tool);
    }

    /// Register a skill. The skill's strings are borrowed and must outlive
    /// the server; rendered SKILL.md bytes and digests are owned by it.
    pub fn addSkill(self: *Server, alloc: std.mem.Allocator, skill: skills.Skill) !void {
        for (self.skills.items) |existing| {
            if (std.mem.eql(u8, existing.skill.path, skill.path)) return error.DuplicateSkill;
        }
        var prepared = try skills.prepare(alloc, skill);
        errdefer prepared.deinit(alloc);
        try self.skills.append(alloc, prepared);
    }

    pub fn handleStreamableHttpPost(self: *Server, alloc: std.mem.Allocator, body: []const u8) !HttpResult {
        return try self.handleStreamableHttpPostRequest(alloc, body, .{});
    }

    pub fn handleStreamableHttpPostWithSession(self: *Server, alloc: std.mem.Allocator, body: []const u8, session_id: ?[]const u8) !HttpResult {
        return try self.handleStreamableHttpPostRequest(alloc, body, .{ .session_id = session_id });
    }

    pub fn handleStreamableHttpPostRequest(self: *Server, alloc: std.mem.Allocator, body: []const u8, info: HttpRequestInfo) !HttpResult {
        var arena_impl = std.heap.ArenaAllocator.init(alloc);
        defer arena_impl.deinit();
        const temp_alloc = arena_impl.allocator();

        const request = json.parseValueLosslessLeaky(temp_alloc, body) catch {
            return .{
                .status = 200,
                .content_type = "application/json",
                .body = try stringifyValue(alloc, try errorResponse(temp_alloc, .null, -32700, "parse error")),
            };
        };
        const method = if (request == .object) stringField(request.object, "method") else null;
        const modern = request == .object and modernVersionField(request.object) != null;

        if (!modern and std.mem.eql(u8, info.protocol_version orelse "", modern_protocol_version)) {
            return httpJsonError(alloc, temp_alloc, 400, if (request == .object) idField(request.object) else .null, error_header_mismatch, "missing protocol version in params._meta");
        }
        if (modern) {
            // Stateless revision: sessions are gone, but transport headers
            // must agree with the body so intermediaries can route on them.
            const root = request.object;
            const id = idField(root);
            const meta_version = modernVersionField(root).?;
            const header_version = info.protocol_version orelse
                return try httpJsonError(alloc, temp_alloc, 400, id, error_header_mismatch, "missing MCP-Protocol-Version header");
            if (!std.mem.eql(u8, header_version, meta_version))
                return try httpJsonError(alloc, temp_alloc, 400, id, error_header_mismatch, "MCP-Protocol-Version header does not match params._meta");
            if (method == null or info.method == null or !std.mem.eql(u8, info.method.?, method.?))
                return httpJsonError(alloc, temp_alloc, 400, id, error_header_mismatch, "missing or mismatched Mcp-Method header");
            const field: ?[]const u8 = if (std.mem.eql(u8, method.?, "resources/read")) "uri" else if (std.mem.eql(u8, method.?, "tools/call") or std.mem.eql(u8, method.?, "prompts/get")) "name" else null;
            if (field) |key| {
                const value = stringField(root.get("params").?.object, key);
                if (value == null or info.name == null or !try headerNameMatches(temp_alloc, info.name.?, value.?))
                    return httpJsonError(alloc, temp_alloc, 400, id, error_header_mismatch, "missing or mismatched Mcp-Name header");
            } else if (info.name != null) return httpJsonError(alloc, temp_alloc, 400, id, error_header_mismatch, "unexpected Mcp-Name header");
        } else if (self.session_store) |store| {
            if (method) |name| {
                if (!std.mem.eql(u8, name, "initialize")) {
                    const id = info.session_id orelse return .{
                        .status = 400,
                        .content_type = "text/plain",
                        .body = try alloc.dupe(u8, "missing MCP session"),
                    };
                    if (!store.exists(id)) {
                        return .{
                            .status = 404,
                            .content_type = "text/plain",
                            .body = try alloc.dupe(u8, "unknown MCP session"),
                        };
                    }
                }
            }
        }

        const dispatched = try self.dispatch(temp_alloc, request);
        if (dispatched.response) |response| {
            const response_body = try stringifyValue(alloc, response);
            errdefer alloc.free(response_body);
            const headers = if (modern)
                &.{}
            else if (try self.sessionHeadersForMethod(alloc, method)) |session_headers|
                session_headers
            else
                &.{};
            return .{
                .status = if (modern and response.object.get("error") != null and
                    response.object.get("error").?.object.get("code").?.integer == error_missing_client_capability) 400 else dispatched.http_status,
                .content_type = "application/json",
                .headers = headers,
                .body = response_body,
            };
        }
        return .{
            .status = 202,
            .content_type = "text/plain",
            .body = try alloc.dupe(u8, ""),
        };
    }

    pub fn handleStreamableHttpGet(self: *Server, alloc: std.mem.Allocator, endpoint: []const u8) !HttpResult {
        return try self.handleStreamableHttpGetWithSession(alloc, endpoint, null, null);
    }

    pub fn handleStreamableHttpGetWithSession(self: *Server, alloc: std.mem.Allocator, endpoint: []const u8, session_id: ?[]const u8, last_event_id: ?[]const u8) !HttpResult {
        const event_id = if (self.session_store) |store| blk: {
            const id = session_id orelse return .{
                .status = 400,
                .content_type = "text/plain",
                .body = try alloc.dupe(u8, "missing MCP session"),
            };
            break :blk (try store.nextEventId(id, last_event_id)) orelse return .{
                .status = 404,
                .content_type = "text/plain",
                .body = try alloc.dupe(u8, "unknown MCP session"),
            };
        } else null;
        const body = if (event_id) |id|
            try std.fmt.allocPrint(alloc, "id: {d}\nevent: endpoint\ndata: {s}\n\n", .{ id, endpoint })
        else
            try std.fmt.allocPrint(alloc, "event: endpoint\ndata: {s}\n\n", .{endpoint});
        return .{
            .status = 200,
            .content_type = "text/event-stream",
            .body = body,
        };
    }

    pub fn handleStreamableHttpDelete(self: *Server, alloc: std.mem.Allocator, session_id: ?[]const u8) !HttpResult {
        const store = self.session_store orelse return .{
            .status = 404,
            .content_type = "text/plain",
            .body = try alloc.dupe(u8, "session storage not configured"),
        };
        const id = session_id orelse return .{
            .status = 400,
            .content_type = "text/plain",
            .body = try alloc.dupe(u8, "missing MCP session"),
        };
        const closed = store.close(id);
        if (!closed) {
            return .{
                .status = 404,
                .content_type = "text/plain",
                .body = try alloc.dupe(u8, "unknown MCP session"),
            };
        }
        return .{
            .status = 202,
            .content_type = "text/plain",
            .body = try alloc.dupe(u8, ""),
        };
    }

    pub fn handleStdioLine(self: *Server, alloc: std.mem.Allocator, line: []const u8) !?[]u8 {
        const trimmed = std.mem.trim(u8, line, "\r\n");
        const response = (try self.handleJsonRpc(alloc, trimmed)) orelse return null;
        errdefer alloc.free(response);
        const framed = try std.fmt.allocPrint(alloc, "{s}\n", .{response});
        alloc.free(response);
        return framed;
    }

    pub fn handleJsonRpc(self: *Server, alloc: std.mem.Allocator, body: []const u8) !?[]u8 {
        var arena_impl = std.heap.ArenaAllocator.init(alloc);
        defer arena_impl.deinit();
        const temp_alloc = arena_impl.allocator();

        const request = json.parseValueLosslessLeaky(temp_alloc, body) catch {
            return try stringifyValue(alloc, try errorResponse(temp_alloc, .null, -32700, "parse error"));
        };
        const response = (try self.dispatch(temp_alloc, request)).response orelse return null;
        return try stringifyValue(alloc, response);
    }

    fn dispatch(self: *Server, alloc: std.mem.Allocator, request: std.json.Value) !Dispatch {
        if (request != .object) {
            return .{ .response = try errorResponse(alloc, .null, -32600, "invalid request") };
        }

        const root = request.object;
        const method = stringField(root, "method") orelse {
            return .{ .response = try errorResponse(alloc, idField(root), -32600, "invalid request") };
        };
        const id = idField(root);
        const params = root.get("params") orelse .null;

        if (std.mem.eql(u8, method, "notifications/initialized")) return .{ .response = null };
        if (std.mem.startsWith(u8, method, "notifications/") and root.get("id") == null) return .{ .response = null };
        if (self.skill_loader) |loader| {
            if (std.mem.eql(u8, method, "initialize") or std.mem.eql(u8, method, "server/discover") or
                std.mem.startsWith(u8, method, "skills/") or std.mem.startsWith(u8, method, "resources/"))
            {
                try loader.load(loader.ptr, self);
                self.skill_loader = null;
            }
        }
        if (std.mem.eql(u8, method, "initialize") and modernVersionField(root) == null) {
            return .{ .response = try successResponse(alloc, id, try self.initializeResult(alloc)) };
        }

        const envelope = switch (try parseEnvelope(alloc, params)) {
            .ok => |value| value,
            .err => |failure| return .{
                .response = try errorResponseWithData(alloc, id, failure.code, failure.message, failure.data),
                .http_status = 400,
            },
        };
        const modern = envelope.era == .modern;

        if (std.mem.eql(u8, method, "server/discover")) {
            if (!modern) return .{
                .response = try errorResponse(alloc, id, -32602, "server/discover requires params._meta protocol version and client capabilities"),
                .http_status = 400,
            };
            return .{ .response = try successResponse(alloc, id, try self.discoverResult(alloc)) };
        }
        if (std.mem.eql(u8, method, "ping")) {
            return .{ .response = try successResponse(alloc, id, try completeResult(alloc, modern, .empty)) };
        }
        if (std.mem.eql(u8, method, "tools/list")) {
            var result = try self.toolsListResult(alloc);
            if (modern) try self.putCacheHints(alloc, &result);
            return .{ .response = try successResponse(alloc, id, try completeResult(alloc, modern, result)) };
        }
        if (std.mem.eql(u8, method, "tools/call")) {
            return .{ .response = self.toolsCall(alloc, id, params, envelope) catch |err| switch (err) {
                error.UnknownTool => try errorResponse(alloc, id, -32602, "unknown tool"),
                error.InvalidParams => try errorResponse(alloc, id, -32602, "invalid params"),
                error.ToolResultBudgetTooSmall => try errorResponse(alloc, id, -32603, "configured tool result budget is too small"),
                error.UndeclaredClientInput => try errorResponse(alloc, id, -32603, "tool requested input the client did not declare"),
                error.InvalidTaskId => try errorResponse(alloc, id, -32603, "tool produced an invalid task"),
                else => return err,
            } };
        }
        if (self.skills.items.len > 0) {
            if (std.mem.eql(u8, method, "skills/list")) {
                return .{ .response = self.skillsListResult(alloc, id, params) catch |err| switch (err) {
                    error.InvalidParams => try errorResponse(alloc, id, -32602, "invalid params"),
                    else => return err,
                } };
            }
            if (std.mem.eql(u8, method, "skills/get")) {
                return .{ .response = try self.skillsGetResult(alloc, id, params) };
            }
            if (std.mem.eql(u8, method, "resources/list")) {
                return .{ .response = self.resourcesListResult(alloc, id, params, modern) catch |err| switch (err) {
                    error.InvalidParams => try errorResponse(alloc, id, -32602, "invalid params"),
                    else => return err,
                } };
            }
            if (std.mem.eql(u8, method, "resources/templates/list")) {
                var result = std.json.ObjectMap.empty;
                try result.put(alloc, "resourceTemplates", .{ .array = std.json.Array.init(alloc) });
                if (modern) try self.putCacheHints(alloc, &result);
                return .{ .response = try successResponse(alloc, id, try completeResult(alloc, modern, result)) };
            }
            if (std.mem.eql(u8, method, "resources/read")) {
                return .{ .response = try self.resourcesReadResult(alloc, id, params, modern) };
            }
        }
        if (self.task_provider) |provider| {
            if (std.mem.eql(u8, method, "tasks/get") or std.mem.eql(u8, method, "tasks/update") or std.mem.eql(u8, method, "tasks/cancel")) {
                if (!modern or !envelope.client.tasks) {
                    return .{ .response = try missingCapabilityResponse(alloc, id, .tasks, null) };
                }
                return .{ .response = try self.taskMethod(alloc, id, method, params, provider) };
            }
        }
        return .{ .response = try errorResponse(alloc, id, -32601, "method not found"), .http_status = if (modern) 404 else 200 };
    }

    fn capabilitiesValue(self: *const Server, alloc: std.mem.Allocator) !std.json.Value {
        var capabilities_tools = std.json.ObjectMap.empty;
        try capabilities_tools.put(alloc, "listChanged", .{ .bool = false });

        var capabilities = std.json.ObjectMap.empty;
        try capabilities.put(alloc, "tools", .{ .object = capabilities_tools });

        var extensions = std.json.ObjectMap.empty;
        if (self.skills.items.len > 0) {
            var resources = std.json.ObjectMap.empty;
            try resources.put(alloc, "listChanged", .{ .bool = false });
            try capabilities.put(alloc, "resources", .{ .object = resources });
            var skills_capability = std.json.ObjectMap.empty;
            try skills_capability.put(alloc, "directoryRead", .{ .bool = false });
            try extensions.put(alloc, skills.extension_id, .{ .object = skills_capability });
        }
        if (self.task_provider != null) {
            try extensions.put(alloc, tasks.extension_id, .{ .object = .empty });
        }
        if (extensions.count() > 0) try capabilities.put(alloc, "extensions", .{ .object = extensions });
        return .{ .object = capabilities };
    }

    fn serverInfoValue(self: *const Server, alloc: std.mem.Allocator) !std.json.Value {
        var server_info = std.json.ObjectMap.empty;
        try server_info.put(alloc, "name", .{ .string = self.implementation.name });
        try server_info.put(alloc, "version", .{ .string = self.implementation.version });
        return .{ .object = server_info };
    }

    fn initializeResult(self: *const Server, alloc: std.mem.Allocator) !std.json.Value {
        var result = std.json.ObjectMap.empty;
        try result.put(alloc, "protocolVersion", .{ .string = protocol_version });
        try result.put(alloc, "capabilities", try self.capabilitiesValue(alloc));
        try result.put(alloc, "serverInfo", try self.serverInfoValue(alloc));
        if (self.instructions) |instructions| try result.put(alloc, "instructions", .{ .string = instructions });
        return .{ .object = result };
    }

    fn discoverResult(self: *const Server, alloc: std.mem.Allocator) !std.json.Value {
        var versions = std.json.Array.init(alloc);
        for (supported_protocol_versions) |version| try versions.append(.{ .string = version });
        var meta = std.json.ObjectMap.empty;
        try meta.put(alloc, meta_server_info, try self.serverInfoValue(alloc));

        var result = std.json.ObjectMap.empty;
        try result.put(alloc, "resultType", .{ .string = "complete" });
        try result.put(alloc, "supportedVersions", .{ .array = versions });
        try result.put(alloc, "capabilities", try self.capabilitiesValue(alloc));
        try result.put(alloc, "_meta", .{ .object = meta });
        if (self.instructions) |instructions| try result.put(alloc, "instructions", .{ .string = instructions });
        try self.putCacheHints(alloc, &result);
        return .{ .object = result };
    }

    fn putCacheHints(self: *const Server, alloc: std.mem.Allocator, result: *std.json.ObjectMap) !void {
        try result.put(alloc, "ttlMs", .{ .integer = @intCast(@min(self.cache_ttl_ms, std.math.maxInt(i64))) });
        try result.put(alloc, "cacheScope", .{ .string = @tagName(self.cache_scope) });
    }

    fn sessionHeadersForMethod(self: *Server, alloc: std.mem.Allocator, method: ?[]const u8) !?[]const HttpHeader {
        if (self.session_store == null) return null;
        if (method == null or !std.mem.eql(u8, method.?, "initialize")) return null;
        const session_id = try self.session_store.?.create(alloc);
        errdefer {
            _ = self.session_store.?.close(session_id);
            alloc.free(session_id);
        }
        const headers = try alloc.alloc(HttpHeader, 2);
        headers[0] = .{ .name = session_id_header, .value = session_id, .owns_value = true };
        headers[1] = .{ .name = protocol_version_header, .value = protocol_version };
        return headers;
    }

    fn toolsListResult(self: *const Server, alloc: std.mem.Allocator) !std.json.ObjectMap {
        var tool_list = std.json.Array.init(alloc);
        for (self.tools.items) |tool| {
            const parsed_schema = try json.parseValueLosslessLeaky(alloc, tool.input_schema_json);
            var entry = std.json.ObjectMap.empty;
            try entry.put(alloc, "name", .{ .string = tool.name });
            try entry.put(alloc, "description", .{ .string = tool.description });
            try entry.put(alloc, "inputSchema", parsed_schema);
            try tool_list.append(.{ .object = entry });
        }

        var result = std.json.ObjectMap.empty;
        try result.put(alloc, "tools", .{ .array = tool_list });
        return result;
    }

    fn toolsCall(self: *Server, alloc: std.mem.Allocator, id: std.json.Value, params: std.json.Value, envelope: Envelope) !std.json.Value {
        if (params != .object) return error.InvalidParams;
        const name = stringField(params.object, "name") orelse return error.InvalidParams;
        const args = params.object.get("arguments") orelse emptyObject();
        const input_responses = params.object.get("inputResponses");
        if (input_responses) |value| if (value != .object) return error.InvalidParams;
        const request_state_value = params.object.get("requestState");
        if (request_state_value) |value| if (value != .string) return error.InvalidParams;
        const modern = envelope.era == .modern;
        // MRTR exists only in the stateless revision.
        if (!modern and (input_responses != null or request_state_value != null)) return error.InvalidParams;

        const tool = for (self.tools.items) |candidate| {
            if (std.mem.eql(u8, candidate.name, name)) break candidate;
        } else return error.UnknownTool;

        const context: CallContext = .{
            .era = envelope.era,
            .client = envelope.client,
            .tool_name = name,
            .input_responses = input_responses,
            .request_state = if (request_state_value) |value| value.string else null,
        };
        const outcome = try tool.handler.invoke(alloc, args, context);
        switch (outcome) {
            .requires_tasks => |message| return missingCapabilityResponse(alloc, id, .tasks, message),
            .complete => |called| {
                const result = try self.budgetedToolResult(alloc, called, modern);
                return try successResponse(alloc, id, result);
            },
            .input_required => |required| {
                if (!modern) return try missingCapabilityResponse(alloc, id, .elicitation, null);
                if (required.input_requests == null and required.request_state == null) return error.UndeclaredClientInput;
                if (required.input_requests) |requests| try validateInputRequests(requests, envelope.client);
                var result = std.json.ObjectMap.empty;
                try result.put(alloc, "resultType", .{ .string = "input_required" });
                if (required.input_requests) |requests| try result.put(alloc, "inputRequests", requests);
                if (required.request_state) |state| try result.put(alloc, "requestState", .{ .string = state });
                return try successResponse(alloc, id, .{ .object = result });
            },
            .task => |task| {
                if (!modern or !envelope.client.tasks) return try missingCapabilityResponse(alloc, id, .tasks, null);
                if (!tasks.validTaskId(task.task_id)) return error.InvalidTaskId;
                // A CreateTaskResult never carries the outcome itself.
                var created = task;
                created.result = null;
                created.failure = null;
                created.input_requests = null;
                return try successResponse(alloc, id, try tasks.taskValue(alloc, created, "task", null));
            },
        }
    }

    fn budgetedToolResult(self: *const Server, alloc: std.mem.Allocator, called: CallToolResult, modern: bool) !std.json.Value {
        var result = try callToolResultValue(alloc, called);
        if (modern) try result.object.put(alloc, "resultType", .{ .string = "complete" });
        if (self.max_tool_result_bytes > 0) {
            const encoded = try stringifyValue(alloc, result);
            if (encoded.len > self.max_tool_result_bytes) {
                var replacement = try callToolResultValue(alloc, .{
                    .is_error = true,
                    .text = self.tool_result_too_large_text,
                });
                if (modern) try replacement.object.put(alloc, "resultType", .{ .string = "complete" });
                const replacement_encoded = try stringifyValue(alloc, replacement);
                if (replacement_encoded.len > self.max_tool_result_bytes) {
                    return error.ToolResultBudgetTooSmall;
                }
                return replacement;
            }
        }
        return result;
    }

    fn taskMethod(self: *Server, alloc: std.mem.Allocator, id: std.json.Value, method: []const u8, params: std.json.Value, provider: TaskProvider) !std.json.Value {
        if (params != .object) return try errorResponse(alloc, id, -32602, "invalid params");
        const task_id = stringField(params.object, "taskId") orelse return try errorResponse(alloc, id, -32602, "invalid params");
        if (!tasks.validTaskId(task_id)) return try errorResponse(alloc, id, -32602, "unknown task");
        if (std.mem.eql(u8, method, "tasks/get")) {
            const task = (try provider.get_fn(provider.ptr, alloc, task_id)) orelse return try errorResponse(alloc, id, -32602, "unknown task");
            const encoded_result = if (task.status == .completed) blk: {
                const stored = task.result orelse tasks.ToolResult{ .is_error = true, .text = "task completed without a result" };
                break :blk self.budgetedToolResult(alloc, .{ .is_error = stored.is_error, .text = stored.text, .structured = stored.structured }, false) catch |err| switch (err) {
                    error.ToolResultBudgetTooSmall => return try errorResponse(alloc, id, -32603, "configured tool result budget is too small"),
                    else => return err,
                };
            } else null;
            var failed = task;
            if (task.status == .failed and task.failure == null) failed.failure = .{ .code = -32603, .message = "task failed" };
            return try successResponse(alloc, id, try tasks.taskValue(alloc, failed, "complete", encoded_result));
        }
        if (std.mem.eql(u8, method, "tasks/update")) {
            const responses = params.object.get("inputResponses") orelse return try errorResponse(alloc, id, -32602, "invalid params");
            if (responses != .object) return try errorResponse(alloc, id, -32602, "invalid params");
            if (!try provider.update_fn(provider.ptr, alloc, task_id, responses)) return try errorResponse(alloc, id, -32602, "unknown task");
            return try successResponse(alloc, id, try completeResult(alloc, true, .empty));
        }
        if (!try provider.cancel_fn(provider.ptr, alloc, task_id)) return try errorResponse(alloc, id, -32602, "unknown task");
        return try successResponse(alloc, id, try completeResult(alloc, true, .empty));
    }

    fn skillsListResult(self: *const Server, alloc: std.mem.Allocator, id: std.json.Value, params: std.json.Value) !std.json.Value {
        const start = try cursorOffset(params);
        var entries = std.json.Array.init(alloc);
        const end = @min(self.skills.items.len, start +| skills_page_size);
        if (start < end) {
            for (self.skills.items[start..end]) |*prepared| try entries.append(try skills.manifestValue(alloc, prepared));
        }
        var result = std.json.ObjectMap.empty;
        try result.put(alloc, "resultType", .{ .string = "complete" });
        try result.put(alloc, "skills", .{ .array = entries });
        try self.putCacheHints(alloc, &result);
        if (end < self.skills.items.len) try result.put(alloc, "nextCursor", .{ .string = try std.fmt.allocPrint(alloc, "{d}", .{end}) });
        return try successResponse(alloc, id, .{ .object = result });
    }

    fn skillsGetResult(self: *const Server, alloc: std.mem.Allocator, id: std.json.Value, params: std.json.Value) !std.json.Value {
        const uri = if (params == .object) stringField(params.object, "uri") else null;
        const requested = uri orelse return try errorResponse(alloc, id, -32602, "invalid params");
        for (self.skills.items) |*prepared| {
            const skill_uri = try prepared.skillMdUriAlloc(alloc);
            if (!std.mem.eql(u8, skill_uri, requested)) continue;
            var result = std.json.ObjectMap.empty;
            try result.put(alloc, "resultType", .{ .string = "complete" });
            try result.put(alloc, "skill", try skills.manifestValue(alloc, prepared));
            try self.putCacheHints(alloc, &result);
            return try successResponse(alloc, id, .{ .object = result });
        }
        return try errorResponse(alloc, id, -32602, "unknown skill");
    }

    fn resourcesListResult(self: *const Server, alloc: std.mem.Allocator, id: std.json.Value, params: std.json.Value, modern: bool) !std.json.Value {
        const start = try cursorOffset(params);
        var resources = std.json.Array.init(alloc);
        var index: usize = 0;
        var next: ?usize = null;
        for (self.skills.items) |*prepared| {
            const file_count = prepared.skill.files.len + 1;
            for (0..file_count) |file_index| {
                defer index += 1;
                if (index < start) continue;
                if (index >= start +| resources_page_size) {
                    if (next == null) next = index;
                    continue;
                }
                var entry = std.json.ObjectMap.empty;
                if (file_index == 0) {
                    try entry.put(alloc, "uri", .{ .string = try prepared.skillMdUriAlloc(alloc) });
                    try entry.put(alloc, "name", .{ .string = prepared.skill.name });
                    try entry.put(alloc, "description", .{ .string = prepared.skill.description });
                    try entry.put(alloc, "mimeType", .{ .string = "text/markdown" });
                    try entry.put(alloc, "size", .{ .integer = @intCast(prepared.skill_md.len) });
                } else {
                    const file = prepared.skill.files[file_index - 1];
                    try entry.put(alloc, "uri", .{ .string = try prepared.fileUriAlloc(alloc, file.path) });
                    try entry.put(alloc, "name", .{ .string = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ prepared.skill.name, file.path }) });
                    try entry.put(alloc, "mimeType", .{ .string = file.mime_type });
                    try entry.put(alloc, "size", .{ .integer = @intCast(file.content.len) });
                }
                try resources.append(.{ .object = entry });
            }
        }
        var result = std.json.ObjectMap.empty;
        try result.put(alloc, "resources", .{ .array = resources });
        if (next) |cursor| try result.put(alloc, "nextCursor", .{ .string = try std.fmt.allocPrint(alloc, "{d}", .{cursor}) });
        if (modern) try self.putCacheHints(alloc, &result);
        return try successResponse(alloc, id, try completeResult(alloc, modern, result));
    }

    fn resourcesReadResult(self: *const Server, alloc: std.mem.Allocator, id: std.json.Value, params: std.json.Value, modern: bool) !std.json.Value {
        const uri = if (params == .object) stringField(params.object, "uri") else null;
        const requested = uri orelse return try errorResponse(alloc, id, -32602, "invalid params");
        for (self.skills.items) |*prepared| {
            const resolved = prepared.resolve(requested) orelse continue;
            var content = std.json.ObjectMap.empty;
            try content.put(alloc, "uri", .{ .string = requested });
            try content.put(alloc, "mimeType", .{ .string = resolved.mime_type });
            if (std.mem.startsWith(u8, resolved.mime_type, "text/") and std.unicode.utf8ValidateSlice(resolved.content)) {
                try content.put(alloc, "text", .{ .string = resolved.content });
            } else {
                const encoder = std.base64.standard.Encoder;
                const buffer = try alloc.alloc(u8, encoder.calcSize(resolved.content.len));
                try content.put(alloc, "blob", .{ .string = encoder.encode(buffer, resolved.content) });
            }
            var contents = std.json.Array.init(alloc);
            try contents.append(.{ .object = content });
            var result = std.json.ObjectMap.empty;
            try result.put(alloc, "contents", .{ .array = contents });
            if (modern) try self.putCacheHints(alloc, &result);
            return try successResponse(alloc, id, try completeResult(alloc, modern, result));
        }
        return try errorResponse(alloc, id, -32602, "unknown resource");
    }
};

const MissingCapability = enum { tasks, elicitation };

fn missingCapabilityResponse(alloc: std.mem.Allocator, id: std.json.Value, capability: MissingCapability, message_override: ?[]const u8) !std.json.Value {
    var required = std.json.ObjectMap.empty;
    switch (capability) {
        .tasks => {
            var extensions = std.json.ObjectMap.empty;
            try extensions.put(alloc, tasks.extension_id, .{ .object = .empty });
            try required.put(alloc, "extensions", .{ .object = extensions });
        },
        .elicitation => {
            var modes = std.json.ObjectMap.empty;
            try modes.put(alloc, "form", .{ .object = .empty });
            try required.put(alloc, "elicitation", .{ .object = modes });
        },
    }
    var data = std.json.ObjectMap.empty;
    try data.put(alloc, "requiredCapabilities", .{ .object = required });
    try data.put(alloc, "protocolVersion", .{ .string = modern_protocol_version });
    const message = message_override orelse switch (capability) {
        .tasks => "this operation runs as a durable task; declare the io.modelcontextprotocol/tasks extension (MCP 2026-07-28)",
        .elicitation => "this operation needs user input; declare form elicitation (MCP 2026-07-28)",
    };
    return try errorResponseWithData(alloc, id, error_missing_client_capability, message, .{ .object = data });
}

fn validateInputRequests(requests: std.json.Value, client: ClientCapabilities) !void {
    if (requests != .object or requests.object.count() == 0) return error.UndeclaredClientInput;
    var iter = requests.object.iterator();
    while (iter.next()) |entry| {
        const request = entry.value_ptr.*;
        if (request != .object) return error.UndeclaredClientInput;
        const method = stringField(request.object, "method") orelse return error.UndeclaredClientInput;
        if (std.mem.eql(u8, method, "elicitation/create")) {
            const params = request.object.get("params") orelse return error.UndeclaredClientInput;
            const mode = if (params == .object) stringField(params.object, "mode") orelse "form" else "form";
            const allowed = if (std.mem.eql(u8, mode, "url")) client.elicitation_url else client.elicitation_form;
            if (!allowed) return error.UndeclaredClientInput;
        } else if (std.mem.eql(u8, method, "sampling/createMessage")) {
            if (!client.sampling) return error.UndeclaredClientInput;
        } else return error.UndeclaredClientInput;
    }
}

fn cursorOffset(params: std.json.Value) !usize {
    if (params != .object) return 0;
    const cursor = params.object.get("cursor") orelse return 0;
    if (cursor == .null) return 0;
    if (cursor != .string) return error.InvalidParams;
    return std.fmt.parseUnsigned(usize, cursor.string, 10) catch error.InvalidParams;
}

fn headerNameMatches(alloc: std.mem.Allocator, header: []const u8, value: []const u8) !bool {
    const prefix = "=?base64?";
    if (std.mem.startsWith(u8, header, prefix) and std.mem.endsWith(u8, header, "?=") and header.len >= prefix.len + 2) {
        const payload = header[prefix.len .. header.len - 2];
        const decoder = std.base64.standard.Decoder;
        const len = decoder.calcSizeForSlice(payload) catch return false;
        if (len != value.len) return false;
        const decoded = try alloc.alloc(u8, len);
        defer alloc.free(decoded);
        decoder.decode(decoded, payload) catch return false;
        return std.mem.eql(u8, decoded, value);
    }
    if (std.mem.trim(u8, header, " \t").len != header.len) return false;
    for (header) |c| if (c != '\t' and (c < 0x20 or c > 0x7e)) return false;
    return std.mem.eql(u8, header, value);
}

fn modernVersionField(root: anytype) ?[]const u8 {
    const params = root.get("params") orelse return null;
    if (params != .object) return null;
    const meta = params.object.get("_meta") orelse return null;
    if (meta != .object) return null;
    return stringField(meta.object, meta_protocol_version);
}

const EnvelopeResult = union(enum) { ok: Envelope, err: EnvelopeError };

/// A request that names a protocol version in `_meta` is a stateless
/// (2026-07-28) request and must also declare its client capabilities.
fn parseEnvelope(alloc: std.mem.Allocator, params: std.json.Value) !EnvelopeResult {
    if (params != .object) return .{ .ok = .{ .era = .legacy } };
    const meta = params.object.get("_meta") orelse return .{ .ok = .{ .era = .legacy } };
    if (meta != .object) return .{ .ok = .{ .era = .legacy } };
    const version_value = meta.object.get(meta_protocol_version) orelse return .{ .ok = .{ .era = .legacy } };
    if (version_value != .string) return .{ .err = .{ .code = -32602, .message = "invalid protocol version" } };
    const version = version_value.string;
    const supported = for (modern_protocol_versions) |candidate| {
        if (std.mem.eql(u8, candidate, version)) break true;
    } else false;
    if (!supported) {
        var versions = std.json.Array.init(alloc);
        for (supported_protocol_versions) |candidate| try versions.append(.{ .string = candidate });
        var data = std.json.ObjectMap.empty;
        try data.put(alloc, "supported", .{ .array = versions });
        try data.put(alloc, "requested", .{ .string = version });
        return .{ .err = .{ .code = error_unsupported_protocol_version, .message = "Unsupported protocol version", .data = .{ .object = data } } };
    }
    const capabilities = meta.object.get(meta_client_capabilities) orelse
        return .{ .err = .{ .code = -32602, .message = "missing params._meta client capabilities" } };
    if (capabilities != .object) return .{ .err = .{ .code = -32602, .message = "invalid params._meta client capabilities" } };
    var client: ClientCapabilities = .{};
    if (capabilities.object.get("elicitation")) |value| {
        if (value == .object) {
            const form = value.object.get("form") != null;
            const url = value.object.get("url") != null;
            client.elicitation_form = form or !url;
            client.elicitation_url = url;
        }
    }
    if (capabilities.object.get("sampling")) |value| client.sampling = value == .object;
    if (capabilities.object.get("extensions")) |value| {
        if (value == .object) {
            if (value.object.get(tasks.extension_id)) |task_value| client.tasks = task_value == .object;
        }
    }
    return .{ .ok = .{ .era = .modern, .version = version, .client = client } };
}

fn completeResult(alloc: std.mem.Allocator, modern: bool, object: std.json.ObjectMap) !std.json.Value {
    var result = object;
    if (modern and result.get("resultType") == null) try result.put(alloc, "resultType", .{ .string = "complete" });
    return .{ .object = result };
}

fn httpJsonError(alloc: std.mem.Allocator, temp_alloc: std.mem.Allocator, status: u16, id: std.json.Value, code: i64, message: []const u8) !HttpResult {
    return .{
        .status = status,
        .content_type = "application/json",
        .body = try stringifyValue(alloc, try errorResponse(temp_alloc, id, code, message)),
    };
}

pub fn callToolResultValue(alloc: std.mem.Allocator, called: CallToolResult) !std.json.Value {
    var text_part = std.json.ObjectMap.empty;
    try text_part.put(alloc, "type", .{ .string = "text" });
    try text_part.put(alloc, "text", .{ .string = called.text });
    var content = std.json.Array.init(alloc);
    try content.append(.{ .object = text_part });

    var result = std.json.ObjectMap.empty;
    try result.put(alloc, "content", .{ .array = content });
    try result.put(alloc, "isError", .{ .bool = called.is_error });
    if (called.structured) |structured| {
        try result.put(alloc, "structuredContent", structured);
    }
    return .{ .object = result };
}

fn emptyObject() std.json.Value {
    return .{ .object = .empty };
}

fn stringField(object: anytype, key: []const u8) ?[]const u8 {
    const value = object.get(key) orelse return null;
    return if (value == .string) value.string else null;
}

fn idField(object: anytype) std.json.Value {
    return object.get("id") orelse .null;
}

fn successResponse(alloc: std.mem.Allocator, id: std.json.Value, result: std.json.Value) !std.json.Value {
    var out = std.json.ObjectMap.empty;
    try out.put(alloc, "jsonrpc", .{ .string = "2.0" });
    try out.put(alloc, "id", id);
    try out.put(alloc, "result", result);
    return .{ .object = out };
}

fn errorResponse(alloc: std.mem.Allocator, id: std.json.Value, code: i64, message: []const u8) !std.json.Value {
    return errorResponseWithData(alloc, id, code, message, null);
}

fn errorResponseWithData(alloc: std.mem.Allocator, id: std.json.Value, code: i64, message: []const u8, data: ?std.json.Value) !std.json.Value {
    var err = std.json.ObjectMap.empty;
    try err.put(alloc, "code", .{ .integer = code });
    try err.put(alloc, "message", .{ .string = message });
    if (data) |value| try err.put(alloc, "data", value);

    var out = std.json.ObjectMap.empty;
    try out.put(alloc, "jsonrpc", .{ .string = "2.0" });
    try out.put(alloc, "id", id);
    try out.put(alloc, "error", .{ .object = err });
    return .{ .object = out };
}

fn stringifyValue(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    return json.stringifyValueAlloc(alloc, value);
}

test "mcp handles initialize and tool call" {
    const alloc = std.testing.allocator;

    const Echo = struct {
        fn call(_: *anyopaque, a: std.mem.Allocator, args: std.json.Value) !CallToolResult {
            const text = if (args == .object and args.object.get("text") != null and args.object.get("text").? == .string)
                args.object.get("text").?.string
            else
                "";
            return .{
                .text = text,
                .structured = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"ok\":true}", .{}),
            };
        }
    };

    var ctx: u8 = 0;
    var server = Server{ .implementation = .{ .name = "test", .version = "1" } };
    defer server.deinit(alloc);
    try server.addTool(alloc, .{
        .name = "echo",
        .description = "Echo text",
        .input_schema_json = "{\"type\":\"object\",\"properties\":{\"text\":{\"type\":\"string\"}}}",
        .handler = .{ .ptr = &ctx, .call_fn = Echo.call },
    });

    const init_body =
        \\{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
    ;
    const init_resp = (try server.handleJsonRpc(alloc, init_body)).?;
    defer alloc.free(init_resp);
    try testing.expectResultSubset(alloc, init_resp, "{\"protocolVersion\":\"2025-06-18\"}");

    const list_body =
        \\{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}
    ;
    const list_resp = (try server.handleJsonRpc(alloc, list_body)).?;
    defer alloc.free(list_resp);
    var parsed_tools = try testing.parseToolsListResponse(alloc, list_resp);
    defer parsed_tools.deinit();
    const echo_tool = testing.findTool(parsed_tools.value.result.tools, "echo") orelse return error.TestExpectedEqual;
    try std.testing.expectEqualStrings("Echo text", echo_tool.description);
    try std.testing.expectEqualStrings("object", echo_tool.inputSchema.object.get("type").?.string);

    const call_body =
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"echo","arguments":{"text":"hello"}}}
    ;
    const call_resp = (try server.handleJsonRpc(alloc, call_body)).?;
    defer alloc.free(call_resp);
    var parsed_call = try testing.parseToolCallResponse(alloc, call_resp);
    defer parsed_call.deinit();
    try std.testing.expectEqualStrings("hello", testing.findTextContent(parsed_call.value.result.content).?);
    try std.testing.expect(parsed_call.value.result.structuredContent.? == .object);
    try std.testing.expectEqual(true, parsed_call.value.result.structuredContent.?.object.get("ok").?.bool);
}

test "mcp JSON tool results carry the complete value in text and structured content" {
    const alloc = std.testing.allocator;
    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();

    const value = try std.json.parseFromSliceLeaky(
        std.json.Value,
        arena,
        "{\"hits\":[{\"_source\":{\"text\":\"hello\"}}]}",
        .{},
    );
    const result = try jsonToolResultAlloc(arena, value);
    try std.testing.expect(result.structured != null);

    var parsed_text = try std.json.parseFromSlice(std.json.Value, alloc, result.text, .{});
    defer parsed_text.deinit();
    try std.testing.expectEqualStrings(
        "hello",
        parsed_text.value.object.get("hits").?.array.items[0].object.get("_source").?.object.get("text").?.string,
    );
}

test "mcp replaces oversized tool results with a text error" {
    const alloc = std.testing.allocator;

    const Large = struct {
        fn call(_: *anyopaque, a: std.mem.Allocator, _: std.json.Value) !CallToolResult {
            return .{
                .text = "a payload that is duplicated for compatibility",
                .structured = try std.json.parseFromSliceLeaky(
                    std.json.Value,
                    a,
                    "{\"hits\":[{\"_source\":{\"text\":\"a payload that is duplicated for compatibility\"}}]}",
                    .{},
                ),
            };
        }
    };

    var ctx: u8 = 0;
    var server = Server{
        .max_tool_result_bytes = 100,
        .tool_result_too_large_text = "narrow the query",
    };
    defer server.deinit(alloc);
    try server.addTool(alloc, .{
        .name = "large",
        .description = "Return a large result",
        .handler = .{ .ptr = &ctx, .call_fn = Large.call },
    });

    const response = (try server.handleJsonRpc(alloc,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"large","arguments":{}}}
    )).?;
    defer alloc.free(response);
    var parsed = try testing.parseToolCallResponse(alloc, response);
    defer parsed.deinit();
    try std.testing.expect(parsed.value.result.isError);
    try std.testing.expectEqualStrings("narrow the query", testing.findTextContent(parsed.value.result.content).?);
    try std.testing.expect(parsed.value.result.structuredContent == null);
}

test "mcp never returns a replacement above the tool result budget" {
    const alloc = std.testing.allocator;

    const Large = struct {
        fn call(_: *anyopaque, _: std.mem.Allocator, _: std.json.Value) !CallToolResult {
            return .{ .text = "a large successful tool result" };
        }
    };

    var ctx: u8 = 0;
    var server = Server{
        .max_tool_result_bytes = 32,
        .tool_result_too_large_text = "this replacement is also larger than the configured result budget",
    };
    defer server.deinit(alloc);
    try server.addTool(alloc, .{
        .name = "large",
        .description = "Return a large result",
        .handler = .{ .ptr = &ctx, .call_fn = Large.call },
    });

    const response = (try server.handleJsonRpc(alloc,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"large","arguments":{}}}
    )).?;
    defer alloc.free(response);
    const parsed = try std.json.parseFromSlice(std.json.Value, alloc, response, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value.object.get("result") == null);
    try std.testing.expectEqual(@as(i64, -32603), parsed.value.object.get("error").?.object.get("code").?.integer);
}

test "mcp initialized notification has no response" {
    var server = Server{};
    try std.testing.expectEqual(@as(?[]u8, null), try server.handleJsonRpc(std.testing.allocator,
        \\{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}
    ));
}

test "mcp maps malformed and unknown tool requests to JSON-RPC errors" {
    const alloc = std.testing.allocator;
    var server = Server{};

    const parse_resp = (try server.handleJsonRpc(alloc, "{")).?;
    defer alloc.free(parse_resp);
    try testing.expectError(alloc, parse_resp, -32700, "parse error");

    const invalid_params = (try server.handleJsonRpc(alloc,
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":[]}
    )).?;
    defer alloc.free(invalid_params);
    try testing.expectError(alloc, invalid_params, -32602, "invalid params");

    const unknown_tool = (try server.handleJsonRpc(alloc,
        \\{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"missing","arguments":{}}}
    )).?;
    defer alloc.free(unknown_tool);
    try testing.expectError(alloc, unknown_tool, -32602, "unknown tool");
}

test "mcp streamable http helpers map responses" {
    const alloc = std.testing.allocator;
    var server = Server{};

    var post = try server.handleStreamableHttpPost(alloc,
        \\{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
    );
    defer post.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), post.status);
    try std.testing.expectEqualStrings("application/json", post.content_type);

    var notification = try server.handleStreamableHttpPost(alloc,
        \\{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}
    );
    defer notification.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), notification.status);

    var get = try server.handleStreamableHttpGet(alloc, "/mcp/v1");
    defer get.deinit(alloc);
    try std.testing.expectEqualStrings("text/event-stream", get.content_type);
    try std.testing.expect(std.mem.indexOf(u8, get.body, "event: endpoint") != null);
}

test "mcp streamable http creates and closes sessions" {
    const alloc = std.testing.allocator;
    var sessions = InMemorySessionStore.init(alloc);
    defer sessions.deinit(alloc);
    var server = Server{ .session_store = sessions.iface() };

    var post = try server.handleStreamableHttpPost(alloc,
        \\{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
    );
    defer post.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), post.headers.len);
    try std.testing.expectEqualStrings(session_id_header, post.headers[0].name);
    try std.testing.expect(sessions.iface().exists(post.headers[0].value));
    try std.testing.expectEqualStrings(protocol_version_header, post.headers[1].name);
    try std.testing.expectEqualStrings(protocol_version, post.headers[1].value);

    const session_id = post.headers[0].value;
    var deleted = try server.handleStreamableHttpDelete(alloc, session_id);
    defer deleted.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 202), deleted.status);
    try std.testing.expect(!sessions.iface().exists(session_id));
    try std.testing.expect(std.mem.startsWith(u8, session_id, "mcp-session-"));
}

test "mcp streamable http enforces sessions inside the transport" {
    const alloc = std.testing.allocator;
    var sessions = InMemorySessionStore.init(alloc);
    defer sessions.deinit(alloc);
    var server = Server{ .session_store = sessions.iface() };

    var initialized = try server.handleStreamableHttpPost(alloc,
        \\{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
    );
    defer initialized.deinit(alloc);
    const session_id = initialized.headers[0].value;

    var missing = try server.handleStreamableHttpPostWithSession(alloc,
        \\{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}
    , null);
    defer missing.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), missing.status);

    var unknown = try server.handleStreamableHttpPostWithSession(alloc,
        \\{"jsonrpc":"2.0","id":3,"method":"tools/list","params":{}}
    , "mcp-session-unknown");
    defer unknown.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 404), unknown.status);

    var valid = try server.handleStreamableHttpPostWithSession(alloc,
        \\{"jsonrpc":"2.0","id":4,"method":"tools/list","params":{}}
    , session_id);
    defer valid.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), valid.status);

    var malformed = try server.handleStreamableHttpPostWithSession(alloc, "{", null);
    defer malformed.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), malformed.status);
    try testing.expectError(alloc, malformed.body, -32700, "parse error");

    var missing_get = try server.handleStreamableHttpGetWithSession(alloc, "/mcp/v1", null, null);
    defer missing_get.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), missing_get.status);

    var missing_delete = try server.handleStreamableHttpDelete(alloc, null);
    defer missing_delete.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), missing_delete.status);
}

test "mcp streamable http get emits session event ids and honors resume cursor" {
    const alloc = std.testing.allocator;
    var sessions = InMemorySessionStore.init(alloc);
    defer sessions.deinit(alloc);
    var server = Server{ .session_store = sessions.iface() };

    var post = try server.handleStreamableHttpPost(alloc,
        \\{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
    );
    defer post.deinit(alloc);
    const session_id = post.headers[0].value;

    var first = try server.handleStreamableHttpGetWithSession(alloc, "/mcp/v1", session_id, null);
    defer first.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, first.body, "id: 1\n") != null);

    var resumed = try server.handleStreamableHttpGetWithSession(alloc, "/mcp/v1", session_id, "7");
    defer resumed.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, resumed.body, "id: 8\n") != null);
}

test "mcp session store enforces capacity and reclaims expired sessions" {
    const alloc = std.testing.allocator;
    const Clock = struct {
        var now_ns: std.atomic.Value(u64) = .init(100);

        pub fn read() u64 {
            return now_ns.load(.acquire);
        }
    };

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    var sessions = InMemorySessionStore.initWithOptions(alloc, io_impl.io(), .{
        .max_sessions = 2,
        .idle_ttl_ns = 10,
        .cleanup_interval_ns = 100,
        .now_ns_fn = Clock.read,
    });
    defer sessions.deinit(alloc);

    const first = try sessions.iface().create(alloc);
    defer alloc.free(first);
    const second = try sessions.iface().create(alloc);
    defer alloc.free(second);
    try std.testing.expectError(
        error.McpSessionCapacityExceeded,
        sessions.iface().create(alloc),
    );

    Clock.now_ns.store(110, .release);
    const replacement = try sessions.iface().create(alloc);
    defer alloc.free(replacement);
    try std.testing.expect(!sessions.iface().exists(first));
    try std.testing.expect(!sessions.iface().exists(second));
    try std.testing.expect(sessions.iface().exists(replacement));
}

test "mcp session close is synchronized across callers" {
    const alloc = std.testing.allocator;
    const session_count = 32;
    const worker_count = 4;

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    var sessions = InMemorySessionStore.initWithOptions(alloc, io_impl.io(), .{});
    defer sessions.deinit(alloc);

    var ids: [session_count][]u8 = undefined;
    for (&ids) |*id| id.* = try sessions.iface().create(alloc);
    defer for (ids) |id| alloc.free(id);

    const Worker = struct {
        fn run(store: *InMemorySessionStore, assigned: []const []u8) void {
            for (assigned) |id| _ = store.iface().close(id);
        }
    };
    var workers: [worker_count]std.Io.Future(void) = undefined;
    const per_worker = session_count / worker_count;
    var started_tasks: usize = 0;
    defer {
        for (workers[0..started_tasks]) |*task| task.await(std.testing.io);
    }
    for (&workers, 0..) |*worker, i| {
        worker.* = try std.testing.io.concurrent(Worker.run, .{
            &sessions,
            ids[i * per_worker .. (i + 1) * per_worker],
        });
        started_tasks += 1;
    }
    for (&workers) |*worker| worker.await(std.testing.io);
    for (ids) |id| try std.testing.expect(!sessions.iface().exists(id));
}

test "mcp stdio line dispatch frames responses" {
    const alloc = std.testing.allocator;
    var server = Server{};

    const response = (try server.handleStdioLine(alloc,
        \\{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}
    )).?;
    defer alloc.free(response);
    try std.testing.expect(std.mem.endsWith(u8, response, "\n"));
    try testing.expectResultSubset(alloc, response, "{\"protocolVersion\":\"2025-06-18\"}");

    try std.testing.expectEqual(@as(?[]u8, null), try server.handleStdioLine(alloc,
        \\{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}
    ));
}

test "mcp lossless ingress preserves numeric IDs arguments and deeply nested results on both transports" {
    const a = std.testing.allocator;
    const Echo = struct {
        fn call(_: *anyopaque, _: std.mem.Allocator, args: std.json.Value) !CallToolResult {
            return .{ .structured = args };
        }
    };
    var token: u8 = 0;
    var server: Server = .{};
    defer server.deinit(a);
    try server.addTool(a, .{ .name = "echo", .description = "Echo raw values", .handler = .{ .ptr = &token, .call_fn = Echo.call } });
    var request: std.ArrayList(u8) = .empty;
    defer request.deinit(a);
    try request.appendSlice(a,
        \\{"jsonrpc":"2.0","id":9007199254740993.0,"method":"tools/call","params":{"name":"echo","arguments":{"values":[9007199254740993.0,18446744073709551615,1.0000000000000001,1e-400,1e100000,42],"deep":
    );
    try request.appendNTimes(a, '[', 6000);
    try request.appendSlice(a, "1e-400");
    try request.appendNTimes(a, ']', 6000);
    try request.appendSlice(a, "}}}");
    for ([_]bool{ false, true }) |http| {
        const response = if (http) blk: {
            var result = try server.handleStreamableHttpPost(a, request.items);
            defer result.deinit(a);
            try std.testing.expectEqual(@as(u16, 200), result.status);
            break :blk try a.dupe(u8, result.body);
        } else (try server.handleJsonRpc(a, request.items)).?;
        defer a.free(response);
        var parsed = try json.parseValueLossless(a, response);
        defer parsed.deinit();
        try std.testing.expectEqualStrings("9007199254740993.0", parsed.value.object.get("id").?.number_string);
        const output = parsed.value.object.get("result").?.object.get("structuredContent").?;
        const values = output.object.get("values").?.array.items;
        const expected = [_][]const u8{ "9007199254740993.0", "18446744073709551615", "1.0000000000000001", "1e-400", "1e100000" };
        for (expected, 0..) |raw, i| try std.testing.expectEqualStrings(raw, values[i].number_string);
        try std.testing.expectEqual(@as(i64, 42), values[5].integer);
        var deep = output.object.get("deep").?;
        for (0..6000) |_| deep = deep.array.items[0];
        try std.testing.expectEqualStrings("1e-400", deep.number_string);
    }
}

fn modernBody(comptime method: []const u8, comptime params_tail: []const u8, comptime capabilities: []const u8) []const u8 {
    return "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"" ++ method ++ "\",\"params\":{" ++ params_tail ++
        "\"_meta\":{\"" ++ meta_protocol_version ++ "\":\"2026-07-28\",\"" ++ meta_client_capabilities ++ "\":" ++ capabilities ++ "}}}";
}

const modern_headers: HttpRequestInfo = .{ .protocol_version = modern_protocol_version, .method = "tools/list" };

test "mcp server/discover advertises versions, capabilities and cache hints statelessly" {
    const alloc = std.testing.allocator;
    var sessions = InMemorySessionStore.init(alloc);
    defer sessions.deinit(alloc);
    var token: u8 = 0;
    const Provider = struct {
        fn get(_: *anyopaque, _: std.mem.Allocator, _: []const u8) !?tasks.Task {
            return null;
        }
        fn update(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: std.json.Value) !bool {
            return false;
        }
        fn cancel(_: *anyopaque, _: std.mem.Allocator, _: []const u8) !bool {
            return false;
        }
    };
    var server = Server{
        .implementation = .{ .name = "antfly", .version = "9" },
        .session_store = sessions.iface(),
        .instructions = "Use skills first.",
        .task_provider = .{ .ptr = &token, .get_fn = Provider.get, .update_fn = Provider.update, .cancel_fn = Provider.cancel },
    };
    defer server.deinit(alloc);
    try server.addSkill(alloc, .{ .path = "antfly-retrieval", .name = "antfly-retrieval", .description = "Retrieve", .body = "body" });

    // No session header: stateless requests skip legacy session enforcement.
    var post = try server.handleStreamableHttpPostRequest(alloc, modernBody("server/discover", "", "{}"), .{ .protocol_version = modern_protocol_version, .method = "server/discover" });
    defer post.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), post.status);
    try std.testing.expectEqual(@as(usize, 0), post.headers.len);
    try testing.expectResultSubset(alloc, post.body,
        \\{"resultType":"complete","supportedVersions":["2026-07-28","2025-06-18"],"capabilities":{"tools":{},"resources":{},"extensions":{"io.modelcontextprotocol/skills":{"directoryRead":false},"io.modelcontextprotocol/tasks":{}}},"_meta":{"io.modelcontextprotocol/serverInfo":{"name":"antfly","version":"9"}},"instructions":"Use skills first.","ttlMs":60000,"cacheScope":"private"}
    );

    var tools = try server.handleStreamableHttpPostRequest(alloc, modernBody("tools/list", "", "{}"), modern_headers);
    defer tools.deinit(alloc);
    try testing.expectResultSubset(alloc, tools.body, "{\"resultType\":\"complete\",\"ttlMs\":60000,\"cacheScope\":\"private\"}");
}

test "mcp stateless requests validate headers, versions and client capabilities" {
    const alloc = std.testing.allocator;
    var server = Server{};
    defer server.deinit(alloc);

    var missing_header = try server.handleStreamableHttpPostRequest(alloc, modernBody("tools/list", "", "{}"), .{});
    defer missing_header.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), missing_header.status);
    try testing.expectError(alloc, missing_header.body, error_header_mismatch, "missing MCP-Protocol-Version header");

    var wrong_method = try server.handleStreamableHttpPostRequest(alloc, modernBody("tools/list", "", "{}"), .{ .protocol_version = modern_protocol_version, .method = "tools/call" });
    defer wrong_method.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), wrong_method.status);

    const resource = modernBody("resources/read", "\"uri\":\"café\",", "{}");
    for ([_]?[]const u8{ null, "other", "=?base64?invalid?=" }) |name| {
        var rejected = try server.handleStreamableHttpPostRequest(alloc, resource, .{ .protocol_version = modern_protocol_version, .method = "resources/read", .name = name });
        defer rejected.deinit(alloc);
        try std.testing.expectEqual(@as(u16, 400), rejected.status);
    }
    var encoded_name = try server.handleStreamableHttpPostRequest(alloc, resource, .{ .protocol_version = modern_protocol_version, .method = "resources/read", .name = "=?base64?Y2Fmw6k=?=" });
    defer encoded_name.deinit(alloc);
    // Header validation succeeds; this server has no resource provider.
    try std.testing.expectEqual(@as(u16, 404), encoded_name.status);

    const old_version =
        \\{"jsonrpc":"2.0","id":7,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"1900-01-01","io.modelcontextprotocol/clientCapabilities":{}}}}
    ;
    var unsupported = try server.handleStreamableHttpPostRequest(alloc, old_version, .{ .protocol_version = "1900-01-01", .method = "tools/list" });
    defer unsupported.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), unsupported.status);
    var parsed = try testing.parseJsonRpcResponse(alloc, unsupported.body);
    defer parsed.deinit();
    try std.testing.expectEqual(error_unsupported_protocol_version, parsed.value.@"error".?.code);
    try std.testing.expectEqualStrings("1900-01-01", parsed.value.@"error".?.data.?.object.get("requested").?.string);

    const no_capabilities =
        \\{"jsonrpc":"2.0","id":8,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}
    ;
    var missing_capabilities = try server.handleStreamableHttpPostRequest(alloc, no_capabilities, modern_headers);
    defer missing_capabilities.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 400), missing_capabilities.status);
    try testing.expectError(alloc, missing_capabilities.body, -32602, "missing params._meta client capabilities");

    const legacy_discover = (try server.handleJsonRpc(alloc,
        \\{"jsonrpc":"2.0","id":9,"method":"server/discover","params":{}}
    )).?;
    defer alloc.free(legacy_discover);
    try testing.expectError(alloc, legacy_discover, -32602, "server/discover requires params._meta protocol version and client capabilities");
}

test "mcp serves skills as manifests and skill resources" {
    const alloc = std.testing.allocator;
    var server = Server{ .cache_scope = .public, .cache_ttl_ms = 5 };
    defer server.deinit(alloc);
    try server.addSkill(alloc, .{
        .path = "antfly-retrieval",
        .name = "antfly-retrieval",
        .description = "Retrieve context",
        .body = "# Retrieval",
        .files = &.{.{ .path = "references/HIERARCHY.md", .content = "hierarchy notes" }},
    });
    try std.testing.expectError(error.DuplicateSkill, server.addSkill(alloc, .{ .path = "antfly-retrieval", .name = "antfly-retrieval", .description = "again", .body = "" }));

    const list = (try server.handleJsonRpc(alloc, modernBody("skills/list", "", "{}"))).?;
    defer alloc.free(list);
    var parsed_list = try testing.parseJsonRpcResponse(alloc, list);
    defer parsed_list.deinit();
    const result = parsed_list.value.result.?.object;
    try std.testing.expectEqualStrings("public", result.get("cacheScope").?.string);
    const entry = result.get("skills").?.array.items[0].object;
    try std.testing.expectEqualStrings("skill://antfly-retrieval/SKILL.md", entry.get("uri").?.string);
    try std.testing.expectEqualStrings("antfly-retrieval", entry.get("frontmatter").?.object.get("name").?.string);
    const resources = entry.get("resources").?.array.items;
    try std.testing.expectEqual(@as(usize, 2), resources.len);
    try std.testing.expectEqualStrings("skill://antfly-retrieval/SKILL.md", resources[0].object.get("uri").?.string);
    try std.testing.expectEqual(@as(i64, 15), resources[1].object.get("size").?.integer);

    const get = (try server.handleJsonRpc(alloc, modernBody("skills/get", "\"uri\":\"skill://antfly-retrieval/SKILL.md\",", "{}"))).?;
    defer alloc.free(get);
    try testing.expectResultSubset(alloc, get, "{\"resultType\":\"complete\",\"skill\":{\"uri\":\"skill://antfly-retrieval/SKILL.md\"}}");

    const unknown = (try server.handleJsonRpc(alloc, modernBody("skills/get", "\"uri\":\"skill://missing/SKILL.md\",", "{}"))).?;
    defer alloc.free(unknown);
    try testing.expectError(alloc, unknown, -32602, "unknown skill");

    const read = (try server.handleJsonRpc(alloc, modernBody("resources/read", "\"uri\":\"skill://antfly-retrieval/references/HIERARCHY.md\",", "{}"))).?;
    defer alloc.free(read);
    try testing.expectResultSubset(alloc, read, "{\"resultType\":\"complete\",\"contents\":[{\"uri\":\"skill://antfly-retrieval/references/HIERARCHY.md\",\"text\":\"hierarchy notes\"}],\"cacheScope\":\"public\",\"ttlMs\":5}");

    // Legacy clients see the same files as ordinary resources.
    const legacy_list = (try server.handleJsonRpc(alloc,
        \\{"jsonrpc":"2.0","id":3,"method":"resources/list","params":{}}
    )).?;
    defer alloc.free(legacy_list);
    var parsed_resources = try testing.parseJsonRpcResponse(alloc, legacy_list);
    defer parsed_resources.deinit();
    try std.testing.expectEqual(@as(usize, 2), parsed_resources.value.result.?.object.get("resources").?.array.items.len);
    try std.testing.expect(parsed_resources.value.result.?.object.get("resultType") == null);
    const init_resp = (try server.handleJsonRpc(alloc,
        \\{"jsonrpc":"2.0","id":4,"method":"initialize","params":{}}
    )).?;
    defer alloc.free(init_resp);
    try testing.expectResultSubset(alloc, init_resp, "{\"capabilities\":{\"resources\":{},\"extensions\":{\"io.modelcontextprotocol/skills\":{}}}}");
}

test "mcp skill resources preserve binary payloads" {
    const a = std.testing.allocator;
    var server = Server{};
    defer server.deinit(a);
    try server.addSkill(a, .{ .path = "sample", .name = "sample", .description = "Sample", .body = "", .files = &.{.{ .path = "example.bin", .mime_type = "application/octet-stream", .content = "\x00\xff" }} });
    const response = (try server.handleJsonRpc(a, modernBody("resources/read", "\"uri\":\"skill://sample/example.bin\",", "{}"))).?;
    defer a.free(response);
    try testing.expectResultSubset(a, response, "{\"contents\":[{\"blob\":\"AP8=\",\"mimeType\":\"application/octet-stream\"}]}");
}

const ConfirmTool = struct {
    fn call(_: *anyopaque, alloc: std.mem.Allocator, _: std.json.Value, context: CallContext) !ToolOutcome {
        if (context.inputResponse("confirm")) |raw| {
            const response = elicitation.parseResponse(raw) orelse return .{ .complete = .{ .is_error = true, .text = "bad response" } };
            const state = context.request_state orelse return .{ .complete = .{ .is_error = true, .text = "missing state" } };
            if (!std.mem.eql(u8, state, "sealed")) return .{ .complete = .{ .is_error = true, .text = "bad state" } };
            if (elicitation.acceptedString(response, "name")) |name| {
                return .{ .complete = .{ .text = try std.fmt.allocPrint(alloc, "dropped {s}", .{name}) } };
            }
            return .{ .complete = .{ .is_error = true, .text = "cancelled" } };
        }
        if (!context.canElicitForm()) return .{ .complete = .{ .text = "dropped without confirmation" } };
        var requests = std.json.ObjectMap.empty;
        try requests.put(alloc, "confirm", try elicitation.formRequest(alloc, "Type the table name to drop it",
            \\{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}
        ));
        return .{ .input_required = .{ .input_requests = .{ .object = requests }, .request_state = "sealed" } };
    }
};

test "mcp multi round-trip tool calls carry input requests and request state" {
    const alloc = std.testing.allocator;
    var token: u8 = 0;
    var server = Server{};
    defer server.deinit(alloc);
    try server.addTool(alloc, .{ .name = "drop", .description = "Drop", .handler = .{ .ptr = &token, .call_with_context_fn = ConfirmTool.call } });

    const first = (try server.handleJsonRpc(alloc, modernBody("tools/call", "\"name\":\"drop\",\"arguments\":{},", "{\"elicitation\":{}}"))).?;
    defer alloc.free(first);
    try testing.expectResultSubset(alloc, first,
        \\{"resultType":"input_required","requestState":"sealed","inputRequests":{"confirm":{"method":"elicitation/create","params":{"mode":"form","message":"Type the table name to drop it"}}}}
    );

    const retry = (try server.handleJsonRpc(alloc, modernBody("tools/call",
        \\"name":"drop","arguments":{},"requestState":"sealed","inputResponses":{"confirm":{"action":"accept","content":{"name":"docs"}}},
    , "{\"elicitation\":{}}"))).?;
    defer alloc.free(retry);
    try testing.expectResultSubset(alloc, retry, "{\"resultType\":\"complete\",\"isError\":false}");
    var parsed_retry = try testing.parseToolCallResponse(alloc, retry);
    defer parsed_retry.deinit();
    try std.testing.expectEqualStrings("dropped docs", testing.findTextContent(parsed_retry.value.result.content).?);

    // A client without form elicitation is never sent an elicitation.
    const no_form = (try server.handleJsonRpc(alloc, modernBody("tools/call", "\"name\":\"drop\",\"arguments\":{},", "{\"elicitation\":{\"url\":{}}}"))).?;
    defer alloc.free(no_form);
    var parsed = try testing.parseToolCallResponse(alloc, no_form);
    defer parsed.deinit();
    try std.testing.expectEqualStrings("dropped without confirmation", testing.findTextContent(parsed.value.result.content).?);

    // MRTR fields are invalid on legacy requests.
    const legacy_retry = (try server.handleJsonRpc(alloc,
        \\{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"drop","arguments":{},"requestState":"sealed"}}
    )).?;
    defer alloc.free(legacy_retry);
    try testing.expectError(alloc, legacy_retry, -32602, "invalid params");
}

const TaskFixture = struct {
    status: tasks.Status = .working,
    cancelled: bool = false,
    updated: bool = false,

    fn call(ptr: *anyopaque, _: std.mem.Allocator, _: std.json.Value, context: CallContext) !ToolOutcome {
        _ = ptr;
        if (!context.canCreateTasks()) return .{ .complete = .{ .text = "ran synchronously" } };
        return .{ .task = .{ .task_id = "research:abc", .status = .working, .created_at_ms = 1000, .last_updated_at_ms = 1000, .ttl_ms = 3_600_000, .poll_interval_ms = 2000 } };
    }

    fn get(ptr: *anyopaque, alloc: std.mem.Allocator, task_id: []const u8) !?tasks.Task {
        const self: *TaskFixture = @ptrCast(@alignCast(ptr));
        if (!std.mem.eql(u8, task_id, "research:abc")) return null;
        return .{
            .task_id = task_id,
            .status = self.status,
            .created_at_ms = 1000,
            .last_updated_at_ms = 2000,
            .ttl_ms = null,
            .result = if (self.status == .completed) .{ .text = "report", .structured = try std.json.parseFromSliceLeaky(std.json.Value, alloc, "{\"report\":\"done\"}", .{}) } else null,
            .failure = if (self.status == .failed) .{ .code = -32603, .message = "generation failed" } else null,
        };
    }

    fn update(ptr: *anyopaque, _: std.mem.Allocator, task_id: []const u8, _: std.json.Value) !bool {
        const self: *TaskFixture = @ptrCast(@alignCast(ptr));
        self.updated = true;
        return std.mem.eql(u8, task_id, "research:abc");
    }

    fn cancel(ptr: *anyopaque, _: std.mem.Allocator, task_id: []const u8) !bool {
        const self: *TaskFixture = @ptrCast(@alignCast(ptr));
        if (!std.mem.eql(u8, task_id, "research:abc")) return false;
        self.cancelled = true;
        return true;
    }
};

test "mcp tasks are created, polled, updated and cancelled only for declaring clients" {
    const alloc = std.testing.allocator;
    var fixture: TaskFixture = .{};
    var server = Server{ .task_provider = .{ .ptr = &fixture, .get_fn = TaskFixture.get, .update_fn = TaskFixture.update, .cancel_fn = TaskFixture.cancel } };
    defer server.deinit(alloc);
    try server.addTool(alloc, .{ .name = "research", .description = "Research", .handler = .{ .ptr = &fixture, .call_with_context_fn = TaskFixture.call } });
    const task_caps = "{\"extensions\":{\"io.modelcontextprotocol/tasks\":{}}}";

    const created = (try server.handleJsonRpc(alloc, modernBody("tools/call", "\"name\":\"research\",\"arguments\":{},", task_caps))).?;
    defer alloc.free(created);
    try testing.expectResultSubset(alloc, created,
        \\{"resultType":"task","taskId":"research:abc","status":"working","createdAt":"1970-01-01T00:00:01.000Z","ttlMs":3600000,"pollIntervalMs":2000}
    );
    try std.testing.expect(std.mem.indexOf(u8, created, "\"content\"") == null);

    const sync = (try server.handleJsonRpc(alloc, modernBody("tools/call", "\"name\":\"research\",\"arguments\":{},", "{}"))).?;
    defer alloc.free(sync);
    try std.testing.expect(std.mem.indexOf(u8, sync, "ran synchronously") != null);

    const working = (try server.handleJsonRpc(alloc, modernBody("tasks/get", "\"taskId\":\"research:abc\",", task_caps))).?;
    defer alloc.free(working);
    try testing.expectResultSubset(alloc, working, "{\"resultType\":\"complete\",\"status\":\"working\",\"ttlMs\":null,\"lastUpdatedAt\":\"1970-01-01T00:00:02.000Z\"}");

    fixture.status = .completed;
    const done = (try server.handleJsonRpc(alloc, modernBody("tasks/get", "\"taskId\":\"research:abc\",", task_caps))).?;
    defer alloc.free(done);
    try testing.expectResultSubset(alloc, done, "{\"status\":\"completed\",\"result\":{\"isError\":false,\"structuredContent\":{\"report\":\"done\"}}}");

    fixture.status = .failed;
    const failed = (try server.handleJsonRpc(alloc, modernBody("tasks/get", "\"taskId\":\"research:abc\",", task_caps))).?;
    defer alloc.free(failed);
    try testing.expectResultSubset(alloc, failed, "{\"status\":\"failed\",\"error\":{\"code\":-32603,\"message\":\"generation failed\"}}");

    const unknown = (try server.handleJsonRpc(alloc, modernBody("tasks/get", "\"taskId\":\"research:zzz\",", task_caps))).?;
    defer alloc.free(unknown);
    try testing.expectError(alloc, unknown, -32602, "unknown task");

    const undeclared = (try server.handleJsonRpc(alloc, modernBody("tasks/get", "\"taskId\":\"research:abc\",", "{}"))).?;
    defer alloc.free(undeclared);
    var parsed_undeclared = try testing.parseJsonRpcResponse(alloc, undeclared);
    defer parsed_undeclared.deinit();
    try std.testing.expectEqual(error_missing_client_capability, parsed_undeclared.value.@"error".?.code);

    const updated = (try server.handleJsonRpc(alloc, modernBody("tasks/update", "\"taskId\":\"research:abc\",\"inputResponses\":{\"k\":{\"action\":\"accept\"}},", task_caps))).?;
    defer alloc.free(updated);
    try testing.expectResultSubset(alloc, updated, "{\"resultType\":\"complete\"}");
    try std.testing.expect(fixture.updated);

    const cancelled = (try server.handleJsonRpc(alloc, modernBody("tasks/cancel", "\"taskId\":\"research:abc\",", task_caps))).?;
    defer alloc.free(cancelled);
    try testing.expectResultSubset(alloc, cancelled, "{\"resultType\":\"complete\"}");
    try std.testing.expect(fixture.cancelled);
}

test "mcp completed task results obey the tool result budget" {
    const alloc = std.testing.allocator;
    var fixture: TaskFixture = .{ .status = .completed };
    var server = Server{
        .max_tool_result_bytes = 75,
        .tool_result_too_large_text = "narrow it",
        .task_provider = .{ .ptr = &fixture, .get_fn = TaskFixture.get, .update_fn = TaskFixture.update, .cancel_fn = TaskFixture.cancel },
    };
    defer server.deinit(alloc);
    const done = (try server.handleJsonRpc(alloc, modernBody("tasks/get", "\"taskId\":\"research:abc\",", "{\"extensions\":{\"io.modelcontextprotocol/tasks\":{}}}"))).?;
    defer alloc.free(done);
    try testing.expectResultSubset(alloc, done, "{\"status\":\"completed\",\"result\":{\"isError\":true}}");
    try std.testing.expect(std.mem.indexOf(u8, done, "narrow it") != null);
}

test "mcp never returns task or input-required outcomes to legacy clients" {
    const alloc = std.testing.allocator;
    const Always = struct {
        fn task(_: *anyopaque, _: std.mem.Allocator, _: std.json.Value, _: CallContext) !ToolOutcome {
            return .{ .task = .{ .task_id = "t", .status = .working, .created_at_ms = 0, .last_updated_at_ms = 0, .ttl_ms = null } };
        }
        fn input(_: *anyopaque, _: std.mem.Allocator, _: std.json.Value, _: CallContext) !ToolOutcome {
            return .{ .input_required = .{ .request_state = "s" } };
        }
    };
    var token: u8 = 0;
    var server = Server{};
    defer server.deinit(alloc);
    try server.addTool(alloc, .{ .name = "task", .description = "", .handler = .{ .ptr = &token, .call_with_context_fn = Always.task } });
    try server.addTool(alloc, .{ .name = "input", .description = "", .handler = .{ .ptr = &token, .call_with_context_fn = Always.input } });
    for ([_][]const u8{
        \\{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"task","arguments":{}}}
        ,
        \\{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"input","arguments":{}}}
    }) |body| {
        const response = (try server.handleJsonRpc(alloc, body)).?;
        defer alloc.free(response);
        var parsed = try testing.parseJsonRpcResponse(alloc, response);
        defer parsed.deinit();
        try std.testing.expectEqual(error_missing_client_capability, parsed.value.@"error".?.code);
    }
}
