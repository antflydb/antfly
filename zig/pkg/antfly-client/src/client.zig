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
const openapi = @import("antfly_client_openapi");
const httpx = @import("httpx");

const bounded_agent_timeout_ms = 300_000;
/// Research runs and job advances are bounded by the request's declared
/// budget (at most 30 minutes); allow that plus transport slack.
const research_agent_timeout_ms = 1_860_000;
// OAuth exchange/validation and refresh followed by model discovery can each
// take up to 45 seconds on the server. Leave transport and persistence slack.
const personal_connection_timeout_ms = 60_000;

pub const ApiError = struct {
    status_code: u16,
    message: []const u8,
    allocator: std.mem.Allocator,

    pub fn deinit(self: *ApiError) void {
        self.allocator.free(self.message);
    }

    pub fn format(self: ApiError, comptime _: []const u8, _: std.fmt.FormatOptions, writer: anytype) !void {
        try writer.print("API error {d}: {s}", .{ self.status_code, self.message });
    }
};

pub const AntflyClient = struct {
    inner: openapi.Client,
    allocator: std.mem.Allocator,
    /// Optional transport diagnostic sink. CLI policy owns presentation; SDKs
    /// keep their existing behavior and never depend on CLI configuration.
    error_reporter: ?*const fn (u16, ?[]const u8) void = null,
    /// Borrowed explicit scope for table operations; table names stay literal.
    catalog_scope: ?struct { database: []const u8 = "default", namespace: []const u8 = "public" } = null,

    pub fn init(allocator: std.mem.Allocator, http: *httpx.Client, base_url: []const u8) !AntflyClient {
        // Store the server root URL. The generated public client owns the
        // /db/v1, /auth/v1, and /ai/v1 route prefixes from the public contract.
        // The generated openapi.Client stores a pointer to this string,
        // so we must keep it alive until deinit.
        const url = try normalizeBaseUrl(allocator, base_url);

        const inner = openapi.Client.init(allocator, http, url);
        return .{
            .inner = inner,
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *AntflyClient) void {
        self.allocator.free(self.inner.base_url);
        self.inner.deinit();
    }

    pub fn setBaseUrl(self: *AntflyClient, base_url: []const u8) !void {
        const url = try normalizeBaseUrl(self.allocator, base_url);
        self.allocator.free(self.inner.base_url);
        self.inner.base_url = url;
    }

    // Personal connection operations must never redirect credentials or replay authorization.
    pub fn authorizeChatGPT(self: *AntflyClient, body: openapi.types.ChatGPTAuthorize) !openapi.ApiResponse(openapi.types.ChatGPTBegin) {
        const encoded = try httpx.json.Json.stringifyRequest(self.allocator, body);
        defer self.allocator.free(encoded);
        return self.connectionRequest(openapi.types.ChatGPTBegin, "/db/v1/connections/chatgpt/authorize", encoded);
    }

    pub fn listChatGPTAccounts(self: *AntflyClient) !openapi.ApiResponse(openapi.types.ChatGPTAccounts) {
        return self.connectionRequest(openapi.types.ChatGPTAccounts, "/db/v1/connections/chatgpt/accounts", null);
    }

    pub fn getChatGPTAttempt(self: *AntflyClient, id: []const u8) !openapi.ApiResponse(openapi.types.ChatGPTOutcome) {
        return self.getChatGPTAttemptWithTimeout(id, personal_connection_timeout_ms);
    }

    /// Polling may wait behind OAuth exchange. The CLI lends its remaining
    /// overall login budget to each request; no automatic replay occurs here.
    pub fn getChatGPTAttemptWithTimeout(self: *AntflyClient, id: []const u8, timeout_ms: u64) !openapi.ApiResponse(openapi.types.ChatGPTOutcome) {
        const path = try self.connectionPath("/db/v1/connections/chatgpt/attempts/", id, "");
        defer self.allocator.free(path);
        return self.connectionRequestWithTimeout(openapi.types.ChatGPTOutcome, path, null, timeout_ms);
    }

    pub fn listChatGPTModels(self: *AntflyClient, id: []const u8) !openapi.ApiResponse(std.json.ArrayHashMap(std.json.Value)) {
        const path = try self.connectionPath("/db/v1/connections/", id, "/chatgpt/models");
        defer self.allocator.free(path);
        return self.connectionRequest(std.json.ArrayHashMap(std.json.Value), path, null);
    }

    pub fn disconnectChatGPT(self: *AntflyClient, id: []const u8) !openapi.ApiResponse(openapi.types.ChatGPTDisconnect) {
        const path = try self.connectionPath("/db/v1/connections/", id, "/chatgpt/disconnect");
        defer self.allocator.free(path);
        return self.connectionRequest(openapi.types.ChatGPTDisconnect, path, "{}");
    }

    fn connectionPath(self: *AntflyClient, prefix: []const u8, id: []const u8, suffix: []const u8) ![]u8 {
        if (id.len == 0 or id.len > 256) return error.InvalidConnectionId;
        for (id) |c| if (!std.ascii.isAlphanumeric(c) and c != '-' and c != '_') return error.InvalidConnectionId;
        return std.fmt.allocPrint(self.allocator, "{s}{s}{s}", .{ prefix, id, suffix });
    }

    fn connectionRequest(self: *AntflyClient, comptime T: type, path: []const u8, body: ?[]const u8) !openapi.ApiResponse(T) {
        return self.connectionRequestWithTimeout(T, path, body, personal_connection_timeout_ms);
    }

    fn connectionRequestWithTimeout(self: *AntflyClient, comptime T: type, path: []const u8, body: ?[]const u8, timeout_ms: u64) !openapi.ApiResponse(T) {
        const url = try std.fmt.allocPrint(self.allocator, "{s}{s}", .{ self.inner.base_url, path });
        defer self.allocator.free(url);
        const headers: ?[]const [2][]const u8 = if (self.inner.auth_header) |*header| @as(*const [1][2][]const u8, header) else null;
        const options: httpx.RequestOptions = .{
            .json = body,
            .headers = headers,
            .max_response_size = 1 << 20,
            .timeout_ms = @max(timeout_ms, 1),
            .max_retries = 0,
            .follow_redirects = false,
            .cookies_enabled = false,
        };
        var response = if (body != null) try self.inner.http.post(url, options) else try self.inner.http.get(url, options);
        return openapi.ApiResponse(T).fromResponse(self.allocator, &response);
    }

    // --- Auth ---

    pub fn setBearer(self: *AntflyClient, token: []const u8) !void {
        try self.inner.setBearer(token);
    }

    pub fn setBasicAuth(self: *AntflyClient, username: []const u8, password: []const u8) !void {
        if (self.inner.auth_header) |header| self.allocator.free(header[1]);
        self.inner.auth_header = null;
        const cred = try std.fmt.allocPrint(self.allocator, "{s}:{s}", .{ username, password });
        defer self.allocator.free(cred);
        const encoded = try base64Encode(self.allocator, cred);
        defer self.allocator.free(encoded);
        const header_val = try std.fmt.allocPrint(self.allocator, "Basic {s}", .{encoded});
        self.inner.auth_header = .{ "Authorization", header_val };
    }

    pub fn setApiKey(self: *AntflyClient, key_id: []const u8, key_secret: []const u8) !void {
        if (self.inner.auth_header) |header| self.allocator.free(header[1]);
        self.inner.auth_header = null;
        const cred = try std.fmt.allocPrint(self.allocator, "{s}:{s}", .{ key_id, key_secret });
        defer self.allocator.free(cred);
        const encoded = try base64Encode(self.allocator, cred);
        defer self.allocator.free(encoded);
        const header_val = try std.fmt.allocPrint(self.allocator, "ApiKey {s}", .{encoded});
        self.inner.auth_header = .{ "Authorization", header_val };
    }

    pub fn tablePathAlloc(self: *const AntflyClient, table: []const u8) ![]u8 {
        const name = try httpx.PercentEncoding.encode(self.allocator, table);
        defer self.allocator.free(name);
        if (self.catalog_scope) |scope| {
            const database = try httpx.PercentEncoding.encode(self.allocator, scope.database);
            defer self.allocator.free(database);
            const namespace = try httpx.PercentEncoding.encode(self.allocator, scope.namespace);
            defer self.allocator.free(namespace);
            return std.fmt.allocPrint(self.allocator, "/db/v1/databases/{s}/namespaces/{s}/tables/{s}", .{ database, namespace, name });
        }
        return std.fmt.allocPrint(self.allocator, "/db/v1/tables/{s}", .{name});
    }

    // --- Table operations ---

    pub fn createTable(self: *AntflyClient, table_name: []const u8, body: openapi.types.CreateTableRequest) !void {
        return self.createTableWithReadinessTimeout(table_name, body, 30_000);
    }

    /// Submit CREATE once. If the catalog has committed but the table cannot
    /// yet serve, spend at most timeout_ms observing that same scoped URL.
    /// TableCreatePending means the caller should inspect the table, never
    /// repeat the mutation. The initial POST uses the client's normal timeout.
    pub fn createTableWithReadinessTimeout(self: *AntflyClient, table_name: []const u8, body: openapi.types.CreateTableRequest, timeout_ms: u64) !void {
        const path = try self.tablePathAlloc(table_name);
        defer self.allocator.free(path);
        const url = try std.fmt.allocPrint(self.allocator, "{s}{s}", .{ self.inner.base_url, path });
        defer self.allocator.free(url);
        const headers: ?[]const [2][]const u8 = if (self.inner.auth_header) |*header| @as(*const [1][2][]const u8, header) else null;
        var progress = CreateProgress{ .name = table_name };
        defer if (progress.id) |id| self.allocator.free(id);
        {
            const json = try httpx.json.Json.stringifyRequest(self.allocator, body);
            defer self.allocator.free(json);
            var raw = try self.inner.http.post(url, .{ .json = json, .headers = headers, .max_retries = 0, .follow_redirects = false });
            const ready = if (self.catalog_scope != null)
                try self.createdImmediately(openapi.client.CreateNamespaceTableResponse, &raw, &progress)
            else
                try self.createdImmediately(openapi.client.CreateTableResponse, &raw, &progress);
            if (ready) return;
        }

        const io = self.inner.http.io;
        const deadline = std.Io.Clock.awake.now(io).nanoseconds +| @as(i128, timeout_ms) * std.time.ns_per_ms;
        var backoff_ns: i128 = 100 * std.time.ns_per_ms;
        while (true) {
            const remaining = deadline - std.Io.Clock.awake.now(io).nanoseconds;
            if (remaining <= 0) return error.TableCreatePending;
            const remaining_ms: u64 = @intCast(@divFloor(remaining + std.time.ns_per_ms - 1, std.time.ns_per_ms));
            if (self.inner.http.get(url, .{ .headers = headers, .timeout_ms = remaining_ms, .max_retries = 0, .follow_redirects = false })) |response| {
                var raw = response;
                var resp = try openapi.ApiResponse(openapi.types.TableStatus).fromResponse(self.allocator, &raw);
                defer resp.deinit();
                if (std.Io.Clock.awake.now(io).nanoseconds >= deadline) return error.TableCreatePending;
                switch (resp.status_code) {
                    200 => {
                        const table = (resp.data orelse return error.InvalidApiResponse).value;
                        if (try progress.ready(self.allocator, table)) return;
                    },
                    404, 408, 425, 429, 500, 502, 503, 504 => {},
                    else => return self.apiErrorFromResponse(&resp),
                }
            } else |err| {
                if (err != error.Timeout and !httpx.isRetryableTransportError(err)) return err;
            }
            const delay = @min(backoff_ns, deadline - std.Io.Clock.awake.now(io).nanoseconds);
            if (delay <= 0) return error.TableCreatePending;
            try io.sleep(.fromNanoseconds(@intCast(delay)), .awake);
            backoff_ns = @min(backoff_ns * 2, std.time.ns_per_s);
        }
    }

    const CreateProgress = struct {
        name: []const u8,
        id: ?[]const u8 = null,
        awaiting_timeline: bool = false,

        fn ready(self: *@This(), allocator: std.mem.Allocator, table: openapi.types.TableStatus) !bool {
            if (!std.mem.eql(u8, table.name, self.name)) return error.InvalidApiResponse;
            if (self.id) |id| {
                if (!std.mem.eql(u8, id, table.table_id orelse return error.InvalidApiResponse)) return error.TableCreateSuperseded;
            }
            // Lite and legacy tables omit the field. Once this owner reports
            // a pending timeline, only explicit completion satisfies CREATE.
            if (table.statement_ready orelse !self.awaiting_timeline) return true;
            self.awaiting_timeline = true;
            if (self.id == null) {
                if (table.table_id) |id| self.id = try allocator.dupe(u8, id);
            }
            return false;
        }
    };

    fn createdImmediately(self: *AntflyClient, comptime Result: type, raw: *httpx.Response, progress: *CreateProgress) !bool {
        var resp = try openapi.ApiResponse(Result).fromResponse(self.allocator, raw);
        defer resp.deinit();
        if (resp.status_code >= 300) return self.apiErrorFromResponse(&resp);
        const result = (resp.data orelse return error.InvalidApiResponse).value;
        if (result == .status_202) {
            const status = result.status_202.status;
            if (std.mem.eql(u8, status, "committed_visibility_pending") or
                std.mem.eql(u8, status, "committed_repair_required")) return false;
            if (std.mem.eql(u8, status, "committed_superseded")) return error.TableCreateSuperseded;
            if (std.mem.eql(u8, status, "committed_repair_unavailable")) return error.TableCreateRepairUnavailable;
            return error.TableCreateUnconfirmed;
        }
        if (Result == openapi.client.CreateNamespaceTableResponse) return progress.ready(self.allocator, result.status_201);
        return true;
    }

    pub fn dropTable(self: *AntflyClient, table_name: []const u8) !void {
        var resp = try (if (self.catalog_scope) |scope| self.inner.dropNamespaceTable(scope.database, scope.namespace, table_name) else self.inner.dropTable(table_name));
        defer resp.deinit();
        if (resp.status_code >= 300) return self.apiErrorFromResponse(&resp);
    }

    pub fn getTable(self: *AntflyClient, table_name: []const u8) !openapi.ApiResponse(openapi.types.TableStatus) {
        var resp = try (if (self.catalog_scope) |scope| self.inner.getNamespaceTable(scope.database, scope.namespace, table_name) else self.inner.getTable(table_name));
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    pub fn listTables(self: *AntflyClient) !openapi.ApiResponse([]const openapi.types.TableStatus) {
        var resp = try (if (self.catalog_scope) |scope| self.inner.listNamespaceTables(scope.database, scope.namespace, .{}) else self.inner.listTables(.{}));
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    // --- Index operations ---

    pub const IndexConfig = @TypeOf(@as(openapi.types.IndexStatus, undefined).config);
    pub const CreateIndexRequest = openapi.types.CreateIndexRequest;
    pub const CreatedIndex = openapi.types.CreatedIndex;

    pub fn createIndex(self: *AntflyClient, table_name: []const u8, index_name: []const u8, body: CreateIndexRequest) !openapi.ApiResponse(CreatedIndex) {
        var resp = if (self.catalog_scope) |scope| try self.inner.createNamespaceTableIndex(scope.database, scope.namespace, table_name, index_name, body) else try self.inner.createIndex(table_name, index_name, body);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    pub fn dropIndex(self: *AntflyClient, table_name: []const u8, index_name: []const u8) !void {
        var resp = try (if (self.catalog_scope) |scope| self.inner.dropNamespaceTableIndex(scope.database, scope.namespace, table_name, index_name) else self.inner.dropIndex(table_name, index_name));
        defer resp.deinit();
        if (resp.status_code >= 300) return self.apiErrorFromResponse(&resp);
    }

    pub fn getIndex(self: *AntflyClient, table_name: []const u8, index_name: []const u8) !openapi.ApiResponse(openapi.types.IndexStatus) {
        var resp = try self.getIndexResponse(table_name, index_name);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    pub fn retryIndex(self: *AntflyClient, table_name: []const u8, index_name: []const u8, body: openapi.types.IndexMaintenanceRequest) !openapi.ApiResponse(openapi.types.IndexMaintenanceResponse) {
        var resp = try self.inner.retryIndex(table_name, index_name, body);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    pub fn repairIndex(self: *AntflyClient, table_name: []const u8, index_name: []const u8, body: openapi.types.IndexMaintenanceRequest) !openapi.ApiResponse(openapi.types.IndexMaintenanceResponse) {
        var resp = try self.inner.repairIndex(table_name, index_name, body);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    /// Returns the typed HTTP response without converting non-2xx statuses to
    /// `error.ApiError`. Long-running readiness commands use this to classify
    /// retryable status codes without weakening normal one-shot API behavior.
    pub fn getIndexResponse(self: *AntflyClient, table_name: []const u8, index_name: []const u8) !openapi.ApiResponse(openapi.types.IndexStatus) {
        return (if (self.catalog_scope) |scope| self.inner.getNamespaceTableIndex(scope.database, scope.namespace, table_name, index_name) else self.inner.getIndex(table_name, index_name));
    }

    /// Equivalent to `getIndexResponse`, but bounds the complete HTTP request.
    /// Polling callers should pass their remaining operation budget so a
    /// socket-level timeout cannot outlive the user-visible deadline.
    pub fn getIndexResponseWithTimeout(
        self: *AntflyClient,
        table_name: []const u8,
        index_name: []const u8,
        timeout_ms: u64,
    ) !openapi.ApiResponse(openapi.types.IndexStatus) {
        const table_path = try self.tablePathAlloc(table_name);
        defer self.allocator.free(table_path);
        const encoded_index_name = try httpx.PercentEncoding.encode(self.allocator, index_name);
        defer self.allocator.free(encoded_index_name);
        const url = try std.fmt.allocPrint(
            self.allocator,
            "{s}{s}/indexes/{s}",
            .{ self.inner.base_url, table_path, encoded_index_name },
        );
        defer self.allocator.free(url);
        const headers: ?[]const [2][]const u8 = if (self.inner.auth_header) |*header|
            @as(*const [1][2][]const u8, header)
        else
            null;
        var resp = try self.inner.http.get(url, .{
            .headers = headers,
            .timeout_ms = @max(timeout_ms, 1),
        });
        return openapi.ApiResponse(openapi.types.IndexStatus).fromResponse(self.allocator, &resp);
    }

    pub fn listIndexes(self: *AntflyClient, table_name: []const u8) !openapi.ApiResponse([]const openapi.types.IndexStatus) {
        var resp = try (if (self.catalog_scope) |scope| self.inner.listNamespaceTableIndexes(scope.database, scope.namespace, table_name) else self.inner.listIndexes(table_name));
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    /// Returns index statuses without converting non-2xx responses while
    /// bounding the complete request. This is intended for best-effort CLI
    /// diagnostics that must never dominate the latency of the real action.
    pub fn listIndexesResponseWithTimeout(
        self: *AntflyClient,
        table_name: []const u8,
        timeout_ms: u64,
    ) !openapi.ApiResponse([]const openapi.types.IndexStatus) {
        const table_path = try self.tablePathAlloc(table_name);
        defer self.allocator.free(table_path);
        const url = try std.fmt.allocPrint(
            self.allocator,
            "{s}{s}/indexes",
            .{ self.inner.base_url, table_path },
        );
        defer self.allocator.free(url);
        const headers: ?[]const [2][]const u8 = if (self.inner.auth_header) |*header|
            @as(*const [1][2][]const u8, header)
        else
            null;
        var resp = try self.inner.http.get(url, .{
            .headers = headers,
            .timeout_ms = @max(timeout_ms, 1),
        });
        return openapi.ApiResponse([]const openapi.types.IndexStatus).fromResponse(self.allocator, &resp);
    }

    // --- Query operations ---

    /// SQL may mutate data. Preserve structured errors/commit receipts and
    /// forbid automatic replay or redirect, regardless of the borrowed HTTP
    /// client's global policy. Callers reconcile ambiguous outcomes explicitly.
    pub fn executeSQL(self: *AntflyClient, body: openapi.types.SQLRequest) !openapi.ApiResponse(openapi.types.SQLResponse) {
        var request = body;
        if (self.catalog_scope) |scope| {
            request.database = request.database orelse scope.database;
            request.namespace = request.namespace orelse scope.namespace;
        }
        return validateSqlResponse(try self.sqlPost(openapi.types.SQLResponse, "/db/v1/sql", request));
    }

    pub fn prepareSQL(self: *AntflyClient, body: openapi.types.SQLPrepareRequest) !openapi.ApiResponse(openapi.types.SQLPreparedResponse) {
        var request = body;
        if (self.catalog_scope) |scope| {
            request.database = request.database orelse scope.database;
            request.namespace = request.namespace orelse scope.namespace;
        }
        return self.sqlPost(openapi.types.SQLPreparedResponse, "/db/v1/sql/prepared", request);
    }

    pub fn executePreparedSQL(self: *AntflyClient, prepared_id: []const u8, body: openapi.types.SQLPreparedExecutionRequest) !openapi.ApiResponse(openapi.types.SQLResponse) {
        const encoded_id = try httpx.PercentEncoding.encode(self.allocator, prepared_id);
        defer self.allocator.free(encoded_id);
        const path = try std.fmt.allocPrint(self.allocator, "/db/v1/sql/prepared/{s}/execute", .{encoded_id});
        defer self.allocator.free(path);
        return validateSqlResponse(try self.sqlPost(openapi.types.SQLResponse, path, body));
    }

    pub fn closePreparedSQL(self: *AntflyClient, prepared_id: []const u8) !openapi.ApiResponse(std.json.ArrayHashMap(std.json.Value)) {
        return self.inner.closePreparedSQL(prepared_id, null);
    }

    fn sqlPost(self: *AntflyClient, comptime T: type, path: []const u8, request: anytype) !openapi.ApiResponse(T) {
        const url = try std.fmt.allocPrint(self.allocator, "{s}{s}", .{ self.inner.base_url, path });
        defer self.allocator.free(url);
        const encoded = try httpx.json.Json.stringifyRequest(self.allocator, request);
        defer self.allocator.free(encoded);
        if (encoded.len > 4 << 20) return error.SqlRequestTooLarge;
        const headers: ?[]const [2][]const u8 = if (self.inner.auth_header) |*header| @as(*const [1][2][]const u8, header) else null;
        var response = try self.inner.http.post(url, .{
            .json = encoded,
            .headers = headers,
            .max_response_size = 16 << 20,
            .max_retries = 0,
            .follow_redirects = false,
            .cookies_enabled = false,
        });
        return openapi.ApiResponse(T).fromResponse(self.allocator, &response);
    }

    fn validateSqlResponse(response: openapi.ApiResponse(openapi.types.SQLResponse)) !openapi.ApiResponse(openapi.types.SQLResponse) {
        var result = response;
        errdefer result.deinit();
        if (result.data) |data| {
            if (data.value.rows.len > 4096) return error.InvalidApiResponse;
            for (data.value.rows) |row| if (row.len != data.value.columns.len) return error.InvalidApiResponse;
        }
        return result;
    }

    pub fn query(self: *AntflyClient, body: openapi.types.QueryRequest) !openapi.ApiResponse(openapi.types.QueryResponses) {
        var resp = try self.queryCanonicalPath("/db/v1/query", body);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    pub fn queryTable(self: *AntflyClient, table_name: []const u8, body: openapi.types.QueryRequest) !openapi.ApiResponse(openapi.types.QueryResponses) {
        const table_path = try self.tablePathAlloc(table_name);
        defer self.allocator.free(table_path);
        const path = try std.fmt.allocPrint(self.allocator, "{s}/query", .{table_path});
        defer self.allocator.free(path);
        var resp = try self.queryCanonicalPath(path, body);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    fn queryCanonicalPath(
        self: *AntflyClient,
        path: []const u8,
        body: openapi.types.QueryRequest,
    ) !openapi.ApiResponse(openapi.types.QueryResponses) {
        return self.queryCanonicalPathWithTimeout(path, body, null);
    }

    /// Preserve HTTP failures so a serving-readiness caller can distinguish
    /// temporary admission failures from invalid requests and authorization.
    pub fn queryTableResponseWithTimeout(self: *AntflyClient, table_name: []const u8, body: openapi.types.QueryRequest, timeout_ms: u64) !openapi.ApiResponse(openapi.types.QueryResponses) {
        const table_path = try self.tablePathAlloc(table_name);
        defer self.allocator.free(table_path);
        const path = try std.fmt.allocPrint(self.allocator, "{s}/query", .{table_path});
        defer self.allocator.free(path);
        return self.queryCanonicalPathWithTimeout(path, body, @max(timeout_ms, 1));
    }

    fn queryCanonicalPathWithTimeout(self: *AntflyClient, path: []const u8, body: openapi.types.QueryRequest, timeout_ms: ?u64) !openapi.ApiResponse(openapi.types.QueryResponses) {
        const url = try std.fmt.allocPrint(self.allocator, "{s}{s}", .{ self.inner.base_url, path });
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringifyRequest(self.allocator, body);
        defer self.allocator.free(json_body);
        const headers: ?[]const [2][]const u8 = if (self.inner.auth_header) |*header|
            @as(*const [1][2][]const u8, header)
        else
            null;
        var response = try self.inner.http.post(url, .{ .json = json_body, .headers = headers, .timeout_ms = timeout_ms });
        return openapi.ApiResponse(openapi.types.QueryResponses).fromResponse(self.allocator, &response);
    }

    pub fn lookupKey(
        self: *AntflyClient,
        table_name: []const u8,
        key: []const u8,
        params: openapi.client.LookupKeyParams,
    ) !openapi.ApiResponse(std.json.ArrayHashMap(std.json.Value)) {
        var resp = try (if (self.catalog_scope) |scope| self.inner.lookupNamespaceTableDocument(scope.database, scope.namespace, table_name, key, .{ .fields = params.fields, .consistency = params.consistency, .decrypt = params.decrypt, .filter_query = params.filter_query }) else self.inner.lookupKey(table_name, key, params));
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    // Resource maintenance uses the public contract and preserves error responses.

    pub fn executeGraphMetricAction(self: *AntflyClient, table_name: []const u8, index_name: []const u8, metric_name: []const u8, action: []const u8) !openapi.ApiResponse(openapi.types.GraphMetricActionResponse) {
        return self.inner.executeGraphMetricAction(table_name, index_name, metric_name, action);
    }

    pub fn listTableRepairIssues(self: *AntflyClient, table_name: []const u8, body: ?openapi.types.RepairIssueListRequest) !openapi.ApiResponse(openapi.types.TableRepairIssueList) {
        return self.inner.listTableRepairIssues(table_name, body);
    }

    pub fn runTableRepair(self: *AntflyClient, table_name: []const u8, body: ?openapi.types.RepairRunRequest) !openapi.ApiResponse(openapi.types.TableRepairRunResponse) {
        return self.inner.runTableRepair(table_name, body);
    }

    pub fn startTableRepairJob(self: *AntflyClient, table_name: []const u8, body: ?openapi.types.TableRepairJobStartRequest) !openapi.ApiResponse(openapi.types.TableRepairJob) {
        return self.inner.startTableRepairJob(table_name, body);
    }

    pub fn startTableRepairControlJob(self: *AntflyClient, table_name: []const u8, body: openapi.types.TableRepairControlJobStartRequest) !openapi.ApiResponse(openapi.types.TableRepairJob) {
        return self.inner.startTableRepairControlJob(table_name, body);
    }

    pub fn getTableRepairJob(self: *AntflyClient, table_name: []const u8, job_id: []const u8) !openapi.ApiResponse(openapi.types.TableRepairJob) {
        return self.inner.getTableRepairJob(table_name, job_id);
    }

    pub fn advanceTableRepairJob(self: *AntflyClient, table_name: []const u8, job_id: []const u8) !openapi.ApiResponse(openapi.types.TableRepairJob) {
        return self.inner.advanceTableRepairJob(table_name, job_id);
    }

    pub fn cancelTableRepairJob(self: *AntflyClient, table_name: []const u8, job_id: []const u8) !openapi.ApiResponse(openapi.types.TableRepairJob) {
        return self.inner.cancelTableRepairJob(table_name, job_id);
    }

    // --- Artifact operations ---

    pub fn listDocumentArtifactManifests(
        self: *AntflyClient,
        table_name: []const u8,
        key: []const u8,
        params: openapi.client.ListDocumentArtifactManifestsParams,
    ) !openapi.ApiResponse(openapi.types.DocumentArtifactManifestList) {
        return try self.inner.listDocumentArtifactManifests(table_name, key, params);
    }

    pub fn getDocumentArtifactManifest(
        self: *AntflyClient,
        table_name: []const u8,
        key: []const u8,
        artifact_name: []const u8,
        params: openapi.client.GetDocumentArtifactManifestParams,
    ) !openapi.ApiResponse(openapi.types.DocumentArtifactManifest) {
        return try self.inner.getDocumentArtifactManifest(table_name, key, artifact_name, params);
    }

    pub fn listArtifactEnrichments(
        self: *AntflyClient,
        table_name: []const u8,
    ) !openapi.ApiResponse(openapi.types.TableArtifactEnrichmentList) {
        return try self.inner.listArtifactEnrichments(table_name);
    }

    pub fn putArtifactEnrichment(
        self: *AntflyClient,
        table_name: []const u8,
        artifact_name: []const u8,
        body: openapi.types.EnrichmentConfig,
    ) !openapi.ApiResponse(std.json.Value) {
        return try self.inner.putArtifactEnrichment(table_name, artifact_name, body);
    }

    pub fn replaceArtifactModel(
        self: *AntflyClient,
        table_name: []const u8,
        artifact_name: []const u8,
        body: openapi.types.ArtifactModelReplacement,
    ) !openapi.ApiResponse(openapi.client.ReplaceArtifactModelResponse) {
        var response = try self.inner.replaceArtifactModel(table_name, artifact_name, body);
        errdefer response.deinit();
        if (response.data) |data| {
            if (data.value == .status_202 and data.value.status_202.job_id == 0) return error.InvalidApiResponse;
        } else if (response.status_code >= 200 and response.status_code < 300) {
            // Neither documented success may omit the decision payload.
            return error.InvalidApiResponse;
        }
        return response;
    }

    pub fn deleteArtifactEnrichment(
        self: *AntflyClient,
        table_name: []const u8,
        artifact_name: []const u8,
    ) !openapi.ApiResponse(std.json.ArrayHashMap(std.json.Value)) {
        return try self.inner.deleteArtifactEnrichment(table_name, artifact_name);
    }

    pub fn reprocessDocumentArtifact(
        self: *AntflyClient,
        table_name: []const u8,
        key: []const u8,
        artifact_name: []const u8,
    ) !openapi.ApiResponse(openapi.types.DocumentArtifactReprocessResponse) {
        return try self.inner.reprocessDocumentArtifact(table_name, key, artifact_name);
    }

    pub fn reprocessDocumentArtifactRange(
        self: *AntflyClient,
        table_name: []const u8,
        artifact_name: []const u8,
        body: openapi.types.DocumentArtifactTableReprocessRequest,
    ) !openapi.ApiResponse(openapi.types.DocumentArtifactTableReprocessResponse) {
        return try self.inner.reprocessDocumentArtifactRange(table_name, artifact_name, body);
    }

    pub fn startDocumentArtifactReprocessJob(
        self: *AntflyClient,
        table_name: []const u8,
        artifact_name: []const u8,
        body: openapi.types.DocumentArtifactReprocessJobStartRequest,
    ) !openapi.ApiResponse(openapi.types.DocumentArtifactReprocessJob) {
        return try self.inner.startDocumentArtifactReprocessJob(table_name, artifact_name, body);
    }

    pub fn getDocumentArtifactReprocessJob(
        self: *AntflyClient,
        table_name: []const u8,
        artifact_name: []const u8,
        job_id: []const u8,
    ) !openapi.ApiResponse(openapi.types.DocumentArtifactReprocessJob) {
        return try self.inner.getDocumentArtifactReprocessJob(table_name, artifact_name, job_id);
    }

    pub fn advanceDocumentArtifactReprocessJob(
        self: *AntflyClient,
        table_name: []const u8,
        artifact_name: []const u8,
        job_id: []const u8,
    ) !openapi.ApiResponse(openapi.types.DocumentArtifactReprocessJob) {
        return try self.inner.advanceDocumentArtifactReprocessJob(table_name, artifact_name, job_id);
    }

    pub fn cancelDocumentArtifactReprocessJob(
        self: *AntflyClient,
        table_name: []const u8,
        artifact_name: []const u8,
        job_id: []const u8,
    ) !openapi.ApiResponse(openapi.types.DocumentArtifactReprocessJob) {
        return try self.inner.cancelDocumentArtifactReprocessJob(table_name, artifact_name, job_id);
    }

    // --- Batch operations ---

    pub fn batch(self: *AntflyClient, table_name: []const u8, body: openapi.types.BatchRequest) !openapi.ApiResponse(openapi.types.BatchResponse) {
        const table_path = try self.tablePathAlloc(table_name);
        defer self.allocator.free(table_path);
        const url = try std.fmt.allocPrint(self.allocator, "{s}{s}/batch", .{ self.inner.base_url, table_path });
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringify(self.allocator, BatchRequestWire{ .inner = body });
        defer self.allocator.free(json_body);
        const headers: ?[]const [2][]const u8 = if (self.inner.auth_header) |header| &.{header} else null;
        var raw_resp = try self.inner.http.post(url, .{ .json = json_body, .headers = headers });
        var resp = try openapi.ApiResponse(openapi.types.BatchResponse).fromResponse(self.allocator, &raw_resp);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    // --- Backup / Restore ---

    pub const RestoreOptions = struct {
        /// Stable key for safely retrying job creation after a timeout or lost
        /// response. Reusing a key with a different request returns conflict.
        idempotency_key: ?[]const u8 = null,
    };

    pub fn backupTable(self: *AntflyClient, table_name: []const u8, body: openapi.types.BackupRequest) !void {
        var resp = try self.backupTableResponse(table_name, body);
        defer resp.deinit();
        if (resp.status_code >= 300) return self.apiErrorFromResponse(&resp);
    }

    /// Keep the HTTP body on failure so callers can reconcile the logical and
    /// artifact backup IDs after an ambiguous publication. Caller owns the result.
    pub fn backupTableResponse(self: *AntflyClient, table_name: []const u8, body: openapi.types.BackupRequest) !openapi.ApiResponse(std.json.Value) {
        return if (self.catalog_scope) |scope|
            self.inner.backupNamespaceTable(scope.database, scope.namespace, table_name, body)
        else
            self.inner.backupTable(table_name, body);
    }

    pub fn restoreTable(self: *AntflyClient, table_name: []const u8, body: openapi.types.RestoreRequest) !openapi.ApiResponse(openapi.types.RestoreJob) {
        return self.restoreTableWithOptions(table_name, body, .{});
    }

    pub fn restoreTableWithOptions(self: *AntflyClient, table_name: []const u8, body: openapi.types.RestoreRequest, options: RestoreOptions) !openapi.ApiResponse(openapi.types.RestoreJob) {
        if (body.table_manifest_sha256) |pin| {
            if (body.destination_primary_key_policy_id != null or pin.len != 64 or
                std.mem.indexOfNone(u8, pin, "0123456789abcdef") != null) return error.InvalidTableManifestDigest;
        }
        if (body.destination_primary_key_policy_id) |id| {
            if (id.len != 32 or std.mem.allEqual(u8, id, '0') or std.mem.indexOfNone(u8, id, "0123456789abcdef") != null)
                return error.InvalidRestoreDestinationKeyPolicy;
        }
        var resp = try (if (self.catalog_scope) |scope| self.inner.restoreNamespaceTable(scope.database, scope.namespace, table_name, body, options.idempotency_key) else self.inner.restoreTable(table_name, body, options.idempotency_key));
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        errdefer resp.deinit();
        if (resp.status_code != 202 or resp.data == null) return error.InvalidRestoreResponse;
        const job = resp.data.?.value;
        try verifyRestoreAdmission(job, body.backup_id, "table", options.idempotency_key);
        try self.verifyRestoreTarget(table_name, job.table_name);
        if (!std.mem.eql(u8, body.table_manifest_sha256 orelse "", job.table_manifest_sha256 orelse ""))
            return error.InvalidRestoreResponse;
        if (body.destination_primary_key_policy_id) |policy| {
            try verifyDestinationPolicy(policy, job);
            try verifyNativeAdmission(job);
        }
        return resp;
    }

    /// A response mismatch leaves admission uncertain. Reconcile the original
    /// job with its idempotency key before attempting a different restore.
    pub fn verifyDestinationPolicy(expected: ?[]const u8, job: openapi.types.RestoreJob) !void {
        const policy = expected orelse return;
        const pinned = job.destination_primary_key_policy_id orelse return error.RestoreDestinationKeyPolicyMismatch;
        if (!std.mem.eql(u8, policy, pinned)) return error.RestoreDestinationKeyPolicyMismatch;
    }

    const native_digests = .{ "native_manifest_sha256", "manifest_mldsa_key_sha256", "manifest_slhdsa_key_sha256" };

    fn validNativeIdentity(value: ?[]const u8) bool {
        const hex = value orelse return false;
        return hex.len == 64 and !std.mem.allEqual(u8, hex, '0') and
            std.mem.indexOfNone(u8, hex, "0123456789abcdef") == null;
    }

    /// Restore IDs are opaque strings, including 19-digit values. Validate
    /// the wire shape without converting through a numeric representation.
    pub fn validRestoreJobId(job_id: []const u8) bool {
        return job_id.len > 0 and job_id.len <= 19 and job_id[0] != '0' and
            std.mem.indexOfNone(u8, job_id, "0123456789") == null;
    }

    fn verifyRestoreJob(job: openapi.types.RestoreJob) !void {
        if (job.table_manifest_sha256) |pin| {
            if (pin.len != 64 or std.mem.indexOfNone(u8, pin, "0123456789abcdef") != null or
                !std.mem.eql(u8, job.scope, "table") or job.native_manifest_sha256 != null or
                job.destination_primary_key_policy_id != null) return error.InvalidRestoreResponse;
        }
        // The generated OpenAPI type models both enums as strings.
        const Phase = enum { queued, running, succeeded, failed, cancelled };
        if (!validRestoreJobId(job.job_id) or std.meta.stringToEnum(Phase, job.phase) == null or
            (!std.mem.eql(u8, job.scope, "table") and !std.mem.eql(u8, job.scope, "cluster")))
            return error.InvalidRestoreResponse;
        try verifyRestoreCompletion(job);
    }

    /// Pinned table jobs record exactly one durable publication at completion.
    /// Released unpinned jobs can lack per-table checkpoints, and cluster jobs
    /// can skip existing tables. Neither may report pending durability as success.
    fn verifyRestoreCompletion(job: openapi.types.RestoreJob) !void {
        if (!std.mem.eql(u8, job.phase, "succeeded")) return;
        if (job.durability_pending_table_count != 0) return error.InvalidRestoreResponse;
        if (job.result) |result| {
            if (result != .object) return error.InvalidRestoreResponse;
            if (result.object.get("durability")) |value| {
                if (value != .string or !std.mem.eql(u8, value.string, "durable")) return error.InvalidRestoreResponse;
            }
            if (result.object.get("status")) |value| {
                if (value != .string or !std.mem.eql(u8, value.string, "completed")) return error.InvalidRestoreResponse;
            }
            inline for (.{ "failed_table_count", "durability_pending_table_count" }) |name| {
                if (result.object.get(name)) |value| {
                    if (value != .integer or value.integer != 0) return error.InvalidRestoreResponse;
                }
            }
        }
        if (job.table_manifest_sha256 == null and job.native_manifest_sha256 == null and job.destination_primary_key_policy_id == null) return;
        if (!std.mem.eql(u8, job.scope, "table") or job.cancel_requested or job.attempt_id <= 0 or
            (job.total_table_count orelse 1) != 1 or job.published_table_count != 1 or job.completed_table_count != 1)
            return error.InvalidRestoreResponse;
    }

    fn verifyRestoreAdmission(job: openapi.types.RestoreJob, backup_id: []const u8, scope: []const u8, key: ?[]const u8) !void {
        try verifyRestoreJob(job);
        if (!std.mem.eql(u8, job.backup_id, backup_id) or !std.mem.eql(u8, job.scope, scope))
            return error.InvalidRestoreResponse;
        if (key) |expected| {
            if (!std.mem.eql(u8, expected, job.idempotency_key orelse return error.InvalidRestoreResponse))
                return error.InvalidRestoreResponse;
        }
    }

    fn verifyRestoreTarget(self: *const AntflyClient, requested: []const u8, observed: ?[]const u8) !void {
        // Portable receipts may omit table_name. Signed native receipts
        // additionally require a nonempty name in verifyNativeAdmission.
        var name = observed orelse return;
        // Mirror system_catalog.Target.displayNameAlloc. Check the known
        // prefix without splitting dots that belong to a literal table name.
        if (self.catalog_scope) |scope| {
            if (!std.mem.eql(u8, scope.database, "default") or !std.mem.eql(u8, scope.namespace, "public")) {
                for ([_][]const u8{ scope.database, ".", scope.namespace, "." }) |prefix| {
                    if (!std.mem.startsWith(u8, name, prefix)) return error.InvalidRestoreResponse;
                    name = name[prefix.len..];
                }
            }
        }
        if (!std.mem.eql(u8, name, requested)) return error.InvalidRestoreResponse;
    }

    // A signed table restore must return the exact admission that can be
    // replayed after failover. Generic jobs and detached historical reads
    // intentionally have no such requirement.
    fn verifyNativeAdmission(job: openapi.types.RestoreJob) !void {
        if (std.mem.trim(u8, job.table_name orelse "", " \r\n\t").len == 0) return error.InvalidRestoreResponse;
        if ((job.manifest_policy_generation orelse 0) == 0 or !validNativeIdentity(job.manifest_repository_id))
            return error.RestoreManifestPolicyMismatch;
        const empty_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        inline for (native_digests) |name| {
            const digest = @field(job, name);
            if (!validNativeIdentity(digest) or std.mem.eql(u8, digest.?, empty_sha256))
                return error.RestoreManifestPolicyMismatch;
        }
    }

    /// Compare each observation with the accepted job, including after a
    /// worker change. A new attempt may advance without changing admission.
    pub fn verifyRestoreProgress(initial: openapi.types.RestoreJob, observed: openapi.types.RestoreJob) !void {
        try verifyRestoreJob(initial);
        try verifyRestoreJob(observed);
        // The same idempotency key derives the same job ID even after a
        // terminal record expires. A new admission has a new creation time.
        if (initial.created_at_ms != observed.created_at_ms or
            !std.mem.eql(u8, initial.job_id, observed.job_id) or
            !std.mem.eql(u8, initial.backup_id, observed.backup_id) or
            !std.mem.eql(u8, initial.table_manifest_sha256 orelse "", observed.table_manifest_sha256 orelse "") or
            !std.mem.eql(u8, initial.scope, observed.scope) or
            !std.mem.eql(u8, initial.table_name orelse "", observed.table_name orelse "") or
            !std.mem.eql(u8, initial.idempotency_key orelse "", observed.idempotency_key orelse ""))
            return error.InvalidRestoreResponse;
        const policy = initial.destination_primary_key_policy_id orelse {
            if (observed.destination_primary_key_policy_id != null) return error.RestoreDestinationKeyPolicyMismatch;
            return;
        };
        try verifyDestinationPolicy(policy, observed);
        if (initial.manifest_policy_generation != observed.manifest_policy_generation)
            return error.RestoreManifestPolicyMismatch;
        inline for (native_digests ++ .{"manifest_repository_id"}) |name| {
            const expected = @field(initial, name) orelse return error.RestoreManifestPolicyMismatch;
            if (!std.mem.eql(u8, expected, @field(observed, name) orelse ""))
                return error.RestoreManifestPolicyMismatch;
        }
    }

    pub fn clusterBackup(self: *AntflyClient, body: openapi.types.ClusterBackupRequest) !openapi.ApiResponse(openapi.types.ClusterBackupResponse) {
        var resp = try self.inner.backup(body);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        errdefer resp.deinit();
        if (resp.data == null or !std.mem.eql(u8, resp.data.?.value.backup_id, body.backup_id))
            return error.InvalidBackupResponse;
        return resp;
    }

    pub fn clusterRestore(self: *AntflyClient, body: openapi.types.ClusterRestoreRequest) !openapi.ApiResponse(openapi.types.RestoreJob) {
        return self.clusterRestoreWithOptions(body, .{});
    }

    pub fn clusterRestoreWithOptions(self: *AntflyClient, body: openapi.types.ClusterRestoreRequest, options: RestoreOptions) !openapi.ApiResponse(openapi.types.RestoreJob) {
        var resp = try self.inner.restore(body, options.idempotency_key);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        errdefer resp.deinit();
        if (resp.status_code != 202 or resp.data == null) return error.InvalidRestoreResponse;
        const job = resp.data.?.value;
        try verifyRestoreAdmission(job, body.backup_id, "cluster", options.idempotency_key);
        return resp;
    }

    pub fn getRestoreJob(self: *AntflyClient, job_id: []const u8) !openapi.ApiResponse(openapi.types.RestoreJob) {
        var resp = try self.getRestoreJobResponse(job_id);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    /// Returns the restore status response without converting non-success
    /// statuses so callers can honor the endpoint's retry contract.
    pub fn getRestoreJobResponse(self: *AntflyClient, job_id: []const u8) !openapi.ApiResponse(openapi.types.RestoreJob) {
        if (!validRestoreJobId(job_id)) return error.InvalidRestoreJobId;
        return checkedRestoreJob(job_id, try self.inner.getRestoreJob(job_id));
    }

    /// Keep the same single-request and identity checks as getRestoreJobResponse
    /// while bounding a waiter's HTTP request by the remaining poll budget.
    pub fn getRestoreJobResponseWithTimeout(self: *AntflyClient, job_id: []const u8, timeout_ms: u64) !openapi.ApiResponse(openapi.types.RestoreJob) {
        if (timeout_ms == 0) return error.Timeout;
        if (!validRestoreJobId(job_id)) return error.InvalidRestoreJobId;
        const encoded = try httpx.PercentEncoding.encode(self.allocator, job_id);
        defer self.allocator.free(encoded);
        const url = try std.fmt.allocPrint(self.allocator, "{s}/db/v1/restore/jobs/{s}", .{ self.inner.base_url, encoded });
        defer self.allocator.free(url);
        const headers: ?[]const [2][]const u8 = if (self.inner.auth_header) |*header| @as(*const [1][2][]const u8, header) else null;
        var raw = try self.inner.http.get(url, .{
            .headers = headers,
            .timeout_ms = timeout_ms,
            .max_retries = 0,
            .follow_redirects = false,
            .cookies_enabled = false,
        });
        return checkedRestoreJob(job_id, try openapi.ApiResponse(openapi.types.RestoreJob).fromResponse(self.allocator, &raw));
    }

    fn checkedRestoreJob(job_id: []const u8, response: openapi.ApiResponse(openapi.types.RestoreJob)) !openapi.ApiResponse(openapi.types.RestoreJob) {
        var resp = response;
        errdefer resp.deinit();
        // Preserve status and body for the caller's retry/diagnostic policy.
        if (resp.status_code >= 300) return resp;
        if (resp.status_code != 200 or resp.data == null) return error.InvalidRestoreResponse;
        const job = resp.data.?.value;
        try verifyRestoreJob(job);
        if (!std.mem.eql(u8, job.job_id, job_id)) return error.InvalidRestoreResponse;
        return resp;
    }

    pub fn cancelRestoreJob(self: *AntflyClient, job_id: []const u8) !openapi.ApiResponse(openapi.types.RestoreJob) {
        if (!validRestoreJobId(job_id)) return error.InvalidRestoreJobId;
        var resp = try checkedRestoreJob(job_id, try self.inner.cancelRestoreJob(job_id));
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    pub fn listBackups(self: *AntflyClient, params: openapi.client.ListBackupsParams) !openapi.ApiResponse(openapi.types.BackupListResponse) {
        var resp = try self.inner.listBackups(params);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    // --- Agents ---

    pub fn retrievalAgent(self: *AntflyClient, body: openapi.types.RetrievalAgentRequest) !openapi.client.RawResponse {
        const url = try std.fmt.allocPrint(self.allocator, "{s}/db/v1/agents/retrieval", .{self.inner.base_url});
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringify(self.allocator, body);
        defer self.allocator.free(json_body);
        var auth_headers: ?[1][2][]const u8 = null;
        if (self.inner.auth_header) |h| auth_headers = .{h};

        var resp = try self.inner.http.post(url, .{
            .json = json_body,
            .headers = if (auth_headers) |*h| h[0..] else null,
            .timeout_ms = bounded_agent_timeout_ms,
        });
        defer resp.deinit();
        return .{
            .status_code = resp.status.code,
            .body = if (resp.body) |b| (self.allocator.dupe(u8, b) catch null) else null,
            .content_type = if (resp.contentType()) |ct| (self.allocator.dupe(u8, ct) catch null) else null,
            .allocator = self.allocator,
        };
    }

    /// Execute a retrieval-agent request while forwarding response bytes as
    /// they arrive. The returned response owns only its status metadata; the
    /// body has already been written to `writer`.
    pub fn retrievalAgentToWriter(
        self: *AntflyClient,
        body: openapi.types.RetrievalAgentRequest,
        writer: anytype,
    ) !openapi.client.RawResponse {
        const url = try std.fmt.allocPrint(self.allocator, "{s}/db/v1/agents/retrieval", .{self.inner.base_url});
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringify(self.allocator, body);
        defer self.allocator.free(json_body);
        var auth_headers: ?[1][2][]const u8 = null;
        if (self.inner.auth_header) |h| auth_headers = .{h};

        var resp = try self.inner.http.requestToWriter(.POST, url, .{
            .json = json_body,
            .headers = if (auth_headers) |*h| h[0..] else null,
            .timeout_ms = bounded_agent_timeout_ms,
        }, writer, null, null);
        defer resp.deinit();
        return .{
            .status_code = resp.status.code,
            .content_type = if (resp.contentType()) |ct| (self.allocator.dupe(u8, ct) catch null) else null,
            .allocator = self.allocator,
        };
    }

    pub fn researchAgent(self: *AntflyClient, body: openapi.types.ResearchAgentRequest) !openapi.client.RawResponse {
        const url = try std.fmt.allocPrint(self.allocator, "{s}/db/v1/agents/research", .{self.inner.base_url});
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringify(self.allocator, body);
        defer self.allocator.free(json_body);
        var auth_headers: ?[1][2][]const u8 = null;
        if (self.inner.auth_header) |h| auth_headers = .{h};
        var resp = try self.inner.http.post(url, .{
            .json = json_body,
            .headers = if (auth_headers) |*h| h[0..] else null,
            .timeout_ms = research_agent_timeout_ms,
        });
        defer resp.deinit();
        return .{
            .status_code = resp.status.code,
            .body = if (resp.body) |b| (self.allocator.dupe(u8, b) catch null) else null,
            .content_type = if (resp.contentType()) |ct| (self.allocator.dupe(u8, ct) catch null) else null,
            .allocator = self.allocator,
        };
    }

    /// Execute a research-agent request while forwarding SSE bytes as they
    /// arrive. The body has already been written to `writer`.
    pub fn researchAgentToWriter(
        self: *AntflyClient,
        body: openapi.types.ResearchAgentRequest,
        writer: anytype,
    ) !openapi.client.RawResponse {
        const url = try std.fmt.allocPrint(self.allocator, "{s}/db/v1/agents/research", .{self.inner.base_url});
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringify(self.allocator, body);
        defer self.allocator.free(json_body);
        var auth_headers: ?[1][2][]const u8 = null;
        if (self.inner.auth_header) |h| auth_headers = .{h};
        var resp = try self.inner.http.requestToWriter(.POST, url, .{
            .json = json_body,
            .headers = if (auth_headers) |*h| h[0..] else null,
            .timeout_ms = research_agent_timeout_ms,
        }, writer, null, null);
        defer resp.deinit();
        return .{
            .status_code = resp.status.code,
            .content_type = if (resp.contentType()) |ct| (self.allocator.dupe(u8, ct) catch null) else null,
            .allocator = self.allocator,
        };
    }

    /// Start or advance a durable research job. Both may run model phases, so
    /// they use the research timeout. A 409 (another advance holds the lease)
    /// is returned to the caller rather than treated as an error.
    fn researchJobPost(self: *AntflyClient, url: []const u8, json_body: ?[]const u8) !openapi.ApiResponse(openapi.types.ResearchJob) {
        var auth_headers: ?[1][2][]const u8 = null;
        if (self.inner.auth_header) |h| auth_headers = .{h};
        var resp = try self.inner.http.post(url, .{
            .json = json_body,
            .headers = if (auth_headers) |*h| h[0..] else null,
            .timeout_ms = research_agent_timeout_ms,
        });
        var parsed = try openapi.ApiResponse(openapi.types.ResearchJob).fromResponse(self.allocator, &resp);
        if (parsed.status_code >= 300 and parsed.status_code != 409) {
            defer parsed.deinit();
            return self.apiErrorFromResponse(&parsed);
        }
        return parsed;
    }

    pub fn startResearchJob(self: *AntflyClient, body: openapi.types.ResearchJobStartRequest) !openapi.ApiResponse(openapi.types.ResearchJob) {
        const url = try std.fmt.allocPrint(self.allocator, "{s}/db/v1/agents/research/jobs", .{self.inner.base_url});
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringify(self.allocator, body);
        defer self.allocator.free(json_body);
        return self.researchJobPost(url, json_body);
    }

    pub fn advanceResearchJob(self: *AntflyClient, job_id: []const u8, max_phases: ?i64) !openapi.ApiResponse(openapi.types.ResearchJob) {
        const encoded_job_id = try httpx.PercentEncoding.encode(self.allocator, job_id);
        defer self.allocator.free(encoded_job_id);
        const url = try std.fmt.allocPrint(self.allocator, "{s}/db/v1/agents/research/jobs/{s}/advance", .{ self.inner.base_url, encoded_job_id });
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringify(self.allocator, openapi.types.ResearchJobAdvanceRequest{ .max_phases = max_phases });
        defer self.allocator.free(json_body);
        return self.researchJobPost(url, json_body);
    }

    pub fn getResearchJob(self: *AntflyClient, job_id: []const u8) !openapi.ApiResponse(openapi.types.ResearchJob) {
        var resp = try self.inner.getResearchJob(job_id);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    pub fn cancelResearchJob(self: *AntflyClient, job_id: []const u8) !openapi.ApiResponse(openapi.types.ResearchJob) {
        var resp = try self.inner.cancelResearchJob(job_id);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    pub fn queryBuilder(self: *AntflyClient, body: openapi.types.QueryBuilderRequest) !openapi.ApiResponse(openapi.types.QueryBuilderResult) {
        return self.queryBuilderWithTimeout(body, bounded_agent_timeout_ms);
    }

    /// Planning performs bounded model/tool rounds like retrieval. Keep its
    /// transport lifetime independent of ordinary short metadata requests,
    /// while allowing a caller's smaller end-to-end budget to remain binding.
    pub fn queryBuilderWithTimeout(self: *AntflyClient, body: openapi.types.QueryBuilderRequest, timeout_ms: u64) !openapi.ApiResponse(openapi.types.QueryBuilderResult) {
        const url = try std.fmt.allocPrint(self.allocator, "{s}/db/v1/agents/query-builder", .{self.inner.base_url});
        defer self.allocator.free(url);
        const json_body = try httpx.json.Json.stringifyRequest(self.allocator, body);
        defer self.allocator.free(json_body);
        const headers: ?[]const [2][]const u8 = if (self.inner.auth_header) |*header|
            @as(*const [1][2][]const u8, header)
        else
            null;
        var response = try self.inner.http.post(url, .{
            .json = json_body,
            .headers = headers,
            .timeout_ms = @max(timeout_ms, 1),
            .max_retries = 0,
        });
        var resp = try openapi.ApiResponse(openapi.types.QueryBuilderResult).fromResponse(self.allocator, &response);
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    // --- Internal / Admin ---

    pub fn getStatus(self: *AntflyClient) !openapi.ApiResponse(openapi.types.ClusterStatus) {
        var resp = try self.inner.getStatus();
        if (resp.status_code >= 300) {
            defer resp.deinit();
            return self.apiErrorFromResponse(&resp);
        }
        return resp;
    }

    // --- Helpers ---

    fn apiErrorFromResponse(self: *AntflyClient, resp: anytype) error{ ApiError, OutOfMemory } {
        if (self.error_reporter) |report| {
            report(resp.status_code, resp.err_body);
            return error.ApiError;
        }
        const msg = resp.err_body orelse "unknown error";
        std.debug.print("API error {d}: {s}\n", .{ resp.status_code, msg });
        return error.ApiError;
    }
};

pub fn normalizeBaseUrl(allocator: std.mem.Allocator, base_url: []const u8) ![]const u8 {
    const trimmed = trimRightSlash(base_url);
    if (std.mem.endsWith(u8, trimmed, "/db/v1")) {
        return try allocator.dupe(u8, trimmed[0 .. trimmed.len - "/db/v1".len]);
    }
    if (std.mem.endsWith(u8, trimmed, "/auth/v1")) {
        return try allocator.dupe(u8, trimmed[0 .. trimmed.len - "/auth/v1".len]);
    }
    if (std.mem.endsWith(u8, trimmed, "/ai/v1")) {
        return try allocator.dupe(u8, trimmed[0 .. trimmed.len - "/ai/v1".len]);
    }
    return try allocator.dupe(u8, trimmed);
}

const BatchRequestWire = struct {
    inner: openapi.types.BatchRequest,

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        try jw.beginObject();
        if (self.inner.inserts) |inserts| {
            try jw.objectField("inserts");
            try jw.write(inserts);
        }
        if (self.inner.deletes) |deletes| {
            try jw.objectField("deletes");
            try jw.write(deletes);
        }
        if (self.inner.transforms) |transforms| {
            try jw.objectField("transforms");
            try jw.write(transforms);
        }
        if (self.inner.sync_level) |sync_level| {
            try jw.objectField("sync_level");
            try jw.write(sync_level);
        }
        try jw.endObject();
    }
};

fn trimRightSlash(value: []const u8) []const u8 {
    var end = value.len;
    while (end > 0 and value[end - 1] == '/') : (end -= 1) {}
    return value[0..end];
}

fn base64Encode(allocator: std.mem.Allocator, input: []const u8) ![]const u8 {
    const encoder = std.base64.standard.Encoder;
    const len = encoder.calcSize(input.len);
    const buf = try allocator.alloc(u8, len);
    _ = encoder.encode(buf, input);
    return buf;
}

test "AntflyClient compiles" {
    _ = AntflyClient;
    _ = ApiError;
}

test "backup and restore client compares admission against the public destination" {
    const alloc = std.testing.allocator;
    var http = httpx.Client.initWithConfig(alloc, std.testing.io, .{});
    defer http.deinit();
    var client = try AntflyClient.init(alloc, &http, "http://127.0.0.1:8080");
    defer client.deinit();

    try client.verifyRestoreTarget("sales.docs", null);
    try client.verifyRestoreTarget("sales.docs", "sales.docs");
    try std.testing.expectError(error.InvalidRestoreResponse, client.verifyRestoreTarget("sales.docs", "docs"));
    client.catalog_scope = .{};
    try client.verifyRestoreTarget("docs", "docs");
    try std.testing.expectError(error.InvalidRestoreResponse, client.verifyRestoreTarget("docs", "default.public.docs"));
    client.catalog_scope = .{ .database = "sales" };
    try client.verifyRestoreTarget("q1.docs", "sales.public.q1.docs");
    try std.testing.expectError(error.InvalidRestoreResponse, client.verifyRestoreTarget("q1.docs", "q1.docs"));
    try std.testing.expectError(error.InvalidRestoreResponse, client.verifyRestoreTarget("q1.docs", "other.public.q1.docs"));
    client.catalog_scope = .{ .namespace = "internal" };
    try client.verifyRestoreTarget("docs", "default.internal.docs");
    try std.testing.expectError(error.InvalidRestoreResponse, client.verifyRestoreTarget("docs", "default.internal.other"));
}

fn restoreJobForTest() openapi.types.RestoreJob {
    return .{
        .job_id = "9007199254740993",
        .idempotency_key = "retained",
        .attempt_id = 1,
        .scope = "cluster",
        .backup_id = "daily",
        .phase = "running",
        .cancel_requested = false,
        .durability_pending_table_count = 0,
        .published_table_count = 0,
        .completed_table_count = 0,
        .created_at_ms = 100,
        .updated_at_ms = 100,
    };
}

fn restoreResponseForTest(status: u16, job: openapi.types.RestoreJob) !openapi.ApiResponse(openapi.types.RestoreJob) {
    const alloc = std.testing.allocator;
    const bytes = try std.json.Stringify.valueAlloc(alloc, job, .{});
    defer alloc.free(bytes);
    return .{
        .allocator = alloc,
        .status_code = status,
        .data = try std.json.parseFromSlice(openapi.types.RestoreJob, alloc, bytes, .{ .allocate = .alloc_always }),
    };
}

test "backup and restore client requires opaque resumable job IDs" {
    var job = restoreJobForTest();
    for ([_][]const u8{ "1", "9007199254740993", "9223372036854775807", "9999999999999999999" }) |id| {
        try std.testing.expect(AntflyClient.validRestoreJobId(id));
        job.job_id = id;
        try AntflyClient.verifyRestoreAdmission(job, "daily", "cluster", "retained");
        var status = try AntflyClient.checkedRestoreJob(id, try restoreResponseForTest(200, job));
        defer status.deinit();
        try std.testing.expectEqualStrings(id, status.data.?.value.job_id);
    }
    for ([_][]const u8{ "", "0", "01", "-1", "+1", "1 ", "1\n", "1/2", "1e4", "18446744073709551615" }) |id| {
        try std.testing.expect(!AntflyClient.validRestoreJobId(id));
        job.job_id = id;
        try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.verifyRestoreAdmission(job, "daily", "cluster", "retained"));
        try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.checkedRestoreJob(id, try restoreResponseForTest(200, job)));
    }
}

test "backup and restore client requires durable pinned publication" {
    const verify = AntflyClient.verifyRestoreJob;
    const pin: [64]u8 = @splat('a');
    const policy: [32]u8 = @splat('b');
    const table: openapi.types.RestoreJob = .{
        .job_id = "1",
        .attempt_id = 1,
        .scope = "table",
        .table_name = "docs",
        .backup_id = "daily",
        .phase = "succeeded",
        .cancel_requested = false,
        .durability_pending_table_count = 0,
        .published_table_count = 1,
        .completed_table_count = 1,
        .created_at_ms = 1,
        .updated_at_ms = 2,
    };
    var portable = table;
    portable.table_manifest_sha256 = &pin;
    var native = table;
    native.native_manifest_sha256 = &pin;
    native.destination_primary_key_policy_id = &policy;
    for ([_]openapi.types.RestoreJob{ portable, native }) |job| {
        try verify(job);
        inline for (.{ "attempt_id", "published_table_count", "completed_table_count" }) |field| {
            var incomplete = job;
            @field(incomplete, field) = 0;
            try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.verifyRestoreAdmission(incomplete, "daily", "table", null));
            try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.checkedRestoreJob(job.job_id, try restoreResponseForTest(200, incomplete)));
            try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.verifyRestoreProgress(job, incomplete));
            try std.testing.expectError(error.InvalidRestoreResponse, verify(incomplete));
        }
        var cancelled = job;
        cancelled.cancel_requested = true;
        try std.testing.expectError(error.InvalidRestoreResponse, verify(cancelled));
        cancelled.phase = "cancelled";
        try verify(cancelled);
        var other = job;
        other.total_table_count = 2;
        try std.testing.expectError(error.InvalidRestoreResponse, verify(other));
    }

    var historical = table;
    historical.completed_table_count = 0;
    historical.published_table_count = 0;
    try verify(historical);
    var cluster = table;
    cluster.scope = "cluster";
    cluster.table_name = null;
    cluster.total_table_count = 3;
    cluster.completed_table_count = 2;
    cluster.published_table_count = 2;
    try verify(cluster);
    cluster.durability_pending_table_count = 1;
    try std.testing.expectError(error.InvalidRestoreResponse, verify(cluster));
    cluster.durability_pending_table_count = 0;
    for ([_][]const u8{ "{\"status\":\"partial\"}", "{\"failed_table_count\":1}", "{\"durability_pending_table_count\":1}" }) |raw| {
        var result = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, raw, .{});
        defer result.deinit();
        cluster.result = result.value;
        try std.testing.expectError(error.InvalidRestoreResponse, verify(cluster));
    }
    var pending = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, "{\"restore\":\"committed\",\"durability\":\"pending\"}", .{});
    defer pending.deinit();
    native.result = pending.value;
    try std.testing.expectError(error.InvalidRestoreResponse, verify(native));
}

test "backup and restore client validates admission and detached status phases" {
    var job = restoreJobForTest();
    for ([_][]const u8{ "queued", "running", "succeeded", "failed", "cancelled" }) |phase| {
        job.phase = phase;
        try AntflyClient.verifyRestoreAdmission(job, "daily", "cluster", "retained");
        var status = try AntflyClient.checkedRestoreJob(job.job_id, try restoreResponseForTest(200, job));
        defer status.deinit();
        try std.testing.expectEqualStrings(phase, status.data.?.value.phase);
    }
    for ([_][]const u8{ "", "rejected", "canceled", "SUCCEEDED" }) |phase| {
        job.phase = phase;
        try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.verifyRestoreAdmission(job, "daily", "cluster", "retained"));
        try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.checkedRestoreJob(job.job_id, try restoreResponseForTest(200, job)));
        try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.verifyRestoreProgress(restoreJobForTest(), job));
    }
}

test "backup and restore client rejects malformed success while preserving HTTP failures" {
    const alloc = std.testing.allocator;
    var job = restoreJobForTest();
    try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.checkedRestoreJob("42", try restoreResponseForTest(200, job)));
    try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.checkedRestoreJob(job.job_id, try restoreResponseForTest(202, job)));
    for ([_]u16{ 200, 204 }) |code| {
        try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.checkedRestoreJob(job.job_id, .{ .allocator = alloc, .status_code = code }));
    }
    job.scope = "unknown";
    try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.checkedRestoreJob(job.job_id, try restoreResponseForTest(200, job)));
    for ([_]u16{ 403, 404, 503 }) |code| {
        var response = try AntflyClient.checkedRestoreJob(job.job_id, .{ .allocator = alloc, .status_code = code, .err_body = try alloc.dupe(u8, "detail") });
        defer response.deinit();
        try std.testing.expectEqual(code, response.status_code);
        try std.testing.expectEqualStrings("detail", response.err_body.?);
    }
}

test "backup and restore client pins the exact staged manifest on every poll" {
    var initial = restoreJobForTest();
    initial.scope = "table";
    initial.table_name = "docs";
    initial.table_manifest_sha256 = &@as([64]u8, @splat('a'));
    var observed = initial;
    observed.attempt_id += 1;
    try AntflyClient.verifyRestoreProgress(initial, observed);
    for ([_]?[]const u8{ null, "", &@as([64]u8, @splat('b')), &@as([64]u8, @splat('A')) }) |changed| {
        observed.table_manifest_sha256 = changed;
        try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.verifyRestoreProgress(initial, observed));
    }
}

test "backup and restore client distinguishes worker handoff from a reused admission key" {
    const accepted = restoreJobForTest();
    var completed = accepted;
    completed.attempt_id += 1;
    completed.updated_at_ms = 200;
    completed.phase = "succeeded";
    try AntflyClient.verifyRestoreProgress(accepted, completed);
    for ([_]i64{ 90, 110 }) |created| {
        completed.created_at_ms = created;
        try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.verifyRestoreProgress(accepted, completed));
    }
}

test "normalizeBaseUrl accepts local and CloudAF URLs" {
    const alloc = std.testing.allocator;

    const local_root = try normalizeBaseUrl(alloc, "http://localhost:8080");
    defer alloc.free(local_root);
    try std.testing.expectEqualStrings("http://localhost:8080", local_root);

    const local_api = try normalizeBaseUrl(alloc, "http://localhost:8080/db/v1/");
    defer alloc.free(local_api);
    try std.testing.expectEqualStrings("http://localhost:8080", local_api);

    const local_auth = try normalizeBaseUrl(alloc, "http://localhost:8080/auth/v1");
    defer alloc.free(local_auth);
    try std.testing.expectEqualStrings("http://localhost:8080", local_auth);

    const local_ai = try normalizeBaseUrl(alloc, "http://localhost:8080/ai/v1");
    defer alloc.free(local_ai);
    try std.testing.expectEqualStrings("http://localhost:8080", local_ai);

    const cloud_root = try normalizeBaseUrl(alloc, "https://platform.antfly.io/cloud/v1/instance");
    defer alloc.free(cloud_root);
    try std.testing.expectEqualStrings("https://platform.antfly.io/cloud/v1/instance", cloud_root);

    const cloud_api = try normalizeBaseUrl(alloc, "https://platform.antfly.io/cloud/v1/instance/db/v1");
    defer alloc.free(cloud_api);
    try std.testing.expectEqualStrings("https://platform.antfly.io/cloud/v1/instance", cloud_api);
}
