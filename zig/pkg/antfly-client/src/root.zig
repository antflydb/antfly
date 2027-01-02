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
pub const openapi = @import("antfly_client_openapi");
pub const httpx = @import("httpx");

pub const AntflyClient = @import("client.zig").AntflyClient;
pub const ApiError = @import("client.zig").ApiError;

/// Re-export generated types for convenience.
pub const types = openapi.types;

test "antfly client pkg compiles" {
    _ = AntflyClient;
    _ = ApiError;
    _ = types;
    _ = @import("client.zig");
}

test "empty success statuses release the body without calling the union parser" {
    const Payload = union(enum) {
        value: u8,

        pub fn parseResponse(_: std.mem.Allocator, _: u16, _: []const u8) !std.json.Parsed(@This()) {
            return error.UnexpectedBody;
        }
    };
    const allocator = std.testing.allocator;
    for ([_]u16{ 204, 205 }) |status| {
        var response = httpx.Response.init(allocator, status);
        response.body = try allocator.dupe(u8, "ignored");
        response.body_owned = true;
        var result = try openapi.ApiResponse(Payload).fromResponse(allocator, &response);
        defer result.deinit();
        try std.testing.expectEqual(status, result.status_code);
        try std.testing.expect(result.data == null and result.err_body == null);
        try std.testing.expect(response.body == null);
    }
}

test "artifact model client distinguishes immediate and queued changes without replay" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Assert = struct {
        fn request(info: httpx.testing_mod.RequestInfo) !void {
            var body = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, info.body, .{});
            defer body.deinit();
            const fields = body.value.object;
            try std.testing.expectEqualStrings("reviewer", fields.get("role").?.string);
            try std.testing.expectEqualStrings("openai", fields.get("provider").?.string);
            try std.testing.expectEqualStrings("next", fields.get("model").?.string);
            try std.testing.expect(!fields.contains("revision"));
            if (fields.get("reprocess")) |options| {
                try std.testing.expectEqualStrings("previous_model", options.object.get("selection").?.string);
            }
        }
    };
    const job: types.DocumentArtifactReprocessJob = .{
        .selection = "previous_model",
        .job_id = 23,
        .attempt_id = 0,
        .table_name = "docs",
        .artifact_name = "advice",
        .phase = "queued",
        .reprocess_status = "in_progress",
        .from_key = "",
        .to_key = "",
        .limit = 10,
        .scanned = 0,
        .reprocessed = 0,
        .skipped = 0,
        .failed = 0,
        .pending_shards = 0,
        .failures = &.{},
        .shard_cursors = &.{},
        .cancel_requested = false,
        .created_at_millis = 1,
        .last_updated_at_millis = 1,
        .expires_at_millis = 2,
    };
    const queued = try std.json.Stringify.valueAlloc(alloc, job, .{});
    defer alloc.free(queued);
    var invalid = job;
    invalid.job_id = 0;
    const malformed = try std.json.Stringify.valueAlloc(alloc, invalid, .{});
    defer alloc.free(malformed);
    const cases = [_]struct { status: u16, body: []const u8, invalid: bool = false }{
        .{ .status = 200, .body = "{}" },
        .{ .status = 202, .body = queued },
        .{ .status = 200, .body = queued, .invalid = true },
        .{ .status = 202, .body = "{}", .invalid = true },
        .{ .status = 202, .body = malformed, .invalid = true },
        .{ .status = 204, .body = "", .invalid = true },
        .{ .status = 503, .body = "{\"message\":\"unknown commit\"}" },
    };
    for (cases) |case| {
        const status = case.status;
        const body = case.body;
        var server = try httpx.TestServer.start(alloc, io, &.{.{
            .method = .PATCH,
            .path = "/db/v1/tables/docs/artifacts/advice/enrichment",
            .respond = .{ .status = status, .body = body },
            .assert_request = Assert.request,
        }});
        defer server.deinit();
        var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
        defer serving.cancel(io) catch {};
        var http = httpx.Client.initWithConfig(alloc, io, .{
            .retry_policy = .{ .retry_only_idempotent = false, .max_retries = 3, .initial_delay_ms = 0 },
            .timeouts = .{ .request_ms = 1000 },
        });
        defer http.deinit();
        var client = try AntflyClient.init(alloc, &http, server.baseUrl());
        defer client.deinit();
        const request: types.ArtifactModelReplacement = .{
            .role = "reviewer",
            .provider = "openai",
            .model = "next",
            .reprocess = if (status == 200) null else .{ .selection = "previous_model" },
        };
        if (case.invalid) {
            try std.testing.expectError(error.InvalidApiResponse, client.replaceArtifactModel("docs", "advice", request));
        } else {
            var response = try client.replaceArtifactModel("docs", "advice", request);
            defer response.deinit();
            try std.testing.expectEqual(status, response.status_code);
            switch (status) {
                200 => try std.testing.expect(response.data.?.value == .status_200),
                202 => {
                    const accepted = response.data.?.value.status_202;
                    try std.testing.expectEqual(job.job_id, accepted.job_id);
                    try std.testing.expectEqualStrings("previous_model", accepted.selection.?);
                    try std.testing.expectEqualStrings(job.reprocess_status, accepted.reprocess_status);
                },
                else => try std.testing.expectEqualStrings(body, response.err_body.?),
            }
        }
        try serving.await(io);
        try std.testing.expectEqual(@as(usize, 1), server.route_hits[0]);
    }
}

test "SQL client preserves typed parameters receipts and forbids replay" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Assert = struct {
        fn request(info: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer secret", info.header("Authorization").?);
            var body = try std.json.parseFromSlice(types.SQLRequest, std.testing.allocator, info.body, .{ .parse_numbers = false });
            defer body.deinit();
            try std.testing.expectEqualStrings("SELECT id FROM things WHERE id=$1", body.value.statement);
            try std.testing.expectEqualStrings("9007199254740993", body.value.parameters.?[0].number_string);
            try std.testing.expectEqualStrings("explicit", body.value.database.?);
            try std.testing.expectEqualStrings("app", body.value.namespace.?);
        }
    };
    const cases = [_]struct { status: u16, body: []const u8, malformed: bool = false }{
        .{ .status = 200, .body = "{\"columns\":[{\"name\":\"id\",\"type\":\"integer\"}],\"rows\":[[\"9007199254740993\"]],\"rows_affected\":0,\"command_tag\":\"SELECT\"}" },
        .{ .status = 503, .body = "{\"code\":\"40003\",\"message\":\"unknown commit\",\"transaction_id\":\"0123456789abcdef0123456789abcdef\",\"retryable\":false}" },
        .{ .status = 200, .body = "{\"columns\":[],\"rows\":[[1]],\"rows_affected\":0,\"command_tag\":\"SELECT\"}", .malformed = true },
    };
    for (cases) |case| for ([_]bool{ false, true }) |generated| {
        // The generated type decoder intentionally leaves ordinal semantic
        // validation to the convenience method, but replay policy is shared.
        if (generated and case.malformed) continue;
        var server = try httpx.TestServer.start(alloc, io, &.{.{ .method = .POST, .path = "/db/v1/sql", .respond = .{ .status = case.status, .body = case.body }, .assert_request = Assert.request }});
        defer server.deinit();
        var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
        defer serving.cancel(io) catch {};
        var http = httpx.Client.initWithConfig(alloc, io, .{
            .retry_policy = .{ .retry_only_idempotent = false, .max_retries = 3, .initial_delay_ms = 0 },
            .timeouts = .{ .request_ms = 1000 },
        });
        defer http.deinit();
        var client = try AntflyClient.init(alloc, &http, server.baseUrl());
        defer client.deinit();
        try client.setBearer("secret");
        client.catalog_scope = .{ .database = "fallback", .namespace = "app" };
        const request: types.SQLRequest = .{ .statement = "SELECT id FROM things WHERE id=$1", .parameters = &.{.{ .number_string = "9007199254740993" }}, .database = "explicit" };
        if (case.malformed) {
            try std.testing.expectError(error.InvalidApiResponse, client.executeSQL(request));
        } else {
            var raw_request = request;
            raw_request.namespace = "app";
            var response = try if (generated) client.inner.executeSQL(raw_request) else client.executeSQL(request);
            defer response.deinit();
            try std.testing.expectEqual(case.status, response.status_code);
            if (case.status == 200) {
                try std.testing.expectEqualStrings("9007199254740993", response.data.?.value.rows[0][0].string);
            } else {
                try std.testing.expectEqualStrings(case.body, response.err_body.?);
            }
        }
        try serving.await(io);
        try std.testing.expectEqual(@as(usize, 1), server.route_hits[0]);
    };
}

test "get index response timeout bounds the complete HTTP request" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    const Assert = struct {
        var test_io: std.Io = undefined;

        fn request(info: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqual(httpx.Method.GET, info.method);
            try std.testing.expectEqualStrings("/db/v1/tables/docs/indexes/dense", info.path);
            try std.testing.expectEqualStrings("Bearer test-token", info.header("Authorization").?);
            // Keep the server response beyond the per-request budget. The
            // client watchdog runs on the concurrent I/O worker.
            try test_io.sleep(std.Io.Duration.fromMilliseconds(200), .awake);
        }
    };
    Assert.test_io = io;

    var server = try httpx.TestServer.start(allocator, io, &.{.{
        .method = .GET,
        .path = "/db/v1/tables/docs/indexes/dense",
        .respond = .{ .body = "{}" },
        .assert_request = Assert.request,
    }});
    defer server.deinit();

    var http = httpx.Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .retry_policy = .{ .max_retries = 0 },
    });
    defer http.deinit();
    var client = try AntflyClient.init(allocator, &http, server.baseUrl());
    defer client.deinit();
    try client.setBearer("test-token");

    var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
    defer serving.cancel(io) catch {};
    try std.testing.expectError(error.Timeout, client.getIndexResponseWithTimeout("docs", "dense", 50));
    // The deadline may expire before connect or before any request bytes reach
    // the server. Join its cancellation after observing the client outcome;
    // never wait indefinitely in accept or race a worker's publication flag.
    serving.cancel(io) catch |err| switch (err) {
        error.Canceled, error.EmptyRequest, error.MalformedRequest, error.SendFailed => {},
        // Authentication/path assertions remain failures even during timeout.
        else => return err,
    };
    try std.testing.expect(server.route_hits[0] <= 1);
}

test "SQL prepared client forbids replay and preserves exact owner identity" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const id = "0123456789abcdef0123456789abcdef";
    inline for (.{ "prepare", "execute", "close" }) |operation| {
        const path = if (comptime std.mem.eql(u8, operation, "prepare")) "/db/v1/sql/prepared" else if (comptime std.mem.eql(u8, operation, "execute")) "/db/v1/sql/prepared/" ++ id ++ "/execute" else "/db/v1/sql/prepared/" ++ id;
        const method: httpx.Method = if (comptime std.mem.eql(u8, operation, "close")) .DELETE else .POST;
        for ([_]u16{ 200, 503 }) |status| {
            const success = if (comptime std.mem.eql(u8, operation, "prepare"))
                try std.json.Stringify.valueAlloc(alloc, types.SQLPreparedResponse{
                    .prepared_id = id,
                    .owner_node_id = "9007199254740993",
                    .expires_at_ms = 123,
                    .columns = &.{},
                    .parameter_types = &.{},
                    .parameter_descriptors = &.{},
                }, .{})
            else if (comptime std.mem.eql(u8, operation, "execute"))
                try std.json.Stringify.valueAlloc(alloc, types.SQLResponse{
                    .columns = &.{},
                    .rows = &.{},
                    .rows_affected = 0,
                    .command_tag = "SELECT 0",
                }, .{})
            else
                try alloc.dupe(u8, "{}");
            defer alloc.free(success);
            const body = if (status == 200) success else "{\"code\":\"40003\",\"message\":\"do not replay\",\"retryable\":false}";
            var server = try httpx.TestServer.start(alloc, io, &.{.{ .method = method, .path = path, .respond = .{ .status = status, .body = body } }});
            defer server.deinit();
            var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
            defer serving.cancel(io) catch {};
            var http = httpx.Client.initWithConfig(alloc, io, .{ .retry_policy = .{ .retry_only_idempotent = false, .max_retries = 3, .initial_delay_ms = 0 }, .timeouts = .{ .request_ms = 1000 } });
            defer http.deinit();
            var client = try AntflyClient.init(alloc, &http, server.baseUrl());
            defer client.deinit();
            var response = try if (comptime std.mem.eql(u8, operation, "prepare")) client.prepareSQL(.{ .statement = "SELECT 1" }) else if (comptime std.mem.eql(u8, operation, "execute")) client.executePreparedSQL(id, .{}) else client.closePreparedSQL(id);
            defer response.deinit();
            try std.testing.expectEqual(status, response.status_code);
            if (comptime std.mem.eql(u8, operation, "prepare")) {
                if (status == 200) {
                    try std.testing.expectEqualStrings("9007199254740993", response.data.?.value.owner_node_id);
                    try std.testing.expectEqual(@as(usize, 0), response.data.?.value.parameter_descriptors.len);
                }
            }
            try serving.await(io);
            try std.testing.expectEqual(@as(usize, 1), server.route_hits[0]);
        }
    }
}

test "list indexes response timeout bounds readiness preflight" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;

    const Assert = struct {
        var test_io: std.Io = undefined;

        fn request(info: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqual(httpx.Method.GET, info.method);
            try std.testing.expectEqualStrings("/db/v1/tables/docs/indexes", info.path);
            try std.testing.expectEqualStrings("Bearer test-token", info.header("Authorization").?);
            try test_io.sleep(std.Io.Duration.fromMilliseconds(200), .awake);
        }
    };
    Assert.test_io = io;

    var server = try httpx.TestServer.start(allocator, io, &.{.{
        .method = .GET,
        .path = "/db/v1/tables/docs/indexes",
        .respond = .{ .body = "[]" },
        .assert_request = Assert.request,
    }});
    defer server.deinit();

    var http = httpx.Client.initWithConfig(allocator, io, .{
        .keep_alive = false,
        .retry_policy = .{ .max_retries = 0 },
    });
    defer http.deinit();
    var client = try AntflyClient.init(allocator, &http, server.baseUrl());
    defer client.deinit();
    try client.setBearer("test-token");

    var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
    defer serving.cancel(io) catch {};
    try std.testing.expectError(error.Timeout, client.listIndexesResponseWithTimeout("docs", 50));
    // The deadline may expire before connect or before any request bytes reach
    // the server. Join its cancellation after observing the client outcome;
    // never wait indefinitely in accept or race a worker's publication flag.
    serving.cancel(io) catch |err| switch (err) {
        error.Canceled, error.EmptyRequest, error.MalformedRequest, error.SendFailed => {},
        // Authentication/path assertions remain failures even during timeout.
        else => return err,
    };
    try std.testing.expect(server.route_hits[0] <= 1);
}

test "personal connections polling accommodates slow status and explicit deadlines" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    // Observe the admitted transport deadline directly instead of sleeping
    // past the ordinary 15-second default to infer the polling policy.
    const Probe = struct {
        deadline_ms: ?i64 = null,
        calls: usize = 0,
        fn before(raw: *anyopaque, context: httpx.AttemptObserver.Context) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.deadline_ms = context.deadline_ms;
            self.calls += 1;
            return error.RequestPolicyObserved;
        }
        fn after(_: *anyopaque, _: ?*const httpx.Response) void {
            unreachable; // Rejected admission never starts a transport attempt.
        }
    };
    for ([_]?u64{ null, 2500 }) |explicit| {
        var probe: Probe = .{};
        var http = httpx.Client.initWithConfig(a, io, .{
            .timeouts = .{ .request_ms = 1 },
            .attempt_observer = .{ .ptr = &probe, .before = Probe.before, .after = Probe.after },
        });
        defer http.deinit();
        var client = try AntflyClient.init(a, &http, "http://example.invalid");
        defer client.deinit();
        const before_ms: i64 = @intCast(@divFloor(std.Io.Clock.awake.now(io).nanoseconds, std.time.ns_per_ms));
        if (explicit) |timeout| {
            try std.testing.expectError(error.RequestPolicyObserved, client.getChatGPTAttemptWithTimeout("attempt-1", timeout));
        } else {
            try std.testing.expectError(error.RequestPolicyObserved, client.getChatGPTAttempt("attempt-1"));
        }
        const after_ms: i64 = @intCast(@divFloor(std.Io.Clock.awake.now(io).nanoseconds, std.time.ns_per_ms));
        const duration_ms: i64 = @intCast(explicit orelse 60_000);
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        const deadline = probe.deadline_ms orelse return error.MissingRequestDeadline;
        try std.testing.expect(deadline >= before_ms + duration_ms and deadline <= after_ms + duration_ms);
    }
    const Assert = struct {
        var test_io: std.Io = undefined;
        var delay_ms: i64 = 0;
        fn request(_: httpx.testing_mod.RequestInfo) !void {
            try test_io.sleep(.fromMilliseconds(delay_ms), .awake);
        }
    };
    Assert.test_io = io;
    for ([_]enum { default_budget, explicit_budget }{ .default_budget, .explicit_budget }) |mode| {
        Assert.delay_ms = if (mode == .default_budget) 100 else 200;
        var server = try httpx.TestServer.start(a, io, &.{.{
            .method = .GET,
            .path = "/db/v1/connections/chatgpt/attempts/attempt-1",
            .respond = .{ .body = "{\"status\":\"connected\",\"connection_id\":\"one\"}" },
            .assert_request = Assert.request,
        }});
        defer server.deinit();
        var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
        defer serving.cancel(io) catch {};
        var http = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false, .timeouts = .{ .request_ms = 1 } });
        defer http.deinit();
        var client = try AntflyClient.init(a, &http, server.baseUrl());
        defer client.deinit();
        if (mode == .default_budget) {
            var response = try client.getChatGPTAttempt("attempt-1");
            defer response.deinit();
            try std.testing.expectEqualStrings("connected", response.data.?.value.status);
            try serving.await(io);
            try std.testing.expectEqual(@as(usize, 1), server.route_hits[0]);
        } else {
            try std.testing.expectError(error.Timeout, client.getChatGPTAttemptWithTimeout("attempt-1", 50));
            // The deadline may expire before the server accepts the request.
            // Join the worker before reading its counters; neither outcome
            // may replay the attempt after the caller's budget expires.
            serving.cancel(io) catch {};
            try std.testing.expect(server.route_hits[0] <= 1);
        }
    }
}

test "personal connections preserve owner auth and forbid replay" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const Assert = struct {
        fn request(info: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Basic dXNlcjpwYXNz", info.header("Authorization").?);
            try std.testing.expectEqualStrings("{\"connection_id\":\"account-1\"}", info.body);
        }
    };
    for ([_]u16{ 200, 503 }) |status| {
        var server = try httpx.TestServer.start(alloc, io, &.{.{
            .method = .POST,
            .path = "/db/v1/connections/chatgpt/authorize",
            .respond = .{ .status = status, .body = "{\"attempt_id\":\"attempt-1\",\"authorization_url\":\"https://auth.openai.com/api/accounts/authorize?state=test\",\"expires_at\":123}" },
            .assert_request = Assert.request,
        }});
        defer server.deinit();
        var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
        defer serving.cancel(io) catch {};
        var http = httpx.Client.initWithConfig(alloc, io, .{ .retry_policy = .{ .retry_only_idempotent = false, .max_retries = 3, .initial_delay_ms = 0 }, .timeouts = .{ .request_ms = 1000 } });
        defer http.deinit();
        var client = try AntflyClient.init(alloc, &http, server.baseUrl());
        defer client.deinit();
        try client.setBearer("previous-owner");
        try client.setBasicAuth("user", "pass");
        var response = try client.authorizeChatGPT(.{ .connection_id = "account-1" });
        defer response.deinit();
        try std.testing.expectEqual(status, response.status_code);
        if (status == 200) try std.testing.expectEqualStrings("attempt-1", response.data.?.value.attempt_id);
        try serving.await(io);
        try std.testing.expectEqual(@as(usize, 1), server.route_hits[0]);
        try std.testing.expectError(error.InvalidConnectionId, client.getChatGPTAttempt("../other"));
        try std.testing.expectError(error.InvalidConnectionId, client.disconnectChatGPT("account?redirect=other"));
    }
}

test "query builder transport keeps agent lifetime auth and explicit deadlines without replay" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Assert = struct {
        var test_io: std.Io = undefined;
        fn request(info: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer planner-token", info.header("Authorization").?);
            var body = try std.json.parseFromSlice(types.QueryBuilderRequest, std.testing.allocator, info.body, .{});
            defer body.deinit();
            try std.testing.expectEqualStrings("Find anatomy", body.value.intent);
            try test_io.sleep(.fromMilliseconds(100), .awake);
        }
    };
    Assert.test_io = io;
    for ([_]enum { default_budget, explicit_budget, provider_failure }{ .default_budget, .explicit_budget, .provider_failure }) |mode| {
        var server = try httpx.TestServer.start(a, io, &.{.{
            .method = .POST,
            .path = "/db/v1/agents/query-builder",
            .respond = .{ .status = if (mode == .provider_failure) 503 else 200, .body = if (mode == .provider_failure) "{\"message\":\"unavailable\"}" else "{\"status\":\"completed\",\"query\":{}}" },
            .assert_request = Assert.request,
        }});
        defer server.deinit();
        var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
        defer serving.cancel(io) catch {};
        // An aggressive ordinary-request default must not truncate model work;
        // a permissive retry policy must not replay an ambiguous agent request.
        var http = httpx.Client.initWithConfig(a, io, .{
            .keep_alive = false,
            .timeouts = .{ .request_ms = 1 },
            .retry_policy = .{ .retry_only_idempotent = false, .max_retries = 3, .initial_delay_ms = 0 },
        });
        defer http.deinit();
        var client = try AntflyClient.init(a, &http, server.baseUrl());
        defer client.deinit();
        try client.setBearer("planner-token");
        const request: types.QueryBuilderRequest = .{ .intent = "Find anatomy" };
        if (mode == .explicit_budget) {
            try std.testing.expectError(error.Timeout, client.queryBuilderWithTimeout(request, 25));
            serving.cancel(io) catch {};
            try std.testing.expect(server.route_hits[0] <= 1);
        } else {
            if (mode == .provider_failure) {
                try std.testing.expectError(error.ApiError, client.queryBuilderWithTimeout(request, 500));
            } else {
                var response = try client.queryBuilder(request);
                defer response.deinit();
                try std.testing.expectEqual(types.AgentStatus.completed, response.data.?.value.status.?);
            }
            try serving.await(io);
            try std.testing.expectEqual(@as(usize, 1), server.route_hits[0]);
        }
    }
}

test "backup and restore client preserves admission identity and rejects an unconfirmed destination policy" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const id = "0123456789abcdef0123456789abcdef";
    const request: types.RestoreRequest = .{ .backup_id = "daily", .connection = "reader", .location = "gs://bucket/daily", .destination_primary_key_policy_id = id };
    const job =
        \\{"job_id":"123","attempt_id":1,"scope":"table","backup_id":"daily","phase":"queued","cancel_requested":false,
        \\"table_name":"docs","idempotency_key":"recover-daily",
        \\"durability_pending_table_count":0,"published_table_count":0,"completed_table_count":0,"created_at_ms":1,"updated_at_ms":1
    ;
    const policy = ",\"destination_primary_key_policy_id\":\"" ++ id ++ "\"";
    const pins = ",\"manifest_policy_generation\":1,\"manifest_repository_id\":\"" ++ &@as([64]u8, @splat('1')) ++
        "\",\"manifest_mldsa_key_sha256\":\"" ++ &@as([64]u8, @splat('2')) ++ "\",\"manifest_slhdsa_key_sha256\":\"" ++ &@as([64]u8, @splat('3')) ++ "\"";
    const Assert = struct {
        fn check(info: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("recover-daily", info.header("Idempotency-Key").?);
            try std.testing.expectEqualStrings("Bearer operator", info.header("Authorization").?);
            var body = try std.json.parseFromSlice(types.RestoreRequest, std.testing.allocator, info.body, .{});
            defer body.deinit();
            try std.testing.expectEqualStrings(id, body.value.destination_primary_key_policy_id.?);
        }
    };
    for ([_][]const u8{
        job ++ policy ++ pins ++ ",\"native_manifest_sha256\":\"" ++ &@as([64]u8, @splat('4')) ++ "\"}",
        job ++ "}",
        job ++ ",\"destination_primary_key_policy_id\":\"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\"}",
        job ++ policy ++ "}",
        job ++ policy ++ pins ++ ",\"native_manifest_sha256\":\"" ++ &@as([64]u8, @splat('0')) ++ "\"}",
        job ++ policy ++ pins ++ ",\"native_manifest_sha256\":\"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"}",
    }, 0..) |response, i| {
        var server = try httpx.TestServer.start(a, io, &.{.{
            .method = .POST,
            .path = if (i == 0) "/db/v1/databases/default/namespaces/public/tables/docs/restore" else "/db/v1/tables/docs/restore",
            .respond = .{ .status = 202, .body = response },
            .assert_request = Assert.check,
        }});
        defer server.deinit();
        var http = httpx.Client.initWithConfig(a, io, .{ .timeouts = .{ .request_ms = 2000 } });
        defer http.deinit();
        var client = try AntflyClient.init(a, &http, server.baseUrl());
        defer client.deinit();
        try client.setBearer("operator");
        for ([_][]const u8{ "", "00000000000000000000000000000000", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }) |invalid| {
            var bad = request;
            bad.destination_primary_key_policy_id = invalid;
            try std.testing.expectError(error.InvalidRestoreDestinationKeyPolicy, client.restoreTable("docs", bad));
        }
        var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
        defer serving.cancel(io) catch {};
        if (i == 0) client.catalog_scope = .{};
        const result = client.restoreTableWithOptions("docs", request, .{ .idempotency_key = "recover-daily" });
        if (i == 0) {
            var accepted = try result;
            defer accepted.deinit();
            try std.testing.expectEqualStrings("123", accepted.data.?.value.job_id);
            const initial = accepted.data.?.value;
            var progress = initial;
            progress.attempt_id += 1;
            try AntflyClient.verifyRestoreProgress(initial, progress);
            inline for (.{ "manifest_repository_id", "manifest_mldsa_key_sha256", "manifest_slhdsa_key_sha256", "native_manifest_sha256" }) |field| {
                var changed = progress;
                @field(changed, field) = &@as([64]u8, @splat('9'));
                try std.testing.expectError(error.RestoreManifestPolicyMismatch, AntflyClient.verifyRestoreProgress(initial, changed));
            }
            progress.manifest_policy_generation = 2;
            try std.testing.expectError(error.RestoreManifestPolicyMismatch, AntflyClient.verifyRestoreProgress(initial, progress));
        } else if (i < 3) {
            try std.testing.expectError(error.RestoreDestinationKeyPolicyMismatch, result);
        } else try std.testing.expectError(error.RestoreManifestPolicyMismatch, result);
        try serving.await(io);
        try std.testing.expectEqual(@as(usize, 1), server.route_hits[0]);
    }
}

test "backup and restore client pins portable admission as the restore worker changes" {
    const initial: types.RestoreJob = .{
        .job_id = "9007199254740993",
        .idempotency_key = "portable-admission",
        .attempt_id = 1,
        .scope = "table",
        .table_name = "docs",
        .backup_id = "daily",
        .phase = "running",
        .cancel_requested = false,
        .durability_pending_table_count = 0,
        .published_table_count = 0,
        .completed_table_count = 0,
        .created_at_ms = 1,
        .updated_at_ms = 1,
    };
    var terminal = initial;
    terminal.attempt_id += 1;
    terminal.phase = "succeeded";
    terminal.completed_table_count = 1;
    terminal.published_table_count = 1;
    try AntflyClient.verifyRestoreProgress(initial, terminal);
    inline for (.{ "job_id", "scope", "backup_id", "table_name", "idempotency_key" }) |field| {
        var changed = terminal;
        @field(changed, field) = "different";
        try std.testing.expectError(error.InvalidRestoreResponse, AntflyClient.verifyRestoreProgress(initial, changed));
    }
    terminal.destination_primary_key_policy_id = "0123456789abcdef0123456789abcdef";
    try std.testing.expectError(error.RestoreDestinationKeyPolicyMismatch, AntflyClient.verifyRestoreProgress(initial, terminal));
}

test "backup and restore client forbids transport replay and keeps ambiguous generation IDs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const ambiguous =
        \\{"code":"backup_outcome_ambiguous","backup_id":"daily","artifact_backup_id":"opaque","retryable":false}
    ;
    const backup: types.BackupRequest = .{ .backup_id = "daily", .connection = "writer", .location = "gs://bucket/daily", .format = "native" };
    const restore: types.RestoreRequest = .{ .backup_id = "daily", .connection = "reader", .location = "gs://bucket/daily" };
    const Operation = enum { table, scoped, cluster, restore_table, restore_scoped, restore_cluster, cancel };
    for ([_]Operation{ .table, .scoped, .cluster, .restore_table, .restore_scoped, .restore_cluster, .cancel }) |op| {
        const path: []const u8 = switch (op) {
            .table => "/db/v1/tables/docs/backup",
            .scoped => "/db/v1/databases/default/namespaces/public/tables/docs/backup",
            .cluster => "/db/v1/backup",
            .restore_table => "/db/v1/tables/docs/restore",
            .restore_scoped => "/db/v1/databases/default/namespaces/public/tables/docs/restore",
            .restore_cluster => "/db/v1/restore",
            .cancel => "/db/v1/restore/jobs/123",
        };
        for ([_]u16{ 409, 503, 307 }) |status| {
            var server = try httpx.TestServer.start(a, io, &.{.{
                .method = if (op == .cancel) .DELETE else .POST,
                .path = path,
                .respond = .{ .status = status, .headers = &.{.{ .name = "Location", .value = "/redirected" }}, .body = if (status == 409) ambiguous else "{}" },
            }});
            defer server.deinit();
            var serving = try io.concurrent(httpx.TestServer.handleOne, .{&server});
            defer serving.cancel(io) catch {};
            var http = httpx.Client.initWithConfig(a, io, .{ .retry_policy = .{ .retry_only_idempotent = false, .max_retries = 3, .initial_delay_ms = 0 }, .timeouts = .{ .request_ms = 1000 } });
            defer http.deinit();
            var client = try AntflyClient.init(a, &http, server.baseUrl());
            defer client.deinit();
            switch (op) {
                .table, .scoped => {
                    if (op == .scoped) client.catalog_scope = .{};
                    var resp = try client.backupTableResponse("docs", backup);
                    defer resp.deinit();
                    try std.testing.expectEqual(status, resp.status_code);
                    if (status == 409) try std.testing.expectEqualStrings(ambiguous, resp.err_body.?);
                },
                .cluster => try std.testing.expectError(error.ApiError, client.clusterBackup(.{ .backup_id = backup.backup_id, .location = backup.location, .connection = backup.connection })),
                .restore_table, .restore_scoped => {
                    if (op == .restore_scoped) client.catalog_scope = .{};
                    try std.testing.expectError(error.ApiError, client.restoreTable("docs", restore));
                },
                .restore_cluster => try std.testing.expectError(error.ApiError, client.clusterRestore(.{ .backup_id = restore.backup_id, .location = restore.location, .connection = restore.connection })),
                .cancel => try std.testing.expectError(error.ApiError, client.cancelRestoreJob("123")),
            }
            try serving.await(io);
            try std.testing.expectEqual(@as(usize, 1), server.route_hits[0]);
        }
    }
}
