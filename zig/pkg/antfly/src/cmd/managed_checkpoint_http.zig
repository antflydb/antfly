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

//! Narrow HTTPS transport for the same typed commands used by the learner.
//! The client above this layer owns canonical encoding, authenticated intent
//! pinning, bounded retries and correlated progress validation.
const std = @import("std");
const httpx = @import("httpx");
const local = @import("antfly_local_sources");
const change = @import("../metadata/managed_checkpoint_change.zig");
const Call = @import("../system_catalog/server_call.zig").Call;
const Context = local.api_operation.RequestContext;
const A = std.mem.Allocator;
const wire = @import("../metadata/http_routes.zig").Routes;
const route = wire.checkpoint_replacement;
const outcome_header = wire.raft_mutation_outcome_header;
const max_response = change.Progress.max_wire_bytes;

fn policy(configured: httpx.tls.KeyExchangePolicy) !httpx.tls.KeyExchangePolicy {
    return switch (configured) {
        .compatible, .prefer_hybrid => error.InvalidAntflyTlsKeyExchange,
        .hybrid_on_tls, .require_hybrid => .require_hybrid,
        .require_mlkem1024, .require_mlkem1024_mldsa87 => configured,
    };
}

fn endpoint(a: A, origin: []const u8) ![]u8 {
    return endpointFor(a, origin, route);
}

fn endpointFor(a: A, origin: []const u8, comptime path: []const u8) ![]u8 {
    const scheme = "https://";
    if (!std.mem.startsWith(u8, origin, scheme) or origin.len > 512) return error.InvalidCheckpointOrigin;
    const uri = httpx.Uri.parse(origin) catch return error.InvalidCheckpointOrigin;
    const host = uri.host orelse return error.InvalidCheckpointOrigin;
    if (host.len == 0 or host.len > 253 or uri.userinfo != null or uri.query != null or
        uri.fragment != null or uri.effectivePort() == 0 or !std.mem.eql(u8, uri.path, "/"))
        return error.InvalidCheckpointOrigin;
    if (std.mem.indexOfScalar(u8, host, ':') != null) {
        _ = std.Io.net.Ip6Address.parse(host, 0) catch return error.InvalidCheckpointOrigin;
    } else {
        for (host) |c| if (!std.ascii.isAlphanumeric(c) and c != '.' and c != '-') return error.InvalidCheckpointOrigin;
    }
    // Uri.parse is intentionally lenient about trailing authority bytes,
    // malformed ports and bracketed hosts. Require a lossless round trip.
    var buf: [272]u8 = undefined;
    const authority = try uri.httpAuthority(&buf);
    const raw = std.mem.trimEnd(u8, origin[scheme.len..], "/");
    const default_port = uri.port == 443 and std.mem.endsWith(u8, raw, ":443");
    if (!std.mem.eql(u8, authority, if (default_port) raw[0 .. raw.len - 4] else raw))
        return error.InvalidCheckpointOrigin;
    return std.fmt.allocPrint(a, "{s}{s}{s}", .{ scheme, authority, path });
}

fn bearer(a: A, token: ?[]const u8) ![]u8 {
    const key = token orelse return error.MissingApiKey;
    if (key.len == 0 or key.len > 8192) return error.InvalidApiKey;
    for (key) |c| if (c < 0x21 or c > 0x7e) return error.InvalidApiKey;
    return std.fmt.allocPrint(a, "Bearer {s}", .{key});
}

fn release(a: A, authorization: []u8) void {
    std.crypto.secureZero(u8, authorization);
    a.free(authorization);
}

pub const Source = struct {
    client: ?httpx.Client = null,
    url: []const u8 = "",
    authorization: []u8 = &.{},

    /// Local journal changes get no HTTP client or credential.
    pub fn init(a: A, io: std.Io, origin: ?[]const u8, token: ?[]const u8) !Source {
        return initFor(a, io, origin orelse return .{}, token, route, max_response);
    }

    fn initFor(a: A, io: std.Io, origin: []const u8, token: ?[]const u8, comptime path: []const u8, limit: usize) !Source {
        const url = try endpointFor(a, origin, path);
        errdefer a.free(url);
        const authorization = try bearer(a, token);
        errdefer release(a, authorization);
        return .{
            .url = url,
            .authorization = authorization,
            .client = httpx.Client.initWithConfig(a, io, .{
                .request_origin = try httpx.Uri.parse(url),
                .verify_ssl = true,
                .tls_key_exchange = try policy(try local.cmd_cli_io.apiTlsKeyExchange()),
                .tls_ca_file = try local.cmd_cli_io.apiTlsCaFile(),
                .retry_policy = .noRetry(),
                .redirect_policy = .noFollow(),
                .cookies_enabled = false,
                .max_response_size = limit,
                .max_error_response_size = limit,
            }),
        };
    }

    pub fn deinit(self: *Source, a: A) void {
        if (self.client) |*client| {
            client.deinit();
            release(a, self.authorization);
            a.free(self.url);
        }
    }

    pub fn systemCatalog(self: *Source, a: A, context: Context, call: Call) anyerror![]u8 {
        const client = if (self.client) |*active| active else return error.RaftMutationRequestNotSent;
        return post(client, a, context, self.url, self.authorization, call);
    }
};

fn cancelled(raw: *const anyopaque) bool {
    const context: *const Context = @ptrCast(@alignCast(raw));
    return context.isCancellationRequested();
}

fn requestOnce(client: anytype, context: Context, url: []const u8, authorization: []const u8, body: []const u8, limit: usize) !httpx.Response {
    context.ensureActive() catch return error.RaftMutationRequestNotSent;
    const timeout = (context.remainingTimeoutMs() catch return error.RaftMutationRequestNotSent) orelse 30_000;
    if (timeout == 0) return error.RaftMutationRequestNotSent;
    return client.request(.POST, url, .{
        .headers = &.{ .{ "Authorization", authorization }, .{ "Content-Type", "application/json" } },
        .borrowed_body = body,
        .timeout_ms = timeout,
        .cancellation = httpx.CancellationToken.fromCallback(&context, cancelled),
        .cookies_enabled = false,
        .max_response_size = limit,
        .follow_redirects = false,
        .max_retries = 0,
        .replay_safe = false,
    }) catch return error.MetadataMutationOutcomeUnknown;
}

pub const owner_limit = wire.checkpoint_owner_max_bytes;

/// One HTTP attempt per local action. This endpoint never enters the
/// metadata command client's retry and journal state machine.
pub fn owner(a: A, io: std.Io, context: Context, origin: []const u8, token: ?[]const u8, raw: []const u8) ![]u8 {
    context.ensureActive() catch return error.CheckpointOwnerRequestNotSent;
    if (!wire.checkpointOwnerObject(a, raw)) return error.InvalidCheckpointOwnerRequest;
    context.ensureActive() catch return error.CheckpointOwnerRequestNotSent;
    var source = try Source.initFor(a, io, origin, token, wire.checkpoint_owner, owner_limit);
    defer source.deinit(a);
    return postOwner(&source.client.?, a, context, source.url, source.authorization, raw);
}

fn postOwner(client: anytype, a: A, context: Context, url: []const u8, authorization: []const u8, raw: []const u8) ![]u8 {
    // Only pre-dispatch cancellation proves the owner did not act. Once the
    // POST starts, retain its confirmed response or report an unknown outcome.
    var response = requestOnce(client, context, url, authorization, raw, owner_limit) catch |err| switch (err) {
        error.RaftMutationRequestNotSent => return error.CheckpointOwnerRequestNotSent,
        else => return error.CheckpointOwnerOutcomeUnknown,
    };
    defer response.deinit();
    switch (response.status.code) {
        200 => {},
        401, 403 => return error.Forbidden,
        else => return error.CheckpointOwnerOutcomeUnknown,
    }
    const bytes = response.body orelse return error.CheckpointOwnerOutcomeUnknown;
    if (!wire.checkpointOwnerObject(a, bytes)) return error.CheckpointOwnerOutcomeUnknown;
    return response.takeBodyAlloc(a) catch return error.CheckpointOwnerOutcomeUnknown;
}

fn post(client: anytype, a: A, context: Context, url: []const u8, authorization: []const u8, call: Call) ![]u8 {
    if (!context.setting_admin or call != .change_managed_checkpoint) return error.Forbidden;
    const body = call.change_managed_checkpoint;
    if (body.len == 0 or body.len > change.max_command_bytes) return error.RaftMutationRequestNotSent;
    var response = try requestOnce(client, context, url, authorization, body, max_response);
    defer response.deinit();

    // Only an unambiguous server refusal may release a fresh durable pin.
    // The first uncertain attempt also takes precedence over any subsequent
    // refusal, as enforced by managed_checkpoint_client.submitPinned.
    var outcome: ?[]const u8 = null;
    for (response.headers.iterator()) |header| {
        if (!std.ascii.eqlIgnoreCase(header.name, outcome_header)) continue;
        if (outcome != null) return error.MetadataMutationOutcomeUnknown;
        outcome = header.value;
    }
    const observed = outcome orelse return error.MetadataMutationOutcomeUnknown;
    if (std.mem.eql(u8, observed, wire.raft_mutation_outcome_not_proposed)) return switch (response.status.code) {
        400 => error.InvalidCheckpointActivation,
        401, 403 => error.Forbidden,
        409 => error.CheckpointActivationChanged,
        413 => error.MetadataMutationNotApplied,
        else => error.MetadataMutationOutcomeUnknown,
    };
    if (response.status.code != 200 or !std.mem.eql(u8, observed, wire.raft_mutation_outcome_committed))
        return error.MetadataMutationOutcomeUnknown;
    const bytes = response.body orelse return error.MetadataMutationOutcomeUnknown;
    if (bytes.len == 0 or bytes.len > max_response) return error.MetadataMutationOutcomeUnknown;
    return response.takeBodyAlloc(a) catch return error.MetadataMutationOutcomeUnknown;
}

test "managed checkpoint activation operator fixes HTTPS authority, credentials and PQ policy" {
    const t = std.testing;
    const a = t.allocator;
    for ([_][]const u8{
        "http://db",           "https://user@db",       "https://db/other",        "https://db?credential",
        "https://db#fragment", "https://db:0",          "https://db:99999",        "https://[::1]extra",
        "https://db%40local",  "https://db:443\\other", "https://db\r\nspoof:yes",
    }) |url| try t.expectError(error.InvalidCheckpointOrigin, endpoint(a, url));
    const url = try endpoint(a, "https://[::1]:8443/");
    defer a.free(url);
    try t.expectEqualStrings("https://[::1]:8443" ++ route, url);
    const standard = try endpoint(a, "https://db:443");
    defer a.free(standard);
    try t.expectEqualStrings("https://db" ++ route, standard);
    try t.expectError(error.MissingApiKey, bearer(a, null));
    try t.expectError(error.InvalidApiKey, bearer(a, "bad\r\nheader"));
    try t.expectError(error.InvalidAntflyTlsKeyExchange, policy(.compatible));
    try t.expectError(error.InvalidAntflyTlsKeyExchange, policy(.prefer_hybrid));
    try t.expectEqual(.require_hybrid, try policy(.hybrid_on_tls));
    try t.expectEqual(.require_mlkem1024_mldsa87, try policy(.require_mlkem1024_mldsa87));
}

test "managed checkpoint activation operator binds exact command, retries once and preserves ambiguous replies" {
    const t = std.testing;
    const a = t.allocator;
    const client = @import("../metadata/managed_checkpoint_client.zig");
    const Stub = struct {
        expected: []const u8,
        reply: []const u8,
        attempts: usize = 0,
        status: u16 = 200,
        outcome: ?[]const u8 = null,
        duplicate: bool = false,
        lost_first: bool = false,

        pub fn systemCatalog(self: *@This(), alloc: A, context: Context, call: Call) ![]u8 {
            return post(self, alloc, context, "https://db" ++ route, "Bearer sample", call);
        }

        fn request(self: *@This(), method: httpx.Method, url: []const u8, options: httpx.RequestOptions) !httpx.Response {
            try t.expectEqual(.POST, method);
            try t.expectEqualStrings("https://db" ++ route, url);
            try t.expectEqualStrings(self.expected, options.borrowed_body.?);
            try t.expectEqualStrings("Authorization", options.headers.?[0][0]);
            try t.expectEqualStrings("Bearer sample", options.headers.?[0][1]);
            try t.expectEqualStrings("application/json", options.headers.?[1][1]);
            try t.expect(!options.follow_redirects.? and !options.cookies_enabled.? and options.max_retries.? == 0);
            try t.expect(options.timeout_ms.? > 0 and options.max_response_size.? == max_response);
            self.attempts += 1;
            if (self.lost_first and self.attempts == 1) return error.ConnectionResetByPeer;
            var response = httpx.Response.init(t.allocator, self.status);
            errdefer response.deinit();
            if (self.outcome) |value| try response.headers.append(outcome_header, value);
            if (self.duplicate) try response.headers.append("x-antfly-raft-mutation-outcome", "not-proposed-v1");
            response.body = self.reply;
            return response;
        }
    };
    const context: Context = .{ .setting_admin = true };
    const ref: change.Reference = .{ .data_group = 37, .operation = @splat(1) };
    const command: change.Command = .{ .inspect = .{ .ref = ref } };
    const encoded = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(encoded);
    var progress: change.Progress = .{ .ref = ref, .observed = true, .live = .{ .catalog_revision = 2, .count = 2 } };
    progress.live.?.reporters[0] = 7;
    progress.live.?.reporters[1] = 8;
    const json = try std.json.Stringify.valueAlloc(a, progress.bindObserved(encoded), .{});
    defer a.free(json);
    var stub: Stub = .{ .expected = encoded, .reply = json, .lost_first = true, .outcome = wire.raft_mutation_outcome_committed };
    try t.expectError(error.Forbidden, client.submit(&stub, a, .{}, &command));
    try t.expectEqual(0, stub.attempts);
    const result = try client.submit(&stub, a, context, &command);
    try t.expectEqual(2, stub.attempts);
    try t.expectEqual(8, result.live.?.reporters[1]);
    for ([_]?[]const u8{ null, wire.raft_mutation_outcome_unknown, wire.raft_mutation_outcome_not_proposed }) |outcome| {
        stub = .{ .expected = encoded, .reply = json, .outcome = outcome };
        try t.expectError(error.MetadataMutationOutcomeUnknown, client.submit(&stub, a, context, &command));
        try t.expectEqual(2, stub.attempts);
    }
    stub = .{ .expected = encoded, .reply = json, .outcome = wire.raft_mutation_outcome_committed, .duplicate = true };
    try t.expectError(error.MetadataMutationOutcomeUnknown, client.submit(&stub, a, context, &command));
    stub = .{ .expected = encoded, .reply = "", .status = 409, .outcome = "not-proposed-v1" };
    try t.expectError(error.CheckpointActivationChanged, client.submit(&stub, a, context, &command));
    try t.expectEqual(1, stub.attempts);
    stub.attempts = 0;
    stub.lost_first = true;
    try t.expectError(error.MetadataMutationOutcomeUnknown, client.submit(&stub, a, context, &command));
    try t.expectEqual(2, stub.attempts);
    stub.lost_first = false;
    stub.duplicate = true;
    try t.expectError(error.MetadataMutationOutcomeUnknown, client.submit(&stub, a, context, &command));
    stub.duplicate = false;
    stub.outcome = null;
    for ([_]u16{ 302, 400, 401, 403, 409, 413, 503 }) |status| {
        stub.status = status;
        stub.attempts = 0;
        try t.expectError(error.MetadataMutationOutcomeUnknown, client.submit(&stub, a, context, &command));
        try t.expectEqual(2, stub.attempts);
    }
    stub.status = 200;
    stub.outcome = wire.raft_mutation_outcome_committed;
    stub.reply = "{}";
    try t.expectError(error.MetadataMutationOutcomeUnknown, client.submit(&stub, a, context, &command));
}

test "managed checkpoint activation owner refuses expired requests without sending or retrying" {
    const t = std.testing;
    const Stub = struct {
        attempts: usize = 0,
        timeout_ms: u64 = 0,
        stop: *std.atomic.Value(bool),
        lose_reply: bool = false,

        fn request(self: *@This(), _: httpx.Method, _: []const u8, options: httpx.RequestOptions) !httpx.Response {
            self.attempts += 1;
            self.timeout_ms = options.timeout_ms orelse 0;
            try t.expect(!options.cancellation.?.isCancelled());
            self.stop.store(true, .release);
            try t.expect(options.cancellation.?.isCancelled());
            if (self.lose_reply) return error.Canceled;
            var result = httpx.Response.init(t.allocator, 200);
            result.body = "{\"verified\":true}";
            return result;
        }
    };
    var signal = std.atomic.Value(bool).init(true);
    var client: Stub = .{ .stop = &signal };
    var context: Context = .{ .cancellation = local.api_operation.CancellationToken.fromAtomic(&signal) };
    const url = "https://db" ++ wire.checkpoint_owner;
    const body = "{\"inspect\":true}";
    try t.expectError(error.CheckpointOwnerRequestNotSent, postOwner(&client, t.allocator, context, url, "Bearer sample", body));
    signal.store(false, .release);
    context.deadline_ns = 0;
    try t.expectError(error.CheckpointOwnerRequestNotSent, postOwner(&client, t.allocator, context, url, "Bearer sample", body));
    try t.expectEqual(0, client.attempts);
    context.deadline_ns = @import("antfly_platform").time.monotonicNs() +| 10 * std.time.ns_per_s;
    const reply = try postOwner(&client, t.allocator, context, url, "Bearer sample", body);
    defer t.allocator.free(reply);
    try t.expectEqualStrings("{\"verified\":true}", reply);
    try t.expectEqual(1, client.attempts);
    try t.expect(client.timeout_ms > 0 and client.timeout_ms <= 10_000);
    try t.expect(context.isCancellationRequested());
    signal.store(false, .release);
    client.lose_reply = true;
    try t.expectError(error.CheckpointOwnerOutcomeUnknown, postOwner(&client, t.allocator, context, url, "Bearer sample", body));
    try t.expectEqual(2, client.attempts);
}

test "managed checkpoint activation owner sends exactly one pinned request and bounds both JSON objects" {
    const t = std.testing;
    const a = t.allocator;
    const valid = " {\"inspect\":true}\n";
    const url = try endpointFor(a, "https://db:443", wire.checkpoint_owner);
    defer a.free(url);
    try t.expectEqualStrings("https://db/db/v1/raft/checkpoint-policy/replacement/owner", url);
    try t.expectError(error.InvalidCheckpointOrigin, owner(a, t.io, .{}, "http://db", "sample", valid));
    try t.expectError(error.MissingApiKey, owner(a, t.io, .{}, "https://db", null, valid));
    const Stub = struct {
        count: usize = 0,
        status: u16 = 200,
        reply: []const u8 = "{\"ok\":true}",

        fn request(self: *@This(), method: httpx.Method, target: []const u8, options: httpx.RequestOptions) !httpx.Response {
            self.count += 1;
            try t.expectEqual(.POST, method);
            try t.expectEqualStrings("https://db" ++ wire.checkpoint_owner, target);
            try t.expectEqualStrings("Bearer sample", options.headers.?[0][1]);
            try t.expectEqualStrings("application/json", options.headers.?[1][1]);
            try t.expectEqualStrings(valid, options.borrowed_body.?);
            try t.expect(!options.replay_safe and options.max_retries.? == 0);
            try t.expect(!options.follow_redirects.? and !options.cookies_enabled.?);
            try t.expectEqual(4 * 1024 * 1024, options.max_response_size.?);
            if (self.status == 0) return error.ConnectionResetByPeer;
            var result = httpx.Response.init(t.allocator, self.status);
            result.body = self.reply;
            return result;
        }
    };
    var client = Stub{};
    const accepted = try postOwner(&client, a, .{}, url, "Bearer sample", valid);
    defer a.free(accepted);
    try t.expectEqualStrings(client.reply, accepted);
    try t.expectEqual(1, client.count);
    for ([_]u16{ 0, 202, 301, 307, 308, 409, 503 }) |code| {
        client = .{ .status = code };
        try t.expectError(error.CheckpointOwnerOutcomeUnknown, postOwner(&client, a, .{}, url, "Bearer sample", valid));
        try t.expectEqual(1, client.count);
    }
    const large = try a.alloc(u8, owner_limit + 1);
    defer a.free(large);
    @memset(large, ' ');
    @memcpy(large[0..2], "{}");
    try t.expect(wire.checkpointOwnerObject(a, large[0..owner_limit]));
    for ([_][]const u8{ "[]", "", "{", "{}{}", large }) |invalid| {
        try t.expectError(error.InvalidCheckpointOwnerRequest, owner(a, t.io, .{}, "https://db", null, invalid));
        client = .{ .reply = invalid };
        try t.expectError(error.CheckpointOwnerOutcomeUnknown, postOwner(&client, a, .{}, url, "Bearer sample", valid));
        try t.expectEqual(1, client.count);
    }
}
