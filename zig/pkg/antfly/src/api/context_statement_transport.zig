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

//! A stored statement runs where its credential was issued. Only the
//! bounded membership keys cross back to the shard hydrating the source.
const std = @import("std");
const local = @import("antfly_local_sources");
const sources = local.storage_db_enrichment_context_sources;
const auth = @import("internal_service_auth.zig");
const http = @import("../raft/transport/http_common.zig");
const ops = @import("managed_point_operations.zig");
const Allocator = std.mem.Allocator;

pub const Coordinator = ops.Coordinator;
pub const path = @import("../internal/routes.zig").context_statement;
pub const max_request_bytes = 2 * 1024 * 1024;
const max_reply_bytes = sources.max_max_bytes;
const tag_bytes = 64;

pub fn issuer(a: Allocator, grant: std.json.ObjectMap) !?Coordinator {
    const value = grant.get("issuer") orelse return null;
    const id = std.json.parseFromValueLeaky(Coordinator, a, value, .{}) catch return error.StoredDestinationAuthorizationInvalid;
    if (id.node_id == 0 or id.store_id == 0) return error.StoredDestinationAuthorizationInvalid;
    return id;
}

pub const Request = struct {
    owner_table_id: u64,
    source_table: []const u8,
    limit: u32,
    statement: []const u8,

    fn spec(self: Request, a: Allocator) !std.json.ObjectMap {
        const root = try std.json.parseFromSliceLeaky(std.json.Value, a, self.statement, .{});
        if (root != .object or sources.cypherRequestValue(root.object) == sources.sqlRequestValue(root.object))
            return error.InvalidContextSourcesConfig;
        return root.object;
    }

    // This is a routing hint only. The issuer checks the signed statement,
    // its table binding and the current credential before executing anything.
    pub fn destination(self: Request, a: Allocator) !?Coordinator {
        const root = try self.spec(a);
        const query = root.get("sql") orelse root.get("cypher").?;
        if (query != .object) return error.InvalidContextSourcesConfig;
        const grant = query.object.get(sources.statement_grant_field) orelse return error.StoredDestinationAuthorizationMissing;
        if (grant != .object) return error.StoredDestinationAuthorizationInvalid;
        return issuer(a, grant.object);
    }

    /// Use the public server operation on both the source and linked paths.
    /// It checks the same policy revision again before releasing the result.
    pub fn members(self: Request, a: Allocator, server: anytype) ![]const []const u8 {
        var protected = ops.sensitiveScratch(a);
        var arena = std.heap.ArenaAllocator.init(protected.allocator());
        defer arena.deinit();
        const scratch = arena.allocator();
        const cypher = sources.cypherRequestValue(try self.spec(scratch));
        const result = try server.executeContextStatement(scratch, self.owner_table_id, self.statement);
        // Only the key slices outlive the erased result and decoded values.
        const borrowed = if (cypher)
            try sources.cypherResultKeysAlloc(scratch, result, self.source_table, self.limit)
        else
            try sources.sqlResultKeysAlloc(scratch, result, self.limit);
        const keys = try a.alloc([]const u8, borrowed.len);
        for (keys, borrowed) |*key, item| key.* = try a.dupe(u8, item);
        return keys;
    }
};

const Query = struct { nonce: [32]u8, request: Request };

/// Bind both directions to one fresh invocation. A recorded success for
/// the same statement before a policy change cannot complete a later read.
fn tag(secret: []const u8, request_tag: ?[tag_bytes]u8, payload: []const u8) [tag_bytes]u8 {
    var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(secret);
    if (request_tag) |parent| {
        mac.update("antfly/context-statement/response/v1");
        mac.update(&parent);
    } else mac.update("antfly/context-statement/request/v1");
    mac.update(payload);
    var result: [32]u8 = undefined;
    mac.final(&result);
    return std.fmt.bytesToHex(result, .lower);
}

fn seal(a: Allocator, secret: []const u8, parent: ?[tag_bytes]u8, value: anytype, maximum: usize) ![]u8 {
    var writer: std.Io.Writer.Allocating = .init(a);
    defer writer.deinit();
    try writer.writer.splatByteAll(0, tag_bytes);
    try std.json.Stringify.value(value, .{}, &writer.writer);
    const bytes = writer.written();
    if (bytes.len > maximum) return error.ContextBudgetExceeded;
    bytes[0..tag_bytes].* = tag(secret, parent, bytes[tag_bytes..]);
    return writer.toOwnedSlice();
}

fn authentic(bytes: []const u8, secret: []const u8, parent: ?[tag_bytes]u8) bool {
    return secret.len >= auth.minimum_secret_bytes and bytes.len > tag_bytes and
        std.crypto.timing_safe.eql([tag_bytes]u8, bytes[0..tag_bytes].*, tag(secret, parent, bytes[tag_bytes..]));
}

/// No forwarding from this endpoint. A different node, including a new
/// store on the same node, cannot replace the authority named in the grant.
pub fn serve(a: Allocator, server: anytype, bytes: []const u8) ![]u8 {
    const cfg = &server.cfg;
    const here = cfg.managed_coordinator orelse return error.Forbidden;
    if (!cfg.auth_enabled or bytes.len > max_request_bytes) return error.Forbidden;
    const primary = cfg.internal_service_secret orelse return error.Forbidden;
    const secret = if (authentic(bytes, primary, null)) primary else blk: {
        const previous = cfg.internal_service_verification_secret orelse return error.Forbidden;
        if (!authentic(bytes, previous, null)) return error.Forbidden;
        break :blk previous;
    };
    var protected = ops.sensitiveScratch(a);
    var arena = std.heap.ArenaAllocator.init(protected.allocator());
    defer arena.deinit();
    const scratch = arena.allocator();
    const query = try std.json.parseFromSliceLeaky(Query, scratch, bytes[tag_bytes..], .{});
    const req = query.request;
    if (req.owner_table_id == 0 or req.source_table.len == 0 or req.limit > sources.max_max_candidates + 1)
        return error.InvalidContextSourcesConfig;
    const destination = try req.destination(scratch) orelse return error.Forbidden;
    if (!std.meta.eql(here, destination)) return error.Forbidden;
    const keys = try req.members(scratch, server);
    return seal(a, secret, bytes[0..tag_bytes].*, keys, max_reply_bytes);
}

pub fn fetch(
    a: Allocator,
    executor: http.RequestExecutor,
    config: auth.Config,
    base: []const u8,
    nonce: [32]u8,
    request: Request,
    context: local.api_operation.RequestContext,
) ![]const []const u8 {
    try context.ensureActive();
    if (!@import("managed_point_client.zig").validDataUrl(base) or config.secret.len < auth.minimum_secret_bytes or config.issuer.len == 0)
        return error.ContextSearchUnavailable;
    const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, base, "/"), path });
    const bytes = try seal(a, config.secret, null, Query{ .nonce = nonce, .request = request }, max_request_bytes);
    defer std.crypto.secureZero(u8, bytes);
    const cancellation = http.RequestCancellation.fromToken(context.cancellation);
    var response = try auth.executeRequest(a, executor, .{
        .method = .POST,
        .uri = uri,
        .content_type = "application/octet-stream",
        .body = bytes,
        .timeout_ms = try context.remainingTimeoutMs() orelse return error.DeadlineExceeded,
        .max_response_bytes = max_reply_bytes,
        .cancellation = &cancellation,
    }, config);
    defer {
        std.crypto.secureZero(u8, response.body);
        response.deinit(a);
    }
    try context.ensureActive();
    if (response.status == 401 or response.status == 403) return error.StoredDestinationAuthorizationRevoked;
    if (response.status != 200 or response.body.len > max_reply_bytes) return error.ContextSearchUnavailable;
    if (!authentic(response.body, config.secret, bytes[0..tag_bytes].*)) return error.Forbidden;
    const keys = try std.json.parseFromSliceLeaky([]const []const u8, a, response.body[tag_bytes..], .{ .allocate = .alloc_always });
    if (keys.len > request.limit) return error.InvalidQueryRequest;
    return keys;
}

test "context statement issuer limits replies to current source keys and one request" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const key = "0123456789abcdef0123456789abcdef";
    const Fake = struct {
        cfg: struct {
            managed_coordinator: ?Coordinator = .{ .node_id = 4, .store_id = 99 },
            auth_enabled: bool = true,
            internal_service_secret: ?[]const u8 = key,
            internal_service_verification_secret: ?[]const u8 = null,
        } = .{},
        calls: u32 = 0,
        revoked: bool = false,

        fn executeContextStatement(self: *@This(), alloc: Allocator, owner: u64, statement: []const u8) ![]u8 {
            self.calls += 1;
            if (owner != 7 or self.revoked) return error.StoredDestinationAuthorizationRevoked;
            if (std.mem.indexOf(u8, statement, "cypher") != null) return alloc.dupe(u8,
                \\{"rows":[[{"type":"node","value":{"identity":{"table":"elsewhere","key":"foreign"}}}],[{"type":"node","value":{"identity":{"table":"people","key":"retained"}}}]]}
            );
            return alloc.dupe(u8,
                \\{"columns":["_id","secret"],"rows":[["retained","private"],["outside-limit","other"]]}
            );
        }
    };
    var server: Fake = .{};
    const statements = [_][]const u8{
        \\{"sql":{"_antfly_execution_grant_v1":{"issuer":{"node_id":4,"store_id":99}}}}
        ,
        \\{"cypher":{"_antfly_execution_grant_v1":{"issuer":{"node_id":4,"store_id":99}}}}
        ,
    };
    for (statements) |statement| {
        server = .{};
        var query: Query = .{ .nonce = @splat(17), .request = .{ .owner_table_id = 7, .source_table = "people", .limit = 1, .statement = statement } };
        const bytes = try seal(a, key, null, query, max_request_bytes);
        server.cfg.managed_coordinator.?.store_id += 1;
        try t.expectError(error.Forbidden, serve(a, &server, bytes));
        server.cfg.managed_coordinator.?.store_id -= 1;
        bytes[tag_bytes] ^= 1;
        try t.expectError(error.Forbidden, serve(a, &server, bytes));
        bytes[tag_bytes] ^= 1;
        try t.expectEqual(0, server.calls);
        const reply = try serve(a, &server, bytes);
        try t.expect(authentic(reply, key, bytes[0..tag_bytes].*));
        try t.expectEqualStrings("[\"retained\"]", reply[tag_bytes..]);
        query.nonce[0] += 1;
        const next = try seal(a, key, null, query, max_request_bytes);
        try t.expect(!authentic(reply, key, next[0..tag_bytes].*));
        server.revoked = true;
        try t.expectError(error.StoredDestinationAuthorizationRevoked, serve(a, &server, next));
        try t.expectEqual(2, server.calls);
        server.revoked = false;
        server.cfg.internal_service_secret = "another-service-signing-key-00001";
        try t.expectError(error.Forbidden, serve(a, &server, next));
        server.cfg.internal_service_verification_secret = key;
        try t.expect(authentic(try serve(a, &server, next), key, next[0..tag_bytes].*));
    }
}
