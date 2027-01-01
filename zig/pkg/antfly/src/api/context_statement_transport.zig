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
//! bounded membership keys, authorized row digests, statement audience
//! and approved artifact inputs return to the shard. Manifests stay local.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const sources = local.storage_db_enrichment_context_sources;
const StatementAudience = local.storage_db_enrichment_context_dependency_store.StatementAudience;
const auth = @import("internal_service_auth.zig");
const http = @import("../raft/transport/http_common.zig");
const ops = @import("managed_point_operations.zig");
const Allocator = std.mem.Allocator;

pub const Coordinator = ops.Coordinator;
pub const Member = @import("kernel_abi.zig").ContextStatementMember;
pub const Page = @import("kernel_abi.zig").ContextStatementPage;
pub const path = @import("../internal/routes.zig").context_statement;
pub const max_request_bytes = 2 * 1024 * 1024;
pub const max_reply_bytes = sources.max_max_bytes;
const tag_bytes = 64;

pub fn issuer(a: Allocator, grant: std.json.ObjectMap) !?Coordinator {
    const value = grant.get("issuer") orelse return null;
    const id = record_reader.parseFromValueLeaky(Coordinator, a, value, .{}) catch return error.StoredDestinationAuthorizationInvalid;
    if (id.node_id == 0 or id.store_id == 0) return error.StoredDestinationAuthorizationInvalid;
    return id;
}

pub const Request = struct {
    owner_table_id: u64,
    source_table_id: u64,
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
        var protected = ops.sensitiveScratch(a);
        var arena = std.heap.ArenaAllocator.init(protected.allocator());
        defer arena.deinit();
        const root = try self.spec(arena.allocator());
        const query = root.get("sql") orelse root.get("cypher").?;
        if (query != .object) return error.InvalidContextSourcesConfig;
        const grant = query.object.get(sources.statement_grant_field) orelse return error.StoredDestinationAuthorizationMissing;
        if (grant != .object) return error.StoredDestinationAuthorizationInvalid;
        return issuer(arena.allocator(), grant.object);
    }

    /// Use the public server operation on both the source and linked paths.
    /// It checks the same policy revision again before releasing the result.
    pub fn members(self: Request, a: Allocator, server: anytype) !Page {
        if (self.source_table_id == 0 or self.owner_table_id == 0 or self.source_table.len == 0 or self.limit == 0 or self.limit > sources.max_search_k)
            return error.InvalidContextSourcesConfig;
        // A temporarily unavailable read must leave the document eligible
        // for the worker's bounded retry. Classify before crossing either
        // the local kernel boundary or the issuer's HTTP boundary.
        const result = server.executeContextStatement(a, self.owner_table_id, self.source_table_id, self.source_table, self.limit, self.statement) catch |err| {
            const reads = @import("read_operational_errors.zig");
            return switch (reads.normalizeDistributedQueryOperationalError(err)) {
                // A change between capture and release invalidates this
                // entire read. Let the worker start a fresh authorized
                // request. Never reuse a page from the abandoned cut.
                error.DistributedQueryUnavailable, error.CatalogRoutingUnavailable, error.CatalogGenerationChanged => error.StorageReadTemporarilyUnavailable,
                else => err,
            };
        };
        errdefer freePage(a, result);
        if (result.members.len > self.limit) return error.ContextBudgetExceeded;
        _ = try pageSize(result);
        return result;
    }
};

const Query = struct { nonce: [32]u8, request: Request };

/// Bind both directions to one fresh invocation. A recorded success for
/// the same statement before a policy change cannot complete a later read.
fn tag(secret: []const u8, request_tag: ?[tag_bytes]u8, payload: []const u8) [tag_bytes]u8 {
    var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(secret);
    if (request_tag) |parent| {
        mac.update("antfly/context-statement/response/v3");
        mac.update(&parent);
    } else mac.update("antfly/context-statement/request/v3");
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

// Authenticate the member count and one length-prefixed audience before
// any members. A zero member input length denotes a primary-only row.
pub const frame_overhead = tag_bytes + 2 * @sizeOf(u32);
pub const member_overhead = 2 * @sizeOf(u32) + @sizeOf(sources.Digest);

pub fn freeMember(a: Allocator, member: Member) void {
    a.free(member.key);
    if (member.statement_artifact_inputs_json) |inputs| {
        std.crypto.secureZero(u8, @constCast(inputs));
        a.free(inputs);
    }
}

pub fn freePage(a: Allocator, page: Page) void {
    for (page.members) |member| freeMember(a, member);
    a.free(page.members);
    a.free(page.audience);
}

fn pageSize(page: Page) !usize {
    if (page.members.len > sources.max_search_k or page.audience.len > StatementAudience.max_identity_bytes)
        return error.ContextBudgetExceeded;
    StatementAudience.validateIdentity(page.audience) catch return error.InvalidQueryRequest;
    var size: usize = frame_overhead + page.audience.len;
    for (page.members) |member| {
        size +|= member_overhead +| member.key.len;
        if (member.statement_artifact_inputs_json) |inputs| {
            if (inputs.len == 0) return error.InvalidQueryRequest;
            size +|= inputs.len;
        }
        if (size > max_reply_bytes) return error.ContextBudgetExceeded;
    }
    return size;
}

fn sealMembers(a: Allocator, secret: []const u8, parent: [tag_bytes]u8, page: Page) ![]u8 {
    const bytes = try a.alloc(u8, try pageSize(page));
    std.mem.writeInt(u32, bytes[tag_bytes..][0..4], @intCast(page.members.len), .big);
    std.mem.writeInt(u32, bytes[tag_bytes..][4..8], @intCast(page.audience.len), .big);
    @memcpy(bytes[frame_overhead..][0..page.audience.len], page.audience);
    var out = bytes[frame_overhead + page.audience.len ..];
    for (page.members) |member| {
        const inputs = member.statement_artifact_inputs_json orelse "";
        std.mem.writeInt(u32, out[0..4], @intCast(member.key.len), .big);
        std.mem.writeInt(u32, out[4..8], @intCast(inputs.len), .big);
        out[8..member_overhead].* = member.source_digest;
        @memcpy(out[member_overhead..][0..member.key.len], member.key);
        @memcpy(out[member_overhead + member.key.len ..][0..inputs.len], inputs);
        out = out[member_overhead + member.key.len + inputs.len ..];
    }
    bytes[0..tag_bytes].* = tag(secret, parent, bytes[tag_bytes..]);
    return bytes;
}

fn openMembers(a: Allocator, secret: []const u8, parent: [tag_bytes]u8, bytes: []const u8, limit: u32) !Page {
    if (bytes.len < frame_overhead or bytes.len > max_reply_bytes or !authentic(bytes, secret, parent)) return error.Forbidden;
    const count = std.mem.readInt(u32, bytes[tag_bytes..][0..4], .big);
    const audience_len = std.mem.readInt(u32, bytes[tag_bytes..][4..8], .big);
    if (audience_len > StatementAudience.max_identity_bytes or audience_len > bytes.len - frame_overhead) return error.InvalidQueryRequest;
    const audience = bytes[frame_overhead..][0..audience_len];
    StatementAudience.validateIdentity(audience) catch return error.InvalidQueryRequest;
    var in = bytes[frame_overhead + audience_len ..];
    if (count > limit or count > sources.max_search_k or count > in.len / member_overhead) return error.InvalidQueryRequest;
    const members = try a.alloc(Member, count);
    errdefer a.free(members);
    var initialized: usize = 0;
    errdefer for (members[0..initialized]) |member| freeMember(a, member);
    for (members) |*member| {
        if (in.len < member_overhead) return error.InvalidQueryRequest;
        const len = std.mem.readInt(u32, in[0..4], .big);
        if (len > in.len - member_overhead) return error.InvalidQueryRequest;
        const input_len = std.mem.readInt(u32, in[4..8], .big);
        if (input_len > in.len - member_overhead - len) return error.InvalidQueryRequest;
        member.* = .{ .key = try a.dupe(u8, in[member_overhead..][0..len]), .source_digest = in[8..member_overhead].* };
        initialized += 1;
        in = in[member_overhead + len ..];
        if (input_len != 0) member.statement_artifact_inputs_json = try a.dupe(u8, in[0..input_len]);
        in = in[input_len..];
    }
    if (in.len != 0) return error.InvalidQueryRequest;
    return .{ .members = members, .audience = try a.dupe(u8, audience) };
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
    const query = try record_reader.parseFromSliceLeaky(Query, scratch, bytes[tag_bytes..], .{});
    const req = query.request;
    const destination = try req.destination(scratch) orelse return error.Forbidden;
    if (!std.meta.eql(here, destination)) return error.Forbidden;
    const page = try req.members(scratch, server);
    defer freePage(scratch, page);
    return sealMembers(a, secret, bytes[0..tag_bytes].*, page);
}

/// An issuer refusal never contains rows, policy details or a grant.
/// Preserve the same retry decision as a local statement read.
pub fn rejection(err: anyerror) struct { status: u16, message: []const u8 } {
    return switch (err) {
        error.Forbidden, error.StoredDestinationAuthorizationMissing, error.StoredDestinationAuthorizationInvalid, error.StoredDestinationAuthorizationRevoked, error.UserNotFound, error.ApiKeyNotFound, error.ApiKeyExpired => .{ .status = 403, .message = "forbidden" },
        error.InvalidContextSourcesConfig => .{ .status = 400, .message = "invalid statement" },
        error.StorageReadTemporarilyUnavailable => .{ .status = 503, .message = "statement unavailable" },
        error.DeadlineExceeded => .{ .status = 504, .message = "statement timeout" },
        else => .{ .status = 500, .message = "statement unavailable" },
    };
}

pub fn fetch(
    a: Allocator,
    executor: http.RequestExecutor,
    config: auth.Config,
    base: []const u8,
    nonce: [32]u8,
    request: Request,
    context: local.api_operation.RequestContext,
) !Page {
    try context.ensureActive();
    if (!@import("managed_point_client.zig").validDataUrl(base) or config.secret.len < auth.minimum_secret_bytes or config.issuer.len == 0)
        return error.ContextSearchUnavailable;
    const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, base, "/"), path });
    defer a.free(uri);
    const bytes = try seal(a, config.secret, null, Query{ .nonce = nonce, .request = request }, max_request_bytes);
    defer {
        std.crypto.secureZero(u8, bytes);
        a.free(bytes);
    }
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
    if (response.status == 503) return error.StorageReadTemporarilyUnavailable;
    if (response.status == 504) return error.DeadlineExceeded;
    if (response.status != 200 or response.body.len > max_reply_bytes) return error.ContextSearchUnavailable;
    return openMembers(a, config.secret, bytes[0..tag_bytes].*, response.body, request.limit);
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
        changed: bool = false,

        fn executeContextStatement(self: *@This(), alloc: Allocator, owner: u64, source: u64, name: []const u8, limit: u32, _: []const u8) !Page {
            self.calls += 1;
            if (self.changed) return error.CatalogGenerationChanged;
            if (owner != 7 or source != 9 or !std.mem.eql(u8, name, "people") or limit != 1 or self.revoked)
                return error.StoredDestinationAuthorizationRevoked;
            const audience = try (StatementAudience{ .source_id = source }).encode(alloc);
            errdefer alloc.free(audience);
            const members = try alloc.alloc(Member, 1);
            errdefer alloc.free(members);
            members[0] = .{ .key = try alloc.dupe(u8, "retained"), .source_digest = @splat(7) };
            return .{ .members = members, .audience = audience };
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
        var query: Query = .{ .nonce = @splat(17), .request = .{ .owner_table_id = 7, .source_table_id = 9, .source_table = "people", .limit = 1, .statement = statement } };
        const bytes = try seal(a, key, null, query, max_request_bytes);
        server.cfg.managed_coordinator.?.store_id += 1;
        try t.expectError(error.Forbidden, serve(a, &server, bytes));
        server.cfg.managed_coordinator.?.store_id -= 1;
        bytes[tag_bytes] ^= 1;
        try t.expectError(error.Forbidden, serve(a, &server, bytes));
        bytes[tag_bytes] ^= 1;
        try t.expectEqual(0, server.calls);
        var incomplete = query;
        incomplete.request.source_table_id = 0;
        try t.expectError(error.InvalidContextSourcesConfig, serve(a, &server, try seal(a, key, null, incomplete, max_request_bytes)));
        try t.expectEqual(0, server.calls);
        const reply = try serve(a, &server, bytes);
        try t.expect(authentic(reply, key, bytes[0..tag_bytes].*));
        const page = try openMembers(a, key, bytes[0..tag_bytes].*, reply, 1);
        defer freePage(a, page);
        try t.expectEqualStrings(try (StatementAudience{ .source_id = 9 }).encode(a), page.audience);
        try t.expectEqual(1, page.members.len);
        try t.expectEqualStrings("retained", page.members[0].key);
        try t.expectEqual(@as([32]u8, @splat(7)), page.members[0].source_digest);
        try t.expectError(error.InvalidQueryRequest, openMembers(a, key, bytes[0..tag_bytes].*, reply, 0));
        reply[frame_overhead] ^= 1;
        try t.expectError(error.Forbidden, openMembers(a, key, bytes[0..tag_bytes].*, reply, 1));
        reply[frame_overhead] ^= 1;
        query.nonce[0] += 1;
        const next = try seal(a, key, null, query, max_request_bytes);
        try t.expect(!authentic(reply, key, next[0..tag_bytes].*));
        server.changed = true;
        try t.expectError(error.StorageReadTemporarilyUnavailable, serve(a, &server, next));
        try t.expectEqual(2, server.calls);
        server.changed = false;
        server.revoked = true;
        query.nonce = @splat(19);
        const retry = try seal(a, key, null, query, max_request_bytes);
        try t.expect(!authentic(reply, key, retry[0..tag_bytes].*));
        try t.expectError(error.StoredDestinationAuthorizationRevoked, serve(a, &server, retry));
        try t.expectEqual(3, server.calls);
        server.revoked = false;
        server.cfg.internal_service_secret = "another-service-signing-key-00001";
        try t.expectError(error.Forbidden, serve(a, &server, next));
        server.cfg.internal_service_verification_secret = key;
        try t.expect(authentic(try serve(a, &server, next), key, next[0..tag_bytes].*));
    }
}

test "context statement issuer releases temporary allocations on success and refusal without an arena" {
    const a = std.testing.allocator;
    const secret = "0123456789abcdef0123456789abcdef";
    const approved: Member = .{ .key = "one", .source_digest = @splat(9), .statement_artifact_inputs_json = "{\"approved\":true}" };
    const Fake = struct {
        mode: enum { ok, malformed } = .ok,
        refusal: ?u16 = null,
        local_error: ?anyerror = null,
        audience: []const u8,

        fn execute(ptr: *anyopaque, alloc: Allocator, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(request.header(auth.header_name) != null);
            try std.testing.expect(authentic(request.body, secret, null));
            if (self.refusal) |status| return .{ .status = status, .body = try alloc.dupe(u8, "unavailable") };
            const body = try sealMembers(alloc, secret, request.body[0..tag_bytes].*, .{ .members = &.{approved}, .audience = self.audience });
            if (self.mode == .malformed) body[0] ^= 1;
            return .{ .status = 200, .body = body };
        }

        fn executeContextStatement(self: *@This(), alloc: Allocator, _: u64, _: u64, _: []const u8, _: u32, _: []const u8) !Page {
            if (self.local_error) |err| return err;
            // Model a linked owner returning more caller-owned items than requested.
            const parent: [tag_bytes]u8 = @splat(0);
            const reply = try sealMembers(alloc, secret, parent, .{ .members = &.{ approved, approved }, .audience = self.audience });
            defer alloc.free(reply);
            return openMembers(alloc, secret, parent, reply, 2);
        }
    };
    const audience = try (StatementAudience{ .source_id = 9, .sql_table_id = 47 }).encode(a);
    defer a.free(audience);
    var fake: Fake = .{ .audience = audience };
    const request: Request = .{
        .owner_table_id = 7,
        .source_table_id = 9,
        .source_table = "people",
        .limit = 1,
        .statement =
        \\{"sql":{"_antfly_execution_grant_v1":{"issuer":{"node_id":4,"store_id":99}}}}
        ,
    };
    try std.testing.expectEqual(@as(u64, 99), (try request.destination(a)).?.store_id);
    try std.testing.expectError(error.ContextBudgetExceeded, request.members(a, &fake));
    const executor: http.RequestExecutor = .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } };
    const config: auth.Config = .{ .secret = secret, .issuer = "statement-tests" };
    const base = "https://issuer.invalid/";
    const context: local.api_operation.RequestContext = .{
        .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 30 * std.time.ns_per_s,
    };
    const result = try fetch(a, executor, config, base, @splat(1), request, context);
    defer freePage(a, result);
    try std.testing.expectEqualStrings(audience, result.audience);
    try std.testing.expectEqual(1, result.members.len);
    try std.testing.expectEqualDeep(approved, result.members[0]);
    inline for (.{
        .{ error.ReadUnavailable, 503, error.StorageReadTemporarilyUnavailable },
        .{ error.CatalogRoutingUnavailable, 503, error.StorageReadTemporarilyUnavailable },
        .{ error.CatalogGenerationChanged, 503, error.StorageReadTemporarilyUnavailable },
        .{ error.StorageReadTemporarilyUnavailable, 503, error.StorageReadTemporarilyUnavailable },
        .{ error.DeadlineExceeded, 504, error.DeadlineExceeded },
        .{ error.StoredDestinationAuthorizationRevoked, 403, error.StoredDestinationAuthorizationRevoked },
        .{ error.ContextSearchUnavailable, 500, error.ContextSearchUnavailable },
    }, 0..) |case, i| {
        fake.local_error = case[0];
        const local_result = request.members(a, &fake);
        try std.testing.expectError(case[2], local_result);
        fake.refusal = if (local_result) |_| unreachable else |err| rejection(err).status;
        try std.testing.expectEqual(@as(u16, case[1]), fake.refusal.?);
        try std.testing.expectError(case[2], fetch(a, executor, config, base, @splat(2 + i), request, context));
    }
    fake.refusal = null;
    fake.mode = .malformed;
    try std.testing.expectError(error.Forbidden, fetch(a, executor, config, base, @splat(9), request, context));
}

test "context statement issuer frames reject inconsistent counts lengths and trailing bytes" {
    const a = std.testing.allocator;
    const secret = "0123456789abcdef0123456789abcdef";
    const parent: [tag_bytes]u8 = @splat(11);
    const expected = [_]Member{
        .{ .key = "one\x00two", .source_digest = @splat(0x14) },
        .{ .key = "three", .source_digest = @splat(0xff), .statement_artifact_inputs_json = "{\"values\":[]}" },
    };
    const audience = try (StatementAudience{ .source_id = 9, .sql_table_id = 47 }).encode(a);
    defer a.free(audience);
    const frame = try sealMembers(a, secret, parent, .{ .members = &expected, .audience = audience });
    defer a.free(frame);
    const decoded = try openMembers(a, secret, parent, frame, 2);
    defer freePage(a, decoded);
    try std.testing.expectEqualStrings(audience, decoded.audience);
    try std.testing.expectEqualDeep(@as([]const Member, &expected), decoded.members);
    // Copying the page audience is the final allocation, after the member
    // keys and approved inputs are already owned by the decoder.
    const Check = struct {
        fn decode(alloc: Allocator, wire: []const u8) !void {
            const page = try openMembers(alloc, secret, parent, wire, 2);
            defer freePage(alloc, page);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.decode, .{frame});
    for ([_]u32{ 1, 3, std.math.maxInt(u32) }) |count| {
        std.mem.writeInt(u32, frame[tag_bytes..][0..4], count, .big);
        frame[0..tag_bytes].* = tag(secret, parent, frame[tag_bytes..]);
        try std.testing.expectError(error.InvalidQueryRequest, openMembers(a, secret, parent, frame, 3));
    }
    std.mem.writeInt(u32, frame[tag_bytes..][0..4], 2, .big);
    const second = frame_overhead + audience.len + member_overhead + expected[0].key.len;
    frame[frame.len - 1] ^= 1;
    try std.testing.expectError(error.Forbidden, openMembers(a, secret, parent, frame, 2));
    frame[frame.len - 1] ^= 1;
    std.mem.writeInt(u32, frame[second..][4..8], std.math.maxInt(u32), .big);
    frame[0..tag_bytes].* = tag(secret, parent, frame[tag_bytes..]);
    try std.testing.expectError(error.InvalidQueryRequest, openMembers(a, secret, parent, frame, 2));
    std.mem.writeInt(u32, frame[second..][0..4], std.math.maxInt(u32), .big);
    frame[0..tag_bytes].* = tag(secret, parent, frame[tag_bytes..]);
    try std.testing.expectError(error.InvalidQueryRequest, openMembers(a, secret, parent, frame, 2));
}

test "context statement issuer authenticates an empty graph audience and rejects malformed or absent evidence" {
    const a = std.testing.allocator;
    const secret = "0123456789abcdef0123456789abcdef";
    const parent: [tag_bytes]u8 = @splat(12);
    var claim = StatementAudience{
        .source_id = 9,
        .graph = .{
            .name = "orgs",
            .graph_id = 71,
            .graph_revision = 4,
            .binding_digest = @splat(17),
            .sources = &.{ 9, 43 },
        },
    };
    const audience = try claim.encode(a);
    defer a.free(audience);
    const frame = try sealMembers(a, secret, parent, .{ .members = &.{}, .audience = audience });
    defer a.free(frame);
    const page = try openMembers(a, secret, parent, frame, 1);
    defer freePage(a, page);
    try std.testing.expectEqual(0, page.members.len);
    try std.testing.expectEqual(frame_overhead + audience.len, frame.len);
    try std.testing.expectError(error.Forbidden, openMembers(a, secret, @splat(13), frame, 1));

    // Substituting another canonical audience without its MAC must fail.
    claim.graph.?.graph_revision += 1;
    const swapped = try claim.encode(a);
    defer a.free(swapped);
    @memcpy(frame[frame_overhead..], swapped);
    try std.testing.expectError(error.Forbidden, openMembers(a, secret, parent, frame, 1));
    try std.testing.expectEqualStrings(audience, page.audience);

    // Even a peer with a valid MAC must supply a complete canonical identity.
    for ([_]u32{ 0, @intCast(audience.len - 1), @intCast(audience.len + 1), std.math.maxInt(u32) }) |len| {
        std.mem.writeInt(u32, frame[tag_bytes..][4..8], len, .big);
        frame[0..tag_bytes].* = tag(secret, parent, frame[tag_bytes..]);
        try std.testing.expectError(error.InvalidQueryRequest, openMembers(a, secret, parent, frame, 1));
    }
    std.mem.writeInt(u32, frame[tag_bytes..][4..8], @intCast(audience.len), .big);
    frame[frame_overhead] = '!';
    frame[0..tag_bytes].* = tag(secret, parent, frame[tag_bytes..]);
    try std.testing.expectError(error.InvalidQueryRequest, openMembers(a, secret, parent, frame, 1));
    try std.testing.expectError(error.InvalidQueryRequest, sealMembers(a, secret, parent, .{ .members = &.{}, .audience = "" }));
}

test "context statement issuer checks audience bytes against the total response budget" {
    const a = std.testing.allocator;
    const audience = try (StatementAudience{ .source_id = 9, .sql_table_id = 47 }).encode(a);
    defer a.free(audience);
    // Borrow one block repeatedly to reach the limit without a full-sized response.
    const count = 512;
    const block = try a.alloc(u8, @intCast(max_reply_bytes / count - member_overhead));
    defer a.free(block);
    @memset(block, 'k');
    const members = try a.alloc(Member, count);
    defer a.free(members);
    @memset(members, .{ .key = block, .source_digest = @splat(1) });
    const page: Page = .{ .members = members, .audience = audience };
    members[0].key = block[frame_overhead + audience.len ..];
    try std.testing.expectEqual(max_reply_bytes, try pageSize(page));
    members[0].key = block[frame_overhead + audience.len - 1 ..];
    try std.testing.expectError(error.ContextBudgetExceeded, pageSize(page));
}
