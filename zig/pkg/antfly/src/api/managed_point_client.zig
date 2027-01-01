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

//! Coordinator transport for the exact voters selected by the metadata cut.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const ops = @import("managed_point_operations.zig");
const birth = @import("../metadata/managed_table_birth.zig");
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const LookupBudget = @import("../replication/read_admission.zig").LookupBudget;
const http = @import("../raft/transport/http_common.zig");
const auth = @import("internal_service_auth.zig");
const outcome = @import("../metadata/http_routes.zig").Routes;

pub const OwnedRow = struct {
    alloc: std.mem.Allocator,
    buffer: []u8,
    row: ops.Row,

    pub fn deinit(self: *OwnedRow) void {
        std.crypto.secureZero(u8, self.buffer);
        self.alloc.free(self.buffer);
        self.* = undefined;
    }
};

pub const VoterHints = @import("managed_voter_hints.zig").VoterHints;

pub const Client = struct {
    voters: ?*VoterHints = null,
    executor: http.RequestExecutor,
    secret: []const u8,
    issuer: []const u8,

    pub fn confirm(self: Client, a: std.mem.Allocator, base: []const u8, challenge: ops.Challenge, grant_secret: []const u8, context: Context) !void {
        if (!validDataUrl(base) or self.secret.len == 0 or self.issuer.len == 0 or grant_secret.len == 0) return error.ReadUnavailable;
        try context.ensureActive();
        const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, base, "/"), ops.confirm_path });
        defer a.free(uri);
        const body = try std.json.Stringify.valueAlloc(a, challenge, .{});
        defer a.free(body);
        const real_ns = self.executor.realtimeNs() orelse @import("antfly_platform").time.realtimeNs();
        const token = try auth.tokenAlloc(a, .{ .secret = self.secret, .issuer = self.issuer }, @intCast(@divFloor(real_ns, std.time.ns_per_s)));
        defer {
            std.crypto.secureZero(u8, token);
            a.free(token);
        }
        const cancellation = http.RequestCancellation.fromToken(context.cancellation);
        var response = self.executor.execute(a, .{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .headers = &.{.{ .name = auth.header_name, .value = token }},
            .body = body,
            .timeout_ms = @min(try context.remainingTimeoutMs() orelse 1000, 1000),
            .max_response_bytes = 256,
            .cancellation = &cancellation,
        }) catch return error.ReadUnavailable;
        defer response.deinit(a);
        try context.ensureActive();
        if (response.status == 403) return error.Forbidden;
        if (response.status != 200 or response.body.len != 64) return error.ReadUnavailable;
        if (!std.crypto.timing_safe.eql([64]u8, response.body[0..64].*, challenge.receipt(grant_secret))) return error.Forbidden;
    }

    pub fn read(self: Client, a: std.mem.Allocator, route: birth.PointRoute, request: ops.Request, context: Context) !?OwnedRow {
        if (request.operation != null) return error.InvalidCatalogMutation;
        var response = try self.exchange(a, route, request, context, false, .start(ops.exchange_timeout_ms));
        defer response.deinit(a);
        errdefer std.crypto.secureZero(u8, response.body);
        if (response.status == 404 and std.mem.eql(u8, response.body, "row not found")) return null;
        if (response.status != 200) return responseFailure(response.status);
        const row = try ops.Row.decode(response.body);
        if (!request.decrypt and row.private_value != null) return error.InvalidManagedReadResult;
        const result: OwnedRow = .{ .alloc = response.owner_allocator orelse a, .buffer = response.body, .row = row };
        response.body = &.{};
        return result;
    }

    pub fn readOperation(self: Client, a: std.mem.Allocator, route: birth.PointRoute, request: ops.Request, context: Context) !@import("antfly_local_sources").storage_managed_operation.QualifiedObservation {
        const operation = request.operation orelse return error.InvalidCatalogMutation;
        var response = try self.exchange(a, route, request, context, false, .start(ops.exchange_timeout_ms));
        defer response.deinit(a);
        if (response.status != 200) return responseFailure(response.status);
        const result = try @import("antfly_local_sources").storage_managed_operation.QualifiedObservation.decode(response.body);
        if (result.applied_index < @max(request.minimum_index, operation.observed_index))
            return error.InvalidManagedReadResult;
        return result;
    }

    pub fn write(self: Client, a: std.mem.Allocator, route: birth.PointRoute, request: ops.WriteRequest, context: Context) !ops.WriteReceipt {
        var response = try self.exchange(a, route, request, context, true, .start(ops.exchange_timeout_ms));
        defer response.deinit(a);
        const status = (response.singleHeader(outcome.raft_mutation_outcome_header) catch return error.ManagedWriteOutcomeUnknown) orelse return error.ManagedWriteOutcomeUnknown;
        if (response.status != 200) {
            if (request.condition != null and response.status == 413 and std.mem.eql(u8, status, outcome.raft_mutation_outcome_committed) and
                std.mem.eql(u8, response.body, @errorName(error.ManagedPrivateValueTooLarge)))
                return error.ManagedPrivateValueTooLarge;
            if (request.condition != null and response.status == 409 and std.mem.eql(u8, status, outcome.raft_mutation_outcome_committed)) {
                if (std.mem.eql(u8, response.body, @errorName(error.VersionConflict))) return error.VersionConflict;
                if (std.mem.eql(u8, response.body, @errorName(error.UniqueConstraintViolation))) return error.UniqueConstraintViolation;
                if (request.operation != null) {
                    if (std.mem.eql(u8, response.body, @errorName(error.ManagedOperationIdConflict))) return error.ManagedOperationIdConflict;
                    if (std.mem.eql(u8, response.body, @errorName(error.ManagedOperationIdExpired))) return error.ManagedOperationIdExpired;
                }
            }
            if (!std.mem.eql(u8, status, outcome.raft_mutation_outcome_not_proposed)) return error.ManagedWriteOutcomeUnknown;
            if (request.condition != null and response.status == 409 and
                std.mem.eql(u8, response.body, @errorName(error.TableTopologyProtocolUpgradeRequired)))
                return error.TableTopologyProtocolUpgradeRequired;
            return responseFailure(response.status);
        }
        if (!std.mem.eql(u8, status, outcome.raft_mutation_outcome_committed)) return error.ManagedWriteOutcomeUnknown;
        const decoded = record_reader.parseFromSlice(ops.WriteReceipt, a, response.body, .{}) catch return error.ManagedWriteOutcomeUnknown;
        defer decoded.deinit();
        if (decoded.value.term == 0 or decoded.value.index == 0) return error.ManagedWriteOutcomeUnknown;
        if (request.operation != null) {
            if ((decoded.value.rows_affected orelse return error.ManagedWriteOutcomeUnknown) > 1) return error.ManagedWriteOutcomeUnknown;
        } else if (decoded.value.rows_affected != null) return error.ManagedWriteOutcomeUnknown;
        return decoded.value;
    }

    fn exchange(self: Client, a: std.mem.Allocator, route: birth.PointRoute, request: anytype, input: Context, comptime is_write: bool, admission: LookupBudget) !http.HttpResponse {
        if (!std.meta.eql(route.range, request.expected) or route.data_urls.len != route.replicas.len) return error.CatalogGenerationChanged;
        const caller = try input.platformDeadline();
        const context = try admission.bind(caller);
        // The last probe can consume the exchange budget before the next
        // voter or backoff. This is not a cancellation of the SQL statement.
        // probeVoters always reports uncertain write delivery as unknown.
        return self.probeVoters(a, route, request, caller, context, is_write) catch |err| return admission.failure(caller, err);
    }

    fn probeVoters(self: Client, a: std.mem.Allocator, route: birth.PointRoute, request: anytype, caller: Context, context: Context, comptime is_write: bool) !http.HttpResponse {
        try context.ensureActive();
        var outgoing = request;
        outgoing.lookup.include_data_urls = false;
        outgoing.lookup.include_grant_authority = false;
        outgoing.lookup.sql_principal = null;
        var scratch = ops.sensitiveScratch(a);
        const body = try std.json.Stringify.valueAlloc(scratch.allocator(), outgoing, .{});
        defer scratch.allocator().free(body);
        if (body.len > (if (is_write) ops.max_write_request_bytes else ops.max_request_bytes))
            return if (is_write) error.ManagedWriteTooLarge else error.InvalidCatalogMutation;
        if (self.secret.len == 0 or self.issuer.len == 0) return error.SettingAuthorityUnavailable;
        const real_ns = self.executor.realtimeNs() orelse @import("antfly_platform").time.realtimeNs();
        const token = try auth.tokenAlloc(a, .{ .secret = self.secret, .issuer = self.issuer }, @intCast(@divFloor(real_ns, std.time.ns_per_s)));
        defer {
            std.crypto.secureZero(u8, token);
            a.free(token);
        }
        const cancellation = http.RequestCancellation.fromToken(context.cancellation);
        // A proxy can accept the request while its former leader is down.
        // Prefer the current catalog observation before sending any bytes.
        // Never treat a proxy error as proof that the voter did not commit.
        const first = if (route.preferred_voter) |index| prefer: {
            if (index < route.data_urls.len and route.data_urls[index] != null) break :prefer @as(usize, index);
            break :prefer 0;
        } else if (self.voters) |voters| voters.first(route) else 0;
        // A leadership change can leave every voter temporarily unable to
        // serve the same read. Allow one more pass under the original grant
        // and deadline. Each voter still verifies the route, grant and read
        // barrier. A write never enters the second pass.
        const count = route.data_urls.len;
        const probes = if (is_write) count else 2 * count;
        var attempted = false;
        for (0..probes) |offset| {
            if (offset == count) {
                const backoff_ms = 10;
                if (!attempted or (try context.remainingTimeoutMs()).? <= backoff_ms) break;
                @import("antfly_platform").time.sleepNs(backoff_ms * std.time.ns_per_ms);
            }
            const index = (first + offset) % count;
            const base = route.data_urls[index] orelse continue;
            if (!validDataUrl(base)) continue;
            try context.ensureActive();
            const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, base, "/"), if (is_write) ops.write_path else ops.read_path });
            defer a.free(uri);
            // A read can probe another voter after a timeout. A delivered
            // write cannot. Give the voter the remaining shared deadline for
            // catalog validation, application and the committed response.
            const remaining = (try context.remainingTimeoutMs()).?;
            // A slow voter can consume its whole admission slice. Spending
            // just the reply reserve on another POST turns a known refusal
            // into an ambiguous write if that reply races the timeout.
            if (is_write and attempted and remaining <= ops.max_reply_reserve_ms) break;
            const budget = if (is_write)
                try ops.WriteBudget.init(remaining, try caller.remainingTimeoutMs())
            else
                ops.ReadBudget.init(remaining, request.operation != null) catch break;
            attempted = true;
            var delivery: http.RequestDeliveryTracker = .{};
            var ms_buffer: [10]u8 = undefined;
            var observation_buffer: [10]u8 = undefined;
            const credential: http.RequestHeader = .{ .name = auth.header_name, .value = token };
            const headers: []const http.RequestHeader = if (is_write) &.{
                credential,
                .{ .name = ops.write_remaining_ms_header, .value = try std.fmt.bufPrint(&ms_buffer, "{d}", .{budget.voter_ms}) },
                .{ .name = ops.write_observation_ms_header, .value = try std.fmt.bufPrint(&observation_buffer, "{d}", .{budget.observationMs()}) },
            } else &.{
                credential,
                .{ .name = ops.read_remaining_ms_header, .value = try std.fmt.bufPrint(&ms_buffer, "{d}", .{budget.voter_ms}) },
            };
            var response = self.executor.execute(a, .{
                .method = .POST,
                .uri = uri,
                .content_type = "application/json",
                .headers = headers,
                .body = body,
                .timeout_ms = budget.response_ms,
                .max_response_bytes = if (is_write) 256 else ops.max_response_bytes,
                .cancellation = &cancellation,
                .delivery_tracker = if (is_write) &delivery else null,
            }) catch |err| {
                if (is_write and delivery.load() != .not_sent) {
                    std.log.warn("managed write delivery unconfirmed group={d} err={s}", .{ route.range.group_id, @errorName(err) });
                    return error.ManagedWriteOutcomeUnknown;
                }
                switch (err) {
                    error.OutOfMemory, error.Canceled, error.Cancelled => return err,
                    error.DeadlineExceeded => {
                        if (is_write) return err;
                        // The per-voter read probe has a shorter deadline.
                        try caller.ensureActive();
                        continue;
                    },
                    else => continue,
                }
            };
            // A proposal can also lose its position before commitment.
            // Require the exact authenticated voter response. A timeout,
            // a changed leader or an unqualified conflict is ambiguous.
            const no_effect = if (response.singleHeader(outcome.raft_mutation_outcome_header) catch null) |value|
                std.mem.eql(u8, value, outcome.raft_mutation_outcome_not_proposed) or
                    (is_write and request.operation == null and response.status == 503 and
                        std.mem.eql(u8, value, outcome.raft_mutation_outcome_not_applied) and
                        std.mem.eql(u8, response.body, @errorName(error.ManagedWriteSuperseded)))
            else
                false;
            if ((response.status == 503 or response.status == 504) and (!is_write or no_effect)) {
                std.crypto.secureZero(u8, response.body);
                response.deinit(a);
                continue;
            }
            if (response.status == 200 or (!is_write and response.status == 404 and std.mem.eql(u8, response.body, "row not found"))) {
                if (self.voters) |voters| voters.remember(route, index);
            }
            return response;
        }
        try caller.ensureActive();
        return error.ReadUnavailable;
    }
};

pub fn validDataUrl(base: []const u8) bool {
    if (base.len > birth.PointRoute.max_data_url_bytes) return false;
    const uri = std.Uri.parse(base) catch return false;
    return (std.ascii.eqlIgnoreCase(uri.scheme, "http") or std.ascii.eqlIgnoreCase(uri.scheme, "https")) and
        uri.host != null and uri.user == null and uri.password == null and uri.query == null and uri.fragment == null;
}

fn responseFailure(status: u16) anyerror {
    return switch (status) {
        400 => error.InvalidCatalogMutation,
        413 => error.ManagedWriteTooLarge,
        401, 403 => error.Forbidden,
        409 => error.CatalogGenerationChanged,
        503 => error.ReadUnavailable,
        504 => error.DeadlineExceeded,
        else => error.InvalidResponse,
    };
}

test "managed coordinator retries only writes proven to have no effect" {
    const a = std.testing.allocator;
    const Fixture = struct {
        const Scenario = enum { not_sent, rejected_by_follower, superseded, mismatched_supersession, preproposal_timeout, ambiguous_timeout, conflicting_outcomes, lost_reply, no_outcome, proxy_offline, invalid_commit, denied, stale, duplicate, upgrade, read, read_handoff, read_unavailable, read_forbidden, read_receipt };
        mode: Scenario,
        calls: usize = 0,
        timeout_ms: u32 = 0,

        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            self.timeout_ms = request.timeout_ms orelse return error.TestUnexpectedResult;
            const token = request.header(auth.header_name) orelse return error.TestUnexpectedResult;
            try auth.verifyToken(alloc, token, .{ .secret = "0123456789abcdef0123456789abcdef", .issuer = "managed-tests" }, 41);
            try std.testing.expectEqual(.POST, request.method);
            if (self.mode == .read_receipt) {
                try std.testing.expect(request.delivery_tracker == null);
                try std.testing.expect(std.mem.endsWith(u8, request.uri, ops.read_path));
                const budget = try ops.readIngressBudget(request.header(ops.read_remaining_ms_header));
                try std.testing.expect(budget < self.timeout_ms);
                // A follower rejects the stale hint immediately. The next
                // owner still needs a catalog check and a read barrier.
                try std.testing.expect(budget > ops.read_timeout_ms and self.timeout_ms <= ops.max_receipt_read_ms);
                if (self.calls == 1) return .{ .status = 503 };
                const Observation = @import("antfly_local_sources").storage_managed_operation.QualifiedObservation;
                const result: Observation = .{ .observation = .unknown, .applied_index = 77 };
                const body = try alloc.alloc(u8, Observation.wire_len);
                result.encode(body[0..Observation.wire_len]);
                return .{ .status = 200, .body = body };
            }
            if (self.mode == .read or self.mode == .read_handoff or self.mode == .read_unavailable or self.mode == .read_forbidden) {
                try std.testing.expect(request.delivery_tracker == null);
                try std.testing.expect(self.timeout_ms <= 1100);
                try std.testing.expect(try ops.readIngressBudget(request.header(ops.read_remaining_ms_header)) < self.timeout_ms);
                try std.testing.expect(request.header(ops.write_remaining_ms_header) == null);
                try std.testing.expect(std.mem.endsWith(u8, request.uri, ops.read_path));
                if (self.mode == .read_forbidden) return .{ .status = 403 };
                if (self.mode == .read_handoff) {
                    if (self.calls == 1) return error.DeadlineExceeded;
                    if (self.calls == 2) return .{ .status = 504 };
                    return .{ .status = 404, .body = try alloc.dupe(u8, "row not found") };
                }
                if (self.mode == .read_unavailable or self.calls == 1) return .{ .status = 503 };
                const row: ops.Row = .{ .json = "{}", .private_value = "\x00\xff" };
                return .{ .status = 200, .body = try row.encode(alloc) };
            }
            try std.testing.expect(std.mem.endsWith(u8, request.uri, ops.write_path));
            const wire_budget = try ops.IngressBudget.parse(request.header(ops.write_remaining_ms_header), request.header(ops.write_observation_ms_header));
            const budget = wire_budget.admission_ms;
            try std.testing.expect(wire_budget.observation_ms < self.timeout_ms);
            try std.testing.expectEqual((ops.WriteBudget{ .voter_ms = budget, .response_ms = self.timeout_ms }).observationMs(), wire_budget.observation_ms);
            try std.testing.expect(budget < self.timeout_ms and budget <= ops.exchange_timeout_ms);
            try std.testing.expect(self.timeout_ms <= ops.exchange_timeout_ms * 2);
            const tracker = request.delivery_tracker orelse return error.TestUnexpectedResult;
            var input = try std.json.parseFromSlice(ops.WriteRequest, alloc, request.body, .{});
            defer input.deinit();
            try std.testing.expect(!input.value.lookup.include_data_urls);
            if (self.calls == 1) {
                switch (self.mode) {
                    .not_sent => {
                        tracker.markNotSent();
                        return error.ConnectionRefused;
                    },
                    .lost_reply => {
                        tracker.markMayHaveBeenSent();
                        return error.ConnectionResetByPeer;
                    },
                    .no_outcome => return .{ .status = 503 },
                    .proxy_offline => if (!std.mem.startsWith(u8, request.uri, "https://leader.invalid/")) return .{ .status = 503 },
                    .preproposal_timeout => return reply(alloc, 504, outcome.raft_mutation_outcome_not_proposed, "DeadlineExceeded"),
                    .superseded => return reply(alloc, 503, outcome.raft_mutation_outcome_not_applied, "ManagedWriteSuperseded"),
                    .mismatched_supersession => return reply(alloc, 503, outcome.raft_mutation_outcome_not_applied, "ManagedWriteOutcomeUnknown"),
                    .ambiguous_timeout => return reply(alloc, 504, outcome.raft_mutation_outcome_unknown, "ManagedWriteOutcomeUnknown"),
                    .conflicting_outcomes => return @import("http_route_helpers.zig").textResponseWithHeaders(alloc, 503, "", &.{
                        .{ .name = outcome.raft_mutation_outcome_header, .value = outcome.raft_mutation_outcome_not_proposed },
                        .{ .name = outcome.raft_mutation_outcome_header, .value = outcome.raft_mutation_outcome_unknown },
                    }),
                    .invalid_commit => return reply(alloc, 200, outcome.raft_mutation_outcome_committed, "{}"),
                    .denied => return reply(alloc, 403, outcome.raft_mutation_outcome_not_proposed, ""),
                    .stale => {
                        try std.testing.expectEqual(@as(u64, 814), input.value.condition.?.preserve_private);
                        return reply(alloc, 409, outcome.raft_mutation_outcome_committed, "VersionConflict");
                    },
                    .duplicate => {
                        try std.testing.expect(input.value.condition.? == .absent);
                        return reply(alloc, 409, outcome.raft_mutation_outcome_committed, "UniqueConstraintViolation");
                    },
                    .upgrade => return reply(alloc, 409, outcome.raft_mutation_outcome_not_proposed, "TableTopologyProtocolUpgradeRequired"),
                    .rejected_by_follower => return reply(alloc, 503, outcome.raft_mutation_outcome_not_proposed, ""),
                    .read, .read_handoff, .read_unavailable, .read_forbidden, .read_receipt => unreachable,
                }
            }
            try std.testing.expect(std.mem.startsWith(u8, request.uri, "https://leader.invalid/"));
            return reply(alloc, 200, outcome.raft_mutation_outcome_committed, "{\"term\":3,\"index\":22}");
        }

        fn reply(alloc: std.mem.Allocator, status: u16, header: []const u8, data: []const u8) !http.HttpResponse {
            const body = try alloc.dupe(u8, data);
            errdefer alloc.free(body);
            const headers = try alloc.alloc(http.Header, 1);
            errdefer alloc.free(headers);
            const name = try alloc.dupe(u8, outcome.raft_mutation_outcome_header);
            errdefer alloc.free(name);
            headers[0] = .{ .name = name, .value = try alloc.dupe(u8, header) };
            return .{ .status = status, .headers = headers, .body = body };
        }

        fn now(_: *anyopaque) i128 {
            return 41 * std.time.ns_per_s;
        }

        fn catalog(_: *anyopaque, alloc: std.mem.Allocator, context: Context, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            try std.testing.expect(context.setting_admin);
            try std.testing.expect(call == .managed_table_point_route and call.managed_table_point_route.include_data_urls);
            return alloc.dupe(u8, "null");
        }
    };

    var fixture: Fixture = .{ .mode = .not_sent };
    const ApiHttpServer = @import("antfly_source_root").antfly_sources.http_server.ApiHttpServer;
    var api = ApiHttpServer.init(a, .{
        .session_executor = .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute }, .realtime_ns_fn = Fixture.now },
        .internal_service_secret = "0123456789abcdef0123456789abcdef",
        .internal_service_issuer = "managed-tests",
    }, .{ .ptr = &fixture, .vtable = &.{ .status = undefined, .system_catalog = Fixture.catalog } }, null, null);
    defer api.deinit();
    const client = try api.managedPointClient();
    const Binding = @FieldType(ops.Request, "expected");
    const group = @import("antfly_local_sources").common_group_ids.dataGroupIdFromHash(33);
    const binding: Binding = .{ .metadata_incarnation = "01010101010101010101010101010101".*, .metadata_group_id = 1, .group_id = group, .namespace = .{ .table_id = 9, .shard_id = group, .range_id = group } };
    const lookup: birth.PointRouteRequest = .{ .target = .{ .table = "managed" }, .key_hex = "ff", .include_data_urls = true };
    var absent = try api.resolveManagedPointRoute(a, lookup, .{});
    defer absent.deinit();
    try std.testing.expect(absent.value == null);
    var route: birth.PointRoute = undefined;
    route.preferred_voter = null;
    route.range = binding;
    route.cohort_digest = @splat(7);
    const identities = [_]@import("../metadata/store_root_enrollment.zig").Identity{ undefined, undefined, undefined };
    route.replicas = &identities;
    route.data_urls = &.{ "http://user@rejected.invalid", "https://follower.invalid", "https://leader.invalid/" };
    const put: ops.WriteRequest = .{ .lookup = lookup, .expected = binding, .grant = @constCast("grant"), .row = .{ .json = @constCast("{}") } };
    for ([_]Fixture.Scenario{ .not_sent, .rejected_by_follower, .superseded, .preproposal_timeout }) |mode| {
        api.managed_voters = .{};
        fixture = .{ .mode = mode };
        const written = try client.write(a, route, put, .{});
        try std.testing.expectEqual(@as(u64, 22), written.index);
        try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    }
    // A fresh client on the same server goes straight to the last successful
    // voter. On transfer, retry only after a proven refusal.
    try std.testing.expectEqual(@as(usize, 2), api.managed_voters.first(route));
    _ = try (try api.managedPointClient()).write(a, route, put, .{});
    try std.testing.expectEqual(@as(usize, 3), fixture.calls);
    var changed = route;
    changed.cohort_digest[0] ^= 1;
    try std.testing.expectEqual(@as(usize, 0), api.managed_voters.first(changed));
    var transferred = route;
    transferred.data_urls = &.{ "https://leader.invalid/", null, "https://follower.invalid" };
    fixture = .{ .mode = .rejected_by_follower };
    _ = try client.write(a, transferred, put, .{});
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
    try std.testing.expectEqual(@as(usize, 0), api.managed_voters.first(transferred));
    // The prior leader's proxy would return a bare 503. A newer catalog
    // observation must win over that hint before this non-idempotent write.
    var fresh = route;
    fresh.preferred_voter = 2;
    api.managed_voters.remember(fresh, 1);
    fixture = .{ .mode = .proxy_offline };
    _ = try client.write(a, fresh, put, .{});
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    for ([_]Fixture.Scenario{ .lost_reply, .no_outcome, .invalid_commit, .ambiguous_timeout, .mismatched_supersession, .conflicting_outcomes }) |mode| {
        api.managed_voters = .{};
        fixture = .{ .mode = mode };
        try std.testing.expectError(error.ManagedWriteOutcomeUnknown, client.write(a, route, put, .{}));
        try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    }
    fixture = .{ .mode = .preproposal_timeout };
    var one_voter = route;
    one_voter.replicas = route.replicas[0..1];
    one_voter.data_urls = &.{"https://follower.invalid"};
    try std.testing.expectError(error.ReadUnavailable, client.write(a, one_voter, put, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture = .{ .mode = .superseded };
    try std.testing.expectError(error.ReadUnavailable, client.write(a, one_voter, put, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture = .{ .mode = .preproposal_timeout };
    try std.testing.expectError(error.DeadlineExceeded, client.write(a, route, put, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(0, fixture.calls);
    // Simulate starting with only the previous voter's response reserve.
    const reserve_deadline = @import("antfly_platform").time.monotonicNs() + ops.max_reply_reserve_ms * std.time.ns_per_ms;
    try std.testing.expectError(error.ReadUnavailable, client.write(a, route, put, .{ .deadline_ns = reserve_deadline }));
    try std.testing.expectEqual(1, fixture.calls);
    fixture = .{ .mode = .denied };
    try std.testing.expectError(error.Forbidden, client.write(a, route, put, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    var wrong = put;
    wrong.expected.metadata_group_id += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, client.write(a, route, wrong, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);

    var conditional = put;
    conditional.condition = .{ .preserve_private = 814 };
    // A proof for one proposal cannot rule out an earlier execution of
    // the same operation. Force the caller to reconcile its ticket.
    var identified = conditional;
    identified.operation = .{ .observed_index = 77, .principal = @splat(1), .id = @splat(2), .intent_digest = @splat(3) };
    fixture = .{ .mode = .superseded };
    try std.testing.expectError(error.ManagedWriteOutcomeUnknown, client.write(a, route, identified, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture = .{ .mode = .lost_reply };
    try std.testing.expectError(error.ManagedWriteOutcomeUnknown, client.write(a, route, conditional, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture = .{ .mode = .stale };
    try std.testing.expectError(error.VersionConflict, client.write(a, route, conditional, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    conditional.condition = .absent;
    fixture = .{ .mode = .duplicate };
    try std.testing.expectError(error.UniqueConstraintViolation, client.write(a, route, conditional, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    try std.testing.expect(fixture.timeout_ms > ops.exchange_timeout_ms and fixture.timeout_ms <= 2 * ops.exchange_timeout_ms);
    fixture = .{ .mode = .duplicate };
    try std.testing.expectError(error.UniqueConstraintViolation, client.write(a, route, conditional, .{
        .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 750 * std.time.ns_per_ms,
    }));
    try std.testing.expect(fixture.timeout_ms > 0 and fixture.timeout_ms <= 750);
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture = .{ .mode = .upgrade };
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, client.write(a, route, conditional, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);

    const lookup_request: ops.Request = .{ .lookup = lookup, .expected = binding, .grant = @constCast("grant"), .decrypt = true };
    var tracked = lookup_request;
    tracked.decrypt = false;
    tracked.operation = .{ .observed_index = 77, .principal = @splat(1), .id = @splat(2), .intent_digest = @splat(3) };
    fixture = .{ .mode = .read_receipt };
    // A spent internal budget permits another observation only. The
    // caller's own deadline still cancels the operation.
    const spent: LookupBudget = .{ .cutoff = 0 };
    try std.testing.expectError(error.ReadUnavailable, client.exchange(a, route, tracked, .{}, false, spent));
    try std.testing.expectError(error.DeadlineExceeded, client.exchange(a, route, tracked, .{ .deadline_ns = 0 }, false, spent));
    try std.testing.expectEqual(0, fixture.calls);
    const observed = try client.readOperation(a, route, tracked, .{});
    try std.testing.expectEqual(77, observed.applied_index);
    try std.testing.expect(observed.observation == .unknown);
    try std.testing.expectEqual(2, fixture.calls);
    fixture = .{ .mode = .read_handoff };
    try std.testing.expectError(error.DeadlineExceeded, client.read(a, route, lookup_request, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(0, fixture.calls);
    try std.testing.expectEqual(null, try client.read(a, route, lookup_request, .{}));
    try std.testing.expectEqual(@as(usize, 3), fixture.calls);
    fixture = .{ .mode = .read_unavailable };
    try std.testing.expectError(error.ReadUnavailable, client.read(a, route, lookup_request, .{}));
    try std.testing.expectEqual(@as(usize, 4), fixture.calls);
    fixture = .{ .mode = .read_forbidden };
    try std.testing.expectError(error.Forbidden, client.read(a, route, lookup_request, .{}));
    try std.testing.expectEqual(@as(usize, 1), fixture.calls);
    fixture = .{ .mode = .read };
    var result = (try client.read(a, route, .{ .lookup = lookup, .expected = binding, .grant = @constCast("grant"), .decrypt = true }, .{})).?;
    defer result.deinit();
    try std.testing.expectEqualStrings("\x00\xff", result.row.private_value.?);
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
}
