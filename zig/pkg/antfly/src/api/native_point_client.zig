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
const point = @import("native_point_operations.zig");
const birth = @import("../metadata/native_primary_birth.zig");
const http = @import("../raft/transport/http_common.zig");
const auth = @import("internal_service_auth.zig");
const time = @import("antfly_platform").time;
const wire = @import("../metadata/http_routes.zig").Routes;
const Context = @import("antfly_local_sources").api_operation.RequestContext;

pub const OwnedRow = struct {
    alloc: std.mem.Allocator,
    row: point.Row,

    pub fn deinit(self: *OwnedRow) void {
        std.crypto.secureZero(u8, self.row.json);
        self.alloc.free(self.row.json);
        self.* = undefined;
    }
};

pub const Client = struct {
    executor: http.RequestExecutor,
    secret: []const u8,
    issuer: []const u8,

    pub const WriteOptions = struct {
        path: []const u8,
        max_bytes: usize,
        timeout_ms: u32 = point.timeout_ms,
        authority: ?struct { secret: []const u8, issuer: []const u8 } = null,
    };

    pub fn write(self: Client, a: std.mem.Allocator, route: birth.PointRoute, request: point.WriteRequest, input: Context) !point.WriteReceipt {
        return self.writeToOwners(a, route.endpoints, route.mounted, .{ .path = point.write_path, .max_bytes = point.max_write_request_bytes }, request, input);
    }

    pub fn writeToOwners(self: Client, a: std.mem.Allocator, endpoints: []const birth.PointRoute.Endpoint, mounted: @import("../metadata/native_primary_readiness.zig").MountPosition, options: WriteOptions, request: anytype, input: Context) !point.WriteReceipt {
        var context = try input.platformDeadline();
        context.deadline_ns = @min(context.deadline_ns orelse std.math.maxInt(u64), time.monotonicNs() +| 3 * @as(u64, options.timeout_ms) * std.time.ns_per_ms);
        context.deadline_io = null;
        try context.ensureActive();
        const body = try std.json.Stringify.valueAlloc(a, request, .{});
        defer {
            std.crypto.secureZero(u8, body);
            a.free(body);
        }
        if (body.len > options.max_bytes) return error.DocumentTooLarge;
        const now = self.executor.realtimeNs() orelse time.realtimeNs();
        const token = try auth.tokenAlloc(a, .{ .secret = self.secret, .issuer = self.issuer }, @intCast(@divFloor(now, std.time.ns_per_s)));
        defer {
            std.crypto.secureZero(u8, token);
            a.free(token);
        }
        const authority = @import("../system_catalog/setting_authority.zig");
        const grant = if (options.authority) |keys|
            try authority.sign(a, keys.secret, keys.issuer, .admin, body, @intCast(@divFloor(now, std.time.ns_per_s)))
        else
            null;
        defer if (grant) |bytes| {
            std.crypto.secureZero(u8, bytes);
            a.free(bytes);
        };
        const headers = [_]http.RequestHeader{
            .{ .name = auth.header_name, .value = token },
            .{ .name = authority.header_name, .value = grant orelse "" },
        };
        const cancellation = http.RequestCancellation.fromToken(context.cancellation);
        for ([_]bool{ true, false }) |use_hint| {
            for (endpoints) |endpoint| {
                if ((endpoint.target.node_id == mounted.leader_id) != use_hint) continue;
                const base = endpoint.api_url orelse continue;
                if (!@import("../metadata/managed_replica_cohort.zig").Candidate.validUrl(base)) continue;
                try context.ensureActive();
                const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, base, "/"), options.path });
                defer a.free(uri);
                var delivery: http.RequestDeliveryTracker = .{};
                var response = self.executor.execute(a, .{
                    .method = .POST,
                    .uri = uri,
                    .content_type = "application/json",
                    .headers = headers[0..if (grant == null) 1 else 2],
                    .body = body,
                    .timeout_ms = @min((try context.remainingTimeoutMs()).?, options.timeout_ms + 100),
                    .max_response_bytes = 1024,
                    .cancellation = &cancellation,
                    .delivery_tracker = &delivery,
                }) catch |err| {
                    if (delivery.load() != .not_sent) return error.RaftBatchWriteOutcomeUnknown;
                    switch (err) {
                        error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => return err,
                        else => continue,
                    }
                };
                defer response.deinit(a);
                const outcome = response.header(wire.raft_mutation_outcome_header) orelse return error.RaftBatchWriteOutcomeUnknown;
                if (response.status == 200 and std.mem.eql(u8, outcome, wire.raft_mutation_outcome_committed)) {
                    const parsed = std.json.parseFromSlice(point.WriteReceipt, a, response.body, .{}) catch return error.RaftBatchWriteOutcomeUnknown;
                    defer parsed.deinit();
                    if (parsed.value.term < mounted.term or parsed.value.index <= mounted.index)
                        return error.RaftBatchWriteOutcomeUnknown;
                    return parsed.value;
                }
                if (!std.mem.eql(u8, outcome, wire.raft_mutation_outcome_not_proposed)) return error.RaftBatchWriteOutcomeUnknown;
                switch (response.status) {
                    400 => return error.InvalidBatchRequest,
                    403 => return error.Forbidden,
                    409 => {
                        if (std.mem.eql(u8, response.body, "UnsupportedOperation")) return error.UnsupportedOperation;
                        return error.CatalogGenerationChanged;
                    },
                    413 => return error.DocumentTooLarge,
                    503, 504 => {},
                    else => return error.RaftBatchWriteOutcomeUnknown,
                }
            }
        }
        try context.ensureActive();
        return error.ReadUnavailable;
    }

    pub fn read(self: Client, a: std.mem.Allocator, route: birth.PointRoute, lookup: birth.PointRouteRequest, input: Context) !?OwnedRow {
        var context = try input.platformDeadline();
        context.deadline_ns = @min(context.deadline_ns orelse std.math.maxInt(u64), time.monotonicNs() +| 3 * std.time.ns_per_s);
        context.deadline_io = null;
        try context.ensureActive();
        const body = try std.json.Stringify.valueAlloc(a, point.Request{ .lookup = lookup, .expected = route.binding() }, .{});
        defer {
            std.crypto.secureZero(u8, body);
            a.free(body);
        }
        if (body.len > point.max_request_bytes) return error.InvalidCatalogMutation;
        const now = self.executor.realtimeNs() orelse time.realtimeNs();
        const token = try auth.tokenAlloc(a, .{ .secret = self.secret, .issuer = self.issuer }, @intCast(@divFloor(now, std.time.ns_per_s)));
        defer {
            std.crypto.secureZero(u8, token);
            a.free(token);
        }
        const cancellation = http.RequestCancellation.fromToken(context.cancellation);
        // A mounted leader can change after the catalog observation. Start
        // with its hint and then try the remaining admitted voters.
        for ([_]bool{ true, false }) |use_hint| {
            for (route.endpoints) |endpoint| {
                if ((endpoint.target.node_id == route.mounted.leader_id) != use_hint) continue;
                const base = endpoint.api_url orelse continue;
                if (!@import("../metadata/managed_replica_cohort.zig").Candidate.validUrl(base)) continue;
                try context.ensureActive();
                const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, base, "/"), point.read_path });
                defer a.free(uri);
                var response = self.executor.execute(a, .{
                    .method = .POST,
                    .uri = uri,
                    .content_type = "application/json",
                    .headers = &.{.{ .name = auth.header_name, .value = token }},
                    .body = body,
                    .timeout_ms = @min((try context.remainingTimeoutMs()).?, point.timeout_ms + 100),
                    .max_response_bytes = point.max_response_bytes,
                    .cancellation = &cancellation,
                }) catch |err| switch (err) {
                    error.OutOfMemory, error.Canceled, error.Cancelled, error.DeadlineExceeded => return err,
                    else => continue,
                };
                defer response.deinit(a);
                defer std.crypto.secureZero(u8, response.body);
                switch (response.status) {
                    200 => {
                        const raw = response.header(point.version_header) orelse return error.InvalidResponse;
                        const version = std.fmt.parseUnsigned(u64, raw, 10) catch return error.InvalidResponse;
                        if (response.body.len == 0 or response.body.len > point.max_response_bytes) return error.InvalidResponse;
                        const result: OwnedRow = .{ .alloc = response.owner_allocator orelse a, .row = .{ .json = response.body, .version = version } };
                        response.body = &.{};
                        return result;
                    },
                    404 => if (std.mem.eql(u8, response.body, "row not found")) return null,
                    409 => return error.CatalogGenerationChanged,
                    413 => return error.DocumentTooLarge,
                    401, 403 => return error.ReadUnavailable,
                    503, 504 => {},
                    else => return error.InvalidResponse,
                }
            }
        }
        try context.ensureActive();
        return error.ReadUnavailable;
    }
};
