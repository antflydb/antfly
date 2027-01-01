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

//! Administrative transport shared by the planner and predecessor voters.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const auth = @import("../api/internal_service_auth.zig");
const control = @import("quepaxa_successor_control.zig");
const authority = @import("../system_catalog/setting_authority.zig");
const successor = @import("../metadata/quepaxa_successor_plan.zig");
const http = @import("../common/http/mod.zig");
const time = @import("antfly_platform").time;

pub const Client = struct {
    io: std.Io,
    executor: http.RequestExecutor,
    service: auth.Config,
    setting_secret: []const u8,
    setting_issuer: []const u8,
    timeout_ms: ?u32 = null,
    cancellation: ?*const http.http_common.RequestCancellation = null,

    pub fn pathFor(a: std.mem.Allocator, group: u64, table: []const u8) ![]u8 {
        return std.fmt.allocPrint(a, "/internal/v1/groups/{d}/tables/{s}{s}", .{
            group, try @import("../metadata/http_client.zig").percentEncodePathComponent(a, table), control.suffix,
        });
    }

    pub fn execute(self: Client, comptime T: type, a: std.mem.Allocator, endpoint: []const u8, path: []const u8, command: control.Command) !T {
        const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, endpoint, "/"), path });
        const body = try std.json.Stringify.valueAlloc(a, command, .{});
        const now: i64 = @intCast(@divFloor(time.realtimeNs(), std.time.ns_per_s));
        const grant = try authority.sign(a, self.setting_secret, self.setting_issuer, .admin, body, now);
        const copying = command.action == .prepare_learner or command.action == .copy_learner;
        const limit: u32 = if (copying) 30_000 else 5_000;
        const timeout = @min(self.timeout_ms orelse limit, limit);
        if (timeout == 0) return error.DeadlineExceeded;
        var timeout_buf: [10]u8 = undefined;
        var response = try auth.executeRequest(a, self.executor, .{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .headers = &.{
                .{ .name = authority.header_name, .value = grant },
                .{ .name = "X-Antfly-Timeout-Ms", .value = try std.fmt.bufPrint(&timeout_buf, "{d}", .{timeout}) },
            },
            .timeout_ms = timeout,
            .cancellation = self.cancellation,
            .max_response_bytes = if (T == successor.ReadyReceipt) successor.ReadyReceipt.max_response_bytes else control.max_request_bytes,
            .body = body,
        }, self.service);
        defer response.deinit(a);
        if (response.status == 503 and std.mem.eql(u8, response.body, "TransitionDestinationProvisioningBusy"))
            return error.TransitionDestinationProvisioningBusy;
        if ((command.action == .seal or command.action == .check_destination) and response.status == 426 and
            std.mem.eql(u8, response.body, "ApplicationDecoderUnavailable"))
            return error.ApplicationDecoderUnavailable;
        if (response.status != 200) return error.SuccessorControlUnavailable;
        return record_reader.parseFromSliceLeaky(T, a, response.body, .{});
    }

    pub fn attempt(self: Client, comptime T: type, a: std.mem.Allocator, endpoint: []const u8, path: []const u8, command: control.Command) !?T {
        // A normal inventory refresh shares the data server's admission
        // mutex with staging. A busy reply is a pre-admission rejection.
        // Give it a bounded chance to clear before skipping a healthy voter.
        const delays = [_]u64{ 10, 25, 50, 100, 200 };
        var retry: usize = 0;
        while (true) {
            return self.execute(T, a, endpoint, path, command) catch |err| switch (err) {
                error.Canceled, error.Cancelled, error.OutOfMemory, error.ApplicationDecoderUnavailable => return err,
                error.TransitionDestinationProvisioningBusy => {
                    if (retry == delays.len) return null;
                    try self.io.sleep(.fromMilliseconds(@intCast(delays[retry])), .awake);
                    retry += 1;
                    continue;
                },
                else => return null,
            };
        }
    }

    // Any HTTP response proves the address is reachable. Local resource
    // errors, DNS failures, and certificate errors do not prove a store died.
    pub fn failedProbe(self: Client, a: std.mem.Allocator, endpoint: []const u8) !bool {
        const uri = try std.fmt.allocPrint(a, "{s}/healthz", .{std.mem.trimEnd(u8, endpoint, "/")});
        var response = self.executor.execute(a, .{
            .method = .GET,
            .uri = uri,
            .timeout_ms = 400,
            .max_response_bytes = 4096,
        }) catch |err| switch (err) {
            error.Canceled, error.Cancelled, error.OutOfMemory => return err,
            error.ConnectionRefused, error.ConnectionTimedOut, error.NetworkUnreachable, error.HostUnreachable, error.Timeout => return true,
            else => return false,
        };
        response.deinit(a);
        return false;
    }
};
