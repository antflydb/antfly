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
const httpx = @import("httpx");
const common = @import("antfly_local_sources").common_http_http_common;

pub fn requestHeaders(alloc: std.mem.Allocator, req: common.HttpRequest) ![][2][]const u8 {
    const extra_count = @as(usize, @intFromBool(req.content_type != null)) +
        @as(usize, @intFromBool(req.authorization != null));
    const header_pairs = try alloc.alloc([2][]const u8, req.headers.len + extra_count);
    var header_index: usize = 0;
    if (req.content_type) |content_type| {
        header_pairs[header_index] = .{ "content-type", content_type };
        header_index += 1;
    }
    if (req.authorization) |authorization| {
        header_pairs[header_index] = .{ "authorization", authorization };
        header_index += 1;
    }
    for (req.headers) |header| {
        header_pairs[header_index] = .{ header.name, header.value };
        header_index += 1;
    }

    return header_pairs;
}

/// HTTPX shares its boolean probe between the network task and its caller.
/// Check a parent with no worker-safe probe on the owner at dispatch and
/// after the transport joins. Never reset the delivery observer on return.
pub fn checkOwnerCancellation(req: common.HttpRequest) error{Cancelled}!void {
    const cancellation = req.cancellation orelse return;
    const parent = cancellation.borrowed_token;
    if (parent.ptr == null or parent.check_fn == null or parent.is_cancelled_fn != null) return;
    if (cancellation.isCancelled()) return error.Cancelled;
}

/// Keep local setup and connection failures distinguishable from ambiguous
/// writes. The observer runs before the first possible send on HTTP/1 or
/// HTTP/2 and never clears delivery evidence from an earlier attempt.
pub fn requestOptions(req: common.HttpRequest, headers: []const [2][]const u8) httpx.RequestOptions {
    return .{
        .delivery_observer = if (req.delivery_tracker) |tracker| .{
            .context = tracker,
            .before_send = struct {
                fn mark(context: *anyopaque) void {
                    const observer: *common.RequestDeliveryTracker = @ptrCast(@alignCast(context));
                    observer.markMayHaveBeenSent();
                }
            }.mark,
        } else null,
        .headers = headers,
        // Both executors join their transport tasks before returning.
        .borrowed_body = if (req.body.len == 0) null else req.body,
        .timeout_ms = if (req.timeout_ms) |timeout_ms| timeout_ms else null,
        .cancellation = if (req.cancellation) |cancellation| blk: {
            const token = cancellation.token();
            break :blk httpx.CancellationToken.fromCallback(token.ptr, token.is_cancelled_fn);
        } else null,
        .follow_redirects = false,
    };
}

pub fn requestMethod(method: common.Method) httpx.Method {
    return switch (method) {
        .GET => .GET,
        .POST => .POST,
        .PUT => .PUT,
        .DELETE => .DELETE,
        .PATCH => .PATCH,
    };
}

/// Headers belong to the HTTPX response. Copy them before detaching the
/// body so allocation failure leaves the original response intact.
pub fn takeResponse(alloc: std.mem.Allocator, response: *httpx.Response) !common.HttpResponse {
    const content_type = if (response.contentType()) |value|
        try alloc.dupe(u8, value)
    else
        null;
    errdefer if (content_type) |value| alloc.free(value);

    var header_count: usize = 0;
    for (response.headers.iterator()) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, "content-type")) continue;
        header_count += 1;
    }
    const headers: []common.Header = if (header_count > 0)
        try alloc.alloc(common.Header, header_count)
    else
        @constCast((&[_]common.Header{})[0..]);
    var copied_headers: usize = 0;
    errdefer {
        for (headers[0..copied_headers]) |*header| header.deinit(alloc);
        if (header_count > 0) alloc.free(headers);
    }
    for (response.headers.iterator()) |header| {
        if (std.ascii.eqlIgnoreCase(header.name, "content-type")) continue;
        const owned_name = try alloc.dupe(u8, header.name);
        errdefer alloc.free(owned_name);
        headers[copied_headers] = .{
            .name = owned_name,
            .value = try alloc.dupe(u8, header.value),
        };
        copied_headers += 1;
    }

    return .{
        .status = response.status.code,
        .content_type = content_type,
        .headers = headers,
        .body = try response.takeBodyAlloc(alloc),
    };
}

test "HTTPX transport probes leave check-only cancellation and delivery to the owner" {
    const Owner = struct {
        checks: usize = 0,
        expired: bool = false,

        fn checkpoint(raw: *const anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            if (self.expired) return error.DeadlineExceeded;
        }
    };
    const t = std.testing;
    var owner = Owner{};
    var signal = common.RequestCancellation.fromToken(.{ .ptr = &owner, .check_fn = Owner.checkpoint });
    var tracker = common.RequestDeliveryTracker{};
    tracker.markNotSent();
    const req = common.HttpRequest{
        .uri = "http://peer",
        .method = .POST,
        .cancellation = &signal,
        .delivery_tracker = &tracker,
        .timeout_ms = 173,
    };
    const options = requestOptions(req, &.{});
    const probe = options.cancellation.?;
    try t.expectEqual(173, options.timeout_ms.?);
    owner.expired = true;
    try t.expect(!probe.isCancelled());
    try t.expectEqual(@as(usize, 0), owner.checks);
    try t.expectError(error.Cancelled, checkOwnerCancellation(req));
    try t.expectEqual(.not_sent, tracker.load());

    owner.expired = false;
    try checkOwnerCancellation(req);
    const observer = options.delivery_observer.?;
    observer.before_send(observer.context);
    owner.expired = true;
    try t.expect(!probe.isCancelled());
    try t.expectEqual(@as(usize, 2), owner.checks);
    try t.expectError(error.Cancelled, checkOwnerCancellation(req));
    try t.expectEqual(.may_have_been_sent, tracker.load());
    try t.expectError(error.DeadlineExceeded, signal.token().check());

    signal.cancel();
    try t.expect(probe.isCancelled());
    try t.expectError(error.Canceled, signal.token().check());
    try t.expectEqual(@as(usize, 4), owner.checks);
}

test "HTTPX frame bodies borrow request bytes and transfer matching response storage" {
    const a = std.testing.allocator;
    const frame = try a.alloc(u8, 1 << 20);
    @memset(frame, 71);
    var source = httpx.Response.init(a, 200);
    defer source.deinit();
    source.body = frame;
    source.body_owned = true;
    try source.headers.set("Content-Type", "application/octet-stream");
    try source.headers.set("X-Index", "57");
    const options = requestOptions(.{ .uri = "http://peer", .method = .POST, .body = frame }, &.{});
    try std.testing.expect(options.body == null);
    try std.testing.expect(options.borrowed_body.?.ptr == frame.ptr);
    var result = try takeResponse(a, &source);
    defer result.deinit(a);
    try std.testing.expect(result.body.ptr == frame.ptr);
    try std.testing.expect(source.body == null);
    try std.testing.expectEqualStrings("application/octet-stream", result.content_type.?);
    try std.testing.expectEqualStrings("57", result.header("X-Index").?);
}

test "HTTPX frame bodies retain source ownership on response allocation failure" {
    const Check = struct {
        fn run(alloc: std.mem.Allocator) !void {
            const a = std.testing.allocator;
            var source = httpx.Response.init(a, 503);
            defer source.deinit();
            try source.headers.set("Content-Type", "application/json");
            try source.headers.set("Retry-After", "1");
            source.body = try a.dupe(u8, "{}");
            source.body_owned = true;
            var result = takeResponse(alloc, &source) catch |err| {
                try std.testing.expect(source.body_owned);
                try std.testing.expectEqualStrings("{}", source.body.?);
                return err;
            };
            defer result.deinit(alloc);
            try std.testing.expectEqual(503, result.status);
            try std.testing.expectEqualStrings("1", result.header("retry-after").?);
            try std.testing.expectEqualStrings("{}", result.body);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}
