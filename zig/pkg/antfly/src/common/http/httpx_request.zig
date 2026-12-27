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
        .body = if (req.body.len == 0) null else req.body,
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
