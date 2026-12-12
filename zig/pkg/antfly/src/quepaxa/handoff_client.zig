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

//! Read a sealed predecessor from an old replica using a receiver-specific key.
const std = @import("std");
const http = @import("antfly_local_sources").common_http_http_common;
const operation = @import("antfly_local_sources").api_operation;

pub fn Client(comptime Log: type) type {
    const Wire = Log.PeerProtocol;
    return struct {
        const Self = @This();
        group: u64,
        epoch: u64,
        /// An inherited-history donor serves a cut from the preceding epoch.
        history_epoch: ?u64 = null,
        donor: u64,
        receiver: u64,
        /// Identity authorized by the receiver's placement. Null selects an
        /// existing unscoped predecessor.
        expected_incarnation: ?[32]u8 = null,
        key: [32]u8,
        endpoint: []const u8 = "",
        /// Resolve the predecessor donor, including when it is outside the successor roster.
        peer_resolver: ?@import("../replication/peer_resolver.zig").PeerResolver = null,
        transport: http.RequestExecutor,
        max_bytes: usize,
        timeout_ms: u32,
        context: operation.RequestContext = .{},

        const Result = struct { response: http.HttpResponse, message: Wire.Message };
        fn call(self: *const Self, a: std.mem.Allocator, index: u64, message: Wire.Message) !Result {
            try self.context.ensureActive();
            const request: Wire.Frame = .{ .from = self.receiver, .to = self.donor, .slot = .{ .group = self.group, .configuration = self.epoch, .index = index }, .message = message };
            const frame = try Wire.encode(a, &self.key, self.max_bytes, request);
            defer a.free(frame);
            const resolved = if (self.peer_resolver) |resolver| try resolver.resolveHttpUri(a, self.group, self.donor, @import("router.zig").peer_route) else null;
            defer if (resolved) |uri| a.free(uri);
            const uri = resolved orelse self.endpoint;
            if (uri.len == 0) return error.UnknownPeer;
            var cancellation = http.RequestCancellation.fromToken(self.context.cancellation);
            const timeout = @min(self.timeout_ms, (try self.context.remainingTimeoutMs()) orelse self.timeout_ms);
            var response = try self.transport.execute(a, .{ .method = .POST, .uri = uri, .body = frame, .content_type = "application/octet-stream", .max_response_bytes = self.max_bytes, .timeout_ms = timeout, .cancellation = &cancellation });
            errdefer response.deinit(a);
            if (response.status != 200) return error.HandoffUnavailable;
            const reply = try Wire.decode(&self.key, self.max_bytes, response.body);
            try Wire.verifyResponse(request, try Wire.tag(frame), reply);
            return .{ .response = response, .message = reply.message };
        }

        pub fn handoffInfo(self: *const Self, a: std.mem.Allocator) !Log.History {
            var r = try self.call(a, 1, .handoff_info);
            defer r.response.deinit(a);
            const b = r.message.history_bound;
            if (!std.meta.eql(b.incarnation, self.expected_incarnation)) return error.WrongPredecessorIncarnation;
            return .{ .group = self.group, .epoch = self.history_epoch orelse self.epoch, .application = b.application, .incarnation = b.incarnation, .anchor = .{ .index = b.index, .hash = b.hash }, .snapshot_base = b.snapshot_base };
        }

        const Content = struct {
            request: u128,
            data: []const u8,
            owned: http.HttpResponse,
            pub fn bytes(self: Content) []const u8 {
                return self.data;
            }
            pub fn deinit(self: Content, a: std.mem.Allocator) void {
                var owned = self.owned;
                owned.deinit(a);
            }
        };
        const Entry = struct { slot: Log.SlotId, value: u256, disposition: enum { execute, reconfigure }, content: Content };
        pub fn next(self: *const Self, a: std.mem.Allocator, after: u64) !?Entry {
            const index = try std.math.add(u64, after, 1);
            var r = try self.call(a, index, .history_lookup);
            errdefer r.response.deinit(a);
            const e = r.message.history_entry;
            if (e.epoch == 0 or e.epoch > (self.history_epoch orelse self.epoch)) return error.InvalidHistoricalEpoch;
            const control = try Log.isControl(e.content.value, e.content.request, e.content.bytes);
            return .{ .slot = .{ .group = self.group, .configuration = e.epoch, .index = index }, .value = e.content.value, .disposition = if (control) .reconfigure else .execute, .content = .{ .request = e.content.request, .data = e.content.bytes, .owned = r.response } };
        }
    };
}
