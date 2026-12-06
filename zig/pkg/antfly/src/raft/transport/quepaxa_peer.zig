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

//! One mounted fixed-configuration replica. Local application and inbound
//! recorder mutations share a serialization boundary. Outbound socket work
//! runs after releasing it, including when a peer calls back concurrently.
const std = @import("std");
const http = @import("http_common.zig");
const route = @import("routes.zig").Routes.quepaxa_peer;

pub fn Peer(comptime Log: type) type {
    const Wire = Log.PeerProtocol;
    const n = Log.voter_count;
    return struct {
        const Self = @This();
        const Received = struct {
            response: http.HttpResponse,
            message: Wire.Message,
        };
        pub const Config = struct {
            // Dedicated cluster peer key, supplied through the host's secret
            // configuration. All members are trusted under the crash model.
            key: [32]u8,
            // Full RPC URI per voter, in the persisted membership order.
            endpoints: [n][]const u8,
            max_frame_bytes: usize,
            request_timeout_ms: u32,
        };
        io: std.Io,
        alloc: std.mem.Allocator,
        log: *Log,
        config: Config,
        transport: http.RequestExecutor,
        mutex: std.Io.Mutex = .init,
        transport_mutex: std.Io.Mutex = .init,

        pub fn executor(self: *Self) http.RequestExecutor {
            return .{ .ptr = self, .vtable = &.{ .execute = execute } };
        }
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (!std.mem.eql(u8, req.uri, route)) return .{ .status = 404 };
            if (req.method != .POST) return .{ .status = 405 };
            const body = self.handle(a, req.body) catch |err| switch (err) {
                error.UnauthenticatedPeer, error.UnknownVoter => return .{ .status = 403 },
                error.FrameTooLarge => return .{ .status = 413 },
                error.InvalidFrame, error.InvalidRequest, error.PayloadDigestMismatch, error.UnsupportedPeerProtocol, error.UnexpectedPeerMessage => return .{ .status = 400 },
                error.WrongSlot, error.ConflictingDecision, error.WrongRecipient => return .{ .status = 409 },
                error.RecoveryRequired => return .{ .status = 503 },
                else => return err,
            };
            return .{ .status = 200, .body = body, .owner_allocator = a };
        }

        fn handle(self: *Self, a: std.mem.Allocator, bytes: []const u8) ![]u8 {
            const req = try Wire.decode(&self.config.key, self.config.max_frame_bytes, bytes);
            if (!req.message.isRequest()) return error.UnexpectedPeerMessage;
            if (req.to != self.log.config.node) return error.WrongRecipient;
            if (std.mem.indexOfScalar(u64, &self.log.config.members, req.from) == null) return error.UnknownVoter;
            if (!std.meta.eql(req.slot, try self.log.slot(req.slot.index))) return error.WrongSlot;
            var owned: ?Log.Content = null;
            defer if (owned) |c| c.deinit(a);
            const message: Wire.Message = blk: {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                switch (req.message) {
                    .record => |r| {
                        if (r.content) |c| try self.log.retain(c.value, c.request, c.bytes);
                        const reply = self.log.record(r.req) catch |err| switch (err) {
                            error.MissingPayload => break :blk .missing,
                            else => return err,
                        };
                        break :blk .{ .vote = reply };
                    },
                    .learn => |c| {
                        try self.log.catchUp(req.from, req.slot, c.value, c.request, c.bytes);
                        break :blk .ack;
                    },
                    .fetch, .lookup => {
                        const value = if (req.message == .fetch) req.message.fetch else (try self.log.decision(req.slot)) orelse break :blk .undecided;
                        owned = self.log.fetch(a, value) catch |err| switch (err) {
                            error.MissingPayload => if (req.message == .fetch) break :blk .missing else return err,
                            else => return err,
                        };
                        const c: Wire.Content = .{ .value = value, .request = owned.?.request, .bytes = owned.?.bytes() };
                        break :blk if (req.message == .fetch) .{ .content = c } else .{ .learned = c };
                    },
                    else => return error.UnexpectedPeerMessage,
                }
            };
            return Wire.encode(a, &self.config.key, self.config.max_frame_bytes, .{
                .from = req.to,
                .to = req.from,
                .slot = req.slot,
                .correlation = try Wire.tag(bytes),
                .message = message,
            });
        }

        fn send(self: *Self, request: http.HttpRequest) !http.HttpResponse {
            if (self.transport.supportsConcurrentRequests()) return self.transport.execute(self.alloc, request);
            try self.transport_mutex.lock(self.io);
            defer self.transport_mutex.unlock(self.io);
            return self.transport.execute(self.alloc, request);
        }

        fn call(self: *Self, voter: usize, slot: Log.SlotId, message: Wire.Message) !Received {
            if (voter >= n) return error.UnknownVoter;
            const frame: Wire.Frame = .{ .from = self.log.config.node, .to = self.log.config.members[voter], .slot = slot, .message = message };
            const bytes = try Wire.encode(self.alloc, &self.config.key, self.config.max_frame_bytes, frame);
            defer self.alloc.free(bytes);
            var response: http.HttpResponse = if (voter == self.log.local)
                .{ .status = 200, .body = try self.handle(self.alloc, bytes) }
            else
                try self.send(.{
                    .method = .POST,
                    .uri = self.config.endpoints[voter],
                    .body = bytes,
                    .content_type = "application/octet-stream",
                    .max_response_bytes = self.config.max_frame_bytes,
                    .timeout_ms = self.config.request_timeout_ms,
                });
            errdefer response.deinit(self.alloc);
            if (response.status != 200) return error.PeerRequestFailed;
            const reply = try Wire.decode(&self.config.key, self.config.max_frame_bytes, response.body);
            try Wire.verifyResponse(frame, try Wire.tag(bytes), reply);
            return .{ .response = response, .message = reply.message };
        }

        fn localContent(self: *Self, value: u256) !Log.Content {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return self.log.fetch(self.alloc, value);
        }

        // An adopted value's bytes may reside on another recorder. Fetch
        // through authenticated membership and check the digest on admission.
        fn ensureContent(self: *Self, slot: Log.SlotId, value: u256) !void {
            for (0..n) |peer| {
                if (peer == self.log.local) continue;
                var got = self.call(peer, slot, .{ .fetch = value }) catch |err| switch (err) {
                    error.Canceled, error.OutOfMemory => return err,
                    else => continue,
                };
                defer got.response.deinit(self.alloc);
                if (got.message == .missing) continue;
                const c = got.message.content;
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                try self.log.retain(value, c.request, c.bytes);
                return;
            }
            return error.PayloadUnavailable;
        }

        pub const Start = union(enum) { committed: u64, proposal: Log.Proposal };

        pub fn start(self: *Self, request_id: u128, bytes: []const u8) !Start {
            if (self.config.max_frame_bytes < @max(Wire.vote_frame_size, Wire.record_with_content_overhead) or bytes.len > self.config.max_frame_bytes - Wire.record_with_content_overhead)
                return error.FrameTooLarge;
            const value = Log.digest(request_id, bytes);
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            if (try self.log.receipt(request_id, value)) |index| return .{ .committed = index };
            try self.log.retain(value, request_id, bytes);
            const index = try std.math.add(u64, self.log.committed, 1);
            return .{ .proposal = try self.log.propose(index, value) };
        }

        /// Each request belongs to one recorder and may be dispatched
        /// concurrently by the host. Slow-path messages carry only the vote
        /// unless the recorder explicitly asks for missing content.
        pub fn vote(self: *Self, voter: usize, req: Log.Request) !Log.Reply {
            var owned: ?Log.Content = null;
            defer if (owned) |c| c.deinit(self.alloc);
            if (req.step == 4) owned = self.localContent(req.proposal.value) catch |err| switch (err) {
                error.MissingPayload => null,
                else => return err,
            };
            for (0..2) |_| {
                const value = req.proposal.value;
                var got = try self.call(voter, req.slot, .{ .record = .{ .req = req, .content = if (owned) |c| .{ .value = value, .request = c.request, .bytes = c.bytes() } else null } });
                defer got.response.deinit(self.alloc);
                if (got.message == .vote) return got.message.vote;
                if (owned != null) return error.UnexpectedPeerMessage;
                owned = self.localContent(value) catch |err| switch (err) {
                    error.MissingPayload => blk: {
                        try self.ensureContent(req.slot, value);
                        break :blk try self.localContent(value);
                    },
                    else => return err,
                };
            }
            return error.UnexpectedPeerMessage;
        }

        pub fn accept(self: *Self, p: *Log.Proposal, voter: usize, reply: Log.Reply) !Log.Action {
            if (voter >= n) return error.UnknownVoter;
            {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                if (self.log.receive(p, self.log.config.members[voter], reply)) |result| return result else |err| {
                    if (err != error.MissingPayload) return err;
                }
            }
            try self.ensureContent(p.slot, p.decided.?);
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return self.log.receive(p, self.log.config.members[voter], reply);
        }

        const VoteResult = struct { voter: usize, reply: anyerror!Log.Reply };
        fn remoteVote(self: *Self, voter: usize, req: Log.Request) VoteResult {
            return .{ .voter = voter, .reply = self.vote(voter, req) };
        }

        /// Dispatch remote votes concurrently. All replies are correlated
        /// with their original requests; pending RPCs are cancelled and joined
        /// when a quorum advances the step. Keep local WAL I/O on the caller.
        pub fn round(self: *Self, p: *Log.Proposal, random: std.Random) !Log.Action {
            const Event = union(enum) { vote: VoteResult };
            var buffer: [n]Event = undefined;
            var sel = std.Io.Select(Event).init(self.io, &buffer);
            defer sel.cancelDiscard();
            for (0..n) |peer| {
                if (peer == self.log.local) continue;
                const req = try p.request(peer, random);
                try sel.concurrent(.vote, remoteVote, .{ self, peer, req });
            }
            const local = self.log.local;
            const local_reply = try self.vote(local, try p.request(local, random));
            const action = try self.accept(p, local, local_reply);
            if (action != .wait) return action;
            for (1..n) |_| {
                const result = (try sel.await()).vote;
                const reply = result.reply catch |err| switch (err) {
                    error.OutOfMemory, error.Canceled => return err,
                    else => continue,
                };
                const next = try self.accept(p, result.voter, reply);
                if (next != .wait) return next;
            }
            return error.QuorumUnavailable;
        }

        /// Progress the contiguous frontier, helping any already-bound slot
        /// to completion before trying this request again. A bounded attempt
        /// may be retried using the same request ID and bytes.
        pub fn submit(self: *Self, request_id: u128, bytes: []const u8, random: std.Random, step_budget: usize) !u64 {
            var steps: usize = 0;
            while (true) {
                var p = switch (try self.start(request_id, bytes)) {
                    .committed => |index| return index,
                    .proposal => |p| p,
                };
                while (steps < step_budget) {
                    steps += 1;
                    if (try self.round(&p, random) == .decide) break;
                } else return error.ProposalBudgetExhausted;
            }
        }

        /// Disseminate a durable decision. Peers that miss this notification
        /// can recover the same entry with catchUp.
        pub fn announce(self: *Self, voter: usize, index: u64) !void {
            const slot = try self.log.slot(index);
            const value = blk: {
                try self.mutex.lock(self.io);
                defer self.mutex.unlock(self.io);
                break :blk (try self.log.decision(slot)) orelse return error.UndecidedSlot;
            };
            const c = try self.localContent(value);
            defer c.deinit(self.alloc);
            var got = try self.call(voter, slot, .{ .learn = .{ .value = value, .request = c.request, .bytes = c.bytes() } });
            defer got.response.deinit(self.alloc);
        }

        /// Repair one missing slot from a peer. Serving the next client
        /// receipt may require repeating this for an earlier undecided gap.
        pub fn catchUp(self: *Self, from: usize, index: u64) !bool {
            const slot = try self.log.slot(index);
            var got = try self.call(from, slot, .lookup);
            defer got.response.deinit(self.alloc);
            if (got.message == .undecided) return false;
            const c = got.message.learned;
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            try self.log.catchUp(self.log.config.members[from], slot, c.value, c.request, c.bytes);
            return true;
        }

        pub fn applyOne(self: *Self, sink: anytype) !bool {
            try self.mutex.lock(self.io);
            defer self.mutex.unlock(self.io);
            return self.log.applyOne(self.alloc, sink);
        }
    };
}
