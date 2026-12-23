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
const qp = @import("root.zig");

const Mac = std.crypto.auth.hmac.sha2.HmacSha256;
pub const Tag = [Mac.mac_length]u8;
pub const request_tag: Tag = @splat(0);

pub const Route = struct { node: u64, group: u64, epoch: u64 };
const magic = "QPN1";
const envelope_size = 5 + 5 * 8 + 2 * Mac.mac_length;

/// Unauthenticated dispatch hint. The selected replica still authenticates
/// the original frame and validates its recipient, sender and slot.
pub fn routeHint(bytes: []const u8) !Route {
    if (bytes.len < envelope_size or !std.mem.eql(u8, bytes[0..4], magic)) return error.InvalidFrame;
    const key = Route{
        .node = std.mem.readInt(u64, bytes[13..21], .little),
        .group = std.mem.readInt(u64, bytes[21..29], .little),
        .epoch = std.mem.readInt(u64, bytes[29..37], .little),
    };
    if (key.node == 0 or key.group == 0 or key.epoch == 0) return error.InvalidFrame;
    return key;
}

/// All integer fields have fixed widths. The authenticator covers the message
/// kind, both endpoint identities, slot, request correlation and payload.
/// HTTP retries may replay a request; every peer operation is idempotent.
pub fn Protocol(comptime voters: usize) type {
    const Q = qp.Slot(u256, voters);
    return struct {
        const vote_payload_size = 16 + 37 * 3;
        pub const vote_frame_size = envelope_size + vote_payload_size;
        pub const record_with_content_overhead = envelope_size + 94;
        pub const Content = struct { value: u256, request: u128, bytes: []const u8 };
        pub const Record = struct {
            req: Q.Request,
            content: ?Content,
            /// Decision digest for the immediately preceding slot in this epoch.
            predecessor: ?u256 = null,
        };
        const Kind = enum(u8) { record = 1, vote, learn, fetch, content, lookup, learned, ack, missing, undecided, read_probe, read_bound, candidate, prefix_needed, handoff_info, history_bound, history_lookup, history_entry, decoder_probe, decoder_version, successor_plan_probe, capability_read_probe = 22, statement_probe, statement_capability };
        pub const Message = union(Kind) {
            record: Record,
            vote: Q.Reply,
            learn: Content,
            fetch: u256,
            content: Content,
            lookup,
            learned: Content,
            ack,
            missing,
            undecided,
            read_probe: [32]u8,
            read_bound: u64,
            candidate,
            prefix_needed: u64,
            handoff_info,
            history_bound: struct { index: u64, hash: [32]u8, application: u64, incarnation: ?[32]u8 = null, snapshot_base: ?qp.membership.Anchor = null },
            history_lookup,
            history_entry: struct { epoch: u64, content: Content },
            decoder_probe: [32]u8,
            decoder_version: u16,
            successor_plan_probe: [32]u8,
            /// A read bound conditional on live application capabilities.
            /// Keep this tag distinct so an old receiver cannot acknowledge it.
            capability_read_probe: struct { nonce: [32]u8, required: u64 },
            statement_probe: [32]u8,
            statement_capability: struct { decoder: u16, profile: u16, install_format: u16 },

            pub fn isRequest(self: Message) bool {
                return switch (self) {
                    .record, .learn, .fetch, .lookup, .read_probe, .candidate, .handoff_info, .history_lookup, .decoder_probe, .successor_plan_probe, .capability_read_probe, .statement_probe => true,
                    else => false,
                };
            }
        };
        pub const Frame = struct {
            from: u64,
            to: u64,
            slot: qp.SlotId,
            correlation: Tag = request_tag,
            message: Message,
        };

        fn proposal(w: *std.Io.Writer, p: Q.Proposal) !void {
            try w.writeInt(u32, p.priority, .little);
            try w.writeByte(p.author);
            try w.writeInt(u256, p.value, .big);
        }
        fn content(w: *std.Io.Writer, c: Content) !void {
            try w.writeInt(u256, c.value, .big);
            try w.writeInt(u128, c.request, .little);
            try w.writeAll(c.bytes);
        }

        pub fn encode(a: std.mem.Allocator, key: *const [32]u8, max_bytes: usize, frame: Frame) ![]u8 {
            const payload_size = switch (frame.message) {
                .record => |r| blk: {
                    const fixed: usize = if (r.predecessor != null) 46 + 32 else 46;
                    break :blk if (r.content) |c| try std.math.add(usize, fixed + 48, c.bytes.len) else fixed;
                },
                .vote => vote_payload_size,
                .learn, .learned, .content => |c| try std.math.add(usize, 48, c.bytes.len),
                .fetch, .read_probe, .decoder_probe, .successor_plan_probe, .statement_probe => 32,
                .capability_read_probe => 40,
                .decoder_version => 2,
                .statement_capability => 6,
                .read_bound, .prefix_needed => 8,
                .history_bound => |bound| blk: {
                    if (bound.snapshot_base != null and bound.incarnation == null) return error.InvalidFrame;
                    break :blk @as(usize, if (bound.snapshot_base != null) 120 else if (bound.incarnation != null) 80 else 48);
                },
                .history_entry => |v| try std.math.add(usize, 56, v.content.bytes.len),
                else => 0,
            };
            const total = try std.math.add(usize, envelope_size, payload_size);
            if (total > max_bytes) return error.FrameTooLarge;
            const buffer = try a.alloc(u8, total);
            errdefer a.free(buffer);
            var w = std.Io.Writer.fixed(buffer[0 .. total - Mac.mac_length]);
            try w.writeAll(magic);
            try w.writeByte(@backingInt(frame.message));
            for ([_]u64{ frame.from, frame.to, frame.slot.group, frame.slot.configuration, frame.slot.index }) |v| try w.writeInt(u64, v, .little);
            try w.writeAll(&frame.correlation);
            switch (frame.message) {
                .record => |r| {
                    if (!std.meta.eql(r.req.slot, frame.slot)) return error.WrongSlot;
                    try w.writeInt(u64, r.req.step, .little);
                    try proposal(&w, r.req.proposal);
                    const flags: u8 = @as(u8, @intFromBool(r.content != null)) | (@as(u8, @intFromBool(r.predecessor != null)) << 1);
                    try w.writeByte(flags);
                    if (r.predecessor) |value| {
                        if (frame.slot.index <= 1) return error.InvalidFrame;
                        try w.writeInt(u256, value, .big);
                    }
                    if (r.content) |c| try content(&w, c);
                },
                .vote => |v| {
                    if (!std.meta.eql(v.slot, frame.slot)) return error.WrongSlot;
                    try w.writeInt(u64, v.request_step, .little);
                    try w.writeInt(u64, v.step, .little);
                    for ([_]Q.Proposal{ v.submitted, v.first, v.previous }) |p| try proposal(&w, p);
                },
                .learn, .learned, .content => |c| try content(&w, c),
                .fetch => |value| try w.writeInt(u256, value, .big),
                .read_probe, .decoder_probe, .successor_plan_probe, .statement_probe => |nonce| try w.writeAll(&nonce),
                .capability_read_probe => |probe| {
                    if (probe.required == 0) return error.InvalidFrame;
                    try w.writeAll(&probe.nonce);
                    try w.writeInt(u64, probe.required, .little);
                },
                .decoder_version => |version| try w.writeInt(u16, version, .little),
                .statement_capability => |capability| {
                    try w.writeInt(u16, capability.decoder, .little);
                    try w.writeInt(u16, capability.profile, .little);
                    try w.writeInt(u16, capability.install_format, .little);
                },
                .history_bound => |b| {
                    try w.writeInt(u64, b.index, .little);
                    try w.writeAll(&b.hash);
                    try w.writeInt(u64, b.application, .little);
                    if (b.incarnation) |id| try w.writeAll(&id);
                    if (b.snapshot_base) |base| {
                        try w.writeInt(u64, base.index, .little);
                        try w.writeAll(&base.hash);
                    }
                },
                .history_entry => |e| {
                    try w.writeInt(u64, e.epoch, .little);
                    try content(&w, e.content);
                },
                .read_bound, .prefix_needed => |index| try w.writeInt(u64, index, .little),
                else => {},
            }
            std.debug.assert(w.buffered().len == total - Mac.mac_length);
            Mac.create(buffer[total - Mac.mac_length ..][0..Mac.mac_length], w.buffered(), key);
            return buffer;
        }

        const Reader = struct {
            bytes: []const u8,

            fn take(self: *Reader, comptime n: usize) !*const [n]u8 {
                if (self.bytes.len < n) return error.InvalidFrame;
                const out = self.bytes[0..n];
                self.bytes = self.bytes[n..];
                return out;
            }
            fn int(self: *Reader, comptime T: type) !T {
                return std.mem.readInt(T, try self.take(@bitSizeOf(T) / 8), if (T == u256) .big else .little);
            }
            fn readProposal(self: *Reader) !Q.Proposal {
                return .{ .priority = try self.int(u32), .author = try self.int(u8), .value = try self.int(u256) };
            }
            fn readContent(self: *Reader) !Content {
                const value = try self.int(u256);
                const request = try self.int(u128);
                const data = self.bytes;
                self.bytes = &.{};
                return .{ .value = value, .request = request, .bytes = data };
            }
        };

        /// Inspect only enough unauthenticated header to select a read-only
        /// receiver key. decode authenticates every field before dispatch.
        pub fn transferReceiver(bytes: []const u8) ?u64 {
            if (bytes.len < 13 or (bytes[4] != @backingInt(Kind.handoff_info) and bytes[4] != @backingInt(Kind.history_lookup))) return null;
            return std.mem.readInt(u64, bytes[5..13], .little);
        }

        pub fn tag(bytes: []const u8) !Tag {
            if (bytes.len < Mac.mac_length) return error.InvalidFrame;
            return bytes[bytes.len - Mac.mac_length ..][0..Mac.mac_length].*;
        }
        pub fn decode(key: *const [32]u8, max_bytes: usize, bytes: []const u8) !Frame {
            if (bytes.len > max_bytes) return error.FrameTooLarge;
            const provided = try tag(bytes);
            var r = Reader{ .bytes = bytes[0 .. bytes.len - Mac.mac_length] };
            var expected: Tag = undefined;
            Mac.create(&expected, r.bytes, key);
            if (!std.crypto.timing_safe.eql(Tag, expected, provided)) return error.UnauthenticatedPeer;
            if (!std.mem.eql(u8, try r.take(4), magic)) return error.UnsupportedPeerProtocol;
            const kind = std.enums.fromInt(Kind, try r.int(u8)) orelse return error.InvalidFrame;
            const from = try r.int(u64);
            const to = try r.int(u64);
            const slot: qp.SlotId = .{ .group = try r.int(u64), .configuration = try r.int(u64), .index = try r.int(u64) };
            const correlation = (try r.take(Mac.mac_length)).*;
            if (from == 0 or to == 0 or slot.group == 0 or slot.configuration == 0 or slot.index == 0) return error.InvalidFrame;
            const msg: Message = switch (kind) {
                .record => blk: {
                    const req: Q.Request = .{ .slot = slot, .step = try r.int(u64), .proposal = try r.readProposal() };
                    _ = try (Q.Recorder{}).after(req);
                    const flags = try r.int(u8);
                    if (flags > 3 or (flags & 2 != 0 and slot.index <= 1)) return error.InvalidFrame;
                    const predecessor = if (flags & 2 != 0) try r.int(u256) else null;
                    const c = if (flags & 1 != 0) try r.readContent() else null;
                    if (c) |v| if (v.value != req.proposal.value) return error.PayloadDigestMismatch;
                    break :blk .{ .record = .{ .req = req, .content = c, .predecessor = predecessor } };
                },
                .vote => .{ .vote = .{ .slot = slot, .request_step = try r.int(u64), .step = try r.int(u64), .submitted = try r.readProposal(), .first = try r.readProposal(), .previous = try r.readProposal() } },
                .learn => .{ .learn = try r.readContent() },
                .fetch => .{ .fetch = try r.int(u256) },
                .content => .{ .content = try r.readContent() },
                .lookup => .lookup,
                .learned => .{ .learned = try r.readContent() },
                .ack => .ack,
                .missing => .missing,
                .undecided => .undecided,
                .read_probe => .{ .read_probe = (try r.take(32)).* },
                .decoder_probe => .{ .decoder_probe = (try r.take(32)).* },
                .decoder_version => .{ .decoder_version = try r.int(u16) },
                .statement_probe => .{ .statement_probe = (try r.take(32)).* },
                .statement_capability => .{ .statement_capability = .{ .decoder = try r.int(u16), .profile = try r.int(u16), .install_format = try r.int(u16) } },
                .successor_plan_probe => .{ .successor_plan_probe = (try r.take(32)).* },
                .capability_read_probe => blk: {
                    const nonce = (try r.take(32)).*;
                    const required = try r.int(u64);
                    if (required == 0) return error.InvalidFrame;
                    break :blk .{ .capability_read_probe = .{ .nonce = nonce, .required = required } };
                },
                .read_bound => .{ .read_bound = try r.int(u64) },
                .candidate => .candidate,
                .handoff_info => .handoff_info,
                .history_lookup => .history_lookup,
                .history_bound => .{ .history_bound = .{
                    .index = try r.int(u64),
                    .hash = (try r.take(32)).*,
                    .application = try r.int(u64),
                    .incarnation = if (r.bytes.len != 0) (try r.take(32)).* else null,
                    .snapshot_base = if (r.bytes.len != 0) .{ .index = try r.int(u64), .hash = (try r.take(32)).* } else null,
                } },
                .history_entry => .{ .history_entry = .{ .epoch = try r.int(u64), .content = try r.readContent() } },
                .prefix_needed => .{ .prefix_needed = try r.int(u64) },
            };
            if (r.bytes.len != 0 or (msg.isRequest() and !std.meta.eql(correlation, request_tag))) return error.InvalidFrame;
            return .{ .from = from, .to = to, .slot = slot, .correlation = correlation, .message = msg };
        }

        pub fn verifyResponse(req: Frame, request_mac: Tag, response: Frame) !void {
            if (req.from != response.to or req.to != response.from or !std.meta.eql(req.slot, response.slot) or
                !std.meta.eql(request_mac, response.correlation)) return error.MismatchedResponse;
            const valid = switch (req.message) {
                .record => response.message == .vote or response.message == .missing or
                    (response.message == .prefix_needed and response.message.prefix_needed > 0 and response.message.prefix_needed < req.slot.index),
                .fetch => |v| response.message == .missing or (response.message == .content and response.message.content.value == v),
                .read_probe, .capability_read_probe => response.message == .read_bound,
                .decoder_probe => response.message == .decoder_version,
                .statement_probe => response.message == .statement_capability,
                .successor_plan_probe => response.message == .ack,
                .handoff_info => response.message == .history_bound,
                .history_lookup => response.message == .history_entry,
                .candidate => response.message == .learned or response.message == .content or response.message == .undecided,
                .lookup => response.message == .learned or response.message == .undecided,
                .learn => response.message == .ack,
                else => false,
            };
            if (!valid) return error.UnexpectedPeerMessage;
        }
    };
}

test "authenticated peer frames bind each vote to a slot, recipient and exact request" {
    const a = std.testing.allocator;
    const W = Protocol(3);
    const key: [32]u8 = @splat(0x98);
    const other_key: [32]u8 = @splat(0x99);
    const id: qp.SlotId = .{ .group = 8, .configuration = 11, .index = 19 };
    const q = qp.Slot(u256, 3);
    const data = "hello\x00world";
    const p: q.Proposal = .{ .priority = std.math.maxInt(u32), .author = 0, .value = (@as(u256, 1) << 247) + 81 };
    const request: W.Frame = .{
        .from = 91,
        .to = 93,
        .slot = id,
        .message = .{ .record = .{ .req = .{ .slot = id, .step = 4, .proposal = p }, .content = .{ .value = p.value, .request = 71, .bytes = data } } },
    };
    const encoded = try W.encode(a, &key, 4096, request);
    defer a.free(encoded);
    try std.testing.expectEqual(W.record_with_content_overhead + data.len, encoded.len);
    try std.testing.expectError(error.FrameTooLarge, W.encode(a, &key, encoded.len - 1, request));
    try std.testing.expectError(error.FrameTooLarge, W.decode(&key, encoded.len - 1, encoded));
    try std.testing.expectError(error.UnauthenticatedPeer, W.decode(&other_key, 4096, encoded));
    const decoded = try W.decode(&key, encoded.len, encoded);
    try std.testing.expectEqualDeep(request, decoded);
    const response: W.Frame = .{
        .from = 93,
        .to = 91,
        .slot = id,
        .correlation = try W.tag(encoded),
        .message = .{ .vote = .{ .slot = id, .request_step = 4, .step = 4, .submitted = p, .first = p, .previous = .{} } },
    };
    const answer = try W.encode(a, &key, 4096, response);
    defer a.free(answer);
    const vote = try W.decode(&key, 4096, answer);
    try W.verifyResponse(request, try W.tag(encoded), vote);
    var wrong = vote;
    wrong.to = 92;
    try std.testing.expectError(error.MismatchedResponse, W.verifyResponse(request, try W.tag(encoded), wrong));
    wrong = vote;
    wrong.correlation[0] ^= 1;
    try std.testing.expectError(error.MismatchedResponse, W.verifyResponse(request, try W.tag(encoded), wrong));
    wrong = vote;
    wrong.message = .ack;
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, try W.tag(encoded), wrong));
    encoded[encoded.len - Mac.mac_length - 1] ^= 1;
    try std.testing.expectError(error.UnauthenticatedPeer, W.decode(&key, 4096, encoded));

    var with_predecessor = request;
    with_predecessor.message.record.predecessor = p.value + 1;
    const extended = try W.encode(a, &key, 4096, with_predecessor);
    defer a.free(extended);
    try std.testing.expectEqual(encoded.len + 32, extended.len);
    try std.testing.expectEqualDeep(with_predecessor, try W.decode(&key, 4096, extended));
    try std.testing.expectError(error.MismatchedResponse, W.verifyResponse(with_predecessor, try W.tag(extended), vote));
    extended[extended.len - Mac.mac_length - data.len - 48 - 1] ^= 1;
    try std.testing.expectError(error.UnauthenticatedPeer, W.decode(&key, 4096, extended));
    with_predecessor.slot.index = 1;
    with_predecessor.message.record.req.slot = with_predecessor.slot;
    try std.testing.expectError(error.InvalidFrame, W.encode(a, &key, 4096, with_predecessor));
}

test "read quorum replies are bound to the fresh challenge" {
    const W = Protocol(3);
    const key: [32]u8 = @splat(41);
    var req: W.Frame = .{
        .from = 18,
        .to = 21,
        .slot = .{ .group = 7, .configuration = 3, .index = 1 },
        .message = .{ .read_probe = @splat(11) },
    };
    const old = try W.encode(std.testing.allocator, &key, 512, req);
    defer std.testing.allocator.free(old);
    const ack: W.Frame = .{ .from = 21, .to = 18, .slot = req.slot, .correlation = try W.tag(old), .message = .{ .read_bound = 9 } };
    const response = try W.encode(std.testing.allocator, &key, 512, ack);
    defer std.testing.allocator.free(response);
    const decoded = try W.decode(&key, 512, response);
    try W.verifyResponse(req, try W.tag(old), decoded);
    var guarded = req;
    guarded.message = .{ .capability_read_probe = .{ .nonce = req.message.read_probe, .required = 1 } };
    const wire = try W.encode(std.testing.allocator, &key, 512, guarded);
    defer std.testing.allocator.free(wire);
    try std.testing.expectEqualDeep(guarded, try W.decode(&key, 512, wire));
    try std.testing.expectError(error.MismatchedResponse, W.verifyResponse(guarded, try W.tag(wire), decoded));
    guarded.message.capability_read_probe.required = 0;
    try std.testing.expectError(error.InvalidFrame, W.encode(std.testing.allocator, &key, 512, guarded));
    req.message.read_probe[0] += 1;
    const fresh = try W.encode(std.testing.allocator, &key, 512, req);
    defer std.testing.allocator.free(fresh);
    try std.testing.expectError(error.MismatchedResponse, W.verifyResponse(req, try W.tag(fresh), decoded));
}

test "statement probes preserve the tenant capability wire tag" {
    const W = Protocol(3);
    try std.testing.expectEqual(22, @backingInt(W.Kind.capability_read_probe));
    try std.testing.expectEqual(23, @backingInt(W.Kind.statement_probe));
    try std.testing.expectEqual(24, @backingInt(W.Kind.statement_capability));
}

test "statement profile replies require their own fresh probe" {
    const W = Protocol(3);
    const key: [32]u8 = @splat(41);
    const a = std.testing.allocator;
    var probe: W.Frame = .{
        .from = 18,
        .to = 21,
        .slot = .{ .group = 7, .configuration = 3, .index = 1 },
        .message = .{ .statement_probe = @splat(11) },
    };
    const request = try W.encode(a, &key, 512, probe);
    defer a.free(request);
    try std.testing.expectEqualDeep(probe, try W.decode(&key, 512, request));
    var ack: W.Frame = .{ .from = 21, .to = 18, .slot = probe.slot, .correlation = try W.tag(request), .message = .{ .statement_capability = .{ .decoder = 83, .profile = 13, .install_format = 5 } } };
    const bytes = try W.encode(a, &key, 512, ack);
    defer a.free(bytes);
    const decoded = try W.decode(&key, 512, bytes);
    try std.testing.expectEqualDeep(ack, decoded);
    try W.verifyResponse(probe, try W.tag(request), decoded);
    ack.message = .{ .decoder_version = 83 };
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(probe, try W.tag(request), ack));
    probe.message.statement_probe[0] += 1;
    const next = try W.encode(a, &key, 512, probe);
    defer a.free(next);
    try std.testing.expectError(error.MismatchedResponse, W.verifyResponse(probe, try W.tag(next), decoded));
}

test "routing hints use authenticated wire identity across voter counts" {
    const key: [32]u8 = @splat(3);
    const id: Route = .{ .group = 0x100a000010, .epoch = 0x100000001, .node = 0x100050001 };
    inline for (.{ 1, 3, 5 }) |count| {
        const W = Protocol(count);
        const bytes = try W.encode(std.testing.allocator, &key, 4096, .{
            .from = 7,
            .to = id.node,
            .slot = .{ .group = id.group, .configuration = id.epoch, .index = 1 },
            .message = .handoff_info,
        });
        defer std.testing.allocator.free(bytes);
        for (0..bytes.len) |length| try std.testing.expectError(error.InvalidFrame, routeHint(bytes[0..length]));
        try std.testing.expectEqual(id, try routeHint(bytes));
        bytes[0] ^= 1;
        try std.testing.expectError(error.InvalidFrame, routeHint(bytes));
        bytes[0] ^= 1;
        bytes[21] ^= 1;
        try std.testing.expectEqual(id.group ^ 1, (try routeHint(bytes)).group);
        try std.testing.expectError(error.UnauthenticatedPeer, W.decode(&key, 4096, bytes));
    }
}
