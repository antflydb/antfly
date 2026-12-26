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
        pub const max_range_entries = 16;
        pub const range_frame_overhead = envelope_size + 1;
        pub const handoff_image_overhead = envelope_size;
        pub const handoff_piece_overhead = envelope_size + 48;
        pub const handoff_chunk_request_max_size = envelope_size + 52;
        // Extended packages spool to disk. Frame limits still bound each
        // chunk, and the inline format retains its own smaller limit.
        pub const max_handoff_snapshot_bytes = 16 << 30;
        pub const legacy_max_handoff_snapshot_bytes = 1 << 30;
        pub const max_inline_handoff_snapshot_bytes = 256 * 1024 * 1024;
        pub const SnapshotChunk = struct {
            offset: u64,
            max_total: u64,
            limit: u32,
            image_id: ?Tag = null,

            fn validate(self: SnapshotChunk) !void {
                if (self.limit == 0 or self.max_total > max_handoff_snapshot_bytes or self.offset >= self.max_total or
                    (self.offset == 0) != (self.image_id == null)) return error.InvalidFrame;
            }
        };
        pub const SnapshotPiece = struct {
            image_id: Tag,
            total: u64,
            offset: u64,
            bytes: []const u8,

            fn validate(self: SnapshotPiece) !void {
                if (self.total > max_handoff_snapshot_bytes or self.offset >= self.total or
                    self.bytes.len == 0 or self.bytes.len > self.total - self.offset) return error.InvalidFrame;
            }
        };
        pub const content_frame_overhead = envelope_size + 48;
        pub const RangeRequest = struct {
            limit: u8,
            max_bytes: u32,

            fn validate(self: RangeRequest) !void {
                if (self.limit == 0 or self.limit > max_range_entries or self.max_bytes < range_frame_overhead)
                    return error.InvalidFrame;
            }
        };
        pub const Range = struct {
            count: u8,
            bytes: []const u8,

            pub fn entrySize(c: Content) !usize {
                if (c.bytes.len > std.math.maxInt(u32)) return error.FrameTooLarge;
                return std.math.add(usize, 52, c.bytes.len);
            }

            pub fn writeEntry(w: *std.Io.Writer, c: Content) !void {
                _ = try entrySize(c);
                try w.writeInt(u32, @intCast(c.bytes.len), .little);
                try content(w, c);
            }

            pub fn next(self: *Range) !?Content {
                if (self.count == 0) return null;
                var reader: Reader = .{ .bytes = self.bytes };
                const len = try reader.int(u32);
                const value = try reader.int(u256);
                const request = try reader.int(u128);
                if (reader.bytes.len < len) return error.InvalidFrame;
                self.count -= 1;
                self.bytes = reader.bytes[len..];
                return .{ .value = value, .request = request, .bytes = reader.bytes[0..len] };
            }

            fn validate(self: Range, start: u64) !void {
                if (self.count == 0 or self.count > max_range_entries or start > std.math.maxInt(u64) - (@as(u64, self.count) - 1))
                    return error.InvalidFrame;
                var range = self;
                while (try range.next()) |_| {}
                if (range.bytes.len != 0) return error.InvalidFrame;
            }
        };
        pub const HistoryEntry = struct { epoch: u64, content: Content };
        pub const HistoryRange = struct {
            count: u8,
            bytes: []const u8,

            pub fn entrySize(entry: Content) !usize {
                return std.math.add(usize, 8, try Range.entrySize(entry));
            }

            pub fn writeEntry(w: *std.Io.Writer, epoch: u64, entry: Content) !void {
                try w.writeInt(u64, epoch, .little);
                try Range.writeEntry(w, entry);
            }

            pub fn next(self: *HistoryRange) !?HistoryEntry {
                if (self.count == 0) return null;
                var r: Reader = .{ .bytes = self.bytes };
                const epoch = try r.int(u64);
                if (epoch == 0) return error.InvalidFrame;
                var content_range: Range = .{ .count = self.count, .bytes = r.bytes };
                const entry = (try content_range.next()).?;
                self.count = content_range.count;
                self.bytes = content_range.bytes;
                return .{ .epoch = epoch, .content = entry };
            }

            fn validate(self: HistoryRange, slot: qp.SlotId) !void {
                if (self.count == 0 or self.count > max_range_entries or slot.index > std.math.maxInt(u64) - (@as(u64, self.count) - 1))
                    return error.InvalidFrame;
                var range = self;
                while (try range.next()) |entry| {
                    if (entry.epoch > slot.configuration) return error.InvalidFrame;
                }
                if (range.bytes.len != 0) return error.InvalidFrame;
            }
        };
        pub const Record = struct {
            req: Q.Request,
            content: ?Content,
            /// Decision digest for the immediately preceding slot in this epoch.
            predecessor: ?u256 = null,
        };
        const Kind = enum(u8) { record = 1, vote, learn, fetch, content, lookup, learned, ack, missing, undecided, read_probe, read_bound, candidate, prefix_needed, handoff_info, history_bound, history_lookup, history_entry, decoder_probe, decoder_version, successor_plan_probe, lookup_range, learned_range, candidate_range, handoff_snapshot, handoff_image, handoff_snapshot_unavailable, handoff_snapshot_chunk, handoff_snapshot_piece, history_range, history_entries, compacted_history_lookup, compacted_history_entry, voter_history_lookup, voter_snapshot_info, voter_snapshot_chunk, voter_snapshot_required, maintenance_probe, voter_history_range, voter_history_entries, compacted_history_range, learner_snapshot_chunk, sealed_history_prefix, capability_read_probe, statement_probe, statement_capability };
        /// Handoff info is independent of the requested slot. This request
        /// index opts into a reply that can report the compaction boundary.
        pub const handoff_compaction_probe_index = 2;
        pub const CompactedIdentity = union(enum(u8)) {
            unrecorded = 0,
            absent = 1,
            fingerprint: [32]u8 = 2,
            slot_bound = 4,
            expired_windowed = 5,
        };

        pub const VoterHistoryEntry = struct {
            epoch: u64,
            value: u256,
            request: u128,
            payload: union(enum) { command: []const u8, compacted: CompactedIdentity },
        };

        /// Compact records still include the original request and fingerprint.
        /// A page may cross the point at which command bodies were pruned.
        pub const VoterHistoryRange = struct {
            count: u8,
            bytes: []const u8,

            pub fn entrySize(entry: VoterHistoryEntry) !usize {
                return switch (entry.payload) {
                    .command => |body| blk: {
                        if (body.len > std.math.maxInt(u32)) return error.FrameTooLarge;
                        break :blk try std.math.add(usize, 61, body.len);
                    },
                    .compacted => |identity| 57 + @as(usize, if (identity == .fingerprint) 32 else 0),
                };
            }

            pub fn writeEntry(w: *std.Io.Writer, entry: VoterHistoryEntry) !void {
                _ = try entrySize(entry);
                try w.writeInt(u64, entry.epoch, .little);
                try w.writeInt(u256, entry.value, .big);
                try w.writeInt(u128, entry.request, .little);
                switch (entry.payload) {
                    .command => |bytes| {
                        try w.writeByte(3);
                        try w.writeInt(u32, @intCast(bytes.len), .little);
                        try w.writeAll(bytes);
                    },
                    .compacted => |identity| {
                        try w.writeByte(@backingInt(identity));
                        if (identity == .fingerprint) try w.writeAll(&identity.fingerprint);
                    },
                }
            }

            pub fn next(self: *VoterHistoryRange) !?VoterHistoryEntry {
                if (self.count == 0) return null;
                var reader: Reader = .{ .bytes = self.bytes };
                const entry: VoterHistoryEntry = .{
                    .epoch = try reader.int(u64),
                    .value = try reader.int(u256),
                    .request = try reader.int(u128),
                    .payload = switch (try reader.int(u8)) {
                        0 => .{ .compacted = .unrecorded },
                        1 => .{ .compacted = .absent },
                        2 => .{ .compacted = .{ .fingerprint = (try reader.take(32)).* } },
                        4 => .{ .compacted = .slot_bound },
                        5 => .{ .compacted = .expired_windowed },
                        3 => command: {
                            const len = try reader.int(u32);
                            if (reader.bytes.len < len) return error.InvalidFrame;
                            const bytes = reader.bytes[0..len];
                            reader.bytes = reader.bytes[len..];
                            break :command .{ .command = bytes };
                        },
                        else => return error.InvalidFrame,
                    },
                };
                self.count -= 1;
                self.bytes = reader.bytes;
                return entry;
            }

            fn validate(self: VoterHistoryRange, slot: qp.SlotId) !void {
                if (self.count == 0 or self.count > max_range_entries or slot.index > std.math.maxInt(u64) - (@as(u64, self.count) - 1))
                    return error.InvalidFrame;
                var range = self;
                while (try range.next()) |entry| {
                    if (entry.epoch == 0 or entry.epoch > slot.configuration) return error.InvalidFrame;
                }
                if (range.bytes.len != 0) return error.InvalidFrame;
            }
        };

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
            history_bound: struct { index: u64, hash: [32]u8, application: u64, incarnation: ?[32]u8 = null, snapshot_base: ?qp.membership.Anchor = null, compacted_through: u64 = 0 },
            history_lookup,
            history_entry: HistoryEntry,
            decoder_probe: [32]u8,
            decoder_version: u16,
            successor_plan_probe: [32]u8,
            lookup_range: RangeRequest,
            learned_range: Range,
            candidate_range: RangeRequest,
            handoff_snapshot: u32,
            handoff_image: []const u8,
            handoff_snapshot_unavailable,
            handoff_snapshot_chunk: SnapshotChunk,
            handoff_snapshot_piece: SnapshotPiece,
            history_range: RangeRequest,
            history_entries: HistoryRange,
            compacted_history_lookup,
            compacted_history_entry: struct { epoch: u64, value: u256, request: u128, identity: CompactedIdentity },
            voter_history_lookup,
            voter_snapshot_info,
            voter_snapshot_chunk: SnapshotChunk,
            voter_snapshot_required: u64,
            maintenance_probe: [32]u8,
            voter_history_range: RangeRequest,
            voter_history_entries: VoterHistoryRange,
            compacted_history_range: RangeRequest,
            learner_snapshot_chunk: SnapshotChunk,
            sealed_history_prefix,
            /// A read bound conditional on live application capabilities.
            /// Keep this tag distinct so an old receiver cannot acknowledge it.
            capability_read_probe: struct { nonce: [32]u8, required: u64 },
            statement_probe: [32]u8,
            statement_capability: struct { decoder: u16, profile: u16, install_format: u16 },

            pub fn isRequest(self: Message) bool {
                return switch (self) {
                    .record, .learn, .fetch, .lookup, .read_probe, .candidate, .handoff_info, .history_lookup, .decoder_probe, .successor_plan_probe, .lookup_range, .candidate_range, .handoff_snapshot, .handoff_snapshot_chunk, .history_range, .compacted_history_lookup, .voter_history_lookup, .voter_snapshot_info, .voter_snapshot_chunk, .maintenance_probe, .voter_history_range, .compacted_history_range, .learner_snapshot_chunk, .sealed_history_prefix, .capability_read_probe, .statement_probe => true,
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
            const payload_size: usize = switch (frame.message) {
                .record => |r| blk: {
                    const fixed: usize = if (r.predecessor != null) 46 + 32 else 46;
                    break :blk if (r.content) |c| try std.math.add(usize, fixed + 48, c.bytes.len) else fixed;
                },
                .vote => vote_payload_size,
                .learn, .learned, .content => |c| try std.math.add(usize, 48, c.bytes.len),
                .fetch, .read_probe, .decoder_probe, .successor_plan_probe, .maintenance_probe, .statement_probe => 32,
                .capability_read_probe => 40,
                .decoder_version => 2,
                .statement_capability => 6,
                .handoff_snapshot => 4,
                .handoff_image => |bytes| bytes.len,
                .handoff_snapshot_chunk, .voter_snapshot_chunk, .learner_snapshot_chunk => |chunk| if (chunk.image_id == null) 20 else 52,
                .handoff_snapshot_piece => |piece| try std.math.add(usize, 48, piece.bytes.len),
                .lookup_range, .candidate_range, .history_range, .voter_history_range, .compacted_history_range => 5,
                .learned_range => |range| try std.math.add(usize, 1, range.bytes.len),
                .voter_history_entries => |range| try std.math.add(usize, 1, range.bytes.len),
                .history_entries => |range| try std.math.add(usize, 1, range.bytes.len),
                .read_bound, .prefix_needed, .voter_snapshot_required => 8,
                .history_bound => |bound| blk: {
                    if (bound.snapshot_base != null and bound.incarnation == null) return error.InvalidFrame;
                    if (bound.compacted_through > bound.index) return error.InvalidFrame;
                    const base: usize = if (bound.snapshot_base != null) 120 else if (bound.incarnation != null) 80 else 48;
                    break :blk base + @as(usize, if (bound.compacted_through != 0) 8 else 0);
                },
                .history_entry => |v| try std.math.add(usize, 56, v.content.bytes.len),
                .compacted_history_entry => |entry| 57 + @as(usize, if (entry.identity == .fingerprint) 32 else 0),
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
                .read_probe, .decoder_probe, .successor_plan_probe, .maintenance_probe, .statement_probe => |nonce| try w.writeAll(&nonce),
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
                .handoff_snapshot => |limit| {
                    if (limit == 0) return error.InvalidFrame;
                    try w.writeInt(u32, limit, .little);
                },
                .handoff_snapshot_chunk, .voter_snapshot_chunk, .learner_snapshot_chunk => |chunk| {
                    try chunk.validate();
                    try w.writeInt(u64, chunk.offset, .little);
                    try w.writeInt(u64, chunk.max_total, .little);
                    try w.writeInt(u32, chunk.limit, .little);
                    if (chunk.image_id) |image_id| try w.writeAll(&image_id);
                },
                .handoff_snapshot_piece => |piece| {
                    try piece.validate();
                    try w.writeAll(&piece.image_id);
                    try w.writeInt(u64, piece.total, .little);
                    try w.writeInt(u64, piece.offset, .little);
                    try w.writeAll(piece.bytes);
                },
                .handoff_image => |bytes| {
                    if (bytes.len == 0) return error.InvalidFrame;
                    try w.writeAll(bytes);
                },
                .lookup_range, .candidate_range, .history_range, .voter_history_range, .compacted_history_range => |range| {
                    try range.validate();
                    try w.writeByte(range.limit);
                    try w.writeInt(u32, range.max_bytes, .little);
                },
                .learned_range => |range| {
                    try range.validate(frame.slot.index);
                    try w.writeByte(range.count);
                    try w.writeAll(range.bytes);
                },
                .voter_history_entries => |range| {
                    try range.validate(frame.slot);
                    try w.writeByte(range.count);
                    try w.writeAll(range.bytes);
                },
                .history_entries => |range| {
                    try range.validate(frame.slot);
                    try w.writeByte(range.count);
                    try w.writeAll(range.bytes);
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
                    if (b.compacted_through != 0) try w.writeInt(u64, b.compacted_through, .little);
                },
                .history_entry => |e| {
                    try w.writeInt(u64, e.epoch, .little);
                    try content(&w, e.content);
                },
                .compacted_history_entry => |entry| {
                    try w.writeInt(u64, entry.epoch, .little);
                    try w.writeInt(u256, entry.value, .big);
                    try w.writeInt(u128, entry.request, .little);
                    try w.writeByte(@backingInt(entry.identity));
                    if (entry.identity == .fingerprint) try w.writeAll(&entry.identity.fingerprint);
                },
                .read_bound, .prefix_needed, .voter_snapshot_required => |index| try w.writeInt(u64, index, .little),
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
            if (bytes.len < 13) return null;
            const kind = std.enums.fromInt(Kind, bytes[4]) orelse return null;
            return switch (kind) {
                .handoff_info, .history_lookup, .handoff_snapshot, .handoff_snapshot_chunk, .history_range, .compacted_history_lookup, .compacted_history_range, .sealed_history_prefix => std.mem.readInt(u64, bytes[5..13], .little),
                else => null,
            };
        }

        /// Select the plan-specific learner key before authenticating the frame.
        pub fn learnerReceiver(bytes: []const u8) ?u64 {
            if (bytes.len < 13 or bytes[4] != @backingInt(Kind.learner_snapshot_chunk)) return null;
            return std.mem.readInt(u64, bytes[5..13], .little);
        }

        pub fn learnerKey(handoff_key: [32]u8, plan_digest: [32]u8) [32]u8 {
            var mac = Mac.init(&handoff_key);
            mac.update("QuePaxa learner checkpoint v1");
            mac.update(&plan_digest);
            return mac.finalResult();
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
                .lookup_range, .candidate_range, .history_range, .voter_history_range, .compacted_history_range => blk: {
                    const range: RangeRequest = .{ .limit = try r.int(u8), .max_bytes = try r.int(u32) };
                    try range.validate();
                    break :blk switch (kind) {
                        .lookup_range => .{ .lookup_range = range },
                        .candidate_range => .{ .candidate_range = range },
                        .history_range => .{ .history_range = range },
                        .voter_history_range => .{ .voter_history_range = range },
                        .compacted_history_range => .{ .compacted_history_range = range },
                        else => unreachable,
                    };
                },
                .learned_range => blk: {
                    const range: Range = .{ .count = try r.int(u8), .bytes = r.bytes };
                    try range.validate(slot.index);
                    r.bytes = &.{};
                    break :blk .{ .learned_range = range };
                },
                .voter_history_entries => blk: {
                    const range: VoterHistoryRange = .{ .count = try r.int(u8), .bytes = r.bytes };
                    try range.validate(slot);
                    r.bytes = &.{};
                    break :blk .{ .voter_history_entries = range };
                },
                .history_entries => blk: {
                    const range: HistoryRange = .{ .count = try r.int(u8), .bytes = r.bytes };
                    try range.validate(slot);
                    r.bytes = &.{};
                    break :blk .{ .history_entries = range };
                },
                .learned => .{ .learned = try r.readContent() },
                .ack => .ack,
                .missing => .missing,
                .undecided => .undecided,
                .read_probe => .{ .read_probe = (try r.take(32)).* },
                .decoder_probe => .{ .decoder_probe = (try r.take(32)).* },
                .maintenance_probe => .{ .maintenance_probe = (try r.take(32)).* },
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
                .handoff_snapshot => blk: {
                    const limit = try r.int(u32);
                    if (limit == 0) return error.InvalidFrame;
                    break :blk .{ .handoff_snapshot = limit };
                },
                .handoff_image => blk: {
                    const package = r.bytes;
                    if (package.len == 0) return error.InvalidFrame;
                    r.bytes = &.{};
                    break :blk .{ .handoff_image = package };
                },
                .handoff_snapshot_unavailable => .handoff_snapshot_unavailable,
                .handoff_snapshot_chunk, .voter_snapshot_chunk, .learner_snapshot_chunk => blk: {
                    const offset = try r.int(u64);
                    const chunk: SnapshotChunk = .{
                        .offset = offset,
                        .max_total = try r.int(u64),
                        .limit = try r.int(u32),
                        .image_id = if (offset == 0) null else (try r.take(Mac.mac_length)).*,
                    };
                    try chunk.validate();
                    break :blk switch (kind) {
                        .handoff_snapshot_chunk => .{ .handoff_snapshot_chunk = chunk },
                        .voter_snapshot_chunk => .{ .voter_snapshot_chunk = chunk },
                        .learner_snapshot_chunk => .{ .learner_snapshot_chunk = chunk },
                        else => unreachable,
                    };
                },
                .handoff_snapshot_piece => blk: {
                    const piece: SnapshotPiece = .{
                        .image_id = (try r.take(Mac.mac_length)).*,
                        .total = try r.int(u64),
                        .offset = try r.int(u64),
                        .bytes = r.bytes,
                    };
                    try piece.validate();
                    r.bytes = &.{};
                    break :blk .{ .handoff_snapshot_piece = piece };
                },
                .history_lookup => .history_lookup,
                .sealed_history_prefix => .sealed_history_prefix,
                .history_bound => blk: {
                    const layout = r.bytes.len;
                    if (layout != 48 and layout != 56 and layout != 80 and layout != 88 and layout != 120 and layout != 128)
                        return error.InvalidFrame;
                    const index = try r.int(u64);
                    const hash = (try r.take(32)).*;
                    const application = try r.int(u64);
                    const incarnation = if (layout >= 80) (try r.take(32)).* else null;
                    const snapshot_base: ?qp.membership.Anchor = if (layout >= 120) .{ .index = try r.int(u64), .hash = (try r.take(32)).* } else null;
                    const compacted_through = if (r.bytes.len == 8) boundary: {
                        const value = try r.int(u64);
                        if (value == 0 or value > index) return error.InvalidFrame;
                        break :boundary value;
                    } else 0;
                    break :blk .{ .history_bound = .{ .index = index, .hash = hash, .application = application, .incarnation = incarnation, .snapshot_base = snapshot_base, .compacted_through = compacted_through } };
                },
                .history_entry => .{ .history_entry = .{ .epoch = try r.int(u64), .content = try r.readContent() } },
                .compacted_history_lookup => .compacted_history_lookup,
                .voter_history_lookup => .voter_history_lookup,
                .voter_snapshot_info => .voter_snapshot_info,
                .voter_snapshot_required => .{ .voter_snapshot_required = try r.int(u64) },
                .compacted_history_entry => blk: {
                    const epoch = try r.int(u64);
                    const value = try r.int(u256);
                    const request = try r.int(u128);
                    const identity: CompactedIdentity = switch (try r.int(u8)) {
                        0 => .unrecorded,
                        1 => .absent,
                        2 => .{ .fingerprint = (try r.take(32)).* },
                        4 => .slot_bound,
                        5 => .expired_windowed,
                        else => return error.InvalidFrame,
                    };
                    break :blk .{ .compacted_history_entry = .{ .epoch = epoch, .value = value, .request = request, .identity = identity } };
                },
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
                .decoder_probe, .maintenance_probe => response.message == .decoder_version,
                .statement_probe => response.message == .statement_capability,
                .successor_plan_probe => response.message == .ack,
                .handoff_info => response.message == .history_bound,
                .sealed_history_prefix => response.message == .history_bound and response.message.history_bound.index == req.slot.index,
                .voter_snapshot_info => response.message == .handoff_snapshot_unavailable or
                    (response.message == .history_bound and response.message.history_bound.index != 0),
                .history_lookup => response.message == .history_entry,
                .compacted_history_lookup, .voter_history_lookup => response.message == .history_entry or response.message == .compacted_history_entry,
                .voter_history_range, .compacted_history_range => |range| response.message == .voter_history_entries and
                    response.message.voter_history_entries.count <= range.limit and
                    response.message.voter_history_entries.bytes.len <= range.max_bytes -| range_frame_overhead,
                .history_range => |range| response.message == .history_entries and
                    response.message.history_entries.count <= range.limit and
                    response.message.history_entries.bytes.len <= range.max_bytes -| range_frame_overhead,
                .handoff_snapshot => |limit| response.message == .handoff_snapshot_unavailable or
                    (response.message == .handoff_image and response.message.handoff_image.len <= limit),
                .handoff_snapshot_chunk, .voter_snapshot_chunk, .learner_snapshot_chunk => |chunk| switch (response.message) {
                    .handoff_snapshot_unavailable => true,
                    .handoff_snapshot_piece => |piece| piece.offset == chunk.offset and
                        piece.total <= chunk.max_total and piece.bytes.len <= chunk.limit and
                        (chunk.image_id == null or std.meta.eql(piece.image_id, chunk.image_id.?)),
                    else => false,
                },
                .candidate => response.message == .learned or response.message == .content or response.message == .undecided,
                .lookup => response.message == .learned or response.message == .undecided or
                    (response.message == .voter_snapshot_required and response.message.voter_snapshot_required >= req.slot.index),
                .lookup_range, .candidate_range => |range| response.message == .undecided or
                    (req.message == .lookup_range and response.message == .voter_snapshot_required and
                        response.message.voter_snapshot_required >= req.slot.index) or
                    (req.message == .candidate_range and response.message == .content and
                        range.max_bytes >= content_frame_overhead and
                        response.message.content.bytes.len <= range.max_bytes - content_frame_overhead) or
                    (response.message == .learned_range and response.message.learned_range.count <= range.limit and
                        response.message.learned_range.bytes.len <= range.max_bytes -| range_frame_overhead),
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
    // Preserve the published capability probe tag as range, snapshot and
    // maintenance operations extend this protocol.
    try std.testing.expectEqual(@as(u8, 44), @backingInt(W.Kind.capability_read_probe));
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
    try std.testing.expectEqual(44, @backingInt(W.Kind.capability_read_probe));
    try std.testing.expectEqual(45, @backingInt(W.Kind.statement_probe));
    try std.testing.expectEqual(46, @backingInt(W.Kind.statement_capability));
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

test "handoff history bounds preserve legacy layouts and authenticate compaction" {
    const a = std.testing.allocator;
    const W = Protocol(3);
    const key: [32]u8 = @splat(19);
    for ([_]?([32]u8){ null, @splat(21), @splat(21) }, 0..) |incarnation, layout| {
        var reply: W.Frame = .{
            .from = 17,
            .to = 19,
            .slot = .{ .group = 3, .configuration = 1, .index = W.handoff_compaction_probe_index },
            .message = .{ .history_bound = .{
                .index = 80,
                .hash = @splat(37),
                .application = 42,
                .incarnation = incarnation,
                .snapshot_base = if (layout == 2) .{ .index = 12, .hash = @splat(51) } else null,
            } },
        };
        const legacy = try W.encode(a, &key, 4096, reply);
        defer a.free(legacy);
        try std.testing.expectEqualDeep(reply, try W.decode(&key, 4096, legacy));
        reply.message.history_bound.compacted_through = 67;
        const compacted = try W.encode(a, &key, 4096, reply);
        defer a.free(compacted);
        try std.testing.expectEqual(legacy.len + 8, compacted.len);
        try std.testing.expectEqualDeep(reply, try W.decode(&key, 4096, compacted));
        reply.message.history_bound.compacted_through = 81;
        try std.testing.expectError(error.InvalidFrame, W.encode(a, &key, 4096, reply));
    }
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

test "authenticated lookup ranges bind the requested count and byte budget" {
    const W = Protocol(3);
    const a = std.testing.allocator;
    const key: [32]u8 = @splat(83);
    const start: qp.SlotId = .{ .group = 8, .configuration = 11, .index = 19 };
    var body: [256]u8 = undefined;
    var writer = std.Io.Writer.fixed(&body);
    const first: W.Content = .{ .value = 92, .request = 71, .bytes = "first" };
    const second: W.Content = .{ .value = 93, .request = 72, .bytes = "" };
    try W.Range.writeEntry(&writer, first);
    try W.Range.writeEntry(&writer, second);
    const range: W.Range = .{ .count = 2, .bytes = writer.buffered() };
    const max_bytes: u32 = @intCast(W.range_frame_overhead + range.bytes.len);
    var request: W.Frame = .{ .from = 1, .to = 2, .slot = start, .message = .{
        .lookup_range = .{ .limit = 2, .max_bytes = max_bytes },
    } };
    const encoded = try W.encode(a, &key, max_bytes, request);
    defer a.free(encoded);
    const tag_value = try W.tag(encoded);
    try std.testing.expectEqualDeep(request, try W.decode(&key, max_bytes, encoded));
    var response: W.Frame = .{
        .from = 2,
        .to = 1,
        .slot = start,
        .correlation = tag_value,
        .message = .{ .learned_range = range },
    };
    const bytes = try W.encode(a, &key, max_bytes, response);
    defer a.free(bytes);
    const decoded = try W.decode(&key, max_bytes, bytes);
    try W.verifyResponse(request, tag_value, decoded);
    var parsed = decoded.message.learned_range;
    try std.testing.expectEqualDeep(first, (try parsed.next()).?);
    try std.testing.expectEqualDeep(second, (try parsed.next()).?);
    try std.testing.expectEqual(null, try parsed.next());

    request.message.lookup_range.limit -= 1;
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, tag_value, decoded));
    request.message.lookup_range.limit += 1;
    request.message.lookup_range.max_bytes -= 1;
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, tag_value, decoded));
    response.slot.index = std.math.maxInt(u64);
    try std.testing.expectError(error.InvalidFrame, W.encode(a, &key, max_bytes, response));
    response.slot = start;
    response.message.learned_range.bytes = range.bytes[0 .. range.bytes.len - 1];
    try std.testing.expectError(error.InvalidFrame, W.encode(a, &key, max_bytes, response));
    response.message.learned_range = .{ .count = 1, .bytes = range.bytes };
    try std.testing.expectError(error.InvalidFrame, W.encode(a, &key, max_bytes, response));

    request.message = .{ .candidate_range = .{ .limit = 2, .max_bytes = max_bytes } };
    const candidate_bytes = try W.encode(a, &key, max_bytes, request);
    defer a.free(candidate_bytes);
    const candidate_tag = try W.tag(candidate_bytes);
    const candidate = try W.decode(&key, max_bytes, candidate_bytes);
    try std.testing.expectEqualDeep(request, candidate);
    response.correlation = candidate_tag;
    response.message = .{ .content = first };
    try W.verifyResponse(candidate, candidate_tag, response);
    request.message = .{ .lookup_range = .{ .limit = 2, .max_bytes = max_bytes } };
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, candidate_tag, response));
}

test "authenticated voter history pages preserve compacted fingerprints and command bytes" {
    const W = Protocol(3);
    const a = std.testing.allocator;
    const key: [32]u8 = @splat(41);
    const compacted: W.VoterHistoryEntry = .{
        .epoch = 1,
        .value = qp.commandDigest(4, "old"),
        .request = 4,
        .payload = .{ .compacted = .{ .fingerprint = @splat(42) } },
    };
    const command: W.VoterHistoryEntry = .{
        .epoch = 2,
        .value = qp.commandDigest(5, "new"),
        .request = 5,
        .payload = .{ .command = "new" },
    };
    const expired: W.VoterHistoryEntry = .{
        .epoch = 1,
        .value = 42,
        .request = @as(u128, 7) << 64,
        .payload = .{ .compacted = .expired_windowed },
    };
    var bytes: std.Io.Writer.Allocating = .init(a);
    defer bytes.deinit();
    try W.VoterHistoryRange.writeEntry(&bytes.writer, compacted);
    try W.VoterHistoryRange.writeEntry(&bytes.writer, expired);
    try W.VoterHistoryRange.writeEntry(&bytes.writer, command);

    const budget = W.range_frame_overhead + bytes.written().len;
    var request: W.Frame = .{
        .from = 2,
        .to = 1,
        .slot = .{ .group = 7, .configuration = 2, .index = 13 },
        .message = .{ .voter_history_range = .{ .limit = 3, .max_bytes = @intCast(budget) } },
    };
    const encoded = try W.encode(a, &key, budget, request);
    defer a.free(encoded);
    try std.testing.expectEqualDeep(request, try W.decode(&key, budget, encoded));
    try std.testing.expect(W.transferReceiver(encoded) == null);
    const request_mac = try W.tag(encoded);
    var response: W.Frame = .{
        .from = request.to,
        .to = request.from,
        .slot = request.slot,
        .correlation = request_mac,
        .message = .{ .voter_history_entries = .{ .count = 3, .bytes = bytes.written() } },
    };
    const page = try W.encode(a, &key, budget, response);
    defer a.free(page);
    const decoded = try W.decode(&key, budget, page);
    try W.verifyResponse(request, request_mac, decoded);
    var entries = decoded.message.voter_history_entries;
    try std.testing.expectEqualDeep(compacted, (try entries.next()).?);
    try std.testing.expectEqualDeep(expired, (try entries.next()).?);
    try std.testing.expectEqualDeep(command, (try entries.next()).?);
    try std.testing.expect((try entries.next()) == null);

    var handoff = request;
    handoff.message = .{ .compacted_history_range = request.message.voter_history_range };
    const handoff_key: [32]u8 = @splat(35);
    const handoff_request = try W.encode(a, &handoff_key, budget, handoff);
    defer a.free(handoff_request);
    try std.testing.expectEqual(handoff.from, W.transferReceiver(handoff_request).?);
    try std.testing.expectEqualDeep(handoff, try W.decode(&handoff_key, budget, handoff_request));
    try std.testing.expectError(error.UnauthenticatedPeer, W.decode(&key, budget, handoff_request));
    const handoff_mac = try W.tag(handoff_request);
    try std.testing.expectError(error.MismatchedResponse, W.verifyResponse(handoff, handoff_mac, decoded));
    response.correlation = handoff_mac;
    try W.verifyResponse(handoff, handoff_mac, response);

    request.message.voter_history_range.max_bytes -= 1;
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, request_mac, decoded));
    request.message.voter_history_range.max_bytes += 1;
    request.message.voter_history_range.limit -= 1;
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, request_mac, decoded));

    response.message.voter_history_entries.bytes = bytes.written()[0 .. bytes.written().len - 1];
    try std.testing.expectError(error.InvalidFrame, W.encode(a, &key, budget, response));
}

test "learner checkpoints use a plan key and sealed proofs name the exact prefix" {
    const a = std.testing.allocator;
    const W = Protocol(3);
    const handoff_key: [32]u8 = @splat(11);
    const plan_key = W.learnerKey(handoff_key, @splat(17));
    const alternate = W.learnerKey(handoff_key, @splat(18));
    var request: W.Frame = .{
        .from = 9,
        .to = 1,
        .slot = .{ .group = 4, .configuration = 2, .index = 10 },
        .message = .{ .learner_snapshot_chunk = .{ .offset = 0, .max_total = 1024, .limit = 64 } },
    };
    const chunk = try W.encode(a, &plan_key, 4096, request);
    defer a.free(chunk);
    try std.testing.expectEqual(request.from, W.learnerReceiver(chunk).?);
    try std.testing.expectEqual(null, W.transferReceiver(chunk));
    try std.testing.expectEqualDeep(request, try W.decode(&plan_key, 4096, chunk));
    try std.testing.expectError(error.UnauthenticatedPeer, W.decode(&alternate, 4096, chunk));
    try std.testing.expectError(error.UnauthenticatedPeer, W.decode(&handoff_key, 4096, chunk));

    request.message = .sealed_history_prefix;
    const proof_request = try W.encode(a, &handoff_key, 4096, request);
    defer a.free(proof_request);
    try std.testing.expectEqual(request.from, W.transferReceiver(proof_request).?);
    const tag = try W.tag(proof_request);
    var proof: W.Frame = .{
        .from = request.to,
        .to = request.from,
        .slot = request.slot,
        .correlation = tag,
        .message = .{ .history_bound = .{ .index = 10, .hash = @splat(21), .application = 8 } },
    };
    try W.verifyResponse(request, tag, proof);
    proof.message.history_bound.index = 11;
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, tag, proof));
}

test "snapshot pieces bind the transfer identity offset and advertised limits" {
    const W = Protocol(3);
    const a = std.testing.allocator;
    const key: [32]u8 = @splat(29);
    const request: W.Frame = .{
        .from = 2,
        .to = 1,
        .slot = .{ .group = 1, .configuration = 1, .index = 10 },
        .message = .{ .handoff_snapshot_chunk = .{ .offset = 8, .limit = 2, .max_total = 12, .image_id = @splat(8) } },
    };
    const encoded = try W.encode(a, &key, 256, request);
    defer a.free(encoded);
    try std.testing.expectEqual(request.from, W.transferReceiver(encoded).?);
    const decoded = try W.decode(&key, 256, encoded);
    try std.testing.expectEqualDeep(request, decoded);

    const request_mac = try W.tag(encoded);
    var response: W.Frame = .{
        .from = request.to,
        .to = request.from,
        .slot = request.slot,
        .correlation = request_mac,
        .message = .{ .handoff_snapshot_piece = .{ .image_id = @splat(8), .total = 12, .offset = 8, .bytes = "ab" } },
    };
    const response_bytes = try W.encode(a, &key, 256, response);
    defer a.free(response_bytes);
    try W.verifyResponse(request, request_mac, try W.decode(&key, 256, response_bytes));
    response.message.handoff_snapshot_piece.image_id = @splat(9);
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, request_mac, response));
    response.message.handoff_snapshot_piece.image_id = @splat(8);
    response.message.handoff_snapshot_piece.total = 13;
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, request_mac, response));
    response.message.handoff_snapshot_piece.total = 12;
    response.message.handoff_snapshot_piece.offset = 7;
    try std.testing.expectError(error.UnexpectedPeerMessage, W.verifyResponse(request, request_mac, response));
    response.message.handoff_snapshot_piece.offset = 11;
    try std.testing.expectError(error.InvalidFrame, W.encode(a, &key, 256, response));
}

test "snapshot chunks use 64-bit offsets with bounded frames" {
    const W = Protocol(3);
    const a = std.testing.allocator;
    const key: [32]u8 = @splat(29);
    const offset = @as(u64, std.math.maxInt(u32)) + 1;
    var request: W.Frame = .{
        .from = 2,
        .to = 1,
        .slot = .{ .group = 1, .configuration = 1, .index = 10 },
        .message = .{ .voter_snapshot_chunk = .{
            .offset = offset,
            .limit = 2,
            .max_total = W.max_handoff_snapshot_bytes,
            .image_id = @splat(8),
        } },
    };
    const encoded = try W.encode(a, &key, 256, request);
    defer a.free(encoded);
    try std.testing.expectEqualDeep(request, try W.decode(&key, 256, encoded));
    const mac = try W.tag(encoded);
    var response: W.Frame = .{
        .from = request.to,
        .to = request.from,
        .slot = request.slot,
        .correlation = mac,
        .message = .{ .handoff_snapshot_piece = .{
            .image_id = @splat(8),
            .total = W.max_handoff_snapshot_bytes,
            .offset = offset,
            .bytes = "ab",
        } },
    };
    const piece = try W.encode(a, &key, 256, response);
    defer a.free(piece);
    try W.verifyResponse(request, mac, try W.decode(&key, 256, piece));
    request.message.voter_snapshot_chunk.max_total += 1;
    try std.testing.expectError(error.InvalidFrame, W.encode(a, &key, 256, request));
    response.message.handoff_snapshot_piece.total += 1;
    try std.testing.expectError(error.InvalidFrame, W.encode(a, &key, 256, response));
}
