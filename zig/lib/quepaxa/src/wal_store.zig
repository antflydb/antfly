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

// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const protocol = @import("root.zig");

/// One serialized owner per replica WAL. The WAL owns frame integrity and
/// fsync. This layer binds records to the replica, validates the complete LSN
/// sequence on open and stages all fallible allocation before durable writes.
pub fn WalStore(comptime Value: type, comptime voters: usize, comptime Wal: type) type {
    const Q = protocol.Slot(Value, voters);
    const SlotId = protocol.SlotId;
    const bytes = @bitSizeOf(Value) / 8;
    if (@bitSizeOf(Value) % 8 != 0 or bytes > 65535) @compileError("expected a byte-aligned value ID");
    const Image = struct { initial: ?Value = null, recorder: Q.Recorder = .{} };
    const Kind = enum(u8) { bind = 1, record = 2 };
    const Event = struct { slot: SlotId, kind: Kind, step: u64, proposal: Q.Proposal };
    const Frame = [53 + bytes]u8;

    return struct {
        const Self = @This();
        a: std.mem.Allocator,
        wal: *Wal,
        node: u64,
        images: std.AutoHashMapUnmanaged(SlotId, Image) = .{},
        last_lsn: u64 = 0,
        poisoned: bool = false,

        pub fn open(a: std.mem.Allocator, wal: *Wal, node: u64) !Self {
            var self: Self = .{ .a = a, .wal = wal, .node = node };
            errdefer self.deinit();
            // An earlier process may have died between append and sync.
            try wal.sync(true);
            const last = wal.lastLsn();
            while (self.last_lsn < last) {
                const lsn = self.last_lsn + 1;
                const entry = try wal.readAt(a, lsn) orelse return error.MissingConsensusRecord;
                defer a.free(entry.data);
                if (entry.lsn != lsn) return error.WrongLogSequence;
                _ = try self.replay(entry.data);
                self.last_lsn = lsn;
            }
            return self;
        }

        pub fn deinit(self: *Self) void {
            self.images.deinit(self.a);
            self.* = undefined;
        }

        fn get(self: *Self, slot: SlotId) !Image {
            if (self.poisoned) return error.RecoveryRequired;
            return self.images.get(slot) orelse .{};
        }

        pub fn load(self: *Self, slot: SlotId) !Q.Recorder {
            return (try self.get(slot)).recorder;
        }

        pub fn bind(self: *Self, slot: SlotId, value: Value) !Value {
            const image = try self.get(slot);
            if (image.initial) |bound| return bound;
            _ = try self.append(image, .{ .slot = slot, .kind = .bind, .step = 0, .proposal = .{ .value = value } }, null);
            return value;
        }

        pub fn save(self: *Self, slot: SlotId, before: Q.Recorder, req: Q.Request) !void {
            if (!std.meta.eql(slot, req.slot)) return error.WrongSlot;
            const image = try self.get(slot);
            if (!std.meta.eql(before, image.recorder)) return error.StaleRecorder;
            _ = try self.append(image, .{ .slot = slot, .kind = .record, .step = req.step, .proposal = req.proposal }, null);
        }

        pub fn bindAfterPayload(self: *Self, slot: SlotId, value: Value, frame: []const u8) !u64 {
            const image = try self.get(slot);
            if (image.initial != null) return self.appendFrame(frame);
            return self.append(image, .{ .slot = slot, .kind = .bind, .step = 0, .proposal = .{ .value = value } }, frame);
        }

        pub fn recordAfterPayload(self: *Self, req: Q.Request, frame: []const u8) !struct { lsn: u64, reply: Q.Reply } {
            const image = try self.get(req.slot);
            const next = try image.recorder.after(req);
            const lsn = if (std.meta.eql(next, image.recorder))
                try self.appendFrame(frame)
            else
                try self.append(image, .{ .slot = req.slot, .kind = .record, .step = req.step, .proposal = req.proposal }, frame);
            return .{ .lsn = lsn, .reply = next.replyFor(req) };
        }

        fn apply(image: Image, event: Event) !Image {
            var next = image;
            switch (event.kind) {
                .bind => {
                    if (image.initial != null or event.step != 0 or event.proposal.priority != 0 or event.proposal.author != 0)
                        return error.InvalidConsensusRecord;
                    next.initial = event.proposal.value;
                },
                .record => next.recorder = try image.recorder.after(.{ .slot = event.slot, .step = event.step, .proposal = event.proposal }),
            }
            return next;
        }

        fn append(self: *Self, image: Image, event: Event, payload_frame: ?[]const u8) !u64 {
            const next = try apply(image, event);
            if (!self.images.contains(event.slot)) try self.images.ensureUnusedCapacity(self.a, 1);
            var frame: Frame = undefined;
            @memcpy(frame[0..4], "QPX1");
            frame[4] = voters;
            frame[5] = @backingInt(event.kind);
            std.mem.writeInt(u16, frame[6..8], bytes, .little);
            std.mem.writeInt(u64, frame[8..16], self.node, .little);
            std.mem.writeInt(u64, frame[16..24], event.slot.group, .little);
            std.mem.writeInt(u64, frame[24..32], event.slot.configuration, .little);
            std.mem.writeInt(u64, frame[32..40], event.slot.index, .little);
            std.mem.writeInt(u64, frame[40..48], event.step, .little);
            std.mem.writeInt(u32, frame[48..52], event.proposal.priority, .little);
            frame[52] = event.proposal.author;
            std.mem.writeInt(Value, frame[53..], event.proposal.value, .little);
            const lsn = if (payload_frame) |payload|
                try self.appendPair(payload, &frame)
            else
                try self.appendFrame(&frame);
            self.images.putAssumeCapacity(event.slot, next);
            return lsn;
        }

        // Keep the two logical frames on consecutive LSNs so replay can
        // still read the payload before the transition that references it.
        fn appendPair(self: *Self, first: []const u8, second: []const u8) !u64 {
            if (self.poisoned) return error.RecoveryRequired;
            const expected = try std.math.add(u64, self.last_lsn, 1);
            const last = try std.math.add(u64, expected, 1);
            if (!@hasDecl(Wal, "appendSyncedPair")) {
                _ = try self.appendFrame(first);
                _ = try self.appendFrame(second);
                return expected;
            }
            errdefer self.poisoned = true;
            if (try self.wal.appendSyncedPair(first, second) != expected) return error.WrongLogSequence;
            self.last_lsn = last;
            return expected;
        }

        // The ordered log interleaves content, decisions, and these recorder
        // transitions on one timeline and one ambiguous-I/O latch.
        pub fn appendFrame(self: *Self, frame: []const u8) !u64 {
            if (self.poisoned) return error.RecoveryRequired;
            const expected = try std.math.add(u64, self.last_lsn, 1);
            errdefer self.poisoned = true;
            // appendSynced covers both the bytes and their replay position.
            // Older adapters require an explicit barrier before any reply.
            const synced_append = @hasDecl(Wal, "appendSynced");
            const lsn = if (synced_append) try self.wal.appendSynced(frame) else try self.wal.append(frame);
            if (lsn != expected) return error.WrongLogSequence;
            if (!synced_append) try self.wal.sync(true);
            self.last_lsn = expected;
            return expected;
        }

        pub fn replay(self: *Self, data: []const u8) !struct { slot: SlotId, value: Value } {
            const event = try self.decode(data);
            const image = self.images.get(event.slot) orelse Image{};
            try self.images.put(self.a, event.slot, try apply(image, event));
            return .{ .slot = event.slot, .value = event.proposal.value };
        }

        fn decode(self: *Self, data: []const u8) !Event {
            if (data.len != @sizeOf(Frame) or !std.mem.eql(u8, data[0..4], "QPX1") or
                data[4] != voters or std.mem.readInt(u16, data[6..8], .little) != bytes)
                return error.InvalidConsensusRecord;
            if (std.mem.readInt(u64, data[8..16], .little) != self.node) return error.WrongReplica;
            return .{
                .slot = .{
                    .group = std.mem.readInt(u64, data[16..24], .little),
                    .configuration = std.mem.readInt(u64, data[24..32], .little),
                    .index = std.mem.readInt(u64, data[32..40], .little),
                },
                .kind = std.enums.fromInt(Kind, data[5]) orelse return error.InvalidConsensusRecord,
                .step = std.mem.readInt(u64, data[40..48], .little),
                .proposal = .{
                    .priority = std.mem.readInt(u32, data[48..52], .little),
                    .author = data[52],
                    .value = std.mem.readInt(Value, data[53..][0..bytes], .little),
                },
            };
        }
    };
}
