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

// One dedicated WAL per group replica. The immutable first frame binds every
// subsequent frame to its owner and ordered voter set. An existing replica
// must recover its WAL; only a newly provisioned replica may create one.
pub fn ReplicaLog(comptime voters: usize, comptime Wal: type) type {
    const Core = qp.Slot(u256, voters);
    const Store = qp.WalStore(u256, voters, Wal);
    const Payload = struct { lsn: u64, request: u128 };
    const content_header = 4 + 32 + 16;

    return struct {
        const Self = @This();
        pub const Config = struct {
            node: u64,
            group: u64,
            epoch: u64,
            members: [voters]u64,
            /// Zero selects the original opaque application format. A nonzero
            /// identifier binds the fixed group to its application protocol.
            application: u64 = 0,

            fn local(self: Config) !u8 {
                if (self.group == 0 or self.epoch == 0) return error.InvalidConfiguration;
                var result: ?u8 = null;
                for (self.members, 0..) |member, index| {
                    if (member == 0 or std.mem.indexOfScalar(u64, self.members[0..index], member) != null)
                        return error.InvalidConfiguration;
                    if (member == self.node) result = @intCast(index);
                }
                return result orelse error.UnknownVoter;
            }

            const Manifest = [36 + 8 * voters]u8;

            fn manifest(self: Config, frame: *Manifest) []const u8 {
                @memcpy(frame[0..4], if (self.application == 0) "QPL1" else "QPL2");
                std.mem.writeInt(u64, frame[4..12], self.node, .little);
                std.mem.writeInt(u64, frame[12..20], self.group, .little);
                std.mem.writeInt(u64, frame[20..28], self.epoch, .little);
                for (self.members, 0..) |member, i| std.mem.writeInt(u64, frame[28 + i * 8 ..][0..8], member, .little);
                const end = 28 + 8 * voters;
                if (self.application == 0) return frame[0..end];
                std.mem.writeInt(u64, frame[end..][0..8], self.application, .little);
                return frame;
            }

            pub fn peerKey(self: Config, shared: [32]u8) [32]u8 {
                if (self.application == 0) return shared;
                var buffer: Manifest = undefined;
                const manifest_bytes = self.manifest(&buffer);
                var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(&shared);
                mac.update("QuePaxa application peer key v1");
                // All members share the group, epoch, voter order and format.
                // The local node field in the on-disk manifest is different.
                mac.update(manifest_bytes[12..]);
                return mac.finalResult();
            }
        };

        pub const Content = struct {
            frame: []const u8,
            request: u128,

            pub fn bytes(self: Content) []const u8 {
                return self.frame[content_header..];
            }
            pub fn deinit(self: Content, a: std.mem.Allocator) void {
                a.free(self.frame);
            }
        };
        pub const Entry = struct {
            slot: qp.SlotId,
            value: u256,
            first_index: u64,
            disposition: enum { execute, duplicate, request_conflict },
            content: Content,
        };
        pub const PeerProtocol = qp.wire.Protocol(voters);
        pub const voter_count = voters;
        pub const SlotId = qp.SlotId;
        pub const Proposal = Core.Proposer;
        pub const Request = Core.Request;
        pub const Reply = Core.Reply;
        pub const Action = Core.Action;

        config: Config,
        local: u8,
        store: Store,
        payloads: std.AutoHashMapUnmanaged(u256, Payload) = .{},
        decisions: std.AutoHashMapUnmanaged(u64, u256) = .{},
        first_requests: std.AutoHashMapUnmanaged(u128, u64) = .{},
        committed: u64 = 0,
        highest_observed: u64 = 0,

        fn init(a: std.mem.Allocator, wal: *Wal, config: Config) !Self {
            return .{ .local = try config.local(), .config = config, .store = .{ .a = a, .wal = wal, .node = config.node } };
        }
        pub fn create(a: std.mem.Allocator, wal: *Wal, config: Config) !Self {
            var self = try init(a, wal, config);
            if (wal.lastLsn() != 0) return error.ExistingReplicaLog;
            // appendAt atomically requires an empty Antfly WAL, including
            // when another bootstrap raced the preliminary lastLsn check.
            var manifest: Config.Manifest = undefined;
            if (try wal.appendAt(1, config.manifest(&manifest)) != 1) return error.WrongLogSequence;
            try wal.sync(true);
            self.store.last_lsn = 1;
            return self;
        }

        pub fn recover(a: std.mem.Allocator, wal: *Wal, config: Config) !Self {
            var self = try init(a, wal, config);
            errdefer self.deinit();
            try wal.sync(true);
            const last = wal.lastLsn();
            if (last == 0) return error.MissingReplicaLog;
            while (self.store.last_lsn < last) {
                const lsn = self.store.last_lsn + 1;
                const row = try wal.readAt(a, lsn) orelse return error.MissingConsensusRecord;
                defer a.free(row.data);
                if (row.lsn != lsn) return error.WrongLogSequence;
                try self.replay(lsn, row.data);
                self.store.last_lsn = lsn;
            }
            return self;
        }

        pub fn deinit(self: *Self) void {
            const a = self.store.a;
            self.first_requests.deinit(a);
            self.decisions.deinit(a);
            self.payloads.deinit(a);
            self.store.deinit();
            self.* = undefined;
        }

        pub fn slot(self: *const Self, index: u64) !qp.SlotId {
            if (index == 0) return error.InvalidSlot;
            return .{ .group = self.config.group, .configuration = self.config.epoch, .index = index };
        }

        fn checkSlot(self: *const Self, id: qp.SlotId) !void {
            if (!std.meta.eql(try self.slot(id.index), id)) return error.WrongSlot;
        }

        pub fn digest(request: u128, data: []const u8) u256 {
            var id: [16]u8 = undefined;
            std.mem.writeInt(u128, &id, request, .little);
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            hash.update(&id);
            hash.update(data);
            var result: [32]u8 = undefined;
            hash.final(&result);
            return std.mem.readInt(u256, &result, .big);
        }

        fn checkReady(self: *const Self) !void {
            if (self.store.poisoned) return error.RecoveryRequired;
        }

        /// Both local submissions and fetched payloads enter here. A recorder
        /// may only vote after custody of the referenced bytes is durable.
        pub fn retain(self: *Self, expected: u256, request: u128, data: []const u8) !void {
            try self.checkReady();
            if (digest(request, data) != expected) return error.PayloadDigestMismatch;
            if (self.payloads.contains(expected)) return;
            const a = self.store.a;
            try self.payloads.ensureUnusedCapacity(a, 1);
            const frame = try a.alloc(u8, try std.math.add(usize, content_header, data.len));
            defer a.free(frame);
            @memcpy(frame[0..4], "QPB1");
            std.mem.writeInt(u256, frame[4..36], expected, .big);
            std.mem.writeInt(u128, frame[36..52], request, .little);
            @memcpy(frame[content_header..], data);
            const lsn = try self.store.appendFrame(frame);
            self.payloads.putAssumeCapacity(expected, .{ .lsn = lsn, .request = request });
        }

        pub fn fetch(self: *Self, a: std.mem.Allocator, value: u256) !Content {
            try self.checkReady();
            const location = self.payloads.get(value) orelse return error.MissingPayload;
            const row = (self.store.wal.readAt(a, location.lsn) catch |err| {
                if (err != error.OutOfMemory) self.store.poisoned = true;
                return err;
            }) orelse {
                self.store.poisoned = true;
                return error.MissingConsensusRecord;
            };
            errdefer self.store.poisoned = true;
            errdefer a.free(row.data);
            if (row.lsn != location.lsn) return error.WrongLogSequence;
            const decoded = try decodePayload(row.data);
            if (decoded.value != value or decoded.request != location.request) return error.PayloadDigestMismatch;
            return .{ .request = decoded.request, .frame = row.data };
        }

        pub fn propose(self: *Self, index: u64, value: u256) !Proposal {
            try self.checkReady();
            const id = try self.slot(index);
            if (!self.payloads.contains(value)) return error.MissingPayload;
            return Proposal.init(id, self.local, value, &self.store);
        }

        pub fn record(self: *Self, req: Request) !Reply {
            try self.checkReady();
            try self.checkSlot(req.slot);
            if (!self.payloads.contains(req.proposal.value)) return error.MissingPayload;
            const reply = try Core.Recorder.record(req.slot, req, &self.store);
            self.highest_observed = @max(self.highest_observed, req.slot.index);
            return reply;
        }

        /// Count a reply from an authenticated configured node. Persist a local
        /// decision before exposing it. If the chosen content needs fetching,
        /// retain it and retry this call on the same proposer.
        pub fn receive(self: *Self, proposer: *Proposal, from: u64, reply: Reply) !Action {
            try self.checkReady();
            try self.checkSlot(proposer.slot);
            if (!std.meta.eql(proposer.slot, reply.slot)) return error.WrongSlot;
            const peer = std.mem.indexOfScalar(u64, &self.config.members, from) orelse return error.UnknownVoter;
            const action = try proposer.receive(peer, reply);
            if (proposer.decided) |value| {
                try self.learn(proposer.slot, value);
                return .{ .decide = value };
            }
            return action;
        }

        /// The host obtains sender from its authenticated transport. Under
        /// crash faults configured peers only announce actual decisions.
        pub fn learnFrom(self: *Self, sender: u64, id: qp.SlotId, value: u256) !void {
            if (std.mem.indexOfScalar(u64, &self.config.members, sender) == null) return error.UnknownVoter;
            return self.learn(id, value);
        }

        fn learn(self: *Self, id: qp.SlotId, value: u256) !void {
            try self.checkReady();
            try self.checkSlot(id);
            if (self.decisions.get(id.index)) |prior| {
                if (prior != value) return error.ConflictingDecision;
                return;
            }
            const payload = self.payloads.get(value) orelse return error.MissingPayload;
            try self.reserveDecision(payload.request);
            var frame: [44]u8 = undefined;
            @memcpy(frame[0..4], "QPD1");
            std.mem.writeInt(u64, frame[4..12], id.index, .little);
            std.mem.writeInt(u256, frame[12..44], value, .big);
            _ = try self.store.appendFrame(&frame);
            self.installDecision(id.index, value, payload.request);
        }

        fn reserveDecision(self: *Self, request: u128) !void {
            try self.decisions.ensureUnusedCapacity(self.store.a, 1);
            if (!self.first_requests.contains(request)) try self.first_requests.ensureUnusedCapacity(self.store.a, 1);
        }

        fn installDecision(self: *Self, index: u64, value: u256, request: u128) void {
            self.decisions.putAssumeCapacity(index, value);
            self.highest_observed = @max(self.highest_observed, index);
            const first = self.first_requests.get(request) orelse index;
            self.first_requests.putAssumeCapacity(request, @min(first, index));
            while (self.committed != std.math.maxInt(u64) and self.decisions.contains(self.committed + 1)) self.committed += 1;
        }

        /// Upper bound on the index of every local durable vote or learned
        /// decision, including entries above a gap. Recovery rebuilds it
        /// before the replica can take part in a read quorum.
        pub fn readUpperBound(self: *const Self) !u64 {
            try self.checkReady();
            return self.highest_observed;
        }

        /// A read repairing an unannounced slot may re-propose a value for
        /// which a recorder holds bytes. Only consensus can decide that value.
        pub fn recordedValue(self: *Self, id: qp.SlotId) !?u256 {
            try self.checkSlot(id);
            const summary = try self.store.load(id);
            return if (summary.step != 0) summary.current.value else null;
        }

        pub fn decision(self: *const Self, id: qp.SlotId) !?u256 {
            try self.checkReady();
            try self.checkSlot(id);
            return self.decisions.get(id.index);
        }

        /// A client commit receipt covers its exact command and a contiguous
        /// durable prefix. A single slot decision can precede this point.
        pub fn receipt(self: *const Self, request: u128, value: u256) !?u64 {
            try self.checkReady();
            const first = self.first_requests.get(request) orelse return null;
            if (first > self.committed) return null;
            if (self.decisions.get(first).? != value) return error.RequestConflict;
            return first;
        }

        /// after is the state machine's durable applied index. The sink must
        /// commit its mutations (including cached results) and that index in
        /// one transaction. Duplicate and conflicting retries advance the
        /// index without executing the command again.
        pub fn next(self: *Self, a: std.mem.Allocator, after: u64) !?Entry {
            try self.checkReady();
            if (after > self.committed) return error.AppliedIndexAheadOfLog;
            if (after == self.committed) return null;
            const index = after + 1;
            const value = self.decisions.get(index).?;
            const content = try self.fetch(a, value);
            const first = self.first_requests.get(content.request).?;
            return .{
                .slot = try self.slot(index),
                .value = value,
                .first_index = first,
                .disposition = if (index == first) .execute else if (self.decisions.get(first).? == value) .duplicate else .request_conflict,
                .content = content,
            };
        }

        /// Install an entry from the committed stream of a configured peer.
        /// Keep the source slot identity and verify the bytes before learning.
        pub fn catchUp(self: *Self, from: u64, id: qp.SlotId, value: u256, request: u128, data: []const u8) !void {
            try self.checkReady();
            if (std.mem.indexOfScalar(u64, &self.config.members, from) == null) return error.UnknownVoter;
            try self.checkSlot(id);
            if (self.decisions.get(id.index)) |known| {
                if (known != value) return error.ConflictingDecision;
            }
            try self.retain(value, request, data);
            try self.learn(id, value);
        }

        /// applyEntry must atomically consume one slot and persist its cursor.
        /// Reading the sink's cursor on every retry handles a lost apply ack.
        pub fn applyOne(self: *Self, a: std.mem.Allocator, sink: anytype) !bool {
            const cursor = try sink.appliedIndex(self.config.group);
            const entry = (try self.next(a, cursor)) orelse return false;
            defer entry.content.deinit(a);
            try sink.applyEntry(entry);
            return true;
        }

        fn decodePayload(frame: []const u8) !struct { value: u256, request: u128 } {
            if (frame.len < content_header or !std.mem.eql(u8, frame[0..4], "QPB1")) return error.InvalidConsensusRecord;
            const value = std.mem.readInt(u256, frame[4..36], .big);
            const request = std.mem.readInt(u128, frame[36..52], .little);
            if (digest(request, frame[content_header..]) != value) return error.PayloadDigestMismatch;
            return .{ .value = value, .request = request };
        }

        fn replay(self: *Self, lsn: u64, frame: []const u8) !void {
            if (lsn == 1) {
                var manifest: Config.Manifest = undefined;
                if (!std.mem.eql(u8, frame, self.config.manifest(&manifest))) return error.ReplicaManifestMismatch;
                return;
            }
            if (std.mem.startsWith(u8, frame, "QPB1")) {
                const content = try decodePayload(frame);
                if (self.payloads.contains(content.value)) return error.InvalidConsensusRecord;
                try self.payloads.put(self.store.a, content.value, .{ .lsn = lsn, .request = content.request });
            } else if (std.mem.startsWith(u8, frame, "QPD1")) {
                if (frame.len != 44) return error.InvalidConsensusRecord;
                const index = std.mem.readInt(u64, frame[4..12], .little);
                const value = std.mem.readInt(u256, frame[12..44], .big);
                if (index == 0 or self.decisions.contains(index)) return error.InvalidConsensusRecord;
                const payload = self.payloads.get(value) orelse return error.MissingPayload;
                try self.reserveDecision(payload.request);
                self.installDecision(index, value, payload.request);
            } else {
                const event = try self.store.replay(frame);
                try self.checkSlot(event.slot);
                if ((try self.store.load(event.slot)).step != 0) self.highest_observed = @max(self.highest_observed, event.slot.index);
                if (!self.payloads.contains(event.value)) return error.MissingPayload;
            }
        }
    };
}
