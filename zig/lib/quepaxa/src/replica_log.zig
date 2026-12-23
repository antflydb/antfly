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
    const Payload = struct { lsn: u64, request: u128, successor_epoch: u64, raft_cut: ?u64 = null };
    const PreparedPayload = struct { frame: []u8, payload: Payload };
    const PendingDecision = struct { index: u64, value: u256, request: u128 };
    const content_header = 4 + 32 + 16;

    return struct {
        const Self = @This();
        const hash_stride = 256;
        pub const Config = struct {
            node: u64,
            group: u64,
            epoch: u64,
            members: [voters]u64,
            /// Zero selects the original opaque application format. A nonzero
            /// identifier binds the fixed group to its application protocol.
            application: u64 = 0,
            ordered_membership: bool = false,
            /// Stable across ordered membership changes. Scoped replicas bind
            /// the complete control-plane identity to the WAL and voting key.
            incarnation: ?[32]u8 = null,
            parent: ?qp.membership.Anchor = null,
            /// A separately verified application snapshot supplies the prefix
            /// in a migrated configuration. Its hash binds the entire source
            /// handoff and stays fixed as ordered voter configurations change.
            snapshot_base: ?qp.membership.Anchor = null,

            fn local(self: Config) !u8 {
                if (self.group == 0 or self.epoch == 0) return error.InvalidConfiguration;
                if (self.incarnation != null and !self.ordered_membership) return error.InvalidConfiguration;
                if (self.snapshot_base) |base| {
                    if (base.index == 0 or base.index == std.math.maxInt(u64) or self.application == 0)
                        return error.InvalidConfiguration;
                    if (self.ordered_membership) {
                        if (self.incarnation == null or std.mem.allEqual(u8, &base.hash, 0)) return error.InvalidConfiguration;
                        if (self.parent) |parent| if (parent.index <= base.index) return error.InvalidConfiguration;
                    } else if (self.epoch != 1 or self.parent != null) return error.InvalidConfiguration;
                }
                if (self.ordered_membership) {
                    if ((self.parent == null) != (self.epoch == 1)) return error.InvalidConfiguration;
                    if (self.parent) |p| if (p.index == 0) return error.InvalidConfiguration;
                } else if (self.parent != null) return error.InvalidConfiguration;
                var result: ?u8 = null;
                for (self.members, 0..) |member, index| {
                    if (member == 0 or std.mem.indexOfScalar(u64, self.members[0..index], member) != null)
                        return error.InvalidConfiguration;
                    if (member == self.node) result = @intCast(index);
                }
                return result orelse error.UnknownVoter;
            }

            const ordered_size = 76 + 8 * voters;
            const scoped_size = ordered_size + 32;
            const anchored_size = scoped_size + 40;
            const Manifest = [anchored_size]u8;

            /// Names the local bootstrap claim. Include the local voter and
            /// the exact versioned WAL manifest, including voter order.
            pub fn genesisIdentity(self: Config) ![32]u8 {
                if (self.epoch != 1 or self.parent != null or (self.snapshot_base != null and !self.ordered_membership))
                    return error.InvalidConfiguration;
                return self.enrollmentIdentity();
            }

            /// Bind a local directory claim to the exact versioned WAL identity.
            pub fn enrollmentIdentity(self: Config) ![32]u8 {
                _ = try self.local();
                var frame: Manifest = undefined;
                var identity: [32]u8 = undefined;
                std.crypto.hash.sha2.Sha256.hash(self.manifest(&frame), &identity, .{});
                return identity;
            }

            fn manifest(self: Config, frame: *Manifest) []const u8 {
                const anchored = self.ordered_membership and self.snapshot_base != null;
                @memcpy(frame[0..4], if (anchored) "QPL6" else if (self.incarnation != null) "QPL5" else if (self.snapshot_base != null) "QPL4" else if (self.ordered_membership) "QPL3" else if (self.application == 0) "QPL1" else "QPL2");
                std.mem.writeInt(u64, frame[4..12], self.node, .little);
                std.mem.writeInt(u64, frame[12..20], self.group, .little);
                std.mem.writeInt(u64, frame[20..28], self.epoch, .little);
                for (self.members, 0..) |member, i| std.mem.writeInt(u64, frame[28 + i * 8 ..][0..8], member, .little);
                const end = 28 + 8 * voters;
                if (!self.ordered_membership and self.application == 0) return frame[0..end];
                std.mem.writeInt(u64, frame[end..][0..8], self.application, .little);
                if (!self.ordered_membership and self.snapshot_base == null) return frame[0 .. end + 8];
                const anchor = (if (self.ordered_membership) self.parent else self.snapshot_base) orelse qp.membership.Anchor{ .index = 0, .hash = @splat(0) };
                std.mem.writeInt(u64, frame[end + 8 ..][0..8], anchor.index, .little);
                frame[end + 16 ..][0..32].* = anchor.hash;
                if (self.incarnation) |id| {
                    frame[ordered_size..][0..32].* = id;
                    if (anchored) {
                        const base = self.snapshot_base.?;
                        std.mem.writeInt(u64, frame[scoped_size..][0..8], base.index, .little);
                        frame[scoped_size + 8 ..][0..32].* = base.hash;
                        return frame;
                    }
                    return frame[0..scoped_size];
                }
                return frame[0..ordered_size];
            }

            /// Provision only this derived key to a joining node for reading
            /// the sealed history of this specific predecessor configuration.
            pub fn handoffKey(self: Config, shared: [32]u8, receiver: u64) [32]u8 {
                return self.historyKey(shared, receiver, "QuePaxa read-only history transfer v1");
            }

            pub fn inheritedHistoryKey(self: Config, shared: [32]u8, receiver: u64) [32]u8 {
                return self.historyKey(shared, receiver, "QuePaxa read-only inherited history v1");
            }

            fn historyKey(self: Config, shared: [32]u8, receiver: u64, domain: []const u8) [32]u8 {
                const voting_key = self.peerKey(shared);
                var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(&voting_key);
                mac.update(domain);
                var id: [8]u8 = undefined;
                std.mem.writeInt(u64, &id, receiver, .little);
                mac.update(&id);
                return mac.finalResult();
            }

            pub fn peerKey(self: Config, shared: [32]u8) [32]u8 {
                if (!self.ordered_membership and self.application == 0) return shared;
                var buffer: Manifest = undefined;
                const manifest_bytes = self.manifest(&buffer);
                var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(&shared);
                mac.update(if (self.incarnation != null) "QuePaxa incarnation-bound voting key v1" else if (self.snapshot_base != null) "QuePaxa migrated snapshot peer key v1" else if (self.ordered_membership) "QuePaxa ordered membership peer key v1" else "QuePaxa application peer key v1");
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
            disposition: enum { execute, duplicate, request_conflict, reconfigure },
            content: Content,

            pub fn extendPrefix(self: Entry, prior: [32]u8) [32]u8 {
                return qp.membership.extend(prior, self.slot.configuration, self.value);
            }
        };
        pub const PeerProtocol = qp.wire.Protocol(voters);
        pub const voter_count = voters;
        pub const History = qp.membership.History;
        pub const sealDigest = qp.membership.digest;
        pub const encodeSuccessor = qp.membership.encode;
        pub const encodePlannedSuccessor = qp.membership.encodePlanned;
        pub const RaftReturn = qp.membership.RaftReturn;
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
        sealed: ?u64 = null,
        // One in-memory anchor per 256 committed slots bounds the work for
        // a historical client receipt. WAL replay rebuilds these hashes.
        prefix_anchors: std.ArrayList([32]u8) = .empty,
        prefix_hash: [32]u8 = @splat(0),
        // Sorted cut positions for inherited epochs. Slot numbers never reset.
        inherited_cuts: std.ArrayList(u64) = .empty,
        activated: bool = true,

        fn init(a: std.mem.Allocator, wal: *Wal, config: Config) !Self {
            const base = config.snapshot_base orelse qp.membership.Anchor{ .index = 0, .hash = @splat(0) };
            return .{ .activated = config.parent == null, .committed = base.index, .highest_observed = base.index, .prefix_hash = base.hash, .local = try config.local(), .config = config, .store = .{ .a = a, .wal = wal, .node = config.node } };
        }
        pub fn create(a: std.mem.Allocator, wal: *Wal, config: Config) !Self {
            if (config.parent != null) return error.ParentHistoryRequired;
            return createManifest(a, wal, config);
        }

        fn createManifest(a: std.mem.Allocator, wal: *Wal, config: Config) !Self {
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
            var self = try recoverFrames(a, wal, config);
            errdefer self.deinit();
            if (!self.activated) return error.IncompleteHandoff;
            return self;
        }

        /// Open a provisioned successor after the donor is offline. Recover the
        /// parent anchor from the local manifest and check the caller's full
        /// group identity, ordered voter set, epoch and application on replay.
        pub fn recoverInstalled(a: std.mem.Allocator, wal: *Wal, expected: Config) !Self {
            if (!expected.ordered_membership or expected.epoch < 2) return error.InvalidConfiguration;
            if (expected.parent != null) return recover(a, wal, expected);
            try wal.sync(true);
            if (wal.lastLsn() == 0) return error.MissingReplicaLog;
            const first = try wal.readAt(a, 1) orelse return error.MissingConsensusRecord;
            defer a.free(first.data);
            const scoped = expected.incarnation != null;
            const imported = expected.snapshot_base != null;
            const size: usize = if (imported) Config.anchored_size else if (scoped) Config.scoped_size else Config.ordered_size;
            if (first.lsn != 1 or first.data.len != size or !std.mem.eql(u8, first.data[0..4], if (imported) "QPL6" else if (scoped) "QPL5" else "QPL3")) return error.ReplicaManifestMismatch;
            var cfg = expected;
            const pos = Config.ordered_size - 40;
            cfg.parent = .{ .index = std.mem.readInt(u64, first.data[pos..][0..8], .little), .hash = first.data[pos + 8 ..][0..32].* };
            return recover(a, wal, cfg);
        }

        fn recoverFrames(a: std.mem.Allocator, wal: *Wal, config: Config) !Self {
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
            self.prefix_anchors.deinit(a);
            self.inherited_cuts.deinit(a);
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

        pub const digest = qp.commandDigest;

        fn checkReady(self: *const Self) !void {
            if (self.store.poisoned) return error.RecoveryRequired;
        }

        pub fn isControl(value: u256, request: u128, data: []const u8) !bool {
            if (digest(request, data) == value) return false;
            if (request == 0 and sealDigest(data) == value) return true;
            return error.PayloadDigestMismatch;
        }

        fn terminalPayload(self: *const Self, control: bool, data: []const u8) !struct { epoch: u64, raft_cut: ?u64 = null } {
            if (!control) return .{ .epoch = 0 };
            if (!self.config.ordered_membership) return error.FixedConfiguration;
            if (data.len < 12) return error.InvalidConfiguration;
            const epoch = std.mem.readInt(u64, data[4..12], .little);
            if (epoch < 2) return error.InvalidConfiguration;
            if (self.activated and epoch - 1 != self.config.epoch) return error.WrongSuccessor;
            if (std.mem.startsWith(u8, data, "QPR1")) {
                const plan = try RaftReturn.decode(data, epoch);
                return .{ .epoch = epoch, .raft_cut = plan.cut };
            }
            try qp.membership.validate(data, epoch);
            return .{ .epoch = epoch };
        }

        fn nativePayload(self: *const Self, value: u256, index: u64) !Payload {
            const payload = self.payloads.get(value) orelse return error.MissingPayload;
            try self.checkPayloadSlot(payload, index);
            return payload;
        }

        fn checkPayloadSlot(self: *const Self, payload: Payload, index: u64) !void {
            if (payload.successor_epoch != 0 and payload.successor_epoch - 1 != self.config.epoch) return error.WrongSuccessor;
            if (payload.raft_cut) |cut| if (index != cut) return error.WrongSlot;
        }

        /// Retain fetched content independently of a proposal or vote.
        pub fn retain(self: *Self, expected: u256, request: u128, data: []const u8) !void {
            try self.checkReady();
            var prepared = (try self.preparePayload(expected, request, data)) orelse return;
            defer self.store.a.free(prepared.frame);
            prepared.payload.lsn = try self.store.appendFrame(prepared.frame);
            self.payloads.putAssumeCapacity(expected, prepared.payload);
        }

        fn preparePayload(self: *Self, expected: u256, request: u128, data: []const u8) !?PreparedPayload {
            const control = try isControl(expected, request, data);
            const terminal = try self.terminalPayload(control, data);
            if (self.payloads.contains(expected)) return null;
            const a = self.store.a;
            try self.payloads.ensureUnusedCapacity(a, 1);
            const frame = try a.alloc(u8, try std.math.add(usize, content_header, data.len));
            @memcpy(frame[0..4], if (control) "QPT1" else "QPB1");
            std.mem.writeInt(u256, frame[4..36], expected, .big);
            std.mem.writeInt(u128, frame[36..52], request, .little);
            @memcpy(frame[content_header..], data);
            return .{
                .frame = frame,
                .payload = .{ .lsn = 0, .request = request, .successor_epoch = terminal.epoch, .raft_cut = terminal.raft_cut },
            };
        }

        pub fn fetch(self: *Self, a: std.mem.Allocator, value: u256) !Content {
            try self.checkReady();
            const location = self.payloads.get(value) orelse return error.MissingPayload;
            const row = (self.store.wal.readAt(a, location.lsn) catch |err| {
                switch (@as(anyerror, err)) {
                    error.Canceled, error.OutOfMemory => {},
                    else => self.store.poisoned = true,
                }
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

        fn checkFrontier(self: *const Self, index: u64) !void {
            try self.checkFrontierAt(index, self.committed);
        }

        fn checkFrontierAt(self: *const Self, index: u64, committed: u64) !void {
            if (self.config.snapshot_base) |base| if (index <= base.index) return error.HistoricalSlot;
            if (!self.config.ordered_membership) return;
            if (!self.activated) return error.IncompleteHandoff;
            if (self.sealed) |cut| if (index > cut) return error.ConfigurationSealed;
            if (self.config.parent) |p| if (index <= p.index) return error.HistoricalSlot;
            if (index - 1 > committed) return error.MissingCommittedPrefix;
        }

        pub fn propose(self: *Self, index: u64, value: u256) !Proposal {
            try self.checkReady();
            const id = try self.slot(index);
            try self.checkFrontier(index);
            _ = try self.nativePayload(value, index);
            return Proposal.init(id, self.local, value, &self.store);
        }

        /// Durably retain the bytes and bind a preferred proposal before it
        /// can be sent to any recorder.
        pub fn proposeWithPayload(self: *Self, index: u64, value: u256, request: u128, data: []const u8) !Proposal {
            try self.checkReady();
            const id = try self.slot(index);
            try self.checkFrontier(index);
            if (try self.preparePayload(value, request, data)) |pending| {
                var prepared = pending;
                defer self.store.a.free(prepared.frame);
                try self.checkPayloadSlot(prepared.payload, index);
                prepared.payload.lsn = if (self.local == Core.preferred_voter)
                    try self.store.bindAfterPayload(id, value, prepared.frame)
                else
                    try self.store.appendFrame(prepared.frame);
                self.payloads.putAssumeCapacity(value, prepared.payload);
            } else {
                _ = try self.nativePayload(value, index);
            }
            return Proposal.init(id, self.local, value, &self.store);
        }

        pub fn record(self: *Self, req: Request) !Reply {
            return self.recordWithContent(req, null);
        }

        pub fn recordWithContent(self: *Self, req: Request, content: ?PeerProtocol.Content) !Reply {
            return self.recordWithPredecessor(self.config.node, req, content, null);
        }

        /// The sender must be authenticated as for learnFrom. A follower that
        /// holds the predecessor can publish its decision and the next vote
        /// together once their original WAL frames are durable.
        pub fn recordWithPredecessor(self: *Self, sender: u64, req: Request, content: ?PeerProtocol.Content, predecessor: ?u256) !Reply {
            try self.checkReady();
            try self.checkSlot(req.slot);
            var pending_decision: ?PendingDecision = null;
            if (predecessor) |value| {
                if (self.config.ordered_membership and req.slot.index > 1 and self.committed == req.slot.index - 2) {
                    if (std.mem.indexOfScalar(u64, &self.config.members, sender) == null) return error.UnknownVoter;
                    const index = req.slot.index - 1;
                    try self.checkFrontier(index);
                    const payload = self.nativePayload(value, index) catch |err| switch (err) {
                        error.MissingPayload => return error.MissingPredecessorPayload,
                        else => return err,
                    };
                    // A terminal decision seals the configuration. A vote
                    // without content can still need a separate payload fetch.
                    if (payload.successor_epoch != 0 or content == null or !@hasDecl(Wal, "appendSyncedTriple")) {
                        try self.learn(try self.slot(index), value);
                    } else {
                        pending_decision = .{ .index = index, .value = value, .request = payload.request };
                    }
                }
            }
            try self.checkFrontierAt(req.slot.index, if (pending_decision) |entry| entry.index else self.committed);
            const reply = try self.recordDurable(req, content, pending_decision);
            self.highest_observed = @max(self.highest_observed, req.slot.index);
            return reply;
        }

        fn recordDurable(self: *Self, req: Request, content: ?PeerProtocol.Content, pending_decision: ?PendingDecision) !Reply {
            var prepared: ?PreparedPayload = null;
            if (content) |c| {
                if (c.value != req.proposal.value) return error.PayloadDigestMismatch;
                prepared = try self.preparePayload(c.value, c.request, c.bytes);
            }
            defer if (prepared) |p| self.store.a.free(p.frame);
            if (prepared) |p| {
                try self.checkPayloadSlot(p.payload, req.slot.index);
            } else {
                _ = try self.nativePayload(req.proposal.value, req.slot.index);
                if (pending_decision == null) return Core.Recorder.record(req.slot, req, &self.store);
            }

            var frames: [2][]const u8 = undefined;
            var count: usize = 0;
            var prior: [44]u8 = undefined;
            if (pending_decision) |entry| {
                try self.reserveDecision(entry.request);
                prior = decisionFrame(entry.index, entry.value);
                frames[0] = &prior;
                count += 1;
            }
            if (prepared) |p| {
                frames[count] = p.frame;
                count += 1;
            }
            const recorded = try self.store.recordWithFrames(req, frames[0..count]);
            if (pending_decision) |entry| self.installDecision(entry.index, entry.value, entry.request, self.config.epoch);
            if (prepared) |*p| {
                p.payload.lsn = recorded.lsn + @intFromBool(pending_decision != null);
                self.payloads.putAssumeCapacity(req.proposal.value, p.payload);
            }
            return recorded.reply;
        }

        /// Count a reply from an authenticated configured node. Persist a local
        /// decision before exposing it. If the chosen content needs fetching,
        /// retain it and retry this call on the same proposer.
        pub fn receive(self: *Self, proposer: *Proposal, from: u64, reply: Reply) !Action {
            try self.checkReady();
            try self.checkSlot(proposer.slot);
            try self.checkFrontier(proposer.slot.index);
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
            try self.checkFrontier(id.index);
            if (self.decisions.get(id.index)) |prior| {
                if (prior != value) return error.ConflictingDecision;
                return;
            }
            const payload = try self.nativePayload(value, id.index);
            try self.reserveDecision(payload.request);
            _ = try self.store.appendFrame(&decisionFrame(id.index, value));
            self.installDecision(id.index, value, payload.request, self.config.epoch);
        }

        fn decisionFrame(index: u64, value: u256) [44]u8 {
            var frame: [44]u8 = undefined;
            @memcpy(frame[0..4], "QPD1");
            std.mem.writeInt(u64, frame[4..12], index, .little);
            std.mem.writeInt(u256, frame[12..44], value, .big);
            return frame;
        }

        fn reserveDecision(self: *Self, request: u128) !void {
            // Filling a hole may make every buffered decision contiguous.
            const next_count = try std.math.add(usize, self.decisions.count(), 1);
            try self.prefix_anchors.ensureTotalCapacity(self.store.a, next_count / hash_stride);
            try self.decisions.ensureUnusedCapacity(self.store.a, 1);
            if (!self.first_requests.contains(request)) try self.first_requests.ensureUnusedCapacity(self.store.a, 1);
        }

        fn installDecision(self: *Self, index: u64, value: u256, request: u128, epoch: u64) void {
            if (self.config.ordered_membership) {
                std.debug.assert(index == self.committed + 1);
                if (self.payloads.get(value).?.successor_epoch != 0 and self.activated) self.sealed = index;
            }
            self.decisions.putAssumeCapacity(index, value);
            self.highest_observed = @max(self.highest_observed, index);
            if (self.payloads.get(value).?.successor_epoch == 0) {
                const first = self.first_requests.get(request) orelse index;
                self.first_requests.putAssumeCapacity(request, @min(first, index));
            }
            while (self.committed != std.math.maxInt(u64)) {
                const next_value = self.decisions.get(self.committed + 1) orelse break;
                self.committed += 1;
                // Ordered epochs install one slot at a time. Only a fixed
                // epoch can expose buffered decisions beyond this index.
                const original_epoch = if (self.committed == index) epoch else self.config.epoch;
                self.prefix_hash = qp.membership.extend(self.prefix_hash, original_epoch, next_value);
                if ((self.committed - self.baseIndex()) % hash_stride == 0) self.prefix_anchors.appendAssumeCapacity(self.prefix_hash);
            }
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
            if (id.index <= self.baseIndex()) return error.HistoricalSlot;
            if (self.config.parent) |p| if (id.index <= p.index) return error.HistoricalSlot;
            return self.decisions.get(id.index);
        }

        pub const RequestReceipt = struct { index: u64, value: u256 };

        /// Find the original decision for a request in the durable contiguous
        /// prefix. The application must verify the command before using it.
        pub fn committedRequest(self: *const Self, request: u128) !?RequestReceipt {
            try self.checkReady();
            const first = self.first_requests.get(request) orelse return null;
            if (first > self.committed) return null;
            return .{ .index = first, .value = self.decisions.get(first).? };
        }

        /// A client commit receipt covers its exact command and a contiguous
        /// durable prefix. A single slot decision can precede this point.
        pub fn receipt(self: *const Self, request: u128, value: u256) !?u64 {
            const original = (try self.committedRequest(request)) orelse return null;
            if (original.value != value) return error.RequestConflict;
            return original.index;
        }

        /// after is the state machine's durable applied index. The sink must
        /// durably complete all mutations and cached results before advancing
        /// that cursor. Outputs committed separately must tolerate replay at
        /// the same slot. Duplicate and conflicting retries only advance it.
        pub fn next(self: *Self, a: std.mem.Allocator, after: u64) !?Entry {
            try self.checkReady();
            if (after < self.baseIndex()) return error.SnapshotRequired;
            if (after > self.committed) return error.AppliedIndexAheadOfLog;
            if (after == self.committed) return null;
            const index = after + 1;
            const value = self.decisions.get(index).?;
            const content = try self.fetch(a, value);
            const control = self.payloads.get(value).?.successor_epoch != 0;
            const first = if (control) index else self.first_requests.get(content.request).?;
            var original = try self.slot(index);
            original.configuration = self.originalEpoch(index);
            return .{
                .slot = original,
                .value = value,
                .first_index = first,
                .disposition = if (control) .reconfigure else if (index == first) .execute else if (self.decisions.get(first).? == value) .duplicate else .request_conflict,
                .content = content,
            };
        }

        /// Install an entry from the committed stream of a configured peer.
        /// Keep the source slot identity and verify the bytes before learning.
        pub fn catchUp(self: *Self, from: u64, id: qp.SlotId, value: u256, request: u128, data: []const u8) !void {
            try self.checkReady();
            if (std.mem.indexOfScalar(u64, &self.config.members, from) == null) return error.UnknownVoter;
            try self.checkSlot(id);
            try self.checkFrontier(id.index);
            if (self.decisions.get(id.index)) |known| {
                if (known != value) return error.ConflictingDecision;
                _ = try isControl(known, request, data);
                return;
            }
            try self.retain(value, request, data);
            try self.learn(id, value);
        }

        /// A cold, exclusively locked majority can complete the last slot
        /// without the missing recorder. Never count the new disk as a vote.
        /// The host must fence the old transport generation before rejoining.
        pub fn settleOfflinePair(self: *Self, a: std.mem.Allocator, other: *Self, random: std.Random) !qp.membership.Anchor {
            if (voters != 3 or self.config.node == other.config.node or self.config.incarnation == null or
                self.config.epoch != 1 or self.config.snapshot_base != null or !self.config.ordered_membership)
                return error.InvalidConfiguration;
            var expected = self.config;
            expected.node = other.config.node;
            if (!std.meta.eql(expected, other.config)) return error.ReplicaManifestMismatch;
            const leader = if (self.local != Core.preferred_voter) self else other;
            const witness = if (leader == self) other else self;
            const high = @max(try self.readUpperBound(), try other.readUpperBound());
            if (self.sealed != null or other.sealed != null) return error.ConfigurationSealed;
            if (self.committed > other.committed) try other.copyDecisions(a, self, self.committed) else try self.copyDecisions(a, other, other.committed);
            if (high > leader.committed) {
                if (high - leader.committed != 1) return error.MissingCommittedPrefix;
                const id = try leader.slot(high);
                const value = (try leader.recordedValue(id)) orelse (try witness.recordedValue(id)) orelse return error.MissingPayload;
                try leader.ensureFrom(a, witness, value);
                var proposal = try leader.propose(high, value);
                for (0..128) |_| {
                    for ([_]*Self{ leader, witness }) |voter| {
                        const req = try proposal.request(voter.local, random);
                        const source = if (voter == leader) witness else leader;
                        try voter.ensureFrom(a, source, req.proposal.value);
                        const reply = try voter.record(req);
                        // A fast decision can choose the other recorder's payload.
                        try leader.ensureFrom(a, witness, reply.first.value);
                        if (reply.previous.priority != 0) try leader.ensureFrom(a, witness, reply.previous.value);
                        _ = try leader.receive(&proposal, voter.config.node, reply);
                        if (proposal.decided != null) break;
                    }
                    if (proposal.decided != null) break;
                }
                if (leader.committed != high) return error.MissingCommittedPrefix;
                try witness.copyDecisions(a, leader, high);
            }
            if (self.sealed != null or other.sealed != null) return error.ConfigurationSealed;
            if (self.committed == 0 or self.committed != other.committed or !std.meta.eql(self.prefix_hash, other.prefix_hash)) return error.WrongPredecessorHistory;
            return .{ .index = self.committed, .hash = self.prefix_hash };
        }

        fn ensureFrom(self: *Self, a: std.mem.Allocator, donor: *Self, value: u256) !void {
            if (self.payloads.contains(value)) return;
            const content = try donor.fetch(a, value);
            defer content.deinit(a);
            try self.retain(value, content.request, content.bytes());
        }

        /// Reconstruct only learned decisions on a never-served target.
        /// Partial appends resume at a verified prefix, one payload at a time.
        pub fn copyDecisions(self: *Self, a: std.mem.Allocator, donor: *Self, through: u64) !void {
            var expected = self.config;
            expected.node = donor.config.node;
            if (self.config.node == donor.config.node or self.config.epoch != 1 or
                !std.meta.eql(expected, donor.config)) return error.ReplicaManifestMismatch;
            if (donor.committed < through or self.committed > through or !std.meta.eql(self.prefix_hash, try donor.prefixHash(self.committed))) return error.WrongPredecessorHistory;
            while (self.committed < through) {
                const e = (try donor.next(a, self.committed)) orelse return error.MissingCommittedPrefix;
                defer e.content.deinit(a);
                if (e.disposition == .reconfigure) return error.ConfigurationSealed;
                try self.catchUp(donor.config.node, e.slot, e.value, e.content.request, e.content.bytes());
            }
            if (!std.meta.eql(self.prefix_hash, try donor.prefixHash(through))) return error.WrongPredecessorHistory;
        }

        /// applyEntry must durably consume the slot before publishing its cursor.
        /// Reading the sink's cursor on every retry handles a lost apply ack.
        pub fn applyOne(self: *Self, a: std.mem.Allocator, sink: anytype) !bool {
            const cursor = try sink.appliedIndex(self.config.group);
            const entry = (try self.next(a, cursor)) orelse return false;
            defer entry.content.deinit(a);
            try sink.applyEntry(entry);
            return true;
        }

        fn baseIndex(self: *const Self) u64 {
            return if (self.config.snapshot_base) |base| base.index else 0;
        }

        /// Check an application checkpoint against this replica's contiguous
        /// history, including the original epochs of transferred entries.
        pub fn prefixHash(self: *const Self, index: u64) ![32]u8 {
            try self.checkReady();
            if (index > self.committed) return error.AppliedIndexAheadOfLog;
            if (index == self.committed) return self.prefix_hash;
            if (index < self.baseIndex()) return error.SnapshotRequired;
            const distance = index - self.baseIndex();
            const blocks: usize = @intCast(distance / hash_stride);
            const initial: [32]u8 = if (self.config.snapshot_base) |base| base.hash else @splat(0);
            var hash = if (blocks == 0) initial else self.prefix_anchors.items[blocks - 1];
            var i = index - distance % hash_stride;
            while (i < index) {
                i += 1;
                hash = qp.membership.extend(hash, self.originalEpoch(i), self.decisions.get(i).?);
            }
            return hash;
        }

        /// Walk a retained, committed prefix without reading the commands.
        /// The supplied hash must be the preceding prefix in this walk.
        pub fn extendCommittedPrefix(self: *const Self, index: u64, prior: [32]u8) !struct { value: u256, hash: [32]u8 } {
            try self.checkReady();
            if (index <= self.baseIndex()) return error.SnapshotRequired;
            if (index > self.committed) return error.AppliedIndexAheadOfLog;
            const value = self.decisions.get(index).?;
            return .{ .value = value, .hash = qp.membership.extend(prior, self.originalEpoch(index), value) };
        }

        fn originalEpoch(self: *const Self, index: u64) u64 {
            // Each cut ends one old epoch, starting with genesis epoch one.
            const parent = self.config.parent orelse return self.config.epoch;
            if (index > parent.index) return self.config.epoch;
            return 1 + std.sort.lowerBound(u64, self.inherited_cuts.items, index, struct {
                fn order(lhs: u64, rhs: u64) std.math.Order {
                    return std.math.order(lhs, rhs);
                }
            }.order);
        }

        pub fn handoffInfo(self: *const Self, _: std.mem.Allocator) !History {
            try self.checkReady();
            const cut = self.sealed orelse return error.ParentNotSealed;
            return .{ .group = self.config.group, .epoch = self.config.epoch, .application = self.config.application, .incarnation = self.config.incarnation, .anchor = .{ .index = cut, .hash = self.prefix_hash }, .snapshot_base = self.config.snapshot_base };
        }

        /// A mounted successor keeps the sealed cut of its predecessor.
        /// Its own decisions and votes are outside this transfer capability.
        pub fn inheritedHistory(self: *const Self) !History {
            try self.checkReady();
            const cut = self.config.parent orelse return error.ParentHistoryRequired;
            if (!self.activated) return error.IncompleteHandoff;
            if (self.baseIndex() != 0) return error.SnapshotRequired;
            return .{
                .group = self.config.group,
                .epoch = self.config.epoch - 1,
                .application = self.config.application,
                .incarnation = self.config.incarnation,
                .anchor = cut,
            };
        }

        pub fn authorizeHandoff(self: *Self, a: std.mem.Allocator, receiver: u64) !void {
            const cut = self.sealed orelse return error.ParentNotSealed;
            const c = try self.fetch(a, self.decisions.get(cut).?);
            defer c.deinit(a);
            if (!qp.membership.contains(c.bytes(), receiver)) return error.UnknownVoter;
        }

        /// A Raft return seals the WAL one entry beyond the application image.
        pub fn raftReturnCut(self: *const Self) ?u64 {
            const cut = self.sealed orelse return null;
            return self.payloads.get(self.decisions.get(cut).?).?.raft_cut;
        }

        /// Return the plan chosen by this sealed history. This evidence is
        /// local to the verified WAL and must be authenticated for export.
        pub fn raftReturn(self: *Self, a: std.mem.Allocator) !RaftReturn {
            try self.checkReady();
            const cut = self.sealed orelse return error.ParentNotSealed;
            const value = self.decisions.get(cut).?;
            const payload = try self.nativePayload(value, cut);
            if (payload.raft_cut == null) return error.WrongSuccessor;
            const content = try self.fetch(a, value);
            defer content.deinit(a);
            return RaftReturn.decode(content.bytes(), payload.successor_epoch);
        }

        /// The catalog can attest this digest together with handoffInfo's cut.
        pub fn successorPlanDigest(self: *Self, a: std.mem.Allocator) !?[32]u8 {
            try self.checkReady();
            const cut = self.sealed orelse return error.ParentNotSealed;
            const value = self.decisions.get(cut).?;
            const payload = try self.nativePayload(value, cut);
            if (payload.raft_cut != null) return error.WrongSuccessor;
            const content = try self.fetch(a, value);
            defer content.deinit(a);
            return qp.membership.planDigest(content.bytes(), payload.successor_epoch);
        }

        /// Import from an authenticated source of a sealed old history. A terminal
        /// decision can only name one successor, even with disjoint voter sets.
        /// The host supplies a private WAL for the new voter. Retrying resumes
        /// a partial transfer; recover never mounts it before the activation sync.
        pub fn installSuccessor(a: std.mem.Allocator, wal: *Wal, old: anytype, node: u64, members: [voters]u64) !Self {
            return installSuccessorWithConfig(a, wal, old, node, members, null, null);
        }

        /// The caller supplies a control-plane authorized identity and sealed
        /// cut. Reject a different donor history before changing the WAL.
        pub fn installAuthorizedSuccessor(a: std.mem.Allocator, wal: *Wal, old: anytype, expected: Config) !Self {
            if (expected.parent == null) return error.ParentHistoryRequired;
            _ = try expected.local();
            return installSuccessorWithConfig(a, wal, old, expected.node, expected.members, expected, null);
        }

        /// Before modifying the WAL, match both the authorized history and the
        /// catalog plan recorded in its terminal decision.
        pub fn installPlannedSuccessor(a: std.mem.Allocator, wal: *Wal, old: anytype, expected: Config, plan: [32]u8) !Self {
            if (expected.parent == null) return error.ParentHistoryRequired;
            _ = try expected.local();
            return installSuccessorWithConfig(a, wal, old, expected.node, expected.members, expected, plan);
        }

        /// Check a recovered successor against the catalog plan without
        /// contacting the predecessor.
        pub fn requirePredecessorPlan(self: *Self, a: std.mem.Allocator, expected: [32]u8) !void {
            try self.checkReady();
            const parent = self.config.parent orelse return error.ParentHistoryRequired;
            if (!self.activated) return error.IncompleteHandoff;
            if (parent.index <= self.baseIndex()) return error.SnapshotRequired;
            const value = self.decisions.get(parent.index) orelse return error.IncompleteHandoff;
            const terminal = try self.fetch(a, value);
            defer terminal.deinit(a);
            const plan = try qp.membership.planDigest(terminal.bytes(), self.config.epoch);
            if (plan == null or !std.meta.eql(plan.?, expected)) return error.WrongSuccessor;
        }

        fn installSuccessorWithConfig(a: std.mem.Allocator, wal: *Wal, old: anytype, node: u64, members: [voters]u64, expected: ?Config, expected_plan: ?[32]u8) !Self {
            const history = try old.handoffInfo(a);
            const cut = history.anchor.index;
            if (cut == 0) return error.InvalidConfiguration;
            const epoch = try std.math.add(u64, history.epoch, 1);
            const cfg: Config = .{ .node = node, .group = history.group, .epoch = epoch, .application = history.application, .incarnation = history.incarnation, .members = members, .ordered_membership = true, .parent = history.anchor, .snapshot_base = history.snapshot_base };
            if (expected) |authorized| {
                if (!std.meta.eql(cfg, authorized)) return error.WrongPredecessorHistory;
            }
            const certificate = (try old.next(a, cut - 1)) orelse return error.ParentNotSealed;
            defer certificate.content.deinit(a);
            if (certificate.disposition != .reconfigure or !qp.membership.matchesVoters(certificate.content.bytes(), epoch, &members)) return error.WrongSuccessor;
            const plan = try qp.membership.planDigest(certificate.content.bytes(), epoch);
            if (expected == null and plan != null) return error.AuthorizedSuccessorRequired;
            if (expected_plan) |required| {
                if (plan == null or !std.meta.eql(plan.?, required)) return error.WrongSuccessor;
            }
            var self = if (wal.lastLsn() == 0) try createManifest(a, wal, cfg) else try recoverFrames(a, wal, cfg);
            errdefer self.deinit();
            if (self.activated) return self;
            while (self.committed < cut) {
                const e = try old.next(a, self.committed) orelse return error.IncompleteHandoff;
                defer e.content.deinit(a);
                try self.retain(e.value, e.content.request, e.content.bytes());
                var frame: [52]u8 = undefined;
                @memcpy(frame[0..4], "QPH1");
                std.mem.writeInt(u64, frame[4..12], e.slot.index, .little);
                std.mem.writeInt(u64, frame[12..20], e.slot.configuration, .little);
                std.mem.writeInt(u256, frame[20..52], e.value, .big);
                // Reserve and validate before appending; after ambiguous I/O
                // this private in-memory import is discarded and replayed.
                try self.importDecision(&frame);
                _ = try self.store.appendFrame(&frame);
            }
            try self.validateAnchor();
            _ = try self.store.appendFrame("QPA1");
            self.activated = true;
            return self;
        }

        fn validateAnchor(self: *Self) !void {
            const anchor = self.config.parent orelse return error.InvalidConsensusRecord;
            if (self.activated or self.committed != anchor.index or
                !std.meta.eql(anchor.hash, self.prefix_hash) or self.inherited_cuts.items.len != self.config.epoch - 1 or
                self.inherited_cuts.getLast() != anchor.index) return error.InvalidConsensusRecord;
            const final = try self.fetch(self.store.a, self.decisions.get(anchor.index).?);
            defer final.deinit(self.store.a);
            if (!qp.membership.matchesVoters(final.bytes(), self.config.epoch, &self.config.members)) return error.WrongSuccessor;
        }

        fn importDecision(self: *Self, frame: []const u8) !void {
            const anchor = self.config.parent orelse return error.InvalidConsensusRecord;
            if (self.activated or frame.len != 52) return error.InvalidConsensusRecord;
            const index = std.mem.readInt(u64, frame[4..12], .little);
            const epoch = std.mem.readInt(u64, frame[12..20], .little);
            const value = std.mem.readInt(u256, frame[20..52], .big);
            if (index == 0 or index - 1 != self.committed or index > anchor.index or epoch >= self.config.epoch or
                epoch != self.inherited_cuts.items.len + 1) return error.InvalidConsensusRecord;
            const payload = self.payloads.get(value) orelse return error.MissingPayload;
            try self.reserveDecision(payload.request);
            if (payload.successor_epoch != 0) {
                if (payload.raft_cut != null or payload.successor_epoch != epoch + 1) return error.InvalidConsensusRecord;
                try self.inherited_cuts.append(self.store.a, index);
            }
            self.installDecision(index, value, payload.request, epoch);
        }

        fn decodePayload(frame: []const u8) !struct { value: u256, request: u128, control: bool } {
            if (frame.len < content_header) return error.InvalidConsensusRecord;
            const control = std.mem.eql(u8, frame[0..4], "QPT1");
            if (!control and !std.mem.eql(u8, frame[0..4], "QPB1")) return error.InvalidConsensusRecord;
            const value = std.mem.readInt(u256, frame[4..36], .big);
            const request = std.mem.readInt(u128, frame[36..52], .little);
            if (try isControl(value, request, frame[content_header..]) != control) return error.InvalidConsensusRecord;
            return .{ .value = value, .request = request, .control = control };
        }

        fn replay(self: *Self, lsn: u64, frame: []const u8) !void {
            if (lsn == 1) {
                var manifest: Config.Manifest = undefined;
                if (!std.mem.eql(u8, frame, self.config.manifest(&manifest))) return error.ReplicaManifestMismatch;
                return;
            }
            if (std.mem.startsWith(u8, frame, "QPB1") or std.mem.startsWith(u8, frame, "QPT1")) {
                const content = try decodePayload(frame);
                if (self.payloads.contains(content.value)) return error.InvalidConsensusRecord;
                const terminal = try self.terminalPayload(content.control, frame[content_header..]);
                try self.payloads.put(self.store.a, content.value, .{ .lsn = lsn, .request = content.request, .successor_epoch = terminal.epoch, .raft_cut = terminal.raft_cut });
            } else if (std.mem.startsWith(u8, frame, "QPH1")) {
                try self.importDecision(frame);
            } else if (std.mem.eql(u8, frame, "QPA1")) {
                try self.validateAnchor();
                self.activated = true;
            } else if (std.mem.startsWith(u8, frame, "QPD1")) {
                if (frame.len != 44) return error.InvalidConsensusRecord;
                const index = std.mem.readInt(u64, frame[4..12], .little);
                const value = std.mem.readInt(u256, frame[12..44], .big);
                if (index == 0 or self.decisions.contains(index)) return error.InvalidConsensusRecord;
                try self.checkFrontier(index);
                const payload = try self.nativePayload(value, index);
                try self.reserveDecision(payload.request);
                self.installDecision(index, value, payload.request, self.config.epoch);
            } else {
                const event = try self.store.replay(frame);
                try self.checkSlot(event.slot);
                try self.checkFrontier(event.slot.index);
                if ((try self.store.load(event.slot)).step != 0) self.highest_observed = @max(self.highest_observed, event.slot.index);
                _ = try self.nativePayload(event.value, event.slot.index);
            }
        }
    };
}
