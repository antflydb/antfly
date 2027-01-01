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

// A reference is local to the in-memory payload index. Only the first
// occurrence of a digest owns a fingerprint, so its count is bounded by
// the number of u32 positions in PayloadIndex. WAL offsets remain u64.
const ArchivedFingerprint = enum(u32) {
    unrecorded = 0,
    absent = 1,
    _,

    const first_index = 2;
};
const PayloadKind = enum { command, control, slot_bound, windowed };
const PayloadIdentity = union(enum) {
    command: u128,
    control: packed struct(u128) {
        epoch: u64,
        // RaftReturn.decode rejects zero. Ordinary membership commands
        // carry no Raft return cut.
        raft_cut: u64 = 0,
    },
    slot_bound: u128,
    windowed: u128,
    expired_windowed: u64,

    fn forCommand(id: u128, slot_bound: bool) @This() {
        return if (slot_bound) .{ .slot_bound = id } else .{ .command = id };
    }

    fn request(self: @This()) u128 {
        return switch (self) {
            .command, .slot_bound, .windowed => |id| id,
            .expired_windowed => |issued_at| @as(u128, issued_at) << 64,
            .control => 0,
        };
    }
};

// Storing the tagged union directly pads every identity to 32 bytes. Keep
// its full value and store its tag alongside the LSN and fingerprint index.
// The encoding is private to this index and never crosses a persistence or
// transport boundary.
const Payload = struct {
    bits: u128,
    lsn: u64,
    archived_fingerprint: ArchivedFingerprint,
    kind: std.meta.Tag(PayloadIdentity),

    fn init(lsn: u64, id: PayloadIdentity, fingerprint: ArchivedFingerprint) Payload {
        return .{
            .bits = switch (id) {
                .control => |seal| @bitCast(seal),
                else => id.request(),
            },
            .lsn = lsn,
            .archived_fingerprint = fingerprint,
            .kind = std.meta.activeTag(id),
        };
    }

    fn request(self: Payload) u128 {
        return if (self.kind == .control) 0 else self.bits;
    }

    fn identity(self: Payload) PayloadIdentity {
        return switch (self.kind) {
            .control => .{ .control = @bitCast(self.bits) },
            .expired_windowed => .{ .expired_windowed = @intCast(self.bits >> 64) },
            inline else => |tag| @unionInit(PayloadIdentity, @tagName(tag), self.bits),
        };
    }

    fn matchesKind(self: Payload, kind: PayloadKind) bool {
        return switch (kind) {
            inline else => |tag| self.kind == @field(std.meta.Tag(PayloadIdentity), @tagName(tag)),
        };
    }
};
const PayloadIndex = @import("payload_index.zig").PayloadIndex(Payload);

// One dedicated WAL per group replica. The immutable first frame binds every
// subsequent frame to its owner and ordered voter set. An existing replica
// must recover its WAL; only a newly provisioned replica may create one.
pub fn ReplicaLog(comptime voters: usize, comptime Wal: type) type {
    const Core = qp.Slot(u256, voters);
    const Store = qp.WalStore(u256, voters, Wal);
    const PreparedPayload = struct { frame: []u8, payload: Payload };
    const PendingDecision = struct { index: u64, value: u256, request: u128 };
    const content_header = 4 + 32 + 16;

    return struct {
        const Self = @This();
        const hash_stride = 256;
        const decision_page_slots = 256;
        // A decision refers to the immutable digest already in the payload
        // index. Positions are local to this log and rebuilt during replay.
        const DecisionPage = [decision_page_slots]PayloadIndex.Position;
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
            /// Verified when the payload enters the log. Exporters need the
            /// retry lifetime even when two classes use the same numeric ID.
            request_class: PayloadKind,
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
        payloads: PayloadIndex = .{},
        // The offset within a page identifies the slot. Its four-byte
        // position refers to the full digest in the payload index.
        decision_pages: std.ArrayList(*DecisionPage) = .empty,
        sparse_decisions: std.AutoHashMapUnmanaged(u64, PayloadIndex.Position) = .{},
        // An ordered log can recover the full key from the first decided
        // slot. The index stores only that slot and hash-table metadata.
        ordered_requests: OrderedRequestIndex = .{},
        windowed_requests: OrderedRequestIndex = .{},
        sparse_requests: std.AutoHashMapUnmanaged(u128, u64) = .{},
        committed: u64 = 0,
        // An ordered voter cannot record the next unresolved slot before
        // the preceding decision (or an inherited prefix's activation).
        recorder_scan_after: u64 = 1,
        highest_observed: u64 = 0,
        sealed: ?u64 = null,
        // One in-memory anchor per 256 committed slots bounds the work for
        // a historical client receipt. WAL replay rebuilds these hashes.
        prefix_anchors: std.ArrayList([32]u8) = .empty,
        prefix_hash: [32]u8 = @splat(0),
        // Sorted cut positions for inherited epochs. Slot numbers never reset.
        inherited_cuts: std.ArrayList(u64) = .empty,
        activated: bool = true,
        archive_cut: ?qp.membership.Anchor = null,
        compacted_snapshot: ?qp.membership.Anchor = null,
        compacted_application_confirmed: bool = false,
        archive_records_fingerprints: bool = false,
        // Payloads index only the actual fingerprints. The payload itself
        // preserves authenticated absence when command bytes are rehydrated.
        compacted_fingerprints: std.ArrayList(RequestFingerprint) = .empty,
        voter_compaction_cut: ?qp.membership.Anchor = null,
        voter_compaction_complete: bool = false,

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

        const archive_header_size = 4 + 8 + 32;
        const ArchiveManifest = [archive_header_size + @sizeOf(Config.Manifest) + 40 + Mac.mac_length]u8;
        const Mac = std.crypto.auth.hmac.sha2.HmacSha256;

        const HistoryFormat = struct {
            const Kind = enum { archive, successor, voter };

            cut: qp.membership.Anchor,
            compaction: ?Compaction = null,
            kind: Kind = .archive,

            fn manifest(self: HistoryFormat, config: Config, out: *ArchiveManifest) []const u8 {
                out[0..4].* = switch (self.kind) {
                    .archive => if (self.compaction) |options|
                        if (options.fingerprint == null) "QHA2".* else "QHA3".*
                    else
                        "QHA1".*,
                    .successor => if (self.compaction.?.fingerprint == null) "QHS1".* else "QHS2".*,
                    .voter => if (self.compaction.?.fingerprint == null) "QHV1".* else "QHV2".*,
                };
                writeAnchor(out[4..archive_header_size], self.cut);
                var config_buffer: Config.Manifest = undefined;
                const bytes = config.manifest(&config_buffer);
                @memcpy(out[archive_header_size..][0..bytes.len], bytes);
                const end = archive_header_size + bytes.len;
                if (self.compaction) |compaction| {
                    writeAnchor(out[end..][0..40], compaction.snapshot);
                    var mac = Mac.init(&compaction.key);
                    mac.update("QuePaxa snapshot-compacted history manifest v1");
                    mac.update(out[0 .. end + 40]);
                    out[end + 40 ..][0..Mac.mac_length].* = mac.finalResult();
                    return out[0 .. end + 40 + Mac.mac_length];
                }
                return out[0..end];
            }

            fn writeAnchor(out: *[40]u8, anchor: qp.membership.Anchor) void {
                std.mem.writeInt(u64, out[0..8], anchor.index, .little);
                out[8..40].* = anchor.hash;
            }

            fn recordsFingerprints(self: HistoryFormat) bool {
                const compaction = self.compaction orelse return false;
                return compaction.fingerprint != null;
            }

            fn recordKey(self: HistoryFormat, config: Config) ?[Mac.mac_length]u8 {
                const compaction = self.compaction orelse return null;
                var buffer: ArchiveManifest = undefined;
                var mac = Mac.init(&compaction.key);
                mac.update("QuePaxa snapshot-compacted history archive v1");
                mac.update(self.manifest(config, &buffer));
                return mac.finalResult();
            }
        };

        pub const RequestFingerprint = [32]u8;
        pub const FingerprintExtractor = *const fn ([]const u8) anyerror!?RequestFingerprint;

        pub const Compaction = struct {
            /// The owner must independently verify and retain an application
            /// snapshot with this exact committed prefix and durable outcomes.
            snapshot: qp.membership.Anchor,
            /// A secret provisioned by the host. Request IDs in compacted
            /// payload records cannot be recomputed from command bytes.
            key: [32]u8,
            /// Extract the application's logical retry fingerprint before
            /// discarding the admitted command. Also selects the archive format
            /// and must be supplied when reopening that format.
            fingerprint: ?FingerprintExtractor = null,
        };

        /// An archive can donate sealed history but cannot recover as a voter,
        /// including on older binaries. The owner serializes the source and
        /// keeps the destination private until verified recovery succeeds.
        pub fn writeSealedArchive(self: *Self, a: std.mem.Allocator, destination: *Wal) !void {
            return self.writeArchive(a, destination, .{ .cut = (try self.handoffInfo(a)).anchor });
        }

        /// Discard application command bytes covered by a durable snapshot.
        /// Keep membership commands, receipts and the suffix needed for replay.
        pub fn writeCompactedArchive(self: *Self, a: std.mem.Allocator, destination: *Wal, compaction: Compaction) !void {
            return self.writeArchive(a, destination, .{
                .cut = (try self.handoffInfo(a)).anchor,
                .compaction = compaction,
            });
        }

        fn writeArchive(self: *Self, a: std.mem.Allocator, destination: *Wal, archive: HistoryFormat) !void {
            var target = try init(a, destination, self.config);
            defer target.deinit();
            if (destination.lastLsn() != 0) return error.ExistingReplicaLog;
            try self.writeHistoryPrefix(a, &target, archive, null);
            try target.verifySealedArchive(archive.cut);
        }

        const Values = std.AutoHashMapUnmanaged(u256, void);

        fn writeHistoryPrefix(self: *Self, a: std.mem.Allocator, target: *Self, archive: HistoryFormat, pending: ?*const Values) !void {
            if (self.compacted_snapshot) |prior| {
                const compaction = archive.compaction orelse return error.SnapshotRequired;
                if (compaction.snapshot.index < prior.index) return error.SnapshotRequired;
                if (compaction.fingerprint == null and self.archive_records_fingerprints)
                    return error.ArchiveFingerprintRequired;
            }
            var suffix: Values = .empty;
            defer suffix.deinit(a);
            if (archive.compaction) |compaction| {
                try self.verifyArchiveSnapshot(compaction.snapshot, archive.cut);
                var index = compaction.snapshot.index;
                if (archive.kind == .voter) {
                    // Native projections may still refer to the exact command
                    // at this checkpoint. An imported snapshot can already
                    // lack that payload and instead certify its image by hash.
                    const boundary = self.decisionValue(index).?;
                    if (self.payloads.get(boundary).?.lsn != 0)
                        try suffix.put(a, boundary, {});
                }
                while (index < archive.cut.index) {
                    index += 1;
                    try suffix.put(a, self.decisionValue(index).?, {});
                }
            }

            try target.writeHistoryManifest(archive);
            const key = archive.recordKey(self.config);
            var compacted: CompactedWrites = .{ .log = target, .kind = archive.kind };
            while (target.committed < archive.cut.index) {
                const index = target.committed + 1;
                const value = self.decisionValue(index).?;
                const payload = self.payloads.get(value).?;
                const epoch = self.originalEpoch(index);
                const removable = key != null and !suffix.contains(value) and (pending == null or !pending.?.contains(value));
                if (removable and (payload.kind == .windowed or payload.kind == .expired_windowed) and
                    windowExpired(payload.request(), archive.compaction.?.snapshot.index))
                {
                    try compacted.copyExpiredDecision(.{ .index = index, .epoch = epoch, .value = value }, payload.request(), archive.compaction.?.snapshot.index, &key.?);
                } else if (removable and payload.kind != .control and payload.kind != .windowed and payload.kind != .expired_windowed) {
                    const extract = archive.compaction.?.fingerprint;
                    const fingerprint = if (extract != null and payload.kind != .slot_bound and !target.payloads.contains(value))
                        try self.requestFingerprint(a, value, extract.?)
                    else
                        null;
                    try compacted.copyDecision(.{ .index = index, .epoch = epoch, .value = value }, payload.request(), &key.?, fingerprint, payload.kind == .slot_bound);
                } else {
                    try compacted.flush();
                    const content = try self.fetch(a, value);
                    defer content.deinit(a);
                    if (target.activated) {
                        try target.catchUp(target.config.node, try self.slot(index), value, content.request, content.bytes());
                    } else {
                        try target.copyInheritedDecision(.{ .index = index, .epoch = epoch, .value = value }, content.request, content.bytes());
                    }
                }
                if (!target.activated and target.committed == target.config.parent.?.index) {
                    try compacted.flush();
                    try target.validateAnchor();
                    target.activate(try target.store.appendFrame("QPA1"));
                }
            }
            try compacted.flush();
        }

        /// Rewrite an ordered voter into a private WAL at the same identity.
        /// The caller freezes the source and must publish the new WAL and its
        /// verified application image atomically before allowing further votes.
        pub fn writeCompactedVoter(self: *Self, a: std.mem.Allocator, destination: *Wal, compaction: Compaction) !qp.membership.Anchor {
            try self.checkVoting();
            if (!self.config.ordered_membership) return error.FixedConfiguration;
            if (!self.activated) return error.IncompleteHandoff;
            if (self.sealed != null) return error.ConfigurationSealed;
            if (destination.lastLsn() != 0) return error.ExistingReplicaLog;
            const cut: qp.membership.Anchor = .{ .index = self.committed, .hash = self.prefix_hash };
            const format: HistoryFormat = .{ .cut = cut, .compaction = compaction, .kind = .voter };
            var pending: Values = .empty;
            defer pending.deinit(a);
            var lsn = self.recorder_scan_after;
            while (lsn < self.store.last_lsn) {
                lsn += 1;
                const row = try self.store.wal.readAt(a, lsn) orelse return error.MissingConsensusRecord;
                defer a.free(row.data);
                if (row.lsn != lsn) return error.WrongLogSequence;
                if (!std.mem.startsWith(u8, row.data, "QPX1")) continue;
                const event = try self.store.recorderFrame(row.data);
                if (event.slot.index > cut.index) try pending.put(a, event.value, {});
            }

            var target = try init(a, destination, self.config);
            defer target.deinit();
            try self.writeHistoryPrefix(a, &target, format, &pending);
            try self.finishVoterRewrite(a, &target, format);
            return cut;
        }

        /// The owner pins the source WAL and releases its replica lock after
        /// capturing this durable prefix. The backend must support concurrent
        /// reads of retained frames while the live voter appends to the WAL.
        pub const VoterRewrite = struct {
            wal: *Wal,
            config: Config,
            prior: ?HistoryFormat,
            cut: qp.membership.Anchor,
            lsn: u64,

            /// Run off the replica lock. Replay exactly the pinned prefix,
            /// even if the live WAL has since grown.
            fn openPinned(pinned: VoterRewrite, a: std.mem.Allocator, cancellation: anytype) !Self {
                if (pinned.lsn > pinned.wal.lastLsn()) return error.WrongPredecessorHistory;
                var view = try recoverHistoryPrefix(a, pinned.wal, pinned.config, pinned.prior, pinned.lsn, cancellation);
                errdefer view.deinit();
                if (view.committed != pinned.cut.index or !std.meta.eql(view.prefix_hash, pinned.cut.hash))
                    return error.WrongPredecessorHistory;
                if (pinned.prior) |prior| {
                    if (prior.kind == .voter and !view.voter_compaction_complete)
                        return error.IncompleteVoterCompaction;
                    // The pinned source already confirmed its installed
                    // image, including an inherited prefix when present.
                    const inherited = if (view.config.parent) |parent| parent.index else 0;
                    const applied = @max(inherited, prior.compaction.?.snapshot.index);
                    try view.confirmCompactedApplication(.{ .index = applied, .hash = try view.prefixHash(applied) });
                }
                return view;
            }

            pub fn prepare(pinned: VoterRewrite, a: std.mem.Allocator, destination: *Wal, compaction: Compaction) !PreparedVoterRewrite {
                if (destination == pinned.wal) return error.ExistingReplicaLog;
                var view = try pinned.openPinned(a, null);
                defer view.deinit();
                const cut = try view.writeCompactedVoter(a, destination, compaction);
                return .{ .pinned = pinned, .log = try recoverCompactedVoter(a, destination, pinned.config, cut, compaction) };
            }

            /// Stage the donor checkpoint off the publication lock. Finish
            /// catch-up against the live source before selecting this WAL.
            pub fn prepareCatchUp(pinned: VoterRewrite, a: std.mem.Allocator, destination: *Wal, donor: anytype, compaction: Compaction) !Self {
                if (destination == pinned.wal) return error.ExistingReplicaLog;
                var view = try pinned.openPinned(a, null);
                defer view.deinit();
                try view.writeCaughtUpVoter(a, destination, donor, compaction);
                return recoverCompactedVoter(a, destination, pinned.config, compaction.snapshot, compaction);
            }

            /// The caller holds the recipient's publication lock. A newer
            /// authenticated cut supersedes decisions and votes it covers,
            /// but the replacement must keep new payload custody. If the
            /// source has caught up on its own, leave its WAL in service.
            pub fn finishCatchUp(pinned: VoterRewrite, source: *Self, target: *Self) !bool {
                try source.checkVoting();
                try target.checkReady();
                const cut = target.voter_compaction_cut orelse return error.InvalidArchiveSnapshot;
                const snapshot = target.compacted_snapshot orelse return error.InvalidArchiveSnapshot;
                if (!target.voter_compaction_complete or !std.meta.eql(cut, snapshot) or
                    target.committed != cut.index or target.sealed != null or
                    target.store.wal == pinned.wal or !std.meta.eql(target.config, pinned.config) or cut.index <= pinned.cut.index)
                    return error.InvalidArchiveSnapshot;
                if (pinned.wal != source.store.wal or !std.meta.eql(pinned.config, source.config) or
                    !std.meta.eql(source.compacted_snapshot, if (pinned.prior) |prior| prior.compaction.?.snapshot else null) or
                    source.store.last_lsn < pinned.lsn or source.committed < pinned.cut.index or
                    source.sealed != null or source.committed >= cut.index or source.highest_observed > cut.index)
                    return false;
                if (!std.meta.eql(try source.prefixHash(source.committed), try target.prefixHash(source.committed)))
                    return error.ConflictingDecision;
                if (source.store.last_lsn == pinned.lsn) return true;

                errdefer target.store.poisoned = true;
                const a = target.store.a;
                var tail: RewriteTail = .{ .log = target };
                defer tail.clear();
                var lsn = pinned.lsn;
                while (lsn < source.store.last_lsn) {
                    lsn += 1;
                    const row = try source.store.wal.readAt(a, lsn) orelse return error.MissingConsensusRecord;
                    var owns_row = true;
                    defer if (owns_row) a.free(row.data);
                    if (row.lsn != lsn) return error.WrongLogSequence;
                    const frame = row.data;
                    if (std.mem.startsWith(u8, frame, "QPX1")) {
                        const event = try source.store.recorderFrame(frame);
                        if (event.slot.index > cut.index) return error.WrongSlot;
                        continue;
                    }
                    if (std.mem.startsWith(u8, frame, "QPD1")) {
                        if (frame.len != 44) return error.InvalidConsensusRecord;
                        const index = std.mem.readInt(u64, frame[4..12], .little);
                        if (index > source.committed) return error.WrongSlot;
                        continue;
                    }
                    if (!isPayloadFrame(frame)) return error.InvalidConsensusRecord;
                    const content = try decodePayload(frame);
                    if (content.kind == .slot_bound and target.lostSlotBoundProposal(cut.index, content.request, content.value))
                        continue;
                    if (target.payloads.get(content.value)) |payload| {
                        if (payload.lsn != 0 or payload.kind == .expired_windowed) continue;
                    }
                    try tail.queue(frame);
                    owns_row = false;
                }
                try tail.flush();
                return true;
            }

            /// Export an initial configuration's committed commands in slot
            /// order. Each record retains the command's request identity.
            /// It carries neither promises nor votes. An application backup
            /// must separately authenticate the history, scope and exact cut.
            pub fn writeCommittedCommands(pinned: VoterRewrite, a: std.mem.Allocator, writer: *std.Io.Writer, limit: u64) !u64 {
                return pinned.writeCommittedCommandsCancelable(a, writer, limit, null);
            }

            /// A nonblocking isCancelled probe may run under the WAL scan lock.
            /// On cancellation the caller must discard the partial output.
            pub fn writeCommittedCommandsCancelable(pinned: VoterRewrite, a: std.mem.Allocator, writer: *std.Io.Writer, limit: u64, cancellation: anytype) !u64 {
                if (pinned.config.epoch != 1 or pinned.config.snapshot_base != null or pinned.prior != null)
                    return error.UnsupportedBackupHistory;
                var view = try pinned.openPinned(a, cancellation);
                defer view.deinit();
                var written: u64 = 0;
                var cursor: u64 = 0;
                while (cursor < pinned.cut.index) {
                    try checkCancellation(cancellation);
                    const entry = try view.next(a, cursor) orelse return error.MissingConsensusRecord;
                    defer entry.content.deinit(a);
                    const kind: qp.BackupCommand.Kind = switch (view.payloads.get(entry.value).?.kind) {
                        .command => .command,
                        .slot_bound => .slot_bound,
                        .windowed => .windowed,
                        .control, .expired_windowed => return error.UnsupportedBackupHistory,
                    };
                    const command: qp.BackupCommand = .{ .kind = kind, .request = entry.content.request, .bytes = entry.content.bytes() };
                    written = try std.math.add(u64, written, qp.BackupCommand.header_size + @as(u64, command.bytes.len));
                    if (written > limit) return error.SnapshotTooLarge;
                    try command.write(writer);
                    cursor = entry.slot.index;
                }
                return written;
            }
        };

        pub fn pinVoterRewrite(self: *const Self, prior_compaction: ?Compaction) !VoterRewrite {
            try self.checkVoting();
            if (!self.config.ordered_membership) return error.FixedConfiguration;
            if (!self.activated) return error.IncompleteHandoff;
            if (self.sealed != null) return error.ConfigurationSealed;
            if (!std.meta.eql(self.compacted_snapshot, if (prior_compaction) |compaction| compaction.snapshot else null))
                return error.WrongPredecessorHistory;
            const prior: ?HistoryFormat = if (prior_compaction) |compaction| .{
                .cut = self.voter_compaction_cut orelse self.config.parent.?,
                .compaction = compaction,
                .kind = if (self.voter_compaction_cut != null) .voter else .successor,
            } else null;
            return .{
                .wal = self.store.wal,
                .config = self.config,
                .prior = prior,
                .cut = .{ .index = self.committed, .hash = self.prefix_hash },
                .lsn = self.store.last_lsn,
            };
        }

        pub const PreparedVoterRewrite = struct {
            pinned: VoterRewrite,
            log: Self,
            finished: bool = false,

            pub fn deinit(self: *PreparedVoterRewrite) void {
                self.log.deinit();
                self.* = undefined;
            }

            /// Stop source mutations until the owner publishes the private
            /// WAL and a verified application checkpoint. Discard this stage
            /// if finalization fails. The source remains authoritative.
            pub fn finish(self: *PreparedVoterRewrite, source: *Self) !void {
                if (self.finished) return error.ExistingReplicaLog;
                try source.checkVoting();
                if (source.sealed != null) return error.ConfigurationSealed;
                if (self.pinned.wal != source.store.wal or !std.meta.eql(self.pinned.config, source.config) or
                    source.store.last_lsn < self.pinned.lsn or
                    !std.meta.eql(try source.prefixHash(self.pinned.cut.index), self.pinned.cut.hash))
                    return error.WrongPredecessorHistory;
                try self.log.checkReady();
                errdefer self.log.store.poisoned = true;
                const a = self.log.store.a;
                var tail: RewriteTail = .{ .log = &self.log };
                defer tail.clear();
                var lsn = self.pinned.lsn;
                while (lsn < source.store.last_lsn) {
                    lsn += 1;
                    const row = try source.store.wal.readAt(a, lsn) orelse return error.MissingConsensusRecord;
                    errdefer a.free(row.data);
                    if (row.lsn != lsn) return error.WrongLogSequence;
                    const frame = row.data;
                    if (std.mem.startsWith(u8, frame, "QPX1")) {
                        const event = try source.store.recorderFrame(frame);
                        if (event.slot.index <= self.pinned.cut.index) {
                            a.free(row.data);
                            continue;
                        }
                        try tail.retainPayload(source, event.value);
                    } else if (std.mem.startsWith(u8, frame, "QPD1")) {
                        if (frame.len != 44) return error.InvalidConsensusRecord;
                        try tail.retainPayload(source, std.mem.readInt(u256, frame[12..44], .big));
                    } else if (frame.len >= content_header and std.mem.startsWith(u8, frame, "QPB2")) {
                        const request = std.mem.readInt(u128, frame[36..content_header], .little);
                        const value = std.mem.readInt(u256, frame[4..36], .big);
                        if (self.log.lostSlotBoundProposal(self.pinned.cut.index, request, value)) {
                            _ = try decodePayload(frame);
                            a.free(row.data);
                            continue;
                        }
                    } else if (!isPayloadFrame(frame)) {
                        return error.InvalidConsensusRecord;
                    }
                    try tail.queue(frame);
                }
                try tail.flush();
                if (self.log.committed != source.committed or self.log.highest_observed != source.highest_observed or
                    !std.meta.eql(self.log.prefix_hash, source.prefix_hash))
                    return error.WrongPredecessorHistory;
                self.finished = true;
            }
        };

        /// Replay up to one durable triplet in memory to validate dependencies
        /// before persisting it. This log stays private until finish succeeds.
        const RewriteTail = struct {
            log: *Self,
            frames: [3][]const u8 = undefined,
            count: usize = 0,

            fn clear(self: *RewriteTail) void {
                for (self.frames[0..self.count]) |frame| self.log.store.a.free(frame);
                self.count = 0;
            }

            fn flush(self: *RewriteTail) !void {
                if (self.count == 0) return;
                try self.log.store.appendHistoryFrames(self.frames[0..self.count]);
                self.clear();
            }

            // Own the frame only after validating its replay.
            fn queue(self: *RewriteTail, frame: []const u8) !void {
                if (self.count == self.frames.len) try self.flush();
                const lsn = try std.math.add(u64, self.log.store.last_lsn, self.count + 1);
                var mac: ?Mac = null;
                try self.log.replay(lsn, frame, null, null, &mac);
                self.frames[self.count] = frame;
                self.count += 1;
            }

            fn retainPayload(self: *RewriteTail, source: *Self, value: u256) !void {
                if (self.log.payloads.get(value)) |payload| if (payload.lsn != 0) return;
                const a = self.log.store.a;
                const content = try source.fetch(a, value);
                defer content.deinit(a);
                const prepared = (try self.log.preparePayload(value, content.request, content.bytes())).?;
                errdefer a.free(prepared.frame);
                try self.queue(prepared.frame);
            }
        };

        /// Stage a newer application snapshot at this voter's identity. The
        /// caller authenticates the donor as a current voter, independently
        /// verifies the application snapshot and freezes the recipient until
        /// the new journal and application are published together.
        pub fn writeCaughtUpVoter(self: *Self, a: std.mem.Allocator, destination: *Wal, donor: anytype, compaction: Compaction) !void {
            try self.checkVoting();
            if (!self.config.ordered_membership) return error.FixedConfiguration;
            if (!self.activated) return error.IncompleteHandoff;
            if (self.sealed != null) return error.ConfigurationSealed;
            if (destination.lastLsn() != 0) return error.ExistingReplicaLog;
            const donor_config: Config = try donor.voterHistoryConfig();
            var expected = self.config;
            expected.node = donor_config.node;
            if (donor_config.node == self.config.node or !std.meta.eql(expected, donor_config))
                return error.WrongSnapshotDonor;
            _ = try donor_config.local();
            const cut = compaction.snapshot;
            if (cut.index <= self.committed or cut.index < self.highest_observed or cut.index == std.math.maxInt(u64))
                return error.InvalidArchiveSnapshot;

            const format: HistoryFormat = .{ .cut = cut, .compaction = compaction, .kind = .voter };
            var target = try init(a, destination, self.config);
            defer target.deinit();
            try target.writeHistoryManifest(format);
            const key = format.recordKey(self.config).?;
            var compacted: CompactedWrites = .{ .log = &target, .kind = .voter };
            while (target.committed < cut.index) {
                const index = target.committed + 1;
                const next_entry = try donor.compactedVoterHistoryEntry(a, index);
                defer next_entry.deinit(a);
                if (next_entry.slot.group != self.config.group or next_entry.slot.index != index or
                    (target.activated and next_entry.slot.configuration != self.config.epoch)) return error.WrongSlot;
                const entry: InheritedDecision = .{ .index = index, .epoch = next_entry.slot.configuration, .value = next_entry.value };
                if (index <= self.committed) {
                    const local = try self.committedPosition(index);
                    const payload = self.payloads.get(local.value).?;
                    if (local.epoch != entry.epoch or local.value != entry.value or
                        !try matchesTransferredIdentity(payload.identity(), next_entry, cut.index))
                        return error.ConflictingDecision;
                }
                try compacted.copyTransferredDecision(entry, next_entry, compaction, &key);
                if (target.sealed != null) return error.ConfigurationSealed;
                if (!target.activated and target.committed == self.config.parent.?.index) {
                    try compacted.flush();
                    try target.validateAnchor();
                    target.activate(try target.store.appendFrame("QPA1"));
                }
            }
            try compacted.flush();
            try target.verifyArchiveSnapshot(cut, cut);
            try self.finishVoterRewrite(a, &target, format);
        }

        fn matchesTransferredIdentity(identity: PayloadIdentity, entry: anytype, snapshot_index: u64) !bool {
            const expired = entry.payload == .compacted and entry.payload.compacted == .expired_windowed;
            if (expired or identity == .expired_windowed) {
                const donor_windowed = expired or (entry.payload == .command and
                    try payloadKind(entry.value, entry.request, entry.payload.command.bytes()) == .windowed);
                return donor_windowed and (identity == .windowed or identity == .expired_windowed) and
                    identity.request() >> 64 == entry.request >> 64 and windowExpired(entry.request, snapshot_index);
            }
            return identity.request() == entry.request and
                (entry.payload != .compacted or (identity == .slot_bound) == (entry.payload.compacted == .slot_bound));
        }

        /// A decision for this exact slot supersedes custody of a different
        /// slot-bound proposal. Opaque request IDs can be reused in later slots.
        fn lostSlotBoundProposal(self: *const Self, cut: u64, request: u128, value: u256) bool {
            const index: u64 = @truncate(request >> 64);
            if (index > cut) return false;
            const chosen = self.decisionValue(index) orelse return false;
            return chosen != value;
        }

        fn finishVoterRewrite(self: *Self, a: std.mem.Allocator, target: *Self, format: HistoryFormat) !void {
            // Preserve every payload still held for an unresolved vote or
            // a peer that has accepted it, even without a local recorder.
            for (0..self.payloads.count()) |i| {
                const entry = self.payloads.at(i);
                const value = entry.value;
                if (target.payloads.contains(value)) continue;
                const payload = entry.payload;
                if (payload.kind == .slot_bound and target.lostSlotBoundProposal(format.cut.index, payload.request(), value)) continue;
                const content = try self.fetch(a, value);
                defer content.deinit(a);
                try target.retain(value, content.request, content.bytes());
            }
            var lsn = self.recorder_scan_after;
            while (lsn < self.store.last_lsn) {
                lsn += 1;
                const row = try self.store.wal.readAt(a, lsn) orelse return error.MissingConsensusRecord;
                defer a.free(row.data);
                if (row.lsn != lsn) return error.WrongLogSequence;
                if (!std.mem.startsWith(u8, row.data, "QPX1")) continue;
                const event = try self.store.recorderFrame(row.data);
                if (event.slot.index > format.cut.index) _ = try target.store.appendFrame(row.data);
            }
            var mac = voterCompactionMac(format.recordKey(self.config).?);
            lsn = 0;
            while (lsn < target.store.last_lsn) {
                lsn += 1;
                const row = try target.store.wal.readAt(a, lsn) orelse return error.MissingConsensusRecord;
                defer a.free(row.data);
                if (row.lsn != lsn) return error.WrongLogSequence;
                authenticateCompactedFrame(&mac, row.data);
            }
            _ = try target.store.appendFrame(&voterCompactionMarker(&mac));
        }

        fn voterCompactionMac(key: [Mac.mac_length]u8) Mac {
            var mac = Mac.init(&key);
            mac.update("QuePaxa compacted voter WAL v1");
            return mac;
        }

        fn authenticateCompactedFrame(mac: *Mac, frame: []const u8) void {
            var size: [8]u8 = undefined;
            std.mem.writeInt(u64, &size, frame.len, .little);
            mac.update(&size);
            mac.update(frame);
        }

        fn voterCompactionMarker(mac: *Mac) [4 + Mac.mac_length]u8 {
            var marker: [4 + Mac.mac_length]u8 = undefined;
            marker[0..4].* = "QHC1".*;
            marker[4..].* = mac.finalResult();
            return marker;
        }

        fn writeHistoryManifest(self: *Self, format: HistoryFormat) !void {
            var manifest: ArchiveManifest = undefined;
            const wal = self.store.wal;
            if (try wal.appendAt(1, format.manifest(self.config, &manifest)) != 1)
                return error.WrongLogSequence;
            try wal.sync(true);
            self.store.last_lsn = 1;
            self.archive_records_fingerprints = format.recordsFingerprints();
        }

        const fingerprint_record_end = content_header + 1 + @sizeOf(RequestFingerprint);
        const compact_frame_len = fingerprint_record_end + Mac.mac_length;
        const packed_request_frame_max = content_header + @sizeOf(RequestFingerprint);

        /// The candidate WAL stays private. Queue compact records and their
        /// decisions in replay order, and sync before writing a full command,
        /// changing epochs, or publishing the completed candidate.
        const CompactedWrites = struct {
            const max_decisions = 16;
            const Record = struct {
                content: [compact_frame_len]u8 = undefined,
                content_len: usize = 0,
                decision: [packed_request_frame_max + Mac.mac_length]u8 = undefined,
                decision_len: usize = 44,
            };

            log: *Self,
            kind: HistoryFormat.Kind,
            records: [max_decisions]Record = undefined,
            count: usize = 0,

            fn flush(batch: *CompactedWrites) !void {
                if (batch.count == 0) return;
                var frames: [2 * max_decisions][]const u8 = undefined;
                var n: usize = 0;
                for (batch.records[0..batch.count]) |*queued| {
                    if (queued.content_len != 0) {
                        frames[n] = queued.content[0..queued.content_len];
                        n += 1;
                    }
                    frames[n] = queued.decision[0..queued.decision_len];
                    n += 1;
                }
                try batch.log.store.appendHistoryFrames(frames[0..n]);
                if (batch.log.activated) batch.log.recorder_scan_after = batch.log.store.last_lsn;
                batch.count = 0;
            }

            fn copyDecision(batch: *CompactedWrites, entry: InheritedDecision, request: u128, key: *const [Mac.mac_length]u8, fingerprint: ?RequestFingerprint, slot_bound: bool) !void {
                if (batch.count == batch.records.len) try batch.flush();
                const self = batch.log;
                const queued = &batch.records[batch.count];
                queued.content_len = 0;
                // A zero LSN identifies an authenticated digest and request ID
                // whose command bytes are supplied only by snapshot recovery.
                var payload = Payload.init(0, PayloadIdentity.forCommand(request, slot_bound), .unrecorded);
                if (slot_bound and (request >> 64 != entry.index or fingerprint != null)) return error.WrongSlot;
                const new_payload = !self.payloads.contains(entry.value);
                const pack_native = batch.kind == .voter and self.activated and new_payload;
                const pack_inherited = batch.kind != .archive and !self.activated and new_payload and !slot_bound;
                if (self.activated) {
                    queued.decision_len = 44;
                    if (!pack_native) {
                        queued.decision[0..44].* = decisionFrame(entry.index, entry.value);
                    } else if (slot_bound) {
                        queued.decision[0..44].* = packedSlotDecision(entry.value, @truncate(request));
                    } else {
                        const marker = if (fingerprint == null) "QPJ2".* else "QPJ3".*;
                        queued.decision_len = writePackedRequestDecision(queued.decision[0..packed_request_frame_max], marker, entry.value, request, fingerprint);
                    }
                    try self.reserveDecision(payload);
                } else {
                    if (pack_inherited) {
                        const marker = if (fingerprint == null) "QPK1".* else "QPK2".*;
                        const len = writePackedRequestDecision(queued.decision[0..packed_request_frame_max], marker, entry.value, request, fingerprint);
                        queued.decision[len..][0..Mac.mac_length].* = inheritedReceiptMac(key, entry.index, entry.epoch, queued.decision[0..len]);
                        queued.decision_len = len + Mac.mac_length;
                    } else {
                        queued.decision[0..InheritedDecision.frame_len].* = entry.encode();
                        queued.decision_len = InheritedDecision.frame_len;
                    }
                    try self.reserveInheritedDecision(entry, payload);
                }
                if (new_payload) {
                    try self.payloads.reserve(self.store.a);
                    payload.archived_fingerprint = try self.storeArchivedFingerprint(fingerprint, slot_bound);
                    if (!pack_native and !pack_inherited) {
                        const frame = &queued.content;
                        frame[0..4].* = if (slot_bound)
                            "QPC4".*
                        else if (fingerprint != null)
                            "QPC2".*
                        else if (self.archive_records_fingerprints)
                            "QPC3".*
                        else
                            "QPC1".*;
                        std.mem.writeInt(u256, frame[4..36], entry.value, .big);
                        std.mem.writeInt(u128, frame[36..content_header], request, .little);
                        if (fingerprint) |known| {
                            frame[content_header] = 1;
                            frame[content_header + 1 .. fingerprint_record_end].* = known;
                        }
                        const end: usize = if (fingerprint != null) fingerprint_record_end else content_header;
                        Mac.create(frame[end..][0..Mac.mac_length], frame[0..end], key);
                        queued.content_len = end + Mac.mac_length;
                    }
                    self.payloads.putAssumeCapacity(entry.value, payload);
                }
                if (self.activated) {
                    self.installDecision(entry.index, entry.value, request, entry.epoch);
                } else {
                    self.installInheritedDecision(entry, payload);
                }
                batch.count += 1;
            }

            fn copyHandoffEntry(batch: *CompactedWrites, next_entry: anytype, index: u64, compaction: Compaction, key: *const [Mac.mac_length]u8) !void {
                if (next_entry.slot.group != batch.log.config.group or next_entry.slot.index != index) return error.WrongSlot;
                const entry: InheritedDecision = .{ .index = index, .epoch = next_entry.slot.configuration, .value = next_entry.value };
                try batch.copyTransferredDecision(entry, next_entry, compaction, key);
            }

            fn copyExpiredDecision(batch: *CompactedWrites, entry: InheritedDecision, request: u128, snapshot_index: u64, key: *const [Mac.mac_length]u8) !void {
                if (batch.count == batch.records.len) try batch.flush();
                const self = batch.log;
                const issued_at: u64 = @truncate(request >> 64);
                const payload = try self.reserveExpiredDecision(entry, issued_at, snapshot_index);
                const queued = &batch.records[batch.count];
                queued.content_len = 0;
                const frame = &queued.decision;
                frame[0..4].* = "QPE1".*;
                std.mem.writeInt(u256, frame[4..36], entry.value, .big);
                std.mem.writeInt(u64, frame[36..44], issued_at, .little);
                frame[44..][0..Mac.mac_length].* = inheritedReceiptMac(key, entry.index, entry.epoch, frame[0..44]);
                queued.decision_len = 44 + Mac.mac_length;
                self.installExpiredDecision(entry, payload);
                batch.count += 1;
            }

            fn copyTransferredDecision(batch: *CompactedWrites, entry: InheritedDecision, next_entry: anytype, compaction: Compaction, key: *const [Mac.mac_length]u8) !void {
                const self = batch.log;
                switch (next_entry.payload) {
                    .command => |content| {
                        const bytes = content.bytes();
                        const kind = try payloadKind(entry.value, next_entry.request, bytes);
                        if (kind == .windowed and entry.index < compaction.snapshot.index and windowExpired(next_entry.request, compaction.snapshot.index)) {
                            try batch.copyExpiredDecision(entry, next_entry.request, compaction.snapshot.index, key);
                        } else if (entry.index <= compaction.snapshot.index and kind != .control and kind != .windowed) {
                            const fingerprint = if (kind == .slot_bound)
                                null
                            else if (compaction.fingerprint) |extract|
                                try extract(bytes)
                            else
                                null;
                            try batch.copyDecision(entry, next_entry.request, key, fingerprint, kind == .slot_bound);
                        } else {
                            if (self.activated and (kind != .windowed or entry.epoch != self.config.epoch))
                                return error.ConfigurationSealed;
                            try batch.flush();
                            if (self.activated) {
                                try self.catchUp(self.config.node, try self.slot(entry.index), entry.value, next_entry.request, bytes);
                            } else {
                                try self.copyInheritedDecision(entry, next_entry.request, bytes);
                            }
                        }
                    },
                    .compacted => |identity| {
                        if (entry.index > compaction.snapshot.index) return error.SnapshotRequired;
                        if (identity == .expired_windowed) {
                            if (@as(u64, @truncate(next_entry.request)) != 0) return error.InvalidConsensusRecord;
                            return batch.copyExpiredDecision(entry, next_entry.request, compaction.snapshot.index, key);
                        }
                        const slot_bound = identity == .slot_bound;
                        const recorded = identity != .unrecorded and !slot_bound;
                        if (!slot_bound and recorded != (compaction.fingerprint != null)) return error.ArchiveFingerprintRequired;
                        const fingerprint = if (identity == .fingerprint) identity.fingerprint else null;
                        if (self.payloads.get(entry.value)) |payload| {
                            if (payload.lsn != 0 or payload.request() != next_entry.request or (payload.kind == .slot_bound) != slot_bound or
                                (recorded and !std.meta.eql(self.archivedFingerprint(payload.archived_fingerprint), fingerprint)))
                                return error.ConflictingDecision;
                        }
                        try batch.copyDecision(entry, next_entry.request, key, fingerprint, slot_bound);
                    },
                }
            }
        };

        /// Open a private archive using its independently pinned sealed cut.
        /// A crash before that cut is durable leaves an unusable archive.
        pub fn recoverSealedArchive(a: std.mem.Allocator, wal: *Wal, config: Config, cut: qp.membership.Anchor) !Self {
            return recoverArchive(a, wal, config, .{ .cut = cut });
        }

        pub fn recoverCompactedArchive(a: std.mem.Allocator, wal: *Wal, config: Config, cut: qp.membership.Anchor, compaction: Compaction) !Self {
            return recoverArchive(a, wal, config, .{ .cut = cut, .compaction = compaction });
        }

        /// Reopen the same voter after the host has published a completed WAL
        /// rewrite. The host must still confirm the installed application image.
        pub fn recoverCompactedVoter(a: std.mem.Allocator, wal: *Wal, config: Config, cut: qp.membership.Anchor, compaction: Compaction) !Self {
            if (!config.ordered_membership) return error.InvalidConfiguration;
            var self = try recoverHistoryFrames(a, wal, config, .{ .cut = cut, .compaction = compaction, .kind = .voter });
            errdefer self.deinit();
            if (!self.voter_compaction_complete) return error.IncompleteVoterCompaction;
            return self;
        }

        fn recoverArchive(a: std.mem.Allocator, wal: *Wal, config: Config, archive: HistoryFormat) !Self {
            var self = try recoverHistoryFrames(a, wal, config, archive);
            errdefer self.deinit();
            try self.verifySealedArchive(archive.cut);
            if (archive.compaction) |compaction| try self.verifyArchiveSnapshot(compaction.snapshot, archive.cut);
            return self;
        }

        fn verifyArchiveSnapshot(self: *const Self, snapshot: qp.membership.Anchor, cut: qp.membership.Anchor) !void {
            if (snapshot.index <= self.baseIndex() or snapshot.index > cut.index)
                return error.InvalidArchiveSnapshot;
            if (!std.meta.eql(snapshot.hash, try self.prefixHash(snapshot.index))) return error.WrongPredecessorHistory;
        }

        fn verifySealedArchive(self: *const Self, cut: qp.membership.Anchor) !void {
            if (!self.activated or self.sealed != cut.index or self.committed != cut.index)
                return error.IncompleteHistoryArchive;
            if (!std.meta.eql(cut.hash, self.prefix_hash)) return error.WrongPredecessorHistory;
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
            return recoverHistoryFrames(a, wal, config, null);
        }

        fn recoverHistoryFrames(a: std.mem.Allocator, wal: *Wal, config: Config, archive: ?HistoryFormat) !Self {
            return recoverHistoryPrefix(a, wal, config, archive, null, null);
        }

        inline fn checkCancellation(probe: anytype) !void {
            if (@TypeOf(probe) != @TypeOf(null) and probe.isCancelled()) return error.Canceled;
        }

        fn recoverHistoryPrefix(a: std.mem.Allocator, wal: *Wal, config: Config, archive: ?HistoryFormat, pinned_lsn: ?u64, cancellation: anytype) !Self {
            var self = try init(a, wal, config);
            self.archive_cut = if (archive) |value| if (value.kind == .archive) value.cut else null else null;
            self.compacted_snapshot = if (archive) |value| if (value.compaction) |compaction| compaction.snapshot else null else null;
            self.voter_compaction_cut = if (archive) |value| if (value.kind == .voter) value.cut else null else null;
            self.archive_records_fingerprints = if (archive) |value| value.recordsFingerprints() else false;
            const archive_key = if (archive) |value| value.recordKey(config) else null;
            var compaction_mac: ?Mac = if (self.voter_compaction_cut != null) voterCompactionMac(archive_key.?) else null;
            errdefer self.deinit();
            const last = pinned_lsn orelse durable: {
                try wal.sync(true);
                break :durable wal.lastLsn();
            };
            if (last == 0) return error.MissingReplicaLog;
            if (@hasDecl(Wal, "replayFrom")) {
                const Replay = struct {
                    log: *Self,
                    probe: @TypeOf(cancellation),
                    last: u64,
                    archive: ?HistoryFormat,
                    key: ?[Mac.mac_length]u8,
                    compaction_mac: *?Mac,

                    fn visit(ctx: @This(), lsn: u64, frame: []const u8) anyerror!Wal.ScanAction {
                        try checkCancellation(ctx.probe);
                        const expected = ctx.log.store.last_lsn + 1;
                        if (lsn > expected) return error.MissingConsensusRecord;
                        if (lsn != expected) return error.WrongLogSequence;
                        try ctx.log.replay(lsn, frame, ctx.archive, ctx.key, ctx.compaction_mac);
                        ctx.log.store.last_lsn = lsn;
                        return if (lsn == ctx.last) .stop else .@"continue";
                    }
                };
                try wal.replayFrom(1, Replay{ .log = &self, .probe = cancellation, .last = last, .archive = archive, .key = archive_key, .compaction_mac = &compaction_mac }, Replay.visit);
                if (self.store.last_lsn != last) return error.MissingConsensusRecord;
            } else {
                while (self.store.last_lsn < last) {
                    try checkCancellation(cancellation);
                    const lsn = self.store.last_lsn + 1;
                    const row = try wal.readAt(a, lsn) orelse return error.MissingConsensusRecord;
                    defer a.free(row.data);
                    if (row.lsn != lsn) return error.WrongLogSequence;
                    try self.replay(lsn, row.data, archive, archive_key, &compaction_mac);
                    self.store.last_lsn = lsn;
                }
            }
            return self;
        }

        pub fn deinit(self: *Self) void {
            const a = self.store.a;
            self.prefix_anchors.deinit(a);
            self.inherited_cuts.deinit(a);
            self.ordered_requests.deinit(a);
            self.windowed_requests.deinit(a);
            self.sparse_requests.deinit(a);
            for (self.decision_pages.items) |page| a.destroy(page);
            self.decision_pages.deinit(a);
            self.sparse_decisions.deinit(a);
            self.payloads.deinit(a);
            self.compacted_fingerprints.deinit(a);
            self.store.deinit();
            self.* = undefined;
        }

        /// Swap the recovered state of two replicas of the same local voter.
        /// The host excludes every mutable history reader during publication.
        /// Identity stays at its original address for callers using it off-lock.
        pub fn exchangeVoterHistory(self: *Self, replacement: *Self) void {
            std.debug.assert(std.meta.eql(self.config, replacement.config));
            std.debug.assert(self.local == replacement.local);
            inline for (comptime std.meta.fieldNames(Self)) |name| {
                if (!std.mem.eql(u8, name, "config") and !std.mem.eql(u8, name, "local"))
                    std.mem.swap(@FieldType(Self, name), &@field(self, name), &@field(replacement, name));
            }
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

        fn checkVoting(self: *const Self) !void {
            try self.checkReady();
            if (self.archive_cut != null) return error.ConfigurationSealed;
            if (self.compacted_snapshot != null and !self.compacted_application_confirmed) return error.SnapshotRequired;
        }

        /// This identity belongs to one exact log slot. Its retries use
        /// that position instead of a durable key-to-position lookup.
        pub fn slotBoundRequest(index: u64, nonce: u64) u128 {
            return (@as(u128, index) << 64) | nonce;
        }

        pub const slotBoundDigest = qp.slotBoundCommandDigest;

        /// Version 1 measures expiration in committed slots. Callers must
        /// bind the issued key to this log's incarnation before submitting it.
        pub const retry_window_slots: u64 = 1 << 20;

        pub fn windowedRequest(issued_at: u64, nonce: u64) u128 {
            return (@as(u128, issued_at) << 64) | nonce;
        }

        pub const windowedDigest = qp.windowedCommandDigest;

        pub fn isControl(value: u256, request: u128, data: []const u8) !bool {
            return (try payloadKind(value, request, data)) == .control;
        }

        fn payloadKind(value: u256, request: u128, data: []const u8) !PayloadKind {
            if (digest(request, data) == value) return .command;
            if (request == 0 and sealDigest(data) == value) return .control;
            if (request >> 64 != 0 and slotBoundDigest(request, data) == value)
                return .slot_bound;
            if (request != 0 and windowedDigest(request, data) == value) return .windowed;
            return error.PayloadDigestMismatch;
        }

        fn payloadIdentity(self: *const Self, kind: PayloadKind, request: u128, data: []const u8) !PayloadIdentity {
            if (kind == .windowed) {
                if (self.config.incarnation == null) return error.InvalidConfiguration;
                return .{ .windowed = request };
            }
            if (kind != .control) return PayloadIdentity.forCommand(request, kind == .slot_bound);
            if (!self.config.ordered_membership) return error.FixedConfiguration;
            if (data.len < 12) return error.InvalidConfiguration;
            const epoch = std.mem.readInt(u64, data[4..12], .little);
            if (epoch < 2) return error.InvalidConfiguration;
            if (self.activated and epoch - 1 != self.config.epoch) return error.WrongSuccessor;
            if (std.mem.startsWith(u8, data, "QPR1")) {
                const plan = try RaftReturn.decode(data, epoch);
                return .{ .control = .{ .epoch = epoch, .raft_cut = plan.cut } };
            }
            try qp.membership.validate(data, epoch);
            return .{ .control = .{ .epoch = epoch } };
        }

        fn nativePayload(self: *const Self, value: u256, index: u64) !Payload {
            const payload = self.payloads.get(value) orelse return error.MissingPayload;
            if (payload.lsn == 0 and self.archive_cut == null) return error.MissingPayload;
            try self.checkPayloadSlot(payload, index);
            return payload;
        }

        fn checkPayloadSlot(self: *const Self, payload: Payload, index: u64) !void {
            switch (payload.identity()) {
                .command => {},
                .slot_bound => |id| if (id >> 64 != index) return error.WrongSlot,
                .windowed => |id| try self.checkWindowedSlot(id, index),
                .expired_windowed => return error.RequestExpired,
                .control => |seal| {
                    if (seal.epoch - 1 != self.config.epoch) return error.WrongSuccessor;
                    if (seal.raft_cut != 0 and index != seal.raft_cut) return error.WrongSlot;
                },
            }
        }

        fn windowExpired(request: u128, prefix: u64) bool {
            const issued_at: u64 = @truncate(request >> 64);
            return prefix >= issued_at and prefix - issued_at >= retry_window_slots;
        }

        fn checkWindowedSlot(self: *const Self, id: u128, index: u64) !void {
            const issued_at: u64 = @intCast(id >> 64);
            if (issued_at >= index) return error.RequestFromFuture;
            if (index - issued_at > retry_window_slots) return error.RequestExpired;
            if (self.firstWindowedRequest(id)) |first| {
                if (first < index) return error.RequestAlreadyCommitted;
            }
        }

        /// Retain fetched content independently of a proposal or vote.
        pub fn retain(self: *Self, expected: u256, request: u128, data: []const u8) !void {
            try self.checkVoting();
            var prepared = (try self.preparePayload(expected, request, data)) orelse return;
            defer self.store.a.free(prepared.frame);
            prepared.payload.lsn = try self.store.appendFrame(prepared.frame);
            self.payloads.putAssumeCapacity(expected, prepared.payload);
        }

        fn mayRestoreCompactedPayload(self: *const Self) bool {
            if (self.archive_cut != null) return false;
            const snapshot = self.compacted_snapshot orelse return false;
            return self.activated or self.committed >= snapshot.index;
        }

        fn preparePayload(self: *Self, expected: u256, request: u128, data: []const u8) !?PreparedPayload {
            return self.prepareVerifiedPayload(try payloadKind(expected, request, data), expected, request, data);
        }

        /// The caller computed or verified the digest in this exact domain.
        fn prepareVerifiedPayload(self: *Self, kind: PayloadKind, expected: u256, request: u128, data: []const u8) !?PreparedPayload {
            if (kind == .slot_bound) {
                if (self.voter_compaction_cut) |cut| {
                    if (self.lostSlotBoundProposal(cut.index, request, expected)) return error.HistoricalSlot;
                }
            }
            const identity = try self.payloadIdentity(kind, request, data);
            var archived_fingerprint: ArchivedFingerprint = .unrecorded;
            if (self.payloads.get(expected)) |existing| {
                if (existing.lsn != 0) return null;
                if (!self.mayRestoreCompactedPayload() or existing.request() != request or kind == .control or
                    !existing.matchesKind(kind)) return error.InvalidConsensusRecord;
                archived_fingerprint = existing.archived_fingerprint;
            }
            const a = self.store.a;
            try self.payloads.reserve(a);
            const frame = try a.alloc(u8, try std.math.add(usize, content_header, data.len));
            @memcpy(frame[0..4], switch (kind) {
                .command => "QPB1",
                .control => "QPT1",
                .slot_bound => "QPB2",
                .windowed => "QPB3",
            });
            std.mem.writeInt(u256, frame[4..36], expected, .big);
            std.mem.writeInt(u128, frame[36..52], request, .little);
            @memcpy(frame[content_header..], data);
            return .{
                .frame = frame,
                .payload = Payload.init(0, identity, archived_fingerprint),
            };
        }

        fn storeArchivedFingerprint(self: *Self, fingerprint: ?RequestFingerprint, slot_bound: bool) !ArchivedFingerprint {
            if (fingerprint) |known| {
                const offset = std.math.cast(u32, self.compacted_fingerprints.items.len) orelse return error.Overflow;
                const index = try std.math.add(u32, offset, ArchivedFingerprint.first_index);
                try self.compacted_fingerprints.append(self.store.a, known);
                return @fromBackingInt(index);
            }
            return if (self.archive_records_fingerprints and !slot_bound) .absent else .unrecorded;
        }

        fn archivedFingerprint(self: *const Self, ref: ArchivedFingerprint) ?RequestFingerprint {
            return switch (ref) {
                .unrecorded, .absent => null,
                else => self.compacted_fingerprints.items[@intCast(@backingInt(ref) - ArchivedFingerprint.first_index)],
            };
        }

        pub fn fetch(self: *Self, a: std.mem.Allocator, value: u256) !Content {
            try self.checkReady();
            const location = self.payloads.get(value) orelse return error.MissingPayload;
            if (location.lsn == 0) return error.SnapshotRequired;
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
            if (decoded.value != value or decoded.request != location.request()) return error.PayloadDigestMismatch;
            return .{ .request = decoded.request, .frame = row.data };
        }

        fn checkFrontier(self: *const Self, index: u64) !void {
            try self.checkFrontierAt(index, self.committed);
        }

        fn checkProposalSlot(self: *const Self, index: u64) !void {
            if (self.voter_compaction_cut) |cut| if (index <= cut.index) return error.HistoricalSlot;
        }

        fn checkFrontierAt(self: *const Self, index: u64, committed: u64) !void {
            if (self.config.snapshot_base) |base| if (index <= base.index) return error.HistoricalSlot;
            if (!self.config.ordered_membership) return;
            if (!self.activated) return error.IncompleteHandoff;
            if (self.sealed) |cut| if (index > cut) return error.ConfigurationSealed;
            if (self.config.parent) |p| if (index <= p.index) return error.HistoricalSlot;
            if (index - 1 > committed) return error.MissingCommittedPrefix;
        }

        /// Resume the preferred proposer's durable first choice. A binding
        /// alone is neither a vote nor a decision. Only this voter must
        /// reuse it, even if the original caller has disappeared.
        pub fn resumePreferred(self: *Self, index: u64) !?Proposal {
            try self.checkVoting();
            if (self.local != Core.preferred_voter) return null;
            const value = try self.store.initialValue(try self.slot(index)) orelse return null;
            return try self.propose(index, value);
        }

        pub fn propose(self: *Self, index: u64, value: u256) !Proposal {
            try self.checkVoting();
            const id = try self.slot(index);
            try self.checkProposalSlot(index);
            try self.checkFrontier(index);
            _ = try self.nativePayload(value, index);
            return Proposal.init(id, self.local, value, &self.store);
        }

        /// Durably retain the bytes and bind a preferred proposal before it
        /// can be sent to any recorder.
        pub fn proposeWithPayload(self: *Self, index: u64, value: u256, request: u128, data: []const u8) !Proposal {
            return self.proposePayload(index, value, request, data, null);
        }

        fn proposePayload(self: *Self, index: u64, value: u256, request: u128, data: []const u8, verified_kind: ?PayloadKind) !Proposal {
            try self.checkVoting();
            const id = try self.slot(index);
            try self.checkProposalSlot(index);
            try self.checkFrontier(index);
            const kind = verified_kind orelse try payloadKind(value, request, data);
            if (try self.prepareVerifiedPayload(kind, value, request, data)) |pending| {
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
            if (std.mem.indexOfScalar(u64, &self.config.members, sender) == null) return error.UnknownVoter;
            try self.checkVoting();
            try self.checkSlot(req.slot);
            try self.checkProposalSlot(req.slot.index);
            var pending_decision: ?PendingDecision = null;
            if (predecessor) |value| {
                if (req.slot.index == 1) return error.InvalidRequest;
                const index = req.slot.index - 1;
                // A retry can arrive after the original vote made its
                // predecessor durable. Check any retained decision before
                // accepting a new payload or advancing the recorder.
                if (self.decisionValue(index)) |known| {
                    if (known != value) return error.ConflictingDecision;
                } else if (self.config.ordered_membership and self.committed == index - 1) {
                    try self.checkFrontier(index);
                    const payload = self.nativePayload(value, index) catch |err| switch (err) {
                        error.MissingPayload => return error.MissingPredecessorPayload,
                        else => return err,
                    };
                    // A terminal decision seals the configuration. A next
                    // vote that carries the predecessor's windowed ID must
                    // see its receipt before it can be checked for reuse.
                    const shares_windowed_id = if (content) |incoming|
                        payload.kind == .windowed and payload.request() == incoming.request
                    else
                        false;
                    if (payload.kind == .control or shares_windowed_id or content == null or !@hasDecl(Wal, "appendSyncedTriple")) {
                        try self.learn(try self.slot(index), value);
                    } else {
                        pending_decision = .{ .index = index, .value = value, .request = payload.request() };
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
                try self.reserveDecision(self.payloads.get(entry.value).?);
                prior = decisionFrame(entry.index, entry.value);
                frames[0] = &prior;
                count += 1;
            }
            if (prepared) |p| {
                frames[count] = p.frame;
                count += 1;
            }
            const recorded = try self.store.recordWithFrames(req, frames[0..count]);
            if (pending_decision) |entry| self.installNativeDecision(entry.index, entry.value, entry.request, recorded.lsn);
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
            if (!std.meta.eql(proposer.slot, reply.slot)) return error.WrongSlot;
            const peer = std.mem.indexOfScalar(u64, &self.config.members, from) orelse return error.UnknownVoter;
            if (try self.completeKnownProposal(proposer)) |completed| return completed;
            try self.checkProposalSlot(proposer.slot.index);
            try self.checkFrontier(proposer.slot.index);
            const action = try proposer.receive(peer, reply);
            if (proposer.decided) |value| {
                try self.learn(proposer.slot, value);
                return .{ .decide = value };
            }
            return action;
        }

        /// A learned decision can finish a proposer after catch-up or a WAL
        /// exchange. The established choice needs no more votes or payload.
        pub fn completeKnownProposal(self: *const Self, proposer: *Proposal) !?Action {
            try self.checkVoting();
            const value = (try self.decision(proposer.slot)) orelse return null;
            if (proposer.decided) |previous| if (previous != value) return error.ConflictingDecision;
            proposer.decided = value;
            return .{ .decide = value };
        }

        /// The host obtains sender from its authenticated transport. Under
        /// crash faults configured peers only announce actual decisions.
        pub fn learnFrom(self: *Self, sender: u64, id: qp.SlotId, value: u256) !void {
            if (std.mem.indexOfScalar(u64, &self.config.members, sender) == null) return error.UnknownVoter;
            return self.learn(id, value);
        }

        fn learn(self: *Self, id: qp.SlotId, value: u256) !void {
            try self.checkVoting();
            try self.checkSlot(id);
            try self.checkFrontier(id.index);
            if (self.decisionValue(id.index)) |prior| {
                if (prior != value) return error.ConflictingDecision;
                return;
            }
            const payload = try self.nativePayload(value, id.index);
            try self.reserveDecision(payload);
            const lsn = try self.store.appendFrame(&decisionFrame(id.index, value));
            self.installNativeDecision(id.index, value, payload.request(), lsn);
        }

        fn decisionFrame(index: u64, value: u256) [44]u8 {
            var frame: [44]u8 = undefined;
            @memcpy(frame[0..4], "QPD1");
            std.mem.writeInt(u64, frame[4..12], index, .little);
            std.mem.writeInt(u256, frame[12..44], value, .big);
            return frame;
        }

        /// A compacted native slot has an implicit index. Its nonce and
        /// digest need only appear once because the voter cut MAC covers
        /// the entire ordered sequence.
        fn packedSlotDecision(value: u256, nonce: u64) [44]u8 {
            var frame: [44]u8 = undefined;
            frame[0..4].* = "QPJ1".*;
            std.mem.writeInt(u64, frame[4..12], nonce, .little);
            std.mem.writeInt(u256, frame[12..44], value, .big);
            return frame;
        }

        /// An identified decision keeps the original request and optional
        /// fingerprint together with the digest. The authenticated voter cut
        /// covers the frame and binds its implicit position.
        fn writePackedRequestDecision(frame: *[packed_request_frame_max]u8, marker: [4]u8, value: u256, request: u128, fingerprint: ?RequestFingerprint) usize {
            frame[0..4].* = marker;
            std.mem.writeInt(u256, frame[4..36], value, .big);
            std.mem.writeInt(u128, frame[36..content_header], request, .little);
            if (fingerprint) |known| {
                frame[content_header..].* = known;
                return frame.len;
            }
            return content_header;
        }

        /// Inherited staging can resume without a voter cut completion
        /// record. Authenticate each receipt at its implicit slot and epoch.
        fn inheritedReceiptMac(key: *const [Mac.mac_length]u8, index: u64, epoch: u64, frame: []const u8) [Mac.mac_length]u8 {
            var position: [16]u8 = undefined;
            std.mem.writeInt(u64, position[0..8], index, .little);
            std.mem.writeInt(u64, position[8..16], epoch, .little);
            var mac = Mac.init(key);
            mac.update("QuePaxa inherited receipt v1");
            mac.update(&position);
            mac.update(frame);
            return mac.finalResult();
        }

        fn decisionEntry(self: *const Self, index: u64) ?*const PayloadIndex.Entry {
            if (!self.config.ordered_membership) return self.payloads.at(self.sparse_decisions.get(index) orelse return null);
            const base = self.baseIndex();
            if (index <= base or index > self.committed) return null;
            const offset: usize = @intCast(index - base - 1);
            const page = self.decision_pages.items[offset / decision_page_slots];
            return self.payloads.at(page[offset % decision_page_slots]);
        }

        fn decisionValue(self: *const Self, index: u64) ?u256 {
            return (self.decisionEntry(index) orelse return null).value;
        }

        fn requestAt(self: *const Self, index: u64) u128 {
            return self.decisionEntry(index).?.payload.request();
        }

        const RequestLookup = struct {
            log: *const Self,

            pub fn hash(_: RequestLookup, request: u128) u64 {
                return std.hash.Wyhash.hash(0, std.mem.asBytes(&request));
            }

            pub fn eql(ctx: RequestLookup, request: u128, index: u64) bool {
                return request == ctx.log.requestAt(index);
            }
        };

        const OrderedRequestIndex = std.HashMapUnmanaged(u64, void, OrderedRequestContext, 80);

        const OrderedRequestContext = struct {
            log: *const Self,

            pub fn hash(ctx: OrderedRequestContext, index: u64) u64 {
                const lookup: RequestLookup = .{ .log = ctx.log };
                return lookup.hash(ctx.log.requestAt(index));
            }

            pub fn eql(_: OrderedRequestContext, a: u64, b: u64) bool {
                return a == b;
            }
        };

        fn firstRequest(self: *const Self, request: u128) ?u64 {
            if (!self.config.ordered_membership) return self.sparse_requests.get(request);
            return self.ordered_requests.getKeyAdapted(request, RequestLookup{ .log = self });
        }

        fn firstWindowedRequest(self: *const Self, request: u128) ?u64 {
            return self.windowed_requests.getKeyAdapted(request, RequestLookup{ .log = self });
        }

        fn reserveDecision(self: *Self, payload: Payload) !void {
            const a = self.store.a;
            if (self.config.ordered_membership) {
                const offset = std.math.cast(usize, self.committed - self.baseIndex()) orelse return error.Overflow;
                const next_count = try std.math.add(usize, offset, 1);
                try self.prefix_anchors.ensureTotalCapacity(a, next_count / hash_stride);
                const page_index = offset / decision_page_slots;
                if (page_index == self.decision_pages.items.len) {
                    try self.decision_pages.ensureUnusedCapacity(a, 1);
                    self.decision_pages.appendAssumeCapacity(try a.create(DecisionPage));
                }
            } else {
                // Filling a hole may make every buffered decision contiguous.
                const next_count = try std.math.add(usize, self.sparse_decisions.count(), 1);
                try self.prefix_anchors.ensureTotalCapacity(a, next_count / hash_stride);
                try self.sparse_decisions.ensureUnusedCapacity(a, 1);
            }
            if (payload.kind == .windowed) return self.windowed_requests.ensureUnusedCapacityContext(a, 1, .{ .log = self });
            if (payload.kind != .command) return;
            if (self.config.ordered_membership) {
                try self.ordered_requests.ensureUnusedCapacityContext(a, 1, .{ .log = self });
            } else if (!self.sparse_requests.contains(payload.request())) {
                try self.sparse_requests.ensureUnusedCapacity(a, 1);
            }
        }

        fn installNativeDecision(self: *Self, index: u64, value: u256, request: u128, lsn: u64) void {
            self.recorder_scan_after = lsn;
            self.installDecision(index, value, request, self.config.epoch);
        }

        fn installDecision(self: *Self, index: u64, value: u256, request: u128, epoch: u64) void {
            self.highest_observed = @max(self.highest_observed, index);
            const position = self.payloads.positionOf(value).?;
            const payload = self.payloads.at(position).payload;
            const indexed = payload.kind == .command;
            if (self.config.ordered_membership) {
                std.debug.assert(index == self.committed + 1);
                if (payload.kind == .control and self.activated) self.sealed = index;
                const offset: usize = @intCast(index - self.baseIndex() - 1);
                self.decision_pages.items[offset / decision_page_slots][offset % decision_page_slots] = position;
                self.advanceCommitted(epoch, value);
                if (payload.kind == .windowed) self.windowed_requests.putAssumeCapacityNoClobberContext(index, {}, .{ .log = self });
                if (indexed) {
                    const entry = self.ordered_requests.getOrPutAssumeCapacityAdapted(request, RequestLookup{ .log = self });
                    if (!entry.found_existing) entry.key_ptr.* = index;
                }
            } else {
                if (indexed) {
                    const first = self.sparse_requests.get(request) orelse index;
                    self.sparse_requests.putAssumeCapacity(request, @min(first, index));
                }
                self.sparse_decisions.putAssumeCapacity(index, position);
                while (self.committed != std.math.maxInt(u64)) {
                    const next_index = self.committed + 1;
                    const next_value = self.decisionValue(next_index) orelse break;
                    self.advanceCommitted(if (next_index == index) epoch else self.config.epoch, next_value);
                }
            }
        }

        fn advanceCommitted(self: *Self, epoch: u64, value: u256) void {
            self.committed += 1;
            self.prefix_hash = qp.membership.extend(self.prefix_hash, epoch, value);
            if ((self.committed - self.baseIndex()) % hash_stride == 0) self.prefix_anchors.appendAssumeCapacity(self.prefix_hash);
            // An ID issued before its first execution must be expired once
            // that execution is a full window behind the current prefix.
            if (self.windowed_requests.count() != 0 and self.committed - self.baseIndex() > retry_window_slots) {
                const old_slot = self.committed - retry_window_slots;
                const old = self.decisionEntry(old_slot).?.payload.kind;
                if (old == .windowed) _ = self.windowed_requests.removeContext(old_slot, .{ .log = self });
            }
        }

        /// Upper bound on the index of every local durable vote or learned
        /// decision, including entries above a gap. Recovery rebuilds it
        /// before the replica can take part in a read quorum.
        pub fn readUpperBound(self: *const Self) !u64 {
            try self.checkVoting();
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
            return self.decisionValue(id.index);
        }

        pub const RequestReceipt = struct { index: u64, value: u256 };

        pub fn indexedRequestCount(self: *const Self) usize {
            if (self.config.ordered_membership) return self.ordered_requests.count();
            return self.sparse_requests.count();
        }

        /// Find the original decision for a request in the durable contiguous
        /// prefix. The application must verify the command before using it.
        pub fn committedRequest(self: *const Self, request: u128) !?RequestReceipt {
            try self.checkReady();
            const first = self.firstRequest(request) orelse return null;
            if (first > self.committed) return null;
            return .{ .index = first, .value = self.decisionValue(first).? };
        }

        /// Expired IDs never become fresh misses, even after index eviction.
        /// Callers need a quorum-confirmed prefix for an authoritative answer.
        pub fn committedWindowedRequest(self: *const Self, request: u128) !?RequestReceipt {
            try self.checkReady();
            if (self.config.incarnation == null or request == 0) return error.InvalidConfiguration;
            const issued_at: u64 = @intCast(request >> 64);
            if (issued_at > self.committed) return error.RequestFromFuture;
            if (windowExpired(request, self.committed)) return error.RequestExpired;
            const first = self.firstWindowedRequest(request) orelse return null;
            return .{ .index = first, .value = self.decisionValue(first).? };
        }

        pub fn scopedWindowedReceipt(self: *const Self, key: qp.WindowedKey) !?RequestReceipt {
            try key.requireScope(self.config.group, self.config.incarnation);
            return self.committedWindowedRequest(key.request);
        }

        pub const ConditionalProposal = union(enum) { committed: u64, proposal: Proposal };

        pub const ConditionalPayloadProposal = union(enum) {
            committed: u64,
            proposal: struct { pending: Proposal, requested_value: u256 },
        };

        /// Reuse a matching committed result, or retain a proposal at the
        /// exact next slot of the prefix that authorized a new mutation.
        pub fn proposeWindowedAfter(self: *Self, prefix: u64, key: qp.WindowedKey, bytes: []const u8) !ConditionalPayloadProposal {
            try key.requireScope(self.config.group, self.config.incarnation);
            if (self.committed < prefix) return error.PrefixChanged;
            if (try self.committedWindowedRequest(key.request)) |original| {
                if (original.value != windowedDigest(key.request, bytes)) return error.RequestConflict;
                return .{ .committed = original.index };
            }
            if (self.committed != prefix) return error.PrefixChanged;
            const next_index = try std.math.add(u64, prefix, 1);
            return self.proposeVerifiedAfter(next_index, key.request, bytes, .windowed, windowedDigest(key.request, bytes));
        }

        /// A slot-bound invocation can be replayed only at its original slot.
        pub fn proposeSlotBoundAfter(self: *Self, prefix: u64, nonce: u64, bytes: []const u8) !ConditionalPayloadProposal {
            const index = try std.math.add(u64, prefix, 1);
            const request = slotBoundRequest(index, nonce);
            if (self.committed >= index) {
                const committed = self.committedPosition(index) catch |err| switch (err) {
                    error.SnapshotRequired => return error.PrefixChanged,
                    else => return err,
                };
                if (committed.value != slotBoundDigest(request, bytes)) return error.PrefixChanged;
                return .{ .committed = index };
            }
            if (self.committed != prefix) return error.PrefixChanged;
            if (self.sealed != null) return error.ConfigurationSealed;
            return self.proposeVerifiedAfter(index, request, bytes, .slot_bound, slotBoundDigest(request, bytes));
        }

        fn proposeVerifiedAfter(self: *Self, index: u64, request: u128, bytes: []const u8, kind: PayloadKind, value: u256) !ConditionalPayloadProposal {
            // A previous invocation may already have bound the preferred
            // value. The caller must compare the decision to this request.
            return .{ .proposal = .{
                .pending = try self.proposePayload(index, value, request, bytes, kind),
                .requested_value = value,
            } };
        }

        /// Resolve an application's logical retry identity from authenticated
        /// archive metadata or the original payload. Missing legacy metadata
        /// cannot be treated as evidence that a fingerprint was absent.
        pub fn requestFingerprint(self: *Self, a: std.mem.Allocator, value: u256, extract: FingerprintExtractor) !?RequestFingerprint {
            try self.checkReady();
            if (self.payloads.get(value)) |payload| {
                if (payload.kind == .slot_bound) return null;
                if (payload.archived_fingerprint != .unrecorded)
                    return self.archivedFingerprint(payload.archived_fingerprint);
            }
            const content = try self.fetch(a, value);
            defer content.deinit(a);
            return extract(content.bytes());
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
            const value = self.decisionValue(index).?;
            const content = try self.fetch(a, value);
            errdefer content.deinit(a);
            return try self.committedEntry(index, value, content);
        }

        fn committedEntry(self: *Self, index: u64, value: u256, content: Content) !Entry {
            const payload = self.payloads.get(value).?;
            const control = payload.kind == .control;
            const first = if (payload.kind == .command) self.firstRequest(content.request).? else index;
            var original = try self.slot(index);
            original.configuration = self.originalEpoch(index);
            return .{
                .slot = original,
                .value = value,
                .first_index = first,
                .request_class = switch (payload.kind) {
                    .command => .command,
                    .control => .control,
                    .windowed, .expired_windowed => .windowed,
                    .slot_bound => .slot_bound,
                },
                .disposition = if (control) .reconfigure else if (index == first) .execute else if (self.decisionValue(first).? == value) .duplicate else .request_conflict,
                .content = content,
            };
        }

        /// Install an entry from the committed stream of a configured peer.
        /// Keep the source slot identity and verify the bytes before learning.
        pub fn catchUp(self: *Self, from: u64, id: qp.SlotId, value: u256, request: u128, data: []const u8) !void {
            if (try self.catchUpRetained(from, id, value, request, data)) |frame| frame.deinit();
        }

        /// Own the one frame just appended until the next apply turn. The
        /// WAL remains authoritative across cancellation and cursor races.
        pub const LearnedFrame = struct {
            allocator: std.mem.Allocator,
            slot: qp.SlotId,
            bytes: []u8,

            pub fn deinit(self: LearnedFrame) void {
                self.allocator.free(self.bytes);
            }
        };

        /// Only a newly persisted payload can supply a frame. Repeated
        /// decisions and previously staged payloads still use WAL reads.
        pub fn catchUpRetained(self: *Self, from: u64, id: qp.SlotId, value: u256, request: u128, data: []const u8) !?LearnedFrame {
            try self.checkVoting();
            if (std.mem.indexOfScalar(u64, &self.config.members, from) == null) return error.UnknownVoter;
            try self.checkSlot(id);
            try self.checkFrontier(id.index);
            if (self.decisionValue(id.index)) |known| {
                if (known != value) return error.ConflictingDecision;
                _ = try isControl(known, request, data);
                return null;
            }
            const prepared = (try self.preparePayload(value, request, data)) orelse {
                try self.learn(id, value);
                return null;
            };
            errdefer self.store.a.free(prepared.frame);
            try self.checkPayloadSlot(prepared.payload, id.index);
            try self.reserveDecision(prepared.payload);
            try self.appendPayloadAndDecision(value, prepared, &decisionFrame(id.index, value));
            self.installNativeDecision(id.index, value, request, self.store.last_lsn);
            return .{ .allocator = self.store.a, .slot = id, .bytes = prepared.frame };
        }

        fn appendPayloadAndDecision(self: *Self, value: u256, prepared: PreparedPayload, decision_frame: []const u8) !void {
            var payload = prepared.payload;
            payload.lsn = try self.store.appendFramePair(prepared.frame, decision_frame);
            self.payloads.putAssumeCapacity(value, payload);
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
            return self.applyOneRetained(a, sink, null);
        }

        pub fn applyOneRetained(self: *Self, a: std.mem.Allocator, sink: anytype, retained: ?*const LearnedFrame) !bool {
            const cursor = try sink.appliedIndex(self.config.group);
            if (retained) |frame| {
                try self.checkReady();
                // Membership or group ownership may have changed while
                // the caller released the peer lock. Use the current WAL
                // unless the frame belongs to this exact next slot.
                if (cursor >= self.baseIndex() and cursor < self.committed and
                    std.meta.eql(try self.slot(cursor + 1), frame.slot))
                {
                    const decoded = try decodePayload(frame.bytes);
                    const value = self.decisionValue(frame.slot.index) orelse return error.MissingCommittedPrefix;
                    if (decoded.value != value or decoded.request != self.requestAt(frame.slot.index)) return error.PayloadDigestMismatch;
                    try sink.applyEntry(try self.committedEntry(frame.slot.index, value, .{ .request = decoded.request, .frame = frame.bytes }));
                    return true;
                }
            }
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
                hash = qp.membership.extend(hash, self.originalEpoch(i), self.decisionValue(i).?);
            }
            return hash;
        }

        /// The parent anchor is certified by validateAnchor, which checks
        /// one strictly increasing membership cut per inherited epoch. The
        /// distance to the parent must be exactly the number of handoffs,
        /// and the named position must be a data slot in the original epoch.
        /// This also works after compaction, without reloading any payload.
        pub fn immediatelyPrecedesHandoffs(self: *const Self, epoch: u64, index: u64) bool {
            const parent = self.config.parent orelse return false;
            const cuts = self.inherited_cuts.items;
            if (!self.activated or !self.config.ordered_membership or epoch == 0 or epoch >= self.config.epoch or
                index == 0 or index >= parent.index or parent.index - index != self.config.epoch - epoch or
                cuts.len != self.config.epoch - 1 or cuts[cuts.len - 1] != parent.index) return false;
            const first: usize = @intCast(epoch - 1);
            return cuts[first] == index + 1 and (first == 0 or cuts[first - 1] < index);
        }

        pub const CommittedPosition = struct { epoch: u64, value: u256 };

        /// Return the original position and digest of a retained decision.
        /// A snapshot anchor has a prefix hash but no local decision record.
        pub fn committedPosition(self: *const Self, index: u64) !CommittedPosition {
            try self.checkReady();
            if (index <= self.baseIndex()) return error.SnapshotRequired;
            if (index > self.committed) return error.AppliedIndexAheadOfLog;
            return .{ .epoch = self.originalEpoch(index), .value = self.decisionValue(index).? };
        }

        /// Verify a slot-bound receipt without treating a regular request
        /// digest as sufficient evidence that this slot executed it.
        pub fn matchesCommittedSlotBound(self: *const Self, index: u64, value: u256) !bool {
            const position = try self.committedPosition(index);
            return position.value == value and self.payloads.get(position.value).?.kind == .slot_bound;
        }

        /// Verify exact command bytes supplied by a projection against the
        /// original executing decision, including after payload compaction.
        pub fn executedCommand(self: *const Self, index: u64, bytes: []const u8) !?CommittedPosition {
            const position = try self.committedPosition(index);
            const payload = self.payloads.get(position.value).?;
            switch (payload.identity()) {
                .control, .expired_windowed => return null,
                .slot_bound => |id| if (slotBoundDigest(id, bytes) != position.value) return null,
                .windowed => |id| if (windowedDigest(id, bytes) != position.value) return null,
                .command => |id| if (self.firstRequest(id) != @as(?u64, index) or
                    digest(id, bytes) != position.value) return null,
            }
            return position;
        }

        /// A checkpoint can discard an outcome for a windowed request after
        /// its last eligible slot has committed. The result at the checkpoint
        /// boundary remains available for the writer that just applied it.
        pub fn windowedOutcomeExpiredAt(self: *const Self, index: u64, cut: u64) !bool {
            if (index > cut or cut > self.committed) return error.AppliedIndexAheadOfLog;
            const position = try self.committedPosition(index);
            if (index == cut) return false;
            const payload = self.payloads.get(position.value).?;
            return switch (payload.kind) {
                .windowed, .expired_windowed => windowExpired(payload.request(), cut),
                else => false,
            };
        }

        /// Walk a retained, committed prefix without reading the commands.
        /// The supplied hash must be the preceding prefix in this walk.
        pub fn extendCommittedPrefix(self: *const Self, index: u64, prior: [32]u8) !struct { value: u256, hash: [32]u8, epoch: u64 } {
            const position = try self.committedPosition(index);
            return .{ .value = position.value, .hash = qp.membership.extend(prior, position.epoch, position.value), .epoch = position.epoch };
        }

        /// Capture only the authenticated endpoints and epoch boundaries.
        /// The caller serializes capture with log mutation. The proof owns
        /// its boundaries so it remains valid across log replacement.
        pub fn pinPrefixProof(self: *const Self, a: std.mem.Allocator, index: u64) !qp.membership.PrefixProof {
            const base = self.baseIndex();
            const base_hash = try self.prefixHash(base);
            const end_hash = try self.prefixHash(index);
            return .{
                .base = .{ .index = base, .hash = base_hash },
                .end = .{ .index = index, .hash = end_hash },
                .current_epoch = self.config.epoch,
                .parent_index = if (self.config.parent) |parent| parent.index else null,
                .inherited_cuts = try a.dupe(u64, self.inherited_cuts.items),
            };
        }

        fn originalEpoch(self: *const Self, index: u64) u64 {
            return qp.membership.originalEpoch(
                self.config.epoch,
                if (self.config.parent) |parent| parent.index else null,
                self.inherited_cuts.items,
                index,
            );
        }

        pub fn handoffInfo(self: *const Self, _: std.mem.Allocator) !History {
            try self.checkReady();
            const cut = self.sealed orelse return error.ParentNotSealed;
            return .{
                .group = self.config.group,
                .epoch = self.config.epoch,
                .application = self.config.application,
                .incarnation = self.config.incarnation,
                .anchor = .{ .index = cut, .hash = self.prefix_hash },
                .snapshot_base = self.config.snapshot_base,
                .compacted_through = if (self.compacted_snapshot) |snapshot| snapshot.index else 0,
            };
        }

        /// A mounted successor keeps the sealed cut of its predecessor.
        /// Its own decisions and votes are outside this transfer capability.
        pub fn inheritedHistory(self: *const Self) !History {
            try self.checkReady();
            const cut = self.config.parent orelse return error.ParentHistoryRequired;
            if (!self.activated) return error.IncompleteHandoff;
            if (self.baseIndex() != 0) return error.SnapshotRequired;
            const compacted_through = if (self.compacted_snapshot) |snapshot| snapshot.index else 0;
            if (compacted_through > cut.index) return error.SnapshotRequired;
            return .{
                .group = self.config.group,
                .epoch = self.config.epoch - 1,
                .application = self.config.application,
                .incarnation = self.config.incarnation,
                .anchor = cut,
                .compacted_through = compacted_through,
            };
        }

        pub fn authorizeHandoff(self: *Self, a: std.mem.Allocator, receiver: u64) !void {
            const cut = self.sealed orelse return error.ParentNotSealed;
            const c = try self.fetch(a, self.decisionValue(cut).?);
            defer c.deinit(a);
            if (!qp.membership.contains(c.bytes(), receiver)) return error.UnknownVoter;
        }

        /// A Raft return seals the WAL one entry beyond the application image.
        pub fn raftReturnCut(self: *const Self) ?u64 {
            const cut = self.sealed orelse return null;
            const identity = self.decisionEntry(cut).?.payload.identity();
            if (identity != .control or identity.control.raft_cut == 0) return null;
            return identity.control.raft_cut;
        }

        /// Return the plan chosen by this sealed history. This evidence is
        /// local to the verified WAL and must be authenticated for export.
        pub fn raftReturn(self: *Self, a: std.mem.Allocator) !RaftReturn {
            try self.checkReady();
            const cut = self.sealed orelse return error.ParentNotSealed;
            const value = self.decisionValue(cut).?;
            const identity = (try self.nativePayload(value, cut)).identity();
            if (identity != .control or identity.control.raft_cut == 0) return error.WrongSuccessor;
            const content = try self.fetch(a, value);
            defer content.deinit(a);
            return RaftReturn.decode(content.bytes(), identity.control.epoch);
        }

        /// The catalog can attest this digest together with handoffInfo's cut.
        pub fn successorPlanDigest(self: *Self, a: std.mem.Allocator) !?[32]u8 {
            try self.checkReady();
            const cut = self.sealed orelse return error.ParentNotSealed;
            const value = self.decisionValue(cut).?;
            const identity = (try self.nativePayload(value, cut)).identity();
            if (identity != .control or identity.control.raft_cut != 0) return error.WrongSuccessor;
            const content = try self.fetch(a, value);
            defer content.deinit(a);
            return qp.membership.planDigest(content.bytes(), identity.control.epoch);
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
            const value = self.decisionValue(parent.index) orelse return error.IncompleteHandoff;
            const terminal = try self.fetch(a, value);
            defer terminal.deinit(a);
            const plan = try qp.membership.planDigest(terminal.bytes(), self.config.epoch);
            if (plan == null or !std.meta.eql(plan.?, expected)) return error.WrongSuccessor;
        }

        fn installSuccessorWithConfig(a: std.mem.Allocator, wal: *Wal, old: anytype, node: u64, members: [voters]u64, expected: ?Config, expected_plan: ?[32]u8) !Self {
            const cfg = try authorizeSuccessor(a, old, node, members, expected, expected_plan);
            const cut = cfg.parent.?.index;
            var self = if (wal.lastLsn() == 0) try createManifest(a, wal, cfg) else try recoverFrames(a, wal, cfg);
            errdefer self.deinit();
            if (self.activated) return self;
            const Source = switch (@typeInfo(@TypeOf(old))) {
                .pointer => |ptr| ptr.child,
                else => @TypeOf(old),
            };
            var use_ranges = true;
            while (self.committed < cut) {
                if (comptime @hasDecl(Source, "historyRange")) {
                    if (use_ranges) {
                        if (old.historyRange(a, self.committed, cut)) |page| {
                            var owned = page;
                            defer owned.deinit(a);
                            try self.copyInheritedPage(&owned.entries);
                            continue;
                        } else |err| switch (@as(anyerror, err)) {
                            error.HandoffHistoryRangeUnsupported => use_ranges = false,
                            error.HandoffHistoryEntryExceedsRange => {},
                            else => return err,
                        }
                    }
                }
                const e = try old.next(a, self.committed) orelse return error.IncompleteHandoff;
                defer e.content.deinit(a);
                if (e.slot.group != cfg.group) return error.WrongSlot;
                try self.copyInheritedDecision(
                    .{ .index = e.slot.index, .epoch = e.slot.configuration, .value = e.value },
                    e.content.request,
                    e.content.bytes(),
                );
            }
            try self.validateAnchor();
            self.activate(try self.store.appendFrame("QPA1"));
            return self;
        }

        fn authorizeSuccessor(a: std.mem.Allocator, old: anytype, node: u64, members: [voters]u64, expected: ?Config, expected_plan: ?[32]u8) !Config {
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
            return cfg;
        }

        pub const CompactedHistoryEntry = struct {
            slot: SlotId,
            value: u256,
            request: u128,
            payload: union(enum) {
                command: Content,
                compacted: PeerProtocol.CompactedIdentity,
            },

            pub fn deinit(self: CompactedHistoryEntry, a: std.mem.Allocator) void {
                if (self.payload == .command) self.payload.command.deinit(a);
            }
        };

        /// Metadata-only entries are available only from an authenticated
        /// sealed history source. The caller serializes access to the log.
        pub fn compactedHistoryEntry(self: *Self, a: std.mem.Allocator, index: u64) !CompactedHistoryEntry {
            return self.transferHistoryEntry(a, index, self.sealed orelse return error.ParentNotSealed);
        }

        /// A mounted successor can donate only its predecessor's sealed cut
        /// under the inherited-history capability.
        pub fn compactedInheritedHistoryEntry(self: *Self, a: std.mem.Allocator, index: u64) !CompactedHistoryEntry {
            const history = try self.inheritedHistory();
            return self.transferHistoryEntry(a, index, history.anchor.index);
        }

        pub fn voterHistoryConfig(self: *const Self) !Config {
            try self.checkVoting();
            if (!self.config.ordered_membership) return error.FixedConfiguration;
            if (!self.activated) return error.IncompleteHandoff;
            return self.config;
        }

        /// For an authenticated voter in the same configuration. A host
        /// must bind this stream to the snapshot prefix before installing it.
        pub fn compactedVoterHistoryEntry(self: *Self, a: std.mem.Allocator, index: u64) !CompactedHistoryEntry {
            _ = try self.voterHistoryConfig();
            return self.transferHistoryEntry(a, index, self.committed);
        }

        fn transferHistoryEntry(self: *Self, a: std.mem.Allocator, index: u64, upper: u64) !CompactedHistoryEntry {
            if (index > upper) return error.WrongSlot;
            const position = try self.committedPosition(index);
            const payload = self.payloads.get(position.value).?;
            return .{
                .slot = .{ .group = self.config.group, .configuration = position.epoch, .index = index },
                .value = position.value,
                .request = payload.request(),
                .payload = if (payload.lsn == 0)
                    .{ .compacted = if (payload.kind == .slot_bound)
                        .slot_bound
                    else if (payload.kind == .expired_windowed)
                        .expired_windowed
                    else if (payload.archived_fingerprint == .unrecorded)
                        .unrecorded
                    else if (self.archivedFingerprint(payload.archived_fingerprint)) |fingerprint|
                        .{ .fingerprint = fingerprint }
                    else
                        .absent }
                else
                    .{ .command = try self.fetch(a, position.value) },
            };
        }

        /// Import a pinned predecessor stream into a private successor WAL.
        /// The owner authenticates the donor and independently pins the
        /// snapshot cut. Resume uses the same cut and the same archive format.
        pub fn installCompactedSuccessor(a: std.mem.Allocator, wal: *Wal, donor: anytype, expected: Config, plan: [32]u8, compaction: Compaction) !Self {
            const parent = expected.parent orelse return error.ParentHistoryRequired;
            _ = try expected.local();
            const cfg = try authorizeSuccessor(a, donor, expected.node, expected.members, expected, plan);
            const format: HistoryFormat = .{ .cut = parent, .compaction = compaction, .kind = .successor };
            var self = if (wal.lastLsn() == 0) try init(a, wal, cfg) else try recoverHistoryFrames(a, wal, cfg, format);
            errdefer self.deinit();
            if (self.activated) return self;
            if (compaction.snapshot.index <= self.baseIndex() or compaction.snapshot.index > parent.index)
                return error.InvalidArchiveSnapshot;
            if (wal.lastLsn() == 0) {
                self.compacted_snapshot = compaction.snapshot;
                try self.writeHistoryManifest(format);
            }
            const key = format.recordKey(cfg).?;
            var compacted: CompactedWrites = .{ .log = &self, .kind = .successor };
            const Donor = switch (@typeInfo(@TypeOf(donor))) {
                .pointer => |pointer| pointer.child,
                else => @TypeOf(donor),
            };
            var use_ranges = true;
            while (self.committed < parent.index) {
                const index = self.committed + 1;
                if (comptime @hasDecl(Donor, "compactedHistoryRange")) {
                    if (use_ranges) {
                        if (donor.compactedHistoryRange(a, index, parent.index)) |response| {
                            var page = response;
                            defer page.deinit(a);
                            const count = page.entries.count;
                            if (count == 0 or count > parent.index - self.committed) return error.InvalidHistoryRange;
                            for (0..count) |_| {
                                const next_index = self.committed + 1;
                                const entry = try page.next(cfg.group, next_index);
                                try compacted.copyHandoffEntry(entry, next_index, compaction, &key);
                            }
                            continue;
                        } else |err| switch (@as(anyerror, err)) {
                            error.HandoffCompactedHistoryRangeUnsupported => use_ranges = false,
                            error.HandoffHistoryEntryExceedsRange => {},
                            else => return err,
                        }
                    }
                }
                const next_entry = try donor.compactedHistoryEntry(a, index);
                defer next_entry.deinit(a);
                try compacted.copyHandoffEntry(next_entry, index, compaction, &key);
            }
            try compacted.flush();
            try self.validateAnchor();
            self.activate(try self.store.appendFrame("QPA1"));
            return self;
        }

        /// Select a recovery format from the local WAL. The returned cut is
        /// a hint until recoverCompactedSuccessor authenticates the manifest.
        pub fn compactedSuccessorSnapshot(a: std.mem.Allocator, wal: *Wal) !?qp.membership.Anchor {
            if (wal.lastLsn() == 0) return null;
            const row = try wal.readAt(a, 1) orelse return error.MissingConsensusRecord;
            defer a.free(row.data);
            if (row.lsn != 1) return error.WrongLogSequence;
            const bytes = row.data;
            if (!std.mem.startsWith(u8, bytes, "QHS2") and !std.mem.startsWith(u8, bytes, "QHS1")) return null;
            if (bytes.len < archive_header_size + 40 + Mac.mac_length) return error.ReplicaManifestMismatch;
            const cut = bytes[bytes.len - 40 - Mac.mac_length ..][0..40];
            return .{ .index = std.mem.readInt(u64, cut[0..8], .little), .hash = cut[8..40].* };
        }

        pub fn recoverCompactedSuccessor(a: std.mem.Allocator, wal: *Wal, config: Config, plan: [32]u8, compaction: Compaction) !Self {
            var self = try recoverCompactedSuccessorFrames(a, wal, config, compaction);
            errdefer self.deinit();
            try self.requirePredecessorPlan(a, plan);
            return self;
        }

        /// Recover a retired successor against its independently authorized
        /// terminal cut. The voting fence remains closed.
        pub fn recoverSealedCompactedSuccessor(a: std.mem.Allocator, wal: *Wal, config: Config, seal: qp.membership.Anchor, compaction: Compaction) !Self {
            var self = try recoverCompactedSuccessorFrames(a, wal, config, compaction);
            errdefer self.deinit();
            if (!std.meta.eql(seal, (try self.handoffInfo(a)).anchor)) return error.WrongPredecessorHistory;
            return self;
        }

        fn recoverCompactedSuccessorFrames(a: std.mem.Allocator, wal: *Wal, config: Config, compaction: Compaction) !Self {
            const parent = config.parent orelse return error.ParentHistoryRequired;
            var self = try recoverHistoryFrames(a, wal, config, .{ .cut = parent, .compaction = compaction, .kind = .successor });
            errdefer self.deinit();
            if (!self.activated) return error.IncompleteHandoff;
            return self;
        }

        /// The host supplies its durable application's checkpoint under the
        /// replica root lock. Revalidate it on every process reopen before
        /// exposing the consensus endpoints.
        pub fn confirmCompactedApplication(self: *Self, applied: qp.membership.Anchor) !void {
            try self.checkReady();
            if (self.archive_cut != null) return error.ConfigurationSealed;
            const snapshot = self.compacted_snapshot orelse return;
            self.compacted_application_confirmed = false;
            const inherited = if (self.config.parent) |parent| parent.index else 0;
            if (!self.activated or applied.index < @max(inherited, snapshot.index)) return error.SnapshotRequired;
            if (!std.meta.eql(applied.hash, try self.prefixHash(applied.index))) return error.WrongPredecessorHistory;
            self.compacted_application_confirmed = true;
        }

        fn validateAnchor(self: *Self) !void {
            const anchor = self.config.parent orelse return error.InvalidConsensusRecord;
            if (self.activated or self.committed != anchor.index or
                !std.meta.eql(anchor.hash, self.prefix_hash) or self.inherited_cuts.items.len != self.config.epoch - 1 or
                self.inherited_cuts.getLast() != anchor.index) return error.InvalidConsensusRecord;
            if (self.archive_cut == null and self.voter_compaction_cut == null) {
                if (self.compacted_snapshot) |snapshot| try self.verifyArchiveSnapshot(snapshot, anchor);
            }
            const final = try self.fetch(self.store.a, self.decisionValue(anchor.index).?);
            defer final.deinit(self.store.a);
            if (!qp.membership.matchesVoters(final.bytes(), self.config.epoch, &self.config.members)) return error.WrongSuccessor;
        }

        const InheritedDecision = struct {
            index: u64,
            epoch: u64,
            value: u256,

            const frame_len = 52;

            fn encode(self: InheritedDecision) [frame_len]u8 {
                var frame: [frame_len]u8 = undefined;
                @memcpy(frame[0..4], "QPH1");
                std.mem.writeInt(u64, frame[4..12], self.index, .little);
                std.mem.writeInt(u64, frame[12..20], self.epoch, .little);
                std.mem.writeInt(u256, frame[20..52], self.value, .big);
                return frame;
            }

            fn decode(frame: []const u8) !InheritedDecision {
                if (frame.len != frame_len) return error.InvalidConsensusRecord;
                return .{
                    .index = std.mem.readInt(u64, frame[4..12], .little),
                    .epoch = std.mem.readInt(u64, frame[12..20], .little),
                    .value = std.mem.readInt(u256, frame[20..52], .big),
                };
            }
        };

        // Only called on the private successor being installed. Any
        // failure discards its in-memory state and replay resumes from disk.
        fn copyInheritedPage(self: *Self, page: anytype) !void {
            const limit = PeerProtocol.max_range_entries;
            if (page.count == 0 or page.count > limit) return error.InvalidHistoryRange;
            var decisions_buf: [limit][InheritedDecision.frame_len]u8 = undefined;
            var frames: [2 * limit][]const u8 = undefined;
            var owned: [limit][]u8 = undefined;
            var n: usize = 0;
            var payload_count: usize = 0;
            var decision_count: usize = 0;
            defer for (owned[0..payload_count]) |frame| self.store.a.free(frame);

            while (try page.next()) |entry| {
                const command = entry.content;
                const inherited: InheritedDecision = .{ .index = self.committed + 1, .epoch = entry.epoch, .value = command.value };
                if (try self.preparePayload(command.value, command.request, command.bytes)) |prepared| {
                    owned[payload_count] = prepared.frame;
                    payload_count += 1;
                    var payload = prepared.payload;
                    payload.lsn = try std.math.add(u64, self.store.last_lsn, n + 1);
                    self.payloads.putAssumeCapacity(command.value, payload);
                    frames[n] = prepared.frame;
                    n += 1;
                }
                const payload = self.payloads.get(command.value).?;
                try self.reserveInheritedDecision(inherited, payload);
                decisions_buf[decision_count] = inherited.encode();
                frames[n] = &decisions_buf[decision_count];
                n += 1;
                decision_count += 1;
                self.installInheritedDecision(inherited, payload);
            }
            try self.store.appendHistoryFrames(frames[0..n]);
        }

        fn copyInheritedDecision(self: *Self, entry: InheritedDecision, request: u128, data: []const u8) !void {
            const prepared = try self.preparePayload(entry.value, request, data);
            defer if (prepared) |content| self.store.a.free(content.frame);
            const payload = if (prepared) |content| content.payload else self.payloads.get(entry.value).?;
            try self.reserveInheritedDecision(entry, payload);
            const frame = entry.encode();
            if (prepared) |content| {
                try self.appendPayloadAndDecision(entry.value, content, &frame);
            } else {
                _ = try self.store.appendFrame(&frame);
            }
            self.installInheritedDecision(entry, payload);
        }

        fn reserveInheritedDecision(self: *Self, entry: InheritedDecision, payload: Payload) !void {
            const anchor = self.config.parent orelse return error.InvalidConsensusRecord;
            if (self.activated or entry.index == 0 or entry.index - 1 != self.committed or
                entry.index > anchor.index or entry.epoch >= self.config.epoch or
                entry.epoch != self.inherited_cuts.items.len + 1) return error.InvalidConsensusRecord;
            if (payload.kind == .slot_bound and payload.request() >> 64 != entry.index) return error.WrongSlot;
            if (payload.kind == .windowed) try self.checkWindowedSlot(payload.request(), entry.index);
            if (payload.kind == .control) {
                const seal = payload.identity().control;
                if (seal.raft_cut != 0 or seal.epoch != entry.epoch + 1) return error.InvalidConsensusRecord;
                try self.inherited_cuts.ensureUnusedCapacity(self.store.a, 1);
            }
            try self.reserveDecision(payload);
        }

        fn installInheritedDecision(self: *Self, entry: InheritedDecision, payload: Payload) void {
            if (payload.kind == .control) self.inherited_cuts.appendAssumeCapacity(entry.index);
            self.installDecision(entry.index, entry.value, payload.request(), entry.epoch);
        }

        fn activate(self: *Self, lsn: u64) void {
            self.recorder_scan_after = lsn;
            self.activated = true;
        }

        fn isPayloadFrame(frame: []const u8) bool {
            return payloadFrameKind(frame) != null;
        }

        fn payloadFrameKind(frame: []const u8) ?PayloadKind {
            if (frame.len < 4) return null;
            return switch (std.mem.readInt(u32, frame[0..4], .little)) {
                std.mem.readInt(u32, "QPB1", .little) => .command,
                std.mem.readInt(u32, "QPT1", .little) => .control,
                std.mem.readInt(u32, "QPB2", .little) => .slot_bound,
                std.mem.readInt(u32, "QPB3", .little) => .windowed,
                else => null,
            };
        }

        fn decodePayload(frame: []const u8) !struct { value: u256, request: u128, kind: PayloadKind } {
            if (frame.len < content_header) return error.InvalidConsensusRecord;
            const value = std.mem.readInt(u256, frame[4..36], .big);
            const request = std.mem.readInt(u128, frame[36..52], .little);
            const data = frame[content_header..];
            if (payloadFrameKind(frame)) |kind| {
                const matches = switch (kind) {
                    .command => digest(request, data) == value,
                    .control => request == 0 and sealDigest(data) == value,
                    .slot_bound => request >> 64 != 0 and slotBoundDigest(request, data) == value,
                    .windowed => request != 0 and windowedDigest(request, data) == value,
                };
                if (matches) return .{ .value = value, .request = request, .kind = kind };
            }
            // Distinguish corrupted payload bytes from a frame labeled with
            // a different digest domain. This extra work is for invalid frames.
            _ = try payloadKind(value, request, data);
            return error.InvalidConsensusRecord;
        }

        fn checkCompactedDecision(self: *const Self, index: u64, payload: Payload) !void {
            if (payload.lsn != 0) return;
            const snapshot = self.compacted_snapshot orelse return error.InvalidConsensusRecord;
            if (index > snapshot.index) return error.InvalidConsensusRecord;
        }

        fn reserveExpiredDecision(self: *Self, entry: InheritedDecision, issued_at: u64, snapshot_index: u64) !Payload {
            if (self.config.incarnation == null or issued_at >= entry.index or entry.index > snapshot_index or
                entry.index - issued_at > retry_window_slots or snapshot_index - issued_at < retry_window_slots or
                self.payloads.contains(entry.value)) return error.InvalidConsensusRecord;
            const payload = Payload.init(0, .{ .expired_windowed = issued_at }, .unrecorded);
            try self.payloads.reserve(self.store.a);
            if (self.activated) {
                if (entry.epoch != self.config.epoch) return error.WrongSlot;
                try self.checkFrontier(entry.index);
                try self.reserveDecision(payload);
            } else {
                try self.reserveInheritedDecision(entry, payload);
            }
            return payload;
        }

        fn installExpiredDecision(self: *Self, entry: InheritedDecision, payload: Payload) void {
            self.payloads.putAssumeCapacity(entry.value, payload);
            self.installDecision(entry.index, entry.value, payload.request(), entry.epoch);
        }

        fn replay(self: *Self, lsn: u64, frame: []const u8, archive: ?HistoryFormat, key: ?[Mac.mac_length]u8, compaction_mac: *?Mac) !void {
            const completes_compaction = std.mem.startsWith(u8, frame, "QHC1");
            if (!completes_compaction) if (compaction_mac.*) |*mac| authenticateCompactedFrame(mac, frame);
            if (lsn == 1) {
                var manifest: Config.Manifest = undefined;
                var archived: ArchiveManifest = undefined;
                const expected = if (archive) |options|
                    options.manifest(self.config, &archived)
                else
                    self.config.manifest(&manifest);
                if (!std.mem.eql(u8, frame, expected)) return error.ReplicaManifestMismatch;
                return;
            }
            if (self.archive_cut != null and self.sealed != null) return error.InvalidConsensusRecord;
            if (completes_compaction) {
                const cut = self.voter_compaction_cut orelse return error.InvalidConsensusRecord;
                const mac = if (compaction_mac.*) |*value| value else return error.InvalidConsensusRecord;
                const expected = voterCompactionMarker(mac);
                if (frame.len != expected.len or !std.crypto.timing_safe.eql([expected.len]u8, expected, frame[0..expected.len].*)) return error.InvalidConsensusRecord;
                if (!self.activated or self.sealed != null or self.committed != cut.index or !std.meta.eql(cut.hash, self.prefix_hash)) return error.WrongPredecessorHistory;
                try self.verifyArchiveSnapshot(self.compacted_snapshot.?, cut);
                self.voter_compaction_complete = true;
                compaction_mac.* = null;
                return;
            }
            if (isPayloadFrame(frame)) {
                const content = try decodePayload(frame);
                var archived_fingerprint: ArchivedFingerprint = .unrecorded;
                if (self.payloads.get(content.value)) |existing| {
                    if (existing.lsn != 0 or !self.mayRestoreCompactedPayload() or
                        existing.request() != content.request or content.kind == .control or
                        !existing.matchesKind(content.kind)) return error.InvalidConsensusRecord;
                    archived_fingerprint = existing.archived_fingerprint;
                }
                const identity = try self.payloadIdentity(content.kind, content.request, frame[content_header..]);
                try self.payloads.put(self.store.a, content.value, Payload.init(lsn, identity, archived_fingerprint));
            } else if (std.mem.startsWith(u8, frame, "QPE1")) {
                const record_key = key orelse return error.InvalidConsensusRecord;
                const snapshot = self.compacted_snapshot orelse return error.InvalidConsensusRecord;
                if (frame.len != 44 + Mac.mac_length or
                    (self.activated and self.archive_cut == null and compaction_mac.* == null))
                    return error.InvalidConsensusRecord;
                const index = try std.math.add(u64, self.committed, 1);
                const epoch = if (self.activated) self.config.epoch else self.inherited_cuts.items.len + 1;
                const tag = inheritedReceiptMac(&record_key, index, epoch, frame[0..44]);
                if (!std.crypto.timing_safe.eql([Mac.mac_length]u8, tag, frame[44..][0..Mac.mac_length].*))
                    return error.InvalidConsensusRecord;
                const value = std.mem.readInt(u256, frame[4..36], .big);
                const issued_at = std.mem.readInt(u64, frame[36..44], .little);
                const entry: InheritedDecision = .{ .index = index, .epoch = epoch, .value = value };
                const payload = try self.reserveExpiredDecision(entry, issued_at, snapshot.index);
                self.installExpiredDecision(entry, payload);
                if (self.activated) self.recorder_scan_after = lsn;
            } else if (std.mem.startsWith(u8, frame, "QPC")) {
                const record_key = key orelse return error.InvalidConsensusRecord;
                // QPC1 has no fingerprint evidence, QPC2 includes the
                // fingerprint field, and QPC3 certifies absence without
                // persisting a zero-filled field.
                const includes_field = std.mem.startsWith(u8, frame, "QPC2");
                const slot_bound = std.mem.startsWith(u8, frame, "QPC4");
                const marker = if (slot_bound)
                    "QPC4"
                else if (self.archive_records_fingerprints)
                    if (includes_field) "QPC2" else "QPC3"
                else
                    "QPC1";
                const end: usize = if (includes_field) fingerprint_record_end else content_header;
                if (frame.len != end + Mac.mac_length or !std.mem.eql(u8, frame[0..4], marker) or
                    self.committed >= self.compacted_snapshot.?.index)
                    return error.InvalidConsensusRecord;
                var tag: [Mac.mac_length]u8 = undefined;
                Mac.create(&tag, frame[0..end], &record_key);
                if (!std.crypto.timing_safe.eql([Mac.mac_length]u8, tag, frame[end..][0..Mac.mac_length].*))
                    return error.InvalidConsensusRecord;
                const value = std.mem.readInt(u256, frame[4..36], .big);
                if (self.payloads.contains(value)) return error.InvalidConsensusRecord;
                const metadata: ?RequestFingerprint = if (includes_field) blk: {
                    const fingerprint: RequestFingerprint = frame[content_header + 1 .. fingerprint_record_end].*;
                    break :blk switch (frame[content_header]) {
                        0 => if (std.mem.allEqual(u8, &fingerprint, 0)) null else return error.InvalidConsensusRecord,
                        1 => fingerprint,
                        else => return error.InvalidConsensusRecord,
                    };
                } else null;
                const request = std.mem.readInt(u128, frame[36..content_header], .little);
                try self.payloads.reserve(self.store.a);
                const archived_fingerprint = try self.storeArchivedFingerprint(metadata, slot_bound);
                self.payloads.putAssumeCapacity(value, Payload.init(0, PayloadIdentity.forCommand(request, slot_bound), archived_fingerprint));
            } else if (std.mem.startsWith(u8, frame, "QPJ1") or std.mem.startsWith(u8, frame, "QPJ2") or std.mem.startsWith(u8, frame, "QPJ3")) {
                // Only the authenticated, unpublished compaction prefix
                // can contain a decision with no separate payload record.
                const slot_bound = frame[3] == '1';
                const has_fingerprint = frame[3] == '3';
                const expected_len: usize = if (slot_bound) 44 else if (has_fingerprint) packed_request_frame_max else content_header;
                if (frame.len != expected_len or (has_fingerprint and !self.archive_records_fingerprints) or compaction_mac.* == null or !self.activated)
                    return error.InvalidConsensusRecord;
                const index = try std.math.add(u64, self.committed, 1);
                try self.checkFrontier(index);
                const value = std.mem.readInt(u256, if (slot_bound) frame[12..44] else frame[4..36], .big);
                if (self.payloads.contains(value)) return error.InvalidConsensusRecord;
                const request = if (slot_bound)
                    slotBoundRequest(index, std.mem.readInt(u64, frame[4..12], .little))
                else
                    std.mem.readInt(u128, frame[36..content_header], .little);
                var payload = Payload.init(0, PayloadIdentity.forCommand(request, slot_bound), .unrecorded);
                try self.checkCompactedDecision(index, payload);
                try self.payloads.reserve(self.store.a);
                try self.reserveDecision(payload);
                const fingerprint = if (has_fingerprint) frame[content_header..][0..@sizeOf(RequestFingerprint)].* else null;
                payload.archived_fingerprint = try self.storeArchivedFingerprint(fingerprint, slot_bound);
                self.payloads.putAssumeCapacity(value, payload);
                self.installNativeDecision(index, value, payload.request(), lsn);
            } else if (std.mem.startsWith(u8, frame, "QPK1") or std.mem.startsWith(u8, frame, "QPK2")) {
                const record_key = key orelse return error.InvalidConsensusRecord;
                const has_fingerprint = frame[3] == '2';
                const end: usize = if (has_fingerprint) packed_request_frame_max else content_header;
                if (frame.len != end + Mac.mac_length or (has_fingerprint and !self.archive_records_fingerprints))
                    return error.InvalidConsensusRecord;
                const index = try std.math.add(u64, self.committed, 1);
                const epoch = self.inherited_cuts.items.len + 1;
                const tag = inheritedReceiptMac(&record_key, index, epoch, frame[0..end]);
                if (!std.crypto.timing_safe.eql([Mac.mac_length]u8, tag, frame[end..][0..Mac.mac_length].*))
                    return error.InvalidConsensusRecord;
                const value = std.mem.readInt(u256, frame[4..36], .big);
                if (self.payloads.contains(value)) return error.InvalidConsensusRecord;
                const entry: InheritedDecision = .{ .index = index, .epoch = epoch, .value = value };
                const request = std.mem.readInt(u128, frame[36..content_header], .little);
                var payload = Payload.init(0, .{ .command = request }, .unrecorded);
                try self.checkCompactedDecision(index, payload);
                try self.payloads.reserve(self.store.a);
                try self.reserveInheritedDecision(entry, payload);
                const fingerprint = if (has_fingerprint) frame[content_header..][0..@sizeOf(RequestFingerprint)].* else null;
                payload.archived_fingerprint = try self.storeArchivedFingerprint(fingerprint, false);
                self.payloads.putAssumeCapacity(value, payload);
                self.installInheritedDecision(entry, payload);
            } else if (std.mem.startsWith(u8, frame, "QPH1")) {
                const entry = try InheritedDecision.decode(frame);
                const payload = self.payloads.get(entry.value) orelse return error.MissingPayload;
                try self.checkCompactedDecision(entry.index, payload);
                try self.reserveInheritedDecision(entry, payload);
                self.installInheritedDecision(entry, payload);
            } else if (std.mem.eql(u8, frame, "QPA1")) {
                try self.validateAnchor();
                self.activate(lsn);
            } else if (std.mem.startsWith(u8, frame, "QPD1")) {
                if (frame.len != 44) return error.InvalidConsensusRecord;
                const index = std.mem.readInt(u64, frame[4..12], .little);
                const value = std.mem.readInt(u256, frame[12..44], .big);
                if (index == 0 or self.decisionValue(index) != null) return error.InvalidConsensusRecord;
                try self.checkFrontier(index);
                const payload = if (self.voter_compaction_cut != null and !self.voter_compaction_complete) blk: {
                    const retained = self.payloads.get(value) orelse return error.MissingPayload;
                    try self.checkPayloadSlot(retained, index);
                    break :blk retained;
                } else try self.nativePayload(value, index);
                try self.checkCompactedDecision(index, payload);
                try self.reserveDecision(payload);
                self.installNativeDecision(index, value, payload.request(), lsn);
            } else {
                if (self.archive_cut != null) return error.InvalidConsensusRecord;
                const event = try self.store.replay(frame);
                try self.checkSlot(event.slot);
                try self.checkProposalSlot(event.slot.index);
                try self.checkFrontier(event.slot.index);
                if ((try self.store.load(event.slot)).step != 0) self.highest_observed = @max(self.highest_observed, event.slot.index);
                _ = try self.nativePayload(event.value, event.slot.index);
            }
        }
    };
}

test "compact payload entries preserve all bits and distinguish every receipt class" {
    try std.testing.expect(@sizeOf(PayloadIndex.Entry) <= 64);
    const max = std.math.maxInt(u64);
    const id: u128 = (@as(u128, max) << 64) | 0xfedcba9876543210;
    const ref: ArchivedFingerprint = @fromBackingInt(std.math.maxInt(u32));
    const identities = [_]PayloadIdentity{
        .{ .command = id },
        .{ .command = std.math.maxInt(u128) },
        .{ .slot_bound = id },
        .{ .windowed = id },
        .{ .expired_windowed = max },
        .{ .control = .{ .epoch = max } },
        .{ .control = .{ .epoch = max - 1, .raft_cut = max } },
    };
    for (identities) |original| {
        const payload = Payload.init(max, original, ref);
        try std.testing.expectEqual(max, payload.lsn);
        try std.testing.expectEqual(ref, payload.archived_fingerprint);
        try std.testing.expectEqual(original.request(), payload.request());
        try std.testing.expectEqualDeep(original, payload.identity());
    }
}
